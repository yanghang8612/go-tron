package tronapi

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/korean"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type API struct {
	backend          Backend
	accountByID      func(*corepb.Account) *corepb.Account
	strictSolidified strictSolidifiedBlockBackend
	archiveOpt       archiveOptionalBackends
	maxRequestSize   atomic.Int64
}

// SetMaxRequestSize configures the decoded UTF-8 body size limit enforced by
// Java-compatible servlets (mirroring java-tron Util.checkBodySize).
func (api *API) SetMaxRequestSize(limit int) {
	if api == nil {
		return
	}
	api.maxRequestSize.Store(int64(limit))
}

func (api *API) effectiveMaxBodySize() int {
	if api != nil {
		if limit := int(api.maxRequestSize.Load()); limit > 0 {
			return limit
		}
	}
	return DefaultMaxRequestSize
}

// writeJavaServletJSON writes a JSON response matching java-tron's
// RateLimiterServlet.java:197 ("application/json;charset=utf-8") and
// response.getWriter().println(...) (trailing LF).
func writeJavaServletJSON(w http.ResponseWriter, data []byte) {
	w.Header().Set("Content-Type", "application/json;charset=utf-8")
	if len(data) == 0 || data[len(data)-1] != '\n' {
		data = append(data, '\n')
	}
	_, _ = w.Write(data)
}

func resolveBound(w http.ResponseWriter, boundFn blockBoundFunc) (uint64, bool) {
	if boundFn == nil {
		return 0, true
	}
	blockNum, err := boundFn()
	if err != nil {
		writeBackendError(w, err)
		return 0, false
	}
	return blockNum, true
}

func NewAPI(backend Backend) *API {
	strictSolid, _ := backend.(strictSolidifiedBlockBackend)
	return &API{
		backend:          backend,
		accountByID:      AccountByIDFormatter(backend),
		strictSolidified: strictSolid,
		archiveOpt:       newArchiveOptionalBackends(backend),
	}
}

func (api *API) RegisterRoutes(root *http.ServeMux) {
	mux := http.NewServeMux()
	mux.HandleFunc("/wallet/getnowblock", api.getNowBlock)
	mux.HandleFunc("/wallet/getblockbynum", api.getBlockByNum)
	mux.HandleFunc("/wallet/getaccount", api.getAccount)
	mux.HandleFunc("/wallet/broadcasttransaction", api.broadcastTransaction)
	mux.HandleFunc("/wallet/broadcasthex", api.broadcastHex)
	mux.HandleFunc("/wallet/getnodeinfo", api.getNodeInfo)
	mux.HandleFunc("/wallet/gettransactioncountinpool", api.getTxPoolCount)
	mux.HandleFunc("/wallet/getpendingsize", api.getPendingSize)
	mux.HandleFunc("/wallet/gettransactioncountbyblocknum", api.getTransactionCountByBlockNum)
	mux.HandleFunc("/wallet/getcontract", api.getContract)
	mux.HandleFunc("/wallet/getcontractinfo", api.getContractInfo)
	mux.HandleFunc("/wallet/triggerconstantcontract", api.triggerConstantContract)

	// Transaction building
	mux.HandleFunc("/wallet/createtransaction", api.createTransaction)
	mux.HandleFunc("/wallet/createCommonTransaction", api.createCommonTransaction)
	mux.HandleFunc("/wallet/deploycontract", api.deployContract)
	mux.HandleFunc("/wallet/triggersmartcontract", api.triggerSmartContract)
	mux.HandleFunc("/wallet/estimateenergy", api.estimateEnergy)

	// Transaction queries
	mux.HandleFunc("/wallet/gettransactionbyid", api.getTransactionByID)
	mux.HandleFunc("/wallet/gettransactioninfobyid", api.getTransactionInfoByID)
	mux.HandleFunc("/wallet/gettransactioninfobyblocknum", api.getTransactionInfoByBlockNum)
	mux.HandleFunc("/wallet/getsignweight", api.getSignWeight)
	mux.HandleFunc("/wallet/getapprovedlist", api.getApprovedList)
	mux.HandleFunc("/wallet/totaltransaction", api.totalTransaction)

	// Block queries
	mux.HandleFunc("/wallet/getblock", api.getBlock)
	mux.HandleFunc("/wallet/getblockbyid", api.getBlockByID)
	mux.HandleFunc("/wallet/getblockbylimitnext", api.getBlockByLimitNext)
	mux.HandleFunc("/wallet/getblockbylatestnum", api.getBlockByLatestNum)

	// Resource & chain queries
	mux.HandleFunc("/wallet/getaccountresource", api.getAccountResource)
	mux.HandleFunc("/wallet/getaccountbalance", api.getAccountBalance)
	mux.HandleFunc("/wallet/getblockbalance", api.getBlockBalanceTrace)
	mux.HandleFunc("/wallet/getblockbalancetrace", api.getBlockBalanceTrace)
	mux.HandleFunc("/wallet/getchainparameters", api.getChainParameters)
	mux.HandleFunc("/wallet/listwitnesses", api.listWitnesses)
	mux.HandleFunc("/wallet/getpaginatednowwitnesslist", api.getPaginatedNowWitnessList)
	mux.HandleFunc("/wallet/getnextmaintenancetime", api.getNextMaintenanceTime)
	mux.HandleFunc("/wallet/getburntrx", api.getBurnTrx)
	mux.HandleFunc("/wallet/getbandwidthprices", api.getBandwidthPrices)
	mux.HandleFunc("/wallet/getenergyprices", api.getEnergyPrices)
	mux.HandleFunc("/wallet/getmemofee", api.getMemoFee)

	// Proposal APIs
	mux.HandleFunc("/wallet/proposalcreate", api.proposalCreate)
	mux.HandleFunc("/wallet/proposalapprove", api.proposalApprove)
	mux.HandleFunc("/wallet/proposaldelete", api.proposalDelete)
	mux.HandleFunc("/wallet/listproposals", api.listProposals)

	// Phase 10: delegation/resource queries
	mux.HandleFunc("/wallet/getdelegatedresource", api.getDelegatedResource)
	mux.HandleFunc("/wallet/getdelegatedresourcev2", api.getDelegatedResourceV2)
	mux.HandleFunc("/wallet/getdelegatedresourceaccountindex", api.getDelegatedResourceAccountIndex)
	mux.HandleFunc("/wallet/getdelegatedresourceaccountindexv2", api.getDelegatedResourceAccountIndexV2)
	mux.HandleFunc("/wallet/getcandelegatedmaxsize", api.getCanDelegatedMaxSize)
	mux.HandleFunc("/wallet/candelegateresource", api.canDelegateResource)

	// Phase 10: unfreeze/reward queries
	mux.HandleFunc("/wallet/getcanwithdrawunfreezeamount", api.getCanWithdrawUnfreezeAmount)
	mux.HandleFunc("/wallet/getavailableunfreezecount", api.getAvailableUnfreezeCount)
	mux.HandleFunc("/wallet/getreward", api.getReward)
	mux.HandleFunc("/wallet/getReward", api.getReward)
	mux.HandleFunc("/wallet/getbrokerage", api.getBrokerage)
	mux.HandleFunc("/wallet/getBrokerage", api.getBrokerage)

	// Phase 10: pool and network queries
	mux.HandleFunc("/wallet/gettransactionfrompending", api.getTransactionFromPending)
	mux.HandleFunc("/wallet/gettransactionlistfrompending", api.getTransactionListFromPending)
	mux.HandleFunc("/wallet/listnodes", api.listNodes)

	// Phase 12: TRC10 asset queries
	mux.HandleFunc("/wallet/getassetissuebyid", api.getAssetIssueByID)
	mux.HandleFunc("/wallet/getassetissuebyname", api.getAssetIssueByName)
	mux.HandleFunc("/wallet/getassetissuelist", api.getAssetIssueList)
	mux.HandleFunc("/wallet/getpaginatedassetissuelist", api.getPaginatedAssetIssueList)
	mux.HandleFunc("/wallet/getassetissuebyaccount", api.getAssetIssueByAccount)

	// Phase 13: Market order queries
	mux.HandleFunc("/wallet/getmarketorderbyid", api.getMarketOrderByID)
	mux.HandleFunc("/wallet/getmarketorderbyaccount", api.getMarketOrdersFromAccount)
	mux.HandleFunc("/wallet/getmarketordersfromaccount", api.getMarketOrdersFromAccount)
	mux.HandleFunc("/wallet/getmarketpricebypair", api.getMarketPriceByPair)
	mux.HandleFunc("/wallet/getmarketorderlistbypair", api.getMarketOrderListByPair)
	mux.HandleFunc("/wallet/getmarketpairlist", api.getMarketPairList)

	// M5.1 PR-1: Account / permission
	mux.HandleFunc("/wallet/createaccount", api.createAccount)
	mux.HandleFunc("/wallet/updateaccount", api.updateAccount)
	mux.HandleFunc("/wallet/setaccountid", api.setAccountId)
	mux.HandleFunc("/wallet/accountpermissionupdate", api.accountPermissionUpdate)
	mux.HandleFunc("/wallet/getaccountbyid", api.getAccountById)
	mux.HandleFunc("/wallet/getaccountnet", api.getAccountNet)

	// M5.1 PR-2: Transaction builders
	mux.HandleFunc("/wallet/transferasset", api.transferAsset)
	mux.HandleFunc("/wallet/participateassetissue", api.participateAssetIssue)
	mux.HandleFunc("/wallet/createwitness", api.createWitness)
	mux.HandleFunc("/wallet/votewitnessaccount", api.voteWitnessAccount)
	mux.HandleFunc("/wallet/updatewitness", api.updateWitness)
	mux.HandleFunc("/wallet/withdrawbalance", api.withdrawBalance)
	mux.HandleFunc("/wallet/updatebrokerage", api.updateBrokerage)
	mux.HandleFunc("/wallet/updateBrokerage", api.updateBrokerage)
	mux.HandleFunc("/wallet/freezebalance", api.freezeBalance)
	mux.HandleFunc("/wallet/unfreezebalance", api.unfreezeBalance)
	mux.HandleFunc("/wallet/freezebalancev2", api.freezeBalanceV2)
	mux.HandleFunc("/wallet/unfreezebalancev2", api.unfreezeBalanceV2)
	mux.HandleFunc("/wallet/cancelallunfreezev2", api.cancelAllUnfreezeV2)
	mux.HandleFunc("/wallet/delegateresource", api.delegateResource)
	mux.HandleFunc("/wallet/undelegateresource", api.undelegateResource)
	mux.HandleFunc("/wallet/withdrawexpireunfreeze", api.withdrawExpireUnfreeze)

	// M5.1 PR-3: TRC10 asset extras
	mux.HandleFunc("/wallet/createassetissue", api.createAssetIssue)
	mux.HandleFunc("/wallet/updateasset", api.updateAsset)
	mux.HandleFunc("/wallet/unfreezeasset", api.unfreezeAsset)
	mux.HandleFunc("/wallet/getassetissuelistbyname", api.getAssetIssueListByName)

	// M5.1 PR-4: Smart contract extras
	mux.HandleFunc("/wallet/clearabi", api.clearABI)

	// M9.8: Smart contract update endpoints
	mux.HandleFunc("/wallet/updatesetting", api.updateSetting)
	mux.HandleFunc("/wallet/updateenergylimit", api.updateEnergyLimit)

	// M5.1 PR-5: Exchange / Market
	mux.HandleFunc("/wallet/listexchanges", api.listExchanges)
	mux.HandleFunc("/wallet/getpaginatedexchangelist", api.getPaginatedExchangeList)
	mux.HandleFunc("/wallet/getexchangebyid", api.getExchangeByID)
	mux.HandleFunc("/wallet/exchangecreate", api.exchangeCreate)
	mux.HandleFunc("/wallet/exchangeinject", api.exchangeInject)
	mux.HandleFunc("/wallet/exchangetransaction", api.exchangeTransaction)
	mux.HandleFunc("/wallet/exchangewithdraw", api.exchangeWithdraw)
	mux.HandleFunc("/wallet/marketsellasset", api.marketSellAsset)
	mux.HandleFunc("/wallet/marketcancelorder", api.marketCancelOrder)

	// M5.1 PR-6: Proposal / Monitoring extras
	mux.HandleFunc("/wallet/getproposalbyid", api.getProposalById)
	mux.HandleFunc("/wallet/getpaginatedproposallist", api.getPaginatedProposalList)
	mux.HandleFunc("/wallet/metrics", api.metricsStub)

	// M5.1 PR-7: Transaction meta
	mux.HandleFunc("/wallet/gettransactionreceiptbyid", api.getTransactionReceiptById)
	mux.HandleFunc("/wallet/validateaddress", api.validateAddress)

	root.Handle("/wallet/", withTronJSONOptions(mux))
	// M8.1: /walletsolidity/ and /walletpbft/ confirmation-depth variants
	api.RegisterSolidityRoutes(root)
	api.RegisterPbftRoutes(root)
	// Arbitrary historical height TRON native archive queries (java-tron-compatible payloads)
	api.RegisterArchiveRoutes(root)
}

func hasRequestBody(r *http.Request) bool {
	return r != nil && r.Body != nil && r.Body != http.NoBody
}

func isVisibleQuery(r *http.Request) bool {
	return r != nil && r.URL != nil && strings.EqualFold(r.URL.Query().Get("visible"), "true")
}

// decodeQueryBody reads to EOF, including any trailing chunks after a complete
// JSON value, before applying the same PostParams conversion as builders.
func (api *API) decodeQueryBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	if !hasRequestBody(r) {
		return true
	}
	raw, err := api.readDecodedJavaServletBody(r)
	if err != nil {
		writeReadBodyError(w, err)
		return false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return true
	}
	raw, err = decodeHTTPPostParams(r, raw)
	if err != nil {
		writeHTTPProcessError(w, err)
		return false
	}
	obj, err := parseJavaJSONObject(raw)
	if err != nil {
		writeHTTPProcessError(w, err)
		return false
	}
	if err = json.Unmarshal(coerceTxBuildFields(raw, obj, dst), dst); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return false
	}
	return true
}

func (api *API) parseRequestVisible(w http.ResponseWriter, r *http.Request) (bool, bool) {
	var body struct {
		Visible bool `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return false, false
	}
	return body.Visible || isVisibleQuery(r), true
}

func parseJavaBlockLong(value string) (int64, bool) {
	if value == "" {
		return 0, false
	}
	neg := false
	i := 0
	if value[0] == '-' {
		neg = true
		i = 1
	} else if value[0] == '+' {
		i = 1
	}
	if i >= len(value) {
		return 0, false
	}
	limit := int64(-math.MaxInt64)
	if neg {
		limit = math.MinInt64
	}
	multMin := limit / 10
	var result int64
	for _, r := range value[i:] {
		d, ok := javaDecimalDigit(r)
		if !ok {
			return 0, false
		}
		if result < multMin {
			return 0, false
		}
		result *= 10
		if result < limit+int64(d) {
			return 0, false
		}
		result -= int64(d)
	}
	if neg {
		return result, true
	}
	return -result, true
}

func extractJavaJSONInt64Field(obj *javaJSONNode, key string) (int64, bool, error) {
	if obj == nil || obj.kind != jObject {
		return 0, false, nil
	}
	node, exists := obj.fields[key]
	if !exists || node == nil || node.kind == jNull {
		return 0, false, nil
	}
	switch node.kind {
	case jNumber:
		s := strings.TrimSpace(string(node.raw))
		if v, ok := parseJavaBlockLong(s); ok {
			return v, true, nil
		}
		return 0, true, jsonFormatParseErr("Couldn't parse integer: " + s)
	case jString:
		if v, ok := parseJavaBlockLong(node.str); ok {
			return v, true, nil
		}
		return 0, true, jsonFormatParseErr("Couldn't parse integer: " + node.str)
	default:
		return 0, true, jsonFormatParseErr("Expected integer.")
	}
}

func (api *API) parseBlockNumRequest(w http.ResponseWriter, r *http.Request) (uint64, bool, bool) {
	if r != nil && r.Method == http.MethodPost {
		// Mirror java-tron GetBlockByNumServlet.doPost (GetBlockByNumServlet.java:40-49):
		// POST reads decoded body -> PostParams -> JsonFormat.merge onto NumberMessage
		// (never reading query params, rejecting empty POST with 1:1: Expected "{".,
		// rejecting "[]" with INVALID JSON body, and rejecting form-quoted "num":"2").
		var raw []byte
		if r.Body != nil && r.Body != http.NoBody {
			var readErr error
			raw, readErr = api.readDecodedJavaServletBody(r)
			if readErr != nil {
				writeReadBodyError(w, readErr)
				return 0, false, false
			}
		}
		bodyJSON, paramErr := decodeHTTPPostParams(r, raw)
		if paramErr != nil {
			writeHTTPProcessError(w, paramErr)
			return 0, false, false
		}
		visible := false
		if len(bodyJSON) > 0 {
			jsonObj, parseErr := parseJavaJSONObjectForVisiblePost(bodyJSON)
			if parseErr != nil {
				writeHTTPProcessError(w, parseErr)
				return 0, false, false
			}
			if jsonObj != nil {
				visible = jsonObj.getJavaVisible()
			}
		}
		var numMsg apipb.NumberMessage
		if err := mergeJavaJsonFormatMessage(bodyJSON, &numMsg, visible); err != nil {
			writeHTTPProcessError(w, err)
			return 0, false, false
		}
		if numMsg.Num < 0 {
			writeEmptyJSON(w)
			return 0, false, false
		}
		return uint64(numMsg.Num), visible, true
	}

	numStr := ""
	visible := false
	if r != nil && r.URL != nil {
		numStr = r.URL.Query().Get("num")
		visible = strings.EqualFold(r.URL.Query().Get("visible"), "true")
	}
	if numStr == "" {
		return 0, visible, true
	}
	if n, ok := parseJavaBlockLong(numStr); ok && n < 0 {
		writeEmptyJSON(w)
		return 0, false, false
	}
	num, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil {
		http.Error(w, "invalid block number", http.StatusBadRequest)
		return 0, false, false
	}
	return num, visible, true
}

func (api *API) parsePaginatedRequest(w http.ResponseWriter, r *http.Request) (offset int, limit int, visible bool, ok bool) {
	hasQueryOffset := false
	hasQueryLimit := false
	if r != nil && r.URL != nil {
		q := r.URL.Query()
		if v := q.Get("offset"); v != "" {
			parsed, err := strconv.Atoi(v)
			if err != nil {
				http.Error(w, "invalid offset", http.StatusBadRequest)
				return 0, 0, false, false
			}
			offset = parsed
			hasQueryOffset = true
		}
		if v := q.Get("limit"); v != "" {
			parsed, err := strconv.Atoi(v)
			if err != nil {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return 0, 0, false, false
			}
			limit = parsed
			hasQueryLimit = true
		}
		visible = strings.EqualFold(q.Get("visible"), "true")
	}

	if hasRequestBody(r) {
		var body struct {
			Offset  *int `json:"offset"`
			Limit   *int `json:"limit"`
			Visible bool `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return 0, 0, false, false
		}
		if !hasQueryOffset && body.Offset != nil {
			offset = *body.Offset
		}
		if !hasQueryLimit && body.Limit != nil {
			limit = *body.Limit
		}
		visible = visible || body.Visible
	}
	if offset < 0 || limit <= 0 {
		writeEmptyJSON(w)
		return 0, 0, false, false
	}
	const maxJavaPaginationLimit = 1000
	if limit > maxJavaPaginationLimit {
		limit = maxJavaPaginationLimit
	}
	return offset, limit, visible, true
}

const javaBlockLimitNum = 100

func (api *API) parseBlockRangeRequest(w http.ResponseWriter, r *http.Request) (startNum int64, endNum int64, visible bool, ok bool) {
	if r != nil && r.Method == http.MethodPost {
		// Mirror java-tron GetBlockByLimitNextServlet.doPost (GetBlockByLimitNextServlet.java:35-56):
		// read/decode POST body BEFORE validating fields (never inspecting query params on POST),
		// merge via JsonFormat onto BlockLimit, and validate original range against BLOCK_LIMIT_NUM
		// (returning HTTP 200 "{}\n" on invalid/oversized range BEFORE any clipping or backend call).
		var raw []byte
		if r.Body != nil && r.Body != http.NoBody {
			var readErr error
			raw, readErr = api.readDecodedJavaServletBody(r)
			if readErr != nil {
				writeReadBodyError(w, readErr)
				return 0, 0, false, false
			}
		}
		bodyJSON, paramErr := decodeHTTPPostParams(r, raw)
		if paramErr != nil {
			writeHTTPProcessError(w, paramErr)
			return 0, 0, false, false
		}
		if len(bodyJSON) > 0 {
			jsonObj, parseErr := parseJavaJSONObjectForVisiblePost(bodyJSON)
			if parseErr != nil {
				writeHTTPProcessError(w, parseErr)
				return 0, 0, false, false
			}
			if jsonObj != nil {
				visible = jsonObj.getJavaVisible()
			}
		}
		var limitMsg apipb.BlockLimit
		if err := mergeJavaJsonFormatMessage(bodyJSON, &limitMsg, visible); err != nil {
			writeHTTPProcessError(w, err)
			return 0, 0, false, false
		}
		startNum = limitMsg.StartNum
		endNum = limitMsg.EndNum
		if endNum <= 0 || endNum <= startNum || startNum < endNum-javaBlockLimitNum {
			writeEmptyJSON(w)
			return 0, 0, false, false
		}
		return startNum, endNum, visible, true
	}

	if r != nil && r.URL != nil {
		q := r.URL.Query()
		if v := q.Get("startNum"); v != "" {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				http.Error(w, "invalid block range", http.StatusBadRequest)
				return 0, 0, false, false
			}
			startNum = parsed
		}
		if v := q.Get("endNum"); v != "" {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				http.Error(w, "invalid block range", http.StatusBadRequest)
				return 0, 0, false, false
			}
			endNum = parsed
		}
		visible = strings.EqualFold(q.Get("visible"), "true")
	}
	if endNum <= 0 || endNum <= startNum || startNum < endNum-javaBlockLimitNum {
		writeEmptyJSON(w)
		return 0, 0, false, false
	}
	return startNum, endNum, visible, true
}

func (api *API) getNowBlock(w http.ResponseWriter, r *http.Request) {
	visible, validBody := api.parseRequestVisible(w, r)
	if !validBody {
		return
	}
	block := api.backend.CurrentBlock()
	if block == nil {
		http.Error(w, "no current block", http.StatusInternalServerError)
		return
	}
	writeBlockJSONVisible(w, block.Proto(), visible)
}

func isPrunedHistoryError(err error) bool {
	var pruned interface{ PrunedHistory() bool }
	return errors.As(err, &pruned) && pruned.PrunedHistory()
}

func (api *API) getBlockByNum(w http.ResponseWriter, r *http.Request) {
	num, visible, ok := api.parseBlockNumRequest(w, r)
	if !ok {
		return
	}
	block, err := api.backend.GetBlockByNumber(num)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		if blockLookupNotFound(err) {
			writeEmptyJSON(w)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if block == nil {
		writeEmptyJSON(w)
		return
	}
	writeBlockJSONVisible(w, block.Proto(), visible)
}

func (api *API) getAccount(w http.ResponseWriter, r *http.Request) {
	api.handleGetAccount(w, r, nil) // nil → live head
}

// handleGetAccount is the shared body for /wallet/, /walletsolidity/ and
// /walletpbft/ getaccount variants. When boundFn is nil the handler reads
// from the live head (matches the pre-isolation behaviour); when non-nil
// it calls Backend.GetAccountAt at the returned block number — the audit's
// "Solidity API isolation" fix routes all read endpoints this way.
func (api *API) handleGetAccount(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		addr    common.Address
		visible bool
	)
	if r.Method == http.MethodPost {
		// Mirror java-tron GetAccountServlet.doPost (GetAccountServlet.java:38-47):
		// PostParams -> JsonFormat.merge onto protocol.Account (exact-case fields,
		// ordered array merge keeping last repeated form parameter, zero query fallback,
		// full decoded key width preserved without truncating >21-byte keys, and Java
		// servlet ParseException classification on malformed hex/Base58).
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
		var accReq corepb.Account
		if err := mergeJavaJsonFormatMessage(bodyJSON, &accReq, visible); err != nil {
			writeHTTPProcessError(w, err)
			return
		}
		// Preserve decoded key width: on-chain TRON accounts are strictly 21-byte keys;
		// empty or non-21-byte keys (e.g. 22-byte hex aa4111...) must NOT be truncated by
		// common.BytesToAddress into an existing 21-byte account lookup.
		if len(accReq.Address) != common.AddressLength {
			writeEmptyJSON(w)
			return
		}
		addr = common.BytesToAddress(accReq.Address)
	} else {
		addrStr := r.URL.Query().Get("address")
		visible = isVisibleQuery(r)
		if addrStr == "" && r.Body != nil && r.Body != http.NoBody {
			raw, readErr := api.readDecodedJavaServletBody(r)
			if readErr != nil {
				writeReadBodyError(w, readErr)
				return
			}
			if len(raw) > 0 {
				var body struct {
					Address string `json:"address"`
					Visible bool   `json:"visible"`
				}
				if json.Unmarshal(raw, &body) == nil {
					addrStr = body.Address
					if body.Visible {
						visible = true
					}
				}
			}
		}
		if addrStr == "" {
			http.Error(w, "address required", http.StatusBadRequest)
			return
		}
		var err error
		addr, err = parseAddress(addrStr, visible)
		if err != nil {
			httpFieldErr(w, "address", err)
			return
		}
	}
	var (
		acc *types.Account
		err error
	)
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getAccountAt != nil {
			acc, err = api.archiveOpt.getAccountAt.GetAccountAtContext(requestContext(r), addr, blockNum)
		} else {
			acc, err = api.backend.GetAccountAt(addr, blockNum)
		}
	} else {
		acc, err = api.backend.GetAccount(addr)
	}
	if err != nil {
		if accountLookupNotFound(err) {
			writeEmptyJSON(w)
			return
		}
		writeBackendError(w, err)
		return
	}
	if acc == nil {
		writeEmptyJSON(w)
		return
	}
	writeTronJSONVisible(w, WireFormatAccount(acc.Proto()), visible)
}

func (api *API) broadcastTransaction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	pbTx, _, visible, err := api.decodeHTTPTransactionBody(r)
	if err != nil {
		var csErr *contractSizeNotEqualToOneError
		if errors.As(err, &csErr) {
			data, _ := marshalBroadcastResultVisible(false, "", "CONTRACT_VALIDATE_ERROR", "Contract validate error : "+csErr.Error(), visible)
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
		http.Error(w, "invalid transaction: "+err.Error(), http.StatusBadRequest)
		return
	}

	tx := types.NormalizeJavaTransaction(types.NewTransactionFromPB(pbTx))
	txID := types.CanonicalJavaTransactionHash(tx).Hex()

	result := Broadcast(api.backend, tx)
	data, _ := marshalBroadcastResultVisible(result.Result, txID, result.Code.String(), string(result.Message), visible)
	writeJavaServletJSON(w, data)
}

func (api *API) getNodeInfo(w http.ResponseWriter, r *http.Request) {
	info := ReadNodeInfo(api.backend)
	data, _ := json.Marshal(info)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getTxPoolCount(w http.ResponseWriter, r *http.Request) {
	count := api.backend.PendingTransactionCount()
	resp := map[string]int{"count": count}
	data, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func writeTronJSON(w http.ResponseWriter, msg proto.Message) {
	writeTronJSONVisible(w, msg, false)
}

func writeTronJSONVisible(w http.ResponseWriter, msg proto.Message, visible bool) {
	responseTronJSON(w).withVisible(visible).writeMessage(w, msg)
}

func writeBlockJSON(w http.ResponseWriter, msg proto.Message) {
	writeBlockJSONVisible(w, msg, false)
}

func writeBlockJSONVisible(w http.ResponseWriter, msg proto.Message, visible bool) {
	responseTronJSON(w).withVisible(visible).writeBlock(w, msg)
}

func writeJSONError(w http.ResponseWriter, statusCode int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	data, _ := json.Marshal(map[string]string{"Error": err.Error()})
	w.Write(data)
}

func writeEmptyJSON(w http.ResponseWriter) {
	writeJavaServletJSON(w, []byte("{}"))
}

func writeEmptyJSONArray(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte("[]"))
}

func (api *API) getContract(w http.ResponseWriter, r *http.Request) {
	api.handleGetContract(w, r, nil)
}

func (api *API) handleGetContract(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addrStr := r.URL.Query().Get("value")
	visible := isVisibleQuery(r)
	if addrStr == "" {
		var body struct {
			Value   string `json:"value"`
			Visible bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		addrStr = body.Value
		if body.Visible {
			visible = true
		}
	}
	if addrStr == "" {
		http.Error(w, "contract address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(addrStr, visible)
	if err != nil {
		httpFieldErr(w, "value", err)
		return
	}
	var sc *contractpb.SmartContract
	if boundFn == nil {
		sc, err = api.backend.GetContract(addr)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		sc, err = api.backend.GetContractAt(addr, blockNum)
	}
	if err != nil {
		if contractLookupNotFound(err) {
			writeEmptyJSON(w)
			return
		}
		writeBackendError(w, err)
		return
	}
	if sc == nil {
		writeEmptyJSON(w)
		return
	}
	if len(sc.CodeHash) == 0 && len(sc.Bytecode) > 0 {
		cloned := proto.Clone(sc).(*contractpb.SmartContract)
		cloned.CodeHash = crypto.Keccak256(cloned.Bytecode)
		sc = cloned
	}
	writeTronJSONVisible(w, sc, visible)
}

func (api *API) triggerConstantContract(w http.ResponseWriter, r *http.Request) {
	api.handleTriggerConstantContract(w, r, nil)
}

func (api *API) handleTriggerConstantContract(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	if r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json;charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}

	// Mirror Java request.getReader() precedence: validate Content-Type charset
	// BEFORE reading chunked request bytes (so unsupported charset beats chunked size).
	cs, csErr := resolveJavaServletCharset(r)
	if csErr != nil {
		writeHTTPTriggerOtherErrorWithResult(w, false, csErr, nil)
		return
	}
	rawBody, err := api.readLimitedBody(r)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	decodedBody := decodeJavaServletBodyWithCharset(cs, rawBody)
	// Match java-tron TriggerConstantContractServlet.java:41-86:
	//   - Run Java JsonFormat first-pass scanner BEFORE decoding exact-case fields.
	//   - Ignore JSON fee_limit (FeeLimit stays 0).
	//   - Defer Permission_id & extra_data conversion until AFTER simulation so
	//     missing-contract / simulation failures take precedence over invalid
	//     Permission_id or extra_data, and return Java's HTTP 200 OTHER_ERROR
	//     envelope on JSON parse or post-simulation conversion failures.
	req, visible, parseErr := decodeHTTPTriggerRequestDecoded(decodedBody, false, api.effectiveMaxBodySize())
	if parseErr != nil {
		writeHTTPTriggerOtherErrorWithResult(w, visible, parseErr, nil)
		return
	}

	var (
		permID  int32
		permErr error
	)
	if req.hasPermissionID {
		permID, permErr = parseJavaPermissionIDNode(req.jsonObj)
	}
	callOpts := ContractCallOptions{
		CallValue:               req.callValue,
		TokenID:                 req.tokenID,
		CallTokenValue:          req.callTokenValue,
		InvalidOwnerAddress:     !req.ownerValid,
		NonEmptyContractAddress: req.nonEmptyContract,
		HasRawOwnerAddress:      req.hasOwner,
		RawOwnerAddress:         req.rawOwner,
	}
	if permErr == nil {
		callOpts.PermissionID = permID
	}

	var result *TriggerResult
	if boundFn == nil {
		result, err = api.backend.TriggerConstantContractWithOptionsContext(r.Context(), req.owner, req.contract, req.data, callOpts)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		result, err = api.backend.TriggerConstantContractWithOptionsAtContext(r.Context(), req.owner, req.contract, req.data, callOpts, blockNum)
		if isPrunedHistoryError(err) {
			writeBackendError(w, err)
			return
		}
	}

	var infraErr *ContractInfraError
	isRevert := !errors.As(err, &infraErr) && ((result != nil && result.Reverted) || errors.Is(err, vm.ErrExecutionReverted))
	if err == nil || isRevert {
		// Match java-tron TriggerConstantContractServlet.java:66-86: apply
		// Permission_id and extra_data strictly AFTER simulation succeeds/reverts,
		// preserving already-populated execution fields on conversion failure.
		if req.hasPermissionID && permErr != nil {
			writeHTTPTriggerOtherErrorWithResult(w, req.visible, permErr, result)
			return
		}
		var extraDataBytes []byte
		if req.hasExtraData {
			var edErr error
			extraDataBytes, edErr = parseJavaExtraDataNode(req.jsonObj, req.visible)
			if edErr != nil {
				writeHTTPTriggerOtherErrorWithResult(w, req.visible, edErr, result)
				return
			}
		}
		resultField := map[string]interface{}{
			"result": true,
		}
		if isRevert {
			msg := "REVERT opcode executed"
			if result != nil && result.RuntimeError != "" {
				msg = result.RuntimeError
			}
			resultField["message"] = formatHTTPResultMessage(msg, req.visible)
		}
		resp := map[string]interface{}{
			"result": resultField,
		}
		if result != nil {
			populateHTTPTriggerResultFields(w, resp, result, req.visible)
			if result.Transaction != nil {
				txOut := result.Transaction
				needClone := len(extraDataBytes) > 0 || (permID > 0 && txOut.GetRawData() != nil && len(txOut.RawData.Contract) > 0 && txOut.RawData.Contract[0].PermissionId == 0)
				if needClone {
					txOut = proto.Clone(txOut).(*corepb.Transaction)
					if txOut.RawData == nil {
						txOut.RawData = &corepb.TransactionRaw{}
					}
					if permID > 0 && len(txOut.RawData.Contract) > 0 && txOut.RawData.Contract[0].PermissionId == 0 {
						txOut.RawData.Contract[0].PermissionId = permID
					}
					if len(extraDataBytes) > 0 {
						txOut.RawData.Data = extraDataBytes
					}
				}
				txResult := responseTronJSON(w).withVisible(req.visible).marshalMessage(txOut.ProtoReflect())
				addTxComputedFields(txResult, txOut.ProtoReflect())
				// Match java-tron Util.java:241-250: always include visible flag.
				txResult["visible"] = req.visible
				resp["transaction"] = txResult
			}
		}
		jsonData, _ := json.Marshal(resp)
		writeJavaServletJSON(w, jsonData)
		return
	}

	// Match java-tron JsonFormat.java:104-110,171-203 & TriggerConstantContractServlet.java:77-84:
	// Return.result is proto3 default false (omitted on error responses) and OTHER_ERROR
	// messages sanitize '"' -> '\''.
	errCode := httpConstantCallErrorCode(err)
	errMsg := formatHTTPTriggerErrorMessage(err)
	if errCode == "OTHER_ERROR" {
		errMsg = strings.ReplaceAll(errMsg, `"`, `'`)
	}
	resultField := map[string]interface{}{
		"code":    errCode,
		"message": formatHTTPResultMessage(errMsg, req.visible),
	}
	resp := map[string]interface{}{
		"result": resultField,
	}

	jsonData, _ := json.Marshal(resp)
	writeJavaServletJSON(w, jsonData)
}

func writeTransactionJSON(w http.ResponseWriter, tx *corepb.Transaction) {
	writeQueryTransactionJSON(w, tx, false)
}
func writeQueryTransactionJSON(w http.ResponseWriter, tx *corepb.Transaction, visible bool) {
	if tx == nil {
		http.Error(w, "nil transaction", http.StatusInternalServerError)
		return
	}
	result := responseTronJSON(w).withVisible(visible).transactionMap(tx)
	data, _ := json.Marshal(result)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) createTransaction(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		ToAddress    string `json:"to_address"`
		Amount       int64  `json:"amount"`
		Visible      bool   `json:"visible"`
	}
	meta, ok := api.decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	to, err := parseAddress(body.ToAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "to_address", err)
		return
	}
	tx, err := api.backend.BuildTransferTransaction(owner, to, body.Amount)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, true) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) deployContract(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress               string          `json:"owner_address"`
		ABI                        json.RawMessage `json:"abi"`
		Bytecode                   string          `json:"bytecode"`
		Parameter                  string          `json:"parameter"`
		FeeLimit                   int64           `json:"fee_limit"`
		CallValue                  int64           `json:"call_value"`
		CallTokenValue             int64           `json:"call_token_value"`
		TokenID                    int64           `json:"token_id"`
		Name                       json.RawMessage `json:"name"`
		ConsumeUserResourcePercent int64           `json:"consume_user_resource_percent"`
		OriginEnergyLimit          int64           `json:"origin_energy_limit"`
		Visible                    bool            `json:"visible"`
	}
	meta, ok := api.decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	var abiJSON string
	if rawABI := bytes.TrimSpace(body.ABI); len(rawABI) > 0 && !bytes.Equal(rawABI, []byte("null")) {
		if rawABI[0] == '"' {
			if err := json.Unmarshal(rawABI, &abiJSON); err != nil {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			if len(rawABI) >= 2 && rawABI[len(rawABI)-1] == '"' {
				if _, uErr := unescapeJavaJsonFormatString(string(rawABI[1 : len(rawABI)-1])); errors.Is(uErr, errUnpairedSurrogate) {
					writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
						"Invalid abi: contains an unpaired surrogate", true))
					return
				}
			}
		} else {
			if rawJSONContainsUnpairedSurrogate(rawABI) {
				writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
					"Invalid abi: contains an unpaired surrogate", true))
				return
			}
			abiJSON = string(rawABI)
		}
	}
	var contractName string
	if rawName := bytes.TrimSpace(body.Name); len(rawName) > 0 && !bytes.Equal(rawName, []byte("null")) {
		if err := json.Unmarshal(rawName, &contractName); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if len(rawName) >= 2 && rawName[0] == '"' && rawName[len(rawName)-1] == '"' {
			if _, uErr := unescapeJavaJsonFormatString(string(rawName[1 : len(rawName)-1])); errors.Is(uErr, errUnpairedSurrogate) {
				writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
					"Invalid name: contains an unpaired surrogate", true))
				return
			}
		}
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	// Bytecode is always hex regardless of visible — java-tron parity
	// (DeployContractServlet.java:72-78): concatenate optional constructor
	// `parameter` hex onto `bytecode` before decoding.
	fullBytecodeHex := body.Bytecode
	if body.Parameter != "" {
		fullBytecodeHex += body.Parameter
	}
	bytecode, err := parseBytes(fullBytecodeHex, false)
	if err != nil {
		httpFieldErr(w, "bytecode", err)
		return
	}
	tx, err := api.backend.BuildDeployContractTransactionWithOptions(owner, DeployContractOptions{
		ABIJSON:                    abiJSON,
		Bytecode:                   bytecode,
		FeeLimit:                   body.FeeLimit,
		CallValue:                  body.CallValue,
		Name:                       contractName,
		ConsumeUserResourcePercent: body.ConsumeUserResourcePercent,
		OriginEnergyLimit:          body.OriginEnergyLimit,
		TokenID:                    body.TokenID,
		CallTokenValue:             body.CallTokenValue,
	})
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) triggerSmartContract(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json;charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	cs, csErr := resolveJavaServletCharset(r)
	if csErr != nil {
		writeHTTPTriggerOtherError(w, false, csErr)
		return
	}
	rawBody, err := api.readLimitedBody(r)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	decodedBody := decodeJavaServletBodyWithCharset(cs, rawBody)
	req, visible, parseErr := decodeHTTPTriggerRequestDecoded(decodedBody, true, api.effectiveMaxBodySize())
	if parseErr != nil {
		writeHTTPTriggerOtherError(w, visible, parseErr)
		return
	}

	var (
		permID  int32
		permErr error
	)
	if req.hasPermissionID {
		permID, permErr = parseJavaPermissionIDNode(req.jsonObj)
	}
	callOpts := ContractCallOptions{
		CallValue:               req.callValue,
		TokenID:                 req.tokenID,
		CallTokenValue:          req.callTokenValue,
		FeeLimit:                req.feeLimit,
		InvalidOwnerAddress:     !req.ownerValid,
		NonEmptyContractAddress: req.nonEmptyContract,
		HasRawOwnerAddress:      req.hasOwner,
		RawOwnerAddress:         req.rawOwner,
	}
	if permErr == nil {
		callOpts.PermissionID = permID
	}
	tx, triggerResult, err := api.backend.BuildTriggerContractTransactionWithOptionsContext(r.Context(), req.owner, req.contract, req.data, req.feeLimit, callOpts)

	var infraErr *ContractInfraError
	isRevert := !errors.As(err, &infraErr) && ((triggerResult != nil && triggerResult.Reverted) || errors.Is(err, vm.ErrExecutionReverted))
	if err == nil || isRevert {
		if req.hasPermissionID && permErr != nil {
			writeHTTPTriggerOtherErrorWithResult(w, req.visible, permErr, triggerResult)
			return
		}
		resultField := map[string]interface{}{
			"result": true,
		}
		if isRevert {
			msg := "REVERT opcode executed"
			if triggerResult != nil && triggerResult.RuntimeError != "" {
				msg = triggerResult.RuntimeError
			}
			resultField["message"] = formatHTTPResultMessage(msg, req.visible)
		}
		resp := map[string]interface{}{
			"result": resultField,
		}
		if tx != nil {
			txOut := tx
			if permID > 0 && txOut.GetRawData() != nil && len(txOut.RawData.Contract) > 0 && txOut.RawData.Contract[0].PermissionId == 0 {
				txOut = proto.Clone(txOut).(*corepb.Transaction)
				txOut.RawData.Contract[0].PermissionId = permID
			}
			txResult := responseTronJSON(w).withVisible(req.visible).marshalMessage(txOut.ProtoReflect())
			addTxComputedFields(txResult, txOut.ProtoReflect())
			// Match java-tron Util.java:241-250: always include visible flag.
			txResult["visible"] = req.visible
			resp["transaction"] = txResult
		}
		if triggerResult != nil {
			populateHTTPTriggerResultFields(w, resp, triggerResult, req.visible)
		}
		jsonData, _ := json.Marshal(resp)
		writeJavaServletJSON(w, jsonData)
		return
	}

	errCode := httpConstantCallErrorCode(err)
	errMsg := formatHTTPTriggerErrorMessage(err)
	if errCode == "OTHER_ERROR" {
		errMsg = strings.ReplaceAll(errMsg, `"`, `'`)
	}
	resultField := map[string]interface{}{
		"code":    errCode,
		"message": formatHTTPResultMessage(errMsg, req.visible),
	}
	resp := map[string]interface{}{
		"result": resultField,
	}

	jsonData, _ := json.Marshal(resp)
	writeJavaServletJSON(w, jsonData)
}

func (api *API) estimateEnergy(w http.ResponseWriter, r *http.Request) {
	api.handleEstimateEnergy(w, r, nil)
}

func marshalJSONStringNoEscape(s string) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'})
}

func writeEstimateEnergyJSON(w http.ResponseWriter, ok bool, energy int64, errCode, errMsg string, visible bool) {
	// Match java-tron EstimateEnergyServlet.java:78 -> JsonFormat.printToString:
	// emits ": " after field names, "," between sibling fields, and no HTML escaping.
	var sb strings.Builder
	sb.WriteString(`{"result": {`)
	if ok {
		sb.WriteString(`"result": true}`)
		if energy != 0 {
			sb.WriteString(`,"energy_required": `)
			sb.WriteString(strconv.FormatInt(energy, 10))
		}
	} else {
		sb.WriteString(`"code": `)
		sb.Write(marshalJSONStringNoEscape(errCode))
		sb.WriteString(`,"message": `)
		sb.Write(marshalJSONStringNoEscape(formatHTTPResultMessage(errMsg, visible)))
		sb.WriteByte('}')
	}
	sb.WriteByte('}')
	writeJavaServletJSON(w, []byte(sb.String()))
}

func (api *API) handleEstimateEnergy(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	if r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json;charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	cs, csErr := resolveJavaServletCharset(r)
	if csErr != nil {
		writeEstimateEnergyJSON(w, false, 0, "OTHER_ERROR", formatHTTPExceptionMessage(csErr), false)
		return
	}
	rawBody, err := api.readLimitedBody(r)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	decodedBody := decodeJavaServletBodyWithCharset(cs, rawBody)
	// Match java-tron EstimateEnergyServlet.java:38-82: Jackson parse +
	// Util.getVisiblePost + Util.validateParameter + JsonFormat.merge +
	// Util.parseMethod, ignoring fee_limit & Permission_id values, and emitting
	// HTTP 200 OTHER_ERROR envelope (without default "result":false) on errors.
	req, visible, parseErr := decodeHTTPTriggerRequestDecoded(decodedBody, false, api.effectiveMaxBodySize())
	if parseErr != nil {
		writeEstimateEnergyJSON(w, false, 0, "OTHER_ERROR", formatHTTPExceptionMessage(parseErr), visible)
		return
	}

	callOpts := ContractCallOptions{
		CallValue:               req.callValue,
		TokenID:                 req.tokenID,
		CallTokenValue:          req.callTokenValue,
		InvalidOwnerAddress:     !req.ownerValid,
		NonEmptyContractAddress: req.nonEmptyContract,
		HasRawOwnerAddress:      req.hasOwner,
		RawOwnerAddress:         req.rawOwner,
	}
	var energy int64
	if boundFn == nil {
		energy, err = api.backend.EstimateEnergyWithOptionsContext(r.Context(), req.owner, req.contract, req.data, callOpts)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		energy, err = api.backend.EstimateEnergyWithOptionsAtContext(r.Context(), req.owner, req.contract, req.data, callOpts, blockNum)
		if isPrunedHistoryError(err) {
			writeBackendError(w, err)
			return
		}
	}
	if err == nil {
		writeEstimateEnergyJSON(w, true, energy, "", "", req.visible)
		return
	}
	errCode := httpEstimateEnergyErrorCode(err)
	errMsg := FormatEstimateEnergyErrorMessage(err)
	if errCode == "OTHER_ERROR" {
		errMsg = strings.ReplaceAll(errMsg, `"`, `'`)
	}
	writeEstimateEnergyJSON(w, false, 0, errCode, errMsg, req.visible)
}

func formatHTTPResultMessage(msg string, visible bool) string {
	if visible {
		return msg
	}
	return hex.EncodeToString([]byte(msg))
}

const maxJavaJSONIntValueLen = 64

func utf16CodeUnitLen(s string) int {
	n := 0
	for _, r := range s {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}

func parseJavaFeeLimitString(s string) (int64, error) {
	if utf16CodeUnitLen(s) > maxJavaJSONIntValueLen {
		return 0, errors.New("invalid integer field")
	}
	if s == "" || strings.EqualFold(s, "null") {
		return 0, nil
	}
	if strings.ContainsRune(s, ',') {
		s = strings.ReplaceAll(s, ",", "")
		if s == "" {
			return 0, errors.New("invalid integer field")
		}
	}
	var norm strings.Builder
	norm.Grow(len(s))
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
			norm.WriteByte(byte(r))
		case r == '+' || r == '-' || r == '.' || r == 'e' || r == 'E':
			norm.WriteByte(byte(r))
		default:
			d, ok := javaDecimalDigit(r)
			if !ok {
				return 0, errors.New("invalid integer field")
			}
			norm.WriteByte(byte('0' + d))
		}
	}
	ascii := norm.String()
	// Strict Java BigDecimal(String) decimal grammar:
	// [+-]? (digits ('.' digits?)? | '.' digits) ([eE] [+-]? digits)?
	i := 0
	if ascii[i] == '+' || ascii[i] == '-' {
		i++
	}
	intDigits := 0
	fracDigits := 0
	nonZero := false
	for i < len(ascii) && ascii[i] >= '0' && ascii[i] <= '9' {
		if ascii[i] != '0' {
			nonZero = true
		}
		intDigits++
		i++
	}
	if i < len(ascii) && ascii[i] == '.' {
		i++
		for i < len(ascii) && ascii[i] >= '0' && ascii[i] <= '9' {
			if ascii[i] != '0' {
				nonZero = true
			}
			fracDigits++
			i++
		}
	}
	if intDigits == 0 && fracDigits == 0 {
		return 0, errors.New("invalid integer field")
	}
	var expVal int64
	if i < len(ascii) && (ascii[i] == 'e' || ascii[i] == 'E') {
		i++
		expNeg := false
		if i < len(ascii) && (ascii[i] == '+' || ascii[i] == '-') {
			expNeg = ascii[i] == '-'
			i++
		}
		expDigits := 0
		expLimit := int64(math.MaxInt32)
		if expNeg {
			expLimit = -int64(math.MinInt32)
		}
		for i < len(ascii) && ascii[i] >= '0' && ascii[i] <= '9' {
			expDigits++
			expVal = expVal*10 + int64(ascii[i]-'0')
			if expVal > expLimit {
				return 0, errors.New("invalid integer field")
			}
			i++
		}
		if expDigits == 0 {
			return 0, errors.New("invalid integer field")
		}
		if expNeg {
			expVal = -expVal
		}
	}
	if i != len(ascii) {
		return 0, errors.New("invalid integer field")
	}
	// Mirror Java BigDecimal.checkScale(fracDigits - expVal) even when !nonZero
	// so e.g. "0e2147483648" and "0e-2147483648" are rejected.
	scale := int64(fracDigits) - expVal
	if scale < math.MinInt32 || scale > math.MaxInt32 {
		return 0, errors.New("invalid integer field")
	}
	if !nonZero {
		return 0, nil
	}
	// With UTF-16 length <= 64, any non-zero decimal with |exp| > 100 either
	// overflows int64 or has magnitude < 1 (cannot be an exact int64).
	if expVal < -100 || expVal > 100 {
		return 0, errors.New("invalid integer field")
	}
	rat, ok := new(big.Rat).SetString(ascii)
	if !ok || !rat.IsInt() {
		return 0, errors.New("invalid integer field")
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, errors.New("invalid integer field")
	}
	return num.Int64(), nil
}

// javaDecimalDigit returns the base-10 value of any BMP ASCII or Unicode Nd
// digit (matching Java Character.digit(char, 10) used by Integer.parseInt,
// which iterates UTF-16 char values and rejects supplementary-plane digits).
func javaDecimalDigit(r rune) (int, bool) {
	if r >= '0' && r <= '9' {
		return int(r - '0'), true
	}
	if r > 0xFFFF || !unicode.IsDigit(r) {
		return 0, false
	}
	ru := uint16(r)
	for _, rng := range unicode.Digit.R16 {
		if ru < rng.Lo {
			break
		}
		if ru <= rng.Hi && rng.Stride == 1 {
			return int((ru - rng.Lo) % 10), true
		}
	}
	return 0, false
}

// parseJavaInt32 mirrors java.lang.Integer.parseInt(s, 10): supports optional
// leading '+' or '-', leading zeros, "-0", full int32 range [-2147483648, 2147483647],
// and BMP Unicode Nd decimal digits; rejects empty strings, whitespace, floats,
// supplementary-plane digits, and overflow.
func parseJavaInt32(s string) (int32, error) {
	if s == "" {
		return 0, errors.New("invalid Permission_id")
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, errors.New("invalid Permission_id")
	}
	limit := int64(-math.MaxInt32)
	if neg {
		limit = math.MinInt32
	}
	var acc int64
	for _, r := range s[i:] {
		d, ok := javaDecimalDigit(r)
		if !ok {
			return 0, errors.New("invalid Permission_id")
		}
		acc = acc*10 - int64(d)
		if acc < limit {
			return 0, errors.New("invalid Permission_id")
		}
	}
	if neg {
		return int32(acc), nil
	}
	return int32(-acc), nil
}

const (
	maxJavaJSONDepth     = 20      // java-tron Constant.MAX_NESTING_DEPTH
	maxJavaJSONTokens    = 100_000 // java-tron Constant.MAX_JSON_TOKEN_COUNT
	maxJavaJSONIntTokLen = 256     // java-tron JsonFormat.MAX_INTEGER_TOKEN_LENGTH
)

type javaHTTPException struct {
	className string
	msg       string
	business  bool // true => Util.BUSINESS_ERROR_TYPES (exposed verbatim by Util.processError)
}

func newJavaHTTPException(className, msg string, business bool) *javaHTTPException {
	return &javaHTTPException{className: className, msg: msg, business: business}
}

func (e *javaHTTPException) Error() string {
	return e.msg
}

func (e *javaHTTPException) formatForTriggerServlet() string {
	sanitized := strings.ReplaceAll(e.msg, `"`, `'`)
	if e.className != "" {
		return "class " + e.className + " : " + sanitized
	}
	return sanitized
}

func formatHTTPExceptionMessage(err error) string {
	if err == nil {
		return "invalid request"
	}
	var jhe *javaHTTPException
	if errors.As(err, &jhe) {
		return jhe.formatForTriggerServlet()
	}
	msg := strings.ReplaceAll(err.Error(), `"`, `'`)
	if msg == "" {
		return "invalid request"
	}
	return msg
}

// writeHTTPProcessError mirrors java-tron Util.processError / Util.clientMessage
// (Util.java:86,94-106,165-182,648-651): only audited business exception types
// expose their message; all other / internal errors collapse to lowercase
// "internal server error".
func writeHTTPProcessError(w http.ResponseWriter, err error) {
	msg := "internal server error"
	if err != nil {
		var jhe *javaHTTPException
		var cve *ContractValidateError
		var cee *ContractExeError
		switch {
		case errors.As(err, &jhe):
			if jhe.className == "java.io.UnsupportedEncodingException" {
				msg = "unsupported charset in Content-Type"
			} else if jhe.business && strings.TrimSpace(jhe.msg) != "" {
				msg = jhe.msg
			}
		case errors.As(err, &cve):
			if s := strings.TrimSpace(cve.Error()); s != "" {
				msg = s
			}
		case errors.As(err, &cee):
			if s := strings.TrimSpace(cee.Error()); s != "" {
				msg = s
			}
		}
	}
	data, _ := json.Marshal(map[string]string{"Error": msg})
	writeJavaServletJSON(w, data)
}

func isHexByte(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

func isBCHexIgnored(c byte) bool {
	return c == '\n' || c == '\r' || c == '\t' || c == ' '
}

// javaFromHexString mirrors java-tron ByteArray.fromHexString (ByteArray.java:46-57)
// backed by Bouncy Castle Hex.decode / HexEncoder.decode (HexEncoder.java:101-105,183-225).
func javaFromHexString(s string) ([]byte, error) {
	return javaFromHexStringUTF16(utf16.Encode([]rune(s)))
}

// javaFromHexStringUTF16 operates on exact Java UTF-16 code units: strips only
// lowercase "0x", left-pads odd UTF-16 length with '0', ignores ASCII whitespace
// (' ', '\t', '\r', '\n'), rejects any code unit >= 128 with Java's exact
// ArrayIndexOutOfBoundsException detail, and preserves Bouncy Castle's trailing
// whitespace boundary read.
func javaFromHexStringUTF16(units []uint16) ([]byte, error) {
	if len(units) >= 2 && units[0] == '0' && units[1] == 'x' {
		units = units[2:]
	}
	if len(units)%2 != 0 {
		padded := make([]uint16, len(units)+1)
		padded[0] = '0'
		copy(padded[1:], units)
		units = padded
	}
	end := len(units)
	for end > 0 && units[end-1] < 128 && isBCHexIgnored(byte(units[end-1])) {
		end--
	}
	if end == 0 {
		return nil, nil
	}
	out := make([]byte, 0, end/2)
	i := 0
	for i < end {
		for i < end && units[i] < 128 && isBCHexIgnored(byte(units[i])) {
			i++
		}
		if i >= end {
			break
		}
		c1 := units[i]
		i++
		if c1 >= 128 {
			return nil, fmt.Errorf("exception decoding Hex string: Index %d out of bounds for length 128", c1)
		}
		b1, ok1 := hexNibble(byte(c1))
		for i < end && units[i] < 128 && isBCHexIgnored(byte(units[i])) {
			i++
		}
		// Match Bouncy Castle HexEncoder.decode (HexEncoder.java:193-225):
		// even when i == end, BC still reads units[i] from the original string when
		// trailing whitespace existed (end < len(units)), so trailing whitespace
		// fails with "invalid characters encountered in Hex string" instead of
		// StringIndexOutOfBoundsException.
		if i >= len(units) {
			return nil, fmt.Errorf("exception decoding Hex string: String index out of range: %d", i)
		}
		c2 := units[i]
		i++
		if c2 >= 128 {
			return nil, fmt.Errorf("exception decoding Hex string: Index %d out of bounds for length 128", c2)
		}
		b2, ok2 := hexNibble(byte(c2))
		if !ok1 || !ok2 {
			return nil, errors.New("exception decoding Hex string: invalid characters encountered in Hex string")
		}
		out = append(out, (b1<<4)|b2)
	}
	return out, nil
}

// decodeUTF16JavaUTF8 converts UTF-16 code units into a UTF-8 Go string matching
// Java new String(s.getBytes(UTF_8), UTF_8) / JsonFormat.replaceMalformedSurrogates:
// valid surrogate pairs decode to supplementary runes; lone surrogates map to '?'.
func decodeUTF16JavaUTF8(units []uint16) string {
	var sb strings.Builder
	sb.Grow(len(units))
	for i := 0; i < len(units); i++ {
		u := units[i]
		if u >= 0xD800 && u <= 0xDBFF && i+1 < len(units) && units[i+1] >= 0xDC00 && units[i+1] <= 0xDFFF {
			sb.WriteRune(utf16.DecodeRune(rune(u), rune(units[i+1])))
			i++
			continue
		}
		if u >= 0xD800 && u <= 0xDFFF {
			sb.WriteByte('?')
			continue
		}
		sb.WriteRune(rune(u))
	}
	return sb.String()
}

// ── Pass 1: Jackson-compatible JSONObject parser (java-tron JSON.java:28-111) ─

type javaJSONKind uint8

const (
	jNull javaJSONKind = iota
	jBool
	jNumber
	jString
	jArray
	jObject
)

type javaJSONNode struct {
	kind       javaJSONKind
	raw        []byte
	str        string
	utf16Units []uint16 // populated only when str contained unpaired UTF-16 surrogates
	decimalStr string   // Jackson USE_BIG_DECIMAL_FOR_FLOATS normalized representation
	boolVal    bool
	intVal     int64
	isInt64    bool
	isInt32    bool
	elems      []*javaJSONNode
	order      []string
	fields     map[string]*javaJSONNode
}

func (n *javaJSONNode) getJavaString(key string) (string, bool) {
	if n == nil || n.kind != jObject {
		return "", false
	}
	child, ok := n.fields[key]
	if !ok || child == nil {
		return "", false
	}
	return child.asJavaString()
}

func (n *javaJSONNode) getJavaUTF16(key string) ([]uint16, bool) {
	if n == nil || n.kind != jObject {
		return nil, false
	}
	child, ok := n.fields[key]
	if !ok || child == nil {
		return nil, false
	}
	return child.asJavaUTF16()
}

func (n *javaJSONNode) asJavaUTF16() ([]uint16, bool) {
	if n == nil || n.kind == jNull {
		return nil, false
	}
	if n.kind == jString && n.utf16Units != nil {
		return n.utf16Units, true
	}
	s, ok := n.asJavaString()
	if !ok {
		return nil, false
	}
	return utf16.Encode([]rune(s)), true
}

func (n *javaJSONNode) asJavaString() (string, bool) {
	if n == nil || n.kind == jNull {
		return "", false
	}
	switch n.kind {
	case jString:
		return n.str, true
	case jBool:
		if n.boolVal {
			return "true", true
		}
		return "false", true
	case jNumber:
		return n.canonicalNumberText(), true
	case jArray, jObject:
		var sb strings.Builder
		n.writeCompactJSON(&sb)
		return sb.String(), true
	default:
		return "", false
	}
}

func (n *javaJSONNode) canonicalNumberText() string {
	if n.decimalStr != "" {
		return n.decimalStr
	}
	if n.isInt64 {
		return strconv.FormatInt(n.intVal, 10)
	}
	s := string(n.raw)
	if strings.HasPrefix(s, "+") {
		s = s[1:]
	}
	// Match Java BigInteger.toString() for bare integer tokens that exceed int64
	// (e.g., stripping leading zeros before applying Java's 64-char length bound).
	if !strings.ContainsAny(s, ".eE") {
		neg := strings.HasPrefix(s, "-")
		digits := s
		if neg {
			digits = s[1:]
		}
		digits = strings.TrimLeft(digits, "0")
		if digits == "" {
			return "0"
		}
		if neg {
			return "-" + digits
		}
		return digits
	}
	return s
}

func writeCompactJSONString(sb *strings.Builder, s string) {
	sb.WriteByte('"')
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			switch b {
			case '"':
				sb.WriteString(`\"`)
			case '\\':
				sb.WriteString(`\\`)
			case '\b':
				sb.WriteString(`\b`)
			case '\f':
				sb.WriteString(`\f`)
			case '\n':
				sb.WriteString(`\n`)
			case '\r':
				sb.WriteString(`\r`)
			case '\t':
				sb.WriteString(`\t`)
			default:
				if b < 0x20 {
					// Match Jackson default JsonWriteFeature.WRITE_HEX_UPPER_CASE.
					fmt.Fprintf(sb, `\u%04X`, b)
				} else {
					sb.WriteByte(b)
				}
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		sb.WriteRune(r)
		i += size
	}
	sb.WriteByte('"')
}

// encodeJavaObjectKey encodes a parsed field name into a map key that preserves
// exact Java UTF-16 identity: valid UTF-8 strings pass through unchanged, while
// lone UTF-16 surrogates are stored as 3-byte WTF-8 sequences (0xED 0xA0..0xBF
// 0x80..0xBF) that can never collide with '?' or with each other.
func encodeJavaObjectKey(s string, u16 []uint16) string {
	if u16 == nil {
		return s
	}
	var buf []byte
	for i := 0; i < len(u16); i++ {
		u := u16[i]
		if u >= 0xD800 && u <= 0xDBFF && i+1 < len(u16) && u16[i+1] >= 0xDC00 && u16[i+1] <= 0xDFFF {
			buf = utf8.AppendRune(buf, utf16.DecodeRune(rune(u), rune(u16[i+1])))
			i++
			continue
		}
		if u >= 0xD800 && u <= 0xDFFF {
			buf = append(buf, 0xED, byte(0xA0|((u>>6)&0x3F)), byte(0x80|(u&0x3F)))
			continue
		}
		buf = utf8.AppendRune(buf, rune(u))
	}
	return string(buf)
}

// decodeWTF8ObjectKey converts an encodeJavaObjectKey key into Java's UTF-8
// output representation, turning any preserved 3-byte lone surrogate into '?'.
func decodeWTF8ObjectKey(k string) string {
	if utf8.ValidString(k) {
		return k
	}
	var sb strings.Builder
	sb.Grow(len(k))
	for i := 0; i < len(k); {
		if k[i] == 0xED && i+2 < len(k) && k[i+1] >= 0xA0 && k[i+1] <= 0xBF && k[i+2] >= 0x80 && k[i+2] <= 0xBF {
			sb.WriteByte('?')
			i += 3
			continue
		}
		r, sz := utf8.DecodeRuneInString(k[i:])
		sb.WriteRune(r)
		i += sz
	}
	return sb.String()
}

func writeCompactJSONUTF16String(sb *strings.Builder, units []uint16) {
	sb.WriteByte('"')
	for i := 0; i < len(units); i++ {
		u := units[i]
		if u < utf8.RuneSelf {
			switch u {
			case '"':
				sb.WriteString(`\"`)
			case '\\':
				sb.WriteString(`\\`)
			case '\b':
				sb.WriteString(`\b`)
			case '\f':
				sb.WriteString(`\f`)
			case '\n':
				sb.WriteString(`\n`)
			case '\r':
				sb.WriteString(`\r`)
			case '\t':
				sb.WriteString(`\t`)
			default:
				if u < 0x20 {
					fmt.Fprintf(sb, `\u%04X`, u)
				} else {
					sb.WriteByte(byte(u))
				}
			}
			continue
		}
		if u >= 0xD800 && u <= 0xDBFF && i+1 < len(units) && units[i+1] >= 0xDC00 && units[i+1] <= 0xDFFF {
			sb.WriteRune(utf16.DecodeRune(rune(u), rune(units[i+1])))
			i++
			continue
		}
		if u >= 0xD800 && u <= 0xDFFF {
			fmt.Fprintf(sb, `\u%04X`, u)
			continue
		}
		sb.WriteRune(rune(u))
	}
	sb.WriteByte('"')
}

// stringifiedJSONBytes returns a jString node's text as UTF-8 bytes while
// preserving any unpaired UTF-16 surrogates as JSON \uXXXX escapes so nested
// stringified-container parsing retains original surrogate code units (P2-R21-04).
func (n *javaJSONNode) stringifiedJSONBytes() []byte {
	if n.utf16Units == nil {
		return []byte(n.str)
	}
	var sb strings.Builder
	sb.Grow(len(n.str) + 8)
	for i := 0; i < len(n.utf16Units); i++ {
		u := n.utf16Units[i]
		if u >= 0xD800 && u <= 0xDBFF && i+1 < len(n.utf16Units) && n.utf16Units[i+1] >= 0xDC00 && n.utf16Units[i+1] <= 0xDFFF {
			sb.WriteRune(utf16.DecodeRune(rune(u), rune(n.utf16Units[i+1])))
			i++
			continue
		}
		if u >= 0xD800 && u <= 0xDFFF {
			fmt.Fprintf(&sb, `\u%04X`, u)
			continue
		}
		sb.WriteRune(rune(u))
	}
	return []byte(sb.String())
}

func (n *javaJSONNode) writeCompactJSON(sb *strings.Builder) {
	if n == nil {
		sb.WriteString("null")
		return
	}
	switch n.kind {
	case jNull:
		sb.WriteString("null")
	case jBool:
		if n.boolVal {
			sb.WriteString("true")
		} else {
			sb.WriteString("false")
		}
	case jNumber:
		sb.WriteString(n.canonicalNumberText())
	case jString:
		if n.utf16Units != nil {
			writeCompactJSONUTF16String(sb, n.utf16Units)
		} else {
			writeCompactJSONString(sb, n.str)
		}
	case jArray:
		sb.WriteByte('[')
		for i, el := range n.elems {
			if i > 0 {
				sb.WriteByte(',')
			}
			el.writeCompactJSON(sb)
		}
		sb.WriteByte(']')
	case jObject:
		sb.WriteByte('{')
		for i, k := range n.order {
			if i > 0 {
				sb.WriteByte(',')
			}
			writeCompactJSONString(sb, decodeWTF8ObjectKey(k))
			sb.WriteByte(':')
			n.fields[k].writeCompactJSON(sb)
		}
		sb.WriteByte('}')
	}
}

func (n *javaJSONNode) setField(key string, val *javaJSONNode) {
	if n.fields == nil {
		n.fields = make(map[string]*javaJSONNode)
	}
	if _, exists := n.fields[key]; !exists {
		n.order = append(n.order, key)
	}
	n.fields[key] = val
}

func (n *javaJSONNode) deleteField(key string) {
	if n == nil || n.fields == nil {
		return
	}
	if _, exists := n.fields[key]; !exists {
		return
	}
	delete(n.fields, key)
	for i, k := range n.order {
		if k == key {
			n.order = append(n.order[:i], n.order[i+1:]...)
			break
		}
	}
}

func (n *javaJSONNode) getJavaVisible() bool {
	s, ok := n.getJavaString("visible")
	return ok && strings.EqualFold(s, "true")
}

type javaJacksonParser struct {
	src    []byte
	pos    int
	tokens int

	// Lazily computed UTF-16 code-unit metrics so Jackson >0x8000 / 4,000-char
	// buffer-boundary checks run in O(N) total across any number of long decimals.
	totalU16Computed bool
	totalU16         int
	u16ScanBytePos   int
	u16ScanUnits     int
}

func utf16CodeUnitLenBytes(b []byte) int {
	n := 0
	for i := 0; i < len(b); {
		if b[i] < utf8.RuneSelf {
			n++
			i++
			continue
		}
		r, sz := utf8.DecodeRune(b[i:])
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
		i += sz
	}
	return n
}

func (p *javaJacksonParser) totalUTF16Len() int {
	if !p.totalU16Computed {
		p.totalU16 = utf16CodeUnitLenBytes(p.src)
		p.totalU16Computed = true
	}
	return p.totalU16
}

func (p *javaJacksonParser) utf16OffsetAt(bytePos int) int {
	if bytePos < p.u16ScanBytePos {
		return utf16CodeUnitLenBytes(p.src[:bytePos])
	}
	if bytePos > p.u16ScanBytePos {
		p.u16ScanUnits += utf16CodeUnitLenBytes(p.src[p.u16ScanBytePos:bytePos])
		p.u16ScanBytePos = bytePos
	}
	return p.u16ScanUnits
}

func invalidJSONBodyErr() error {
	return newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException", "INVALID JSON body", true)
}

func (p *javaJacksonParser) addToken() error {
	p.tokens++
	if p.tokens > maxJavaJSONTokens {
		return invalidJSONBodyErr()
	}
	return nil
}

func (p *javaJacksonParser) skipWSAndComments() error {
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ' ', '\t', '\r', '\n':
			p.pos++
		case '/':
			if p.pos+1 >= len(p.src) {
				return nil
			}
			if p.src[p.pos+1] == '/' {
				p.pos += 2
				for p.pos < len(p.src) && p.src[p.pos] != '\n' {
					c := p.src[p.pos]
					if c < 0x20 && c != '\t' && c != '\r' {
						return invalidJSONBodyErr()
					}
					p.pos++
				}
			} else if p.src[p.pos+1] == '*' {
				p.pos += 2
				closed := false
				for p.pos+1 < len(p.src) {
					if p.src[p.pos] == '*' && p.src[p.pos+1] == '/' {
						p.pos += 2
						closed = true
						break
					}
					c := p.src[p.pos]
					if c < 0x20 && c != '\t' && c != '\n' && c != '\r' {
						return invalidJSONBodyErr()
					}
					p.pos++
				}
				if !closed {
					return invalidJSONBodyErr()
				}
			} else {
				return nil
			}
		default:
			return nil
		}
	}
	return nil
}

func (p *javaJacksonParser) parseHex4() (rune, error) {
	if p.pos+4 > len(p.src) {
		return 0, invalidJSONBodyErr()
	}
	var v rune
	for i := 0; i < 4; i++ {
		nib, ok := hexNibble(p.src[p.pos+i])
		if !ok {
			return 0, invalidJSONBodyErr()
		}
		v = (v << 4) | rune(nib)
	}
	p.pos += 4
	return v, nil
}

func (p *javaJacksonParser) parseQuotedString(quote byte) (string, []byte, []uint16, error) {
	start := p.pos
	if p.pos >= len(p.src) || p.src[p.pos] != quote {
		return "", nil, nil, invalidJSONBodyErr()
	}
	p.pos++
	var sb strings.Builder
	var u16 []uint16
	appendByte := func(b byte) {
		sb.WriteByte(b)
		if u16 != nil {
			u16 = append(u16, uint16(b))
		}
	}
	appendRune := func(r rune) {
		sb.WriteRune(r)
		if u16 != nil {
			u16 = append(u16, utf16.Encode([]rune{r})...)
		}
	}
	appendLoneSurrogate := func(code uint16) {
		if u16 == nil {
			u16 = utf16.Encode([]rune(sb.String()))
		}
		u16 = append(u16, code)
		// Match Java String.getBytes(UTF_8) (Util.java:581-589): unpaired
		// UTF-16 surrogates encode to '?' (0x3f) when converted to UTF-8,
		// while u16 preserves the raw UTF-16 code unit for non-visible hex decoding.
		sb.WriteByte('?')
	}
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == quote {
			p.pos++
			return sb.String(), p.src[start:p.pos], u16, nil
		}
		if c == '\\' {
			p.pos++
			if p.pos >= len(p.src) {
				return "", nil, nil, invalidJSONBodyErr()
			}
			esc := p.src[p.pos]
			p.pos++
			switch esc {
			case '"', '\'', '\\', '/':
				appendByte(esc)
			case 'b':
				appendByte('\b')
			case 'f':
				appendByte('\f')
			case 'n':
				appendByte('\n')
			case 'r':
				appendByte('\r')
			case 't':
				appendByte('\t')
			case 'u':
				r1, err := p.parseHex4()
				if err != nil {
					return "", nil, nil, err
				}
				if r1 >= 0xD800 && r1 <= 0xDBFF && p.pos+2 <= len(p.src) && p.src[p.pos] == '\\' && p.src[p.pos+1] == 'u' {
					save := p.pos
					p.pos += 2
					r2, err2 := p.parseHex4()
					if err2 != nil {
						return "", nil, nil, err2
					}
					if r2 >= 0xDC00 && r2 <= 0xDFFF {
						appendRune(utf16.DecodeRune(r1, r2))
					} else {
						p.pos = save
						appendLoneSurrogate(uint16(r1))
					}
				} else if utf16.IsSurrogate(r1) {
					appendLoneSurrogate(uint16(r1))
				} else {
					appendRune(r1)
				}
			default:
				return "", nil, nil, invalidJSONBodyErr()
			}
			continue
		}
		r, size := utf8.DecodeRune(p.src[p.pos:])
		appendRune(r)
		p.pos += size
	}
	return "", nil, nil, invalidJSONBodyErr()
}

// isJacksonUnquotedASCIIByte mirrors Jackson CharTypes.sInputCodesJsNames
// (CharTypes.java:76-95) for ASCII bytes permitted in unquoted JSON field names.
func isJacksonUnquotedASCIIByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
		c == '_' || c == '$' || c == '@' || c == '#' || c == '*' || c == '-' || c == '+' || c == 0x7f
}

// java17ExcludedBMPIdentifierRanges lists the exact 141 BMP code points
// added to Unicode after Unicode 13.0 (Java 17) that Go's newer Unicode table
// classifies as identifier characters (L/Sc/Pc/Nd/Nl/Mn/Mc/Cf).
var java17ExcludedBMPIdentifierRanges = [][2]uint16{
	{0x0870, 0x0887}, {0x0889, 0x0891}, {0x0897, 0x089F}, {0x08B5, 0x08B5},
	{0x08C8, 0x08D2}, {0x0C3C, 0x0C3C}, {0x0C5C, 0x0C5D}, {0x0CDC, 0x0CDD},
	{0x0CF3, 0x0CF3}, {0x0ECE, 0x0ECE}, {0x170D, 0x170D}, {0x1715, 0x1715},
	{0x171F, 0x171F}, {0x180F, 0x180F}, {0x1AC1, 0x1ADD}, {0x1AE0, 0x1AEB},
	{0x1B4C, 0x1B4C}, {0x1C89, 0x1C8A}, {0x1DFA, 0x1DFA}, {0x20C0, 0x20C1},
	{0x2C2F, 0x2C2F}, {0x2C5F, 0x2C5F}, {0x9FFD, 0x9FFF}, {0xA7C0, 0xA7C1},
	{0xA7CB, 0xA7DC}, {0xA7F1, 0xA7F4},
}

func isExcludedByJava17BMP(u uint16) bool {
	lo, hi := 0, len(java17ExcludedBMPIdentifierRanges)-1
	for lo <= hi {
		mid := (lo + hi) / 2
		rg := java17ExcludedBMPIdentifierRanges[mid]
		if u < rg[0] {
			hi = mid - 1
		} else if u > rg[1] {
			lo = mid + 1
		} else {
			return true
		}
	}
	return false
}

// isJavaIdentifierPartNonASCII mirrors Java 17 Character.isJavaIdentifierPart(char)
// for non-ASCII BMP code points (Jackson ReaderBasedJsonParser.java:1912-1935
// scans UTF-16 chars, so supplementary runes r > 0xFFFF are rejected).
func isJavaIdentifierPartNonASCII(r rune) bool {
	if r > 0xFFFF || isExcludedByJava17BMP(uint16(r)) {
		return false
	}
	return (r >= 0x0080 && r <= 0x009F) ||
		unicode.In(r, unicode.L, unicode.Sc, unicode.Pc, unicode.Nd, unicode.Nl, unicode.Mn, unicode.Mc, unicode.Cf)
}

func (p *javaJacksonParser) consumeJacksonUnquotedNameRune() (int, bool) {
	if p.pos >= len(p.src) {
		return 0, false
	}
	c := p.src[p.pos]
	if c < utf8.RuneSelf {
		if isJacksonUnquotedASCIIByte(c) {
			return 1, true
		}
		return 0, false
	}
	r, size := utf8.DecodeRune(p.src[p.pos:])
	if r == utf8.RuneError && size == 1 {
		return 0, false
	}
	if isJavaIdentifierPartNonASCII(r) {
		return size, true
	}
	return 0, false
}

const (
	maxJacksonNameLen   = 50000 // Jackson StreamReadConstraints.DEFAULT_MAX_NAME_LEN
	maxJacksonNumberLen = 1000  // Jackson StreamReadConstraints.DEFAULT_MAX_NUM_LEN
)

func (p *javaJacksonParser) parseFieldName() (string, error) {
	if err := p.addToken(); err != nil {
		return "", err
	}
	if p.pos >= len(p.src) {
		return "", invalidJSONBodyErr()
	}
	c := p.src[p.pos]
	if c == '"' || c == '\'' {
		s, _, u16, err := p.parseQuotedString(c)
		if err != nil {
			return "", err
		}
		nameUnits := len(u16)
		if u16 == nil {
			nameUnits = utf16CodeUnitLen(s)
		}
		if nameUnits > maxJacksonNameLen {
			return "", invalidJSONBodyErr()
		}
		return encodeJavaObjectKey(s, u16), nil
	}
	// Jackson ALLOW_UNQUOTED_FIELD_NAMES (JSON.java:31, ReaderBasedJsonParser.java:1912-1935,
	// CharTypes.java:76-95).
	if size, ok := p.consumeJacksonUnquotedNameRune(); ok {
		start := p.pos
		p.pos += size
		units := 1
		for p.pos < len(p.src) {
			sz, ok := p.consumeJacksonUnquotedNameRune()
			if !ok {
				break
			}
			p.pos += sz
			units++
			if units > maxJacksonNameLen {
				return "", invalidJSONBodyErr()
			}
		}
		return string(p.src[start:p.pos]), nil
	}
	return "", invalidJSONBodyErr()
}

// formatJavaNormalizedBigDecimal mirrors Jackson BigDecimalParser (switching to
// FastBigDecimalParser when ReaderBasedJsonParser's normalized token length >= 500,
// after stripping leading '+' and redundant leading integer zeros) +
// BaseNodeDeserializer._fromBigDecimal (calling BigDecimal.stripTrailingZeros() and
// falling back to the unstripped BigDecimal on ArithmeticException scale underflow,
// then BigDecimal.toString()).
func formatJavaNormalizedBigDecimal(normLen int, neg bool, intPart, fracPart []byte, hasExp, expNeg bool, expPart []byte) (string, error) {
	var exp int64
	if hasExp {
		trimmedExp := strings.TrimLeft(string(expPart), "0")
		if trimmedExp != "" {
			if len(trimmedExp) > 18 {
				return "", invalidJSONBodyErr()
			}
			v, err := strconv.ParseInt(trimmedExp, 10, 64)
			if err != nil {
				return "", invalidJSONBodyErr()
			}
			if expNeg {
				v = -v
			}
			// Below Jackson's 500-char FastBigDecimalParser threshold, Java
			// BigDecimal(char[]) enforces int32 raw exponent bounds upfront.
			if normLen < 500 && (v < math.MinInt32 || v > math.MaxInt32) {
				return "", invalidJSONBodyErr()
			}
			exp = v
		}
	}
	scale := int64(len(fracPart)) - exp
	// FastBigDecimalParser (>= 500 normalized chars) strictly requires
	// scale > Integer.MIN_VALUE (i.e. [-2147483647, +2147483647]); below 500,
	// Java BigDecimal(char[]) allows int32 scale [math.MinInt32, math.MaxInt32].
	if normLen >= 500 {
		if scale <= math.MinInt32 || scale > math.MaxInt32 {
			return "", invalidJSONBodyErr()
		}
	} else if scale < math.MinInt32 || scale > math.MaxInt32 {
		return "", invalidJSONBodyErr()
	}
	var combined strings.Builder
	combined.Grow(len(intPart) + len(fracPart))
	combined.Write(intPart)
	combined.Write(fracPart)
	unscaled := strings.TrimLeft(combined.String(), "0")
	if unscaled == "" {
		return "0", nil
	}
	end := len(unscaled)
	for end > 0 && unscaled[end-1] == '0' {
		end--
	}
	stripped := int64(len(unscaled) - end)
	// Mirror Jackson BaseNodeDeserializer._fromBigDecimal: catch ArithmeticException
	// when stripTrailingZeros() underflows int32 scale and retain the original BigDecimal.
	if scale-stripped >= math.MinInt32 {
		unscaled = unscaled[:end]
		scale -= stripped
	}
	sign := ""
	if neg {
		sign = "-"
	}
	adjusted := -scale + int64(len(unscaled)-1)
	if scale == 0 {
		return sign + unscaled, nil
	}
	if scale > 0 && adjusted >= -6 {
		if scale >= int64(len(unscaled)) {
			return sign + "0." + strings.Repeat("0", int(scale)-len(unscaled)) + unscaled, nil
		}
		cut := len(unscaled) - int(scale)
		return sign + unscaled[:cut] + "." + unscaled[cut:], nil
	}
	mantissa := unscaled
	if len(unscaled) > 1 {
		mantissa = unscaled[:1] + "." + unscaled[1:]
	}
	if adjusted >= 0 {
		return fmt.Sprintf("%s%sE+%d", sign, mantissa, adjusted), nil
	}
	return fmt.Sprintf("%s%sE%d", sign, mantissa, adjusted), nil
}

func (p *javaJacksonParser) parseNumber() (*javaJSONNode, error) {
	if err := p.addToken(); err != nil {
		return nil, err
	}
	start := p.pos
	neg := false
	if p.pos < len(p.src) && (p.src[p.pos] == '-' || p.src[p.pos] == '+') {
		neg = p.src[p.pos] == '-'
		p.pos++
	}
	intStart := p.pos
	intDigits := 0
	for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
		p.pos++
		intDigits++
	}
	intEnd := p.pos
	hasDot := false
	fracStart := p.pos
	fracEnd := p.pos
	fracDigits := 0
	if p.pos < len(p.src) && p.src[p.pos] == '.' {
		hasDot = true
		p.pos++
		fracStart = p.pos
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
			fracDigits++
		}
		fracEnd = p.pos
	}
	if intDigits == 0 && fracDigits == 0 {
		return nil, invalidJSONBodyErr()
	}
	hasExp := false
	expNeg := false
	expStart := p.pos
	expEnd := p.pos
	expDigits := 0
	if p.pos < len(p.src) && (p.src[p.pos] == 'e' || p.src[p.pos] == 'E') {
		hasExp = true
		p.pos++
		if p.pos < len(p.src) && (p.src[p.pos] == '+' || p.src[p.pos] == '-') {
			expNeg = p.src[p.pos] == '-'
			p.pos++
		}
		expStart = p.pos
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
			expDigits++
		}
		expEnd = p.pos
		if expDigits == 0 {
			return nil, invalidJSONBodyErr()
		}
	}
	// Reject trailing identifier/hex suffixes glued directly onto a number (e.g. 0x10, 123abc).
	if p.pos < len(p.src) {
		next := p.src[p.pos]
		if (next >= 'a' && next <= 'z') || (next >= 'A' && next <= 'Z') || (next >= '0' && next <= '9') || next == '_' || next == '.' {
			return nil, invalidJSONBodyErr()
		}
	}
	raw := p.src[start:p.pos]
	// Enforce Jackson StreamReadConstraints.DEFAULT_MAX_NUM_LEN (1,000) matching
	// ReaderBasedJsonParser's two distinct parser paths:
	//   - Numbers starting with '0' enter _parseNumber2 where fractLen/expLen are
	//     initialized to -1 before scanning '.'/'e', so resetFloat checks
	//     intLen + (hasDot ? fracDigits : -1) + (hasExp ? expDigits : -1) <= 1000
	//     (thus "01." + 1000*'0' has 1 + 1000 + (-1) = 1000 -> accepted!).
	//   - Numbers starting with '1'..'9' or '.' use _parseFloat where fractLen/expLen
	//     default to 0, so "1." + 1000*'0' has 1 + 1000 + 0 = 1001 -> rejected!
	intTrimmed := strings.TrimLeft(string(p.src[intStart:intEnd]), "0")
	intLen := len(intTrimmed)
	if intLen == 0 && intDigits > 0 {
		intLen = 1
	}
	if hasDot || hasExp {
		effectiveFrac := fracDigits
		effectiveExp := expDigits
		usesParseNumber2 := intDigits > 0 && p.src[intStart] == '0'
		// Mirror Jackson JsonFactory.createParser(String) + ReaderBasedJsonParser._parseFloat:
		// inputs longer than 0x8000 UTF-16 code units use StringReader with a fresh 4,000-char
		// IOContext read buffer; when a numeric token spans a 4,000-char chunk boundary,
		// _parseFloat falls back to _parseNumber2 where omitted fractLen/expLen default to -1.
		// Compatibility note: Jackson's thread-local BufferRecycler may retain a larger buffer
		// on a warmed worker thread; for deterministic request-independent validation we always
		// model Jackson's fresh 4,000-char buffer using O(N) incremental UTF-16 offsets.
		const (
			jacksonStringCharBufMax = 0x8000
			jacksonReaderChunkChars = 4000
		)
		if !usesParseNumber2 && intLen+effectiveFrac+effectiveExp > maxJacksonNumberLen && len(p.src) > jacksonStringCharBufMax {
			if p.totalUTF16Len() > jacksonStringCharBufMax {
				startU16 := p.utf16OffsetAt(start)
				endU16 := p.utf16OffsetAt(p.pos)
				if startU16/jacksonReaderChunkChars != endU16/jacksonReaderChunkChars {
					usesParseNumber2 = true
				}
			}
		}
		if usesParseNumber2 {
			if !hasDot {
				effectiveFrac = -1
			}
			if !hasExp {
				effectiveExp = -1
			}
		}
		if intLen+effectiveFrac+effectiveExp > maxJacksonNumberLen {
			return nil, invalidJSONBodyErr()
		}
	} else if intLen > maxJacksonNumberLen {
		return nil, invalidJSONBodyErr()
	}
	node := &javaJSONNode{kind: jNumber, raw: raw}
	if hasDot || hasExp {
		// Mirror Jackson ReaderBasedJsonParser normalized text buffer length:
		// leading '+' is stripped, '-' is kept, and redundant leading integer
		// zeros are stripped (retaining one '0' when the integer part is all zeros).
		normLen := intLen
		if neg {
			normLen++
		}
		if hasDot {
			normLen += 1 + fracDigits
		}
		if hasExp {
			normLen += p.pos - fracEnd
		}
		decStr, err := formatJavaNormalizedBigDecimal(normLen, neg, p.src[intStart:intEnd], p.src[fracStart:fracEnd], hasExp, expNeg, p.src[expStart:expEnd])
		if err != nil {
			return nil, err
		}
		node.decimalStr = decStr
		return node, nil
	}
	digits := intTrimmed
	if digits == "" {
		digits = "0"
	}
	signed := digits
	if neg && digits != "0" {
		signed = "-" + digits
	}
	if iv, err := strconv.ParseInt(signed, 10, 64); err == nil {
		node.intVal = iv
		node.isInt64 = true
		node.isInt32 = iv >= math.MinInt32 && iv <= math.MaxInt32
	}
	return node, nil
}

func (p *javaJacksonParser) parseObject(depth int) (*javaJSONNode, error) {
	// Match Jackson StreamReadConstraints.maxNestingDepth(20) (JSON.java:68-71):
	// root `{` counts as depth 1, permitting at most 19 nested containers inside it.
	if depth >= maxJavaJSONDepth {
		return nil, invalidJSONBodyErr()
	}
	if p.pos >= len(p.src) || p.src[p.pos] != '{' {
		return nil, invalidJSONBodyErr()
	}
	if err := p.addToken(); err != nil {
		return nil, err
	}
	p.pos++
	node := &javaJSONNode{
		kind:   jObject,
		fields: make(map[string]*javaJSONNode),
	}
	for {
		if err := p.skipWSAndComments(); err != nil {
			return nil, err
		}
		if p.pos >= len(p.src) {
			return nil, invalidJSONBodyErr()
		}
		if p.src[p.pos] == '}' {
			if err := p.addToken(); err != nil {
				return nil, err
			}
			p.pos++
			return node, nil
		}
		key, err := p.parseFieldName()
		if err != nil {
			return nil, err
		}
		if err := p.skipWSAndComments(); err != nil {
			return nil, err
		}
		if p.pos >= len(p.src) || p.src[p.pos] != ':' {
			return nil, invalidJSONBodyErr()
		}
		p.pos++ // ':' is NOT counted in token budget
		val, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		if _, exists := node.fields[key]; !exists {
			node.order = append(node.order, key)
		}
		node.fields[key] = val
		if err := p.skipWSAndComments(); err != nil {
			return nil, err
		}
		if p.pos >= len(p.src) {
			return nil, invalidJSONBodyErr()
		}
		if p.src[p.pos] == '}' {
			if err := p.addToken(); err != nil {
				return nil, err
			}
			p.pos++
			return node, nil
		}
		if p.src[p.pos] != ',' {
			return nil, invalidJSONBodyErr()
		}
		p.pos++ // ',' is NOT counted in token budget; loop allows a single trailing comma before '}'
	}
}

func (p *javaJacksonParser) parseArray(depth int) (*javaJSONNode, error) {
	if depth >= maxJavaJSONDepth {
		return nil, invalidJSONBodyErr()
	}
	if p.pos >= len(p.src) || p.src[p.pos] != '[' {
		return nil, invalidJSONBodyErr()
	}
	if err := p.addToken(); err != nil {
		return nil, err
	}
	p.pos++
	node := &javaJSONNode{kind: jArray}
	for {
		if err := p.skipWSAndComments(); err != nil {
			return nil, err
		}
		if p.pos >= len(p.src) {
			return nil, invalidJSONBodyErr()
		}
		if p.src[p.pos] == ']' {
			if err := p.addToken(); err != nil {
				return nil, err
			}
			p.pos++
			return node, nil
		}
		el, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		node.elems = append(node.elems, el)
		if err := p.skipWSAndComments(); err != nil {
			return nil, err
		}
		if p.pos >= len(p.src) {
			return nil, invalidJSONBodyErr()
		}
		if p.src[p.pos] == ']' {
			if err := p.addToken(); err != nil {
				return nil, err
			}
			p.pos++
			return node, nil
		}
		if p.src[p.pos] != ',' {
			return nil, invalidJSONBodyErr()
		}
		p.pos++ // ',' is NOT counted in token budget
	}
}

func (p *javaJacksonParser) parseValue(depth int) (*javaJSONNode, error) {
	if err := p.skipWSAndComments(); err != nil {
		return nil, err
	}
	if p.pos >= len(p.src) {
		return nil, invalidJSONBodyErr()
	}
	switch p.src[p.pos] {
	case '{', '[':
		start := p.pos
		var node *javaJSONNode
		var err error
		if p.src[start] == '{' {
			node, err = p.parseObject(depth)
		} else {
			node, err = p.parseArray(depth)
		}
		if err == nil {
			node.raw = p.src[start:p.pos]
		}
		return node, err
	case '"', '\'':
		if err := p.addToken(); err != nil {
			return nil, err
		}
		s, raw, u16, err := p.parseQuotedString(p.src[p.pos])
		if err != nil {
			return nil, err
		}
		return &javaJSONNode{kind: jString, str: s, raw: raw, utf16Units: u16}, nil
	case 't':
		if err := p.addToken(); err != nil {
			return nil, err
		}
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "true" {
			p.pos += 4
			return &javaJSONNode{kind: jBool, boolVal: true, raw: []byte("true")}, nil
		}
		return nil, invalidJSONBodyErr()
	case 'f':
		if err := p.addToken(); err != nil {
			return nil, err
		}
		if p.pos+5 <= len(p.src) && string(p.src[p.pos:p.pos+5]) == "false" {
			p.pos += 5
			return &javaJSONNode{kind: jBool, boolVal: false, raw: []byte("false")}, nil
		}
		return nil, invalidJSONBodyErr()
	case 'n':
		if err := p.addToken(); err != nil {
			return nil, err
		}
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "null" {
			p.pos += 4
			return &javaJSONNode{kind: jNull, raw: []byte("null")}, nil
		}
		return nil, invalidJSONBodyErr()
	case '-', '+', '.', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return p.parseNumber()
	default:
		return nil, invalidJSONBodyErr()
	}
}

// isJavaWhitespace mirrors Java Character.isWhitespace(int) / Jetty StringUtil.isBlank:
// ASCII controls 0x09..0x0D, 0x1C..0x20 plus Unicode Zs/Zl/Zp EXCLUDING NBSP
// (U+00A0, U+2007, U+202F) and NEL (U+0085).
func isJavaWhitespace(r rune) bool {
	if r < utf8.RuneSelf {
		return r == ' ' || (r >= '\t' && r <= '\r') || (r >= 0x1C && r <= 0x1F)
	}
	if r == 0x00A0 || r == 0x2007 || r == 0x202F {
		return false
	}
	return unicode.In(r, unicode.Zs, unicode.Zl, unicode.Zp)
}

func isJavaBlank(b []byte) bool {
	for len(b) > 0 {
		r, sz := utf8.DecodeRune(b)
		if !isJavaWhitespace(r) {
			return false
		}
		b = b[sz:]
	}
	return true
}

// trimJavaASCII mirrors Java String.trim(), stripping only leading/trailing ASCII <= 0x20.
func trimJavaASCII(b []byte) []byte {
	start := 0
	for start < len(b) && b[start] <= ' ' {
		start++
	}
	end := len(b)
	for end > start && b[end-1] <= ' ' {
		end--
	}
	return b[start:end]
}

// parseJavaJSONObjectForVisiblePost mirrors java-tron Util.getVisiblePost +
// Util.parseJsonBody (Util.java:468-489): blank input (per Jetty StringUtil.isBlank)
// is skipped (returns nil, nil so visible stays false and the servlet's next stage runs),
// whereas non-blank invalid JSON (including U+00A0 NBSP) or top-level non-object
// (including "null") raises InvalidHttpParameterException("INVALID JSON body").
func parseJavaJSONObject(rawBody []byte) (*javaJSONNode, error) {
	obj, err := parseJavaJSONObjectForVisiblePost(rawBody)
	if err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, invalidJSONBodyErr()
	}
	return obj, nil
}

// parseJavaJSONValueNode parses a single JSON value using Java/Jackson's non-strict
// syntax (comments, single quotes, unquoted keys, trailing commas, BigDecimal number
// normalization) and enforces full consumption of the input buffer.
func parseJavaJSONValueNode(rawBody []byte) (*javaJSONNode, error) {
	p := javaJacksonParser{src: rawBody}
	if err := p.skipWSAndComments(); err != nil {
		return nil, err
	}
	if p.pos == len(p.src) {
		return nil, nil
	}
	val, err := p.parseValue(0)
	if err != nil {
		return nil, err
	}
	if err := p.skipWSAndComments(); err != nil {
		return nil, err
	}
	if p.pos != len(p.src) {
		return nil, invalidJSONBodyErr()
	}
	return val, nil
}

func parseJavaJSONObjectForVisiblePost(rawBody []byte) (*javaJSONNode, error) {
	if isJavaBlank(rawBody) {
		return nil, nil
	}
	p := javaJacksonParser{src: rawBody}
	if err := p.skipWSAndComments(); err != nil {
		return nil, err
	}
	if p.pos >= len(p.src) || p.src[p.pos] != '{' {
		return nil, invalidJSONBodyErr()
	}
	obj, err := p.parseValue(0)
	if err != nil {
		return nil, err
	}
	if err := p.skipWSAndComments(); err != nil {
		return nil, err
	}
	if p.pos != len(p.src) {
		return nil, invalidJSONBodyErr()
	}
	return obj, nil
}

// isValidJavaJSON mirrors java-tron Util.isValidJson -> JSON.parse (Util.java:880-887,
// JSON.java:81-87 using String.trim()).
func isValidJavaJSON(rawBody []byte) bool {
	trimmed := trimJavaASCII(rawBody)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return true
	}
	p := javaJacksonParser{src: rawBody}
	if err := p.skipWSAndComments(); err != nil {
		return false
	}
	if p.pos == len(p.src) {
		// Match Jackson ObjectMapper.readTree on comment-only input (/*abc*/, //abc):
		// returns MissingNode without throwing, so Util.isValidJson returns true
		// and leaves rawBody unconverted for parseJsonBody -> "INVALID JSON body".
		return true
	}
	if _, err := p.parseValue(0); err != nil {
		return false
	}
	if err := p.skipWSAndComments(); err != nil {
		return false
	}
	return p.pos == len(p.src)
}

const defaultMaxJavaFormKeys = 1000 // Jetty ContextHandler.DEFAULT_MAX_FORM_KEYS

// windows1252C1 maps 0x80..0x9F in Java Cp1252 to Unicode code points
// (undefined slots 0x81, 0x8D, 0x8F, 0x90, 0x9D map to U+FFFD).
var windows1252C1 = [32]rune{
	0x20AC, utf8.RuneError, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021,
	0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, utf8.RuneError, 0x017D, utf8.RuneError,
	utf8.RuneError, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
	0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, utf8.RuneError, 0x017E, 0x0178,
}

// decodeJavaUTF8 mirrors Java 17 sun.nio.cs.UTF_8.Decoder replacement semantics
// (maximal valid subpart + single U+FFFD for 3-byte surrogate sequences ed a0 80..ed bf bf).
func decodeJavaUTF8(raw []byte) []byte {
	if utf8.Valid(raw) {
		return raw
	}
	var sb strings.Builder
	sb.Grow(len(raw))
	n := len(raw)
	for i := 0; i < n; {
		b0 := raw[i]
		if b0 < utf8.RuneSelf {
			sb.WriteByte(b0)
			i++
			continue
		}
		r, sz := utf8.DecodeRune(raw[i:])
		if r != utf8.RuneError || sz != 1 {
			sb.WriteRune(r)
			i += sz
			continue
		}
		// Compute exact Java 17 UTF_8.Decoder malformed sequence length.
		skip := 1
		switch {
		case b0 >= 0xE0 && b0 <= 0xEF:
			if i+1 < n {
				b1 := raw[i+1]
				b1OK := false
				if b0 == 0xE0 {
					b1OK = b1 >= 0xA0 && b1 <= 0xBF
				} else {
					b1OK = b1 >= 0x80 && b1 <= 0xBF
				}
				if b1OK {
					if b0 == 0xED && b1 >= 0xA0 && i+2 < n && raw[i+2] >= 0x80 && raw[i+2] <= 0xBF {
						// Java UTF_8 consumes full 3-byte UTF-8 surrogate (ed a0 80..ed bf bf) as one U+FFFD.
						skip = 3
					} else {
						skip = 2
					}
				}
			}
		case b0 >= 0xF0 && b0 <= 0xF4:
			if i+1 < n {
				b1 := raw[i+1]
				var b1OK bool
				switch b0 {
				case 0xF0:
					b1OK = b1 >= 0x90 && b1 <= 0xBF
				case 0xF4:
					b1OK = b1 >= 0x80 && b1 <= 0x8F
				default:
					b1OK = b1 >= 0x80 && b1 <= 0xBF
				}
				if b1OK {
					skip = 2
					if i+2 < n && raw[i+2] >= 0x80 && raw[i+2] <= 0xBF {
						skip = 3
					}
				}
			}
		}
		sb.WriteRune(utf8.RuneError)
		i += skip
	}
	return []byte(sb.String())
}

// decodeUTF16Bytes mirrors Java 17 UnicodeDecoder (UTF-16BE / UTF-16LE / UTF-16):
// an unpaired high surrogate followed by any 2-byte code unit consumes the 4-byte
// pair as a single U+FFFD; an unpaired low surrogate consumes only its own 2 bytes.
func decodeUTF16Bytes(raw []byte, bigEndian bool) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	n := len(raw)
	for i := 0; i < n; {
		if i+1 >= n {
			sb.WriteRune(utf8.RuneError)
			break
		}
		var u uint16
		if bigEndian {
			u = (uint16(raw[i]) << 8) | uint16(raw[i+1])
		} else {
			u = (uint16(raw[i+1]) << 8) | uint16(raw[i])
		}
		i += 2
		if u >= 0xD800 && u <= 0xDBFF {
			if i+1 < n {
				var u2 uint16
				if bigEndian {
					u2 = (uint16(raw[i]) << 8) | uint16(raw[i+1])
				} else {
					u2 = (uint16(raw[i+1]) << 8) | uint16(raw[i])
				}
				i += 2
				if u2 >= 0xDC00 && u2 <= 0xDFFF {
					sb.WriteRune(utf16.DecodeRune(rune(u), rune(u2)))
					continue
				}
			} else if i < n {
				i = n
			}
			sb.WriteRune(utf8.RuneError)
			continue
		}
		if u >= 0xDC00 && u <= 0xDFFF {
			sb.WriteRune(utf8.RuneError)
			continue
		}
		sb.WriteRune(rune(u))
	}
	return []byte(sb.String())
}

// decodeUTF32Bytes mirrors Java 17 sun.nio.cs.UTF_32 / UTF_32BE / UTF_32LE decoding,
// including combining adjacent UTF-32 high+low surrogate words into a supplementary
// code point (matching Java's UTF-16 String representation).
func decodeUTF32Bytes(raw []byte, bigEndian bool, detectBOM bool) []byte {
	body := raw
	if len(body) >= 4 {
		if detectBOM {
			if body[0] == 0x00 && body[1] == 0x00 && body[2] == 0xFE && body[3] == 0xFF {
				bigEndian = true
				body = body[4:]
			} else if body[0] == 0xFF && body[1] == 0xFE && body[2] == 0x00 && body[3] == 0x00 {
				bigEndian = false
				body = body[4:]
			}
		} else if bigEndian && body[0] == 0x00 && body[1] == 0x00 && body[2] == 0xFE && body[3] == 0xFF {
			body = body[4:]
		} else if !bigEndian && body[0] == 0xFF && body[1] == 0xFE && body[2] == 0x00 && body[3] == 0x00 {
			body = body[4:]
		}
	}
	readCP := func(off int) uint32 {
		if bigEndian {
			return (uint32(body[off]) << 24) | (uint32(body[off+1]) << 16) | (uint32(body[off+2]) << 8) | uint32(body[off+3])
		}
		return (uint32(body[off+3]) << 24) | (uint32(body[off+2]) << 16) | (uint32(body[off+1]) << 8) | uint32(body[off])
	}
	var sb strings.Builder
	sb.Grow(len(body))
	for i := 0; i < len(body); i += 4 {
		if i+3 >= len(body) {
			sb.WriteRune(utf8.RuneError)
			break
		}
		cp := readCP(i)
		if cp > 0x10FFFF {
			sb.WriteRune(utf8.RuneError)
			continue
		}
		if cp >= 0xD800 && cp <= 0xDBFF && i+7 < len(body) {
			cp2 := readCP(i + 4)
			if cp2 >= 0xDC00 && cp2 <= 0xDFFF {
				sb.WriteRune(utf16.DecodeRune(rune(cp), rune(cp2)))
				i += 4
				continue
			}
		}
		if cp >= 0xD800 && cp <= 0xDFFF {
			// Java UTF_32Decoder emits lone surrogate char into String;
			// subsequent UTF-8 conversion maps lone surrogates to '?'.
			sb.WriteByte('?')
			continue
		}
		sb.WriteRune(rune(cp))
	}
	return []byte(sb.String())
}

// decodeJavaISO8859 mirrors Java 17 ISO-8859-X charsets where C1 bytes 0x80..0x9F
// ALWAYS map 1-to-1 to U+0080..U+009F (never aliased to Windows-125x).
func decodeJavaISO8859(raw []byte, cm *charmap.Charmap) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	for _, b := range raw {
		if b < 0xA0 {
			sb.WriteRune(rune(b))
		} else {
			sb.WriteRune(cm.DecodeByte(b))
		}
	}
	return []byte(sb.String())
}

func decodeJavaISO8859_11(raw []byte) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	for _, b := range raw {
		switch {
		case b <= 0xA0:
			sb.WriteRune(rune(b))
		case (b >= 0xA1 && b <= 0xDA) || (b >= 0xDF && b <= 0xFB):
			sb.WriteRune(rune(0x0E00 + int(b-0xA0)))
		default:
			sb.WriteRune(utf8.RuneError)
		}
	}
	return []byte(sb.String())
}

// decodeJavaTIS620 mirrors Java 17 TIS-620 (unlike ISO-8859-11, C1 bytes 0x80..0x9F
// are unmapped and produce U+FFFD).
func decodeJavaTIS620(raw []byte) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	for _, b := range raw {
		switch {
		case b < utf8.RuneSelf:
			sb.WriteByte(b)
		case b == 0xA0:
			sb.WriteRune(0x00A0)
		case (b >= 0xA1 && b <= 0xDA) || (b >= 0xDF && b <= 0xFB):
			sb.WriteRune(rune(0x0E00 + int(b-0xA0)))
		default:
			sb.WriteRune(utf8.RuneError)
		}
	}
	return []byte(sb.String())
}

func decodeJavaCharmap(raw []byte, cm *charmap.Charmap) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	for _, b := range raw {
		if b < utf8.RuneSelf {
			sb.WriteByte(b)
		} else {
			sb.WriteRune(cm.DecodeByte(b))
		}
	}
	return []byte(sb.String())
}

func decodeJavaWindows1255(raw []byte) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	for _, b := range raw {
		switch {
		case b < utf8.RuneSelf:
			sb.WriteByte(b)
		case b == 0xCA:
			sb.WriteRune(utf8.RuneError)
		default:
			sb.WriteRune(charmap.Windows1255.DecodeByte(b))
		}
	}
	return []byte(sb.String())
}

// decodeXTextSingleRune decodes a 2-, 3-, or 4-byte sequence via an x/text
// Decoder into caller-supplied scratch dst (len >= 4) without per-character
// heap allocations.
func decodeXTextSingleRune(dec *encoding.Decoder, dst, src []byte) (rune, bool) {
	dec.Reset()
	nDst, nSrc, err := dec.Transform(dst, src, true)
	if err != nil || nSrc != len(src) || nDst == 0 {
		return 0, false
	}
	r, sz := utf8.DecodeRune(dst[:nDst])
	if sz != nDst || r == utf8.RuneError {
		return 0, false
	}
	return r, true
}

func isJavaShiftJISLead(b byte) bool {
	return (b >= 0x81 && b <= 0x84) || (b >= 0x88 && b <= 0x9F) || (b >= 0xE0 && b <= 0xEA)
}

func isJavaShiftJISSingle(b byte) bool {
	return b < utf8.RuneSelf || (b >= 0xA1 && b <= 0xDF)
}

// decodeJavaShiftJIS mirrors Java 17 Shift_JIS (JIS X 0208 + JIS X 0201),
// preserving Java's exact 7 JIS X 0208 mappings (e.g. 0x8160 -> U+301C),
// rejecting MS932/NEC/IBM extension lead bytes (0x80, 0x85..0x87, 0xEB..0xFF),
// and matching DoubleByte.Decoder crMalformedOrUnmappable consumption lengths.
func decodeJavaShiftJIS(raw []byte) []byte {
	dec := japanese.ShiftJIS.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b >= 0xA1 && b <= 0xDF {
			sb.WriteRune(rune(0xFF61 + int(b-0xA1)))
			i++
			continue
		}
		if isJavaShiftJISLead(b) && i+1 < len(raw) {
			b2 := raw[i+1]
			if (b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0x80 && b2 <= 0xFC) {
				code := (uint16(b) << 8) | uint16(b2)
				switch code {
				case 0x815C:
					sb.WriteRune(0x2014)
					i += 2
					continue
				case 0x8160:
					sb.WriteRune(0x301C)
					i += 2
					continue
				case 0x8161:
					sb.WriteRune(0x2016)
					i += 2
					continue
				case 0x817C:
					sb.WriteRune(0x2212)
					i += 2
					continue
				case 0x8191:
					sb.WriteRune(0x00A2)
					i += 2
					continue
				case 0x8192:
					sb.WriteRune(0x00A3)
					i += 2
					continue
				case 0x81CA:
					sb.WriteRune(0x00AC)
					i += 2
					continue
				}
				pair[0], pair[1] = b, b2
				if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
			}
			if !isJavaShiftJISSingle(b2) && !isJavaShiftJISLead(b2) {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// javaCP932Overrides mirrors all 61 non-PUA 2-byte differences between Java 17
// x-IBM942C (cp932) and WHATWG Shift_JIS (including 0x8160 -> U+301C).
var javaCP932Overrides = map[uint16]rune{
	0x815C: 0x2014, 0x8160: 0x301C, 0x8161: 0x2016, 0x817C: 0x2212,
	0x88B1: 0x9C3A, 0x89A7: 0x9DAF, 0x8A61: 0x8823, 0x8A68: 0x652A,
	0x8A96: 0x7AC8, 0x8AC1: 0x704C, 0x8AD0: 0x8AEB, 0x8BC4: 0x582F,
	0x8C7A: 0x9838, 0x8D56: 0x663B, 0x8D7B: 0x7926, 0x8EC7: 0x8602,
	0x9078: 0x9771, 0x9147: 0x8CE4, 0x92D9: 0x58FA, 0x9376: 0x792A,
	0x938E: 0x6AAE, 0x9393: 0x6FE4, 0x93F4: 0x9087, 0x9488: 0x8805,
	0x954F: 0x6A9C, 0x968A: 0x69C7, 0x9699: 0x5118, 0x96F7: 0x85EA,
	0x9779: 0x9059, 0x9855: 0x7C60, 0x98D4: 0x4FAD, 0x9AE2: 0x58F7,
	0x9D98: 0x64B9, 0x9E77: 0x6867, 0x9E8D: 0x68BC, 0x9FB7: 0x6D9B,
	0x9FF3: 0x6F45, 0xE086: 0x7199, 0xE0F4: 0x7464, 0xE1E6: 0x783F,
	0xE1E8: 0x783A, 0xE27D: 0x7AC3, 0xE2C4: 0x7BED, 0xE541: 0x854A,
	0xE54D: 0x85AE, 0xE579: 0x86CE, 0xE5A2: 0x877F, 0xE67C: 0x8ACC,
	0xE6CB: 0x8CCE, 0xE78E: 0x8FE9, 0xE8D5: 0x976D, 0xE8F2: 0x981A,
	0xE9CB: 0x9BF5, 0xE9F2: 0x9D2C, 0xEA9F: 0x5C2D, 0xEAA0: 0x69D9,
	0xEAA1: 0x9065, 0xEAA2: 0x7476, 0xEAA4: 0x7155, 0xFA55: 0x00A6,
	0xFAD0: 0x6602,
}

func decodeShiftJISPUA(b1, b2 byte) (rune, bool) {
	if b1 >= 0xF0 && b1 <= 0xF9 && ((b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0x80 && b2 <= 0xFC)) {
		col := int(b2 - 0x40)
		if b2 > 0x7F {
			col--
		}
		return rune(0xE000 + int(b1-0xF0)*188 + col), true
	}
	return 0, false
}

func isJavaCP932Lead(b byte) bool {
	return (b >= 0x81 && b <= 0x84) || (b >= 0x88 && b <= 0x9F) || (b >= 0xE0 && b <= 0xEA) || (b >= 0xF0 && b <= 0xFC)
}

func isJavaCP932Single(b byte) bool {
	return b < utf8.RuneSelf || b == 0x80 || (b >= 0xA0 && b <= 0xDF) || b >= 0xFD
}

// decodeJavaCP932 mirrors Java 17 x-IBM942C (cp932), including its 5 IBM single-byte
// mappings (0x80 -> U+00A2, 0xA0 -> U+00A3, 0xFD -> U+00AC, 0xFE -> U+005C, 0xFF -> U+007E),
// 61 exact 2-byte overrides (incl. 0x8160 -> U+301C), unmapped rows 0x85..0x87/0xEB..0xEF,
// user-defined PUA rows 0xF0..0xF9, and exact DoubleByte.Decoder error lengths.
func decodeJavaCP932(raw []byte) []byte {
	dec := japanese.ShiftJIS.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		switch b {
		case 0x80:
			sb.WriteRune(0x00A2)
			i++
			continue
		case 0xA0:
			sb.WriteRune(0x00A3)
			i++
			continue
		case 0xFD:
			sb.WriteRune(0x00AC)
			i++
			continue
		case 0xFE:
			sb.WriteByte('\\')
			i++
			continue
		case 0xFF:
			sb.WriteByte('~')
			i++
			continue
		}
		if b >= 0xA1 && b <= 0xDF {
			sb.WriteRune(rune(0xFF61 + int(b-0xA1)))
			i++
			continue
		}
		if isJavaCP932Lead(b) && i+1 < len(raw) {
			b2 := raw[i+1]
			if (b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0x80 && b2 <= 0xFC) {
				code := (uint16(b) << 8) | uint16(b2)
				if r, ok := javaCP932Overrides[code]; ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
				if pua, ok := decodeShiftJISPUA(b, b2); ok {
					sb.WriteRune(pua)
					i += 2
					continue
				}
				if code != 0x81CA && code != 0x81E6 {
					pair[0], pair[1] = b, b2
					if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
						sb.WriteRune(r)
						i += 2
						continue
					}
				}
			}
			if !isJavaCP932Single(b2) && !isJavaCP932Lead(b2) {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

func isJavaWindows31JLead(b byte) bool {
	return (b >= 0x81 && b <= 0x84) || (b >= 0x87 && b <= 0x9F) || (b >= 0xE0 && b <= 0xEA) || b == 0xED || b == 0xEE || (b >= 0xF0 && b <= 0xFC)
}

// decodeJavaWindows31J mirrors Java 17 windows-31j / MS932 (exact lead table,
// single byte 0x80 -> U+FFFD, rows 0xF0..0xF9 PUA, and DoubleByte error lengths).
func decodeJavaWindows31J(raw []byte) []byte {
	dec := japanese.ShiftJIS.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b >= 0xA1 && b <= 0xDF {
			sb.WriteRune(rune(0xFF61 + int(b-0xA1)))
			i++
			continue
		}
		if isJavaWindows31JLead(b) && i+1 < len(raw) {
			b2 := raw[i+1]
			if (b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0x80 && b2 <= 0xFC) {
				if pua, ok := decodeShiftJISPUA(b, b2); ok {
					sb.WriteRune(pua)
					i += 2
					continue
				}
				pair[0], pair[1] = b, b2
				if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
			}
			if !isJavaShiftJISSingle(b2) && !isJavaWindows31JLead(b2) {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// javaGBKPUARanges mirrors Java 17 GBK/CP936 PUA mappings (46 contiguous linear
// blocks sorted by (b1, b2Lo), covering all 2,149 PUA entries, skipping b2 == 0x7F).
var javaGBKPUARanges = [...]struct {
	b1, b2Lo, b2Hi byte
	base           rune
}{
	{0xA1, 0x40, 0xA0, 0xE4C6},
	{0xA2, 0x40, 0xA0, 0xE526},
	{0xA2, 0xAB, 0xB0, 0xE766},
	{0xA2, 0xE4, 0xE4, 0xE76D},
	{0xA2, 0xEF, 0xF0, 0xE76E},
	{0xA2, 0xFD, 0xFE, 0xE770},
	{0xA3, 0x40, 0xA0, 0xE586},
	{0xA4, 0x40, 0xA0, 0xE5E6},
	{0xA4, 0xF4, 0xFE, 0xE772},
	{0xA5, 0x40, 0xA0, 0xE646},
	{0xA5, 0xF7, 0xFE, 0xE77D},
	{0xA6, 0x40, 0xA0, 0xE6A6},
	{0xA6, 0xB9, 0xC0, 0xE785},
	{0xA6, 0xD9, 0xDF, 0xE78D},
	{0xA6, 0xEC, 0xED, 0xE794},
	{0xA6, 0xF3, 0xF3, 0xE796},
	{0xA6, 0xF6, 0xFE, 0xE797},
	{0xA7, 0x40, 0xA0, 0xE706},
	{0xA7, 0xC2, 0xD0, 0xE7A0},
	{0xA7, 0xF2, 0xFE, 0xE7AF},
	{0xA8, 0x96, 0xA0, 0xE7BC},
	{0xA8, 0xBC, 0xBC, 0xE7C7},
	{0xA8, 0xBF, 0xBF, 0xE7C8},
	{0xA8, 0xC1, 0xC4, 0xE7C9},
	{0xA8, 0xEA, 0xFE, 0xE7CD},
	{0xA9, 0x58, 0x58, 0xE7E2},
	{0xA9, 0x5B, 0x5B, 0xE7E3},
	{0xA9, 0x5D, 0x5F, 0xE7E4},
	{0xA9, 0x89, 0x95, 0xE7E7},
	{0xA9, 0x97, 0xA3, 0xE7F4},
	{0xA9, 0xF0, 0xFE, 0xE801},
	{0xAA, 0xA1, 0xFE, 0xE000},
	{0xAB, 0xA1, 0xFE, 0xE05E},
	{0xAC, 0xA1, 0xFE, 0xE0BC},
	{0xAD, 0xA1, 0xFE, 0xE11A},
	{0xAE, 0xA1, 0xFE, 0xE178},
	{0xAF, 0xA1, 0xFE, 0xE1D6},
	{0xD7, 0xFA, 0xFE, 0xE810},
	{0xF8, 0xA1, 0xFE, 0xE234},
	{0xF9, 0xA1, 0xFE, 0xE292},
	{0xFA, 0xA1, 0xFE, 0xE2F0},
	{0xFB, 0xA1, 0xFE, 0xE34E},
	{0xFC, 0xA1, 0xFE, 0xE3AC},
	{0xFD, 0xA1, 0xFE, 0xE40A},
	{0xFE, 0x50, 0xA0, 0xE815},
	{0xFE, 0xA1, 0xFE, 0xE468},
}

func lookupJavaGBKPUA(b1, b2 byte) (rune, bool) {
	if b2 == 0x7F {
		return 0, false
	}
	lo, hi := 0, len(javaGBKPUARanges)-1
	for lo <= hi {
		mid := (lo + hi) / 2
		rg := javaGBKPUARanges[mid]
		if b1 < rg.b1 || (b1 == rg.b1 && b2 < rg.b2Lo) {
			hi = mid - 1
		} else if b1 > rg.b1 || (b1 == rg.b1 && b2 > rg.b2Hi) {
			lo = mid + 1
		} else {
			off := int(b2 - rg.b2Lo)
			if rg.b2Lo < 0x7F && b2 > 0x7F {
				off--
			}
			return rg.base + rune(off), true
		}
	}
	return 0, false
}

// decodeJavaGBK mirrors Java 17 GBK / CP936 (euro80=false: 0x80 -> U+FFFD) and
// x-mswin-936 / MS936 (euro80=true: 0x80 -> U+20AC), including Java's exact PUA table,
// 0xA892 -> U+2641 (GBK), 0xA2E3 -> U+E76C (MS936), and DoubleByte error lengths.
func decodeJavaGBK(raw []byte, euro80 bool) []byte {
	dec := simplifiedchinese.GBK.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b == 0x80 {
			if euro80 {
				sb.WriteRune(0x20AC)
			} else {
				sb.WriteRune(utf8.RuneError)
			}
			i++
			continue
		}
		if b >= 0x81 && b <= 0xFE && i+1 < len(raw) {
			b2 := raw[i+1]
			if b2 >= 0x40 && b2 <= 0xFE && b2 != 0x7F {
				if !euro80 && b == 0xA8 && b2 == 0x92 {
					sb.WriteRune(0x2641)
					i += 2
					continue
				}
				if euro80 && b == 0xA2 && b2 == 0xE3 {
					sb.WriteRune(0xE76C)
					i += 2
					continue
				}
				if pua, ok := lookupJavaGBKPUA(b, b2); ok {
					sb.WriteRune(pua)
					i += 2
					continue
				}
				pair[0], pair[1] = b, b2
				if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
			}
			b2IsSingleOrLead := b2 < utf8.RuneSelf || (euro80 && b2 == 0x80) || (b2 >= 0x81 && b2 <= 0xFE)
			if !b2IsSingleOrLead {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

func isJavaGB2312Lead(b byte) bool {
	return (b >= 0xA1 && b <= 0xA9) || (b >= 0xB0 && b <= 0xF7)
}

func isJavaGB2312Unmapped(code uint16) bool {
	return (code >= 0xA2A1 && code <= 0xA2AA) || code == 0xA2E3 ||
		(code >= 0xA6E0 && code <= 0xA6EB) || (code >= 0xA6EE && code <= 0xA6F2) ||
		code == 0xA6F4 || code == 0xA6F5 || code == 0xA8BB || (code >= 0xA8BD && code <= 0xA8C0)
}

// decodeJavaGB2312 mirrors Java 17 GB2312 / EUC-CN (leads 0xA1..0xA9, 0xB0..0xF7;
// exact overrides 0xA1A4->U+30FB, 0xA1AA->U+2015; 35 unmapped exclusions; and
// DoubleByte.Decoder MALFORMED[1] vs UNMAPPABLE[2] consumption rules).
func decodeJavaGB2312(raw []byte) []byte {
	dec := simplifiedchinese.GBK.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if isJavaGB2312Lead(b) && i+1 < len(raw) {
			b2 := raw[i+1]
			if b2 >= 0xA1 && b2 <= 0xFE {
				code := (uint16(b) << 8) | uint16(b2)
				switch code {
				case 0xA1A4:
					sb.WriteRune(0x30FB)
					i += 2
					continue
				case 0xA1AA:
					sb.WriteRune(0x2015)
					i += 2
					continue
				}
				if !isJavaGB2312Unmapped(code) {
					pair[0], pair[1] = b, b2
					if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
						sb.WriteRune(r)
						i += 2
						continue
					}
				}
			}
			if b2 >= utf8.RuneSelf && !isJavaGB2312Lead(b2) {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// javaGB18030Overrides covers all 19 non-PUA 2-byte differences between Java 17
// GB18030 and WHATWG GB18030 (including 0xA8BC -> U+1E3F).
var javaGB18030Overrides = map[uint16]rune{
	0xA6D9: 0xFE10, 0xA6DA: 0xFE12, 0xA6DB: 0xFE11, 0xA6DC: 0xFE13,
	0xA6DD: 0xFE14, 0xA6DE: 0xFE15, 0xA6DF: 0xFE16, 0xA6EC: 0xFE17,
	0xA6ED: 0xFE18, 0xA6F3: 0xFE19, 0xA8BC: 0x1E3F, 0xFE59: 0x9FB4,
	0xFE61: 0x9FB5, 0xFE66: 0x9FB6, 0xFE67: 0x9FB7, 0xFE6D: 0x9FB8,
	0xFE7E: 0x9FB9, 0xFE90: 0x9FBA, 0xFEA0: 0x9FBB,
}

// javaGB18030QuadOverrides covers all 19 4-byte BMP differences between Java 17
// GB18030 and WHATWG GB18030 (exact dual of javaGB18030Overrides, e.g. 8135F437 -> U+E7C7).
var javaGB18030QuadOverrides = map[uint32]rune{
	0x8135F437: 0xE7C7,
	0x82359037: 0xE81E, 0x82359038: 0xE826, 0x82359039: 0xE82B,
	0x82359130: 0xE82C, 0x82359131: 0xE832, 0x82359132: 0xE843,
	0x82359133: 0xE854, 0x82359134: 0xE864,
	0x84318236: 0xE78D, 0x84318237: 0xE78F, 0x84318238: 0xE78E,
	0x84318239: 0xE790, 0x84318330: 0xE791, 0x84318331: 0xE792,
	0x84318332: 0xE793, 0x84318333: 0xE794, 0x84318334: 0xE795,
	0x84318335: 0xE796,
}

// decodeJavaGB18030 mirrors Java 17 GB18030: single byte 0x80 -> U+FFFD, strict
// 4-byte bounds validation + 19 4-byte overrides (incl. 8135F437 -> U+E7C7),
// 0xA3A0 -> U+E5E5 + 19 2-byte overrides, native WHATWG GB18030 2-byte decode
// checked BEFORE GBK PUA fallback (preserving 0xA8BF -> U+01F9 and 0xFE50 -> U+2E81),
// and exact Java 17 GB18030 malformed lengths (b2 < 0x30 -> len 1; 0x3A..0x3F/0x7F/0xFF -> len 2).
func decodeJavaGB18030(raw []byte) []byte {
	dec := simplifiedchinese.GB18030.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var quad [4]byte
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b == 0x80 || b == 0xFF {
			sb.WriteRune(utf8.RuneError)
			i++
			continue
		}
		if b >= 0x81 && b <= 0xFE && i+1 < len(raw) {
			b2 := raw[i+1]
			if b2 >= 0x30 && b2 <= 0x39 {
				if i+3 < len(raw) {
					b3, b4 := raw[i+2], raw[i+3]
					if b3 >= 0x81 && b3 <= 0xFE {
						if b4 >= 0x30 && b4 <= 0x39 {
							qcode := (uint32(b) << 24) | (uint32(b2) << 16) | (uint32(b3) << 8) | uint32(b4)
							if r, ok := javaGB18030QuadOverrides[qcode]; ok {
								sb.WriteRune(r)
								i += 4
								continue
							}
							quad[0], quad[1], quad[2], quad[3] = b, b2, b3, b4
							if r, ok := decodeXTextSingleRune(dec, dstBuf[:], quad[:]); ok {
								sb.WriteRune(r)
								i += 4
								continue
							}
						}
						// Java 17 GB18030.Decoder: valid b1,b2,b3 + invalid/unmapped b4 -> malformed(4).
						sb.WriteRune(utf8.RuneError)
						i += 4
						continue
					}
					// Java 17 GB18030.Decoder: valid b1,b2 + invalid b3 (e.g. 81 30 80 30) -> malformed(3).
					sb.WriteRune(utf8.RuneError)
					i += 3
					continue
				}
				sb.WriteRune(utf8.RuneError)
				i = len(raw)
				continue
			}
			if b2 >= 0x40 && b2 <= 0xFE && b2 != 0x7F {
				code := (uint16(b) << 8) | uint16(b2)
				if code == 0xA3A0 {
					sb.WriteRune(0xE5E5)
					i += 2
					continue
				}
				if r, ok := javaGB18030Overrides[code]; ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
				pair[0], pair[1] = b, b2
				if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
				if pua, ok := lookupJavaGBKPUA(b, b2); ok {
					sb.WriteRune(pua)
					i += 2
					continue
				}
			}
			if b2 >= 0x3A {
				// Java 17 GB18030.Decoder: b2 in 0x3A..0x3F, 0x7F, 0xFF -> malformed(2);
				// b2 < 0x30 -> malformed(1).
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// decodeJavaJIS0208Pair mirrors Java 17 strict JIS X 0208 (rows 0xA1..0xA8 and
// 0xB0..0xF4, excluding NEC row 0xAD and IBM rows 0xF9..0xFC, with Java's 7 exact
// JIS X 0208 overrides such as 0xA1C1 -> U+301C). Shared by EUC-JP and ISO-2022-JP.
func decodeJavaJIS0208Pair(dec *encoding.Decoder, dst []byte, pair *[2]byte, b, b2 byte) (rune, bool) {
	if !((b >= 0xA1 && b <= 0xA8) || (b >= 0xB0 && b <= 0xF4)) || b2 < 0xA1 || b2 > 0xFE {
		return 0, false
	}
	code := (uint16(b) << 8) | uint16(b2)
	switch code {
	case 0xA1BD:
		return 0x2014, true
	case 0xA1C1:
		return 0x301C, true
	case 0xA1C2:
		return 0x2016, true
	case 0xA1DD:
		return 0x2212, true
	case 0xA1F1:
		return 0x00A2, true
	case 0xA1F2:
		return 0x00A3, true
	case 0xA2CC:
		return 0x00AC, true
	}
	pair[0], pair[1] = b, b2
	return decodeXTextSingleRune(dec, dst, pair[:])
}

// decodeJavaEUCJP mirrors Java 17 EUC-JP with exact JIS X 0208 table (rows
// 0xA1..0xA8, 0xB0..0xF4), JIS X 0212 (0x8F 3-byte), and EUC_JP.Decoder
// UNMAPPABLE[2]/UNMAPPABLE[3] consumption (e.g. a141 -> single U+FFFD).
func decodeJavaEUCJP(raw []byte) []byte {
	dec := japanese.EUCJP.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var dstBuf [4]byte
	var pairBuf [2]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b == 0x8F {
			if i+2 < len(raw) {
				if r, ok := decodeXTextSingleRune(dec, dstBuf[:], raw[i:i+3]); ok {
					sb.WriteRune(r)
					i += 3
					continue
				}
				sb.WriteRune(utf8.RuneError)
				i += 3
				continue
			}
			sb.WriteRune(utf8.RuneError)
			i = len(raw)
			continue
		}
		if i+1 < len(raw) {
			b2 := raw[i+1]
			if b == 0x8E && b2 >= 0xA1 && b2 <= 0xDF {
				sb.WriteRune(rune(0xFF61 + int(b2-0xA1)))
				i += 2
				continue
			}
			if r, ok := decodeJavaJIS0208Pair(dec, dstBuf[:], &pairBuf, b, b2); ok {
				sb.WriteRune(r)
				i += 2
				continue
			}
			// Java 17 EUC_JP.Decoder consumes 2 bytes (UNMAPPABLE[2]) for all invalid/unmapped
			// 2-byte high-bit sequences (including a141 -> single U+FFFD).
			sb.WriteRune(utf8.RuneError)
			i += 2
			continue
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// decodeJavaISO2022JP mirrors Java 17 ISO-2022-JP, sharing the exact Java JIS X 0208
// table with EUC-JP (e.g. 1b 24 42 21 41 1b 28 42 -> U+301C) and exact escape error
// consumption (e.g. unsupported 1b 24 28 44 consumes 3-byte escape -> U+FFFD + 'D').
func decodeJavaISO2022JP(raw []byte) []byte {
	const (
		isoModeASCII = iota
		isoModeJIS0201Roman
		isoModeJIS0201Kana
		isoModeJIS0208
	)
	dec := japanese.EUCJP.NewDecoder()
	// Mirror OpenJDK sun.nio.cs.ext.ISO2022_JP.Decoder:
	//   - SO (0x0E) saves currentState into previousState and enters JIS X 0201 Kana;
	//   - SI (0x0F) restores currentState from previousState;
	//   - valid ESC sequences update currentState directly without modifying previousState;
	//   - malformed ESC sequences emit U+FFFD without modifying currentState or previousState.
	currentState := isoModeASCII
	previousState := isoModeASCII
	var sb strings.Builder
	sb.Grow(len(raw))
	var dstBuf [4]byte
	var pairBuf [2]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b == 0x1B {
			if i+1 >= len(raw) {
				sb.WriteRune(utf8.RuneError)
				i++
				continue
			}
			b1 := raw[i+1]
			if b1 == '(' {
				if i+2 >= len(raw) {
					sb.WriteRune(utf8.RuneError)
					i += 2
					continue
				}
				switch raw[i+2] {
				case 'B':
					currentState = isoModeASCII
				case 'J':
					currentState = isoModeJIS0201Roman
				case 'I':
					currentState = isoModeJIS0201Kana
				default:
					sb.WriteRune(utf8.RuneError)
				}
				i += 3
				continue
			}
			if b1 == '$' {
				if i+2 >= len(raw) {
					sb.WriteRune(utf8.RuneError)
					i += 2
					continue
				}
				b2 := raw[i+2]
				if b2 == '@' || b2 == 'B' {
					currentState = isoModeJIS0208
				} else {
					// Unsupported ESC $ <x> (including ESC $ ( in 1b 24 28 44):
					// consume 3 bytes as malformed escape -> U+FFFD (leaving 'D' intact).
					sb.WriteRune(utf8.RuneError)
				}
				i += 3
				continue
			}
			// Unsupported ESC <x> (e.g. 1b 41): consume 2 bytes as malformed escape.
			sb.WriteRune(utf8.RuneError)
			i += 2
			continue
		}
		if b == 0x0E {
			previousState = currentState
			currentState = isoModeJIS0201Kana
			i++
			continue
		}
		if b == 0x0F {
			currentState = previousState
			i++
			continue
		}
		if b >= utf8.RuneSelf {
			sb.WriteRune(utf8.RuneError)
			i++
			continue
		}
		switch currentState {
		case isoModeASCII:
			sb.WriteByte(b)
			i++
		case isoModeJIS0201Roman:
			switch b {
			case '\\':
				sb.WriteRune(0x00A5)
			case '~':
				sb.WriteRune(0x203E)
			default:
				sb.WriteByte(b)
			}
			i++
		case isoModeJIS0201Kana:
			// Java 17 ISO_2022_JP.Decoder maps 0x00..0x5F in JIS X 0201 katakana mode
			// via (b + 0x80) -> U+FF40..U+FF9F (including 0x20 -> U+FF60).
			if b <= 0x5F {
				sb.WriteRune(rune(0xFF40 + int(b)))
			} else {
				sb.WriteRune(utf8.RuneError)
			}
			i++
		case isoModeJIS0208:
			if b < 0x21 || b > 0x7E {
				sb.WriteByte(b)
				i++
				continue
			}
			if i+1 >= len(raw) {
				sb.WriteRune(utf8.RuneError)
				i++
				continue
			}
			b2 := raw[i+1]
			if b2 < 0x21 || b2 > 0x7E {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
			if r, ok := decodeJavaJIS0208Pair(dec, dstBuf[:], &pairBuf, b|0x80, b2|0x80); ok {
				sb.WriteRune(r)
			} else {
				sb.WriteRune(utf8.RuneError)
			}
			i += 2
		}
	}
	return []byte(sb.String())
}

func isJavaEUCKRLead(b byte) bool {
	return (b >= 0xA1 && b <= 0xAC) || (b >= 0xB0 && b <= 0xC8) || (b >= 0xCA && b <= 0xFD)
}

// decodeJavaEUCKR mirrors Java 17 strict EUC-KR (KS X 1001 leads A1..AC, B0..C8, CA..FD
// + 0xA2E8 -> U+327E, excluding Windows-949 UHC and matching DoubleByte error lengths).
func decodeJavaEUCKR(raw []byte) []byte {
	dec := korean.EUCKR.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if isJavaEUCKRLead(b) && i+1 < len(raw) {
			b2 := raw[i+1]
			if b2 >= 0xA1 && b2 <= 0xFE {
				if b == 0xA2 && b2 == 0xE8 {
					sb.WriteRune(0x327E)
					i += 2
					continue
				}
				pair[0], pair[1] = b, b2
				if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
			}
			if b2 >= utf8.RuneSelf && !isJavaEUCKRLead(b2) {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// decodeJavaWindows949 mirrors Java 17 x-windows-949 (UHC + 0xC9/0xFE PUA blocks,
// without EUC-KR's 0xA2E8 mapping, and exact DoubleByte.Decoder error lengths).
func decodeJavaWindows949(raw []byte) []byte {
	dec := korean.EUCKR.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b >= 0x81 && b <= 0xFE && i+1 < len(raw) {
			b2 := raw[i+1]
			if b == 0xC9 && b2 >= 0xA1 && b2 <= 0xFE {
				sb.WriteRune(rune(0xE000 + int(b2-0xA1)))
				i += 2
				continue
			}
			if b == 0xFE && b2 >= 0xA1 && b2 <= 0xFE {
				sb.WriteRune(rune(0xE05E + int(b2-0xA1)))
				i += 2
				continue
			}
			if (b2 >= 0x41 && b2 <= 0x5A) || (b2 >= 0x61 && b2 <= 0x7A) || (b2 >= 0x81 && b2 <= 0xFE) {
				pair[0], pair[1] = b, b2
				if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
			}
			if b2 == 0x80 || b2 == 0xFF {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// javaCP949ExtraTable covers Java 17 x-IBM949 (cp949) rows 0x9A(A6..FE)..0xA0(A1..FE).
var javaCP949ExtraTable = [653]uint16{
	0x01C2, 0x2266, 0x2267, 0x212A, 0xFFE4, 0x02BA, 0xF843, 0x64F1, 0x7FAF, 0x9163, 0xF844, 0x9ABC,
	0x84B9, 0x54FD, 0x6243, 0x6AA0, 0x71B2, 0x754A, 0xF845, 0x96DE, 0x6772, 0x77BD, 0x8A41, 0x6831,
	0x69D3, 0x7B9C, 0x874C, 0x970D, 0x76E5, 0x9E1B, 0x9278, 0x4F5D, 0x50B4, 0x5ABE, 0x5AD7, 0xF846,
	0x750C, 0x89AF, 0x98B6, 0x63AC, 0x8DEA, 0x5DF9, 0x6F0C, 0x5C8C, 0x7B08, 0xF847, 0x9C2D, 0xF848,
	0x7CEF, 0x5583, 0x66E9, 0x8FFA, 0x4F5E, 0xF849, 0x5B65, 0xF84A, 0x977C, 0x601B, 0x95E5, 0x97C3,
	0x515A, 0x87F7, 0x7893, 0x83DF, 0x5484, 0x578C, 0x809A, 0x86AA, 0x6ED5, 0x706F, 0x9419, 0x7296,
	0x5E71, 0x57D3, 0x6994, 0x6DBC, 0x9B4E, 0x7658, 0x8182, 0x8821, 0x9462, 0x6ADF, 0x9B23, 0x6624,
	0x6CE0, 0x82D3, 0x86C9, 0x6F66, 0x826B, 0x8F64, 0x6F09, 0xF84B, 0x8F46, 0x7C5F, 0x857E, 0x8A84,
	0xF84C, 0x50C2, 0x9ACF, 0x7ABF, 0x51DB, 0x5EE9, 0xF84D, 0x6F13, 0x79BB, 0x87AD, 0x9B51, 0x75F3,
	0x5CA6, 0x5ABD, 0x87C7, 0x8B3E, 0x93DD, 0x9B18, 0x9B4D, 0x771B, 0x82FA, 0x8109, 0x4FDB, 0x8004,
	0x927E, 0x6FDB, 0x77C7, 0x7030, 0x7CDC, 0x95A9, 0xF84E, 0x6B02, 0x7254, 0x80D6, 0x9AE3, 0x9B74,
	0xF84F, 0x7FFB, 0x8F9F, 0x6C74, 0x8FAE, 0xF850, 0x99E2, 0x5F46, 0x8FF8, 0x9D07, 0x9EFC, 0x8760,
	0x4E30, 0x8451, 0x4EC6, 0x7F58, 0x82FB, 0x8709, 0x982B, 0x9B92, 0xF851, 0x8561, 0xF852, 0x9AF4,
	0x9EFB, 0x59A3, 0xF853, 0x6C98, 0x7765, 0x7BE6, 0x8153, 0x8F61, 0x9AC0, 0x64EF, 0x860B, 0xF854,
	0x9870, 0x9B22, 0x59D2, 0xF855, 0x6942, 0x69CE, 0x7B25, 0x69CA, 0x9460, 0x6B43, 0x9364, 0x970E,
	0x6BA4, 0x9C13, 0x566C, 0x5A7F, 0xF856, 0xF857, 0xF858, 0x5C20, 0x6103, 0xF859, 0x71F9, 0xF85A,
	0x5070, 0xF85B, 0x6308, 0x8258, 0x9704, 0x87C0, 0x7463, 0x53DF, 0xF85C, 0x666C, 0x6EB2, 0x795F,
	0xF85D, 0x9D89, 0x8671, 0x557B, 0xF85E, 0x7DE6, 0x77E7, 0xF85F, 0x843C, 0x8D0B, 0x9D08, 0x621E,
	0x904F, 0x5D52, 0x8AF3, 0x9EEF, 0x9785, 0x6B38, 0x769A, 0x7919, 0x9749, 0x9628, 0xF860, 0x7BDB,
	0x7C65, 0x7F98, 0x6554, 0x605A, 0xF861, 0xF862, 0x81D9, 0x8815, 0x8B8C, 0x5869, 0x995C, 0x5B30,
	0x7768, 0x7FF3, 0x854B, 0x9068, 0x5ABC, 0x8580, 0x9C2E, 0x8558, 0x8202, 0x86F9, 0x5401, 0x71A8,
	0x873F, 0x5E43, 0x885E, 0x56FF, 0x5E37, 0x8564, 0x9EDD, 0x9B3B, 0x6ABC, 0x73E2, 0x9F66, 0x6339,
	0x682E, 0x9823, 0x4EDE, 0x7725, 0x7CA2, 0x8014, 0x89DC, 0x8D6D, 0x67DE, 0x6F5C, 0x8695, 0x5D82,
	0x7634, 0x88C5, 0x7E94, 0x67E2, 0x86C6, 0x8C6C, 0x7CF4, 0x56C0, 0x5DD3, 0x78DA, 0x7FE6, 0x7A83,
	0x6904, 0x6883, 0x6662, 0x7445, 0x8E36, 0xF863, 0x566A, 0x7681, 0x7AC8, 0x7B0A, 0x7CF6, 0x7D5B,
	0x9BDB, 0x6A05, 0x8E64, 0x851F, 0x8098, 0x96BC, 0xF864, 0x8A3C, 0x75E3, 0xF865, 0x615A, 0x5231,
	0x60B5, 0x6C05, 0x7C00, 0x8734, 0x8E91, 0x6FFA, 0x7C37, 0x873B, 0x780C, 0x9746, 0x5CED, 0x7D83,
	0x9214, 0x9798, 0xF866, 0x8E85, 0x9AD1, 0x6031, 0x8471, 0x6467, 0xF867, 0x7503, 0x7B92, 0x97A6,
	0x9E81, 0x9EA4, 0xF868, 0x8233, 0x51B2, 0x6A47, 0xF869, 0x5DF5, 0x5FB4, 0x9D44, 0x5FF1, 0x62C6,
	0x6A50, 0x99C4, 0xF86A, 0x8759, 0x5E96, 0x70AE, 0x8216, 0x924B, 0x9784, 0xF86B, 0x84D6, 0x8E55,
	0x7627, 0xF86C, 0x9DF3, 0x7095, 0x5EE8, 0xF86D, 0x7BCB, 0xF86E, 0x769E, 0x9190, 0x9DBB, 0x944A,
	0x571C, 0x61FD, 0x9B1F, 0x5A93, 0x6033, 0x56C2, 0x7334, 0x7BCC, 0x5FFB, 0x8FC4, 0x9821, 0xAC02,
	0xAC0B, 0xAC79, 0xAC87, 0xAC93, 0xACE9, 0xACFA, 0xAD19, 0xAD28, 0xAD2B, 0xAD9B, 0xADD5, 0xADEC,
	0xAE02, 0xAE0F, 0xAE11, 0xAE27, 0xAE3C, 0xAE44, 0xAE49, 0xAE62, 0xAEA0, 0xAF04, 0xAF33, 0xAF4C,
	0xAF58, 0xAF5B, 0xAF68, 0xAF93, 0xAFB2, 0xAFBF, 0xAFD8, 0xAFE7, 0xB00D, 0xB021, 0xB060, 0xB090,
	0xB0BB, 0xB0EC, 0xB10F, 0xB11E, 0xB147, 0xB153, 0xB159, 0xB16F, 0xB17A, 0xB1A7, 0xB1B0, 0xB233,
	0xB2A7, 0xB2C1, 0xB2D1, 0xB2E0, 0xB331, 0xB338, 0xB368, 0xB36A, 0xB39C, 0xB3D3, 0xB400, 0xB40F,
	0xB42C, 0xB457, 0xB47F, 0xB4B4, 0xB4C1, 0xB4E7, 0xB52E, 0xB532, 0xB537, 0xB53F, 0xB568, 0xB584,
	0xB5F4, 0xB680, 0xB6B8, 0xB70C, 0xB7D0, 0xB80F, 0xB894, 0xB8DC, 0xB917, 0xB990, 0xB9DF, 0xB9FB,
	0xBA1C, 0xBA6B, 0xBA6D, 0xBA80, 0xBAAF, 0xBAC3, 0xBAE0, 0xBBC1, 0xBBD5, 0xBBDC, 0xBBE0, 0xBC0E,
	0xBC28, 0xBC37, 0xBC5C, 0xBC68, 0xBC98, 0xBC9C, 0xBCB9, 0xBCCC, 0xBCD2, 0xBCD3, 0xBCD4, 0xBD23,
	0xBD97, 0xBDB4, 0xBE18, 0xBE21, 0xBE28, 0xBE4B, 0xBE9C, 0xBEB4, 0xBEED, 0xBEF0, 0xBEF4, 0xBEFF,
	0xBF24, 0xBF5C, 0xBF78, 0xBFC0, 0xBFD5, 0xBFDD, 0xBFE8, 0xC004, 0xC020, 0xC059, 0xC074, 0xC0AE,
	0xC0B7, 0xC0BB, 0xC0C3, 0xC0C7, 0xC0CF, 0xC125, 0xC13F, 0xC151, 0xC157, 0xC193, 0xC1BB, 0xC28C,
	0xC2B3, 0xC2C0, 0xC2E6, 0xC302, 0xC30B, 0xC327, 0xC330, 0xC343, 0xC34C, 0xC37B, 0xC385, 0xC399,
	0xC3A0, 0xC3BC, 0xC3FC, 0xC43F, 0xC477, 0xC493, 0xC4D3, 0xC4D4, 0xC53C, 0xC53F, 0xC54F, 0xC55F,
	0xC590, 0xC5AB, 0xC5B6, 0xC5F1, 0xC5F3, 0xC61D, 0xC62B, 0xC63A, 0xC6B7, 0xC6DF, 0xC70B, 0xC736,
	0xC77B, 0xC7A7, 0xC7AA, 0xC807, 0xC814, 0xC81B, 0xC839, 0xC84B, 0xC890, 0xC89C, 0xC8A0, 0xC8AC,
	0xC8B0, 0xC8B8, 0xC8E8, 0xC8F0, 0xC8F1, 0xC92B, 0xC96D, 0xC9A4, 0xC9D4, 0xCA30, 0xCA57, 0xCA70,
	0xCA97, 0xCAA0, 0xCAD2, 0xCB2C, 0xCB80, 0xCBE5, 0xCBF0, 0xCC1F, 0xCC26, 0xCC2F, 0xCC3F, 0xCC42,
	0xCC71, 0xCC7C, 0xCCE3, 0xCCE5, 0xCD40, 0xCDC3, 0xCE3C, 0xCE7B, 0xCE97, 0xCEA9, 0xCEC8, 0xCEFD,
	0xCF19, 0xCF8D, 0xCF90, 0xCF9F, 0xCFAC, 0xCFBD, 0xD088, 0xD114, 0xD160, 0xD169, 0xD277, 0xD293,
	0xD2CD, 0xD2E7, 0xD30A, 0xD326, 0xD359, 0xD360, 0xD3B2, 0xD3B5, 0xD3C7, 0xD424, 0xD4B0, 0xD4E9,
	0xD505, 0xD510, 0xD519, 0xD520, 0xD524, 0xD55F, 0xD561, 0xD56C, 0xD571, 0xD5AC, 0xD5CF, 0xD62C,
	0xD6A9, 0xD6B8, 0xD6D5, 0xD70C, 0xD76D,
}

func isJavaCP949Lead(b byte) bool {
	return (b >= 0x8F && b <= 0xAC) || (b >= 0xB0 && b <= 0xFE)
}

func isJavaCP949Single(b byte) bool {
	return b < utf8.RuneSelf || (b >= 0x80 && b <= 0x84)
}

// decodeJavaCP949 mirrors Java 17 x-IBM949 (cp949): IBM single bytes 0x80..0x84,
// IBM PUA + extended Hanja/Hangul rows 0x8F..0xA0, KS X 1001 overrides, and exact
// DoubleByte.Decoder error lengths.
func decodeJavaCP949(raw []byte) []byte {
	dec := korean.EUCKR.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			if b == '\\' {
				// Java 17 x-IBM949 (cp949) maps 0x5C -> U+20A9 (Won sign); 0x82 maps to '\'.
				sb.WriteRune(0x20A9)
				i++
				continue
			}
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf && raw[i] != '\\' {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		switch b {
		case 0x80:
			sb.WriteRune(0x00A2)
			i++
			continue
		case 0x81:
			sb.WriteRune(0x00AC)
			i++
			continue
		case 0x82:
			sb.WriteByte('\\')
			i++
			continue
		case 0x83:
			sb.WriteRune(0x203E)
			i++
			continue
		case 0x84:
			sb.WriteRune(0x00A6)
			i++
			continue
		}
		if isJavaCP949Lead(b) && i+1 < len(raw) {
			b2 := raw[i+1]
			if b2 >= 0xA1 && b2 <= 0xFE {
				if b >= 0x8F && b <= 0x99 {
					sb.WriteRune(rune(0xE0BC + int(b-0x8F)*94 + int(b2-0xA1)))
					i += 2
					continue
				}
				if b == 0x9A && b2 <= 0xA5 {
					sb.WriteRune(rune(0xE4C6 + int(b2-0xA1)))
					i += 2
					continue
				}
				if b >= 0x9A && b <= 0xA0 {
					idx := int(b-0x9A)*94 + int(b2-0xA1) - 5
					sb.WriteRune(rune(javaCP949ExtraTable[idx]))
					i += 2
					continue
				}
				if b == 0xC9 {
					sb.WriteRune(rune(0xE000 + int(b2-0xA1)))
					i += 2
					continue
				}
				if b == 0xFE {
					sb.WriteRune(rune(0xE05E + int(b2-0xA1)))
					i += 2
					continue
				}
				code := (uint16(b) << 8) | uint16(b2)
				switch code {
				case 0xA1A4:
					sb.WriteRune(0x30FB)
					i += 2
					continue
				case 0xA1A9:
					sb.WriteRune(0x2010)
					i += 2
					continue
				case 0xA1AA:
					sb.WriteRune(0x2014)
					i += 2
					continue
				case 0xA1AD:
					sb.WriteRune(0x301C)
					i += 2
					continue
				case 0xA2A6:
					sb.WriteRune(0x02DC)
					i += 2
					continue
				case 0xA2C1:
					sb.WriteRune(0x25C9)
					i += 2
					continue
				}
				if code != 0xA2E6 && code != 0xA2E7 {
					pair[0], pair[1] = b, b2
					if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
						sb.WriteRune(r)
						i += 2
						continue
					}
				}
			}
			if !isJavaCP949Single(b2) && !isJavaCP949Lead(b2) {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// javaBig5CommonOverrides covers the 14 shared A1/A2 differences between Java 17
// Big5 / Big5-HKSCS and WHATWG Big5 (including 0xA145 -> U+2022).
var javaBig5CommonOverrides = map[uint16]rune{
	0xA145: 0x2022, 0xA14E: 0xFF64, 0xA15A: 0xFF3F, 0xA1C2: 0x203E,
	0xA1E3: 0x223C, 0xA1F2: 0x2641, 0xA1F3: 0x2609, 0xA1FE: 0x2571,
	0xA240: 0x2572, 0xA241: 0xFF0F, 0xA242: 0xFF3C, 0xA244: 0x00A5,
	0xA246: 0x00A2, 0xA247: 0x00A3,
}

var javaBig5C6A1Table = [94]rune{
	0x30FE, 0x309D, 0x309E, 0x3005, 0x3041, 0x3042, 0x3043, 0x3044, 0x3045, 0x3046,
	0x3047, 0x3048, 0x3049, 0x304A, 0x304B, 0x304C, 0x304D, 0x304E, 0x304F, 0x3050,
	0x3051, 0x3052, 0x3053, 0x3054, 0x3055, 0x3056, 0x3057, 0x3058, 0x3059, 0x305A,
	0x305B, 0x305C, 0x305D, 0x305E, 0x305F, 0x3060, 0x3061, 0x3062, 0x3063, 0x3064,
	0x3065, 0x3066, 0x3067, 0x3068, 0x3069, 0x306A, 0x306B, 0x306C, 0x306D, 0x306E,
	0x306F, 0x3070, 0x3071, 0x3072, 0x3073, 0x3074, 0x3075, 0x3076, 0x3077, 0x3078,
	0x3079, 0x307A, 0x307B, 0x307C, 0x307D, 0x307E, 0x307F, 0x3080, 0x3081, 0x3082,
	0x3083, 0x3084, 0x3085, 0x3086, 0x3087, 0x3088, 0x3089, 0x308A, 0x308B, 0x308C,
	0x308D, 0x308E, 0x308F, 0x3090, 0x3091, 0x3092, 0x3093, 0x30A1, 0x30A2, 0x30A3,
	0x30A4, 0x30A5, 0x30A6, 0x30A7,
}

var javaBig5C7Table = [155]rune{
	0x30A8, 0x30A9, 0x30AA, 0x30AB, 0x30AC, 0x30AD, 0x30AE, 0x30AF, 0x30B0, 0x30B1,
	0x30B2, 0x30B3, 0x30B4, 0x30B5, 0x30B6, 0x30B7, 0x30B8, 0x30B9, 0x30BA, 0x30BB,
	0x30BC, 0x30BD, 0x30BE, 0x30BF, 0x30C0, 0x30C1, 0x30C2, 0x30C3, 0x30C4, 0x30C5,
	0x30C6, 0x30C7, 0x30C8, 0x30C9, 0x30CA, 0x30CB, 0x30CC, 0x30CD, 0x30CE, 0x30CF,
	0x30D0, 0x30D1, 0x30D2, 0x30D3, 0x30D4, 0x30D5, 0x30D6, 0x30D7, 0x30D8, 0x30D9,
	0x30DA, 0x30DB, 0x30DC, 0x30DD, 0x30DE, 0x30DF, 0x30E0, 0x30E1, 0x30E2, 0x30E3,
	0x30E4, 0x30E5, 0x30E6, 0x30E7, 0x30E8, 0x30E9, 0x30EA, 0x30EB, 0x30EC, 0x30ED,
	0x30EE, 0x30EF, 0x30F0, 0x30F1, 0x30F2, 0x30F3, 0x30F4, 0x30F5, 0x30F6, 0x0414,
	0x0415, 0x0401, 0x0416, 0x0417, 0x0418, 0x0419, 0x041A, 0x041B, 0x041C, 0x0423,
	0x0424, 0x0425, 0x0426, 0x0427, 0x0428, 0x0429, 0x042A, 0x042B, 0x042C, 0x042D,
	0x042E, 0x042F, 0x0430, 0x0431, 0x0432, 0x0433, 0x0434, 0x0435, 0x0451, 0x0436,
	0x0437, 0x0438, 0x0439, 0x043A, 0x043B, 0x043C, 0x043D, 0x043E, 0x043F, 0x0440,
	0x0441, 0x0442, 0x0443, 0x0444, 0x0445, 0x0446, 0x0447, 0x0448, 0x0449, 0x044A,
	0x044B, 0x044C, 0x044D, 0x044E, 0x044F, 0x2460, 0x2461, 0x2462, 0x2463, 0x2464,
	0x2465, 0x2466, 0x2467, 0x2468, 0x2469, 0x2474, 0x2475, 0x2476, 0x2477, 0x2478,
	0x2479, 0x247A, 0x247B, 0x247C, 0x247D,
}

func isJavaBig5Lead(b byte) bool {
	return (b >= 0xA1 && b <= 0xC7) || (b >= 0xC9 && b <= 0xF9)
}

// decodeJavaBig5 mirrors Java 17 standard Big5 (excluding HKSCS lead bytes
// 0x81..0xA0, 0xC8, 0xFA..0xFE; applying Java's A1/A2 overrides, C6/C7 table,
// and exact DoubleByte.Decoder error lengths).
func decodeJavaBig5(raw []byte) []byte {
	dec := traditionalchinese.Big5.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if isJavaBig5Lead(b) && i+1 < len(raw) {
			b2 := raw[i+1]
			if (b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0xA1 && b2 <= 0xFE) {
				code := (uint16(b) << 8) | uint16(b2)
				if r, ok := javaBig5CommonOverrides[code]; ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
				if b == 0xC6 && b2 >= 0xA1 && b2 <= 0xFE {
					sb.WriteRune(javaBig5C6A1Table[b2-0xA1])
					i += 2
					continue
				}
				if b == 0xC7 && ((b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0xA1 && b2 <= 0xFC)) {
					idx := int(b2 - 0x40)
					if b2 >= 0xA1 {
						idx = 63 + int(b2-0xA1)
					}
					sb.WriteRune(javaBig5C7Table[idx])
					i += 2
					continue
				}
				unmapped := code == 0xA1C3 || code == 0xA1C5 ||
					(code >= 0xA3C0 && code <= 0xA3E1) ||
					code == 0xC7FD || code == 0xC7FE ||
					(code >= 0xF9D6 && code <= 0xF9FE)
				if !unmapped {
					pair[0], pair[1] = b, b2
					if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
						sb.WriteRune(r)
						i += 2
						continue
					}
				}
			}
			if b2 >= utf8.RuneSelf && !isJavaBig5Lead(b2) {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// javaBig5HKSCSExtraUnmapped lists the exact 86 non-range codes mapped by WHATWG
// Big5 that Java 17 Big5-HKSCS leaves unmapped (sorted for binary search).
var javaBig5HKSCSExtraUnmapped = [86]uint16{
	0x8E69, 0x8E6F, 0x8E7E, 0x8EAB, 0x8EB4, 0x8ECD, 0x8ED0, 0x8F57, 0x8F69, 0x8F6E,
	0x8FCB, 0x8FCC, 0x8FFE, 0x906D, 0x907A, 0x90DC, 0x90F1, 0x91BF, 0x9244, 0x92AF,
	0x92B0, 0x92B1, 0x92B2, 0x92C8, 0x92D1, 0x9447, 0x94CA, 0x95D9, 0x9644, 0x96ED,
	0x96FC, 0x9B76, 0x9B78, 0x9B7B, 0x9BC6, 0x9BDE, 0x9BEC, 0x9BF6, 0x9C42, 0x9C53,
	0x9C62, 0x9C68, 0x9C6B, 0x9C77, 0x9CBC, 0x9CBD, 0x9CD0, 0x9D57, 0x9D5A, 0x9DC4,
	0x9EA9, 0x9EEF, 0x9EFD, 0x9F60, 0x9F66, 0x9FCB, 0x9FD8, 0xA063, 0xA077, 0xA0D5,
	0xA0DF, 0xA0E4, 0xA1C3, 0xA1C5, 0xFA5F, 0xFA66, 0xFABD, 0xFAC5, 0xFAD5, 0xFB48,
	0xFBB8, 0xFBF3, 0xFBF9, 0xFC4F, 0xFC6C, 0xFCB9, 0xFCE2, 0xFCF1, 0xFDB7, 0xFDB8,
	0xFDBB, 0xFDF1, 0xFE52, 0xFE6F, 0xFEAA, 0xFEDD,
}

func isJavaBig5HKSCSUnmapped(code uint16) bool {
	if code >= 0xA3C0 && code <= 0xA3E1 {
		return true
	}
	lo, hi := 0, len(javaBig5HKSCSExtraUnmapped)-1
	for lo <= hi {
		mid := (lo + hi) / 2
		v := javaBig5HKSCSExtraUnmapped[mid]
		if code < v {
			hi = mid - 1
		} else if code > v {
			lo = mid + 1
		} else {
			return true
		}
	}
	return false
}

// decodeJavaBig5HKSCS mirrors Java 17 Big5-HKSCS (leads 0x87..0xFE, 20 exact
// overrides, 120 unmapped exclusions, and HKSCS.Decoder UNMAPPABLE[2] consumption).
func decodeJavaBig5HKSCS(raw []byte) []byte {
	dec := traditionalchinese.Big5.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if i+1 < len(raw) {
			b2 := raw[i+1]
			if b >= 0x87 && b <= 0xFE && ((b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0xA1 && b2 <= 0xFE)) {
				code := (uint16(b) << 8) | uint16(b2)
				if r, ok := javaBig5CommonOverrides[code]; ok {
					sb.WriteRune(r)
					i += 2
					continue
				}
				switch code {
				case 0xC6CF:
					sb.WriteRune(0x306B)
					i += 2
					continue
				case 0xC6D3:
					sb.WriteRune(0x306F)
					i += 2
					continue
				case 0xC6D5:
					sb.WriteRune(0x3071)
					i += 2
					continue
				case 0xC6D7:
					sb.WriteRune(0x3073)
					i += 2
					continue
				case 0xC6DE:
					sb.WriteRune(0x307A)
					i += 2
					continue
				case 0xC6DF:
					sb.WriteRune(0x307B)
					i += 2
					continue
				}
				if !isJavaBig5HKSCSUnmapped(code) {
					pair[0], pair[1] = b, b2
					if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
						sb.WriteRune(r)
						i += 2
						continue
					}
				}
			}
			// Java 17 HKSCS.Decoder consumes 2 bytes (UNMAPPABLE[2]) for all invalid/unmapped
			// high-bit pairs when at least 2 bytes remain.
			sb.WriteRune(utf8.RuneError)
			i += 2
			continue
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// decodeJavaWindows950 mirrors Java 17 x-windows-950 (MS950 / windows-950):
// Big5 base + exact Microsoft PUA rows (81..8D, 8E..A0, C6(A1..FE), C7..C8, FA..FE),
// 0xF9FE -> U+2593, 0xA3C0..0xA3E0 unmapped, and DoubleByte.Decoder error lengths.
func decodeJavaWindows950(raw []byte) []byte {
	dec := traditionalchinese.Big5.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b >= 0x81 && b <= 0xFE && i+1 < len(raw) {
			b2 := raw[i+1]
			if (b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0xA1 && b2 <= 0xFE) {
				col := int(b2 - 0x40)
				if b2 >= 0xA1 {
					col = 63 + int(b2-0xA1)
				}
				switch {
				case b >= 0x81 && b <= 0x8D:
					sb.WriteRune(rune(0xEEB8 + int(b-0x81)*157 + col))
					i += 2
					continue
				case b >= 0x8E && b <= 0xA0:
					sb.WriteRune(rune(0xE311 + int(b-0x8E)*157 + col))
					i += 2
					continue
				case b >= 0xFA && b <= 0xFE:
					sb.WriteRune(rune(0xE000 + int(b-0xFA)*157 + col))
					i += 2
					continue
				case b == 0xC6 && b2 >= 0xA1:
					sb.WriteRune(rune(0xF6B1 + int(b2-0xA1)))
					i += 2
					continue
				case b == 0xC7:
					sb.WriteRune(rune(0xF70F + col))
					i += 2
					continue
				case b == 0xC8:
					sb.WriteRune(rune(0xF7AC + col))
					i += 2
					continue
				}
				code := (uint16(b) << 8) | uint16(b2)
				if code == 0xF9FE {
					sb.WriteRune(0x2593)
					i += 2
					continue
				}
				if !(code >= 0xA3C0 && code <= 0xA3E0) {
					pair[0], pair[1] = b, b2
					if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
						sb.WriteRune(r)
						i += 2
						continue
					}
				}
			}
			if b2 == 0x80 || b2 == 0xFF {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// decodeJavaCP858 mirrors Java 17 IBM00858 (CP858): identical to IBM850
// except byte 0xD5 maps to U+20AC (Euro sign) instead of U+0131.
func decodeJavaCP858(raw []byte) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	for _, b := range raw {
		if b < utf8.RuneSelf {
			sb.WriteByte(b)
			continue
		}
		if b == 0xD5 {
			sb.WriteRune(0x20AC)
			continue
		}
		sb.WriteRune(charmap.CodePage850.DecodeByte(b))
	}
	return []byte(sb.String())
}

// javaCP950Overrides holds the exact non-formula pair differences between
// Corretto 17 x-IBM950 (CP950) and x-windows-950 (0x0000 marks explicitly unmapped).
var javaCP950Overrides = [][2]uint16{
	{0xA155, 0xFE31}, {0xA156, 0x2014}, {0xA157, 0xFE32}, {0xA158, 0xFE58}, {0xA1C2, 0x203E}, {0xA1E3, 0x223C}, {0xA1FD, 0xFF5C}, {0xA3E1, 0x0000},
	{0xC255, 0x5F5E}, {0xC6A1, 0x2460}, {0xC6A2, 0x2461}, {0xC6A3, 0x2462}, {0xC6A4, 0x2463}, {0xC6A5, 0x2464}, {0xC6A6, 0x2465}, {0xC6A7, 0x2466},
	{0xC6A8, 0x2467}, {0xC6A9, 0x2468}, {0xC6AA, 0x2469}, {0xC6AB, 0x2474}, {0xC6AC, 0x2475}, {0xC6AD, 0x2476}, {0xC6AE, 0x2477}, {0xC6AF, 0x2478},
	{0xC6B0, 0x2479}, {0xC6B1, 0x247A}, {0xC6B2, 0x247B}, {0xC6B3, 0x247C}, {0xC6B4, 0x247D}, {0xC6B5, 0x2170}, {0xC6B6, 0x2171}, {0xC6B7, 0x2172},
	{0xC6B8, 0x2173}, {0xC6B9, 0x2174}, {0xC6BA, 0x2175}, {0xC6BB, 0x2176}, {0xC6BC, 0x2177}, {0xC6BD, 0x2178}, {0xC6BE, 0x2179}, {0xC6BF, 0x4E36},
	{0xC6C0, 0x4E3F}, {0xC6C1, 0x4E85}, {0xC6C2, 0x4EA0}, {0xC6C3, 0x5182}, {0xC6C4, 0x5196}, {0xC6C5, 0x51AB}, {0xC6C6, 0x52F9}, {0xC6C7, 0x5338},
	{0xC6C8, 0x5369}, {0xC6C9, 0x53B6}, {0xC6CA, 0x590A}, {0xC6CB, 0x5B80}, {0xC6CC, 0x5DDB}, {0xC6CD, 0x5E7A}, {0xC6CE, 0x5E7F}, {0xC6CF, 0x5EF4},
	{0xC6D0, 0x5F50}, {0xC6D1, 0x5F61}, {0xC6D2, 0x6534}, {0xC6D3, 0x65E0}, {0xC6D4, 0x7592}, {0xC6D5, 0x7676}, {0xC6D6, 0x8FB5}, {0xC6D7, 0x96B6},
	{0xC6D8, 0x00A8}, {0xC6D9, 0xFF3E}, {0xC6DA, 0x30FD}, {0xC6DB, 0x30FE}, {0xC6DC, 0x309D}, {0xC6DD, 0x309E}, {0xC6DE, 0x02BA}, {0xC6DF, 0xF83E},
	{0xC6E0, 0x3005}, {0xC6E1, 0x3006}, {0xC6E2, 0x3007}, {0xC6E3, 0x30FC}, {0xC6E4, 0xFF3B}, {0xC6E5, 0xFF3D}, {0xC6E6, 0x273D}, {0xC6E7, 0x3041},
	{0xC6E8, 0x3042}, {0xC6E9, 0x3043}, {0xC6EA, 0x3044}, {0xC6EB, 0x3045}, {0xC6EC, 0x3046}, {0xC6ED, 0x3047}, {0xC6EE, 0x3048}, {0xC6EF, 0x3049},
	{0xC6F0, 0x304A}, {0xC6F1, 0x304B}, {0xC6F2, 0x304C}, {0xC6F3, 0x304D}, {0xC6F4, 0x304E}, {0xC6F5, 0x304F}, {0xC6F6, 0x3050}, {0xC6F7, 0x3051},
	{0xC6F8, 0x3052}, {0xC6F9, 0x3053}, {0xC6FA, 0x3054}, {0xC6FB, 0x3055}, {0xC6FC, 0x3056}, {0xC6FD, 0x3057}, {0xC6FE, 0x3058}, {0xC740, 0x3059},
	{0xC741, 0x305A}, {0xC742, 0x305B}, {0xC743, 0x305C}, {0xC744, 0x305D}, {0xC745, 0x305E}, {0xC746, 0x305F}, {0xC747, 0x3060}, {0xC748, 0x3061},
	{0xC749, 0x3062}, {0xC74A, 0x3063}, {0xC74B, 0x3064}, {0xC74C, 0x3065}, {0xC74D, 0x3066}, {0xC74E, 0x3067}, {0xC74F, 0x3068}, {0xC750, 0x3069},
	{0xC751, 0x306A}, {0xC752, 0x306B}, {0xC753, 0x306C}, {0xC754, 0x306D}, {0xC755, 0x306E}, {0xC756, 0x306F}, {0xC757, 0x3070}, {0xC758, 0x3071},
	{0xC759, 0x3072}, {0xC75A, 0x3073}, {0xC75B, 0x3074}, {0xC75C, 0x3075}, {0xC75D, 0x3076}, {0xC75E, 0x3077}, {0xC75F, 0x3078}, {0xC760, 0x3079},
	{0xC761, 0x307A}, {0xC762, 0x307B}, {0xC763, 0x307C}, {0xC764, 0x307D}, {0xC765, 0x307E}, {0xC766, 0x307F}, {0xC767, 0x3080}, {0xC768, 0x3081},
	{0xC769, 0x3082}, {0xC76A, 0x3083}, {0xC76B, 0x3084}, {0xC76C, 0x3085}, {0xC76D, 0x3086}, {0xC76E, 0x3087}, {0xC76F, 0x3088}, {0xC770, 0x3089},
	{0xC771, 0x308A}, {0xC772, 0x308B}, {0xC773, 0x308C}, {0xC774, 0x308D}, {0xC775, 0x308E}, {0xC776, 0x308F}, {0xC777, 0x3090}, {0xC778, 0x3091},
	{0xC779, 0x3092}, {0xC77A, 0x3093}, {0xC77B, 0x30A1}, {0xC77C, 0x30A2}, {0xC77D, 0x30A3}, {0xC77E, 0x30A4}, {0xC7A1, 0x30A5}, {0xC7A2, 0x30A6},
	{0xC7A3, 0x30A7}, {0xC7A4, 0x30A8}, {0xC7A5, 0x30A9}, {0xC7A6, 0x30AA}, {0xC7A7, 0x30AB}, {0xC7A8, 0x30AC}, {0xC7A9, 0x30AD}, {0xC7AA, 0x30AE},
	{0xC7AB, 0x30AF}, {0xC7AC, 0x30B0}, {0xC7AD, 0x30B1}, {0xC7AE, 0x30B2}, {0xC7AF, 0x30B3}, {0xC7B0, 0x30B4}, {0xC7B1, 0x30B5}, {0xC7B2, 0x30B6},
	{0xC7B3, 0x30B7}, {0xC7B4, 0x30B8}, {0xC7B5, 0x30B9}, {0xC7B6, 0x30BA}, {0xC7B7, 0x30BB}, {0xC7B8, 0x30BC}, {0xC7B9, 0x30BD}, {0xC7BA, 0x30BE},
	{0xC7BB, 0x30BF}, {0xC7BC, 0x30C0}, {0xC7BD, 0x30C1}, {0xC7BE, 0x30C2}, {0xC7BF, 0x30C3}, {0xC7C0, 0x30C4}, {0xC7C1, 0x30C5}, {0xC7C2, 0x30C6},
	{0xC7C3, 0x30C7}, {0xC7C4, 0x30C8}, {0xC7C5, 0x30C9}, {0xC7C6, 0x30CA}, {0xC7C7, 0x30CB}, {0xC7C8, 0x30CC}, {0xC7C9, 0x30CD}, {0xC7CA, 0x30CE},
	{0xC7CB, 0x30CF}, {0xC7CC, 0x30D0}, {0xC7CD, 0x30D1}, {0xC7CE, 0x30D2}, {0xC7CF, 0x30D3}, {0xC7D0, 0x30D4}, {0xC7D1, 0x30D5}, {0xC7D2, 0x30D6},
	{0xC7D3, 0x30D7}, {0xC7D4, 0x30D8}, {0xC7D5, 0x30D9}, {0xC7D6, 0x30DA}, {0xC7D7, 0x30DB}, {0xC7D8, 0x30DC}, {0xC7D9, 0x30DD}, {0xC7DA, 0x30DE},
	{0xC7DB, 0x30DF}, {0xC7DC, 0x30E0}, {0xC7DD, 0x30E1}, {0xC7DE, 0x30E2}, {0xC7DF, 0x30E3}, {0xC7E0, 0x30E4}, {0xC7E1, 0x30E5}, {0xC7E2, 0x30E6},
	{0xC7E3, 0x30E7}, {0xC7E4, 0x30E8}, {0xC7E5, 0x30E9}, {0xC7E6, 0x30EA}, {0xC7E7, 0x30EB}, {0xC7E8, 0x30EC}, {0xC7E9, 0x30ED}, {0xC7EA, 0x30EE},
	{0xC7EB, 0x30EF}, {0xC7EC, 0x30F0}, {0xC7ED, 0x30F1}, {0xC7EE, 0x30F2}, {0xC7EF, 0x30F3}, {0xC7F0, 0x30F4}, {0xC7F1, 0x30F5}, {0xC7F2, 0x30F6},
	{0xC7F3, 0x0410}, {0xC7F4, 0x0411}, {0xC7F5, 0x0412}, {0xC7F6, 0x0413}, {0xC7F7, 0x0414}, {0xC7F8, 0x0415}, {0xC7F9, 0x0401}, {0xC7FA, 0x0416},
	{0xC7FB, 0x0417}, {0xC7FC, 0x0418}, {0xC7FD, 0x0419}, {0xC7FE, 0x041A}, {0xC840, 0x041B}, {0xC841, 0x041C}, {0xC842, 0x041D}, {0xC843, 0x041E},
	{0xC844, 0x041F}, {0xC845, 0x0420}, {0xC846, 0x0421}, {0xC847, 0x0422}, {0xC848, 0x0423}, {0xC849, 0x0424}, {0xC84A, 0x0425}, {0xC84B, 0x0426},
	{0xC84C, 0x0427}, {0xC84D, 0x0428}, {0xC84E, 0x0429}, {0xC84F, 0x042A}, {0xC850, 0x042B}, {0xC851, 0x042C}, {0xC852, 0x042D}, {0xC853, 0x042E},
	{0xC854, 0x042F}, {0xC855, 0x0430}, {0xC856, 0x0431}, {0xC857, 0x0432}, {0xC858, 0x0433}, {0xC859, 0x0434}, {0xC85A, 0x0435}, {0xC85B, 0x0451},
	{0xC85C, 0x0436}, {0xC85D, 0x0437}, {0xC85E, 0x0438}, {0xC85F, 0x0439}, {0xC860, 0x043A}, {0xC861, 0x043B}, {0xC862, 0x043C}, {0xC863, 0x043D},
	{0xC864, 0x043E}, {0xC865, 0x043F}, {0xC866, 0x0440}, {0xC867, 0x0441}, {0xC868, 0x0442}, {0xC869, 0x0443}, {0xC86A, 0x0444}, {0xC86B, 0x0445},
	{0xC86C, 0x0446}, {0xC86D, 0x0447}, {0xC86E, 0x0448}, {0xC86F, 0x0449}, {0xC870, 0x044A}, {0xC871, 0x044B}, {0xC872, 0x044C}, {0xC873, 0x044D},
	{0xC874, 0x044E}, {0xC875, 0x044F}, {0xC876, 0x21E7}, {0xC877, 0x21B8}, {0xC878, 0x21B9}, {0xC879, 0x0000}, {0xC87A, 0x0000}, {0xC87B, 0x0000},
	{0xC87C, 0x0000}, {0xC87D, 0x0000}, {0xC87E, 0x0000}, {0xC8A1, 0x0000}, {0xC8A2, 0x0000}, {0xC8A3, 0x0000}, {0xC8A4, 0x0000}, {0xC8A5, 0x0000},
	{0xC8A6, 0x0000}, {0xC8A7, 0x0000}, {0xC8A8, 0x0000}, {0xC8A9, 0x0000}, {0xC8AA, 0x0000}, {0xC8AB, 0x0000}, {0xC8AC, 0x0000}, {0xC8AD, 0x0000},
	{0xC8AE, 0x0000}, {0xC8AF, 0x0000}, {0xC8B0, 0x0000}, {0xC8B1, 0x0000}, {0xC8B2, 0x0000}, {0xC8B3, 0x0000}, {0xC8B4, 0x0000}, {0xC8B5, 0x0000},
	{0xC8B6, 0x0000}, {0xC8B7, 0x0000}, {0xC8B8, 0x0000}, {0xC8B9, 0x0000}, {0xC8BA, 0x0000}, {0xC8BB, 0x0000}, {0xC8BC, 0x0000}, {0xC8BD, 0x0000},
	{0xC8BE, 0x0000}, {0xC8BF, 0x0000}, {0xC8C0, 0x0000}, {0xC8C1, 0x0000}, {0xC8C2, 0x0000}, {0xC8C3, 0x0000}, {0xC8C4, 0x0000}, {0xC8C5, 0x0000},
	{0xC8C6, 0x0000}, {0xC8C7, 0x0000}, {0xC8C8, 0x0000}, {0xC8C9, 0x0000}, {0xC8CA, 0x0000}, {0xC8CB, 0x0000}, {0xC8CC, 0x0000}, {0xC8CD, 0xFFE2},
	{0xC8CE, 0xFFE4}, {0xC8CF, 0xFF07}, {0xC8D0, 0xFF02}, {0xC8D1, 0x3231}, {0xC8D2, 0x2116}, {0xC8D3, 0x2121}, {0xC8D4, 0x0000}, {0xC8D5, 0x0000},
	{0xC8D6, 0x0000}, {0xC8D7, 0x0000}, {0xC8D8, 0x0000}, {0xC8D9, 0x0000}, {0xC8DA, 0x0000}, {0xC8DB, 0x0000}, {0xC8DC, 0x0000}, {0xC8DD, 0x0000},
	{0xC8DE, 0x0000}, {0xC8DF, 0x0000}, {0xC8E0, 0x0000}, {0xC8E1, 0x0000}, {0xC8E2, 0x0000}, {0xC8E3, 0x0000}, {0xC8E4, 0x0000}, {0xC8E5, 0x0000},
	{0xC8E6, 0x0000}, {0xC8E7, 0x0000}, {0xC8E8, 0x0000}, {0xC8E9, 0x0000}, {0xC8EA, 0x0000}, {0xC8EB, 0x0000}, {0xC8EC, 0x0000}, {0xC8ED, 0x0000},
	{0xC8EE, 0x0000}, {0xC8EF, 0x0000}, {0xC8F0, 0x0000}, {0xC8F1, 0x0000}, {0xC8F2, 0x0000}, {0xC8F3, 0x0000}, {0xC8F4, 0x0000}, {0xC8F5, 0x0000},
	{0xC8F6, 0x0000}, {0xC8F7, 0x0000}, {0xC8F8, 0x0000}, {0xC8F9, 0x0000}, {0xC8FA, 0x0000}, {0xC8FB, 0x0000}, {0xC8FC, 0x0000}, {0xC8FD, 0x0000},
	{0xC8FE, 0x0000}, {0xF286, 0x6491}, {0xF287, 0x691E}, {0xF288, 0x6EB8}, {0xF289, 0x309B}, {0xF28A, 0x309C}, {0xF28B, 0x2010}, {0xF28C, 0x00B4},
	{0xF28D, 0x2033}, {0xF28E, 0x3013}, {0xF28F, 0x2208}, {0xF290, 0x220B}, {0xF291, 0x2286}, {0xF292, 0x2287}, {0xF293, 0x2282}, {0xF294, 0x2283},
	{0xF295, 0x2227}, {0xF296, 0x2228}, {0xF297, 0x21D2}, {0xF298, 0x21D4}, {0xF299, 0x2200}, {0xF29A, 0x2203}, {0xF29B, 0x2312}, {0xF29C, 0x2202},
	{0xF29D, 0x2207}, {0xF29E, 0x226A}, {0xF29F, 0x226B}, {0xF2A0, 0x223D}, {0xF381, 0x221D}, {0xF382, 0x222C}, {0xF383, 0x212B}, {0xF384, 0x2030},
	{0xF385, 0x266F}, {0xF386, 0x266D}, {0xF387, 0x266A}, {0xF388, 0x2020}, {0xF389, 0x2021}, {0xF38A, 0x00B6}, {0xF38B, 0x25EF}, {0xF38C, 0x2501},
	{0xF38D, 0x2503}, {0xF38E, 0x250F}, {0xF38F, 0x2513}, {0xF390, 0x251B}, {0xF391, 0x2517}, {0xF392, 0x2523}, {0xF393, 0x2533}, {0xF394, 0x252B},
	{0xF395, 0x253B}, {0xF396, 0x254B}, {0xF397, 0x2520}, {0xF398, 0x252F}, {0xF399, 0x2528}, {0xF39A, 0x2537}, {0xF39B, 0x253F}, {0xF39C, 0x251D},
	{0xF39D, 0x2530}, {0xF39E, 0x2525}, {0xF39F, 0x2538}, {0xF3A0, 0x2542}, {0xF481, 0x4E00}, {0xF482, 0x4E28}, {0xF483, 0x4E59}, {0xF484, 0x4E8C},
	{0xF485, 0x4EBA}, {0xF486, 0x513F}, {0xF487, 0x5165}, {0xF488, 0x516B}, {0xF489, 0x51E0}, {0xF48A, 0x51F5}, {0xF48B, 0x5200}, {0xF48C, 0x529B},
	{0xF48D, 0x5315}, {0xF48E, 0x531A}, {0xF48F, 0x5341}, {0xF490, 0x535C}, {0xF491, 0x5382}, {0xF492, 0x53C8}, {0xF493, 0x53E3}, {0xF494, 0x56D7},
	{0xF495, 0x571F}, {0xF496, 0x58EB}, {0xF497, 0x5915}, {0xF498, 0x5927}, {0xF499, 0x5973}, {0xF49A, 0x5B50}, {0xF49B, 0x5BF8}, {0xF49C, 0x5C0F},
	{0xF49D, 0x5C22}, {0xF49E, 0x5C38}, {0xF49F, 0x5C6E}, {0xF4A0, 0x5C71}, {0xF581, 0x5DE5}, {0xF582, 0x5DF1}, {0xF583, 0x5DFE}, {0xF584, 0x5E72},
	{0xF585, 0x5EFE}, {0xF586, 0x5F0B}, {0xF587, 0x5F13}, {0xF588, 0x5F73}, {0xF589, 0x5FC3}, {0xF58A, 0x6208}, {0xF58B, 0x6236}, {0xF58C, 0x624B},
	{0xF58D, 0x652F}, {0xF58E, 0x6587}, {0xF58F, 0x6597}, {0xF590, 0x65A4}, {0xF591, 0x65B9}, {0xF592, 0x65E5}, {0xF593, 0x66F0}, {0xF594, 0x6708},
	{0xF595, 0x6728}, {0xF596, 0x6B20}, {0xF597, 0x6B62}, {0xF598, 0x6B79}, {0xF599, 0x6BB3}, {0xF59A, 0x6BCB}, {0xF59B, 0x6BD4}, {0xF59C, 0x6BDB},
	{0xF59D, 0x6C0F}, {0xF59E, 0x6C14}, {0xF59F, 0x6C34}, {0xF5A0, 0x706B}, {0xF681, 0x722A}, {0xF682, 0x7236}, {0xF683, 0x723B}, {0xF684, 0x723F},
	{0xF685, 0x7247}, {0xF686, 0x7259}, {0xF687, 0x725B}, {0xF688, 0x72AC}, {0xF689, 0x7384}, {0xF68A, 0x7389}, {0xF68B, 0x74DC}, {0xF68C, 0x74E6},
	{0xF68D, 0x7518}, {0xF68E, 0x751F}, {0xF68F, 0x7528}, {0xF690, 0x7530}, {0xF691, 0x758B}, {0xF692, 0x767D}, {0xF693, 0x76AE}, {0xF694, 0x76BF},
	{0xF695, 0x76EE}, {0xF696, 0x77DB}, {0xF697, 0x77E2}, {0xF698, 0x77F3}, {0xF699, 0x793A}, {0xF69A, 0x79B8}, {0xF69B, 0x79BE}, {0xF69C, 0x7A74},
	{0xF69D, 0x7ACB}, {0xF69E, 0x7AF9}, {0xF69F, 0x7C73}, {0xF6A0, 0x7CF8}, {0xF781, 0x7F36}, {0xF782, 0x7F51}, {0xF783, 0x7F8A}, {0xF784, 0x7FBD},
	{0xF785, 0x8001}, {0xF786, 0x800C}, {0xF787, 0x8012}, {0xF788, 0x8033}, {0xF789, 0x807F}, {0xF78A, 0x8089}, {0xF78B, 0x81E3}, {0xF78C, 0x81EA},
	{0xF78D, 0x81F3}, {0xF78E, 0x81FC}, {0xF78F, 0x820C}, {0xF790, 0x821B}, {0xF791, 0x821F}, {0xF792, 0x826E}, {0xF793, 0x8272}, {0xF794, 0x8278},
	{0xF795, 0x864D}, {0xF796, 0x866B}, {0xF797, 0x8840}, {0xF798, 0x884C}, {0xF799, 0x8863}, {0xF79A, 0x897E}, {0xF79B, 0x898B}, {0xF79C, 0x89D2},
	{0xF79D, 0x8A00}, {0xF79E, 0x8C37}, {0xF79F, 0x8C46}, {0xF7A0, 0x8C55}, {0xF881, 0x8C78}, {0xF882, 0x8C9D}, {0xF883, 0x8D64}, {0xF884, 0x8D70},
	{0xF885, 0x8DB3}, {0xF886, 0x8EAB}, {0xF887, 0x8ECA}, {0xF888, 0x8F9B}, {0xF889, 0x8FB0}, {0xF88A, 0x9091}, {0xF88B, 0x9149}, {0xF88C, 0x91C6},
	{0xF88D, 0x91CC}, {0xF88E, 0x91D1}, {0xF88F, 0x9577}, {0xF890, 0x9580}, {0xF891, 0x961C}, {0xF892, 0x96B9}, {0xF893, 0x96E8}, {0xF894, 0x9752},
	{0xF895, 0x975E}, {0xF896, 0x9762}, {0xF897, 0x9769}, {0xF898, 0x97CB}, {0xF899, 0x97ED}, {0xF89A, 0x97F3}, {0xF89B, 0x9801}, {0xF89C, 0x98A8},
	{0xF89D, 0x98DB}, {0xF89E, 0x98DF}, {0xF89F, 0x9996}, {0xF8A0, 0x9999}, {0xF981, 0x99AC}, {0xF982, 0x9AA8}, {0xF983, 0x9AD8}, {0xF984, 0x9ADF},
	{0xF985, 0x9B25}, {0xF986, 0x9B2F}, {0xF987, 0x9B32}, {0xF988, 0x9B3C}, {0xF989, 0x9B5A}, {0xF98A, 0x9CE5}, {0xF98B, 0x9E75}, {0xF98C, 0x9E7F},
	{0xF98D, 0x9EA5}, {0xF98E, 0x9EBB}, {0xF98F, 0x9EC3}, {0xF990, 0x9ECD}, {0xF991, 0x9ED1}, {0xF992, 0x9EF9}, {0xF993, 0x9EFD}, {0xF994, 0x9F0E},
	{0xF995, 0x9F13}, {0xF996, 0x9F20}, {0xF997, 0x9F3B}, {0xF998, 0x9F4A}, {0xF999, 0x9F52}, {0xF99A, 0x9F8D}, {0xF99B, 0x9F9C}, {0xF99C, 0x9FA0},
	{0xF99D, 0xF83F}, {0xF99E, 0xF840}, {0xF99F, 0xF841}, {0xF9A0, 0xF842}, {0xF9D6, 0xF813}, {0xF9D7, 0xF814}, {0xF9D8, 0xF815}, {0xF9D9, 0xF816},
	{0xF9DA, 0xF817}, {0xF9DB, 0xF818}, {0xF9DC, 0xF819}, {0xF9DD, 0xF81A}, {0xF9DE, 0xF81B}, {0xF9DF, 0xF81C}, {0xF9E0, 0xF81D}, {0xF9E1, 0xF81E},
	{0xF9E2, 0xF81F}, {0xF9E3, 0xF820}, {0xF9E4, 0xF821}, {0xF9E5, 0xF822}, {0xF9E6, 0xF823}, {0xF9E7, 0xF824}, {0xF9E8, 0xF825}, {0xF9E9, 0xF826},
	{0xF9EA, 0xF827}, {0xF9EB, 0xF828}, {0xF9EC, 0xF829}, {0xF9ED, 0xF82A}, {0xF9EE, 0xF82B}, {0xF9EF, 0xF82C}, {0xF9F0, 0xF82D}, {0xF9F1, 0xF82E},
	{0xF9F2, 0xF82F}, {0xF9F3, 0xF830}, {0xF9F4, 0xF831}, {0xF9F5, 0xF832}, {0xF9F6, 0xF833}, {0xF9F7, 0xF834}, {0xF9F8, 0xF835}, {0xF9F9, 0xF836},
	{0xF9FA, 0xF837}, {0xF9FB, 0xF838}, {0xF9FC, 0xF839}, {0xF9FD, 0xF83A}, {0xF9FE, 0xF83B},
}

func lookupJavaCP950Override(code uint16) (rune, bool) {
	lo, hi := 0, len(javaCP950Overrides)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if javaCP950Overrides[mid][0] < code {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(javaCP950Overrides) && javaCP950Overrides[lo][0] == code {
		return rune(javaCP950Overrides[lo][1]), true
	}
	return 0, false
}

// decodeJavaCP950 mirrors Java 17 x-IBM950 (CP950), distinct from x-windows-950 (MS950).
func decodeJavaCP950(raw []byte) []byte {
	dec := traditionalchinese.Big5.NewDecoder()
	var sb strings.Builder
	sb.Grow(len(raw))
	var pair [2]byte
	var dstBuf [4]byte
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b >= 0x81 && b <= 0xFE && i+1 < len(raw) {
			b2 := raw[i+1]
			if ((b >= 0x81 && b <= 0x8B) && (b2 >= 0x81 && b2 <= 0xA0)) || (b == 0x8C && (b2 == 0x81 || b2 == 0x82)) {
				sb.WriteRune(rune(0xF6B1 + int(b-0x81)*32 + int(b2-0x81)))
				i += 2
				continue
			}
			if b == 0xA3 && b2 >= 0xC0 && b2 <= 0xE0 {
				if b2 == 0xE0 {
					sb.WriteRune(0x2421)
				} else {
					sb.WriteRune(rune(0x2400 + int(b2-0xC0)))
				}
				i += 2
				continue
			}
			code := (uint16(b) << 8) | uint16(b2)
			if r, hit := lookupJavaCP950Override(code); hit {
				if r != 0 {
					sb.WriteRune(r)
					i += 2
					continue
				}
			} else if (b2 >= 0x40 && b2 <= 0x7E) || (b2 >= 0xA1 && b2 <= 0xFE) {
				col := int(b2 - 0x40)
				if b2 >= 0xA1 {
					col = 63 + int(b2-0xA1)
				}
				switch {
				case b >= 0x81 && b <= 0x8D:
					sb.WriteRune(rune(0xEEB8 + int(b-0x81)*157 + col))
					i += 2
					continue
				case b >= 0x8E && b <= 0xA0:
					sb.WriteRune(rune(0xE311 + int(b-0x8E)*157 + col))
					i += 2
					continue
				case b >= 0xFA && b <= 0xFE:
					sb.WriteRune(rune(0xE000 + int(b-0xFA)*157 + col))
					i += 2
					continue
				}
				if code == 0xF9FE {
					sb.WriteRune(0x2593)
					i += 2
					continue
				}
				if !(code >= 0xA3C0 && code <= 0xA3E0) {
					pair[0], pair[1] = b, b2
					if r, ok := decodeXTextSingleRune(dec, dstBuf[:], pair[:]); ok {
						sb.WriteRune(r)
						i += 2
						continue
					}
				}
			}
			if b2 == 0x80 || b2 == 0xFF {
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// decodeJavaCESU8 mirrors Java 17 CESU-8 (UTF-8 without 4-byte sequences,
// combining adjacent 3-byte UTF-16 surrogate pairs ED A0..AF 80..BF + ED B0..BF 80..BF,
// accepting validly encoded 3-byte U+FFFD = EF BF BD, and consuming 2 bytes on a valid
// 2-byte prefix of a malformed 3-byte sequence per sun.nio.cs.CESU_8.Decoder).
func decodeJavaCESU8(raw []byte) []byte {
	var sb strings.Builder
	sb.Grow(len(raw))
	decode3Surr := func(off int) (rune, bool) {
		if off+2 >= len(raw) || raw[off] != 0xED {
			return 0, false
		}
		b1, b2 := raw[off+1], raw[off+2]
		if b1 < 0xA0 || b1 > 0xBF || (b2&0xC0) != 0x80 {
			return 0, false
		}
		return rune(((int(raw[off]&0x0F) << 12) | (int(b1&0x3F) << 6) | int(b2&0x3F))), true
	}
	for i := 0; i < len(raw); {
		b := raw[i]
		if b < utf8.RuneSelf {
			start := i
			for i < len(raw) && raw[i] < utf8.RuneSelf {
				i++
			}
			sb.Write(raw[start:i])
			continue
		}
		if b >= 0xC2 && b <= 0xDF && i+1 < len(raw) && (raw[i+1]&0xC0) == 0x80 {
			r, sz := utf8.DecodeRune(raw[i : i+2])
			if sz == 2 {
				sb.WriteRune(r)
				i += 2
				continue
			}
		}
		if b == 0xED {
			if s1, ok := decode3Surr(i); ok {
				if s1 >= 0xD800 && s1 <= 0xDBFF {
					if s2, ok2 := decode3Surr(i + 3); ok2 && s2 >= 0xDC00 && s2 <= 0xDFFF {
						sb.WriteRune(utf16.DecodeRune(s1, s2))
						i += 6
						continue
					}
				}
				sb.WriteByte('?')
				i += 3
				continue
			}
		}
		if b >= 0xE0 && b <= 0xEF {
			if i+2 < len(raw) {
				r, sz := utf8.DecodeRune(raw[i : i+3])
				if sz == 3 {
					sb.WriteRune(r)
					i += 3
					continue
				}
			}
			// Valid 2-byte prefix of a malformed/truncated 3-byte CESU-8 sequence
			// consumes 2 bytes as a single U+FFFD (e.g. e2 82 41 -> efbfbd 41).
			if i+1 < len(raw) {
				b1 := raw[i+1]
				if (b == 0xE0 && b1 >= 0xA0 && b1 <= 0xBF) || (b >= 0xE1 && b <= 0xEF && (b1&0xC0) == 0x80) {
					sb.WriteRune(utf8.RuneError)
					i += 2
					continue
				}
			}
		}
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return []byte(sb.String())
}

// lookupJettyCachedContentTypeCharset mirrors Jetty 9.4 MimeTypes.CACHE
// (case-insensitive exact lookup on the raw Content-Type header string).
func lookupJettyCachedContentTypeCharset(ct string) (string, bool) {
	switch strings.ToLower(ct) {
	case "application/json", "text/json",
		"application/json;charset=utf-8", "application/json; charset=utf-8",
		"text/json;charset=utf-8", "text/json; charset=utf-8",
		"text/plain;charset=utf-8", "text/plain; charset=utf-8",
		"text/html;charset=utf-8", "text/html; charset=utf-8",
		"text/xml;charset=utf-8", "text/xml; charset=utf-8":
		return "utf-8", true
	case "application/json;charset=iso-8859-1", "application/json; charset=iso-8859-1",
		"text/json;charset=iso-8859-1", "text/json; charset=iso-8859-1",
		"text/plain;charset=iso-8859-1", "text/plain; charset=iso-8859-1",
		"text/html;charset=iso-8859-1", "text/html; charset=iso-8859-1",
		"text/xml;charset=iso-8859-1", "text/xml; charset=iso-8859-1":
		return "iso-8859-1", true
	default:
		return "", false
	}
}

// extractJettyCharsetFromContentType mirrors Jetty 9.4 MimeTypes.getCharsetFromContentType
// state machine verbatim: tracks quoted parameter values (ignoring ';' inside "..."),
// matches lowercase "charset" ONLY, skips ASCII space ' ' (NOT '\t'), and returns
// ("", true) for explicit quoted empty `charset=""` vs ("", false) for absent / `charset=`.
func extractJettyCharsetFromContentType(ct string) (string, bool) {
	state := 0
	start := 0
	inQuotes := false
	for i := 0; i < len(ct); i++ {
		c := ct[i]
		if inQuotes && state != 10 {
			if c == '"' {
				inQuotes = false
			}
			continue
		}
		if c == ';' && state <= 8 {
			state = 1
			continue
		}
		switch state {
		case 0:
			if c == '"' {
				inQuotes = true
			}
		case 1:
			if c == 'c' {
				state = 2
			} else if c != ' ' {
				state = 0
			}
		case 2:
			if c == 'h' {
				state = 3
			} else {
				state = 0
			}
		case 3:
			if c == 'a' {
				state = 4
			} else {
				state = 0
			}
		case 4:
			if c == 'r' {
				state = 5
			} else {
				state = 0
			}
		case 5:
			if c == 's' {
				state = 6
			} else {
				state = 0
			}
		case 6:
			if c == 'e' {
				state = 7
			} else {
				state = 0
			}
		case 7:
			if c == 't' {
				state = 8
			} else {
				state = 0
			}
		case 8:
			if c == '=' {
				state = 9
			} else if c != ' ' {
				state = 0
			}
		case 9:
			if c == ' ' {
				continue
			}
			if c == '"' {
				inQuotes = true
				start = i + 1
				state = 10
			} else {
				start = i
				state = 10
			}
		case 10:
			if (!inQuotes && (c == ';' || c == ' ')) || (inQuotes && c == '"') {
				return ct[start:i], true
			}
		}
	}
	if state == 10 {
		return ct[start:], true
	}
	return "", false
}

// checkJavaBodySize mirrors java-tron Util.checkBodySize (Util.java:429-437),
// enforcing the configured limit against the decoded UTF-8 byte length.
func checkJavaBodySize(decoded []byte, limit int) error {
	if limit > 0 && len(decoded) > limit {
		return newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
			fmt.Sprintf("body size is too big, the limit is %d", limit), true)
	}
	return nil
}

type javaServletCharset struct {
	canonical string
	rawName   string
}

// resolveJavaServletCharset resolves and validates the request's Content-Type
// character encoding BEFORE reading request bytes (matching Jetty Request.getReader()).
func resolveJavaServletCharset(r *http.Request) (javaServletCharset, error) {
	rawCharset := ""
	hasCharset := false
	if r != nil {
		if ct := r.Header.Get("Content-Type"); ct != "" {
			if cachedCS, ok := lookupJettyCachedContentTypeCharset(ct); ok {
				return javaServletCharset{canonical: cachedCS, rawName: cachedCS}, nil
			}
			rawCharset, hasCharset = extractJettyCharsetFromContentType(ct)
		}
	}
	if !hasCharset {
		return javaServletCharset{canonical: "iso-8859-1", rawName: "iso-8859-1"}, nil
	}
	if rawCharset == "" {
		return javaServletCharset{}, newJavaHTTPException("java.io.UnsupportedEncodingException", "", false)
	}
	canonical := canonicalJava17Charset(strings.ToLower(rawCharset))
	if canonical == "" {
		return javaServletCharset{}, newJavaHTTPException("java.io.UnsupportedEncodingException", rawCharset, false)
	}
	return javaServletCharset{canonical: canonical, rawName: rawCharset}, nil
}

// canonicalJava17Charset maps exact Java 17 Charset canonical names and aliases
// (verified directly against Corretto 17 Charset.forName / aliases()).
func canonicalJava17Charset(lower string) string {
	switch lower {
	case "utf-8", "utf8", "unicode-1-1-utf-8":
		return "utf-8"
	case "iso-8859-1", "iso_8859-1", "iso8859-1", "iso8859_1", "iso_8859_1", "latin1", "l1", "ibm819", "ibm-819", "cp819", "csisolatin1", "8859_1", "819", "iso-ir-100", "iso_8859-1:1987":
		return "iso-8859-1"
	case "us-ascii", "ascii", "ansi_x3.4-1968", "ansi_x3.4-1986", "iso646-us", "iso_646.irv:1983", "iso_646.irv:1991", "cp367", "ibm367", "csascii", "iso-ir-6", "ascii7", "default", "646", "us":
		return "us-ascii"
	case "windows-1252", "cp1252", "ibm1252", "ibm-1252", "cp5348":
		return "windows-1252"
	case "windows-1250", "cp1250", "cp5346":
		return "windows-1250"
	case "windows-1251", "cp1251", "cp5347", "ansi-1251":
		return "windows-1251"
	case "windows-1253", "cp1253", "cp5349":
		return "windows-1253"
	case "windows-1254", "cp1254", "cp5350":
		return "windows-1254"
	case "windows-1255", "cp1255":
		return "windows-1255"
	case "windows-1256", "cp1256":
		return "windows-1256"
	case "windows-1257", "cp1257", "cp5353":
		return "windows-1257"
	case "windows-1258", "cp1258":
		return "windows-1258"
	case "iso-8859-2", "iso_8859-2", "iso8859-2", "iso8859_2", "iso_8859-2:1987", "latin2", "l2", "csisolatin2", "ibm912", "ibm-912", "cp912", "8859_2", "912", "iso-ir-101":
		return "iso-8859-2"
	case "iso-8859-3", "iso_8859-3", "iso8859-3", "iso8859_3", "iso_8859-3:1988", "latin3", "l3", "csisolatin3", "ibm913", "ibm-913", "cp913", "8859_3", "913", "iso-ir-109":
		return "iso-8859-3"
	case "iso-8859-4", "iso_8859-4", "iso8859-4", "iso8859_4", "iso_8859-4:1988", "latin4", "l4", "csisolatin4", "ibm914", "ibm-914", "cp914", "8859_4", "914", "iso-ir-110":
		return "iso-8859-4"
	case "iso-8859-5", "iso_8859-5", "iso8859-5", "iso8859_5", "iso_8859-5:1988", "cyrillic", "csisolatincyrillic", "ibm915", "ibm-915", "cp915", "8859_5", "915", "iso-ir-144":
		return "iso-8859-5"
	case "iso-8859-6", "iso_8859-6", "iso8859-6", "iso8859_6", "iso_8859-6:1987", "arabic", "csisolatinarabic", "asmo-708", "ecma-114", "ibm1089", "ibm-1089", "cp1089", "8859_6", "1089", "iso-ir-127":
		return "iso-8859-6"
	case "iso-8859-7", "iso_8859-7", "iso8859-7", "iso8859_7", "iso_8859-7:1987", "greek", "greek8", "csisolatingreek", "elot_928", "ecma-118", "sun_eu_greek", "ibm813", "ibm-813", "cp813", "8859_7", "813", "iso-ir-126":
		return "iso-8859-7"
	case "iso-8859-8", "iso_8859-8", "iso8859-8", "iso8859_8", "iso_8859-8:1988", "hebrew", "csisolatinhebrew", "ibm916", "ibm-916", "cp916", "8859_8", "916", "iso-ir-138":
		return "iso-8859-8"
	case "iso-8859-9", "iso_8859-9", "iso8859-9", "iso8859_9", "iso_8859-9:1989", "latin5", "l5", "csisolatin5", "ibm920", "ibm-920", "cp920", "8859_9", "920", "iso-ir-148":
		return "iso-8859-9"
	case "iso-8859-11", "iso8859_11", "x-iso-8859-11":
		return "iso-8859-11"
	case "tis-620", "tis620", "tis620.2533":
		return "tis-620"
	case "iso-8859-13", "iso_8859-13", "iso8859-13", "iso8859_13", "8859_13":
		return "iso-8859-13"
	case "iso-8859-15", "iso_8859-15", "iso8859-15", "iso8859_15", "latin9", "latin-9", "l9", "latin0", "ibm923", "ibm-923", "cp923", "8859_15", "923", "csisolatin9", "csisolatin0", "csiso885915", "iso8859_15_fdis":
		return "iso-8859-15"
	case "iso-8859-16", "iso_8859-16", "iso8859_16", "latin10", "l10", "csiso885916", "iso-ir-226", "iso_8859-16:2001":
		return "iso-8859-16"
	case "koi8-r", "koi8_r", "koi8", "cskoi8r":
		return "koi8-r"
	case "koi8-u", "koi8_u":
		return "koi8-u"
	case "ibm437", "437", "cp437", "cspc8codepage437", "ibm-437", "windows-437":
		return "ibm437"
	case "ibm850", "cp850", "cspc850multilingual", "850", "ibm-850":
		return "ibm850"
	case "ibm00858", "cp858", "cp00858", "ibm858", "ibm-858", "ccsid00858", "858", "pc-multilingual-850+euro":
		return "cp858"
	case "ibm852", "cp852", "cspcp852", "852", "ibm-852":
		return "ibm852"
	case "ibm866", "cp866", "csibm866", "866", "ibm-866":
		return "ibm866"
	case "cesu-8", "cesu8", "cscesu-8":
		return "cesu-8"
	case "utf-16be", "utf_16be", "x-utf-16be", "iso-10646-ucs-2", "unicodebigunmarked":
		return "utf-16be"
	case "utf-16le", "utf_16le", "x-utf-16le", "unicodelittleunmarked":
		return "utf-16le"
	case "utf-16", "utf_16", "utf16", "unicode", "unicodebig":
		return "utf-16"
	case "utf-32", "utf_32", "utf32":
		return "utf-32"
	case "utf-32be", "utf_32be", "x-utf-32be", "x-utf-32be-bom", "utf_32be_bom", "utf-32be-bom":
		return "utf-32be"
	case "utf-32le", "utf_32le", "x-utf-32le", "x-utf-32le-bom", "utf_32le_bom", "utf-32le-bom":
		return "utf-32le"
	case "shift_jis", "sjis", "shift-jis", "x-sjis", "ms_kanji", "csshiftjis":
		return "shift_jis"
	case "windows-31j", "ms932", "windows-932", "cswindows31j":
		return "windows-31j"
	case "cp932", "x-ibm942c", "ibm932", "x-ibm932", "ibm-932", "ibm942c", "ibm-942c", "942c", "932", "cp942c":
		return "cp932"
	case "gbk", "cp936", "windows-936":
		return "gbk"
	case "ms936", "ms_936", "x-mswin-936":
		return "ms936"
	case "gb2312", "euc-cn", "x-euc-cn", "euccn", "euc_cn", "gb2312-80", "gb2312-1980":
		return "gb2312"
	case "gb18030", "gb18030-2022":
		return "gb18030"
	case "euc-jp", "euc_jp", "eucjp", "x-euc-jp", "x-eucjp", "eucjis", "cseucpkdfmtjapanese", "extended_unix_code_packed_format_for_japanese":
		return "euc-jp"
	case "iso-2022-jp", "iso2022jp", "csiso2022jp", "jis", "jis_encoding", "csjisencoding":
		return "iso-2022-jp"
	case "euc-kr", "euc_kr", "euckr", "ksc5601", "ksc5601-1987", "ksc5601_1987", "ksc_5601", "ks_c_5601-1987", "cseuckr", "5601":
		return "euc-kr"
	case "x-windows-949", "windows-949", "windows949", "ms949", "ms_949":
		return "windows-949"
	case "cp949", "x-ibm949", "ibm949", "ibm-949", "949":
		return "cp949"
	case "big5", "csbig5":
		return "big5"
	case "big5-hkscs", "big5_hkscs", "big5hk", "big5hkscs":
		return "big5-hkscs"
	case "x-windows-950", "ms950", "windows-950":
		return "windows-950"
	case "cp950", "x-ibm950", "ibm950", "ibm-950", "950":
		return "cp950"
	default:
		return ""
	}
}

func decodeJavaServletBodyWithCharset(cs javaServletCharset, raw []byte) []byte {
	if len(raw) == 0 {
		return raw
	}
	var decoded []byte
	switch cs.canonical {
	case "utf-8":
		decoded = decodeJavaUTF8(raw)
	case "iso-8859-1":
		var sb strings.Builder
		sb.Grow(len(raw))
		for _, b := range raw {
			sb.WriteRune(rune(b))
		}
		decoded = []byte(sb.String())
	case "us-ascii":
		var sb strings.Builder
		sb.Grow(len(raw))
		for _, b := range raw {
			if b < utf8.RuneSelf {
				sb.WriteByte(b)
			} else {
				sb.WriteRune(utf8.RuneError)
			}
		}
		decoded = []byte(sb.String())
	case "windows-1252":
		var sb strings.Builder
		sb.Grow(len(raw))
		for _, b := range raw {
			if b >= 0x80 && b <= 0x9F {
				sb.WriteRune(windows1252C1[b-0x80])
			} else {
				sb.WriteRune(rune(b))
			}
		}
		decoded = []byte(sb.String())
	case "windows-1250":
		decoded = decodeJavaCharmap(raw, charmap.Windows1250)
	case "windows-1251":
		decoded = decodeJavaCharmap(raw, charmap.Windows1251)
	case "windows-1253":
		decoded = decodeJavaCharmap(raw, charmap.Windows1253)
	case "windows-1254":
		decoded = decodeJavaCharmap(raw, charmap.Windows1254)
	case "windows-1255":
		decoded = decodeJavaWindows1255(raw)
	case "windows-1256":
		decoded = decodeJavaCharmap(raw, charmap.Windows1256)
	case "windows-1257":
		decoded = decodeJavaCharmap(raw, charmap.Windows1257)
	case "windows-1258":
		decoded = decodeJavaCharmap(raw, charmap.Windows1258)
	case "iso-8859-2":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_2)
	case "iso-8859-3":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_3)
	case "iso-8859-4":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_4)
	case "iso-8859-5":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_5)
	case "iso-8859-6":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_6)
	case "iso-8859-7":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_7)
	case "iso-8859-8":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_8)
	case "iso-8859-9":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_9)
	case "iso-8859-11":
		decoded = decodeJavaISO8859_11(raw)
	case "tis-620":
		decoded = decodeJavaTIS620(raw)
	case "iso-8859-13":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_13)
	case "iso-8859-15":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_15)
	case "iso-8859-16":
		decoded = decodeJavaISO8859(raw, charmap.ISO8859_16)
	case "koi8-r":
		decoded = decodeJavaCharmap(raw, charmap.KOI8R)
	case "koi8-u":
		decoded = decodeJavaCharmap(raw, charmap.KOI8U)
	case "ibm437":
		decoded = decodeJavaCharmap(raw, charmap.CodePage437)
	case "ibm850":
		decoded = decodeJavaCharmap(raw, charmap.CodePage850)
	case "ibm852":
		decoded = decodeJavaCharmap(raw, charmap.CodePage852)
	case "ibm866":
		decoded = decodeJavaCharmap(raw, charmap.CodePage866)
	case "cesu-8":
		decoded = decodeJavaCESU8(raw)
	case "utf-16be":
		decoded = decodeUTF16Bytes(raw, true)
	case "utf-16le":
		decoded = decodeUTF16Bytes(raw, false)
	case "utf-16":
		bigEndian := true
		body := raw
		if len(body) >= 2 {
			if body[0] == 0xFE && body[1] == 0xFF {
				bigEndian = true
				body = body[2:]
			} else if body[0] == 0xFF && body[1] == 0xFE {
				bigEndian = false
				body = body[2:]
			}
		}
		decoded = decodeUTF16Bytes(body, bigEndian)
	case "utf-32":
		decoded = decodeUTF32Bytes(raw, true, true)
	case "utf-32be":
		decoded = decodeUTF32Bytes(raw, true, false)
	case "utf-32le":
		decoded = decodeUTF32Bytes(raw, false, false)
	case "shift_jis":
		decoded = decodeJavaShiftJIS(raw)
	case "windows-31j":
		decoded = decodeJavaWindows31J(raw)
	case "cp932":
		decoded = decodeJavaCP932(raw)
	case "gbk":
		decoded = decodeJavaGBK(raw, false)
	case "ms936":
		decoded = decodeJavaGBK(raw, true)
	case "gb2312":
		decoded = decodeJavaGB2312(raw)
	case "gb18030":
		decoded = decodeJavaGB18030(raw)
	case "euc-jp":
		decoded = decodeJavaEUCJP(raw)
	case "iso-2022-jp":
		decoded = decodeJavaISO2022JP(raw)
	case "euc-kr":
		decoded = decodeJavaEUCKR(raw)
	case "windows-949":
		decoded = decodeJavaWindows949(raw)
	case "cp949":
		decoded = decodeJavaCP949(raw)
	case "big5":
		decoded = decodeJavaBig5(raw)
	case "big5-hkscs":
		decoded = decodeJavaBig5HKSCS(raw)
	case "windows-950":
		decoded = decodeJavaWindows950(raw)
	case "cp950":
		decoded = decodeJavaCP950(raw)
	case "cp858":
		decoded = decodeJavaCP858(raw)
	default:
		decoded = decodeJavaUTF8(raw)
	}
	return normalizeJavaServletBody(decoded)
}

func decodeJavaServletBody(r *http.Request, raw []byte) ([]byte, error) {
	cs, err := resolveJavaServletCharset(r)
	if err != nil {
		return nil, err
	}
	return decodeJavaServletBodyWithCharset(cs, raw), nil
}

// Keep the raw wire limit even when API routes are served by a bare mux.
// Server installs its own wrapper to track exact HTTP/1 chunk boundaries.
func (api *API) readLimitedBody(r *http.Request) ([]byte, error) {
	if r != nil && r.Body != nil && r.Body != http.NoBody {
		if _, ok := r.Body.(*requestSizeLimitReadCloser); !ok {
			r.Body = &requestSizeLimitReadCloser{rc: r.Body, limit: int64(api.effectiveMaxBodySize())}
		}
	}
	return readServletRequestBody(r)
}

// readDecodedJavaServletBody mirrors java-tron's servlet input pipeline:
// validate Content-Type charset (Request.getReader()) -> read request bytes
// -> decode & normalize lines -> enforce Util.checkBodySize on UTF-8 byte length.
func (api *API) readDecodedJavaServletBody(r *http.Request) ([]byte, error) {
	cs, err := resolveJavaServletCharset(r)
	if err != nil {
		return nil, err
	}
	raw, err := api.readLimitedBody(r)
	if err != nil {
		return nil, err
	}
	decoded := decodeJavaServletBodyWithCharset(cs, raw)
	if err := checkJavaBodySize(decoded, api.effectiveMaxBodySize()); err != nil {
		return nil, err
	}
	return decoded, nil
}

// normalizeJavaServletBody mirrors java-tron servlet body reading:
// request.getReader().lines().collect(Collectors.joining(System.lineSeparator())),
// which normalizes CRLF/CR to LF and strips a single trailing line terminator.
func normalizeJavaServletBody(raw []byte) []byte {
	if len(raw) == 0 {
		return raw
	}
	s := strings.ReplaceAll(string(raw), "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = strings.TrimSuffix(s, "\n")
	return []byte(s)
}

// isValidIncompleteUTF8Prefix reports whether rem is a valid, incomplete prefix
// of a legal multi-byte UTF-8 sequence at the end of a form field (matching
// Jetty Utf8Appendable, which replaces trailing truncated sequences with U+FFFD
// while rejecting malformed bytes like %FF, %80, %C0%AF, %C3%28, %ED%A0%80).
func isValidIncompleteUTF8Prefix(rem []byte) bool {
	if len(rem) == 0 {
		return false
	}
	b0 := rem[0]
	switch {
	case b0 >= 0xC2 && b0 <= 0xDF:
		return len(rem) == 1
	case b0 >= 0xE0 && b0 <= 0xEF:
		if len(rem) == 1 {
			return true
		}
		if len(rem) == 2 {
			b1 := rem[1]
			switch b0 {
			case 0xE0:
				return b1 >= 0xA0 && b1 <= 0xBF
			case 0xED:
				return b1 >= 0x80 && b1 <= 0x9F
			default:
				return b1 >= 0x80 && b1 <= 0xBF
			}
		}
		return false
	case b0 >= 0xF0 && b0 <= 0xF4:
		if len(rem) == 1 {
			return true
		}
		b1 := rem[1]
		var b1OK bool
		switch b0 {
		case 0xF0:
			b1OK = b1 >= 0x90 && b1 <= 0xBF
		case 0xF4:
			b1OK = b1 >= 0x80 && b1 <= 0x8F
		default:
			b1OK = b1 >= 0x80 && b1 <= 0xBF
		}
		if !b1OK {
			return false
		}
		if len(rem) == 2 {
			return true
		}
		if len(rem) == 3 {
			return rem[2] >= 0x80 && rem[2] <= 0xBF
		}
		return false
	default:
		return false
	}
}

func decodeJettyFormComponent(raw string) (string, error) {
	invalidForm := newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException", "INVALID form body", true)
	unescaped, err := url.QueryUnescape(raw)
	if err != nil {
		return "", invalidForm
	}
	if utf8.ValidString(unescaped) {
		return unescaped, nil
	}
	b := []byte(unescaped)
	var sb strings.Builder
	sb.Grow(len(b))
	for i := 0; i < len(b); {
		r, sz := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && sz == 1 {
			if isValidIncompleteUTF8Prefix(b[i:]) {
				sb.WriteRune(utf8.RuneError)
				return sb.String(), nil
			}
			return "", invalidForm
		}
		sb.WriteRune(r)
		i += sz
	}
	return sb.String(), nil
}

// decodeHTTPPostParams mirrors java-tron PostParams.getPostParams +
// Util.getJsonString (PostParams.java:23-30, Util.java:842-886) for servlets
// that accept application/x-www-form-urlencoded POST submissions.
func decodeHTTPPostParams(r *http.Request, rawBody []byte) ([]byte, error) {
	if r == nil {
		return rawBody, nil
	}
	// Match PostParams.java:26 exact case-sensitive Content-Type comparison:
	// APPLICATION_FORM_URLENCODED.getMimeType().equals(request.getContentType()).
	if r.Header.Get("Content-Type") != "application/x-www-form-urlencoded" {
		return rawBody, nil
	}
	if len(rawBody) == 0 {
		return nil, nil
	}
	if isValidJavaJSON(rawBody) {
		return rawBody, nil
	}
	// Match Util.checkFormPairs (Util.java:871-878).
	pairs := 1 + bytes.Count(rawBody, []byte{'&'})
	if pairs > defaultMaxJavaFormKeys {
		return nil, jsonFormatParseErr(fmt.Sprintf("form has too many parameters, the limit is %d", defaultMaxJavaFormKeys))
	}
	// Parse application/x-www-form-urlencoded pairs in insertion order (Jetty UrlEncoded.decodeUtf8To),
	// rejecting malformed UTF-8 (e.g. %FF) as "INVALID form body" while replacing incomplete trailing
	// UTF-8 byte prefixes (e.g. %C3, %E2%82) with U+FFFD.
	order := make([]string, 0, pairs)
	values := make(map[string][]string, pairs)
	segs := strings.Split(string(rawBody), "&")
	for idx, seg := range segs {
		if seg == "" {
			continue
		}
		rawKey := seg
		rawVal := ""
		eq := strings.IndexByte(seg, '=')
		if eq >= 0 {
			rawKey = seg[:eq]
			rawVal = seg[eq+1:]
		} else if idx == len(segs)-1 {
			// Match Jetty UrlEncoded.decodeUtf8To: a terminal valueless component whose
			// entire body is an incomplete UTF-8 prefix (e.g. &%C3, &%E2%82, &%F0%9F%98)
			// is discarded rather than emitted as a U+FFFD key.
			if unescaped, uErr := url.QueryUnescape(rawKey); uErr == nil && !utf8.ValidString(unescaped) && isValidIncompleteUTF8Prefix([]byte(unescaped)) {
				continue
			}
		}
		k, err := decodeJettyFormComponent(rawKey)
		if err != nil {
			return nil, err
		}
		v, err := decodeJettyFormComponent(rawVal)
		if err != nil {
			return nil, err
		}
		if _, seen := values[k]; !seen {
			order = append(order, k)
		}
		values[k] = append(values[k], v)
	}
	obj := &javaJSONNode{
		kind:   jObject,
		order:  order,
		fields: make(map[string]*javaJSONNode, len(order)),
	}
	for _, k := range order {
		vs := values[k]
		if len(vs) == 1 {
			obj.fields[k] = &javaJSONNode{kind: jString, str: vs[0]}
		} else {
			elems := make([]*javaJSONNode, len(vs))
			for i, sv := range vs {
				elems[i] = &javaJSONNode{kind: jString, str: sv}
			}
			obj.fields[k] = &javaJSONNode{kind: jArray, elems: elems}
		}
	}
	var sb strings.Builder
	obj.writeCompactJSON(&sb)
	return []byte(sb.String()), nil
}

// ── Pass 2: java-tron JsonFormat.Tokenizer + sequential merge ────────────────

type orderedProtoMapEntry struct {
	key protoreflect.MapKey
	val protoreflect.Value
}

type javaJsonFormatTokenizer struct {
	src           string
	pos           int
	linePos       int
	line          int
	col           int
	prevLine      int
	prevCol       int
	cur           string
	depth         int
	tokenCount    int
	orderedMaps   map[protoreflect.FullName][]orderedProtoMapEntry
	orderedMapIdx map[protoreflect.FullName]map[any]int
}

func newJavaJsonFormatTokenizer(raw []byte) (*javaJsonFormatTokenizer, error) {
	t := &javaJsonFormatTokenizer{src: string(raw)}
	t.skipWS()
	if err := t.nextToken(); err != nil {
		return nil, err
	}
	return t, nil
}

func jsonFormatParseErr(msg string) error {
	return newJavaHTTPException("org.tron.core.services.http.servlets.JsonFormat$ParseException", msg, true)
}

func (t *javaJsonFormatTokenizer) parseException(description string) error {
	return jsonFormatParseErr(fmt.Sprintf("%d:%d: %s", t.line+1, t.col+1, description))
}

func (t *javaJsonFormatTokenizer) parseExceptionPreviousToken(description string) error {
	return jsonFormatParseErr(fmt.Sprintf("%d:%d: %s", t.prevLine+1, t.prevCol+1, description))
}

func (t *javaJsonFormatTokenizer) skipWS() {
	for t.pos < len(t.src) {
		switch t.src[t.pos] {
		case ' ', '\t', '\r', '\n', '\f', '\v':
			t.pos++
		case '#':
			// Match JsonFormat.java:1379-1380 Pattern.compile("(\\s|(#.*$))++", Pattern.MULTILINE):
			// Java regex '.' stops at all Java line terminators (\n, \r, \u0085, \u2028, \u2029).
			for t.pos < len(t.src) {
				b := t.src[t.pos]
				if b == '\n' || b == '\r' {
					break
				}
				if b < utf8.RuneSelf {
					t.pos++
					continue
				}
				r, sz := utf8.DecodeRuneInString(t.src[t.pos:])
				if r == 0x0085 || r == 0x2028 || r == 0x2029 {
					break
				}
				t.pos += sz
			}
		default:
			return
		}
	}
}

func isJFIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isJFIdentCont(c byte) bool {
	return isJFIdentStart(c) || (c >= '0' && c <= '9') || c == '+' || c == '-'
}

func isJFNumStart(src string, pos int) bool {
	c := src[pos]
	if (c >= '0' && c <= '9') || c == '+' || c == '-' {
		return true
	}
	if c == '.' && pos+1 < len(src) {
		n := src[pos+1]
		return (n >= '0' && n <= '9') || n == '+' || n == '-'
	}
	return false
}

func isJFNumCont(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '.' || c == '+' || c == '-'
}

func (t *javaJsonFormatTokenizer) advanceLineColTo(target int) {
	for t.linePos < target && t.linePos < len(t.src) {
		b := t.src[t.linePos]
		if b < utf8.RuneSelf {
			if b == '\n' {
				t.line++
				t.col = 0
			} else {
				t.col++
			}
			t.linePos++
			continue
		}
		r, size := utf8.DecodeRuneInString(t.src[t.linePos:])
		if r > 0xFFFF {
			t.col += 2
		} else {
			t.col++
		}
		t.linePos += size
	}
}

func (t *javaJsonFormatTokenizer) nextToken() error {
	t.prevLine = t.line
	t.prevCol = t.col
	t.advanceLineColTo(t.pos)

	if t.pos >= len(t.src) {
		t.cur = ""
		return nil
	}
	start := t.pos
	c := t.src[t.pos]
	switch {
	case isJFIdentStart(c):
		t.pos++
		for t.pos < len(t.src) && isJFIdentCont(t.src[t.pos]) {
			t.pos++
		}
		t.cur = t.src[start:t.pos]
	case isJFNumStart(t.src, t.pos):
		t.pos++
		for t.pos < len(t.src) && isJFNumCont(t.src[t.pos]) {
			t.pos++
		}
		t.cur = t.src[start:t.pos]
	case c == '"' || c == '\'':
		quote := c
		t.pos++
		for t.pos < len(t.src) {
			ch := t.src[t.pos]
			if ch == '\n' {
				break
			}
			if ch == '\\' {
				t.pos++
				if t.pos < len(t.src) {
					t.pos++
				}
				continue
			}
			t.pos++
			if ch == quote {
				break
			}
		}
		t.cur = t.src[start:t.pos]
	default:
		_, size := utf8.DecodeRuneInString(t.src[t.pos:])
		if size <= 0 {
			size = 1
		}
		t.pos += size
		t.cur = t.src[start:t.pos]
	}

	// Match JsonFormat.java:1508-1512: exclude ',' and ':' from the 100,000 token budget.
	// Note Java throws `new ParseException(...)` (without line:col) on token limit.
	if t.cur != "," && t.cur != ":" {
		t.tokenCount++
		if t.tokenCount > maxJavaJSONTokens {
			return jsonFormatParseErr(fmt.Sprintf("Token count exceeds the maximum allowed (%d).", maxJavaJSONTokens))
		}
	}
	t.skipWS()
	return nil
}

func (t *javaJsonFormatTokenizer) atEnd() bool { return len(t.cur) == 0 }

func (t *javaJsonFormatTokenizer) enterRecursion() error {
	if t.depth >= maxJavaJSONDepth {
		return t.parseException("Hit recursion limit.")
	}
	t.depth++
	return nil
}

func (t *javaJsonFormatTokenizer) exitRecursion() { t.depth-- }

func (t *javaJsonFormatTokenizer) tryConsume(tok string) (bool, error) {
	if t.cur == tok {
		return true, t.nextToken()
	}
	return false, nil
}

func (t *javaJsonFormatTokenizer) consume(tok string) error {
	ok, err := t.tryConsume(tok)
	if err != nil {
		return err
	}
	if !ok {
		return t.parseException(fmt.Sprintf("Expected %q.", tok))
	}
	return nil
}

func (t *javaJsonFormatTokenizer) lookingAtInteger() bool {
	if len(t.cur) == 0 {
		return false
	}
	c := t.cur[0]
	return (c >= '0' && c <= '9') || c == '-' || c == '+'
}

func (t *javaJsonFormatTokenizer) lookingAtBoolean() bool {
	return t.cur == "true" || t.cur == "false"
}

// consumeIdentifier mirrors JsonFormat.Tokenizer.consumeIdentifier (JsonFormat.java:1585-1601)
// + parseException's replaceMalformedSurrogates (JsonFormat.java:1080,1807): iterates UTF-16
// code units so supplementary characters report a single split surrogate replaced with '?',
// and permits the empty EOF token (matching Java's 0-iteration loop -> handleMissingField -> Expected string.).
func (t *javaJsonFormatTokenizer) consumeIdentifier() (string, error) {
	for _, u := range utf16.Encode([]rune(t.cur)) {
		if (u >= 'a' && u <= 'z') || (u >= 'A' && u <= 'Z') || (u >= '0' && u <= '9') || u == '_' || u == '.' || u == '"' {
			continue
		}
		return "", t.parseException("Expected identifier. -" + decodeUTF16JavaUTF8([]uint16{u}))
	}
	res := strings.ReplaceAll(strings.ReplaceAll(t.cur, `"`, ""), `'`, "")
	if err := t.nextToken(); err != nil {
		return "", err
	}
	return res, nil
}

// truncateJavaString mirrors JsonFormat.truncate (JsonFormat.java:1172-1186):
// measures in UTF-16 code units, never splits a surrogate pair, and appends
// "...(truncated)".
func truncateJavaString(text string, maxPrefixUnits int) string {
	if utf16CodeUnitLen(text) <= maxPrefixUnits {
		return text
	}
	units := 0
	cutByte := 0
	for i, r := range text {
		u := 1
		if r > 0xFFFF {
			u = 2
		}
		if units+u > maxPrefixUnits {
			break
		}
		units += u
		cutByte = i + utf8.RuneLen(r)
	}
	return text[:cutByte] + "...(truncated)"
}

func abbreviateJavaIntegerError(detail string) string {
	return truncateJavaString(detail, maxJavaJSONIntTokLen)
}

func formatJavaForInputString(raw string, radix int) string {
	if radix == 10 {
		return `For input string: "` + raw + `"`
	}
	return fmt.Sprintf(`For input string: "%s" under radix %d`, raw, radix)
}

func isValidRadixRune(r rune, radix int) bool {
	if r < 0 || r >= utf8.RuneSelf {
		// Java Character.digit also accepts Unicode Nd digits for radix >= 10,
		// but JsonFormat tokens only reach digits via ASCII or non-ASCII rejection.
		if radix == 10 {
			_, ok := javaDecimalDigit(r)
			return ok
		}
		return false
	}
	c := byte(r)
	switch radix {
	case 8:
		return c >= '0' && c <= '7'
	case 10:
		return c >= '0' && c <= '9'
	case 16:
		return isHexByte(c)
	default:
		return false
	}
}

func javaBigIntegerDigitsPerInt(radix int) int {
	switch radix {
	case 8:
		return 10
	case 16:
		return 7
	default:
		return 9
	}
}

// parseJavaJsonFormatInt64 mirrors JsonFormat.parseInteger(text, true, true)
// (JsonFormat.java:1201-1288): checks UTF-16 token length <= 256, parses <16
// UTF-16 unit bodies via JDK Long.parseLong semantics and >=16 unit bodies via
// JDK BigInteger(String, int) semantics (producing "Illegal embedded sign character",
// raw unescaped For input string diagnostics, and 64-bit signed range errors).
func parseJavaJsonFormatInt64(tok string) (int64, string, bool) {
	return parseJavaJsonFormatSignedInt(tok, true)
}

func parseJavaJsonFormatInt32(tok string) (int32, string, bool) {
	v, errDetail, ok := parseJavaJsonFormatSignedInt(tok, false)
	if !ok {
		return 0, errDetail, false
	}
	return int32(v), "", true
}

func parseJavaJsonFormatSignedInt(tok string, isLong bool) (int64, string, bool) {
	tokUnits := utf16CodeUnitLen(tok)
	if tokUnits > maxJavaJSONIntTokLen {
		return 0, fmt.Sprintf("Integer token is too long: length %d, max %d", tokUnits, maxJavaJSONIntTokLen), false
	}
	if len(tok) == 0 {
		return 0, `For input string: ""`, false
	}
	pos := 0
	negative := false
	if tok[pos] == '-' {
		negative = true
		pos++
	}
	radix := 10
	if strings.HasPrefix(tok[pos:], "0x") {
		radix = 16
		pos += 2
	} else if pos < len(tok) && tok[pos] == '0' {
		radix = 8
	}
	numText := tok[pos:]
	numUnits := utf16CodeUnitLen(numText)

	rangeErrMsg := "Number out of range for 64-bit signed integer."
	if !isLong {
		rangeErrMsg = "Number out of range for 32-bit signed integer."
	}

	if numUnits < 16 {
		// Short path: mirrors Java Long.parseLong(numText, radix).
		if len(numText) == 0 {
			return 0, formatJavaForInputString(numText, radix), false
		}
		parseText := numText
		innerNeg := false
		if parseText[0] == '+' || parseText[0] == '-' {
			innerNeg = parseText[0] == '-'
			parseText = parseText[1:]
			if len(parseText) == 0 {
				return 0, formatJavaForInputString(numText, radix), false
			}
		}
		for _, r := range parseText {
			if !isValidRadixRune(r, radix) {
				return 0, formatJavaForInputString(numText, radix), false
			}
		}
		bi, ok := new(big.Int).SetString(parseText, radix)
		if !ok {
			return 0, formatJavaForInputString(numText, radix), false
		}
		if innerNeg {
			bi.Neg(bi)
		}
		if !bi.IsInt64() {
			return 0, formatJavaForInputString(numText, radix), false
		}
		res := bi.Int64()
		if negative {
			res = -res
		}
		if !isLong && (res < math.MinInt32 || res > math.MaxInt32) {
			return 0, rangeErrMsg, false
		}
		return res, "", true
	}

	// Long path (numUnits >= 16): mirrors Java new BigInteger(numText, radix).
	lastMinus := strings.LastIndexByte(numText, '-')
	lastPlus := strings.LastIndexByte(numText, '+')
	cursor := 0
	innerNeg := false
	if lastMinus >= 0 {
		if lastMinus != 0 || lastPlus >= 0 {
			return 0, "Illegal embedded sign character", false
		}
		innerNeg = true
		cursor = 1
	} else if lastPlus >= 0 {
		if lastPlus != 0 {
			return 0, "Illegal embedded sign character", false
		}
		cursor = 1
	}
	if cursor == len(numText) {
		return 0, "Zero length BigInteger", false
	}
	body := numText[cursor:]
	// Skip leading zero digits matching BigInteger constructor.
	nzByte := 0
	for nzByte < len(body) {
		r, sz := utf8.DecodeRuneInString(body[nzByte:])
		if r == '0' {
			nzByte += sz
			continue
		}
		if radix == 10 {
			if d, ok := javaDecimalDigit(r); ok && d == 0 {
				nzByte += sz
				continue
			}
		}
		break
	}
	if nzByte == len(body) {
		return 0, "", true
	}
	sig := body[nzByte:]
	sigU16 := utf16.Encode([]rune(sig))
	sigUnits := len(sigU16)
	dpi := javaBigIntegerDigitsPerInt(radix)
	firstLen := sigUnits % dpi
	if firstLen == 0 {
		firstLen = dpi
	}
	// Validate each BigInteger super-radix group on exact UTF-16 code units so
	// invalid characters (including split surrogate pairs -> '?') match JDK's
	// group-level Integer.parseInt error message + JsonFormat.replaceMalformedSurrogates.
	for off := 0; off < sigUnits; {
		gLen := dpi
		if off == 0 {
			gLen = firstLen
		}
		groupU16 := sigU16[off : off+gLen]
		for _, u := range groupU16 {
			if (u >= 0xD800 && u <= 0xDFFF) || !isValidRadixRune(rune(u), radix) {
				return 0, formatJavaForInputString(decodeUTF16JavaUTF8(groupU16), radix), false
			}
		}
		off += gLen
	}
	bi, ok := new(big.Int).SetString(sig, radix)
	if !ok {
		return 0, formatJavaForInputString(sig, radix), false
	}
	if innerNeg != negative {
		bi.Neg(bi)
	}
	if !bi.IsInt64() {
		return 0, rangeErrMsg, false
	}
	res := bi.Int64()
	if !isLong && (res < math.MinInt32 || res > math.MaxInt32) {
		return 0, rangeErrMsg, false
	}
	return res, "", true
}

func (t *javaJsonFormatTokenizer) consumeInt32() (int32, error) {
	v, errDetail, ok := parseJavaJsonFormatInt32(t.cur)
	if !ok {
		return 0, t.parseException("Couldn't parse integer: " + abbreviateJavaIntegerError(errDetail))
	}
	if err := t.nextToken(); err != nil {
		return 0, err
	}
	return v, nil
}

func (t *javaJsonFormatTokenizer) consumeUint64(isLong bool) (uint64, error) {
	tok := t.cur
	tokUnits := utf16CodeUnitLen(tok)
	if tokUnits > maxJavaJSONIntTokLen {
		return 0, t.parseException("Couldn't parse integer: " + abbreviateJavaIntegerError(fmt.Sprintf("Integer token is too long: length %d, max %d", tokUnits, maxJavaJSONIntTokLen)))
	}
	if len(tok) == 0 {
		return 0, t.parseException(`Couldn't parse integer: For input string: ""`)
	}
	if tok[0] == '-' {
		return 0, t.parseException("Couldn't parse integer: Number must be positive.")
	}
	pos := 0
	radix := 10
	if strings.HasPrefix(tok, "0x") {
		radix = 16
		pos = 2
	} else if tok[0] == '0' {
		radix = 8
	}
	numText := tok[pos:]
	if len(numText) == 0 {
		return 0, t.parseException("Couldn't parse integer: " + formatJavaForInputString(numText, radix))
	}
	for _, r := range numText {
		if !isValidRadixRune(r, radix) {
			return 0, t.parseException("Couldn't parse integer: " + abbreviateJavaIntegerError(formatJavaForInputString(numText, radix)))
		}
	}
	bi, ok := new(big.Int).SetString(numText, radix)
	if !ok {
		return 0, t.parseException("Couldn't parse integer: " + abbreviateJavaIntegerError(formatJavaForInputString(numText, radix)))
	}
	if !bi.IsUint64() {
		if !isLong {
			return 0, t.parseException("Couldn't parse integer: Number out of range for 32-bit unsigned integer.")
		}
		return 0, t.parseException("Couldn't parse integer: Number out of range for 64-bit unsigned integer.")
	}
	u := bi.Uint64()
	if !isLong && u > math.MaxUint32 {
		return 0, t.parseException("Couldn't parse integer: Number out of range for 32-bit unsigned integer.")
	}
	if err := t.nextToken(); err != nil {
		return 0, err
	}
	return u, nil
}

func (t *javaJsonFormatTokenizer) consumeFloat64(bitSize int) (float64, error) {
	v, err := strconv.ParseFloat(t.cur, bitSize)
	if err != nil {
		return 0, t.parseException("Couldn't parse number.")
	}
	if err := t.nextToken(); err != nil {
		return 0, err
	}
	return v, nil
}

const (
	maxJavaJSONEnumTokLen   = 256 // matches JsonFormat.MAX_ENUM_TOKEN_LENGTH
	maxJavaJSONIdentEchoLen = 64  // matches JsonFormat.MAX_IDENTIFIER_ECHO_PREFIX_LENGTH
)

func (t *javaJsonFormatTokenizer) consumeEnum(ed protoreflect.EnumDescriptor) (protoreflect.EnumNumber, error) {
	if t.lookingAtInteger() {
		num, err := t.consumeInt32()
		if err != nil {
			return 0, err
		}
		if ed.Values().ByNumber(protoreflect.EnumNumber(num)) == nil {
			return 0, t.parseExceptionPreviousToken(fmt.Sprintf(`Enum type "%s" has no value with number %d.`, ed.FullName(), num))
		}
		return protoreflect.EnumNumber(num), nil
	}
	if tokLen := utf16CodeUnitLen(t.cur); tokLen > maxJavaJSONEnumTokLen {
		return 0, t.parseException(fmt.Sprintf("Enum token is too long: length %d, max %d", tokLen, maxJavaJSONEnumTokLen))
	}
	id, err := t.consumeIdentifier()
	if err != nil {
		return 0, err
	}
	allLower := len(id) > 0
	for i := 0; i < len(id); i++ {
		if id[i] < 'a' || id[i] > 'z' {
			allLower = false
			break
		}
	}
	if allLower {
		id = string(id[0]-'a'+'A') + id[1:]
	}
	ev := ed.Values().ByName(protoreflect.Name(id))
	if ev == nil {
		return 0, t.parseExceptionPreviousToken(fmt.Sprintf(`Enum type "%s" has no value named "%s".`, ed.FullName(), truncateJavaString(id, maxJavaJSONIdentEchoLen)))
	}
	return ev.Number(), nil
}

func (t *javaJsonFormatTokenizer) consumeByteStringForField(fd protoreflect.FieldDescriptor, visible bool) ([]byte, error) {
	fullName := fd.FullName()
	if visible && isVisibleNameStringField(fullName) {
		if len(t.cur) == 0 {
			return nil, t.parseException("Expected string.")
		}
		q := t.cur[0]
		if q != '"' && q != '\'' {
			return nil, t.parseException("Expected string.")
		}
		if len(t.cur) < 2 || t.cur[len(t.cur)-1] != q {
			return nil, t.parseException("String missing ending quote.")
		}
		rawInside := t.cur[1 : len(t.cur)-1]
		val, err := unescapeJavaJsonFormatString(rawInside)
		if err != nil && !errors.Is(err, errUnpairedSurrogate) {
			return nil, t.parseException(err.Error())
		}
		if err := t.nextToken(); err != nil {
			return nil, err
		}
		return []byte(val), nil
	}
	return t.consumeByteString(string(fullName), isVisibleAddressField(fullName), visible)
}

// mergeJavaJsonFormatMessage mirrors java-tron JsonFormat.merge(CharSequence, Message.Builder, boolean)
// (JsonFormat.java:589-869) for any protobuf message: exact-case field lookup, strict integer
// range & unquoted integer checking, ordered array merging (including repeated form values on
// singular fields), null-as-absent, HttpSelfFormatFieldName visible byte conversion, maps, and
// unknown-field skipping.
func mergeJavaJsonFormatMessage(rawBody []byte, msg proto.Message, visible bool) error {
	t, err := newJavaJsonFormatTokenizer(rawBody)
	if err != nil {
		return err
	}
	if err := t.mergeMessageObject(msg.ProtoReflect(), visible); err != nil {
		return err
	}
	if !t.atEnd() {
		return t.parseException("Expecting the end of the stream, but there seems to be more data!  Check the input for a valid JSON format.")
	}
	return nil
}

// mergeJavaJsonFormatMessageWithOrderedMaps behaves identically to mergeJavaJsonFormatMessage
// while also recording typed map entries in Java LinkedHashMap insertion order (first-position,
// last-value on duplicate keys, preserving defaulted zero keys/values and repeated scalar merges).
func mergeJavaJsonFormatMessageWithOrderedMaps(rawBody []byte, msg proto.Message, visible bool) (map[protoreflect.FullName][]orderedProtoMapEntry, error) {
	t, err := newJavaJsonFormatTokenizer(rawBody)
	if err != nil {
		return nil, err
	}
	t.orderedMaps = make(map[protoreflect.FullName][]orderedProtoMapEntry)
	t.orderedMapIdx = make(map[protoreflect.FullName]map[any]int)
	if err := t.mergeMessageObject(msg.ProtoReflect(), visible); err != nil {
		return nil, err
	}
	if !t.atEnd() {
		return nil, t.parseException("Expecting the end of the stream, but there seems to be more data!  Check the input for a valid JSON format.")
	}
	return t.orderedMaps, nil
}

func (t *javaJsonFormatTokenizer) mergeMessageObject(m protoreflect.Message, visible bool) error {
	if err := t.consume("{"); err != nil {
		return err
	}
	if err := t.enterRecursion(); err != nil {
		return err
	}
	defer t.exitRecursion()
	fields := m.Descriptor().Fields()
	for {
		closed, err := t.tryConsume("}")
		if err != nil {
			return err
		}
		if closed {
			break
		}
		fieldName, err := t.consumeIdentifier()
		if err != nil {
			return err
		}
		fd := fields.ByName(protoreflect.Name(fieldName))
		if fd == nil {
			if err := t.handleMissingField(); err != nil {
				return err
			}
		} else {
			isPrimitive := fd.Kind() != protoreflect.MessageKind && fd.Kind() != protoreflect.GroupKind && !fd.IsMap()
			err = t.mergeKnownField(isPrimitive, func() error {
				switch {
				case fd.IsMap():
					return t.mergeMapEntry(m.Mutable(fd).Map(), fd, visible)
				case fd.IsList():
					v, err := t.consumeProtoValue(fd, m.Mutable(fd).List().NewElement, visible)
					if err != nil {
						return err
					}
					m.Mutable(fd).List().Append(v)
					return nil
				default:
					v, err := t.consumeProtoValue(fd, func() protoreflect.Value { return m.NewField(fd) }, visible)
					if err != nil {
						return err
					}
					m.Set(fd, v)
					return nil
				}
			})
			if err != nil {
				return err
			}
		}
		if _, err := t.tryConsume(","); err != nil {
			return err
		}
	}
	return nil
}

func (t *javaJsonFormatTokenizer) mergeMapEntry(mp protoreflect.Map, fd protoreflect.FieldDescriptor, visible bool) error {
	if err := t.consume("{"); err != nil {
		return err
	}
	if err := t.enterRecursion(); err != nil {
		return err
	}
	defer t.exitRecursion()
	keyFD := fd.MapKey()
	valFD := fd.MapValue()
	var (
		hasKey bool
		keyVal protoreflect.Value
		valVal protoreflect.Value
	)
	valVal = mp.NewValue()
	for {
		closed, err := t.tryConsume("}")
		if err != nil {
			return err
		}
		if closed {
			break
		}
		name, err := t.consumeIdentifier()
		if err != nil {
			return err
		}
		switch name {
		case "key":
			err = t.mergeKnownField(true, func() error {
				v, err := t.consumeProtoValue(keyFD, func() protoreflect.Value { return protoreflect.Value{} }, visible)
				if err != nil {
					return err
				}
				keyVal = v
				hasKey = true
				return nil
			})
		case "value":
			isPrim := valFD.Kind() != protoreflect.MessageKind && valFD.Kind() != protoreflect.GroupKind
			err = t.mergeKnownField(isPrim, func() error {
				v, err := t.consumeProtoValue(valFD, mp.NewValue, visible)
				if err != nil {
					return err
				}
				valVal = v
				return nil
			})
		default:
			err = t.handleMissingField()
		}
		if err != nil {
			return err
		}
		if _, err := t.tryConsume(","); err != nil {
			return err
		}
	}
	if !hasKey {
		keyVal = keyFD.Default()
	}
	mk := keyVal.MapKey()
	mp.Set(mk, valVal)
	if t.orderedMaps != nil {
		fullName := fd.FullName()
		idxMap := t.orderedMapIdx[fullName]
		if idxMap == nil {
			idxMap = make(map[any]int)
			t.orderedMapIdx[fullName] = idxMap
		}
		mkIface := mk.Interface()
		if pos, exists := idxMap[mkIface]; exists {
			t.orderedMaps[fullName][pos].val = valVal
		} else {
			idxMap[mkIface] = len(t.orderedMaps[fullName])
			t.orderedMaps[fullName] = append(t.orderedMaps[fullName], orderedProtoMapEntry{key: mk, val: valVal})
		}
	}
	return nil
}

func (t *javaJsonFormatTokenizer) consumeProtoValue(fd protoreflect.FieldDescriptor, newElem func() protoreflect.Value, visible bool) (protoreflect.Value, error) {
	switch fd.Kind() {
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		v, err := t.consumeInt32()
		return protoreflect.ValueOfInt32(v), err
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		v, err := t.consumeInt64()
		return protoreflect.ValueOfInt64(v), err
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		v, err := t.consumeUint64(false)
		return protoreflect.ValueOfUint32(uint32(v)), err
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		v, err := t.consumeUint64(true)
		return protoreflect.ValueOfUint64(v), err
	case protoreflect.FloatKind:
		v, err := t.consumeFloat64(32)
		return protoreflect.ValueOfFloat32(float32(v)), err
	case protoreflect.DoubleKind:
		v, err := t.consumeFloat64(64)
		return protoreflect.ValueOfFloat64(v), err
	case protoreflect.BoolKind:
		v, err := t.consumeBoolean()
		return protoreflect.ValueOfBool(v), err
	case protoreflect.StringKind:
		v, err := t.consumeUtf8StringValue(string(fd.FullName()))
		return protoreflect.ValueOfString(v), err
	case protoreflect.BytesKind:
		v, err := t.consumeByteStringForField(fd, visible)
		return protoreflect.ValueOfBytes(v), err
	case protoreflect.EnumKind:
		v, err := t.consumeEnum(fd.Enum())
		return protoreflect.ValueOfEnum(v), err
	case protoreflect.MessageKind, protoreflect.GroupKind:
		elem := newElem()
		subMsg := elem.Message()
		if err := t.mergeMessageObject(subMsg, visible); err != nil {
			return protoreflect.Value{}, err
		}
		return elem, nil
	default:
		return protoreflect.Value{}, t.parseException("Unsupported field kind")
	}
}

func (t *javaJsonFormatTokenizer) consumeInt64() (int64, error) {
	v, errDetail, ok := parseJavaJsonFormatInt64(t.cur)
	if !ok {
		return 0, t.parseException("Couldn't parse integer: " + abbreviateJavaIntegerError(errDetail))
	}
	if err := t.nextToken(); err != nil {
		return 0, err
	}
	return v, nil
}

func (t *javaJsonFormatTokenizer) consumeBoolean() (bool, error) {
	switch t.cur {
	case "true":
		return true, t.nextToken()
	case "false":
		return false, t.nextToken()
	default:
		return false, t.parseException(`Expected "true" or "false".`)
	}
}

func (t *javaJsonFormatTokenizer) consumeString() error {
	_, err := t.consumeStringValue()
	return err
}

func (t *javaJsonFormatTokenizer) consumeStringValue() (string, error) {
	if len(t.cur) == 0 {
		return "", t.parseException("Expected string.")
	}
	q := t.cur[0]
	if q != '"' && q != '\'' {
		return "", t.parseException("Expected string.")
	}
	if len(t.cur) < 2 || t.cur[len(t.cur)-1] != q {
		return "", t.parseException("String missing ending quote.")
	}
	raw := t.cur[1 : len(t.cur)-1]
	val, err := unescapeJavaJsonFormatString(raw)
	if err != nil && !errors.Is(err, errUnpairedSurrogate) {
		return "", t.parseException(err.Error())
	}
	if tokErr := t.nextToken(); tokErr != nil {
		return "", tokErr
	}
	return val, nil
}

var errUnpairedSurrogate = errors.New("unpaired surrogate")

func (t *javaJsonFormatTokenizer) consumeUtf8StringValue(fieldFullName string) (string, error) {
	if len(t.cur) == 0 {
		return "", t.parseException("Expected string.")
	}
	q := t.cur[0]
	if q != '"' && q != '\'' {
		return "", t.parseException("Expected string.")
	}
	if len(t.cur) < 2 || t.cur[len(t.cur)-1] != q {
		return "", t.parseException("String missing ending quote.")
	}
	raw := t.cur[1 : len(t.cur)-1]
	val, err := unescapeJavaJsonFormatString(raw)
	if err != nil && !errors.Is(err, errUnpairedSurrogate) {
		return "", t.parseException(err.Error())
	}
	if tokErr := t.nextToken(); tokErr != nil {
		return "", tokErr
	}
	if errors.Is(err, errUnpairedSurrogate) {
		return "", t.parseExceptionPreviousToken("String field " + fieldFullName + " contains an unpaired surrogate")
	}
	return val, nil
}

func unescapeJavaJsonFormatString(raw string) (string, error) {
	if !strings.ContainsRune(raw, '\\') {
		return raw, nil
	}
	var sb strings.Builder
	sb.Grow(len(raw))
	hasUnpaired := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c != '\\' {
			sb.WriteByte(c)
			continue
		}
		i++
		if i >= len(raw) {
			return "", errors.New("Invalid escape sequence: '\\' at end of string.")
		}
		switch raw[i] {
		case 'b':
			sb.WriteByte('\b')
		case 'f':
			sb.WriteByte('\f')
		case 'n':
			sb.WriteByte('\n')
		case 'r':
			sb.WriteByte('\r')
		case 't':
			sb.WriteByte('\t')
		case '\\':
			sb.WriteByte('\\')
		case '/':
			sb.WriteByte('/')
		case '"':
			sb.WriteByte('"')
		case '\'':
			sb.WriteByte('\'')
		case 'u':
			if i+4 >= len(raw) {
				return "", errors.New("Invalid escape sequence: '\\u' at end of string.")
			}
			v, err := strconv.ParseUint(raw[i+1:i+5], 16, 16)
			if err != nil {
				return "", errors.New("Invalid escape sequence: '\\u' must be followed by 4 hex digits.")
			}
			i += 4
			r1 := rune(v)
			if r1 >= 0xD800 && r1 <= 0xDBFF {
				// Pair with immediately following low surrogate \uDC00..\uDFFF if present.
				if i+6 < len(raw) && raw[i+1] == '\\' && raw[i+2] == 'u' {
					if v2, err2 := strconv.ParseUint(raw[i+3:i+7], 16, 16); err2 == nil && v2 >= 0xDC00 && v2 <= 0xDFFF {
						sb.WriteRune(utf16.DecodeRune(r1, rune(v2)))
						i += 6
						continue
					}
				}
				// Mirror Java ByteString.copyFromUtf8 on lone UTF-16 surrogates:
				// write '?' inline while still returning errUnpairedSurrogate so
				// STRING fields reject while BYTES visible name fields preserve "hello?world".
				sb.WriteByte('?')
				hasUnpaired = true
				continue
			}
			if r1 >= 0xDC00 && r1 <= 0xDFFF {
				sb.WriteByte('?')
				hasUnpaired = true
				continue
			}
			sb.WriteRune(r1)
		default:
			r, _ := utf8.DecodeRuneInString(raw[i:])
			if r == utf8.RuneError {
				return "", fmt.Errorf("Invalid escape sequence: '\\%c'", raw[i])
			}
			return "", fmt.Errorf("Invalid escape sequence: '\\%c'", r)
		}
	}
	if hasUnpaired {
		return sb.String(), errUnpairedSurrogate
	}
	return sb.String(), nil
}

type mergedBlockReq struct {
	idOrNum string
	detail  bool
}

// mergeBlockReqJSON mirrors java-tron GetBlockServlet.buildRequest -> JsonFormat.merge
// onto protocol.BlockReq (exact-case "id_or_num" string and "detail" bool; unknown fields
// such as "ID_OR_NUM" are skipped, non-string "id_or_num" fails with "1:14: Expected string.",
// and unpaired surrogates fail with "1:14: String field protocol.BlockReq.id_or_num contains an unpaired surrogate").
func mergeBlockReqJSON(rawBody []byte) (mergedBlockReq, error) {
	t, err := newJavaJsonFormatTokenizer(rawBody)
	if err != nil {
		return mergedBlockReq{}, err
	}
	if err := t.consume("{"); err != nil {
		return mergedBlockReq{}, err
	}
	var out mergedBlockReq
	for {
		closed, err := t.tryConsume("}")
		if err != nil {
			return mergedBlockReq{}, err
		}
		if closed {
			break
		}
		fieldName, err := t.consumeIdentifier()
		if err != nil {
			return mergedBlockReq{}, err
		}
		switch fieldName {
		case "id_or_num":
			err = t.mergeKnownField(true, func() error {
				s, err := t.consumeUtf8StringValue("protocol.BlockReq.id_or_num")
				if err != nil {
					return err
				}
				out.idOrNum = s
				return nil
			})
		case "detail":
			err = t.mergeKnownField(true, func() error {
				b, err := t.consumeBoolean()
				if err != nil {
					return err
				}
				out.detail = b
				return nil
			})
		default:
			err = t.handleMissingField()
		}
		if err != nil {
			return mergedBlockReq{}, err
		}
		if _, err := t.tryConsume(","); err != nil {
			return mergedBlockReq{}, err
		}
	}
	if !t.atEnd() {
		return mergedBlockReq{}, t.parseException("Expecting the end of the stream, but there seems to be more data!  Check the input for a valid JSON format.")
	}
	return out, nil
}

// consumeByteString mirrors JsonFormat.Tokenizer.consumeByteString (JsonFormat.java:1771-1798)
// and unescapeBytes / unescapeBytesSelfType (JsonFormat.java:1432-1464): operates on the RAW
// substring inside quotes without JSON-unescaping \uXXXX so escaped raw hex is rejected, and
// validates exact 34-char Base58Check + 0x41 TRON prefix for visible address fields
// (Commons.java:46-65, DecodeUtil.java:13-25).
func (t *javaJsonFormatTokenizer) consumeByteString(fieldName string, isAddress, visible bool) ([]byte, error) {
	if len(t.cur) == 0 {
		return nil, t.parseException("Expected string.")
	}
	q := t.cur[0]
	if q != '"' && q != '\'' {
		return nil, t.parseException("Expected string.")
	}
	if len(t.cur) < 2 || t.cur[len(t.cur)-1] != q {
		return nil, t.parseException("String missing ending quote.")
	}
	rawInside := t.cur[1 : len(t.cur)-1]
	var out []byte
	if isAddress && visible {
		if len(rawInside) != 34 {
			return nil, t.parseException("invalid address for field: " + fieldName)
		}
		addr, err := crypto.Base58ToAddress(rawInside)
		if err != nil || !addr.ValidPrefix() {
			return nil, t.parseException("invalid address for field: " + fieldName)
		}
		out = append([]byte(nil), addr[:]...)
	} else {
		decoded, err := javaFromHexString(rawInside)
		if err != nil {
			return nil, t.parseException("INVALID hex String")
		}
		out = decoded
	}
	if err := t.nextToken(); err != nil {
		return nil, err
	}
	return out, nil
}

// handleMissingField mirrors JsonFormat.handleMissingField (JsonFormat.java:661-702):
// rejects empty `{}` / `[]` unknown collections, enforces recursion depth, and validates
// bare numbers via consumeInt64().
func (t *javaJsonFormatTokenizer) handleMissingField() error {
	if _, err := t.tryConsume(":"); err != nil {
		return err
	}
	switch t.cur {
	case "{":
		if err := t.consume("{"); err != nil {
			return err
		}
		if err := t.enterRecursion(); err != nil {
			return err
		}
		defer t.exitRecursion()
		for {
			if _, err := t.consumeIdentifier(); err != nil {
				return err
			}
			if err := t.handleMissingField(); err != nil {
				return err
			}
			more, err := t.tryConsume(",")
			if err != nil {
				return err
			}
			if !more {
				break
			}
		}
		return t.consume("}")
	case "[":
		if err := t.consume("["); err != nil {
			return err
		}
		if err := t.enterRecursion(); err != nil {
			return err
		}
		defer t.exitRecursion()
		for {
			if err := t.handleMissingField(); err != nil {
				return err
			}
			more, err := t.tryConsume(",")
			if err != nil {
				return err
			}
			if !more {
				break
			}
		}
		return t.consume("]")
	default:
		if t.cur == "null" {
			return t.consume("null")
		}
		if t.lookingAtInteger() {
			_, err := t.consumeInt64()
			return err
		}
		if t.lookingAtBoolean() {
			_, err := t.consumeBoolean()
			return err
		}
		return t.consumeString()
	}
}

// mergeKnownField mirrors JsonFormat.java:642-658, 704-734: consumes ':', skips
// whole-field null assignments, accepts array-form values, and distinguishes
// primitive fields (skipping null array elements via handlePrimitive) from
// message fields (entering handleObject directly so null elements fail consume("{")).
func (t *javaJsonFormatTokenizer) mergeKnownField(skipArrayNulls bool, applyOne func() error) error {
	if err := t.consume(":"); err != nil {
		return err
	}
	if isNull, err := t.tryConsume("null"); err != nil {
		return err
	} else if isNull {
		return nil
	}
	isArr, err := t.tryConsume("[")
	if err != nil {
		return err
	}
	if isArr {
		for {
			closed, err := t.tryConsume("]")
			if err != nil {
				return err
			}
			if closed {
				return nil
			}
			if skipArrayNulls {
				if isNull, err := t.tryConsume("null"); err != nil {
					return err
				} else if isNull {
					if _, err := t.tryConsume(","); err != nil {
						return err
					}
					continue
				}
			}
			if err := applyOne(); err != nil {
				return err
			}
			if _, err := t.tryConsume(","); err != nil {
				return err
			}
		}
	}
	return applyOne()
}

type mergedTriggerContract struct {
	hasOwner       bool
	ownerRaw       []byte
	hasContract    bool
	contractRaw    []byte
	data           []byte
	callValue      int64
	callTokenValue int64
	tokenID        int64
}

func mergeTriggerSmartContractJSON(rawBody []byte, visible bool) (*mergedTriggerContract, error) {
	t, err := newJavaJsonFormatTokenizer(rawBody)
	if err != nil {
		return nil, err
	}
	if err := t.consume("{"); err != nil {
		return nil, err
	}
	out := &mergedTriggerContract{}
	for {
		closed, err := t.tryConsume("}")
		if err != nil {
			return nil, err
		}
		if closed {
			break
		}
		key, err := t.consumeIdentifier()
		if err != nil {
			return nil, err
		}
		switch key {
		case "owner_address":
			err = t.mergeKnownField(true, func() error {
				b, err := t.consumeByteString("protocol.TriggerSmartContract.owner_address", true, visible)
				if err != nil {
					return err
				}
				out.ownerRaw = b
				out.hasOwner = true
				return nil
			})
		case "contract_address":
			err = t.mergeKnownField(true, func() error {
				b, err := t.consumeByteString("protocol.TriggerSmartContract.contract_address", true, visible)
				if err != nil {
					return err
				}
				out.contractRaw = b
				out.hasContract = true
				return nil
			})
		case "data":
			err = t.mergeKnownField(true, func() error {
				b, err := t.consumeByteString("protocol.TriggerSmartContract.data", false, visible)
				if err != nil {
					return err
				}
				out.data = b
				return nil
			})
		case "call_value":
			err = t.mergeKnownField(true, func() error {
				v, err := t.consumeInt64()
				if err != nil {
					return err
				}
				out.callValue = v
				return nil
			})
		case "call_token_value":
			err = t.mergeKnownField(true, func() error {
				v, err := t.consumeInt64()
				if err != nil {
					return err
				}
				out.callTokenValue = v
				return nil
			})
		case "token_id":
			err = t.mergeKnownField(true, func() error {
				v, err := t.consumeInt64()
				if err != nil {
					return err
				}
				out.tokenID = v
				return nil
			})
		default:
			err = t.handleMissingField()
		}
		if err != nil {
			return nil, err
		}
		if _, err := t.tryConsume(","); err != nil {
			return nil, err
		}
	}
	if !t.atEnd() {
		return nil, t.parseException("Expecting the end of the stream, but there seems to be more data!  Check the input for a valid JSON format.")
	}
	return out, nil
}

type mergedProposalCreateContract struct {
	hasOwner      bool
	ownerRaw      []byte
	params        map[int64]int64
	orderedParams []orderedInt64MapEntry
}

func (m *mergedProposalCreateContract) putParam(k, v int64) {
	if m.params == nil {
		m.params = make(map[int64]int64)
	}
	if _, exists := m.params[k]; exists {
		for i := range m.orderedParams {
			if m.orderedParams[i].key == k {
				m.orderedParams[i].value = v
				break
			}
		}
	} else {
		m.orderedParams = append(m.orderedParams, orderedInt64MapEntry{key: k, value: v})
	}
	m.params[k] = v
}

func mergeProposalCreateContractJSON(rawBody []byte, visible bool) (*mergedProposalCreateContract, error) {
	t, err := newJavaJsonFormatTokenizer(rawBody)
	if err != nil {
		return nil, err
	}
	if err := t.consume("{"); err != nil {
		return nil, err
	}
	out := &mergedProposalCreateContract{params: make(map[int64]int64)}
	for {
		closed, err := t.tryConsume("}")
		if err != nil {
			return nil, err
		}
		if closed {
			break
		}
		key, err := t.consumeIdentifier()
		if err != nil {
			return nil, err
		}
		switch key {
		case "owner_address":
			err = t.mergeKnownField(true, func() error {
				b, err := t.consumeByteString("protocol.ProposalCreateContract.owner_address", true, visible)
				if err != nil {
					return err
				}
				out.ownerRaw = b
				out.hasOwner = true
				return nil
			})
		case "parameters":
			// Message field: do NOT skip null elements inside array (JsonFormat.java:712-715,849).
			err = t.mergeKnownField(false, func() error {
				// Match JsonFormat.handleObject (JsonFormat.java:849-869):
				// known ParametersEntry sub-message allows empty `{}` -> {key:0, value:0}.
				if err := t.consume("{"); err != nil {
					return err
				}
				if err := t.enterRecursion(); err != nil {
					return err
				}
				defer t.exitRecursion()
				var entryKey, entryVal int64
				for {
					endObj, err := t.tryConsume("}")
					if err != nil {
						return err
					}
					if endObj {
						break
					}
					if t.atEnd() {
						return t.parseException(`Expected "}".`)
					}
					subKey, err := t.consumeIdentifier()
					if err != nil {
						return err
					}
					switch subKey {
					case "key":
						err = t.mergeKnownField(true, func() error {
							v, err := t.consumeInt64()
							if err != nil {
								return err
							}
							entryKey = v
							return nil
						})
					case "value":
						err = t.mergeKnownField(true, func() error {
							v, err := t.consumeInt64()
							if err != nil {
								return err
							}
							entryVal = v
							return nil
						})
					default:
						err = t.handleMissingField()
					}
					if err != nil {
						return err
					}
					if _, err := t.tryConsume(","); err != nil {
						return err
					}
				}
				out.putParam(entryKey, entryVal)
				return nil
			})
		default:
			err = t.handleMissingField()
		}
		if err != nil {
			return nil, err
		}
		if _, err := t.tryConsume(","); err != nil {
			return nil, err
		}
	}
	if !t.atEnd() {
		return nil, t.parseException("Expecting the end of the stream, but there seems to be more data!  Check the input for a valid JSON format.")
	}
	return out, nil
}

type mergedUnfreezeAssetContract struct {
	hasOwner bool
	ownerRaw []byte
}

func mergeUnfreezeAssetContractJSON(rawBody []byte, visible bool) (*mergedUnfreezeAssetContract, error) {
	t, err := newJavaJsonFormatTokenizer(rawBody)
	if err != nil {
		return nil, err
	}
	if err := t.consume("{"); err != nil {
		return nil, err
	}
	out := &mergedUnfreezeAssetContract{}
	for {
		closed, err := t.tryConsume("}")
		if err != nil {
			return nil, err
		}
		if closed {
			break
		}
		key, err := t.consumeIdentifier()
		if err != nil {
			return nil, err
		}
		switch key {
		case "owner_address":
			err = t.mergeKnownField(true, func() error {
				b, err := t.consumeByteString("protocol.UnfreezeAssetContract.owner_address", true, visible)
				if err != nil {
					return err
				}
				out.ownerRaw = b
				out.hasOwner = true
				return nil
			})
		default:
			err = t.handleMissingField()
		}
		if err != nil {
			return nil, err
		}
		if _, err := t.tryConsume(","); err != nil {
			return nil, err
		}
	}
	if !t.atEnd() {
		return nil, t.parseException("Expecting the end of the stream, but there seems to be more data!  Check the input for a valid JSON format.")
	}
	return out, nil
}

// ── Servlet-level Java JSONObject helpers (Util.java:537-633) ────────────────

func parseJavaPermissionIDNode(obj *javaJSONNode) (int32, error) {
	if obj == nil || obj.kind != jObject {
		return 0, nil
	}
	node, ok := obj.fields["Permission_id"]
	if !ok {
		return 0, nil
	}
	invalid := newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
		"invalid Permission_id: expect a 32-bit integer", true)
	if node == nil || node.kind == jNull {
		return 0, invalid
	}
	switch node.kind {
	case jNumber:
		if !node.isInt32 {
			return 0, invalid
		}
		return int32(node.intVal), nil
	case jString:
		v, err := parseJavaInt32(node.str)
		if err != nil {
			return 0, invalid
		}
		return v, nil
	default:
		return 0, invalid
	}
}

func getJavaJSONLongValue(obj *javaJSONNode, key string) (int64, error) {
	invalid := newJavaHTTPException("org.tron.core.exception.InvalidHttpParameterException",
		"invalid key ["+key+"]: expect a 64-bit integer", true)
	if obj == nil || obj.kind != jObject {
		return 0, nil
	}
	node, ok := obj.fields[key]
	if !ok || node == nil || node.kind == jNull {
		return 0, nil
	}
	switch node.kind {
	case jNumber:
		// Match Java Util.checkJsonNumberValue (Util.java:527-534,624): bound applies
		// to the parsed Number.toString() representation, not raw unnormalized text.
		canon := node.canonicalNumberText()
		if utf16CodeUnitLen(canon) > maxJavaJSONIntValueLen {
			return 0, invalid
		}
		if node.isInt64 {
			return node.intVal, nil
		}
		n, err := parseJavaFeeLimitString(canon)
		if err != nil {
			return 0, invalid
		}
		return n, nil
	case jString:
		n, err := parseJavaFeeLimitString(node.str)
		if err != nil {
			return 0, invalid
		}
		return n, nil
	default:
		return 0, invalid
	}
}

func parseJavaExtraDataNode(obj *javaJSONNode, visible bool) ([]byte, error) {
	if obj == nil || obj.kind != jObject {
		return nil, nil
	}
	node, ok := obj.fields["extra_data"]
	if !ok {
		return nil, nil
	}
	s, nonNull := node.asJavaString()
	if !nonNull {
		// Match java-tron Util.java:573-588: containsKey("extra_data") is true,
		// getString("extra_data") returns null, and data.length() throws NPE.
		return nil, newJavaHTTPException("java.lang.NullPointerException",
			`Cannot invoke "String.length()" because "data" is null`, false)
	}
	if len(s) == 0 {
		return nil, nil
	}
	if visible {
		return []byte(s), nil
	}
	u16, _ := node.asJavaUTF16()
	b, err := javaFromHexStringUTF16(u16)
	if err != nil {
		return nil, newJavaHTTPException("org.bouncycastle.util.encoders.DecoderException", err.Error(), false)
	}
	return b, nil
}

type httpTriggerRequest struct {
	jsonObj          *javaJSONNode
	owner            common.Address
	rawOwner         []byte
	hasOwner         bool
	ownerValid       bool
	contract         common.Address
	nonEmptyContract bool
	data             []byte
	callValue        int64
	callTokenValue   int64
	tokenID          int64
	feeLimit         int64
	visible          bool
	hasPermissionID  bool
	hasExtraData     bool
}

// decodeHTTPTriggerRequest mirrors java-tron TriggerSmartContractServlet /
// TriggerConstantContractServlet / EstimateEnergyServlet in exact stage order:
//  1. Util.getVisiblePost -> JSON.parseObject (failure leaves visible=false)
//  2. validateParameter on JSONObject (InvalidParameterException)
//  3. JsonFormat.merge sequential protobuf field merging (ParseException)
//  4. Util.parseMethod(selector, parameter) + single ByteArray.fromHexString
//  5. On triggersmartcontract only: Util.getJsonLongValue for call_token_value,
//     token_id, call_value, fee_limit.
func decodeHTTPTriggerRequest(r *http.Request, rawBody []byte, isSmartContract bool, maxBodySize int) (*httpTriggerRequest, bool, error) {
	decoded, err := decodeJavaServletBody(r, rawBody)
	if err != nil {
		return nil, false, err
	}
	return decodeHTTPTriggerRequestDecoded(decoded, isSmartContract, maxBodySize)
}

func decodeHTTPTriggerRequestDecoded(rawBody []byte, isSmartContract bool, maxBodySize int) (*httpTriggerRequest, bool, error) {
	if err := checkJavaBodySize(rawBody, maxBodySize); err != nil {
		return nil, false, err
	}
	// Stage 1: Jackson JSON.parseObject + Util.getVisiblePost (visible stays false if this fails;
	// blank input skips getVisiblePost so Stage 2 validateParameter calls JSON.parseObject).
	jsonObj, err := parseJavaJSONObjectForVisiblePost(rawBody)
	if err != nil {
		return nil, false, err
	}
	if jsonObj == nil {
		// Distinguish ASCII-trim-empty input (JSON.isNullLiteral -> null -> NPE) from
		// Unicode-only / mixed-control Java whitespace (e.g. U+2003, U+2028, U+2029, U+3000,
		// or \f + U+2003) where Util.getVisiblePost skipped parsing but Util.validateParameter ->
		// JSON.parseObject fails inside Jackson with org.tron.json.JSONException (including
		// Jackson's exact CTRL-CHAR vs Unexpected-character classification and 1-based line/column).
		trimmed := trimJavaASCII(rawBody)
		if len(trimmed) == 0 {
			return nil, false, newJavaHTTPException("java.lang.NullPointerException",
				`Cannot invoke "org.tron.json.JSONObject.getString(String)" because "jsonObject" is null`, false)
		}
		line, col := 1, 1
		pos := 0
		for pos < len(rawBody) {
			switch rawBody[pos] {
			case ' ', '\t':
				col++
				pos++
			case '\r':
				if pos+1 < len(rawBody) && rawBody[pos+1] == '\n' {
					pos += 2
				} else {
					pos++
				}
				line++
				col = 1
			case '\n':
				pos++
				line++
				col = 1
			default:
				goto foundUnexpected
			}
		}
	foundUnexpected:
		firstRune, _ := utf8.DecodeRune(rawBody[pos:])
		if firstRune < 0x20 {
			// Jackson ReaderBasedJsonParser._skipWSOrEnd consumes the illegal CTRL-CHAR
			// before reporting getCurrentLocation(), so column is col+1.
			return nil, false, newJavaHTTPException("org.tron.json.JSONException",
				fmt.Sprintf("Illegal character ((CTRL-CHAR, code %d)): only regular white space (\\r, \\n, \\t) is allowed between tokens\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: %d, column: %d]",
					firstRune, line, col+1), false)
		}
		return nil, false, newJavaHTTPException("org.tron.json.JSONException",
			fmt.Sprintf("Unexpected character ('%c' (code %d / 0x%x)): expected a valid value (JSON String, Number, Array, Object or token 'null', 'true' or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: %d, column: %d]",
				firstRune, firstRune, firstRune, line, col), false)
	}
	visible := jsonObj.getJavaVisible()

	// Stage 2: Servlet validateParameter on JSONObject.
	ownerStr, hasOwnerStr := jsonObj.getJavaString("owner_address")
	if !hasOwnerStr || ownerStr == "" {
		return nil, visible, newJavaHTTPException("java.security.InvalidParameterException", "owner_address isn't set.", false)
	}
	contractStr, hasContractStr := jsonObj.getJavaString("contract_address")
	if isSmartContract {
		if !hasContractStr || contractStr == "" {
			return nil, visible, newJavaHTTPException("java.security.InvalidParameterException", "contract_address isn't set.", false)
		}
	} else {
		dataStr, hasDataStr := jsonObj.getJavaString("data")
		if (!hasContractStr || contractStr == "") && (!hasDataStr || dataStr == "") {
			return nil, visible, newJavaHTTPException("java.security.InvalidParameterException", "At least one of contract_address and data must be set.", false)
		}
		selStr, hasSelStr := jsonObj.getJavaString("function_selector")
		if (!hasContractStr || contractStr == "") && hasSelStr && selStr != "" && hasDataStr && dataStr != "" {
			return nil, visible, newJavaHTTPException("java.security.InvalidParameterException", "While trying to deploy, function_selector and data can not be both set.", false)
		}
	}

	// Stage 3: JsonFormat.merge sequential protobuf parsing.
	merged, err := mergeTriggerSmartContractJSON(rawBody, visible)
	if err != nil {
		return nil, visible, err
	}

	// Stage 4: Util.parseMethod(selector, parameter) + single ByteArray.fromHexString.
	data := merged.data
	if selector, ok := jsonObj.getJavaString("function_selector"); ok && selector != "" {
		paramUnits, _ := jsonObj.getJavaUTF16("parameter")
		selectorHash := common.Keccak256([]byte(selector))
		combinedUnits := append(utf16.Encode([]rune(hex.EncodeToString(selectorHash[:4]))), paramUnits...)
		parsedData, decErr := javaFromHexStringUTF16(combinedUnits)
		if decErr != nil {
			return nil, visible, newJavaHTTPException("org.bouncycastle.util.encoders.DecoderException", decErr.Error(), false)
		}
		data = parsedData
	}

	callValue := merged.callValue
	callTokenValue := merged.callTokenValue
	tokenID := merged.tokenID
	var feeLimit int64

	// Stage 5: TriggerSmartContractServlet.java:74-77 overrides call_* / fee_limit from JSONObject.
	if isSmartContract {
		callTokenValue, err = getJavaJSONLongValue(jsonObj, "call_token_value")
		if err != nil {
			return nil, visible, err
		}
		tokenID, err = getJavaJSONLongValue(jsonObj, "token_id")
		if err != nil {
			return nil, visible, err
		}
		callValue, err = getJavaJSONLongValue(jsonObj, "call_value")
		if err != nil {
			return nil, visible, err
		}
		feeLimit, err = getJavaJSONLongValue(jsonObj, "fee_limit")
		if err != nil {
			return nil, visible, err
		}
	}

	ownerValid := len(merged.ownerRaw) == common.AddressLength && merged.ownerRaw[0] == common.AddressPrefixMainnet
	var contractAddr common.Address
	nonEmptyContract := len(merged.contractRaw) > 0
	if nonEmptyContract && len(merged.contractRaw) == common.AddressLength && merged.contractRaw[0] == common.AddressPrefixMainnet {
		contractAddr = common.BytesToAddress(merged.contractRaw)
	}
	_, hasPerm := jsonObj.fields["Permission_id"]
	_, hasExtra := jsonObj.fields["extra_data"]

	// Stage-2 owner validation succeeded, so raw owner bytes (including empty
	// protobuf ByteString from "0x", [], or [null]) are ALWAYS explicit — never
	// substitute 21 zero bytes in ownerAddressBytesForOpts (P2-R11-03).
	return &httpTriggerRequest{
		jsonObj:          jsonObj,
		owner:            common.BytesToAddress(merged.ownerRaw),
		rawOwner:         merged.ownerRaw,
		hasOwner:         true,
		ownerValid:       ownerValid,
		contract:         contractAddr,
		nonEmptyContract: nonEmptyContract,
		data:             data,
		callValue:        callValue,
		callTokenValue:   callTokenValue,
		tokenID:          tokenID,
		feeLimit:         feeLimit,
		visible:          visible,
		hasPermissionID:  hasPerm,
		hasExtraData:     hasExtra,
	}, visible, nil
}

func populateHTTPTriggerResultFields(w http.ResponseWriter, resp map[string]interface{}, result *TriggerResult, visible bool) {
	if result == nil {
		return
	}
	// Match java-tron api.proto:806 & JsonFormat.java:104-110,171-203:
	// proto3 scalar energy_used is omitted when default 0.
	if result.EnergyUsed != 0 {
		resp["energy_used"] = result.EnergyUsed
	}
	if result.EnergyPenalty != 0 {
		resp["energy_penalty"] = result.EnergyPenalty
	}
	resp["constant_result"] = []string{hex.EncodeToString(result.Result)}
	if len(result.Logs) > 0 {
		logs := make([]map[string]interface{}, len(result.Logs))
		opts := responseTronJSON(w).withVisible(visible)
		opts.inTxExtention = true
		for i, l := range result.Logs {
			logs[i] = opts.marshalMessage(l.ProtoReflect())
		}
		resp["logs"] = logs
	}
	if len(result.InternalTransactions) > 0 {
		itxs := make([]map[string]interface{}, len(result.InternalTransactions))
		opts := responseTronJSON(w).withVisible(visible)
		for i, it := range result.InternalTransactions {
			itxs[i] = opts.marshalMessage(it.ProtoReflect())
		}
		resp["internal_transactions"] = itxs
	}
}

func writeHTTPTriggerOtherError(w http.ResponseWriter, visible bool, err error) {
	writeHTTPTriggerOtherErrorWithResult(w, visible, err, nil)
}

func writeHTTPTriggerOtherErrorWithResult(w http.ResponseWriter, visible bool, err error, result *TriggerResult) {
	resp := map[string]interface{}{
		"result": map[string]interface{}{
			"code":    "OTHER_ERROR",
			"message": formatHTTPResultMessage(formatHTTPExceptionMessage(err), visible),
		},
	}
	if result != nil {
		populateHTTPTriggerResultFields(w, resp, result, visible)
	}
	jsonData, _ := json.Marshal(resp)
	writeJavaServletJSON(w, jsonData)
}

func javaVMExceptionClass(err error, msg string) string {
	switch {
	case errors.Is(err, vm.ErrInvalidOpCode):
		return "class org.tron.core.vm.program.Program$IllegalOperationException"
	case errors.Is(err, vm.ErrOutOfEnergy):
		return "class org.tron.core.vm.program.Program$OutOfEnergyException"
	case errors.Is(err, vm.ErrAlreadyTimeOut):
		return "class org.tron.core.vm.program.Program$OutOfTimeException"
	case errors.Is(err, vm.ErrOutOfMemory):
		return "class org.tron.core.vm.program.Program$OutOfMemoryException"
	case errors.Is(err, vm.ErrInvalidJump):
		return "class org.tron.core.vm.program.Program$BadJumpDestinationException"
	case errors.Is(err, vm.ErrStackUnderflow):
		return "class org.tron.core.vm.program.Program$StackTooSmallException"
	case errors.Is(err, vm.ErrStackOverflow):
		return "class org.tron.core.vm.program.Program$StackTooLargeException"
	case errors.Is(err, vm.ErrJVMStackOverflow):
		return "class org.tron.core.vm.program.Program$JVMStackOverFlowException"
	case errors.Is(err, vm.ErrWriteProtection):
		return "class org.tron.core.vm.program.Program$StaticCallModificationException"
	case errors.Is(err, vm.ErrReturnDataOutOfBounds):
		return "class org.tron.core.vm.program.Program$ReturnDataCopyIllegalBoundsException"
	case errors.Is(err, vm.ErrInvalidCode):
		return "class org.tron.core.vm.program.Program$InvalidCodeException"
	case errors.Is(err, vm.ErrPrecompiledContract):
		return "class org.tron.core.vm.program.Program$PrecompiledContractException"
	case errors.Is(err, vm.ErrTransferFailed),
		errors.Is(err, vm.ErrTokenTransferFailed),
		errors.Is(err, vm.ErrInvalidTokenIDTransfer),
		errors.Is(err, vm.ErrEndowmentOutOfRange):
		return "class org.tron.core.vm.program.Program$TransferException"
	case errors.Is(err, vm.ErrLegacyEndowmentOutOfRange):
		return "class java.lang.ArithmeticException"
	case errors.Is(err, vm.ErrLegacyCreateEmptyCode),
		errors.Is(err, vm.ErrPrecompileUnknown),
		errors.Is(err, ErrDataWordOverflow):
		return "class java.lang.RuntimeException"
	case errors.Is(err, ErrEmptyContractRuntime):
		return "class java.lang.NullPointerException"
	case errors.Is(err, vm.ErrValidateForSmartContract),
		errors.Is(err, vm.ErrSelfDestructTransferFailure),
		errors.Is(err, vm.ErrSelfDestructBalanceAllowanceOverflow),
		errors.Is(err, vm.ErrPrecompileTransferFailure):
		return "class org.tron.core.vm.program.Program$BytecodeExecutionException"
	}
	var ce *ContractExeError
	if errors.As(err, &ce) {
		if msg == "Unknown Exception" {
			return "class java.lang.RuntimeException"
		}
		return "class org.tron.core.vm.program.Program$BytecodeExecutionException"
	}
	return ""
}

const javaInvalidTokenIDTransferMsg = "validateForSmartContract failure:not valid token id"

// FormatTriggerVMErrorMessage formats escaped TVM runtime exceptions with their
// Java exception class prefix ("class <JavaClass> : <message>"), mirroring
// java-tron VM.java:39-42,110-125, Program.java:2603-2797,
// TriggerConstantContractServlet.java:77-83, and RpcApiService.java:1528-1536.
// Failed EstimateEnergy probes keep bare runtime messages per Wallet.java:3216-3222.
func FormatTriggerVMErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if strings.HasPrefix(msg, "class ") {
		return msg
	}
	var ie *ContractInfraError
	if errors.As(err, &ie) {
		return msg
	}
	var ve *ContractValidateError
	if errors.As(err, &ve) || errors.Is(err, vm.ErrInsufficientBalance) {
		return msg
	}
	if errors.Is(err, vm.ErrExecutionReverted) ||
		errors.Is(err, vm.ErrTraceTimeout) ||
		errors.Is(err, vm.ErrUnreproducibleJavaHashMapOrder) {
		return msg
	}
	if errors.Is(err, vm.ErrInvalidTokenIDTransfer) {
		msg = javaInvalidTokenIDTransferMsg
	}
	if cls := javaVMExceptionClass(err, msg); cls != "" {
		return cls + " : " + msg
	}
	return msg
}

func formatHTTPTriggerErrorMessage(err error) string {
	return FormatTriggerVMErrorMessage(err)
}

// FormatEstimateEnergyErrorMessage mirrors java-tron Wallet.java:3208-3222,
// 3367-3389, EstimateEnergyServlet.java:71-77, and RpcApiService.java:1489-1492:
// ordinary failed EstimateEnergy probes keep bare runtime messages, whereas
// escaped Program$OutOfTimeException (exhausted retries or final probe timeout)
// is rethrown and formatted with its Java exception class prefix.
func FormatEstimateEnergyErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, vm.ErrAlreadyTimeOut) || errors.Is(err, ErrDataWordOverflow) || errors.Is(err, ErrEmptyContractRuntime) {
		return FormatTriggerVMErrorMessage(err)
	}
	var ie *ContractInfraError
	if !errors.As(err, &ie) && errors.Is(err, vm.ErrInvalidTokenIDTransfer) {
		return javaInvalidTokenIDTransferMsg
	}
	return err.Error()
}

// httpConstantCallErrorCode mirrors java-tron TriggerConstantContractServlet.java:74-84
// and TriggerSmartContractServlet.java:92-102:
// ContractValidateException (including VMActuator balance/self-transfer validation)
// maps to CONTRACT_VALIDATE_ERROR, while VM runtime/execution exceptions and
// infrastructure errors map to OTHER_ERROR on HTTP trigger servlets.
func httpConstantCallErrorCode(err error) string {
	if err == nil {
		return "SUCCESS"
	}
	var ie *ContractInfraError
	if errors.As(err, &ie) {
		return "OTHER_ERROR"
	}
	var ve *ContractValidateError
	if errors.As(err, &ve) || errors.Is(err, vm.ErrInsufficientBalance) {
		return "CONTRACT_VALIDATE_ERROR"
	}
	var ce *ContractExeError
	if errors.As(err, &ce) || isVMExecutionSentinel(err) || isVMInfrastructureSentinel(err) {
		return "OTHER_ERROR"
	}
	var coded interface{ ErrorCode() int }
	if errors.As(err, &coded) && coded.ErrorCode() == 3 {
		return "OTHER_ERROR"
	}
	if isContractValidationErrorMessage(err.Error()) {
		return "CONTRACT_VALIDATE_ERROR"
	}
	return "OTHER_ERROR"
}

// httpEstimateEnergyErrorCode mirrors java-tron Wallet.java:3216-3221,3367-3397
// and EstimateEnergyServlet.java:68-78:
// ContractValidateException maps to CONTRACT_VALIDATE_ERROR, non-timeout VM
// execution failures on the initial probe map to CONTRACT_EXE_ERROR, and
// escaping timeouts / infrastructure errors map to OTHER_ERROR.
func httpEstimateEnergyErrorCode(err error) string {
	if err == nil {
		return "SUCCESS"
	}
	var ie *ContractInfraError
	if errors.As(err, &ie) {
		return "OTHER_ERROR"
	}
	var ve *ContractValidateError
	if errors.As(err, &ve) || errors.Is(err, vm.ErrInsufficientBalance) {
		return "CONTRACT_VALIDATE_ERROR"
	}
	if errors.Is(err, vm.ErrAlreadyTimeOut) || errors.Is(err, ErrDataWordOverflow) || errors.Is(err, ErrEmptyContractRuntime) || isVMInfrastructureSentinel(err) {
		return "OTHER_ERROR"
	}
	var ce *ContractExeError
	if errors.As(err, &ce) || isVMExecutionSentinel(err) {
		return "CONTRACT_EXE_ERROR"
	}
	var coded interface{ ErrorCode() int }
	if errors.As(err, &coded) && coded.ErrorCode() == 3 {
		return "CONTRACT_EXE_ERROR"
	}
	if isContractValidationErrorMessage(err.Error()) {
		return "CONTRACT_VALIDATE_ERROR"
	}
	return "OTHER_ERROR"
}

func isInfraErrorMessage(msg string) bool {
	return strings.Contains(msg, "dynamic property") ||
		strings.Contains(msg, "corrupt") ||
		strings.Contains(msg, "statecodec:") ||
		strings.Contains(msg, "decode contract") ||
		strings.Contains(msg, "state root") ||
		strings.Contains(msg, "open state") ||
		strings.Contains(msg, "runtime code unavailable") ||
		strings.Contains(msg, "read contract") ||
		strings.Contains(msg, "snapshot") ||
		strings.Contains(msg, "context canceled") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "revert replay diverged") ||
		strings.Contains(msg, "settle head state") ||
		strings.Contains(msg, "archive history") ||
		strings.Contains(msg, "pruned")
}

func isContractValidationErrorMessage(raw string) bool {
	msg := strings.ToLower(raw)
	if isInfraErrorMessage(msg) {
		return false
	}
	return strings.Contains(msg, "no contract") || strings.Contains(msg, "contract not found") ||
		strings.Contains(msg, "not a valid smart contract") || strings.Contains(msg, "smart contract is not exist") ||
		strings.Contains(msg, "at least one of") || strings.Contains(msg, "owner_address") ||
		strings.Contains(msg, "validate") || strings.Contains(msg, "must be non-negative") ||
		strings.Contains(msg, "invalid") || strings.Contains(msg, "token_id") ||
		strings.Contains(msg, "call_value") || strings.Contains(msg, "call_token_value") ||
		strings.Contains(msg, "fee_limit") || strings.Contains(msg, "energy_limit") ||
		strings.Contains(msg, "empty initcode") || strings.Contains(msg, "contract address required") ||
		strings.Contains(msg, "cannot transfer")
}

func isVMInfrastructureSentinel(err error) bool {
	return errors.Is(err, vm.ErrTraceTimeout) ||
		errors.Is(err, vm.ErrUnreproducibleJavaHashMapOrder)
}

func isVMExecutionSentinel(err error) bool {
	return errors.Is(err, vm.ErrExecutionReverted) ||
		errors.Is(err, vm.ErrOutOfEnergy) ||
		errors.Is(err, vm.ErrInvalidOpCode) ||
		errors.Is(err, vm.ErrStackUnderflow) ||
		errors.Is(err, vm.ErrStackOverflow) ||
		errors.Is(err, vm.ErrInvalidJump) ||
		errors.Is(err, vm.ErrOutOfMemory) ||
		errors.Is(err, vm.ErrDepthExceeded) ||
		errors.Is(err, vm.ErrJVMStackOverflow) ||
		errors.Is(err, vm.ErrAlreadyTimeOut) ||
		errors.Is(err, vm.ErrTransferFailed) ||
		errors.Is(err, vm.ErrTokenTransferFailed) ||
		errors.Is(err, vm.ErrEndowmentOutOfRange) ||
		errors.Is(err, vm.ErrLegacyEndowmentOutOfRange) ||
		errors.Is(err, vm.ErrLegacyCreateEmptyCode) ||
		errors.Is(err, vm.ErrInvalidTokenID) ||
		errors.Is(err, vm.ErrInvalidTokenIDTransfer) ||
		errors.Is(err, vm.ErrInvalidCode) ||
		errors.Is(err, vm.ErrContractCodeTooLarge) ||
		errors.Is(err, vm.ErrContractAlreadyExists) ||
		errors.Is(err, vm.ErrPrecompiledContract) ||
		errors.Is(err, vm.ErrPrecompileUnknown) ||
		errors.Is(err, vm.ErrPrecompileTransferFailure) ||
		errors.Is(err, vm.ErrWriteProtection) ||
		errors.Is(err, vm.ErrReturnDataOutOfBounds) ||
		errors.Is(err, vm.ErrSelfDestructTransferFailure) ||
		errors.Is(err, vm.ErrSelfDestructBalanceAllowanceOverflow) ||
		errors.Is(err, vm.ErrValidateForSmartContract)
}

func (api *API) getTransactionByID(w http.ResponseWriter, r *http.Request) {
	hash, visible, ok := api.parseTransactionIDRequest(w, r)
	if !ok {
		return
	}
	api.writeTransactionByIDVisible(w, hash, visible)
}

func (api *API) parseTransactionIDRequest(w http.ResponseWriter, r *http.Request) (common.Hash, bool, bool) {
	visible := r != nil && r.URL != nil && strings.EqualFold(r.URL.Query().Get("visible"), "true")
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if hasRequestBody(r) {
		if !api.decodeQueryBody(w, r, &body) {
			return common.Hash{}, false, false
		}
		if body.Visible {
			visible = true
		}
	}
	if body.Value == "" && r != nil && r.URL != nil {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return common.Hash{}, false, false
	}
	// tx hash is always hex on the wire — java-tron's HTTP doesn't support
	// a visible variant for hashes. parseBytes still surfaces invalid-hex
	// errors instead of routing them to a zero hash.
	hashBytes, err := parseBytes(body.Value, false)
	if err != nil {
		httpFieldErr(w, "value", err)
		return common.Hash{}, false, false
	}
	var hash common.Hash
	copy(hash[:], hashBytes)
	return hash, visible, true
}

func (api *API) writeTransactionByID(w http.ResponseWriter, hash common.Hash) {
	api.writeTransactionByIDVisible(w, hash, false)
}

func (api *API) writeTransactionByIDVisible(w http.ResponseWriter, hash common.Hash, visible bool) {
	tx, err := api.backend.GetTransactionByID(hash)
	if err != nil {
		if transactionLookupNotFound(err) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("{}"))
			return
		}
		writeBackendError(w, err)
		return
	}
	if tx == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeQueryTransactionJSON(w, tx, visible)
}

func (api *API) getTransactionInfoByID(w http.ResponseWriter, r *http.Request) {
	hash, visible, ok := api.parseTransactionIDRequest(w, r)
	if !ok {
		return
	}
	api.writeTransactionInfoByIDVisible(w, hash, visible)
}

func (api *API) writeTransactionInfoByID(w http.ResponseWriter, hash common.Hash) {
	api.writeTransactionInfoByIDVisible(w, hash, false)
}

func (api *API) writeTransactionInfoByIDVisible(w http.ResponseWriter, hash common.Hash, visible bool) {
	info, err := api.backend.GetTransactionInfoByID(hash)
	if err != nil {
		if transactionLookupNotFound(err) {
			writeEmptyJSON(w)
			return
		}
		writeBackendError(w, err)
		return
	}
	if info == nil {
		writeEmptyJSON(w)
		return
	}
	writeTronJSONVisible(w, info, visible)
}

func (api *API) writeTransactionReceiptByIDVisible(w http.ResponseWriter, hash common.Hash, visible bool) {
	info, err := api.backend.GetTransactionInfoByID(hash)
	if err != nil {
		if transactionLookupNotFound(err) {
			writeEmptyJSON(w)
			return
		}
		writeBackendError(w, err)
		return
	}
	if info == nil || info.Receipt == nil {
		writeEmptyJSON(w)
		return
	}
	receiptBytes, err := (tronJSON{visible: visible}).marshal(info.Receipt)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	out := make([]byte, 0, len(receiptBytes)+13)
	out = append(out, `{"Receipt":`...)
	out = append(out, receiptBytes...)
	out = append(out, '}')
	_, _ = w.Write(out)
}

func transactionLookupNotFound(err error) bool {
	if err == nil || isPrunedHistoryError(err) {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "transaction not found" || msg == "transaction info not found"
}

func blockLookupNotFound(err error) bool {
	if err == nil || isPrunedHistoryError(err) {
		return false
	}
	var nf interface{ NotFound() bool }
	return errors.As(err, &nf) && nf.NotFound()
}

func accountLookupNotFound(err error) bool {
	if err == nil || isPrunedHistoryError(err) {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "account not found" || (strings.HasPrefix(msg, "account not found at block "))
}

func contractLookupNotFound(err error) bool {
	if err == nil || isPrunedHistoryError(err) {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "contract not found"
}

func (api *API) getTransactionInfoByBlockNum(w http.ResponseWriter, r *http.Request) {
	num, visible, ok := api.parseBlockNumRequest(w, r)
	if !ok {
		return
	}
	api.writeTransactionInfoByBlockNumVisible(w, num, visible)
}

func (api *API) writeTransactionInfoByBlockNum(w http.ResponseWriter, num uint64) {
	api.writeTransactionInfoByBlockNumVisible(w, num, false)
}

func (api *API) writeTransactionInfoByBlockNumVisible(w http.ResponseWriter, num uint64, visible bool) {
	if num == 0 {
		writeEmptyJSON(w)
		return
	}
	infos, err := api.backend.GetTransactionInfoByBlockNum(num)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	responseTronJSON(w).withVisible(visible).writeMessageArray(w, len(infos), func(i int) proto.Message {
		return infos[i]
	})
}

func (api *API) getBlockByID(w http.ResponseWriter, r *http.Request) {
	hash, _, visible, ok := api.parseBlockIDRequest(w, r)
	if !ok {
		return
	}
	api.writeBlockByHashVisible(w, hash, visible)
}

func (api *API) parseBlockIDRequest(w http.ResponseWriter, r *http.Request) (common.Hash, []byte, bool, bool) {
	visible := r != nil && r.URL != nil && strings.EqualFold(r.URL.Query().Get("visible"), "true")
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if hasRequestBody(r) {
		if !api.decodeQueryBody(w, r, &body) {
			return common.Hash{}, nil, false, false
		}
	}
	if body.Visible {
		visible = true
	}
	if body.Value == "" && r != nil && r.URL != nil {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return common.Hash{}, nil, false, false
	}
	hashBytes, err := parseBytes(body.Value, false)
	if err != nil {
		httpFieldErr(w, "value", err)
		return common.Hash{}, nil, false, false
	}
	var hash common.Hash
	copy(hash[:], hashBytes)
	return hash, hashBytes, visible, true
}

func blockNumberFromBlockIDBytes(hashBytes []byte) (uint64, bool) {
	if len(hashBytes) < 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(hashBytes[:8]), true
}

func (api *API) writeBlockByHash(w http.ResponseWriter, hash common.Hash) {
	api.writeBlockByHashVisible(w, hash, false)
}

func (api *API) writeBlockByHashVisible(w http.ResponseWriter, hash common.Hash, visible bool) {
	block, err := api.backend.GetBlockByHash(hash)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		if blockLookupNotFound(err) {
			writeEmptyJSON(w)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if block == nil {
		writeEmptyJSON(w)
		return
	}
	writeBlockJSONVisible(w, block.Proto(), visible)
}

func (api *API) getBlockByLimitNext(w http.ResponseWriter, r *http.Request) {
	startNum, endNum, visible, ok := api.parseBlockRangeRequest(w, r)
	if !ok {
		return
	}
	// Mirror java-tron BlockStore.getLimitNumber(startNumber, limit): a negative
	// startNumber encodes as 0xFFFF... in big-endian BlockId key space, which lies
	// past all non-negative heights and yields an empty block list {"block":[]}.
	if startNum < 0 {
		writeBlockListJSONVisible(w, nil, visible)
		return
	}
	api.writeBlockRangeVisible(w, uint64(startNum), uint64(endNum), visible)
}

func (api *API) writeBlockRange(w http.ResponseWriter, start, end uint64) {
	api.writeBlockRangeVisible(w, start, end, false)
}

func (api *API) writeBlockRangeVisible(w http.ResponseWriter, start, end uint64, visible bool) {
	blocks, err := api.backend.GetBlocksByRange(start, end)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		if blockLookupNotFound(err) {
			writeBlockListJSONVisible(w, nil, visible)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeBlockListJSONVisible(w, blocks, visible)
}

func writeBlockListJSON(w http.ResponseWriter, blocks []*types.Block) {
	writeBlockListJSONVisible(w, blocks, false)
}

func writeBlockListJSONVisible(w http.ResponseWriter, blocks []*types.Block, visible bool) {
	responseTronJSON(w).withVisible(visible).writeBlockList(w, blocks)
}

func (api *API) getAccountResource(w http.ResponseWriter, r *http.Request) {
	api.handleGetAccountResource(w, r, nil)
}

func (api *API) getAccountBalance(w http.ResponseWriter, r *http.Request) {
	api.handleGetAccountBalance(w, r, nil, "")
}

func (api *API) handleGetAccountBalance(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc, notReadyMessage string) {
	visible := isVisibleQuery(r)
	req, err := api.parseAccountBalanceRequest(w, r, &visible)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req == nil {
		return
	}
	if !balanceTraceIdentifierWithinBound(w, req.GetBlockIdentifier(), boundFn, notReadyMessage) {
		return
	}
	resp, err := api.backend.GetAccountBalanceTrace(req)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if resp != nil {
		writeTronJSONVisible(w, resp, visible)
	} else {
		writeEmptyJSON(w)
	}
}

func (api *API) getBlockBalanceTrace(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockBalanceTrace(w, r, nil, "")
}

func (api *API) handleGetBlockBalanceTrace(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc, notReadyMessage string) {
	visible := isVisibleQuery(r)
	id, err := api.parseBlockBalanceIdentifierRequest(w, r, &visible)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if id == nil {
		return
	}
	if !balanceTraceIdentifierWithinBound(w, id, boundFn, notReadyMessage) {
		return
	}
	trace, err := api.backend.GetBlockBalanceTrace(id)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if trace != nil {
		writeTronJSONVisible(w, trace, visible)
	} else {
		writeEmptyJSON(w)
	}
}

func balanceTraceIdentifierWithinBound(w http.ResponseWriter, id *contractpb.BlockBalanceTrace_BlockIdentifier, boundFn blockBoundFunc, notReadyMessage string) bool {
	if boundFn == nil || id == nil || id.GetNumber() < 0 {
		return true
	}
	blockNum, ok := resolveBound(w, boundFn)
	if !ok {
		return false
	}
	if uint64(id.GetNumber()) > blockNum {
		http.Error(w, notReadyMessage, http.StatusNotFound)
		return false
	}
	return true
}

type balanceTraceBlockIDJSON struct {
	Visible bool   `json:"visible"`
	Number  int64  `json:"number"`
	Hash    string `json:"hash"`
}

type accountBalanceRequestJSON struct {
	AccountIdentifier      *accountIdentifierJSON   `json:"account_identifier"`
	AccountIdentifierCamel *accountIdentifierJSON   `json:"accountIdentifier"`
	BlockIdentifier        *balanceTraceBlockIDJSON `json:"block_identifier"`
	BlockIdentifierCamel   *balanceTraceBlockIDJSON `json:"blockIdentifier"`
	Visible                bool                     `json:"visible"`
}

type accountIdentifierJSON struct {
	Address string `json:"address"`
}

func (api *API) parseAccountBalanceRequest(w http.ResponseWriter, r *http.Request, visibility *bool) (*contractpb.AccountBalanceRequest, error) {
	visible := isVisibleQuery(r)
	if r.URL.Query().Get("address") != "" {
		addr, err := parseAddress(r.URL.Query().Get("address"), visible)
		if err != nil {
			return nil, addressFieldErr("address", err)
		}
		id, err := parseBlockBalanceIdentifierValues(r.URL.Query().Get("number"), r.URL.Query().Get("hash"))
		if err != nil {
			return nil, err
		}
		return &contractpb.AccountBalanceRequest{
			AccountIdentifier: &contractpb.AccountIdentifier{Address: addr.Bytes()},
			BlockIdentifier:   id,
		}, nil
	}
	var body accountBalanceRequestJSON
	if !api.decodeQueryBody(w, r, &body) {
		return nil, nil
	}
	*visibility = *visibility || body.Visible
	if body.Visible {
		visible = true
	}
	account := body.AccountIdentifier
	if account == nil {
		account = body.AccountIdentifierCamel
	}
	if account == nil || account.Address == "" {
		return nil, fmt.Errorf("account_identifier address is null")
	}
	blockID := body.BlockIdentifier
	if blockID == nil {
		blockID = body.BlockIdentifierCamel
	}
	if blockID == nil {
		return nil, fmt.Errorf("block_identifier null")
	}
	addr, err := parseAddress(account.Address, visible)
	if err != nil {
		return nil, addressFieldErr("account_identifier.address", err)
	}
	id, err := parseBlockBalanceIdentifier(blockID)
	if err != nil {
		return nil, err
	}
	return &contractpb.AccountBalanceRequest{
		AccountIdentifier: &contractpb.AccountIdentifier{Address: addr.Bytes()},
		BlockIdentifier:   id,
	}, nil
}

func (api *API) parseBlockBalanceIdentifierRequest(w http.ResponseWriter, r *http.Request, visibility *bool) (*contractpb.BlockBalanceTrace_BlockIdentifier, error) {
	if r.URL.Query().Get("number") != "" || r.URL.Query().Get("hash") != "" {
		return parseBlockBalanceIdentifierValues(r.URL.Query().Get("number"), r.URL.Query().Get("hash"))
	}
	var body balanceTraceBlockIDJSON
	if !api.decodeQueryBody(w, r, &body) {
		return nil, nil
	}
	*visibility = *visibility || body.Visible
	return parseBlockBalanceIdentifier(&body)
}

func parseBlockBalanceIdentifier(id *balanceTraceBlockIDJSON) (*contractpb.BlockBalanceTrace_BlockIdentifier, error) {
	if id == nil {
		return nil, fmt.Errorf("block_identifier null")
	}
	hash, err := parseBlockIdentifierHash(id.Hash)
	if err != nil {
		return nil, err
	}
	return &contractpb.BlockBalanceTrace_BlockIdentifier{
		Number: id.Number,
		Hash:   hash,
	}, nil
}

func parseBlockBalanceIdentifierValues(number, hash string) (*contractpb.BlockBalanceTrace_BlockIdentifier, error) {
	if number == "" {
		return nil, fmt.Errorf("block_identifier number required")
	}
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("block_identifier number: %w", err)
	}
	h, err := parseBlockIdentifierHash(hash)
	if err != nil {
		return nil, err
	}
	return &contractpb.BlockBalanceTrace_BlockIdentifier{Number: n, Hash: h}, nil
}

func parseBlockIdentifierHash(hash string) ([]byte, error) {
	if hash == "" {
		return nil, fmt.Errorf("block_identifier hash required")
	}
	raw, err := parseBytes(hash, false)
	if err != nil {
		return nil, fmt.Errorf("block_identifier hash: %w", err)
	}
	if len(raw) != common.HashLength {
		return nil, fmt.Errorf("block_identifier hash length not equals 32")
	}
	return raw, nil
}

// handleGetAccountResource is the shared body for /wallet/, /walletsolidity/
// and /walletpbft/ getaccountresource variants. boundFn=nil reads live head.
func (api *API) handleGetAccountResource(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addrStr := r.URL.Query().Get("address")
	visible := isVisibleQuery(r)
	if addrStr == "" {
		var body struct {
			Address string `json:"address"`
			Visible bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		addrStr = body.Address
		if body.Visible {
			visible = true
		}
	}
	if addrStr == "" {
		http.Error(w, "address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(addrStr, visible)
	if err != nil {
		httpFieldErr(w, "address", err)
		return
	}
	var res *AccountResource
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getAccountResourceAt != nil {
			res, err = api.archiveOpt.getAccountResourceAt.GetAccountResourceAtContext(requestContext(r), addr, blockNum)
		} else {
			res, err = api.backend.GetAccountResourceAt(addr, blockNum)
		}
	} else {
		res, err = api.backend.GetAccountResource(addr)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if res == nil {
		writeEmptyJSON(w)
		return
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(res)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getChainParameters(w http.ResponseWriter, r *http.Request) {
	api.handleGetChainParameters(w, r, nil)
}

func (api *API) handleGetChainParameters(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		params []ChainParameter
		err    error
	)
	if boundFn == nil {
		params, err = api.backend.GetChainParameters()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getChainParametersAt != nil {
			params, err = api.archiveOpt.getChainParametersAt.GetChainParametersAtContext(requestContext(r), blockNum)
		} else {
			params, err = api.backend.GetChainParametersAt(blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	resp := map[string]interface{}{
		"chainParameter": params,
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) listWitnesses(w http.ResponseWriter, r *http.Request) {
	api.handleListWitnesses(w, r, nil)
}

func (api *API) handleListWitnesses(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	visible, validBody := api.parseRequestVisible(w, r)
	if !validBody {
		return
	}
	var (
		witnesses []*WitnessInfo
		err       error
	)
	if boundFn == nil {
		witnesses, err = api.backend.ListWitnesses()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.listWitnessesAt != nil {
			witnesses, err = api.archiveOpt.listWitnessesAt.ListWitnessesAtContext(requestContext(r), blockNum)
		} else {
			witnesses, err = api.backend.ListWitnessesAt(blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	list := &apipb.WitnessList{}
	for _, wi := range witnesses {
		if wi != nil {
			list.Witnesses = append(list.Witnesses, wi.Proto())
		}
	}
	writeTronJSONVisible(w, list, visible)
}

func (api *API) getPaginatedNowWitnessList(w http.ResponseWriter, r *http.Request) {
	api.handleGetPaginatedNowWitnessList(w, r, nil)
}

func (api *API) handleGetPaginatedNowWitnessList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Offset  int64 `json:"offset"`
		Limit   int64 `json:"limit"`
		Visible bool  `json:"visible"`
	}
	if r.Method == http.MethodGet {
		query := r.URL.Query()
		var err error
		body.Offset, err = strconv.ParseInt(query.Get("offset"), 10, 64)
		if err != nil {
			http.Error(w, "invalid offset", http.StatusBadRequest)
			return
		}
		body.Limit, err = strconv.ParseInt(query.Get("limit"), 10, 64)
		if err != nil {
			http.Error(w, "invalid limit", http.StatusBadRequest)
			return
		}
		body.Visible = strings.EqualFold(query.Get("visible"), "true")
	} else if !api.decodeQueryBody(w, r, &body) {
		return
	}
	if body.Limit <= 0 || body.Offset < 0 {
		writeEmptyJSON(w)
		return
	}
	var witnesses []*WitnessInfo
	var err error
	if boundFn == nil {
		witnesses, err = api.backend.GetPaginatedNowWitnessList(body.Offset, body.Limit)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getPaginatedNowWitnessListAt != nil {
			witnesses, err = api.archiveOpt.getPaginatedNowWitnessListAt.GetPaginatedNowWitnessListAtContext(requestContext(r), blockNum, body.Offset, body.Limit)
		} else {
			witnesses, err = api.backend.GetPaginatedNowWitnessListAt(blockNum, body.Offset, body.Limit)
		}
	}
	if errors.Is(err, ErrWitnessMaintenance) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"Error": err.Error()})
		return
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if len(witnesses) == 0 {
		writeEmptyJSON(w)
		return
	}
	rows := make([]map[string]any, 0, len(witnesses))
	opts := responseTronJSON(w)
	for _, witness := range witnesses {
		pb := witness.Proto()
		row := opts.marshalMessage(pb.ProtoReflect())
		if body.Visible && len(pb.Address) > 0 {
			row["address"] = crypto.AddressToBase58(common.BytesToAddress(pb.Address))
		}
		rows = append(rows, row)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"witnesses": rows})
}

func (api *API) getNextMaintenanceTime(w http.ResponseWriter, r *http.Request) {
	api.handleGetNextMaintenanceTime(w, r, nil)
}

func (api *API) handleGetNextMaintenanceTime(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		t   int64
		err error
	)
	if boundFn == nil {
		t, err = api.backend.NextMaintenanceTime()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		t, err = api.backend.NextMaintenanceTimeAt(blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	resp := map[string]any{"num": responseTronJSON(w).int64(t)}
	data, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getBurnTrx(w http.ResponseWriter, r *http.Request) {
	api.handleGetBurnTrx(w, r, nil)
}

func (api *API) handleGetBurnTrx(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		burned int64
		err    error
	)
	if boundFn == nil {
		burned, err = api.backend.GetBurnTrx()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		burned, err = api.backend.GetBurnTrxAt(blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	writeInt64JSON(w, "burnTrxAmount", burned)
}

func (api *API) getBandwidthPrices(w http.ResponseWriter, r *http.Request) {
	api.handleGetBandwidthPrices(w, r, nil)
}

func (api *API) handleGetBandwidthPrices(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		prices string
		err    error
	)
	if boundFn == nil {
		prices, err = api.backend.GetBandwidthPrices()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		prices, err = api.backend.GetBandwidthPricesAt(blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	data, _ := json.Marshal(map[string]string{"prices": prices})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getEnergyPrices(w http.ResponseWriter, r *http.Request) {
	api.handleGetEnergyPrices(w, r, nil)
}

func (api *API) handleGetEnergyPrices(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var (
		prices string
		err    error
	)
	if boundFn == nil {
		prices, err = api.backend.GetEnergyPrices()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		prices, err = api.backend.GetEnergyPricesAt(blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	data, _ := json.Marshal(map[string]string{"prices": prices})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) proposalCreate(w http.ResponseWriter, r *http.Request) {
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
	// Match java-tron ProposalCreateServlet.java:31-48:
	// Util.getVisiblePost (blank skips JSON parse) -> JsonFormat.merge ->
	// build tx -> Util.setTransactionPermissionId AFTER tx construction,
	// emitting HTTP 200 Util.processError JSON envelope on errors.
	jsonObj, err := parseJavaJSONObjectForVisiblePost(rawBody)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	visible := jsonObj != nil && jsonObj.getJavaVisible()
	merged, err := mergeProposalCreateContractJSON(rawBody, visible)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	if len(merged.ownerRaw) != common.AddressLength || merged.ownerRaw[0] != common.AddressPrefixMainnet {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.ContractValidateException", "Invalid address", true))
		return
	}
	owner := common.BytesToAddress(merged.ownerRaw)
	tx, err := api.backend.BuildProposalCreateTransaction(owner, merged.params)
	if err != nil {
		var cve *ContractValidateError
		if errors.As(err, &cve) {
			writeBuildContractError(w, err)
		} else {
			writeHTTPProcessError(w, err)
		}
		return
	}
	// Apply Permission_id AFTER transaction construction (ProposalCreateServlet.java:43).
	permID, err := parseJavaPermissionIDNode(jsonObj)
	if err != nil {
		writeHTTPProcessError(w, err)
		return
	}
	// Preserve caller's exact parameter entry order in the protobuf wire bytes
	// (matching Java LinkedHashMap) so txID and structured round-trips stay stable.
	if tx.GetRawData() != nil && len(tx.RawData.Contract) > 0 {
		if len(merged.orderedParams) > 0 && tx.RawData.Contract[0].Parameter != nil {
			tx.RawData.Contract[0].Parameter.Value = encodeOrderedProposalCreateContract(owner, merged.orderedParams)
		}
		if permID > 0 {
			tx.RawData.Contract[0].PermissionId = permID
		}
	}
	writeVisibleTransactionJSON(w, tx, visible)
}

func (api *API) proposalApprove(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress  string `json:"owner_address"`
		ProposalID    int64  `json:"proposal_id"`
		IsAddApproval bool   `json:"is_add_approval"`
		Visible       bool   `json:"visible"`
	}
	meta, ok := api.decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	tx, err := api.backend.BuildProposalApproveTransaction(owner, body.ProposalID, body.IsAddApproval)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) proposalDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		ProposalID   int64  `json:"proposal_id"`
		Visible      bool   `json:"visible"`
	}
	meta, ok := api.decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	tx, err := api.backend.BuildProposalDeleteTransaction(owner, body.ProposalID)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) listProposals(w http.ResponseWriter, r *http.Request) {
	api.handleListProposals(w, r, nil)
}

func (api *API) handleListProposals(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		http.Error(w, "GET or POST required", http.StatusMethodNotAllowed)
		return
	}
	visible, validBody := api.parseRequestVisible(w, r)
	if !validBody {
		return
	}
	var (
		proposals []*ProposalInfo
		err       error
	)
	if boundFn == nil {
		proposals, err = api.backend.ListProposals()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.listProposalsAt != nil {
			proposals, err = api.archiveOpt.listProposalsAt.ListProposalsAtContext(requestContext(r), blockNum)
		} else {
			proposals, err = api.backend.ListProposalsAt(blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	data, _ := responseTronJSON(w).marshalInt64Fields(map[string]any{"proposals": formatProposalInfoListForVisibility(SortedProposals(proposals), visible)})
	w.Write(append(data, '\n'))
}

func (api *API) getDelegatedResourceV2(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResourceV2(w, r, nil)
}

func (api *API) getDelegatedResource(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResource(w, r, nil)
}

func (api *API) handleGetDelegatedResource(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	from, to, visible, ok := api.parseDelegatedResourceRequest(w, r)
	if !ok {
		return
	}
	var (
		list []*DelegatedResourceInfo
		err  error
	)
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		list, err = api.backend.GetDelegatedResourceAt(from, to, blockNum)
	} else {
		list, err = api.backend.GetDelegatedResource(from, to)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	writeDelegatedResources(w, list, visible)
}

func (api *API) handleGetDelegatedResourceV2(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	from, to, visible, ok := api.parseDelegatedResourceRequest(w, r)
	if !ok {
		return
	}
	var list []*DelegatedResourceInfo
	var err error
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		list, err = api.backend.GetDelegatedResourceV2At(from, to, blockNum)
	} else {
		list, err = api.backend.GetDelegatedResourceV2(from, to)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	writeDelegatedResources(w, list, visible)
}

func writeDelegatedResources(w http.ResponseWriter, list []*DelegatedResourceInfo, visible bool) {
	if len(list) == 0 {
		writeJavaServletJSON(w, []byte(`{"delegatedResource":[]}`))
		return
	}
	records := &apipb.DelegatedResourceList{}
	for _, v := range list {
		if v == nil {
			continue
		}
		records.DelegatedResource = append(records.DelegatedResource, &corepb.DelegatedResource{
			From: common.FromHex(v.FromAddress), To: common.FromHex(v.ToAddress),
			FrozenBalanceForBandwidth: v.FrozenBalanceForBandwidth, FrozenBalanceForEnergy: v.FrozenBalanceForEnergy,
			ExpireTimeForBandwidth: v.ExpireTimeForBandwidth, ExpireTimeForEnergy: v.ExpireTimeForEnergy,
		})
	}
	writeTronJSONVisible(w, records, visible)
}

func (api *API) parseDelegatedResourceRequest(w http.ResponseWriter, r *http.Request) (common.Address, common.Address, bool, bool) {
	var body struct {
		FromAddress string `json:"fromAddress"`
		ToAddress   string `json:"toAddress"`
		Visible     bool   `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return common.Address{}, common.Address{}, false, false
	}
	if body.FromAddress == "" {
		body.FromAddress = r.URL.Query().Get("fromAddress")
	}
	if body.ToAddress == "" {
		body.ToAddress = r.URL.Query().Get("toAddress")
	}
	body.Visible = body.Visible || isVisibleQuery(r)
	if body.FromAddress == "" || body.ToAddress == "" {
		http.Error(w, "fromAddress and toAddress required", http.StatusBadRequest)
		return common.Address{}, common.Address{}, false, false
	}
	from, err := parseAddress(body.FromAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "fromAddress", err)
		return common.Address{}, common.Address{}, false, false
	}
	to, err := parseAddress(body.ToAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "toAddress", err)
		return common.Address{}, common.Address{}, false, false
	}
	return from, to, body.Visible, true
}

func (api *API) getDelegatedResourceAccountIndexV2(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResourceAccountIndexV2(w, r, nil)
}

func (api *API) getDelegatedResourceAccountIndex(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResourceAccountIndex(w, r, nil)
}

func writeBackendError(w http.ResponseWriter, err error) {
	if isPrunedHistoryError(err) {
		writeJSONError(w, http.StatusGone, err)
		return
	}
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

func (api *API) handleGetDelegatedResourceAccountIndex(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addr, visible, emptyDefault, ok := api.parseDelegatedResourceAccountIndexRequest(w, r)
	if !ok {
		return
	}
	if emptyDefault {
		writeTronJSONVisible(w, &corepb.DelegatedResourceAccountIndex{}, visible)
		return
	}
	var (
		info *corepb.DelegatedResourceAccountIndex
		err  error
	)
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.GetDelegatedResourceAccountIndexAt(addr, blockNum)
	} else {
		info, err = api.backend.GetDelegatedResourceAccountIndex(addr)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if info == nil {
		info = &corepb.DelegatedResourceAccountIndex{Account: addr.Bytes()}
	}
	writeTronJSONVisible(w, info, visible)
}

func (api *API) handleGetDelegatedResourceAccountIndexV2(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addr, visible, emptyDefault, ok := api.parseDelegatedResourceAccountIndexRequest(w, r)
	if !ok {
		return
	}
	if emptyDefault {
		writeTronJSONVisible(w, &corepb.DelegatedResourceAccountIndex{}, visible)
		return
	}
	var info *DelegationIndexInfo
	var err error
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getDelegatedResourceAccountIndexV2At != nil {
			info, err = api.archiveOpt.getDelegatedResourceAccountIndexV2At.GetDelegatedResourceAccountIndexV2AtContext(requestContext(r), addr, blockNum)
		} else {
			info, err = api.backend.GetDelegatedResourceAccountIndexV2At(addr, blockNum)
		}
	} else {
		info, err = api.backend.GetDelegatedResourceAccountIndexV2(addr)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	pb := &corepb.DelegatedResourceAccountIndex{Account: addr.Bytes()}
	if info != nil {
		if info.Account != "" {
			if raw := common.FromHex(info.Account); len(raw) > 0 {
				pb.Account = raw
			}
		}
		if len(info.FromAccounts) > 0 {
			pb.FromAccounts = make([][]byte, len(info.FromAccounts))
			for i, a := range info.FromAccounts {
				pb.FromAccounts[i] = common.FromHex(a)
			}
		}
		if len(info.ToAccounts) > 0 {
			pb.ToAccounts = make([][]byte, len(info.ToAccounts))
			for i, a := range info.ToAccounts {
				pb.ToAccounts[i] = common.FromHex(a)
			}
		}
	}
	writeTronJSONVisible(w, pb, visible)
}

func (api *API) parseDelegatedResourceAccountIndexRequest(w http.ResponseWriter, r *http.Request) (common.Address, bool, bool, bool) {
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return common.Address{}, false, false, false
	}
	visible := body.Visible
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
		if isVisibleQuery(r) {
			visible = true
		}
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return common.Address{}, false, false, false
	}
	if visible {
		addr, err := parseAddress(body.Value, true)
		if err != nil {
			httpFieldErr(w, "value", err)
			return common.Address{}, false, false, false
		}
		return addr, true, false, true
	}
	raw, err := decodeJavaHexString(body.Value)
	if err != nil {
		httpFieldErr(w, "value", err)
		return common.Address{}, false, false, false
	}
	if len(raw) != common.AddressLength {
		return common.Address{}, false, true, true
	}
	return common.BytesToAddress(raw), false, false, true
}

func (api *API) canDelegateResource(w http.ResponseWriter, r *http.Request) {
	api.handleCanDelegateResource(w, r, nil)
}

func (api *API) handleCanDelegateResource(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		OwnerAddress string `json:"owner_address"`
		Balance      int64  `json:"balance"`
		Type         int32  `json:"type"`
		Visible      bool   `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return
	}
	if body.OwnerAddress == "" {
		http.Error(w, "owner_address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	var info *CanDelegateInfo
	if boundFn == nil {
		info, err = api.backend.CanDelegateResource(addr, body.Balance, corepb.ResourceCode(body.Type))
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.CanDelegateResourceAt(addr, body.Balance, corepb.ResourceCode(body.Type), blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	data, _ := json.Marshal(info)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getCanWithdrawUnfreezeAmount(w http.ResponseWriter, r *http.Request) {
	api.handleGetCanWithdrawUnfreezeAmount(w, r, nil)
}

func (api *API) handleGetCanWithdrawUnfreezeAmount(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	ownerStr := r.URL.Query().Get("owner_address")
	visible := isVisibleQuery(r)
	var timestamp int64
	if tsStr := r.URL.Query().Get("timestamp"); tsStr != "" {
		parsed, err := strconv.ParseInt(tsStr, 10, 64)
		if err != nil {
			http.Error(w, "invalid timestamp", http.StatusBadRequest)
			return
		}
		timestamp = parsed
	}
	if ownerStr == "" {
		var body struct {
			OwnerAddress string `json:"owner_address"`
			Timestamp    int64  `json:"timestamp"`
			Visible      bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		if body.OwnerAddress == "" {
			http.Error(w, "owner_address required", http.StatusBadRequest)
			return
		}
		ownerStr = body.OwnerAddress
		timestamp = body.Timestamp
		visible = body.Visible
	}
	addr, err := parseAddress(ownerStr, visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	var info *CanWithdrawUnfreezeInfo
	if boundFn == nil {
		info, err = api.backend.GetCanWithdrawUnfreezeAmount(addr, timestamp)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.GetCanWithdrawUnfreezeAmountAt(addr, timestamp, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(info)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getAvailableUnfreezeCount(w http.ResponseWriter, r *http.Request) {
	api.handleGetAvailableUnfreezeCount(w, r, nil)
}

func (api *API) handleGetAvailableUnfreezeCount(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addrStr := r.URL.Query().Get("ownerAddress")
	if addrStr == "" {
		addrStr = r.URL.Query().Get("owner_address")
	}
	visible := isVisibleQuery(r)
	if addrStr == "" {
		var body struct {
			OwnerAddress string `json:"owner_address"`
			Visible      bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		addrStr = body.OwnerAddress
		if body.Visible {
			visible = true
		}
	}
	if addrStr == "" {
		http.Error(w, "owner_address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(addrStr, visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	var info *AvailableUnfreezeCountInfo
	if boundFn == nil {
		info, err = api.backend.GetAvailableUnfreezeCount(addr)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.GetAvailableUnfreezeCountAt(addr, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(info)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getReward(w http.ResponseWriter, r *http.Request) {
	api.handleGetReward(w, r, nil)
}

func (api *API) handleGetReward(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addrStr := r.URL.Query().Get("address")
	visible := isVisibleQuery(r)
	if r.Method == http.MethodGet {
		if strings.TrimSpace(addrStr) == "" {
			writeInt64JSON(w, "reward", 0)
			return
		}
	} else if addrStr == "" {
		var body struct {
			Address string `json:"address"`
			Visible bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		addrStr = body.Address
		if body.Visible {
			visible = true
		}
	}
	if addrStr == "" {
		http.Error(w, "address required", http.StatusBadRequest)
		return
	}
	if strings.HasPrefix(addrStr, "41") {
		visible = false
	} else if strings.HasPrefix(addrStr, "T") {
		visible = true
	}
	addr, err := parseAddress(addrStr, visible)
	if err != nil {
		httpFieldErr(w, "address", err)
		return
	}
	var info *RewardInfo
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getRewardAt != nil {
			info, err = api.archiveOpt.getRewardAt.GetRewardAtContext(requestContext(r), addr, blockNum)
		} else {
			info, err = api.backend.GetRewardAt(addr, blockNum)
		}
	} else {
		info, err = api.backend.GetReward(addr)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	var result any = info
	if info != nil && responseTronJSON(w).int64AsString {
		result = map[string]any{"reward": responseTronJSON(w).int64(info.Reward)}
	}
	data, _ := json.Marshal(result)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// getBrokerage returns the brokerage rate (0–100) for the given witness
// address. Mirrors java-tron Wallet.getBrokerage so the cross-impl test
// can hit both nodes via the same endpoint.
func (api *API) getBrokerage(w http.ResponseWriter, r *http.Request) {
	api.handleGetBrokerage(w, r, nil)
}

func (api *API) handleGetBrokerage(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addrStr := r.URL.Query().Get("address")
	visible := isVisibleQuery(r)
	if addrStr == "" {
		var body struct {
			Address string `json:"address"`
			Visible bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		addrStr = body.Address
		if body.Visible {
			visible = true
		}
	}
	if addrStr == "" {
		http.Error(w, "address required", http.StatusBadRequest)
		return
	}
	if strings.HasPrefix(addrStr, "41") {
		visible = false
	} else if strings.HasPrefix(addrStr, "T") {
		visible = true
	}
	addr, err := parseAddress(addrStr, visible)
	if err != nil {
		httpFieldErr(w, "address", err)
		return
	}
	var rate int64
	if boundFn == nil {
		rate, err = api.backend.GetBrokerageInfo(addr)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		rate, err = api.backend.GetBrokerageInfoAt(addr, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	data, _ := json.Marshal(map[string]int64{"brokerage": rate})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getTransactionFromPending(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return
	}
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		writeEmptyJSON(w)
		return
	}
	tx, err := api.backend.GetTransactionFromPending(body.Value)
	if err != nil && !PendingTransactionMissing(err) {
		writeBackendError(w, err)
		return
	}
	if tx == nil {
		writeEmptyJSON(w)
		return
	}
	writeQueryTransactionJSON(w, tx, body.Visible || isVisibleQuery(r))
}

func (api *API) getTransactionListFromPending(w http.ResponseWriter, r *http.Request) {
	var txIDs []string
	if fast, ok := api.backend.(interface {
		GetPendingTransactionIDs() ([]string, error)
	}); ok {
		var err error
		txIDs, err = fast.GetPendingTransactionIDs()
		if err != nil {
			data, _ := json.Marshal(map[string]string{"Error": "internal server error"})
			w.Header().Set("Content-Type", "application/json")
			w.Write(data)
			return
		}
	} else {
		txs, err := api.backend.GetTransactionListFromPending()
		if err != nil {
			data, _ := json.Marshal(map[string]string{"Error": "internal server error"})
			w.Header().Set("Content-Type", "application/json")
			w.Write(data)
			return
		}
		txIDs = make([]string, 0, len(txs))
		for _, tx := range txs {
			if tx == nil {
				continue
			}
			txIDs = append(txIDs, types.CanonicalJavaTransactionHash(types.NewTransactionFromPB(tx)).Hex())
		}
	}
	writeTronJSON(w, &apipb.TransactionIdList{TxId: txIDs})
}

func (api *API) listNodes(w http.ResponseWriter, r *http.Request) {
	visible, validBody := api.parseRequestVisible(w, r)
	if !validBody {
		return
	}
	peers, err := api.backend.ListNodes()
	if err != nil {
		writeBackendError(w, err)
		return
	}
	type nodeAddress struct {
		Host string `json:"host"`
		Port int    `json:"port"`
	}
	type node struct {
		Address nodeAddress `json:"address"`
	}
	nodes := make([]node, len(peers))
	for i, p := range peers {
		if p == nil {
			continue
		}
		host := p.Host
		if !visible {
			host = hex.EncodeToString([]byte(host))
		}
		nodes[i] = node{Address: nodeAddress{Host: host, Port: p.Port}}
	}
	data, _ := json.Marshal(map[string]interface{}{"nodes": nodes})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getAssetIssueByID(w http.ResponseWriter, r *http.Request) {
	api.handleGetAssetIssueByID(w, r, nil)
}

func (api *API) handleGetAssetIssueByID(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Value   json.RawMessage `json:"value"`
		Visible bool            `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return
	}
	raw := r.URL.Query().Get("value")
	if len(body.Value) > 0 {
		raw = string(body.Value)
		if body.Value[0] == '"' {
			if err := json.Unmarshal(body.Value, &raw); err != nil {
				writeEmptyJSON(w)
				return
			}
		}
	}
	id, ok := ParseAssetID(raw)
	if !ok {
		writeEmptyJSON(w)
		return
	}
	var asset *contractpb.AssetIssueContract
	var err error
	if boundFn == nil {
		asset, err = api.backend.GetAssetIssueByID(id)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		asset, err = api.backend.GetAssetIssueByIDAt(id, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if asset == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSONVisible(w, asset, body.Visible || isVisibleQuery(r))
}

func (api *API) getAssetIssueByName(w http.ResponseWriter, r *http.Request) {
	api.handleGetAssetIssueByName(w, r, nil)
}

func (api *API) handleGetAssetIssueByName(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return
	}
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return
	}
	body.Visible = body.Visible || isVisibleQuery(r)
	nameBytes, err := parseBytes(body.Value, body.Visible)
	if err != nil {
		httpFieldErr(w, "value", err)
		return
	}
	var asset *contractpb.AssetIssueContract
	if boundFn == nil {
		asset, err = api.backend.GetAssetIssueByName(nameBytes)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getAssetIssueByNameAt != nil {
			asset, err = api.archiveOpt.getAssetIssueByNameAt.GetAssetIssueByNameAtContext(requestContext(r), nameBytes, blockNum)
		} else {
			asset, err = api.backend.GetAssetIssueByNameAt(nameBytes, blockNum)
		}
	}
	if err != nil {
		if errors.Is(err, ErrNonUniqueAsset) {
			writeJSONError(w, http.StatusOK, err)
			return
		}
		writeBackendError(w, err)
		return
	}
	if asset == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSONVisible(w, asset, body.Visible || isVisibleQuery(r))
}

func (api *API) getAssetIssueList(w http.ResponseWriter, r *http.Request) {
	api.handleGetAssetIssueList(w, r, nil)
}

func (api *API) handleGetAssetIssueList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	visible, validBody := api.parseRequestVisible(w, r)
	if !validBody {
		return
	}
	var (
		assets []*contractpb.AssetIssueContract
		err    error
	)
	if boundFn == nil {
		assets, err = api.backend.GetAssetIssueList()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getAssetIssueListAt != nil {
			assets, err = api.archiveOpt.getAssetIssueListAt.GetAssetIssueListAtContext(requestContext(r), blockNum)
		} else {
			assets, err = api.backend.GetAssetIssueListAt(blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	responseTronJSON(w).withVisible(visible).writeWrappedMessageArray(w, "assetIssue", len(assets), func(i int) proto.Message {
		return assets[i]
	})
}

func (api *API) getPaginatedAssetIssueList(w http.ResponseWriter, r *http.Request) {
	api.handleGetPaginatedAssetIssueList(w, r, nil)
}

func (api *API) handleGetPaginatedAssetIssueList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	offset, limit, visible, ok := api.parsePaginatedRequest(w, r)
	if !ok {
		return
	}
	var (
		assets []*contractpb.AssetIssueContract
		err    error
	)
	if boundFn == nil {
		assets, err = api.backend.GetAssetIssueListPaginated(offset, limit)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getAssetIssueListPaginatedAt != nil {
			assets, err = api.archiveOpt.getAssetIssueListPaginatedAt.GetAssetIssueListPaginatedAtContext(requestContext(r), offset, limit, blockNum)
		} else {
			assets, err = api.backend.GetAssetIssueListPaginatedAt(offset, limit, blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if len(assets) == 0 {
		writeEmptyJSON(w)
		return
	}
	responseTronJSON(w).withVisible(visible).writeWrappedMessageArray(w, "assetIssue", len(assets), func(i int) proto.Message {
		return assets[i]
	})
}

func (api *API) getAssetIssueByAccount(w http.ResponseWriter, r *http.Request) {
	api.handleGetAssetIssueByAccount(w, r, nil)
}

func (api *API) handleGetAssetIssueByAccount(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Address string `json:"address"`
		Visible bool   `json:"visible"`
	}
	if hasRequestBody(r) {
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
	}
	if r != nil && r.URL != nil {
		if body.Address == "" {
			body.Address = r.URL.Query().Get("address")
		}
		if strings.EqualFold(r.URL.Query().Get("visible"), "true") {
			body.Visible = true
		}
	}
	if body.Address == "" {
		http.Error(w, "address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(body.Address, body.Visible)
	if err != nil {
		httpFieldErr(w, "address", err)
		return
	}
	var asset *contractpb.AssetIssueContract
	if boundFn == nil {
		asset, err = api.backend.GetAssetIssueByAccount(addr)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		asset, err = api.backend.GetAssetIssueByAccountAt(addr, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if asset == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSONVisible(w, &apipb.AssetIssueList{AssetIssue: []*contractpb.AssetIssueContract{asset}}, body.Visible)
}

func (api *API) getMarketOrderByID(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketOrderByID(w, r, nil)
}

func (api *API) handleGetMarketOrderByID(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return
	}
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
	}
	orderID, err := parseBytes(body.Value, false)
	if err != nil {
		httpFieldErr(w, "value", err)
		return
	}
	if len(orderID) == 0 {
		writeEmptyJSON(w)
		return
	}
	var order *corepb.MarketOrder
	if boundFn == nil {
		order, err = api.backend.GetMarketOrderByID(orderID)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		order, err = api.backend.GetMarketOrderByIDAt(orderID, blockNum)
	}
	if err != nil {
		if err.Error() == "order not found in store" {
			writeJSONError(w, http.StatusOK, err)
			return
		}
		writeBackendError(w, err)
		return
	}
	if order == nil {
		writeJSONError(w, http.StatusOK, errors.New("order not found in store"))
		return
	}
	writeTronJSONVisible(w, order, body.Visible || isVisibleQuery(r))
}

func (api *API) getMarketOrdersFromAccount(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketOrdersFromAccount(w, r, nil)
}

func (api *API) handleGetMarketOrdersFromAccount(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Value   string `json:"value"`
		Address string `json:"address"`
		Visible bool   `json:"visible"`
	}
	if r.Body != nil {
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
	}
	addrStr := body.Value
	if addrStr == "" {
		addrStr = body.Address
	}
	if addrStr == "" {
		addrStr = r.URL.Query().Get("value")
	}
	if addrStr == "" {
		addrStr = r.URL.Query().Get("address")
	}
	if !body.Visible && strings.EqualFold(r.URL.Query().Get("visible"), "true") {
		body.Visible = true
	}
	if addrStr == "" {
		http.Error(w, "address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(addrStr, body.Visible)
	if err != nil {
		httpFieldErr(w, "address", err)
		return
	}
	var orders []*corepb.MarketOrder
	if boundFn == nil {
		orders, err = api.backend.GetMarketOrdersByAccount(addr)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		orders, err = api.backend.GetMarketOrdersByAccountAt(addr, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if len(orders) == 0 {
		writeEmptyJSON(w)
		return
	}
	writeMarketOrderListJSONVisible(w, orders, body.Visible)
}

func (api *API) getMarketPriceByPair(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketPriceByPair(w, r, nil)
}

func (api *API) handleGetMarketPriceByPair(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	sell, buy, visible, ok := api.parseMarketPairRequest(w, r)
	if !ok {
		return
	}
	var pl *corepb.MarketPriceList
	var err error
	if boundFn == nil {
		pl, err = api.backend.GetMarketPriceByPair(sell, buy)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		pl, err = api.backend.GetMarketPriceByPairAt(sell, buy, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if pl == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSONVisible(w, LimitMarketPrices(pl), visible)
}

func (api *API) getMarketOrderListByPair(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketOrderListByPair(w, r, nil)
}

func (api *API) handleGetMarketOrderListByPair(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	sell, buy, visible, ok := api.parseMarketPairRequest(w, r)
	if !ok {
		return
	}
	var orders []*corepb.MarketOrder
	var err error
	if boundFn == nil {
		orders, err = api.backend.GetMarketOrderListByPair(sell, buy)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		orders, err = api.backend.GetMarketOrderListByPairAt(sell, buy, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	writeTronJSONVisible(w, &corepb.MarketOrderList{Orders: orders[:min(len(orders), MarketLimit)]}, visible)
}

func (api *API) getMarketPairList(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketPairList(w, r, nil)
}

func (api *API) handleGetMarketPairList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	visible, validBody := api.parseRequestVisible(w, r)
	if !validBody {
		return
	}
	var pairs *corepb.MarketOrderPairList
	var err error
	if boundFn == nil {
		pairs, err = api.backend.GetMarketPairList()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		pairs, err = api.backend.GetMarketPairListAt(blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if pairs == nil {
		pairs = &corepb.MarketOrderPairList{}
	}
	writeTronJSONVisible(w, LimitMarketPairs(pairs), visible)
}

func (api *API) parseMarketPairRequest(w http.ResponseWriter, r *http.Request) ([]byte, []byte, bool, bool) {
	var body struct {
		Sell    string `json:"sell_token_id"`
		Buy     string `json:"buy_token_id"`
		Visible bool   `json:"visible"`
	}
	if !api.decodeQueryBody(w, r, &body) {
		return nil, nil, false, false
	}
	if body.Sell == "" {
		body.Sell = r.URL.Query().Get("sell_token_id")
	}
	if body.Buy == "" {
		body.Buy = r.URL.Query().Get("buy_token_id")
	}
	visible := body.Visible || isVisibleQuery(r)
	sell, err := parseBytes(body.Sell, visible)
	if err != nil {
		httpFieldErr(w, "sell_token_id", err)
		return nil, nil, false, false
	}
	buy, err := parseBytes(body.Buy, visible)
	if err != nil {
		httpFieldErr(w, "buy_token_id", err)
		return nil, nil, false, false
	}
	if err := CheckMarketPairValid(sell, buy); err != nil {
		writeJSONError(w, http.StatusOK, err)
		return nil, nil, false, false
	}
	return sell, buy, visible, true
}

func writeMarketOrderListJSONVisible(w http.ResponseWriter, orders []*corepb.MarketOrder, visible bool) {
	opts := responseTronJSON(w).withVisible(visible)
	var list []map[string]any
	for _, o := range orders {
		if o == nil {
			continue
		}
		list = append(list, opts.marshalMessage(o.ProtoReflect()))
	}
	if list == nil {
		list = []map[string]any{}
	}
	data, _ := json.Marshal(map[string]any{"orders": list})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}
