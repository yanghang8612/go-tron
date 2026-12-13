package tronapi

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
)

type API struct {
	backend          Backend
	strictSolidified strictSolidifiedBlockBackend
}

func resolveBound(w http.ResponseWriter, boundFn blockBoundFunc) (uint64, bool) {
	if boundFn == nil {
		return 0, true
	}
	blockNum, err := boundFn()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return 0, false
	}
	return blockNum, true
}

func NewAPI(backend Backend) *API {
	strictSolid, _ := backend.(strictSolidifiedBlockBackend)
	return &API{backend: backend, strictSolidified: strictSolid}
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
}

func hasRequestBody(r *http.Request) bool {
	return r != nil && r.Body != nil && r.Body != http.NoBody
}

func parseRequestVisible(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.URL != nil && strings.EqualFold(r.URL.Query().Get("visible"), "true") {
		return true
	}
	if hasRequestBody(r) {
		var body struct {
			Visible bool `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil && body.Visible {
			return true
		}
	}
	return false
}

func parseBlockNumRequest(w http.ResponseWriter, r *http.Request) (uint64, bool, bool) {
	numStr := ""
	visible := false
	if r != nil && r.URL != nil {
		numStr = r.URL.Query().Get("num")
		visible = strings.EqualFold(r.URL.Query().Get("visible"), "true")
	}
	if (numStr == "" || !visible) && hasRequestBody(r) {
		var body struct {
			Num     int64 `json:"num"`
			Visible bool  `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			if numStr == "" {
				numStr = strconv.FormatInt(body.Num, 10)
			}
			if body.Visible {
				visible = true
			}
		}
	}
	num, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil {
		http.Error(w, "invalid block number", http.StatusBadRequest)
		return 0, false, false
	}
	return num, visible, true
}

func parsePaginatedRequest(w http.ResponseWriter, r *http.Request) (offset int, limit int, visible bool, ok bool) {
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
	hasBodyLimit := false
	if hasRequestBody(r) {
		var body struct {
			Offset  *int `json:"offset"`
			Limit   *int `json:"limit"`
			Visible bool `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return 0, 0, false, false
		} else if err == nil {
			if !hasQueryOffset && body.Offset != nil {
				offset = *body.Offset
			}
			if !hasQueryLimit && body.Limit != nil {
				limit = *body.Limit
				hasBodyLimit = true
			}
			if body.Visible {
				visible = true
			}
		}
	}
	if offset < 0 {
		http.Error(w, "invalid offset", http.StatusBadRequest)
		return 0, 0, false, false
	}
	if limit < 0 {
		http.Error(w, "invalid limit", http.StatusBadRequest)
		return 0, 0, false, false
	}
	if !hasQueryLimit && !hasBodyLimit {
		limit = 20
	}
	const maxJavaPaginationLimit = 1000
	if limit > maxJavaPaginationLimit {
		limit = maxJavaPaginationLimit
	}
	return offset, limit, visible, true
}

func parseBlockRangeRequest(w http.ResponseWriter, r *http.Request) (startNum int64, endNum int64, visible bool, ok bool) {
	hasQueryStart := false
	hasQueryEnd := false
	if r != nil && r.URL != nil {
		q := r.URL.Query()
		if v := q.Get("startNum"); v != "" {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				http.Error(w, "invalid block range", http.StatusBadRequest)
				return 0, 0, false, false
			}
			startNum = parsed
			hasQueryStart = true
		}
		if v := q.Get("endNum"); v != "" {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				http.Error(w, "invalid block range", http.StatusBadRequest)
				return 0, 0, false, false
			}
			endNum = parsed
			hasQueryEnd = true
		}
		visible = strings.EqualFold(q.Get("visible"), "true")
	}
	if hasRequestBody(r) {
		var body struct {
			StartNum *int64 `json:"startNum"`
			EndNum   *int64 `json:"endNum"`
			Visible  bool   `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return 0, 0, false, false
		} else if err == nil {
			if !hasQueryStart && body.StartNum != nil {
				startNum = *body.StartNum
			}
			if !hasQueryEnd && body.EndNum != nil {
				endNum = *body.EndNum
			}
			if body.Visible {
				visible = true
			}
		}
	}
	if startNum < 0 || endNum < 0 || endNum <= startNum {
		http.Error(w, "invalid block range", http.StatusBadRequest)
		return 0, 0, false, false
	}
	return startNum, endNum, visible, true
}

func (api *API) getNowBlock(w http.ResponseWriter, r *http.Request) {
	visible := parseRequestVisible(r)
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
	num, visible, ok := parseBlockNumRequest(w, r)
	if !ok {
		return
	}
	block, err := api.backend.GetBlockByNumber(num)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		writeEmptyJSON(w)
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
	addrStr := r.URL.Query().Get("address")
	visible := r.URL.Query().Get("visible") == "true"
	if addrStr == "" {
		var body struct {
			Address string `json:"address"`
			Visible bool   `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			addrStr = body.Address
			if body.Visible {
				visible = true
			}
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
	var acc *types.Account
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		acc, err = api.backend.GetAccountAt(addr, blockNum)
	} else {
		acc, err = api.backend.GetAccount(addr)
	}
	if err != nil {
		if accountLookupNotFound(err) {
			writeEmptyJSON(w)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	pbTx, _, _, err := decodeHTTPTransactionBody(r)
	if err != nil {
		if isMaxBytesError(err) {
			writeReadBodyError(w, err)
			return
		}
		http.Error(w, "invalid transaction: "+err.Error(), http.StatusBadRequest)
		return
	}

	tx := types.NewTransactionFromPB(pbTx)
	txID := tx.Hash().Hex()

	// Validate business logic synchronously (mirrors java-tron Wallet#broadcastTransaction).
	// ValidateTransaction returns nil for unsupported contract types (no blocking).
	if err := api.backend.ValidateTransaction(tx); err != nil {
		data, _ := marshalValidateError(txID, err.Error())
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
		return
	}

	if err := api.backend.BroadcastTransaction(tx); err != nil {
		data, _ := MarshalBroadcastResult(false, txID, err.Error())
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
		return
	}

	data, _ := MarshalBroadcastResult(true, txID, "")
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// marshalValidateError builds a java-tron-compatible CONTRACT_VALIDATE_ERROR response.
func marshalValidateError(txID string, errMsg string) ([]byte, error) {
	result := map[string]any{
		"result":  false,
		"txid":    txID,
		"code":    "CONTRACT_VALIDATE_ERROR",
		"message": hex.EncodeToString([]byte(errMsg)),
	}
	return json.Marshal(result)
}

func (api *API) getNodeInfo(w http.ResponseWriter, r *http.Request) {
	info := api.backend.GetNodeInfo()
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
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte("{}"))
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
	visible := r.URL.Query().Get("visible") == "true"
	if addrStr == "" {
		var body struct {
			Value   string `json:"value"`
			Visible bool   `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			addrStr = body.Value
			if body.Visible {
				visible = true
			}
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	// Match java-tron TriggerConstantContractServlet.java:41-86:
	//   - Run Java JsonFormat first-pass scanner BEFORE decoding exact-case fields.
	//   - Ignore JSON fee_limit (FeeLimit stays 0).
	//   - Defer Permission_id & extra_data conversion until AFTER simulation so
	//     missing-contract / simulation failures take precedence over invalid
	//     Permission_id or extra_data, and return Java's HTTP 200 OTHER_ERROR
	//     envelope on JSON parse or post-simulation conversion failures.
	req, parseErr := decodeHTTPTriggerRequest(rawBody, false)
	if parseErr != nil {
		writeHTTPTriggerOtherError(w, detectVisibleFlagBestEffort(rawBody), parseErr)
		return
	}

	owner, rawOwner, ownerValid, err := parseHTTPTriggerAddress(req.ownerAddress, req.visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	var (
		contract         common.Address
		nonEmptyContract bool
	)
	if strings.TrimSpace(req.contractAddress) != "" {
		cAddr, rawContract, cValid, cErr := parseHTTPTriggerAddress(req.contractAddress, req.visible)
		if cErr != nil {
			httpFieldErr(w, "contract_address", cErr)
			return
		}
		if len(rawContract) > 0 {
			nonEmptyContract = true
			if cValid {
				contract = cAddr
			}
		}
	} else {
		if strings.TrimSpace(req.data) == "" {
			httpFieldErr(w, "contract_address", errors.New("At least one of contract_address and data must be set."))
			return
		}
		if strings.TrimSpace(req.functionSelector) != "" {
			httpFieldErr(w, "function_selector", errors.New("While trying to deploy, function_selector and data can not be both set."))
			return
		}
	}

	// Build calldata matching java-tron TriggerConstantContractServlet.java:54-61:
	// parse explicit hex data first, then apply function_selector + parameter if set.
	var data []byte
	if req.data != "" {
		data, err = parseBytes(req.data, false)
		if err != nil {
			httpFieldErr(w, "data", err)
			return
		}
	}
	if req.functionSelector != "" {
		// Hash the function selector to get the 4-byte selector
		selectorHash := common.Keccak256([]byte(req.functionSelector))
		data = selectorHash[:4]
		if req.parameter != "" {
			paramBytes, err := parseBytes(req.parameter, false)
			if err != nil {
				httpFieldErr(w, "parameter", err)
				return
			}
			data = append(data, paramBytes...)
		}
	}

	var (
		permID  int32
		permErr error
	)
	if req.hasPermissionID {
		permID, permErr = parsePermissionIDRaw(req.rawPermissionID)
	}
	callOpts := ContractCallOptions{
		CallValue:               req.callValue,
		TokenID:                 req.tokenID,
		CallTokenValue:          req.callTokenValue,
		InvalidOwnerAddress:     !ownerValid,
		NonEmptyContractAddress: nonEmptyContract,
		RawOwnerAddress:         rawOwner,
	}
	if permErr == nil {
		callOpts.PermissionID = permID
	}

	start := time.Now()
	var result *TriggerResult
	if boundFn == nil {
		result, err = api.backend.TriggerConstantContractWithOptionsContext(r.Context(), owner, contract, data, callOpts)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		result, err = api.backend.TriggerConstantContractWithOptionsAtContext(r.Context(), owner, contract, data, callOpts, blockNum)
	}

	var infraErr *ContractInfraError
	isRevert := !errors.As(err, &infraErr) && ((result != nil && result.Reverted) || errors.Is(err, vm.ErrExecutionReverted))
	if err == nil || isRevert {
		// Match java-tron TriggerConstantContractServlet.java:70-71: apply
		// Permission_id and extra_data strictly AFTER simulation succeeds/reverts.
		if req.hasPermissionID && permErr != nil {
			writeHTTPTriggerOtherError(w, req.visible, permErr)
			return
		}
		var extraDataBytes []byte
		if req.hasExtraData {
			var edErr error
			extraDataBytes, edErr = parseJavaExtraDataBytes(req.rawExtraData, req.visible)
			if edErr != nil {
				writeHTTPTriggerOtherError(w, req.visible, edErr)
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
			"result":            resultField,
			"execution_time_us": time.Since(start).Microseconds(),
		}
		if result != nil {
			resp["energy_used"] = result.EnergyUsed
			if result.EnergyPenalty != 0 {
				resp["energy_penalty"] = result.EnergyPenalty
			}
			resp["constant_result"] = []string{hex.EncodeToString(result.Result)}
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
			if len(result.Logs) > 0 {
				logs := make([]map[string]interface{}, len(result.Logs))
				opts := responseTronJSON(w).withVisible(req.visible)
				for i, l := range result.Logs {
					logs[i] = opts.marshalMessage(l.ProtoReflect())
				}
				resp["logs"] = logs
			}
			if len(result.InternalTransactions) > 0 {
				itxs := make([]map[string]interface{}, len(result.InternalTransactions))
				opts := responseTronJSON(w).withVisible(req.visible)
				for i, it := range result.InternalTransactions {
					itxs[i] = opts.marshalMessage(it.ProtoReflect())
				}
				resp["internal_transactions"] = itxs
			}
		}
		jsonData, _ := json.Marshal(resp)
		w.Header().Set("Content-Type", "application/json")
		w.Write(jsonData)
		return
	}

	resultField := map[string]interface{}{
		"result":  false,
		"code":    httpConstantCallErrorCode(err),
		"message": formatHTTPResultMessage(formatHTTPTriggerErrorMessage(err), req.visible),
	}
	resp := map[string]interface{}{
		"result":            resultField,
		"execution_time_us": time.Since(start).Microseconds(),
	}

	jsonData, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(jsonData)
}

func writeTransactionJSON(w http.ResponseWriter, tx *corepb.Transaction) {
	if tx == nil {
		http.Error(w, "nil transaction", http.StatusInternalServerError)
		return
	}
	result := responseTronJSON(w).marshalMessage(tx.ProtoReflect())
	addTxComputedFields(result, tx.ProtoReflect())
	data, _ := json.Marshal(result)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) createTransaction(w http.ResponseWriter, r *http.Request) {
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		OwnerAddress               string `json:"owner_address"`
		ABI                        string `json:"abi"`
		Bytecode                   string `json:"bytecode"`
		FeeLimit                   int64  `json:"fee_limit"`
		CallValue                  int64  `json:"call_value"`
		CallTokenValue             int64  `json:"call_token_value"`
		TokenID                    int64  `json:"token_id"`
		Name                       string `json:"name"`
		ConsumeUserResourcePercent int64  `json:"consume_user_resource_percent"`
		OriginEnergyLimit          int64  `json:"origin_energy_limit"`
		Visible                    bool   `json:"visible"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	// Bytecode is always hex regardless of visible — java-tron parity:
	// the contract bytecode field is the only place that's strictly hex.
	bytecode, err := parseBytes(body.Bytecode, false)
	if err != nil {
		httpFieldErr(w, "bytecode", err)
		return
	}
	tx, err := api.backend.BuildDeployContractTransactionWithOptions(owner, DeployContractOptions{
		ABIJSON:                    body.ABI,
		Bytecode:                   bytecode,
		FeeLimit:                   body.FeeLimit,
		CallValue:                  body.CallValue,
		Name:                       body.Name,
		ConsumeUserResourcePercent: body.ConsumeUserResourcePercent,
		OriginEnergyLimit:          body.OriginEnergyLimit,
		TokenID:                    body.TokenID,
		CallTokenValue:             body.CallTokenValue,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) triggerSmartContract(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	req, parseErr := decodeHTTPTriggerRequest(rawBody, true)
	if parseErr != nil {
		writeHTTPTriggerOtherError(w, detectVisibleFlagBestEffort(rawBody), parseErr)
		return
	}
	owner, rawOwner, ownerValid, err := parseHTTPTriggerAddress(req.ownerAddress, req.visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	contract, rawContract, contractValid, err := parseHTTPTriggerAddress(req.contractAddress, req.visible)
	if err != nil {
		httpFieldErr(w, "contract_address", err)
		return
	}
	if !contractValid {
		contract = common.Address{}
	}

	var data []byte
	if req.data != "" {
		data, err = parseBytes(req.data, false)
		if err != nil {
			httpFieldErr(w, "data", err)
			return
		}
	}
	if req.functionSelector != "" {
		selectorHash := common.Keccak256([]byte(req.functionSelector))
		data = selectorHash[:4]
		if req.parameter != "" {
			paramBytes, err := parseBytes(req.parameter, false)
			if err != nil {
				httpFieldErr(w, "parameter", err)
				return
			}
			data = append(data, paramBytes...)
		}
	}

	var (
		permID  int32
		permErr error
	)
	if req.hasPermissionID {
		permID, permErr = parsePermissionIDRaw(req.rawPermissionID)
	}
	callOpts := ContractCallOptions{
		CallValue:               req.callValue,
		TokenID:                 req.tokenID,
		CallTokenValue:          req.callTokenValue,
		FeeLimit:                req.feeLimit,
		InvalidOwnerAddress:     !ownerValid,
		NonEmptyContractAddress: len(rawContract) > 0,
		RawOwnerAddress:         rawOwner,
	}
	if permErr == nil {
		callOpts.PermissionID = permID
	}
	tx, triggerResult, err := api.backend.BuildTriggerContractTransactionWithOptionsContext(r.Context(), owner, contract, data, req.feeLimit, callOpts)

	var infraErr *ContractInfraError
	isRevert := !errors.As(err, &infraErr) && ((triggerResult != nil && triggerResult.Reverted) || errors.Is(err, vm.ErrExecutionReverted))
	if err == nil || isRevert {
		if req.hasPermissionID && permErr != nil {
			writeHTTPTriggerOtherError(w, req.visible, permErr)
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
			resp["energy_used"] = triggerResult.EnergyUsed
			if triggerResult.EnergyPenalty != 0 {
				resp["energy_penalty"] = triggerResult.EnergyPenalty
			}
			resp["constant_result"] = []string{hex.EncodeToString(triggerResult.Result)}
			if len(triggerResult.Logs) > 0 {
				logs := make([]map[string]interface{}, len(triggerResult.Logs))
				opts := responseTronJSON(w).withVisible(req.visible)
				for i, l := range triggerResult.Logs {
					logs[i] = opts.marshalMessage(l.ProtoReflect())
				}
				resp["logs"] = logs
			}
			if len(triggerResult.InternalTransactions) > 0 {
				itxs := make([]map[string]interface{}, len(triggerResult.InternalTransactions))
				opts := responseTronJSON(w).withVisible(req.visible)
				for i, it := range triggerResult.InternalTransactions {
					itxs[i] = opts.marshalMessage(it.ProtoReflect())
				}
				resp["internal_transactions"] = itxs
			}
		}
		jsonData, _ := json.Marshal(resp)
		w.Header().Set("Content-Type", "application/json")
		w.Write(jsonData)
		return
	}

	resultField := map[string]interface{}{
		"result":  false,
		"code":    httpConstantCallErrorCode(err),
		"message": formatHTTPResultMessage(formatHTTPTriggerErrorMessage(err), req.visible),
	}
	resp := map[string]interface{}{
		"result": resultField,
	}

	jsonData, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(jsonData)
}

func (api *API) estimateEnergy(w http.ResponseWriter, r *http.Request) {
	api.handleEstimateEnergy(w, r, nil)
}

func (api *API) handleEstimateEnergy(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeReadBodyError(w, err)
		return
	}
	// Match java-tron EstimateEnergyServlet.java:40-82: run Java JsonFormat
	// first-pass scanner (rejecting bare floats like "fee_limit":420.0, escaped
	// keys, non-identifier keys, empty unknown collections, depth > 20, trailing
	// tokens), ignore fee_limit & Permission_id values, and emit HTTP 200
	// OTHER_ERROR envelope on parse failures.
	req, parseErr := decodeHTTPTriggerRequest(rawBody, false)
	if parseErr != nil {
		writeHTTPTriggerOtherError(w, detectVisibleFlagBestEffort(rawBody), parseErr)
		return
	}
	owner, rawOwner, ownerValid, err := parseHTTPTriggerAddress(req.ownerAddress, req.visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	var (
		contract         common.Address
		nonEmptyContract bool
	)
	if strings.TrimSpace(req.contractAddress) != "" {
		cAddr, rawContract, cValid, cErr := parseHTTPTriggerAddress(req.contractAddress, req.visible)
		if cErr != nil {
			httpFieldErr(w, "contract_address", cErr)
			return
		}
		if len(rawContract) > 0 {
			nonEmptyContract = true
			if cValid {
				contract = cAddr
			}
		}
	} else {
		if strings.TrimSpace(req.data) == "" {
			httpFieldErr(w, "contract_address", errors.New("At least one of contract_address and data must be set."))
			return
		}
		if strings.TrimSpace(req.functionSelector) != "" {
			httpFieldErr(w, "function_selector", errors.New("While trying to deploy, function_selector and data can not be both set."))
			return
		}
	}

	var data []byte
	if req.data != "" {
		data, err = parseBytes(req.data, false)
		if err != nil {
			httpFieldErr(w, "data", err)
			return
		}
	}
	if req.functionSelector != "" {
		selectorHash := common.Keccak256([]byte(req.functionSelector))
		data = selectorHash[:4]
		if req.parameter != "" {
			paramBytes, err := parseBytes(req.parameter, false)
			if err != nil {
				httpFieldErr(w, "parameter", err)
				return
			}
			data = append(data, paramBytes...)
		}
	}

	callOpts := ContractCallOptions{
		CallValue:               req.callValue,
		TokenID:                 req.tokenID,
		CallTokenValue:          req.callTokenValue,
		InvalidOwnerAddress:     !ownerValid,
		NonEmptyContractAddress: nonEmptyContract,
		RawOwnerAddress:         rawOwner,
	}
	var energy int64
	if boundFn == nil {
		energy, err = api.backend.EstimateEnergyWithOptionsContext(r.Context(), owner, contract, data, callOpts)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		energy, err = api.backend.EstimateEnergyWithOptionsAtContext(r.Context(), owner, contract, data, callOpts, blockNum)
	}
	resp := map[string]interface{}{
		"result": map[string]interface{}{
			"result": err == nil,
		},
	}
	if err == nil {
		resp["energy_required"] = energy
	} else {
		resultMap := resp["result"].(map[string]interface{})
		resultMap["code"] = httpEstimateEnergyErrorCode(err)
		resultMap["message"] = formatHTTPResultMessage(FormatEstimateEnergyErrorMessage(err), req.visible)
	}

	jsonData, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(jsonData)
}

func formatHTTPResultMessage(msg string, visible bool) string {
	if visible {
		return msg
	}
	return hex.EncodeToString([]byte(msg))
}

// jsonInt64 mirrors java-tron TriggerSmartContractServlet.java:62-77:
//   - Bare JSON numbers pass through JsonFormat.handleMissingField -> consumeInt64(),
//     so bare decimals/exponents (420.0, 4.2e2) are rejected and only exact int64
//     integer tokens are accepted.
//   - Quoted JSON strings pass through Util.getJsonLongValue -> FastJSON
//     TypeUtils.castToBigDecimal + BigDecimal.longValueExact() with a 64 UTF-16
//     code-unit limit (accepting "", "null", commas "4,200", BMP Unicode digits
//     "４２０", exact decimals/exponents "420.0"/"4.2e2", and validating int32
//     exponent/scale bounds even on zero mantissas like "0e2147483648").
//   - Explicit JSON null yields 0.
type jsonInt64 int64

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

func (v *jsonInt64) UnmarshalJSON(b []byte) error {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*v = 0
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return errors.New("invalid integer field")
		}
		n, err := parseJavaFeeLimitString(s)
		if err != nil {
			return err
		}
		*v = jsonInt64(n)
		return nil
	}
	// Bare JSON numbers reach JsonFormat.handleMissingField -> consumeInt64(),
	// rejecting bare decimals (420.0) and exponents (4.2e2).
	if len(trimmed) > maxJavaJSONIntValueLen {
		return errors.New("invalid integer field")
	}
	n, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		return errors.New("invalid integer field")
	}
	*v = jsonInt64(n)
	return nil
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
	maxJavaJSONDepth  = 20      // java-tron Constant.MAX_NESTING_DEPTH
	maxJavaJSONTokens = 100_000 // java-tron Constant.MAX_JSON_TOKEN_COUNT
)

type javaJSONFirstPassScanner struct {
	src    []byte
	pos    int
	tokens int
}

func (s *javaJSONFirstPassScanner) addToken() error {
	s.tokens++
	if s.tokens > maxJavaJSONTokens {
		return errors.New("invalid request")
	}
	return nil
}

func (s *javaJSONFirstPassScanner) skipWS() {
	for s.pos < len(s.src) {
		switch s.src[s.pos] {
		case ' ', '\t', '\r', '\n':
			s.pos++
		default:
			return
		}
	}
}

func isHexByte(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// isJavaIdentifierChar mirrors java-tron JsonFormat.Tokenizer.consumeIdentifier()
// (JsonFormat.java:1585-1600): only ASCII letters, digits, '_', and '.' are allowed
// inside unescaped JSON field names (rejecting escapes, '-', spaces, etc.).
func isJavaIdentifierChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.'
}

func (s *javaJSONFirstPassScanner) parseIdentifierKey() (string, error) {
	if err := s.addToken(); err != nil {
		return "", err
	}
	if s.pos >= len(s.src) || s.src[s.pos] != '"' {
		return "", errors.New("invalid request")
	}
	s.pos++
	start := s.pos
	for s.pos < len(s.src) {
		c := s.src[s.pos]
		if c == '"' {
			if s.pos == start {
				return "", errors.New("invalid request")
			}
			key := string(s.src[start:s.pos])
			s.pos++
			return key, nil
		}
		if !isJavaIdentifierChar(c) {
			return "", errors.New("invalid request")
		}
		s.pos++
	}
	return "", errors.New("invalid request")
}

func (s *javaJSONFirstPassScanner) parseString() ([]byte, error) {
	if err := s.addToken(); err != nil {
		return nil, err
	}
	if s.pos >= len(s.src) || s.src[s.pos] != '"' {
		return nil, errors.New("invalid request")
	}
	start := s.pos
	s.pos++
	for s.pos < len(s.src) {
		c := s.src[s.pos]
		if c == '"' {
			s.pos++
			return s.src[start:s.pos], nil
		}
		if c < 0x20 {
			return nil, errors.New("invalid request")
		}
		if c == '\\' {
			s.pos++
			if s.pos >= len(s.src) {
				return nil, errors.New("invalid request")
			}
			esc := s.src[s.pos]
			switch esc {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				s.pos++
			case 'u':
				if s.pos+4 >= len(s.src) {
					return nil, errors.New("invalid request")
				}
				for j := 1; j <= 4; j++ {
					if !isHexByte(s.src[s.pos+j]) {
						return nil, errors.New("invalid request")
					}
				}
				s.pos += 5
			default:
				return nil, errors.New("invalid request")
			}
			continue
		}
		s.pos++
	}
	return nil, errors.New("invalid request")
}

func (s *javaJSONFirstPassScanner) parseBareInt64() ([]byte, error) {
	if err := s.addToken(); err != nil {
		return nil, err
	}
	start := s.pos
	if s.pos < len(s.src) && s.src[s.pos] == '-' {
		s.pos++
	}
	if s.pos >= len(s.src) {
		return nil, errors.New("invalid request")
	}
	if s.src[s.pos] == '0' {
		s.pos++
	} else if s.src[s.pos] >= '1' && s.src[s.pos] <= '9' {
		for s.pos < len(s.src) && s.src[s.pos] >= '0' && s.src[s.pos] <= '9' {
			s.pos++
		}
	} else {
		return nil, errors.New("invalid request")
	}
	if s.pos < len(s.src) && s.src[s.pos] == '.' {
		return nil, errors.New("invalid request")
	}
	if s.pos < len(s.src) && (s.src[s.pos] == 'e' || s.src[s.pos] == 'E') {
		return nil, errors.New("invalid request")
	}
	tok := s.src[start:s.pos]
	if _, err := strconv.ParseInt(string(tok), 10, 64); err != nil {
		return nil, errors.New("invalid request")
	}
	return tok, nil
}

func (s *javaJSONFirstPassScanner) parseValue(depth int, allowEmptyArray bool) ([]byte, error) {
	s.skipWS()
	if s.pos >= len(s.src) {
		return nil, errors.New("invalid request")
	}
	start := s.pos
	switch s.src[s.pos] {
	case '{':
		if err := s.addToken(); err != nil {
			return nil, err
		}
		// Match JsonFormat.Tokenizer.enterRecursion(): depth >= MAX_NESTING_DEPTH (20).
		if depth >= maxJavaJSONDepth {
			return nil, errors.New("Hit recursion limit.")
		}
		s.pos++
		s.skipWS()
		// Unknown nested JSON objects in JsonFormat.handleMissingField use do/while
		// and reject empty `{}` collections.
		if s.pos < len(s.src) && s.src[s.pos] == '}' {
			return nil, errors.New("invalid request")
		}
		for {
			s.skipWS()
			if _, err := s.parseIdentifierKey(); err != nil {
				return nil, err
			}
			s.skipWS()
			if s.pos >= len(s.src) || s.src[s.pos] != ':' {
				return nil, errors.New("invalid request")
			}
			if err := s.addToken(); err != nil {
				return nil, err
			}
			s.pos++
			if _, err := s.parseValue(depth+1, false); err != nil {
				return nil, err
			}
			s.skipWS()
			if s.pos >= len(s.src) {
				return nil, errors.New("invalid request")
			}
			if s.src[s.pos] == '}' {
				if err := s.addToken(); err != nil {
					return nil, err
				}
				s.pos++
				return s.src[start:s.pos], nil
			}
			if s.src[s.pos] != ',' {
				return nil, errors.New("invalid request")
			}
			if err := s.addToken(); err != nil {
				return nil, err
			}
			s.pos++
		}
	case '[':
		if err := s.addToken(); err != nil {
			return nil, err
		}
		if depth >= maxJavaJSONDepth {
			return nil, errors.New("Hit recursion limit.")
		}
		s.pos++
		s.skipWS()
		if s.pos < len(s.src) && s.src[s.pos] == ']' {
			if !allowEmptyArray {
				// Unknown JSON arrays in JsonFormat.handleMissingField use do/while
				// and reject empty `[]` collections.
				return nil, errors.New("invalid request")
			}
			if err := s.addToken(); err != nil {
				return nil, err
			}
			s.pos++
			return s.src[start:s.pos], nil
		}
		for {
			if _, err := s.parseValue(depth+1, false); err != nil {
				return nil, err
			}
			s.skipWS()
			if s.pos >= len(s.src) {
				return nil, errors.New("invalid request")
			}
			if s.src[s.pos] == ']' {
				if err := s.addToken(); err != nil {
					return nil, err
				}
				s.pos++
				return s.src[start:s.pos], nil
			}
			if s.src[s.pos] != ',' {
				return nil, errors.New("invalid request")
			}
			if err := s.addToken(); err != nil {
				return nil, err
			}
			s.pos++
		}
	case '"':
		return s.parseString()
	case 't':
		if err := s.addToken(); err != nil {
			return nil, err
		}
		if s.pos+4 <= len(s.src) && string(s.src[s.pos:s.pos+4]) == "true" {
			s.pos += 4
			return s.src[start:s.pos], nil
		}
		return nil, errors.New("invalid request")
	case 'f':
		if err := s.addToken(); err != nil {
			return nil, err
		}
		if s.pos+5 <= len(s.src) && string(s.src[s.pos:s.pos+5]) == "false" {
			s.pos += 5
			return s.src[start:s.pos], nil
		}
		return nil, errors.New("invalid request")
	case 'n':
		if err := s.addToken(); err != nil {
			return nil, err
		}
		if s.pos+4 <= len(s.src) && string(s.src[s.pos:s.pos+4]) == "null" {
			s.pos += 4
			return s.src[start:s.pos], nil
		}
		return nil, errors.New("invalid request")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return s.parseBareInt64()
	default:
		return nil, errors.New("invalid request")
	}
}

// scanJavaJSONFirstPass mirrors java-tron JsonFormat.merge / handleMissingField
// (JsonFormat.java:591-605, 661-701, 1411-1415, 1585-1600, Constant.java:67-68):
//   - Enforces max nesting depth 20 and max token count 100,000.
//   - Rejects trailing non-whitespace bytes after the root JSON object.
//   - Enforces Java consumeIdentifier() on every object key (rejecting escapes
//     such as "Permiss\u0069on_id" and non-identifier keys such as "meta-data").
//   - Rejects empty unknown `{}` / `[]` collections (except explicit known
//     repeated fields in allowEmptyArrayKeys).
//   - Recursively validates bare numeric tokens at any depth as exact int64.
//   - Enforces bare int64 (or null) on every occurrence of keys in strictInt64Keys.
//   - Returns the final exact-case raw JSON value for every top-level key.
func scanJavaJSONFirstPass(rawBody []byte, allowEmptyArrayKeys, strictInt64Keys map[string]bool) (map[string][]byte, error) {
	sc := javaJSONFirstPassScanner{src: rawBody}
	sc.skipWS()
	if sc.pos >= len(sc.src) || sc.src[sc.pos] != '{' {
		return nil, errors.New("invalid request")
	}
	if err := sc.addToken(); err != nil {
		return nil, err
	}
	sc.pos++
	sc.skipWS()
	fields := make(map[string][]byte)
	if sc.pos < len(sc.src) && sc.src[sc.pos] == '}' {
		if err := sc.addToken(); err != nil {
			return nil, err
		}
		sc.pos++
	} else {
		for {
			sc.skipWS()
			key, err := sc.parseIdentifierKey()
			if err != nil {
				return nil, err
			}
			sc.skipWS()
			if sc.pos >= len(sc.src) || sc.src[sc.pos] != ':' {
				return nil, errors.New("invalid request")
			}
			if err := sc.addToken(); err != nil {
				return nil, err
			}
			sc.pos++
			allowEmpty := allowEmptyArrayKeys != nil && allowEmptyArrayKeys[key]
			rawVal, err := sc.parseValue(0, allowEmpty)
			if err != nil {
				return nil, err
			}
			if strictInt64Keys != nil && strictInt64Keys[key] {
				tr := bytes.TrimSpace(rawVal)
				if !bytes.Equal(tr, []byte("null")) {
					if len(tr) == 0 || tr[0] == '"' || tr[0] == '{' || tr[0] == '[' || tr[0] == 't' || tr[0] == 'f' {
						return nil, errors.New("invalid integer field")
					}
					if _, err := strconv.ParseInt(string(tr), 10, 64); err != nil {
						return nil, errors.New("invalid integer field")
					}
				}
			}
			fields[key] = rawVal
			sc.skipWS()
			if sc.pos >= len(sc.src) {
				return nil, errors.New("invalid request")
			}
			if sc.src[sc.pos] == '}' {
				if err := sc.addToken(); err != nil {
					return nil, err
				}
				sc.pos++
				break
			}
			if sc.src[sc.pos] != ',' {
				return nil, errors.New("invalid request")
			}
			if err := sc.addToken(); err != nil {
				return nil, err
			}
			sc.pos++
		}
	}
	sc.skipWS()
	if sc.pos != len(sc.src) {
		return nil, errors.New("invalid request")
	}
	return fields, nil
}

func parsePermissionIDRaw(raw []byte) (int32, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, errors.New("invalid Permission_id")
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, errors.New("invalid Permission_id")
		}
		return parseJavaInt32(s)
	}
	v, err := strconv.ParseInt(string(trimmed), 10, 32)
	if err != nil {
		return 0, errors.New("invalid Permission_id")
	}
	return int32(v), nil
}

func extractExactPermissionID(rawBody []byte) (int32, error) {
	fields, err := scanJavaJSONFirstPass(rawBody, map[string]bool{"parameters": true}, nil)
	if err != nil {
		return 0, err
	}
	raw, ok := fields["Permission_id"]
	if !ok {
		return 0, nil
	}
	return parsePermissionIDRaw(raw)
}

func decodeJSONWithExactPermissionID(w http.ResponseWriter, r *http.Request, dst any) (int32, bool) {
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeReadBodyError(w, err)
		return 0, false
	}
	// Run Java first-pass scanner BEFORE Go json.Unmarshal so identifier,
	// depth, token, unknown-collection, and bare-number rules execute first.
	permID, err := extractExactPermissionID(rawBody)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return 0, false
	}
	if err := json.Unmarshal(rawBody, dst); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return 0, false
	}
	return permID, true
}

var triggerStrictInt64Keys = map[string]bool{
	"call_value":       true,
	"call_token_value": true,
	"token_id":         true,
}

type httpTriggerRequest struct {
	ownerAddress     string
	contractAddress  string
	functionSelector string
	parameter        string
	data             string
	callValue        int64
	callTokenValue   int64
	tokenID          int64
	feeLimit         int64
	visible          bool
	hasPermissionID  bool
	rawPermissionID  []byte
	hasExtraData     bool
	rawExtraData     []byte
}

func decodeExactJSONString(raw []byte) (string, error) {
	tr := bytes.TrimSpace(raw)
	if len(tr) == 0 || bytes.Equal(tr, []byte("null")) {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(tr, &s); err != nil {
		return "", errors.New("invalid string field")
	}
	return s, nil
}

func decodeExactJSONInt64(raw []byte) (int64, error) {
	tr := bytes.TrimSpace(raw)
	if len(tr) == 0 || bytes.Equal(tr, []byte("null")) {
		return 0, nil
	}
	n, err := strconv.ParseInt(string(tr), 10, 64)
	if err != nil {
		return 0, errors.New("invalid integer field")
	}
	return n, nil
}

func decodeExactJSONBool(raw []byte) (bool, error) {
	tr := bytes.TrimSpace(raw)
	if len(tr) == 0 || bytes.Equal(tr, []byte("null")) {
		return false, nil
	}
	if bytes.Equal(tr, []byte("true")) {
		return true, nil
	}
	if bytes.Equal(tr, []byte("false")) {
		return false, nil
	}
	return false, errors.New("invalid boolean field")
}

func parseJavaFeeLimitRaw(raw []byte) (int64, error) {
	var v jsonInt64
	if err := v.UnmarshalJSON(raw); err != nil {
		return 0, err
	}
	return int64(v), nil
}

func parseJavaExtraDataBytes(raw []byte, visible bool) ([]byte, error) {
	tr := bytes.TrimSpace(raw)
	if len(tr) == 0 || bytes.Equal(tr, []byte("null")) {
		return nil, nil
	}
	var s string
	if tr[0] == '"' {
		if err := json.Unmarshal(tr, &s); err != nil {
			return nil, errors.New("invalid extra_data")
		}
	} else {
		// FastJSON JSONObject.getString converts primitive values to string.
		s = string(tr)
	}
	if len(s) == 0 {
		return nil, nil
	}
	if visible {
		return []byte(s), nil
	}
	return parseBytes(s, false)
}

func decodeHTTPTriggerRequest(rawBody []byte, parseFeeLimit bool) (*httpTriggerRequest, error) {
	fields, err := scanJavaJSONFirstPass(rawBody, nil, triggerStrictInt64Keys)
	if err != nil {
		return nil, err
	}
	req := &httpTriggerRequest{}
	if raw, ok := fields["visible"]; ok {
		v, err := decodeExactJSONBool(raw)
		if err != nil {
			return nil, err
		}
		req.visible = v
	}
	if raw, ok := fields["owner_address"]; ok {
		s, err := decodeExactJSONString(raw)
		if err != nil {
			return nil, err
		}
		req.ownerAddress = s
	}
	if raw, ok := fields["contract_address"]; ok {
		s, err := decodeExactJSONString(raw)
		if err != nil {
			return nil, err
		}
		req.contractAddress = s
	}
	if raw, ok := fields["function_selector"]; ok {
		s, err := decodeExactJSONString(raw)
		if err != nil {
			return nil, err
		}
		req.functionSelector = s
	}
	if raw, ok := fields["parameter"]; ok {
		s, err := decodeExactJSONString(raw)
		if err != nil {
			return nil, err
		}
		req.parameter = s
	}
	if raw, ok := fields["data"]; ok {
		s, err := decodeExactJSONString(raw)
		if err != nil {
			return nil, err
		}
		req.data = s
	}
	if raw, ok := fields["call_value"]; ok {
		n, err := decodeExactJSONInt64(raw)
		if err != nil {
			return nil, err
		}
		req.callValue = n
	}
	if raw, ok := fields["call_token_value"]; ok {
		n, err := decodeExactJSONInt64(raw)
		if err != nil {
			return nil, err
		}
		req.callTokenValue = n
	}
	if raw, ok := fields["token_id"]; ok {
		n, err := decodeExactJSONInt64(raw)
		if err != nil {
			return nil, err
		}
		req.tokenID = n
	}
	if parseFeeLimit {
		if raw, ok := fields["fee_limit"]; ok {
			// Convert ONLY the final exact-case "fee_limit" token after pass-1
			// succeeds (so {"fee_limit":"bad","fee_limit":420} -> 420 while
			// {"fee_limit":420.0,"fee_limit":420} already failed pass-1).
			n, err := parseJavaFeeLimitRaw(raw)
			if err != nil {
				return nil, err
			}
			req.feeLimit = n
		}
	}
	if raw, ok := fields["Permission_id"]; ok {
		req.hasPermissionID = true
		req.rawPermissionID = raw
	}
	if raw, ok := fields["extra_data"]; ok {
		req.hasExtraData = true
		req.rawExtraData = raw
	}
	return req, nil
}

func detectVisibleFlagBestEffort(rawBody []byte) bool {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &m); err != nil {
		return false
	}
	raw, ok := m["visible"]
	return ok && bytes.Equal(bytes.TrimSpace(raw), []byte("true"))
}

func writeHTTPTriggerOtherError(w http.ResponseWriter, visible bool, err error) {
	msg := "invalid request"
	if err != nil && err.Error() != "" {
		msg = err.Error()
	}
	resp := map[string]interface{}{
		"result": map[string]interface{}{
			"result":  false,
			"code":    "OTHER_ERROR",
			"message": formatHTTPResultMessage(msg, visible),
		},
	}
	jsonData, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(jsonData)
}

// parseHTTPTriggerAddress preserves raw hex address bytes when visible=false so
// non-empty short/zero contract addresses (e.g. "00") never convert into
// contract deployment and oversized hex owners are neither truncated nor
// accepted as valid 21-byte 0x41 TRON addresses.
func parseHTTPTriggerAddress(s string, visible bool) (addr common.Address, raw []byte, valid bool, err error) {
	if s == "" {
		return common.Address{}, nil, false, errors.New("empty address")
	}
	if visible {
		a, err := crypto.Base58ToAddress(s)
		if err != nil {
			return common.Address{}, nil, false, err
		}
		return a, append([]byte(nil), a[:]...), true, nil
	}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(s, "0X"), "0x")
	if len(trimmed)%2 == 1 {
		trimmed = "0" + trimmed
	}
	raw, err = hex.DecodeString(trimmed)
	if err != nil {
		return common.Address{}, nil, false, fmt.Errorf("decode hex address: %w", err)
	}
	valid = len(raw) == common.AddressLength && raw[0] == 0x41
	return common.BytesToAddress(raw), raw, valid, nil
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
		errors.Is(err, vm.ErrPrecompileUnknown):
		return "class java.lang.RuntimeException"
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
	if errors.Is(err, vm.ErrAlreadyTimeOut) {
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
	if errors.Is(err, vm.ErrAlreadyTimeOut) || isVMInfrastructureSentinel(err) {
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
	hash, visible, ok := parseTransactionIDRequest(w, r)
	if !ok {
		return
	}
	api.writeTransactionByIDVisible(w, hash, visible)
}

func parseTransactionIDRequest(w http.ResponseWriter, r *http.Request) (common.Hash, bool, bool) {
	visible := r != nil && r.URL != nil && strings.EqualFold(r.URL.Query().Get("visible"), "true")
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if hasRequestBody(r) {
		_ = json.NewDecoder(r.Body).Decode(&body)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if tx == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeVisibleTransactionJSON(w, tx, visible)
}

func (api *API) getTransactionInfoByID(w http.ResponseWriter, r *http.Request) {
	hash, visible, ok := parseTransactionIDRequest(w, r)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if info == nil {
		writeEmptyJSON(w)
		return
	}
	writeTronJSONVisible(w, info, visible)
}

func transactionLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "transaction not found" || msg == "transaction info not found"
}

func accountLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "account not found" || (strings.HasPrefix(msg, "account not found at block "))
}

func contractLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return msg == "contract not found"
}

func (api *API) getTransactionInfoByBlockNum(w http.ResponseWriter, r *http.Request) {
	num, visible, ok := parseBlockNumRequest(w, r)
	if !ok {
		return
	}
	api.writeTransactionInfoByBlockNumVisible(w, num, visible)
}

func (api *API) writeTransactionInfoByBlockNum(w http.ResponseWriter, num uint64) {
	api.writeTransactionInfoByBlockNumVisible(w, num, false)
}

func (api *API) writeTransactionInfoByBlockNumVisible(w http.ResponseWriter, num uint64, visible bool) {
	infos, err := api.backend.GetTransactionInfoByBlockNum(num)
	if err != nil {
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	responseTronJSON(w).withVisible(visible).writeMessageArray(w, len(infos), func(i int) proto.Message {
		return infos[i]
	})
}

func (api *API) getBlockByID(w http.ResponseWriter, r *http.Request) {
	hash, _, visible, ok := parseBlockIDRequest(w, r)
	if !ok {
		return
	}
	api.writeBlockByHashVisible(w, hash, visible)
}

func parseBlockIDRequest(w http.ResponseWriter, r *http.Request) (common.Hash, []byte, bool, bool) {
	visible := r != nil && r.URL != nil && strings.EqualFold(r.URL.Query().Get("visible"), "true")
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	if hasRequestBody(r) {
		_ = json.NewDecoder(r.Body).Decode(&body)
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
		writeEmptyJSON(w)
		return
	}
	if block == nil {
		writeEmptyJSON(w)
		return
	}
	writeBlockJSONVisible(w, block.Proto(), visible)
}

func (api *API) getBlockByLimitNext(w http.ResponseWriter, r *http.Request) {
	startNum, endNum, visible, ok := parseBlockRangeRequest(w, r)
	if !ok {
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
		writeBlockListJSONVisible(w, nil, visible)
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
	req, err := parseAccountBalanceRequest(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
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
	writeTronJSON(w, resp)
}

func (api *API) getBlockBalanceTrace(w http.ResponseWriter, r *http.Request) {
	api.handleGetBlockBalanceTrace(w, r, nil, "")
}

func (api *API) handleGetBlockBalanceTrace(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc, notReadyMessage string) {
	id, err := parseBlockBalanceIdentifierRequest(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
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
	writeTronJSON(w, trace)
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
	Number int64  `json:"number"`
	Hash   string `json:"hash"`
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

func parseAccountBalanceRequest(r *http.Request) (*contractpb.AccountBalanceRequest, error) {
	visible := r.URL.Query().Get("visible") == "true"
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return nil, err
	}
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

func parseBlockBalanceIdentifierRequest(r *http.Request) (*contractpb.BlockBalanceTrace_BlockIdentifier, error) {
	if r.URL.Query().Get("number") != "" || r.URL.Query().Get("hash") != "" {
		return parseBlockBalanceIdentifierValues(r.URL.Query().Get("number"), r.URL.Query().Get("hash"))
	}
	var body balanceTraceBlockIDJSON
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return nil, err
	}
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
	visible := r.URL.Query().Get("visible") == "true"
	if addrStr == "" {
		var body struct {
			Address string `json:"address"`
			Visible bool   `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			addrStr = body.Address
			if body.Visible {
				visible = true
			}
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
		res, err = api.backend.GetAccountResourceAt(addr, blockNum)
	} else {
		res, err = api.backend.GetAccountResource(addr)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		params, err = api.backend.GetChainParametersAt(blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		witnesses, err = api.backend.ListWitnessesAt(blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp := map[string]interface{}{
		"witnesses": witnesses,
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(resp)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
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
	} else if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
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
		witnesses, err = api.backend.GetPaginatedNowWitnessListAt(blockNum, body.Offset, body.Limit)
	}
	if errors.Is(err, ErrWitnessMaintenance) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"Error": "class org.tron.core.exception.MaintenanceUnavailableException : " + err.Error()})
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	data, _ := json.Marshal(map[string]string{"prices": prices})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) proposalCreate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		Parameters   []struct {
			Key   int64 `json:"key"`
			Value int64 `json:"value"`
		} `json:"parameters"`
		Visible bool `json:"visible"`
	}
	permID, ok := decodeJSONWithExactPermissionID(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	params := make(map[int64]int64, len(body.Parameters))
	orderedParams := make([]orderedInt64MapEntry, 0, len(body.Parameters))
	for _, p := range body.Parameters {
		params[p.Key] = p.Value
		orderedParams = append(orderedParams, orderedInt64MapEntry{key: p.Key, value: p.Value})
	}
	tx, err := api.backend.BuildProposalCreateTransaction(owner, params)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	// Preserve caller's exact parameter entry order in the protobuf wire bytes
	// (matching Java LinkedHashMap) so txID and structured round-trips stay stable.
	if tx.GetRawData() != nil && len(tx.RawData.Contract) > 0 {
		if len(orderedParams) > 0 && tx.RawData.Contract[0].Parameter != nil {
			tx.RawData.Contract[0].Parameter.Value = encodeOrderedProposalCreateContract(owner, orderedParams)
		}
		if permID > 0 {
			tx.RawData.Contract[0].PermissionId = permID
		}
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	tx, err := api.backend.BuildProposalApproveTransaction(owner, body.ProposalID, body.IsAddApproval)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	tx, err := api.backend.BuildProposalDeleteTransaction(owner, body.ProposalID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	visible := parseRequestVisible(r)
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
		proposals, err = api.backend.ListProposalsAt(blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	data, _ := responseTronJSON(w).marshalInt64Fields(map[string]any{"proposals": formatProposalInfoListForVisibility(proposals, visible)})
	w.Write(append(data, '\n'))
}

func (api *API) getDelegatedResourceV2(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResourceV2(w, r, nil)
}

func (api *API) getDelegatedResource(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResource(w, r, nil)
}

func (api *API) handleGetDelegatedResource(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	from, to, ok := parseDelegatedResourceRequest(w, r)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if list == nil {
		list = []*DelegatedResourceInfo{}
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(map[string]interface{}{"delegatedResource": list})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) handleGetDelegatedResourceV2(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	from, to, ok := parseDelegatedResourceRequest(w, r)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if list == nil {
		list = []*DelegatedResourceInfo{}
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(map[string]interface{}{"delegatedResource": list})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func parseDelegatedResourceRequest(w http.ResponseWriter, r *http.Request) (common.Address, common.Address, bool) {
	var body struct {
		FromAddress string `json:"fromAddress"`
		ToAddress   string `json:"toAddress"`
		Visible     bool   `json:"visible"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.FromAddress == "" || body.ToAddress == "" {
		http.Error(w, "fromAddress and toAddress required", http.StatusBadRequest)
		return common.Address{}, common.Address{}, false
	}
	from, err := parseAddress(body.FromAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "fromAddress", err)
		return common.Address{}, common.Address{}, false
	}
	to, err := parseAddress(body.ToAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "toAddress", err)
		return common.Address{}, common.Address{}, false
	}
	return from, to, true
}

func (api *API) getDelegatedResourceAccountIndexV2(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResourceAccountIndexV2(w, r, nil)
}

func (api *API) getDelegatedResourceAccountIndex(w http.ResponseWriter, r *http.Request) {
	api.handleGetDelegatedResourceAccountIndex(w, r, nil)
}

func (api *API) handleGetDelegatedResourceAccountIndex(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addr, ok := parseDelegatedResourceAccountIndexRequest(w, r)
	if !ok {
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if info == nil {
		info = &corepb.DelegatedResourceAccountIndex{Account: addr.Bytes()}
	}
	writeTronJSON(w, info)
}

func (api *API) handleGetDelegatedResourceAccountIndexV2(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addr, ok := parseDelegatedResourceAccountIndexRequest(w, r)
	if !ok {
		return
	}
	var info *DelegationIndexInfo
	var err error
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.GetDelegatedResourceAccountIndexV2At(addr, blockNum)
	} else {
		info, err = api.backend.GetDelegatedResourceAccountIndexV2(addr)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	data, _ := json.Marshal(info)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func parseDelegatedResourceAccountIndexRequest(w http.ResponseWriter, r *http.Request) (common.Address, bool) {
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return common.Address{}, false
	}
	addr, err := parseAddress(body.Value, body.Visible)
	if err != nil {
		httpFieldErr(w, "value", err)
		return common.Address{}, false
	}
	return addr, true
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.OwnerAddress == "" {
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	var body struct {
		OwnerAddress string `json:"owner_address"`
		Timestamp    int64  `json:"timestamp"`
		Visible      bool   `json:"visible"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.OwnerAddress == "" {
		http.Error(w, "owner_address required", http.StatusBadRequest)
		return
	}
	addr, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	var info *CanWithdrawUnfreezeInfo
	if boundFn == nil {
		info, err = api.backend.GetCanWithdrawUnfreezeAmount(addr, body.Timestamp)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.GetCanWithdrawUnfreezeAmountAt(addr, body.Timestamp, blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	data, _ := json.Marshal(info)
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getAvailableUnfreezeCount(w http.ResponseWriter, r *http.Request) {
	api.handleGetAvailableUnfreezeCount(w, r, nil)
}

func (api *API) handleGetAvailableUnfreezeCount(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	addrStr := r.URL.Query().Get("owner_address")
	visible := r.URL.Query().Get("visible") == "true"
	if addrStr == "" {
		var body struct {
			OwnerAddress string `json:"owner_address"`
			Visible      bool   `json:"visible"`
		}
		json.NewDecoder(r.Body).Decode(&body)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	visible := r.URL.Query().Get("visible") == "true"
	if r.Method == http.MethodGet {
		if strings.TrimSpace(addrStr) == "" {
			writeInt64JSON(w, "reward", 0)
			return
		}
		// java-tron's Util.getAddress detects hex and Base58Check on GET
		// independently of the visible flag.
		switch {
		case strings.HasPrefix(addrStr, "41"):
			visible = false
		case strings.HasPrefix(addrStr, "T"):
			visible = true
		}
	} else if addrStr == "" {
		var body struct {
			Address string `json:"address"`
			Visible bool   `json:"visible"`
		}
		json.NewDecoder(r.Body).Decode(&body)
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
	var info *RewardInfo
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		info, err = api.backend.GetRewardAt(addr, blockNum)
	} else {
		info, err = api.backend.GetReward(addr)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	visible := r.URL.Query().Get("visible") == "true"
	if addrStr == "" {
		var body struct {
			Address string `json:"address"`
			Visible bool   `json:"visible"`
		}
		json.NewDecoder(r.Body).Decode(&body)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	data, _ := json.Marshal(map[string]int64{"brokerage": rate})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) getTransactionFromPending(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Value string `json:"value"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return
	}
	tx, err := api.backend.GetTransactionFromPending(body.Value)
	if err != nil {
		data, _ := json.Marshal(map[string]string{"Error": err.Error()})
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
		return
	}
	writeTransactionJSON(w, tx)
}

func (api *API) getTransactionListFromPending(w http.ResponseWriter, r *http.Request) {
	txs, err := api.backend.GetTransactionListFromPending()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	var result []map[string]interface{}
	for _, tx := range txs {
		m := responseTronJSON(w).marshalMessage(tx.ProtoReflect())
		addTxComputedFields(m, tx.ProtoReflect())
		result = append(result, m)
	}
	if result == nil {
		result = []map[string]interface{}{}
	}
	data, _ := json.Marshal(map[string]interface{}{"transaction": result})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func (api *API) listNodes(w http.ResponseWriter, r *http.Request) {
	peers, err := api.backend.ListNodes()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		nodes[i] = node{Address: nodeAddress{Host: p.Host, Port: p.Port}}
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
		Value interface{} `json:"value"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	var id int64
	switch v := body.Value.(type) {
	case float64:
		id = int64(v)
	case string:
		id, _ = strconv.ParseInt(v, 10, 64)
	}
	if id == 0 {
		// fallback: query param
		s := r.URL.Query().Get("value")
		if s == "" {
			http.Error(w, "value required", http.StatusBadRequest)
			return
		}
		var err error
		id, err = strconv.ParseInt(s, 10, 64)
		if err != nil {
			http.Error(w, "invalid token ID", http.StatusBadRequest)
			return
		}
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if asset == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSON(w, asset)
}

func (api *API) getAssetIssueByName(w http.ResponseWriter, r *http.Request) {
	api.handleGetAssetIssueByName(w, r, nil)
}

func (api *API) handleGetAssetIssueByName(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return
	}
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
		asset, err = api.backend.GetAssetIssueByNameAt(nameBytes, blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if asset == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSON(w, asset)
}

func (api *API) getAssetIssueList(w http.ResponseWriter, r *http.Request) {
	api.handleGetAssetIssueList(w, r, nil)
}

func (api *API) handleGetAssetIssueList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	visible := parseRequestVisible(r)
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
		assets, err = api.backend.GetAssetIssueListAt(blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
	offset, limit, visible, ok := parsePaginatedRequest(w, r)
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
		assets, err = api.backend.GetAssetIssueListPaginatedAt(offset, limit, blockNum)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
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
		_ = json.NewDecoder(r.Body).Decode(&body)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if asset == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSON(w, asset)
}

func (api *API) getMarketOrderByID(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketOrderByID(w, r, nil)
}

func (api *API) handleGetMarketOrderByID(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	var body struct {
		Value   string `json:"value"`
		Visible bool   `json:"visible"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	if body.Value == "" {
		body.Value = r.URL.Query().Get("value")
	}
	if body.Value == "" {
		http.Error(w, "value required", http.StatusBadRequest)
		return
	}
	orderID, err := parseBytes(body.Value, body.Visible)
	if err != nil {
		httpFieldErr(w, "value", err)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if order == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSON(w, order)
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
		json.NewDecoder(r.Body).Decode(&body)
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
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeMarketOrderListJSONVisible(w, orders, body.Visible)
}

func (api *API) getMarketPriceByPair(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketPriceByPair(w, r, nil)
}

func (api *API) handleGetMarketPriceByPair(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	sell, buy, ok := parseMarketPairRequest(w, r)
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if pl == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSON(w, pl)
}

func (api *API) getMarketOrderListByPair(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketOrderListByPair(w, r, nil)
}

func (api *API) handleGetMarketOrderListByPair(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	sell, buy, ok := parseMarketPairRequest(w, r)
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
		if isPrunedHistoryError(err) {
			writeJSONError(w, http.StatusGone, err)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeMarketOrderListJSON(w, orders)
}

func (api *API) getMarketPairList(w http.ResponseWriter, r *http.Request) {
	api.handleGetMarketPairList(w, r, nil)
}

func (api *API) handleGetMarketPairList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if pairs == nil {
		pairs = &corepb.MarketOrderPairList{}
	}
	writeTronJSON(w, pairs)
}

func parseMarketPairRequest(w http.ResponseWriter, r *http.Request) ([]byte, []byte, bool) {
	var body struct {
		SellTokenId string `json:"sell_token_id"`
		BuyTokenId  string `json:"buy_token_id"`
		Visible     bool   `json:"visible"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	if body.SellTokenId == "" || body.BuyTokenId == "" {
		http.Error(w, "sell_token_id and buy_token_id required", http.StatusBadRequest)
		return nil, nil, false
	}
	sell, err := parseBytes(body.SellTokenId, body.Visible)
	if err != nil {
		httpFieldErr(w, "sell_token_id", err)
		return nil, nil, false
	}
	buy, err := parseBytes(body.BuyTokenId, body.Visible)
	if err != nil {
		httpFieldErr(w, "buy_token_id", err)
		return nil, nil, false
	}
	return sell, buy, true
}

func writeMarketOrderListJSON(w http.ResponseWriter, orders []*corepb.MarketOrder) {
	writeMarketOrderListJSONVisible(w, orders, false)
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
