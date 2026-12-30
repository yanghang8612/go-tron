package tronapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// Optional historical-state archive interfaces implemented by backends that
// support /walletarchive/getcontractinfo and /walletarchive/getmemofee.
type contractInfoAtBackend interface {
	GetContractInfoAt(addr common.Address, blockNum uint64) (*contractpb.SmartContractDataWrapper, error)
}

type memoFeeAtBackend interface {
	GetMemoFeePricesAt(blockNum uint64) (string, error)
}

// Optional per-method context-aware archive interfaces. When implemented by
// the underlying backend, HTTP archive/solidity/pbft handlers pass r.Context()
// directly so client cancellation or timeout aborts deep historical reads
// immediately without breaking existing mock backends.
type getAccountAtContextBackend interface {
	GetAccountAtContext(ctx context.Context, addr common.Address, blockNum uint64) (*types.Account, error)
}
type getAccountResourceAtContextBackend interface {
	GetAccountResourceAtContext(ctx context.Context, addr common.Address, blockNum uint64) (*AccountResource, error)
}
type getAccountNetAtContextBackend interface {
	GetAccountNetAtContext(ctx context.Context, addr common.Address, blockNum uint64) (*apipb.AccountNetMessage, error)
}
type getRewardAtContextBackend interface {
	GetRewardAtContext(ctx context.Context, addr common.Address, blockNum uint64) (*RewardInfo, error)
}
type getDelegatedResourceAccountIndexV2AtContextBackend interface {
	GetDelegatedResourceAccountIndexV2AtContext(ctx context.Context, addr common.Address, blockNum uint64) (*DelegationIndexInfo, error)
}
type getChainParametersAtContextBackend interface {
	GetChainParametersAtContext(ctx context.Context, blockNum uint64) ([]ChainParameter, error)
}
type listWitnessesAtContextBackend interface {
	ListWitnessesAtContext(ctx context.Context, blockNum uint64) ([]*WitnessInfo, error)
}
type getPaginatedNowWitnessListAtContextBackend interface {
	GetPaginatedNowWitnessListAtContext(ctx context.Context, blockNum uint64, offset, limit int64) ([]*WitnessInfo, error)
}
type getAssetIssueListAtContextBackend interface {
	GetAssetIssueListAtContext(ctx context.Context, blockNum uint64) ([]*contractpb.AssetIssueContract, error)
}
type getAssetIssueListPaginatedAtContextBackend interface {
	GetAssetIssueListPaginatedAtContext(ctx context.Context, offset, limit int, blockNum uint64) ([]*contractpb.AssetIssueContract, error)
}
type getAssetIssueByNameAtContextBackend interface {
	GetAssetIssueByNameAtContext(ctx context.Context, name []byte, blockNum uint64) (*contractpb.AssetIssueContract, error)
}
type listProposalsAtContextBackend interface {
	ListProposalsAtContext(ctx context.Context, blockNum uint64) ([]*ProposalInfo, error)
}
type listProposalsPaginatedAtContextBackend interface {
	ListProposalsPaginatedAtContext(ctx context.Context, offset, limit int, blockNum uint64) ([]*ProposalInfo, error)
}
type listExchangesAtContextBackend interface {
	ListExchangesAtContext(ctx context.Context, blockNum uint64) ([]*corepb.Exchange, error)
}
type listExchangesPaginatedAtContextBackend interface {
	ListExchangesPaginatedAtContext(ctx context.Context, offset, limit int, blockNum uint64) ([]*corepb.Exchange, error)
}
type getAssetIssueListByNameContextBackend interface {
	GetAssetIssueListByNameContext(ctx context.Context, name []byte) ([]*contractpb.AssetIssueContract, error)
}
type getAssetIssueListByNameAtContextBackend interface {
	GetAssetIssueListByNameAtContext(ctx context.Context, name []byte, blockNum uint64) ([]*contractpb.AssetIssueContract, error)
}
type getContractInfoAtContextBackend interface {
	GetContractInfoAtContext(ctx context.Context, addr common.Address, blockNum uint64) (*contractpb.SmartContractDataWrapper, error)
}
type getMemoFeePricesAtContextBackend interface {
	GetMemoFeePricesAtContext(ctx context.Context, blockNum uint64) (string, error)
}

type archiveOptionalBackends struct {
	contractInfoAt contractInfoAtBackend
	memoFeeAt      memoFeeAtBackend

	getAccountAt                         getAccountAtContextBackend
	getAccountResourceAt                 getAccountResourceAtContextBackend
	getAccountNetAt                      getAccountNetAtContextBackend
	getRewardAt                          getRewardAtContextBackend
	getDelegatedResourceAccountIndexV2At getDelegatedResourceAccountIndexV2AtContextBackend
	getChainParametersAt                 getChainParametersAtContextBackend
	listWitnessesAt                      listWitnessesAtContextBackend
	getPaginatedNowWitnessListAt         getPaginatedNowWitnessListAtContextBackend
	getAssetIssueListAt                  getAssetIssueListAtContextBackend
	getAssetIssueListPaginatedAt         getAssetIssueListPaginatedAtContextBackend
	getAssetIssueByNameAt                getAssetIssueByNameAtContextBackend
	getAssetIssueListByName              getAssetIssueListByNameContextBackend
	getAssetIssueListByNameAt            getAssetIssueListByNameAtContextBackend
	listProposalsAt                      listProposalsAtContextBackend
	listProposalsPaginatedAt             listProposalsPaginatedAtContextBackend
	listExchangesAt                      listExchangesAtContextBackend
	listExchangesPaginatedAt             listExchangesPaginatedAtContextBackend
	getContractInfoAt                    getContractInfoAtContextBackend
	getMemoFeePricesAt                   getMemoFeePricesAtContextBackend
	pqCanDelegate                        pqCanDelegateHTTPBackend
	pqCanDelegateAt                      pqCanDelegateAtHTTPBackend
}

func newArchiveOptionalBackends(backend Backend) archiveOptionalBackends {
	var opt archiveOptionalBackends
	opt.contractInfoAt, _ = backend.(contractInfoAtBackend)
	opt.memoFeeAt, _ = backend.(memoFeeAtBackend)
	opt.getAccountAt, _ = backend.(getAccountAtContextBackend)
	opt.getAccountResourceAt, _ = backend.(getAccountResourceAtContextBackend)
	opt.getAccountNetAt, _ = backend.(getAccountNetAtContextBackend)
	opt.getRewardAt, _ = backend.(getRewardAtContextBackend)
	opt.getDelegatedResourceAccountIndexV2At, _ = backend.(getDelegatedResourceAccountIndexV2AtContextBackend)
	opt.getChainParametersAt, _ = backend.(getChainParametersAtContextBackend)
	opt.listWitnessesAt, _ = backend.(listWitnessesAtContextBackend)
	opt.getPaginatedNowWitnessListAt, _ = backend.(getPaginatedNowWitnessListAtContextBackend)
	opt.getAssetIssueListAt, _ = backend.(getAssetIssueListAtContextBackend)
	opt.getAssetIssueListPaginatedAt, _ = backend.(getAssetIssueListPaginatedAtContextBackend)
	opt.getAssetIssueByNameAt, _ = backend.(getAssetIssueByNameAtContextBackend)
	opt.getAssetIssueListByName, _ = backend.(getAssetIssueListByNameContextBackend)
	opt.getAssetIssueListByNameAt, _ = backend.(getAssetIssueListByNameAtContextBackend)
	opt.listProposalsAt, _ = backend.(listProposalsAtContextBackend)
	opt.listProposalsPaginatedAt, _ = backend.(listProposalsPaginatedAtContextBackend)
	opt.listExchangesAt, _ = backend.(listExchangesAtContextBackend)
	opt.listExchangesPaginatedAt, _ = backend.(listExchangesPaginatedAtContextBackend)
	opt.getContractInfoAt, _ = backend.(getContractInfoAtContextBackend)
	opt.getMemoFeePricesAt, _ = backend.(getMemoFeePricesAtContextBackend)
	opt.pqCanDelegate, _ = backend.(pqCanDelegateHTTPBackend)
	opt.pqCanDelegateAt, _ = backend.(pqCanDelegateAtHTTPBackend)
	return opt
}

func requestContext(r *http.Request) context.Context {
	if r != nil {
		return r.Context()
	}
	return context.Background()
}

// RegisterArchiveRoutes registers /walletarchive/ prefixed read-only endpoints
// for querying TRON native state (accounts, resources, staking/delegation,
// unfreeze slots, voting rewards, brokerage, witnesses, governance, TRC10
// assets, markets, and exchanges) at an arbitrary historical block height.
//
// Keeping arbitrary-height queries under the dedicated /walletarchive/ prefix
// preserves 100% request/response compatibility on /wallet/, /walletsolidity/,
// and /walletpbft/ with java-tron. Callers pass the target block via either
// query parameter (?block_number=<N>, ?blockNumber=<N>, or ?block=<N>) or
// header (X-Tron-Block-Number: <N>), supporting decimal, 0x-hex, or symbolic
// "latest" / "solidified" / "pbft".
func (api *API) RegisterArchiveRoutes(root *http.ServeMux) {
	mux := http.NewServeMux()
	bind := api.withArchiveBound

	mux.HandleFunc("/walletarchive/getaccount", bind(api.handleGetAccount))
	mux.HandleFunc("/walletarchive/getaccountbyid", bind(api.handleGetAccountById))
	mux.HandleFunc("/walletarchive/getaccountresource", bind(api.handleGetAccountResource))
	mux.HandleFunc("/walletarchive/getaccountnet", bind(api.handleGetAccountNet))
	mux.HandleFunc("/walletarchive/getcontract", bind(api.handleGetContract))
	mux.HandleFunc("/walletarchive/getcontractinfo", api.handleArchiveGetContractInfo)
	mux.HandleFunc("/walletarchive/getaccountbalance", func(w http.ResponseWriter, r *http.Request) {
		blockNum, cleanReq, ok := api.parseArchiveBlockNumber(w, r)
		if !ok {
			return
		}
		api.handleGetAccountBalance(w, cleanReq, func() (uint64, error) {
			return blockNum, nil
		}, "block exceeds requested archive height")
	})

	mux.HandleFunc("/walletarchive/getreward", bind(api.handleGetReward))
	mux.HandleFunc("/walletarchive/getReward", bind(api.handleGetReward))
	mux.HandleFunc("/walletarchive/getbrokerage", bind(api.handleGetBrokerage))
	mux.HandleFunc("/walletarchive/getBrokerage", bind(api.handleGetBrokerage))
	mux.HandleFunc("/walletarchive/listwitnesses", bind(api.handleListWitnesses))
	mux.HandleFunc("/walletarchive/getpaginatednowwitnesslist", bind(api.handleGetPaginatedNowWitnessList))
	mux.HandleFunc("/walletarchive/getnextmaintenancetime", bind(api.handleGetNextMaintenanceTime))

	mux.HandleFunc("/walletarchive/getchainparameters", bind(api.handleGetChainParameters))
	mux.HandleFunc("/walletarchive/getburntrx", bind(api.handleGetBurnTrx))
	mux.HandleFunc("/walletarchive/getbandwidthprices", bind(api.handleGetBandwidthPrices))
	mux.HandleFunc("/walletarchive/getenergyprices", bind(api.handleGetEnergyPrices))
	mux.HandleFunc("/walletarchive/getmemofee", api.handleArchiveGetMemoFee)
	mux.HandleFunc("/walletarchive/listproposals", bind(api.handleListProposals))
	mux.HandleFunc("/walletarchive/getproposalbyid", bind(api.handleGetProposalById))
	mux.HandleFunc("/walletarchive/getpaginatedproposallist", bind(api.handleGetPaginatedProposalList))

	mux.HandleFunc("/walletarchive/getassetissuebyid", bind(api.handleGetAssetIssueByID))
	mux.HandleFunc("/walletarchive/getassetissuebyname", bind(api.handleGetAssetIssueByName))
	mux.HandleFunc("/walletarchive/getassetissuelistbyname", bind(api.handleGetAssetIssueListByName))
	mux.HandleFunc("/walletarchive/getassetissuelist", bind(api.handleGetAssetIssueList))
	mux.HandleFunc("/walletarchive/getpaginatedassetissuelist", bind(api.handleGetPaginatedAssetIssueList))
	mux.HandleFunc("/walletarchive/getassetissuebyaccount", bind(api.handleGetAssetIssueByAccount))

	mux.HandleFunc("/walletarchive/getmarketorderbyid", bind(api.handleGetMarketOrderByID))
	mux.HandleFunc("/walletarchive/getmarketorderbyaccount", bind(api.handleGetMarketOrdersFromAccount))
	mux.HandleFunc("/walletarchive/getmarketordersfromaccount", bind(api.handleGetMarketOrdersFromAccount))
	mux.HandleFunc("/walletarchive/getmarketpricebypair", bind(api.handleGetMarketPriceByPair))
	mux.HandleFunc("/walletarchive/getmarketorderlistbypair", bind(api.handleGetMarketOrderListByPair))
	mux.HandleFunc("/walletarchive/getmarketpairlist", bind(api.handleGetMarketPairList))

	mux.HandleFunc("/walletarchive/listexchanges", bind(api.handleListExchanges))
	mux.HandleFunc("/walletarchive/getpaginatedexchangelist", bind(api.handleGetPaginatedExchangeList))
	mux.HandleFunc("/walletarchive/getexchangebyid", bind(api.handleGetExchangeByID))

	mux.HandleFunc("/walletarchive/getdelegatedresource", bind(api.handleGetDelegatedResource))
	mux.HandleFunc("/walletarchive/getdelegatedresourcev2", bind(api.handleGetDelegatedResourceV2))
	mux.HandleFunc("/walletarchive/getdelegatedresourceaccountindex", bind(api.handleGetDelegatedResourceAccountIndex))
	mux.HandleFunc("/walletarchive/getdelegatedresourceaccountindexv2", bind(api.handleGetDelegatedResourceAccountIndexV2))
	mux.HandleFunc("/walletarchive/getcandelegatedmaxsize", bind(api.handleGetCanDelegatedMaxSize))
	mux.HandleFunc("/walletarchive/candelegateresource", bind(api.handleCanDelegateResource))
	mux.HandleFunc("/walletarchive/getcanwithdrawunfreezeamount", bind(api.handleGetCanWithdrawUnfreezeAmount))
	mux.HandleFunc("/walletarchive/getavailableunfreezecount", bind(api.handleGetAvailableUnfreezeCount))

	mux.HandleFunc("/walletarchive/estimateenergy", bind(api.handleEstimateEnergy))
	mux.HandleFunc("/walletarchive/triggerconstantcontract", bind(api.handleTriggerConstantContract))

	root.Handle("/walletarchive/", withTronJSONOptions(mux))
}

func (api *API) withArchiveBound(handle func(http.ResponseWriter, *http.Request, blockBoundFunc)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		blockNum, cleanReq, ok := api.parseArchiveBlockNumber(w, r)
		if !ok {
			return
		}
		handle(w, cleanReq, func() (uint64, error) {
			return blockNum, nil
		})
	}
}

func (api *API) parseArchiveBlockNumber(w http.ResponseWriter, r *http.Request) (uint64, *http.Request, bool) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid query string: %v", err), http.StatusBadRequest)
		return 0, nil, false
	}
	var raw string
	for _, key := range []string{"block_number", "blockNumber", "block"} {
		for _, val := range q[key] {
			trimmed := strings.TrimSpace(val)
			if trimmed == "" {
				continue
			}
			if raw != "" && !strings.EqualFold(raw, trimmed) {
				http.Error(w, "conflicting block_number query parameters", http.StatusBadRequest)
				return 0, nil, false
			}
			raw = trimmed
		}
	}
	for _, hdrVal := range r.Header.Values("X-Tron-Block-Number") {
		for _, part := range strings.Split(hdrVal, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			if raw != "" && !strings.EqualFold(raw, trimmed) {
				http.Error(w, "conflicting block_number query parameter and X-Tron-Block-Number header", http.StatusBadRequest)
				return 0, nil, false
			}
			raw = trimmed
		}
	}
	if raw == "" {
		http.Error(w, "block_number required (pass ?block_number=<num> or X-Tron-Block-Number header)", http.StatusBadRequest)
		return 0, nil, false
	}

	var blockNum uint64
	switch strings.ToLower(raw) {
	case "latest":
		head := api.backend.CurrentBlock()
		if head == nil {
			http.Error(w, "head block unavailable", http.StatusServiceUnavailable)
			return 0, nil, false
		}
		blockNum = head.Number()
	case "solidified":
		blockNum, err = api.solidBoundNum()
		if err != nil {
			writeBackendError(w, err)
			return 0, nil, false
		}
	case "pbft":
		blockNum, err = api.pbftBoundNum()
		if err != nil {
			writeBackendError(w, err)
			return 0, nil, false
		}
	default:
		if strings.HasPrefix(raw, "0x") || strings.HasPrefix(raw, "0X") {
			blockNum, err = strconv.ParseUint(raw[2:], 16, 64)
		} else {
			blockNum, err = strconv.ParseUint(raw, 10, 64)
		}
		if err != nil {
			http.Error(w, fmt.Sprintf("invalid block_number %q", raw), http.StatusBadRequest)
			return 0, nil, false
		}
	}

	if head := api.backend.CurrentBlock(); head != nil && blockNum > head.Number() {
		http.Error(w, fmt.Sprintf("block_number %d exceeds current head %d", blockNum, head.Number()), http.StatusBadRequest)
		return 0, nil, false
	}

	// Strip archive-specific query parameters before invoking shared java-tron
	// handlers so strict query/form parsing sees only standard TRON parameters.
	cleanReq := r
	if q.Has("block_number") || q.Has("blockNumber") || q.Has("block") {
		q.Del("block_number")
		q.Del("blockNumber")
		q.Del("block")
		cloned := r.Clone(r.Context())
		u := *r.URL
		u.RawQuery = q.Encode()
		cloned.URL = &u
		cleanReq = cloned
	}
	w.Header().Set("X-Tron-Archive-Block-Number", strconv.FormatUint(blockNum, 10))
	return blockNum, cleanReq, true
}

func (api *API) handleArchiveGetContractInfo(w http.ResponseWriter, r *http.Request) {
	blockNum, cleanReq, ok := api.parseArchiveBlockNumber(w, r)
	if !ok {
		return
	}
	if api.archiveOpt.getContractInfoAt == nil && api.archiveOpt.contractInfoAt == nil {
		http.Error(w, "archive getcontractinfo not supported by backend", http.StatusNotImplemented)
		return
	}
	var (
		value   string
		visible bool
	)
	if cleanReq.Method == http.MethodGet {
		q := cleanReq.URL.Query()
		value = q.Get("value")
		visible = strings.EqualFold(q.Get("visible"), "true")
	} else {
		var body struct {
			Value   string `json:"value"`
			Visible bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, cleanReq, &body) {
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
	if api.archiveOpt.getContractInfoAt != nil {
		wrapper, err = api.archiveOpt.getContractInfoAt.GetContractInfoAtContext(requestContext(cleanReq), addr, blockNum)
	} else {
		wrapper, err = api.archiveOpt.contractInfoAt.GetContractInfoAt(addr, blockNum)
	}
	if err != nil {
		if contractLookupNotFound(err) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{}"))
			return
		}
		writeBackendError(w, err)
		return
	}
	if wrapper == nil {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
		return
	}
	data, err := responseTronJSON(w).withVisible(visible).marshal(wrapper)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func (api *API) handleArchiveGetMemoFee(w http.ResponseWriter, r *http.Request) {
	blockNum, cleanReq, ok := api.parseArchiveBlockNumber(w, r)
	if !ok {
		return
	}
	if api.archiveOpt.getMemoFeePricesAt == nil && api.archiveOpt.memoFeeAt == nil {
		http.Error(w, "archive getmemofee not supported by backend", http.StatusNotImplemented)
		return
	}
	var (
		got string
		err error
	)
	if api.archiveOpt.getMemoFeePricesAt != nil {
		got, err = api.archiveOpt.getMemoFeePricesAt.GetMemoFeePricesAtContext(requestContext(cleanReq), blockNum)
	} else {
		got, err = api.archiveOpt.memoFeeAt.GetMemoFeePricesAt(blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	prices := "0:0"
	if got != "" {
		prices = got
	}
	data, _ := json.Marshal(map[string]any{"prices": prices})
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
