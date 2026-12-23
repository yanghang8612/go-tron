package tronapi

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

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
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return 0, nil, false
		}
	case "pbft":
		blockNum, err = api.pbftBoundNum()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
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
