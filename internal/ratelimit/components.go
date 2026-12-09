package ratelimit

import "strings"

const (
	// JSONRPCComponentName mirrors java-tron's JsonRpcServlet component name
	// used under rate.limiter.http.
	JSONRPCComponentName = "JsonRpcServlet"
)

// httpSuffixToServlet maps TRON HTTP API path suffixes (case-normalized where
// go-tron also registers lowercase aliases) to java-tron's exact servlet class
// simple names from @HttpApi annotations.
var httpSuffixToServlet = map[string]string{
	"accountpermissionupdate":                  "AccountPermissionUpdateServlet",
	"broadcasthex":                             "BroadcastHexServlet",
	"broadcasttransaction":                     "BroadcastServlet",
	"cancelallunfreezev2":                      "CancelAllUnfreezeV2Servlet",
	"candelegateresource":                      "GetCanDelegatedMaxSizeServlet",
	"clearabi":                                 "ClearABIServlet",
	"createcommontransaction":                  "CreateCommonTransactionServlet",
	"createaccount":                            "CreateAccountServlet",
	"createassetissue":                         "CreateAssetIssueServlet",
	"createshieldedcontractparameters":         "CreateShieldedContractParametersServlet",
	"createshieldedcontractparameterswithoutask": "CreateShieldedContractParametersWithoutAskServlet",
	"createspendauthsig":                       "CreateSpendAuthSigServlet",
	"createtransaction":                        "TransferServlet",
	"createwitness":                            "CreateWitnessServlet",
	"delegateresource":                         "DelegateResourceServlet",
	"deploycontract":                           "DeployContractServlet",
	"estimateenergy":                           "EstimateEnergyServlet",
	"exchangecreate":                           "ExchangeCreateServlet",
	"exchangeinject":                           "ExchangeInjectServlet",
	"exchangetransaction":                      "ExchangeTransactionServlet",
	"exchangewithdraw":                         "ExchangeWithdrawServlet",
	"freezebalance":                            "FreezeBalanceServlet",
	"freezebalancev2":                          "FreezeBalanceV2Servlet",
	"getaccount":                               "GetAccountServlet",
	"getaccountbalance":                        "GetAccountBalanceServlet",
	"getaccountbyid":                           "GetAccountByIdServlet",
	"getaccountnet":                            "GetAccountNetServlet",
	"getaccountresource":                       "GetAccountResourceServlet",
	"getakfromask":                             "GetAkFromAskServlet",
	"getapprovedlist":                          "GetTransactionApprovedListServlet",
	"getassetissuebyaccount":                   "GetAssetIssueByAccountServlet",
	"getassetissuebyid":                        "GetAssetIssueByIdServlet",
	"getassetissuebyname":                      "GetAssetIssueByNameServlet",
	"getassetissuelist":                        "GetAssetIssueListServlet",
	"getassetissuelistbyname":                  "GetAssetIssueListByNameServlet",
	"getavailableunfreezecount":                "GetAvailableUnfreezeCountServlet",
	"getbandwidthprices":                       "GetBandwidthPricesServlet",
	"getblock":                                 "GetBlockServlet",
	"getblockbalance":                          "GetBlockBalanceServlet",
	"getblockbalancetrace":                     "GetBlockBalanceServlet",
	"getblockbyid":                             "GetBlockByIdServlet",
	"getblockbylatestnum":                      "GetBlockByLatestNumServlet",
	"getblockbylimitnext":                      "GetBlockByLimitNextServlet",
	"getblockbynum":                            "GetBlockByNumServlet",
	"getbrokerage":                             "GetBrokerageServlet",
	"getburntrx":                               "GetBurnTrxServlet",
	"getcandelegatedmaxsize":                   "GetCanDelegatedMaxSizeServlet",
	"getcanwithdrawunfreezeamount":             "GetCanWithdrawUnfreezeAmountServlet",
	"getchainparameters":                       "GetChainParametersServlet",
	"getcontract":                              "GetContractServlet",
	"getcontractinfo":                          "GetContractInfoServlet",
	"getdelegatedresource":                     "GetDelegatedResourceServlet",
	"getdelegatedresourceaccountindex":         "GetDelegatedResourceAccountIndexServlet",
	"getdelegatedresourceaccountindexv2":       "GetDelegatedResourceAccountIndexV2Servlet",
	"getdelegatedresourcev2":                   "GetDelegatedResourceV2Servlet",
	"getdiversifier":                           "GetDiversifierServlet",
	"getenergyprices":                          "GetEnergyPricesServlet",
	"getexchangebyid":                          "GetExchangeByIdServlet",
	"getexpandedspendingkey":                   "GetExpandedSpendingKeyServlet",
	"getincomingviewingkey":                    "GetIncomingViewingKeyServlet",
	"getmarketorderbyaccount":                  "GetMarketOrderByAccountServlet",
	"getmarketordersfromaccount":               "GetMarketOrderByAccountServlet",
	"getmarketorderbyid":                       "GetMarketOrderByIdServlet",
	"getmarketorderlistbypair":                 "GetMarketOrderListByPairServlet",
	"getmarketpairlist":                        "GetMarketPairListServlet",
	"getmarketpricebypair":                     "GetMarketPriceByPairServlet",
	"getmemofee":                               "GetMemoFeePricesServlet",
	"getnewshieldedaddress":                    "GetNewShieldedAddressServlet",
	"getnextmaintenancetime":                   "GetNextMaintenanceTimeServlet",
	"getnkfromnsk":                             "GetNkFromNskServlet",
	"getnodeinfo":                              "GetNodeInfoServlet",
	"getnowblock":                              "GetNowBlockServlet",
	"getpaginatedassetissuelist":               "GetPaginatedAssetIssueListServlet",
	"getpaginatedexchangelist":                 "GetPaginatedExchangeListServlet",
	"getpaginatednowwitnesslist":               "GetPaginatedNowWitnessListServlet",
	"getpaginatedproposallist":                 "GetPaginatedProposalListServlet",
	"getpendingsize":                           "GetPendingSizeServlet",
	"getproposalbyid":                          "GetProposalByIdServlet",
	"getrcm":                                   "GetRcmServlet",
	"getreward":                                "GetRewardServlet",
	"getsignweight":                            "GetTransactionSignWeightServlet",
	"getspendingkey":                           "GetSpendingKeyServlet",
	"gettransactionbyid":                       "GetTransactionByIdServlet",
	"gettransactioncountbyblocknum":            "GetTransactionCountByBlockNumServlet",
	"gettransactioncountinpool":                "GetPendingSizeServlet",
	"gettransactionfrompending":                "GetTransactionFromPendingServlet",
	"gettransactioninfobyblocknum":             "GetTransactionInfoByBlockNumServlet",
	"gettransactioninfobyid":                   "GetTransactionInfoByIdServlet",
	"gettransactionlistfrompending":            "GetTransactionListFromPendingServlet",
	"gettransactionreceiptbyid":                "GetTransactionReceiptByIdServlet",
	"gettriggerinputforshieldedtrc20contract":  "GetTriggerInputForShieldedTRC20ContractServlet",
	"getzenpaymentaddress":                     "GetZenPaymentAddressServlet",
	"isshieldedtrc20contractnotespent":         "IsShieldedTRC20ContractNoteSpentServlet",
	"listexchanges":                            "ListExchangesServlet",
	"listnodes":                                "ListNodesServlet",
	"listproposals":                            "ListProposalsServlet",
	"listwitnesses":                            "ListWitnessesServlet",
	"marketcancelorder":                        "MarketCancelOrderServlet",
	"marketsellasset":                          "MarketSellAssetServlet",
	"participateassetissue":                    "ParticipateAssetIssueServlet",
	"proposalapprove":                          "ProposalApproveServlet",
	"proposalcreate":                           "ProposalCreateServlet",
	"proposaldelete":                           "ProposalDeleteServlet",
	"scanshieldedtrc20notesbyivk":              "ScanShieldedTRC20NotesByIvkServlet",
	"scanshieldedtrc20notesbyovk":              "ScanShieldedTRC20NotesByOvkServlet",
	"setaccountid":                             "SetAccountIdServlet",
	"totaltransaction":                         "TotalTransactionServlet",
	"transferasset":                            "TransferAssetServlet",
	"triggerconstantcontract":                  "TriggerConstantContractServlet",
	"triggersmartcontract":                     "TriggerSmartContractServlet",
	"undelegateresource":                       "UnDelegateResourceServlet",
	"unfreezeasset":                            "UnFreezeAssetServlet",
	"unfreezebalance":                          "UnFreezeBalanceServlet",
	"unfreezebalancev2":                        "UnFreezeBalanceV2Servlet",
	"updateaccount":                            "UpdateAccountServlet",
	"updateasset":                              "UpdateAssetServlet",
	"updatebrokerage":                          "UpdateBrokerageServlet",
	"updateenergylimit":                        "UpdateEnergyLimitServlet",
	"updatesetting":                            "UpdateSettingServlet",
	"updatewitness":                            "UpdateWitnessServlet",
	"validateaddress":                          "ValidateAddressServlet",
	"votewitnessaccount":                       "VoteWitnessAccountServlet",
	"withdrawbalance":                          "WithdrawBalanceServlet",
	"withdrawexpireunfreeze":                   "WithdrawExpireUnfreezeServlet",
}

// HTTPComponentName converts an HTTP request path or configured component name
// to the canonical java-tron RateLimiterServlet component name:
//
//   - "/wallet/getaccount"          -> "GetAccountServlet"
//   - "/walletsolidity/getaccount"  -> "GetAccountOnSolidityServlet"
//   - "/walletpbft/getaccount"      -> "GetAccountOnPBFTServlet"
//   - "/jsonrpc" or "/"             -> "JsonRpcServlet"
//   - "GetAccountServlet"           -> "GetAccountServlet" (unchanged)
func HTTPComponentName(pathOrComponent string) string {
	s := strings.TrimSpace(pathOrComponent)
	if s == "" || s == "/" || strings.EqualFold(s, "/jsonrpc") || strings.EqualFold(s, "jsonrpc") {
		return JSONRPCComponentName
	}
	if !strings.HasPrefix(s, "/") {
		return s
	}

	// Split "/<prefix>/<suffix>"
	trimmed := strings.TrimPrefix(s, "/")
	prefix, suffix, ok := strings.Cut(trimmed, "/")
	if !ok || suffix == "" {
		return s
	}
	lowerPrefix := strings.ToLower(prefix)
	lowerSuffix := strings.ToLower(strings.TrimSuffix(suffix, "/"))

	base, known := httpSuffixToServlet[lowerSuffix]
	if !known {
		return s
	}
	stem := strings.TrimSuffix(base, "Servlet")
	switch lowerPrefix {
	case "wallet":
		return base
	case "walletsolidity":
		return stem + "OnSolidityServlet"
	case "walletpbft":
		return stem + "OnPBFTServlet"
	default:
		return s
	}
}

// GRPCComponentName normalizes a gRPC full method name to java-tron's format
// ("protocol.Wallet/GetAccount", without a leading slash).
func GRPCComponentName(fullMethod string) string {
	return strings.TrimPrefix(strings.TrimSpace(fullMethod), "/")
}
