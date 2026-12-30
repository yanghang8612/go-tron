package ratelimit

import (
	"path"
	"strings"

	apipb "github.com/tronprotocol/go-tron/proto/api"
	"google.golang.org/grpc"
)

const (
	// JSONRPCComponentName mirrors java-tron's JsonRpcServlet component name
	// used under rate.limiter.http.
	JSONRPCComponentName = "JsonRpcServlet"

	// UnknownHTTPComponentName and UnknownRPCComponentName bucket all
	// unrecognized routes/methods into fixed limiters so arbitrary 404 or
	// unimplemented paths can never grow per-endpoint limiter maps unboundedly.
	UnknownHTTPComponentName = "_unknown"
	UnknownRPCComponentName  = "_unknown_rpc"
)

// httpSuffixToServlet maps TRON HTTP API path suffixes (case-normalized where
// go-tron also registers lowercase aliases) to java-tron's exact servlet class
// simple names from @HttpApi annotations.
var httpSuffixToServlet = map[string]string{
	"accountpermissionupdate":                    "AccountPermissionUpdateServlet",
	"broadcasthex":                               "BroadcastHexServlet",
	"broadcasttransaction":                       "BroadcastServlet",
	"cancelallunfreezev2":                        "CancelAllUnfreezeV2Servlet",
	"candelegateresource":                        "GetCanDelegatedMaxSizeServlet",
	"clearabi":                                   "ClearABIServlet",
	"createcommontransaction":                    "CreateCommonTransactionServlet",
	"createaccount":                              "CreateAccountServlet",
	"createassetissue":                           "CreateAssetIssueServlet",
	"createshieldedcontractparameters":           "CreateShieldedContractParametersServlet",
	"createshieldedcontractparameterswithoutask": "CreateShieldedContractParametersWithoutAskServlet",
	"createspendauthsig":                         "CreateSpendAuthSigServlet",
	"createtransaction":                          "TransferServlet",
	"createwitness":                              "CreateWitnessServlet",
	"delegateresource":                           "DelegateResourceServlet",
	"deploycontract":                             "DeployContractServlet",
	"estimateenergy":                             "EstimateEnergyServlet",
	"exchangecreate":                             "ExchangeCreateServlet",
	"exchangeinject":                             "ExchangeInjectServlet",
	"exchangetransaction":                        "ExchangeTransactionServlet",
	"exchangewithdraw":                           "ExchangeWithdrawServlet",
	"freezebalance":                              "FreezeBalanceServlet",
	"freezebalancev2":                            "FreezeBalanceV2Servlet",
	"getaccount":                                 "GetAccountServlet",
	"getaccountbalance":                          "GetAccountBalanceServlet",
	"getaccountbyid":                             "GetAccountByIdServlet",
	"getaccountnet":                              "GetAccountNetServlet",
	"getaccountresource":                         "GetAccountResourceServlet",
	"getakfromask":                               "GetAkFromAskServlet",
	"getapprovedlist":                            "GetTransactionApprovedListServlet",
	"getassetissuebyaccount":                     "GetAssetIssueByAccountServlet",
	"getassetissuebyid":                          "GetAssetIssueByIdServlet",
	"getassetissuebyname":                        "GetAssetIssueByNameServlet",
	"getassetissuelist":                          "GetAssetIssueListServlet",
	"getassetissuelistbyname":                    "GetAssetIssueListByNameServlet",
	"getavailableunfreezecount":                  "GetAvailableUnfreezeCountServlet",
	"getbandwidthprices":                         "GetBandwidthPricesServlet",
	"getblock":                                   "GetBlockServlet",
	"getblockbalance":                            "GetBlockBalanceServlet",
	"getblockbalancetrace":                       "GetBlockBalanceServlet",
	"getblockbyid":                               "GetBlockByIdServlet",
	"getblockbylatestnum":                        "GetBlockByLatestNumServlet",
	"getblockbylimitnext":                        "GetBlockByLimitNextServlet",
	"getblockbynum":                              "GetBlockByNumServlet",
	"getbrokerage":                               "GetBrokerageServlet",
	"getburntrx":                                 "GetBurnTrxServlet",
	"getcandelegatedmaxsize":                     "GetCanDelegatedMaxSizeServlet",
	"getcanwithdrawunfreezeamount":               "GetCanWithdrawUnfreezeAmountServlet",
	"getchainparameters":                         "GetChainParametersServlet",
	"getcontract":                                "GetContractServlet",
	"getcontractinfo":                            "GetContractInfoServlet",
	"getdelegatedresource":                       "GetDelegatedResourceServlet",
	"getdelegatedresourceaccountindex":           "GetDelegatedResourceAccountIndexServlet",
	"getdelegatedresourceaccountindexv2":         "GetDelegatedResourceAccountIndexV2Servlet",
	"getdelegatedresourcev2":                     "GetDelegatedResourceV2Servlet",
	"getdiversifier":                             "GetDiversifierServlet",
	"getenergyprices":                            "GetEnergyPricesServlet",
	"getexchangebyid":                            "GetExchangeByIdServlet",
	"getexpandedspendingkey":                     "GetExpandedSpendingKeyServlet",
	"getincomingviewingkey":                      "GetIncomingViewingKeyServlet",
	"getmarketorderbyaccount":                    "GetMarketOrderByAccountServlet",
	"getmarketordersfromaccount":                 "GetMarketOrderByAccountServlet",
	"getmarketorderbyid":                         "GetMarketOrderByIdServlet",
	"getmarketorderlistbypair":                   "GetMarketOrderListByPairServlet",
	"getmarketpairlist":                          "GetMarketPairListServlet",
	"getmarketpricebypair":                       "GetMarketPriceByPairServlet",
	"getmemofee":                                 "GetMemoFeePricesServlet",
	"getnewshieldedaddress":                      "GetNewShieldedAddressServlet",
	"getnextmaintenancetime":                     "GetNextMaintenanceTimeServlet",
	"getnkfromnsk":                               "GetNkFromNskServlet",
	"getnodeinfo":                                "GetNodeInfoServlet",
	"getnowblock":                                "GetNowBlockServlet",
	"getpaginatedassetissuelist":                 "GetPaginatedAssetIssueListServlet",
	"getpaginatedexchangelist":                   "GetPaginatedExchangeListServlet",
	"getpaginatednowwitnesslist":                 "GetPaginatedNowWitnessListServlet",
	"getpaginatedproposallist":                   "GetPaginatedProposalListServlet",
	"getpendingsize":                             "GetPendingSizeServlet",
	"getproposalbyid":                            "GetProposalByIdServlet",
	"getrcm":                                     "GetRcmServlet",
	"getreward":                                  "GetRewardServlet",
	"getsignweight":                              "GetTransactionSignWeightServlet",
	"getspendingkey":                             "GetSpendingKeyServlet",
	"gettransactionbyid":                         "GetTransactionByIdServlet",
	"gettransactioncountbyblocknum":              "GetTransactionCountByBlockNumServlet",
	"gettransactioncountinpool":                  "GetPendingSizeServlet",
	"gettransactionfrompending":                  "GetTransactionFromPendingServlet",
	"gettransactioninfobyblocknum":               "GetTransactionInfoByBlockNumServlet",
	"gettransactioninfobyid":                     "GetTransactionInfoByIdServlet",
	"gettransactionlistfrompending":              "GetTransactionListFromPendingServlet",
	"gettransactionreceiptbyid":                  "GetTransactionReceiptByIdServlet",
	"gettriggerinputforshieldedtrc20contract":    "GetTriggerInputForShieldedTRC20ContractServlet",
	"getzenpaymentaddress":                       "GetZenPaymentAddressServlet",
	"isshieldedtrc20contractnotespent":           "IsShieldedTRC20ContractNoteSpentServlet",
	"listexchanges":                              "ListExchangesServlet",
	"listnodes":                                  "ListNodesServlet",
	"listproposals":                              "ListProposalsServlet",
	"listwitnesses":                              "ListWitnessesServlet",
	"marketcancelorder":                          "MarketCancelOrderServlet",
	"marketsellasset":                            "MarketSellAssetServlet",
	"metrics":                                    "MetricsServlet",
	"participateassetissue":                      "ParticipateAssetIssueServlet",
	"proposalapprove":                            "ProposalApproveServlet",
	"proposalcreate":                             "ProposalCreateServlet",
	"proposaldelete":                             "ProposalDeleteServlet",
	"scanshieldedtrc20notesbyivk":                "ScanShieldedTRC20NotesByIvkServlet",
	"scanshieldedtrc20notesbyovk":                "ScanShieldedTRC20NotesByOvkServlet",
	"setaccountid":                               "SetAccountIdServlet",
	"totaltransaction":                           "TotalTransactionServlet",
	"transferasset":                              "TransferAssetServlet",
	"triggerconstantcontract":                    "TriggerConstantContractServlet",
	"triggersmartcontract":                       "TriggerSmartContractServlet",
	"undelegateresource":                         "UnDelegateResourceServlet",
	"unfreezeasset":                              "UnFreezeAssetServlet",
	"unfreezebalance":                            "UnFreezeBalanceServlet",
	"unfreezebalancev2":                          "UnFreezeBalanceV2Servlet",
	"updateaccount":                              "UpdateAccountServlet",
	"updateasset":                                "UpdateAssetServlet",
	"updatebrokerage":                            "UpdateBrokerageServlet",
	"updateenergylimit":                          "UpdateEnergyLimitServlet",
	"updatesetting":                              "UpdateSettingServlet",
	"updatewitness":                              "UpdateWitnessServlet",
	"validateaddress":                            "ValidateAddressServlet",
	"votewitnessaccount":                         "VoteWitnessAccountServlet",
	"withdrawbalance":                            "WithdrawBalanceServlet",
	"withdrawexpireunfreeze":                     "WithdrawExpireUnfreezeServlet",
}

var knownHTTPServlets = func() map[string]struct{} {
	m := make(map[string]struct{}, len(httpSuffixToServlet)*4+1)
	m[JSONRPCComponentName] = struct{}{}
	for _, base := range httpSuffixToServlet {
		m[base] = struct{}{}
		stem := strings.TrimSuffix(base, "Servlet")
		m[stem+"OnSolidityServlet"] = struct{}{}
		m[stem+"OnPBFTServlet"] = struct{}{}
		m[stem+"OnArchiveServlet"] = struct{}{}
	}
	return m
}()

// IsKnownHTTPComponent reports whether comp is a recognized java-tron servlet
// component name (including JsonRpcServlet and Solidity/PBFT/Archive variants).
func IsKnownHTTPComponent(comp string) bool {
	_, ok := knownHTTPServlets[comp]
	return ok
}

// resolveKnownTRONHTTPPath maps a cleaned TRON HTTP path (/wallet/*,
// /walletsolidity/*, /walletarchive/*, /walletpbft/*) to its canonical servlet name.
func resolveKnownTRONHTTPPath(cleanedPath string) (string, bool) {
	trimmed := strings.TrimPrefix(cleanedPath, "/")
	prefix, suffix, ok := strings.Cut(trimmed, "/")
	if !ok || suffix == "" || strings.Contains(suffix, "/") {
		return "", false
	}
	lowerPrefix := strings.ToLower(prefix)
	lowerSuffix := strings.ToLower(suffix)

	base, known := httpSuffixToServlet[lowerSuffix]
	if !known {
		return "", false
	}
	stem := strings.TrimSuffix(base, "Servlet")
	switch lowerPrefix {
	case "wallet":
		return base, true
	case "walletsolidity":
		return stem + "OnSolidityServlet", true
	case "walletarchive":
		return stem + "OnArchiveServlet", true
	case "walletpbft":
		return stem + "OnPBFTServlet", true
	default:
		return "", false
	}
}

// TRONHTTPComponentName resolves an incoming TRON HTTP (:8090) request path to
// its canonical servlet name. It matches exact ServeMux route casing (without
// path.Clean `..`/`//` folding or case-insensitive matching beyond explicit
// camelCase aliases) so unmatched 404/301 URLs
// cannot burn real servlet rate-limiter quotas.
func TRONHTTPComponentName(reqPath string) string {
	if !strings.HasPrefix(reqPath, "/") {
		return UnknownHTTPComponentName
	}
	trimmed := reqPath[1:]
	prefix, suffix, ok := strings.Cut(trimmed, "/")
	if !ok || suffix == "" || strings.Contains(suffix, "/") {
		return UnknownHTTPComponentName
	}
	lookupSuffix := suffix
	switch suffix {
	case "getReward", "getBrokerage", "createCommonTransaction", "updateBrokerage":
		lookupSuffix = strings.ToLower(suffix)
	default:
		if suffix != strings.ToLower(suffix) {
			return UnknownHTTPComponentName
		}
	}
	base, known := httpSuffixToServlet[lookupSuffix]
	if !known {
		return UnknownHTTPComponentName
	}
	stem := strings.TrimSuffix(base, "Servlet")
	switch prefix {
	case "wallet":
		return base
	case "walletsolidity":
		return stem + "OnSolidityServlet"
	case "walletarchive":
		return stem + "OnArchiveServlet"
	case "walletpbft":
		return stem + "OnPBFTServlet"
	default:
		return UnknownHTTPComponentName
	}
}

// HTTPComponentName converts an HTTP request path or configured component name
// to the canonical java-tron RateLimiterServlet component name:
//
//   - "/wallet/getaccount"          -> "GetAccountServlet"
//   - "/walletsolidity/getaccount"  -> "GetAccountOnSolidityServlet"
//   - "/walletarchive/getaccount"   -> "GetAccountOnArchiveServlet"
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
	cleaned := path.Clean(s)
	if cleaned == "/" || strings.EqualFold(cleaned, "/jsonrpc") {
		return JSONRPCComponentName
	}
	if comp, ok := resolveKnownTRONHTTPPath(cleaned); ok {
		return comp
	}
	return cleaned
}

// GRPCComponentName normalizes a gRPC full method name to java-tron's format
// ("protocol.Wallet/GetAccount", without a leading slash).
func GRPCComponentName(fullMethod string) string {
	return strings.TrimPrefix(strings.TrimSpace(fullMethod), "/")
}

var knownGRPCMethods = func() map[string]struct{} {
	descs := []*grpc.ServiceDesc{
		&apipb.Wallet_ServiceDesc,
		&apipb.WalletSolidity_ServiceDesc,
		&apipb.Database_ServiceDesc,
		&apipb.WalletExtension_ServiceDesc,
		&apipb.Monitor_ServiceDesc,
		&apipb.Network_ServiceDesc,
	}
	m := make(map[string]struct{}, 256)
	for _, desc := range descs {
		for _, method := range desc.Methods {
			m[desc.ServiceName+"/"+method.MethodName] = struct{}{}
		}
		for _, stream := range desc.Streams {
			m[desc.ServiceName+"/"+stream.StreamName] = struct{}{}
		}
	}
	return m
}()

// IsKnownGRPCMethod reports whether fullMethod is an exact recognized TRON gRPC
// method defined in the TRON protobuf service descriptors.
func IsKnownGRPCMethod(fullMethod string) bool {
	_, ok := knownGRPCMethods[GRPCComponentName(fullMethod)]
	return ok
}

// IsKnownGRPCService reports whether a normalized gRPC full method belongs to
// one of the TRON gRPC services exposed by go-tron.
func IsKnownGRPCService(fullMethod string) bool {
	svc, method, ok := strings.Cut(GRPCComponentName(fullMethod), "/")
	if !ok || method == "" || strings.Contains(method, "/") {
		return false
	}
	switch svc {
	case "protocol.Wallet", "protocol.WalletSolidity", "protocol.Database",
		"protocol.WalletExtension", "protocol.Network", "protocol.Monitor":
		return true
	default:
		return false
	}
}
