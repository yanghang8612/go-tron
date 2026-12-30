package tronapi

import (
	"errors"
	"net/http"
	"strconv"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

func (api *API) listExchanges(w http.ResponseWriter, r *http.Request) {
	api.handleListExchanges(w, r, nil)
}

func (api *API) getPaginatedExchangeList(w http.ResponseWriter, r *http.Request) {
	api.handleGetPaginatedExchangeList(w, r, nil)
}

func (api *API) getExchangeByID(w http.ResponseWriter, r *http.Request) {
	api.handleGetExchangeByID(w, r, nil)
}

func (api *API) handleListExchanges(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	visible, validBody := api.parseRequestVisible(w, r)
	if !validBody {
		return
	}
	var (
		exchanges []*corepb.Exchange
		err       error
	)
	if boundFn == nil {
		exchanges, err = api.backend.ListExchanges()
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.listExchangesAt != nil {
			exchanges, err = api.archiveOpt.listExchangesAt.ListExchangesAtContext(requestContext(r), blockNum)
		} else {
			exchanges, err = api.backend.ListExchangesAt(blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	exchanges = SortedExchanges(exchanges)
	responseTronJSON(w).withVisible(visible).writeWrappedMessageArray(w, "exchanges", len(exchanges), func(i int) proto.Message {
		return exchanges[i]
	})
}

func (api *API) handleGetExchangeByID(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	idStr := ""
	if r != nil && r.URL != nil {
		idStr = r.URL.Query().Get("id")
		if idStr == "" {
			idStr = r.URL.Query().Get("value")
		}
	}
	visible := isVisibleQuery(r)
	if hasRequestBody(r) {
		var body struct {
			Visible bool   `json:"visible"`
			ID      int64  `json:"id"`
			Value   string `json:"value"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		visible = visible || body.Visible
		if idStr == "" && body.ID != 0 {
			idStr = strconv.FormatInt(body.ID, 10)
		} else if idStr == "" {
			idStr = body.Value
		}
	}
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid exchange id", http.StatusBadRequest)
		return
	}
	var exchange *corepb.Exchange
	if boundFn == nil {
		exchange, err = api.backend.GetExchangeByID(id)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		exchange, err = api.backend.GetExchangeByIDAt(id, blockNum)
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if exchange == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	writeTronJSONVisible(w, exchange, visible)
}

func (api *API) handleGetPaginatedExchangeList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	offset, limit, visible, ok := api.parsePaginatedRequest(w, r)
	if !ok {
		return
	}
	var (
		exchanges []*corepb.Exchange
		err       error
	)
	if boundFn == nil {
		exchanges, err = api.backend.ListExchangesPaginated(offset, limit)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.listExchangesPaginatedAt != nil {
			exchanges, err = api.archiveOpt.listExchangesPaginatedAt.ListExchangesPaginatedAtContext(requestContext(r), offset, limit, blockNum)
		} else {
			exchanges, err = api.backend.ListExchangesPaginatedAt(offset, limit, blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if len(exchanges) == 0 {
		writeEmptyJSON(w)
		return
	}
	responseTronJSON(w).withVisible(visible).writeWrappedMessageArray(w, "exchanges", len(exchanges), func(i int) proto.Message {
		return exchanges[i]
	})
}

func (api *API) exchangeCreate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress       string `json:"owner_address"`
		FirstTokenID       string `json:"first_token_id"`
		FirstTokenBalance  int64  `json:"first_token_balance"`
		SecondTokenID      string `json:"second_token_id"`
		SecondTokenBalance int64  `json:"second_token_balance"`
		Visible            bool   `json:"visible"`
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
	first, err := parseBytes(body.FirstTokenID, body.Visible)
	if err != nil {
		httpFieldErr(w, "first_token_id", err)
		return
	}
	second, err := parseBytes(body.SecondTokenID, body.Visible)
	if err != nil {
		httpFieldErr(w, "second_token_id", err)
		return
	}
	c := &contractpb.ExchangeCreateContract{
		OwnerAddress:       owner.Bytes(),
		FirstTokenId:       first,
		FirstTokenBalance:  body.FirstTokenBalance,
		SecondTokenId:      second,
		SecondTokenBalance: body.SecondTokenBalance,
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_ExchangeCreateContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) exchangeInject(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		ExchangeID   int64  `json:"exchange_id"`
		TokenID      string `json:"token_id"`
		Quant        int64  `json:"quant"`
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
	tokenID, err := parseBytes(body.TokenID, body.Visible)
	if err != nil {
		httpFieldErr(w, "token_id", err)
		return
	}
	c := &contractpb.ExchangeInjectContract{
		OwnerAddress: owner.Bytes(),
		ExchangeId:   body.ExchangeID,
		TokenId:      tokenID,
		Quant:        body.Quant,
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_ExchangeInjectContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) exchangeTransaction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		ExchangeID   int64  `json:"exchange_id"`
		TokenID      string `json:"token_id"`
		Quant        int64  `json:"quant"`
		Expected     int64  `json:"expected"`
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
	tokenID, err := parseBytes(body.TokenID, body.Visible)
	if err != nil {
		httpFieldErr(w, "token_id", err)
		return
	}
	c := &contractpb.ExchangeTransactionContract{
		OwnerAddress: owner.Bytes(),
		ExchangeId:   body.ExchangeID,
		TokenId:      tokenID,
		Quant:        body.Quant,
		Expected:     body.Expected,
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_ExchangeTransactionContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) exchangeWithdraw(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		ExchangeID   int64  `json:"exchange_id"`
		TokenID      string `json:"token_id"`
		Quant        int64  `json:"quant"`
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
	tokenID, err := parseBytes(body.TokenID, body.Visible)
	if err != nil {
		httpFieldErr(w, "token_id", err)
		return
	}
	c := &contractpb.ExchangeWithdrawContract{
		OwnerAddress: owner.Bytes(),
		ExchangeId:   body.ExchangeID,
		TokenId:      tokenID,
		Quant:        body.Quant,
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_ExchangeWithdrawContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func writeBuildContractError(w http.ResponseWriter, err error) {
	var cve *ContractValidateError
	if errors.As(err, &cve) {
		writeHTTPProcessError(w, newJavaHTTPException("org.tron.core.exception.ContractValidateException", cve.Error(), true))
		return
	}
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

func (api *API) marketSellAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress      string `json:"owner_address"`
		SellTokenID       string `json:"sell_token_id"`
		SellTokenQuantity int64  `json:"sell_token_quantity"`
		BuyTokenID        string `json:"buy_token_id"`
		BuyTokenQuantity  int64  `json:"buy_token_quantity"`
		Visible           bool   `json:"visible"`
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
	sell, err := parseBytes(body.SellTokenID, body.Visible)
	if err != nil {
		httpFieldErr(w, "sell_token_id", err)
		return
	}
	buy, err := parseBytes(body.BuyTokenID, body.Visible)
	if err != nil {
		httpFieldErr(w, "buy_token_id", err)
		return
	}
	c := &contractpb.MarketSellAssetContract{
		OwnerAddress:      owner.Bytes(),
		SellTokenId:       sell,
		SellTokenQuantity: body.SellTokenQuantity,
		BuyTokenId:        buy,
		BuyTokenQuantity:  body.BuyTokenQuantity,
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_MarketSellAssetContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, true) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) marketCancelOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		OrderID      string `json:"order_id"`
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
	// Match java-tron MarketCancelOrderServlet + HttpSelfFormatFieldName.java:254-260:
	// order_id is always hex-encoded bytes even when visible=true.
	orderID, err := parseBytes(body.OrderID, false)
	if err != nil {
		httpFieldErr(w, "order_id", err)
		return
	}
	c := &contractpb.MarketCancelOrderContract{
		OwnerAddress: owner.Bytes(),
		OrderId:      orderID,
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_MarketCancelOrderContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, true) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}
