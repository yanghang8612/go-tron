package tronapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// createAssetIssue accepts AssetIssueContract fields under the request's
// visibility (hex when visible=false, UTF-8 + Base58Check when visible=true).
func (api *API) createAssetIssue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		Name         string `json:"name"`
		Abbr         string `json:"abbr"`
		TotalSupply  int64  `json:"total_supply"`
		FrozenSupply []struct {
			FrozenAmount int64 `json:"frozen_amount"`
			FrozenDays   int64 `json:"frozen_days"`
		} `json:"frozen_supply"`
		TrxNum                  int32  `json:"trx_num"`
		Precision               int32  `json:"precision"`
		Num                     int32  `json:"num"`
		StartTime               int64  `json:"start_time"`
		EndTime                 int64  `json:"end_time"`
		VoteScore               int32  `json:"vote_score"`
		Description             string `json:"description"`
		URL                     string `json:"url"`
		FreeAssetNetLimit       int64  `json:"free_asset_net_limit"`
		PublicFreeAssetNetLimit int64  `json:"public_free_asset_net_limit"`
		ID                      string `json:"id"`
		Visible                 bool   `json:"visible"`
	}
	meta, ok := decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	name, err := parseBytes(body.Name, body.Visible)
	if err != nil {
		httpFieldErr(w, "name", err)
		return
	}
	abbr, err := parseBytes(body.Abbr, body.Visible)
	if err != nil {
		httpFieldErr(w, "abbr", err)
		return
	}
	desc, err := parseBytes(body.Description, body.Visible)
	if err != nil {
		httpFieldErr(w, "description", err)
		return
	}
	url, err := parseBytes(body.URL, body.Visible)
	if err != nil {
		httpFieldErr(w, "url", err)
		return
	}
	frozen := make([]*contractpb.AssetIssueContract_FrozenSupply, 0, len(body.FrozenSupply))
	for _, fs := range body.FrozenSupply {
		frozen = append(frozen, &contractpb.AssetIssueContract_FrozenSupply{
			FrozenAmount: fs.FrozenAmount,
			FrozenDays:   fs.FrozenDays,
		})
	}
	c := &contractpb.AssetIssueContract{
		OwnerAddress:            owner.Bytes(),
		Name:                    name,
		Abbr:                    abbr,
		TotalSupply:             body.TotalSupply,
		FrozenSupply:            frozen,
		TrxNum:                  body.TrxNum,
		Precision:               body.Precision,
		Num:                     body.Num,
		StartTime:               body.StartTime,
		EndTime:                 body.EndTime,
		VoteScore:               body.VoteScore,
		Description:             desc,
		Url:                     url,
		FreeAssetNetLimit:       body.FreeAssetNetLimit,
		PublicFreeAssetNetLimit: body.PublicFreeAssetNetLimit,
		Id:                      body.ID,
	}
	tx, err := api.backend.BuildContractTransaction(
		corepb.Transaction_Contract_AssetIssueContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) updateAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress   string `json:"owner_address"`
		Description    string `json:"description"`
		URL            string `json:"url"`
		NewLimit       int64  `json:"new_limit"`
		NewPublicLimit int64  `json:"new_public_limit"`
		Visible        bool   `json:"visible"`
	}
	meta, ok := decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	desc, err := parseBytes(body.Description, body.Visible)
	if err != nil {
		httpFieldErr(w, "description", err)
		return
	}
	url, err := parseBytes(body.URL, body.Visible)
	if err != nil {
		httpFieldErr(w, "url", err)
		return
	}
	c := &contractpb.UpdateAssetContract{
		OwnerAddress:   owner.Bytes(),
		Description:    desc,
		Url:            url,
		NewLimit:       body.NewLimit,
		NewPublicLimit: body.NewPublicLimit,
	}
	tx, err := api.backend.BuildContractTransaction(
		corepb.Transaction_Contract_UpdateAssetContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) getAssetIssueListByName(w http.ResponseWriter, r *http.Request) {
	api.handleGetAssetIssueListByName(w, r, nil)
}

func (api *API) handleGetAssetIssueListByName(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	name := ""
	visible := false
	if r != nil && r.URL != nil {
		name = r.URL.Query().Get("value")
		visible = strings.EqualFold(r.URL.Query().Get("visible"), "true")
	}
	if (name == "" || !visible) && hasRequestBody(r) {
		var body struct {
			Value   string `json:"value"`
			Visible bool   `json:"visible"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			if name == "" {
				name = body.Value
			}
			if body.Visible {
				visible = true
			}
		}
	}
	nameBytes, err := parseBytes(name, visible)
	if err != nil {
		httpFieldErr(w, "value", err)
		return
	}
	var items []*contractpb.AssetIssueContract
	if boundFn == nil {
		if api.archiveOpt.getAssetIssueListByName != nil {
			items, err = api.archiveOpt.getAssetIssueListByName.GetAssetIssueListByNameContext(requestContext(r), nameBytes)
		} else {
			var all []*contractpb.AssetIssueContract
			all, err = api.backend.GetAssetIssueList()
			if err == nil {
				for _, asset := range all {
					if asset != nil && bytes.Equal(asset.GetName(), nameBytes) {
						items = append(items, asset)
					}
				}
			}
		}
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getAssetIssueListByNameAt != nil {
			items, err = api.archiveOpt.getAssetIssueListByNameAt.GetAssetIssueListByNameAtContext(requestContext(r), nameBytes, blockNum)
		} else {
			var all []*contractpb.AssetIssueContract
			if api.archiveOpt.getAssetIssueListAt != nil {
				all, err = api.archiveOpt.getAssetIssueListAt.GetAssetIssueListAtContext(requestContext(r), blockNum)
			} else {
				all, err = api.backend.GetAssetIssueListAt(blockNum)
			}
			if err == nil {
				for _, asset := range all {
					if asset != nil && bytes.Equal(asset.GetName(), nameBytes) {
						items = append(items, asset)
					}
				}
			}
		}
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeAssetIssueList(w, items, visible)
}

func (api *API) clearABI(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress    string `json:"owner_address"`
		ContractAddress string `json:"contract_address"`
		Visible         bool   `json:"visible"`
	}
	meta, ok := decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	contract, err := parseAddress(body.ContractAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "contract_address", err)
		return
	}
	c := &contractpb.ClearABIContract{
		OwnerAddress:    owner[:],
		ContractAddress: contract[:],
	}
	tx, err := api.backend.BuildContractTransaction(
		corepb.Transaction_Contract_ClearABIContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func writeAssetIssueList(w http.ResponseWriter, items []*contractpb.AssetIssueContract, visible bool) {
	responseTronJSON(w).withVisible(visible).writeWrappedMessageArray(w, "assetIssue", len(items), func(i int) proto.Message {
		return items[i]
	})
}

func (api *API) updateSetting(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress               string `json:"owner_address"`
		ContractAddress            string `json:"contract_address"`
		ConsumeUserResourcePercent int64  `json:"consume_user_resource_percent"`
		Visible                    bool   `json:"visible"`
	}
	meta, ok := decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	contract, err := parseAddress(body.ContractAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "contract_address", err)
		return
	}
	c := &contractpb.UpdateSettingContract{
		OwnerAddress:               owner.Bytes(),
		ContractAddress:            contract.Bytes(),
		ConsumeUserResourcePercent: body.ConsumeUserResourcePercent,
	}
	tx, err := api.backend.BuildContractTransaction(
		corepb.Transaction_Contract_UpdateSettingContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) updateEnergyLimit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress      string `json:"owner_address"`
		ContractAddress   string `json:"contract_address"`
		OriginEnergyLimit int64  `json:"origin_energy_limit"`
		Visible           bool   `json:"visible"`
	}
	meta, ok := decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	owner, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	contract, err := parseAddress(body.ContractAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "contract_address", err)
		return
	}
	c := &contractpb.UpdateEnergyLimitContract{
		OwnerAddress:      owner.Bytes(),
		ContractAddress:   contract.Bytes(),
		OriginEnergyLimit: body.OriginEnergyLimit,
	}
	tx, err := api.backend.BuildContractTransaction(
		corepb.Transaction_Contract_UpdateEnergyLimitContract, c, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}
