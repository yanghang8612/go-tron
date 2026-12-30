package tronapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// ResourceField represents a resource type that can be unmarshaled from either
// a JSON number (0/1/2) or a JSON string ("BANDWIDTH"/"ENERGY"/"TRON_POWER").
type ResourceField int32

func (r *ResourceField) UnmarshalJSON(data []byte) error {
	var n json.Number
	if err := json.Unmarshal(data, &n); err == nil {
		v, err := n.Int64()
		if err != nil {
			return fmt.Errorf("invalid resource: %w", err)
		}
		*r = ResourceField(v)
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return fmt.Errorf("invalid resource field")
	}
	switch s {
	case "BANDWIDTH":
		*r = 0
	case "ENERGY":
		*r = 1
	case "TRON_POWER":
		*r = 2
	default:
		return fmt.Errorf("unknown resource: %q", s)
	}
	return nil
}

// httpFieldErr writes a 400 with a "<field>: <err>" prefix so the caller
// can pinpoint which body field failed to parse. Saves repeating the same
// inline pattern across every tx-builder handler.
func httpFieldErr(w http.ResponseWriter, field string, err error) {
	http.Error(w, field+": "+err.Error(), http.StatusBadRequest)
}

// parseOptionalAddress handles fields like receiver_address that are
// allowed to be empty (delegated freeze without receiver, etc.) — empty
// returns the zero Address with no error, otherwise the parse rules apply.
func parseOptionalAddress(s string, visible bool) (common.Address, error) {
	if s == "" {
		return common.Address{}, nil
	}
	return parseAddress(s, visible)
}

// txBuildMeta preserves the raw JSON object of a transaction-builder request so
// Permission_id (Util.setTransactionPermissionId) and optional extra_data
// (Util.setTransactionExtraData) can be applied identically to java-tron.
type txBuildMeta struct {
	jsonObj *javaJSONNode
}

func (api *API) decodeTxBuildBody(w http.ResponseWriter, r *http.Request, dst any) (txBuildMeta, bool) {
	raw, err := api.readDecodedJavaServletBody(r)
	if err != nil {
		writeReadBodyError(w, err)
		return txBuildMeta{}, false
	}
	raw, err = decodeHTTPPostParams(r, raw)
	if err != nil {
		writeHTTPProcessError(w, err)
		return txBuildMeta{}, false
	}
	// Enforce Java JSON parsing (depth / number length / token limits) BEFORE
	// returning success so Permission_id / extra_data are never silently dropped
	// when a payload passes Go json.Unmarshal but violates Java constraints.
	jsonObj, jErr := parseJavaJSONObject(raw)
	if jErr != nil {
		writeHTTPProcessError(w, jErr)
		return txBuildMeta{}, false
	}

	// Mirror java-tron Util.getVisiblePost (`Boolean.parseBoolean(getString("visible"))`)
	// and Jetty form-urlencoded scalar string coercion into Go struct fields.
	unmarshalRaw := coerceTxBuildFields(raw, jsonObj, dst)
	if err := json.Unmarshal(unmarshalRaw, dst); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return txBuildMeta{}, false
	}
	return txBuildMeta{jsonObj: jsonObj}, true
}

func coerceTxBuildFields(raw []byte, obj *javaJSONNode, dst any) []byte {
	if obj == nil || obj.kind != jObject {
		return raw
	}
	if dst == nil {
		return raw
	}
	patched, changed := coerceField(obj, reflect.TypeOf(dst))
	if changed {
		return patched
	}
	return raw
}

// Coerce only the integer and boolean fields of the target DTO. In particular,
// IDs and arbitrary byte strings must not pass through a floating-point number.
func coerceField(node *javaJSONNode, typ reflect.Type) (json.RawMessage, bool) {
	if node == nil {
		return nil, false
	}
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	switch node.kind {
	case jObject:
		if typ.Kind() != reflect.Struct {
			break
		}
		var fields map[string]json.RawMessage
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "" || name == "-" {
				continue
			}
			child := node.fields[name]
			v, changed := coerceField(child, f.Type)
			if name == "visible" && child != nil && child.kind == jString {
				v, changed = json.RawMessage(strconv.FormatBool(strings.EqualFold(child.str, "true"))), true
			}
			if changed {
				if fields == nil && json.Unmarshal(node.raw, &fields) != nil {
					return node.raw, false
				}
				fields[name] = v
			}
		}
		if fields != nil {
			out, err := json.Marshal(fields)
			return out, err == nil
		}
	case jArray:
		if typ.Kind() != reflect.Slice || typ.Elem().Kind() == reflect.Uint8 {
			break
		}
		var values []json.RawMessage
		for i, child := range node.elems {
			if v, changed := coerceField(child, typ.Elem()); changed {
				if values == nil && json.Unmarshal(node.raw, &values) != nil {
					return node.raw, false
				}
				values[i] = v
			}
		}
		if values != nil {
			out, err := json.Marshal(values)
			return out, err == nil
		}
	case jString:
		switch typ.Kind() {
		case reflect.Bool:
			if strings.EqualFold(node.str, "true") || strings.EqualFold(node.str, "false") {
				return json.RawMessage(strings.ToLower(node.str)), true
			}
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			if num, err := strconv.ParseInt(node.str, 10, 64); err == nil {
				return json.RawMessage(strconv.FormatInt(num, 10)), true
			}
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			if num, err := strconv.ParseUint(node.str, 10, 64); err == nil {
				return json.RawMessage(strconv.FormatUint(num, 10)), true
			}
		}
	}
	return node.raw, false
}

// rawJSONContainsUnpairedSurrogate scans a raw JSON slice for any string token
// containing an unpaired UTF-16 surrogate escape (\uD800..\uDFFF).
func rawJSONContainsUnpairedSurrogate(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		if !inString {
			if raw[i] == '"' {
				inString = true
			}
			continue
		}
		if raw[i] == '"' {
			inString = false
			continue
		}
		if raw[i] != '\\' {
			continue
		}
		if i+1 >= len(raw) {
			return false
		}
		if raw[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(raw) {
			return false
		}
		code, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
		if err != nil {
			i += 5
			continue
		}
		switch {
		case code >= 0xD800 && code <= 0xDBFF:
			if i+12 <= len(raw) && raw[i+6] == '\\' && raw[i+7] == 'u' {
				low, lerr := strconv.ParseUint(string(raw[i+8:i+12]), 16, 16)
				if lerr == nil && low >= 0xDC00 && low <= 0xDFFF {
					i += 11
					continue
				}
			}
			return true
		case code >= 0xDC00 && code <= 0xDFFF:
			return true
		}
		i += 5
	}
	return false
}

func applyTxBuildMeta(w http.ResponseWriter, tx *corepb.Transaction, meta txBuildMeta, visible, allowExtraData bool) bool {
	if tx == nil || meta.jsonObj == nil {
		return true
	}
	permID, permErr := parseJavaPermissionIDNode(meta.jsonObj)
	if permErr != nil {
		writeHTTPProcessError(w, permErr)
		return false
	}
	if permID > 0 && tx.RawData != nil && len(tx.RawData.Contract) > 0 {
		tx.RawData.Contract[0].PermissionId = permID
	}
	if allowExtraData {
		extraData, edErr := parseJavaExtraDataNode(meta.jsonObj, visible)
		if edErr != nil {
			writeHTTPProcessError(w, edErr)
			return false
		}
		if len(extraData) > 0 && tx.RawData != nil {
			tx.RawData.Data = extraData
		}
	}
	return true
}

func (api *API) transferAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		ToAddress    string `json:"to_address"`
		AssetName    string `json:"asset_name"`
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
	assetName, err := parseBytes(body.AssetName, body.Visible)
	if err != nil {
		httpFieldErr(w, "asset_name", err)
		return
	}
	tx, err := api.backend.BuildTransferAssetTransaction(owner, to, assetName, body.Amount)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, true) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) participateAssetIssue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		ToAddress    string `json:"to_address"`
		AssetName    string `json:"asset_name"`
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
	assetName, err := parseBytes(body.AssetName, body.Visible)
	if err != nil {
		httpFieldErr(w, "asset_name", err)
		return
	}
	tx, err := api.backend.BuildParticipateAssetIssueTransaction(owner, to, assetName, body.Amount)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) createWitness(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		URL          string `json:"url"`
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
	url, err := parseBytes(body.URL, body.Visible)
	if err != nil {
		httpFieldErr(w, "url", err)
		return
	}
	tx, err := api.backend.BuildCreateWitnessTransaction(owner, url)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) voteWitnessAccount(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		Support      *bool  `json:"support"`
		Votes        []struct {
			VoteAddress string `json:"vote_address"`
			VoteCount   int64  `json:"vote_count"`
		} `json:"votes"`
		Visible bool `json:"visible"`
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
	voteList := make([]*contractpb.VoteWitnessContract_Vote, 0, len(body.Votes))
	for i, v := range body.Votes {
		addr, err := parseAddress(v.VoteAddress, body.Visible)
		if err != nil {
			httpFieldErr(w, fmt.Sprintf("votes[%d].vote_address", i), err)
			return
		}
		voteList = append(voteList, &contractpb.VoteWitnessContract_Vote{
			VoteAddress: append([]byte(nil), addr[:]...),
			VoteCount:   v.VoteCount,
		})
	}
	tx, err := api.backend.BuildContractTransaction(corepb.Transaction_Contract_VoteWitnessContract, &contractpb.VoteWitnessContract{
		OwnerAddress: append([]byte(nil), owner[:]...),
		Votes:        voteList,
		Support:      body.Support == nil || *body.Support,
	}, 0)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) updateWitness(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		UpdateURL    string `json:"update_url"`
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
	url, err := parseBytes(body.UpdateURL, body.Visible)
	if err != nil {
		httpFieldErr(w, "update_url", err)
		return
	}
	tx, err := api.backend.BuildUpdateWitnessTransaction(owner, url)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) withdrawBalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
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
	tx, err := api.backend.BuildWithdrawBalanceTransaction(owner)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) updateBrokerage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		Brokerage    int32  `json:"brokerage"`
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
	tx, err := api.backend.BuildUpdateBrokerageTransaction(owner, body.Brokerage)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) freezeBalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress    string        `json:"owner_address"`
		FrozenBalance   int64         `json:"frozen_balance"`
		FrozenDuration  int64         `json:"frozen_duration"`
		Resource        ResourceField `json:"resource"`
		ReceiverAddress string        `json:"receiver_address"`
		Visible         bool          `json:"visible"`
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
	receiver, err := parseOptionalAddress(body.ReceiverAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "receiver_address", err)
		return
	}
	tx, err := api.backend.BuildFreezeBalanceV1Transaction(owner, body.FrozenBalance, body.FrozenDuration,
		corepb.ResourceCode(body.Resource), receiver)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) unfreezeBalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress    string        `json:"owner_address"`
		Resource        ResourceField `json:"resource"`
		ReceiverAddress string        `json:"receiver_address"`
		Visible         bool          `json:"visible"`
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
	receiver, err := parseOptionalAddress(body.ReceiverAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "receiver_address", err)
		return
	}
	tx, err := api.backend.BuildUnfreezeBalanceV1Transaction(owner,
		corepb.ResourceCode(body.Resource), receiver)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) freezeBalanceV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress  string        `json:"owner_address"`
		FrozenBalance int64         `json:"frozen_balance"`
		Resource      ResourceField `json:"resource"`
		Visible       bool          `json:"visible"`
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
	tx, err := api.backend.BuildFreezeBalanceV2Transaction(owner, body.FrozenBalance,
		corepb.ResourceCode(body.Resource))
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) unfreezeBalanceV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress    string        `json:"owner_address"`
		UnfreezeBalance int64         `json:"unfreeze_balance"`
		Resource        ResourceField `json:"resource"`
		Visible         bool          `json:"visible"`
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
	tx, err := api.backend.BuildUnfreezeBalanceV2Transaction(owner, body.UnfreezeBalance,
		corepb.ResourceCode(body.Resource))
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) cancelAllUnfreezeV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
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
	tx, err := api.backend.BuildCancelAllUnfreezeV2Transaction(owner)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) delegateResource(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress    string        `json:"owner_address"`
		ReceiverAddress string        `json:"receiver_address"`
		Balance         int64         `json:"balance"`
		Resource        ResourceField `json:"resource"`
		Lock            bool          `json:"lock"`
		LockPeriod      int64         `json:"lock_period"`
		Visible         bool          `json:"visible"`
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
	receiver, err := parseAddress(body.ReceiverAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "receiver_address", err)
		return
	}
	tx, err := api.backend.BuildDelegateResourceTransaction(owner, receiver, body.Balance,
		corepb.ResourceCode(body.Resource), body.Lock, body.LockPeriod)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) undelegateResource(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress    string        `json:"owner_address"`
		ReceiverAddress string        `json:"receiver_address"`
		Balance         int64         `json:"balance"`
		Resource        ResourceField `json:"resource"`
		Visible         bool          `json:"visible"`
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
	receiver, err := parseAddress(body.ReceiverAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "receiver_address", err)
		return
	}
	tx, err := api.backend.BuildUnDelegateResourceTransaction(owner, receiver, body.Balance,
		corepb.ResourceCode(body.Resource))
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) withdrawExpireUnfreeze(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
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
	tx, err := api.backend.BuildWithdrawExpireUnfreezeTransaction(owner)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}
