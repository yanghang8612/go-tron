package tronapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	"github.com/tronprotocol/go-tron/core/types"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func (api *API) createAccount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress   string           `json:"owner_address"`
		AccountAddress string           `json:"account_address"`
		Type           accountTypeField `json:"type"`
		Visible        bool             `json:"visible"`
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
	account, err := parseAddress(body.AccountAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "account_address", err)
		return
	}
	var tx *corepb.Transaction
	if body.Type != 0 {
		tx, err = api.backend.BuildContractTransaction(corepb.Transaction_Contract_AccountCreateContract, &contractpb.AccountCreateContract{OwnerAddress: owner[:], AccountAddress: account[:], Type: corepb.AccountType(body.Type)}, 0)
	} else {
		tx, err = api.backend.BuildCreateAccountTransaction(owner, account)
	}
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) updateAccount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		AccountName  string `json:"account_name"`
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
	name, err := parseBytes(body.AccountName, body.Visible)
	if err != nil {
		httpFieldErr(w, "account_name", err)
		return
	}
	tx, err := api.backend.BuildUpdateAccountTransaction(owner, name)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) setAccountId(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string `json:"owner_address"`
		AccountID    string `json:"account_id"`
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
	accountID, err := parseBytes(body.AccountID, body.Visible)
	if err != nil {
		httpFieldErr(w, "account_id", err)
		return
	}
	tx, err := api.backend.BuildSetAccountIdTransaction(owner, accountID)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

// permBodyKey is a helper struct for JSON decoding a Permission.
type permBodyKey struct {
	Address string `json:"address"`
	Weight  int64  `json:"weight"`
}

type permBody struct {
	Type           permissionTypeField `json:"type"`
	Id             int32               `json:"id"`
	PermissionName string              `json:"permission_name"`
	Threshold      int64               `json:"threshold"`
	Operations     string              `json:"operations"`
	Keys           []permBodyKey       `json:"keys"`
}

// buildPermission converts a JSON permBody into the wire-format Permission.
// All addresses in keys[] are parsed under the same `visible` flag the
// outer request used so a wallet posting visible=true with Base58Check
// addresses gets consistent handling for the embedded key list. Returns
// an error if any key address fails to parse — the audit's silent-swallow
// bug applied here too.
func buildPermission(p *permBody, visible bool) (*corepb.Permission, error) {
	if p == nil {
		return nil, nil
	}
	keys := make([]*corepb.Key, 0, len(p.Keys))
	for i, k := range p.Keys {
		addr, err := parseAddress(k.Address, visible)
		if err != nil {
			return nil, addressFieldErr("keys["+itoa(i)+"].address", err)
		}
		keys = append(keys, &corepb.Key{
			Address: addr.Bytes(),
			Weight:  k.Weight,
		})
	}
	// Permission operations bitmask is always hex-encoded regardless of visible.
	ops, err := parseBytes(p.Operations, false)
	if err != nil {
		return nil, addressFieldErr("operations", err)
	}
	return &corepb.Permission{
		Type:           corepb.Permission_PermissionType(p.Type),
		Id:             p.Id,
		PermissionName: p.PermissionName,
		Threshold:      p.Threshold,
		Operations:     ops,
		Keys:           keys,
	}, nil
}

func (api *API) accountPermissionUpdate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		OwnerAddress string     `json:"owner_address"`
		Owner        *permBody  `json:"owner"`
		Witness      *permBody  `json:"witness"`
		Actives      []permBody `json:"actives"`
		Visible      bool       `json:"visible"`
	}
	meta, ok := api.decodeTxBuildBody(w, r, &body)
	if !ok {
		return
	}
	ownerAddr, err := parseAddress(body.OwnerAddress, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner_address", err)
		return
	}
	ownerPerm, err := buildPermission(body.Owner, body.Visible)
	if err != nil {
		httpFieldErr(w, "owner", err)
		return
	}
	witnessPerm, err := buildPermission(body.Witness, body.Visible)
	if err != nil {
		httpFieldErr(w, "witness", err)
		return
	}
	actives := make([]*corepb.Permission, 0, len(body.Actives))
	for i := range body.Actives {
		ap, err := buildPermission(&body.Actives[i], body.Visible)
		if err != nil {
			httpFieldErr(w, "actives["+itoa(i)+"]", err)
			return
		}
		actives = append(actives, ap)
	}
	c := &contractpb.AccountPermissionUpdateContract{
		OwnerAddress: ownerAddr.Bytes(),
		Owner:        ownerPerm,
		Witness:      witnessPerm,
		Actives:      actives,
	}
	tx, err := api.backend.BuildAccountPermissionUpdateTransaction(c)
	if err != nil {
		writeBuildContractError(w, err)
		return
	}
	if !applyTxBuildMeta(w, tx, meta, body.Visible, false) {
		return
	}
	writeVisibleTransactionJSON(w, tx, body.Visible)
}

func (api *API) getAccountById(w http.ResponseWriter, r *http.Request) {
	api.handleGetAccountById(w, r, nil)
}

func (api *API) handleGetAccountById(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	accountID := r.URL.Query().Get("account_id")
	visible := isVisibleQuery(r)
	if accountID == "" {
		var body struct {
			AccountID string `json:"account_id"`
			Visible   bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		accountID = body.AccountID
		if body.Visible {
			visible = true
		}
	}
	if accountID == "" {
		writeEmptyJSON(w)
		return
	}
	idBytes, err := parseBytes(accountID, visible)
	if err != nil {
		httpFieldErr(w, "account_id", err)
		return
	}
	var acc *types.Account
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		acc, err = api.backend.GetAccountByIdAt(idBytes, blockNum)
	} else {
		acc, err = api.backend.GetAccountById(idBytes)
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
	writeTronJSONVisible(w, api.accountByID(acc.Proto()), visible)
}

func (api *API) getAccountNet(w http.ResponseWriter, r *http.Request) {
	api.handleGetAccountNet(w, r, nil)
}

func (api *API) handleGetAccountNet(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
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
	var msg *apipb.AccountNetMessage
	if boundFn != nil {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.getAccountNetAt != nil {
			msg, err = api.archiveOpt.getAccountNetAt.GetAccountNetAtContext(requestContext(r), addr, blockNum)
		} else {
			msg, err = api.backend.GetAccountNetAt(addr, blockNum)
		}
	} else {
		msg, err = api.backend.GetAccountNet(addr)
	}
	if err != nil {
		if accountLookupNotFound(err) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("{}"))
			return
		}
		writeBackendError(w, err)
		return
	}
	if msg == nil {
		writeEmptyJSON(w)
		return
	}
	writeTronJSONVisible(w, msg, visible)
}

type accountTypeField int32
type permissionTypeField int32

func parseEnumField(raw []byte, names map[string]int32) (int32, error) {
	name := string(raw)
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &name); err != nil {
			return 0, err
		}
		if value, ok := names[name]; ok {
			return value, nil
		}
	}
	n, err := strconv.ParseInt(name, 10, 32)
	if err == nil {
		for _, value := range names {
			if value == int32(n) {
				return value, nil
			}
		}
	}
	return 0, fmt.Errorf("unknown enum value %q", name)
}
func (v *accountTypeField) UnmarshalJSON(raw []byte) error {
	n, err := parseEnumField(raw, corepb.AccountType_value)
	*v = accountTypeField(n)
	return err
}
func (v *permissionTypeField) UnmarshalJSON(raw []byte) error {
	n, err := parseEnumField(raw, corepb.Permission_PermissionType_value)
	*v = permissionTypeField(n)
	return err
}
