package tronapi

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
)

func formatAddressStringForVisibility(s string, visible bool) string {
	if !visible || s == "" {
		return s
	}
	raw, err := hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X"))
	if err != nil || len(raw) != common.AddressLength || raw[0] != common.AddressPrefixMainnet {
		return s
	}
	return crypto.AddressToBase58(common.BytesToAddress(raw))
}

func formatProposalInfoForVisibility(p *ProposalInfo, visible bool) *ProposalInfo {
	if p == nil {
		return p
	}
	cp := *p
	if cp.State == "PENDING" {
		cp.State = ""
	}
	if !visible {
		return &cp
	}
	cp.ProposerAddress = formatAddressStringForVisibility(p.ProposerAddress, true)
	if len(p.Approvals) > 0 {
		cp.Approvals = make([]string, len(p.Approvals))
		for i, a := range p.Approvals {
			cp.Approvals[i] = formatAddressStringForVisibility(a, true)
		}
	}
	return &cp
}

func formatProposalInfoListForVisibility(list []*ProposalInfo, visible bool) []*ProposalInfo {
	if len(list) == 0 {
		return list
	}
	out := make([]*ProposalInfo, len(list))
	for i, p := range list {
		out[i] = formatProposalInfoForVisibility(p, visible)
	}
	return out
}

// getProposalById handles GET/POST /wallet/getproposalbyid
func (api *API) getProposalById(w http.ResponseWriter, r *http.Request) {
	api.handleGetProposalById(w, r, nil)
}

func (api *API) handleGetProposalById(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	idStr := ""
	visible := false
	if r != nil && r.URL != nil {
		idStr = r.URL.Query().Get("id")
		visible = strings.EqualFold(r.URL.Query().Get("visible"), "true")
	}
	if hasRequestBody(r) {
		var body struct {
			ID      *int64 `json:"id"`
			Visible bool   `json:"visible"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		if idStr == "" && body.ID != nil {
			idStr = strconv.FormatInt(*body.ID, 10)
		}
		if body.Visible {
			visible = true
		}
	}
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		http.Error(w, "invalid id", http.StatusBadRequest)
		return
	}
	var p *ProposalInfo
	if boundFn == nil {
		p, err = api.backend.GetProposalByID(id)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		p, err = api.backend.GetProposalByIDAt(id, blockNum)
	}
	if err != nil {
		if proposalLookupNotFound(err) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("{}"))
			return
		}
		writeBackendError(w, err)
		return
	}
	if p == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
		return
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(formatProposalInfoForVisibility(p, visible))
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func proposalLookupNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.TrimSpace(err.Error())
	return strings.HasPrefix(msg, "proposal ") &&
		(strings.HasSuffix(msg, " not found") || strings.Contains(msg, " not found at block "))
}

// getPaginatedProposalList handles POST /wallet/getpaginatedproposallist
func (api *API) getPaginatedProposalList(w http.ResponseWriter, r *http.Request) {
	api.handleGetPaginatedProposalList(w, r, nil)
}

func (api *API) handleGetPaginatedProposalList(w http.ResponseWriter, r *http.Request, boundFn blockBoundFunc) {
	offset, limit, visible, ok := api.parsePaginatedRequest(w, r)
	if !ok {
		return
	}
	var (
		proposals []*ProposalInfo
		err       error
	)
	if boundFn == nil {
		proposals, err = api.backend.ListProposalsPaginated(offset, limit)
	} else {
		blockNum, ok := resolveBound(w, boundFn)
		if !ok {
			return
		}
		if api.archiveOpt.listProposalsPaginatedAt != nil {
			proposals, err = api.archiveOpt.listProposalsPaginatedAt.ListProposalsPaginatedAtContext(requestContext(r), offset, limit, blockNum)
		} else {
			proposals, err = api.backend.ListProposalsPaginatedAt(offset, limit, blockNum)
		}
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if len(proposals) == 0 {
		writeEmptyJSON(w)
		return
	}
	data, _ := responseTronJSON(w).marshalInt64Fields(map[string]interface{}{"proposals": formatProposalInfoListForVisibility(proposals, visible)})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

// metricsStub handles GET /wallet/metrics — placeholder until Prometheus metrics
func (api *API) metricsStub(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

// getTransactionReceiptById mirrors java-tron GetTransactionReceiptByIdServlet /
// Util.printTransactionFee (Util.java:152-156): returns {"Receipt": <ResourceReceipt>}
// (or {} when absent).
func (api *API) getTransactionReceiptById(w http.ResponseWriter, r *http.Request) {
	hash, visible, ok := api.parseTransactionIDRequest(w, r)
	if !ok {
		return
	}
	api.writeTransactionReceiptByIDVisible(w, hash, visible)
}

// validateAddress handles GET/POST /wallet/validateaddress
func (api *API) validateAddress(w http.ResponseWriter, r *http.Request) {
	addr := r.URL.Query().Get("address")
	if addr == "" {
		var body struct {
			Address string `json:"address"`
		}
		if !api.decodeQueryBody(w, r, &body) {
			return
		}
		addr = body.Address
	}
	var raw []byte
	var err error
	msg := "Length error"
	switch len(addr) {
	case 42:
		raw, err = hex.DecodeString(addr)
		msg = "Hex string format"
	case 34:
		var parsed common.Address
		parsed, err = crypto.Base58ToAddress(addr)
		raw = parsed[:]
		msg = "Base58check format"
	case 28:
		raw, err = base64.StdEncoding.DecodeString(addr)
		msg = "Base64 format"
	}
	valid := err == nil && len(raw) == common.AddressLength && raw[0] == common.AddressPrefixMainnet
	if !valid && msg != "Length error" {
		msg = "Invalid address"
	}
	data, _ := json.Marshal(map[string]interface{}{
		"result":  valid,
		"message": msg,
	})
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}
