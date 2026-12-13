package tronapi_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	tronapi "github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type auditHTTPStub struct {
	solidStubBackend
	curBlock    *types.Block
	assets      []*contractpb.AssetIssueContract
	assetByName *contractpb.AssetIssueContract
	txInfos     []*corepb.TransactionInfo
	rangeBlocks []*types.Block
	txByBuilder *corepb.Transaction
}

func (s *auditHTTPStub) CurrentBlock() *types.Block { return s.curBlock }

func (s *auditHTTPStub) GetBlockByHash(h common.Hash) (*types.Block, error) {
	if s.curBlock != nil && s.curBlock.Hash() == h {
		return s.curBlock, nil
	}
	for _, b := range s.rangeBlocks {
		if b != nil && b.Hash() == h {
			return b, nil
		}
	}
	return s.solidStubBackend.GetBlockByHash(h)
}

func (s *auditHTTPStub) GetBlocksByRange(start, end uint64) ([]*types.Block, error) {
	s.rangeCalls++
	s.lastRangeStart = start
	s.lastRangeEnd = end
	if len(s.rangeBlocks) > 0 {
		var out []*types.Block
		for _, b := range s.rangeBlocks {
			if b != nil && b.Number() >= start && b.Number() < end {
				out = append(out, b)
			}
		}
		return out, nil
	}
	return s.solidStubBackend.GetBlocksByRange(start, end)
}

func (s *auditHTTPStub) GetTransactionInfoByBlockNum(n uint64) ([]*corepb.TransactionInfo, error) {
	return s.txInfos, nil
}

func (s *auditHTTPStub) GetAssetIssueByName(name []byte) (*contractpb.AssetIssueContract, error) {
	return s.assetByName, nil
}

func (s *auditHTTPStub) GetAssetIssueList() ([]*contractpb.AssetIssueContract, error) {
	return s.assets, nil
}

func (s *auditHTTPStub) GetAssetIssueListPaginated(offset, limit int) ([]*contractpb.AssetIssueContract, error) {
	if offset < 0 || limit <= 0 || offset >= len(s.assets) {
		return nil, nil
	}
	rem := len(s.assets) - offset
	if limit > rem {
		limit = rem
	}
	return s.assets[offset : offset+limit], nil
}

func (s *auditHTTPStub) BuildTransferTransaction(owner, to common.Address, amount int64) (*corepb.Transaction, error) {
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildDeployContractTransactionWithOptions(owner common.Address, opts tronapi.DeployContractOptions) (*corepb.Transaction, error) {
	s.lastDeployOpts = opts
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildTriggerContractTransactionWithOptions(owner, contract common.Address, data []byte, feeLimit int64, opts tronapi.ContractCallOptions) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	s.lastCallOpts = opts
	return s.txByBuilder, s.triggerResult, nil
}

func (s *auditHTTPStub) BuildTransferAssetTransaction(owner, to common.Address, assetName []byte, amount int64) (*corepb.Transaction, error) {
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildFreezeBalanceV2Transaction(owner common.Address, amount int64, resource corepb.ResourceCode) (*corepb.Transaction, error) {
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildAccountPermissionUpdateTransaction(c *contractpb.AccountPermissionUpdateContract) (*corepb.Transaction, error) {
	s.lastPermUpdate = c
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildProposalCreateTransaction(owner common.Address, params map[int64]int64) (*corepb.Transaction, error) {
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildExchangeCreateTransaction(owner common.Address, firstTokenID []byte, firstTokenBalance int64, secondTokenID []byte, secondTokenBalance int64) (*corepb.Transaction, error) {
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error) {
	return s.txByBuilder, nil
}

func sampleTransferTx(owner, to common.Address, amount int64) *corepb.Transaction {
	tc := &contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       amount,
	}
	anyVal, _ := anypb.New(tc)
	anyVal.TypeUrl = "type.googleapis.com/protocol.TransferContract"
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: anyVal,
			}},
			Timestamp:  1700000000000,
			Expiration: 1700000060000,
		},
	}
}

func sampleBlockWithTransfer(num int64, witness, owner, to common.Address) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         num,
				Timestamp:      1700000000000 + num*3000,
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{sampleTransferTx(owner, to, 123456)},
	})
}

// API-01: Negative offset/limit rejected with HTTP 400 and math.MaxInt limit does not panic.
func TestHTTP_PaginatedNegativeAndOverflowBounds(t *testing.T) {
	stub := &auditHTTPStub{
		solidStubBackend: solidStubBackend{
			stubBackend: stubBackend{
				proposals: []*tronapi.ProposalInfo{{ProposalID: 1, State: "PENDING"}},
				exchanges: []*corepb.Exchange{{ExchangeId: 1}},
			},
		},
		assets: []*contractpb.AssetIssueContract{{Id: "1000001", Name: []byte("TKN")}},
	}
	srv := newSolidTestServer(t, stub)
	defer srv.Close()

	endpoints := []string{
		"/wallet/getpaginatedassetissuelist",
		"/wallet/getpaginatedproposallist",
		"/wallet/getpaginatedexchangelist",
	}
	for _, ep := range endpoints {
		for _, body := range []string{`{"offset":-1,"limit":5}`, `{"offset":0,"limit":-5}`} {
			resp, err := http.Post(srv.URL+ep, "application/json", strings.NewReader(body))
			if err != nil {
				t.Fatalf("POST %s: %v", ep, err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("POST %s %s status = %d, want 400", ep, body, resp.StatusCode)
			}
		}
		// Large limit must not overflow or panic.
		bigBody := fmt.Sprintf(`{"offset":1,"limit":%d}`, math.MaxInt64)
		resp, err := http.Post(srv.URL+ep, "application/json", strings.NewReader(bigBody))
		if err != nil {
			t.Fatalf("POST %s big: %v", ep, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s big status = %d, want 200", ep, resp.StatusCode)
		}
	}
}

// API-04: HTTP contract endpoints forward call_value, token_id, call_token_value, fee_limit.
func TestHTTP_ContractCallOptionsForwarding(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	contract := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	stub := &auditHTTPStub{
		solidStubBackend: solidStubBackend{
			stubBackend: stubBackend{
				triggerResult: &tronapi.TriggerResult{Result: []byte{0xaa}, EnergyUsed: 500},
			},
		},
		txByBuilder: sampleTransferTx(owner, contract, 1),
	}
	srv := newSolidTestServer(t, stub)
	defer srv.Close()

	callBody := fmt.Sprintf(`{
		"owner_address":"%x",
		"contract_address":"%x",
		"function_selector":"foo()",
		"call_value":1000,
		"token_id":1000001,
		"call_token_value":2000,
		"fee_limit":50000000
	}`, owner.Bytes(), contract.Bytes())

	for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
		stub.lastCallOpts = tronapi.ContractCallOptions{}
		resp, err := http.Post(srv.URL+ep, "application/json", strings.NewReader(callBody))
		if err != nil {
			t.Fatalf("POST %s: %v", ep, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s status = %d, want 200", ep, resp.StatusCode)
		}
		if stub.lastCallOpts.CallValue != 1000 || stub.lastCallOpts.TokenID != 1000001 || stub.lastCallOpts.CallTokenValue != 2000 || stub.lastCallOpts.FeeLimit != 50000000 {
			t.Fatalf("%s forwarded opts = %+v, want call_value=1000 token_id=1000001 call_token_value=2000 fee_limit=50000000", ep, stub.lastCallOpts)
		}
	}

	// deploycontract also forwards token_id and call_token_value.
	deployBody := fmt.Sprintf(`{
		"owner_address":"%x",
		"bytecode":"60006000f3",
		"call_value":300,
		"token_id":1000002,
		"call_token_value":400,
		"fee_limit":10000000
	}`, owner.Bytes())
	resp, err := http.Post(srv.URL+"/wallet/deploycontract", "application/json", strings.NewReader(deployBody))
	if err != nil {
		t.Fatalf("POST deploycontract: %v", err)
	}
	resp.Body.Close()
	if stub.lastDeployOpts.CallValue != 300 || stub.lastDeployOpts.TokenID != 1000002 || stub.lastDeployOpts.CallTokenValue != 400 {
		t.Fatalf("deploycontract opts = %+v", stub.lastDeployOpts)
	}
}

// API-06: /wallet/broadcasttransaction supports structured raw_data JSON, raw_data_hex, both, pq_auth_sig, and 413.
func TestHTTP_BroadcastTransactionStructuredRawDataAndPQAndMaxBytes(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	to := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	tx := sampleTransferTx(owner, to, 98765)
	wantHash := types.NewTransactionFromPB(tx).Hash().Hex()
	rawBytes, _ := proto.Marshal(tx.RawData)
	rawHex := hex.EncodeToString(rawBytes)
	sigHex := hex.EncodeToString(bytes.Repeat([]byte{0xab}, 65))

	stub := &stubBackend{}
	srv := newTestServer(t, stub)
	defer srv.Close()

	// (a1) Structured raw_data JSON with visible=false + signature.
	structuredHex := fmt.Sprintf(`{
		"raw_data": {
			"contract": [{
				"type": "TransferContract",
				"parameter": {
					"type_url": "type.googleapis.com/protocol.TransferContract",
					"value": {"owner_address": "%x", "to_address": "%x", "amount": 98765}
				}
			}],
			"timestamp": 1700000000000,
			"expiration": 1700000060000
		},
		"signature": ["%s"],
		"visible": false
	}`, owner.Bytes(), to.Bytes(), sigHex)
	res := postJSON(t, srv.URL+"/wallet/broadcasttransaction", structuredHex)
	if res["result"] != true || res["txid"] != wantHash {
		t.Fatalf("structured visible=false broadcast = %+v, want txid=%s", res, wantHash)
	}

	// (a2) Structured raw_data JSON with visible=true (Base58Check addresses) + pq_auth_sig.
	structuredVis := fmt.Sprintf(`{
		"raw_data": {
			"contract": [{
				"type": "TransferContract",
				"parameter": {
					"type_url": "type.googleapis.com/protocol.TransferContract",
					"value": {"owner_address": "%s", "to_address": "%s", "amount": 98765}
				}
			}],
			"timestamp": 1700000000000,
			"expiration": 1700000060000
		},
		"pq_auth_sig": [{"scheme": "ML_DSA_44", "public_key": "0102", "signature": "0304"}],
		"visible": true
	}`, crypto.AddressToBase58(owner), crypto.AddressToBase58(to))
	resVis := postJSON(t, srv.URL+"/wallet/broadcasttransaction", structuredVis)
	if resVis["result"] != true || resVis["txid"] != wantHash {
		t.Fatalf("structured visible=true broadcast = %+v, want txid=%s", resVis, wantHash)
	}
	if stub.lastBroadcastTx == nil || len(stub.lastBroadcastTx.Proto().GetPqAuthSig()) != 1 ||
		stub.lastBroadcastTx.Proto().GetPqAuthSig()[0].GetScheme() != corepb.PQScheme_ML_DSA_44 {
		t.Fatalf("pq_auth_sig not preserved on broadcast: %+v", stub.lastBroadcastTx)
	}

	// (a3) Structured SetAccountIdContract with visible=true (UTF-8 account_id, no raw_data_hex).
	setAcctAny, _ := anypb.New(&contractpb.SetAccountIdContract{
		OwnerAddress: owner.Bytes(),
		AccountId:    []byte("alice_acct_id"),
	})
	setAcctTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_SetAccountIdContract, Parameter: setAcctAny}},
			Timestamp:  1700000000000,
			Expiration: 1700000060000,
		},
	}
	wantSetAcctHash := types.NewTransactionFromPB(setAcctTx).Hash().Hex()
	structuredSetAcct := fmt.Sprintf(`{
		"raw_data": {
			"contract": [{
				"type": "SetAccountIdContract",
				"parameter": {
					"type_url": "type.googleapis.com/protocol.SetAccountIdContract",
					"value": {"owner_address": "%s", "account_id": "alice_acct_id"}
				}
			}],
			"timestamp": 1700000000000,
			"expiration": 1700000060000
		},
		"visible": true
	}`, crypto.AddressToBase58(owner))
	resSetAcct := postJSON(t, srv.URL+"/wallet/broadcasttransaction", structuredSetAcct)
	if resSetAcct["result"] != true || resSetAcct["txid"] != wantSetAcctHash {
		t.Fatalf("structured SetAccountIdContract visible=true = %+v, want txid=%s", resSetAcct, wantSetAcctHash)
	}

	// (a4) Structured ProposalCreateContract with TRON map array parameters (no raw_data_hex).
	propAny, _ := anypb.New(&contractpb.ProposalCreateContract{
		OwnerAddress: owner.Bytes(),
		Parameters:   map[int64]int64{19: 259200000, 0: 100000},
	})
	propTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_ProposalCreateContract, Parameter: propAny}},
			Timestamp:  1700000000000,
			Expiration: 1700000060000,
		},
	}
	structuredProp := fmt.Sprintf(`{
		"raw_data": {
			"contract": [{
				"type": "ProposalCreateContract",
				"parameter": {
					"type_url": "type.googleapis.com/protocol.ProposalCreateContract",
					"value": {
						"owner_address": "%s",
						"parameters": [{"key": 19, "value": 259200000}, {"key": 0, "value": 100000}]
					}
				}
			}],
			"timestamp": 1700000000000,
			"expiration": 1700000060000
		},
		"visible": true
	}`, crypto.AddressToBase58(owner))
	resProp := postJSON(t, srv.URL+"/wallet/broadcasttransaction", structuredProp)
	if resProp["result"] != true {
		t.Fatalf("structured ProposalCreateContract broadcast = %+v", resProp)
	}
	if stub.lastBroadcastTx == nil || len(stub.lastBroadcastTx.Proto().GetRawData().GetContract()) != 1 {
		t.Fatalf("ProposalCreateContract not decoded into tx")
	}
	var decodedProp contractpb.ProposalCreateContract
	if err := stub.lastBroadcastTx.Proto().GetRawData().GetContract()[0].GetParameter().UnmarshalTo(&decodedProp); err != nil {
		t.Fatalf("unmarshal decoded ProposalCreateContract: %v", err)
	}
	if !bytes.Equal(decodedProp.OwnerAddress, owner.Bytes()) || decodedProp.Parameters[19] != 259200000 || decodedProp.Parameters[0] != 100000 {
		t.Fatalf("decoded ProposalCreateContract = %+v, want %+v", &decodedProp, propTx)
	}

	// (b) raw_data_hex only.
	resHexOnly := postJSON(t, srv.URL+"/wallet/broadcasttransaction", fmt.Sprintf(`{"raw_data_hex":"%s","signature":["%s"]}`, rawHex, sigHex))
	if resHexOnly["result"] != true || resHexOnly["txid"] != wantHash {
		t.Fatalf("raw_data_hex broadcast = %+v, want txid=%s", resHexOnly, wantHash)
	}

	// (c) Both raw_data_hex and raw_data: raw_data_hex takes precedence.
	resBoth := postJSON(t, srv.URL+"/wallet/broadcasttransaction", fmt.Sprintf(`{"raw_data_hex":"%s","raw_data":{"timestamp":1},"signature":["%s"]}`, rawHex, sigHex))
	if resBoth["result"] != true || resBoth["txid"] != wantHash {
		t.Fatalf("both raw_data_hex+raw_data broadcast = %+v, want txid=%s", resBoth, wantHash)
	}

	// (d) Oversized body triggers HTTP 413 Request Entity Too Large.
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)
	limited := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 32)
		mux.ServeHTTP(w, r)
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/wallet/broadcasttransaction", strings.NewReader(structuredHex))
	limited.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized broadcast status = %d, want 413", rec.Code)
	}
}

// API-10: buildPermission always hex-decodes 32-byte operations even with visible=true.
func TestHTTP_AccountPermissionUpdateOperationsVisibleTrue(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	opsHex := "7fff1fc0037e0000000000000000000000000000000000000000000000000000"
	wantOps, _ := hex.DecodeString(opsHex)

	stub := &auditHTTPStub{
		txByBuilder: sampleTransferTx(owner, owner, 0),
	}
	srv := newSolidTestServer(t, stub)
	defer srv.Close()

	body := fmt.Sprintf(`{
		"owner_address": "%s",
		"owner": {"type": 0, "permission_name": "owner", "threshold": 1, "keys": [{"address": "%s", "weight": 1}]},
		"actives": [{"type": 2, "permission_name": "active0", "threshold": 1, "operations": "%s", "keys": [{"address": "%s", "weight": 1}]}],
		"visible": true
	}`, crypto.AddressToBase58(owner), crypto.AddressToBase58(owner), opsHex, crypto.AddressToBase58(owner))

	resp, err := http.Post(srv.URL+"/wallet/accountpermissionupdate", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST accountpermissionupdate: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if stub.lastPermUpdate == nil || len(stub.lastPermUpdate.Actives) != 1 || !bytes.Equal(stub.lastPermUpdate.Actives[0].Operations, wantOps) {
		t.Fatalf("operations = %x (len=%d), want %x (32 bytes)", stub.lastPermUpdate.GetActives()[0].GetOperations(), len(stub.lastPermUpdate.GetActives()[0].GetOperations()), wantOps)
	}

	// Non-hex operations must be rejected with HTTP 400 even when visible=true.
	badBody := strings.Replace(body, opsHex, "not-valid-hex!!!", 1)
	badResp, err := http.Post(srv.URL+"/wallet/accountpermissionupdate", "application/json", strings.NewReader(badBody))
	if err != nil {
		t.Fatalf("POST bad accountpermissionupdate: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("non-hex operations status = %d, want 400", badResp.StatusCode)
	}
}

// API-11: /wallet/getaccountbyid decodes hex when visible=false, UTF-8 when visible=true, rejects bad hex.
func TestHTTP_GetAccountByIdVisibleSemantics(t *testing.T) {
	addr := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x44}, 20)...))
	stub := &stubBackend{
		accountByID: types.NewAccount(addr, corepb.AccountType_Normal),
	}
	srv := newTestServer(t, stub)
	defer srv.Close()

	// visible=false decodes hex ("616c696365" -> "alice").
	resHex := postJSON(t, srv.URL+"/wallet/getaccountbyid", `{"account_id":"616c696365","visible":false}`)
	if string(stub.lastAccountIDLookup) != "alice" || resHex["address"] != hex.EncodeToString(addr.Bytes()) {
		t.Fatalf("visible=false lookup=%q resp=%+v", stub.lastAccountIDLookup, resHex)
	}

	// visible=true uses UTF-8 directly and emits Base58Check address.
	resVis := postJSON(t, srv.URL+"/wallet/getaccountbyid", `{"account_id":"alice","visible":true}`)
	if string(stub.lastAccountIDLookup) != "alice" || resVis["address"] != crypto.AddressToBase58(addr) {
		t.Fatalf("visible=true lookup=%q resp=%+v", stub.lastAccountIDLookup, resVis)
	}

	// visible=false with malformed hex -> HTTP 400.
	badResp, err := http.Post(srv.URL+"/wallet/getaccountbyid", "application/json", strings.NewReader(`{"account_id":"zzzz"}`))
	if err != nil {
		t.Fatalf("POST bad hex: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad hex status = %d, want 400", badResp.StatusCode)
	}
}

// API-12 + API-27: /wallet/getaccountnet & /wallet/getaccountresource TRON JSON numbers, asset maps, int64_as_string, absent -> {}.
func TestHTTP_AccountNetAndResourceTRONJSONAndAbsent(t *testing.T) {
	stub := &stubBackend{
		accountNet: &apipb.AccountNetMessage{
			FreeNetUsed:   100,
			FreeNetLimit:  1500,
			NetLimit:      2000,
			AssetNetUsed:  map[string]int64{"1000001": 50},
			AssetNetLimit: map[string]int64{"1000001": 5000},
		},
		accountResource: nil,
	}
	srv := newTestServer(t, stub)
	defer srv.Close()

	// Default getaccountnet: numeric int64 and TRON [{"key":...,"value":...}] asset maps.
	netRes := postJSON(t, srv.URL+"/wallet/getaccountnet", `{"address":"4101"}`)
	if netRes["freeNetUsed"] != float64(100) || netRes["NetLimit"] != float64(2000) {
		t.Fatalf("getaccountnet numbers = %+v", netRes)
	}
	usedArr, ok := netRes["assetNetUsed"].([]any)
	if !ok || len(usedArr) != 1 {
		t.Fatalf("assetNetUsed must be TRON array, got %T: %+v", netRes["assetNetUsed"], netRes["assetNetUsed"])
	}
	entry := usedArr[0].(map[string]any)
	if entry["key"] != "1000001" || entry["value"] != float64(50) {
		t.Fatalf("assetNetUsed[0] = %+v", entry)
	}

	// GET int64_as_string=true quotes int64 values as strings.
	getResp, err := http.Get(srv.URL + "/wallet/getaccountnet?address=4101&int64_as_string=true")
	if err != nil {
		t.Fatalf("GET getaccountnet: %v", err)
	}
	var netStr map[string]any
	if err := json.NewDecoder(getResp.Body).Decode(&netStr); err != nil {
		t.Fatalf("decode getaccountnet: %v", err)
	}
	getResp.Body.Close()
	if netStr["freeNetUsed"] != "100" || netStr["NetLimit"] != "2000" {
		t.Fatalf("getaccountnet int64_as_string = %+v", netStr)
	}

	// Absent account on getaccountresource returns {}.
	emptyRes := postJSON(t, srv.URL+"/wallet/getaccountresource", `{"address":"4101"}`)
	if len(emptyRes) != 0 {
		t.Fatalf("absent getaccountresource = %+v, want {}", emptyRes)
	}

	// Populated accountResource emits assetNetUsed / assetNetLimit as TRON arrays.
	stub.accountResource = &tronapi.AccountResource{
		FreeNetLimit:  1500,
		AssetNetUsed:  tronapi.AssetNetMap{"1000002": 10},
		AssetNetLimit: tronapi.AssetNetMap{"1000002": 999},
	}
	popRes := postJSON(t, srv.URL+"/wallet/getaccountresource", `{"address":"4101"}`)
	resLimitArr, ok := popRes["assetNetLimit"].([]any)
	if !ok || len(resLimitArr) != 1 {
		t.Fatalf("accountresource assetNetLimit = %T %+v", popRes["assetNetLimit"], popRes["assetNetLimit"])
	}
}

// API-13: /wallet/getassetissuelistbyname returns all duplicate-name matches in TRON JSON (hex/Base58 + UTF-8 + int64_as_string).
func TestHTTP_GetAssetIssueListByNameTRONJSON(t *testing.T) {
	owner1 := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x55}, 20)...))
	owner2 := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x66}, 20)...))
	stub := &auditHTTPStub{
		assets: []*contractpb.AssetIssueContract{
			{
				Id:           "1000009",
				OwnerAddress: owner1.Bytes(),
				Name:         []byte("SunToken"),
				Abbr:         []byte("SUN"),
				TotalSupply:  1000000000,
			},
			{
				Id:           "1000010",
				OwnerAddress: owner2.Bytes(),
				Name:         []byte("OtherToken"),
				Abbr:         []byte("OTH"),
				TotalSupply:  500,
			},
			{
				Id:           "1000011",
				OwnerAddress: owner2.Bytes(),
				Name:         []byte("SunToken"),
				Abbr:         []byte("SUN2"),
				TotalSupply:  2000000000,
			},
		},
	}
	srv := newSolidTestServer(t, stub)
	defer srv.Close()

	// visible=false: hex owner_address and hex name, numeric total_supply, BOTH duplicate-name matches returned.
	resFalse := postJSON(t, srv.URL+"/wallet/getassetissuelistbyname", `{"value":"53756e546f6b656e","visible":false}`)
	arrFalse := resFalse["assetIssue"].([]any)
	if len(arrFalse) != 2 {
		t.Fatalf("visible=false assetIssue len = %d, want 2: %+v", len(arrFalse), arrFalse)
	}
	itemFalse := arrFalse[0].(map[string]any)
	itemFalse2 := arrFalse[1].(map[string]any)
	if itemFalse["owner_address"] != hex.EncodeToString(owner1.Bytes()) ||
		itemFalse["name"] != hex.EncodeToString([]byte("SunToken")) ||
		itemFalse["total_supply"] != float64(1000000000) ||
		itemFalse2["id"] != "1000011" {
		t.Fatalf("visible=false assetIssue = %+v", arrFalse)
	}

	// GET visible=true + int64_as_string=true: Base58Check owner_address, UTF-8 name, quoted int64, BOTH matches returned.
	getResp, err := http.Get(srv.URL + "/wallet/getassetissuelistbyname?value=SunToken&visible=true&int64_as_string=true")
	if err != nil {
		t.Fatalf("GET getassetissuelistbyname: %v", err)
	}
	var resTrue map[string]any
	if err := json.NewDecoder(getResp.Body).Decode(&resTrue); err != nil {
		t.Fatalf("decode getassetissuelistbyname: %v", err)
	}
	getResp.Body.Close()
	arrTrue := resTrue["assetIssue"].([]any)
	if len(arrTrue) != 2 {
		t.Fatalf("visible=true assetIssue len = %d, want 2: %+v", len(arrTrue), arrTrue)
	}
	itemTrue := arrTrue[0].(map[string]any)
	itemTrue2 := arrTrue[1].(map[string]any)
	if itemTrue["owner_address"] != crypto.AddressToBase58(owner1) ||
		itemTrue["name"] != "SunToken" ||
		itemTrue["total_supply"] != "1000000000" ||
		itemTrue2["owner_address"] != crypto.AddressToBase58(owner2) ||
		itemTrue2["total_supply"] != "2000000000" {
		t.Fatalf("visible=true assetIssue = %+v", arrTrue)
	}
}

// API-15: Tx-builder handlers and all 4 block-read handlers propagate visible=true across Full/Solidity/PBFT.
func TestHTTP_VisiblePropagationTxBuildersAndBlockReads(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	to := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	witness := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...))
	ownerB58 := crypto.AddressToBase58(owner)
	toB58 := crypto.AddressToBase58(to)
	witnessB58 := crypto.AddressToBase58(witness)

	blk := sampleBlockWithTransfer(10, witness, owner, to)
	stub := &auditHTTPStub{
		solidStubBackend: solidStubBackend{
			stubBackend: stubBackend{
				blocks:        map[uint64]*types.Block{10: blk},
				triggerResult: &tronapi.TriggerResult{Result: []byte{0x01}, EnergyUsed: 100},
			},
			solidNum: 10,
			pbftNum:  10,
		},
		curBlock:    blk,
		rangeBlocks: []*types.Block{blk},
		txByBuilder: sampleTransferTx(owner, to, 555),
	}
	srv := newSolidTestServer(t, stub)
	defer srv.Close()

	// Representative tx builders with visible=true must emit "visible": true and Base58 owner_address.
	txCases := []struct {
		path string
		body string
		wrap bool // triggersmartcontract nests tx under "transaction"
	}{
		{"/wallet/createtransaction", fmt.Sprintf(`{"owner_address":"%s","to_address":"%s","amount":555,"visible":true}`, ownerB58, toB58), false},
		{"/wallet/triggersmartcontract", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","function_selector":"f()","visible":true}`, ownerB58, toB58), true},
		{"/wallet/deploycontract", fmt.Sprintf(`{"owner_address":"%s","bytecode":"6000","visible":true}`, ownerB58), false},
		{"/wallet/transferasset", fmt.Sprintf(`{"owner_address":"%s","to_address":"%s","asset_name":"1000001","amount":10,"visible":true}`, ownerB58, toB58), false},
		{"/wallet/freezebalancev2", fmt.Sprintf(`{"owner_address":"%s","frozen_balance":1000000,"resource":"BANDWIDTH","visible":true}`, ownerB58), false},
		{"/wallet/proposalcreate", fmt.Sprintf(`{"owner_address":"%s","parameters":[{"key":0,"value":100}],"visible":true}`, ownerB58), false},
		{"/wallet/exchangecreate", fmt.Sprintf(`{"owner_address":"%s","first_token_id":"_","first_token_balance":100,"second_token_id":"1000001","second_token_balance":200,"visible":true}`, ownerB58), false},
	}
	for _, tc := range txCases {
		res := postJSON(t, srv.URL+tc.path, tc.body)
		txObj := res
		if tc.wrap {
			txObj = res["transaction"].(map[string]any)
		}
		if txObj["visible"] != true {
			t.Fatalf("%s missing visible:true in %+v", tc.path, txObj)
		}
		rawBytes, _ := json.Marshal(txObj)
		if !strings.Contains(string(rawBytes), ownerB58) {
			t.Fatalf("%s did not encode Base58 owner %s: %s", tc.path, ownerB58, rawBytes)
		}
	}

	// All 4 block-read endpoints across /wallet, /walletsolidity, /walletpbft with visible=true.
	for _, prefix := range []string{"/wallet", "/walletsolidity", "/walletpbft"} {
		for _, tc := range []struct {
			name string
			path string
			body string
		}{
			{"getnowblock", prefix + "/getnowblock", `{"visible":true}`},
			{"getblockbynum", prefix + "/getblockbynum", `{"num":10,"visible":true}`},
			{"getblockbyid", prefix + "/getblockbyid", fmt.Sprintf(`{"value":"%s","visible":true}`, blk.Hash().Hex())},
			{"getblockbylimitnext", prefix + "/getblockbylimitnext", `{"startNum":10,"endNum":11,"visible":true}`},
		} {
			resp, err := http.Post(srv.URL+tc.path, "application/json", strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("POST %s: %v", tc.path, err)
			}
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("POST %s status = %d, body=%s", tc.path, resp.StatusCode, raw)
			}
			if !strings.Contains(string(raw), witnessB58) || !strings.Contains(string(raw), ownerB58) {
				t.Fatalf("POST %s visible=true missing Base58 witness/owner (%s/%s): %s", tc.path, witnessB58, ownerB58, raw)
			}
		}
	}

	// Direct httptest.NewRequest with nil Body on GET query-param handlers must NOT panic and must return 200.
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)
	getPaths := []string{
		"/wallet/getblockbynum?num=10",
		"/wallet/getblockbynum?num=10&visible=true",
		"/wallet/getblockbyid?value=" + blk.Hash().Hex() + "&visible=true",
		"/wallet/getblockbylimitnext?startNum=10&endNum=11&visible=true",
		"/walletsolidity/getblockbylimitnext?startNum=10&endNum=11&visible=true",
		"/walletpbft/getblockbylimitnext?startNum=10&endNum=11&visible=true",
		"/wallet/getpaginatedproposallist?offset=0&limit=5",
		"/wallet/getpaginatedassetissuelist?offset=0&limit=5&visible=true",
		"/wallet/getpaginatedexchangelist?offset=0&limit=5&visible=true",
		"/wallet/gettransactioninfobyblocknum?num=10&visible=true",
	}
	for _, p := range getPaths {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, p, nil)
		req.Body = nil
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s (nil body) status = %d, body = %s", p, rec.Code, rec.Body.String())
		}
	}
}

// API-04 / API-16 / API-28: HTTP triggerconstantcontract & triggersmartcontract preserve empty constant_result [""],
// simulated transaction, REVERT result semantics, and empty contract_address deployment simulation.
func TestHTTP_TriggerConstantAndSmartContractParity(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	contract := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	simTx := sampleTransferTx(owner, contract, 0)
	simTx.Ret = []*corepb.Transaction_Result{{Ret: corepb.Transaction_Result_FAILED, ContractRet: corepb.Transaction_Result_REVERT}}
	stub := &stubBackend{
		triggerResult: &tronapi.TriggerResult{
			Result:        []byte{}, // 0-byte result must serialize as [""]
			EnergyUsed:    777,
			EnergyPenalty: 12,
			Transaction:   simTx,
			Reverted:      true,
			RuntimeError:  "REVERT opcode executed",
		},
		triggerErr: vm.ErrExecutionReverted,
	}
	srv := newTestServer(t, stub)
	defer srv.Close()

	// triggerconstantcontract on REVERT with empty output: result.result=true, constant_result=[""], transaction present with visible=true.
	res := postJSON(t, srv.URL+"/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`,
		crypto.AddressToBase58(owner), crypto.AddressToBase58(contract),
	))
	resObj := res["result"].(map[string]any)
	if resObj["result"] != true || resObj["message"] != hex.EncodeToString([]byte("REVERT opcode executed")) {
		t.Fatalf("REVERT triggerconstantcontract result = %+v", resObj)
	}
	cr, ok := res["constant_result"].([]any)
	if !ok || len(cr) != 1 || cr[0] != "" {
		t.Fatalf("REVERT constant_result = %#v, want [\"\"]", res["constant_result"])
	}
	txObj, ok := res["transaction"].(map[string]any)
	if !ok || txObj["visible"] != true {
		t.Fatalf("REVERT transaction missing/not visible: %+v", res["transaction"])
	}

	// Empty contract_address with non-empty data succeeds on both triggerconstantcontract and estimateenergy (deployment simulation).
	stub.triggerErr = nil
	stub.triggerResult.Reverted = false
	deployConst := postJSON(t, srv.URL+"/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%x","data":"60006000f3"}`, owner.Bytes(),
	))
	if deployConst["result"].(map[string]any)["result"] != true {
		t.Fatalf("deploy triggerconstantcontract = %+v", deployConst)
	}
	deployEst := postJSON(t, srv.URL+"/wallet/estimateenergy", fmt.Sprintf(
		`{"owner_address":"%x","data":"60006000f3"}`, owner.Bytes(),
	))
	if deployEst["result"].(map[string]any)["result"] != true {
		t.Fatalf("deploy estimateenergy = %+v", deployEst)
	}
}

// API-44: Streaming TRON JSON equivalence across TransactionInfo, AssetIssue, Exchange, and Block lists.
func TestHTTP_StreamingListEndpointsGoldenEquivalence(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	to := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	witness := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...))

	txInfo := &corepb.TransactionInfo{
		Id:              bytes.Repeat([]byte{0xaa}, 32),
		Fee:             12345,
		BlockNumber:     99,
		BlockTimeStamp:  1700000000000,
		ContractAddress: owner.Bytes(),
		Receipt: &corepb.ResourceReceipt{
			EnergyUsage:      500,
			EnergyUsageTotal: 500,
			Result:           corepb.Transaction_Result_SUCCESS,
		},
	}
	asset := &contractpb.AssetIssueContract{
		Id:           "1000001",
		OwnerAddress: owner.Bytes(),
		Name:         []byte("Gold"),
		Abbr:         []byte("GLD"),
		TotalSupply:  5000000,
	}
	exchange := &corepb.Exchange{
		ExchangeId:         7,
		CreatorAddress:     owner.Bytes(),
		CreateTime:         1700000000000,
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1000,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 2000,
	}
	blk1 := sampleBlockWithTransfer(10, witness, owner, to)
	blk2 := sampleBlockWithTransfer(11, witness, owner, to)

	stub := &auditHTTPStub{
		solidStubBackend: solidStubBackend{
			stubBackend: stubBackend{
				exchanges: []*corepb.Exchange{exchange},
			},
		},
		txInfos:     []*corepb.TransactionInfo{txInfo},
		assets:      []*contractpb.AssetIssueContract{asset},
		rangeBlocks: []*types.Block{blk1, blk2},
	}
	srv := newSolidTestServer(t, stub)
	defer srv.Close()

	// Verify streaming list endpoints produce valid TRON JSON with exact field values.
	resp, err := http.Post(srv.URL+"/wallet/gettransactioninfobyblocknum", "application/json", strings.NewReader(`{"num":99}`))
	if err != nil {
		t.Fatalf("POST gettransactioninfobyblocknum: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var infosOut []map[string]any
	if err := json.Unmarshal(raw, &infosOut); err != nil || len(infosOut) != 1 ||
		infosOut[0]["id"] != strings.Repeat("aa", 32) || infosOut[0]["fee"] != float64(12345) {
		t.Fatalf("gettransactioninfobyblocknum unexpected output: err=%v body=%s", err, raw)
	}

	assetRes := postJSON(t, srv.URL+"/wallet/getassetissuelist", `{}`)
	assetArr := assetRes["assetIssue"].([]any)
	assetItem := assetArr[0].(map[string]any)
	if assetItem["owner_address"] != hex.EncodeToString(owner.Bytes()) || assetItem["total_supply"] != float64(5000000) {
		t.Fatalf("getassetissuelist unexpected output: %+v", assetItem)
	}

	exRes := postJSON(t, srv.URL+"/wallet/listexchanges", `{}`)
	exArr := exRes["exchanges"].([]any)
	exItem := exArr[0].(map[string]any)
	if exItem["creator_address"] != hex.EncodeToString(owner.Bytes()) || exItem["exchange_id"] != float64(7) {
		t.Fatalf("listexchanges unexpected output: %+v", exItem)
	}

	// Verify visible=true propagates on ALL migrated streaming list endpoints.
	ownerB58 := crypto.AddressToBase58(owner)
	visInfoResp, err := http.Get(srv.URL + "/wallet/gettransactioninfobyblocknum?num=99&visible=true")
	if err != nil {
		t.Fatalf("GET gettransactioninfobyblocknum visible=true: %v", err)
	}
	visInfoRaw, _ := io.ReadAll(visInfoResp.Body)
	visInfoResp.Body.Close()
	if !strings.Contains(string(visInfoRaw), ownerB58) {
		t.Fatalf("gettransactioninfobyblocknum visible=true missing Base58 %s: %s", ownerB58, visInfoRaw)
	}
	for _, tc := range []struct {
		url      string
		wantText string
	}{
		{"/wallet/getassetissuelist?visible=true", `"Gold"`},
		{"/wallet/getpaginatedassetissuelist?offset=0&limit=10&visible=true", `"Gold"`},
		{"/wallet/listexchanges?visible=true", ownerB58},
		{"/wallet/getpaginatedexchangelist?offset=0&limit=10&visible=true", ownerB58},
	} {
		r, err := http.Get(srv.URL + tc.url)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.url, err)
		}
		b, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != http.StatusOK || !strings.Contains(string(b), ownerB58) || !strings.Contains(string(b), tc.wantText) {
			t.Fatalf("GET %s status=%d missing %s/%s: %s", tc.url, r.StatusCode, ownerB58, tc.wantText, b)
		}
	}

	// Verify multi-block writeBlockList streaming produces valid JSON with 2 blocks.
	resp, err = http.Post(srv.URL+"/wallet/getblockbylimitnext", "application/json", strings.NewReader(`{"startNum":10,"endNum":12}`))
	if err != nil {
		t.Fatalf("POST getblockbylimitnext: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	var parsed struct {
		Block []map[string]any `json:"block"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || len(parsed.Block) != 2 {
		t.Fatalf("writeBlockList decoded %d blocks (err=%v): %s", len(parsed.Block), err, raw)
	}
}

type chunkRecordingWriter struct {
	header      http.Header
	status      int
	writeCalls  int
	maxChunk    int
	totalBytes  int
	failOnWrite int // 1-indexed write call to fail; 0 = never fail
	buf         bytes.Buffer
	captureBody bool
}

func (w *chunkRecordingWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *chunkRecordingWriter) WriteHeader(code int) { w.status = code }

func (w *chunkRecordingWriter) Write(p []byte) (int, error) {
	w.writeCalls++
	if w.failOnWrite > 0 && w.writeCalls == w.failOnWrite {
		return 0, errors.New("simulated client disconnect")
	}
	if len(p) > w.maxChunk {
		w.maxChunk = len(p)
	}
	w.totalBytes += len(p)
	if w.captureBody {
		w.buf.Write(p)
	}
	return len(p), nil
}

// API-44: Streaming chunk-bounded flushes and immediate early abort on write failure.
func TestHTTP_StreamingChunkBoundedFlushAndEarlyAbortOnWriteError(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	to := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	witness := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...))

	blocks := make([]*types.Block, 100)
	for i := range blocks {
		txs := make([]*corepb.Transaction, 20)
		for j := range txs {
			txs[j] = sampleTransferTx(owner, to, int64(1000+j))
		}
		blocks[i] = types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(1000 + i),
					Timestamp:      1700000000000 + int64(i)*3000,
					WitnessAddress: witness.Bytes(),
				},
			},
			Transactions: txs,
		})
	}
	stub := &auditHTTPStub{rangeBlocks: blocks}
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	// (a) Healthy stream emits multiple bounded chunks with maxChunk << totalBytes and valid JSON.
	rec := &chunkRecordingWriter{captureBody: true}
	req := httptest.NewRequest(http.MethodPost, "/wallet/getblockbylimitnext", strings.NewReader(`{"startNum":1000,"endNum":1100}`))
	mux.ServeHTTP(rec, req)
	if rec.writeCalls < 4 {
		t.Fatalf("writeBlockList writeCalls = %d, want >= 4 bounded streaming flushes", rec.writeCalls)
	}
	if rec.maxChunk*3 >= rec.totalBytes {
		t.Fatalf("writeBlockList maxChunk=%d not bounded well below totalBytes=%d", rec.maxChunk, rec.totalBytes)
	}
	var decoded struct {
		Block []map[string]any `json:"block"`
	}
	if err := json.Unmarshal(rec.buf.Bytes(), &decoded); err != nil || len(decoded.Block) != 100 {
		t.Fatalf("streamed JSON decode failed: err=%v blocks=%d", err, len(decoded.Block))
	}

	// (b) Write error on chunk #2 must immediately stop encoding/writing remaining blocks.
	failRec := &chunkRecordingWriter{failOnWrite: 2}
	req2 := httptest.NewRequest(http.MethodPost, "/wallet/getblockbylimitnext", strings.NewReader(`{"startNum":1000,"endNum":1100}`))
	mux.ServeHTTP(failRec, req2)
	if failRec.writeCalls != 2 {
		t.Fatalf("writeBlockList continued writing after error: writeCalls = %d, want 2", failRec.writeCalls)
	}
}

func BenchmarkWriteTransactionInfoByBlockNum(b *testing.B) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	infos := make([]*corepb.TransactionInfo, 200)
	for i := range infos {
		id := make([]byte, 32)
		id[0] = byte(i)
		infos[i] = &corepb.TransactionInfo{
			Id:              id,
			Fee:             int64(1000 + i),
			BlockNumber:     50_000_000,
			BlockTimeStamp:  1700000000000,
			ContractAddress: owner.Bytes(),
			Receipt: &corepb.ResourceReceipt{
				EnergyUsage:      25000,
				EnergyUsageTotal: 25000,
				NetUsage:         345,
				Result:           corepb.Transaction_Result_SUCCESS,
			},
			Log: []*corepb.TransactionInfo_Log{{
				Address: owner.Bytes()[1:],
				Topics:  [][]byte{bytes.Repeat([]byte{0x01}, 32), bytes.Repeat([]byte{0x02}, 32)},
				Data:    bytes.Repeat([]byte{0xab}, 64),
			}},
		}
	}
	stub := &auditHTTPStub{txInfos: infos}
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	b.ReportAllocs()
	for b.Loop() {
		req := httptest.NewRequest(http.MethodGet, "/wallet/gettransactioninfobyblocknum?num=50000000", nil)
		w := &chunkRecordingWriter{}
		mux.ServeHTTP(w, req)
		if w.totalBytes == 0 {
			b.Fatalf("empty streaming response")
		}
	}
}

func BenchmarkWriteBlockList(b *testing.B) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	to := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	witness := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...))

	blocks := make([]*types.Block, 100)
	for i := range blocks {
		txs := make([]*corepb.Transaction, 20)
		for j := range txs {
			txs[j] = sampleTransferTx(owner, to, int64(1000+j))
		}
		blocks[i] = types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(1000 + i),
					Timestamp:      1700000000000 + int64(i)*3000,
					WitnessAddress: witness.Bytes(),
				},
			},
			Transactions: txs,
		})
	}
	stub := &auditHTTPStub{rangeBlocks: blocks}
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	body := []byte(`{"startNum":1000,"endNum":1100}`)
	b.ReportAllocs()
	for b.Loop() {
		req := httptest.NewRequest(http.MethodPost, "/wallet/getblockbylimitnext", bytes.NewReader(body))
		w := &chunkRecordingWriter{}
		mux.ServeHTTP(w, req)
		if w.writeCalls < 4 || w.totalBytes == 0 {
			b.Fatalf("expected chunked stream, got writes=%d bytes=%d", w.writeCalls, w.totalBytes)
		}
	}
}
