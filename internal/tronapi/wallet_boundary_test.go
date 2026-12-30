package tronapi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mr-tron/base58"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type walletBoundaryBackend struct {
	stubBackend
	acc       *types.Account
	asset     *contractpb.AssetIssueContract
	assetID   int64
	orderKey  []byte
	preflight error
}

func (b *walletBoundaryBackend) LatestPbftBlockNum() (int64, error) { return 0, nil }
func (b *walletBoundaryBackend) TriggerConstantContractWithOptionsAtContext(context.Context, common.Address, common.Address, []byte, tronapi.ContractCallOptions, uint64) (*tronapi.TriggerResult, error) {
	return b.triggerResult, b.triggerErr
}
func (b *walletBoundaryBackend) GetAccount(common.Address) (*types.Account, error) { return b.acc, nil }
func (b *walletBoundaryBackend) GetAssetIssueByAccount(common.Address) (*contractpb.AssetIssueContract, error) {
	return b.asset, nil
}
func (b *walletBoundaryBackend) GetAssetIssueByID(id int64) (*contractpb.AssetIssueContract, error) {
	b.assetID = id
	return b.asset, nil
}
func (b *walletBoundaryBackend) GetMarketOrderByID(id []byte) (*corepb.MarketOrder, error) {
	b.orderKey = id
	if bytes.Equal(id, []byte{0xab, 0xcd}) {
		return &corepb.MarketOrder{OrderId: id, OwnerAddress: b.asset.OwnerAddress}, nil
	}
	if bytes.Equal(id, []byte{0x02}) {
		return nil, errors.New("order not found in store")
	}
	return nil, nil
}
func (b *walletBoundaryBackend) GetMarketOrderByIDAt([]byte, uint64) (*corepb.MarketOrder, error) {
	return nil, prunedHistoryErr("pruned order")
}
func (b *walletBoundaryBackend) CheckBroadcastPreconditions(*types.Transaction) error {
	return b.preflight
}

func TestApprovedListPermissionErrorsAndWeight(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	acc := types.NewAccount(owner, corepb.AccountType_Normal)
	b := &walletBoundaryBackend{acc: acc}
	tx, err := tronapi.BuildTransaction(1, make([]byte, 32), 1, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{OwnerAddress: owner[:]}, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := tx.RawData.Contract[0]
	check := func(reason string) {
		t.Helper()
		w := tronapi.EvaluateTransactionSignWeight(b, tx)
		a := tronapi.EvaluateTransactionApprovedList(b, tx)
		if w.Result.Code != apipb.TransactionSignWeight_Result_PERMISSION_ERROR || w.Result.Message != reason || len(w.ApprovedList) != 0 {
			t.Fatalf("weight=%v want %s", w.Result, reason)
		}
		if a.Result.Code != apipb.TransactionApprovedList_Result_OTHER_ERROR || a.Result.Message != "class org.tron.core.exception.PermissionException : "+reason || len(a.ApprovedList) != 0 {
			t.Fatalf("approved=%v want %s", a.Result, reason)
		}
	}
	c.PermissionId = 2
	check("Permission for this, does not exist!")
	perm := &corepb.Permission{Id: 2, Threshold: 2, Operations: make([]byte, 32)}
	acc.Proto().ActivePermission = []*corepb.Permission{perm}
	check("Permission type is wrong!")
	perm.Type = corepb.Permission_Active
	check("Permission denied!")
	perm.Operations[0] = 2
	hash := types.CanonicalJavaTransactionHash(types.NewTransactionFromPB(tx))
	sig, err := crypto.Sign(hash.Bytes(), key)
	if err != nil {
		t.Fatal(err)
	}
	tx.Signature = [][]byte{sig}
	check("Signature count is 1 more than key counts of permission : 0")
	perm.Keys = []*corepb.Key{{Address: make([]byte, 21), Weight: 1}}
	check(fmt.Sprintf("%x is signed by %s but it is not contained of permission.", hash.Bytes(), crypto.AddressToBase58(owner)))
	perm.Keys = append(perm.Keys, &corepb.Key{Address: owner[:], Weight: 1})
	if a := tronapi.EvaluateTransactionApprovedList(b, tx); a.Result.Code != apipb.TransactionApprovedList_Result_SUCCESS || len(a.ApprovedList) != 1 {
		t.Fatalf("partial quorum = %v", a)
	}
	tx.Signature = append(tx.Signature, sig)
	check(crypto.AddressToBase58(owner) + " has signed twice!")
}

func TestBroadcastPrecedenceAndReturnCodes(t *testing.T) {
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{}}}})
	for _, tc := range []struct {
		err  error
		want apipb.ReturnResponseCode
	}{
		{fmt.Errorf("wrapped: %w", txpool.ErrAlreadyKnown), apipb.Return_DUP_TRANSACTION_ERROR},
		{txpool.ErrPoolFull, apipb.Return_SERVER_BUSY},
		{errors.New("transaction expiration out of range"), apipb.Return_TRANSACTION_EXPIRATION_ERROR},
		{errors.New("TAPOS check failed"), apipb.Return_TAPOS_ERROR},
		{errors.New("transaction size exceeds maximum"), apipb.Return_TOO_BIG_TRANSACTION_ERROR},
		{errors.New("permission_id not configured"), apipb.Return_SIGERROR},
		{errors.New("bandwidth"), apipb.Return_BANDWITH_ERROR},
		{errors.New("block unsolidified"), apipb.Return_BLOCK_UNSOLIDIFIED},
		{errors.New("no connection"), apipb.Return_NO_CONNECTION},
		{errors.New("Effective connection:1 lt minEffectiveConnection:2"), apipb.Return_NOT_ENOUGH_EFFECTIVE_CONNECTION},
		{&tronapi.ContractInfraError{Err: errors.New("signature read failed")}, apipb.Return_OTHER_ERROR},
		{&tronapi.ContractExeError{Msg: "revert"}, apipb.Return_CONTRACT_EXE_ERROR},
		{&tronapi.ContractValidateError{Msg: "permission"}, apipb.Return_CONTRACT_VALIDATE_ERROR},
	} {
		b := &walletBoundaryBackend{preflight: tc.err}
		b.validateErr = &tronapi.ContractValidateError{Msg: "actuator"}
		got := tronapi.Broadcast(b, tx)
		if got.Code != tc.want || got.Result || b.lastValidatedTx != nil || b.lastBroadcastTx != nil {
			t.Fatalf("preflight %v => %v", tc.err, got)
		}
	}
	b := new(stubBackend)
	b.broadcastErr = txpool.ErrPoolFull
	if got := tronapi.Broadcast(b, tx); got.Code != apipb.Return_SERVER_BUSY || string(got.Message) != "Server busy." {
		t.Fatalf("pool = %v", got)
	}
	b.lastBroadcastTx = nil
	if got := tronapi.Broadcast(b, types.NewTransactionFromPB(&corepb.Transaction{Signature: [][]byte{{1}}})); got.Code != apipb.Return_SIGERROR || string(got.Message) != "Validate signature error: Signature size is 1" || b.lastBroadcastTx != nil {
		t.Fatalf("bad signature = %v", got)
	}
}

func boundaryRequest(t *testing.T, b tronapi.Backend, path, body string, code int) map[string]any {
	t.Helper()
	api := tronapi.NewAPI(b)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if strings.HasPrefix(body, "{") {
		r.Header.Set("Content-Type", "application/json")
	} else if body != "" {
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, r)
	if rec.Code != code {
		t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
	}
	var out map[string]any
	if rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s: %v: %s", path, err, rec.Body)
		}
	}
	return out
}

func TestVisibleTriggerServletLogAddresses(t *testing.T) {
	raw := bytes.Repeat([]byte{0x22}, 20)
	h := sha256.Sum256(raw)
	h = sha256.Sum256(h[:])
	expected := base58.Encode(append(bytes.Clone(raw), h[:4]...))
	address := crypto.AddressToBase58(common.BytesToAddress(append([]byte{0x41}, raw...)))
	b := new(walletBoundaryBackend)
	b.triggerResult = &tronapi.TriggerResult{Logs: []*corepb.TransactionInfo_Log{{Address: raw}}}
	for _, path := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/walletsolidity/triggerconstantcontract", "/walletpbft/triggerconstantcontract", "/walletarchive/triggerconstantcontract?block_number=0"} {
		out := boundaryRequest(t, b, path, fmt.Sprintf(`{"visible":true,"owner_address":"%s","contract_address":"%s","data":"00"}`, address, address), 200)
		logs, ok := out["logs"].([]any)
		if !ok || len(logs) != 1 || logs[0].(map[string]any)["address"] != expected || out["execution_time_us"] != nil {
			t.Fatalf("%s got %v, want raw log %s", path, out, expected)
		}
	}
}

func TestWalletReadKeysVisibilityAndPruning(t *testing.T) {
	addr := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{9}, 20)...))
	visible := crypto.AddressToBase58(addr)
	b := &walletBoundaryBackend{asset: &contractpb.AssetIssueContract{OwnerAddress: addr[:]}}
	for _, tc := range []struct{ query, body string }{{"?visible=TRUE&value=abcd", ""}, {"", `{"visible":true,"value":"abcd"}`}, {"", "value=abcd&visible=TRUE"}} {
		got := boundaryRequest(t, b, "/wallet/getmarketorderbyid"+tc.query, tc.body, 200)
		if !bytes.Equal(b.orderKey, []byte{0xab, 0xcd}) || got["owner_address"] != visible {
			t.Fatalf("order = %v, key %x", got, b.orderKey)
		}
	}
	if got := boundaryRequest(t, b, "/wallet/getmarketorderbyid?value=01", "", 200); got["Error"] != "order not found in store" {
		t.Fatal(got)
	}
	if got := boundaryRequest(t, b, "/wallet/getmarketorderbyid?value=02", "", 200); got["Error"] != "order not found in store" {
		t.Fatal(got)
	}
	boundaryRequest(t, b, "/walletsolidity/getmarketorderbyid?value=01", "", 410)
	for _, tc := range []struct{ query, body string }{{"?visible=TrUe&address=" + visible, ""}, {"", "address=" + visible + "&visible=true"}} {
		got := boundaryRequest(t, b, "/wallet/getassetissuebyaccount"+tc.query, tc.body, 200)
		items, ok := got["assetIssue"].([]any)
		if !ok || len(items) != 1 || items[0].(map[string]any)["owner_address"] != visible {
			t.Fatal(got)
		}
	}
	for _, val := range []string{`"01"`, `"9223372036854775808"`, "-1", "1.0", "1e2"} {
		got := boundaryRequest(t, b, "/wallet/getassetissuebyid", `{"value":`+val+`}`, 200)
		if len(got) != 0 || b.assetID != 0 {
			t.Fatalf("asset %s = %v, id=%d", val, got, b.assetID)
		}
	}
	got := boundaryRequest(t, b, "/wallet/getassetissuebyid", `{"value":9007199254740993,"visible":true}`, 200)
	if b.assetID != 9007199254740993 || got["owner_address"] != visible {
		t.Fatalf("asset %v id=%d", got, b.assetID)
	}
	for _, path := range []string{"createtransaction", "votewitnessaccount", "marketcancelorder", "getsignweight", "getapprovedlist"} {
		if out := boundaryRequest(t, b, "/wallet/"+path, "", 200); out != nil {
			t.Fatalf("%s GET produced %v", path, out)
		}
	}
}

func TestWalletBuilderFieldsAndTransactionShapes(t *testing.T) {
	addr := hex.EncodeToString(append([]byte{0x41}, bytes.Repeat([]byte{1}, 20)...))
	b := new(stubBackend)
	boundaryRequest(t, b, "/wallet/createaccount", "owner_address="+addr+"&account_address="+addr+"&type=Contract", 200)
	if c, ok := b.lastContract.(*contractpb.AccountCreateContract); !ok || c.Type != corepb.AccountType_Contract {
		t.Fatalf("create %v", b.lastContract)
	}
	boundaryRequest(t, b, "/wallet/votewitnessaccount", fmt.Sprintf(`{"owner_address":"%s","support":false,"votes":[{"vote_address":"%s","vote_count":"5"}]}`, addr, addr), 200)
	if c, ok := b.lastContract.(*contractpb.VoteWitnessContract); !ok || c.Support || len(c.Votes) != 1 || c.Votes[0].VoteCount != 5 {
		t.Fatalf("vote %v", b.lastContract)
	}
	boundaryRequest(t, b, "/wallet/accountpermissionupdate", fmt.Sprintf(`{"owner_address":"%s","actives":[{"type":"Active","threshold":"2","keys":[{"address":"%s","weight":"2"}]}]}`, addr, addr), 200)
	if p := b.lastPermUpdate.GetActives(); len(p) != 1 || p[0].Type != corepb.Permission_Active || p[0].Threshold != 2 || p[0].Keys[0].Weight != 2 {
		t.Fatalf("permissions %v", p)
	}
	tx := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 1}}
	for _, vis := range []bool{true, false} {
		if got := tronapi.MarshalCreateTransactionMap(tx, vis); got["visible"] != vis {
			t.Fatal(got)
		}
		if _, ok := tronapi.MarshalQueryTransactionMap(tx, vis)["visible"]; ok {
			t.Fatal("query visible")
		}
	}
}

func TestListOrderingAndPaginationDefaults(t *testing.T) {
	b := &stubBackend{
		proposals: []*tronapi.ProposalInfo{{ProposalID: 3, CreateTime: 9}, {ProposalID: 2, CreateTime: 10}, {ProposalID: 1, CreateTime: 10}},
		exchanges: []*corepb.Exchange{{ExchangeId: 3, CreateTime: 9}, {ExchangeId: 2, CreateTime: 10}, {ExchangeId: 1, CreateTime: 10}},
	}
	for _, tc := range []struct{ path, list, key string }{{"listproposals", "proposals", "proposal_id"}, {"listexchanges", "exchanges", "exchange_id"}} {
		out := boundaryRequest(t, b, "/wallet/"+tc.path, "", 200)
		items, ok := out[tc.list].([]any)
		if !ok || len(items) != 3 {
			t.Fatalf("list %v", out)
		}
		for i, item := range items {
			if item.(map[string]any)[tc.key] != float64(i+1) {
				t.Fatalf("wrong order: %v", items)
			}
		}
	}
	if b.proposals[0].ProposalID != 3 || b.exchanges[0].ExchangeId != 3 {
		t.Fatal("mutated backend order")
	}
	for _, path := range []string{"getpaginatedproposallist", "getpaginatedexchangelist", "getpaginatedassetissuelist"} {
		for _, q := range []string{"", "?limit=0", "?limit=-1", "?offset=-1&limit=2"} {
			if got := boundaryRequest(t, b, "/wallet/"+path+q, "", 200); len(got) != 0 {
				t.Fatalf("%s%s = %v", path, q, got)
			}
		}
	}
	if got := boundaryRequest(t, b, "/wallet/getmarketpricebypair?sell_token_id=00&buy_token_id=_&visible=TRUE", "", 200); got["Error"] != "sellTokenId is not a valid number" {
		t.Fatal(got)
	}
}
