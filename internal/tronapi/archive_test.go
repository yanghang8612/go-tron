package tronapi_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func makeArchiveTestHeadBlock(num int64) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: num, Timestamp: 1700000000000},
		},
	})
}

type archiveStubBackend struct {
	*isolationStubBackend
	head *types.Block
}

func (s *archiveStubBackend) CurrentBlock() *types.Block { return s.head }

func TestArchiveRoutesDispatchToRequestedBlockNumber(t *testing.T) {
	addr := common.Address{0x41, 0x11, 0x22}
	to := common.Address{0x41, 0x33, 0x44}
	stub := &isolationStubBackend{
		solidStubBackend: solidStubBackend{
			solidNum: 80,
			pbftNum:  75,
		},
	}
	srv := newSolidTestServer(t, &archiveStubBackend{
		isolationStubBackend: stub,
		head:                 makeArchiveTestHeadBlock(100),
	})
	defer srv.Close()

	addrHex := hex.EncodeToString(addr.Bytes())
	toHex := hex.EncodeToString(to.Bytes())

	// 1. POST /walletarchive/getaccount?block_number=42 must strip ?block_number
	//    so strict java-tron JsonFormat body parsing succeeds and routes to GetAccountAt(42).
	resp, err := http.Post(srv.URL+"/walletarchive/getaccount?block_number=42", "application/json", strings.NewReader(`{"address":"`+addrHex+`"}`))
	if err != nil {
		t.Fatalf("POST /walletarchive/getaccount: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d body=%s, want 200", resp.StatusCode, string(body))
	}
	if gotHdr := resp.Header.Get("X-Tron-Archive-Block-Number"); gotHdr != "42" {
		t.Fatalf("X-Tron-Archive-Block-Number = %q, want 42", gotHdr)
	}
	if stub.gotAt != 42 {
		t.Fatalf("GetAccountAt = %d, want 42", stub.gotAt)
	}

	// 2. Hex block number via X-Tron-Block-Number header on getreward (both lowercase & camelCase).
	for _, ep := range []string{"/walletarchive/getreward", "/walletarchive/getReward"} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+ep, strings.NewReader(`{"address":"`+addrHex+`"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tron-Block-Number", "0x2a")
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", ep, err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", ep, r.StatusCode)
		}
		if stub.rewardAtBlock != 42 || stub.liveRewardCalls != 0 {
			t.Fatalf("%s GetRewardAt block=%d live=%d, want 42/0", ep, stub.rewardAtBlock, stub.liveRewardCalls)
		}
	}

	// 3. Symbolic block tags: solidified, pbft, latest.
	cases := []struct {
		query string
		want  uint64
	}{
		{"?block_number=solidified", 80},
		{"?blockNumber=pbft", 75},
		{"?block=latest", 100},
	}
	for _, tc := range cases {
		r, err := http.Post(srv.URL+"/walletarchive/getaccountresource"+tc.query, "application/json", strings.NewReader(`{"address":"`+addrHex+`"}`))
		if err != nil {
			t.Fatalf("getaccountresource%s: %v", tc.query, err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("getaccountresource%s status = %d, want 200", tc.query, r.StatusCode)
		}
		if stub.accountResourceAtBlock != tc.want || stub.liveAccountResourceCalls != 0 {
			t.Fatalf("getaccountresource%s block=%d live=%d, want %d/0", tc.query, stub.accountResourceAtBlock, stub.liveAccountResourceCalls, tc.want)
		}
	}

	// 4. Delegation V2 + delegation index V2 + brokerage + witnesses at arbitrary height 55.
	rDel, err := http.Post(srv.URL+"/walletarchive/getdelegatedresourcev2?block_number=55", "application/json",
		strings.NewReader(`{"fromAddress":"`+addrHex+`","toAddress":"`+toHex+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	rDel.Body.Close()
	if rDel.StatusCode != http.StatusOK || stub.delegatedAtBlock != 55 || stub.liveDelegatedCalls != 0 {
		t.Fatalf("getdelegatedresourcev2 status=%d block=%d live=%d, want 200/55/0", rDel.StatusCode, stub.delegatedAtBlock, stub.liveDelegatedCalls)
	}

	rIdx, err := http.Post(srv.URL+"/walletarchive/getdelegatedresourceaccountindexv2?block_number=55", "application/json",
		strings.NewReader(`{"value":"`+addrHex+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer rIdx.Body.Close()
	var idx tronapi.DelegationIndexInfo
	if err := json.NewDecoder(rIdx.Body).Decode(&idx); err != nil {
		t.Fatal(err)
	}
	if rIdx.StatusCode != http.StatusOK || stub.delegationIndexAtBlock != 55 || stub.liveDelegationIndexCalls != 0 {
		t.Fatalf("getdelegatedresourceaccountindexv2 status=%d block=%d live=%d", rIdx.StatusCode, stub.delegationIndexAtBlock, stub.liveDelegationIndexCalls)
	}
	if len(idx.ToAccounts) != 1 {
		t.Fatalf("expected java-tron toAccounts field populated, got %+v", idx)
	}

	rBrok, err := http.Post(srv.URL+"/walletarchive/getBrokerage?block_number=55", "application/json",
		strings.NewReader(`{"address":"`+addrHex+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	rBrok.Body.Close()
	if rBrok.StatusCode != http.StatusOK || stub.brokerageAtBlock != 55 || stub.liveBrokerageCalls != 0 {
		t.Fatalf("getBrokerage status=%d block=%d live=%d, want 200/55/0", rBrok.StatusCode, stub.brokerageAtBlock, stub.liveBrokerageCalls)
	}

	rWit, err := http.Post(srv.URL+"/walletarchive/listwitnesses?block_number=55", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	rWit.Body.Close()
	if rWit.StatusCode != http.StatusOK || stub.witnessesAtBlock != 55 || stub.liveWitnessCalls != 0 {
		t.Fatalf("listwitnesses status=%d block=%d live=%d, want 200/55/0", rWit.StatusCode, stub.witnessesAtBlock, stub.liveWitnessCalls)
	}
}

func TestArchiveRoutesRejectInvalidBlockNumbers(t *testing.T) {
	addr := common.Address{0x41, 0x11}
	addrHex := hex.EncodeToString(addr.Bytes())
	stub := &isolationStubBackend{
		solidStubBackend: solidStubBackend{
			solidNum: 80,
			pbftNum:  75,
		},
	}
	srv := newSolidTestServer(t, &archiveStubBackend{
		isolationStubBackend: stub,
		head:                 makeArchiveTestHeadBlock(100),
	})
	defer srv.Close()

	badCases := []struct {
		name    string
		url     string
		headers []string
	}{
		{"missing", "/walletarchive/getaccount", nil},
		{"non_numeric", "/walletarchive/getaccount?block_number=abc", nil},
		{"negative", "/walletarchive/getaccount?block_number=-1", nil},
		{"above_head", "/walletarchive/getaccount?block_number=101", nil},
		{"conflict_query", "/walletarchive/getaccount?block_number=10&block=20", nil},
		{"malformed_query_escape", "/walletarchive/getaccount?block_number=%ZZ&block=42", nil},
		{"conflict_header", "/walletarchive/getaccount?block_number=10", []string{"20"}},
		{"conflict_repeated_headers", "/walletarchive/getaccount", []string{"10", "20"}},
		{"conflict_comma_header", "/walletarchive/getaccount", []string{"10,20"}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, srv.URL+tc.url, strings.NewReader(`{"address":"`+addrHex+`"}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			for _, h := range tc.headers {
				req.Header.Add("X-Tron-Block-Number", h)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("%s status = %d, want 400", tc.name, resp.StatusCode)
			}
		})
	}
}

type archiveContractAndMemoBackend struct {
	*archiveStubBackend
	contractInfoBlock uint64
	memoFeeBlock      uint64
}

func (b *archiveContractAndMemoBackend) GetContractInfoAt(addr common.Address, blockNum uint64) (*contractpb.SmartContractDataWrapper, error) {
	b.contractInfoBlock = blockNum
	return &contractpb.SmartContractDataWrapper{
		SmartContract: &contractpb.SmartContract{ContractAddress: addr[:]},
		Runtimecode:   []byte{0x60, 0x80, 0xfe},
	}, nil
}

func (b *archiveContractAndMemoBackend) GetMemoFeePricesAt(blockNum uint64) (string, error) {
	b.memoFeeBlock = blockNum
	return "0:0,42:1000000", nil
}

func TestArchiveContractInfoAndMemoFeeRoutes(t *testing.T) {
	addr := common.Address{0x41, 0xaa, 0xbb}
	addrHex := hex.EncodeToString(addr.Bytes())

	// 1. Mock backend without optional interfaces returns HTTP 501 cleanly.
	plainBase := &archiveStubBackend{
		isolationStubBackend: &isolationStubBackend{solidStubBackend: solidStubBackend{solidNum: 80, pbftNum: 75}},
		head:                 makeArchiveTestHeadBlock(100),
	}
	plainSrv := newSolidTestServer(t, plainBase)
	defer plainSrv.Close()

	resp501CI, err := http.Post(plainSrv.URL+"/walletarchive/getcontractinfo?block_number=42", "application/json", strings.NewReader(`{"value":"`+addrHex+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp501CI.Body.Close()
	if resp501CI.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unsupported /walletarchive/getcontractinfo status = %d, want 501", resp501CI.StatusCode)
	}

	resp501MF, err := http.Get(plainSrv.URL + "/walletarchive/getmemofee?block_number=42")
	if err != nil {
		t.Fatal(err)
	}
	resp501MF.Body.Close()
	if resp501MF.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unsupported /walletarchive/getmemofee status = %d, want 501", resp501MF.StatusCode)
	}

	// 2. Backend implementing optional archive interfaces serves historical values.
	full := &archiveContractAndMemoBackend{archiveStubBackend: plainBase}
	srv := newSolidTestServer(t, full)
	defer srv.Close()

	respCI, err := http.Post(srv.URL+"/walletarchive/getcontractinfo?block_number=42", "application/json", strings.NewReader(`{"value":"`+addrHex+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer respCI.Body.Close()
	if respCI.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(respCI.Body)
		t.Fatalf("/walletarchive/getcontractinfo status = %d body=%s", respCI.StatusCode, string(body))
	}
	if respCI.Header.Get("X-Tron-Archive-Block-Number") != "42" || full.contractInfoBlock != 42 {
		t.Fatalf("contractInfo header=%q block=%d, want 42", respCI.Header.Get("X-Tron-Archive-Block-Number"), full.contractInfoBlock)
	}
	var ciBody map[string]any
	if err := json.NewDecoder(respCI.Body).Decode(&ciBody); err != nil {
		t.Fatal(err)
	}
	if ciBody["runtimecode"] != "6080fe" {
		t.Fatalf("runtimecode = %v, want 6080fe", ciBody["runtimecode"])
	}

	respMF, err := http.Get(srv.URL + "/walletarchive/getmemofee?block_number=42")
	if err != nil {
		t.Fatal(err)
	}
	defer respMF.Body.Close()
	if respMF.StatusCode != http.StatusOK {
		t.Fatalf("/walletarchive/getmemofee status = %d, want 200", respMF.StatusCode)
	}
	if respMF.Header.Get("X-Tron-Archive-Block-Number") != "42" || full.memoFeeBlock != 42 {
		t.Fatalf("memoFee header=%q block=%d, want 42", respMF.Header.Get("X-Tron-Archive-Block-Number"), full.memoFeeBlock)
	}
	var mfBody map[string]string
	if err := json.NewDecoder(respMF.Body).Decode(&mfBody); err != nil {
		t.Fatal(err)
	}
	if mfBody["prices"] != "0:0,42:1000000" {
		t.Fatalf("prices = %q, want 0:0,42:1000000", mfBody["prices"])
	}
}

type archiveContextPropagationBackend struct {
	*archiveStubBackend
	called map[string]error
}

func (b *archiveContextPropagationBackend) record(name string, ctx context.Context) error {
	if b.called == nil {
		b.called = make(map[string]error)
	}
	b.called[name] = ctx.Err()
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func (b *archiveContextPropagationBackend) GetAccountAtContext(ctx context.Context, _ common.Address, _ uint64) (*types.Account, error) {
	return nil, b.record("GetAccountAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetAccountResourceAtContext(ctx context.Context, _ common.Address, _ uint64) (*tronapi.AccountResource, error) {
	return nil, b.record("GetAccountResourceAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetAccountNetAtContext(ctx context.Context, _ common.Address, _ uint64) (*apipb.AccountNetMessage, error) {
	return nil, b.record("GetAccountNetAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetRewardAtContext(ctx context.Context, _ common.Address, _ uint64) (*tronapi.RewardInfo, error) {
	return nil, b.record("GetRewardAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetDelegatedResourceAccountIndexV2AtContext(ctx context.Context, _ common.Address, _ uint64) (*tronapi.DelegationIndexInfo, error) {
	return nil, b.record("GetDelegatedResourceAccountIndexV2AtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetChainParametersAtContext(ctx context.Context, _ uint64) ([]tronapi.ChainParameter, error) {
	return nil, b.record("GetChainParametersAtContext", ctx)
}
func (b *archiveContextPropagationBackend) ListWitnessesAtContext(ctx context.Context, _ uint64) ([]*tronapi.WitnessInfo, error) {
	return nil, b.record("ListWitnessesAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetPaginatedNowWitnessListAtContext(ctx context.Context, _ uint64, _, _ int64) ([]*tronapi.WitnessInfo, error) {
	return nil, b.record("GetPaginatedNowWitnessListAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetAssetIssueListAtContext(ctx context.Context, _ uint64) ([]*contractpb.AssetIssueContract, error) {
	return nil, b.record("GetAssetIssueListAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetAssetIssueListPaginatedAtContext(ctx context.Context, _, _ int, _ uint64) ([]*contractpb.AssetIssueContract, error) {
	return nil, b.record("GetAssetIssueListPaginatedAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetAssetIssueByNameAtContext(ctx context.Context, _ []byte, _ uint64) (*contractpb.AssetIssueContract, error) {
	return nil, b.record("GetAssetIssueByNameAtContext", ctx)
}
func (b *archiveContextPropagationBackend) ListProposalsAtContext(ctx context.Context, _ uint64) ([]*tronapi.ProposalInfo, error) {
	return nil, b.record("ListProposalsAtContext", ctx)
}
func (b *archiveContextPropagationBackend) ListProposalsPaginatedAtContext(ctx context.Context, _, _ int, _ uint64) ([]*tronapi.ProposalInfo, error) {
	return nil, b.record("ListProposalsPaginatedAtContext", ctx)
}
func (b *archiveContextPropagationBackend) ListExchangesAtContext(ctx context.Context, _ uint64) ([]*corepb.Exchange, error) {
	return nil, b.record("ListExchangesAtContext", ctx)
}
func (b *archiveContextPropagationBackend) ListExchangesPaginatedAtContext(ctx context.Context, _, _ int, _ uint64) ([]*corepb.Exchange, error) {
	return nil, b.record("ListExchangesPaginatedAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetContractInfoAtContext(ctx context.Context, _ common.Address, _ uint64) (*contractpb.SmartContractDataWrapper, error) {
	return nil, b.record("GetContractInfoAtContext", ctx)
}
func (b *archiveContextPropagationBackend) GetMemoFeePricesAtContext(ctx context.Context, _ uint64) (string, error) {
	return "", b.record("GetMemoFeePricesAtContext", ctx)
}

func TestArchiveSolidityPBFTContextCancellationPropagation(t *testing.T) {
	addr := common.Address{0x41, 0x11, 0x22}
	addrHex := hex.EncodeToString(addr.Bytes())

	be := &archiveContextPropagationBackend{
		archiveStubBackend: &archiveStubBackend{
			isolationStubBackend: &isolationStubBackend{solidStubBackend: solidStubBackend{solidNum: 80, pbftNum: 75}},
			head:                 makeArchiveTestHeadBlock(100),
		},
		called: make(map[string]error),
	}
	srv := tronapi.NewServer(be, 0)
	h := srv.Handler()

	cases := []struct {
		wantMethod string
		httpMethod string
		path       string
		body       string
	}{
		{"GetAccountAtContext", http.MethodPost, "/walletarchive/getaccount?block_number=42", `{"address":"` + addrHex + `"}`},
		{"GetAccountAtContext", http.MethodPost, "/walletsolidity/getaccount", `{"address":"` + addrHex + `"}`},
		{"GetAccountAtContext", http.MethodPost, "/walletpbft/getaccount", `{"address":"` + addrHex + `"}`},
		{"GetAccountResourceAtContext", http.MethodPost, "/walletarchive/getaccountresource?block_number=42", `{"address":"` + addrHex + `"}`},
		{"GetAccountNetAtContext", http.MethodPost, "/walletarchive/getaccountnet?block_number=42", `{"address":"` + addrHex + `"}`},
		{"GetRewardAtContext", http.MethodPost, "/walletarchive/getreward?block_number=42", `{"address":"` + addrHex + `"}`},
		{"GetDelegatedResourceAccountIndexV2AtContext", http.MethodPost, "/walletarchive/getdelegatedresourceaccountindexv2?block_number=42", `{"value":"` + addrHex + `"}`},
		{"GetChainParametersAtContext", http.MethodGet, "/walletarchive/getchainparameters?block_number=42", ""},
		{"ListWitnessesAtContext", http.MethodGet, "/walletarchive/listwitnesses?block_number=42", ""},
		{"GetPaginatedNowWitnessListAtContext", http.MethodPost, "/walletarchive/getpaginatednowwitnesslist?block_number=42", `{"offset":0,"limit":10}`},
		{"GetAssetIssueListAtContext", http.MethodGet, "/walletarchive/getassetissuelist?block_number=42", ""},
		{"GetAssetIssueListAtContext", http.MethodPost, "/walletarchive/getassetissuelistbyname?block_number=42", `{"value":"746f6b656e"}`},
		{"GetAssetIssueListPaginatedAtContext", http.MethodPost, "/walletarchive/getpaginatedassetissuelist?block_number=42", `{"offset":0,"limit":10}`},
		{"GetAssetIssueByNameAtContext", http.MethodPost, "/walletarchive/getassetissuebyname?block_number=42", `{"value":"746f6b656e"}`},
		{"ListProposalsAtContext", http.MethodGet, "/walletarchive/listproposals?block_number=42", ""},
		{"ListProposalsPaginatedAtContext", http.MethodPost, "/walletarchive/getpaginatedproposallist?block_number=42", `{"offset":0,"limit":10}`},
		{"ListExchangesAtContext", http.MethodGet, "/walletarchive/listexchanges?block_number=42", ""},
		{"ListExchangesPaginatedAtContext", http.MethodPost, "/walletarchive/getpaginatedexchangelist?block_number=42", `{"offset":0,"limit":10}`},
		{"GetContractInfoAtContext", http.MethodPost, "/walletarchive/getcontractinfo?block_number=42", `{"value":"` + addrHex + `"}`},
		{"GetMemoFeePricesAtContext", http.MethodGet, "/walletarchive/getmemofee?block_number=42", ""},
	}

	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			delete(be.called, tc.wantMethod)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			req := httptest.NewRequest(tc.httpMethod, tc.path, strings.NewReader(tc.body)).WithContext(ctx)
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			gotErr, ok := be.called[tc.wantMethod]
			if !ok {
				t.Fatalf("%s did not call %s", tc.path, tc.wantMethod)
			}
			if !errors.Is(gotErr, context.Canceled) {
				t.Fatalf("%s context err = %v, want context.Canceled", tc.wantMethod, gotErr)
			}
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("%s status = %d, want 500 on canceled context", tc.path, rec.Code)
			}
		})
	}
}

type nonUniqueAssetBackend struct {
	*archiveStubBackend
}

func (b *nonUniqueAssetBackend) GetAssetIssueByName([]byte) (*contractpb.AssetIssueContract, error) {
	return nil, tronapi.ErrNonUniqueAsset
}

func (b *nonUniqueAssetBackend) GetAssetIssueByNameAt([]byte, uint64) (*contractpb.AssetIssueContract, error) {
	return nil, tronapi.ErrNonUniqueAsset
}

func TestF8_GetAssetIssueByNameNonUniqueReturnsJavaHTTP200Error(t *testing.T) {
	be := &nonUniqueAssetBackend{
		archiveStubBackend: &archiveStubBackend{
			isolationStubBackend: &isolationStubBackend{solidStubBackend: solidStubBackend{solidNum: 80, pbftNum: 75}},
			head:                 makeArchiveTestHeadBlock(100),
		},
	}
	srv := tronapi.NewServer(be, 0)
	h := srv.Handler()

	for _, path := range []string{
		"/wallet/getassetissuebyname",
		"/walletsolidity/getassetissuebyname",
		"/walletarchive/getassetissuebyname?block_number=42",
	} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"value":"746f6b656e"}`))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("%s status = %d, want 200 (body=%q)", path, rec.Code, rec.Body.String())
			}
			var out map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
				t.Fatalf("%s decode JSON %q: %v", path, rec.Body.String(), err)
			}
			if out["Error"] != tronapi.ErrNonUniqueAsset.Error() {
				t.Fatalf("%s Error = %q, want %q", path, out["Error"], tronapi.ErrNonUniqueAsset.Error())
			}
		})
	}
}
