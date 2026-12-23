package tronapi_test

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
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
