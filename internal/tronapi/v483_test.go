package tronapi_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestV483_HTTPTraceRejectedAndDeployContractUnpairedSurrogateName(t *testing.T) {
	srv := tronapi.NewServer(&stubBackend{}, 0)

	// #7083: TRACE rejected with 405 and Content-Length: 0.
	recTrace := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recTrace, httptest.NewRequest(http.MethodTrace, "/wallet/getnowblock", nil))
	if recTrace.Code != http.StatusMethodNotAllowed {
		t.Fatalf("TRON HTTP TRACE status = %d, want 405", recTrace.Code)
	}
	if recTrace.Header().Get("Content-Length") != "0" || recTrace.Body.Len() != 0 {
		t.Fatalf("TRON HTTP TRACE must have empty body and Content-Length: 0")
	}

	// #7102: /wallet/deploycontract rejects unpaired UTF-16 surrogate in name.
	badBody := `{"owner_address":"410000000000000000000000000000000000000001","bytecode":"60006000f3","fee_limit":100000000,"name":"bad\uD800name"}`
	req := httptest.NewRequest(http.MethodPost, "/wallet/deploycontract", strings.NewReader(badBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode deploycontract error response %q: %v", rec.Body.String(), err)
	}
	if out["Error"] != "Invalid name: contains an unpaired surrogate" {
		t.Fatalf("deploycontract unpaired surrogate Error = %#v, want %q",
			out["Error"], "Invalid name: contains an unpaired surrogate")
	}
}

func TestV483_ProtobufAdmissionGuardUnpacksContractAny(t *testing.T) {
	owner := make([]byte, 21)
	owner[0] = 0x41
	owner[20] = 0x01
	witness := make([]byte, 21)
	witness[0] = 0x41
	witness[20] = 0x02

	// 1. Valid VoteWitnessContract inside Any.value passes admission.
	okVote := &contractpb.VoteWitnessContract{
		OwnerAddress: owner,
		Votes:        []*contractpb.VoteWitnessContract_Vote{{VoteAddress: witness, VoteCount: 10}},
	}
	okAny, err := anypb.New(okVote)
	if err != nil {
		t.Fatal(err)
	}
	okRaw, err := proto.Marshal(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_VoteWitnessContract,
				Parameter: okAny,
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tronapi.CheckProtobufMessageAdmission(okRaw, (&corepb.Transaction{}).ProtoReflect().Descriptor()); err != nil {
		t.Fatalf("valid VoteWitnessContract Any rejected: %v", err)
	}

	// 2. >50,000 field occurrences hidden inside Contract.parameter (Any.value) MUST be rejected!
	votes := make([]*contractpb.VoteWitnessContract_Vote, 17_000) // 17,000 * (1 outer + 2 inner) > 50,000 fields
	for i := range votes {
		votes[i] = &contractpb.VoteWitnessContract_Vote{VoteAddress: witness, VoteCount: 1}
	}
	floodAny, err := anypb.New(&contractpb.VoteWitnessContract{OwnerAddress: owner, Votes: votes})
	if err != nil {
		t.Fatal(err)
	}
	floodRaw, err := proto.Marshal(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_VoteWitnessContract,
				Parameter: floodAny,
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tronapi.CheckProtobufMessageAdmission(floodRaw, (&corepb.Transaction{}).ProtoReflect().Descriptor()); err == nil {
		t.Fatal("expected CheckProtobufMessageAdmission to reject >50,000 fields inside Contract.parameter Any.value")
	}

	// 3. StartGroup/EndGroup wire tags nested inside Contract.parameter Any.value MUST be rejected!
	var groupInner []byte
	groupInner = protowire.AppendTag(groupInner, 99, protowire.StartGroupType)
	groupInner = protowire.AppendTag(groupInner, 99, protowire.EndGroupType)
	groupRaw, err := proto.Marshal(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TransferContract",
					Value:   groupInner,
				},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tronapi.CheckProtobufMessageAdmission(groupRaw, (&corepb.Transaction{}).ProtoReflect().Descriptor()); err == nil {
		t.Fatal("expected CheckProtobufMessageAdmission to reject group wire type inside Contract.parameter Any.value")
	}
}
