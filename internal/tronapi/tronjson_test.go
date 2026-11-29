package tronapi

import (
	"encoding/json"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// java-tron's JsonFormat serializes proto map fields as their underlying
// repeated MapEntry messages — an array of {key, value} objects, not a JSON
// object. assetV2 is the field the cross-impl flow test caught.
func TestMarshalTronJSON_MapAsKeyValueArray(t *testing.T) {
	acc := &corepb.Account{
		AssetV2: map[string]int64{"1000002": 200, "1000001": 100},
	}
	b, err := marshalTronJSON(acc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	arr, ok := out["assetV2"].([]any)
	if !ok {
		t.Fatalf("assetV2: want []any, got %T (%s)", out["assetV2"], b)
	}
	if len(arr) != 2 {
		t.Fatalf("assetV2: want 2 entries, got %d", len(arr))
	}
	// Entries are sorted by key.
	first := arr[0].(map[string]any)
	if first["key"] != "1000001" || first["value"].(float64) != 100 {
		t.Fatalf("entry 0: want {1000001,100}, got %v", first)
	}
	second := arr[1].(map[string]any)
	if second["key"] != "1000002" || second["value"].(float64) != 200 {
		t.Fatalf("entry 1: want {1000002,200}, got %v", second)
	}
}

// java-tron's Util.convertOutput decodes Account.asset_issued_ID from its raw
// bytes to a UTF-8 string; every other bytes field stays hex-encoded.
func TestMarshalTronJSON_AssetIssuedIDDecoded(t *testing.T) {
	acc := &corepb.Account{
		AssetIssued_ID:  []byte("1000001"),
		AssetIssuedName: []byte("MYTOKEN"),
		Address:         []byte{0x41, 0x02, 0x03},
	}
	b, err := marshalTronJSON(acc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out["asset_issued_ID"] != "1000001" {
		t.Fatalf("asset_issued_ID: want \"1000001\", got %v", out["asset_issued_ID"])
	}
	// asset_issued_name and address stay hex.
	if out["asset_issued_name"] != "4d59544f4b454e" {
		t.Fatalf("asset_issued_name: want hex, got %v", out["asset_issued_name"])
	}
	if out["address"] != "410203" {
		t.Fatalf("address: want hex, got %v", out["address"])
	}
}

func TestMarshalTronJSON_Int64AsStringPreservesPrecisionInMaps(t *testing.T) {
	var account = &corepb.Account{
		Balance: 9007199254740993,
		AssetV2: map[string]int64{"1": 9007199254740993},
	}
	data, err := (tronJSON{int64AsString: true}).marshal(account)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"assetV2":[{"key":"1","value":"9007199254740993"}],"balance":"9007199254740993"}`
	if string(data) != want {
		t.Fatalf("marshal: got %s; want %s", data, want)
	}
}

func TestMarshalTronJSON_VisibleFormattingAndAnyWireFormat(t *testing.T) {
	addr := common.Address{0x41, 0x01, 0x02, 0x03, 0x04}
	voteAddr := common.Address{0x41, 0x09, 0x08, 0x07, 0x06}
	acc := &corepb.Account{
		Address:     addr.Bytes(),
		AccountName: []byte("Alice"),
		Votes: []*corepb.Vote{{
			VoteAddress: voteAddr.Bytes(),
			VoteCount:   10,
		}},
	}
	b, err := (tronJSON{visible: true}).marshal(acc)
	if err != nil {
		t.Fatalf("marshal visible: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out["address"] != crypto.AddressToBase58(addr) {
		t.Fatalf("visible address = %v, want %v", out["address"], crypto.AddressToBase58(addr))
	}
	if out["account_name"] != "Alice" {
		t.Fatalf("visible account_name = %v, want Alice", out["account_name"])
	}
	votes := out["votes"].([]any)
	v0 := votes[0].(map[string]any)
	if v0["vote_address"] != crypto.AddressToBase58(voteAddr) {
		t.Fatalf("visible vote_address = %v, want %v", v0["vote_address"], crypto.AddressToBase58(voteAddr))
	}

	rawContract, err := proto.Marshal(&contractpb.TransferContract{
		OwnerAddress: addr.Bytes(),
		ToAddress:    voteAddr.Bytes(),
		Amount:       100,
	})
	if err != nil {
		t.Fatal(err)
	}
	tx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TransferContract",
					Value:   rawContract,
				},
			}},
		},
	}
	tb, err := (tronJSON{visible: true}).marshal(tx)
	if err != nil {
		t.Fatal(err)
	}
	var tout map[string]any
	if err := json.Unmarshal(tb, &tout); err != nil {
		t.Fatal(err)
	}
	param := tout["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)["parameter"].(map[string]any)
	if _, hasAtType := param["@type"]; hasAtType {
		t.Fatalf("unexpected @type in Any JSON: %v", param)
	}
	if param["type_url"] != "type.googleapis.com/protocol.TransferContract" {
		t.Fatalf("type_url = %v", param["type_url"])
	}
	val, ok := param["value"].(map[string]any)
	if !ok {
		t.Fatalf("value = %T (%v), want map[string]any", param["value"], param["value"])
	}
	if val["owner_address"] != crypto.AddressToBase58(addr) || val["to_address"] != crypto.AddressToBase58(voteAddr) {
		t.Fatalf("visible Any inner addresses = %v", val)
	}
}

func TestWireFormatAccount_ConsumeTimesConvertedFromSlots(t *testing.T) {
	raw := &corepb.Account{
		LatestConsumeTime:     591_627_589,
		LatestConsumeFreeTime: 1_700_000_000_000, // already ms: must not be scaled again
		AccountResource: &corepb.Account_AccountResource{
			LatestConsumeTimeForEnergy: 100,
		},
	}
	got := WireFormatAccount(raw)
	if got.GetLatestConsumeTime() != 591_627_589*3000 {
		t.Fatalf("LatestConsumeTime = %d, want %d", got.GetLatestConsumeTime(), int64(591_627_589)*3000)
	}
	if got.GetLatestConsumeFreeTime() != 1_700_000_000_000 {
		t.Fatalf("LatestConsumeFreeTime = %d, want unchanged ms", got.GetLatestConsumeFreeTime())
	}
	if got.GetAccountResource().GetLatestConsumeTimeForEnergy() != 300_000 {
		t.Fatalf("LatestConsumeTimeForEnergy = %d, want 300000", got.GetAccountResource().GetLatestConsumeTimeForEnergy())
	}
	if raw.GetLatestConsumeTime() != 591_627_589 {
		t.Fatal("WireFormatAccount mutated input proto")
	}
}
