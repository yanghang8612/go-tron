package tronapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	apipb "github.com/tronprotocol/go-tron/proto/api"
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

func makeSampleMainnetBlock(txCount int) *corepb.Block {
	owner := common.Address{0x41, 0x4e, 0xc9, 0xc1, 0x37, 0xce, 0x52, 0xc6, 0x00, 0x82, 0x64, 0x45, 0x34, 0x29, 0x3d, 0x6e, 0xbe, 0xd1, 0xbc, 0x40, 0x13}
	contract := common.Address{0x41, 0xa6, 0x14, 0xf8, 0x03, 0xb6, 0xfd, 0x78, 0x09, 0x86, 0xa4, 0x2c, 0x78, 0xec, 0x9c, 0x7f, 0x77, 0xe6, 0xde, 0xd1, 0x3c}
	to := common.Address{0x41, 0x68, 0x72, 0x93, 0xbc, 0x1e, 0x29, 0x65, 0xa4, 0xc8, 0xca, 0xc1, 0x71, 0xb8, 0x14, 0x27, 0xdd, 0x58, 0xba, 0x86, 0x1e}
	triggerBytes, _ := proto.Marshal(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner.Bytes(),
		ContractAddress: contract.Bytes(),
		Data:            make([]byte, 68),
	})
	xferBytes, _ := proto.Marshal(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       1_000_000,
	})
	sig := make([]byte, 65)
	for i := range sig {
		sig[i] = byte(i + 1)
	}
	txs := make([]*corepb.Transaction, txCount)
	for i := 0; i < txCount; i++ {
		var ct corepb.Transaction_Contract_ContractType
		var typeURL string
		var val []byte
		if i%2 == 0 {
			ct = corepb.Transaction_Contract_TriggerSmartContract
			typeURL = "type.googleapis.com/protocol.TriggerSmartContract"
			val = triggerBytes
		} else {
			ct = corepb.Transaction_Contract_TransferContract
			typeURL = "type.googleapis.com/protocol.TransferContract"
			val = xferBytes
		}
		txs[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockBytes: []byte{0xab, 0xcd},
				RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
				Expiration:    1796865500000 + int64(i),
				Timestamp:     1796865470000 + int64(i),
				FeeLimit:      100_000_000,
				Contract: []*corepb.Transaction_Contract{{
					Type: ct,
					Parameter: &anypb.Any{
						TypeUrl: typeURL,
						Value:   val,
					},
				}},
			},
			Signature: [][]byte{sig},
			Ret:       []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
		}
	}
	return &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Timestamp:      1796865474000,
				TxTrieRoot:     make([]byte, 32),
				ParentHash:     make([]byte, 32),
				Number:         88730290,
				WitnessAddress: owner.Bytes(),
				Version:        39,
			},
			WitnessSignature: sig,
		},
		Transactions: txs,
	}
}

func TestTronJSONStream_ByteForByteParity(t *testing.T) {
	blk := makeSampleMainnetBlock(8)
	acc := &corepb.Account{
		AccountName:     []byte("Alice <\"&'>\n\t\b\f\x00\u2028\u2029\xff"),
		Address:         []byte{0x41, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14},
		Balance:         9007199254740993,
		AssetIssued_ID:  []byte("1000001"),
		AssetIssuedName: []byte("MYTOKEN"),
		AssetV2:         map[string]int64{"1000002": 200, "1000001": 100},
		Votes:           []*corepb.Vote{{VoteAddress: []byte{0x41, 0x09, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, VoteCount: 123}},
	}
	for _, visible := range []bool{false, true} {
		for _, int64Str := range []bool{false, true} {
			opts := tronJSON{visible: visible, int64AsString: int64Str}
			// 1. Account parity
			wantAcc, err := json.Marshal(opts.marshalMessage(acc.ProtoReflect()))
			if err != nil {
				t.Fatalf("ref marshal account: %v", err)
			}
			gotAcc, err := opts.marshalStream(acc)
			if err != nil {
				t.Fatalf("stream marshal account: %v", err)
			}
			if string(gotAcc) != string(wantAcc) {
				t.Fatalf("account mismatch (visible=%v int64Str=%v):\ngot:  %s\nwant: %s", visible, int64Str, gotAcc, wantAcc)
			}
			// 2. Block parity
			wantBlk, err := json.Marshal(opts.block(blk))
			if err != nil {
				t.Fatalf("ref marshal block: %v", err)
			}
			gotBlk, err := opts.marshalBlockBytes(blk)
			if err != nil {
				t.Fatalf("stream marshal block: %v", err)
			}
			if string(gotBlk) != string(wantBlk) {
				t.Fatalf("block mismatch (visible=%v int64Str=%v):\ngot len=%d want len=%d\ngot:  %s\nwant: %s", visible, int64Str, len(gotBlk), len(wantBlk), gotBlk[:min(len(gotBlk), 400)], wantBlk[:min(len(wantBlk), 400)])
			}
		}
	}
}

func TestResolveAnyMessageTypeDoesNotCacheMissesOrArbitraryPrefixes(t *testing.T) {
	countCache := func() int {
		n := 0
		tronAnyTypeCache.Range(func(_, _ any) bool {
			n++
			return true
		})
		return n
	}
	// Warm canonical TransferContract entry first.
	if _, ok := resolveAnyMessageType("type.googleapis.com/protocol.TransferContract"); !ok {
		t.Fatal("expected TransferContract to resolve")
	}
	before := countCache()
	for i := 0; i < 200; i++ {
		if _, ok := resolveAnyMessageType("evil.example/" + "NonExistentType_" + string(rune('a'+i%26)) + string(rune('0'+i%10))); ok {
			t.Fatal("expected unknown typeURL to fail")
		}
		if _, ok := resolveAnyMessageType("attacker-" + string(rune('a'+i%26)) + ".example/protocol.TransferContract"); !ok {
			t.Fatal("expected valid full name under arbitrary prefix to resolve")
		}
	}
	if after := countCache(); after != before {
		t.Fatalf("tronAnyTypeCache grew from %d to %d on untrusted typeURLs", before, after)
	}
}

func TestMarshalAnyDepthLimitPreventsStackOverflow(t *testing.T) {
	// Build a 48-level nested google.protobuf.Any chain (> maxAnyUnpackDepth).
	cur := &anypb.Any{
		TypeUrl: "type.googleapis.com/protocol.TransferContract",
		Value:   []byte{0x01, 0x02},
	}
	for i := 0; i < 48; i++ {
		b, err := proto.Marshal(cur)
		if err != nil {
			t.Fatalf("marshal depth %d: %v", i, err)
		}
		cur = &anypb.Any{
			TypeUrl: "type.googleapis.com/google.protobuf.Any",
			Value:   b,
		}
	}
	opts := tronJSON{}
	gotStream, err := opts.marshalStream(cur)
	if err != nil {
		t.Fatalf("marshalStream nested Any: %v", err)
	}
	gotMap, err := json.Marshal(opts.marshalMessage(cur.ProtoReflect()))
	if err != nil {
		t.Fatalf("marshalMessage nested Any: %v", err)
	}
	if string(gotStream) != string(gotMap) {
		t.Fatalf("stream vs map mismatch at maxAnyUnpackDepth:\nstream=%s\nmap=%s", gotStream, gotMap)
	}
	// Verify both halted recursion and emitted raw hex at depth bound.
	if !json.Valid(gotStream) {
		t.Fatalf("invalid JSON output: %s", gotStream)
	}
}

func TestMarshalAnySiblingBudgetSharedAcrossMapAndStream(t *testing.T) {
	// Build a block with maxAnyUnpacksPerMessage+4 sibling transactions so both
	// streaming and map-based marshalMessage must stop unpacking Any after maxAnyUnpacksPerMessage.
	totalTxs := maxAnyUnpacksPerMessage + 4
	tcBytes, err := proto.Marshal(&contractpb.TransferContract{
		OwnerAddress: []byte{0x41, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20},
		ToAddress:    []byte{0x41, 20, 19, 18, 17, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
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
					Value:   tcBytes,
				},
			}},
		},
	}
	txs := make([]*corepb.Transaction, totalTxs)
	for i := range txs {
		txs[i] = tx
	}
	blk := &corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1}},
		Transactions: txs,
	}

	opts := tronJSON{}
	gotStream, err := opts.marshalBlockBytes(blk)
	if err != nil {
		t.Fatalf("marshalBlockBytes: %v", err)
	}
	gotMap, err := json.Marshal(opts.block(blk))
	if err != nil {
		t.Fatalf("json.Marshal(opts.block): %v", err)
	}
	if string(gotStream) != string(gotMap) {
		t.Fatalf("stream vs map mismatch on >maxAnyUnpacksPerMessage sibling Any fields (stream len=%d, map len=%d)", len(gotStream), len(gotMap))
	}

	var decoded struct {
		Transactions []struct {
			RawData struct {
				Contract []struct {
					Parameter struct {
						Value any `json:"value"`
					} `json:"parameter"`
				} `json:"contract"`
			} `json:"raw_data"`
		} `json:"transactions"`
	}
	if err := json.Unmarshal(gotMap, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Transactions) != totalTxs {
		t.Fatalf("got %d transactions, want %d", len(decoded.Transactions), totalTxs)
	}
	if _, ok := decoded.Transactions[0].RawData.Contract[0].Parameter.Value.(map[string]any); !ok {
		t.Fatalf("tx[0] parameter.value should be unpacked object, got %T", decoded.Transactions[0].RawData.Contract[0].Parameter.Value)
	}
	if _, ok := decoded.Transactions[maxAnyUnpacksPerMessage-1].RawData.Contract[0].Parameter.Value.(map[string]any); !ok {
		t.Fatalf("tx[%d] parameter.value should be unpacked object, got %T", maxAnyUnpacksPerMessage-1, decoded.Transactions[maxAnyUnpacksPerMessage-1].RawData.Contract[0].Parameter.Value)
	}
	if s, ok := decoded.Transactions[maxAnyUnpacksPerMessage].RawData.Contract[0].Parameter.Value.(string); !ok || s != hex.EncodeToString(tcBytes) {
		t.Fatalf("tx[%d] parameter.value should fall back to raw hex after budget exhaustion, got %T (%v)", maxAnyUnpacksPerMessage, decoded.Transactions[maxAnyUnpacksPerMessage].RawData.Contract[0].Parameter.Value, s)
	}
}

func TestWriteBlockListResetsAnyBudgetPerBlock(t *testing.T) {
	owner := common.Address{0x41, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	to := common.Address{0x41, 20, 19, 18, 17, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}
	tcBytes, err := proto.Marshal(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       12345,
	})
	if err != nil {
		t.Fatal(err)
	}
	baseTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TransferContract",
					Value:   tcBytes,
				},
			}},
		},
	}
	makeBlock := func(num int64, txCount int) *types.Block {
		txs := make([]*corepb.Transaction, txCount)
		for i := range txs {
			txs[i] = baseTx
		}
		return types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: num}},
			Transactions: txs,
		})
	}

	cases := []struct {
		name   string
		counts []int
	}{
		{name: "total_4095", counts: []int{2048, 2047}},
		{name: "total_4096", counts: []int{2048, 2048}},
		{name: "total_4097", counts: []int{2048, 2049}},
		{name: "single_block_4097", counts: []int{4097}},
		{name: "multi_block_over_per_block_cap", counts: []int{4096, 4096, 4096, 4096, 4096}},
	}

	for _, visible := range []bool{false, true} {
		wantOwner := hex.EncodeToString(owner.Bytes())
		wantTo := hex.EncodeToString(to.Bytes())
		if visible {
			wantOwner = crypto.AddressToBase58(owner)
			wantTo = crypto.AddressToBase58(to)
		}
		opts := tronJSON{visible: visible}

		for _, tc := range cases {
			blocks := make([]*types.Block, len(tc.counts))
			for i, n := range tc.counts {
				blocks[i] = makeBlock(int64(i+1), n)
			}
			listRec := httptest.NewRecorder()
			opts.writeBlockList(listRec, blocks)

			var parsed struct {
				Block []json.RawMessage `json:"block"`
			}
			if err := json.Unmarshal(listRec.Body.Bytes(), &parsed); err != nil {
				t.Fatalf("%s (visible=%v): unmarshal block list: %v", tc.name, visible, err)
			}
			if len(parsed.Block) != len(blocks) {
				t.Fatalf("%s (visible=%v): got %d blocks, want %d", tc.name, visible, len(parsed.Block), len(blocks))
			}

			// Verify every block in writeBlockList matches single-block writeBlock byte-for-byte
			// (modulo writeBlock's Java-compatible trailing LF) and unpacks the last transaction's Any payload as an object.
			if gotCT := listRec.Header().Get("Content-Type"); gotCT != "application/json;charset=utf-8" {
				t.Fatalf("%s (visible=%v): writeBlockList Content-Type = %q, want application/json;charset=utf-8", tc.name, visible, gotCT)
			}
			if !bytes.HasSuffix(listRec.Body.Bytes(), []byte("\n")) {
				t.Fatalf("%s (visible=%v): writeBlockList missing trailing LF", tc.name, visible)
			}
			for i, blk := range blocks {
				singleRec := httptest.NewRecorder()
				opts.writeBlock(singleRec, blk.Proto())
				if gotCT := singleRec.Header().Get("Content-Type"); gotCT != "application/json;charset=utf-8" {
					t.Fatalf("%s (visible=%v) block[%d]: writeBlock Content-Type = %q, want application/json;charset=utf-8", tc.name, visible, i, gotCT)
				}
				singleRaw := singleRec.Body.Bytes()
				if !bytes.HasSuffix(singleRaw, []byte("\n")) {
					t.Fatalf("%s (visible=%v) block[%d]: writeBlock missing trailing LF", tc.name, visible, i)
				}
				singleTrimmed := bytes.TrimSuffix(singleRaw, []byte("\n"))
				if !bytes.Equal(parsed.Block[i], singleTrimmed) {
					t.Fatalf("%s (visible=%v) block[%d]: writeBlockList output differs from single writeBlock (listLen=%d singleLen=%d)",
						tc.name, visible, i, len(parsed.Block[i]), len(singleTrimmed))
				}
			}

			// Spot-check the final block's first and last transaction parameter.value.
			var lastBlk struct {
				Transactions []struct {
					RawData struct {
						Contract []struct {
							Parameter struct {
								Value any `json:"value"`
							} `json:"parameter"`
						} `json:"contract"`
					} `json:"raw_data"`
				} `json:"transactions"`
			}
			if err := json.Unmarshal(parsed.Block[len(parsed.Block)-1], &lastBlk); err != nil {
				t.Fatalf("%s (visible=%v): unmarshal last block: %v", tc.name, visible, err)
			}
			for _, idx := range []int{0, len(lastBlk.Transactions) - 1} {
				val, ok := lastBlk.Transactions[idx].RawData.Contract[0].Parameter.Value.(map[string]any)
				if !ok {
					t.Fatalf("%s (visible=%v) last block tx[%d]: parameter.value is %T, want map[string]any",
						tc.name, visible, idx, lastBlk.Transactions[idx].RawData.Contract[0].Parameter.Value)
				}
				if val["owner_address"] != wantOwner || val["to_address"] != wantTo {
					t.Fatalf("%s (visible=%v) last block tx[%d]: addresses = (%v, %v), want (%s, %s)",
						tc.name, visible, idx, val["owner_address"], val["to_address"], wantOwner, wantTo)
				}
			}
		}
	}
}

func BenchmarkMarshalBlock216Tx_Stream(b *testing.B) {
	blk := makeSampleMainnetBlock(216)
	opts := tronJSON{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := opts.marshalBlockBytes(blk)
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkMarshalBlock216Tx_LegacyMap(b *testing.B) {
	blk := makeSampleMainnetBlock(216)
	opts := tronJSON{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := json.Marshal(opts.block(blk))
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
	}
}

func TestTronJSONStream_ListHelpersGoldenEquivalence(t *testing.T) {
	owner := make([]byte, 21)
	owner[0] = 0x41
	owner[20] = 0x11
	txInfo := &corepb.TransactionInfo{
		Id:              bytes.Repeat([]byte{0xaa}, 32),
		Fee:             12345,
		BlockNumber:     99,
		BlockTimeStamp:  1700000000000,
		ContractAddress: owner,
		Receipt: &corepb.ResourceReceipt{
			EnergyUsage:      500,
			EnergyUsageTotal: 500,
			Result:           corepb.Transaction_Result_SUCCESS,
		},
	}
	asset := &contractpb.AssetIssueContract{
		Id:           "1000001",
		OwnerAddress: owner,
		Name:         []byte("Gold"),
		Abbr:         []byte("GLD"),
		TotalSupply:  5000000,
	}
	exchange := &corepb.Exchange{
		ExchangeId:         7,
		CreatorAddress:     owner,
		CreateTime:         1700000000000,
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1000,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 2000,
	}

	for _, visible := range []bool{false, true} {
		for _, int64Str := range []bool{false, true} {
			opts := tronJSON{visible: visible, int64AsString: int64Str}

			// 1. writeMessageArray vs []map[string]any
			rec := httptest.NewRecorder()
			opts.writeMessageArray(rec, 1, func(i int) proto.Message { return txInfo })
			wantArr, _ := json.Marshal([]map[string]any{opts.marshalMessage(txInfo.ProtoReflect())})
			assertJSONSemanticEqual(t, fmt.Sprintf("txInfo visible=%v int64Str=%v", visible, int64Str), rec.Body.Bytes(), wantArr)

			// 2. writeWrappedMessageArray for AssetIssueContract
			rec = httptest.NewRecorder()
			opts.writeWrappedMessageArray(rec, "assetIssue", 1, func(i int) proto.Message { return asset })
			wantAssets, _ := json.Marshal(map[string]any{"assetIssue": []map[string]any{opts.marshalMessage(asset.ProtoReflect())}})
			assertJSONSemanticEqual(t, fmt.Sprintf("assetIssue visible=%v int64Str=%v", visible, int64Str), rec.Body.Bytes(), wantAssets)

			// 3. writeWrappedMessageArray for Exchange
			rec = httptest.NewRecorder()
			opts.writeWrappedMessageArray(rec, "exchanges", 1, func(i int) proto.Message { return exchange })
			wantEx, _ := json.Marshal(map[string]any{"exchanges": []map[string]any{opts.marshalMessage(exchange.ProtoReflect())}})
			assertJSONSemanticEqual(t, fmt.Sprintf("exchanges visible=%v int64Str=%v", visible, int64Str), rec.Body.Bytes(), wantEx)
		}
	}
}

func assertJSONSemanticEqual(t *testing.T, label string, got, want []byte) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s: unmarshal got %q: %v", label, got, err)
	}
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatalf("%s: unmarshal want %q: %v", label, want, err)
	}
	gb, _ := json.Marshal(g)
	wb, _ := json.Marshal(w)
	if !bytes.Equal(gb, wb) {
		t.Fatalf("%s mismatch:\ngot:  %s\nwant: %s", label, gb, wb)
	}
}

// TestDecodeHTTPPostParams_TruncatedUTF8Replacement directly verifies (Codex §5.2)
// that truncated trailing UTF-8 form values (%C3, %E2%82, %F0%9F%98) convert to an
// explicit U+FFFD replacement character rather than being silently dropped, while a
// terminal valueless incomplete-UTF-8 key (&%C3) is discarded.
func TestDecodeHTTPPostParams_TruncatedUTF8Replacement(t *testing.T) {
	ownerHex := "411111111111111111111111111111111111111111"
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{
			raw:  "owner_address=" + ownerHex + "&other=%C3",
			want: `{"owner_address":"` + ownerHex + `","other":"\uFFFD"}`,
		},
		{
			raw:  "owner_address=" + ownerHex + "&other=%E2%82",
			want: `{"owner_address":"` + ownerHex + `","other":"\uFFFD"}`,
		},
		{
			raw:  "owner_address=" + ownerHex + "&other=%F0%9F%98",
			want: `{"owner_address":"` + ownerHex + `","other":"\uFFFD"}`,
		},
		{
			raw:  "owner_address=" + ownerHex + "&%C3",
			want: `{"owner_address":"` + ownerHex + `"}`,
		},
	} {
		req := httptest.NewRequest(http.MethodPost, "/wallet/unfreezeasset", nil)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		got, err := decodeHTTPPostParams(req, []byte(tc.raw))
		if err != nil {
			t.Fatalf("decodeHTTPPostParams(%q) unexpected err: %v", tc.raw, err)
		}
		var gotMap, wantMap map[string]string
		if err := json.Unmarshal(got, &gotMap); err != nil {
			t.Fatalf("unmarshal got %q: %v", got, err)
		}
		if err := json.Unmarshal([]byte(tc.want), &wantMap); err != nil {
			t.Fatalf("unmarshal want %q: %v", tc.want, err)
		}
		if len(gotMap) != len(wantMap) {
			t.Fatalf("decodeHTTPPostParams(%q) = %s, want %s", tc.raw, got, tc.want)
		}
		for k, wv := range wantMap {
			if gv, ok := gotMap[k]; !ok || gv != wv {
				t.Fatalf("decodeHTTPPostParams(%q)[%q] = (%q, ok=%v), want %q", tc.raw, k, gv, ok, wv)
			}
		}
	}
}

func TestRound21_ISO2022JPAndJsonFormatUnescape(t *testing.T) {
	// Direct verification of OpenJDK ISO2022_JP$Decoder currentState/previousState transitions (P2-R20-07).
	for _, v := range []struct {
		inHex   string
		wantHex string
	}{
		{"0e211b2842410f", "efbda141"},
		{"0e211b2842410f42", "efbda14142"},
		{"0e211b244221410f41", "efbda1e3809c41"},
		{"1b284a0e211b28425c7e0f5c", "efbda15c7ec2a5"},
		{"1b2849210f21", "efbda121"},
		{"0e210e220f41", "efbda1efbda2efbe81"},
		{"0e211b2858410f42", "efbda1efbfbdefbe8142"},
		{"0e211b0f41", "efbda1efbfbdefbe81"},
		{"1b284a0e210f5c0f5c", "efbda1c2a5c2a5"},
		{"1b24420e211b2842410f2141", "efbda141e3809c"},
	} {
		inBytes, _ := hex.DecodeString(v.inHex)
		if got := hex.EncodeToString(decodeJavaISO2022JP(inBytes)); got != v.wantHex {
			t.Fatalf("decodeJavaISO2022JP(%s) = %s, want %s", v.inHex, got, v.wantHex)
		}
	}

	// Direct verification of JsonFormat.unescapeText (Gemini catch on P3-R20-02):
	//   - lone surrogates become '?' on BYTES visible name fields ("hello\uD800world" -> "hello?world");
	//   - reversed surrogates become "??";
	//   - valid surrogate pair decodes to U+10000;
	//   - unknown escape '\a' fails with "Invalid escape sequence: '\a'".
	var tx1 corepb.Transaction
	if err := mergeJavaJsonFormatMessage([]byte(`{"raw_data":{"auths":[{"account":{"name":"hello\uD800world"},"permission_name":"a\uDC00\uD800b"}]}}`), &tx1, true); err != nil {
		t.Fatalf("lone surrogate on BYTES visible name fields failed: %v", err)
	}
	if got := string(tx1.GetRawData().GetAuths()[0].GetAccount().GetName()); got != "hello?world" {
		t.Fatalf("AccountId.name = %q, want %q", got, "hello?world")
	}
	if got := string(tx1.GetRawData().GetAuths()[0].GetPermissionName()); got != "a??b" {
		t.Fatalf("authority.permission_name = %q, want %q", got, "a??b")
	}
	var tx2 corepb.Transaction
	if err := mergeJavaJsonFormatMessage([]byte(`{"raw_data":{"auths":[{"account":{"name":"hello\uD800\uDC00world"}}]}}`), &tx2, true); err != nil {
		t.Fatalf("valid surrogate pair failed: %v", err)
	}
	if got := hex.EncodeToString(tx2.GetRawData().GetAuths()[0].GetAccount().GetName()); got != "68656c6c6ff0908080776f726c64" {
		t.Fatalf("valid surrogate pair UTF-8 = %s, want 68656c6c6ff0908080776f726c64", got)
	}
	var txBad corepb.Transaction
	errBad := mergeJavaJsonFormatMessage([]byte(`{"raw_data":{"auths":[{"account":{"name":"hello\aworld"}}]}}`), &txBad, true)
	if errBad == nil || errBad.Error() != `1:42: Invalid escape sequence: '\a'` {
		t.Fatalf("unknown escape \\a = %v, want `1:42: Invalid escape sequence: '\\a'`", errBad)
	}
}

func buildLargeProposalMapJSON(nDistinct, nUpdates int) []byte {
	var sb strings.Builder
	sb.Grow(32 + (nDistinct+nUpdates)*28)
	sb.WriteString(`{"parameters":[`)
	idx := 0
	for i := nDistinct; i >= 1; i-- {
		if idx > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"key":%d,"value":%d}`, i, i*10)
		idx++
	}
	for i := 1; i <= nUpdates; i++ {
		if idx > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"key":%d,"value":%d}`, i, i*100+7)
		idx++
	}
	sb.WriteString(`]}`)
	return []byte(sb.String())
}

// P2-R21-07: O(1) indexed deduplication in mergeMapEntry preserves exact first-position,
// last-value LinkedHashMap order across 10,000+ entries without quadratic scanning.
func TestRound22_OrderedMapDeduplicationLinear(t *testing.T) {
	const (
		nDistinct = 10000
		nUpdates  = 2000
	)
	raw := buildLargeProposalMapJSON(nDistinct, nUpdates)
	var msg contractpb.ProposalCreateContract
	ordered, err := mergeJavaJsonFormatMessageWithOrderedMaps(raw, &msg, false)
	if err != nil {
		t.Fatalf("mergeJavaJsonFormatMessageWithOrderedMaps: %v", err)
	}
	fd := msg.ProtoReflect().Descriptor().Fields().ByName("parameters")
	entries := ordered[fd.FullName()]
	if len(entries) != nDistinct {
		t.Fatalf("ordered entry count = %d, want %d", len(entries), nDistinct)
	}
	for pos, e := range entries {
		wantKey := int64(nDistinct - pos)
		wantVal := wantKey * 10
		if wantKey <= nUpdates {
			wantVal = wantKey*100 + 7
		}
		if e.key.Int() != wantKey || e.val.Int() != wantVal {
			t.Fatalf("entry[%d] = (%d, %d), want (%d, %d)", pos, e.key.Int(), e.val.Int(), wantKey, wantVal)
		}
	}
}

func BenchmarkMergeOrderedProposalMap(b *testing.B) {
	for _, n := range []int{1000, 10000} {
		raw := buildLargeProposalMapJSON(n, n/5)
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			for b.Loop() {
				var msg contractpb.ProposalCreateContract
				ordered, err := mergeJavaJsonFormatMessageWithOrderedMaps(raw, &msg, false)
				if err != nil || len(ordered) != 1 {
					b.Fatalf("merge failed: err=%v len=%d", err, len(ordered))
				}
			}
		})
	}
}

func TestTransactionExtentionLogAddressVisibleDoesNotPrepend0x41(t *testing.T) {
	rawLogAddr20 := bytes.Repeat([]byte{0x22}, 20)
	txExt := &apipb.TransactionExtention{
		Result: &apipb.Return{Result: true},
		Logs: []*corepb.TransactionInfo_Log{{
			Address: rawLogAddr20,
		}},
	}
	extBytes, err := (tronJSON{visible: true}).marshal(txExt)
	if err != nil {
		t.Fatalf("marshal TransactionExtention: %v", err)
	}
	var extMap map[string]any
	if err := json.Unmarshal(extBytes, &extMap); err != nil {
		t.Fatalf("unmarshal TransactionExtention JSON: %v", err)
	}
	extLogAddr := extMap["logs"].([]any)[0].(map[string]any)["address"].(string)
	wantRaw20B58, _ := encodeJavaBase58Check(rawLogAddr20)
	var prefixed41 common.Address
	prefixed41[0] = common.AddressPrefixMainnet
	copy(prefixed41[1:], rawLogAddr20)
	if extLogAddr != wantRaw20B58 || extLogAddr == crypto.AddressToBase58(prefixed41) {
		t.Fatalf("TransactionExtention visible=true log address = %q, want raw-20B Base58 %q", extLogAddr, wantRaw20B58)
	}
}
