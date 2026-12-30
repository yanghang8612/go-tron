package jsonrpc_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type parityStubBackend struct {
	stubBackend
	contracts        map[common.Address]*contractpb.SmartContract
	getContractErr   error
	solidifiedStrict error
	mining           bool
	coinbase         common.Address
	hasCoinbase      bool
	energyFee        int64
}

func (p *parityStubBackend) SolidifiedBlockNumStrict() (uint64, error) {
	if p.solidifiedStrict != nil {
		return 0, p.solidifiedStrict
	}
	return p.stubBackend.SolidifiedBlockNum(), nil
}

func (p *parityStubBackend) GasPrice() int64 {
	if p.energyFee > 0 {
		return p.energyFee
	}
	return 420
}

func (p *parityStubBackend) GetContract(addr common.Address) (*contractpb.SmartContract, error) {
	if p.getContractErr != nil {
		return nil, p.getContractErr
	}
	if p.contracts != nil {
		if sc, ok := p.contracts[addr]; ok {
			return sc, nil
		}
	}
	return nil, errors.New("contract not found")
}

func (p *parityStubBackend) BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error) {
	return tronapi.BuildTransaction(100, make([]byte, 32), 1700000000000, contractType, contract, feeLimit)
}

func (p *parityStubBackend) Coinbase() (common.Address, bool) { return p.coinbase, p.hasCoinbase }
func (p *parityStubBackend) IsMining() bool                   { return p.mining }

func postParityRPC(t *testing.T, handler http.Handler, method string, params interface{}) map[string]any {
	t.Helper()
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal rpc request: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/jsonrpc", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response %q: %v", rec.Body.String(), err)
	}
	return resp
}

func TestParityJSONRPCMethods_ServerAndLegacy(t *testing.T) {
	var coinbase common.Address
	coinbase[0] = 0x41
	coinbase[20] = 0x99

	headBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    42,
				Version:   39,
				Timestamp: 1700000000000,
			},
		},
	})

	contractAddr := common.BytesToAddress(common.FromHex("412222222222222222222222222222222222222222"))
	be := &parityStubBackend{
		stubBackend: stubBackend{
			blockNumber: 42,
			block:       headBlock,
		},
		contracts: map[common.Address]*contractpb.SmartContract{
			contractAddr: {Name: "DemoContract"},
		},
		mining:      true,
		coinbase:    coinbase,
		hasCoinbase: true,
		energyFee:   420,
	}

	srv := jsonrpc.NewServer(be, 0)
	defer srv.Stop()

	for _, tc := range []struct {
		name    string
		handler http.Handler
	}{
		{"rpc.Server", srv.Handler()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// eth_protocolVersion -> 0x27 (39)
			r := postParityRPC(t, tc.handler, "eth_protocolVersion", []any{})
			if r["result"] != "0x27" {
				t.Fatalf("eth_protocolVersion = %v, want 0x27", r)
			}
			// eth_coinbase -> 0x + 21-byte TRON address hex
			r = postParityRPC(t, tc.handler, "eth_coinbase", []any{})
			wantCoinbase := "0x" + hex.EncodeToString(coinbase.Bytes())
			if r["result"] != wantCoinbase {
				t.Fatalf("eth_coinbase = %v, want %s", r, wantCoinbase)
			}
			// eth_mining -> true
			r = postParityRPC(t, tc.handler, "eth_mining", []any{})
			if r["result"] != true {
				t.Fatalf("eth_mining = %v, want true", r)
			}
			// eth_hashrate -> "0x0"
			r = postParityRPC(t, tc.handler, "eth_hashrate", []any{})
			if r["result"] != "0x0" {
				t.Fatalf("eth_hashrate = %v, want 0x0", r)
			}
			// eth_getWork -> [blockHash, null, null]
			r = postParityRPC(t, tc.handler, "eth_getWork", []any{})
			arr, ok := r["result"].([]any)
			if !ok || len(arr) != 3 || arr[0] != "0x"+hex.EncodeToString(headBlock.Hash().Bytes()) || arr[1] != nil || arr[2] != nil {
				t.Fatalf("eth_getWork unexpected: %#v", r["result"])
			}

			// buildTransaction: TransferContract
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":         "0x1111111111111111111111111111111111111111",
				"to":           "0x3333333333333333333333333333333333333333",
				"value":        "0x3e8",
				"permissionId": 2,
				"extraData":    "hello",
				"visible":      true,
			}})
			if r["error"] != nil {
				t.Fatalf("buildTransaction transfer error: %v", r["error"])
			}
			resObj := r["result"].(map[string]any)
			txObj := resObj["transaction"].(map[string]any)
			if txObj["txID"] == "" || txObj["visible"] != true {
				t.Fatalf("unexpected transfer tx: %#v", txObj)
			}
			rawData := txObj["raw_data"].(map[string]any)
			contracts := rawData["contract"].([]any)
			c0 := contracts[0].(map[string]any)
			if c0["type"] != "TransferContract" {
				t.Fatalf("expected TransferContract, got %v", c0["type"])
			}
			if c0["Permission_id"] != float64(2) {
				t.Fatalf("expected Permission_id=2, got %v", c0["Permission_id"])
			}
			if rawData["data"] != "68656c6c6f" {
				t.Fatalf("expected TransferContract visible extraData hex='68656c6c6f', got %#v", rawData["data"])
			}

			// buildTransaction: TransferAssetContract (hex extraData with visible=false)
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":       "0x1111111111111111111111111111111111111111",
				"to":         "0x3333333333333333333333333333333333333333",
				"tokenId":    1000001,
				"tokenValue": 500,
				"extraData":  "0xcafe",
			}})
			if r["error"] != nil {
				t.Fatalf("buildTransaction asset error: %v", r["error"])
			}
			assetRawData := r["result"].(map[string]any)["transaction"].(map[string]any)["raw_data"].(map[string]any)
			if assetRawData["data"] != "cafe" {
				t.Fatalf("expected TransferAssetContract hex extraData='cafe', got %#v", assetRawData["data"])
			}
			c0 = r["result"].(map[string]any)["transaction"].(map[string]any)["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
			if c0["type"] != "TransferAssetContract" {
				t.Fatalf("expected TransferAssetContract, got %v", c0["type"])
			}

			// buildTransaction: TriggerSmartContract
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":  "0x1111111111111111111111111111111111111111",
				"to":    "0x2222222222222222222222222222222222222222",
				"gas":   "0x100",
				"input": "0xa9059cbb",
			}})
			if r["error"] != nil {
				t.Fatalf("buildTransaction trigger error: %v", r["error"])
			}
			rawData = r["result"].(map[string]any)["transaction"].(map[string]any)["raw_data"].(map[string]any)
			c0 = rawData["contract"].([]any)[0].(map[string]any)
			if c0["type"] != "TriggerSmartContract" {
				t.Fatalf("expected TriggerSmartContract, got %v", c0["type"])
			}
			if rawData["fee_limit"] != float64(0x100*420) {
				t.Fatalf("expected fee_limit=%d, got %v", 0x100*420, rawData["fee_limit"])
			}

			// buildTransaction: CreateSmartContract with ABI + bytecode
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":                       "0x1111111111111111111111111111111111111111",
				"gas":                        "0x200",
				"data":                       "0x60806040",
				"name":                       "MyToken",
				"abi":                        `[{"type":"function","name":"balanceOf","stateMutability":"view","inputs":[{"name":"a","type":"address"}],"outputs":[{"name":"","type":"uint256"}]}]`,
				"consumeUserResourcePercent": 50,
				"originEnergyLimit":          1000000,
			}})
			if r["error"] != nil {
				t.Fatalf("buildTransaction deploy error: %v", r["error"])
			}
			rawData = r["result"].(map[string]any)["transaction"].(map[string]any)["raw_data"].(map[string]any)
			c0 = rawData["contract"].([]any)[0].(map[string]any)
			if c0["type"] != "CreateSmartContract" {
				t.Fatalf("expected CreateSmartContract, got %v", c0["type"])
			}

			// buildTransaction: data/input conflict error matches geth/java-tron verbatim
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":  "0x1111111111111111111111111111111111111111",
				"data":  "0xdead",
				"input": "0xbeef",
			}})
			errObj, ok := r["error"].(map[string]any)
			if !ok || errObj["code"] != float64(-32602) || !strings.Contains(errObj["message"].(string), `both "data" and "input" are set and not equal`) {
				t.Fatalf("expected -32602 conflict error, got %#v", r["error"])
			}

			// buildTransaction: gas overflow -> -32602
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from": "0x1111111111111111111111111111111111111111",
				"gas":  "0x7fffffffffffffff",
				"data": "0x6080",
			}})
			errObj, ok = r["error"].(map[string]any)
			if !ok || errObj["code"] != float64(-32602) || !strings.Contains(errObj["message"].(string), "fee limit overflow") {
				t.Fatalf("expected -32602 overflow error, got %#v", r["error"])
			}

			// buildTransaction: wrapped TRON {"entrys":[...]} ABI (CreateSmartContract ignores extraData like java-tron TronJsonRpcImpl.java:1263)
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":      "0x1111111111111111111111111111111111111111",
				"gas":       "0x100",
				"data":      "0X6080",
				"extraData": "0Xdeadbeef",
				"abi":       `{"entrys":[{"type":"function","name":"foo","stateMutability":"view"}]}`,
			}})
			if r["error"] != nil {
				t.Fatalf("wrapped ABI + extraData failed: %v", r["error"])
			}
			rawData = r["result"].(map[string]any)["transaction"].(map[string]any)["raw_data"].(map[string]any)
			if rawData["data"] != nil && rawData["data"] != "" {
				t.Fatalf("CreateSmartContract must ignore extraData like java-tron: got %#v", rawData["data"])
			}

			// buildTransaction: rejects leading '+' quantity and out-of-range consumeUserResourcePercent
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":  "0x1111111111111111111111111111111111111111",
				"to":    "0x3333333333333333333333333333333333333333",
				"value": "+100",
			}})
			if r["error"] == nil {
				t.Fatalf("expected error for leading '+' quantity, got %#v", r)
			}
			r = postParityRPC(t, tc.handler, "buildTransaction", []any{map[string]any{
				"from":                       "0x1111111111111111111111111111111111111111",
				"data":                       "0x6080",
				"consumeUserResourcePercent": 150,
			}})
			if errObj, ok := r["error"].(map[string]any); !ok || errObj["code"] != float64(-32600) {
				t.Fatalf("expected error for consumeUserResourcePercent=150, got %#v", r)
			}
		})
	}

	// GetContract DB error must surface as internal RPC error (-32603), not silently fall back to TransferContract.
	be.getContractErr = errors.New("state db corrupted")
	rErr := postParityRPC(t, srv.Handler(), "buildTransaction", []any{map[string]any{
		"from":  "0x1111111111111111111111111111111111111111",
		"to":    "0x2222222222222222222222222222222222222222",
		"value": "0x1",
	}})
	be.getContractErr = nil
	if errObj, ok := rErr["error"].(map[string]any); !ok || errObj["code"] != float64(-32603) {
		t.Fatalf("expected -32603 internal error when GetContract fails, got %#v", rErr)
	}

	// Unconfigured coinbase returns internal error matching java-tron verbatim.
	beNoCoinbase := &parityStubBackend{stubBackend: stubBackend{blockNumber: 42}}
	srv2 := jsonrpc.NewServer(beNoCoinbase, 0)
	defer srv2.Stop()
	r := postParityRPC(t, srv2.Handler(), "eth_coinbase", []any{})
	errObj, ok := r["error"].(map[string]any)
	if !ok || errObj["code"] != float64(-32000) || errObj["message"] != "etherbase must be explicitly specified" {
		t.Fatalf("expected etherbase error, got %#v", r["error"])
	}
	if r2 := postParityRPC(t, srv2.Handler(), "eth_mining", []any{}); r2["result"] != false {
		t.Fatalf("expected eth_mining=false, got %#v", r2)
	}

	// SolidifiedBlockNumStrict DB error on "finalized" MUST fail closed with -32603
	// instead of silently serving Genesis block #0!
	be.solidifiedStrict = errors.New("corrupt solidified dynamic property")
	rFin := postParityRPC(t, srv.Handler(), "eth_getBlockByNumber", []any{"finalized", false})
	be.solidifiedStrict = nil
	if errFin, ok := rFin["error"].(map[string]any); !ok || errFin["code"] != float64(-32603) {
		t.Fatalf("expected -32603 internal error when SolidifiedBlockNumStrict fails on finalized, got %#v", rFin)
	}
}
