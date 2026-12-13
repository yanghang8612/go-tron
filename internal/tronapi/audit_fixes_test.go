package tronapi_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	tronapi "github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type auditHTTPStub struct {
	solidStubBackend
	curBlock              *types.Block
	assets                []*contractpb.AssetIssueContract
	assetByName           *contractpb.AssetIssueContract
	txInfos               []*corepb.TransactionInfo
	txByID                *corepb.Transaction
	txInfoByID            *corepb.TransactionInfo
	rangeBlocks           []*types.Block
	blocksByNum           map[uint64]*types.Block
	txByBuilder           *corepb.Transaction
	proposalTxByBuilder   *corepb.Transaction
	contractTxByBuilder   *corepb.Transaction
	lastGetAccountAddr    common.Address
	getAccountCalls       int
	getBlockByHashCalls   int
	accountByAddr         map[common.Address]*types.Account
	lastTriggerData       []byte
	lastEstimateData      []byte
	lastFeeLimit          int64
	estimateVal           int64
	useEstimateVal        bool
	proposalBuildCalls    int
	lastProposalOwner     common.Address
	lastProposalParams    map[int64]int64
	contractBuildCalls    int
	proposalBuildErr      error
	contractBuildErr      error
	lastBuiltContractType corepb.Transaction_Contract_ContractType
	lastBuiltContractMsg  proto.Message
}

type stubHTTPPrunedErr struct{ msg string }

func (e *stubHTTPPrunedErr) Error() string       { return e.msg }
func (e *stubHTTPPrunedErr) PrunedHistory() bool { return true }

type stubHTTPNotFoundErr struct {
	msg      string
	notFound bool
}

func (e *stubHTTPNotFoundErr) Error() string  { return e.msg }
func (e *stubHTTPNotFoundErr) NotFound() bool { return e.notFound }

func (s *auditHTTPStub) CurrentBlock() *types.Block { return s.curBlock }

func (s *auditHTTPStub) GetBlockByNumber(num uint64) (*types.Block, error) {
	if s.blockErr != nil {
		return nil, s.blockErr
	}
	if s.blocksByNum != nil {
		if b, ok := s.blocksByNum[num]; ok {
			return b, nil
		}
		return nil, nil
	}
	return s.solidStubBackend.GetBlockByNumber(num)
}

func (s *auditHTTPStub) GetAccount(addr common.Address) (*types.Account, error) {
	s.getAccountCalls++
	s.lastGetAccountAddr = addr
	if s.accountByAddr != nil {
		if acc, ok := s.accountByAddr[addr]; ok {
			return acc, nil
		}
		return nil, nil
	}
	return s.solidStubBackend.GetAccount(addr)
}

func (s *auditHTTPStub) GetBlockByHash(h common.Hash) (*types.Block, error) {
	s.getBlockByHashCalls++
	if s.hashErr != nil {
		return nil, s.hashErr
	}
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

func (s *auditHTTPStub) GetTransactionByID(h common.Hash) (*corepb.Transaction, error) {
	if s.txByID != nil {
		return s.txByID, nil
	}
	return s.solidStubBackend.GetTransactionByID(h)
}

func (s *auditHTTPStub) GetTransactionInfoByID(h common.Hash) (*corepb.TransactionInfo, error) {
	if s.txInfoByID != nil {
		return s.txInfoByID, nil
	}
	return s.solidStubBackend.GetTransactionInfoByID(h)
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
	s.lastFeeLimit = feeLimit
	s.lastTriggerData = append([]byte(nil), data...)
	if s.triggerErr != nil {
		return s.txByBuilder, s.triggerResult, s.triggerErr
	}
	return s.txByBuilder, s.triggerResult, nil
}

func (s *auditHTTPStub) BuildTriggerContractTransactionWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, feeLimit int64, opts tronapi.ContractCallOptions) (*corepb.Transaction, *tronapi.TriggerResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	return s.BuildTriggerContractTransactionWithOptions(owner, contract, data, feeLimit, opts)
}

func (s *auditHTTPStub) TriggerConstantContractWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions) (*tronapi.TriggerResult, error) {
	s.lastTriggerData = append([]byte(nil), data...)
	return s.solidStubBackend.TriggerConstantContractWithOptionsContext(ctx, owner, contract, data, opts)
}

func (s *auditHTTPStub) EstimateEnergyWithOptionsContext(ctx context.Context, owner, contract common.Address, data []byte, opts tronapi.ContractCallOptions) (int64, error) {
	s.lastEstimateData = append([]byte(nil), data...)
	if s.useEstimateVal {
		s.lastCallOpts = opts
		return s.estimateVal, s.triggerErr
	}
	return s.solidStubBackend.EstimateEnergyWithOptionsContext(ctx, owner, contract, data, opts)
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
	s.proposalBuildCalls++
	s.lastProposalOwner = owner
	s.lastProposalParams = params
	if s.proposalBuildErr != nil {
		return nil, s.proposalBuildErr
	}
	if s.proposalTxByBuilder != nil {
		return proto.Clone(s.proposalTxByBuilder).(*corepb.Transaction), nil
	}
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildExchangeCreateTransaction(owner common.Address, firstTokenID []byte, firstTokenBalance int64, secondTokenID []byte, secondTokenBalance int64) (*corepb.Transaction, error) {
	return s.txByBuilder, nil
}

func (s *auditHTTPStub) BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error) {
	s.contractBuildCalls++
	s.lastBuiltContractType = contractType
	s.lastBuiltContractMsg = contract
	s.lastFeeLimit = feeLimit
	if s.contractBuildErr != nil {
		return nil, s.contractBuildErr
	}
	if s.contractTxByBuilder != nil {
		return proto.Clone(s.contractTxByBuilder).(*corepb.Transaction), nil
	}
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

// API-04 + P2-R5-04: HTTP contract endpoints forward call_value, token_id, call_token_value;
// only /wallet/triggersmartcontract forwards JSON fee_limit (matching java-tron servlets).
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

	for _, tc := range []struct {
		ep           string
		wantFeeLimit int64
	}{
		{"/wallet/triggersmartcontract", 50000000},
		{"/wallet/triggerconstantcontract", 0},
		{"/wallet/estimateenergy", 0},
		{"/walletsolidity/triggerconstantcontract", 0},
		{"/walletsolidity/estimateenergy", 0},
		{"/walletpbft/triggerconstantcontract", 0},
		{"/walletpbft/estimateenergy", 0},
	} {
		stub.lastCallOpts = tronapi.ContractCallOptions{}
		resp, err := http.Post(srv.URL+tc.ep, "application/json", strings.NewReader(callBody))
		if err != nil {
			t.Fatalf("POST %s: %v", tc.ep, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s status = %d, want 200", tc.ep, resp.StatusCode)
		}
		if stub.lastCallOpts.CallValue != 1000 || stub.lastCallOpts.TokenID != 1000001 || stub.lastCallOpts.CallTokenValue != 2000 || stub.lastCallOpts.FeeLimit != tc.wantFeeLimit {
			t.Fatalf("%s forwarded opts = %+v, want call_value=1000 token_id=1000001 call_token_value=2000 fee_limit=%d", tc.ep, stub.lastCallOpts, tc.wantFeeLimit)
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

	// (a4) Structured ProposalCreateContract with TRON map array parameters (no raw_data_hex):
	// Verify deterministic Java LinkedHashMap wire ordering & exact SHA-256 txid across
	// BOTH entry orders ({19, 0} and {0, 19}) and repeated runs!
	buildOrderedProposalRaw := func(entries [][2]int64) ([]byte, string) {
		var valBytes []byte
		valBytes = protowire.AppendTag(valBytes, 1, protowire.BytesType)
		valBytes = protowire.AppendBytes(valBytes, owner.Bytes())
		for _, kv := range entries {
			var entry []byte
			entry = protowire.AppendTag(entry, 1, protowire.VarintType)
			entry = protowire.AppendVarint(entry, uint64(kv[0]))
			entry = protowire.AppendTag(entry, 2, protowire.VarintType)
			entry = protowire.AppendVarint(entry, uint64(kv[1]))
			valBytes = protowire.AppendTag(valBytes, 2, protowire.BytesType)
			valBytes = protowire.AppendBytes(valBytes, entry)
		}
		rawTx := &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_ProposalCreateContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.ProposalCreateContract",
					Value:   valBytes,
				},
			}},
			Timestamp:  1700000000000,
			Expiration: 1700000060000,
		}
		rb, err := proto.Marshal(rawTx)
		if err != nil {
			t.Fatalf("marshal ordered proposal raw: %v", err)
		}
		sum := sha256.Sum256(rb)
		return rb, hex.EncodeToString(sum[:])
	}
	wantProp19_0Raw, wantProp19_0Hash := buildOrderedProposalRaw([][2]int64{{19, 259200000}, {0, 100000}})
	wantProp0_19Raw, wantProp0_19Hash := buildOrderedProposalRaw([][2]int64{{0, 100000}, {19, 259200000}})
	if wantProp19_0Hash == wantProp0_19Hash {
		t.Fatalf("expected distinct txids for different proposal map orders")
	}
	for _, tc := range []struct {
		name     string
		paramsJS string
		wantRaw  []byte
		wantHash string
	}{
		{
			name:     "order_19_0",
			paramsJS: `[{"key": 19, "value": 259200000}, {"key": 0, "value": 100000}]`,
			wantRaw:  wantProp19_0Raw,
			wantHash: wantProp19_0Hash,
		},
		{
			name:     "order_0_19",
			paramsJS: `[{"key": 0, "value": 100000}, {"key": 19, "value": 259200000}]`,
			wantRaw:  wantProp0_19Raw,
			wantHash: wantProp0_19Hash,
		},
	} {
		structuredProp := fmt.Sprintf(`{
			"raw_data": {
				"contract": [{
					"type": "ProposalCreateContract",
					"parameter": {
						"type_url": "type.googleapis.com/protocol.ProposalCreateContract",
						"value": {
							"owner_address": "%s",
							"parameters": %s
						}
					}
				}],
				"timestamp": 1700000000000,
				"expiration": 1700000060000
			},
			"visible": true
		}`, crypto.AddressToBase58(owner), tc.paramsJS)
		for iter := 0; iter < 5; iter++ {
			resProp := postJSON(t, srv.URL+"/wallet/broadcasttransaction", structuredProp)
			if resProp["result"] != true || resProp["txid"] != tc.wantHash {
				t.Fatalf("%s iter %d broadcast = %+v, want exact txid=%s", tc.name, iter, resProp, tc.wantHash)
			}
			gotRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData())
			if !bytes.Equal(gotRaw, tc.wantRaw) {
				t.Fatalf("%s iter %d raw_data mismatch:\ngot:  %x\nwant: %x", tc.name, iter, gotRaw, tc.wantRaw)
			}
		}
	}
	// Empty bytes field ("") in structured tx must decode to exact TriggerSmartContract raw_data and txID.
	emptyDataStructured := fmt.Sprintf(`{
		"raw_data": {
			"contract": [{
				"type": "TriggerSmartContract",
				"parameter": {
					"type_url": "type.googleapis.com/protocol.TriggerSmartContract",
					"value": {"owner_address": "%s", "contract_address": "%s", "data": ""}
				}
			}],
			"timestamp": 1700000000000,
			"expiration": 1700000060000
		},
		"visible": true
	}`, crypto.AddressToBase58(owner), crypto.AddressToBase58(to))
	wantEmptyAny, _ := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: to[:],
	})
	wantEmptyAny.TypeUrl = "type.googleapis.com/protocol.TriggerSmartContract"
	wantEmptyRaw, _ := proto.Marshal(&corepb.TransactionRaw{
		Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: wantEmptyAny}},
		Timestamp:  1700000000000,
		Expiration: 1700000060000,
	})
	wantEmptyHash := common.Sha256(wantEmptyRaw).Hex()
	resEmptyData := postJSON(t, srv.URL+"/wallet/broadcasttransaction", emptyDataStructured)
	if resEmptyData["result"] != true || resEmptyData["txid"] != wantEmptyHash {
		t.Fatalf("empty bytes field structured broadcast = %+v, want result=true txid=%s", resEmptyData, wantEmptyHash)
	}
	gotEmptyRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData())
	if !bytes.Equal(gotEmptyRaw, wantEmptyRaw) {
		t.Fatalf("empty bytes field raw_data mismatch:\ngot:  %x\nwant: %x", gotEmptyRaw, wantEmptyRaw)
	}

	// P1-R3-02 + P2-R4-09: End-to-end /wallet/proposalcreate([19:0, 0:3600000], Permission_id:2) ->
	// /wallet/gettransactionbyid -> structured-only /wallet/broadcasttransaction (WITHOUT raw_data_hex!)
	// MUST preserve exact wire bytes, [19,0] order (including zero-value & key-0 MapEntry tags),
	// Permission_id=2, and SHA-256 txID; negative Permission_id must be ignored!
	stub.proposalCreateTx, _ = tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
		corepb.Transaction_Contract_ProposalCreateContract,
		&contractpb.ProposalCreateContract{OwnerAddress: owner[:], Parameters: map[int64]int64{19: 0, 0: 3600000}}, 0)
	createdProp := postJSON(t, srv.URL+"/wallet/proposalcreate", fmt.Sprintf(
		`{"owner_address":"%s","parameters":[{"key":19,"value":0},{"key":0,"value":3600000}],"Permission_id":2,"visible":true}`,
		crypto.AddressToBase58(owner),
	))
	createdTxID, _ := createdProp["txID"].(string)
	createdRawHex, _ := createdProp["raw_data_hex"].(string)
	createdRawBytes, err := hex.DecodeString(createdRawHex)
	if err != nil || len(createdRawBytes) == 0 {
		t.Fatalf("proposalcreate raw_data_hex decode err=%v hex=%q", err, createdRawHex)
	}
	var createdRawPB corepb.TransactionRaw
	if err := proto.Unmarshal(createdRawBytes, &createdRawPB); err != nil {
		t.Fatalf("proposalcreate unmarshal raw_data: %v", err)
	}
	if createdRawPB.GetContract()[0].GetPermissionId() != 2 {
		t.Fatalf("proposalcreate raw_data Permission_id = %d, want 2", createdRawPB.GetContract()[0].GetPermissionId())
	}
	createdContract0 := createdProp["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
	if createdContract0["Permission_id"].(float64) != 2 {
		t.Fatalf("proposalcreate JSON Permission_id = %v, want 2", createdContract0["Permission_id"])
	}
	// Verify outbound JSON emitted [19, 0] (NOT lexicographically sorted [0, 19]) with value=0 preserved!
	createdParams := createdContract0["parameter"].(map[string]any)["value"].(map[string]any)["parameters"].([]any)
	if len(createdParams) != 2 ||
		createdParams[0].(map[string]any)["key"].(float64) != 19 || createdParams[0].(map[string]any)["value"].(float64) != 0 ||
		createdParams[1].(map[string]any)["key"].(float64) != 0 || createdParams[1].(map[string]any)["value"].(float64) != 3600000 {
		t.Fatalf("proposalcreate outbound parameters order = %+v, want [{19,0}, {0,3600000}]", createdParams)
	}
	// Negative Permission_id must NOT be written onto the transaction (P2-R4-09).
	negPermProp := postJSON(t, srv.URL+"/wallet/proposalcreate", fmt.Sprintf(
		`{"owner_address":"%s","parameters":[{"key":19,"value":100000}],"Permission_id":-1,"visible":true}`,
		crypto.AddressToBase58(owner),
	))
	negPermContract0 := negPermProp["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
	if _, hasNegPerm := negPermContract0["Permission_id"]; hasNegPerm {
		t.Fatalf("proposalcreate negative Permission_id must be ignored, got %+v", negPermContract0)
	}
	// Serve the created proposal tx through /wallet/gettransactionbyid AND /wallet/getblockbynum (streaming).
	createdTxPB := &corepb.Transaction{RawData: &createdRawPB}
	createdTxHash := common.HexToHash(createdTxID)
	stub.txs = map[common.Hash]*corepb.Transaction{createdTxHash: createdTxPB}
	stub.blocks = map[uint64]*types.Block{
		99: types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 99, Timestamp: 1700000000000}},
			Transactions: []*corepb.Transaction{createdTxPB},
		}),
	}
	fetchedTxResp, err := http.Get(srv.URL + "/wallet/gettransactionbyid?value=" + createdTxID + "&visible=true")
	if err != nil {
		t.Fatalf("GET gettransactionbyid: %v", err)
	}
	defer fetchedTxResp.Body.Close()
	var fetchedTx map[string]any
	if err := json.NewDecoder(fetchedTxResp.Body).Decode(&fetchedTx); err != nil {
		t.Fatalf("decode gettransactionbyid: %v", err)
	}
	// Strip raw_data_hex so broadcasttransaction MUST reconstruct purely from structured raw_data!
	delete(fetchedTx, "raw_data_hex")
	delete(fetchedTx, "txID")
	roundTripBody, _ := json.Marshal(fetchedTx)
	rtRes := postJSON(t, srv.URL+"/wallet/broadcasttransaction", string(roundTripBody))
	if rtRes["result"] != true || rtRes["txid"] != createdTxID {
		t.Fatalf("gettransactionbyid -> structured-only broadcast txid = %+v, want exact %s", rtRes, createdTxID)
	}
	gotRTRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData())
	if !bytes.Equal(gotRTRaw, createdRawBytes) {
		t.Fatalf("structured round-trip raw_data mismatch:\ngot:  %x\nwant: %x", gotRTRaw, createdRawBytes)
	}
	// Also verify streaming getblockbynum preserves [19, 0] order!
	blkResp := postJSON(t, srv.URL+"/wallet/getblockbynum", `{"num":99,"visible":true}`)
	blkParams := blkResp["transactions"].([]any)[0].(map[string]any)["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)["parameter"].(map[string]any)["value"].(map[string]any)["parameters"].([]any)
	if len(blkParams) != 2 || blkParams[0].(map[string]any)["key"].(float64) != 19 || blkParams[1].(map[string]any)["key"].(float64) != 0 {
		t.Fatalf("streaming getblockbynum parameters order = %+v, want [19, 0]", blkParams)
	}

	// (b) P2-R17-05: raw_data_hex ONLY without structured raw_data is rejected matching Java Util.packTransaction.
	resHexOnly := postJSON(t, srv.URL+"/wallet/broadcasttransaction", fmt.Sprintf(`{"raw_data_hex":"%s","signature":["%s"]}`, rawHex, sigHex))
	if resHexOnly["Error"] != "Field 'raw_data' is missing" {
		t.Fatalf("raw_data_hex-only broadcast = %+v, want Error=\"Field 'raw_data' is missing\"", resHexOnly)
	}

	// (c) P2-R17-05: Both raw_data and raw_data_hex: structured raw_data ALWAYS wins (matching Java Util.packTransaction).
	resBoth := postJSON(t, srv.URL+"/wallet/broadcasttransaction", `{"raw_data":{"contract":[],"timestamp":2},"raw_data_hex":"7001"}`)
	wantTS2Raw := []byte{0x70, 0x02}
	wantTS2Hash := sha256.Sum256(wantTS2Raw)
	wantTS2Hex := hex.EncodeToString(wantTS2Hash[:])
	if resBoth["result"] != true || resBoth["txid"] != wantTS2Hex {
		t.Fatalf("both raw_data+raw_data_hex broadcast = %+v, want txid=%s", resBoth, wantTS2Hex)
	}
	if _, hasCode := resBoth["code"]; hasCode {
		t.Fatalf("P3-R17-04 successful broadcast must omit proto3 default code: %+v", resBoth)
	}
	if _, hasMsg := resBoth["message"]; hasMsg {
		t.Fatalf("P3-R17-04 successful broadcast must omit empty message: %+v", resBoth)
	}
	gotBothRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData())
	if !bytes.Equal(gotBothRaw, wantTS2Raw) {
		t.Fatalf("P2-R17-05 broadcast selected raw bytes %x, want 7002", gotBothRaw)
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

	// triggerconstantcontract on REVERT with empty output: result.result=true, constant_result=[""],
	// UTF-8 message under visible=true (and hex under visible=false), transaction present with visible=true.
	res := postJSON(t, srv.URL+"/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`,
		crypto.AddressToBase58(owner), crypto.AddressToBase58(contract),
	))
	resObj := res["result"].(map[string]any)
	if resObj["result"] != true || resObj["message"] != "REVERT opcode executed" {
		t.Fatalf("REVERT triggerconstantcontract visible=true result = %+v", resObj)
	}
	resHex := postJSON(t, srv.URL+"/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%x","contract_address":"%x","data":"6000"}`,
		owner.Bytes(), contract.Bytes(),
	))
	resHexObj := resHex["result"].(map[string]any)
	if resHexObj["result"] != true || resHexObj["message"] != hex.EncodeToString([]byte("REVERT opcode executed")) {
		t.Fatalf("REVERT triggerconstantcontract visible=false result = %+v", resHexObj)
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
	hasher      hash.Hash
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
	if w.hasher != nil {
		_, _ = w.hasher.Write(p)
	}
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

	// (a) Healthy stream emits multiple bounded chunks without retaining the body in the writer,
	// with maxChunk <= 128 KiB and bounded live heap growth (strictly below total streamed payload).
	runtime.GC()
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)
	streamHash := sha256.New()
	rec := &chunkRecordingWriter{captureBody: false, hasher: streamHash}
	req := httptest.NewRequest(http.MethodPost, "/wallet/getblockbylimitnext", strings.NewReader(`{"startNum":1000,"endNum":1100}`))
	mux.ServeHTTP(rec, req)
	runtime.GC()
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)
	if rec.writeCalls < 8 {
		t.Fatalf("writeBlockList writeCalls = %d, want >= 8 bounded streaming flushes", rec.writeCalls)
	}
	if rec.maxChunk > 128<<10 {
		t.Fatalf("writeBlockList maxChunk=%d exceeds 128 KiB streaming chunk bound (totalBytes=%d)", rec.maxChunk, rec.totalBytes)
	}
	if rec.totalBytes < 512<<10 {
		t.Fatalf("expected large multi-chunk stream (>512KiB), got %d bytes", rec.totalBytes)
	}
	// Verify post-stream retained live heap did not grow by the full streamed payload size.
	var retainedGrowth uint64
	if msAfter.HeapAlloc > msBefore.HeapAlloc {
		retainedGrowth = msAfter.HeapAlloc - msBefore.HeapAlloc
	}
	if retainedGrowth >= uint64(rec.totalBytes) {
		t.Fatalf("streaming retained heap grew by %d bytes >= total streamed %d bytes (before=%d after=%d)",
			retainedGrowth, rec.totalBytes, msBefore.HeapAlloc, msAfter.HeapAlloc)
	}
	// Verify streaming output digest equals a separately decoded valid JSON payload.
	recVerify := &chunkRecordingWriter{captureBody: true, hasher: sha256.New()}
	mux.ServeHTTP(recVerify, httptest.NewRequest(http.MethodPost, "/wallet/getblockbylimitnext", strings.NewReader(`{"startNum":1000,"endNum":1100}`)))
	if !bytes.Equal(streamHash.Sum(nil), recVerify.hasher.Sum(nil)) {
		t.Fatalf("streaming digest mismatch between discard writer and verification writer")
	}
	var decoded struct {
		Block []map[string]any `json:"block"`
	}
	if err := json.Unmarshal(recVerify.buf.Bytes(), &decoded); err != nil || len(decoded.Block) != 100 {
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

// P2-06 / P2-07 / P2-10 / P2-11: Round-3 HTTP parity regressions covering:
//   - visible=true on gettransactionbyid / gettransactioninfobyid (with nil GET body)
//   - 20-byte log address Base58 + UTF-8 resMessage in visible streaming/single txinfo
//   - visible=true on getpaginatedproposallist + explicit limit=0 -> empty + max 1000 cap
//   - triggerconstantcontract/triggersmartcontract/estimateenergy: result.code, Permission_id,
//     function_selector precedence over data, and request ctx cancellation propagation.
func TestHTTP_Round3ParityVisibleStreamingPaginationAndContext(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	to := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	ownerB58 := crypto.AddressToBase58(owner)
	toB58 := crypto.AddressToBase58(to)
	txHash := common.BytesToHash(bytes.Repeat([]byte{0xaa}, 32))

	txInfo := &corepb.TransactionInfo{
		Id:              txHash.Bytes(),
		BlockNumber:     42,
		BlockTimeStamp:  1700000000000,
		ContractAddress: owner.Bytes(),
		ResMessage:      []byte("REVERT opcode executed"),
		Log: []*corepb.TransactionInfo_Log{{
			Address: to.Bytes()[1:], // 20-byte raw TVM log address
			Topics:  [][]byte{bytes.Repeat([]byte{0x01}, 32)},
			Data:    []byte{0xde, 0xad},
		}},
	}
	stub := &auditHTTPStub{
		solidStubBackend: solidStubBackend{
			stubBackend: stubBackend{
				proposals: []*tronapi.ProposalInfo{{
					ProposalID:      1,
					ProposerAddress: hex.EncodeToString(owner.Bytes()),
					Approvals:       []string{hex.EncodeToString(to.Bytes())},
					State:           "APPROVED",
				}},
			},
			solidNum: 42,
			pbftNum:  42,
		},
		txInfos:     []*corepb.TransactionInfo{txInfo},
		txByID:      sampleTransferTx(owner, to, 99),
		txInfoByID:  txInfo,
		txByBuilder: sampleTransferTx(owner, to, 99),
	}
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	// 1. Nil-body GET /wallet/gettransactionbyid & /wallet/gettransactioninfobyid honor visible=true!
	reqTx := httptest.NewRequest(http.MethodGet, "/wallet/gettransactionbyid?value="+txHash.Hex()+"&visible=true", nil)
	reqTx.Body = nil
	recTx := httptest.NewRecorder()
	mux.ServeHTTP(recTx, reqTx)
	if recTx.Code != http.StatusOK || !strings.Contains(recTx.Body.String(), ownerB58) {
		t.Fatalf("GET gettransactionbyid visible=true status=%d body=%s, want Base58 %s", recTx.Code, recTx.Body.String(), ownerB58)
	}

	reqInfo := httptest.NewRequest(http.MethodGet, "/wallet/gettransactioninfobyid?value="+txHash.Hex()+"&visible=true", nil)
	reqInfo.Body = nil
	recInfo := httptest.NewRecorder()
	mux.ServeHTTP(recInfo, reqInfo)
	bodyInfo := recInfo.Body.String()
	if recInfo.Code != http.StatusOK || !strings.Contains(bodyInfo, toB58) || !strings.Contains(bodyInfo, `"resMessage":"REVERT opcode executed"`) {
		t.Fatalf("GET gettransactioninfobyid visible=true status=%d body=%s, want Base58 log addr %s & UTF-8 resMessage", recInfo.Code, bodyInfo, toB58)
	}

	// 2. Streaming /wallet/gettransactioninfobyblocknum?visible=true ALSO formats 20-byte log address
	// as 0x41-prefixed Base58 AND resMessage as UTF-8 text.
	recBlockInfo := httptest.NewRecorder()
	mux.ServeHTTP(recBlockInfo, httptest.NewRequest(http.MethodGet, "/wallet/gettransactioninfobyblocknum?num=42&visible=true", nil))
	bodyBlockInfo := recBlockInfo.Body.String()
	if recBlockInfo.Code != http.StatusOK || !strings.Contains(bodyBlockInfo, toB58) || !strings.Contains(bodyBlockInfo, `"resMessage":"REVERT opcode executed"`) {
		t.Fatalf("GET gettransactioninfobyblocknum visible=true body=%s, want Base58 log addr %s & UTF-8 resMessage", bodyBlockInfo, toB58)
	}

	// 3. /wallet/getpaginatedproposallist: visible=true converts proposer_address & approvals to Base58,
	// and explicit limit=0 returns empty [] (NOT 20!).
	recPropVis := httptest.NewRecorder()
	mux.ServeHTTP(recPropVis, httptest.NewRequest(http.MethodGet, "/wallet/getpaginatedproposallist?offset=0&limit=10&visible=true", nil))
	if recPropVis.Code != http.StatusOK || !strings.Contains(recPropVis.Body.String(), ownerB58) || !strings.Contains(recPropVis.Body.String(), toB58) {
		t.Fatalf("GET getpaginatedproposallist visible=true body=%s, want Base58 %s & %s", recPropVis.Body.String(), ownerB58, toB58)
	}
	recPropZero := httptest.NewRecorder()
	mux.ServeHTTP(recPropZero, httptest.NewRequest(http.MethodGet, "/wallet/getpaginatedproposallist?offset=0&limit=0", nil))
	var zeroProps struct {
		Proposals []map[string]any `json:"proposals"`
	}
	if err := json.Unmarshal(recPropZero.Body.Bytes(), &zeroProps); err != nil || len(zeroProps.Proposals) != 0 {
		t.Fatalf("explicit limit=0 returned %d proposals (err=%v): %s", len(zeroProps.Proposals), err, recPropZero.Body.String())
	}

	// 3b. P2-R3-10: GET /wallet/listproposals?visible=true returns HTTP 200 with Base58 proposer & approvals!
	recListProp := httptest.NewRecorder()
	mux.ServeHTTP(recListProp, httptest.NewRequest(http.MethodGet, "/wallet/listproposals?visible=true", nil))
	if recListProp.Code != http.StatusOK || !strings.Contains(recListProp.Body.String(), ownerB58) || !strings.Contains(recListProp.Body.String(), toB58) {
		t.Fatalf("GET /wallet/listproposals?visible=true status=%d body=%s, want 200 with Base58 %s & %s", recListProp.Code, recListProp.Body.String(), ownerB58, toB58)
	}

	// 4. function_selector overrides data, Permission_id is forwarded, non-REVERT failures emit exact
	// Java HTTP codes (CONTRACT_VALIDATE_ERROR for validation/ErrInsufficientBalance; OTHER_ERROR for
	// VM runtime exceptions) AND omit transaction/energy_used/constant_result/logs/internal_transactions.
	selHash := common.Keccak256([]byte("balanceOf(address)"))
	wantSel := selHash[:4]
	stub.triggerResult = &tronapi.TriggerResult{
		Result:      []byte{0x01},
		EnergyUsed:  123,
		Transaction: sampleTransferTx(owner, to, 1),
	}
	for _, tc := range []struct {
		name     string
		err      error
		wantCode string
		wantMsg  string
	}{
		{"validate", errors.New("Smart contract is not exist."), "CONTRACT_VALIDATE_ERROR", "Smart contract is not exist."},
		{"insufficient_balance", vm.ErrInsufficientBalance, "CONTRACT_VALIDATE_ERROR", vm.ErrInsufficientBalance.Error()},
		{"vm_out_of_energy", vm.ErrOutOfEnergy, "OTHER_ERROR", "class org.tron.core.vm.program.Program$OutOfEnergyException : " + vm.ErrOutOfEnergy.Error()},
		{"vm_trace_timeout", vm.ErrTraceTimeout, "OTHER_ERROR", vm.ErrTraceTimeout.Error()},
	} {
		stub.triggerErr = tc.err
		recConst := httptest.NewRecorder()
		mux.ServeHTTP(recConst, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"deadbeef","function_selector":"balanceOf(address)","Permission_id":2,"visible":true}`,
			ownerB58, toB58,
		))))
		var constResp map[string]any
		_ = json.Unmarshal(recConst.Body.Bytes(), &constResp)
		resMap := constResp["result"].(map[string]any)
		if _, hasRes := resMap["result"]; hasRes || resMap["code"] != tc.wantCode || resMap["message"] != tc.wantMsg {
			t.Fatalf("triggerconstantcontract/%s error result = %+v, want omitted result + code=%s msg=%q", tc.name, resMap, tc.wantCode, tc.wantMsg)
		}
		for _, forbidden := range []string{"transaction", "energy_used", "constant_result", "logs", "internal_transactions"} {
			if _, present := constResp[forbidden]; present {
				t.Fatalf("triggerconstantcontract/%s leaked %q on non-REVERT failure: %+v", tc.name, forbidden, constResp)
			}
		}
	}
	if !bytes.Equal(stub.lastTriggerData, wantSel) {
		t.Fatalf("function_selector did not override data: got %x want %x", stub.lastTriggerData, wantSel)
	}
	if stub.lastCallOpts.PermissionID != 2 {
		t.Fatalf("Permission_id = %d, want 2", stub.lastCallOpts.PermissionID)
	}

	// 4b. Successful /wallet/triggersmartcontract (positive Permission_id=2 applied; negative -1 ignored),
	// deployment /wallet/triggerconstantcontract contract_address, AND P2-R4-08 raw-byte
	// /wallet/getsignweight & /wallet/getapprovedlist deploy contract_address!
	stub.triggerErr = nil
	stub.txByBuilder = sampleTransferTx(owner, to, 1)
	recSmartOK := httptest.NewRecorder()
	mux.ServeHTTP(recSmartOK, httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","Permission_id":2,"visible":true}`,
		ownerB58, toB58,
	))))
	var smartOKResp map[string]any
	_ = json.Unmarshal(recSmartOK.Body.Bytes(), &smartOKResp)
	smartContract0 := smartOKResp["transaction"].(map[string]any)["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
	if smartContract0["Permission_id"].(float64) != 2 {
		t.Fatalf("successful triggersmartcontract Permission_id = %v, want 2: %+v", smartContract0["Permission_id"], smartOKResp)
	}
	// Negative Permission_id must be ignored on triggersmartcontract (P2-R4-09).
	stub.txByBuilder = sampleTransferTx(owner, to, 1)
	recSmartNegPerm := httptest.NewRecorder()
	mux.ServeHTTP(recSmartNegPerm, httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","Permission_id":-1,"visible":true}`,
		ownerB58, toB58,
	))))
	var smartNegResp map[string]any
	_ = json.Unmarshal(recSmartNegPerm.Body.Bytes(), &smartNegResp)
	smartNegContract0 := smartNegResp["transaction"].(map[string]any)["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
	if _, hasNeg := smartNegContract0["Permission_id"]; hasNeg {
		t.Fatalf("negative Permission_id must not be set on triggersmartcontract, got %+v", smartNegContract0)
	}

	deployTx, _ := tronapi.BuildTransaction(42, bytes.Repeat([]byte{0x44}, 32), 1700000000000,
		corepb.Transaction_Contract_CreateSmartContract,
		&contractpb.CreateSmartContract{
			OwnerAddress: owner[:],
			NewContract:  &contractpb.SmartContract{OriginAddress: owner[:], Bytecode: []byte{0x60, 0x00, 0x60, 0x00, 0xf3}},
		}, 0)
	stub.triggerResult = &tronapi.TriggerResult{Result: []byte{0x01}, EnergyUsed: 50, Transaction: deployTx}
	recDeploy := httptest.NewRecorder()
	mux.ServeHTTP(recDeploy, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
		`{"owner_address":"%s","data":"60006000f3","visible":true}`, ownerB58,
	))))
	var deployResp map[string]any
	_ = json.Unmarshal(recDeploy.Body.Bytes(), &deployResp)
	deployTxObj := deployResp["transaction"].(map[string]any)
	deployRawBytes, _ := proto.Marshal(deployTx.RawData)
	deployTxHash := sha256.Sum256(deployRawBytes)
	wantContractHash := common.Keccak256(append(deployTxHash[:], owner[:]...))
	wantContractAddr := hex.EncodeToString(append([]byte{0x41}, wantContractHash[12:32]...))
	if deployTxObj["contract_address"] != wantContractAddr {
		t.Fatalf("HTTP deploy transaction.contract_address = %v, want %s", deployTxObj["contract_address"], wantContractAddr)
	}

	// P2-R4-08 + P2-R17-05: /wallet/getsignweight and /wallet/getapprovedlist with structured raw_data
	// MUST populate transaction.transaction.contract_address and txID!
	for _, endpoint := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
		for _, vis := range []bool{false, true} {
			deployMap := tronapi.MarshalTransactionMap(deployTx, vis)
			deployMap["visible"] = vis
			delete(deployMap, "raw_data_hex")
			bodyBytes, _ := json.Marshal(deployMap)
			recSign := httptest.NewRecorder()
			mux.ServeHTTP(recSign, httptest.NewRequest(http.MethodPost, endpoint, bytes.NewReader(bodyBytes)))
			var signResp map[string]any
			_ = json.Unmarshal(recSign.Body.Bytes(), &signResp)
			innerTx, _ := signResp["transaction"].(map[string]any)["transaction"].(map[string]any)
			if innerTx["contract_address"] != wantContractAddr || innerTx["txID"] != hex.EncodeToString(deployTxHash[:]) {
				t.Fatalf("%s (visible=%v) structured deploy innerTx = %+v, want contract_address=%s txID=%x",
					endpoint, vis, innerTx, wantContractAddr, deployTxHash)
			}
		}
	}

	// P2-R4-03: HTTP /wallet/estimateenergy classifies non-timeout VM execution failures as
	// CONTRACT_EXE_ERROR, validation/ErrInsufficientBalance as CONTRACT_VALIDATE_ERROR,
	// and timeout/infra errors as OTHER_ERROR!
	for _, tc := range []struct {
		name     string
		err      error
		wantCode string
	}{
		{"validate", errors.New("Smart contract is not exist."), "CONTRACT_VALIDATE_ERROR"},
		{"self_transfer", errors.New("Cannot transfer TRX to yourself."), "CONTRACT_VALIDATE_ERROR"},
		{"insufficient_balance", vm.ErrInsufficientBalance, "CONTRACT_VALIDATE_ERROR"},
		{"vm_revert", vm.ErrExecutionReverted, "CONTRACT_EXE_ERROR"},
		{"vm_out_of_energy", vm.ErrOutOfEnergy, "CONTRACT_EXE_ERROR"},
		{"vm_invalid_op", vm.ErrInvalidOpCode, "CONTRACT_EXE_ERROR"},
		{"vm_timeout", vm.ErrAlreadyTimeOut, "OTHER_ERROR"},
		{"vm_trace_timeout", vm.ErrTraceTimeout, "OTHER_ERROR"},
	} {
		stub.estimateErr = tc.err
		recEst := httptest.NewRecorder()
		mux.ServeHTTP(recEst, httptest.NewRequest(http.MethodPost, "/wallet/estimateenergy", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, toB58,
		))))
		var estResp map[string]any
		_ = json.Unmarshal(recEst.Body.Bytes(), &estResp)
		resMap := estResp["result"].(map[string]any)
		if _, hasRes := resMap["result"]; hasRes || resMap["code"] != tc.wantCode {
			t.Fatalf("estimateenergy/%s result = %+v, want omitted result + code=%s", tc.name, resMap, tc.wantCode)
		}
	}
	stub.estimateErr = nil

	// 5. Request context cancellation propagates into constant-call and estimate-energy handlers.
	stub.triggerErr = nil
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	reqCanceled := httptest.NewRequest(http.MethodPost, "/wallet/estimateenergy", strings.NewReader(fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, toB58,
	))).WithContext(canceledCtx)
	recCanceled := httptest.NewRecorder()
	mux.ServeHTTP(recCanceled, reqCanceled)
	var cancelResp map[string]any
	_ = json.Unmarshal(recCanceled.Body.Bytes(), &cancelResp)
	cancelRes := cancelResp["result"].(map[string]any)
	if _, hasRes := cancelRes["result"]; hasRes || !strings.Contains(fmt.Sprint(cancelRes["message"]), "context canceled") {
		t.Fatalf("canceled estimateenergy = %+v, want omitted result + context canceled", cancelRes)
	}
}

// Round-6 HTTP regressions:
//   - P2-R5-03: Permission_id accepts int32 and quoted int32 strings (ignoring <=0),
//     and rejects null, floats, bools, non-integer/whitespace strings, and int32 overflow.
//   - P2-R5-02: Corrupt DP ("max_fee_limit") maps to OTHER_ERROR (never CONTRACT_VALIDATE_ERROR);
//     typed ContractValidateError / ContractExeError classify cleanly across trigger & estimate.
//   - P2-R4-08: Non-canonical protobuf field order in raw_data_hex hashes the raw wire bytes
//     for BOTH txID and CreateSmartContract contract_address in /wallet/getsignweight & /wallet/getapprovedlist.
func TestHTTP_Round6PermissionIDErrorCodesAndNonCanonicalDeploy(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	contract := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	ownerB58 := crypto.AddressToBase58(owner)
	contractB58 := crypto.AddressToBase58(contract)

	stub := &auditHTTPStub{
		solidStubBackend: solidStubBackend{
			stubBackend: stubBackend{
				triggerResult: &tronapi.TriggerResult{
					Result:     []byte{0x01},
					EnergyUsed: 100,
				},
			},
		},
		curBlock: types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: 10, Timestamp: 1700000000000},
			},
		}),
	}
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	// 1. P2-R5-03 + P2-R6-04: Permission_id parsing across proposalcreate, triggerconstantcontract,
	// triggersmartcontract, unfreezeasset — exact case-sensitive key + Java Integer.parseInt semantics.
	for _, tc := range []struct {
		name     string
		rawVal   string
		wantCode int
		wantPerm int32
	}{
		{"string_positive", `"2"`, http.StatusOK, 2},
		{"int_positive", `3`, http.StatusOK, 3},
		{"string_plus_sign", `"+2"`, http.StatusOK, 2},
		{"string_leading_zeros", `"002"`, http.StatusOK, 2},
		{"string_neg_zero_ignored", `"-0"`, http.StatusOK, 0},
		{"string_int32_max", `"2147483647"`, http.StatusOK, math.MaxInt32},
		{"string_int32_min_ignored", `"-2147483648"`, http.StatusOK, 0},
		{"string_unicode_arabic_digit", `"\u0662"`, http.StatusOK, 2},
		{"string_unicode_fullwidth_digit", `"\uff12"`, http.StatusOK, 2},
		{"string_supplementary_digit_rejected", "\"\U0001d7d0\"", http.StatusBadRequest, 0},
		{"string_negative_ignored", `"-1"`, http.StatusOK, 0},
		{"string_zero_ignored", `"0"`, http.StatusOK, 0},
		{"null_rejected", `null`, http.StatusBadRequest, 0},
		{"string_bare_plus_rejected", `"+"`, http.StatusBadRequest, 0},
		{"string_bare_minus_rejected", `"-"`, http.StatusBadRequest, 0},
		{"string_overflow_rejected", `"2147483648"`, http.StatusBadRequest, 0},
		{"int_overflow_rejected", `2147483648`, http.StatusBadRequest, 0},
		{"string_underflow_rejected", `"-2147483649"`, http.StatusBadRequest, 0},
		{"non_numeric_string_rejected", `"abc"`, http.StatusBadRequest, 0},
		{"empty_string_rejected", `""`, http.StatusBadRequest, 0},
		{"whitespace_string_rejected", `" 2"`, http.StatusBadRequest, 0},
		{"float_rejected", `1.5`, http.StatusBadRequest, 0},
		{"float_whole_rejected", `1.0`, http.StatusBadRequest, 0},
		{"bool_rejected", `true`, http.StatusBadRequest, 0},
	} {
		// 1a. /wallet/proposalcreate (Java ProposalCreateServlet returns HTTP 200 {"Error":"..."} on failure)
		stub.txByBuilder, _ = tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
			corepb.Transaction_Contract_ProposalCreateContract,
			&contractpb.ProposalCreateContract{OwnerAddress: owner[:], Parameters: map[int64]int64{19: 100000}}, 0)
		recProp := httptest.NewRecorder()
		mux.ServeHTTP(recProp, httptest.NewRequest(http.MethodPost, "/wallet/proposalcreate", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","parameters":[{"key":19,"value":100000}],"Permission_id":%s,"visible":true}`,
			ownerB58, tc.rawVal,
		))))
		if recProp.Code != http.StatusOK {
			t.Fatalf("proposalcreate Permission_id=%s status=%d, want 200 (body=%s)", tc.name, recProp.Code, recProp.Body.String())
		}
		var respProp map[string]any
		if err := json.Unmarshal(recProp.Body.Bytes(), &respProp); err != nil {
			t.Fatalf("proposalcreate Permission_id=%s invalid JSON %q: %v", tc.name, recProp.Body.String(), err)
		}
		if tc.wantCode == http.StatusOK {
			if _, hasErr := respProp["Error"]; hasErr {
				t.Fatalf("proposalcreate Permission_id=%s unexpected error %+v", tc.name, respProp)
			}
			c0 := respProp["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
			gotPerm, hasPerm := c0["Permission_id"]
			if tc.wantPerm > 0 {
				if !hasPerm || int32(gotPerm.(float64)) != tc.wantPerm {
					t.Fatalf("proposalcreate Permission_id=%s got=%v, want %d", tc.name, gotPerm, tc.wantPerm)
				}
			} else if hasPerm {
				t.Fatalf("proposalcreate Permission_id=%s expected omitted Permission_id, got %v", tc.name, gotPerm)
			}
		} else {
			errMsg, _ := respProp["Error"].(string)
			if errMsg == "" || respProp["txID"] != nil {
				t.Fatalf("proposalcreate rejected Permission_id=%s = %+v, want HTTP 200 {Error} envelope", tc.name, respProp)
			}
		}

		// 1b. /wallet/triggerconstantcontract (Java TriggerConstantContractServlet returns HTTP 200 OTHER_ERROR without default result:false)
		stub.lastCallOpts = tronapi.ContractCallOptions{}
		stub.triggerErr = nil
		stub.triggerResult = &tronapi.TriggerResult{Result: []byte{0x01}, EnergyUsed: 50, Transaction: sampleTransferTx(owner, contract, 1)}
		recConst := httptest.NewRecorder()
		mux.ServeHTTP(recConst, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000","Permission_id":%s,"visible":true}`,
			ownerB58, contractB58, tc.rawVal,
		))))
		if recConst.Code != http.StatusOK {
			t.Fatalf("triggerconstantcontract Permission_id=%s status=%d, want 200 (body=%s)", tc.name, recConst.Code, recConst.Body.String())
		}
		var respConst map[string]any
		if err := json.Unmarshal(recConst.Body.Bytes(), &respConst); err != nil {
			t.Fatalf("triggerconstantcontract Permission_id=%s invalid JSON: %v", tc.name, err)
		}
		resConst := respConst["result"].(map[string]any)
		if tc.wantCode == http.StatusOK {
			if resConst["result"] != true {
				t.Fatalf("triggerconstantcontract Permission_id=%s result=%+v, want true", tc.name, resConst)
			}
			if tc.wantPerm > 0 && stub.lastCallOpts.PermissionID != tc.wantPerm {
				t.Fatalf("triggerconstantcontract Permission_id=%s forwarded=%d, want %d", tc.name, stub.lastCallOpts.PermissionID, tc.wantPerm)
			}
		} else {
			_, hasRes := resConst["result"]
			if hasRes || resConst["code"] != "OTHER_ERROR" || respConst["transaction"] != nil {
				t.Fatalf("triggerconstantcontract rejected Permission_id=%s resp=%+v, want HTTP 200 OTHER_ERROR (omitted result:false) without transaction", tc.name, respConst)
			}
			if _, ok := respConst["execution_time_us"].(float64); !ok {
				t.Fatalf("triggerconstantcontract rejected Permission_id=%s missing execution_time_us: %+v", tc.name, respConst)
			}
		}

		// 1c. /wallet/triggersmartcontract (Java TriggerSmartContractServlet returns HTTP 200 OTHER_ERROR without default result:false)
		stub.lastCallOpts = tronapi.ContractCallOptions{}
		stub.txByBuilder = sampleTransferTx(owner, contract, 1)
		recSmart := httptest.NewRecorder()
		mux.ServeHTTP(recSmart, httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000","Permission_id":%s,"visible":true}`,
			ownerB58, contractB58, tc.rawVal,
		))))
		if recSmart.Code != http.StatusOK {
			t.Fatalf("triggersmartcontract Permission_id=%s status=%d, want 200 (body=%s)", tc.name, recSmart.Code, recSmart.Body.String())
		}
		var respSmart map[string]any
		if err := json.Unmarshal(recSmart.Body.Bytes(), &respSmart); err != nil {
			t.Fatalf("triggersmartcontract Permission_id=%s invalid JSON: %v", tc.name, err)
		}
		resSmart := respSmart["result"].(map[string]any)
		if tc.wantCode == http.StatusOK {
			if resSmart["result"] != true {
				t.Fatalf("triggersmartcontract Permission_id=%s result=%+v, want true", tc.name, resSmart)
			}
			c0 := respSmart["transaction"].(map[string]any)["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
			gotPerm, hasPerm := c0["Permission_id"]
			if tc.wantPerm > 0 {
				if !hasPerm || int32(gotPerm.(float64)) != tc.wantPerm {
					t.Fatalf("triggersmartcontract Permission_id=%s got=%v, want %d", tc.name, gotPerm, tc.wantPerm)
				}
			} else if hasPerm {
				t.Fatalf("triggersmartcontract Permission_id=%s expected omitted Permission_id, got %v", tc.name, gotPerm)
			}
		} else if _, hasRes := resSmart["result"]; hasRes || resSmart["code"] != "OTHER_ERROR" || respSmart["transaction"] != nil {
			t.Fatalf("triggersmartcontract rejected Permission_id=%s resp=%+v, want HTTP 200 OTHER_ERROR (omitted result:false) without transaction", tc.name, respSmart)
		}

		// 1d. /wallet/unfreezeasset (uses actual UnfreezeAssetContract fixture & Java HTTP 200 {"Error":"..."} envelope)
		stub.txByBuilder, _ = tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
			corepb.Transaction_Contract_UnfreezeAssetContract,
			&contractpb.UnfreezeAssetContract{OwnerAddress: owner[:]}, 0)
		recUnf := httptest.NewRecorder()
		mux.ServeHTTP(recUnf, httptest.NewRequest(http.MethodPost, "/wallet/unfreezeasset", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","Permission_id":%s,"visible":true}`, ownerB58, tc.rawVal,
		))))
		if recUnf.Code != http.StatusOK {
			t.Fatalf("unfreezeasset Permission_id=%s status=%d, want 200 (body=%s)", tc.name, recUnf.Code, recUnf.Body.String())
		}
		var respUnf map[string]any
		if err := json.Unmarshal(recUnf.Body.Bytes(), &respUnf); err != nil {
			t.Fatalf("unfreezeasset Permission_id=%s invalid JSON %q: %v", tc.name, recUnf.Body.String(), err)
		}
		if tc.wantCode == http.StatusOK {
			if _, hasErr := respUnf["Error"]; hasErr {
				t.Fatalf("unfreezeasset Permission_id=%s unexpected error %+v", tc.name, respUnf)
			}
			c0 := respUnf["raw_data"].(map[string]any)["contract"].([]any)[0].(map[string]any)
			if c0["type"] != "UnfreezeAssetContract" {
				t.Fatalf("unfreezeasset contract type = %v, want UnfreezeAssetContract", c0["type"])
			}
			gotPerm, hasPerm := c0["Permission_id"]
			if tc.wantPerm > 0 {
				if !hasPerm || int32(gotPerm.(float64)) != tc.wantPerm {
					t.Fatalf("unfreezeasset Permission_id=%s got=%v, want %d", tc.name, gotPerm, tc.wantPerm)
				}
			} else if hasPerm {
				t.Fatalf("unfreezeasset Permission_id=%s expected omitted Permission_id, got %v", tc.name, gotPerm)
			}
		} else {
			errMsg, _ := respUnf["Error"].(string)
			if errMsg == "" || respUnf["txID"] != nil {
				t.Fatalf("unfreezeasset rejected Permission_id=%s = %+v, want HTTP 200 {Error} envelope", tc.name, respUnf)
			}
		}
	}

	// 1e. P2-R6-04 + P2-R7-05: Exact case-sensitive "Permission_id" key ONLY (ignoring lowercase "permission_id"),
	// rejecting invalid first duplicate (e.g. {"Permission_id":2.5,"Permission_id":2}), AND real endpoint-specific
	// protobuf wire-equivalence between numeric 2 and string "2" (non-empty decoded PermissionId==2, SHA-256==txID,
	// and distinct txID when Permission_id is omitted)!
	fixedPropTx, _ := tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
		corepb.Transaction_Contract_ProposalCreateContract,
		&contractpb.ProposalCreateContract{OwnerAddress: owner[:], Parameters: map[int64]int64{19: 100000}}, 0)
	fixedPropTx.RawData.Timestamp = 1700000001000
	fixedTriggerTx, _ := tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
		corepb.Transaction_Contract_TriggerSmartContract,
		&contractpb.TriggerSmartContract{OwnerAddress: owner[:], ContractAddress: contract[:], Data: []byte{0x60, 0x00}}, 0)
	fixedTriggerTx.RawData.Timestamp = 1700000001000
	fixedUnfreezeTx, _ := tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
		corepb.Transaction_Contract_UnfreezeAssetContract,
		&contractpb.UnfreezeAssetContract{OwnerAddress: owner[:]}, 0)
	fixedUnfreezeTx.RawData.Timestamp = 1700000001000

	decodeAndVerifyTxWire := func(t *testing.T, label string, txMap map[string]any, wantType corepb.Transaction_Contract_ContractType, wantPerm int32) (rawHex, txID string) {
		t.Helper()
		rawHex, _ = txMap["raw_data_hex"].(string)
		txID, _ = txMap["txID"].(string)
		if rawHex == "" || txID == "" {
			t.Fatalf("%s missing computed fields raw_data_hex=%q txID=%q in %+v", label, rawHex, txID, txMap)
		}
		rawBytes, err := hex.DecodeString(rawHex)
		if err != nil {
			t.Fatalf("%s invalid raw_data_hex %q: %v", label, rawHex, err)
		}
		sum := sha256.Sum256(rawBytes)
		if gotHash := hex.EncodeToString(sum[:]); gotHash != txID {
			t.Fatalf("%s sha256(raw_data_hex)=%s != txID=%s", label, gotHash, txID)
		}
		var rawPB corepb.TransactionRaw
		if err := proto.Unmarshal(rawBytes, &rawPB); err != nil {
			t.Fatalf("%s proto.Unmarshal(raw_data_hex): %v", label, err)
		}
		if len(rawPB.Contract) != 1 {
			t.Fatalf("%s Contract len = %d, want 1", label, len(rawPB.Contract))
		}
		if rawPB.Contract[0].Type != wantType {
			t.Fatalf("%s Contract[0].Type = %v, want %v", label, rawPB.Contract[0].Type, wantType)
		}
		if rawPB.Contract[0].PermissionId != wantPerm {
			t.Fatalf("%s Contract[0].PermissionId = %d, want %d", label, rawPB.Contract[0].PermissionId, wantPerm)
		}
		return rawHex, txID
	}

	for _, ep := range []struct {
		path     string
		wantType corepb.Transaction_Contract_ContractType
		payload  func(permFragment string) string
		setup    func()
		txPath   func(resp map[string]any) map[string]any
		isConst  bool
	}{
		{
			path:     "/wallet/proposalcreate",
			wantType: corepb.Transaction_Contract_ProposalCreateContract,
			payload: func(p string) string {
				if p == "" {
					return fmt.Sprintf(`{"owner_address":"%s","parameters":[{"key":19,"value":100000}],"visible":true}`, ownerB58)
				}
				return fmt.Sprintf(`{"owner_address":"%s","parameters":[{"key":19,"value":100000}],%s,"visible":true}`, ownerB58, p)
			},
			setup:  func() { stub.txByBuilder = proto.Clone(fixedPropTx).(*corepb.Transaction) },
			txPath: func(r map[string]any) map[string]any { return r },
		},
		{
			path:     "/wallet/triggersmartcontract",
			wantType: corepb.Transaction_Contract_TriggerSmartContract,
			payload: func(p string) string {
				if p == "" {
					return fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58)
				}
				return fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000",%s,"visible":true}`, ownerB58, contractB58, p)
			},
			setup:  func() { stub.txByBuilder = proto.Clone(fixedTriggerTx).(*corepb.Transaction) },
			txPath: func(r map[string]any) map[string]any { return r["transaction"].(map[string]any) },
		},
		{
			path:     "/wallet/unfreezeasset",
			wantType: corepb.Transaction_Contract_UnfreezeAssetContract,
			payload: func(p string) string {
				if p == "" {
					return fmt.Sprintf(`{"owner_address":"%s","visible":true}`, ownerB58)
				}
				return fmt.Sprintf(`{"owner_address":"%s",%s,"visible":true}`, ownerB58, p)
			},
			setup:  func() { stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction) },
			txPath: func(r map[string]any) map[string]any { return r },
		},
		{
			path:     "/wallet/triggerconstantcontract",
			wantType: corepb.Transaction_Contract_TriggerSmartContract,
			payload: func(p string) string {
				if p == "" {
					return fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58)
				}
				return fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000",%s,"visible":true}`, ownerB58, contractB58, p)
			},
			setup: func() {
				stub.lastCallOpts = tronapi.ContractCallOptions{}
				stub.triggerErr = nil
				stub.triggerResult = &tronapi.TriggerResult{Result: []byte{0x01}, EnergyUsed: 50, Transaction: proto.Clone(fixedTriggerTx).(*corepb.Transaction)}
			},
			txPath:  func(r map[string]any) map[string]any { return r["transaction"].(map[string]any) },
			isConst: true,
		},
	} {
		// First-pass duplicate rejection: {"Permission_id":2.5,"Permission_id":2} MUST be rejected
		// (HTTP 200 OTHER_ERROR without default result:false on trigger servlets; HTTP 200 {"Error":"..."} on proposalcreate/unfreezeasset).
		ep.setup()
		recDupBad := httptest.NewRecorder()
		mux.ServeHTTP(recDupBad, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.payload(`"Permission_id":2.5,"Permission_id":2`))))
		var dupResp map[string]any
		if err := json.Unmarshal(recDupBad.Body.Bytes(), &dupResp); err != nil {
			t.Fatalf("%s duplicate invalid-first float invalid JSON: %v", ep.path, err)
		}
		if ep.path == "/wallet/triggersmartcontract" || ep.path == "/wallet/triggerconstantcontract" {
			ro, _ := dupResp["result"].(map[string]any)
			if _, hasRes := ro["result"]; recDupBad.Code != http.StatusOK || hasRes || ro["code"] != "OTHER_ERROR" {
				t.Fatalf("%s duplicate invalid-first float Permission_id = (%d, %+v), want HTTP 200 OTHER_ERROR without result:false", ep.path, recDupBad.Code, dupResp)
			}
		} else if errMsg, _ := dupResp["Error"].(string); recDupBad.Code != http.StatusOK || errMsg == "" {
			t.Fatalf("%s duplicate invalid-first float Permission_id = (%d, %+v), want HTTP 200 {Error} envelope", ep.path, recDupBad.Code, dupResp)
		}

		// Exact-key precedence: {"Permission_id":2,"permission_id":3} MUST apply 2 (never 3)!
		ep.setup()
		recExact := httptest.NewRecorder()
		mux.ServeHTTP(recExact, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.payload(`"Permission_id":2,"permission_id":3`))))
		if recExact.Code != http.StatusOK {
			t.Fatalf("%s exact-key status=%d body=%s", ep.path, recExact.Code, recExact.Body.String())
		}
		var rExact map[string]any
		_ = json.Unmarshal(recExact.Body.Bytes(), &rExact)
		decodeAndVerifyTxWire(t, ep.path+"/exact-key", ep.txPath(rExact), ep.wantType, 2)
		if ep.isConst && stub.lastCallOpts.PermissionID != 2 {
			t.Fatalf("%s exact-key PermissionID = %d, want 2 (must ignore lowercase permission_id)", ep.path, stub.lastCallOpts.PermissionID)
		}

		// Lowercase-only {"permission_id":3} MUST be ignored (Permission_id == 0)!
		ep.setup()
		recLower := httptest.NewRecorder()
		mux.ServeHTTP(recLower, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.payload(`"permission_id":3`))))
		if recLower.Code != http.StatusOK {
			t.Fatalf("%s lowercase-only status=%d body=%s", ep.path, recLower.Code, recLower.Body.String())
		}
		var rLower map[string]any
		_ = json.Unmarshal(recLower.Body.Bytes(), &rLower)
		decodeAndVerifyTxWire(t, ep.path+"/lowercase-only", ep.txPath(rLower), ep.wantType, 0)
		if ep.isConst && stub.lastCallOpts.PermissionID != 0 {
			t.Fatalf("%s lowercase-only PermissionID = %d, want 0", ep.path, stub.lastCallOpts.PermissionID)
		}

		// Numeric 2 vs string "2" vs omitted wire-equivalence & distinct identity!
		ep.setup()
		recNum := httptest.NewRecorder()
		mux.ServeHTTP(recNum, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.payload(`"Permission_id":2`))))
		if recNum.Code != http.StatusOK {
			t.Fatalf("%s numeric Permission_id status=%d body=%s", ep.path, recNum.Code, recNum.Body.String())
		}
		numPerm := stub.lastCallOpts.PermissionID
		ep.setup()
		recStr := httptest.NewRecorder()
		mux.ServeHTTP(recStr, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.payload(`"Permission_id":"2"`))))
		if recStr.Code != http.StatusOK {
			t.Fatalf("%s string Permission_id status=%d body=%s", ep.path, recStr.Code, recStr.Body.String())
		}
		strPerm := stub.lastCallOpts.PermissionID
		ep.setup()
		recOmit := httptest.NewRecorder()
		mux.ServeHTTP(recOmit, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.payload(""))))
		if recOmit.Code != http.StatusOK {
			t.Fatalf("%s omitted Permission_id status=%d body=%s", ep.path, recOmit.Code, recOmit.Body.String())
		}
		if ep.isConst && (numPerm != 2 || strPerm != 2) {
			t.Fatalf("%s numeric vs string PermissionID = (%d, %d), want (2, 2)", ep.path, numPerm, strPerm)
		}
		var rNum, rStr, rOmit map[string]any
		_ = json.Unmarshal(recNum.Body.Bytes(), &rNum)
		_ = json.Unmarshal(recStr.Body.Bytes(), &rStr)
		_ = json.Unmarshal(recOmit.Body.Bytes(), &rOmit)
		numRaw, numID := decodeAndVerifyTxWire(t, ep.path+"/num-2", ep.txPath(rNum), ep.wantType, 2)
		strRaw, strID := decodeAndVerifyTxWire(t, ep.path+"/str-2", ep.txPath(rStr), ep.wantType, 2)
		omitRaw, omitID := decodeAndVerifyTxWire(t, ep.path+"/omitted", ep.txPath(rOmit), ep.wantType, 0)
		if numRaw != strRaw || numID != strID {
			t.Fatalf("%s numeric 2 vs string \"2\" wire mismatch: num=(%s,%s) str=(%s,%s)", ep.path, numRaw, numID, strRaw, strID)
		}
		if omitRaw == numRaw || omitID == numID {
			t.Fatalf("%s omitted Permission_id produced identical raw_data_hex/txID to Permission_id=2 (%s)", ep.path, numID)
		}
	}

	// 1f. P3-R7-01 + P3-R8-01: /wallet/triggersmartcontract mirrors Java TriggerSmartContractServlet:
	//   - Bare JSON numbers pass through JsonFormat.handleMissingField -> consumeInt64(),
	//     rejecting bare 420.0 and 4.2e2.
	//   - Quoted strings pass through Util.getJsonLongValue -> TypeUtils.castToBigDecimal +
	//     BigDecimal.longValueExact() (64 UTF-16 code units, "", "null", commas, BMP digits,
	//     exact decimals/exponents, int32 exponent & scale validation even on zero mantissas).
	//   - Proto int64 fields (call_value, token_id, call_token_value) REJECT quoted strings.
	fullWidth64Zeros := `"` + strings.Repeat("０", 64) + `"`
	assertHTTPTriggerOtherError := func(t *testing.T, label string, rec *httptest.ResponseRecorder, wantVisible bool, wantExactMsg string) map[string]any {
		t.Helper()
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d, want HTTP 200 Java OTHER_ERROR envelope (body=%s)", label, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s invalid JSON body=%q: %v", label, rec.Body.String(), err)
		}
		ro, _ := out["result"].(map[string]any)
		if _, hasRes := ro["result"]; hasRes || ro["code"] != "OTHER_ERROR" || out["transaction"] != nil {
			t.Fatalf("%s = %+v, want {code:OTHER_ERROR} (omitted result:false) without transaction", label, out)
		}
		rawMsg, _ := ro["message"].(string)
		if rawMsg == "" {
			t.Fatalf("%s missing error message: %+v", label, out)
		}
		decodedMsg := rawMsg
		if !wantVisible {
			b, err := hex.DecodeString(rawMsg)
			if err != nil {
				t.Fatalf("%s visible=false message %q is not valid hex: %v", label, rawMsg, err)
			}
			decodedMsg = string(b)
		}
		if decodedMsg != wantExactMsg {
			t.Fatalf("%s message = %q (raw=%q), want exact %q", label, decodedMsg, rawMsg, wantExactMsg)
		}
		return out
	}
	for _, tc := range []struct {
		rawFee  string
		wantFee int64
	}{
		{`"420"`, 420},
		{`"420.0"`, 420},
		{`"4.2e2"`, 420},
		{`""`, 0},
		{`"null"`, 0},
		{`"NULL"`, 0},
		{`"Null"`, 0},
		{`"4,200"`, 4200},
		{`"４２０"`, 420},
		{fullWidth64Zeros, 0},
		{`"0e2147483647"`, 0},
		{`"0e-2147483647"`, 0},
		{`420`, 420},
		{`null`, 0},
	} {
		stub.lastCallOpts = tronapi.ContractCallOptions{}
		stub.txByBuilder = proto.Clone(fixedTriggerTx).(*corepb.Transaction)
		recFee := httptest.NewRecorder()
		reqFee := httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000","fee_limit":%s,"call_value":100,"token_id":1000001,"call_token_value":50,"visible":true}`,
			ownerB58, contractB58, tc.rawFee,
		)))
		reqFee.Header.Set("Content-Type", "application/json; charset=UTF-8")
		mux.ServeHTTP(recFee, reqFee)
		if recFee.Code != http.StatusOK {
			t.Fatalf("triggersmartcontract fee_limit=%s status=%d body=%s", tc.rawFee, recFee.Code, recFee.Body.String())
		}
		var feeResp map[string]any
		_ = json.Unmarshal(recFee.Body.Bytes(), &feeResp)
		if ro, _ := feeResp["result"].(map[string]any); ro["result"] != true {
			t.Fatalf("triggersmartcontract fee_limit=%s result=%+v, want true", tc.rawFee, feeResp)
		}
		if stub.lastCallOpts.FeeLimit != tc.wantFee || stub.lastCallOpts.CallValue != 100 || stub.lastCallOpts.TokenID != 1000001 || stub.lastCallOpts.CallTokenValue != 50 {
			t.Fatalf("triggersmartcontract fee_limit=%s opts = %+v, want fee_limit=%d", tc.rawFee, stub.lastCallOpts, tc.wantFee)
		}
	}
	// P3-R9-01: Duplicate {"fee_limit":"bad","fee_limit":420} passes pass-1 and uses final 420,
	// whereas {"fee_limit":420.0,"fee_limit":420} fails pass-1!
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	stub.txByBuilder = proto.Clone(fixedTriggerTx).(*corepb.Transaction)
	recDupFeeOK := httptest.NewRecorder()
	mux.ServeHTTP(recDupFeeOK, httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","fee_limit":"bad","fee_limit":420,"visible":true}`,
		ownerB58, contractB58,
	))))
	if recDupFeeOK.Code != http.StatusOK || stub.lastCallOpts.FeeLimit != 420 {
		t.Fatalf("duplicate quoted-then-int fee_limit = (%d, opts=%+v), want 200 fee_limit=420", recDupFeeOK.Code, stub.lastCallOpts)
	}
	dupFeeBadBody := fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","fee_limit":420.0,"fee_limit":420,"visible":true}`,
		ownerB58, contractB58,
	)
	recDupFeeBad := httptest.NewRecorder()
	mux.ServeHTTP(recDupFeeBad, httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(dupFeeBadBody)))
	assertHTTPTriggerOtherError(t, "duplicate bare-float-then-int fee_limit", recDupFeeBad, true,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '420.0'", strings.Index(dupFeeBadBody, "420.0")+1))

	tooLongFee := `"` + strings.Repeat("0", 65) + `"`
	tooLongFullWidthFee := `"` + strings.Repeat("０", 65) + `"`
	for _, tc := range []struct {
		rawFee       string
		wantExactMsg string
	}{
		{`420.0`, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '420.0'"},
		{`4.2e2`, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '4.2e2'"},
		{`420.5`, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '420.5'"},
		{`"420.5"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`" 420 "`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"1/1"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"0x10"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"9223372036854775808"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"0e2147483648"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"0e-2147483648"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"0.0e-2147483647"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"NaN"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"Infinity"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`","`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{tooLongFee, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{tooLongFullWidthFee, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`"abc"`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
		{`true`, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer"},
	} {
		badFeeBody := fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000","fee_limit":%s,"visible":true}`,
			ownerB58, contractB58, tc.rawFee,
		)
		wantMsg := tc.wantExactMsg
		if strings.Contains(wantMsg, "%d") {
			wantMsg = fmt.Sprintf(wantMsg, strings.Index(badFeeBody, tc.rawFee)+1)
		}
		recBadFee := httptest.NewRecorder()
		reqBadFee := httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(badFeeBody))
		reqBadFee.Header.Set("Content-Type", "application/json; charset=UTF-8")
		mux.ServeHTTP(recBadFee, reqBadFee)
		assertHTTPTriggerOtherError(t, "triggersmartcontract bad fee_limit="+tc.rawFee, recBadFee, true, wantMsg)
	}
	for _, tc := range []struct {
		field string
		val   string
	}{
		{`"call_value":"100"`, "100"},
		{`"token_id":"1000001"`, "1000001"},
		{`"call_token_value":"50"`, "50"},
	} {
		badProtoBody := fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000",%s,"visible":true}`,
			ownerB58, contractB58, tc.field,
		)
		quotedVal := `"` + tc.val + `"`
		recBadProto := httptest.NewRecorder()
		mux.ServeHTTP(recBadProto, httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(badProtoBody)))
		assertHTTPTriggerOtherError(t, "triggersmartcontract quoted proto field "+tc.field, recBadProto, true,
			fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: ''%s''",
				strings.Index(badProtoBody, quotedVal)+1, tc.val))
	}

	// 1g. P2-R8-08 + P2-R9-07 + P2-R10-07: Java Jackson + JsonFormat parser enforces
	// maxNestingDepth(20) where root `{` counts as depth 1 (so 19 nested objects inside root =
	// total depth 20 succeeds; 20 nested objects inside root = total depth 21 fails in Pass-1
	// BEFORE Util.getVisiblePost assigns visible, keeping visible=false!).
	buildNestedObj := func(depth int) string {
		var b strings.Builder
		for i := 0; i < depth; i++ {
			b.WriteString(`{"a":`)
		}
		b.WriteString("1")
		for i := 0; i < depth; i++ {
			b.WriteByte('}')
		}
		return b.String()
	}
	stub.triggerResult = &tronapi.TriggerResult{Result: []byte{0x01}, EnergyUsed: 50, Transaction: proto.Clone(fixedTriggerTx).(*corepb.Transaction)}
	stub.triggerErr = nil
	stub.estimateErr = nil
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	recDepth20 := httptest.NewRecorder()
	mux.ServeHTTP(recDepth20, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","meta":%s,"CALL_VALUE":7,"EXTRA_DATA":"abc","visible":true}`,
		ownerB58, contractB58, buildNestedObj(19),
	))))
	var d20Resp map[string]any
	if err := json.Unmarshal(recDepth20.Body.Bytes(), &d20Resp); err != nil {
		t.Fatalf("depth=20 invalid JSON: %v", err)
	}
	if ro, _ := d20Resp["result"].(map[string]any); recDepth20.Code != http.StatusOK || ro["result"] != true {
		t.Fatalf("depth=20 (19 nested inside root) + wrong-case keys = (%d, %+v), want success", recDepth20.Code, d20Resp)
	}
	if stub.lastCallOpts.CallValue != 0 {
		t.Fatalf("wrong-case CALL_VALUE was case-folded into CallValue=%d, want 0", stub.lastCallOpts.CallValue)
	}
	d20RawHex, ok := d20Resp["transaction"].(map[string]any)["raw_data_hex"].(string)
	if !ok || d20RawHex == "" {
		t.Fatalf("depth=20 missing raw_data_hex: %+v", d20Resp)
	}
	d20RawBytes, err := hex.DecodeString(d20RawHex)
	if err != nil {
		t.Fatalf("depth=20 decode raw_data_hex: %v", err)
	}
	var d20Raw corepb.TransactionRaw
	if err := proto.Unmarshal(d20RawBytes, &d20Raw); err != nil {
		t.Fatalf("depth=20 unmarshal TransactionRaw: %v", err)
	}
	if len(d20Raw.GetData()) != 0 {
		t.Fatalf("wrong-case EXTRA_DATA was applied to RawData.Data=%q, want empty", d20Raw.GetData())
	}

	for _, badJSON := range []struct {
		name         string
		body         string
		needle       string
		wantVisible  bool
		wantExactMsg string
	}{
		{"escaped_key", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","Permiss\u0069on_id":2,"visible":true}`, ownerB58, contractB58), `"Permiss\u0069on_id"`, true, `class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected identifier. -\`},
		{"non_identifier_key", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","meta-data":1,"visible":true}`, ownerB58, contractB58), `"meta-data"`, true, `class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected identifier. --`},
		{"empty_unknown_object", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","meta":{},"visible":true}`, ownerB58, contractB58), `},`, true, `class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected identifier. -}`},
		{"empty_unknown_array", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","meta":[],"visible":true}`, ownerB58, contractB58), `],`, true, `class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected string.`},
		// 20 nested objects inside root = total depth 21 -> fails Jackson Pass-1 BEFORE visible=true is assigned!
		{"depth_21_rejected", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","meta":%s,"visible":true}`, ownerB58, contractB58, buildNestedObj(20)), "", false, "class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body"},
		{"bare_float_fee_limit", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","fee_limit":420.0,"visible":true}`, ownerB58, contractB58), `420.0`, true, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '420.0'"},
		{"bare_exponent_perm", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","Permission_id":2e0,"visible":true}`, ownerB58, contractB58), `2e0`, true, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '2e0'"},
		{"unknown_bare_float", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","permission_id":2.5,"visible":true}`, ownerB58, contractB58), `2.5`, true, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '2.5'"},
		{"nested_bare_float", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","meta":{"Permission_id":2.5},"visible":true}`, ownerB58, contractB58), `2.5`, true, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: '2.5'"},
		// Trailing tokens fail Jackson Pass-1 BEFORE visible=true is assigned!
		{"trailing_tokens", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","Permission_id":2,"visible":true} {}`, ownerB58, contractB58), "", false, "class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body"},
	} {
		wantMsg := badJSON.wantExactMsg
		if badJSON.needle != "" {
			wantMsg = fmt.Sprintf(wantMsg, strings.Index(badJSON.body, badJSON.needle)+1)
		}
		for _, path := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
			recBad := httptest.NewRecorder()
			mux.ServeHTTP(recBad, httptest.NewRequest(http.MethodPost, path, strings.NewReader(badJSON.body)))
			assertHTTPTriggerOtherError(t, path+"/"+badJSON.name, recBad, badJSON.wantVisible, wantMsg)
		}
	}

	// 1h. P2-R8-09 + P2-R9-08 + P3-R9-03: /wallet/triggerconstantcontract applies extra_data
	// AFTER simulation, always emits transaction.visible (both true and false), preserves
	// missing-contract precedence over invalid extra_data/Permission_id, and emits HTTP 200
	// OTHER_ERROR on post-simulation invalid extra_data!
	baseConstTx := proto.Clone(fixedTriggerTx).(*corepb.Transaction)
	stub.triggerResult = &tronapi.TriggerResult{Result: []byte{0x01}, EnergyUsed: 50, Transaction: baseConstTx}
	postConstTx := func(payload string) (map[string]any, *httptest.ResponseRecorder) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(payload)))
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out, rec
	}
	baseResp, recBase := postConstTx(fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58))
	visResp, recVis := postConstTx(fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"abc","visible":true}`, ownerB58, contractB58))
	hexResp, recHex := postConstTx(fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"616263","visible":false}`, owner.Hex(), contract.Hex()))
	if recBase.Code != http.StatusOK || recVis.Code != http.StatusOK || recHex.Code != http.StatusOK {
		t.Fatalf("extra_data status codes = (%d,%d,%d), want all 200", recBase.Code, recVis.Code, recHex.Code)
	}
	if len(baseConstTx.GetRawData().GetData()) != 0 {
		t.Fatalf("extra_data mutated shared stub transaction in place: %x", baseConstTx.GetRawData().GetData())
	}
	// P3-R9-03: transaction.visible MUST be present for BOTH visible:true AND visible:false!
	if v, ok := visResp["transaction"].(map[string]any)["visible"]; !ok || v != true {
		t.Fatalf("visible:true transaction.visible = (%v, %v), want (true, true)", v, ok)
	}
	if v, ok := hexResp["transaction"].(map[string]any)["visible"]; !ok || v != false {
		t.Fatalf("visible:false transaction.visible = (%v, %v), want (false, true)", v, ok)
	}
	stub.txByBuilder = proto.Clone(fixedTriggerTx).(*corepb.Transaction)
	recSmartVisFalse := httptest.NewRecorder()
	mux.ServeHTTP(recSmartVisFalse, httptest.NewRequest(http.MethodPost, "/wallet/triggersmartcontract", strings.NewReader(fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":false}`, owner.Hex(), contract.Hex(),
	))))
	var smartVisFalseResp map[string]any
	_ = json.Unmarshal(recSmartVisFalse.Body.Bytes(), &smartVisFalseResp)
	if v, ok := smartVisFalseResp["transaction"].(map[string]any)["visible"]; !ok || v != false {
		t.Fatalf("triggersmartcontract visible:false transaction.visible = (%v, %v), want (false, true)", v, ok)
	}

	extractTxRawAndID := func(label string, resp map[string]any) (*corepb.TransactionRaw, string) {
		t.Helper()
		txMap, ok := resp["transaction"].(map[string]any)
		if !ok {
			t.Fatalf("%s missing transaction: %+v", label, resp)
		}
		rawHex, _ := txMap["raw_data_hex"].(string)
		txID, _ := txMap["txID"].(string)
		rawBytes, err := hex.DecodeString(rawHex)
		if err != nil || len(rawBytes) == 0 {
			t.Fatalf("%s invalid raw_data_hex %q: %v", label, rawHex, err)
		}
		sum := sha256.Sum256(rawBytes)
		if hex.EncodeToString(sum[:]) != txID {
			t.Fatalf("%s txID=%s != sha256(raw_data_hex)=%x", label, txID, sum)
		}
		var raw corepb.TransactionRaw
		if err := proto.Unmarshal(rawBytes, &raw); err != nil {
			t.Fatalf("%s unmarshal raw_data: %v", label, err)
		}
		return &raw, txID
	}
	baseRaw, baseID := extractTxRawAndID("base", baseResp)
	visRaw, visID := extractTxRawAndID("extra_visible", visResp)
	hexRaw, hexID := extractTxRawAndID("extra_hex", hexResp)
	if string(baseRaw.GetData()) != "" || string(visRaw.GetData()) != "abc" || string(hexRaw.GetData()) != "abc" {
		t.Fatalf("extra_data decoded data = (%q, %q, %q), want (\"\", \"abc\", \"abc\")", baseRaw.GetData(), visRaw.GetData(), hexRaw.GetData())
	}
	if visID != hexID || visID == baseID {
		t.Fatalf("extra_data txIDs = (base=%s, vis=%s, hex=%s), want vis==hex && vis!=base", baseID, visID, hexID)
	}
	_, recBadExtra := postConstTx(fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"zzzz","visible":false}`, owner.Hex(), contract.Hex()))
	badExtraOut := assertHTTPTriggerOtherError(t, "invalid hex extra_data after simulation", recBadExtra, false,
		"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string")
	// P2-R10-11: Post-simulation conversion error MUST preserve already-populated simulation output
	// (energy_used, constant_result, execution_time_us) while omitting transaction!
	if gotEU, ok := badExtraOut["energy_used"].(float64); !ok || gotEU != 50 {
		t.Fatalf("post-sim invalid extra_data dropped energy_used: %+v", badExtraOut)
	}
	if cr, ok := badExtraOut["constant_result"].([]any); !ok || len(cr) != 1 || cr[0] != "01" {
		t.Fatalf("post-sim invalid extra_data dropped constant_result: %+v", badExtraOut)
	}

	// P2-R9-08: Simulation/validation failure (e.g. missing contract) MUST take precedence
	// over post-simulation invalid hex extra_data or invalid quoted Permission_id!
	stub.triggerErr = &tronapi.ContractValidateError{Err: errors.New("Smart contract is not exist.")}
	for _, precCase := range []struct {
		name    string
		payload string
	}{
		{"invalid_extra_data", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"zzzz","visible":false}`, owner.Hex(), contract.Hex())},
		{"invalid_perm_id", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","Permission_id":"bad","visible":true}`, ownerB58, contractB58)},
	} {
		outP, recP := postConstTx(precCase.payload)
		ro, _ := outP["result"].(map[string]any)
		if _, hasRes := ro["result"]; recP.Code != http.StatusOK || hasRes || ro["code"] != "CONTRACT_VALIDATE_ERROR" {
			t.Fatalf("precedence %s = (%d, %+v), want CONTRACT_VALIDATE_ERROR (omitted result:false) ahead of post-sim error", precCase.name, recP.Code, outP)
		}
	}
	stub.triggerErr = nil

	// P2-R9-05(b): HTTP visible=false preserves non-empty "contract_address":"00" (never creation)
	// and oversized 22-byte hex owner_address (HasRawOwnerAddress + RawOwnerAddress + InvalidOwnerAddress=true).
	raw22Owner := append([]byte{0x99}, owner[:]...)
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	_, _ = postConstTx(fmt.Sprintf(`{"owner_address":"%x","contract_address":"00","data":"6000","visible":false}`, raw22Owner))
	if !stub.lastCallOpts.NonEmptyContractAddress || !stub.lastCallOpts.InvalidOwnerAddress || !stub.lastCallOpts.HasRawOwnerAddress || !bytes.Equal(stub.lastCallOpts.RawOwnerAddress, raw22Owner) {
		t.Fatalf("HTTP visible=false raw addresses opts = %+v, want NonEmptyContractAddress=true InvalidOwnerAddress=true HasRawOwnerAddress=true RawOwnerAddress=%x", stub.lastCallOpts, raw22Owner)
	}

	// 2. P2-R5-02 + P2-R6-02 + P2-R6-05 + P3-R7-02: Corrupt DP/metadata, typed provenance isolation
	// (synthetic infra error with validation-like wording & no infra substring, and infra wrapping revert),
	// and Java class-prefixed trigger messages vs bare EstimateEnergy messages!
	corruptDPErr := errors.New(`load constant-call dynamic properties: dynamic property "max_fee_limit" has length 7, want 8`)
	corruptMetaErr := &tronapi.ContractInfraError{Err: errors.New("decode contract metadata 4100: statecodec: field count: invalid uvarint")}
	syntheticInfraNoSubstr := &tronapi.ContractInfraError{Err: errors.New("invalid custom")}
	syntheticInfraWrapRevert := &tronapi.ContractInfraError{Err: fmt.Errorf("storage: %w", vm.ErrExecutionReverted)}
	for _, tc := range []struct {
		name             string
		err              error
		wantTriggerCode  string
		wantTriggerMsg   string
		wantEstimateCode string
		wantEstimateMsg  string
	}{
		{"corrupt_max_fee_limit_dp", corruptDPErr, "OTHER_ERROR", "", "OTHER_ERROR", ""},
		{"typed_corrupt_metadata_infra", corruptMetaErr, "OTHER_ERROR", "", "OTHER_ERROR", ""},
		{"synthetic_infra_no_substring", syntheticInfraNoSubstr, "OTHER_ERROR", "invalid custom", "OTHER_ERROR", "invalid custom"},
		{"synthetic_infra_wrap_revert", syntheticInfraWrapRevert, "OTHER_ERROR", "", "OTHER_ERROR", ""},
		{"typed_validate", &tronapi.ContractValidateError{Err: errors.New("custom validate fail")}, "CONTRACT_VALIDATE_ERROR", "custom validate fail", "CONTRACT_VALIDATE_ERROR", "custom validate fail"},
		{"typed_unexported_vm_exe", &tronapi.ContractExeError{Err: errors.New("Unknown Exception"), Msg: "Unknown Exception"}, "OTHER_ERROR", "class java.lang.RuntimeException : Unknown Exception", "CONTRACT_EXE_ERROR", "Unknown Exception"},
		{"vm_invalid_op_class_prefix", &tronapi.ContractExeError{Err: vm.ErrInvalidOpCode, Msg: "Invalid operation code: opCode[fe];"}, "OTHER_ERROR", "class org.tron.core.vm.program.Program$IllegalOperationException : Invalid operation code: opCode[fe];", "CONTRACT_EXE_ERROR", "Invalid operation code: opCode[fe];"},
		{"vm_invalid_token_id_transfer", &tronapi.ContractExeError{Err: vm.ErrInvalidTokenIDTransfer, Msg: "validateForSmartContract failure:not valid token id"}, "OTHER_ERROR", "class org.tron.core.vm.program.Program$TransferException : validateForSmartContract failure:not valid token id", "CONTRACT_EXE_ERROR", "validateForSmartContract failure:not valid token id"},
		{"vm_invalid_token_id_transfer_bare", vm.ErrInvalidTokenIDTransfer, "OTHER_ERROR", "class org.tron.core.vm.program.Program$TransferException : validateForSmartContract failure:not valid token id", "CONTRACT_EXE_ERROR", "validateForSmartContract failure:not valid token id"},
		{"typed_timeout_exe", &tronapi.ContractExeError{Err: vm.ErrAlreadyTimeOut, Msg: vm.ErrAlreadyTimeOut.Error()}, "OTHER_ERROR", "class org.tron.core.vm.program.Program$OutOfTimeException : Already Time Out", "OTHER_ERROR", "class org.tron.core.vm.program.Program$OutOfTimeException : Already Time Out"},
		{"typed_revert_estimate", &tronapi.ContractExeError{Err: vm.ErrExecutionReverted, Msg: "REVERT opcode executed"}, "OTHER_ERROR", "", "CONTRACT_EXE_ERROR", "REVERT opcode executed"},
		{"replay_diverged_infra", errors.New("revert replay diverged: primary reverted but replay succeeded"), "OTHER_ERROR", "", "OTHER_ERROR", ""},
	} {
		if tc.name != "typed_revert_estimate" {
			stub.triggerErr = tc.err
			recT := httptest.NewRecorder()
			mux.ServeHTTP(recT, httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(fmt.Sprintf(
				`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58,
			))))
			var respT map[string]any
			_ = json.Unmarshal(recT.Body.Bytes(), &respT)
			resT := respT["result"].(map[string]any)
			if _, hasRes := resT["result"]; hasRes || resT["code"] != tc.wantTriggerCode {
				t.Fatalf("triggerconstantcontract/%s = %+v, want omitted result + code=%s", tc.name, resT, tc.wantTriggerCode)
			}
			if tc.wantTriggerMsg != "" && resT["message"] != tc.wantTriggerMsg {
				t.Fatalf("triggerconstantcontract/%s message = %v, want %q", tc.name, resT["message"], tc.wantTriggerMsg)
			}
		}
		stub.estimateErr = tc.err
		recE := httptest.NewRecorder()
		mux.ServeHTTP(recE, httptest.NewRequest(http.MethodPost, "/wallet/estimateenergy", strings.NewReader(fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58,
		))))
		var respE map[string]any
		_ = json.Unmarshal(recE.Body.Bytes(), &respE)
		resE := respE["result"].(map[string]any)
		if _, hasRes := resE["result"]; hasRes || resE["code"] != tc.wantEstimateCode {
			t.Fatalf("estimateenergy/%s = %+v, want omitted result + code=%s", tc.name, resE, tc.wantEstimateCode)
		}
		if tc.wantEstimateMsg != "" && resE["message"] != tc.wantEstimateMsg {
			t.Fatalf("estimateenergy/%s message = %v, want %q", tc.name, resE["message"], tc.wantEstimateMsg)
		}
	}
	stub.triggerErr = nil
	stub.estimateErr = nil

	// 3. P2-R4-08: Non-canonical protobuf field order in raw_data_hex on /wallet/getsignweight & /wallet/getapprovedlist.
	createContract := &contractpb.CreateSmartContract{
		OwnerAddress: owner[:],
		NewContract:  &contractpb.SmartContract{OriginAddress: owner[:], Bytecode: []byte{0x60, 0x00, 0x60, 0x00, 0xf3}},
	}
	paramAny, err := anypb.New(createContract)
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	tcContractBytes, err := proto.Marshal(&corepb.Transaction_Contract{
		Type:      corepb.Transaction_Contract_CreateSmartContract,
		Parameter: paramAny,
	})
	if err != nil {
		t.Fatalf("marshal Transaction_Contract: %v", err)
	}
	// Deliberately encode field 11 (contract) BEFORE field 14 (timestamp), field 8 (expiration), field 1 (ref_block_bytes).
	var nonCanonicalRaw []byte
	nonCanonicalRaw = protowire.AppendTag(nonCanonicalRaw, 11, protowire.BytesType)
	nonCanonicalRaw = protowire.AppendBytes(nonCanonicalRaw, tcContractBytes)
	nonCanonicalRaw = protowire.AppendTag(nonCanonicalRaw, 14, protowire.VarintType)
	nonCanonicalRaw = protowire.AppendVarint(nonCanonicalRaw, 1700000000000)
	nonCanonicalRaw = protowire.AppendTag(nonCanonicalRaw, 8, protowire.VarintType)
	nonCanonicalRaw = protowire.AppendVarint(nonCanonicalRaw, 1700000060000)
	nonCanonicalRaw = protowire.AppendTag(nonCanonicalRaw, 1, protowire.BytesType)
	nonCanonicalRaw = protowire.AppendBytes(nonCanonicalRaw, []byte{0x00, 0x2a})

	var decodedRaw corepb.TransactionRaw
	if err := proto.Unmarshal(nonCanonicalRaw, &decodedRaw); err != nil {
		t.Fatalf("unmarshal nonCanonicalRaw: %v", err)
	}
	if decodedRaw.GetTimestamp() != 1700000000000 || decodedRaw.GetExpiration() != 1700000060000 {
		t.Fatalf("decoded nonCanonicalRaw timestamp/expiration = (%d, %d), want (1700000000000, 1700000060000)",
			decodedRaw.GetTimestamp(), decodedRaw.GetExpiration())
	}
	canonicalRaw, _ := proto.Marshal(&decodedRaw)
	nonCanonHash := sha256.Sum256(nonCanonicalRaw)
	canonHash := sha256.Sum256(canonicalRaw)
	if bytes.Equal(nonCanonHash[:], canonHash[:]) {
		t.Fatalf("test setup error: non-canonical and canonical raw_data hashes unexpectedly matched")
	}
	wantAddrHash := common.Keccak256(append(nonCanonHash[:], owner[:]...))
	wantContractAddr := hex.EncodeToString(append([]byte{0x41}, wantAddrHash[12:32]...))
	wantTxID := hex.EncodeToString(nonCanonHash[:])
	nonCanonHex := hex.EncodeToString(nonCanonicalRaw)

	// EvaluateTransactionSignWeightWithRawBytes & EvaluateTransactionApprovedListWithRawBytes
	// preserve exact non-canonical rawBytes hash when invoked with explicit wire bytes.
	nonCanonTx := &corepb.Transaction{RawData: &decodedRaw}
	swReply := tronapi.EvaluateTransactionSignWeightWithRawBytes(stub, nonCanonTx, nonCanonicalRaw)
	if !bytes.Equal(swReply.GetTransaction().GetTxid(), nonCanonHash[:]) {
		t.Fatalf("EvaluateTransactionSignWeightWithRawBytes txid = %x, want %x", swReply.GetTransaction().GetTxid(), nonCanonHash[:])
	}
	alReply := tronapi.EvaluateTransactionApprovedListWithRawBytes(stub, nonCanonTx, nonCanonicalRaw)
	if !bytes.Equal(alReply.GetTransaction().GetTxid(), nonCanonHash[:]) {
		t.Fatalf("EvaluateTransactionApprovedListWithRawBytes txid = %x, want %x", alReply.GetTransaction().GetTxid(), nonCanonHash[:])
	}
	// And HTTP /wallet/getsignweight & /wallet/getapprovedlist reject raw_data_hex without raw_data (P2-R17-05).
	for _, ep := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, ep, strings.NewReader(fmt.Sprintf(
			`{"raw_data_hex":"%s"}`, nonCanonHex,
		))))
		if rec.Code != http.StatusOK || rec.Body.String() != "{\"Error\":\"Field 'raw_data' is missing\"}\n" {
			t.Fatalf("%s raw_data_hex-only = (%d, %q), want 200 Field 'raw_data' is missing", ep, rec.Code, rec.Body.String())
		}
	}
	_ = wantContractAddr
	_ = wantTxID
}

type strictSolidHTTPStub struct {
	*auditHTTPStub
	strictSolidErr error
	txBlockNumErr  error
}

func (s *strictSolidHTTPStub) SolidifiedBlockNumStrict() (uint64, error) {
	if s.strictSolidErr != nil {
		return 0, s.strictSolidErr
	}
	return s.auditHTTPStub.SolidifiedBlockNum(), nil
}

func (s *strictSolidHTTPStub) GetTransactionBlockNumByID(hash common.Hash) (uint64, bool, error) {
	if s.txBlockNumErr != nil {
		return 0, false, s.txBlockNumErr
	}
	return s.auditHTTPStub.GetTransactionBlockNumByID(hash)
}

// P2-R8-03: HTTP /walletsolidity/* and /walletpbft/* fail closed when
// SolidifiedBlockNumStrict reports a sticky commit error.
func TestHTTP_Round9SolidityAndPBFTFailClosedOnStrictSolidErr(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x11}, 20)...))
	ownerB58 := crypto.AddressToBase58(owner)
	contract := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x22}, 20)...))
	contractB58 := crypto.AddressToBase58(contract)

	stub := &strictSolidHTTPStub{
		auditHTTPStub:  &auditHTTPStub{},
		strictSolidErr: errors.New("settle head state snapshot: injected sticky commit failure"),
	}
	stub.pbftNum = 100
	stub.solidNum = 50
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	absentTxHex := hex.EncodeToString(bytes.Repeat([]byte{0xab}, 32))
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/walletsolidity/getnowblock", `{}`},
		{http.MethodPost, "/walletsolidity/getaccount", fmt.Sprintf(`{"address":"%s","visible":true}`, ownerB58)},
		{http.MethodPost, "/walletsolidity/triggerconstantcontract", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58)},
		{http.MethodPost, "/walletsolidity/gettransactionbyid", fmt.Sprintf(`{"value":"%s"}`, absentTxHex)},
		{http.MethodPost, "/walletsolidity/gettransactioninfobyid", fmt.Sprintf(`{"value":"%s"}`, absentTxHex)},
		{http.MethodPost, "/walletpbft/getnowblock", `{}`},
		{http.MethodPost, "/walletpbft/gettransactionbyid", fmt.Sprintf(`{"value":"%s"}`, absentTxHex)},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "injected sticky commit failure") {
			t.Fatalf("%s %s = (%d, %q), want 500 with strict solid error", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// P2-R9-03(b): With healthy bound, GetTransactionBlockNumByID error MUST return HTTP 500 (not silent HTTP 200 "{}").
	stub.strictSolidErr = nil
	stub.txBlockNumErr = errors.New("injected tx index io error")
	for _, ep := range []string{"/walletsolidity/gettransactionbyid", "/walletsolidity/gettransactioninfobyid", "/walletpbft/gettransactionbyid"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, ep, strings.NewReader(fmt.Sprintf(`{"value":"%s"}`, absentTxHex))))
		if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "injected tx index io error") {
			t.Fatalf("%s tx-index err = (%d, %q), want 500", ep, rec.Code, rec.Body.String())
		}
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

// TestHTTP_Round11JavaParserMergeAndEnvelopeParity covers P2-R10-03 (HTTP), P2-R10-07,
// P2-R10-08, P2-R10-09, P2-R10-10, P2-R10-11, and P2-R10-12 end-to-end.
func TestHTTP_Round11JavaParserMergeAndEnvelopeParity(t *testing.T) {
	owner := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x31}, 20)...))
	contract := common.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x32}, 20)...))
	ownerB58 := crypto.AddressToBase58(owner)
	contractB58 := crypto.AddressToBase58(contract)

	fixedTriggerTx, _ := tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
		corepb.Transaction_Contract_TriggerSmartContract,
		&contractpb.TriggerSmartContract{OwnerAddress: owner[:], ContractAddress: contract[:], Data: []byte{0x60, 0x00}}, 0)
	fixedTriggerTx.RawData.Timestamp = 1700000001000
	fixedPropTx, _ := tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
		corepb.Transaction_Contract_ProposalCreateContract,
		&contractpb.ProposalCreateContract{OwnerAddress: owner[:]}, 0)
	fixedPropTx.RawData.Timestamp = 1700000001000
	fixedUnfreezeTx, _ := tronapi.BuildTransaction(10, bytes.Repeat([]byte{0x55}, 32), 1700000000000,
		corepb.Transaction_Contract_UnfreezeAssetContract,
		&contractpb.UnfreezeAssetContract{OwnerAddress: owner[:]}, 0)
	fixedUnfreezeTx.RawData.Timestamp = 1700000001000

	stub := &auditHTTPStub{
		triggerResult: &tronapi.TriggerResult{
			Result:        []byte{0x42},
			EnergyUsed:    1234,
			EnergyPenalty: 56,
			Transaction:   proto.Clone(fixedTriggerTx).(*corepb.Transaction),
			Logs: []*corepb.TransactionInfo_Log{{
				Address: contract[1:],
				Topics:  [][]byte{bytes.Repeat([]byte{0xaa}, 32)},
				Data:    []byte{0xde, 0xad},
			}},
			InternalTransactions: []*corepb.InternalTransaction{{
				Hash:              bytes.Repeat([]byte{0xbb}, 32),
				CallerAddress:     owner[:],
				TransferToAddress: contract[:],
				Note:              []byte("call"),
			}},
		},
		txByBuilder: proto.Clone(fixedTriggerTx).(*corepb.Transaction),
	}
	mux := http.NewServeMux()
	tronapi.NewAPI(stub).RegisterRoutes(mux)

	post := func(path, body string) (*httptest.ResponseRecorder, map[string]any) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("POST %s invalid JSON %q: %v", path, rec.Body.String(), err)
		}
		return rec, out
	}

	assertOtherErrExact := func(label string, rec *httptest.ResponseRecorder, out map[string]any, visible bool, wantExact string) {
		t.Helper()
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d, want 200 (body=%s)", label, rec.Code, rec.Body.String())
		}
		ro, _ := out["result"].(map[string]any)
		_, hasRes := ro["result"]
		_, hasTx := out["transaction"]
		if hasRes || ro["code"] != "OTHER_ERROR" || hasTx {
			t.Fatalf("%s = %+v, want omitted result + code=OTHER_ERROR and absent transaction key", label, out)
		}
		rawMsg, _ := ro["message"].(string)
		msg := rawMsg
		if !visible {
			dec, err := hex.DecodeString(rawMsg)
			if err != nil {
				t.Fatalf("%s visible=false message %q not hex: %v", label, rawMsg, err)
			}
			msg = string(dec)
		}
		if msg != wantExact {
			t.Fatalf("%s message = %q, want exact %q", label, msg, wantExact)
		}
	}

	// 1. P2-R10-07: Token budget excludes ',' and ':' — 50,000 zeros (50,011 tokens) and exact 100,000 tokens
	//    MUST succeed, while 100,001 tokens MUST fail with visible=false INVALID JSON body!
	buildZeroArrayPayload := func(n int) string {
		var sb strings.Builder
		sb.Grow(160 + n*2)
		fmt.Fprintf(&sb, `{"owner_address":"%s","contract_address":"%s","data":"6000","meta":[`, owner.Hex(), contract.Hex())
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('0')
		}
		sb.WriteString(`]}`)
		return sb.String()
	}
	// Exact count: { (1) + 4 keys (4) + 3 string vals (3) + [ (1) + N zeros + ] (1) + } (1) = 11 + N.
	// N=50000 => 50,011 tokens (OK); N=99989 => 100,000 tokens (OK); N=99990 => 100,001 tokens (FAIL).
	for _, n := range []int{50_000, 99_989} {
		rec, out := post("/wallet/triggerconstantcontract", buildZeroArrayPayload(n))
		if ro, _ := out["result"].(map[string]any); rec.Code != http.StatusOK || ro["result"] != true {
			t.Fatalf("token-budget N=%d (tokens=%d) = (%d, %+v), want success", n, 11+n, rec.Code, out)
		}
	}
	recOver, outOver := post("/wallet/triggerconstantcontract", buildZeroArrayPayload(99_990))
	assertOtherErrExact("token-budget 100001", recOver, outOver, false, "class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")

	// 2. P2-R10-08: Sequential protobuf merge semantics vs final-value JSONObject lookups.
	// 2a. "call_value":7,"call_value":null -> 7 on constant/estimate, 0 on triggersmartcontract.
	callValNullBody := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","call_value":7,"call_value":null,"visible":true}`, ownerB58, contractB58)
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	if rec, out := post("/wallet/triggerconstantcontract", callValNullBody); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || stub.lastCallOpts.CallValue != 7 {
		t.Fatalf("constant call_value 7 then null = (%d, %+v, opts=%+v), want CallValue=7", rec.Code, out, stub.lastCallOpts)
	}
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	if rec, out := post("/wallet/estimateenergy", callValNullBody); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || stub.lastCallOpts.CallValue != 7 {
		t.Fatalf("estimate call_value 7 then null = (%d, %+v, opts=%+v), want CallValue=7", rec.Code, out, stub.lastCallOpts)
	}
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	stub.txByBuilder = proto.Clone(fixedTriggerTx).(*corepb.Transaction)
	if rec, out := post("/wallet/triggersmartcontract", callValNullBody); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || stub.lastCallOpts.CallValue != 0 {
		t.Fatalf("triggersmartcontract call_value 7 then null = (%d, %+v, opts=%+v), want CallValue=0", rec.Code, out, stub.lastCallOpts)
	}

	// 2b. "call_value":[1,2] -> 2 on constant/estimate, OTHER_ERROR (getJsonLongValue) on triggersmartcontract.
	callValArrBody := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","call_value":[1,2],"visible":true}`, ownerB58, contractB58)
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	if rec, out := post("/wallet/triggerconstantcontract", callValArrBody); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || stub.lastCallOpts.CallValue != 2 {
		t.Fatalf("constant call_value [1,2] = (%d, %+v, opts=%+v), want CallValue=2", rec.Code, out, stub.lastCallOpts)
	}
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	if rec, out := post("/wallet/estimateenergy", callValArrBody); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || stub.lastCallOpts.CallValue != 2 {
		t.Fatalf("estimate call_value [1,2] = (%d, %+v, opts=%+v), want CallValue=2", rec.Code, out, stub.lastCallOpts)
	}
	recArrSmart, outArrSmart := post("/wallet/triggersmartcontract", callValArrBody)
	assertOtherErrExact("triggersmartcontract call_value [1,2]", recArrSmart, outArrSmart, true, "class org.tron.core.exception.InvalidHttpParameterException : invalid key [call_value]: expect a 64-bit integer")

	// 2c. Duplicate invalid earlier bytes ("data":"zz","data":"6000") & escaped hex ("data":"\u0036\u0030") MUST be rejected
	//     with exact Java 1-based line:col ParseException coordinates!
	for _, tc := range []struct {
		name string
		frag string
	}{
		{"dup_bad_data_first", `"data":"zz","data":"6000"`},
		{"escaped_raw_hex_data", `"data":"\u0036\u0030"`},
	} {
		body := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s",%s,"visible":true}`, ownerB58, contractB58, tc.frag)
		// Compute exact 1-based column of the value token after `"data":`.
		wantCol := strings.Index(body, `"data":`) + len(`"data":`) + 1
		wantExact := fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: INVALID hex String", wantCol)
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
			rec, out := post(ep, body)
			assertOtherErrExact(ep+"/"+tc.name, rec, out, true, wantExact)
		}
	}

	// 2d. "contract_address":"00","contract_address":null,"data":"6000" MUST retain non-empty contract (never become creation!).
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	if rec, out := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"00","contract_address":null,"data":"6000","visible":false}`, owner.Hex(),
	)); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || !stub.lastCallOpts.NonEmptyContractAddress {
		t.Fatalf("contract_address 00 then null opts = (%d, %+v, opts=%+v), want NonEmptyContractAddress=true", rec.Code, out, stub.lastCallOpts)
	}

	// 2e. "visible":"TRUE", empty key "":1, +123, 007, single trailing root comma ALL accepted!
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	recFlex, outFlex := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","call_value":+123,"token_id":007,"":1,"visible":"TRUE",}`, ownerB58, contractB58,
	))
	if ro, _ := outFlex["result"].(map[string]any); recFlex.Code != 200 || ro["result"] != true || stub.lastCallOpts.CallValue != 123 || stub.lastCallOpts.TokenID != 7 {
		t.Fatalf("visible=TRUE / empty key / +123 / 007 / trailing comma = (%d, %+v, opts=%+v), want CallValue=123 TokenID=7", recFlex.Code, outFlex, stub.lastCallOpts)
	}
	// P2-R10-03 (HTTP): visible=false "owner_address":"0x" preserves explicit empty raw owner (HasRawOwnerAddress=true, len==0).
	stub.lastCallOpts = tronapi.ContractCallOptions{}
	if rec, out := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"0x","contract_address":"%s","data":"6000","visible":false}`, contract.Hex(),
	)); rec.Code != 200 || out["result"].(map[string]any)["result"] != true ||
		!stub.lastCallOpts.HasRawOwnerAddress || len(stub.lastCallOpts.RawOwnerAddress) != 0 || !stub.lastCallOpts.InvalidOwnerAddress {
		t.Fatalf("HTTP owner_address=0x = (%d, %+v, opts=%+v), want HasRawOwnerAddress=true len=0 InvalidOwnerAddress=true", rec.Code, out, stub.lastCallOpts)
	}

	// 3. P2-R10-09: Util.parseMethod concatenation + single hex decode (odd-length "1", "0x" in parameter, selector-less non-string parameter).
	// balanceOf(address) selector = 70a08231; combined "70a08231" + "1" = "70a082311" -> left-padded "070a082311"!
	wantOddCalldata, _ := hex.DecodeString("070a082311")
	stub.lastTriggerData = nil
	if rec, out := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","parameter":"1","visible":true}`, ownerB58, contractB58,
	)); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || !bytes.Equal(stub.lastTriggerData, wantOddCalldata) {
		t.Fatalf("odd-length parameter='1' got calldata=%x, want %x (resp=%+v)", stub.lastTriggerData, wantOddCalldata, out)
	}
	rec0xParam, out0xParam := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","parameter":"0x0001","visible":true}`, ownerB58, contractB58,
	))
	assertOtherErrExact("0x-prefixed parameter", rec0xParam, out0xParam, true,
		"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string")
	stub.lastTriggerData = nil
	if rec, out := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","parameter":123,"visible":true}`, ownerB58, contractB58,
	)); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || !bytes.Equal(stub.lastTriggerData, []byte{0x60, 0x00}) {
		t.Fatalf("selector-less non-string parameter=123 = (%d, %+v, data=%x), want success with 6000", rec.Code, out, stub.lastTriggerData)
	}

	// 4. P2-R10-10 + P2-R11-08: Formerly HTTP 400 validation/decode errors now return HTTP 200 OTHER_ERROR
	//    with omitted result:false and exact Java exception class + 1-based line:col ParseException message.
	for _, tc := range []struct {
		name        string
		path        string
		body        string
		wantVisible bool
		wantExact   string
	}{
		{"missing_owner_const", "/wallet/triggerconstantcontract", fmt.Sprintf(`{"contract_address":"%s","data":"6000","visible":true}`, contractB58), true, "class java.security.InvalidParameterException : owner_address isn't set."},
		{"missing_owner_smart", "/wallet/triggersmartcontract", fmt.Sprintf(`{"contract_address":"%s","data":"6000","visible":true}`, contractB58), true, "class java.security.InvalidParameterException : owner_address isn't set."},
		{"missing_owner_est", "/wallet/estimateenergy", fmt.Sprintf(`{"contract_address":"%s","data":"6000","visible":true}`, contractB58), true, "class java.security.InvalidParameterException : owner_address isn't set."},
		{"missing_contract_and_data", "/wallet/triggerconstantcontract", fmt.Sprintf(`{"owner_address":"%s","visible":true}`, ownerB58), true, "class java.security.InvalidParameterException : At least one of contract_address and data must be set."},
		{"deploy_selector_and_data", "/wallet/estimateenergy", fmt.Sprintf(`{"owner_address":"%s","function_selector":"f()","data":"6000","visible":true}`, ownerB58), true, "class java.security.InvalidParameterException : While trying to deploy, function_selector and data can not be both set."},
		{"bad_base58_owner", "/wallet/triggerconstantcontract", `{"owner_address":"not-base58","data":"60","visible":true}`, true, "class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:18: invalid address for field: protocol.TriggerSmartContract.owner_address"},
		{"bad_hex_data", "/wallet/triggersmartcontract", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"zzzz","visible":false}`, owner.Hex(), contract.Hex()), false, fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: INVALID hex String", len(`{"owner_address":"`)+len(owner.Hex())+len(`","contract_address":"`)+len(contract.Hex())+len(`","data":`)+1)},
	} {
		rec, out := post(tc.path, tc.body)
		assertOtherErrExact(tc.name, rec, out, tc.wantVisible, tc.wantExact)
	}

	// 5. P2-R10-11: Post-simulation Permission_id / extra_data failures preserve populated execution
	//    output (energy_used, energy_penalty, constant_result, logs, internal_transactions, execution_time_us)
	//    without transaction; explicit "extra_data":null fails with NPE; visible container extra_data compacts JSON!
	for _, tc := range []struct {
		name      string
		body      string
		visible   bool
		wantExact string
	}{
		{"post_sim_bad_perm", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","Permission_id":"bad","visible":true}`, ownerB58, contractB58), true, "class org.tron.core.exception.InvalidHttpParameterException : invalid Permission_id: expect a 32-bit integer"},
		{"post_sim_extra_null", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":null,"visible":true}`, ownerB58, contractB58), true, "class java.lang.NullPointerException : Cannot invoke 'String.length()' because 'data' is null"},
		{"post_sim_extra_bad_hex", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"zzzz","visible":false}`, owner.Hex(), contract.Hex()), false, "class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string"},
	} {
		rec, out := post("/wallet/triggerconstantcontract", tc.body)
		assertOtherErrExact(tc.name, rec, out, tc.visible, tc.wantExact)
		if out["energy_used"].(float64) != 1234 || out["energy_penalty"].(float64) != 56 {
			t.Fatalf("%s lost energy fields: %+v", tc.name, out)
		}
		if cr := out["constant_result"].([]any); len(cr) != 1 || cr[0] != "42" {
			t.Fatalf("%s lost constant_result: %+v", tc.name, out)
		}
		if logs, ok := out["logs"].([]any); !ok || len(logs) != 1 {
			t.Fatalf("%s lost logs: %+v", tc.name, out)
		}
		if itxs, ok := out["internal_transactions"].([]any); !ok || len(itxs) != 1 {
			t.Fatalf("%s lost internal_transactions: %+v", tc.name, out)
		}
		if _, ok := out["execution_time_us"].(float64); !ok {
			t.Fatalf("%s lost execution_time_us: %+v", tc.name, out)
		}
	}
	// Visible container-valued extra_data serializes as compact JSON (not raw whitespace/escapes).
	recCompact, outCompact := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":{ "a" : 1 , "b" : "\u0061" },"visible":true}`, ownerB58, contractB58,
	))
	if recCompact.Code != 200 || outCompact["result"].(map[string]any)["result"] != true {
		t.Fatalf("visible container extra_data = (%d, %+v), want success", recCompact.Code, outCompact)
	}
	rawHexCompact := outCompact["transaction"].(map[string]any)["raw_data_hex"].(string)
	rawBytesCompact, err := hex.DecodeString(rawHexCompact)
	if err != nil {
		t.Fatalf("decode raw_data_hex: %v", err)
	}
	var rawCompact corepb.TransactionRaw
	if err := proto.Unmarshal(rawBytesCompact, &rawCompact); err != nil {
		t.Fatalf("unmarshal TransactionRaw: %v", err)
	}
	if got := string(rawCompact.GetData()); got != `{"a":1,"b":"a"}` {
		t.Fatalf("visible container extra_data raw_data.data = %q, want compact %q", got, `{"a":1,"b":"a"}`)
	}

	// 6. P2-R10-12: proposalcreate vs unfreezeasset parsing & HTTP 200 Util.processError parity.
	// 6a. proposalcreate: empty parameters array, empty {} entry, duplicate parameters sequential merge,
	//     exact-case owner (ignore OWNER_ADDRESS), Permission_id applied AFTER tx construction!
	stub.txByBuilder = proto.Clone(fixedPropTx).(*corepb.Transaction)
	stub.proposalBuildCalls = 0
	recPropEmpty, outPropEmpty := post("/wallet/proposalcreate", fmt.Sprintf(
		`{"owner_address":"%s","OWNER_ADDRESS":"invalid-case","parameters":[],"visible":true}`, ownerB58,
	))
	if recPropEmpty.Code != 200 || outPropEmpty["Error"] != nil || outPropEmpty["txID"] == nil || stub.lastProposalOwner != owner {
		t.Fatalf("proposalcreate empty parameters + OWNER_ADDRESS = (%d, %+v)", recPropEmpty.Code, outPropEmpty)
	}

	stub.txByBuilder = proto.Clone(fixedPropTx).(*corepb.Transaction)
	recPropMerge, outPropMerge := post("/wallet/proposalcreate", fmt.Sprintf(
		`{"owner_address":"%s","parameters":[{},{"key":19,"value":100}],"parameters":[{"key":20,"value":200}],"visible":true}`, ownerB58,
	))
	if recPropMerge.Code != 200 || outPropMerge["Error"] != nil {
		t.Fatalf("proposalcreate empty {} + duplicate parameters = (%d, %+v)", recPropMerge.Code, outPropMerge)
	}
	if len(stub.lastProposalParams) != 3 || stub.lastProposalParams[0] != 0 || stub.lastProposalParams[19] != 100 || stub.lastProposalParams[20] != 200 {
		t.Fatalf("proposalcreate merged params = %+v, want {0:0, 19:100, 20:200}", stub.lastProposalParams)
	}
	// Verify Permission_id runs AFTER BuildProposalCreateTransaction and emits HTTP 200 {"Error":"..."}.
	stub.txByBuilder = proto.Clone(fixedPropTx).(*corepb.Transaction)
	stub.proposalBuildCalls = 0
	recPropBadPerm, outPropBadPerm := post("/wallet/proposalcreate", fmt.Sprintf(
		`{"owner_address":"%s","parameters":[{"key":19,"value":100}],"Permission_id":"bad","visible":true}`, ownerB58,
	))
	if recPropBadPerm.Code != 200 || outPropBadPerm["Error"] != "invalid Permission_id: expect a 32-bit integer" || stub.proposalBuildCalls != 1 {
		t.Fatalf("proposalcreate post-build bad Permission_id = (%d, %+v, buildCalls=%d), want HTTP 200 Error after build", recPropBadPerm.Code, outPropBadPerm, stub.proposalBuildCalls)
	}

	// 6b. unfreezeasset: REJECTS empty "parameters":[] with HTTP 200 {"Error":"..."}, ignores OWNER_ADDRESS,
	//     and applies Permission_id AFTER BuildContractTransaction!
	stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction)
	stub.contractBuildCalls = 0
	recUnfEmptyArr, outUnfEmptyArr := post("/wallet/unfreezeasset", fmt.Sprintf(
		`{"owner_address":"%s","parameters":[],"visible":true}`, ownerB58,
	))
	if recUnfEmptyArr.Code != 200 || outUnfEmptyArr["Error"] == nil || stub.contractBuildCalls != 0 {
		t.Fatalf("unfreezeasset empty parameters[] = (%d, %+v, buildCalls=%d), want HTTP 200 Error before build", recUnfEmptyArr.Code, outUnfEmptyArr, stub.contractBuildCalls)
	}
	stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction)
	stub.contractBuildCalls = 0
	recUnfCase, outUnfCase := post("/wallet/unfreezeasset", fmt.Sprintf(
		`{"owner_address":"%s","OWNER_ADDRESS":"invalid-case","visible":true}`, ownerB58,
	))
	if recUnfCase.Code != 200 || outUnfCase["Error"] != nil || outUnfCase["txID"] == nil {
		t.Fatalf("unfreezeasset exact-case OWNER_ADDRESS = (%d, %+v), want success", recUnfCase.Code, outUnfCase)
	}
	stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction)
	stub.contractBuildCalls = 0
	recUnfBadPerm, outUnfBadPerm := post("/wallet/unfreezeasset", fmt.Sprintf(
		`{"owner_address":"%s","Permission_id":"bad","visible":true}`, ownerB58,
	))
	if recUnfBadPerm.Code != 200 || outUnfBadPerm["Error"] != "invalid Permission_id: expect a 32-bit integer" || stub.contractBuildCalls != 1 {
		t.Fatalf("unfreezeasset post-build bad Permission_id = (%d, %+v, buildCalls=%d), want HTTP 200 Error after build", recUnfBadPerm.Code, outUnfBadPerm, stub.contractBuildCalls)
	}

	// 7. Round-12 parity regressions (P2-R11-03, P2-R11-05..11, P3-R11-01):

	// 7a. P2-R11-03: Empty array-form owners {"owner_address":[]} and {"owner_address":[null]}
	//     must preserve explicit empty raw owner (HasRawOwnerAddress=true, len==0), never 21 zero bytes!
	for _, ownerArr := range []string{`[]`, `[null]`} {
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
			stub.lastCallOpts = tronapi.ContractCallOptions{}
			stub.txByBuilder = proto.Clone(fixedTriggerTx).(*corepb.Transaction)
			body := fmt.Sprintf(`{"owner_address":%s,"contract_address":"%s","data":"6000"}`, ownerArr, contract.Hex())
			rec, out := post(ep, body)
			if ro, _ := out["result"].(map[string]any); rec.Code != 200 || ro["result"] != true ||
				!stub.lastCallOpts.HasRawOwnerAddress || len(stub.lastCallOpts.RawOwnerAddress) != 0 || !stub.lastCallOpts.InvalidOwnerAddress {
				t.Fatalf("P2-R11-03 %s owner_address=%s = (%d, %+v, opts=%+v), want HasRawOwnerAddress=true len=0", ep, ownerArr, rec.Code, out, stub.lastCallOpts)
			}
		}
	}

	// 7b. P2-R11-05: Valid-checksum wrong-prefix (0x42) Base58 address TZJozAg1ruapycCicgz31GxvYJ1G1qELV7
	//     MUST be rejected during JsonFormat.merge (including when followed by a valid duplicate)!
	wrongPrefixB58 := "TZJozAg1ruapycCicgz31GxvYJ1G1qELV7"
	for _, tc := range []struct {
		name string
		body string
	}{
		{"single_wrong_prefix", fmt.Sprintf(`{"owner_address":"%s","data":"60","visible":true}`, wrongPrefixB58)},
		{"dup_wrong_prefix_then_valid", fmt.Sprintf(`{"owner_address":"%s","owner_address":"%s","data":"60","visible":true}`, wrongPrefixB58, ownerB58)},
	} {
		rec, out := post("/wallet/triggerconstantcontract", tc.body)
		assertOtherErrExact("P2-R11-05/"+tc.name, rec, out, true,
			"class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:18: invalid address for field: protocol.TriggerSmartContract.owner_address")
	}

	// 7c. P2-R11-06: (a) bare fee_limit with 64 leading zeros + 1 normalizes to 1 (succeeds), while
	//     65-char quoted string still fails; (b) unquoted numeric unknown key {123:7,...} accepted!
	stub.lastFeeLimit = -1
	stub.txByBuilder = proto.Clone(fixedTriggerTx).(*corepb.Transaction)
	bareLeadingZeros := strings.Repeat("0", 64) + "1"
	recLeadZ, outLeadZ := post("/wallet/triggersmartcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","fee_limit":%s,"visible":true}`, ownerB58, contractB58, bareLeadingZeros,
	))
	if ro, _ := outLeadZ["result"].(map[string]any); recLeadZ.Code != 200 || ro["result"] != true || stub.lastFeeLimit != 1 {
		t.Fatalf("P2-R11-06 bare 64-zeros+1 fee_limit = (%d, %+v, fee=%d), want fee=1", recLeadZ.Code, outLeadZ, stub.lastFeeLimit)
	}
	recQuotedLeadZ, outQuotedLeadZ := post("/wallet/triggersmartcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","fee_limit":"%s","visible":true}`, ownerB58, contractB58, bareLeadingZeros,
	))
	assertOtherErrExact("P2-R11-06 quoted 65-char fee_limit", recQuotedLeadZ, outQuotedLeadZ, true,
		"class org.tron.core.exception.InvalidHttpParameterException : invalid key [fee_limit]: expect a 64-bit integer")
	recUnqNum, outUnqNum := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{123:7,"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58,
	))
	if ro, _ := outUnqNum["result"].(map[string]any); recUnqNum.Code != 200 || ro["result"] != true {
		t.Fatalf("P2-R11-06 unquoted numeric key {123:7,...} = (%d, %+v), want success", recUnqNum.Code, outUnqNum)
	}

	// 7d. P2-R11-07: Bouncy Castle hex whitespace ignoring ("60  00", "\t\n") in data, parameter, and
	//     non-visible extra_data, odd-after-whitespace rejection, and exact DecoderException detail on "zzzz".
	stub.lastTriggerData = nil
	if rec, out := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"60  00","visible":true}`, ownerB58, contractB58,
	)); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || !bytes.Equal(stub.lastTriggerData, []byte{0x60, 0x00}) {
		t.Fatalf("P2-R11-07 data='60  00' = (%d, %+v, data=%x), want 6000", rec.Code, out, stub.lastTriggerData)
	}
	// Combined "70a08231" + " a b " has raw len 13 (odd -> "070a08231 a b " -> BC HexEncoder reads trailing
	// whitespace at s[end] -> exact "invalid characters encountered in Hex string"),
	// whereas "70a08231" + "  ab" has even raw len 12 -> 10 hex chars -> 70a08231ab!
	recOddSelWS, outOddSelWS := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","parameter":" a b ","visible":true}`, ownerB58, contractB58,
	))
	assertOtherErrExact("P2-R11-07/P2-R12-02 odd-after-whitespace parameter=' a b '", recOddSelWS, outOddSelWS, true,
		"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string")
	wantSelWS, _ := hex.DecodeString("70a08231ab")
	stub.lastTriggerData = nil
	if rec, out := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","parameter":"  ab","visible":true}`, ownerB58, contractB58,
	)); rec.Code != 200 || out["result"].(map[string]any)["result"] != true || !bytes.Equal(stub.lastTriggerData, wantSelWS) {
		t.Fatalf("P2-R11-07 parameter='  ab' = (%d, %+v, data=%x), want %x", rec.Code, out, stub.lastTriggerData, wantSelWS)
	}
	oddWSBody := fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"60 0","visible":true}`, ownerB58, contractB58,
	)
	recOddWS, outOddWS := post("/wallet/triggerconstantcontract", oddWSBody)
	assertOtherErrExact("P2-R11-07 odd after whitespace data='60 0'", recOddWS, outOddWS, true,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: INVALID hex String", strings.Index(oddWSBody, `"60 0"`)+1))
	recExtraWS, outExtraWS := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"de  ad","visible":false}`, owner.Hex(), contract.Hex(),
	))
	if ro, _ := outExtraWS["result"].(map[string]any); recExtraWS.Code != 200 || ro["result"] != true {
		t.Fatalf("P2-R11-07 extra_data='de  ad' = (%d, %+v), want success", recExtraWS.Code, outExtraWS)
	}
	rawBytesExtraWS, _ := hex.DecodeString(outExtraWS["transaction"].(map[string]any)["raw_data_hex"].(string))
	var rawExtraWS corepb.TransactionRaw
	if err := proto.Unmarshal(rawBytesExtraWS, &rawExtraWS); err != nil || !bytes.Equal(rawExtraWS.GetData(), []byte{0xde, 0xad}) {
		t.Fatalf("P2-R11-07 extra_data='de  ad' decoded = (%x, %v), want dead", rawExtraWS.GetData(), err)
	}
	recExtraBadHex, outExtraBadHex := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"zzzz","visible":false}`, owner.Hex(), contract.Hex(),
	))
	assertOtherErrExact("P2-R11-07 extra_data='zzzz' exact BC detail", recExtraBadHex, outExtraBadHex, false,
		"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string")
	recParamBadHex, outParamBadHex := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","parameter":"zzzz","visible":true}`, ownerB58, contractB58,
	))
	assertOtherErrExact("P2-R11-07 parameter='zzzz' exact BC detail", recParamBadHex, outParamBadHex, true,
		"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string")

	// 7e. P2-R11-08 + P2-R12-04: Blank HTTP body behavior (trigger -> exact Java 17 NPE naming
	//     org.tron.json.JSONObject.getString(String) with visible=false; proposal/unfreeze ->
	//     exact 1:1: Expected "{". including single LF/CRLF after Java getReader().lines() normalization),
	//     Java /* comment */ accepted by Pass 1 (extracting visible=true) and rejected by Pass 2 at 1:1:,
	//     and multi-line / bounded integer ParseException diagnostics.
	const wantBlankTriggerNPE = "class java.lang.NullPointerException : Cannot invoke 'org.tron.json.JSONObject.getString(String)' because 'jsonObject' is null"
	for _, blank := range []struct {
		raw       string
		wantCoord string
	}{
		{"", `1:1: Expected "{".`},
		{"   ", `1:4: Expected "{".`},
		{"\n", `1:1: Expected "{".`},
		{"\r\n", `1:1: Expected "{".`},
	} {
		for _, ep := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
			rec, out := post(ep, blank.raw)
			assertOtherErrExact(fmt.Sprintf("P2-R12-04 blank %s(%q)", ep, blank.raw), rec, out, false, wantBlankTriggerNPE)
		}
		for _, ep := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
			rec, out := post(ep, blank.raw)
			if rec.Code != 200 || out["Error"] != blank.wantCoord {
				t.Fatalf("P2-R12-04 blank %s(%q) = (%d, %+v), want Error=%q", ep, blank.raw, rec.Code, out, blank.wantCoord)
			}
		}
	}
	recComment, outComment := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`/* java comment */ {"owner_address":"%s","contract_address":"%s","data":"6000","visible":true}`, ownerB58, contractB58,
	))
	// Note TriggerConstantContractServlet sanitizes `"` -> `'` in OTHER_ERROR messages.
	assertOtherErrExact("P2-R11-08 java comment Pass1 visible=true -> Pass2 fail", recComment, outComment, true,
		`class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:1: Expected '{'.`)
	recIntDetail, outIntDetail := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		"{\n\"owner_address\":\"%s\",\n\"contract_address\":\"%s\",\n\"data\":\"6000\",\n\"call_value\":999999999999999999999999,\n\"visible\":true}", ownerB58, contractB58,
	))
	assertOtherErrExact("P2-R11-08 multiline int64 overflow detail", recIntDetail, outIntDetail, true,
		"class org.tron.core.services.http.servlets.JsonFormat$ParseException : 5:14: Couldn't parse integer: Number out of range for 64-bit signed integer.")

	// 7f. P2-R11-09: Compact visible extra_data control chars use uppercase \u001B matching Jackson,
	//     and decoded TransactionRaw + independent SHA-256 txID match!
	recCtrl, outCtrl := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":{"a":"\u001b"},"visible":true}`, ownerB58, contractB58,
	))
	if ro, _ := outCtrl["result"].(map[string]any); recCtrl.Code != 200 || ro["result"] != true {
		t.Fatalf("P2-R11-09 visible control-char extra_data = (%d, %+v), want success", recCtrl.Code, outCtrl)
	}
	ctrlTxMap := outCtrl["transaction"].(map[string]any)
	ctrlRawBytes, err := hex.DecodeString(ctrlTxMap["raw_data_hex"].(string))
	if err != nil {
		t.Fatalf("P2-R11-09 decode raw_data_hex: %v", err)
	}
	var ctrlRaw corepb.TransactionRaw
	if err := proto.Unmarshal(ctrlRawBytes, &ctrlRaw); err != nil {
		t.Fatalf("P2-R11-09 unmarshal TransactionRaw: %v", err)
	}
	if got := string(ctrlRaw.GetData()); got != `{"a":"\u001B"}` {
		t.Fatalf("P2-R11-09 extra_data = %q, want exact uppercase Jackson %q", got, `{"a":"\u001B"}`)
	}
	ctrlSum := sha256.Sum256(ctrlRawBytes)
	if ctrlTxMap["txID"] != hex.EncodeToString(ctrlSum[:]) {
		t.Fatalf("P2-R11-09 txID = %v, want independent sha256 %x", ctrlTxMap["txID"], ctrlSum)
	}

	// 7g. P2-R11-10: Proposal message array null element parameters:[null,{...}] MUST fail with
	//     ParseException and ZERO BuildProposalCreateTransaction calls!
	stub.proposalBuildCalls = 0
	propNullBody := fmt.Sprintf(`{"owner_address":"%s","parameters":[null,{"key":19,"value":100}]}`, owner.Hex())
	wantNullCol := strings.Index(propNullBody, "null") + 1
	recPropNull, outPropNull := post("/wallet/proposalcreate", propNullBody)
	if recPropNull.Code != 200 || outPropNull["Error"] != fmt.Sprintf(`1:%d: Expected "{".`, wantNullCol) || stub.proposalBuildCalls != 0 {
		t.Fatalf("P2-R11-10 parameters:[null,...] = (%d, %+v, buildCalls=%d), want 1:%d: Expected \"{\". with 0 buildCalls",
			recPropNull.Code, outPropNull, stub.proposalBuildCalls, wantNullCol)
	}

	// 7h. P2-R11-11: (a) /wallet/unfreezeasset form-urlencoded + JSON passthrough + >1000 form-pair cap + bad %ZZ;
	//     (b) invalid raw owner on proposalcreate & unfreezeasset -> exact "Invalid address";
	//     (c) non-business raw Go backend error -> exact lowercase "internal server error".
	postWithCT := func(path, ct, body string) (*httptest.ResponseRecorder, map[string]any) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		if ct != "" {
			req.Header.Set("Content-Type", ct)
		}
		mux.ServeHTTP(rec, req)
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("POST %s (%s) invalid JSON %q: %v", path, ct, rec.Body.String(), err)
		}
		return rec, out
	}
	stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction)
	stub.contractBuildCalls = 0
	recForm, outForm := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded",
		fmt.Sprintf("owner_address=%s&Permission_id=2", owner.Hex()))
	if recForm.Code != 200 || outForm["Error"] != nil || stub.contractBuildCalls != 1 {
		t.Fatalf("P2-R11-11 form-urlencoded unfreezeasset = (%d, %+v, calls=%d), want success", recForm.Code, outForm, stub.contractBuildCalls)
	}
	formRawBytes, _ := hex.DecodeString(outForm["raw_data_hex"].(string))
	var formRaw corepb.TransactionRaw
	if err := proto.Unmarshal(formRawBytes, &formRaw); err != nil || formRaw.GetContract()[0].GetPermissionId() != 2 {
		t.Fatalf("P2-R11-11 form-urlencoded Permission_id = %d (err=%v), want 2", formRaw.GetContract()[0].GetPermissionId(), err)
	}
	// Valid JSON under form Content-Type passes through unchanged.
	stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction)
	recFormJSON, outFormJSON := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded",
		fmt.Sprintf(`{"owner_address":"%s","visible":true}`, ownerB58))
	if recFormJSON.Code != 200 || outFormJSON["Error"] != nil || outFormJSON["txID"] == nil {
		t.Fatalf("P2-R11-11 form-urlencoded JSON passthrough = (%d, %+v), want success", recFormJSON.Code, outFormJSON)
	}
	// >1000 form pairs rejected with ParseException.
	var manyPairs strings.Builder
	for i := 0; i < 1001; i++ {
		if i > 0 {
			manyPairs.WriteByte('&')
		}
		fmt.Fprintf(&manyPairs, "k%d=v", i)
	}
	recTooManyForm, outTooManyForm := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", manyPairs.String())
	if recTooManyForm.Code != 200 || outTooManyForm["Error"] != "form has too many parameters, the limit is 1000" {
		t.Fatalf("P2-R11-11 >1000 form pairs = (%d, %+v), want form limit error", recTooManyForm.Code, outTooManyForm)
	}
	recBadFormEnc, outBadFormEnc := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", "owner_address=%ZZ")
	if recBadFormEnc.Code != 200 || outBadFormEnc["Error"] != "INVALID form body" {
		t.Fatalf("P2-R11-11 malformed form encoding = (%d, %+v), want INVALID form body", recBadFormEnc.Code, outBadFormEnc)
	}
	// Invalid raw owner -> exact "Invalid address" (not "Invalid ownerAddress").
	for _, ep := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
		recInvAddr, outInvAddr := post(ep, `{"owner_address":"0102"}`)
		if recInvAddr.Code != 200 || outInvAddr["Error"] != "Invalid address" {
			t.Fatalf("P2-R11-11 %s invalid raw owner = (%d, %+v), want Error=\"Invalid address\"", ep, recInvAddr.Code, outInvAddr)
		}
	}
	// Non-business raw internal Go error -> exact lowercase "internal server error" (never leaking Go error details).
	stub.proposalBuildErr = errors.New("secret pebble io path /var/lib/gtron")
	recIntProp, outIntProp := post("/wallet/proposalcreate", fmt.Sprintf(`{"owner_address":"%s"}`, owner.Hex()))
	stub.proposalBuildErr = nil
	if recIntProp.Code != 200 || outIntProp["Error"] != "internal server error" {
		t.Fatalf("P2-R11-11 proposalcreate internal err = (%d, %+v), want Error=\"internal server error\"", recIntProp.Code, outIntProp)
	}
	stub.contractBuildErr = errors.New("secret pebble io path /var/lib/gtron")
	recIntUnf, outIntUnf := post("/wallet/unfreezeasset", fmt.Sprintf(`{"owner_address":"%s"}`, owner.Hex()))
	stub.contractBuildErr = nil
	if recIntUnf.Code != 200 || outIntUnf["Error"] != "internal server error" {
		t.Fatalf("P2-R11-11 unfreezeasset internal err = (%d, %+v), want Error=\"internal server error\"", recIntUnf.Code, outIntUnf)
	}

	// 7i. P3-R11-01: Zero-valued energy_used & energy_required MUST be omitted (proto3 defaults),
	//     including on retained post-simulation errors!
	origTrig := stub.triggerResult
	stub.triggerResult = &tronapi.TriggerResult{
		Result:      []byte{},
		EnergyUsed:  0,
		Transaction: proto.Clone(fixedTriggerTx).(*corepb.Transaction),
	}
	stub.useEstimateVal = true
	stub.estimateVal = 0
	recZeroConst, outZeroConst := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"00","visible":true}`, ownerB58, contractB58,
	))
	if ro, _ := outZeroConst["result"].(map[string]any); recZeroConst.Code != 200 || ro["result"] != true {
		t.Fatalf("P3-R11-01 zero-energy constant = (%d, %+v), want success", recZeroConst.Code, outZeroConst)
	}
	if _, hasEU := outZeroConst["energy_used"]; hasEU {
		t.Fatalf("P3-R11-01 zero-energy constant emitted energy_used: %+v", outZeroConst)
	}
	recZeroPostSim, outZeroPostSim := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"00","Permission_id":"bad","visible":true}`, ownerB58, contractB58,
	))
	assertOtherErrExact("P3-R11-01 zero-energy post-sim error", recZeroPostSim, outZeroPostSim, true,
		"class org.tron.core.exception.InvalidHttpParameterException : invalid Permission_id: expect a 32-bit integer")
	if _, hasEU := outZeroPostSim["energy_used"]; hasEU {
		t.Fatalf("P3-R11-01 zero-energy post-sim emitted energy_used: %+v", outZeroPostSim)
	}
	recZeroEst, outZeroEst := post("/wallet/estimateenergy", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"00","visible":true}`, ownerB58, contractB58,
	))
	if ro, _ := outZeroEst["result"].(map[string]any); recZeroEst.Code != 200 || ro["result"] != true {
		t.Fatalf("P3-R11-01 zero-energy estimate = (%d, %+v), want success", recZeroEst.Code, outZeroEst)
	}
	if _, hasER := outZeroEst["energy_required"]; hasER {
		t.Fatalf("P3-R11-01 zero-energy estimate emitted energy_required: %+v", outZeroEst)
	}
	stub.triggerResult = origTrig
	stub.useEstimateVal = false

	// 7j. Round-13 (P2-R12-01..P2-R12-06): Complete Jackson unquoted names & 1000-digit cap,
	//     Bouncy Castle trailing-whitespace odd hex, JDK Long/BigInteger/UTF-16 int64 diagnostics,
	//     CRLF normalization, exact form Content-Type & invalid UTF-8 %FF, and unpaired UTF-16
	//     surrogate '?' (0x3f) wire identity parity.

	// P2-R12-01: Jackson CharTypes.sInputCodesJsNames permits '@', '#', '*', '-', '+', plus
	// Java-identifier non-ASCII runes, while rejecting non-Java-identifier non-ASCII ('©')
	// and >1,000 normalized digits in Pass 1.
	stub.lastTriggerData = nil
	recHashComment, outHashComment := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		"{\"owner_address\":\"%s\",\"data\":\"00\",#x:7\n}", owner.Hex(),
	))
	if ro, _ := outHashComment["result"].(map[string]any); recHashComment.Code != 200 || ro["result"] != true || !bytes.Equal(stub.lastTriggerData, []byte{0x00}) {
		t.Fatalf("P2-R12-01 #x:7\\n unquoted key + Pass-2 # comment = (%d, %+v, data=%x), want success with 00",
			recHashComment.Code, outHashComment, stub.lastTriggerData)
	}
	badKeyBody := fmt.Sprintf(`{"owner_address":"%s","data":"00",bad-key:7,"visible":false}`, owner.Hex())
	recBadHyphen, outBadHyphen := post("/wallet/triggerconstantcontract", badKeyBody)
	assertOtherErrExact("P2-R12-01 unquoted bad-key:7 passes Pass-1 -> Pass-2 hyphen error", recBadHyphen, outBadHyphen, false,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected identifier. --", strings.Index(badKeyBody, "bad-key")+1))
	for _, unq := range []struct {
		key      string
		wantChar string
	}{
		{"@k", "@"},
		{"*k", "*"},
		{"+k", "+"},
		{"α", "α"},
	} {
		body := fmt.Sprintf(`{"owner_address":"%s","data":"00",%s:7,"visible":true}`, ownerB58, unq.key)
		recU, outU := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", body)
		assertOtherErrExact("P2-R12-01 unquoted "+unq.key, recU, outU, true,
			fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected identifier. -%s", strings.Index(body, unq.key)+1, unq.wantChar))
	}
	recCopyKey, outCopyKey := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", fmt.Sprintf(
		`{"owner_address":"%s","data":"00",©:7,"visible":true}`, ownerB58,
	))
	assertOtherErrExact("P2-R12-01 non-Java-identifier © rejected in Pass-1 (visible=false)", recCopyKey, outCopyKey, false,
		"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	num1001 := "1" + strings.Repeat("0", 1000)
	recNum1001, outNum1001 := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","data":"00","call_value":%s,"visible":true}`, ownerB58, num1001,
	))
	assertOtherErrExact("P2-R12-01 1001-digit bare int rejected in Pass-1 (visible=false)", recNum1001, outNum1001, false,
		"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	num1000 := "1" + strings.Repeat("0", 999)
	num1000Body := fmt.Sprintf(`{"owner_address":"%s","data":"00","call_value":%s,"visible":true}`, ownerB58, num1000)
	recNum1000, outNum1000 := post("/wallet/triggerconstantcontract", num1000Body)
	assertOtherErrExact("P2-R12-01 1000-digit bare int passes Pass-1 -> Pass-2 256-unit limit", recNum1000, outNum1000, true,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: Integer token is too long: length 1000, max 256", strings.Index(num1000Body, num1000)+1))

	// P2-R12-02: Non-visible extra_data="a " (trailing space after odd hex -> BC reads s[end] whitespace)
	// vs "60 0" (no trailing space -> BC throws StringIndexOutOfBoundsException: String index out of range: 4).
	recExtraSpace, outExtraSpace := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"a ","visible":false}`, owner.Hex(), contract.Hex(),
	))
	assertOtherErrExact("P2-R12-02 extra_data='a ' exact BC invalid characters detail", recExtraSpace, outExtraSpace, false,
		"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: invalid characters encountered in Hex string")
	recExtraOOB, outExtraOOB := post("/wallet/triggerconstantcontract", fmt.Sprintf(
		`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"60 0","visible":false}`, owner.Hex(), contract.Hex(),
	))
	assertOtherErrExact("P2-R12-02 extra_data='60 0' exact BC String index out of range: 4", recExtraOOB, outExtraOOB, false,
		"class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: String index out of range: 4")

	// P2-R12-03: JDK Long.parseLong (<16 UTF-16 units) vs BigInteger (>=16 UTF-16 units),
	// raw unescaped quotes, UTF-16 code-unit length counting (129 CJK chars = 131 units <= 256,
	// 128 emojis = 258 units > 256).
	embedSignBody := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","call_value":12345678901234e+2,"visible":true}`, ownerB58, contractB58)
	recEmbedSign, outEmbedSign := post("/wallet/triggerconstantcontract", embedSignBody)
	assertOtherErrExact("P2-R12-03 12345678901234e+2 -> Illegal embedded sign character", recEmbedSign, outEmbedSign, true,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: Illegal embedded sign character",
			strings.Index(embedSignBody, "12345678901234e+2")+1))
	quotedOneBody := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","call_value":"1","visible":true}`, ownerB58, contractB58)
	recQuotedOne, outQuotedOne := post("/wallet/triggerconstantcontract", quotedOneBody)
	assertOtherErrExact("P2-R12-03 quoted '1' -> raw unescaped quotes sanitized to ''1''", recQuotedOne, outQuotedOne, true,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: ''1''",
			strings.Index(quotedOneBody, `"1"`)+1))
	cjk129 := strings.Repeat("中", 129)
	cjk129Body := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","call_value":"%s","visible":true}`, ownerB58, contractB58, cjk129)
	recCJK129, outCJK129 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", cjk129Body)
	// 131 UTF-16 units (quotes + 129 CJK) <= 256 -> BigInteger firstGroupLen = 131 % 9 = 5 (" + 4 CJK).
	assertOtherErrExact("P2-R12-03 129 CJK chars (131 UTF-16 units) -> BigInteger first-group error", recCJK129, outCJK129, true,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: ''中中中中'",
			strings.Index(cjk129Body, `"`+cjk129+`"`)+1))
	emoji128 := strings.Repeat("😀", 128)
	emoji128Body := fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","call_value":"%s","visible":true}`, ownerB58, contractB58, emoji128)
	recEmoji128, outEmoji128 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", emoji128Body)
	// 2 quotes + 128*2 UTF-16 code units = 258 > 256.
	assertOtherErrExact("P2-R12-03 128 emojis (258 UTF-16 units) -> length 258, max 256", recEmoji128, outEmoji128, true,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: Integer token is too long: length 258, max 256",
			strings.Index(emoji128Body, `"`+emoji128+`"`)+1))

	// P2-R12-05: Exact case-sensitive Content-Type == "application/x-www-form-urlencoded"
	// (rejecting "; charset=UTF-8" and wrong casing) and invalid UTF-8 %FF -> "INVALID form body".
	stub.contractBuildCalls = 0
	for _, ct := range []string{"application/x-www-form-urlencoded; charset=UTF-8", "Application/x-www-form-urlencoded"} {
		recCT, outCT := postWithCT("/wallet/unfreezeasset", ct, fmt.Sprintf("owner_address=%s&Permission_id=2", owner.Hex()))
		if recCT.Code != 200 || outCT["Error"] != "INVALID JSON body" || stub.contractBuildCalls != 0 {
			t.Fatalf("P2-R12-05 Content-Type %q = (%d, %+v, calls=%d), want Error=\"INVALID JSON body\" with 0 calls",
				ct, recCT.Code, outCT, stub.contractBuildCalls)
		}
	}
	for _, badUTF8Form := range []string{
		fmt.Sprintf("owner_address=%s&other=%%FF", owner.Hex()),
		fmt.Sprintf("owner_address=%s&%%FF=1", owner.Hex()),
	} {
		recFF, outFF := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", badUTF8Form)
		if recFF.Code != 200 || outFF["Error"] != "INVALID form body" || stub.contractBuildCalls != 0 {
			t.Fatalf("P2-R12-05 invalid UTF-8 form %q = (%d, %+v, calls=%d), want Error=\"INVALID form body\" with 0 calls",
				badUTF8Form, recFF.Code, outFF, stub.contractBuildCalls)
		}
	}

	// P2-R12-06: Unpaired UTF-16 surrogate escapes in visible extra_data encode to '?' (0x3f)
	// matching Java String.getBytes(UTF_8) (NOT Go's U+FFFD efbfbd), while valid surrogate pairs
	// still encode to their supplementary UTF-8 bytes!
	for _, sc := range []struct {
		name     string
		rawEsc   string
		wantData []byte
	}{
		{"unpaired_high_surrogate", `\uD800`, []byte{0x3f}},
		{"unpaired_low_surrogate", `\uDC00`, []byte{0x3f}},
		{"high_then_valid_pair", `\uD800\uD83D\uDE00`, append([]byte{0x3f}, []byte("😀")...)},
		{"valid_surrogate_pair", `\uD83D\uDE00`, []byte("😀")},
	} {
		recSur, outSur := post("/wallet/triggerconstantcontract", fmt.Sprintf(
			`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"%s","visible":true}`,
			ownerB58, contractB58, sc.rawEsc,
		))
		if ro, _ := outSur["result"].(map[string]any); recSur.Code != 200 || ro["result"] != true {
			t.Fatalf("P2-R12-06 %s = (%d, %+v), want success", sc.name, recSur.Code, outSur)
		}
		surTxMap := outSur["transaction"].(map[string]any)
		surRawBytes, err := hex.DecodeString(surTxMap["raw_data_hex"].(string))
		if err != nil {
			t.Fatalf("P2-R12-06 %s decode raw_data_hex: %v", sc.name, err)
		}
		var surRaw corepb.TransactionRaw
		if err := proto.Unmarshal(surRawBytes, &surRaw); err != nil {
			t.Fatalf("P2-R12-06 %s unmarshal TransactionRaw: %v", sc.name, err)
		}
		if !bytes.Equal(surRaw.GetData(), sc.wantData) {
			t.Fatalf("P2-R12-06 %s raw_data.data = %x, want exact Java bytes %x", sc.name, surRaw.GetData(), sc.wantData)
		}
		surSum := sha256.Sum256(surRawBytes)
		if surTxMap["txID"] != hex.EncodeToString(surSum[:]) {
			t.Fatalf("P2-R12-06 %s txID = %v, want independent sha256 %x", sc.name, surTxMap["txID"], surSum)
		}
	}

	// 7k. Round-14 (P2-R13-05,06,08..12): Jackson BigDecimal normalization & int32 exponent bounds,
	//     servlet Content-Type charset decoding, Jackson 50,000-char field-name cap & supplementary
	//     unquoted rejection, non-ASCII UTF-16 Bouncy Castle hex errors, UTF-16 BigInteger/identifier
	//     surrogate splits, Java blank (NBSP) & Unicode # comment terminators, and Jetty truncated UTF-8 form values.

	// P2-R13-05: Jackson USE_BIG_DECIMAL_FOR_FLOATS strips trailing zeros / normalizes scientific
	// representation identically to BigDecimal.stripTrailingZeros().toString(), and rejects
	// exponents/scales outside int32 in Pass 1 (visible=false).
	for _, decCase := range []struct {
		rawExtra string
		wantData string
	}{
		{"1.0", "1"},
		{"1.23000", "1.23"},
		{"[1.0]", "[1]"},
		{"100.0", "1E+2"},
		{"0.0", "0"},
		{"-0.0", "0"},
		{"1e-6", "0.000001"},
		{"1e-7", "1E-7"},
	} {
		body := fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, decCase.rawExtra)
		recD, outD := post("/wallet/triggerconstantcontract", body)
		if ro, _ := outD["result"].(map[string]any); recD.Code != 200 || ro["result"] != true {
			t.Fatalf("P2-R13-05 extra_data=%s = (%d, %+v), want success", decCase.rawExtra, recD.Code, outD)
		}
		txMap := outD["transaction"].(map[string]any)
		rawBytes, err := hex.DecodeString(txMap["raw_data_hex"].(string))
		if err != nil {
			t.Fatalf("P2-R13-05 decode raw_data_hex(%s): %v", decCase.rawExtra, err)
		}
		var raw corepb.TransactionRaw
		if err := proto.Unmarshal(rawBytes, &raw); err != nil {
			t.Fatalf("P2-R13-05 unmarshal raw(%s): %v", decCase.rawExtra, err)
		}
		if string(raw.GetData()) != decCase.wantData {
			t.Fatalf("P2-R13-05 extra_data=%s serialized %q (%x), want %q (%x)",
				decCase.rawExtra, string(raw.GetData()), raw.GetData(), decCase.wantData, []byte(decCase.wantData))
		}
		sum := sha256.Sum256(rawBytes)
		if txMap["txID"] != hex.EncodeToString(sum[:]) {
			t.Fatalf("P2-R13-05 extra_data=%s txID=%v != sha256 %x", decCase.rawExtra, txMap["txID"], sum)
		}
	}
	for _, badExp := range []string{"1e2147483648", "1e-2147483648", "0.1e-2147483647"} {
		recExp, outExp := post("/wallet/triggerconstantcontract", fmt.Sprintf(
			`{"owner_address":"%s","data":"00","call_value":%s,"visible":true}`, ownerB58, badExp,
		))
		assertOtherErrExact("P2-R13-05 int32 exponent/scale overflow "+badExp, recExp, outExp, false,
			"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	}

	// P2-R13-06: Servlet Content-Type charset=ISO-8859-1 decodes Latin-1 byte 0xE9 -> U+00E9 ('é', UTF-8 c3a9),
	// NOT U+FFFD (efbfbd), matching Jetty Request.getReader().
	latin1Body := fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,\"extra_data\":\"\xe9\"}", ownerB58)
	recLatin1, outLatin1 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=ISO-8859-1", latin1Body)
	if ro, _ := outLatin1["result"].(map[string]any); recLatin1.Code != 200 || ro["result"] != true {
		t.Fatalf("P2-R13-06 ISO-8859-1 extra_data = (%d, %+v), want success", recLatin1.Code, outLatin1)
	}
	l1TxMap := outLatin1["transaction"].(map[string]any)
	l1RawBytes, err := hex.DecodeString(l1TxMap["raw_data_hex"].(string))
	if err != nil {
		t.Fatalf("P2-R13-06 decode raw_data_hex: %v", err)
	}
	var l1Raw corepb.TransactionRaw
	if err := proto.Unmarshal(l1RawBytes, &l1Raw); err != nil {
		t.Fatalf("P2-R13-06 unmarshal TransactionRaw: %v", err)
	}
	if !bytes.Equal(l1Raw.GetData(), []byte{0xc3, 0xa9}) {
		t.Fatalf("P2-R13-06 ISO-8859-1 raw_data.data = %x, want c3a9", l1Raw.GetData())
	}
	l1Sum := sha256.Sum256(l1RawBytes)
	if l1TxMap["txID"] != hex.EncodeToString(l1Sum[:]) {
		t.Fatalf("P2-R13-06 txID = %v, want independent sha256 %x", l1TxMap["txID"], l1Sum)
	}

	// P2-R13-08: Supplementary unquoted field name (𐐀) and >50,000-UTF16-unit field names
	// (quoted or unquoted) MUST fail in Pass 1 with visible=false INVALID JSON body, while
	// exact 50,000-unit names succeed!
	recSuppUnq, outSuppUnq := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", fmt.Sprintf(
		`{"owner_address":"%s","data":"00",𐐀:7,"visible":true}`, ownerB58,
	))
	assertOtherErrExact("P2-R13-08 supplementary unquoted key 𐐀 rejected in Pass 1", recSuppUnq, outSuppUnq, false,
		"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	key50000 := strings.Repeat("a", 50000)
	key50001 := strings.Repeat("a", 50001)
	for _, nc := range []struct {
		name string
		frag string
		ok   bool
	}{
		{"quoted_50000", fmt.Sprintf(`"%s":7`, key50000), true},
		{"unquoted_50000", fmt.Sprintf(`%s:7`, key50000), true},
		{"quoted_50001", fmt.Sprintf(`"%s":7`, key50001), false},
		{"unquoted_50001", fmt.Sprintf(`%s:7`, key50001), false},
		{"quoted_25001_emoji", fmt.Sprintf(`"%s":7`, strings.Repeat("😀", 25001)), false},
	} {
		recN, outN := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", fmt.Sprintf(
			`{"owner_address":"%s","data":"00",%s,"visible":true}`, ownerB58, nc.frag,
		))
		if nc.ok {
			if ro, _ := outN["result"].(map[string]any); recN.Code != 200 || ro["result"] != true {
				t.Fatalf("P2-R13-08 %s = (%d, %+v), want success", nc.name, recN.Code, outN)
			}
		} else {
			assertOtherErrExact("P2-R13-08 "+nc.name, recN, outN, false,
				"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
		}
	}

	// P2-R13-09: Non-ASCII UTF-16 code units in non-visible extra_data / parameter produce
	// Bouncy Castle's exact "Index %d out of bounds for length 128" (without premature '?' replacement).
	for _, hx := range []struct {
		name    string
		body    string
		visible bool
		wantIdx int
	}{
		{"extra_data_u00e9", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"\u00e9","visible":false}`, owner.Hex(), contract.Hex()), false, 233},
		{"extra_data_uD800", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","data":"6000","extra_data":"\uD800","visible":false}`, owner.Hex(), contract.Hex()), false, 55296},
		{"parameter_uD800", fmt.Sprintf(`{"owner_address":"%s","contract_address":"%s","function_selector":"balanceOf(address)","parameter":"\uD800","visible":true}`, ownerB58, contractB58), true, 55296},
	} {
		recH, outH := post("/wallet/triggerconstantcontract", hx.body)
		assertOtherErrExact("P2-R13-09 "+hx.name, recH, outH, hx.visible,
			fmt.Sprintf("class org.bouncycastle.util.encoders.DecoderException : exception decoding Hex string: Index %d out of bounds for length 128", hx.wantIdx))
	}

	// P2-R13-10: UTF-16 code-unit slicing for BigInteger super-radix groups & identifier errors
	// splits supplementary characters cleanly and maps lone split surrogates to '?'.
	emoji9Body := fmt.Sprintf(`{"owner_address":"%s","data":"00","call_value":"😀😀😀😀😀😀😀😀😀"}`, owner.Hex())
	recE9, outE9 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", emoji9Body)
	assertOtherErrExact("P2-R13-10 9 emojis BigInteger UTF-16 split group", recE9, outE9, false,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Couldn't parse integer: For input string: ''?'",
			strings.Index(emoji9Body, `"😀`)+1))
	emojiKeyBody := fmt.Sprintf(`{"owner_address":"%s","data":"00","😀":7}`, owner.Hex())
	recEK, outEK := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", emojiKeyBody)
	assertOtherErrExact("P2-R13-10 quoted emoji identifier error", recEK, outEK, false,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected identifier. -?",
			strings.Index(emojiKeyBody, `"😀"`)+1))

	// P2-R13-11: NBSP U+00A0 is NOT blank under Java Util.getVisiblePost / Jetty StringUtil.isBlank,
	// and JsonFormat # comments stop at Unicode line terminator U+2028.
	recNBSPTrig, outNBSPTrig := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", "\u00a0")
	assertOtherErrExact("P2-R13-11 NBSP trigger -> INVALID JSON body", recNBSPTrig, outNBSPTrig, false,
		"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	for _, ep := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
		recNBSP, outNBSP := postWithCT(ep, "application/json; charset=UTF-8", "\u00a0")
		if recNBSP.Code != 200 || outNBSP["Error"] != "INVALID JSON body" {
			t.Fatalf("P2-R13-11 NBSP %s = (%d, %+v), want Error=\"INVALID JSON body\"", ep, recNBSP.Code, outNBSP)
		}
	}
	lsCommentBody := fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",#x:\"a\u2028b\"\n}", owner.Hex())
	recLS, outLS := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", lsCommentBody)
	wantLSCol := len([]rune(lsCommentBody[:strings.Index(lsCommentBody, "\u2028")])) + 1
	assertOtherErrExact("P2-R13-11 # comment stopped by U+2028", recLS, outLS, false,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected identifier. -\u2028", wantLSCol))

	// P2-R13-12: Jetty UrlEncoded.decodeUtf8To accepts truncated trailing UTF-8 byte sequences
	// (%C3, %E2%82, %F0%9F%98 -> U+FFFD replacement) while still rejecting malformed sequences
	// (%FF, %C3%28, %ED%A0%80 -> "INVALID form body").
	for _, okForm := range []string{
		fmt.Sprintf("owner_address=%s&other=%%C3", owner.Hex()),
		fmt.Sprintf("owner_address=%s&other=%%E2%%82", owner.Hex()),
		fmt.Sprintf("owner_address=%s&other=%%F0%%9F%%98", owner.Hex()),
	} {
		stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction)
		stub.contractBuildCalls = 0
		recTrunc, outTrunc := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", okForm)
		if recTrunc.Code != 200 || outTrunc["Error"] != nil || stub.contractBuildCalls != 1 {
			t.Fatalf("P2-R13-12 truncated UTF-8 form %q = (%d, %+v, calls=%d), want success with 1 buildCall",
				okForm, recTrunc.Code, outTrunc, stub.contractBuildCalls)
		}
	}
	for _, badForm := range []string{
		fmt.Sprintf("owner_address=%s&other=%%C3%%28", owner.Hex()),
		fmt.Sprintf("owner_address=%s&other=%%ED%%A0%%80", owner.Hex()),
	} {
		stub.contractBuildCalls = 0
		recBadF, outBadF := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", badForm)
		if recBadF.Code != 200 || outBadF["Error"] != "INVALID form body" || stub.contractBuildCalls != 0 {
			t.Fatalf("P2-R13-12 malformed UTF-8 form %q = (%d, %+v, calls=%d), want INVALID form body with 0 calls",
				badForm, recBadF.Code, outBadF, stub.contractBuildCalls)
		}
	}

	// 7l. Round-15 (P2-R14-04..08, P3-R14-02..05): Jetty MIME default charset, Java 17 charsets
	//     and maximal-subpart UTF-8/UTF-16/Cp1252 replacement + empty-body charset validation,
	//     WTF-8 object-key identity for lone surrogates, Jackson 500-char BigDecimalParser &
	//     stripTrailingZeros underflow fallback, decoded UTF-8 body-size check (Util.checkBodySize),
	//     Java 17 BMP identifier exclusion table, Unicode-only blank JSONException, comment EOF /
	//     control-char parity, and Jetty terminal valueless truncated UTF-8 form key discard.
	assertExtraDataBytes := func(label, ct, body string, wantData []byte) {
		t.Helper()
		rec, out := postWithCT("/wallet/triggerconstantcontract", ct, body)
		if ro, _ := out["result"].(map[string]any); rec.Code != 200 || ro["result"] != true {
			t.Fatalf("%s: status=%d body=%+v, want success", label, rec.Code, out)
		}
		txMap := out["transaction"].(map[string]any)
		rawBytes, err := hex.DecodeString(txMap["raw_data_hex"].(string))
		if err != nil {
			t.Fatalf("%s: decode raw_data_hex: %v", label, err)
		}
		var raw corepb.TransactionRaw
		if err := proto.Unmarshal(rawBytes, &raw); err != nil {
			t.Fatalf("%s: unmarshal TransactionRaw: %v", label, err)
		}
		if !bytes.Equal(raw.GetData(), wantData) {
			t.Fatalf("%s: raw_data.data = %x (%q), want %x (%q)", label, raw.GetData(), raw.GetData(), wantData, wantData)
		}
		sum := sha256.Sum256(rawBytes)
		if txMap["txID"] != hex.EncodeToString(sum[:]) {
			t.Fatalf("%s: txID = %v, want independent sha256 %x", label, txMap["txID"], sum)
		}
	}

	// P2-R14-04: Jetty MIME-dependent default charset (application/json -> UTF-8;
	// absent Content-Type & text/plain -> ISO-8859-1).
	for _, dc := range []struct {
		name     string
		ct       string
		rawExtra string
		wantHex  string
	}{
		{"absent_utf8_c3a9", "", "\xc3\xa9", "c383c2a9"},
		{"absent_latin1_e9", "", "\xe9", "c3a9"},
		{"text_plain_latin1_e9", "text/plain", "\xe9", "c3a9"},
		{"app_json_utf8_c3a9", "application/json", "\xc3\xa9", "c3a9"},
		{"app_json_iso8859_1_e9", "application/json; charset=ISO-8859-1", "\xe9", "c3a9"},
	} {
		want, _ := hex.DecodeString(dc.wantHex)
		body := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, dc.rawExtra)
		assertExtraDataBytes("P2-R14-04 "+dc.name, dc.ct, body, want)
	}

	// P2-R14-05: GBK, Shift_JIS, ISO-8859-15, windows-1252 undefined C1 (0x81),
	// Java 17 UTF-8 maximal-subpart / 3-byte surrogate replacement, UTF-16LE high-surrogate
	// pair consumption, and empty-body case-preserving UnsupportedEncodingException.
	for _, cs := range []struct {
		name     string
		ct       string
		rawExtra string
		wantHex  string
	}{
		{"GBK_d6d0", "application/json; charset=GBK", "\xd6\xd0", "e4b8ad"},
		{"Shift_JIS_9286", "application/json; charset=Shift_JIS", "\x92\x86", "e4b8ad"},
		{"ISO-8859-15_a4", "application/json; charset=ISO-8859-15", "\xa4", "e282ac"},
		{"windows-1252_81", "application/json; charset=windows-1252", "\x81", "efbfbd"},
		{"UTF-8_e282", "application/json; charset=UTF-8", "\xe2\x82", "efbfbd"},
		{"UTF-8_eda080", "application/json; charset=UTF-8", "\xed\xa0\x80", "efbfbd"},
	} {
		want, _ := hex.DecodeString(cs.wantHex)
		body := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, cs.rawExtra)
		assertExtraDataBytes("P2-R14-05 "+cs.name, cs.ct, body, want)
	}
	// Encode entire body as UTF-16LE with raw bytes 00d84100 (U+D800 + 'A') inside extra_data:
	// Java UTF_16LE consumes both code units as a single U+FFFD (efbfbd, NO trailing 0x41).
	utf16LEPrefix := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"`, ownerB58)
	utf16LESuffix := `"}`
	encodeUTF16LEASCII := func(s string) []byte {
		out := make([]byte, 0, len(s)*2)
		for i := 0; i < len(s); i++ {
			out = append(out, s[i], 0x00)
		}
		return out
	}
	var utf16LEBuf bytes.Buffer
	utf16LEBuf.Write(encodeUTF16LEASCII(utf16LEPrefix))
	utf16LEBuf.Write([]byte{0x00, 0xd8, 0x41, 0x00})
	utf16LEBuf.Write(encodeUTF16LEASCII(utf16LESuffix))
	wantFFFD, _ := hex.DecodeString("efbfbd")
	assertExtraDataBytes("P2-R14-05 UTF-16LE_00d84100", "application/json; charset=UTF-16LE", utf16LEBuf.String(), wantFFFD)

	// Empty body MUST still validate explicit charset and preserve original case!
	recBadCS, outBadCS := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=X-BadCharset", "")
	assertOtherErrExact("P2-R14-05 empty body preserves X-BadCharset case", recBadCS, outBadCS, false,
		"class java.io.UnsupportedEncodingException : X-BadCharset")
	for _, ep := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
		recCSProc, outCSProc := postWithCT(ep, "application/json; charset=X-BadCharset", "")
		if recCSProc.Code != 200 || outCSProc["Error"] != "unsupported charset in Content-Type" {
			t.Fatalf("P2-R14-05 %s bad charset = (%d, %+v), want Error=\"unsupported charset in Content-Type\"", ep, recCSProc.Code, outCSProc)
		}
	}

	// P2-R14-06: Distinct lone surrogate object keys vs '?' remain distinct in Jackson
	// LinkedHashMap and serialize as '{"?":1,"?":2}', while identical '\uD800' keys collapse.
	for _, kc := range []struct {
		name     string
		extraObj string
		wantStr  string
	}{
		{"surrogate_and_qmark", `{"\uD800":1,"?":2}`, `{"?":1,"?":2}`},
		{"distinct_surrogates", `{"\uD800":1,"\uD801":2}`, `{"?":1,"?":2}`},
		{"duplicate_surrogate", `{"\uD800":1,"\uD800":2}`, `{"?":2}`},
	} {
		body := fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, kc.extraObj)
		assertExtraDataBytes("P2-R14-06 "+kc.name, "application/json; charset=UTF-8", body, []byte(kc.wantStr))
	}

	// P2-R14-07: Jackson BaseNodeDeserializer._fromBigDecimal stripTrailingZeros scale-underflow
	// fallback (100e2147483647 -> 1.00E+2147483649) and 500-char BigDecimalParser switch.
	bd500 := "0." + strings.Repeat("0", 486) + "1e2147483648"
	if len(bd500) != 500 {
		t.Fatalf("P2-R14-07 fixture len(bd500) = %d, want 500", len(bd500))
	}
	bd499 := "0." + strings.Repeat("0", 485) + "1e2147483648"
	if len(bd499) != 499 {
		t.Fatalf("P2-R14-07 fixture len(bd499) = %d, want 499", len(bd499))
	}
	for _, bdc := range []struct {
		name    string
		rawNum  string
		wantStr string
	}{
		{"10e2147483647", "10e2147483647", "1E+2147483648"},
		{"100e2147483647", "100e2147483647", "1.00E+2147483649"},
		{"500char_fast_parser", bd500, "1E+2147483161"},
	} {
		body := fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, bdc.rawNum)
		assertExtraDataBytes("P2-R14-07 "+bdc.name, "application/json; charset=UTF-8", body, []byte(bdc.wantStr))
	}
	recBD499, outBD499 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
		fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, bd499))
	assertOtherErrExact("P2-R14-07 499-char control rejected in Pass-1 (visible=false)", recBD499, outBD499, false,
		"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")

	// P2-R14-08: Decoded UTF-8 body-size check (Util.checkBodySize) on ServerOptions{MaxRequestSize: 128}
	// catches ISO-8859-1 bodies whose raw wire length <= 128 but decoded UTF-8 length > 128.
	srv128 := tronapi.NewServerWithOptions(stub, 0, tronapi.ServerOptions{MaxRequestSize: 128})
	isoBigTrigger := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, strings.Repeat("\xe9", 23))
	if len(isoBigTrigger) != 120 {
		t.Fatalf("P2-R14-08 fixture len(isoBigTrigger) = %d, want 120 raw ISO-8859-1 bytes", len(isoBigTrigger))
	}
	recBigTrig := httptest.NewRecorder()
	reqBigTrig := httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(isoBigTrigger))
	reqBigTrig.Header.Set("Content-Type", "application/json; charset=ISO-8859-1")
	srv128.Handler().ServeHTTP(recBigTrig, reqBigTrig)
	var outBigTrig map[string]any
	_ = json.Unmarshal(recBigTrig.Body.Bytes(), &outBigTrig)
	assertOtherErrExact("P2-R14-08 ISO-8859-1 120->143B trigger exceeds limit 128", recBigTrig, outBigTrig, false,
		"class org.tron.core.exception.InvalidHttpParameterException : body size is too big, the limit is 128")
	for _, ep := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
		isoBigOther := fmt.Sprintf(`{"owner_address":"%s","extra":"%s"}`, ownerB58, strings.Repeat("\xe9", 60))
		if len(isoBigOther) > 128 {
			t.Fatalf("P2-R14-08 fixture len(isoBigOther) = %d, want <= 128 raw bytes", len(isoBigOther))
		}
		recBigO := httptest.NewRecorder()
		reqBigO := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(isoBigOther))
		reqBigO.Header.Set("Content-Type", "application/json; charset=ISO-8859-1")
		srv128.Handler().ServeHTTP(recBigO, reqBigO)
		var outBigO map[string]any
		_ = json.Unmarshal(recBigO.Body.Bytes(), &outBigO)
		if recBigO.Code != 200 || outBigO["Error"] != "body size is too big, the limit is 128" {
			t.Fatalf("P2-R14-08 %s ISO-8859-1 >128 decoded = (%d, %+v), want body size is too big, the limit is 128",
				ep, recBigO.Code, outBigO)
		}
	}

	// P3-R14-02: Java 17 BMP identifier exclusion table rejects Unicode 14..17 additions
	// (e.g. U+0870 'ࡰ' and U+20C0 '⃀') during Pass-1 with visible=false INVALID JSON body.
	for _, u17 := range []struct {
		name string
		ch   string
	}{
		{"U+0870", "\u0870"},
		{"U+20C0", "\u20c0"},
	} {
		recU17, outU17 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
			fmt.Sprintf(`{"owner_address":"%s","data":"00",%s:7,"visible":true}`, ownerB58, u17.ch))
		assertOtherErrExact("P3-R14-02 Java 17 rejects unquoted "+u17.name, recU17, outU17, false,
			"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	}

	// P3-R14-03 & P3-R15-01: Unicode-only blank bodies (U+2003, U+2028, U+2029, U+3000)
	// skip getVisiblePost but trigger org.tron.json.JSONException WITH Jackson's complete
	// 2-line source location suffix (NOT NPE) in trigger servlets, and 1:1 Expected "{"
	// in proposalcreate/unfreezeasset.
	for _, uws := range []struct {
		name string
		ch   rune
	}{
		{"U+2003", '\u2003'},
		{"U+2028", '\u2028'},
		{"U+2029", '\u2029'},
		{"U+3000", '\u3000'},
	} {
		raw := string(uws.ch)
		recTrigUWS, outTrigUWS := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", raw)
		assertOtherErrExact("P3-R14-03/P3-R15-01 Unicode blank trigger "+uws.name, recTrigUWS, outTrigUWS, false,
			fmt.Sprintf("class org.tron.json.JSONException : Unexpected character ('%c' (code %d / 0x%x)): expected a valid value (JSON String, Number, Array, Object or token 'null', 'true' or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 1, column: 1]",
				uws.ch, uws.ch, uws.ch))
		for _, ep := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
			recUWS, outUWS := postWithCT(ep, "application/json; charset=UTF-8", raw)
			if recUWS.Code != 200 || outUWS["Error"] != `1:1: Expected "{".` {
				t.Fatalf("P3-R14-03 Unicode blank %s(%s) = (%d, %+v), want 1:1: Expected \"{\".", ep, uws.name, recUWS.Code, outUWS)
			}
		}
	}
	// Multiline Unicode-blank location tracking: " \r\n  \u2003" -> line 2, column 3; " \n\t\u3000" -> line 2, column 2.
	recML1, outML1 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", " \r\n  \u2003")
	assertOtherErrExact("P3-R15-01 multiline blank \\r\\n  \\u2003 -> line 2, column 3", recML1, outML1, false,
		"class org.tron.json.JSONException : Unexpected character ('\u2003' (code 8195 / 0x2003)): expected a valid value (JSON String, Number, Array, Object or token 'null', 'true' or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 2, column: 3]")
	recML2, outML2 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", " \n\t\u3000")
	assertOtherErrExact("P3-R15-01 multiline blank \\n\\t\\u3000 -> line 2, column 2", recML2, outML2, false,
		"class org.tron.json.JSONException : Unexpected character ('\u3000' (code 12288 / 0x3000)): expected a valid value (JSON String, Number, Array, Object or token 'null', 'true' or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 2, column: 2]")

	// P3-R14-04: '#' comment reaching EOF proceeds to handleMissingField -> '1:80: Expected string.';
	// ASCII control char 0x01 inside /*...*/ or //... comments fails Pass-1 with INVALID JSON body.
	eofHashBody := fmt.Sprintf(`{"owner_address":"%s","data":"00",#x:7}`, owner.Hex())
	recEOFHash, outEOFHash := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", eofHashBody)
	assertOtherErrExact("P3-R14-04 # comment reaching EOF -> Expected string.", recEOFHash, outEOFHash, false,
		fmt.Sprintf("class org.tron.core.services.http.servlets.JsonFormat$ParseException : 1:%d: Expected string.", len(eofHashBody)+1))
	for _, cc := range []struct {
		name string
		frag string
	}{
		{"block_comment_ctrl01", "/*x\x01*/\"z\":1"},
		{"line_comment_ctrl01", "//x\x01\n\"z\":1"},
	} {
		recCC, outCC := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
			fmt.Sprintf(`{"owner_address":"%s","data":"00",%s,"visible":true}`, ownerB58, cc.frag))
		assertOtherErrExact("P3-R14-04 "+cc.name+" rejected in Pass-1", recCC, outCC, false,
			"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	}

	// P3-R14-05: Terminal valueless truncated UTF-8 form component (&%C3, &%E2%82, &%F0%9F%98)
	// is discarded by Jetty UrlEncoded.decodeUtf8To, whereas &%C3= and &%C3&x=1 produce a U+FFFD
	// key that fails Pass-2 identifier parsing!
	for _, okTerm := range []string{
		fmt.Sprintf("owner_address=%s&%%C3", owner.Hex()),
		fmt.Sprintf("owner_address=%s&%%E2%%82", owner.Hex()),
		fmt.Sprintf("owner_address=%s&%%F0%%9F%%98", owner.Hex()),
	} {
		stub.txByBuilder = proto.Clone(fixedUnfreezeTx).(*corepb.Transaction)
		stub.contractBuildCalls = 0
		recTerm, outTerm := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", okTerm)
		if recTerm.Code != 200 || outTerm["Error"] != nil || stub.contractBuildCalls != 1 {
			t.Fatalf("P3-R14-05 terminal valueless form %q = (%d, %+v, calls=%d), want success with 1 buildCall",
				okTerm, recTerm.Code, outTerm, stub.contractBuildCalls)
		}
	}
	for _, badKeyForm := range []string{
		fmt.Sprintf("owner_address=%s&%%C3=", owner.Hex()),
		fmt.Sprintf("owner_address=%s&%%C3&x=1", owner.Hex()),
	} {
		stub.contractBuildCalls = 0
		recBK, outBK := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", badKeyForm)
		if recBK.Code != 200 || outBK["Error"] != "1:63: Expected identifier. -\uFFFD" || stub.contractBuildCalls != 0 {
			t.Fatalf("P3-R14-05 non-discarded truncated form key %q = (%d, %+v, calls=%d), want exact \"1:63: Expected identifier. -\\uFFFD\" with 0 calls",
				badKeyForm, recBK.Code, outBK, stub.contractBuildCalls)
		}
	}
	// Terminal malformed (non-prefix) &%FF MUST still fail with "INVALID form body" (NOT discarded)!
	stub.contractBuildCalls = 0
	recTermFF, outTermFF := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", fmt.Sprintf("owner_address=%s&%%FF", owner.Hex()))
	if recTermFF.Code != 200 || outTermFF["Error"] != "INVALID form body" || stub.contractBuildCalls != 0 {
		t.Fatalf("P3-R14-05 terminal malformed &%%FF = (%d, %+v, calls=%d), want INVALID form body with 0 calls",
			recTermFF.Code, outTermFF, stub.contractBuildCalls)
	}
	// End-to-end column check proving other=%C3 emitted 1-char U+FFFD (col 75) rather than "" (col 74):
	stub.contractBuildCalls = 0
	recColFFFD, outColFFFD := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", fmt.Sprintf("owner_address=%s&other=%%C3&%%C3=1", owner.Hex()))
	if recColFFFD.Code != 200 || outColFFFD["Error"] != "1:75: Expected identifier. -\uFFFD" || stub.contractBuildCalls != 0 {
		t.Fatalf("P2-R13-12/§5.2 other=%%C3 U+FFFD column proof = (%d, %+v, calls=%d), want exact \"1:75: Expected identifier. -\\uFFFD\"",
			recColFFFD.Code, outColFFFD, stub.contractBuildCalls)
	}

	// 7m. Round-16 (P2-R15-03..05, P3-R15-02..04): Parameterized JSON MIME fallback & empty charset="",
	//     Java 17 Shift_JIS/GBK/ISO-8859-9/ms1252/UTF-32LE decoding, Jackson normalized BigDecimal
	//     500-char threshold & minScale boundary, raw HTTP 128B/129B fixed-length 413 HTML vs chunked
	//     BadMessageException, comment-only form bodies, and servlet Content-Type + trailing LF.

	// P2-R15-03: Parameterized JSON without charset falls back to ISO-8859-1; explicit charset=""
	// throws java.io.UnsupportedEncodingException.
	wantISOE9UTF8, _ := hex.DecodeString("c383c2a9")
	assertExtraDataBytes("P2-R15-03 parameterized application/json; profile=test -> ISO-8859-1",
		"application/json; profile=test",
		fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, "\xc3\xa9"),
		wantISOE9UTF8)
	recEmptyCS, outEmptyCS := postWithCT("/wallet/triggerconstantcontract", `application/json; charset=""`,
		fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, "\xc3\xa9"))
	assertOtherErrExact(`P2-R15-03 explicit empty charset="" -> UnsupportedEncodingException`, recEmptyCS, outEmptyCS, false,
		"class java.io.UnsupportedEncodingException : ")
	for _, ep := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
		recECS, outECS := postWithCT(ep, `application/json; charset=""`, `{}`)
		if recECS.Code != 200 || outECS["Error"] != "unsupported charset in Content-Type" {
			t.Fatalf("P2-R15-03 %s charset=\"\" = (%d, %+v), want unsupported charset in Content-Type", ep, recECS.Code, outECS)
		}
	}

	// P2-R15-04: Java 17 charset tables (Shift_JIS 0x8160 -> U+301C, GBK 0x80 -> U+FFFD,
	// ISO-8859-9 0x80 -> U+0080, ms1252 unsupported, UTF-32LE accepted).
	for _, jcs := range []struct {
		name     string
		ct       string
		rawExtra string
		wantHex  string
	}{
		{"Shift_JIS_8160_U301C", "application/json; charset=Shift_JIS", "\x81\x60", "e3809c"},
		{"GBK_80_UFFFD", "application/json; charset=GBK", "\x80", "efbfbd"},
		{"ISO-8859-9_80_U0080", "application/json; charset=ISO-8859-9", "\x80", "c280"},
	} {
		want, _ := hex.DecodeString(jcs.wantHex)
		body := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, jcs.rawExtra)
		assertExtraDataBytes("P2-R15-04 "+jcs.name, jcs.ct, body, want)
	}
	recMS1252, outMS1252 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=ms1252",
		fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, "\x80"))
	assertOtherErrExact("P2-R15-04 ms1252 unsupported in Java 17", recMS1252, outMS1252, false,
		"class java.io.UnsupportedEncodingException : ms1252")
	encodeUTF32LEASCII := func(s string) []byte {
		out := make([]byte, 0, len(s)*4)
		for i := 0; i < len(s); i++ {
			out = append(out, s[i], 0x00, 0x00, 0x00)
		}
		return out
	}
	var utf32LEBuf bytes.Buffer
	utf32LEBuf.Write(encodeUTF32LEASCII(fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"`, ownerB58)))
	utf32LEBuf.Write([]byte{0xe9, 0x00, 0x00, 0x00}) // U+00E9 ('é') in UTF-32LE
	utf32LEBuf.Write(encodeUTF32LEASCII(`"}`))
	wantE9, _ := hex.DecodeString("c3a9")
	assertExtraDataBytes("P2-R15-04 UTF-32LE full body", "application/json; charset=UTF-32LE", utf32LEBuf.String(), wantE9)

	// P2-R15-05: Jackson normalized-length 500-char threshold (leading '+' and redundant '0' stripped)
	// and FastBigDecimalParser strict scale > math.MinInt32 bound (n1..n4).
	n1 := "00." + strings.Repeat("0", 485) + "1e2147483648"
	n2 := "+0." + strings.Repeat("0", 485) + "1e2147483648"
	n3 := "0." + strings.Repeat("0", 486) + "1e2147484135"
	n4 := "0." + strings.Repeat("0", 486) + "1e2147484134"
	for _, badN := range []struct {
		name string
		val  string
	}{
		{"n1_leading_zero_norm499", n1},
		{"n2_leading_plus_norm499", n2},
		{"n3_min_scale_overflow", n3},
	} {
		if len(badN.val) != 500 {
			t.Fatalf("P2-R15-05 fixture len(%s) = %d, want 500", badN.name, len(badN.val))
		}
		recBN, outBN := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
			fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, badN.val))
		assertOtherErrExact("P2-R15-05 "+badN.name+" rejected in Pass-1", recBN, outBN, false,
			"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	}
	assertExtraDataBytes("P2-R15-05 n4 min-valid scale -> 1E+2147483647", "application/json; charset=UTF-8",
		fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, n4),
		[]byte("1E+2147483647"))

	// P3-R15-02: Raw HTTP size-limit boundary on MaxRequestSize=128:
	//   - Exact 128-byte request accepted (HTTP 200);
	//   - Known Content-Length: 129 -> HTTP 413, text/html;charset=iso-8859-1, exact Jetty HTML body;
	//   - Chunked 129-byte body over real HTTP server -> trigger servlets return HTTP 200 OTHER_ERROR
	//     with Jetty BadMessageException (413: Request body is too large: 129>128); proposal/unfreeze
	//     return HTTP 200 {"Error":"body size is too big, the limit is 128"}.
	exact128 := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, strings.Repeat("a", 31))
	if len(exact128) != 128 {
		t.Fatalf("P3-R15-02 fixture len(exact128) = %d, want 128", len(exact128))
	}
	rec128 := httptest.NewRecorder()
	req128 := httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(exact128))
	req128.Header.Set("Content-Type", "application/json; charset=UTF-8")
	srv128.Handler().ServeHTTP(rec128, req128)
	var out128 map[string]any
	_ = json.Unmarshal(rec128.Body.Bytes(), &out128)
	if ro, _ := out128["result"].(map[string]any); rec128.Code != 200 || ro["result"] != true {
		t.Fatalf("P3-R15-02 exact 128B trigger = (%d, %+v), want 200 success", rec128.Code, out128)
	}
	body129 := `{"x":"` + strings.Repeat("a", 121) + `"}`
	if len(body129) != 129 {
		t.Fatalf("P3-R15-02 fixture len(body129) = %d, want 129", len(body129))
	}
	recFixed129 := httptest.NewRecorder()
	reqFixed129 := httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(body129))
	reqFixed129.Header.Set("Content-Type", "application/json; charset=UTF-8")
	srv128.Handler().ServeHTTP(recFixed129, reqFixed129)
	if recFixed129.Code != http.StatusRequestEntityTooLarge ||
		recFixed129.Header().Get("Content-Type") != "text/html;charset=iso-8859-1" ||
		recFixed129.Body.String() != "<h1>Bad Message 413</h1><pre>reason: Payload Too Large</pre>" {
		t.Fatalf("P3-R15-02 fixed Content-Length 129 = (status=%d, ct=%q, body=%q), want 413 Jetty HTML",
			recFixed129.Code, recFixed129.Header().Get("Content-Type"), recFixed129.Body.String())
	}
	ts128 := httptest.NewServer(srv128.Handler())
	defer ts128.Close()
	sendChunked129 := func(path string) (int, string, []byte) {
		t.Helper()
		// Wrap reader in io.NopCloser so Go's http.Client sends Transfer-Encoding: chunked (ContentLength = -1).
		req, err := http.NewRequest(http.MethodPost, ts128.URL+path, io.NopCloser(strings.NewReader(body129)))
		if err != nil {
			t.Fatalf("NewRequest(%s): %v", path, err)
		}
		req.ContentLength = -1
		req.Header.Set("Content-Type", "application/json; charset=UTF-8")
		resp, err := ts128.Client().Do(req)
		if err != nil {
			t.Fatalf("Do chunked(%s): %v", path, err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll chunked(%s): %v", path, err)
		}
		return resp.StatusCode, resp.Header.Get("Content-Type"), b
	}
	for _, trigEP := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
		code, ct, rawResp := sendChunked129(trigEP)
		var out map[string]any
		_ = json.Unmarshal(rawResp, &out)
		recWrap := &httptest.ResponseRecorder{Code: code}
		assertOtherErrExact("P3-R15-02 chunked 129B "+trigEP, recWrap, out, false,
			"class org.eclipse.jetty.http.BadMessageException : 413: Request body is too large: 129>128")
		if ct != "application/json;charset=utf-8" || !bytes.HasSuffix(rawResp, []byte("\n")) {
			t.Fatalf("P3-R15-02/04 chunked %s ct=%q tail=%q, want application/json;charset=utf-8 + trailing LF", trigEP, ct, rawResp)
		}
	}
	for _, procEP := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
		code, ct, rawResp := sendChunked129(procEP)
		var out map[string]any
		_ = json.Unmarshal(rawResp, &out)
		if code != 200 || out["Error"] != "body size is too big, the limit is 128" ||
			ct != "application/json;charset=utf-8" || !bytes.HasSuffix(rawResp, []byte("\n")) {
			t.Fatalf("P3-R15-02/04 chunked %s = (code=%d, ct=%q, body=%q), want 200 body size is too big + utf-8 + LF",
				procEP, code, ct, rawResp)
		}
	}

	// P3-R15-03: Comment-only form bodies (/*abc*/, //abc) are accepted by Util.isValidJson
	// and left unconverted so parseJsonBody returns {"Error":"INVALID JSON body"}.
	for _, commentForm := range []string{"/*abc*/", "//abc"} {
		stub.contractBuildCalls = 0
		recCF, outCF := postWithCT("/wallet/unfreezeasset", "application/x-www-form-urlencoded", commentForm)
		if recCF.Code != 200 || outCF["Error"] != "INVALID JSON body" || stub.contractBuildCalls != 0 {
			t.Fatalf("P3-R15-03 comment-only form %q = (%d, %+v, calls=%d), want INVALID JSON body with 0 calls",
				commentForm, recCF.Code, outCF, stub.contractBuildCalls)
		}
	}

	// P3-R15-04 (§5.2 tightened): Servlet responses emit exact Content-Type "application/json;charset=utf-8",
	// an EXACT single wire LF (rejecting CRLF "\r\n", duplicate "\n\n", and multi-line "\n \n"),
	// AND reach each expected success/validation branch.
	assertSingleTrailingLF := func(label, raw string) {
		t.Helper()
		if !strings.HasSuffix(raw, "\n") || strings.HasSuffix(raw, "\r\n") || strings.Contains(raw[:len(raw)-1], "\n") {
			t.Fatalf("%s response body want exact single trailing LF (no CRLF or extra newlines): %q", label, raw)
		}
	}
	for _, wireCase := range []struct {
		name  string
		ep    string
		body  string
		check func(rec *httptest.ResponseRecorder, out map[string]any)
	}{
		{"trigger_validation_err", "/wallet/triggerconstantcontract", `{}`, func(rec *httptest.ResponseRecorder, out map[string]any) {
			assertOtherErrExact("P3-R15-04 trigger_validation_err", rec, out, false, "class java.security.InvalidParameterException : owner_address isn't set.")
		}},
		{"trigger_unicode_blank", "/wallet/triggerconstantcontract", "\u2003", func(rec *httptest.ResponseRecorder, out map[string]any) {
			assertOtherErrExact("P3-R15-04 trigger_unicode_blank", rec, out, false,
				"class org.tron.json.JSONException : Unexpected character ('\u2003' (code 8195 / 0x2003)): expected a valid value (JSON String, Number, Array, Object or token 'null', 'true' or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 1, column: 1]")
		}},
		{"trigger_success", "/wallet/triggerconstantcontract", fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true}`, ownerB58), func(rec *httptest.ResponseRecorder, out map[string]any) {
			ro, _ := out["result"].(map[string]any)
			if rec.Code != 200 || ro["result"] != true {
				t.Fatalf("P3-R15-04 trigger_success = (%d, %+v), want 200 result.result=true", rec.Code, out)
			}
		}},
		{"smart_validation_err", "/wallet/triggersmartcontract", `{}`, func(rec *httptest.ResponseRecorder, out map[string]any) {
			assertOtherErrExact("P3-R15-04 smart_validation_err", rec, out, false, "class java.security.InvalidParameterException : owner_address isn't set.")
		}},
		{"estimate_validation_err", "/wallet/estimateenergy", `{}`, func(rec *httptest.ResponseRecorder, out map[string]any) {
			assertOtherErrExact("P3-R15-04 estimate_validation_err", rec, out, false, "class java.security.InvalidParameterException : owner_address isn't set.")
		}},
		{"proposal_err", "/wallet/proposalcreate", `{}`, func(rec *httptest.ResponseRecorder, out map[string]any) {
			if rec.Code != 200 || out["Error"] != "Invalid address" {
				t.Fatalf("P3-R15-04 proposal_err = (%d, %+v), want Error='Invalid address'", rec.Code, out)
			}
		}},
		{"unfreeze_err", "/wallet/unfreezeasset", `{}`, func(rec *httptest.ResponseRecorder, out map[string]any) {
			if rec.Code != 200 || out["Error"] != "Invalid address" {
				t.Fatalf("P3-R15-04 unfreeze_err = (%d, %+v), want Error='Invalid address'", rec.Code, out)
			}
		}},
	} {
		recW, outW := postWithCT(wireCase.ep, "application/json; charset=UTF-8", wireCase.body)
		if gotCT := recW.Header().Get("Content-Type"); gotCT != "application/json;charset=utf-8" {
			t.Fatalf("P3-R15-04 %s Content-Type = %q, want %q", wireCase.name, gotCT, "application/json;charset=utf-8")
		}
		assertSingleTrailingLF("P3-R15-04 "+wireCase.name, recW.Body.String())
		wireCase.check(recW, outW)
	}

	// 7n. Round-17 regressions (P2-R16-02..04, P3-R16-01..06):
	// P2-R16-02: Jetty 9.4 MimeTypes.CACHE vs generic MimeTypes.getCharsetFromContentType FSM.
	rawEAcute := string([]byte{0xc3, 0xa9})
	eAcuteTemplate := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, rawEAcute)
	for _, mc := range []struct {
		name string
		ct   string
		want []byte
	}{
		{"param_uppercase_Charset_defaults_latin1", "application/json; profile=test; Charset=UTF-8", []byte{0xc3, 0x83, 0xc2, 0xa9}},
		{"quoted_semicolon_charset_ignored_defaults_latin1", `application/json; profile="x;charset=UTF-8;y"`, []byte{0xc3, 0x83, 0xc2, 0xa9}},
		{"tab_before_charset_ignored_defaults_latin1", "application/json;\tcharset=UTF-8", []byte{0xc3, 0x83, 0xc2, 0xa9}},
		{"cached_uppercase_Charset_matches_utf8", "application/json; Charset=UTF-8", []byte{0xc3, 0xa9}},
	} {
		assertExtraDataBytes("P2-R16-02 "+mc.name, mc.ct, eAcuteTemplate, mc.want)
	}

	// P2-R16-03: All 10 Java 17 charset mapping differences, 6 rejected unsupported aliases,
	// 2 restored Java 17 charsets (cp932, ISO-2022-JP), and UTF-32LE adjacent surrogate pair.
	for _, cc := range []struct {
		charset  string
		rawInput []byte
		wantUTF8 []byte
	}{
		{"MS936", []byte{0x80}, []byte{0xe2, 0x82, 0xac}},
		{"GB2312", []byte{0x81, 0x40}, []byte{0xef, 0xbf, 0xbd, 0x40}},
		{"GBK", []byte{0xa8, 0xbc}, []byte{0xee, 0x9f, 0x87}},
		{"GB18030", []byte{0x80}, []byte{0xef, 0xbf, 0xbd}},
		{"MS_Kanji", []byte{0x81, 0x60}, []byte{0xe3, 0x80, 0x9c}},
		{"EUC-JP", []byte{0xa1, 0xc1}, []byte{0xe3, 0x80, 0x9c}},
		{"Shift_JIS", []byte{0x81, 0xff}, []byte{0xef, 0xbf, 0xbd}},
		{"EUC-KR", []byte{0x81, 0x41}, []byte{0xef, 0xbf, 0xbd, 0x41}},
		{"Big5", []byte{0xfa, 0x40}, []byte{0xef, 0xbf, 0xbd, 0x40}},
		{"TIS-620", []byte{0x80}, []byte{0xef, 0xbf, 0xbd}},
		{"cp932", []byte{0x80}, []byte{0xc2, 0xa2}},
		{"ISO-2022-JP", []byte{0x41, 0x42}, []byte{0x41, 0x42}},
	} {
		payload := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, string(cc.rawInput))
		assertExtraDataBytes("P2-R16-03 "+cc.charset, "application/json; charset="+cc.charset, payload, cc.wantUTF8)
	}
	for _, badAlias := range []string{"UTF_8", "ISO_8859-11", "ISO8859-11", "latin7", "ISO8859-16", "x-big5"} {
		recBad, outBad := postWithCT("/wallet/triggerconstantcontract", "application/json; charset="+badAlias, eAcuteTemplate)
		assertOtherErrExact("P2-R16-03 unsupported alias "+badAlias, recBad, outBad, false,
			"class java.io.UnsupportedEncodingException : "+badAlias)
	}
	// UTF-32LE adjacent surrogate pair: 3dd80000 00de0000 -> U+1F600 (f09f9880).
	encodeUTF32LE := func(s string) []byte {
		out := make([]byte, 0, len(s)*4)
		for _, r := range s {
			u := uint32(r)
			out = append(out, byte(u), byte(u>>8), byte(u>>16), byte(u>>24))
		}
		return out
	}
	utf32Prefix := encodeUTF32LE(fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"`, ownerB58))
	utf32Suffix := encodeUTF32LE(`"}`)
	utf32Body := make([]byte, 0, len(utf32Prefix)+8+len(utf32Suffix))
	utf32Body = append(utf32Body, utf32Prefix...)
	utf32Body = append(utf32Body, 0x3d, 0xd8, 0x00, 0x00, 0x00, 0xde, 0x00, 0x00)
	utf32Body = append(utf32Body, utf32Suffix...)
	assertExtraDataBytes("P2-R16-03 UTF-32LE adjacent surrogate pair -> f09f9880",
		"application/json; charset=UTF-32LE", string(utf32Body), []byte{0xf0, 0x9f, 0x98, 0x80})

	// P2-R16-04: Jackson _parseNumber2 vs _parseFloat 1,000-digit boundary:
	//   - "01." + 1000*'0' -> accepted ("1", 0x31);
	//   - "1."  + 1000*'0' -> rejected (Pass-1 INVALID JSON body);
	//   - "01." + 1001*'0' -> rejected (Pass-1 INVALID JSON body).
	nLeadZero1000 := "01." + strings.Repeat("0", 1000)
	nNoLeadZero1000 := "1." + strings.Repeat("0", 1000)
	nLeadZero1001 := "01." + strings.Repeat("0", 1001)
	assertExtraDataBytes("P2-R16-04 01.+1000 zeros accepted as 1", "application/json; charset=UTF-8",
		fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, nLeadZero1000),
		[]byte("1"))
	for _, rej := range []struct {
		name string
		num  string
	}{
		{"1.+1000_zeros_rejected", nNoLeadZero1000},
		{"01.+1001_zeros_rejected", nLeadZero1001},
	} {
		recRej, outRej := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
			fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":%s\n}", ownerB58, rej.num))
		assertOtherErrExact("P2-R16-04 "+rej.name, recRej, outRej, false,
			"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	}

	// P3-R16-01:
	//   (a) ServerOptions{MaxRequestSize: math.MaxInt} MUST NOT overflow or panic on normal POST.
	srvMaxInt := tronapi.NewServerWithOptions(stub, 0, tronapi.ServerOptions{MaxRequestSize: math.MaxInt})
	recMaxInt := httptest.NewRecorder()
	reqMaxInt := httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(`{}`))
	reqMaxInt.Header.Set("Content-Type", "application/json; charset=UTF-8")
	srvMaxInt.Handler().ServeHTTP(recMaxInt, reqMaxInt)
	var outMaxInt map[string]any
	_ = json.Unmarshal(recMaxInt.Body.Bytes(), &outMaxInt)
	assertOtherErrExact("P3-R16-01 MaxRequestSize=math.MaxInt normal POST", recMaxInt, outMaxInt, false,
		"class java.security.InvalidParameterException : owner_address isn't set.")

	//   (b) Contiguous 600-byte single chunk on srv128 MUST report exact received-content count "600>128" (not 512>128).
	sendChunkedCustom := func(path, ct, payload string) (int, string, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, ts128.URL+path, io.NopCloser(strings.NewReader(payload)))
		if err != nil {
			t.Fatalf("NewRequest(%s): %v", path, err)
		}
		req.ContentLength = -1
		if ct != "" {
			req.Header.Set("Content-Type", ct)
		}
		resp, err := ts128.Client().Do(req)
		if err != nil {
			t.Fatalf("Do chunked(%s): %v", path, err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll chunked(%s): %v", path, err)
		}
		return resp.StatusCode, resp.Header.Get("Content-Type"), b
	}
	body600 := `{"x":"` + strings.Repeat("a", 592) + `"}`
	if len(body600) != 600 {
		t.Fatalf("P3-R16-01 fixture len(body600) = %d, want 600", len(body600))
	}
	for _, trigEP := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
		code, ct, rawResp := sendChunkedCustom(trigEP, "application/json; charset=UTF-8", body600)
		var out map[string]any
		_ = json.Unmarshal(rawResp, &out)
		assertOtherErrExact("P3-R16-01 chunked 600B "+trigEP, &httptest.ResponseRecorder{Code: code}, out, false,
			"class org.eclipse.jetty.http.BadMessageException : 413: Request body is too large: 600>128")
		if ct != "application/json;charset=utf-8" {
			t.Fatalf("P3-R16-01 %s ct=%q, want application/json;charset=utf-8", trigEP, ct)
		}
		assertSingleTrailingLF("P3-R16-01 "+trigEP, string(rawResp))
	}

	// P3-R16-02: Unsupported charset beats chunked size limit; fixed Content-Length still returns 413 HTML.
	for _, trigEP := range []string{"/wallet/triggerconstantcontract", "/wallet/triggersmartcontract", "/wallet/estimateenergy"} {
		code, ct, rawResp := sendChunkedCustom(trigEP, "application/json; charset=ms1252", body129)
		var out map[string]any
		_ = json.Unmarshal(rawResp, &out)
		assertOtherErrExact("P3-R16-02 chunked 129B ms1252 "+trigEP, &httptest.ResponseRecorder{Code: code}, out, false,
			"class java.io.UnsupportedEncodingException : ms1252")
		if ct != "application/json;charset=utf-8" {
			t.Fatalf("P3-R16-02 %s ct=%q, want application/json;charset=utf-8", trigEP, ct)
		}
		assertSingleTrailingLF("P3-R16-02 "+trigEP, string(rawResp))
	}
	for _, procEP := range []string{"/wallet/proposalcreate", "/wallet/unfreezeasset"} {
		code, ct, rawResp := sendChunkedCustom(procEP, "application/json; charset=ms1252", body129)
		var out map[string]any
		_ = json.Unmarshal(rawResp, &out)
		if code != 200 || out["Error"] != "unsupported charset in Content-Type" || ct != "application/json;charset=utf-8" {
			t.Fatalf("P3-R16-02 chunked 129B ms1252 %s = (code=%d, ct=%q, body=%q), want 200 unsupported charset",
				procEP, code, ct, rawResp)
		}
		assertSingleTrailingLF("P3-R16-02 "+procEP, string(rawResp))
	}
	recFixedMS1252 := httptest.NewRecorder()
	reqFixedMS1252 := httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(body129))
	reqFixedMS1252.Header.Set("Content-Type", "application/json; charset=ms1252")
	srv128.Handler().ServeHTTP(recFixedMS1252, reqFixedMS1252)
	if recFixedMS1252.Code != http.StatusRequestEntityTooLarge ||
		recFixedMS1252.Header().Get("Content-Type") != "text/html;charset=iso-8859-1" ||
		recFixedMS1252.Body.String() != "<h1>Bad Message 413</h1><pre>reason: Payload Too Large</pre>" {
		t.Fatalf("P3-R16-02 fixed-length 129B ms1252 = (status=%d, ct=%q, body=%q), want pre-dispatch 413 HTML",
			recFixedMS1252.Code, recFixedMS1252.Header().Get("Content-Type"), recFixedMS1252.Body.String())
	}

	// P3-R16-03: All 7 wallet endpoints return HTTP 200 {"Error":"body size is too big, the limit is 128"}\n
	// on chunked 129B payload, and /wallet/getblock enforces decoded UTF-8 size & charset validation.
	for _, walletEP := range []string{
		"/wallet/getblock",
		"/wallet/broadcasttransaction",
		"/wallet/broadcasthex",
		"/wallet/getsignweight",
		"/wallet/getapprovedlist",
		"/wallet/createCommonTransaction",
		"/wallet/getaccount",
	} {
		code, ct, rawResp := sendChunkedCustom(walletEP, "application/json", body129)
		var out map[string]any
		_ = json.Unmarshal(rawResp, &out)
		if code != 200 || out["Error"] != "body size is too big, the limit is 128" || ct != "application/json;charset=utf-8" {
			t.Fatalf("P3-R16-03 chunked 129B %s = (code=%d, ct=%q, body=%q), want 200 body size is too big",
				walletEP, code, ct, rawResp)
		}
		assertSingleTrailingLF("P3-R16-03 chunked "+walletEP, string(rawResp))
	}
	latin1GetBlock := `{"id_or_num":"2","x":"` + strings.Repeat(string([]byte{0xe9}), 60) + `"}`
	if len(latin1GetBlock) != 84 {
		t.Fatalf("P3-R16-03 fixture len(latin1GetBlock) = %d, want 84", len(latin1GetBlock))
	}
	recGBLatin1 := httptest.NewRecorder()
	reqGBLatin1 := httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(latin1GetBlock))
	reqGBLatin1.Header.Set("Content-Type", "application/json; charset=ISO-8859-1")
	srv128.Handler().ServeHTTP(recGBLatin1, reqGBLatin1)
	var outGBLatin1 map[string]any
	_ = json.Unmarshal(recGBLatin1.Body.Bytes(), &outGBLatin1)
	if recGBLatin1.Code != 200 || outGBLatin1["Error"] != "body size is too big, the limit is 128" ||
		recGBLatin1.Header().Get("Content-Type") != "application/json;charset=utf-8" {
		t.Fatalf("P3-R16-03 /wallet/getblock ISO-8859-1 84B->144B = (code=%d, ct=%q, body=%q), want body size is too big",
			recGBLatin1.Code, recGBLatin1.Header().Get("Content-Type"), recGBLatin1.Body.String())
	}
	assertSingleTrailingLF("P3-R16-03 getblock decoded size", recGBLatin1.Body.String())

	recGBMS1252 := httptest.NewRecorder()
	reqGBMS1252 := httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(`{}`))
	reqGBMS1252.Header.Set("Content-Type", "application/json; charset=ms1252")
	srv128.Handler().ServeHTTP(recGBMS1252, reqGBMS1252)
	var outGBMS1252 map[string]any
	_ = json.Unmarshal(recGBMS1252.Body.Bytes(), &outGBMS1252)
	if recGBMS1252.Code != 200 || outGBMS1252["Error"] != "unsupported charset in Content-Type" ||
		recGBMS1252.Header().Get("Content-Type") != "application/json;charset=utf-8" {
		t.Fatalf("P3-R16-03 /wallet/getblock ms1252 = (code=%d, ct=%q, body=%q), want unsupported charset",
			recGBMS1252.Code, recGBMS1252.Header().Get("Content-Type"), recGBMS1252.Body.String())
	}
	assertSingleTrailingLF("P3-R16-03 getblock ms1252", recGBMS1252.Body.String())

	// P3-R16-04: Known Content-Length > MaxRequestSize rejects with Jetty HTML 413 OUTSIDE rate limiting.
	rlCfg := ratelimit.DefaultConfig()
	rlCfg.APINonBlocking = true
	rlCfg.HTTPRules = []ratelimit.Rule{
		{Component: "TriggerConstantContractServlet", Strategy: ratelimit.AdapterGlobalPreemptible, ParamString: "permit=1"},
	}
	rlMgr, err := ratelimit.NewManager(rlCfg)
	if err != nil {
		t.Fatalf("P3-R16-04 ratelimit.NewManager: %v", err)
	}
	relPermit, _, okPermit := rlMgr.AcquireHTTP(context.Background(), "/wallet/triggerconstantcontract", "10.0.0.1")
	if !okPermit || relPermit == nil {
		t.Fatal("P3-R16-04 failed to acquire single TriggerConstantContractServlet permit")
	}
	defer relPermit()
	srvRL128 := tronapi.NewServerWithOptions(stub, 0, tronapi.ServerOptions{
		MaxRequestSize: 128,
		RateLimiter:    rlMgr,
	})
	// Control: small request while permit is held IS rejected by rate limiter.
	recRLSmall := httptest.NewRecorder()
	reqRLSmall := httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(`{}`))
	reqRLSmall.Header.Set("Content-Type", "application/json; charset=UTF-8")
	srvRL128.Handler().ServeHTTP(recRLSmall, reqRLSmall)
	if recRLSmall.Code != http.StatusOK || !strings.Contains(recRLSmall.Body.String(), "lack of computing resources") {
		t.Fatalf("P3-R16-04 rate-limited control = (%d, %q), want HTTP 200 lack of computing resources",
			recRLSmall.Code, recRLSmall.Body.String())
	}
	// Fixed-length 129B request MUST be rejected with HTML 413 BEFORE rate limiting!
	recRLOver := httptest.NewRecorder()
	reqRLOver := httptest.NewRequest(http.MethodPost, "/wallet/triggerconstantcontract", strings.NewReader(body129))
	reqRLOver.Header.Set("Content-Type", "application/json; charset=UTF-8")
	srvRL128.Handler().ServeHTTP(recRLOver, reqRLOver)
	if recRLOver.Code != http.StatusRequestEntityTooLarge ||
		recRLOver.Header().Get("Content-Type") != "text/html;charset=iso-8859-1" ||
		recRLOver.Body.String() != "<h1>Bad Message 413</h1><pre>reason: Payload Too Large</pre>" {
		t.Fatalf("P3-R16-04 fixed-length 129B under held permit = (status=%d, ct=%q, body=%q), want 413 HTML before rate limiter",
			recRLOver.Code, recRLOver.Header().Get("Content-Type"), recRLOver.Body.String())
	}

	// P3-R16-05: Mixed control-character + Unicode whitespace (0c e2 80 83) emits Jackson's exact
	// CTRL-CHAR diagnostic at line 1, column 2.
	recCtrlWS, outCtrlWS := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
		string([]byte{0x0c, 0xe2, 0x80, 0x83}))
	assertOtherErrExact("P3-R16-05 form-feed + U+2003", recCtrlWS, outCtrlWS, false,
		"class org.tron.json.JSONException : Illegal character ((CTRL-CHAR, code 12)): only regular white space (\\r, \\n, \\t) is allowed between tokens\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 1, column: 2]")

	// P3-R16-06 (§5.2 tightened):
	//   (a) Top-level "visible":false present on successful builder responses (/wallet/unfreezeasset, /wallet/proposalcreate),
	//       with DISTINCT endpoint-specific transaction fixtures asserting builder invocation, contract type, and tx fields!
	const ownerHexAddr = "411111111111111111111111111111111111111111"
	ownerAddrBytes, _ := hex.DecodeString(ownerHexAddr)
	unfreezeAny, _ := anypb.New(&contractpb.UnfreezeAssetContract{OwnerAddress: ownerAddrBytes})
	unfreezeAny.TypeUrl = "type.googleapis.com/protocol.UnfreezeAssetContract"
	stub.contractTxByBuilder = &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 1700000000001,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_UnfreezeAssetContract,
				Parameter: unfreezeAny,
			}},
		},
	}
	proposalAny, _ := anypb.New(&contractpb.ProposalCreateContract{
		OwnerAddress: ownerAddrBytes,
		Parameters:   map[int64]int64{0: 100000},
	})
	proposalAny.TypeUrl = "type.googleapis.com/protocol.ProposalCreateContract"
	stub.proposalTxByBuilder = &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: 1700000000002,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_ProposalCreateContract,
				Parameter: proposalAny,
			}},
		},
	}
	stub.contractBuildCalls = 0
	recUnfVis, outUnfVis := postWithCT("/wallet/unfreezeasset", "application/json; charset=UTF-8",
		fmt.Sprintf(`{"owner_address":"%s"}`, ownerHexAddr))
	unfRawData, okUnfRaw := outUnfVis["raw_data"].(map[string]any)
	var unfContracts []any
	if okUnfRaw {
		unfContracts, _ = unfRawData["contract"].([]any)
	}
	var unfFirstType any
	if len(unfContracts) == 1 {
		if first, ok := unfContracts[0].(map[string]any); ok {
			unfFirstType = first["type"]
		}
	}
	if v, hasVis := outUnfVis["visible"]; recUnfVis.Code != 200 || !hasVis || v != false ||
		stub.contractBuildCalls != 1 || outUnfVis["txID"] == nil || outUnfVis["raw_data_hex"] == nil ||
		len(unfContracts) != 1 || unfFirstType != "UnfreezeAssetContract" {
		t.Fatalf("P3-R16-06 /wallet/unfreezeasset visible=false = (code=%d, calls=%d, hasVis=%v, val=%v, out=%+v), want 1 UnfreezeAssetContract build + visible=false",
			recUnfVis.Code, stub.contractBuildCalls, hasVis, v, outUnfVis)
	}
	stub.proposalBuildCalls = 0
	recPropVis, outPropVis := postWithCT("/wallet/proposalcreate", "application/json; charset=UTF-8",
		fmt.Sprintf(`{"owner_address":"%s","parameters":[{"key":0,"value":100000}]}`, ownerHexAddr))
	propRawData, okPropRaw := outPropVis["raw_data"].(map[string]any)
	var propContracts []any
	if okPropRaw {
		propContracts, _ = propRawData["contract"].([]any)
	}
	var propFirstType any
	if len(propContracts) == 1 {
		if first, ok := propContracts[0].(map[string]any); ok {
			propFirstType = first["type"]
		}
	}
	if v, hasVis := outPropVis["visible"]; recPropVis.Code != 200 || !hasVis || v != false ||
		stub.proposalBuildCalls != 1 || outPropVis["txID"] == nil || outPropVis["raw_data_hex"] == nil ||
		len(propContracts) != 1 || propFirstType != "ProposalCreateContract" {
		t.Fatalf("P3-R16-06 /wallet/proposalcreate visible=false = (code=%d, calls=%d, hasVis=%v, val=%v, out=%+v), want 1 ProposalCreateContract build + visible=false",
			recPropVis.Code, stub.proposalBuildCalls, hasVis, v, outPropVis)
	}
	//   (b) Bodyless GET on all 5 POST servlets returns HTTP 200 empty body with application/json;charset=utf-8.
	for _, getEP := range []string{
		"/wallet/triggerconstantcontract",
		"/wallet/triggersmartcontract",
		"/wallet/estimateenergy",
		"/wallet/proposalcreate",
		"/wallet/unfreezeasset",
	} {
		recG := httptest.NewRecorder()
		reqG := httptest.NewRequest(http.MethodGet, getEP, nil)
		mux.ServeHTTP(recG, reqG)
		if recG.Code != http.StatusOK || recG.Body.Len() != 0 || recG.Header().Get("Content-Type") != "application/json;charset=utf-8" {
			t.Fatalf("P3-R16-06 GET %s = (code=%d, ct=%q, body=%q), want 200 empty body with utf-8 json",
				getEP, recG.Code, recG.Header().Get("Content-Type"), recG.Body.String())
		}
	}
	//   (c) POST [] to /wallet/getblock returns HTTP 200 {"Error":"INVALID JSON body"}\n with utf-8 content type.
	recGBArray := httptest.NewRecorder()
	reqGBArray := httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(`[]`))
	reqGBArray.Header.Set("Content-Type", "application/json; charset=UTF-8")
	mux.ServeHTTP(recGBArray, reqGBArray)
	if recGBArray.Code != http.StatusOK ||
		recGBArray.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
		recGBArray.Body.String() != "{\"Error\":\"INVALID JSON body\"}\n" {
		t.Fatalf("P3-R16-06 POST [] /wallet/getblock = (code=%d, ct=%q, body=%q), want exact INVALID JSON body + LF",
			recGBArray.Code, recGBArray.Header().Get("Content-Type"), recGBArray.Body.String())
	}
	//   (d) POST {} to /wallet/estimateenergy emits Java JsonFormat spacing (": " after field names, "," between siblings).
	recEstLit := httptest.NewRecorder()
	reqEstLit := httptest.NewRequest(http.MethodPost, "/wallet/estimateenergy", strings.NewReader(`{}`))
	reqEstLit.Header.Set("Content-Type", "application/json; charset=UTF-8")
	mux.ServeHTTP(recEstLit, reqEstLit)
	wantEstErrHex := hex.EncodeToString([]byte("class java.security.InvalidParameterException : owner_address isn't set."))
	wantEstLit := fmt.Sprintf("{\"result\": {\"code\": \"OTHER_ERROR\",\"message\": %q}}\n", wantEstErrHex)
	if recEstLit.Code != http.StatusOK ||
		recEstLit.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
		recEstLit.Body.String() != wantEstLit {
		t.Fatalf("P3-R16-06 POST {} /wallet/estimateenergy = (code=%d, ct=%q, body=%q), want exact %q",
			recEstLit.Code, recEstLit.Header().Get("Content-Type"), recEstLit.Body.String(), wantEstLit)
	}

	// 7o. Round-18 regressions (P2-R17-02..07, P3-R17-01..04):
	// P2-R17-02: Remaining Java 17 charset mappings (including escaped ISO-2022-JP & GB18030 malformed 4-byte)
	// and exact Corretto 17 alias accept/reject parity.
	for _, cc := range []struct {
		name     string
		charset  string
		rawInput []byte
		wantUTF8 []byte
	}{
		{"GB2312_a1a4", "GB2312", []byte{0xa1, 0xa4}, []byte{0xe3, 0x83, 0xbb}},
		{"GB2312_a1aa", "GB2312", []byte{0xa1, 0xaa}, []byte{0xe2, 0x80, 0x95}},
		{"GB2312_a2e3", "GB2312", []byte{0xa2, 0xe3}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd}},
		{"GB18030_a8bc", "GB18030", []byte{0xa8, 0xbc}, []byte{0xe1, 0xb8, 0xbf}},
		{"GB18030_malformed_81308030", "GB18030", []byte{0x81, 0x30, 0x80, 0x30}, []byte{0xef, 0xbf, 0xbd, 0x30}},
		{"cp932_8160", "cp932", []byte{0x81, 0x60}, []byte{0xe3, 0x80, 0x9c}},
		{"EUC-JP_ada1", "EUC-JP", []byte{0xad, 0xa1}, []byte{0xef, 0xbf, 0xbd}},
		{"ISO-2022-JP_escaped_2141", "ISO-2022-JP", []byte{0x1b, 0x24, 0x42, 0x21, 0x41, 0x1b, 0x28, 0x42}, []byte{0xe3, 0x80, 0x9c}},
		{"Big5_a145", "Big5", []byte{0xa1, 0x45}, []byte{0xe2, 0x80, 0xa2}},
		{"Big5-HKSCS_a145", "Big5-HKSCS", []byte{0xa1, 0x45}, []byte{0xe2, 0x80, 0xa2}},
		{"cp949_80", "cp949", []byte{0x80}, []byte{0xc2, 0xa2}},
		{"IBM437_80", "IBM437", []byte{0x80}, []byte{0xc3, 0x87}},
		{"CESU-8_surrogate_pair", "CESU-8", []byte{0xed, 0xa0, 0xbd, 0xed, 0xb8, 0x80}, []byte{0xf0, 0x9f, 0x98, 0x80}},
	} {
		payload := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, string(cc.rawInput))
		assertExtraDataBytes("P2-R17-02 "+cc.name, "application/json; charset="+cc.charset, payload, cc.wantUTF8)
	}
	for _, rejLabel := range []string{
		"ISO_8859_2", "ISO_8859_3", "ISO_8859_4", "ISO_8859_5", "ISO_8859_6",
		"ISO_8859_7", "ISO_8859_8", "ISO_8859_9", "ISO_8859_15", "ISO-8859-16:2001",
	} {
		recRej, outRej := postWithCT("/wallet/triggerconstantcontract", fmt.Sprintf(`application/json; charset=%q`, rejLabel), `{}`)
		assertOtherErrExact("P2-R17-02 rejected alias "+rejLabel, recRej, outRej, false,
			"class java.io.UnsupportedEncodingException : "+rejLabel)
	}
	for _, accLabel := range []string{
		"cp949", "IBM437", "CESU-8", "Big5-HKSCS", "ISO_8859-2:1987", "ISO_8859-16:2001",
	} {
		recAcc, outAcc := postWithCT("/wallet/triggerconstantcontract", fmt.Sprintf(`application/json; charset=%q`, accLabel), `{}`)
		assertOtherErrExact("P2-R17-02 accepted alias "+accLabel, recAcc, outAcc, false,
			"class java.security.InvalidParameterException : owner_address isn't set.")
	}

	// P2-R17-03: Jackson >0x8000 StringReader + 4,000-char buffer refill fallback (_parseNumber2):
	//   - 0 leading spaces + 1.<1000 zeros> -> rejected
	//   - 35,000 leading spaces + 1.<1000 zeros> -> accepted ("1", 0x31)
	//   - 36,000 leading spaces + 1.<1000 zeros> -> rejected
	jacksonPadBody := func(spaces int) string {
		return strings.Repeat(" ", spaces) +
			fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":1.%s\n}",
				ownerB58, strings.Repeat("0", 1000))
	}
	assertExtraDataBytes("P2-R17-03 35000 leading spaces crosses 4000-char boundary -> 1",
		"application/json; charset=UTF-8", jacksonPadBody(35000), []byte("1"))
	for _, padRej := range []int{0, 36000} {
		recPad, outPad := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", jacksonPadBody(padRej))
		assertOtherErrExact(fmt.Sprintf("P2-R17-03 %d leading spaces rejected", padRej), recPad, outPad, false,
			"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	}

	// P2-R17-04: /wallet/broadcasthex MUST NOT enforce Util.checkBodySize on decoded UTF-8 expansion
	// (89B ISO-8859-1 -> 149B UTF-8 at MaxRequestSize=128 reaches BroadcastTransaction!),
	// while transport-level chunked 129B still returns body size error.
	stub.lastBroadcastTx = nil
	latin1BH := `{"transaction":"0a00","x":"` + strings.Repeat(string([]byte{0xe9}), 60) + `"}`
	if len(latin1BH) != 89 {
		t.Fatalf("P2-R17-04 fixture len(latin1BH) = %d, want 89", len(latin1BH))
	}
	recBHLatin1 := httptest.NewRecorder()
	reqBHLatin1 := httptest.NewRequest(http.MethodPost, "/wallet/broadcasthex", strings.NewReader(latin1BH))
	reqBHLatin1.Header.Set("Content-Type", "application/json; charset=ISO-8859-1")
	srv128.Handler().ServeHTTP(recBHLatin1, reqBHLatin1)
	var outBHLatin1 map[string]any
	_ = json.Unmarshal(recBHLatin1.Body.Bytes(), &outBHLatin1)
	if recBHLatin1.Code != http.StatusOK || outBHLatin1["result"] != true || stub.lastBroadcastTx == nil {
		t.Fatalf("P2-R17-04 /wallet/broadcasthex 89B ISO-8859-1->149B UTF-8 = (code=%d, body=%q, broadcasted=%v), want 200 result=true reaching backend",
			recBHLatin1.Code, recBHLatin1.Body.String(), stub.lastBroadcastTx != nil)
	}
	assertSingleTrailingLF("P2-R17-04 broadcasthex latin1", recBHLatin1.Body.String())

	// P2-R17-05: Structured raw_data required and prioritized over raw_data_hex across
	// /wallet/broadcasttransaction, /wallet/getsignweight, /wallet/getapprovedlist.
	const conflictTxJSON = `{"raw_data":{"contract":[],"timestamp":2},"raw_data_hex":"7001"}`
	const hexOnlyTxJSON = `{"raw_data_hex":"7001"}`
	wantTS2Sum := sha256.Sum256([]byte{0x70, 0x02})
	wantTS2ID := hex.EncodeToString(wantTS2Sum[:])
	if !strings.HasPrefix(wantTS2ID, "a10e1d8b32f98c84") {
		t.Fatalf("sanity: sha256(7002) = %s, want prefix a10e1d8b32f98c84", wantTS2ID)
	}
	stub.lastBroadcastTx = nil
	recBCConf, outBCConf := postWithCT("/wallet/broadcasttransaction", "application/json", conflictTxJSON)
	if recBCConf.Code != 200 || outBCConf["result"] != true || outBCConf["txid"] != wantTS2ID {
		t.Fatalf("P2-R17-05 /wallet/broadcasttransaction conflict = (%d, %+v), want txid=%s", recBCConf.Code, outBCConf, wantTS2ID)
	}
	if _, hasCode := outBCConf["code"]; hasCode {
		t.Fatalf("P3-R17-04 /wallet/broadcasttransaction success must omit code: %+v", outBCConf)
	}
	if _, hasMsg := outBCConf["message"]; hasMsg {
		t.Fatalf("P3-R17-04 /wallet/broadcasttransaction success must omit message: %+v", outBCConf)
	}
	gotConfRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData())
	if !bytes.Equal(gotConfRaw, []byte{0x70, 0x02}) {
		t.Fatalf("P2-R17-05 broadcast selected raw bytes = %x, want 7002", gotConfRaw)
	}
	for _, signEP := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
		recSC, outSC := postWithCT(signEP, "application/json", conflictTxJSON)
		txExt, okTxExt := outSC["transaction"].(map[string]any)
		var innerTx map[string]any
		if okTxExt {
			innerTx, _ = txExt["transaction"].(map[string]any)
		}
		if recSC.Code != 200 || innerTx == nil || innerTx["txID"] != wantTS2ID || innerTx["raw_data_hex"] != "7002" {
			t.Fatalf("P2-R17-05 %s conflict = (%d, %+v), want txID=%s raw_data_hex=7002", signEP, recSC.Code, outSC, wantTS2ID)
		}
	}
	for _, txEP := range []string{"/wallet/broadcasttransaction", "/wallet/getsignweight", "/wallet/getapprovedlist"} {
		recMiss, outMiss := postWithCT(txEP, "application/json", hexOnlyTxJSON)
		if recMiss.Code != 200 || outMiss["Error"] != "Field 'raw_data' is missing" ||
			recMiss.Header().Get("Content-Type") != "application/json;charset=utf-8" {
			t.Fatalf("P2-R17-05 %s hex-only = (code=%d, ct=%q, body=%q), want Field 'raw_data' is missing",
				txEP, recMiss.Code, recMiss.Header().Get("Content-Type"), recMiss.Body.String())
		}
		assertSingleTrailingLF("P2-R17-05 "+txEP, recMiss.Body.String())
	}

	// P2-R17-06: /wallet/getaccount POST body overrides query param and supports form-urlencoded.
	const addr11Hex = "411111111111111111111111111111111111111111"
	const addr22Hex = "412222222222222222222222222222222222222222"
	addr11Bytes, _ := hex.DecodeString(addr11Hex)
	wantAddr11 := common.BytesToAddress(addr11Bytes)
	stub.lastGetAccountAddr = common.Address{}
	recGAOverride := httptest.NewRecorder()
	reqGAOverride := httptest.NewRequest(http.MethodPost, "/wallet/getaccount?address="+addr22Hex,
		strings.NewReader(`{"address":"`+addr11Hex+`"}`))
	reqGAOverride.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(recGAOverride, reqGAOverride)
	if recGAOverride.Code != 200 || stub.lastGetAccountAddr != wantAddr11 {
		t.Fatalf("P2-R17-06 POST /wallet/getaccount body override = (code=%d, queried=%s), want %s",
			recGAOverride.Code, stub.lastGetAccountAddr.Hex(), wantAddr11.Hex())
	}
	stub.lastGetAccountAddr = common.Address{}
	recGAForm := httptest.NewRecorder()
	reqGAForm := httptest.NewRequest(http.MethodPost, "/wallet/getaccount",
		strings.NewReader("address="+addr11Hex))
	reqGAForm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	mux.ServeHTTP(recGAForm, reqGAForm)
	if recGAForm.Code != 200 || stub.lastGetAccountAddr != wantAddr11 {
		t.Fatalf("P2-R17-06 POST /wallet/getaccount form-urlencoded = (code=%d, queried=%s, body=%q), want 200 + %s",
			recGAForm.Code, stub.lastGetAccountAddr.Hex(), recGAForm.Body.String(), wantAddr11.Hex())
	}

	// P2-R17-07 (HTTP) & P3-R17-03 (absent block): /wallet/getblock selector parity (head=11, block 2 available).
	blk2 := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2}}})
	blk11 := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 11}}})
	savedCurBlock := stub.curBlock
	stub.curBlock = blk11
	stub.blocksByNum = map[uint64]*types.Block{2: blk2, 11: blk11}
	defer func() {
		stub.curBlock = savedCurBlock
		stub.blocksByNum = nil
	}()
	blockNumOf := func(out map[string]any) float64 {
		hdr, _ := out["block_header"].(map[string]any)
		raw, _ := hdr["raw_data"].(map[string]any)
		n, _ := raw["number"].(float64)
		return n
	}
	recGBForm, outGBForm := postWithCT("/wallet/getblock", "application/x-www-form-urlencoded", "id_or_num=2")
	if recGBForm.Code != 200 || blockNumOf(outGBForm) != 2 {
		t.Fatalf("P2-R17-07 form id_or_num=2 = (%d, %+v), want block 2", recGBForm.Code, outGBForm)
	}
	recGBUpper, outGBUpper := postWithCT("/wallet/getblock", "application/json", `{"ID_OR_NUM":"2"}`)
	if recGBUpper.Code != 200 || blockNumOf(outGBUpper) != 11 {
		t.Fatalf("P2-R17-07 uppercase ID_OR_NUM = (%d, %+v), want head block 11", recGBUpper.Code, outGBUpper)
	}
	recGBNull, outGBNull := postWithCT("/wallet/getblock", "application/json", `null`)
	if recGBNull.Code != 200 || outGBNull["Error"] != "INVALID JSON body" || recGBNull.Header().Get("Content-Type") != "application/json;charset=utf-8" {
		t.Fatalf("P2-R17-07 null = (%d, ct=%q, %+v), want INVALID JSON body", recGBNull.Code, recGBNull.Header().Get("Content-Type"), outGBNull)
	}
	assertSingleTrailingLF("P2-R17-07 getblock null", recGBNull.Body.String())
	recGBNumType, outGBNumType := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":2}`)
	if recGBNumType.Code != 200 || outGBNumType["Error"] != "1:14: Expected string." {
		t.Fatalf("P2-R17-07 non-string id_or_num = (%d, %+v), want '1:14: Expected string.'", recGBNumType.Code, outGBNumType)
	}
	for _, badAlias := range []string{"latest", "earliest"} {
		recAlias, outAlias := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":"`+badAlias+`"}`)
		if recAlias.Code != 200 || outAlias["Error"] != "id must be legal block hash." {
			t.Fatalf("P2-R17-07 %s = (%d, %+v), want 'id must be legal block hash.'", badAlias, recAlias.Code, outAlias)
		}
	}
	recGBPlus11, outGBPlus11 := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":"+11"}`)
	if recGBPlus11.Code != 200 || blockNumOf(outGBPlus11) != 11 {
		t.Fatalf("P2-R17-07 +11 = (%d, %+v), want block 11", recGBPlus11.Code, outGBPlus11)
	}
	// P3-R17-03: absent block returns "{}\n" with application/json;charset=utf-8.
	recGBAbsent := httptest.NewRecorder()
	reqGBAbsent := httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(`{"id_or_num":"999"}`))
	reqGBAbsent.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(recGBAbsent, reqGBAbsent)
	if recGBAbsent.Code != 200 || recGBAbsent.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
		recGBAbsent.Body.String() != "{}\n" {
		t.Fatalf("P3-R17-03 absent /wallet/getblock = (code=%d, ct=%q, body=%q), want 200 utf-8 '{}\\n'",
			recGBAbsent.Code, recGBAbsent.Header().Get("Content-Type"), recGBAbsent.Body.String())
	}

	// P3-R17-01: Multi-chunk buffered wire input (81\r\n<129B>\r\n3\r\n   \r\n0\r\n\r\n) over real Server.Start()
	// TCP listener MUST report exact chunk-1 received count "129>128" (NOT aggregated "132>128"),
	// while single contiguous 600B chunk still reports "600>128".
	tcpSrv128 := tronapi.NewServerWithOptions(stub, 0, tronapi.ServerOptions{MaxRequestSize: 128})
	if err := tcpSrv128.Start(); err != nil {
		t.Fatalf("P3-R17-01 tcpSrv128.Start: %v", err)
	}
	defer func() { _ = tcpSrv128.Stop() }()
	sendRawHTTP := func(rawReq string) (int, string, []byte) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", tcpSrv128.ListenAddr(), 5*time.Second)
		if err != nil {
			t.Fatalf("P3-R17-01 net.Dial: %v", err)
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatalf("P3-R17-01 SetDeadline: %v", err)
		}
		if _, err := io.WriteString(conn, rawReq); err != nil {
			t.Fatalf("P3-R17-01 write raw HTTP: %v", err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("P3-R17-01 ReadResponse: %v", err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("P3-R17-01 ReadAll: %v", err)
		}
		return resp.StatusCode, resp.Header.Get("Content-Type"), b
	}
	twoChunkRawReq := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n" +
		"81\r\n" + body129 + "\r\n3\r\n   \r\n0\r\n\r\n"
	tcCode, tcCT, tcBody := sendRawHTTP(twoChunkRawReq)
	var tcOut map[string]any
	_ = json.Unmarshal(tcBody, &tcOut)
	assertOtherErrExact("P3-R17-01 two-chunk buffered 129+3 -> 129>128", &httptest.ResponseRecorder{Code: tcCode}, tcOut, false,
		"class org.eclipse.jetty.http.BadMessageException : 413: Request body is too large: 129>128")
	if tcCT != "application/json;charset=utf-8" {
		t.Fatalf("P3-R17-01 two-chunk ct=%q, want application/json;charset=utf-8", tcCT)
	}
	assertSingleTrailingLF("P3-R17-01 two-chunk", string(tcBody))

	oneChunk600Req := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n" +
		fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", len(body600), body600)
	ocCode, _, ocBody := sendRawHTTP(oneChunk600Req)
	var ocOut map[string]any
	_ = json.Unmarshal(ocBody, &ocOut)
	assertOtherErrExact("P3-R17-01 single-chunk 600B over TCP -> 600>128", &httptest.ResponseRecorder{Code: ocCode}, ocOut, false,
		"class org.eclipse.jetty.http.BadMessageException : 413: Request body is too large: 600>128")

	// P3-R17-02: /wallet/getblockbynum, /wallet/getblockbylimitnext, /wallet/getblockbylatestnum
	// return HTTP 200 {"Error":"body size is too big, the limit is 128"}\n on chunked 129B body.
	for _, blkEP := range []string{"/wallet/getblockbynum", "/wallet/getblockbylimitnext", "/wallet/getblockbylatestnum"} {
		code, ct, rawResp := sendChunkedCustom(blkEP, "application/json", body129)
		var out map[string]any
		_ = json.Unmarshal(rawResp, &out)
		if code != 200 || out["Error"] != "body size is too big, the limit is 128" || ct != "application/json;charset=utf-8" {
			t.Fatalf("P3-R17-02 chunked 129B %s = (code=%d, ct=%q, body=%q), want 200 body size is too big",
				blkEP, code, ct, rawResp)
		}
		assertSingleTrailingLF("P3-R17-02 "+blkEP, string(rawResp))
	}

	// P3-R17-03: POST [] across all 6 endpoints and trailing tokens "{} {}" on createCommonTransaction
	// emit HTTP 200, application/json;charset=utf-8, exact body "{\"Error\":\"INVALID JSON body\"}\n".
	for _, ep := range []string{
		"/wallet/getaccount",
		"/wallet/broadcasttransaction",
		"/wallet/broadcasthex",
		"/wallet/getsignweight",
		"/wallet/getapprovedlist",
		"/wallet/createCommonTransaction",
	} {
		recArr := httptest.NewRecorder()
		reqArr := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(`[]`))
		reqArr.Header.Set("Content-Type", "application/json")
		mux.ServeHTTP(recArr, reqArr)
		if recArr.Code != 200 || recArr.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
			recArr.Body.String() != "{\"Error\":\"INVALID JSON body\"}\n" {
			t.Fatalf("P3-R17-03 POST [] %s = (code=%d, ct=%q, body=%q), want exact INVALID JSON body + LF",
				ep, recArr.Code, recArr.Header().Get("Content-Type"), recArr.Body.String())
		}
	}
	recTrail := httptest.NewRecorder()
	reqTrail := httptest.NewRequest(http.MethodPost, "/wallet/createCommonTransaction", strings.NewReader(`{} {}`))
	reqTrail.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(recTrail, reqTrail)
	if recTrail.Code != 200 || recTrail.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
		recTrail.Body.String() != "{\"Error\":\"INVALID JSON body\"}\n" {
		t.Fatalf("P3-R17-03 POST '{} {}' createCommonTransaction = (code=%d, ct=%q, body=%q), want exact INVALID JSON body + LF",
			recTrail.Code, recTrail.Header().Get("Content-Type"), recTrail.Body.String())
	}

	// P3-R17-04: /wallet/broadcasthex odd-length hex padding ("a027002" -> "0a027002"),
	// JsonFormat.printToString(tx, true) nested transaction (no txID/raw_data_hex), and UTF-8 message ("bad").
	stub.lastBroadcastTx = nil
	recOddBH, outOddBH := postWithCT("/wallet/broadcasthex", "application/json", `{"transaction":"a027002"}`)
	if recOddBH.Code != 200 || outOddBH["result"] != true || outOddBH["txid"] != wantTS2ID || stub.lastBroadcastTx == nil {
		t.Fatalf("P3-R17-04 /wallet/broadcasthex odd hex = (%d, %+v), want result=true txid=%s", recOddBH.Code, outOddBH, wantTS2ID)
	}
	var nestedOdd map[string]any
	nestedOddStr, okNestedOdd := outOddBH["transaction"].(string)
	if !okNestedOdd {
		t.Fatalf("P3-R17-04 broadcasthex transaction field missing or non-string: %+v", outOddBH)
	}
	if err := json.Unmarshal([]byte(nestedOddStr), &nestedOdd); err != nil {
		t.Fatalf("P3-R17-04 nested transaction unmarshal: %v", err)
	}
	if _, hasTxID := nestedOdd["txID"]; hasTxID {
		t.Fatalf("P3-R17-04 broadcasthex nested transaction must omit txID: %+v", nestedOdd)
	}
	if _, hasRawHex := nestedOdd["raw_data_hex"]; hasRawHex {
		t.Fatalf("P3-R17-04 broadcasthex nested transaction must omit raw_data_hex: %+v", nestedOdd)
	}
	if rd, _ := nestedOdd["raw_data"].(map[string]any); rd["timestamp"] != float64(2) {
		t.Fatalf("P3-R17-04 broadcasthex nested raw_data = %+v, want timestamp=2", nestedOdd)
	}
	stub.validateErr = errors.New("bad")
	recBadBH, outBadBH := postWithCT("/wallet/broadcasthex", "application/json", `{"transaction":"0a027002"}`)
	stub.validateErr = nil
	if recBadBH.Code != 200 || outBadBH["result"] != false || outBadBH["message"] != "bad" {
		t.Fatalf("P3-R17-04 /wallet/broadcasthex error message = (%d, %+v), want UTF-8 'bad' (not hex)", recBadBH.Code, outBadBH)
	}

	// 7p. Round-19 regressions (P2-R18-02..07, P3-R18-01..05 + §5.2 tightenings):
	// P2-R18-02: All 13 Codex CJK/CESU-8/GB18030 byte-sequence diffs + cp949 Won sign + IBM/MS950 aliases.
	for _, cc := range []struct {
		name     string
		charset  string
		rawInput []byte
		wantUTF8 []byte
	}{
		{"GB18030_a8bf", "GB18030", []byte{0xa8, 0xbf}, []byte{0xc7, 0xb9}},                                     // U+01F9
		{"GB18030_fe50", "GB18030", []byte{0xfe, 0x50}, []byte{0xe2, 0xba, 0x81}},                               // U+2E81
		{"GB18030_8135f437", "GB18030", []byte{0x81, 0x35, 0xf4, 0x37}, []byte{0xee, 0x9f, 0x87}},               // U+E7C7
		{"cp932_81e6", "cp932", []byte{0x81, 0xe6}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd}},                 // U+FFFD U+FFFD
		{"windows-31j_8581", "windows-31j", []byte{0x85, 0x81}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd}},     // U+FFFD U+FFFD
		{"EUC-JP_a141", "EUC-JP", []byte{0xa1, 0x41}, []byte{0xef, 0xbf, 0xbd}},                                 // U+FFFD
		{"ISO-2022-JP_1b242844", "ISO-2022-JP", []byte{0x1b, 0x24, 0x28, 0x44}, []byte{0xef, 0xbf, 0xbd, 0x44}}, // U+FFFD 'D'
		{"Big5_a1c3", "Big5", []byte{0xa1, 0xc3}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd}},                   // U+FFFD U+FFFD
		{"Big5-HKSCS_8e69", "Big5-HKSCS", []byte{0x8e, 0x69}, []byte{0xef, 0xbf, 0xbd}},                         // U+FFFD
		{"EUC-KR_ada1", "EUC-KR", []byte{0xad, 0xa1}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd}},               // U+FFFD U+FFFD
		{"x-windows-949_a2e8", "x-windows-949", []byte{0xa2, 0xe8}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd}}, // U+FFFD U+FFFD
		{"cp949_8fa1", "cp949", []byte{0x8f, 0xa1}, []byte{0xee, 0x82, 0xbc}},                                   // U+E0BC
		{"cp949_5c_won", "cp949", []byte{0x5c}, []byte{0xe2, 0x82, 0xa9}},                                       // U+20A9 (Won sign)
		{"CESU-8_efbfbd", "CESU-8", []byte{0xef, 0xbf, 0xbd}, []byte{0xef, 0xbf, 0xbd}},                         // U+FFFD
		{"IBM850_80", "IBM850", []byte{0x80}, []byte{0xc3, 0x87}},                                               // U+00C7
		{"IBM852_80", "IBM852", []byte{0x80}, []byte{0xc3, 0x87}},                                               // U+00C7
		{"IBM866_80", "IBM866", []byte{0x80}, []byte{0xd0, 0x90}},                                               // U+0410
		{"MS950_a145", "MS950", []byte{0xa1, 0x45}, []byte{0xe2, 0x80, 0xa7}},                                   // U+2027
		{"x-windows-950_a145", "x-windows-950", []byte{0xa1, 0x45}, []byte{0xe2, 0x80, 0xa7}},                   // U+2027
	} {
		// Note: cp949 maps 0x5C ('\') to U+20A9; embed inside valid JSON without breaking escape.
		payload := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, string(cc.rawInput))
		if cc.name == "cp949_5c_won" {
			// In cp949, raw 0x5C decodes to U+20A9 BEFORE JSON parsing, so it is an ordinary JSON string char.
			payload = fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, string(cc.rawInput))
		}
		assertExtraDataBytes("P2-R18-02 "+cc.name, "application/json; charset="+cc.charset, payload, cc.wantUTF8)
	}
	// Multi-KB GB18030 decoding sanity check (bulk ASCII + multibyte).
	gbMultiPayload := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`,
		ownerB58, strings.Repeat("abc"+string([]byte{0xa8, 0xbf, 0xfe, 0x50}), 200))
	assertExtraDataBytes("P2-R18-02 GB18030 multi-KB", "application/json; charset=GB18030", gbMultiPayload,
		bytes.Repeat([]byte("abc\xc7\xb9\xe2\xba\x81"), 200))

	// P2-R18-03: Exact UTF-16 threshold (32,768 rejects vs 32,769 accepts), supplementary-char UTF-16
	// unit counting (distinguishing UTF-16 units from UTF-8 bytes and Unicode runes), and O(N) performance
	// across hundreds of long decimals crossing successive 4,000-char buffer boundaries.
	jacksonPrefix := fmt.Sprintf("{\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":", ownerB58)
	jacksonLongNum := "1." + strings.Repeat("0", 1000)
	const jacksonSuffix = "\n}"
	baseASCIIU16 := len(jacksonPrefix) + len(jacksonLongNum) + len(jacksonSuffix)
	// Plain ASCII threshold: totalUTF16 == 32768 (reject) vs 32769 (accept).
	pad32768 := 32768 - baseASCIIU16
	recU16_32768, outU16_32768 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
		strings.Repeat(" ", pad32768)+jacksonPrefix+jacksonLongNum+jacksonSuffix)
	assertOtherErrExact("P2-R18-03 exact 32768 UTF-16 rejects", recU16_32768, outU16_32768, false,
		"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	assertExtraDataBytes("P2-R18-03 exact 32769 UTF-16 accepts", "application/json; charset=UTF-8",
		strings.Repeat(" ", pad32768+1)+jacksonPrefix+jacksonLongNum+jacksonSuffix, []byte("1"))
	// Supplementary emoji control (100x U+1F600 = 400 UTF-8 bytes, 100 runes, 200 UTF-16 units inside JSON field):
	// At totalUTF16 == 32768, UTF-8 byte length is 32968 (>32768) -> must STILL reject.
	// At totalUTF16 == 32769, rune count is 32669 (<32768) -> must ACCEPT.
	emojiPrefix := fmt.Sprintf("{\"z\":\"%s\",\"owner_address\":\"%s\",\"data\":\"00\",\"visible\":true,#x:7,\"extra_data\":",
		strings.Repeat("😀", 100), ownerB58)
	emojiBaseU16 := len(jacksonPrefix) + 7 + 200 + len(jacksonLongNum) + len(jacksonSuffix)
	emojiPad32768 := 32768 - emojiBaseU16
	recEmoji32768, outEmoji32768 := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8",
		strings.Repeat(" ", emojiPad32768)+emojiPrefix+jacksonLongNum+jacksonSuffix)
	assertOtherErrExact("P2-R18-03 emoji totalUTF16=32768 (bytes=32968) rejects", recEmoji32768, outEmoji32768, false,
		"class org.tron.core.exception.InvalidHttpParameterException : INVALID JSON body")
	assertExtraDataBytes("P2-R18-03 emoji totalUTF16=32769 (runes=32669) accepts", "application/json; charset=UTF-8",
		strings.Repeat(" ", emojiPad32768+1)+emojiPrefix+jacksonLongNum+jacksonSuffix, []byte("1"))
	// O(N) multi-number stress test: 300 qualifying 1002-char decimals crossing successive 4000-char boundaries.
	// Uses unquoted `#k<i>` field names so Jackson parses all 300 decimals while JsonFormat.merge skips
	// `#...\n` comment lines, allowing us to assert an actual non-error success response (§7.2).
	var multiNumBuf strings.Builder
	multiNumBuf.Grow(400_000)
	multiNumBuf.WriteString(strings.Repeat(" ", 33000))
	fmt.Fprintf(&multiNumBuf, `{"owner_address":"%s","data":"00","visible":true,#k0:`, ownerB58)
	for i := 0; i < 300; i++ {
		if i > 0 {
			fmt.Fprintf(&multiNumBuf, `,"k%d":`, i)
		}
		// Pad so each number crosses a 4000-char boundary.
		curU16 := multiNumBuf.Len()
		rem := curU16 % 4000
		if rem < 3500 {
			multiNumBuf.WriteString(strings.Repeat(" ", 3500-rem))
		}
		multiNumBuf.WriteString(jacksonLongNum)
	}
	multiNumBuf.WriteString("\n}")
	tStressStart := time.Now()
	recStress, outStress := postWithCT("/wallet/triggerconstantcontract", "application/json; charset=UTF-8", multiNumBuf.String())
	stressRes, _ := outStress["result"].(map[string]any)
	if recStress.Code != 200 || outStress["Error"] != nil || stressRes == nil || stressRes["result"] != true {
		t.Fatalf("P2-R18-03 O(N) stress = (code=%d, body=%q), want 200 non-error success result.result=true",
			recStress.Code, recStress.Body.String())
	}
	if elapsed := time.Since(tStressStart); elapsed > 5*time.Second {
		t.Fatalf("P2-R18-03 O(N) 300-decimal parse took %v, want <5s (quadratic regression)", elapsed)
	}

	// P2-R18-04 + P3-R18-05 + §5.2 items 1-2: Real production Server.Start() TCP tests covering
	// keep-alive reuse, pipelining, split TCP reads, chunk extensions & trailers, early charset rejection,
	// early rate-limiter rejection, post-limit recovery, and repeated Start() synchronization.
	if err := tcpSrv128.Start(); err == nil {
		t.Fatal("P3-R18-05 repeated Start() on running server must return an error")
	}
	readOneHTTPResp := func(t *testing.T, br *bufio.Reader) (int, string, []byte) {
		t.Helper()
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("P2-R18-04 ReadResponse: %v", err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("P2-R18-04 ReadAll: %v", err)
		}
		return resp.StatusCode, resp.Header.Get("Content-Type"), b
	}
	assertTooLarge129 := func(label string, code int, ct string, body []byte) {
		t.Helper()
		var out map[string]any
		_ = json.Unmarshal(body, &out)
		assertOtherErrExact(label, &httptest.ResponseRecorder{Code: code}, out, false,
			"class org.eclipse.jetty.http.BadMessageException : 413: Request body is too large: 129>128")
		if ct != "application/json;charset=utf-8" {
			t.Fatalf("%s ct=%q, want application/json;charset=utf-8", label, ct)
		}
		assertSingleTrailingLF(label, string(body))
	}
	reqSmallKA := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"2\r\n{}\r\n0\r\n\r\n"
	req129Plus3KA := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"81\r\n" + body129 + "\r\n3\r\n   \r\n0\r\n\r\n"
	reqBadCharsetKA := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=ms1252\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"2\r\n{}\r\n0\r\n\r\n"
	reqExtTrailerKA := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\n\r\n" +
		"2;ext=foo\r\n{}\r\n0;fin=1\r\nX-Trailer: val\r\n\r\n"

	// (a) Persistent keep-alive: 20 small chunked reqs + bad-charset early reject + ext/trailer +
	//     129+3 post-limit recovery + second 129+3 + final small req on ONE TCP connection.
	{
		conn, err := net.DialTimeout("tcp", tcpSrv128.ListenAddr(), 5*time.Second)
		if err != nil {
			t.Fatalf("P2-R18-04 keep-alive dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		br := bufio.NewReader(conn)
		for i := 0; i < 20; i++ {
			if _, err := io.WriteString(conn, reqSmallKA); err != nil {
				t.Fatalf("P2-R18-04 keep-alive write #%d: %v", i, err)
			}
			c, _, _ := readOneHTTPResp(t, br)
			if c != 200 {
				t.Fatalf("P2-R18-04 keep-alive small #%d code=%d, want 200", i, c)
			}
		}
		// Early bad-charset rejection followed by 129+3 -> exact 129>128.
		if _, err := io.WriteString(conn, reqBadCharsetKA); err != nil {
			t.Fatalf("P2-R18-04 bad-charset write: %v", err)
		}
		cBC, _, bBC := readOneHTTPResp(t, br)
		var outBC map[string]any
		_ = json.Unmarshal(bBC, &outBC)
		assertOtherErrExact("P2-R18-04 early bad-charset", &httptest.ResponseRecorder{Code: cBC}, outBC, false,
			"class java.io.UnsupportedEncodingException : ms1252")

		// Chunk extension + trailer followed by 129+3 -> exact 129>128.
		if _, err := io.WriteString(conn, reqExtTrailerKA); err != nil {
			t.Fatalf("P2-R18-04 ext+trailer write: %v", err)
		}
		cET, _, _ := readOneHTTPResp(t, br)
		if cET != 200 {
			t.Fatalf("P2-R18-04 ext+trailer code=%d, want 200", cET)
		}

		// First oversized 129+3 -> exact 129>128.
		if _, err := io.WriteString(conn, req129Plus3KA); err != nil {
			t.Fatalf("P2-R18-04 first 129+3 write: %v", err)
		}
		c1, ct1, b1 := readOneHTTPResp(t, br)
		assertTooLarge129("P2-R18-04 keep-alive first 129+3", c1, ct1, b1)

		// Post-limit recovery on SAME keep-alive connection: second 129+3 -> STILL exact 129>128.
		if _, err := io.WriteString(conn, req129Plus3KA); err != nil {
			t.Fatalf("P2-R18-04 second 129+3 write: %v", err)
		}
		c2, ct2, b2 := readOneHTTPResp(t, br)
		assertTooLarge129("P2-R18-04 keep-alive post-limit second 129+3", c2, ct2, b2)

		// Followed by valid small request on same connection.
		if _, err := io.WriteString(conn, reqSmallKA); err != nil {
			t.Fatalf("P2-R18-04 post-limit small write: %v", err)
		}
		c3, _, _ := readOneHTTPResp(t, br)
		if c3 != 200 {
			t.Fatalf("P2-R18-04 post-limit small code=%d, want 200", c3)
		}
	}
	// (b) Pipelined requests in ONE coalesced Write: small + 129+3 -> second reports exact 129>128.
	{
		conn, err := net.DialTimeout("tcp", tcpSrv128.ListenAddr(), 5*time.Second)
		if err != nil {
			t.Fatalf("P2-R18-04 pipeline dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		if _, err := io.WriteString(conn, reqSmallKA+req129Plus3KA); err != nil {
			t.Fatalf("P2-R18-04 pipeline write: %v", err)
		}
		c1, _, _ := readOneHTTPResp(t, br)
		if c1 != 200 {
			t.Fatalf("P2-R18-04 pipeline req1 code=%d, want 200", c1)
		}
		c2, ct2, b2 := readOneHTTPResp(t, br)
		assertTooLarge129("P2-R18-04 pipeline req2 129+3", c2, ct2, b2)
	}
	// (c) Deterministic split-read over real TCP: headers in write 1, 50B of chunk-1 in write 2,
	//     remaining 79B + chunk-2 (3B) + terminal chunk in write 3 -> exact 129>128.
	{
		conn, err := net.DialTimeout("tcp", tcpSrv128.ListenAddr(), 5*time.Second)
		if err != nil {
			t.Fatalf("P2-R18-04 split-read dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		hdr := "POST /wallet/triggerconstantcontract HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json; charset=UTF-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
		if _, err := io.WriteString(conn, hdr); err != nil {
			t.Fatalf("P2-R18-04 split write1: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
		if _, err := io.WriteString(conn, "81\r\n"+body129[:50]); err != nil {
			t.Fatalf("P2-R18-04 split write2: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
		if _, err := io.WriteString(conn, body129[50:]+"\r\n3\r\n   \r\n0\r\n\r\n"); err != nil {
			t.Fatalf("P2-R18-04 split write3: %v", err)
		}
		cS, ctS, bS := readOneHTTPResp(t, bufio.NewReader(conn))
		assertTooLarge129("P2-R18-04 split-read 129+3", cS, ctS, bS)
	}
	// (d) Early rate-limit rejection with chunked body followed by 129+3 on SAME keep-alive TCP conn.
	{
		rlCfgKA := ratelimit.DefaultConfig()
		rlCfgKA.APINonBlocking = true
		rlCfgKA.HTTPRules = []ratelimit.Rule{
			{Component: "GetAccountServlet", Strategy: ratelimit.AdapterGlobalPreemptible, ParamString: "permit=1"},
		}
		rlMgrKA, err := ratelimit.NewManager(rlCfgKA)
		if err != nil {
			t.Fatalf("P2-R18-04 rlMgrKA: %v", err)
		}
		relGA, _, okGA := rlMgrKA.AcquireHTTP(context.Background(), "/wallet/getaccount", "10.0.0.2")
		if !okGA || relGA == nil {
			t.Fatal("P2-R18-04 acquire GetAccountServlet permit failed")
		}
		defer relGA()
		tcpSrvRL128 := tronapi.NewServerWithOptions(stub, 0, tronapi.ServerOptions{
			MaxRequestSize: 128,
			RateLimiter:    rlMgrKA,
		})
		if err := tcpSrvRL128.Start(); err != nil {
			t.Fatalf("P2-R18-04 tcpSrvRL128.Start: %v", err)
		}
		defer func() { _ = tcpSrvRL128.Stop() }()
		conn, err := net.DialTimeout("tcp", tcpSrvRL128.ListenAddr(), 5*time.Second)
		if err != nil {
			t.Fatalf("P2-R18-04 RL keep-alive dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		reqRLRejected := "POST /wallet/getaccount HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n" +
			"2\r\n{}\r\n0\r\n\r\n"
		if _, err := io.WriteString(conn, reqRLRejected); err != nil {
			t.Fatalf("P2-R18-04 RL write1: %v", err)
		}
		cRL, _, bRL := readOneHTTPResp(t, br)
		if cRL != 200 || !strings.Contains(string(bRL), "lack of computing resources") {
			t.Fatalf("P2-R18-04 RL req1 = (%d, %q), want rate-limit rejection", cRL, bRL)
		}
		if _, err := io.WriteString(conn, req129Plus3KA); err != nil {
			t.Fatalf("P2-R18-04 RL write2: %v", err)
		}
		cAfterRL, ctAfterRL, bAfterRL := readOneHTTPResp(t, br)
		assertTooLarge129("P2-R18-04 after early rate-limit rejection 129+3", cAfterRL, ctAfterRL, bAfterRL)
	}

	// P2-R18-05 + §5.2 item 3: Independently authored raw JSON transaction packing fixtures.
	// (a) Omitted type_url MUST NOT synthesize type_url: exact raw bytes 5a080801120412021801 & txID prefix c438ac52a9dbbf7e.
	stub.lastBroadcastTx = nil
	recOmitTU, outOmitTU := postWithCT("/wallet/broadcasttransaction", "application/json",
		`{"raw_data":{"contract":[{"type":"TransferContract","parameter":{"value":{"amount":1}}}]}}`)
	wantOmitTURaw, _ := hex.DecodeString("5a080801120412021801")
	wantOmitTUSum := sha256.Sum256(wantOmitTURaw)
	wantOmitTUID := hex.EncodeToString(wantOmitTUSum[:])
	if !strings.HasPrefix(wantOmitTUID, "c438ac52a9dbbf7e") {
		t.Fatalf("sanity: sha256(5a080801120412021801) = %s, want prefix c438ac52a9dbbf7e", wantOmitTUID)
	}
	if recOmitTU.Code != 200 || outOmitTU["result"] != true || outOmitTU["txid"] != wantOmitTUID || stub.lastBroadcastTx == nil {
		t.Fatalf("P2-R18-05 omitted type_url = (%d, %+v), want txid=%s", recOmitTU.Code, outOmitTU, wantOmitTUID)
	}
	gotOmitTURaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData())
	if !bytes.Equal(gotOmitTURaw, wantOmitTURaw) {
		t.Fatalf("P2-R18-05 omitted type_url raw bytes = %x, want %x", gotOmitTURaw, wantOmitTURaw)
	}
	// (b) Malformed contract entry [{}] is skipped rather than failing -> dispatches 7002.
	stub.lastBroadcastTx = nil
	recSkipC, outSkipC := postWithCT("/wallet/broadcasttransaction", "application/json",
		`{"raw_data":{"timestamp":2,"contract":[{}]}}`)
	if recSkipC.Code != 200 || outSkipC["result"] != true || outSkipC["txid"] != wantTS2ID || stub.lastBroadcastTx == nil {
		t.Fatalf("P2-R18-05 malformed contract [{}] = (%d, %+v), want txid=%s", recSkipC.Code, outSkipC, wantTS2ID)
	}
	if gotRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData()); !bytes.Equal(gotRaw, []byte{0x70, 0x02}) {
		t.Fatalf("P2-R18-05 malformed contract raw bytes = %x, want 7002", gotRaw)
	}
	// (c) Missing raw_data.contract returns HTTP 200 "Field 'contract' is missing" across all 3 endpoints.
	for _, txEP := range []string{"/wallet/broadcasttransaction", "/wallet/getsignweight", "/wallet/getapprovedlist"} {
		recMC, outMC := postWithCT(txEP, "application/json", `{"raw_data":{"timestamp":2}}`)
		if recMC.Code != 200 || outMC["Error"] != "Field 'contract' is missing" ||
			recMC.Header().Get("Content-Type") != "application/json;charset=utf-8" {
			t.Fatalf("P2-R18-05 %s missing contract = (%d, ct=%q, body=%q), want Field 'contract' is missing",
				txEP, recMC.Code, recMC.Header().Get("Content-Type"), recMC.Body.String())
		}
		assertSingleTrailingLF("P2-R18-05 "+txEP+" missing contract", recMC.Body.String())
	}
	// (d) Multiple contracts [{},{}]: broadcasttransaction -> CONTRACT_VALIDATE_ERROR with empty txid & omitted result;
	//     getsignweight & getapprovedlist -> result.code=OTHER_ERROR & Invalid transaction: contract size...
	const multiContractJSON = `{"raw_data":{"contract":[{},{}]}}`
	const multiContractVisJSON = `{"raw_data":{"contract":[{},{}]},"visible":true}`
	const wantCSMsg = "Contract validate error : contract size should be exactly 1, this is extend feature ,actual :2"
	recBCMulti, outBCMulti := postWithCT("/wallet/broadcasttransaction", "application/json", multiContractJSON)
	if _, hasRes := outBCMulti["result"]; recBCMulti.Code != 200 || hasRes ||
		outBCMulti["code"] != "CONTRACT_VALIDATE_ERROR" || outBCMulti["txid"] != "" ||
		outBCMulti["message"] != hex.EncodeToString([]byte(wantCSMsg)) {
		t.Fatalf("P2-R18-05 broadcast multi-contract visible=false = (%d, %+v)", recBCMulti.Code, outBCMulti)
	}
	recBCMultiVis, outBCMultiVis := postWithCT("/wallet/broadcasttransaction", "application/json", multiContractVisJSON)
	if _, hasRes := outBCMultiVis["result"]; recBCMultiVis.Code != 200 || hasRes ||
		outBCMultiVis["code"] != "CONTRACT_VALIDATE_ERROR" || outBCMultiVis["txid"] != "" ||
		outBCMultiVis["message"] != wantCSMsg {
		t.Fatalf("P2-R18-05 broadcast multi-contract visible=true = (%d, %+v)", recBCMultiVis.Code, outBCMultiVis)
	}
	for _, signEP := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
		recSM, outSM := postWithCT(signEP, "application/json", multiContractJSON)
		resMap, okRes := outSM["result"].(map[string]any)
		if recSM.Code != 200 || !okRes || resMap["code"] != "OTHER_ERROR" ||
			resMap["message"] != "Invalid transaction: contract size should be exactly 1, this is extend feature ,actual :2" {
			t.Fatalf("P2-R18-05 %s multi-contract = (%d, %+v)", signEP, recSM.Code, outSM)
		}
		assertSingleTrailingLF("P2-R18-05 "+signEP+" multi-contract", recSM.Body.String())
	}
	// (e) Odd-length signature ("a" -> 0x0a), ret ([{"fee":1}] -> 2a020801), provider, ContractName (hex & visible UTF-8), Permission_id.
	stub.lastBroadcastTx = nil
	recFullFields, outFullFields := postWithCT("/wallet/broadcasttransaction", "application/json",
		`{"raw_data":{"timestamp":2,"contract":[{"type":"TransferContract","parameter":{"type_url":"type.googleapis.com/protocol.TransferContract","value":{"amount":1}},"provider":"0a0b","ContractName":"0c0d","Permission_id":2}]},"signature":["a"],"ret":[{"fee":1}]}`)
	if recFullFields.Code != 200 || outFullFields["result"] != true || stub.lastBroadcastTx == nil {
		t.Fatalf("P2-R18-05 full fields visible=false = (%d, %+v)", recFullFields.Code, outFullFields)
	}
	pbFull := stub.lastBroadcastTx.Proto()
	if len(pbFull.Signature) != 1 || !bytes.Equal(pbFull.Signature[0], []byte{0x0a}) {
		t.Fatalf("P2-R18-05 odd signature = %x, want [0a]", pbFull.Signature)
	}
	if len(pbFull.Ret) != 1 || pbFull.Ret[0].Fee != 1 {
		t.Fatalf("P2-R18-05 ret = %+v, want [{Fee:1}]", pbFull.Ret)
	}
	if len(pbFull.GetRawData().GetContract()) != 1 {
		t.Fatalf("P2-R18-05 contract len = %d, want 1", len(pbFull.GetRawData().GetContract()))
	}
	cFull := pbFull.GetRawData().GetContract()[0]
	if !bytes.Equal(cFull.Provider, []byte{0x0a, 0x0b}) || !bytes.Equal(cFull.ContractName, []byte{0x0c, 0x0d}) || cFull.PermissionId != 2 {
		t.Fatalf("P2-R18-05 contract extras = (provider=%x, name=%x, perm=%d), want (0a0b, 0c0d, 2)",
			cFull.Provider, cFull.ContractName, cFull.PermissionId)
	}
	// With visible=true, ContractName decodes as UTF-8.
	stub.lastBroadcastTx = nil
	recCNVis, outCNVis := postWithCT("/wallet/broadcasttransaction", "application/json",
		`{"visible":true,"raw_data":{"timestamp":2,"contract":[{"type":"TransferContract","parameter":{"type_url":"type.googleapis.com/protocol.TransferContract","value":{"amount":1}},"ContractName":"MyToken"}]}}`)
	if recCNVis.Code != 200 || outCNVis["result"] != true || stub.lastBroadcastTx == nil {
		t.Fatalf("P2-R18-05 visible=true ContractName = (%d, %+v)", recCNVis.Code, outCNVis)
	}
	cnContracts := stub.lastBroadcastTx.Proto().GetRawData().GetContract()
	if len(cnContracts) != 1 || string(cnContracts[0].GetContractName()) != "MyToken" {
		t.Fatalf("P2-R18-05 visible=true ContractName contracts = %+v, want 1 contract with ContractName='MyToken'", cnContracts)
	}

	// P2-R18-06: /wallet/getaccount POST form with visible=false/true overrides query (no fallback!),
	// without query succeeds (no HTTP 400!), and empty JSON / wrong-case ADDRESS returns {}\n with 0 queries.
	stub.getAccountCalls = 0
	stub.lastGetAccountAddr = common.Address{}
	recGAFormVis := httptest.NewRecorder()
	reqGAFormVis := httptest.NewRequest(http.MethodPost, "/wallet/getaccount?address="+addr22Hex,
		strings.NewReader("address="+addr11Hex+"&visible=false"))
	reqGAFormVis.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	mux.ServeHTTP(recGAFormVis, reqGAFormVis)
	if recGAFormVis.Code != 200 || stub.getAccountCalls != 1 || stub.lastGetAccountAddr != wantAddr11 {
		t.Fatalf("P2-R18-06 form+visible=false with query = (%d, calls=%d, addr=%s), want 200 + 1 call + %s",
			recGAFormVis.Code, stub.getAccountCalls, stub.lastGetAccountAddr.Hex(), wantAddr11.Hex())
	}
	stub.getAccountCalls = 0
	stub.lastGetAccountAddr = common.Address{}
	recGAFormVisNoQ := httptest.NewRecorder()
	reqGAFormVisNoQ := httptest.NewRequest(http.MethodPost, "/wallet/getaccount",
		strings.NewReader("address="+addr11Hex+"&visible=false"))
	reqGAFormVisNoQ.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	mux.ServeHTTP(recGAFormVisNoQ, reqGAFormVisNoQ)
	if recGAFormVisNoQ.Code != 200 || stub.getAccountCalls != 1 || stub.lastGetAccountAddr != wantAddr11 {
		t.Fatalf("P2-R18-06 form+visible=false no query = (%d, calls=%d, addr=%s), want 200 + %s",
			recGAFormVisNoQ.Code, stub.getAccountCalls, stub.lastGetAccountAddr.Hex(), wantAddr11.Hex())
	}
	// Empty JSON / uppercase ADDRESS with query param -> {}\n, 0 backend calls (NO query fallback!).
	for _, bodyCase := range []string{`{}`, `{"ADDRESS":"` + addr11Hex + `"}`} {
		stub.getAccountCalls = 0
		recGANoFB := httptest.NewRecorder()
		reqGANoFB := httptest.NewRequest(http.MethodPost, "/wallet/getaccount?address="+addr22Hex, strings.NewReader(bodyCase))
		reqGANoFB.Header.Set("Content-Type", "application/json")
		mux.ServeHTTP(recGANoFB, reqGANoFB)
		if recGANoFB.Code != 200 || stub.getAccountCalls != 0 ||
			recGANoFB.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
			recGANoFB.Body.String() != "{}\n" {
			t.Fatalf("P2-R18-06 POST %s with query = (code=%d, calls=%d, ct=%q, body=%q), want 200 0 calls '{}\\n'",
				bodyCase, recGANoFB.Code, stub.getAccountCalls, recGANoFB.Header().Get("Content-Type"), recGANoFB.Body.String())
		}
	}

	// P2-R18-07 (HTTP) & P3-R18-02: head=11, solidNum=5, block 2 has timestamp-99 zero-contract tx.
	txTS99 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 99}}
	blk2WithTS99 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2}},
		Transactions: []*corepb.Transaction{txTS99},
	})
	stub.blocksByNum[2] = blk2WithTS99
	stub.solidNum = 5
	// (a) Hash prefix > head (0x0c) and negative signed hash prefix (64 'f's) -> HTTP 200 "id must be legal block hash.", 0 GetBlockByHash calls.
	for _, badHash := range []string{
		"000000000000000c" + strings.Repeat("a", 48),
		strings.Repeat("f", 64),
	} {
		stub.getBlockByHashCalls = 0
		recBH, outBH := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":"`+badHash+`"}`)
		if recBH.Code != 200 || outBH["Error"] != "id must be legal block hash." || stub.getBlockByHashCalls != 0 {
			t.Fatalf("P2-R18-07 /wallet/getblock bad hash %s = (%d, calls=%d, %+v), want illegal block hash & 0 lookups",
				badHash, recBH.Code, stub.getBlockByHashCalls, outBH)
		}
	}
	// Solidity /walletsolidity/getblock with hash prefix 6 (> solidNum=5, <= head=11) -> illegal block hash, 0 lookups.
	stub.getBlockByHashCalls = 0
	recSolBH, outSolBH := postWithCT("/walletsolidity/getblock", "application/json",
		`{"id_or_num":"0000000000000006`+strings.Repeat("a", 48)+`"}`)
	if recSolBH.Code != 200 || outSolBH["Error"] != "id must be legal block hash." || stub.getBlockByHashCalls != 0 {
		t.Fatalf("P2-R18-07 /walletsolidity/getblock hash > solidNum = (%d, calls=%d, %+v)", recSolBH.Code, stub.getBlockByHashCalls, outSolBH)
	}
	// (b) Full-width digit "２" and "+2" (distinct from head 11!) return block 2.
	for _, numSel := range []string{"２", "+2"} {
		recSel, outSel := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":"`+numSel+`"}`)
		if recSel.Code != 200 || blockNumOf(outSel) != 2 {
			t.Fatalf("P2-R18-07 /wallet/getblock %q = (%d, %+v), want block 2", numSel, recSel.Code, outSel)
		}
	}
	// (c) Single space " " -> 1:2: Expected "{".; unpaired surrogate -> 1:14: String field protocol.BlockReq.id_or_num contains an unpaired surrogate.
	recSp, outSp := postWithCT("/wallet/getblock", "application/json", " ")
	if recSp.Code != 200 || outSp["Error"] != `1:2: Expected "{".` {
		t.Fatalf("P2-R18-07 /wallet/getblock space = (%d, %+v), want '1:2: Expected \"{\".'", recSp.Code, outSp)
	}
	recSurr, outSurr := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":"\uD800"}`)
	if recSurr.Code != 200 || outSurr["Error"] != "1:14: String field protocol.BlockReq.id_or_num contains an unpaired surrogate" {
		t.Fatalf("P2-R18-07 /wallet/getblock unpaired surrogate = (%d, %+v)", recSurr.Code, outSurr)
	}

	// P3-R18-01: Remaining block POST handlers ignore query params, enforce body-size before query validation,
	// and return HTTP 200 {"Error":"INVALID JSON body"}\n on POST [].
	recBNOverride := httptest.NewRecorder()
	reqBNOverride := httptest.NewRequest(http.MethodPost, "/wallet/getblockbynum?num=9", strings.NewReader(`{"num":2}`))
	reqBNOverride.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(recBNOverride, reqBNOverride)
	var outBNOverride map[string]any
	_ = json.Unmarshal(recBNOverride.Body.Bytes(), &outBNOverride)
	if recBNOverride.Code != 200 || blockNumOf(outBNOverride) != 2 {
		t.Fatalf("P3-R18-01 POST /wallet/getblockbynum?num=9 body={num:2} = (%d, %+v), want block 2", recBNOverride.Code, outBNOverride)
	}
	cBadQ, ctBadQ, rawBadQ := sendChunkedCustom("/wallet/getblockbylimitnext?startNum=bad", "application/json", body129)
	var outBadQ map[string]any
	_ = json.Unmarshal(rawBadQ, &outBadQ)
	if cBadQ != 200 || outBadQ["Error"] != "body size is too big, the limit is 128" || ctBadQ != "application/json;charset=utf-8" {
		t.Fatalf("P3-R18-01 oversized chunked with bad query = (%d, ct=%q, body=%q), want body size error", cBadQ, ctBadQ, rawBadQ)
	}
	for _, blkArrEP := range []string{"/wallet/getblockbynum", "/wallet/getblockbylimitnext", "/wallet/getblockbylatestnum"} {
		recBA := httptest.NewRecorder()
		reqBA := httptest.NewRequest(http.MethodPost, blkArrEP, strings.NewReader(`[]`))
		reqBA.Header.Set("Content-Type", "application/json")
		mux.ServeHTTP(recBA, reqBA)
		if recBA.Code != 200 || recBA.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
			recBA.Body.String() != "{\"Error\":\"INVALID JSON body\"}\n" {
			t.Fatalf("P3-R18-01 POST [] %s = (%d, ct=%q, body=%q), want exact INVALID JSON body + LF",
				blkArrEP, recBA.Code, recBA.Header().Get("Content-Type"), recBA.Body.String())
		}
	}

	// P3-R18-02: Successful /wallet/getblock, /wallet/getaccount, /wallet/getsignweight, /wallet/getapprovedlist
	// emit application/json;charset=utf-8 + single trailing LF; timestamp-99 zero-contract tx emits "contract":[]
	// with raw_data_hex="7063" and txID="d8463bd3ba4b10e5916f65fa7b0c1f9f91f67ca40cc25b48810fb2f5a3340488".
	const wantTS99ID = "d8463bd3ba4b10e5916f65fa7b0c1f9f91f67ca40cc25b48810fb2f5a3340488"
	recGBDetail, outGBDetail := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":"2","detail":true}`)
	if recGBDetail.Code != 200 || recGBDetail.Header().Get("Content-Type") != "application/json;charset=utf-8" {
		t.Fatalf("P3-R18-02 detailed /wallet/getblock = (%d, ct=%q)", recGBDetail.Code, recGBDetail.Header().Get("Content-Type"))
	}
	assertSingleTrailingLF("P3-R18-02 detailed getblock", recGBDetail.Body.String())
	txsDet, okTxsDet := outGBDetail["transactions"].([]any)
	if !okTxsDet || len(txsDet) != 1 {
		t.Fatalf("P3-R18-02 detailed getblock transactions = %+v, want 1", outGBDetail)
	}
	tx0Det, okTx0Det := txsDet[0].(map[string]any)
	if !okTx0Det || tx0Det["txID"] != wantTS99ID || tx0Det["raw_data_hex"] != "7063" {
		t.Fatalf("P3-R18-02 detailed getblock tx0 = %+v, want txID=%s raw_data_hex=7063", tx0Det, wantTS99ID)
	}
	rdDet, okRdDet := tx0Det["raw_data"].(map[string]any)
	if !okRdDet {
		t.Fatalf("P3-R18-02 detailed getblock tx0.raw_data missing: %+v", tx0Det)
	}
	cDet, hasCDet := rdDet["contract"].([]any)
	if !hasCDet || len(cDet) != 0 {
		t.Fatalf("P3-R18-02 detailed getblock tx0.raw_data.contract = (%v, %+v), want empty []", hasCDet, rdDet)
	}
	// Successful /wallet/getaccount wire format (non-empty account).
	stub.accountByAddr = map[common.Address]*types.Account{
		wantAddr11: types.NewAccount(wantAddr11, corepb.AccountType_Normal),
	}
	defer func() { stub.accountByAddr = nil }()
	recGASucc, _ := postWithCT("/wallet/getaccount", "application/json", `{"address":"`+addr11Hex+`"}`)
	if recGASucc.Code != 200 || recGASucc.Header().Get("Content-Type") != "application/json;charset=utf-8" ||
		!strings.Contains(recGASucc.Body.String(), addr11Hex) {
		t.Fatalf("P3-R18-02 /wallet/getaccount success = (%d, ct=%q, body=%q)",
			recGASucc.Code, recGASucc.Header().Get("Content-Type"), recGASucc.Body.String())
	}
	assertSingleTrailingLF("P3-R18-02 getaccount success", recGASucc.Body.String())
	// Successful /wallet/getsignweight and /wallet/getapprovedlist wire format + "contract":[] for timestamp-99 tx.
	for _, signEP := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
		recS99, outS99 := postWithCT(signEP, "application/json", `{"raw_data":{"timestamp":99,"contract":[]}}`)
		if recS99.Code != 200 || recS99.Header().Get("Content-Type") != "application/json;charset=utf-8" {
			t.Fatalf("P3-R18-02 %s = (%d, ct=%q)", signEP, recS99.Code, recS99.Header().Get("Content-Type"))
		}
		assertSingleTrailingLF("P3-R18-02 "+signEP, recS99.Body.String())
		txExt99, _ := outS99["transaction"].(map[string]any)
		inner99, _ := txExt99["transaction"].(map[string]any)
		rd99, _ := inner99["raw_data"].(map[string]any)
		c99, hasC99 := rd99["contract"].([]any)
		if inner99["txID"] != wantTS99ID || inner99["raw_data_hex"] != "7063" || !hasC99 || len(c99) != 0 {
			t.Fatalf("P3-R18-02 %s ts99 = %+v, want txID=%s raw_data_hex=7063 contract=[]", signEP, outS99, wantTS99ID)
		}
	}

	// P3-R18-03: /wallet/broadcasthex exact JsonFormat.printToString(tx, true) nested string (raw hex Any.value "1801"),
	// hex rules ("0X..." / "zz" -> HTTP 200 internal server error; "0a02  7002" -> dispatches; "00" -> admission error),
	// and ordinary /wallet/broadcasttransaction failure omits result & respects visible for message.
	tcAmt1Any, _ := anypb.New(&contractpb.TransferContract{Amount: 1})
	tcAmt1Any.TypeUrl = "type.googleapis.com/protocol.TransferContract"
	txAmt1PB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: tcAmt1Any,
			}},
		},
	}
	txAmt1Bytes, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(txAmt1PB)
	stub.lastBroadcastTx = nil
	recBHAmt1, outBHAmt1 := postWithCT("/wallet/broadcasthex", "application/json",
		`{"transaction":"`+hex.EncodeToString(txAmt1Bytes)+`"}`)
	const wantBHAmt1Nested = `{"raw_data": {"contract": [{"type": "TransferContract","parameter": {"type_url": "type.googleapis.com/protocol.TransferContract","value": "1801"}}]}}`
	if recBHAmt1.Code != 200 || outBHAmt1["result"] != true || outBHAmt1["transaction"] != wantBHAmt1Nested {
		t.Fatalf("P3-R18-03 /wallet/broadcasthex nested tx = (%d, got=%q), want %q",
			recBHAmt1.Code, outBHAmt1["transaction"], wantBHAmt1Nested)
	}
	// Whitespace-separated hex dispatches 7002; uppercase 0X and non-hex zz return HTTP 200 internal server error;
	// "00" returns HTTP 200 admission rejection.
	stub.lastBroadcastTx = nil
	recBHWS, outBHWS := postWithCT("/wallet/broadcasthex", "application/json", `{"transaction":"0a02  7002"}`)
	if recBHWS.Code != 200 || outBHWS["result"] != true || outBHWS["txid"] != wantTS2ID {
		t.Fatalf("P3-R18-03 broadcasthex whitespace hex = (%d, %+v), want txid=%s", recBHWS.Code, outBHWS, wantTS2ID)
	}
	for _, badHex := range []string{"0X0a027002", "zz"} {
		recBHBad, outBHBad := postWithCT("/wallet/broadcasthex", "application/json", `{"transaction":"`+badHex+`"}`)
		if recBHBad.Code != 200 || outBHBad["Error"] != "internal server error" {
			t.Fatalf("P3-R18-03 broadcasthex %q = (%d, %+v), want HTTP 200 internal server error", badHex, recBHBad.Code, outBHBad)
		}
	}
	recBHAdm, outBHAdm := postWithCT("/wallet/broadcasthex", "application/json", `{"transaction":"00"}`)
	if recBHAdm.Code != 200 || outBHAdm["Error"] != "transaction rejected by admission check" {
		t.Fatalf("P3-R18-03 broadcasthex '00' = (%d, %+v), want HTTP 200 admission rejection", recBHAdm.Code, outBHAdm)
	}
	// Ordinary /wallet/broadcasttransaction failure omits result & encodes message according to visible.
	stub.validateErr = errors.New("bad")
	recBCFailF, outBCFailF := postWithCT("/wallet/broadcasttransaction", "application/json", `{"raw_data":{"contract":[],"timestamp":2}}`)
	recBCFailT, outBCFailT := postWithCT("/wallet/broadcasttransaction", "application/json", `{"raw_data":{"contract":[],"timestamp":2},"visible":true}`)
	stub.validateErr = nil
	if _, hasRes := outBCFailF["result"]; recBCFailF.Code != 200 || hasRes || outBCFailF["message"] != "626164" {
		t.Fatalf("P3-R18-03 broadcast fail visible=false = (%d, %+v), want omitted result & hex '626164'", recBCFailF.Code, outBCFailF)
	}
	if _, hasRes := outBCFailT["result"]; recBCFailT.Code != 200 || hasRes || outBCFailT["message"] != "bad" {
		t.Fatalf("P3-R18-03 broadcast fail visible=true = (%d, %+v), want omitted result & UTF-8 'bad'", recBCFailT.Code, outBCFailT)
	}

	// P3-R18-04: /wallet/createCommonTransaction returns HTTP 200 on missing/invalid contractType
	// and supports application/x-www-form-urlencoded via PostParams.
	recCTMiss, outCTMiss := postWithCT("/wallet/createCommonTransaction", "application/json", `{}`)
	if recCTMiss.Code != 200 || outCTMiss["Error"] != "Field 'contractType' is missing" ||
		recCTMiss.Header().Get("Content-Type") != "application/json;charset=utf-8" {
		t.Fatalf("P3-R18-04 createCommonTransaction {} = (%d, ct=%q, body=%q)",
			recCTMiss.Code, recCTMiss.Header().Get("Content-Type"), recCTMiss.Body.String())
	}
	assertSingleTrailingLF("P3-R18-04 createCommonTransaction {}", recCTMiss.Body.String())
	recCTBad, outCTBad := postWithCT("/wallet/createCommonTransaction", "application/json", `{"contractType":"Bogus"}`)
	if recCTBad.Code != 200 || outCTBad["Error"] != "invalid contractType: expect a ContractType name" {
		t.Fatalf("P3-R18-04 createCommonTransaction Bogus = (%d, %+v)", recCTBad.Code, outCTBad)
	}
	// P3-R19-03: Form-urlencoded createCommonTransaction with amount=1 produces `"amount":"1"`,
	// which Java JsonFormat.merge rejects BEFORE building with 0 builder calls!
	stub.contractBuildCalls = 0
	recCTForm := httptest.NewRecorder()
	reqCTForm := httptest.NewRequest(http.MethodPost, "/wallet/createCommonTransaction",
		strings.NewReader("contractType=TransferContract&owner_address="+addr11Hex+"&to_address="+addr22Hex+"&amount=1&visible=false"))
	reqCTForm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	mux.ServeHTTP(recCTForm, reqCTForm)
	var outCTForm map[string]any
	_ = json.Unmarshal(recCTForm.Body.Bytes(), &outCTForm)
	if recCTForm.Code != 200 || stub.contractBuildCalls != 0 ||
		outCTForm["Error"] != `1:164: Couldn't parse integer: For input string: ""1""` {
		t.Fatalf("P3-R19-03 createCommonTransaction form amount=1 = (%d, calls=%d, body=%q), want exact Java ParseException + 0 calls",
			recCTForm.Code, stub.contractBuildCalls, recCTForm.Body.String())
	}
	assertSingleTrailingLF("P3-R19-03 createCommonTransaction form amount=1", recCTForm.Body.String())

	// 7q. Round-20 regressions (P1-R19-01, P2-R19-01..07, P3-R19-01..05 + §7.2 tightenings):
	// P1-R19-01 & P3-R19-05: /wallet/broadcasthex with populated protobuf map (cancel_unfreezeV2_amount),
	// unknown contractRet enum 100, non-HTML-escaped '<>&' + supplementary emoji, and non-UTF-8 ContractName
	// MUST NOT panic and MUST emit Java JsonFormat.printToString(tx, true) verbatim.
	{
		txMapPB := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:         corepb.Transaction_Contract_TransferContract,
					Parameter:    tcAmt1Any,
					Provider:     []byte{0x0a, 0x0b},
					ContractName: []byte{0xff, 0xfe},
					PermissionId: 2,
				}},
			},
			Ret: []*corepb.Transaction_Result{{
				ContractRet: corepb.Transaction_ResultContractResult(100),
				CancelUnfreezeV2Amount: map[string]int64{
					"BANDWIDTH": 1,
					"<A>&😀":     3,
				},
			}},
		}
		txMapBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(txMapPB)
		if err != nil {
			t.Fatalf("P1-R19-01 marshal txMapPB: %v", err)
		}
		stub.lastBroadcastTx = nil
		recBHMap, outBHMap := postWithCT("/wallet/broadcasthex", "application/json",
			`{"transaction":"`+hex.EncodeToString(txMapBytes)+`"}`)
		const wantBHMapNested = `{"raw_data": {"contract": [{"type": "TransferContract","parameter": {"type_url": "type.googleapis.com/protocol.TransferContract","value": "1801"},"provider": "0a0b","ContractName": "fffe","Permission_id": 2}]},"ret": [{"contractRet": "UNKNOWN_ENUM_VALUE_contractResult_100","cancel_unfreezeV2_amount": [{"key": "<A>&\ud83d\ude00","value": 3},{"key": "BANDWIDTH","value": 1}]}]}`
		if recBHMap.Code != 200 || outBHMap["result"] != true || outBHMap["transaction"] != wantBHMapNested || stub.lastBroadcastTx == nil {
			t.Fatalf("P1-R19-01/P3-R19-05 /wallet/broadcasthex map+enum+escape = (%d, got=%q), want %q",
				recBHMap.Code, outBHMap["transaction"], wantBHMapNested)
		}
	}

	// P2-R19-07 (HTTP /wallet/broadcasthex): unknown protobuf field ordering matches protobuf-java
	// UnknownFieldSet sorting (0a087002f80101f00102 -> raw 7002f00102f80101 -> txid 957d1274e792606d...).
	{
		const wantUnkTxID = "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103"
		stub.lastBroadcastTx = nil
		recBHUnk, outBHUnk := postWithCT("/wallet/broadcasthex", "application/json", `{"transaction":"0a087002f80101f00102"}`)
		if recBHUnk.Code != 200 || outBHUnk["result"] != true || outBHUnk["txid"] != wantUnkTxID {
			t.Fatalf("P2-R19-07 /wallet/broadcasthex unknown-field txid = (%d, %+v), want txid=%s", recBHUnk.Code, outBHUnk, wantUnkTxID)
		}
	}

	// P2-R19-01 & P2-R19-02: Structured contract packing, Permission_id int32 range, odd raw_data.data hex,
	// invalid signature parse error, exact-case RAW_DATA rejection, and form-encoded raw_data across all 3 tx endpoints.
	{
		// (a) value:"1801" and value:{"amount":"1"} skip contract -> raw_data = 7002 across all 3 endpoints.
		for _, tc := range []struct {
			name string
			body string
		}{
			{"hex_string_value", `{"raw_data":{"timestamp":2,"contract":[{"type":"TransferContract","parameter":{"value":"1801"}}]}}`},
			{"quoted_int_amount", `{"raw_data":{"timestamp":2,"contract":[{"type":"TransferContract","parameter":{"value":{"amount":"1"}}}]}}`},
		} {
			stub.lastBroadcastTx = nil
			recB, outB := postWithCT("/wallet/broadcasttransaction", "application/json", tc.body)
			if recB.Code != 200 || outB["result"] != true || outB["txid"] != wantTS2ID || stub.lastBroadcastTx == nil {
				t.Fatalf("P2-R19-01 broadcast %s = (%d, %+v), want txid=%s", tc.name, recB.Code, outB, wantTS2ID)
			}
			if gotRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData()); !bytes.Equal(gotRaw, []byte{0x70, 0x02}) {
				t.Fatalf("P2-R19-01 broadcast %s raw = %x, want 7002", tc.name, gotRaw)
			}
			for _, signEP := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
				recS, outS := postWithCT(signEP, "application/json", tc.body)
				txExt, _ := outS["transaction"].(map[string]any)
				innerTx, _ := txExt["transaction"].(map[string]any)
				if recS.Code != 200 || innerTx == nil || innerTx["raw_data_hex"] != "7002" || innerTx["txID"] != wantTS2ID {
					t.Fatalf("P2-R19-01 %s %s = (%d, %+v), want 7002/%s", signEP, tc.name, recS.Code, outS, wantTS2ID)
				}
			}
		}
		// (b) Permission_id out of signed 32-bit range (4294967297, -2147483649) -> HTTP 200 range error (0 broadcasts).
		for _, badPID := range []string{"4294967297", "-2147483649"} {
			pidBody := `{"raw_data":{"timestamp":2,"contract":[{"type":"TransferContract","parameter":{"value":{"amount":1}},"Permission_id":` + badPID + `}]}}`
			for _, txEP := range []string{"/wallet/broadcasttransaction", "/wallet/getsignweight", "/wallet/getapprovedlist"} {
				stub.lastBroadcastTx = nil
				recPID, outPID := postWithCT(txEP, "application/json", pidBody)
				errStr, _ := outPID["Error"].(string)
				if recPID.Code != 200 || !strings.Contains(errStr, "Number out of range for 32-bit signed integer.") || stub.lastBroadcastTx != nil {
					t.Fatalf("P2-R19-01 %s Permission_id=%s = (%d, %+v, broadcasted=%v), want 200 32-bit range error",
						txEP, badPID, recPID.Code, outPID, stub.lastBroadcastTx != nil)
				}
			}
		}
		// (c) Odd-length raw_data.data:"a" + timestamp:2 -> raw bytes 52010a7002.
		wantOddDataRaw, _ := hex.DecodeString("52010a7002")
		wantOddDataSum := sha256.Sum256(wantOddDataRaw)
		wantOddDataID := hex.EncodeToString(wantOddDataSum[:])
		stub.lastBroadcastTx = nil
		recOD, outOD := postWithCT("/wallet/broadcasttransaction", "application/json", `{"raw_data":{"timestamp":2,"data":"a","contract":[]}}`)
		if recOD.Code != 200 || outOD["result"] != true || outOD["txid"] != wantOddDataID || stub.lastBroadcastTx == nil {
			t.Fatalf("P2-R19-01 raw_data.data='a' = (%d, %+v), want txid=%s", recOD.Code, outOD, wantOddDataID)
		}
		if gotRaw, _ := proto.Marshal(stub.lastBroadcastTx.Proto().GetRawData()); !bytes.Equal(gotRaw, wantOddDataRaw) {
			t.Fatalf("P2-R19-01 raw_data.data='a' raw = %x, want 52010a7002", gotRaw)
		}
		// (d) Invalid signature:["zz"] -> HTTP 200 Java servlet ParseException ("INVALID hex String"), NOT HTTP 400.
		for _, txEP := range []string{"/wallet/broadcasttransaction", "/wallet/getsignweight", "/wallet/getapprovedlist"} {
			stub.lastBroadcastTx = nil
			recSig, outSig := postWithCT(txEP, "application/json", `{"raw_data":{"timestamp":2,"contract":[]},"signature":["zz"]}`)
			errStr, _ := outSig["Error"].(string)
			if recSig.Code != 200 || !strings.Contains(errStr, "INVALID hex String") || stub.lastBroadcastTx != nil {
				t.Fatalf("P2-R19-01 %s signature=['zz'] = (%d, %+v), want HTTP 200 INVALID hex String", txEP, recSig.Code, outSig)
			}
		}
		// (e) P2-R19-02: Form-encoded raw_data=%7B...%7D&visible=false -> 7002 across all 3 endpoints;
		//     uppercase RAW_DATA -> Field 'raw_data' is missing.
		const formTxBody = `raw_data=%7B%22contract%22%3A%5B%5D%2C%22timestamp%22%3A2%7D&visible=false`
		stub.lastBroadcastTx = nil
		recFB, outFB := postWithCT("/wallet/broadcasttransaction", "application/x-www-form-urlencoded", formTxBody)
		if recFB.Code != 200 || outFB["result"] != true || outFB["txid"] != wantTS2ID || stub.lastBroadcastTx == nil {
			t.Fatalf("P2-R19-02 form broadcast = (%d, %+v), want txid=%s", recFB.Code, outFB, wantTS2ID)
		}
		for _, signEP := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
			recFS, outFS := postWithCT(signEP, "application/x-www-form-urlencoded", formTxBody)
			txExt, _ := outFS["transaction"].(map[string]any)
			innerTx, _ := txExt["transaction"].(map[string]any)
			if recFS.Code != 200 || innerTx == nil || innerTx["raw_data_hex"] != "7002" || innerTx["txID"] != wantTS2ID {
				t.Fatalf("P2-R19-02 form %s = (%d, %+v), want 7002/%s", signEP, recFS.Code, outFS, wantTS2ID)
			}
		}
		for _, txEP := range []string{"/wallet/broadcasttransaction", "/wallet/getsignweight", "/wallet/getapprovedlist"} {
			recUC, outUC := postWithCT(txEP, "application/json", `{"RAW_DATA":{"timestamp":2,"contract":[]}}`)
			if recUC.Code != 200 || outUC["Error"] != "Field 'raw_data' is missing" {
				t.Fatalf("P2-R19-02 %s RAW_DATA = (%d, %+v), want Field 'raw_data' is missing", txEP, recUC.Code, outUC)
			}
		}
	}

	// P2-R19-03: CESU-8 malformed 3-byte prefix (e28241 -> efbfbd41), ISO-2022-JP kana 0x20 (efbda0) & SO/SI,
	// CP858 (0xD5 -> U+20AC vs IBM850 U+0131), and CP950 (distinct from MS950: 8181 -> ef9ab1, a3e0 -> e290a1).
	for _, cc := range []struct {
		name     string
		charset  string
		rawInput []byte
		wantUTF8 []byte
	}{
		{"CESU-8_e28241", "CESU-8", []byte{0xe2, 0x82, 0x41}, []byte{0xef, 0xbf, 0xbd, 0x41}},
		{"CESU-8_e08041", "CESU-8", []byte{0xe0, 0x80, 0x41}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd, 0x41}},
		{"ISO-2022-JP_kana_20", "ISO-2022-JP", []byte{0x1b, 0x28, 0x49, 0x20, 0x1b, 0x28, 0x42}, []byte{0xef, 0xbd, 0xa0}},
		{"ISO-2022-JP_SO_SI", "ISO-2022-JP", []byte{0x0e, 0x21, 0x0f, 0x21}, []byte{0xef, 0xbd, 0xa1, 0x21}},
		{"CP858_d5_euro", "CP858", []byte{0xd5}, []byte{0xe2, 0x82, 0xac}},
		{"IBM850_d5_dotless_i", "IBM850", []byte{0xd5}, []byte{0xc4, 0xb1}},
		{"CP950_8181", "CP950", []byte{0x81, 0x81}, []byte{0xef, 0x9a, 0xb1}},
		{"CP950_a3e0", "CP950", []byte{0xa3, 0xe0}, []byte{0xe2, 0x90, 0xa1}},
		{"MS950_8181_differs", "MS950", []byte{0x81, 0x81}, []byte{0xef, 0xbf, 0xbd, 0xef, 0xbf, 0xbd}},
	} {
		payload := fmt.Sprintf(`{"owner_address":"%s","data":"00","visible":true,"extra_data":"%s"}`, ownerB58, string(cc.rawInput))
		assertExtraDataBytes("P2-R19-03 "+cc.name, "application/json; charset="+cc.charset, payload, cc.wantUTF8)
	}

	// P2-R19-04: Persistent TCP connection with chunked OPTIONS * followed by 129+3 chunked fixture
	// MUST return 200 Content-Length:0 on OPTIONS * and exact 129>128 (NOT 132>128) on the next request.
	{
		conn, err := net.DialTimeout("tcp", tcpSrv128.ListenAddr(), 5*time.Second)
		if err != nil {
			t.Fatalf("P2-R19-04 OPTIONS* dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		reqOptChunked := "OPTIONS * HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n"
		if _, err := io.WriteString(conn, reqOptChunked); err != nil {
			t.Fatalf("P2-R19-04 OPTIONS* write: %v", err)
		}
		optResp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("P2-R19-04 OPTIONS* ReadResponse: %v", err)
		}
		_, _ = io.ReadAll(optResp.Body)
		optResp.Body.Close()
		if optResp.StatusCode != http.StatusOK || optResp.Header.Get("Content-Length") != "0" {
			t.Fatalf("P2-R19-04 OPTIONS* = (code=%d, CL=%q), want 200 CL=0", optResp.StatusCode, optResp.Header.Get("Content-Length"))
		}
		if _, err := io.WriteString(conn, req129Plus3KA); err != nil {
			t.Fatalf("P2-R19-04 post-OPTIONS write: %v", err)
		}
		cAfterOpt, ctAfterOpt, bAfterOpt := readOneHTTPResp(t, br)
		assertTooLarge129("P2-R19-04 post-OPTIONS* 129+3", cAfterOpt, ctAfterOpt, bAfterOpt)
	}

	// P2-R19-05 + §7.2: /wallet/getaccount POST: visible=true form, repeated form params (last wins),
	// overlength 22-byte hex NOT truncated into 21-byte lookup, and malformed hex/Base58 Java parse errors.
	{
		addr11B58 := crypto.AddressToBase58(wantAddr11)
		addr22Bytes, _ := hex.DecodeString(addr22Hex)
		wantAddr22 := common.BytesToAddress(addr22Bytes)
		addr22B58 := crypto.AddressToBase58(wantAddr22)
		// (a) visible=true form with Base58 address.
		stub.getAccountCalls = 0
		stub.lastGetAccountAddr = common.Address{}
		recVisForm := httptest.NewRecorder()
		reqVisForm := httptest.NewRequest(http.MethodPost, "/wallet/getaccount?address="+addr22B58,
			strings.NewReader("address="+addr11B58+"&visible=true"))
		reqVisForm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		mux.ServeHTTP(recVisForm, reqVisForm)
		if recVisForm.Code != 200 || stub.getAccountCalls != 1 || stub.lastGetAccountAddr != wantAddr11 {
			t.Fatalf("P2-R19-05 form visible=true = (%d, calls=%d, addr=%s), want 200/1/%s",
				recVisForm.Code, stub.getAccountCalls, stub.lastGetAccountAddr.Hex(), wantAddr11.Hex())
		}
		// (b) Repeated form parameters keep the 2nd address in both visible=false and visible=true modes.
		for _, tc := range []struct {
			name string
			body string
		}{
			{"hex_repeated", "address=" + addr11Hex + "&address=" + addr22Hex + "&visible=false"},
			{"b58_repeated", "address=" + addr11B58 + "&address=" + addr22B58 + "&visible=true"},
		} {
			stub.getAccountCalls = 0
			stub.lastGetAccountAddr = common.Address{}
			recRep := httptest.NewRecorder()
			reqRep := httptest.NewRequest(http.MethodPost, "/wallet/getaccount", strings.NewReader(tc.body))
			reqRep.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			mux.ServeHTTP(recRep, reqRep)
			if recRep.Code != 200 || stub.getAccountCalls != 1 || stub.lastGetAccountAddr != wantAddr22 {
				t.Fatalf("P2-R19-05 %s = (%d, calls=%d, addr=%s, body=%q), want 200/1/%s",
					tc.name, recRep.Code, stub.getAccountCalls, stub.lastGetAccountAddr.Hex(), recRep.Body.String(), wantAddr22.Hex())
			}
		}
		// (c) Overlength 22-byte hex aa4111... must NOT truncate to 4111... -> returns {}\n with 0 backend calls.
		stub.getAccountCalls = 0
		rec22 := httptest.NewRecorder()
		req22 := httptest.NewRequest(http.MethodPost, "/wallet/getaccount",
			strings.NewReader("address=aa"+addr11Hex+"&visible=false"))
		req22.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		mux.ServeHTTP(rec22, req22)
		if rec22.Code != 200 || stub.getAccountCalls != 0 || rec22.Body.String() != "{}\n" {
			t.Fatalf("P2-R19-05 22-byte hex = (%d, calls=%d, body=%q), want 200/0/'{}\\n'",
				rec22.Code, stub.getAccountCalls, rec22.Body.String())
		}
		// (d) Malformed hex & malformed Base58 produce Java servlet ParseException (HTTP 200 {"Error":"..."}).
		recBadHex, outBadHex := postWithCT("/wallet/getaccount", "application/json", `{"address":"zz"}`)
		if recBadHex.Code != 200 || outBadHex["Error"] != "1:12: INVALID hex String" {
			t.Fatalf("P2-R19-05 malformed hex = (%d, %+v), want 200 '1:12: INVALID hex String'", recBadHex.Code, outBadHex)
		}
		recBadB58, outBadB58 := postWithCT("/wallet/getaccount", "application/json", `{"address":"notbase58","visible":true}`)
		if recBadB58.Code != 200 || outBadB58["Error"] != "1:12: invalid address for field: protocol.Account.address" {
			t.Fatalf("P2-R19-05 malformed Base58 = (%d, %+v), want 200 invalid address error", recBadB58.Code, outBadB58)
		}
	}

	// P2-R20-08 (HTTP /wallet/getblock & block handlers): typed NotFound() bool is authoritative —
	// only NotFound()==true maps to {}\n, pruned errors map to 410, and untyped errors (including
	// "block index segment not found" or explicit NotFound()==false) MUST surface as HTTP 500!
	{
		stub.blockErr = &stubHTTPNotFoundErr{msg: "block 2 not found", notFound: true}
		recGBMiss := httptest.NewRecorder()
		mux.ServeHTTP(recGBMiss, httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(`{"id_or_num":"2"}`)))
		if recGBMiss.Code != 200 || recGBMiss.Body.String() != "{}\n" {
			t.Fatalf("P2-R20-08 /wallet/getblock typed NotFound = (%d, %q), want 200 '{}\\n'", recGBMiss.Code, recGBMiss.Body.String())
		}
		stub.blockErr = &stubHTTPPrunedErr{msg: "block 2 pruned"}
		recGBPruned := httptest.NewRecorder()
		mux.ServeHTTP(recGBPruned, httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(`{"id_or_num":"2"}`)))
		if recGBPruned.Code != http.StatusGone {
			t.Fatalf("P2-R20-08 /wallet/getblock pruned = %d, want 410", recGBPruned.Code)
		}
		prevPBFT := stub.pbftNum
		if stub.pbftNum < 2 {
			stub.pbftNum = 2
		}
		for _, internalErr := range []error{
			errors.New("block body missing for indexed block 2 hash 00"),
			errors.New("block index segment not found"),
			errors.New("block 2 not found"),
			&stubHTTPNotFoundErr{msg: "block 2 not found", notFound: false},
		} {
			stub.blockErr = internalErr
			for _, ep := range []struct {
				path string
				body string
			}{
				{"/wallet/getblock", `{"id_or_num":"2"}`},
				{"/wallet/getblockbynum", `{"num":2}`},
				{"/walletsolidity/getblockbynum", `{"num":2}`},
				{"/walletpbft/getblockbynum", `{"num":2}`},
			} {
				recGBInt := httptest.NewRecorder()
				mux.ServeHTTP(recGBInt, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.body)))
				if recGBInt.Code != http.StatusInternalServerError {
					t.Fatalf("P2-R20-08 %s(%v) = (%d, %q), want 500", ep.path, internalErr, recGBInt.Code, recGBInt.Body.String())
				}
			}
		}
		stub.pbftNum = prevPBFT
		stub.blockErr = nil
	}

	// P3-R19-01: Block POST numeric parsing & range validation parity.
	{
		recFormNum, outFormNum := postWithCT("/wallet/getblockbynum", "application/x-www-form-urlencoded", "num=2")
		if recFormNum.Code != 200 || outFormNum["Error"] != `1:8: Couldn't parse integer: For input string: ""2""` {
			t.Fatalf("P3-R19-01 form num=2 = (%d, %+v), want quoted-int parse error", recFormNum.Code, outFormNum)
		}
		recEmptyBN, outEmptyBN := postWithCT("/wallet/getblockbynum", "application/json", "")
		if recEmptyBN.Code != 200 || outEmptyBN["Error"] != `1:1: Expected "{".` {
			t.Fatalf("P3-R19-01 empty POST getblockbynum = (%d, %+v), want '1:1: Expected \"{\".'", recEmptyBN.Code, outEmptyBN)
		}
		for _, rngBody := range []string{`{"startNum":2,"endNum":2}`, `{"startNum":4,"endNum":2}`, `{"startNum":0,"endNum":101}`} {
			for _, ep := range []string{"/wallet/getblockbylimitnext", "/walletsolidity/getblockbylimitnext"} {
				stub.rangeCalls = 0
				recRng := httptest.NewRecorder()
				reqRng := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(rngBody))
				reqRng.Header.Set("Content-Type", "application/json")
				mux.ServeHTTP(recRng, reqRng)
				if recRng.Code != 200 || recRng.Body.String() != "{}\n" || stub.rangeCalls != 0 {
					t.Fatalf("P3-R19-01 %s %s = (%d, calls=%d, body=%q), want 200/0/'{}\\n'",
						ep, rngBody, recRng.Code, stub.rangeCalls, recRng.Body.String())
				}
			}
		}
	}

	// P3-R19-02: Detailed blocks / getsignweight / getapprovedlist omit contracts whose Any.unpack fails
	// (omitted type_url -> "contract":[]) and omit provider/ContractName on unpacked contracts while preserving raw_data_hex/txID.
	{
		txNoTU := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: &anypb.Any{TypeUrl: "", Value: []byte{0x18, 0x01}},
				}},
			},
		}
		txWithExtras := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:         corepb.Transaction_Contract_TransferContract,
					Parameter:    tcAmt1Any,
					Provider:     []byte{0x0a, 0x0b},
					ContractName: []byte{0x0c, 0x0d},
					PermissionId: 2,
				}},
			},
		}
		blkPres := types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 3}},
			Transactions: []*corepb.Transaction{txNoTU, txWithExtras},
		})
		stub.blocksByNum[3] = blkPres
		recDetPres, outDetPres := postWithCT("/wallet/getblock", "application/json", `{"id_or_num":"3","detail":true}`)
		txsPres, _ := outDetPres["transactions"].([]any)
		if recDetPres.Code != 200 || len(txsPres) != 2 {
			t.Fatalf("P3-R19-02 detailed block 3 = (%d, %+v), want 2 txs", recDetPres.Code, outDetPres)
		}
		// tx0 (omitted type_url): displayed contract == [], raw_data_hex == 5a080801120412021801, txID == c438ac52a9dbbf7e...
		tx0P, _ := txsPres[0].(map[string]any)
		rd0P, _ := tx0P["raw_data"].(map[string]any)
		c0P, okC0P := rd0P["contract"].([]any)
		if !okC0P || len(c0P) != 0 || tx0P["raw_data_hex"] != "5a080801120412021801" || tx0P["txID"] != wantOmitTUID {
			t.Fatalf("P3-R19-02 block tx0 omitted type_url = %+v, want contract=[] raw=5a080801120412021801 txID=%s", tx0P, wantOmitTUID)
		}
		// tx1 (unpacked TransferContract with provider/ContractName/Permission_id): provider & ContractName omitted from display, Permission_id=2 kept!
		tx1P, _ := txsPres[1].(map[string]any)
		rd1P, _ := tx1P["raw_data"].(map[string]any)
		c1List, _ := rd1P["contract"].([]any)
		if len(c1List) != 1 {
			t.Fatalf("P3-R19-02 block tx1 contracts = %+v, want 1", rd1P)
		}
		c1Obj, _ := c1List[0].(map[string]any)
		if _, hasProv := c1Obj["provider"]; hasProv {
			t.Fatalf("P3-R19-02 displayed contract must omit provider: %+v", c1Obj)
		}
		if _, hasCN := c1Obj["ContractName"]; hasCN {
			t.Fatalf("P3-R19-02 displayed contract must omit ContractName: %+v", c1Obj)
		}
		if c1Obj["Permission_id"] != float64(2) || c1Obj["type"] != "TransferContract" {
			t.Fatalf("P3-R19-02 displayed contract = %+v, want Permission_id=2 type=TransferContract", c1Obj)
		}
		// Exact Java txID for txWithExtras (including provider 0a0b + ContractName 0c0d + Permission_id 2).
		const wantWithExtrasID = "15b910cf84688ed8ccc53bf432a84f81490827b7fc347fd8c5e44ec0924c29de"
		if tx1P["txID"] != wantWithExtrasID {
			t.Fatalf("P3-R19-02 block tx1 txID = %v, want %s", tx1P["txID"], wantWithExtrasID)
		}
	}

	// P3-R19-03: Valid JSON /wallet/createCommonTransaction builds exact TransferContract, and
	// Permission_id validation runs AFTER BuildContractTransaction (Java error precedence).
	{
		addr22Raw, _ := hex.DecodeString(addr22Hex)
		stub.contractBuildCalls = 0
		stub.lastBuiltContractMsg = nil
		stub.contractTxByBuilder = sampleTransferTx(wantAddr11, common.BytesToAddress(addr22Raw), 42)
		recCTValid, outCTValid := postWithCT("/wallet/createCommonTransaction", "application/json",
			`{"contractType":"TransferContract","owner_address":"`+addr11Hex+`","to_address":"`+addr22Hex+`","amount":42,"Permission_id":3,"fee_limit":99999,"extra_data":"deadbeef","visible":false}`)
		builtTC, okBuiltTC := stub.lastBuiltContractMsg.(*contractpb.TransferContract)
		if recCTValid.Code != 200 || stub.contractBuildCalls != 1 || stub.lastFeeLimit != 0 || !okBuiltTC || builtTC.Amount != 42 ||
			hex.EncodeToString(builtTC.OwnerAddress) != addr11Hex || hex.EncodeToString(builtTC.ToAddress) != addr22Hex {
			t.Fatalf("P3-R19-03/P3-R20-04 valid JSON createCommonTransaction = (%d, calls=%d, feeLimit=%d, msg=%+v, out=%+v)",
				recCTValid.Code, stub.contractBuildCalls, stub.lastFeeLimit, stub.lastBuiltContractMsg, outCTValid)
		}
		// §6 tightening + P3-R20-04: verify returned Permission_id == 3, extra_data ignored, and txID == SHA-256(raw_data_hex).
		rdCT, _ := outCTValid["raw_data"].(map[string]any)
		cListCT, _ := rdCT["contract"].([]any)
		if len(cListCT) != 1 {
			t.Fatalf("P3-R19-03 returned contract list = %+v, want len 1", rdCT)
		}
		c0CT, _ := cListCT[0].(map[string]any)
		if c0CT["Permission_id"] != float64(3) {
			t.Fatalf("P3-R19-03 returned Permission_id = %#v, want 3", c0CT["Permission_id"])
		}
		if _, hasExtra := rdCT["data"]; hasExtra {
			t.Fatalf("P3-R20-04 createCommonTransaction must ignore extra_data, got raw_data.data=%#v", rdCT["data"])
		}
		ctRawHex, _ := outCTValid["raw_data_hex"].(string)
		ctRawBytes, _ := hex.DecodeString(ctRawHex)
		ctWantSum := sha256.Sum256(ctRawBytes)
		if outCTValid["txID"] != hex.EncodeToString(ctWantSum[:]) {
			t.Fatalf("P3-R19-03 returned txID = %v, want SHA-256(%s)=%x", outCTValid["txID"], ctRawHex, ctWantSum)
		}
		// Permission_id overflow runs AFTER BuildContractTransaction (calls==1) and returns HTTP 200 invalid Permission_id.
		stub.contractBuildCalls = 0
		recCTBadPerm, outCTBadPerm := postWithCT("/wallet/createCommonTransaction", "application/json",
			`{"contractType":"TransferContract","owner_address":"`+addr11Hex+`","to_address":"`+addr22Hex+`","amount":42,"Permission_id":4294967297}`)
		if recCTBadPerm.Code != 200 || stub.contractBuildCalls != 1 ||
			outCTBadPerm["Error"] != "invalid Permission_id: expect a 32-bit integer" {
			t.Fatalf("P3-R19-03 post-build Permission_id error = (%d, calls=%d, %+v), want 200 calls=1 invalid Permission_id",
				recCTBadPerm.Code, stub.contractBuildCalls, outCTBadPerm)
		}
	}
}

func TestHTTP_Round21CodexAuditParity(t *testing.T) {
	headBlk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 10}},
	})
	stub := &auditHTTPStub{
		solidStubBackend: solidStubBackend{solidNum: 10, pbftNum: 10},
		curBlock:         headBlk,
		blocksByNum:      map[uint64]*types.Block{10: headBlk},
	}
	api := tronapi.NewAPI(stub)
	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	postJSON := func(path, body string) (*httptest.ResponseRecorder, map[string]any) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		mux.ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec, out
	}

	// P2-R20-01 & P2-R20-02: broadcasthex dispatches canonical Java-normalized tx matching response txid,
	// AND detailed HTTP blocks (/wallet/getblock & /wallet/getblockbynum) emit canonical raw_data_hex/txID.
	t.Run("P2-R20-01_02_canonical_unknown_fields_broadcasthex_and_blocks", func(t *testing.T) {
		cases := []struct {
			name        string
			txWireHex   string
			wantRawHex  string
			wantTxIDHex string
		}{
			{
				name:        "out_of_order_unknown_varints",
				txWireHex:   "0a087002f80101f00102",
				wantRawHex:  "7002f00102f80101",
				wantTxIDHex: "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103",
			},
			{
				name:        "nonminimal_unknown_varint",
				txWireHex:   "0a067002f0018200",
				wantRawHex:  "7002f00102",
				wantTxIDHex: "9de626b0e6682e68323aadfc9c1018a18de57ade6f8001eba3ccb90f97411bf2",
			},
			{
				name:        "nonminimal_unknown_length",
				txWireHex:   "0a077002f201810041",
				wantRawHex:  "7002f2010141",
				wantTxIDHex: "c3f3a4899df37ba99d136f942313c0d293538ff092e9609055afc58b731cc63e",
			},
		}
		for _, tc := range cases {
			stub.lastValidatedTx = nil
			stub.lastBroadcastTx = nil
			rec, out := postJSON("/wallet/broadcasthex", `{"transaction":"`+tc.txWireHex+`"}`)
			if rec.Code != 200 || out["result"] != true || out["txid"] != tc.wantTxIDHex {
				t.Fatalf("%s broadcasthex = (%d, %+v), want result=true txid=%s", tc.name, rec.Code, out, tc.wantTxIDHex)
			}
			for _, labelTx := range []struct {
				label string
				tx    *types.Transaction
			}{
				{"validated", stub.lastValidatedTx},
				{"broadcast", stub.lastBroadcastTx},
			} {
				if labelTx.tx == nil {
					t.Fatalf("%s %s tx is nil", tc.name, labelTx.label)
				}
				if gotHash := hex.EncodeToString(labelTx.tx.Hash().Bytes()); gotHash != tc.wantTxIDHex {
					t.Fatalf("%s %s tx.Hash() = %s, want %s", tc.name, labelTx.label, gotHash, tc.wantTxIDHex)
				}
				gotRaw, err := proto.Marshal(labelTx.tx.Proto().GetRawData())
				if err != nil || hex.EncodeToString(gotRaw) != tc.wantRawHex {
					t.Fatalf("%s %s tx raw = (%x, %v), want %s", tc.name, labelTx.label, gotRaw, err, tc.wantRawHex)
				}
			}

			// Verify un-normalized stored block tx still serializes canonical raw_data_hex & txID via BOTH
			// streaming (/wallet/getblockbynum) and map-based (/wallet/getblock) encoders.
			rawWire, _ := hex.DecodeString(tc.txWireHex)
			var unnormPB corepb.Transaction
			if err := proto.Unmarshal(rawWire, &unnormPB); err != nil {
				t.Fatalf("unmarshal %s: %v", tc.name, err)
			}
			stub.blocksByNum[4] = types.NewBlockFromPB(&corepb.Block{
				BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 4}},
				Transactions: []*corepb.Transaction{&unnormPB},
			})
			for _, ep := range []struct {
				path string
				body string
			}{
				{"/wallet/getblock", `{"id_or_num":"4","detail":true}`},
				{"/wallet/getblockbynum", `{"num":4}`},
			} {
				recB, outB := postJSON(ep.path, ep.body)
				txs, _ := outB["transactions"].([]any)
				if recB.Code != 200 || len(txs) != 1 {
					t.Fatalf("%s %s = (%d, %+v), want 1 tx", tc.name, ep.path, recB.Code, outB)
				}
				txObj, _ := txs[0].(map[string]any)
				if txObj["raw_data_hex"] != tc.wantRawHex || txObj["txID"] != tc.wantTxIDHex {
					t.Fatalf("%s %s tx = (raw=%v, txID=%v), want (%s, %s)",
						tc.name, ep.path, txObj["raw_data_hex"], txObj["txID"], tc.wantRawHex, tc.wantTxIDHex)
				}
			}
		}
	})

	// P2-R20-03: Integral float & exponent numbers (1.0, 1e0) normalize before JsonFormat.merge.
	t.Run("P2-R20-03_integral_decimal_and_exponent_packing", func(t *testing.T) {
		const (
			wantRawHex = "5a0808011204120218017002"
			wantTxID   = "4969d4008c172ce541a53412d8ca5dae4e5680d67467a674d09ed0af11d33948"
		)
		for _, numTok := range []string{"1.0", "1e0"} {
			body := `{"raw_data":{"timestamp":2,"contract":[{"type":"TransferContract","parameter":{"value":{"amount":` + numTok + `}}}]}}`
			for _, path := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
				rec, out := postJSON(path, body)
				txExt, _ := out["transaction"].(map[string]any)
				innerTx, _ := txExt["transaction"].(map[string]any)
				if rec.Code != 200 || innerTx["raw_data_hex"] != wantRawHex || innerTx["txID"] != wantTxID {
					t.Fatalf("%s (%s) = (%d, raw=%v, txID=%v, out=%+v), want raw=%s txID=%s",
						path, numTok, rec.Code, innerTx["raw_data_hex"], innerTx["txID"], out, wantRawHex, wantTxID)
				}
			}
			stub.lastBroadcastTx = nil
			recBC, outBC := postJSON("/wallet/broadcasttransaction", body)
			if recBC.Code != 200 || outBC["result"] != true || outBC["txid"] != wantTxID {
				t.Fatalf("broadcasttransaction (%s) = (%d, %+v), want txid=%s", numTok, recBC.Code, outBC, wantTxID)
			}
		}
	})

	// P2-R20-04 + §6: Form-encoded non-strict raw_data, trailing-token stringified contract skipped,
	// stringified "null"/"" classified as missing field with 0 sign-backend calls.
	t.Run("P2-R20-04_stringified_containers_and_trailing_tokens", func(t *testing.T) {
		// 1) Form-urlencoded non-strict raw_data={contract:[],timestamp:2} -> raw_data_hex=7002.
		recForm := httptest.NewRecorder()
		reqForm := httptest.NewRequest(http.MethodPost, "/wallet/getsignweight",
			strings.NewReader("raw_data=%7Bcontract%3A%5B%5D%2Ctimestamp%3A2%7D&visible=false"))
		reqForm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		mux.ServeHTTP(recForm, reqForm)
		var formOut map[string]any
		_ = json.Unmarshal(recForm.Body.Bytes(), &formOut)
		innerForm, _ := formOut["transaction"].(map[string]any)["transaction"].(map[string]any)
		if recForm.Code != 200 || innerForm["raw_data_hex"] != "7002" {
			t.Fatalf("form non-strict raw_data = (%d, %+v), want raw_data_hex=7002", recForm.Code, formOut)
		}

		// 2) Stringified contract with trailing garbage `{...} false` MUST be skipped -> raw_data_hex=7002.
		recTrail, outTrail := postJSON("/wallet/getsignweight",
			`{"raw_data":{"timestamp":2,"contract":["{\"type\":\"TransferContract\",\"parameter\":{\"value\":{\"amount\":1}}} false"]}}`)
		innerTrail, _ := outTrail["transaction"].(map[string]any)["transaction"].(map[string]any)
		if recTrail.Code != 200 || innerTrail["raw_data_hex"] != "7002" {
			t.Fatalf("trailing-token stringified contract = (%d, %+v), want skipped contract (raw=7002)", recTrail.Code, outTrail)
		}

		// 3) Stringified "null" and "" -> exact Java missing-field error + 0 backend calls on BOTH sign endpoints.
		for _, tc := range []struct {
			body    string
			wantErr string
		}{
			{`{"raw_data":"null"}`, "Field 'raw_data' is missing"},
			{`{"raw_data":"  null  "}`, "Field 'raw_data' is missing"},
			{`{"raw_data":""}`, "Field 'raw_data' is missing"},
			{`{"raw_data":{"contract":"null"}}`, "Field 'contract' is missing"},
			{`{"raw_data":{"contract":""}}`, "Field 'contract' is missing"},
		} {
			for _, ep := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
				stub.getAccountCalls = 0
				recM, outM := postJSON(ep, tc.body)
				if recM.Code != 200 || outM["Error"] != tc.wantErr || stub.getAccountCalls != 0 {
					t.Fatalf("%s %s = (%d, calls=%d, %+v), want 200/0/%q", ep, tc.body, recM.Code, stub.getAccountCalls, outM, tc.wantErr)
				}
			}
		}
	})

	// P2-R20-05: Named message fields MUST reject quoted hex strings (no message-from-hex fallback).
	t.Run("P2-R20-05_reject_quoted_hex_for_named_messages", func(t *testing.T) {
		stub.getAccountCalls = 0
		recRet, outRet := postJSON("/wallet/getsignweight", `{"raw_data":{"timestamp":2,"contract":[]},"ret":["0801"]}`)
		if recRet.Code != 200 || outRet["Error"] != `1:50: Expected "{".` || stub.getAccountCalls != 0 {
			t.Fatalf("ret quoted hex = (%d, calls=%d, %+v), want 200/0/'1:50: Expected \"{\".'", recRet.Code, stub.getAccountCalls, outRet)
		}
		stub.getAccountCalls = 0
		recVote, outVote := postJSON("/wallet/getaccount", `{"votes":[""]}`)
		if recVote.Code != 200 || outVote["Error"] != `1:11: Expected "{".` || stub.getAccountCalls != 0 {
			t.Fatalf("account votes quoted string = (%d, calls=%d, %+v), want 200/0/'1:11: Expected \"{\".'", recVote.Code, stub.getAccountCalls, outVote)
		}
	})

	// P2-R20-06: ProposalCreateContract ordered map packing with defaulted key/value, repeated scalars, duplicate keys.
	t.Run("P2-R20-06_proposal_create_ordered_map_packing", func(t *testing.T) {
		cases := []struct {
			name       string
			paramsJSON string
			wantValHex string
		}{
			{"missing_key_defaults_zero", `[{"key":2,"value":7},{"value":1}]`, "120408021007120408001001"},
			{"missing_value_defaults_zero", `[{"key":2,"value":7},{"key":5}]`, "120408021007120408051000"},
			{"empty_entry_both_zero", `[{}]`, "120408001000"},
			{"repeated_scalar_merge", `[{"key":[1,2],"value":[3,4]}]`, "120408021004"},
			{"duplicate_key_first_pos_last_val", `[{"key":2,"value":7},{"key":1,"value":5},{"key":2,"value":9}]`, "120408021009120408011005"},
		}
		for _, tc := range cases {
			body := `{"raw_data":{"timestamp":2,"contract":[{"type":"ProposalCreateContract","parameter":{"type_url":"type.googleapis.com/protocol.ProposalCreateContract","value":{"parameters":` + tc.paramsJSON + `}}}]}}`
			rec, out := postJSON("/wallet/getsignweight", body)
			txExt, _ := out["transaction"].(map[string]any)
			innerTx, _ := txExt["transaction"].(map[string]any)
			rawHex, _ := innerTx["raw_data_hex"].(string)
			rawBytes, _ := hex.DecodeString(rawHex)
			var rawPB corepb.TransactionRaw
			if rec.Code != 200 || proto.Unmarshal(rawBytes, &rawPB) != nil || len(rawPB.Contract) != 1 {
				t.Fatalf("%s getsignweight = (%d, raw=%q, out=%+v)", tc.name, rec.Code, rawHex, out)
			}
			gotValHex := hex.EncodeToString(rawPB.Contract[0].GetParameter().GetValue())
			if gotValHex != tc.wantValHex {
				t.Fatalf("%s Any.value = %s, want %s", tc.name, gotValHex, tc.wantValHex)
			}
		}
	})

	// P2-R20-07: ISO-2022-JP OpenJDK currentState/previousState transitions during shift-out
	// verified end-to-end through HTTP servlet charset decoding + JsonFormat.merge.
	t.Run("P2-R20-07_iso2022jp_state_transitions", func(t *testing.T) {
		vectors := []struct {
			inHex   string
			wantHex string
		}{
			{"0e211b2842410f", "efbda141"},
			{"1b284a0e211b28425c7e0f5c", "efbda15c7ec2a5"},
			{"0e210e220f41", "efbda1efbda2efbe81"},
			{"1b2849210f21", "efbda121"},
			{"0e211b0f41", "efbda1efbfbdefbe81"},
			{"1b24420e211b2842410f2141", "efbda141e3809c"},
		}
		for _, v := range vectors {
			inBytes, _ := hex.DecodeString(v.inHex)
			jsonPayload := make([]byte, 0, len(inBytes)+96)
			jsonPayload = append(jsonPayload, `{"raw_data":{"contract":[],"auths":[{"account":{"name":"`...)
			if v.inHex == "1b284a0e211b28425c7e0f5c" {
				// Double the single ASCII 0x5c inside the 1b2842 ASCII segment so JSON string unescaping yields '\'.
				escapedIn, _ := hex.DecodeString("1b284a0e211b28425c5c7e0f5c")
				jsonPayload = append(jsonPayload, escapedIn...)
			} else {
				jsonPayload = append(jsonPayload, inBytes...)
			}
			// Return to ASCII mode (ESC ( B) after the vector so the closing JSON punctuation decodes as ASCII
			// even for vectors whose terminal ISO-2022-JP state remains JIS0201 Kana or JIS0208.
			jsonPayload = append(jsonPayload, 0x1b, '(', 'B')
			jsonPayload = append(jsonPayload, `"}}]},"visible":true}`...)
			recSW := httptest.NewRecorder()
			reqSW := httptest.NewRequest(http.MethodPost, "/wallet/getsignweight", bytes.NewReader(jsonPayload))
			reqSW.Header.Set("Content-Type", "application/json; charset=ISO-2022-JP")
			mux.ServeHTTP(recSW, reqSW)
			var outSW map[string]any
			_ = json.Unmarshal(recSW.Body.Bytes(), &outSW)
			txExt, _ := outSW["transaction"].(map[string]any)
			innerTx, _ := txExt["transaction"].(map[string]any)
			rawHex, _ := innerTx["raw_data_hex"].(string)
			rawDecoded, _ := hex.DecodeString(rawHex)
			var pbRaw corepb.TransactionRaw
			if recSW.Code != 200 || proto.Unmarshal(rawDecoded, &pbRaw) != nil || len(pbRaw.Auths) != 1 {
				t.Fatalf("P2-R20-07 ISO-2022-JP(%s) = (%d, %+v)", v.inHex, recSW.Code, outSW)
			}
			gotHex := hex.EncodeToString(pbRaw.Auths[0].GetAccount().GetName())
			if gotHex != v.wantHex {
				t.Fatalf("P2-R20-07 ISO-2022-JP(%s) decoded UTF-8 = %s, want %s", v.inHex, gotHex, v.wantHex)
			}
		}
	})

	// P2-R20-09: ShieldedTransferContract registered in NewContractMessage for both packing and display.
	t.Run("P2-R20-09_shielded_transfer_contract", func(t *testing.T) {
		body := `{"raw_data":{"timestamp":2,"contract":[{"type":"ShieldedTransferContract","parameter":{"type_url":"type.googleapis.com/protocol.ShieldedTransferContract","value":{"from_amount":1}}}]}}`
		rec, out := postJSON("/wallet/getsignweight", body)
		txExt, _ := out["transaction"].(map[string]any)
		innerTx, _ := txExt["transaction"].(map[string]any)
		rawHex, _ := innerTx["raw_data_hex"].(string)
		rawBytes, _ := hex.DecodeString(rawHex)
		var rawPB corepb.TransactionRaw
		if rec.Code != 200 || proto.Unmarshal(rawBytes, &rawPB) != nil || len(rawPB.Contract) != 1 {
			t.Fatalf("ShieldedTransferContract pack = (%d, %+v)", rec.Code, out)
		}
		if gotVal := hex.EncodeToString(rawPB.Contract[0].GetParameter().GetValue()); gotVal != "1001" {
			t.Fatalf("ShieldedTransferContract Any.value = %s, want 1001", gotVal)
		}
		rd, _ := innerTx["raw_data"].(map[string]any)
		contracts, _ := rd["contract"].([]any)
		if len(contracts) != 1 {
			t.Fatalf("ShieldedTransferContract display contracts = %+v, want 1", rd)
		}
		c0Val, _ := contracts[0].(map[string]any)["parameter"].(map[string]any)["value"].(map[string]any)
		if c0Val["from_amount"] != float64(1) {
			t.Fatalf("ShieldedTransferContract display from_amount = %#v, want 1", c0Val["from_amount"])
		}
	})

	// P3-R20-01: broadcasthex preserves literal protobuf wire map insertion order & first-pos/last-val dedup.
	t.Run("P3-R20-01_broadcasthex_wire_map_order", func(t *testing.T) {
		rec1, out1 := postJSON("/wallet/broadcasthex", `{"transaction":"2a10e201050a015a1001e201050a01411002"}`)
		want1 := `{"ret": [{"cancel_unfreezeV2_amount": [{"key": "Z","value": 1},{"key": "A","value": 2}]}]}`
		if rec1.Code != 200 || out1["transaction"] != want1 {
			t.Fatalf("P3-R20-01 wire map order = (%d, %q), want %q", rec1.Code, out1["transaction"], want1)
		}
		rec2, out2 := postJSON("/wallet/broadcasthex", `{"transaction":"2a18e201050a015a1001e201050a01411002e201050a015a1003"}`)
		want2 := `{"ret": [{"cancel_unfreezeV2_amount": [{"key": "Z","value": 3},{"key": "A","value": 2}]}]}`
		if rec2.Code != 200 || out2["transaction"] != want2 {
			t.Fatalf("P3-R20-01 wire map dup = (%d, %q), want %q", rec2.Code, out2["transaction"], want2)
		}
	})

	// P3-R20-02 + Gemini catch: HttpSelfFormatFieldName complete parity (AccountId.name, AccountId.address
	// arbitrary Base58Check <= 128B / hex > 128B, lone surrogate -> '?' on BYTES visible name, unknown escape rejected).
	t.Run("P3-R20-02_visible_field_names_base58check_and_unescape", func(t *testing.T) {
		recName, outName := postJSON("/wallet/broadcasthex", `{"transaction":"0a094a070a050a03426f62"}`)
		wantName := `{"raw_data": {"auths": [{"account": {"name": "Bob"}}]}}`
		if recName.Code != 200 || outName["transaction"] != wantName {
			t.Fatalf("AccountId.name visible = (%d, %q), want %q", recName.Code, outName["transaction"], wantName)
		}
		recAddr, outAddr := postJSON("/wallet/broadcasthex", `{"transaction":"0a094a070a051203010203"}`)
		wantAddr := `{"raw_data": {"auths": [{"account": {"address": "3DUz7ncyT"}}]}}`
		if recAddr.Code != 200 || outAddr["transaction"] != wantAddr {
			t.Fatalf("AccountId.address arbitrary Base58Check = (%d, %q), want %q", recAddr.Code, outAddr["transaction"], wantAddr)
		}
		// 128-byte address encodes as Base58Check; 129-byte address falls back to hex (MAX_BASE58_ADDRESS_SIZE = 128).
		addr128Bytes, _ := proto.Marshal(&corepb.Transaction{RawData: &corepb.TransactionRaw{Auths: []*corepb.Authority{{Account: &corepb.AccountId{Address: make([]byte, 128)}}}}})
		addr129Bytes, _ := proto.Marshal(&corepb.Transaction{RawData: &corepb.TransactionRaw{Auths: []*corepb.Authority{{Account: &corepb.AccountId{Address: make([]byte, 129)}}}}})
		_, out128 := postJSON("/wallet/broadcasthex", `{"transaction":"`+hex.EncodeToString(addr128Bytes)+`"}`)
		_, out129 := postJSON("/wallet/broadcasthex", `{"transaction":"`+hex.EncodeToString(addr129Bytes)+`"}`)
		s128, _ := out128["transaction"].(string)
		s129, _ := out129["transaction"].(string)
		if strings.Contains(s128, strings.Repeat("00", 128)) || !strings.Contains(s129, strings.Repeat("00", 129)) {
			t.Fatalf("MAX_BASE58_ADDRESS_SIZE boundary mismatch: len128=%q len129=%q", s128, s129)
		}
		// Gemini catch: lone surrogate in BYTES visible name field becomes '?' (NOT empty string),
		// and malformed JSON escape '\a' is rejected at HTTP boundary (see tronjson_test.go for direct
		// JsonFormat.merge verification of "Invalid escape sequence: '\a'").
		recSurr, outSurr := postJSON("/wallet/getsignweight",
			`{"raw_data":{"contract":[],"auths":[{"account":{"name":"hello\uD800world"}}]},"visible":true}`)
		surrRawHex, _ := outSurr["transaction"].(map[string]any)["transaction"].(map[string]any)["raw_data_hex"].(string)
		surrRawBytes, _ := hex.DecodeString(surrRawHex)
		var pbSurrRaw corepb.TransactionRaw
		if recSurr.Code != 200 || proto.Unmarshal(surrRawBytes, &pbSurrRaw) != nil || len(pbSurrRaw.Auths) != 1 {
			t.Fatalf("lone surrogate in BYTES visible name field failed: (%d, %+v)", recSurr.Code, outSurr)
		}
		if got := string(pbSurrRaw.Auths[0].GetAccount().GetName()); got != "hello?world" {
			t.Fatalf("lone surrogate BYTES visible name = %q, want %q", got, "hello?world")
		}
		recBadEsc, outBadEsc := postJSON("/wallet/getsignweight",
			`{"raw_data":{"contract":[],"auths":[{"account":{"name":"hello\aworld"}}]},"visible":true}`)
		errStr, _ := outBadEsc["Error"].(string)
		if recBadEsc.Code != 200 || errStr == "" {
			t.Fatalf("unknown escape \\a = (%d, %+v), want error", recBadEsc.Code, outBadEsc)
		}
	})

	// P3-R20-03: Slashless Any type_url fails unpack; CreateSmartContract omits contract_address unless unpack succeeds.
	t.Run("P3-R20-03_slashless_type_url_and_create_smart_contract_address", func(t *testing.T) {
		txSlashlessTC := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: &anypb.Any{TypeUrl: "protocol.TransferContract", Value: []byte{0x18, 0x01}},
				}},
			},
		}
		txSlashlessCreate := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type: corepb.Transaction_Contract_CreateSmartContract,
					Parameter: &anypb.Any{
						TypeUrl: "protocol.CreateSmartContract",
						Value:   append([]byte{0x0a, 0x15, 0x41}, bytes.Repeat([]byte{0x01}, 20)...),
					},
				}},
			},
		}
		txCorruptCreate := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type: corepb.Transaction_Contract_CreateSmartContract,
					Parameter: &anypb.Any{
						TypeUrl: "type.googleapis.com/protocol.CreateSmartContract",
						Value:   []byte{0xff, 0xff},
					},
				}},
			},
		}
		stub.blocksByNum[5] = types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 5}},
			Transactions: []*corepb.Transaction{txSlashlessTC, txSlashlessCreate, txCorruptCreate},
		})
		for _, ep := range []struct {
			path string
			body string
		}{
			{"/wallet/getblock", `{"id_or_num":"5","detail":true}`},
			{"/wallet/getblockbynum", `{"num":5}`},
		} {
			recB, outB := postJSON(ep.path, ep.body)
			txs, _ := outB["transactions"].([]any)
			if recB.Code != 200 || len(txs) != 3 {
				t.Fatalf("P3-R20-03 %s = (%d, %+v), want 3 txs", ep.path, recB.Code, outB)
			}
			for i, rawTx := range txs {
				txObj, _ := rawTx.(map[string]any)
				rd, _ := txObj["raw_data"].(map[string]any)
				cList, okC := rd["contract"].([]any)
				if !okC || len(cList) != 0 {
					t.Fatalf("P3-R20-03 %s tx[%d] contract = %+v, want []", ep.path, i, rd["contract"])
				}
				if _, hasAddr := txObj["contract_address"]; hasAddr {
					t.Fatalf("P3-R20-03 %s tx[%d] must omit contract_address on failed unpack: %+v", ep.path, i, txObj)
				}
			}
		}
	})

	// P3-R20-05: Persistent TCP OPTIONS * drains <= 4096B (reusing conn) and closes at 4097B.
	t.Run("P3-R20-05_options_star_4096_vs_4097_tcp_lifecycle", func(t *testing.T) {
		srv := tronapi.NewServer(stub, 0)
		if err := srv.Start(); err != nil {
			t.Fatalf("Server.Start: %v", err)
		}
		defer srv.Stop()
		addr := srv.ListenAddr()

		// 1) Fixed 4096B OPTIONS * -> 200 CL:0, NO Connection:close, connection stays reusable.
		connReuse, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial reuse: %v", err)
		}
		defer connReuse.Close()
		_ = connReuse.SetDeadline(time.Now().Add(5 * time.Second))
		brReuse := bufio.NewReader(connReuse)
		body4096 := strings.Repeat("a", 4096)
		req4096 := fmt.Sprintf("OPTIONS * HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n%s", len(body4096), body4096)
		if _, err := io.WriteString(connReuse, req4096); err != nil {
			t.Fatalf("write 4096: %v", err)
		}
		resp4096, err := http.ReadResponse(brReuse, &http.Request{Method: http.MethodOptions})
		if err != nil {
			t.Fatalf("read 4096: %v", err)
		}
		resp4096.Body.Close()
		if resp4096.StatusCode != 200 || resp4096.Close || resp4096.Header.Get("Content-Length") != "0" {
			t.Fatalf("OPTIONS * 4096B = (code=%d, close=%v, CL=%q), want 200/false/0",
				resp4096.StatusCode, resp4096.Close, resp4096.Header.Get("Content-Length"))
		}
		// Second request on SAME TCP connection MUST succeed cleanly!
		if _, err := io.WriteString(connReuse, "POST /wallet/getnowblock HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{}"); err != nil {
			t.Fatalf("write follow-up on reused conn: %v", err)
		}
		respFollow, err := http.ReadResponse(brReuse, &http.Request{Method: http.MethodPost})
		if err != nil {
			t.Fatalf("read follow-up on reused conn: %v", err)
		}
		respFollow.Body.Close()
		if respFollow.StatusCode != 200 {
			t.Fatalf("follow-up on reused conn status = %d, want 200", respFollow.StatusCode)
		}

		// 2) Fixed 4097B OPTIONS * -> 200 CL:0 WITH Connection:close (parsed into resp.Close=true
		// by net/http ReadResponse), and server closes TCP connection!
		connClose, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial close: %v", err)
		}
		defer connClose.Close()
		_ = connClose.SetDeadline(time.Now().Add(5 * time.Second))
		brClose := bufio.NewReader(connClose)
		body4097 := strings.Repeat("b", 4097)
		req4097 := fmt.Sprintf("OPTIONS * HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n%s", len(body4097), body4097)
		if _, err := io.WriteString(connClose, req4097); err != nil {
			t.Fatalf("write 4097: %v", err)
		}
		resp4097, err := http.ReadResponse(brClose, &http.Request{Method: http.MethodOptions})
		if err != nil {
			t.Fatalf("read 4097: %v", err)
		}
		resp4097.Body.Close()
		if resp4097.StatusCode != 200 || !resp4097.Close || resp4097.Header.Get("Content-Length") != "0" {
			t.Fatalf("OPTIONS * 4097B = (code=%d, close=%v, CL=%q), want 200/true/0",
				resp4097.StatusCode, resp4097.Close, resp4097.Header.Get("Content-Length"))
		}
		if _, peekErr := brClose.Peek(1); !errors.Is(peekErr, io.EOF) {
			t.Fatalf("OPTIONS * 4097B expected server EOF after close, got %v", peekErr)
		}

		// 3) Chunked 4096B OPTIONS * -> 200 CL:0, reused connection; Chunked 4097B -> closes connection.
		connChunkReuse, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial chunk reuse: %v", err)
		}
		defer connChunkReuse.Close()
		_ = connChunkReuse.SetDeadline(time.Now().Add(5 * time.Second))
		brChunkReuse := bufio.NewReader(connChunkReuse)
		reqChunk4096 := fmt.Sprintf("OPTIONS * HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n1000\r\n%s\r\n0\r\n\r\n", body4096)
		if _, err := io.WriteString(connChunkReuse, reqChunk4096); err != nil {
			t.Fatalf("write chunked 4096: %v", err)
		}
		respC4096, err := http.ReadResponse(brChunkReuse, &http.Request{Method: http.MethodOptions})
		if err != nil {
			t.Fatalf("read chunked 4096: %v", err)
		}
		respC4096.Body.Close()
		if respC4096.StatusCode != 200 || respC4096.Close {
			t.Fatalf("chunked OPTIONS * 4096B = (code=%d, close=%v), want 200/false", respC4096.StatusCode, respC4096.Close)
		}
		if _, err := io.WriteString(connChunkReuse, "POST /wallet/getnowblock HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{}"); err != nil {
			t.Fatalf("write follow-up after chunked 4096: %v", err)
		}
		respCFollow, err := http.ReadResponse(brChunkReuse, &http.Request{Method: http.MethodPost})
		if err != nil || respCFollow.StatusCode != 200 {
			t.Fatalf("follow-up after chunked 4096 = (%+v, %v), want 200", respCFollow, err)
		}
		respCFollow.Body.Close()

		connChunkClose, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial chunk close: %v", err)
		}
		defer connChunkClose.Close()
		_ = connChunkClose.SetDeadline(time.Now().Add(5 * time.Second))
		brChunkClose := bufio.NewReader(connChunkClose)
		reqChunk4097 := fmt.Sprintf("OPTIONS * HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n1001\r\n%s\r\n0\r\n\r\n", body4097)
		if _, err := io.WriteString(connChunkClose, reqChunk4097); err != nil {
			t.Fatalf("write chunked 4097: %v", err)
		}
		respC4097, err := http.ReadResponse(brChunkClose, &http.Request{Method: http.MethodOptions})
		if err != nil {
			t.Fatalf("read chunked 4097: %v", err)
		}
		respC4097.Body.Close()
		if respC4097.StatusCode != 200 || !respC4097.Close {
			t.Fatalf("chunked OPTIONS * 4097B = (code=%d, close=%v), want 200/true", respC4097.StatusCode, respC4097.Close)
		}
		if _, peekErr := brChunkClose.Peek(1); !errors.Is(peekErr, io.EOF) {
			t.Fatalf("chunked OPTIONS * 4097B expected EOF after close, got %v", peekErr)
		}
	})

	// P3-R20-06: Bound (solidity/pbft) negative valid startNum returns {"block":[]}\n with 0 backend calls.
	t.Run("P3-R20-06_bound_negative_start_empty_block_list", func(t *testing.T) {
		for _, ep := range []string{"/walletsolidity/getblockbylimitnext", "/walletpbft/getblockbylimitnext"} {
			stub.rangeCalls = 0
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(`{"startNum":-1,"endNum":3}`))
			req.Header.Set("Content-Type", "application/json")
			mux.ServeHTTP(rec, req)
			if rec.Code != 200 || rec.Body.String() != "{\"block\":[]}\n" || stub.rangeCalls != 0 {
				t.Fatalf("P3-R20-06 %s = (%d, calls=%d, body=%q), want 200/0/'{\"block\":[]}\\n'",
					ep, rec.Code, stub.rangeCalls, rec.Body.String())
			}
		}
	})

	// P3-R20-08: Enum token limit is 256 UTF-16 units and unknown enum echo is abbreviated to 64 UTF-16 units.
	t.Run("P3-R20-08_enum_token_limit_256_and_64_echo_abbreviation", func(t *testing.T) {
		// Quoted JSON string "Xaaa..." (130 chars -> token len 132 <= 256): reaches enum lookup and echoes 64-unit prefix.
		tok130 := "X" + strings.Repeat("a", 129)
		rec130, out130 := postJSON("/wallet/getaccount", `{"type":"`+tok130+`"}`)
		want130 := `1:9: Enum type "protocol.AccountType" has no value named "` + tok130[:64] + `...(truncated)".`
		if rec130.Code != 200 || out130["Error"] != want130 {
			t.Fatalf("P3-R20-08 130-char enum = (%d, %+v), want %q", rec130.Code, out130, want130)
		}
		// Quoted JSON string "Xbbb..." (255 chars -> token len 257 > 256): rejected before lookup with max 256.
		tok255 := "X" + strings.Repeat("b", 254)
		rec257, out257 := postJSON("/wallet/getaccount", `{"type":"`+tok255+`"}`)
		want257 := `1:9: Enum token is too long: length 257, max 256`
		if rec257.Code != 200 || out257["Error"] != want257 {
			t.Fatalf("P3-R20-08 257-unit enum token = (%d, %+v), want %q", rec257.Code, out257, want257)
		}
	})

	// P2-R21-04: Unpaired UTF-16 surrogates survive writeCompactJSON & stringified-container
	// extraction so JsonFormat.merge rejects them on protobuf STRING fields (e.g. Any.type_url)
	// while still converting them to '?' on visible BYTES name fields.
	t.Run("P2-R21-04_unpaired_surrogate_rejection_and_bytes_name_control", func(t *testing.T) {
		const (
			directBad      = `{"raw_data":{"timestamp":2,"contract":[{"type":"TransferContract","parameter":{"type_url":"abc\uD800","value":{"amount":1}}}]}}`
			stringifiedBad = `{"raw_data":"{\"timestamp\":2,\"contract\":[{\"type\":\"TransferContract\",\"parameter\":{\"type_url\":\"abc\uD800\",\"value\":{\"amount\":1}}}]}"}`
			wantSubstr     = `String field google.protobuf.Any.type_url contains an unpaired surrogate`
		)
		for _, body := range []struct {
			name string
			raw  string
		}{
			{"direct", directBad},
			{"stringified_raw_data", stringifiedBad},
		} {
			for _, ep := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist", "/wallet/broadcasttransaction"} {
				rec, out := postJSON(ep, body.raw)
				errMsg, _ := out["Error"].(string)
				if rec.Code != 200 || !strings.Contains(errMsg, wantSubstr) {
					t.Fatalf("P2-R21-04 %s %s = (%d, %+v), want Error containing %q", ep, body.name, rec.Code, out, wantSubstr)
				}
			}
		}

		// Control: visible BYTES name field STILL converts lone surrogate to '?' (both direct & stringified).
		for _, body := range []struct {
			name string
			raw  string
		}{
			{"direct_bytes_name", `{"raw_data":{"contract":[],"auths":[{"account":{"name":"hello\uD800world"}}]},"visible":true}`},
			{"stringified_bytes_name", `{"raw_data":"{\"contract\":[],\"auths\":[{\"account\":{\"name\":\"hello\uD800world\"}}]}","visible":true}`},
		} {
			rec, out := postJSON("/wallet/getsignweight", body.raw)
			if rec.Code != 200 {
				t.Fatalf("P2-R21-04 control %s status = %d body=%s", body.name, rec.Code, rec.Body.String())
			}
			txExt, _ := out["transaction"].(map[string]any)
			innerTx, _ := txExt["transaction"].(map[string]any)
			rawData, _ := innerTx["raw_data"].(map[string]any)
			auths, _ := rawData["auths"].([]any)
			if len(auths) != 1 {
				t.Fatalf("P2-R21-04 control %s auths = %+v", body.name, out)
			}
			acct, _ := auths[0].(map[string]any)["account"].(map[string]any)
			if acct["name"] != "hello?world" {
				t.Fatalf("P2-R21-04 control %s account.name = %#v, want %q", body.name, acct["name"], "hello?world")
			}
		}
	})

	// P2-R21-08: /wallet/createCommonTransaction preserves Java LinkedHashMap insertion order
	// (first-seen position, last-wins value, explicit key+value varints) for ProposalCreateContract.parameters.
	t.Run("P2-R21-08_createCommonTransaction_ordered_proposal_parameters", func(t *testing.T) {
		propAny, _ := anypb.New(&contractpb.ProposalCreateContract{})
		propAny.TypeUrl = "type.googleapis.com/protocol.ProposalCreateContract"
		stub.contractTxByBuilder = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_ProposalCreateContract,
					Parameter: propAny,
				}},
				Timestamp:  1700000000000,
				Expiration: 1700000060000,
			},
		}
		t.Cleanup(func() { stub.contractTxByBuilder = nil })

		extractAnyValHex := func(body string) (string, string) {
			t.Helper()
			rec, out := postJSON("/wallet/createCommonTransaction", body)
			if rec.Code != 200 || out["Error"] != nil {
				t.Fatalf("createCommonTransaction(%s) = (%d, %+v)", body, rec.Code, out)
			}
			rawHex, _ := out["raw_data_hex"].(string)
			txID, _ := out["txID"].(string)
			rawBytes, err := hex.DecodeString(rawHex)
			if err != nil {
				t.Fatalf("decode raw_data_hex %q: %v", rawHex, err)
			}
			var rawPB corepb.TransactionRaw
			if err := proto.Unmarshal(rawBytes, &rawPB); err != nil {
				t.Fatalf("unmarshal TransactionRaw: %v", err)
			}
			if len(rawPB.GetContract()) != 1 {
				t.Fatalf("expected 1 contract, got %d", len(rawPB.GetContract()))
			}
			return hex.EncodeToString(rawPB.GetContract()[0].GetParameter().GetValue()), txID
		}

		// Duplicate key 2 keeps first-seen position (before 1) with last-wins value (9).
		valHex1, txID1 := extractAnyValHex(`{"contractType":"ProposalCreateContract","parameters":[{"key":2,"value":7},{"key":1,"value":5},{"key":2,"value":9}]}`)
		if valHex1 != "120408021009120408011005" {
			t.Fatalf("P2-R21-08 dup-override Any.value = %s, want 120408021009120408011005", valHex1)
		}
		// Reverse order (1 then 2) produces distinct wire bytes and distinct txID.
		valHex2, txID2 := extractAnyValHex(`{"contractType":"ProposalCreateContract","parameters":[{"key":1,"value":5},{"key":2,"value":9}]}`)
		if valHex2 != "120408011005120408021009" || txID1 == txID2 {
			t.Fatalf("P2-R21-08 reverse order = (val=%s, txID1=%s, txID2=%s), want 120408011005120408021009 with distinct txIDs", valHex2, txID1, txID2)
		}
		// Defaulted key (0) and defaulted value (0) both emit explicit field 1 & field 2 varints.
		valHex3, _ := extractAnyValHex(`{"contractType":"ProposalCreateContract","parameters":[{"value":1},{"key":5}]}`)
		if valHex3 != "120408001001120408051000" {
			t.Fatalf("P2-R21-08 defaulted key/val Any.value = %s, want 120408001001120408051000", valHex3)
		}
	})

	// P2-R22-01: Direct signing evaluators on absent raw_data (2a10e201050a015a1001e201050a01411002)
	// and HTTP /wallet/getsignweight & /wallet/getapprovedlist on empty raw_data emit canonical
	// empty-raw SHA-256("") txid (e3b0c442...) inside TransactionExtention before reporting no contract.
	t.Run("P2-R22-01_absent_and_empty_raw_data_signing_evaluators", func(t *testing.T) {
		const wantEmptySHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		absentBytes, _ := hex.DecodeString("2a10e201050a015a1001e201050a01411002")
		var absentTx corepb.Transaction
		if err := proto.Unmarshal(absentBytes, &absentTx); err != nil {
			t.Fatalf("unmarshal absent tx: %v", err)
		}
		sw := tronapi.EvaluateTransactionSignWeight(stub, &absentTx)
		if sw.GetTransaction() == nil || hex.EncodeToString(sw.GetTransaction().GetTxid()) != wantEmptySHA ||
			sw.GetResult().GetCode() != apipb.TransactionSignWeight_Result_OTHER_ERROR ||
			sw.GetResult().GetMessage() != "Invalid transaction: no valid contract" {
			t.Fatalf("EvaluateTransactionSignWeight(absent) = %+v, want txid=%s + no valid contract", sw, wantEmptySHA)
		}
		al := tronapi.EvaluateTransactionApprovedList(stub, &absentTx)
		if al.GetTransaction() == nil || hex.EncodeToString(al.GetTransaction().GetTxid()) != wantEmptySHA ||
			al.GetResult().GetCode() != apipb.TransactionApprovedList_Result_OTHER_ERROR ||
			al.GetResult().GetMessage() != "Invalid transaction: no valid contract" {
			t.Fatalf("EvaluateTransactionApprovedList(absent) = %+v, want txid=%s + no valid contract", al, wantEmptySHA)
		}
		if swNil := tronapi.EvaluateTransactionSignWeight(stub, nil); swNil.GetTransaction() != nil ||
			swNil.GetResult().GetCode() != apipb.TransactionSignWeight_Result_OTHER_ERROR {
			t.Fatalf("EvaluateTransactionSignWeight(nil) = %+v, want OTHER_ERROR + nil ext", swNil)
		}
		if alNil := tronapi.EvaluateTransactionApprovedList(stub, nil); alNil.GetTransaction() != nil ||
			alNil.GetResult().GetCode() != apipb.TransactionApprovedList_Result_OTHER_ERROR {
			t.Fatalf("EvaluateTransactionApprovedList(nil) = %+v, want OTHER_ERROR + nil ext", alNil)
		}
		for _, ep := range []string{"/wallet/getsignweight", "/wallet/getapprovedlist"} {
			rec, out := postJSON(ep, `{"raw_data":{"contract":[]}}`)
			txExt, _ := out["transaction"].(map[string]any)
			resObj, _ := out["result"].(map[string]any)
			if rec.Code != 200 || txExt["txid"] != wantEmptySHA || resObj["message"] != "Invalid transaction: no valid contract" {
				t.Fatalf("P2-R22-01 HTTP %s empty raw_data = (%d, %+v), want txid=%s + no valid contract", ep, rec.Code, out, wantEmptySHA)
			}
		}
	})
}
