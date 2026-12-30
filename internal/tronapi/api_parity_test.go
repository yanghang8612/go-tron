package tronapi_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/cloudflare/circl/sign/mldsa/mldsa44"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type parityHTTPBackend struct {
	stubBackend
	accounts       map[common.Address]*types.Account
	memoFeePrices  string
	totalTx        int64
	solidBlockNum  uint64
	pbftBlockNum   int64
	broadcastedTxs []*types.Transaction
	marketOrders   []*corepb.MarketOrder
}

func (p *parityHTTPBackend) CurrentBlock() *types.Block {
	var best *types.Block
	for _, b := range p.blocks {
		if best == nil || b.Number() > best.Number() {
			best = b
		}
	}
	return best
}

func (p *parityHTTPBackend) GetAccount(addr common.Address) (*types.Account, error) {
	if p.accounts != nil {
		if acc, ok := p.accounts[addr]; ok {
			return acc, nil
		}
	}
	return nil, nil
}

func (p *parityHTTPBackend) GetMemoFeePrices() (string, error) {
	return p.memoFeePrices, nil
}

func (p *parityHTTPBackend) TotalTransaction() (int64, error) {
	return p.totalTx, nil
}

func (p *parityHTTPBackend) SolidifiedBlockNum() uint64 {
	return p.solidBlockNum
}

func (p *parityHTTPBackend) LatestPbftBlockNum() (int64, error) {
	return p.pbftBlockNum, nil
}

func (p *parityHTTPBackend) BroadcastTransaction(tx *types.Transaction) error {
	p.broadcastedTxs = append(p.broadcastedTxs, tx)
	return nil
}

func (p *parityHTTPBackend) GetMarketOrdersByAccount(addr common.Address) ([]*corepb.MarketOrder, error) {
	return p.marketOrders, nil
}

func (p *parityHTTPBackend) GetMarketOrdersByAccountAt(addr common.Address, blockNum uint64) ([]*corepb.MarketOrder, error) {
	return p.marketOrders, nil
}

func (p *parityHTTPBackend) GetBlocksByRange(start, end uint64) ([]*types.Block, error) {
	var out []*types.Block
	for n := start; n < end; n++ {
		if b, ok := p.blocks[n]; ok {
			out = append(out, b)
		}
	}
	return out, nil
}

func makeSignedTransferTx(t *testing.T, key *ecdsa.PrivateKey, to common.Address, amount int64) *corepb.Transaction {
	t.Helper()
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	tc := &contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		Amount:       amount,
	}
	tx, err := tronapi.BuildTransaction(10, make([]byte, 32), 1700000000000, corepb.Transaction_Contract_TransferContract, tc, 0)
	if err != nil {
		t.Fatalf("BuildTransaction: %v", err)
	}
	rawBytes, err := proto.Marshal(tx.RawData)
	if err != nil {
		t.Fatalf("marshal raw: %v", err)
	}
	h := sha256.Sum256(rawBytes)
	sig, err := ethcrypto.Sign(h[:], key)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	tx.Signature = [][]byte{sig}
	return tx
}

func TestHTTPParityEndpoints(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ownerAddr := crypto.PubkeyToAddress(&key.PublicKey)
	toAddr := common.BytesToAddress(common.FromHex("412222222222222222222222222222222222222222"))
	contractAddr := common.BytesToAddress(common.FromHex("413333333333333333333333333333333333333333"))

	b1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 1000}},
		Transactions: []*corepb.Transaction{
			{RawData: &corepb.TransactionRaw{Timestamp: 1000}},
		},
	})
	b2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: 4000}},
		Transactions: []*corepb.Transaction{
			{RawData: &corepb.TransactionRaw{Timestamp: 4000}},
		},
	})
	b3 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 3, Timestamp: 7000}},
		Transactions: []*corepb.Transaction{
			{RawData: &corepb.TransactionRaw{Timestamp: 7000}},
		},
	})

	ownerAcc := types.NewAccount(ownerAddr, corepb.AccountType_Normal)
	ownerAcc.SetBalance(100_000_000)

	be := &parityHTTPBackend{
		stubBackend: stubBackend{
			blocks: map[uint64]*types.Block{1: b1, 2: b2, 3: b3},
			contracts: map[common.Address]*contractpb.SmartContract{
				contractAddr: {
					ContractAddress: contractAddr[:],
					Bytecode:        []byte{0x60, 0x80},
					Name:            "ParityContract",
				},
			},
			canDelegate: &tronapi.CanDelegateInfo{CanDelegateSize: 5_000_000},
			blockBalanceTrace: &contractpb.BlockBalanceTrace{
				BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{Number: 2},
			},
		},
		accounts:      map[common.Address]*types.Account{ownerAddr: ownerAcc},
		memoFeePrices: "0:0,1700000000000:1000000",
		totalTx:       123456,
		solidBlockNum: 2,
		pbftBlockNum:  1,
		marketOrders: []*corepb.MarketOrder{
			{OrderId: []byte{0xaa, 0xbb}, OwnerAddress: ownerAddr[:]},
		},
	}

	mux := http.NewServeMux()
	tronapi.NewAPI(be).RegisterRoutes(mux)

	doJSON := func(method, target, body string) (int, map[string]any) {
		t.Helper()
		var rdr *bytes.Reader
		if body != "" {
			rdr = bytes.NewReader([]byte(body))
		} else {
			rdr = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, target, rdr)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s %s: unmarshal %q: %v", method, target, rec.Body.String(), err)
		}
		return rec.Code, out
	}

	// 1. /wallet/getblock (detail=false omits transactions, detail=true includes them)
	_, m := doJSON(http.MethodGet, "/wallet/getblock?id_or_num=3&detail=false", "")
	if m["blockID"] == "" || m["transactions"] != nil {
		t.Fatalf("/wallet/getblock detail=false unexpected: %#v", m)
	}
	_, m = doJSON(http.MethodPost, "/wallet/getblock", `{"id_or_num":"3","detail":true}`)
	if m["transactions"] == nil {
		t.Fatalf("/wallet/getblock detail=true missing transactions: %#v", m)
	}
	// /walletsolidity/getblock clamps to solidBlockNum=2
	_, m = doJSON(http.MethodGet, "/walletsolidity/getblock?id_or_num=3&detail=true", "")
	if len(m) != 0 {
		t.Fatalf("/walletsolidity/getblock above solid bound should return {}, got %#v", m)
	}
	_, m = doJSON(http.MethodGet, "/walletsolidity/getblock?detail=false", "")
	if m["block_header"] == nil {
		t.Fatalf("/walletsolidity/getblock latest should return solid block, got %#v", m)
	}
	// /walletpbft/getblock clamps to pbftBlockNum=1
	_, m = doJSON(http.MethodGet, "/walletpbft/getblock?id_or_num=2&detail=true", "")
	if len(m) != 0 {
		t.Fatalf("/walletpbft/getblock above pbft bound should return {}, got %#v", m)
	}

	// 2. /wallet*/getblockbylatestnum
	_, m = doJSON(http.MethodPost, "/wallet/getblockbylatestnum", `{"num":2}`)
	blks, ok := m["block"].([]any)
	if !ok || len(blks) != 2 {
		t.Fatalf("/wallet/getblockbylatestnum expected 2 blocks, got %#v", m)
	}
	_, m = doJSON(http.MethodGet, "/walletsolidity/getblockbylatestnum?num=1", "")
	if blks, ok := m["block"].([]any); !ok || len(blks) != 1 {
		t.Fatalf("/walletsolidity/getblockbylatestnum expected 1 block, got %#v", m)
	}
	_, m = doJSON(http.MethodGet, "/walletpbft/getblockbylatestnum?num=1", "")
	if blks, ok := m["block"].([]any); !ok || len(blks) != 1 {
		t.Fatalf("/walletpbft/getblockbylatestnum expected 1 block, got %#v", m)
	}

	// 3. /wallet*/getcandelegatedmaxsize
	for _, prefix := range []string{"/wallet", "/walletsolidity", "/walletpbft"} {
		_, m = doJSON(http.MethodPost, prefix+"/getcandelegatedmaxsize",
			`{"owner_address":"`+hex.EncodeToString(ownerAddr[:])+`","type":0}`)
		if m["max_size"] != float64(5_000_000) {
			t.Fatalf("%s/getcandelegatedmaxsize expected max_size=5000000, got %#v", prefix, m)
		}
	}

	// 4. /wallet*/getmarketorderbyaccount with java-tron's "value" field
	for _, prefix := range []string{"/wallet", "/walletsolidity", "/walletpbft"} {
		_, m = doJSON(http.MethodPost, prefix+"/getmarketorderbyaccount",
			`{"value":"`+hex.EncodeToString(ownerAddr[:])+`"}`)
		if m["orders"] == nil {
			t.Fatalf("%s/getmarketorderbyaccount expected orders, got %#v", prefix, m)
		}
	}

	// 5. /wallet/getblockbalance
	_, m = doJSON(http.MethodPost, "/wallet/getblockbalance", `{"number":2,"hash":"0000000000000000000000000000000000000000000000000000000000000002"}`)
	if m["block_identifier"] == nil {
		t.Fatalf("/wallet/getblockbalance unexpected: %#v", m)
	}

	// 6. /wallet/broadcasthex
	signedTx := makeSignedTransferTx(t, key, toAddr, 1000)
	txBytes, _ := proto.Marshal(signedTx)
	_, m = doJSON(http.MethodPost, "/wallet/broadcasthex", `{"transaction":"`+hex.EncodeToString(txBytes)+`"}`)
	if m["result"] != true || m["code"] != "SUCCESS" || m["txid"] == "" {
		t.Fatalf("/wallet/broadcasthex unexpected: %#v", m)
	}
	if len(be.broadcastedTxs) != 1 {
		t.Fatalf("expected 1 broadcasted tx, got %d", len(be.broadcastedTxs))
	}

	// 7. /wallet/getcontractinfo
	_, m = doJSON(http.MethodPost, "/wallet/getcontractinfo", `{"value":"`+hex.EncodeToString(contractAddr[:])+`"}`)
	if m["smart_contract"] == nil || m["runtimecode"] != "6080" {
		t.Fatalf("/wallet/getcontractinfo unexpected: %#v", m)
	}

	// 8. /wallet/totaltransaction
	_, m = doJSON(http.MethodGet, "/wallet/totaltransaction", "")
	if m["num"] != float64(123456) {
		t.Fatalf("/wallet/totaltransaction unexpected: %#v", m)
	}

	// 9. /wallet/unfreezeasset
	_, m = doJSON(http.MethodPost, "/wallet/unfreezeasset", `{"owner_address":"`+hex.EncodeToString(ownerAddr[:])+`"}`)
	if m["txID"] == "" {
		t.Fatalf("/wallet/unfreezeasset unexpected: %#v", m)
	}

	// 10. /wallet/getmemofee
	_, m = doJSON(http.MethodGet, "/wallet/getmemofee", "")
	if m["prices"] != "0:0,1700000000000:1000000" {
		t.Fatalf("/wallet/getmemofee unexpected: %#v", m)
	}

	// 11. /wallet/getsignweight & /wallet/getapprovedlist (real ECDSA signature!)
	txMap := tronapi.MarshalTransactionMap(signedTx, false)
	txBody, _ := json.Marshal(txMap)
	_, m = doJSON(http.MethodPost, "/wallet/getsignweight", string(txBody))
	if m["current_weight"] != float64(1) {
		t.Fatalf("/wallet/getsignweight expected current_weight=1, got %#v", m)
	}
	approvedList, ok := m["approved_list"].([]any)
	if !ok || len(approvedList) != 1 || approvedList[0] != hex.EncodeToString(ownerAddr[:]) {
		t.Fatalf("/wallet/getsignweight unexpected approved_list: %#v", m)
	}
	_, m = doJSON(http.MethodPost, "/wallet/getapprovedlist", string(txBody))
	approvedList, ok = m["approved_list"].([]any)
	if !ok || len(approvedList) != 1 || approvedList[0] != hex.EncodeToString(ownerAddr[:]) {
		t.Fatalf("/wallet/getapprovedlist unexpected: %#v", m)
	}

	// 12. /wallet/createCommonTransaction
	_, m = doJSON(http.MethodPost, "/wallet/createCommonTransaction", `{
		"contractType": "TransferContract",
		"owner_address": "`+hex.EncodeToString(ownerAddr[:])+`",
		"to_address": "`+hex.EncodeToString(toAddr[:])+`",
		"amount": 5000,
		"Permission_id": 2
	}`)
	if m["txID"] == "" {
		t.Fatalf("/wallet/createCommonTransaction unexpected: %#v", m)
	}

	// 13. /walletsolidity/getnodeinfo & /walletpbft/getnodeinfo
	for _, path := range []string{"/walletsolidity/getnodeinfo", "/walletpbft/getnodeinfo"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s expected 200, got %d", path, rec.Code)
		}
	}
}

type prunedHistoryErr string

func (e prunedHistoryErr) Error() string       { return string(e) }
func (e prunedHistoryErr) PrunedHistory() bool { return true }

type auditHardeningBackend struct {
	parityHTTPBackend
	contractInfo      map[common.Address]*contractpb.SmartContractDataWrapper
	contractInfoErr   error
	accountErr        error
	validateErr       error
	canDelegateErr    error
	marketOrdersAtErr error
}

func (a *auditHardeningBackend) GetAccount(addr common.Address) (*types.Account, error) {
	if a.accountErr != nil {
		return nil, a.accountErr
	}
	return a.parityHTTPBackend.GetAccount(addr)
}

func (a *auditHardeningBackend) GetContractInfo(addr common.Address) (*contractpb.SmartContractDataWrapper, error) {
	if a.contractInfoErr != nil {
		return nil, a.contractInfoErr
	}
	if a.contractInfo != nil {
		if w, ok := a.contractInfo[addr]; ok {
			return w, nil
		}
	}
	return nil, errors.New("contract not found")
}

func (a *auditHardeningBackend) ValidateTransaction(tx *types.Transaction) error {
	return a.validateErr
}

func (a *auditHardeningBackend) CanDelegateResourceAt(addr common.Address, amount int64, resource corepb.ResourceCode, blockNum uint64) (*tronapi.CanDelegateInfo, error) {
	if a.canDelegateErr != nil {
		return nil, a.canDelegateErr
	}
	return a.parityHTTPBackend.CanDelegateResourceAt(addr, amount, resource, blockNum)
}

func (a *auditHardeningBackend) GetMarketOrdersByAccountAt(addr common.Address, blockNum uint64) ([]*corepb.MarketOrder, error) {
	if a.marketOrdersAtErr != nil {
		return nil, a.marketOrdersAtErr
	}
	return a.parityHTTPBackend.GetMarketOrdersByAccountAt(addr, blockNum)
}

func (a *auditHardeningBackend) BuildContractTransaction(contractType corepb.Transaction_Contract_ContractType, contract proto.Message, feeLimit int64) (*corepb.Transaction, error) {
	return tronapi.BuildTransaction(1, make([]byte, 32), 1700000000000, contractType, contract, feeLimit)
}

func TestHTTPParityAuditHardening(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	ownerAddr := crypto.PubkeyToAddress(&key.PublicKey)
	toAddr := common.BytesToAddress(common.FromHex("412222222222222222222222222222222222222222"))
	contractAddr := common.BytesToAddress(common.FromHex("413333333333333333333333333333333333333333"))

	ownerAcc := types.NewAccount(ownerAddr, corepb.AccountType_Normal)
	ownerAcc.Proto().IsWitness = true
	ownerAcc.Proto().WitnessPermission = &corepb.Permission{
		Type:      corepb.Permission_Witness,
		Id:        1,
		Threshold: 1,
		Keys:      []*corepb.Key{{Address: ownerAddr[:], Weight: 1}},
	}
	// Active permission id=2 with empty Operations (MUST deny all operations!).
	ownerAcc.Proto().ActivePermission = []*corepb.Permission{
		{
			Type:       corepb.Permission_Active,
			Id:         2,
			Threshold:  1,
			Operations: nil,
			Keys:       []*corepb.Key{{Address: ownerAddr[:], Weight: 1}},
		},
		{
			Type:       corepb.Permission_Active,
			Id:         3,
			Threshold:  math.MaxInt64,
			Operations: []byte{0xff},
			Keys: []*corepb.Key{
				{Address: ownerAddr[:], Weight: math.MaxInt64},
			},
		},
	}

	be := &auditHardeningBackend{
		parityHTTPBackend: parityHTTPBackend{
			stubBackend: stubBackend{
				blocks: map[uint64]*types.Block{
					1: types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 1000}}}),
				},
			},
			accounts:      map[common.Address]*types.Account{ownerAddr: ownerAcc},
			solidBlockNum: 1,
			marketOrders: []*corepb.MarketOrder{
				{OrderId: []byte{0xaa}, OwnerAddress: ownerAddr[:]},
			},
		},
		contractInfo: map[common.Address]*contractpb.SmartContractDataWrapper{
			contractAddr: {
				SmartContract: &contractpb.SmartContract{ContractAddress: contractAddr[:], Bytecode: []byte{0x60, 0x00}},
				Runtimecode:   []byte{0x60, 0x80, 0xfe},
				ContractState: &contractpb.ContractState{EnergyUsage: 1234, EnergyFactor: 2000, UpdateCycle: 7},
			},
		},
	}

	srv := tronapi.NewServerWithOptions(be, 0, tronapi.ServerOptions{MaxRequestSize: 1024})
	handler := srv.Handler()

	// 1. Oversized HTTP body returns 413 Request Entity Too Large (API-C3).
	bigBody := strings.Repeat("a", 2048)
	reqBig := httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(`{"id_or_num":"`+bigBody+`"}`))
	recBig := httptest.NewRecorder()
	handler.ServeHTTP(recBig, reqBig)
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d (%s)", recBig.Code, recBig.Body.String())
	}

	// 2. signweight & approvedlist: Java v=27/28 + 66-byte signature, visible=true Base58 approved_list,
	//    nested txID/raw_data_hex, and structured raw_data without raw_data_hex (API-H1, API-M2).
	signedTx := makeSignedTransferTx(t, key, toAddr, 1000)
	sigV27 := append([]byte(nil), signedTx.Signature[0]...)
	sigV27[64] += 27              // standard TRON v = 27/28
	sigV27 = append(sigV27, 0x00) // 66-byte signature accepted by java-tron
	rawDataBytes, _ := proto.Marshal(signedTx.RawData)
	txMapV27 := tronapi.MarshalTransactionMap(signedTx, true)
	txMapV27["signature"] = []string{hex.EncodeToString(sigV27)}
	txMapV27["visible"] = true
	bodyV27, _ := json.Marshal(txMapV27)
	recSW := httptest.NewRecorder()
	handler.ServeHTTP(recSW, httptest.NewRequest(http.MethodPost, "/wallet/getsignweight", bytes.NewReader(bodyV27)))
	var swOut map[string]any
	if err := json.Unmarshal(recSW.Body.Bytes(), &swOut); err != nil {
		t.Fatalf("unmarshal signweight: %v (%s)", err, recSW.Body.String())
	}
	if swOut["current_weight"] != float64(1) {
		t.Fatalf("v=27/28 66B sig failed signweight: %#v", swOut)
	}
	wantB58 := crypto.AddressToBase58(ownerAddr)
	al, _ := swOut["approved_list"].([]any)
	if len(al) != 1 || al[0] != wantB58 {
		t.Fatalf("visible=true approved_list expected Base58 %s, got %#v", wantB58, al)
	}
	nestedTx := swOut["transaction"].(map[string]any)["transaction"].(map[string]any)
	if nestedTx["txID"] == nil || nestedTx["raw_data_hex"] != hex.EncodeToString(rawDataBytes) {
		t.Fatalf("nested transaction missing txID/raw_data_hex: %#v", nestedTx)
	}

	// 3. signweight rejects WitnessPermission (id=1), empty ActivePermission.Operations (id=2),
	//    and duplicate signer (API-H2).
	for _, permID := range []int32{1, 2} {
		txCopy := proto.Clone(signedTx).(*corepb.Transaction)
		txCopy.RawData.Contract[0].PermissionId = permID
		res := tronapi.EvaluateTransactionSignWeight(be, txCopy)
		if res.Result.Code != 4 { // PERMISSION_ERROR
			t.Fatalf("permID=%d should be rejected with PERMISSION_ERROR, got %v (%s)", permID, res.Result.Code, res.Result.Message)
		}
	}
	dupTx := proto.Clone(signedTx).(*corepb.Transaction)
	dupTx.Signature = [][]byte{signedTx.Signature[0], sigV27}
	dupRes := tronapi.EvaluateTransactionSignWeight(be, dupTx)
	if dupRes.Result.Code != 4 { // PERMISSION_ERROR
		t.Fatalf("duplicate signer must fail with PERMISSION_ERROR, got %v (%s)", dupRes.Result.Code, dupRes.Result.Message)
	}

	// Strict Java ECDSA recovery: reject invalid r=0/s=0 signatures cleanly.
	badSig := make([]byte, 65)
	badSig[63] = 1
	badSigTx := proto.Clone(signedTx).(*corepb.Transaction)
	badSigTx.Signature = [][]byte{badSig}
	badSigRes := tronapi.EvaluateTransactionSignWeight(be, badSigTx)
	if badSigRes.Result.Code == 0 || badSigRes.CurrentWeight != 0 {
		t.Fatalf("invalid r=0 signature must be rejected by strict Java recovery, got %+v", badSigRes)
	}

	// 4. Structured raw_data JSON accepted without raw_data_hex (API-M2) and preserves
	//    omitted parameter.type_url without synthesizing it (P2-R18-05).
	recStruct := httptest.NewRecorder()
	structBody := `{"raw_data":{"contract":[{"type":"TransferContract","parameter":{"value":{"owner_address":"` + wantB58 + `","to_address":"` + crypto.AddressToBase58(toAddr) + `","amount":100}}}],"timestamp":1700000000000,"expiration":1700000060000},"visible":true}`
	handler.ServeHTTP(recStruct, httptest.NewRequest(http.MethodPost, "/wallet/getapprovedlist", strings.NewReader(structBody)))
	if recStruct.Code != http.StatusOK {
		t.Fatalf("structured raw_data expected 200, got %d (%s)", recStruct.Code, recStruct.Body.String())
	}
	var structResp map[string]any
	if err := json.Unmarshal(recStruct.Body.Bytes(), &structResp); err != nil {
		t.Fatalf("unmarshal structured getapprovedlist: %v", err)
	}
	txWrap, ok := structResp["transaction"].(map[string]any)
	if !ok {
		t.Fatalf("structured getapprovedlist missing transaction wrapper: %+v", structResp)
	}
	innerStructTx, ok := txWrap["transaction"].(map[string]any)
	if !ok {
		t.Fatalf("structured getapprovedlist missing inner transaction: %+v", txWrap)
	}
	// §7.2 + P3-R19-02: Assert exact positive raw_data_hex (without synthesized type_url)
	// AND verify displayed raw_data.contract is [] because omitted type_url fails Any.unpack.
	tcParamBytes, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(&contractpb.TransferContract{
		OwnerAddress: ownerAddr[:],
		ToAddress:    toAddr[:],
		Amount:       100,
	})
	wantStructRaw, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(&corepb.TransactionRaw{
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: &anypb.Any{TypeUrl: "", Value: tcParamBytes},
		}},
		Expiration: 1700000060000,
		Timestamp:  1700000000000,
	})
	wantStructRawHex := hex.EncodeToString(wantStructRaw)
	rawHex, okRawHex := innerStructTx["raw_data_hex"].(string)
	if !okRawHex || rawHex != wantStructRawHex {
		t.Fatalf("structured getapprovedlist raw_data_hex = (%v, %q), want exact %q", okRawHex, rawHex, wantStructRawHex)
	}
	if rd, _ := innerStructTx["raw_data"].(map[string]any); rd == nil {
		t.Fatalf("structured getapprovedlist missing raw_data: %+v", innerStructTx)
	} else if cList, okC := rd["contract"].([]any); !okC || len(cList) != 0 {
		t.Fatalf("P3-R19-02 omitted-type_url displayed contract = (%v, %+v), want empty []", okC, rd["contract"])
	}

	// 5. createCommonTransaction preserves int64 > 2^53, ignores request-level extra_data/fee_limit
	// (matching CreateCommonTransactionServlet.java:43-47, P3-R20-04), accepts Unicode Permission_id,
	// and rejects invalid address.
	const bigAmount int64 = 9007199254740993 // 2^53 + 1
	recCommon := httptest.NewRecorder()
	commonBody := `{"contractType":"TransferContract","owner_address":"` + hex.EncodeToString(ownerAddr[:]) + `","to_address":"` + hex.EncodeToString(toAddr[:]) + `","amount":9007199254740993,"extra_data":"deadbeef","fee_limit":12345,"Permission_id":"３"}`
	reqCommon := httptest.NewRequest(http.MethodPost, "/wallet/createCommonTransaction", strings.NewReader(commonBody))
	reqCommon.Header.Set("Content-Type", "application/json; charset=utf-8")
	handler.ServeHTTP(recCommon, reqCommon)
	if recCommon.Code != http.StatusOK {
		t.Fatalf("createCommonTransaction big int64 expected 200, got %d (%s)", recCommon.Code, recCommon.Body.String())
	}
	dec := json.NewDecoder(bytes.NewReader(recCommon.Body.Bytes()))
	dec.UseNumber()
	var commonOut map[string]any
	if err := dec.Decode(&commonOut); err != nil {
		t.Fatal(err)
	}
	rawObj := commonOut["raw_data"].(map[string]any)
	if _, hasData := rawObj["data"]; hasData {
		t.Fatalf("P3-R20-04 createCommonTransaction must NOT apply extra_data, got raw_data.data=%#v", rawObj["data"])
	}
	if _, hasFeeLimit := rawObj["fee_limit"]; hasFeeLimit {
		t.Fatalf("P3-R20-04 createCommonTransaction must NOT apply fee_limit, got raw_data.fee_limit=%#v", rawObj["fee_limit"])
	}
	c0Common := rawObj["contract"].([]any)[0].(map[string]any)
	if permNum, _ := c0Common["Permission_id"].(json.Number).Int64(); permNum != 3 {
		t.Fatalf("P3-R20-04 Unicode Permission_id=\"３\" got %#v, want 3", c0Common["Permission_id"])
	}
	paramVal := c0Common["parameter"].(map[string]any)["value"].(map[string]any)
	gotAmt, _ := paramVal["amount"].(json.Number).Int64()
	if gotAmt != bigAmount {
		t.Fatalf("int64 precision lost: got %d, want %d", gotAmt, bigAmount)
	}
	// Invalid address must fail with Java servlet ParseException (HTTP 200 {"Error":"1:52: INVALID hex String"}\n),
	// never silently encode ASCII bytes!
	recBadAddr := httptest.NewRecorder()
	handler.ServeHTTP(recBadAddr, httptest.NewRequest(http.MethodPost, "/wallet/createCommonTransaction",
		strings.NewReader(`{"contractType":"TransferContract","owner_address":"NOT_A_VALID_ADDR","to_address":"`+hex.EncodeToString(toAddr[:])+`","amount":1}`)))
	var badAddrOut map[string]any
	_ = json.Unmarshal(recBadAddr.Body.Bytes(), &badAddrOut)
	if recBadAddr.Code != http.StatusOK || badAddrOut["Error"] != "1:52: INVALID hex String" {
		t.Fatalf("invalid address = (%d, %q), want HTTP 200 '1:52: INVALID hex String'", recBadAddr.Code, recBadAddr.Body.String())
	}

	// 6. getcontractinfo returns deployed runtimecode + contract_state and surfaces DB error as 500 (API-H4, API-M4).
	recCI := httptest.NewRecorder()
	handler.ServeHTTP(recCI, httptest.NewRequest(http.MethodPost, "/wallet/getcontractinfo",
		strings.NewReader(`{"value":"`+hex.EncodeToString(contractAddr[:])+`"}`)))
	var ciOut map[string]any
	if err := json.Unmarshal(recCI.Body.Bytes(), &ciOut); err != nil {
		t.Fatal(err)
	}
	if ciOut["runtimecode"] != "6080fe" || ciOut["contract_state"] == nil {
		t.Fatalf("getcontractinfo expected deployed runtimecode 6080fe and contract_state, got %#v", ciOut)
	}
	be.contractInfoErr = errors.New("pebble io error")
	recCIErr := httptest.NewRecorder()
	handler.ServeHTTP(recCIErr, httptest.NewRequest(http.MethodPost, "/wallet/getcontractinfo",
		strings.NewReader(`{"value":"`+hex.EncodeToString(contractAddr[:])+`"}`)))
	if recCIErr.Code != http.StatusInternalServerError {
		t.Fatalf("getcontractinfo DB error expected 500, got %d", recCIErr.Code)
	}
	be.contractInfoErr = nil

	// 7. broadcasthex encodes JsonFormat.printToString(tx, true) (without computed txID/raw_data_hex
	//    and with raw hex Any.value, NOT unpacked object) and raw UTF-8 error message (BroadcastHexServlet.java:53-54, P3-R18-03).
	be.validateErr = &tronapi.ContractValidateError{Msg: "bad tx"}
	txBytes, _ := proto.Marshal(signedTx)
	recBH := httptest.NewRecorder()
	handler.ServeHTTP(recBH, httptest.NewRequest(http.MethodPost, "/wallet/broadcasthex",
		strings.NewReader(`{"transaction":"`+hex.EncodeToString(txBytes)+`"}`)))
	var bhOut map[string]any
	if err := json.Unmarshal(recBH.Body.Bytes(), &bhOut); err != nil {
		t.Fatal(err)
	}
	if bhOut["message"] != "Contract validate error : bad tx" {
		t.Fatalf("broadcasthex message expected UTF-8 'bad tx', got %#v", bhOut["message"])
	}
	nestedTxStr, ok := bhOut["transaction"].(string)
	if !ok {
		t.Fatalf("broadcasthex transaction field not string: %T %+v", bhOut["transaction"], bhOut)
	}
	var nestedBH map[string]any
	if err := json.Unmarshal([]byte(nestedTxStr), &nestedBH); err != nil {
		t.Fatalf("broadcasthex nested transaction json: %v", err)
	}
	if _, hasTxID := nestedBH["txID"]; hasTxID {
		t.Fatalf("broadcasthex transaction should omit computed txID, got %s", nestedTxStr)
	}
	if _, hasRawHex := nestedBH["raw_data_hex"]; hasRawHex {
		t.Fatalf("broadcasthex transaction should omit computed raw_data_hex, got %s", nestedTxStr)
	}
	nestedRaw, ok := nestedBH["raw_data"].(map[string]any)
	if !ok {
		t.Fatalf("broadcasthex nested transaction missing raw_data: %+v", nestedBH)
	}
	nestedContracts, ok := nestedRaw["contract"].([]any)
	if !ok || len(nestedContracts) != 1 {
		t.Fatalf("broadcasthex nested contracts = %+v, want 1", nestedRaw["contract"])
	}
	c0, _ := nestedContracts[0].(map[string]any)
	p0, _ := c0["parameter"].(map[string]any)
	if valHex, ok := p0["value"].(string); !ok || valHex != hex.EncodeToString(signedTx.RawData.Contract[0].Parameter.Value) {
		t.Fatalf("broadcasthex nested parameter.value = %T(%#v), want raw hex string %q",
			p0["value"], p0["value"], hex.EncodeToString(signedTx.RawData.Contract[0].Parameter.Value))
	}
	be.validateErr = nil

	// 8. getcandelegatedmaxsize returns 410 Gone on pruned history, and getmarketorderbyaccount honors visible=true.
	be.canDelegateErr = prunedHistoryErr("pruned")
	recPruned := httptest.NewRecorder()
	handler.ServeHTTP(recPruned, httptest.NewRequest(http.MethodPost, "/walletsolidity/getcandelegatedmaxsize",
		strings.NewReader(`{"owner_address":"`+hex.EncodeToString(ownerAddr[:])+`"}`)))
	if recPruned.Code != http.StatusGone {
		t.Fatalf("pruned getcandelegatedmaxsize expected 410, got %d", recPruned.Code)
	}
	recMkt := httptest.NewRecorder()
	handler.ServeHTTP(recMkt, httptest.NewRequest(http.MethodPost, "/wallet/getmarketorderbyaccount",
		strings.NewReader(`{"value":"`+wantB58+`","visible":true}`)))
	var mktOut map[string]any
	if err := json.Unmarshal(recMkt.Body.Bytes(), &mktOut); err != nil {
		t.Fatal(err)
	}
	o0 := mktOut["orders"].([]any)[0].(map[string]any)
	if o0["owner_address"] != wantB58 {
		t.Fatalf("visible=true market order expected Base58 %s, got %#v", wantB58, o0["owner_address"])
	}
}

func TestHTTPPQAuthSig_SignWeightApprovedListAndBroadcast(t *testing.T) {
	var seed [mldsa44.SeedSize]byte
	for i := range seed {
		seed[i] = byte(i + 7)
	}
	pk, sk := mldsa44.NewKeyFromSeed(&seed)
	pkBytes, err := pk.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	pqAddr, err := pq.Address(corepb.PQScheme_ML_DSA_44, pkBytes)
	if err != nil {
		t.Fatal(err)
	}
	toAddr := common.Address{0x41, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22}

	ownerAcc := types.NewAccountFromPB(&corepb.Account{
		Address: pqAddr[:],
		OwnerPermission: &corepb.Permission{
			Type:      corepb.Permission_Owner,
			Id:        0,
			Threshold: 1,
			Keys:      []*corepb.Key{{Address: pqAddr[:], Weight: 1}},
		},
	})
	be := &parityHTTPBackend{
		accounts: map[common.Address]*types.Account{pqAddr: ownerAcc},
	}
	srv := tronapi.NewServer(be, 0)
	handler := srv.Handler()

	tc := &contractpb.TransferContract{
		OwnerAddress: pqAddr[:],
		ToAddress:    toAddr[:],
		Amount:       1000,
	}
	builtTx, err := tronapi.BuildTransaction(10, make([]byte, 32), 1700000000000, corepb.Transaction_Contract_TransferContract, tc, 0)
	if err != nil {
		t.Fatal(err)
	}
	rawBytes, err := proto.Marshal(builtTx.RawData)
	if err != nil {
		t.Fatal(err)
	}
	txHash := sha256.Sum256(rawBytes)
	sig := make([]byte, mldsa44.SignatureSize)
	if err := mldsa44.SignTo(sk, txHash[:], nil, false, sig); err != nil {
		t.Fatal(err)
	}

	wantB58 := crypto.AddressToBase58(pqAddr)
	pkHex := hex.EncodeToString(pkBytes)
	sigHex := hex.EncodeToString(sig)

	pqTxJSONMap := tronapi.MarshalTransactionMap(builtTx, true)
	pqRawDataJSON, _ := json.Marshal(pqTxJSONMap["raw_data"])
	rawDataField := string(pqRawDataJSON)

	// 1. /wallet/getsignweight with string scheme "ML_DSA_44" and numeric scheme 2.
	for _, schemeJSON := range []string{`"ML_DSA_44"`, `2`} {
		body := `{"raw_data":` + rawDataField + `,"pq_auth_sig":[{"scheme":` + schemeJSON + `,"public_key":"` + pkHex + `","signature":"` + sigHex + `"}],"visible":true}`
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/wallet/getsignweight", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("getsignweight scheme=%s status=%d body=%s", schemeJSON, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if res, _ := out["result"].(map[string]any); res["code"] != nil && res["code"] != "ENOUGH_PERMISSION" {
			t.Fatalf("getsignweight scheme=%s expected ENOUGH_PERMISSION, got %#v", schemeJSON, res)
		}
		if cw, _ := out["current_weight"].(float64); cw != 1 {
			t.Fatalf("getsignweight scheme=%s expected current_weight=1, got %#v", schemeJSON, out["current_weight"])
		}
		approved := out["approved_list"].([]any)
		if len(approved) != 1 || approved[0] != wantB58 {
			t.Fatalf("getsignweight scheme=%s expected approved_list=[%s], got %#v", schemeJSON, wantB58, approved)
		}
	}

	// 2. /wallet/getapprovedlist with PQ signature.
	recApp := httptest.NewRecorder()
	appBody := `{"raw_data":` + rawDataField + `,"pq_auth_sig":[{"scheme":"ML_DSA_44","public_key":"` + pkHex + `","signature":"` + sigHex + `"}],"visible":true}`
	handler.ServeHTTP(recApp, httptest.NewRequest(http.MethodPost, "/wallet/getapprovedlist", strings.NewReader(appBody)))
	if recApp.Code != http.StatusOK {
		t.Fatalf("getapprovedlist status=%d body=%s", recApp.Code, recApp.Body.String())
	}
	var appOut map[string]any
	if err := json.Unmarshal(recApp.Body.Bytes(), &appOut); err != nil {
		t.Fatal(err)
	}
	if res, _ := appOut["result"].(map[string]any); res["code"] != nil && res["code"] != "SUCCESS" {
		t.Fatalf("getapprovedlist expected SUCCESS, got %#v", res)
	}
	if approved := appOut["approved_list"].([]any); len(approved) != 1 || approved[0] != wantB58 {
		t.Fatalf("getapprovedlist expected [%s], got %#v", wantB58, approved)
	}

	// 3. /wallet/broadcasttransaction preserves pq_auth_sig onto corepb.Transaction.
	recBC := httptest.NewRecorder()
	handler.ServeHTTP(recBC, httptest.NewRequest(http.MethodPost, "/wallet/broadcasttransaction", strings.NewReader(appBody)))
	if recBC.Code != http.StatusOK {
		t.Fatalf("broadcasttransaction status=%d body=%s", recBC.Code, recBC.Body.String())
	}
	if len(be.broadcastedTxs) != 1 {
		t.Fatalf("expected 1 broadcasted tx, got %d", len(be.broadcastedTxs))
	}
	gotPQ := be.broadcastedTxs[0].Proto().GetPqAuthSig()
	if len(gotPQ) != 1 || gotPQ[0].Scheme != corepb.PQScheme_ML_DSA_44 || !bytes.Equal(gotPQ[0].PublicKey, pkBytes) || !bytes.Equal(gotPQ[0].Signature, sig) {
		t.Fatalf("broadcasttransaction did not preserve pq_auth_sig: %#v", gotPQ)
	}

	// 4. Invalid pq_auth_sig scheme or hex returns 400.
	for _, bad := range []string{
		`{"raw_data":` + rawDataField + `,"pq_auth_sig":[{"scheme":"NOT_A_SCHEME","public_key":"` + pkHex + `","signature":"` + sigHex + `"}],"visible":true}`,
		`{"raw_data":` + rawDataField + `,"pq_auth_sig":[{"scheme":"ML_DSA_44","public_key":"zzzz","signature":"` + sigHex + `"}],"visible":true}`,
	} {
		recBad := httptest.NewRecorder()
		handler.ServeHTTP(recBad, httptest.NewRequest(http.MethodPost, "/wallet/getsignweight", strings.NewReader(bad)))
		if recBad.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for malformed pq_auth_sig %s, got %d (%s)", bad, recBad.Code, recBad.Body.String())
		}
	}
}

func TestBlockListHTTPMatchesSingleBlockAcrossAnyBudget(t *testing.T) {
	owner := common.Address{0x41, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	to := common.Address{0x41, 20, 19, 18, 17, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}

	be := &parityHTTPBackend{
		stubBackend: stubBackend{blocks: make(map[uint64]*types.Block)},
	}
	// 21 blocks x 200 txs = 4,200 txs total, crossing 4095, 4096, and 4097 inside block 21.
	const numBlocks = 21
	const txsPerBlock = 200
	for i := 0; i < numBlocks; i++ {
		txs := make([]*corepb.Transaction, txsPerBlock)
		for j := 0; j < txsPerBlock; j++ {
			tc, err := anypb.New(&contractpb.TransferContract{
				OwnerAddress: owner.Bytes(),
				ToAddress:    to.Bytes(),
				Amount:       int64(1 + i*txsPerBlock + j),
			})
			if err != nil {
				t.Fatal(err)
			}
			txs[j] = &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Contract: []*corepb.Transaction_Contract{{
						Type:      corepb.Transaction_Contract_TransferContract,
						Parameter: tc,
					}},
				},
			}
		}
		num := uint64(i + 1)
		be.blocks[num] = types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(num)}},
			Transactions: txs,
		})
	}

	srv := tronapi.NewServer(be, 0)
	handler := srv.Handler()

	type parsedBlock struct {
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
	extractValues := func(t *testing.T, raw []byte) []any {
		t.Helper()
		var pb parsedBlock
		if err := json.Unmarshal(raw, &pb); err != nil {
			t.Fatalf("unmarshal block: %v", err)
		}
		out := make([]any, len(pb.Transactions))
		for i, tx := range pb.Transactions {
			out[i] = tx.RawData.Contract[0].Parameter.Value
		}
		return out
	}

	// Single-block baseline via /wallet/getblockbynum (visible=false).
	recSingle := httptest.NewRecorder()
	handler.ServeHTTP(recSingle, httptest.NewRequest(http.MethodPost, "/wallet/getblockbynum", strings.NewReader(`{"num":21}`)))
	if recSingle.Code != http.StatusOK {
		t.Fatalf("getblockbynum status=%d", recSingle.Code)
	}
	wantHex := extractValues(t, recSingle.Body.Bytes())

	// Single-block baseline via /wallet/getblock (visible=true, detail=true).
	recSingleVis := httptest.NewRecorder()
	handler.ServeHTTP(recSingleVis, httptest.NewRequest(http.MethodPost, "/wallet/getblock", strings.NewReader(`{"id_or_num":"21","detail":true,"visible":true}`)))
	if recSingleVis.Code != http.StatusOK {
		t.Fatalf("getblock visible status=%d", recSingleVis.Code)
	}
	wantVis := extractValues(t, recSingleVis.Body.Bytes())

	// 1. /wallet/getblockbylimitnext across all 21 blocks (4,200 txs).
	recLimit := httptest.NewRecorder()
	handler.ServeHTTP(recLimit, httptest.NewRequest(http.MethodPost, "/wallet/getblockbylimitnext", strings.NewReader(`{"startNum":1,"endNum":22}`)))
	if recLimit.Code != http.StatusOK {
		t.Fatalf("getblockbylimitnext status=%d", recLimit.Code)
	}
	var limitList struct {
		Block []json.RawMessage `json:"block"`
	}
	if err := json.Unmarshal(recLimit.Body.Bytes(), &limitList); err != nil {
		t.Fatalf("unmarshal getblockbylimitnext: %v", err)
	}
	if len(limitList.Block) != numBlocks {
		t.Fatalf("getblockbylimitnext len=%d, want %d", len(limitList.Block), numBlocks)
	}
	gotLimit := extractValues(t, limitList.Block[numBlocks-1])
	for i := range wantHex {
		if _, ok := gotLimit[i].(map[string]any); !ok {
			t.Fatalf("getblockbylimitnext block 21 tx[%d]: got %T, want map[string]any", i, gotLimit[i])
		}
		if !reflect.DeepEqual(gotLimit[i], wantHex[i]) {
			t.Fatalf("getblockbylimitnext block 21 tx[%d]: got %#v, want %#v", i, gotLimit[i], wantHex[i])
		}
	}

	// 2. /wallet/getblockbylatestnum for both visible=false and visible=true.
	for _, visible := range []bool{false, true} {
		body := `{"num":21,"visible":false}`
		want := wantHex
		if visible {
			body = `{"num":21,"visible":true}`
			want = wantVis
		}
		recLatest := httptest.NewRecorder()
		handler.ServeHTTP(recLatest, httptest.NewRequest(http.MethodPost, "/wallet/getblockbylatestnum", strings.NewReader(body)))
		if recLatest.Code != http.StatusOK {
			t.Fatalf("getblockbylatestnum (visible=%v) status=%d", visible, recLatest.Code)
		}
		var latestList struct {
			Block []json.RawMessage `json:"block"`
		}
		if err := json.Unmarshal(recLatest.Body.Bytes(), &latestList); err != nil {
			t.Fatalf("unmarshal getblockbylatestnum (visible=%v): %v", visible, err)
		}
		if len(latestList.Block) != numBlocks {
			t.Fatalf("getblockbylatestnum (visible=%v) len=%d, want %d", visible, len(latestList.Block), numBlocks)
		}
		got := extractValues(t, latestList.Block[numBlocks-1])
		for i := range want {
			if _, ok := got[i].(map[string]any); !ok {
				t.Fatalf("getblockbylatestnum (visible=%v) block 21 tx[%d]: got %T, want map[string]any", visible, i, got[i])
			}
			if !reflect.DeepEqual(got[i], want[i]) {
				t.Fatalf("getblockbylatestnum (visible=%v) block 21 tx[%d]: got %#v, want %#v", visible, i, got[i], want[i])
			}
		}
	}
}
