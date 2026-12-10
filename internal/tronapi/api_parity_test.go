package tronapi_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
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
	rawDataBytes, _ := proto.Marshal(signedTx.RawData)
	txBody, _ := json.Marshal(map[string]any{
		"raw_data_hex": hex.EncodeToString(rawDataBytes),
		"signature":    []string{hex.EncodeToString(signedTx.Signature[0])},
	})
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
