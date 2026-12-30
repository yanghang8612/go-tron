package grpcapi_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestConcurrentLifecycleAndSolidityPort(t *testing.T) {
	b := &parityGRPCBackend{solidNum: 5, testBackend: testBackend{block: makeBlock(10), blocksByNum: map[uint64]*types.Block{5: makeBlock(5), 10: makeBlock(10)}}}
	srv := grpcapi.NewServerWithOptions(b, "127.0.0.1:0", grpcapi.ServerOptions{SolidityAddr: "127.0.0.1:0"})
	defer srv.Stop()
	var starts atomic.Int32
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if srv.Start() == nil {
				starts.Add(1)
			}
			srv.ListenAddr()
			srv.SolidityListenAddr()
		})
	}
	wg.Wait()
	if starts.Load() != 1 || srv.SolidityListenAddr() == srv.ListenAddr() {
		t.Fatalf("started %d times, primary %q, secondary %q", starts.Load(), srv.ListenAddr(), srv.SolidityListenAddr())
	}
	conn, err := grpc.NewClient(srv.SolidityListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := apipb.NewDatabaseClient(conn)
	ref, err := db.GetBlockReference(ctx, &apipb.EmptyMessage{})
	if err != nil || ref.GetBlockNum() != 5 {
		t.Fatalf("reference = %v, %v", ref, err)
	}
	block, err := db.GetBlockByNum(ctx, &apipb.NumberMessage{Num: 10})
	if err != nil || proto.Size(block) != 0 {
		t.Fatalf("above solid = %v, %v", block, err)
	}
	if _, err = apipb.NewWalletClient(conn).GetNowBlock(ctx, &apipb.EmptyMessage{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unexpected full wallet: %v", err)
	}
	count, err := apipb.NewWalletSolidityClient(conn).GetTransactionCountByBlockNum(ctx, &apipb.NumberMessage{Num: 10})
	if err != nil || count.GetNum() != -1 {
		t.Fatalf("count = %v, %v", count, err)
	}
	for range 16 {
		wg.Go(func() { srv.ListenAddr(); srv.Stop(); srv.SolidityListenAddr() })
		wg.Go(func() {
			if srv.Start() == nil {
				t.Error("duplicate start")
			}
		})
	}
	wg.Wait()
	if srv.ListenAddr() != "" || srv.SolidityListenAddr() != "" {
		t.Fatal("listeners still published")
	}
}

func TestCommonTransactionRawAnyAndDeployMetadata(t *testing.T) {
	b := &parityGRPCBackend{}
	s := grpcapi.NewServer(b, "")
	ctx := t.Context()
	owner := append([]byte{0x41}, bytes.Repeat([]byte{1}, 20)...)
	in := &contractpb.CreateSmartContract{OwnerAddress: owner, NewContract: &contractpb.SmartContract{OriginAddress: []byte("other"), ContractAddress: owner, CodeHash: []byte{3}, TrxHash: []byte{4}, Version: 1}}
	ext, err := s.DeployContract(ctx, in)
	var got contractpb.CreateSmartContract
	if err != nil || !ext.GetResult().GetResult() || ext.Transaction.RawData.Contract[0].Parameter.UnmarshalTo(&got) != nil || !proto.Equal(in, &got) {
		t.Fatalf("deploy %v, %v", ext, err)
	}
	for _, invalid := range []*contractpb.CreateSmartContract{nil, {}, {OwnerAddress: owner}} {
		ext, err = s.DeployContract(ctx, invalid)
		if err != nil || ext.GetResult().GetCode() != apipb.Return_CONTRACT_VALIDATE_ERROR || !strings.HasPrefix(string(ext.Result.Message), "Contract validate error : ") {
			t.Fatalf("invalid deploy: %v %v", ext, err)
		}
	}
	// Preserve an unknown prefix and the original order of the proposal map entries.
	for _, tc := range []struct {
		ct    corepb.Transaction_Contract_ContractType
		param *anypb.Any
		want  apipb.ReturnResponseCode
	}{
		{corepb.Transaction_Contract_TriggerSmartContract, &anypb.Any{TypeUrl: "opaque", Value: []byte{0xff}}, apipb.Return_SUCCESS},
		{corepb.Transaction_Contract_ProposalCreateContract, &anypb.Any{TypeUrl: "custom/protocol.ProposalCreateContract", Value: []byte{18, 4, 8, 2, 16, 3, 18, 4, 8, 1, 16, 4}}, apipb.Return_SUCCESS},
		{corepb.Transaction_Contract_CreateSmartContract, &anypb.Any{TypeUrl: "custom/protocol.CreateSmartContract"}, apipb.Return_OTHER_ERROR},
		{corepb.Transaction_Contract_CreateSmartContract, &anypb.Any{TypeUrl: "bad"}, apipb.Return_OTHER_ERROR},
		{corepb.Transaction_Contract_TransferContract, &anypb.Any{TypeUrl: "bad"}, apipb.Return_CONTRACT_VALIDATE_ERROR},
	} {
		tx := &corepb.Transaction{RawData: &corepb.TransactionRaw{FeeLimit: 11, Data: []byte{22}, Contract: []*corepb.Transaction_Contract{{Type: tc.ct, PermissionId: 3, Parameter: tc.param}}}}
		ext, err := s.CreateCommonTransaction(ctx, tx)
		if err != nil || ext.GetResult().GetCode() != tc.want {
			t.Fatalf("%s = %v %v", tc.ct, ext, err)
		}
		if tc.want == apipb.Return_SUCCESS {
			raw := ext.Transaction.RawData
			if raw.FeeLimit != 0 || len(raw.Data) != 0 || raw.Contract[0].PermissionId != 0 || !proto.Equal(raw.Contract[0].Parameter, tc.param) {
				t.Fatalf("changed input Any or retained outer fields: %v", raw)
			}
		}
	}
}

type movingIndex struct {
	parityGRPCBackend
	reads int
}

func (b *movingIndex) GetTransactionBlockNumByID(common.Hash) (uint64, bool, error) {
	b.reads++
	if b.reads%2 == 0 {
		return 11, true, nil
	}
	return 5, true, nil
}
func (b *movingIndex) GetTransactionInfoByID(common.Hash) (*corepb.TransactionInfo, error) {
	return &corepb.TransactionInfo{BlockNumber: 5}, nil
}
func (b *movingIndex) GetNodeInfo() *tronapi.NodeInfo { return nil }
func (b *movingIndex) GetAccountById(id []byte) (*types.Account, error) {
	return types.NewAccountFromPB(&corepb.Account{AccountId: id, LatestConsumeTime: 2}), nil
}
func (b *movingIndex) GenesisTimestamp() int64 { return 1000 }

func TestWalletLookupBoundariesAndNodeFallback(t *testing.T) {
	ctx := t.Context()
	b := &movingIndex{parityGRPCBackend: parityGRPCBackend{solidNum: 5, testBackend: testBackend{block: makeBlock(10), blocksByNum: map[uint64]*types.Block{5: makeBlock(5)}, tx: &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 1}}, assetErr: errors.New("unexpected asset read")}}}
	s := grpcapi.NewServer(b, "")
	sol := grpcapi.NewSolidityServer(b)
	id := &apipb.BytesMessage{Value: make([]byte, 32)}
	tx, err := sol.GetTransactionById(ctx, id)
	if err != nil || proto.Size(tx) != 0 || b.reads != 2 {
		t.Fatalf("moved transaction: %v %v", tx, err)
	}
	info, err := sol.GetTransactionInfoById(ctx, id)
	if err != nil || proto.Size(info) != 0 || b.reads != 4 {
		t.Fatalf("moved receipt: %v %v", info, err)
	}
	for _, n := range []int{31, 33} {
		tx, err = s.GetTransactionById(ctx, &apipb.BytesMessage{Value: make([]byte, n)})
		if err != nil || proto.Size(tx) != 0 {
			t.Fatalf("hash of %d bytes: %v %v", n, tx, err)
		}
	}
	for _, raw := range []string{"01", "0", "+1", "9223372036854775808", "18446744073709551617"} {
		ac, err := s.GetAssetIssueById(ctx, &apipb.BytesMessage{Value: []byte(raw)})
		if err != nil || proto.Size(ac) != 0 {
			t.Fatalf("asset %q = %v %v", raw, ac, err)
		}
	}
	acct, err := s.GetAccountById(ctx, &corepb.Account{Address: make([]byte, 21), AccountId: []byte("alice")})
	if err != nil || string(acct.AccountId) != "alice" || len(acct.FrozenV2) != 0 || acct.LatestConsumeTime != 7000 {
		t.Fatalf("by ID: %v %v", acct, err)
	}
	for _, wallet := range []interface {
		GetMarketOrderById(context.Context, *apipb.BytesMessage) (*corepb.MarketOrder, error)
	}{s, sol} {
		if order, err := wallet.GetMarketOrderById(ctx, nil); err != nil || order == nil || proto.Size(order) != 0 {
			t.Fatalf("empty order: %v %v", order, err)
		}
		if _, err := wallet.GetMarketOrderById(ctx, id); status.Code(err) != codes.Internal || status.Convert(err).Message() != "order not found in store" {
			t.Fatalf("missing order: %v", err)
		}
	}
	node, err := s.GetNodeInfo(ctx, nil)
	if err != nil || !strings.HasPrefix(node.Block, "Num:10,ID:") || !strings.HasPrefix(node.SolidityBlock, "Num:5,ID:") || node.GetConfigNodeInfo().GetCodeVersion() == "" || node.MachineInfo != nil {
		t.Fatalf("node info %v %v", node, err)
	}
}

type unavailableHistory struct{}

func (unavailableHistory) Error() string       { return "history pruned" }
func (unavailableHistory) PrunedHistory() bool { return true }

type marketBoundaryBackend struct{ testBackend }

func (b *marketBoundaryBackend) GetMarketPriceByPair([]byte, []byte) (*corepb.MarketPriceList, error) {
	return &corepb.MarketPriceList{Prices: make([]*corepb.MarketPrice, 1003)}, nil
}
func (b *marketBoundaryBackend) GetMarketOrderListByPair([]byte, []byte) ([]*corepb.MarketOrder, error) {
	return make([]*corepb.MarketOrder, 1003), nil
}
func (b *marketBoundaryBackend) GetMarketPairList() (*corepb.MarketOrderPairList, error) {
	return &corepb.MarketOrderPairList{OrderPair: make([]*corepb.MarketOrderPair, 1003)}, nil
}
func (b *marketBoundaryBackend) GetMarketOrderByIDAtContext(context.Context, []byte, uint64) (*corepb.MarketOrder, error) {
	return nil, unavailableHistory{}
}

func TestMarketLimitsAndHistoricalStatus(t *testing.T) {
	b := new(marketBoundaryBackend)
	s := grpcapi.NewServer(b, "")
	ctx := t.Context()
	pair := &corepb.MarketOrderPair{SellTokenId: []byte("_"), BuyTokenId: []byte("1000001")}
	prices, err := s.GetMarketPriceByPair(ctx, pair)
	if err != nil || len(prices.GetPrices()) != 1000 {
		t.Fatalf("prices=%d %v", len(prices.GetPrices()), err)
	}
	orders, err := s.GetMarketOrderListByPair(ctx, pair)
	if err != nil || len(orders.GetOrders()) != 1000 {
		t.Fatalf("orders=%d %v", len(orders.GetOrders()), err)
	}
	pairs, err := s.GetMarketPairList(ctx, nil)
	if err != nil || len(pairs.GetOrderPair()) != 1001 {
		t.Fatalf("pairs=%d %v", len(pairs.GetOrderPair()), err)
	}
	pair.BuyTokenId = []byte("01")
	if _, err = s.GetMarketPriceByPair(ctx, pair); status.Code(err) != codes.Internal || status.Convert(err).Message() != "buyTokenId is not a valid number" {
		t.Fatal(err)
	}
	if _, err = grpcapi.NewSolidityServer(b).GetMarketOrderById(ctx, &apipb.BytesMessage{Value: []byte{3}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("pruned = %v", err)
	}
}

type pinnedTxBackend struct {
	movingIndex
	bound uint64
}

func (b *pinnedTxBackend) GetSolidifiedTransactionByID(_ common.Hash, bound uint64) (*corepb.Transaction, error) {
	b.bound = bound
	return &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 11}}, nil
}

func TestSolidityTransactionLookupCapabilityIsIndependent(t *testing.T) {
	b := new(pinnedTxBackend)
	b.solidNum = 5
	s := grpcapi.NewSolidityServer(b)
	id := &apipb.BytesMessage{Value: make([]byte, 32)}
	tx, err := s.GetTransactionById(t.Context(), id)
	if err != nil || tx.GetRawData().GetTimestamp() != 11 || b.bound != 5 || b.reads != 0 {
		t.Fatalf("pinned tx=%v, err=%v, bound=%d reads=%d", tx, err, b.bound, b.reads)
	}
	info, err := s.GetTransactionInfoById(t.Context(), id)
	if err != nil || proto.Size(info) != 0 || b.reads != 2 {
		t.Fatalf("unpinned receipt=%v, err=%v, reads=%d", info, err, b.reads)
	}
}
