package grpcapi_test

import (
	"context"
	"testing"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestServer_GRPCMetricsRecordedOnLiveCalls(t *testing.T) {
	srv := grpcapi.NewServer(&testBackend{}, "127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	conn, err := grpc.NewClient(srv.ListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	client := apipb.NewWalletClient(conn)

	beforeTotal := metrics.GetOrRegisterCounter("grpc/requests", nil).Snapshot().Count()
	beforeOK := metrics.GetOrRegisterCounter("grpc/requests/protocol_Wallet/GetChainParameters", nil).Snapshot().Count()
	beforeErr := metrics.GetOrRegisterCounter("grpc/errors/protocol_Wallet/GetBlockByNum", nil).Snapshot().Count()

	if _, err := client.GetChainParameters(context.Background(), &apipb.EmptyMessage{}); err != nil {
		t.Fatalf("GetChainParameters failed: %v", err)
	}
	err = conn.Invoke(context.Background(), "/protocol.Wallet/GetBlockByNum", []byte{0x0b, 0x0c}, new(corepb.Block), grpc.ForceCodec(rawBytesTestCodec{}))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetBlockByNum(malformed) err = %v, want InvalidArgument", err)
	}

	if got := metrics.GetOrRegisterCounter("grpc/requests", nil).Snapshot().Count(); got < beforeTotal+2 {
		t.Fatalf("grpc/requests = %d, want >= %d", got, beforeTotal+2)
	}
	if got := metrics.GetOrRegisterCounter("grpc/requests/protocol_Wallet/GetChainParameters", nil).Snapshot().Count(); got < beforeOK+1 {
		t.Fatalf("GetChainParameters requests = %d, want >= %d", got, beforeOK+1)
	}
	if got := metrics.GetOrRegisterCounter("grpc/errors/protocol_Wallet/GetBlockByNum", nil).Snapshot().Count(); got < beforeErr+1 {
		t.Fatalf("GetBlockByNum errors = %d, want >= %d", got, beforeErr+1)
	}
}

type nonUniqueAssetGRPCBackend struct {
	testBackend
}

func (*nonUniqueAssetGRPCBackend) GetAssetIssueByName([]byte) (*contractpb.AssetIssueContract, error) {
	return nil, tronapi.ErrNonUniqueAsset
}

func (*nonUniqueAssetGRPCBackend) GetAssetIssueByNameAt([]byte, uint64) (*contractpb.AssetIssueContract, error) {
	return nil, tronapi.ErrNonUniqueAsset
}

func TestF8_GRPCGetAssetIssueByNameNonUniqueReturnsEmpty(t *testing.T) {
	srv := grpcapi.NewServer(&nonUniqueAssetGRPCBackend{}, "127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	conn, err := grpc.NewClient(srv.ListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	walletClient := apipb.NewWalletClient(conn)
	_, err = walletClient.GetAssetIssueByName(context.Background(), &apipb.BytesMessage{Value: []byte("dup")})
	if status.Code(err) != codes.OK {
		t.Fatalf("Wallet.GetAssetIssueByName(ErrNonUniqueAsset) = %v, want codes.OK", err)
	}

	solidClient := apipb.NewWalletSolidityClient(conn)
	_, err = solidClient.GetAssetIssueByName(context.Background(), &apipb.BytesMessage{Value: []byte("dup")})
	if status.Code(err) != codes.OK {
		t.Fatalf("WalletSolidity.GetAssetIssueByName(ErrNonUniqueAsset) = %v, want codes.OK", err)
	}
}
