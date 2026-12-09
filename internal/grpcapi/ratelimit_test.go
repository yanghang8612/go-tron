package grpcapi_test

import (
	"context"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestServer_GRPCRateLimitInterceptor(t *testing.T) {
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	cfg := ratelimit.DefaultConfig()
	cfg.APINonBlocking = true
	cfg.NowFunc = func() time.Time { return now }
	cfg.RPCRules = []ratelimit.Rule{
		{Component: "protocol.Wallet/GetNowBlock", Strategy: ratelimit.AdapterQps, ParamString: "qps=1"},
	}
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	srv := grpcapi.NewServerWithOptions(&testBackend{}, "127.0.0.1:0", grpcapi.ServerOptions{RateLimiter: mgr})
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
	// First call passes interceptor (stub returns NotFound since CurrentBlock is nil).
	_, err = client.GetNowBlock(context.Background(), &apipb.EmptyMessage{})
	if status.Code(err) == codes.ResourceExhausted {
		t.Fatalf("first call should not be rate limited, got %v", err)
	}

	// Second call at same instant must be rejected with ResourceExhausted.
	_, err = client.GetNowBlock(context.Background(), &apipb.EmptyMessage{})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected codes.ResourceExhausted, got %v", err)
	}
}
