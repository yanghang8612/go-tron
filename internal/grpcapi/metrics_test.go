package grpcapi

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/metrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGRPCMetricsInterceptorsAndBoundedCardinality(t *testing.T) {
	metrics.Enable()
	reg := metrics.NewRegistry()
	allowed := map[string]struct{}{
		"protocol.Wallet/GetNowBlock":        {},
		"protocol.WalletSolidity/GetAccount": {},
	}
	unary := unaryMetricsInterceptor(reg, allowed)
	stream := streamMetricsInterceptor(reg, allowed)

	// 1. Successful unary call on allowed method
	if _, err := unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/protocol.Wallet/GetNowBlock"}, func(context.Context, any) (any, error) {
		return "ok", nil
	}); err != nil {
		t.Fatalf("unexpected unary err: %v", err)
	}

	// 2. Failing unary call on allowed method
	if _, err := unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/protocol.Wallet/GetNowBlock"}, func(context.Context, any) (any, error) {
		return nil, status.Error(codes.InvalidArgument, "bad arg")
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unary err = %v, want InvalidArgument", err)
	}

	// 3. Successful stream call on allowed method
	if err := stream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/protocol.WalletSolidity/GetAccount"}, func(any, grpc.ServerStream) error {
		return nil
	}); err != nil {
		t.Fatalf("unexpected stream err: %v", err)
	}

	// 4. Flood 50 arbitrary unknown methods concurrently -> all collapse to "_unknown"
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _ = unary(context.Background(), nil, &grpc.UnaryServerInfo{
				FullMethod: fmt.Sprintf("/evil.Service/RandomMethod_%d", idx),
			}, func(context.Context, any) (any, error) {
				return nil, status.Error(codes.Unimplemented, "nope")
			})
		}(i)
	}
	wg.Wait()

	getCounter := func(name string) int64 {
		c, ok := reg.Get(name).(*metrics.Counter)
		if !ok {
			t.Fatalf("metric %q missing or not *metrics.Counter", name)
		}
		return c.Snapshot().Count()
	}
	getHistCount := func(name string) int64 {
		h, ok := reg.Get(name).(metrics.Histogram)
		if !ok {
			t.Fatalf("metric %q missing or not Histogram", name)
		}
		return h.Snapshot().Count()
	}

	if got := getCounter("grpc/requests"); got != 53 {
		t.Fatalf("grpc/requests = %d, want 53", got)
	}
	if got := getCounter("grpc/success"); got != 2 {
		t.Fatalf("grpc/success = %d, want 2", got)
	}
	if got := getCounter("grpc/failure"); got != 51 {
		t.Fatalf("grpc/failure = %d, want 51", got)
	}
	if got := getCounter("grpc/requests/protocol_Wallet/GetNowBlock"); got != 2 {
		t.Fatalf("GetNowBlock requests = %d, want 2", got)
	}
	if got := getCounter("grpc/errors/protocol_Wallet/GetNowBlock"); got != 1 {
		t.Fatalf("GetNowBlock errors = %d, want 1", got)
	}
	if got := getHistCount("grpc/duration/protocol_Wallet/GetNowBlock/success"); got != 1 {
		t.Fatalf("GetNowBlock success hist count = %d, want 1", got)
	}
	// C-05 regression: consecutive snapshots with zero traffic must NOT reset _count to 0!
	if got := getHistCount("grpc/duration/protocol_Wallet/GetNowBlock/success"); got != 1 {
		t.Fatalf("GetNowBlock success hist count on 2nd snapshot = %d, want 1 (must not reset on scrape)", got)
	}
	if got := getHistCount("grpc/duration/protocol_Wallet/GetNowBlock/failure"); got != 1 {
		t.Fatalf("GetNowBlock failure hist count = %d, want 1", got)
	}
	if got := getCounter("grpc/requests/protocol_WalletSolidity/GetAccount"); got != 1 {
		t.Fatalf("WalletSolidity GetAccount requests = %d, want 1", got)
	}
	if got := getCounter("grpc/requests/_unknown"); got != 50 {
		t.Fatalf("_unknown requests = %d, want 50", got)
	}
	if got := getCounter("grpc/errors/_unknown"); got != 50 {
		t.Fatalf("_unknown errors = %d, want 50", got)
	}

	// Verify NO dots or unbounded unknown method names leaked into metric names.
	reg.Each(func(name string, _ any) {
		if strings.Contains(name, ".") || strings.Contains(name, "RandomMethod") || strings.Contains(name, "evil") {
			t.Fatalf("invalid or unbounded metric name registered: %q", name)
		}
	})
}

func TestCanonicalGRPCMetricMethodStaticFallback(t *testing.T) {
	if got := canonicalGRPCMetricMethod("/protocol.Wallet/GetAccount", nil); got != "protocol_Wallet/GetAccount" {
		t.Fatalf("canonical known method = %q, want protocol_Wallet/GetAccount", got)
	}
	if got := canonicalGRPCMetricMethod("/evil.Fake/Exploit", nil); got != unknownGRPCMetricMethod {
		t.Fatalf("canonical unknown method = %q, want %q", got, unknownGRPCMetricMethod)
	}
}
