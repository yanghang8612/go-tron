package grpcapi

import (
	"bytes"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/grpc/test/bufconn"
)

type admissionBackend struct {
	tronapi.Backend
	calls atomic.Int32
}

func (b *admissionBackend) GetBurnTrx() (int64, error) {
	b.calls.Add(1)
	return 17, nil
}

func TestTapBeforeBodyAndPermitLifetime(t *testing.T) {
	cfg := ratelimit.DefaultConfig()
	cfg.APINonBlocking = true
	cfg.RPCRules = []ratelimit.Rule{{Component: "protocol.Wallet/GetBurnTrx", Strategy: ratelimit.AdapterGlobalPreemptible, ParamString: "permit=1"}}
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	b := new(admissionBackend)
	server := NewServerWithOptions(b, "", ServerOptions{RateLimiter: mgr, MaxRequestSize: 32})
	if server.maxConnectionIdle != time.Minute || NewServer(b, "").maxRequestSize != tronapi.DefaultMaxRequestSize {
		t.Fatal("incorrect gRPC defaults")
	}
	ln := bufconn.Listen(1 << 18)
	gs := server.newTransport(false)
	go gs.Serve(ln)
	defer gs.Stop()
	conn, err := grpc.NewClient("passthrough:///memory", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := apipb.NewWalletClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// Leave a request open with only HEADERS. The permit must already be held.
	stalled, stop := context.WithCancel(metadata.AppendToOutgoingContext(ctx, "x-forwarded-for", "192.0.2.2"))
	defer stop()
	_, err = conn.NewStream(stalled, &grpc.StreamDesc{}, "/protocol.Wallet/GetBurnTrx")
	if err != nil {
		t.Fatal(err)
	}
	for mgr.Stats().GRPCAllowed == 0 {
		if ctx.Err() != nil {
			t.Fatal("no pre-body admission")
		}
		time.Sleep(time.Millisecond)
	}
	bad := new(apipb.EmptyMessage)
	bad.ProtoReflect().SetUnknown([]byte{0x0b, 0x0c})
	large := new(apipb.EmptyMessage)
	large.ProtoReflect().SetUnknown(bytes.Repeat([]byte{8, 1}, 2<<20))
	var wg sync.WaitGroup
	for _, msg := range []*apipb.EmptyMessage{bad, large, bad} {
		wg.Go(func() {
			_, err := c.GetBurnTrx(ctx, msg)
			if status.Code(err) != codes.ResourceExhausted || status.Convert(err).Message() != ratelimit.RateLimitErrorMessage {
				t.Errorf("tap rejection = %v", err)
			}
		})
	}
	wg.Wait()
	if st := mgr.Stats(); st.GRPCAllowed != 1 || st.GRPCRejected != 3 {
		t.Fatalf("limiter charged more than once: %+v", st)
	}
	stop()
	// Client completion can race stats.End. Retry only a still-held permit.
	check := func(msg *apipb.EmptyMessage, want codes.Code) {
		t.Helper()
		for {
			got, err := c.GetBurnTrx(ctx, msg)
			if status.Code(err) == codes.ResourceExhausted && status.Convert(err).Message() == ratelimit.RateLimitErrorMessage {
				time.Sleep(time.Millisecond)
				continue
			}
			if status.Code(err) != want || want == codes.OK && got.GetNum() != 17 {
				t.Fatalf("got %v, %v, want %s", got, err, want)
			}
			return
		}
	}
	check(bad, codes.InvalidArgument)
	check(large, codes.ResourceExhausted)
	check(&apipb.EmptyMessage{}, codes.OK)
	if b.calls.Load() != 1 || mgr.Stats().GRPCAllowed != 4 {
		t.Fatalf("calls=%d, stats=%+v", b.calls.Load(), mgr.Stats())
	}
}

func TestPermitReleasedOnceAtRPCEnd(t *testing.T) {
	cfg := ratelimit.DefaultConfig()
	// Refill QPS independently of the single concurrency permit.
	now := time.Unix(1, 0)
	cfg.NowFunc = func() time.Time { return now }
	cfg.APINonBlocking = true
	cfg.RPCRules = []ratelimit.Rule{{Component: "protocol.Wallet/GetBurnTrx", Strategy: ratelimit.AdapterGlobalPreemptible, ParamString: "permit=1"}}
	mgr, err := ratelimit.NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	server := NewServerWithOptions(nil, "", ServerOptions{RateLimiter: mgr})
	info := &tap.Info{FullMethodName: "/protocol.Wallet/GetBurnTrx"}
	ctx, cancel := context.WithCancel(t.Context())
	admitted, err := server.admitRPC(ctx, info)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	events := permitStats{}
	events.HandleRPC(admitted, &stats.Begin{})
	cancel()
	<-admitted.Done()
	now = now.Add(time.Second)
	reject := func() {
		t.Helper()
		if _, err := server.admitRPC(t.Context(), info); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("permit released too early: %v", err)
		}
	}
	reject()
	events.HandleRPC(admitted, &stats.End{})
	next, err := server.admitRPC(t.Context(), info)
	if err != nil {
		t.Fatal(err)
	}
	events.HandleRPC(next, &stats.Begin{})
	now = now.Add(time.Second)
	events.HandleRPC(admitted, &stats.End{})
	reject()
	events.HandleRPC(next, &stats.End{})
}

type rejectingStream struct {
	grpc.ServerStream
	codec *guardedProtoCodec
}

func (r rejectingStream) RecvMsg(m any) error {
	return r.codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer([]byte{0x0b, 0x0c})}, m)
}
func TestStreamAdmissionConsumesSentinel(t *testing.T) {
	c := newGuardedProtoCodec()
	stream := guardedStream{ServerStream: rejectingStream{codec: c}, codec: c}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			m := new(apipb.EmptyMessage)
			if err := stream.RecvMsg(m); status.Code(err) != codes.InvalidArgument {
				t.Errorf("stream rejection: %v", err)
			}
			if c.takeAdmissionError(m) != nil {
				t.Error("stale rejection")
			}
		})
	}
	wg.Wait()
	c.rejected.Range(func(_, _ any) bool { t.Error("unconsumed rejection"); return false })
}
