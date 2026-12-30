package grpcapi

import (
	"context"
	"sync"

	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

type permitKey struct{}
type rpcPermit struct {
	release      func()
	stopFallback func() bool
}

// Admit once at HEADERS, before grpc-go reads, decompresses or decodes the message.
func (s *Server) admitRPC(ctx context.Context, info *tap.Info) (context.Context, error) {
	var release func()
	if len(info.Header.Get("x-forwarded-for"))+len(info.Header.Get("x-real-ip")) != 0 {
		// Only the manager's interceptor knows the configured gRPC proxy trust
		// policy. Keep its deferred release alive until the transport finishes.
		ready := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			_, err := s.rateLimiter.GRPCUnaryInterceptor()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: info.FullMethodName}, func(context.Context, any) (any, error) {
				ready <- nil
				<-done
				return nil, nil
			})
			if err != nil {
				ready <- err
			}
		}()
		if err := <-ready; err != nil {
			return ctx, err
		}
		release = func() { close(done) }
	} else {
		var remote string
		if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
			remote = p.Addr.String()
		}
		var ok bool
		release, _, ok = s.rateLimiter.AcquireGRPC(ctx, info.FullMethodName, remote)
		if !ok {
			return ctx, status.Error(codes.ResourceExhausted, ratelimit.RateLimitErrorMessage)
		}
	}
	if release == nil {
		return ctx, nil
	}
	// Unknown methods and deadlines that fire before dispatch have no stats.End.
	// Once Begin arrives, cancellation must not free a still-running handler.
	p := &rpcPermit{release: sync.OnceFunc(release)}
	p.stopFallback = context.AfterFunc(ctx, p.release)
	return context.WithValue(ctx, permitKey{}, p), nil
}

type permitStats struct{}

func (permitStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (permitStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (permitStats) HandleConn(context.Context, stats.ConnStats)                       {}
func (permitStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	p, _ := ctx.Value(permitKey{}).(*rpcPermit)
	if p == nil {
		return
	}
	switch event.(type) {
	case *stats.Begin:
		p.stopFallback()
	case *stats.End:
		p.release()
	}
}

func (c *guardedProtoCodec) takeAdmissionError(req any) error {
	if err, ok := c.rejected.LoadAndDelete(req); ok {
		return status.Errorf(codes.InvalidArgument, "protobuf request rejected by admission guard: %v", err)
	}
	return nil
}

func (c *guardedProtoCodec) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if err := c.takeAdmissionError(req); err != nil {
		return nil, err
	}
	return next(ctx, req)
}

type guardedStream struct {
	grpc.ServerStream
	codec *guardedProtoCodec
}

func (s guardedStream) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if rejection := s.codec.takeAdmissionError(m); rejection != nil {
		return rejection
	}
	return err
}

func (c *guardedProtoCodec) stream(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	return next(srv, guardedStream{ss, c})
}
