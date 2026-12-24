package grpcapi

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	unknownGRPCMetricMethod = "_unknown"
	grpcServeTimeHistPrefix = "grpc/duration"
	grpcMethodReqPrefix     = "grpc/requests"
	grpcMethodErrPrefix     = "grpc/errors"
)

var (
	grpcRequestCounter = metrics.NewRegisteredCounter("grpc/requests", nil)
	grpcSuccessCounter = metrics.NewRegisteredCounter("grpc/success", nil)
	grpcFailureCounter = metrics.NewRegisteredCounter("grpc/failure", nil)
	grpcServingTimer   = metrics.NewRegisteredTimer("grpc/duration/all", nil)
)

// canonicalGRPCMetricMethod normalizes a gRPC full method name against the
// server's registered method allowlist (or static TRON protobuf descriptors)
// and sanitizes dots so Prometheus exposition names match [a-zA-Z_:][a-zA-Z0-9_:]*.
// Unrecognized methods collapse to "_unknown" so metric cardinality stays bounded.
func canonicalGRPCMetricMethod(fullMethod string, allowed map[string]struct{}) string {
	norm := ratelimit.GRPCComponentName(fullMethod)
	if norm == "" {
		return unknownGRPCMetricMethod
	}
	if len(allowed) > 0 {
		if _, ok := allowed[norm]; !ok {
			return unknownGRPCMetricMethod
		}
	} else if !ratelimit.IsKnownGRPCMethod(norm) {
		return unknownGRPCMetricMethod
	}
	return sanitizeGRPCMetricName(norm)
}

func sanitizeGRPCMetricName(method string) string {
	var b strings.Builder
	b.Grow(len(method))
	for i := 0; i < len(method); i++ {
		c := method[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '/' || c == '_':
			b.WriteByte(c)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

func recordGRPCMetrics(reg metrics.Registry, method string, code codes.Code, elapsed time.Duration) {
	success := code == codes.OK
	if reg == nil {
		grpcRequestCounter.Inc(1)
		if success {
			grpcSuccessCounter.Inc(1)
		} else {
			grpcFailureCounter.Inc(1)
		}
		grpcServingTimer.Update(elapsed)
	} else {
		metrics.GetOrRegisterCounter("grpc/requests", reg).Inc(1)
		if success {
			metrics.GetOrRegisterCounter("grpc/success", reg).Inc(1)
		} else {
			metrics.GetOrRegisterCounter("grpc/failure", reg).Inc(1)
		}
		metrics.GetOrRegisterTimer("grpc/duration/all", reg).Update(elapsed)
	}

	metrics.GetOrRegisterCounter(fmt.Sprintf("%s/%s", grpcMethodReqPrefix, method), reg).Inc(1)
	note := "success"
	if !success {
		note = "failure"
		metrics.GetOrRegisterCounter(fmt.Sprintf("%s/%s", grpcMethodErrPrefix, method), reg).Inc(1)
	}
	histName := fmt.Sprintf("%s/%s/%s", grpcServeTimeHistPrefix, method, note)
	sampler := func() metrics.Sample {
		return metrics.NewExpDecaySample(1028, 0.015)
	}
	metrics.GetOrRegisterHistogramLazy(histName, reg, sampler).Update(elapsed.Nanoseconds())
}

func unaryMetricsInterceptor(reg metrics.Registry, allowed map[string]struct{}) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		method := unknownGRPCMetricMethod
		if info != nil {
			method = canonicalGRPCMetricMethod(info.FullMethod, allowed)
		}
		recordGRPCMetrics(reg, method, status.Code(err), time.Since(start))
		return resp, err
	}
}

func streamMetricsInterceptor(reg metrics.Registry, allowed map[string]struct{}) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		method := unknownGRPCMetricMethod
		if info != nil {
			method = canonicalGRPCMetricMethod(info.FullMethod, allowed)
		}
		recordGRPCMetrics(reg, method, status.Code(err), time.Since(start))
		return err
	}
}
