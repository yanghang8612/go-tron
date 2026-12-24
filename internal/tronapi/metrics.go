package tronapi

import (
	"fmt"
	"net/http"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
)

const (
	httpServeTimeHistPrefix = "http/duration"
	httpRouteRequestsPrefix = "http/requests"
	httpRouteErrorsPrefix   = "http/errors"
)

var (
	httpRequestCounter = metrics.NewRegisteredCounter("http/requests", nil)
	httpSuccessCounter = metrics.NewRegisteredCounter("http/success", nil)
	httpFailureCounter = metrics.NewRegisteredCounter("http/failure", nil)
	httpServingTimer   = metrics.NewRegisteredTimer("http/duration/all", nil)
)

// canonicalHTTPRoute maps an incoming TRON HTTP request path to a strictly
// bounded canonical servlet name (e.g. "GetAccountServlet",
// "GetAccountOnSolidityServlet", "GetAccountOnArchiveServlet",
// "GetAccountOnPBFTServlet", or "_unknown" for any unregistered route).
// Raw URL paths and query parameters are never emitted into metric names.
func canonicalHTTPRoute(reqPath string) string {
	return ratelimit.TRONHTTPComponentName(reqPath)
}

func recordHTTPMetrics(reg metrics.Registry, route string, statusCode int, elapsed time.Duration) {
	success := statusCode >= 200 && statusCode < 300
	if reg == nil {
		httpRequestCounter.Inc(1)
		if success {
			httpSuccessCounter.Inc(1)
		} else {
			httpFailureCounter.Inc(1)
		}
		httpServingTimer.Update(elapsed)
	} else {
		metrics.GetOrRegisterCounter("http/requests", reg).Inc(1)
		if success {
			metrics.GetOrRegisterCounter("http/success", reg).Inc(1)
		} else {
			metrics.GetOrRegisterCounter("http/failure", reg).Inc(1)
		}
		metrics.GetOrRegisterTimer("http/duration/all", reg).Update(elapsed)
	}

	metrics.GetOrRegisterCounter(fmt.Sprintf("%s/%s", httpRouteRequestsPrefix, route), reg).Inc(1)
	note := "success"
	if !success {
		note = "failure"
		metrics.GetOrRegisterCounter(fmt.Sprintf("%s/%s", httpRouteErrorsPrefix, route), reg).Inc(1)
	}
	histName := fmt.Sprintf("%s/%s/%s", httpServeTimeHistPrefix, route, note)
	sampler := func() metrics.Sample {
		return metrics.NewExpDecaySample(1028, 0.015)
	}
	metrics.GetOrRegisterHistogramLazy(histName, reg, sampler).Update(elapsed.Nanoseconds())
}

type statusCaptureResponseWriter struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

func (w *statusCaptureResponseWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.statusCode = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCaptureResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.statusCode = http.StatusOK
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusCaptureResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *statusCaptureResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func httpMetricsMiddleware(reg metrics.Registry, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusCaptureResponseWriter{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
		}
		next.ServeHTTP(sw, r)
		reqPath := ""
		if r != nil && r.URL != nil {
			reqPath = r.URL.Path
		}
		recordHTTPMetrics(reg, canonicalHTTPRoute(reqPath), sw.statusCode, time.Since(start))
	})
}
