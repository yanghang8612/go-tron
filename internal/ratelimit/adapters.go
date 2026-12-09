package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Limiter is one per-endpoint rate-limiting strategy instance.
// If Acquire succeeds and returns a non-nil release function, the caller MUST
// invoke release() once the request finishes (or if a subsequent global tier
// rejects the request) to avoid leaking concurrency permits.
type Limiter interface {
	Acquire(ctx context.Context, remoteIP string, nonBlocking bool) (release func(), ok bool)
	Name() string
}

type qpsAdapter struct {
	name    string
	limiter *smoothRateLimiter
}

func newQpsAdapter(name string, paramString string, defaultQPS float64, nowFn func() time.Time) *qpsAdapter {
	qps := parseQPSParam(paramString, defaultQPS)
	return &qpsAdapter{
		name:    name,
		limiter: newSmoothRateLimiter(qps, nowFn),
	}
}

func (a *qpsAdapter) Name() string { return a.name }

func (a *qpsAdapter) Acquire(ctx context.Context, _ string, nonBlocking bool) (func(), bool) {
	if nonBlocking {
		return nil, a.limiter.TryAcquire()
	}
	return nil, a.limiter.Acquire(ctx)
}

type ipQPSAdapter struct {
	cache *ipLimiterCache
}

func newIPQPSAdapter(paramString string, maxSize int, ttl time.Duration, nowFn func() time.Time) *ipQPSAdapter {
	qps := parseQPSParam(paramString, DefaultIPQPS)
	return &ipQPSAdapter{
		cache: newIPLimiterCache(maxSize, ttl, qps, nowFn),
	}
}

func (a *ipQPSAdapter) Name() string { return AdapterIPQPS }

func (a *ipQPSAdapter) Acquire(ctx context.Context, remoteIP string, nonBlocking bool) (func(), bool) {
	lim := a.cache.getOrCreate(remoteIP)
	if nonBlocking {
		return nil, lim.TryAcquire()
	}
	return nil, lim.Acquire(ctx)
}

type globalPreemptibleAdapter struct {
	sem            chan struct{}
	acquireTimeout time.Duration
}

func newGlobalPreemptibleAdapter(paramString string, timeout time.Duration) *globalPreemptibleAdapter {
	permits := parsePermitParam(paramString, DefaultPreemptiblePermits)
	if timeout <= 0 {
		timeout = DefaultPreemptibleAcquireTimeout
	}
	return &globalPreemptibleAdapter{
		sem:            make(chan struct{}, permits),
		acquireTimeout: timeout,
	}
}

func (a *globalPreemptibleAdapter) Name() string { return AdapterGlobalPreemptible }

func (a *globalPreemptibleAdapter) Acquire(ctx context.Context, _ string, nonBlocking bool) (func(), bool) {
	if nonBlocking {
		select {
		case a.sem <- struct{}{}:
			return a.makeRelease(), true
		default:
			return nil, false
		}
	}

	if ctx != nil && ctx.Err() != nil {
		return nil, false
	}

	// Fast path when a permit is immediately available.
	select {
	case a.sem <- struct{}{}:
		return a.makeRelease(), true
	default:
	}

	timer := time.NewTimer(a.acquireTimeout)
	defer timer.Stop()

	if ctx == nil {
		select {
		case a.sem <- struct{}{}:
			return a.makeRelease(), true
		case <-timer.C:
			return nil, false
		}
	}

	select {
	case a.sem <- struct{}{}:
		return a.makeRelease(), true
	case <-timer.C:
		return nil, false
	case <-ctx.Done():
		return nil, false
	}
}

func (a *globalPreemptibleAdapter) makeRelease() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			<-a.sem
		})
	}
}

// buildAdapter instantiates one of java-tron's four allowed rate-limiter adapters.
func buildAdapter(strategy, paramString string, cfg Config) (Limiter, error) {
	switch strategy {
	case AdapterGlobalPreemptible:
		return newGlobalPreemptibleAdapter(paramString, cfg.PreemptibleAcquireTimeout), nil
	case AdapterQps:
		return newQpsAdapter(AdapterQps, paramString, cfg.GlobalAPIQPS, cfg.NowFunc), nil
	case AdapterDefaultBaseQps:
		return newQpsAdapter(AdapterDefaultBaseQps, paramString, cfg.GlobalAPIQPS, cfg.NowFunc), nil
	case AdapterIPQPS:
		return newIPQPSAdapter(paramString, cfg.EndpointIPCacheMaxSize, cfg.EndpointIPCacheTTL, cfg.NowFunc), nil
	default:
		return nil, fmt.Errorf("ratelimit: unknown adapter %q (allowed: %v)", strategy, AllowedAdapterNames())
	}
}
