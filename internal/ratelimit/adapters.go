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
	name            string
	limiter         *smoothRateLimiter
	maxBlockingWait time.Duration
}

func newQpsAdapter(name string, paramString string, defaultQPS float64, maxWait time.Duration, nowFn func() time.Time) (*qpsAdapter, error) {
	qps, err := parseQPSParamStrict(paramString, defaultQPS)
	if err != nil {
		return nil, err
	}
	return &qpsAdapter{
		name:            name,
		limiter:         newSmoothRateLimiter(qps, nowFn),
		maxBlockingWait: maxWait,
	}, nil
}

func (a *qpsAdapter) Name() string { return a.name }

func (a *qpsAdapter) Acquire(ctx context.Context, _ string, nonBlocking bool) (func(), bool) {
	if nonBlocking {
		return nil, a.limiter.TryAcquire()
	}
	return nil, a.limiter.Acquire(ctx, a.maxBlockingWait)
}

type ipQPSAdapter struct {
	cache           *ipLimiterCache
	maxBlockingWait time.Duration
}

func newIPQPSAdapter(paramString string, maxSize int, ttl time.Duration, maxWait time.Duration, nowFn func() time.Time) (*ipQPSAdapter, error) {
	qps, err := parseQPSParamStrict(paramString, DefaultIPQPS)
	if err != nil {
		return nil, err
	}
	return &ipQPSAdapter{
		cache:           newIPLimiterCache(maxSize, ttl, qps, nowFn),
		maxBlockingWait: maxWait,
	}, nil
}

func (a *ipQPSAdapter) Name() string { return AdapterIPQPS }

func (a *ipQPSAdapter) Acquire(ctx context.Context, remoteIP string, nonBlocking bool) (func(), bool) {
	if remoteIP == "" {
		remoteIP = unknownIPBucket
	}
	lim := a.cache.getOrCreate(remoteIP)
	if nonBlocking {
		return nil, lim.TryAcquire()
	}
	return nil, lim.Acquire(ctx, a.maxBlockingWait)
}

type globalPreemptibleAdapter struct {
	sem            chan struct{}
	acquireTimeout time.Duration
}

func newGlobalPreemptibleAdapter(paramString string, timeout time.Duration) (*globalPreemptibleAdapter, error) {
	permits, err := parsePermitParamStrict(paramString, DefaultPreemptiblePermits)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = DefaultPreemptibleAcquireTimeout
	}
	return &globalPreemptibleAdapter{
		sem:            make(chan struct{}, permits),
		acquireTimeout: timeout,
	}, nil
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
		return newGlobalPreemptibleAdapter(paramString, cfg.PreemptibleAcquireTimeout)
	case AdapterQps:
		return newQpsAdapter(AdapterQps, paramString, cfg.GlobalAPIQPS, cfg.MaxBlockingWait, cfg.NowFunc)
	case AdapterDefaultBaseQps:
		return newQpsAdapter(AdapterDefaultBaseQps, paramString, cfg.GlobalAPIQPS, cfg.MaxBlockingWait, cfg.NowFunc)
	case AdapterIPQPS:
		return newIPQPSAdapter(paramString, cfg.EndpointIPCacheMaxSize, cfg.EndpointIPCacheTTL, cfg.MaxBlockingWait, cfg.NowFunc)
	default:
		return nil, fmt.Errorf("ratelimit: unknown adapter %q (allowed: %v)", strategy, AllowedAdapterNames())
	}
}
