package snapshots

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/core/maintenance"
)

type foregroundYieldContextKey struct{}

// foregroundYieldState carries an optional live-tip priority fence and tracks
// cumulative time spent yielding so wall-clock batch/recovery controllers can
// exclude foreground pause time from measured background work.
type foregroundYieldState struct {
	fence  *maintenance.BlockInsertPriorityFence
	waitNs atomic.Int64
}

func (s *foregroundYieldState) waited() time.Duration {
	if s == nil {
		return 0
	}
	return time.Duration(s.waitNs.Load())
}

// WithForegroundYield attaches fence to ctx for cooperative live-tip yielding
// and returns a callback reporting cumulative yield wait time. When fence is
// nil, ctx is returned unchanged and waited always returns 0.
func WithForegroundYield(ctx context.Context, fence *maintenance.BlockInsertPriorityFence) (context.Context, func() time.Duration) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fence == nil {
		return ctx, func() time.Duration { return 0 }
	}
	st := &foregroundYieldState{fence: fence}
	return context.WithValue(ctx, foregroundYieldContextKey{}, st), st.waited
}

func foregroundYieldStateFromContext(ctx context.Context) *foregroundYieldState {
	if ctx == nil {
		return nil
	}
	st, _ := ctx.Value(foregroundYieldContextKey{}).(*foregroundYieldState)
	return st
}

func foregroundShouldYield(ctx context.Context) bool {
	st := foregroundYieldStateFromContext(ctx)
	return st != nil && st.fence != nil && st.fence.ShouldYield()
}

func yieldForForegroundContext(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	st := foregroundYieldStateFromContext(ctx)
	if st == nil || st.fence == nil || !st.fence.ShouldYield() {
		return nil
	}
	waitStart := time.Now()
	err := st.fence.YieldForForeground(ctx)
	if waited := time.Since(waitStart); waited > 0 {
		st.waitNs.Add(int64(waited))
	}
	return err
}

func subtractYieldWait(elapsed, waited time.Duration) time.Duration {
	if waited <= 0 {
		return elapsed
	}
	if elapsed <= waited {
		return 0
	}
	return elapsed - waited
}
