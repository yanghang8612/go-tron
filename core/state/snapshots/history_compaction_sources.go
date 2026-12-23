package snapshots

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/metrics"
)

const (
	defaultHistoryCompactionSourceWorkers = 2
	maxHistoryCompactionSourceWorkers     = 8
)

var historySourceWorkersGauge = metrics.GetOrRegisterGauge(defaultColdSnapshotMetrics+"compaction/source_workers", nil)

func historyCompactionSourceWorkers() (int, error) {
	value := strings.TrimSpace(os.Getenv("GTRON_HISTORY_COMPACTION_SOURCE_WORKERS"))
	if value == "" {
		return defaultHistoryCompactionSourceWorkers, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 || n > maxHistoryCompactionSourceWorkers {
		return 0, fmt.Errorf("snapshots: invalid GTRON_HISTORY_COMPACTION_SOURCE_WORKERS %q (want 1..%d)", value, maxHistoryCompactionSourceWorkers)
	}
	return n, nil
}

func resolveHistoryCompactionSourceWorkers(configured int) (int, error) {
	if strings.TrimSpace(os.Getenv("GTRON_HISTORY_COMPACTION_SOURCE_WORKERS")) != "" {
		return historyCompactionSourceWorkers()
	}
	if configured == 0 {
		return defaultHistoryCompactionSourceWorkers, nil
	}
	if configured < 1 || configured > maxHistoryCompactionSourceWorkers {
		return 0, fmt.Errorf("snapshots: unsupported source worker count %d", configured)
	}
	return configured, nil
}

type historySourceRead func(context.Context, historyCompactionCandidate) (stateDomainChangeBinaryCompactionSource, error)

// Source objects are independent and immutable. Preserve source/error order,
// authenticate every source before output construction, and join all readers
// before returning so failure/cancellation cannot outlive the input leases.
func collectHistorySourcesOrdered(ctx context.Context, candidates []historyCompactionCandidate, workers int, read historySourceRead, progress func(uint64)) ([]stateDomainChangeBinaryCompactionSource, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if workers < 1 || workers > maxHistoryCompactionSourceWorkers {
		return nil, fmt.Errorf("snapshots: unsupported source worker count %d", workers)
	}
	workers = min(workers, len(candidates))
	historySourceWorkersGauge.Update(int64(workers))
	sources := make([]stateDomainChangeBinaryCompactionSource, len(candidates))
	if workers <= 1 {
		for i, candidate := range candidates {
			source, err := read(ctx, candidate)
			if err != nil {
				return nil, err
			}
			sources[i] = source
			progress(uint64(i + 1))
		}
		return sources, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	type result struct {
		done   chan struct{}
		source stateDomainChangeBinaryCompactionSource
		err    error
	}
	results := make([]result, len(candidates))
	for i := range results {
		results[i].done = make(chan struct{})
	}
	var next atomic.Int64
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				i := int(next.Add(1) - 1)
				if i >= len(candidates) {
					return
				}
				results[i].source, results[i].err = read(ctx, candidates[i])
				close(results[i].done)
				if results[i].err != nil {
					// The ordered consumer selects the earliest source error.
					return
				}
			}
		}()
	}
	for i := range results {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-results[i].done:
		}
		if results[i].err != nil {
			return nil, results[i].err
		}
		sources[i] = results[i].source
		progress(uint64(i + 1))
	}
	return sources, nil
}

func readHistoryCompactionSource(ctx context.Context, dir string, candidate historyCompactionCandidate) (stateDomainChangeBinaryCompactionSource, error) {
	var source stateDomainChangeBinaryCompactionSource
	if err := contextError(ctx); err != nil {
		return source, err
	}
	accessorRef, ok := historyCompactionCompanion(candidate, SegmentAccessor)
	if !ok {
		return source, fmt.Errorf("snapshots: state-domain-change history %q missing accessor companion", candidate.history.Path)
	}
	idxRef, hasIdx := historyCompactionCompanion(candidate, SegmentInverted)
	if !hasIdx && !accessorRef.SelfIndexed {
		return source, fmt.Errorf("snapshots: state-domain-change history %q missing index companion", candidate.history.Path)
	}
	// Authenticate canonical history bytes and companion invariants in a single
	// pass without reopening the segment or walking derived V6..V12 postings
	// that compaction never reads and completely rebuilds.
	return validateAndReadStateDomainChangeBinaryCompactionSource(ctx, dir, candidate.history, idxRef, accessorRef)
}
