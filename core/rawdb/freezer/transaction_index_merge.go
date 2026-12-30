package freezer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
)

const (
	// transactionIndexFragmentRunThreshold caps the run count above which idle
	// compaction first fast-drains small fragments (and consolidates even
	// strictly-decreasing pathological manifests) before merging multi-GiB runs.
	// Healthy geometric pyramids on a 100M-block chain stay below ~16 runs.
	transactionIndexFragmentRunThreshold = 64

	// transactionIndexFragmentFastDrainMaxRows bounds pairs prioritized during
	// high-fragmentation idle drains so thousands of tiny legacy leaves collapse
	// rapidly instead of waiting behind multi-hundred-million-row V3 merges.
	transactionIndexFragmentFastDrainMaxRows = uint64(16_000_000)
)

// CompactTransactionIndexTail geometrically merges the rightmost adjacent pair
// in the same persisted compaction generation. Persisting the generation keeps
// balanced chunks mergeable even when their block counts straddle a power-of-two
// boundary. Legacy manifests without generation metadata retain the previous
// size-class rule. Searching backward is important after maintenance was
// deferred: a tail-only compactor gets permanently stuck on [1,1,2], while
// merging the earlier pair repairs it to [2,2] and then [4].
//
// The merge is possible because a run is ordered by routed 64-bit fingerprint.
// The canonical block lookup still verifies every returned candidate against
// the complete transaction hash, so merging fingerprint/location pairs does
// not weaken correctness.
func CompactTransactionIndexTail(ancientDir string) (TransactionIndexBuildResult, []string, bool, error) {
	return CompactTransactionIndexTailContext(context.Background(), ancientDir)
}

type transactionIndexMergeOutcome struct {
	result     TransactionIndexBuildResult
	mergeAt    int
	left       transactionIndexManifestRun
	right      transactionIndexManifestRun
	mergedDecl transactionIndexManifestRun
	obsolete   []string
}

// CompactTransactionIndexTailContext is CompactTransactionIndexTail with
// cancellation propagated through run verification/build and checked again
// immediately before manifest publication.
func CompactTransactionIndexTailContext(ctx context.Context, ancientDir string) (TransactionIndexBuildResult, []string, bool, error) {
	outcome, merged, err := compactTransactionIndexContext(ctx, ancientDir, 0)
	if err != nil || !merged {
		return TransactionIndexBuildResult{}, nil, false, err
	}
	return outcome.result, outcome.obsolete, true, nil
}

// CompactTransactionIndexBoundedContext merges the rightmost eligible adjacent
// pair whose combined row count does not exceed maxRows (unlimited when 0).
func CompactTransactionIndexBoundedContext(ctx context.Context, ancientDir string, maxRows uint64) (TransactionIndexBuildResult, []string, bool, error) {
	outcome, merged, err := compactTransactionIndexContext(ctx, ancientDir, maxRows)
	if err != nil || !merged {
		return TransactionIndexBuildResult{}, nil, false, err
	}
	return outcome.result, outcome.obsolete, true, nil
}

func compactTransactionIndexContext(ctx context.Context, ancientDir string, maxRows uint64) (transactionIndexMergeOutcome, bool, error) {
	return compactTransactionIndexWithPublishContext(ctx, ancientDir, maxRows, nil)
}

type preparedTransactionIndexMerge struct {
	result   TransactionIndexBuildResult
	left     transactionIndexManifestRun
	right    transactionIndexManifestRun
	obsolete []string
}

// prepareTransactionIndexMergeContext selects the next merge pair, builds (or
// recovers) and verifies the merged V4 run, and syncs the runs directory
// completely off-lock. Callers subsequently invoke
// publishPreparedTransactionIndexMergeContext under v2Migrate.
func prepareTransactionIndexMergeContext(ctx context.Context, ancientDir string, maxRows uint64, pin ...func(string)) (preparedTransactionIndexMerge, bool, error) {
	var zero preparedTransactionIndexMerge
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, err
	}
	if len(manifest.Runs) < 2 {
		return zero, false, nil
	}
	if err := validateTransactionIndexManifestContext(ctx, manifest); err != nil {
		return zero, false, err
	}
	runsDir := filepath.Join(base, transactionIndexRunsDirectory)
	mergeAt, ok := selectTransactionIndexMergePair(manifest, maxRows)
	if !ok {
		return zero, false, nil
	}
	leftDecl := manifest.Runs[mergeAt]
	rightDecl := manifest.Runs[mergeAt+1]
	leftPath := filepath.Join(runsDir, leftDecl.File)
	rightPath := filepath.Join(runsDir, rightDecl.File)
	left, err := OpenTransactionIndexRun(leftPath)
	if err != nil {
		return zero, false, fmt.Errorf("open left transaction index run: %w", err)
	}
	defer left.Close()
	right, err := OpenTransactionIndexRun(rightPath)
	if err != nil {
		return zero, false, fmt.Errorf("open right transaction index run: %w", err)
	}
	defer right.Close()
	if left.EndBlock() != right.StartBlock() {
		return zero, false, nil
	}

	mergedPath := TransactionIndexRunPath(ancientDir, left.StartBlock(), right.EndBlock())
	if len(pin) > 0 {
		pin[0](mergedPath)
	}
	result, err := buildOrRecoverMergedTransactionIndexContext(ctx, mergedPath, left, right)
	if err != nil {
		return zero, false, err
	}
	if err := verifyTransactionIndexBuildResultContext(ctx, ancientDir, result); err != nil {
		_ = cleanupUnreferencedTransactionIndexRun(ancientDir, result.Path)
		return zero, false, err
	}
	if err := v2ReconcileSyncDir(filepath.Dir(result.Path)); err != nil {
		_ = cleanupUnreferencedTransactionIndexRun(ancientDir, result.Path)
		return zero, false, fmt.Errorf("transaction index merge: sync runs directory: %w", err)
	}
	return preparedTransactionIndexMerge{
		result:   result,
		left:     leftDecl,
		right:    rightDecl,
		obsolete: []string{leftPath, rightPath},
	}, true, nil
}

// cleanupUnreferencedTransactionIndexRun deletes an unpublished merged .gtxi
// file only if the persisted transaction-index manifest does not reference it.
func cleanupUnreferencedTransactionIndexRun(ancientDir, path string) error {
	if path == "" {
		return nil
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil {
		wantBase := filepath.Base(path)
		for _, r := range manifest.Runs {
			if r.File == wantBase {
				return nil
			}
		}
	}
	return removeUnpublishedTransactionIndexRun(path)
}

// findAdjacentTransactionIndexRuns locates the exact adjacent (left, right)
// run pair by block-range and manifest identity, remaining resilient to
// concurrent tail expiry or new tail appends shifting slice indices.
func findAdjacentTransactionIndexRuns(runs []transactionIndexManifestRun, left, right transactionIndexManifestRun) (int, bool) {
	for i := 0; i+1 < len(runs); i++ {
		if runs[i] == left && runs[i+1] == right {
			return i, true
		}
	}
	return -1, false
}

func publishPreparedTransactionIndexMergeContext(ctx context.Context, ancientDir string, prepared preparedTransactionIndexMerge) (transactionIndexManifestRun, int, error) {
	var zero transactionIndexManifestRun
	if ctx == nil {
		ctx = context.Background()
	}
	published := false
	defer func() {
		if !published {
			_ = cleanupUnreferencedTransactionIndexRun(ancientDir, prepared.result.Path)
		}
	}()
	if err := ctx.Err(); err != nil {
		return zero, -1, err
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if err != nil {
		return zero, -1, err
	}
	if err := validateTransactionIndexManifestContext(ctx, manifest); err != nil {
		return zero, -1, err
	}
	mergeAt, found := findAdjacentTransactionIndexRuns(manifest.Runs, prepared.left, prepared.right)
	if !found {
		return zero, -1, errors.New("transaction index merge: manifest pair changed")
	}
	if prepared.result.StartBlock != prepared.left.StartBlock || prepared.result.EndBlock != prepared.right.EndBlock || prepared.result.Rows != prepared.left.Rows+prepared.right.Rows {
		return zero, -1, errors.New("transaction index merge: build result does not cover manifest tail")
	}
	merged := transactionIndexManifestRun{
		File:               filepath.Base(prepared.result.Path),
		StartBlock:         prepared.result.StartBlock,
		EndBlock:           prepared.result.EndBlock,
		Rows:               prepared.result.Rows,
		CompactionLevel:    mergedTransactionIndexCompactionLevel(prepared.left, prepared.right, prepared.result.EndBlock-prepared.result.StartBlock),
		CompactionLevelSet: true,
	}
	runs := make([]transactionIndexManifestRun, 0, len(manifest.Runs)-1)
	runs = append(runs, manifest.Runs[:mergeAt]...)
	runs = append(runs, merged)
	runs = append(runs, manifest.Runs[mergeAt+2:]...)
	manifest.Runs = runs
	if err := ctx.Err(); err != nil {
		return zero, -1, err
	}
	st, exists, err := lstatRegularFile(prepared.result.Path)
	if err != nil {
		return zero, -1, err
	}
	if !exists || uint64(st.Size()) != prepared.result.FileBytes {
		return zero, -1, fmt.Errorf("transaction index merge: prepared output missing or changed: %s", prepared.result.Path)
	}
	if err := writeTransactionIndexManifest(base, manifest); err != nil {
		return zero, -1, err
	}
	published = true
	return merged, mergeAt, nil
}

func compactTransactionIndexWithPublishContext(ctx context.Context, ancientDir string, maxRows uint64, publishWrap func(func() error) error) (transactionIndexMergeOutcome, bool, error) {
	var zero transactionIndexMergeOutcome
	prepared, ok, err := prepareTransactionIndexMergeContext(ctx, ancientDir, maxRows)
	if err != nil || !ok {
		return zero, false, err
	}
	var (
		mergedDecl transactionIndexManifestRun
		mergeAt    int
	)
	publish := func() error {
		var pubErr error
		mergedDecl, mergeAt, pubErr = publishPreparedTransactionIndexMergeContext(ctx, ancientDir, prepared)
		return pubErr
	}
	if publishWrap != nil {
		err = publishWrap(publish)
	} else {
		err = publish()
	}
	if err != nil {
		return zero, false, err
	}
	return transactionIndexMergeOutcome{
		result:     prepared.result,
		mergeAt:    mergeAt,
		left:       prepared.left,
		right:      prepared.right,
		mergedDecl: mergedDecl,
		obsolete:   prepared.obsolete,
	}, true, nil
}

func selectTransactionIndexMergePair(manifest transactionIndexManifest, maxRows uint64) (int, bool) {
	if len(manifest.Runs) < 2 {
		return -1, false
	}
	// When unbounded (idle) compaction faces severe fragmentation, drain small
	// pairs first before spending budget on multi-GiB merges.
	if maxRows == 0 && len(manifest.Runs) > transactionIndexFragmentRunThreshold {
		if mergeAt, ok := selectTransactionIndexMergePairForLimit(manifest, transactionIndexFragmentFastDrainMaxRows); ok {
			return mergeAt, true
		}
	}
	return selectTransactionIndexMergePairForLimit(manifest, maxRows)
}

func selectTransactionIndexMergePairForLimit(
	manifest transactionIndexManifest,
	maxRows uint64,
) (int, bool) {
	runs := manifest.Runs
	if len(runs) < 2 {
		return -1, false
	}

	// Priority 1: rightmost adjacent pair in the same persisted compaction
	// generation, keeping steady-state write amplification strictly O(log N).
	for i := len(runs) - 2; i >= 0; i-- {
		left, right := runs[i], runs[i+1]
		if !transactionIndexRunsCanMerge(left, right) {
			continue
		}
		if !transactionIndexPairFitsMaxRows(left, right, maxRows) {
			continue
		}
		return i, true
	}

	// Priority 2a: equal effective compaction level missed by Priority 1.
	for i := len(runs) - 2; i >= 0; i-- {
		left, right := runs[i], runs[i+1]
		if !transactionIndexPairFitsMaxRows(left, right, maxRows) {
			continue
		}
		if effectiveTransactionIndexCompactionLevel(left) == effectiveTransactionIndexCompactionLevel(right) {
			return i, true
		}
	}

	// Priority 2b: geometric level inversion (smaller effective level to the
	// left of a larger one). Pick the smallest inversion first so small runs
	// coalesce before touching large neighbors.
	bestInv := -1
	for i := 0; i < len(runs)-1; i++ {
		left, right := runs[i], runs[i+1]
		if !transactionIndexPairFitsMaxRows(left, right, maxRows) {
			continue
		}
		if effectiveTransactionIndexCompactionLevel(left) >= effectiveTransactionIndexCompactionLevel(right) {
			continue
		}
		if bestInv < 0 || transactionIndexPairSmaller(runs, i, bestInv) {
			bestInv = i
		}
	}
	if bestInv >= 0 {
		return bestInv, true
	}

	// Priority 2c: pathological run-count guardrail. Healthy geometric pyramids
	// never exceed transactionIndexFragmentRunThreshold; if a manifest still
	// exceeds it, consolidate the smallest adjacent pair.
	if len(runs) > transactionIndexFragmentRunThreshold {
		best := -1
		for i := 0; i < len(runs)-1; i++ {
			if !transactionIndexPairFitsMaxRows(runs[i], runs[i+1], maxRows) {
				continue
			}
			if best < 0 || transactionIndexPairSmaller(runs, i, best) {
				best = i
			}
		}
		if best >= 0 {
			return best, true
		}
	}

	return -1, false
}

func transactionIndexPairFitsMaxRows(left, right transactionIndexManifestRun, maxRows uint64) bool {
	return maxRows == 0 || (left.Rows <= maxRows && right.Rows <= maxRows-left.Rows)
}

func transactionIndexPairSmaller(runs []transactionIndexManifestRun, a, b int) bool {
	rowsA := saturatingAddUint64(runs[a].Rows, runs[a+1].Rows)
	rowsB := saturatingAddUint64(runs[b].Rows, runs[b+1].Rows)
	if rowsA != rowsB {
		return rowsA < rowsB
	}
	blocksA := saturatingAddUint64(runs[a].EndBlock-runs[a].StartBlock, runs[a+1].EndBlock-runs[a+1].StartBlock)
	blocksB := saturatingAddUint64(runs[b].EndBlock-runs[b].StartBlock, runs[b+1].EndBlock-runs[b+1].StartBlock)
	if blocksA != blocksB {
		return blocksA < blocksB
	}
	return a > b
}

func saturatingAddUint64(a, b uint64) uint64 {
	sum, ok := checkedAdd(a, b)
	if !ok {
		return math.MaxUint64
	}
	return sum
}

func effectiveTransactionIndexCompactionLevel(run transactionIndexManifestRun) uint32 {
	if run.CompactionLevelSet {
		return run.CompactionLevel
	}
	return transactionIndexBaseCompactionLevel(run.EndBlock - run.StartBlock)
}

func mergedTransactionIndexCompactionLevel(left, right transactionIndexManifestRun, mergedBlocks uint64) uint32 {
	if left.CompactionLevelSet && right.CompactionLevelSet && left.CompactionLevel == right.CompactionLevel {
		return left.CompactionLevel + 1
	}
	leftLevel := effectiveTransactionIndexCompactionLevel(left)
	rightLevel := effectiveTransactionIndexCompactionLevel(right)
	level := max(leftLevel, rightLevel)
	if leftLevel == rightLevel {
		level = leftLevel + 1
	}
	if base := transactionIndexBaseCompactionLevel(mergedBlocks); base > level {
		level = base
	}
	return level
}

func transactionIndexRunsCanMerge(left, right transactionIndexManifestRun) bool {
	return left.CompactionLevelSet && right.CompactionLevelSet && left.CompactionLevel == right.CompactionLevel
}

func buildOrRecoverMergedTransactionIndex(path string, left, right *TransactionIndexRun) (TransactionIndexBuildResult, error) {
	return buildOrRecoverMergedTransactionIndexContext(context.Background(), path, left, right)
}

func mergedTransactionIndexPrefixBits(left, right *TransactionIndexRun) uint32 {
	minPrefix := min(left.PrefixBits(), right.PrefixBits())
	maxPrefix := max(left.PrefixBits(), right.PrefixBits(), transactionIndexDefaultPrefixBits)
	if maxPrefix > transactionIndexMaxPrefixBits {
		maxPrefix = transactionIndexMaxPrefixBits
	}
	totalRows := left.Rows() + right.Rows()
	wantedBuckets := ceilDivUint64(totalRows, transactionIndexTargetBucketRows)
	bits := uint32(0)
	for buckets := uint64(1); buckets < wantedBuckets && bits < maxPrefix; buckets <<= 1 {
		bits++
	}
	if bits < minPrefix {
		bits = minPrefix
	}
	return bits
}

func buildOrRecoverMergedTransactionIndexContext(ctx context.Context, path string, left, right *TransactionIndexRun) (TransactionIndexBuildResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	prefixBits := mergedTransactionIndexPrefixBits(left, right)
	expectedRows := left.Rows() + right.Rows()
	needReplace := false
	if run, err := OpenTransactionIndexRun(path); err == nil {
		// Require the current output version (V4): V4 inputs retain only the top
		// 48 hash bits, which cannot verify higher-precision fingerprints stored
		// in a legacy V1/V2/V3 run. Any unpublished legacy file is removed and
		// rebuilt as V4.
		canRecover := run.Version() == transactionIndexVersion &&
			run.StartBlock() == left.StartBlock() &&
			run.EndBlock() == right.EndBlock() &&
			run.PrefixBits() == prefixBits &&
			run.Rows() == expectedRows
		if canRecover {
			if err := run.VerifyContext(ctx); err != nil {
				_ = run.Close()
				if ctx.Err() != nil {
					return TransactionIndexBuildResult{}, ctx.Err()
				}
				canRecover = false
			}
		}
		if canRecover {
			matchErr := verifyRecoveredTransactionIndexRunMatchesIterator(ctx, run, expectedRows, mergeTransactionIndexIterator(left, right), nil)
			if matchErr == nil {
				syncErr := v2ReconcileSyncDir(filepath.Dir(path))
				res := TransactionIndexBuildResult{
					Path:       path,
					Rows:       run.Rows(),
					StartBlock: run.StartBlock(),
					EndBlock:   run.EndBlock(),
					PrefixBits: run.PrefixBits(),
					FileBytes:  run.Size(),
				}
				_ = run.Close()
				if syncErr != nil {
					return TransactionIndexBuildResult{}, fmt.Errorf("transaction index merge: sync recovered runs directory: %w", syncErr)
				}
				return res, nil
			}
			_ = run.Close()
			if !errors.Is(matchErr, errRecoveredTransactionIndexMismatch) {
				return TransactionIndexBuildResult{}, matchErr
			}
			needReplace = true
		} else {
			_ = run.Close()
			needReplace = true
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		if ctx.Err() != nil {
			return TransactionIndexBuildResult{}, ctx.Err()
		}
		needReplace = true
	}
	if needReplace {
		if err := removeUnpublishedTransactionIndexRun(path); err != nil {
			return TransactionIndexBuildResult{}, err
		}
	}
	return BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
		Context:    ctx,
		PrefixBits: prefixBits,
		StartBlock: left.StartBlock(),
		EndBlock:   right.EndBlock(),
		Iterate:    mergeTransactionIndexIterator(left, right),
	})
}

type transactionIndexMergeEntry struct {
	high, next uint64
	location   uint64
}

type transactionIndexMergeCursor struct {
	run                        *TransactionIndexRun
	prefix, currentPrefix, row uint32
	rows                       uint32
	fingerprints, locations    []byte
}

func (c *transactionIndexMergeCursor) next() (transactionIndexMergeEntry, bool, error) {
	for c.row >= c.rows {
		if uint64(c.prefix) >= uint64(1)<<c.run.PrefixBits() {
			return transactionIndexMergeEntry{}, false, nil
		}
		fingerprints, locations, err := c.run.readBucket(c.prefix)
		if err != nil {
			return transactionIndexMergeEntry{}, false, err
		}
		c.currentPrefix = c.prefix
		c.prefix++
		c.fingerprints, c.locations = fingerprints, locations
		c.row, c.rows = 0, uint32(len(fingerprints)/8)
	}
	i := int(c.row) * 8
	fingerprint := binary.BigEndian.Uint64(c.fingerprints[i : i+8])
	location := binary.BigEndian.Uint64(c.locations[i : i+8])
	c.row++
	high, next := transactionIndexRoute(c.currentPrefix, fingerprint, c.run.PrefixBits())
	return transactionIndexMergeEntry{high: high, next: next, location: location}, true, nil
}

func mergeTransactionIndexIterator(left, right *TransactionIndexRun) TransactionIndexIterator {
	return func(yield func(TransactionIndexEntry) error) error {
		leftCursor := transactionIndexMergeCursor{run: left}
		rightCursor := transactionIndexMergeCursor{run: right}
		leftEntry, haveLeft, err := leftCursor.next()
		if err != nil {
			return err
		}
		rightEntry, haveRight, err := rightCursor.next()
		if err != nil {
			return err
		}
		var previousHigh, previousNext, tie uint64
		havePrevious := false
		for haveLeft || haveRight {
			useLeft := !haveRight || haveLeft && (leftEntry.high < rightEntry.high || leftEntry.high == rightEntry.high && (leftEntry.next < rightEntry.next || (leftEntry.next == rightEntry.next && transactionIndexLocationBlock(leftEntry.location) > transactionIndexLocationBlock(rightEntry.location))))
			entry := rightEntry
			if useLeft {
				entry = leftEntry
				leftEntry, haveLeft, err = leftCursor.next()
			} else {
				rightEntry, haveRight, err = rightCursor.next()
			}
			if err != nil {
				return err
			}
			if !havePrevious || entry.high != previousHigh || entry.next != previousNext {
				previousHigh, previousNext, tie, havePrevious = entry.high, entry.next, 0, true
			} else {
				tie++
			}
			hash := syntheticTransactionIndexRouteHash(entry.high, entry.next, tie)
			if err := yield(TransactionIndexEntry{Hash: hash, Location: entry.location}); err != nil {
				return err
			}
		}
		return nil
	}
}

func transactionIndexRoute(prefix uint32, fingerprint uint64, prefixBits uint32) (uint64, uint64) {
	high := uint64(prefix)<<(64-prefixBits) | fingerprint>>prefixBits
	next := fingerprint << (64 - prefixBits)
	return high, next
}

func syntheticTransactionIndexRouteHash(high, next, tie uint64) [32]byte {
	var hash [32]byte
	binary.BigEndian.PutUint64(hash[0:8], high)
	binary.BigEndian.PutUint64(hash[8:16], next)
	binary.BigEndian.PutUint64(hash[16:24], tie)
	return hash
}

// syntheticTransactionIndexHash reconstructs the routed prefix/fingerprint
// bits consumed by BuildTransactionIndexRun. Remaining bits carry a monotonic
// tie breaker so distinct candidates with the same 64-bit fingerprint remain
// strictly ordered without pretending that the discarded full hash is known.
func syntheticTransactionIndexHash(prefix uint32, fingerprint, tie uint64, prefixBits uint32) [32]byte {
	high, next := transactionIndexRoute(prefix, fingerprint, prefixBits)
	return syntheticTransactionIndexRouteHash(high, next, tie)
}

func publishTransactionIndexMerge(ancientDir string, result TransactionIndexBuildResult, mergeAt int, left, right transactionIndexManifestRun) error {
	_, err := publishTransactionIndexMergeContext(context.Background(), ancientDir, result, mergeAt, left, right)
	return err
}

func publishTransactionIndexMergeContext(ctx context.Context, ancientDir string, result TransactionIndexBuildResult, mergeAt int, left, right transactionIndexManifestRun) (transactionIndexManifestRun, error) {
	var zero transactionIndexManifestRun
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	if err := verifyTransactionIndexBuildResultContext(ctx, ancientDir, result); err != nil {
		return zero, err
	}
	if err := v2ReconcileSyncDir(filepath.Dir(result.Path)); err != nil {
		return zero, fmt.Errorf("transaction index merge: sync runs directory: %w", err)
	}
	manifest, err := readTransactionIndexManifest(base)
	if err != nil {
		return zero, err
	}
	if err := validateTransactionIndexManifestContext(ctx, manifest); err != nil {
		return zero, err
	}
	if mergeAt < 0 || mergeAt+1 >= len(manifest.Runs) || manifest.Runs[mergeAt] != left || manifest.Runs[mergeAt+1] != right {
		var found bool
		mergeAt, found = findAdjacentTransactionIndexRuns(manifest.Runs, left, right)
		if !found {
			return zero, errors.New("transaction index merge: manifest pair changed")
		}
	}
	if result.StartBlock != left.StartBlock || result.EndBlock != right.EndBlock || result.Rows != left.Rows+right.Rows {
		return zero, errors.New("transaction index merge: build result does not cover manifest tail")
	}
	merged := transactionIndexManifestRun{
		File:               filepath.Base(result.Path),
		StartBlock:         result.StartBlock,
		EndBlock:           result.EndBlock,
		Rows:               result.Rows,
		CompactionLevel:    mergedTransactionIndexCompactionLevel(left, right, result.EndBlock-result.StartBlock),
		CompactionLevelSet: true,
	}
	runs := make([]transactionIndexManifestRun, 0, len(manifest.Runs)-1)
	runs = append(runs, manifest.Runs[:mergeAt]...)
	runs = append(runs, merged)
	runs = append(runs, manifest.Runs[mergeAt+2:]...)
	manifest.Runs = runs
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := writeTransactionIndexManifest(base, manifest); err != nil {
		return zero, err
	}
	return merged, nil
}
