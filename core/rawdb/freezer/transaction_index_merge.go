package freezer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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
	return compactTransactionIndexWithVersionsContext(ctx, ancientDir, maxRows, nil, nil)
}

func compactTransactionIndexWithVersionsContext(ctx context.Context, ancientDir string, maxRows uint64, knownVersions []uint32, publishWrap func(func() error) error) (transactionIndexMergeOutcome, bool, error) {
	var zero transactionIndexMergeOutcome
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) || len(manifest.Runs) < 2 {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, err
	}
	if err := validateTransactionIndexManifestContext(ctx, manifest); err != nil {
		return zero, false, err
	}
	runsDir := filepath.Join(base, transactionIndexRunsDirectory)
	var cachedVersions []uint32
	if len(knownVersions) == len(manifest.Runs) {
		cachedVersions = knownVersions
	}
	versionAt := func(i int) (uint32, error) {
		if cachedVersions != nil && cachedVersions[i] != 0 {
			return cachedVersions[i], nil
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		ver, err := readTransactionIndexRunVersion(filepath.Join(runsDir, manifest.Runs[i].File))
		if err != nil {
			return 0, err
		}
		if cachedVersions == nil {
			cachedVersions = make([]uint32, len(manifest.Runs))
		}
		cachedVersions[i] = ver
		return ver, nil
	}
	mergeAt, ok, err := selectTransactionIndexMergePairWithVersions(manifest, versionAt, maxRows)
	if err != nil {
		return zero, false, err
	}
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
	result, err := buildOrRecoverMergedTransactionIndexContext(ctx, mergedPath, left, right)
	if err != nil {
		return zero, false, err
	}
	var mergedDecl transactionIndexManifestRun
	publish := func() error {
		var pubErr error
		mergedDecl, pubErr = publishTransactionIndexMergeContext(ctx, ancientDir, result, mergeAt, leftDecl, rightDecl)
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
		result:     result,
		mergeAt:    mergeAt,
		left:       leftDecl,
		right:      rightDecl,
		mergedDecl: mergedDecl,
		obsolete:   []string{leftPath, rightPath},
	}, true, nil
}

func selectTransactionIndexMergePair(manifest transactionIndexManifest, maxRows uint64) (int, bool) {
	mergeAt, ok, _ := selectTransactionIndexMergePairWithVersions(manifest, nil, maxRows)
	return mergeAt, ok
}

func selectTransactionIndexMergePairWithVersions(
	manifest transactionIndexManifest,
	versionAt func(int) (uint32, error),
	maxRows uint64,
) (int, bool, error) {
	if len(manifest.Runs) < 2 {
		return -1, false, nil
	}
	// When unbounded (idle) compaction faces severe fragmentation, drain small
	// pairs first so thousands of tiny legacy/fragment runs collapse rapidly
	// before spending budget on multi-GiB merges.
	if maxRows == 0 && len(manifest.Runs) > transactionIndexFragmentRunThreshold {
		mergeAt, ok, err := selectTransactionIndexMergePairForLimit(manifest, versionAt, transactionIndexFragmentFastDrainMaxRows)
		if err != nil || ok {
			return mergeAt, ok, err
		}
	}
	return selectTransactionIndexMergePairForLimit(manifest, versionAt, maxRows)
}

func selectTransactionIndexMergePairForLimit(
	manifest transactionIndexManifest,
	versionAt func(int) (uint32, error),
	maxRows uint64,
) (int, bool, error) {
	runs := manifest.Runs
	if len(runs) < 2 {
		return -1, false, nil
	}

	// Priority 1: existing rightmost adjacent pair in the same persisted
	// compaction generation (or legacy size class), keeping steady-state
	// write amplification strictly O(log N).
	for i := len(runs) - 2; i >= 0; i-- {
		left, right := runs[i], runs[i+1]
		if !transactionIndexRunsCanMerge(left, right) {
			continue
		}
		if !transactionIndexPairFitsMaxRows(left, right, maxRows) {
			continue
		}
		return i, true, nil
	}

	// Priority 2a: equal effective compaction level missed by Priority 1
	// (e.g., CompactionLevelSet=false adjacent to true, or sub-leaf legacy
	// runs with differing power-of-two block classes).
	for i := len(runs) - 2; i >= 0; i-- {
		left, right := runs[i], runs[i+1]
		if !transactionIndexPairFitsMaxRows(left, right, maxRows) {
			continue
		}
		if effectiveTransactionIndexCompactionLevel(left) == effectiveTransactionIndexCompactionLevel(right) {
			return i, true, nil
		}
	}

	// Priority 2b: geometric level inversion (smaller effective level to the
	// left of a larger one, e.g. [L3, L0, L1, L2, L3] or [L0, L3]). New runs
	// append only on the right, so inverted runs are permanently stranded
	// without cross-level consolidation. Pick the smallest inversion first so
	// small runs coalesce before touching large neighbors.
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
		return bestInv, true, nil
	}

	// Priority 2c: upgrade stranded legacy V1/V2/V3 runs to V4 even when levels
	// happen to be strictly decreasing. Prefer pairs where both runs are legacy
	// (upgrading two files in one merge) before single-legacy pairs, choosing
	// the smallest combined row count in each tier.
	if versionAt != nil {
		bestBothLegacy := -1
		bestAnyLegacy := -1
		for i := 0; i < len(runs)-1; i++ {
			left, right := runs[i], runs[i+1]
			if !transactionIndexPairFitsMaxRows(left, right, maxRows) {
				continue
			}
			leftVer, err := versionAt(i)
			if err != nil {
				return -1, false, err
			}
			rightVer, err := versionAt(i + 1)
			if err != nil {
				return -1, false, err
			}
			leftLegacy := leftVer > 0 && leftVer < transactionIndexVersion
			rightLegacy := rightVer > 0 && rightVer < transactionIndexVersion
			if leftLegacy && rightLegacy {
				if bestBothLegacy < 0 || transactionIndexPairSmaller(runs, i, bestBothLegacy) {
					bestBothLegacy = i
				}
			} else if leftLegacy || rightLegacy {
				if bestAnyLegacy < 0 || transactionIndexPairSmaller(runs, i, bestAnyLegacy) {
					bestAnyLegacy = i
				}
			}
		}
		if bestBothLegacy >= 0 {
			return bestBothLegacy, true, nil
		}
		if bestAnyLegacy >= 0 {
			return bestAnyLegacy, true, nil
		}
	}

	// Priority 2d: pathological run-count guardrail. Healthy geometric pyramids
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
			return best, true, nil
		}
	}

	return -1, false, nil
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

func readTransactionIndexRunVersion(path string) (uint32, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	var header [12]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return 0, fmt.Errorf("transaction index header: %w", err)
	}
	if string(header[:8]) != transactionIndexMagic {
		return 0, errors.New("transaction index: unsupported magic or version")
	}
	version := binary.BigEndian.Uint32(header[8:12])
	if version != 1 && version != transactionIndexVersionV2 && version != transactionIndexVersionV3 && version != transactionIndexVersionV4 {
		return 0, errors.New("transaction index: unsupported magic or version")
	}
	return version, nil
}

func transactionIndexRunsCanMerge(left, right transactionIndexManifestRun) bool {
	if left.CompactionLevelSet || right.CompactionLevelSet {
		return left.CompactionLevelSet && right.CompactionLevelSet && left.CompactionLevel == right.CompactionLevel
	}
	return legacyTransactionIndexRunSizeClass(left.EndBlock-left.StartBlock) == legacyTransactionIndexRunSizeClass(right.EndBlock-right.StartBlock)
}

func legacyTransactionIndexRunSizeClass(blocks uint64) uint64 {
	if blocks <= 1 {
		return 1
	}
	class := uint64(1)
	for class < blocks && class <= ^uint64(0)/2 {
		class <<= 1
	}
	return class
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
			useLeft := !haveRight || haveLeft && (leftEntry.high < rightEntry.high || leftEntry.high == rightEntry.high && leftEntry.next <= rightEntry.next)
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
		return zero, errors.New("transaction index merge: manifest pair changed")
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
