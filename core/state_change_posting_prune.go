package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

var (
	// ErrStateChangePostingPruneDeferred leaves the caller's in-memory traversal
	// unchanged while the index builder owns its lock or the required prefix is unavailable.
	ErrStateChangePostingPruneDeferred = errors.New("state-change posting prune deferred")
	// ErrStateChangePostingPruneBoundaryChanged invalidates the current traversal
	// and its hot-prune permission. A fresh permission is required before retrying.
	ErrStateChangePostingPruneBoundaryChanged = errors.New("state-change posting prune boundary changed")
	// ErrStateChangePostingPruneProofExpired reports that rolling block expiry
	// has retired proofHead (proofHead < LowestBlockNum) while the lowest
	// retained canonical block remains intact. Callers holding a fresher
	// canonical proof for >= prunedThrough may refresh proofHead/proofHash in
	// place without discarding their in-progress sweep.
	ErrStateChangePostingPruneProofExpired = errors.New("state-change posting prune proof expired")
	// ErrStateChangeDirectoryPruneUnsupported reports that the active database
	// does not support pinned blockbuffer + durable prefix snapshots required
	// for safe online orphan directory deletion.
	ErrStateChangeDirectoryPruneUnsupported = errors.New("state-change directory prune unsupported")
)

// StateChangePostingPruneTimings records elapsed phases even when a call fails.
// ChainHeld includes admission, proof, scan and write; GateHeld overlaps it.
// Zero means that phase was not entered (or was below clock resolution).
type StateChangePostingPruneTimings struct {
	ChainWait, ChainHeld, Admission, Proof, GateHeld time.Duration
}

// StateChangePostingPruneAdmission runs synchronously with both chain/index
// locks held. It must not acquire either lock, perform device/proc reads or wait
// for a maintenance lease. On success it returns a non-nil release function;
// the core wrapper releases the lease on every exit before unlocking the chain.
type StateChangePostingPruneAdmission func() (release func(), admitted bool)

// PruneStateChangePostingChunk deletes one bounded set of wholly stale frames.
// prunedThrough must come from a successful hot-history prune in this process;
// proofHead/proofHash are that prune's previously verified canonical boundary.
// They must remain fixed throughout the cursor traversal. A manifest watermark
// alone is not this permission: offline restore/reset can rewrite old history.
//
// A zero anchor starts a traversal. Successful calls return the canonical hash
// at prunedThrough, which must accompany subsequent cursors. All progress is in
// memory; callers must not persist a cursor ahead of these unsynced deletions.
// No directory rows, stage watermarks or manifest progress are modified.
//
// The lock order matches the index builder and Close. chainmu also excludes
// canonical rewinds, which do not acquire stateHistoryIndexMu. Both locks stay
// held through the chunk's batch write. Existing async commits/flushes may keep
// writing strictly beyond the verified durable prefix; those immutable frame
// keys cannot replace the <= prunedThrough frames considered for deletion.
// The index lock is acquired opportunistically. The chain lock queues behind
// existing holders, so per-block import can hand it off without a maintenance
// timer having to hit the tiny unlock/relock interval. Waiting has no hard
// timeout: cancellation is checked immediately after acquisition, and shutdown
// may need to wait for an existing holder to finish. Limits bound work between
// rows, not lock-wait time or the latency of an individual DB call.
func (bc *BlockChain) PruneStateChangePostingChunk(ctx context.Context, prunedThrough, proofHead uint64, proofHash, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (rawdb.StateChangePostingPruneChunkResult, common.Hash, error) {
	result, nextAnchor, _, err := bc.pruneStateChangePostingChunk(ctx, prunedThrough, proofHead, proofHash, anchor, cursor, limits, nil)
	return result, nextAnchor, err
}

// PruneStateChangePostingChunkWithAdmission acquires resource admission only
// after queuing for chainmu. No maintenance lease is retained while waiting.
// Admission is mandatory here; the original entry point remains compatible for
// callers that already coordinate their own resource budget.
func (bc *BlockChain) PruneStateChangePostingChunkWithAdmission(ctx context.Context, prunedThrough, proofHead uint64, proofHash, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits, admit StateChangePostingPruneAdmission) (rawdb.StateChangePostingPruneChunkResult, common.Hash, StateChangePostingPruneTimings, error) {
	if admit == nil {
		return rawdb.StateChangePostingPruneChunkResult{NextCursor: bytes.Clone(cursor)}, anchor, StateChangePostingPruneTimings{}, errors.New("state-change posting prune: missing resource admission")
	}
	return bc.pruneStateChangePostingChunk(ctx, prunedThrough, proofHead, proofHash, anchor, cursor, limits, admit)
}

type postingPruneMode uint8

const (
	postingPruneModeChunk postingPruneMode = iota
	postingPruneModeDirectory
	postingPruneModeV4Epochs
)

// PruneStateChangeDirectoryChunkWithAdmission removes one bounded page of
// orphan state-change key directory rows whose latest key has zero posting
// frames in a pinned view spanning durable storage and every live blockbuffer
// overlay. It enforces the exact same canonical proofs, lock ordering, and
// resource admission as PruneStateChangePostingChunkWithAdmission.
func (bc *BlockChain) PruneStateChangeDirectoryChunkWithAdmission(ctx context.Context, prunedThrough, proofHead uint64, proofHash, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits, admit StateChangePostingPruneAdmission) (rawdb.StateChangePostingPruneChunkResult, common.Hash, StateChangePostingPruneTimings, error) {
	if admit == nil {
		return rawdb.StateChangePostingPruneChunkResult{NextCursor: bytes.Clone(cursor)}, anchor, StateChangePostingPruneTimings{}, errors.New("state-change directory prune: missing resource admission")
	}
	return bc.pruneStateChangePostingChunkMode(ctx, prunedThrough, proofHead, proofHash, anchor, cursor, limits, admit, postingPruneModeDirectory)
}

// PruneStateChangePostingV4EpochsWithAdmission drops every wholly expired v4
// posting epoch [0, StateChangePostingExpiredEndEpoch(prunedThrough)) in O(1)
// via DeleteRange under the same lock ordering, canonical boundary proof, stage
// verification, and resource admission as PruneStateChangePostingChunkWithAdmission.
// It never scans rows or modifies cursor/directory state, allowing newly expired
// v4 epochs to be reclaimed immediately even while a legacy v3 or directory
// sweep is in progress against an older frozen target.
func (bc *BlockChain) PruneStateChangePostingV4EpochsWithAdmission(ctx context.Context, prunedThrough, proofHead uint64, proofHash common.Hash, admit StateChangePostingPruneAdmission) (rawdb.StateChangePostingPruneChunkResult, StateChangePostingPruneTimings, error) {
	if admit == nil {
		return rawdb.StateChangePostingPruneChunkResult{}, StateChangePostingPruneTimings{}, errors.New("state-change posting v4 epoch prune: missing resource admission")
	}
	result, _, timing, err := bc.pruneStateChangePostingChunkMode(ctx, prunedThrough, proofHead, proofHash, common.Hash{}, nil, rawdb.StateChangePostingPruneLimits{}, admit, postingPruneModeV4Epochs)
	return result, timing, err
}

func (bc *BlockChain) pruneStateChangePostingChunk(ctx context.Context, prunedThrough, proofHead uint64, proofHash, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits, admit StateChangePostingPruneAdmission) (rawdb.StateChangePostingPruneChunkResult, common.Hash, StateChangePostingPruneTimings, error) {
	return bc.pruneStateChangePostingChunkMode(ctx, prunedThrough, proofHead, proofHash, anchor, cursor, limits, admit, postingPruneModeChunk)
}

// warmPostingPruneProofCache performs unlocked best-effort reads of the up to
// four canonical block bodies needed by the proof phase so Pebble block cache
// and ancient/OS page cache faults happen without holding chainmu. Authoritative
// verification still runs under chainmu.
func (bc *BlockChain) warmPostingPruneProofCache(prunedThrough, proofHead uint64) {
	var heights [5]uint64
	used := 0
	addHeight := func(h uint64) {
		for i := 0; i < used; i++ {
			if heights[i] == h {
				return
			}
		}
		if used >= len(heights) {
			return
		}
		heights[used] = h
		used++
	}
	lowest := bc.LowestBlockNum()
	if lowest > 0 {
		addHeight(lowest)
		if proofHead >= lowest {
			addHeight(proofHead)
		}
		if prunedThrough >= lowest {
			addHeight(prunedThrough)
		}
	} else {
		addHeight(proofHead)
		addHeight(prunedThrough)
	}
	for _, stage := range [...]rawdb.StageID{rawdb.StageFinish, rawdb.StageStateHistoryIndex} {
		if row, ok, err := rawdb.ReadStageProgressRow(bc.db, stage); err == nil && ok {
			addHeight(row.BlockNum)
		}
	}
	for i := 0; i < used; i++ {
		_, _, _ = bc.readCanonicalHashStrict(heights[i])
	}
}

func (bc *BlockChain) pruneStateChangePostingChunkMode(ctx context.Context, prunedThrough, proofHead uint64, proofHash, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits, admit StateChangePostingPruneAdmission, mode postingPruneMode) (result rawdb.StateChangePostingPruneChunkResult, nextAnchor common.Hash, timing StateChangePostingPruneTimings, retErr error) {
	result = rawdb.StateChangePostingPruneChunkResult{NextCursor: bytes.Clone(cursor)}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, anchor, timing, err
	}
	if bc == nil || bc.db == nil || bc.chaindb == nil {
		return result, anchor, timing, errors.New("state-change posting prune: unavailable blockchain database")
	}
	if prunedThrough == 0 || proofHead < prunedThrough || proofHash == (common.Hash{}) {
		return result, anchor, timing, errors.New("state-change posting prune: invalid hot-prune proof")
	}
	if len(cursor) != 0 && anchor == (common.Hash{}) {
		return result, anchor, timing, errors.New("state-change posting prune: resumed cursor has no canonical anchor")
	}
	if !bc.stateHistoryIndexMu.TryLock() {
		return result, anchor, timing, ErrStateChangePostingPruneDeferred
	}
	defer bc.stateHistoryIndexMu.Unlock()
	if bc.closed.Load() || bc.config == nil || !bc.config.HistoryEnabled {
		return result, anchor, timing, ErrStateChangePostingPruneDeferred
	}
	bc.warmPostingPruneProofCache(prunedThrough, proofHead)
	waitStarted := time.Now()
	bc.chainmu.Lock()
	acquiredAt := time.Now()
	timing.ChainWait = acquiredAt.Sub(waitStarted)
	defer func() {
		timing.ChainHeld = time.Since(acquiredAt)
		bc.chainmu.Unlock()
	}()
	if err := ctx.Err(); err != nil {
		return result, anchor, timing, err
	}
	if bc.closed.Load() || bc.config == nil || !bc.config.HistoryEnabled {
		return result, anchor, timing, ErrStateChangePostingPruneDeferred
	}
	head := bc.CurrentBlock()
	if head == nil || head.Number() < proofHead {
		return result, anchor, timing, ErrStateChangePostingPruneDeferred
	}
	// Read only the published scalar, without copying the DP maps or falling
	// back to a state/commitment lookup under this maintenance critical section.
	solidified := int64(-1)
	bc.dynPropsCacheMu.RLock()
	if bc.dynPropsCache != nil {
		solidified = bc.dynPropsCache.LatestSolidifiedBlockNum()
	}
	bc.dynPropsCacheMu.RUnlock()
	if solidified < 0 || uint64(solidified) < prunedThrough {
		return result, anchor, timing, ErrStateChangePostingPruneDeferred
	}

	if admit != nil {
		started := time.Now()
		release, admitted := admit()
		timing.Admission = time.Since(started)
		// Defensively release an acquired lease even if a callback rejects.
		if release != nil {
			leaseStarted := time.Now()
			defer func() {
				release()
				timing.GateHeld = time.Since(leaseStarted)
			}()
		}
		if !admitted {
			return result, anchor, timing, ErrStateChangePostingPruneDeferred
		}
		if release == nil {
			return result, anchor, timing, errors.New("state-change posting prune: admission has no lease")
		}
		if err := ctx.Err(); err != nil {
			return result, anchor, timing, err
		}
	}
	proofStarted := time.Now()
	verifying := true
	defer func() {
		if verifying {
			timing.Proof = time.Since(proofStarted)
		}
	}()

	// At most five canonical heights are read: lowest, proof, Finish, index, and H.
	// Reuse coincident heights without allocating a map.
	var heights [5]uint64
	var hashes [5]common.Hash
	used := 0
	lookup := func(height uint64) (common.Hash, bool, error) {
		for i := 0; i < used; i++ {
			if heights[i] == height {
				return hashes[i], true, nil
			}
		}
		hash, ok, err := bc.readCanonicalHashStrict(height)
		if err == nil && ok && hash != (common.Hash{}) && used < len(heights) {
			heights[used], hashes[used] = height, hash
			used++
		}
		return hash, ok, err
	}
	lowest := bc.LowestBlockNum()
	if lowest > 0 && proofHead < lowest {
		lowestHash, ok, err := lookup(lowest)
		if err != nil {
			return result, anchor, timing, fmt.Errorf("state-change posting prune: read lowest canonical block %d: %w", lowest, err)
		}
		if !ok || lowestHash == (common.Hash{}) {
			return result, anchor, timing, fmt.Errorf("state-change posting prune: missing lowest canonical block %d", lowest)
		}
		return result, anchor, timing, ErrStateChangePostingPruneProofExpired
	}
	canonicalProof, ok, err := lookup(proofHead)
	if err != nil {
		return result, anchor, timing, fmt.Errorf("state-change posting prune: read proof block %d: %w", proofHead, err)
	}
	if !ok || canonicalProof == (common.Hash{}) {
		// Rolling block expiry runs without chainmu and may have retired
		// proofHead between our initial LowestBlockNum() read and lookup().
		if newLowest := bc.LowestBlockNum(); newLowest > 0 && proofHead < newLowest {
			lowestHash, lowestOK, lowestErr := lookup(newLowest)
			if lowestErr != nil {
				return result, anchor, timing, fmt.Errorf("state-change posting prune: read lowest canonical block %d: %w", newLowest, lowestErr)
			}
			if !lowestOK || lowestHash == (common.Hash{}) {
				return result, anchor, timing, fmt.Errorf("state-change posting prune: missing lowest canonical block %d", newLowest)
			}
			return result, anchor, timing, ErrStateChangePostingPruneProofExpired
		}
		return result, anchor, timing, fmt.Errorf("state-change posting prune: missing canonical proof block %d", proofHead)
	}
	if canonicalProof != proofHash {
		return result, anchor, timing, ErrStateChangePostingPruneBoundaryChanged
	}
	for _, requirement := range [...]struct {
		stage rawdb.StageID
		block uint64
	}{{rawdb.StageFinish, proofHead}, {rawdb.StageStateHistoryIndex, prunedThrough}} {
		block, exists, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, requirement.stage, lookup)
		if err != nil {
			return result, anchor, timing, fmt.Errorf("state-change posting prune: verify %s: %w", requirement.stage, err)
		}
		if !exists || block < requirement.block {
			return result, anchor, timing, ErrStateChangePostingPruneDeferred
		}
	}
	var canonicalAnchor common.Hash
	verifyConcurrentExpiry := func(fallbackHeight uint64, fallbackLabel string) (bool, error) {
		newLowest := bc.LowestBlockNum()
		if newLowest == 0 || newLowest <= fallbackHeight {
			return false, fmt.Errorf("state-change posting prune: missing %s %d", fallbackLabel, fallbackHeight)
		}
		lowestHash, lowestOK, lowestErr := lookup(newLowest)
		if lowestErr != nil {
			return false, fmt.Errorf("state-change posting prune: read lowest canonical block %d: %w", newLowest, lowestErr)
		}
		if !lowestOK || lowestHash == (common.Hash{}) {
			return false, fmt.Errorf("state-change posting prune: missing lowest canonical block %d", newLowest)
		}
		if proofHead < newLowest {
			return false, ErrStateChangePostingPruneProofExpired
		}
		return true, nil
	}
	if lowest > 0 {
		// Under rolling block expiry, anchor on the verified canonical proofHead
		// hash so advancing LowestBlockNum past prunedThrough mid-sweep does not
		// spuriously invalidate the traversal anchor.
		checkHeight := prunedThrough
		checkLabel := "boundary"
		if prunedThrough < lowest {
			checkHeight = lowest
			checkLabel = "lowest canonical block"
		}
		checkHash, ok, err := lookup(checkHeight)
		if err != nil {
			return result, anchor, timing, fmt.Errorf("state-change posting prune: read %s %d: %w", checkLabel, checkHeight, err)
		}
		if !ok || checkHash == (common.Hash{}) {
			if _, expErr := verifyConcurrentExpiry(checkHeight, checkLabel); expErr != nil {
				return result, anchor, timing, expErr
			}
		}
		canonicalAnchor = canonicalProof
	} else {
		canonicalAnchor, ok, err = lookup(prunedThrough)
		if err != nil {
			return result, anchor, timing, fmt.Errorf("state-change posting prune: read boundary %d: %w", prunedThrough, err)
		}
		if !ok || canonicalAnchor == (common.Hash{}) {
			if _, expErr := verifyConcurrentExpiry(prunedThrough, "canonical boundary"); expErr != nil {
				return result, anchor, timing, expErr
			}
			canonicalAnchor = canonicalProof
		}
	}
	if anchor != (common.Hash{}) && anchor != canonicalAnchor {
		return result, anchor, timing, ErrStateChangePostingPruneBoundaryChanged
	}
	timing.Proof = time.Since(proofStarted)
	verifying = false
	if mode == postingPruneModeV4Epochs {
		writeStarted := time.Now()
		firstEpoch, endEpoch, dropped, didRange, err := rawdb.PruneStateChangePostingV4EpochsThroughRange(ctx, bc.db, prunedThrough)
		result.WriteDuration = time.Since(writeStarted)
		if err != nil {
			return result, canonicalAnchor, timing, err
		}
		if didRange {
			result.V4EpochsDropped = dropped
			result.V4RangeDeletes = 1
			result.V4DeletedStartEpoch = firstEpoch
			result.V4DeletedEndEpoch = endEpoch
		}
		return result, canonicalAnchor, timing, nil
	}
	if mode == postingPruneModeDirectory {
		if bc.buffer == nil {
			return result, anchor, timing, ErrStateChangeDirectoryPruneUnsupported
		}
		// Drain pending async commits under chainmu so every committed block's
		// posting writes have landed in bc.buffer before capturing the view.
		bc.WaitForCommitSettled()
		view, snapErr := bc.buffer.TryNewReadSnapshot()
		if errors.Is(snapErr, blockbuffer.ErrReadSnapshotUnsupported) {
			return result, anchor, timing, ErrStateChangeDirectoryPruneUnsupported
		}
		if errors.Is(snapErr, blockbuffer.ErrReadSnapshotBusy) {
			return result, anchor, timing, ErrStateChangePostingPruneDeferred
		}
		if snapErr != nil {
			return result, anchor, timing, snapErr
		}
		defer view.Close()
		postingPrefix, _, dirPrefix, _ := rawdb.StateHistoryPostingKeyspaceBounds()
		v4Prefix, _ := rawdb.StateHistoryPostingV4KeyspaceBounds()
		if limits.LiveFilter != nil {
			view.VisitOverlayKeysWithPrefix(postingPrefix, limits.LiveFilter.AddPostingKey)
			view.VisitOverlayKeysWithPrefix(v4Prefix, limits.LiveFilter.AddPostingKey)
		}
		hasOverlayDir := false
		view.VisitOverlayKeysWithPrefix(dirPrefix, func([]byte) {
			hasOverlayDir = true
		})
		limits.AllowEmptyPostingRangeDelete = !hasOverlayDir
		result, err = rawdb.PruneStagingStateChangeDirectoryChunk(ctx, bc.db, view, cursor, limits)
		if err != nil {
			return result, anchor, timing, err
		}
		return result, canonicalAnchor, timing, nil
	}
	// Seed any live postings already buffered in memory (before the sweep's
	// write observer was installed) into LiveFilter before scanning durable
	// storage. Even if FlushUpTo later moves those layers to bc.db behind the
	// posting cursor, their hashes are already protected in LiveFilter.
	if limits.LiveFilter != nil && len(cursor) == 0 {
		bc.WaitForCommitSettled()
		if bc.buffer != nil {
			postingPrefix, _, _, _ := rawdb.StateHistoryPostingKeyspaceBounds()
			v4Prefix, _ := rawdb.StateHistoryPostingV4KeyspaceBounds()
			bc.buffer.VisitOverlayKeysWithPrefix(postingPrefix, limits.LiveFilter.AddPostingKey)
			bc.buffer.VisitOverlayKeysWithPrefix(v4Prefix, limits.LiveFilter.AddPostingKey)
		}
	}
	result, err = rawdb.PruneStaleStateChangePostingChunkContext(ctx, bc.db, prunedThrough, cursor, limits)
	if err != nil {
		return result, anchor, timing, err
	}
	return result, canonicalAnchor, timing, nil
}

// CompactStateHistoryPostingSlice compacts one bounded half-open slice of the
// state-change posting or key-directory keyspace without holding chainmu or
// stateHistoryIndexMu. Pebble Compact is thread-safe, so live block import
// continues uninterrupted. Returns compacted=false when the underlying engine
// reports zero SST bytes overlapping [start, limit).
func (bc *BlockChain) CompactStateHistoryPostingSlice(ctx context.Context, start, limit []byte) (bool, error) {
	var estimate func([]byte, []byte) (uint64, error)
	if bc != nil && bc.db != nil {
		if estimator, ok := bc.db.(interface {
			EstimateDiskUsage([]byte, []byte) (uint64, error)
		}); ok {
			estimate = estimator.EstimateDiskUsage
		}
	}
	return bc.compactStateHistoryPostingSliceWithEstimator(ctx, start, limit, estimate)
}

func (bc *BlockChain) compactStateHistoryPostingSliceWithEstimator(
	ctx context.Context,
	start, limit []byte,
	estimate func([]byte, []byte) (uint64, error),
) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if bc == nil || bc.db == nil || bc.closed.Load() {
		return false, ErrBlockChainClosed
	}
	if !rawdb.IsValidStateHistoryPostingCompactRange(start, limit) {
		return false, errors.New("state-change posting compact: range outside posting/directory keyspace")
	}
	if estimate != nil {
		if est, err := estimate(start, limit); err == nil && est == 0 {
			return false, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if bc.closed.Load() {
		return false, ErrBlockChainClosed
	}
	if err := bc.db.Compact(start, limit); err != nil {
		return false, err
	}
	return true, nil
}
