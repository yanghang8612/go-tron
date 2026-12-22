package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

// historyStagingTrioKey uniquely identifies a concrete 3-file state-history trio
// by its three manifest-relative paths, independently of its content-addressed
// ContentID (two distinct paths with identical bytes share a ContentID but must
// remain separate concrete trios for presence checks and metadata retirement).
type historyStagingTrioKey [3]string

type historyStagingConcreteTrio struct {
	key       historyStagingTrioKey
	contentID [32]byte
	refs      [3]SegmentRef
	rowCount  int
}

func (t *historyStagingConcreteTrio) physicalWidth() int {
	if t == nil {
		return 0
	}
	if historyStagingOmittedIndex(t.refs) {
		return 2
	}
	return 3
}

// retiredHistoryStagingTrios derives immutable ContentIDs from complete
// retired state-history trios. An incomplete/legacy trio has no deletion
// authorization and remains on disk until it can be inspected explicitly.
func retiredHistoryStagingTrios(manifest *Manifest) (map[string][32]byte, [][32]byte, error) {
	return historyStagingTriosFromSlice(manifest.Retired)
}

func retiredHistoryStagingConcreteTrios(manifest *Manifest) (map[string]*historyStagingConcreteTrio, error) {
	if manifest == nil {
		return nil, nil
	}
	return historyStagingConcreteTriosFromSlice(manifest.Retired)
}

type historyStagingRetiredRange struct {
	contentID   [32]byte
	fromTx      uint64
	toTx        uint64
	prefixMaxTo uint64
}

type historyStagingRetiredIndex struct {
	entries []historyStagingRetiredRange
}

func buildHistoryStagingRetiredIndex(manifest *Manifest) (*historyStagingRetiredIndex, error) {
	trios, err := retiredHistoryStagingConcreteTrios(manifest)
	if err != nil {
		return nil, err
	}
	byID := make(map[[32]byte][2]uint64, len(trios)/3+1)
	for _, trio := range trios {
		if trio == nil {
			continue
		}
		h := trio.refs[0]
		if existing, ok := byID[trio.contentID]; ok {
			if h.FromTxNum < existing[0] {
				existing[0] = h.FromTxNum
			}
			if h.ToTxNum > existing[1] {
				existing[1] = h.ToTxNum
			}
			byID[trio.contentID] = existing
		} else {
			byID[trio.contentID] = [2]uint64{h.FromTxNum, h.ToTxNum}
		}
	}
	entries := make([]historyStagingRetiredRange, 0, len(byID))
	for cid, rng := range byID {
		entries = append(entries, historyStagingRetiredRange{
			contentID: cid,
			fromTx:    rng[0],
			toTx:      rng[1],
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].fromTx != entries[j].fromTx {
			return entries[i].fromTx < entries[j].fromTx
		}
		return string(entries[i].contentID[:]) < string(entries[j].contentID[:])
	})
	var maxTo uint64
	for i := range entries {
		if entries[i].toTx > maxTo {
			maxTo = entries[i].toTx
		}
		entries[i].prefixMaxTo = maxTo
	}
	return &historyStagingRetiredIndex{entries: entries}, nil
}

// overlapping returns all retired ContentIDs whose [fromTx, toTx] overlaps
// [minTx, maxTx], sorted in ascending fromTx order, in O(log N + K) time.
func (idx *historyStagingRetiredIndex) overlapping(minTx, maxTx uint64) [][32]byte {
	if idx == nil || len(idx.entries) == 0 || maxTx < minTx {
		return nil
	}
	upper := sort.Search(len(idx.entries), func(i int) bool {
		return idx.entries[i].fromTx > maxTx
	})
	var matches [][32]byte
	for i := upper - 1; i >= 0; i-- {
		if idx.entries[i].prefixMaxTo < minTx {
			break
		}
		if idx.entries[i].toTx >= minTx {
			matches = append(matches, idx.entries[i].contentID)
		}
	}
	for l, r := 0, len(matches)-1; l < r; l, r = l+1, r-1 {
		matches[l], matches[r] = matches[r], matches[l]
	}
	return matches
}

func activeHistoryStagingTrios(manifest *Manifest) (map[string][32]byte, [][32]byte, error) {
	if manifest == nil {
		return nil, nil, nil
	}
	return historyStagingTriosFromSlice(manifest.Segments)
}

func historyStagingTriosFromSlice(refs []SegmentRef) (map[string][32]byte, [][32]byte, error) {
	triosByPath, err := historyStagingConcreteTriosFromSlice(refs)
	if err != nil {
		return nil, nil, err
	}
	paths := make(map[string][32]byte, len(triosByPath))
	seenIDs := make(map[[32]byte]struct{}, len(triosByPath)/3+1)
	for path, trio := range triosByPath {
		paths[path] = trio.contentID
		seenIDs[trio.contentID] = struct{}{}
	}
	ids := make([][32]byte, 0, len(seenIDs))
	for id := range seenIDs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return string(ids[i][:]) < string(ids[j][:]) })
	return paths, ids, nil
}

func historyStagingConcreteTriosFromSlice(refs []SegmentRef) (map[string]*historyStagingConcreteTrio, error) {
	byPath := make(map[string]SegmentRef, len(refs))
	pathCounts := make(map[string]int, len(refs))
	for _, ref := range refs {
		if prior, exists := byPath[ref.Path]; exists && prior != ref {
			return nil, fmt.Errorf("snapshots: path %q has conflicting metadata", ref.Path)
		}
		byPath[ref.Path] = ref
		pathCounts[ref.Path]++
	}
	triosByPath := make(map[string]*historyStagingConcreteTrio)
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, errors.New("snapshots: missing state history domain registry")
	}
	seenKeys := make(map[historyStagingTrioKey]struct{})
	for _, history := range refs {
		if history.NormalizedDataset() != SegmentDatasetStateDomainChange || history.Kind != SegmentHistory || !cfg.IsHistoryBinarySegmentPath(history.Path) {
			continue
		}
		idx, hasIdx := byPath[cfg.HistoryIndexPathFor(history.Path)]
		accessor, hasAccessor := byPath[cfg.HistoryAccessorPathFor(history.Path)]
		if !hasAccessor ||
			accessor.NormalizedDataset() != SegmentDatasetStateDomainChange ||
			accessor.Kind != SegmentAccessor ||
			accessor.FromTxNum != history.FromTxNum ||
			accessor.ToTxNum != history.ToTxNum ||
			accessor.effectiveAggregationSteps() != history.effectiveAggregationSteps() {
			continue // incomplete or incompatible trio remains physically protected
		}
		if hasIdx {
			if idx.NormalizedDataset() != SegmentDatasetStateDomainChange ||
				idx.Kind != SegmentInverted ||
				idx.FromTxNum != history.FromTxNum ||
				idx.ToTxNum != history.ToTxNum ||
				idx.effectiveAggregationSteps() != history.effectiveAggregationSteps() {
				continue
			}
		} else if !accessor.SelfIndexed {
			continue // non-self-indexed history requires index companion
		}
		key := historyStagingTrioKey{history.Path, idx.Path, accessor.Path}
		if _, dup := seenKeys[key]; dup {
			continue
		}
		trioRefs := [3]SegmentRef{history, idx, accessor}
		id, err := historyStagingTrioID(trioRefs)
		if err != nil {
			continue
		} // missing checksum is not a GC proof
		seenKeys[key] = struct{}{}
		rowCount := pathCounts[history.Path] + pathCounts[accessor.Path]
		if hasIdx {
			rowCount += pathCounts[idx.Path]
		}
		trio := &historyStagingConcreteTrio{
			key:       key,
			contentID: id,
			refs:      trioRefs,
			rowCount:  rowCount,
		}
		for _, ref := range trioRefs {
			if ref.Path == "" {
				continue
			}
			if prior, present := triosByPath[ref.Path]; present && prior.key != trio.key {
				return nil, fmt.Errorf("snapshots: path %q belongs to conflicting concrete trios", ref.Path)
			}
			triosByPath[ref.Path] = trio
		}
	}
	return triosByPath, nil
}

// validateRemoteManifestStagingCompatibility verifies BEFORE replacing
// manifest.json in a staging-bound production directory that incoming does not
// regress reset epoch or manifest generation, satisfies resetColdIsolated,
// preserves or crash-recoverably retires every active local staging cold
// binding (with verified rebind feasibility), and does not displace any
// unreferenced-by-Retired local cold trio still pinned by staging.
func validateRemoteManifestStagingCompatibility(ctx context.Context, dir string, prior, incoming *Manifest, binding *historyStagingRetentionBinding) error {
	if incoming == nil {
		return errors.New("snapshots: nil incoming remote manifest")
	}
	if prior != nil {
		if prior.Chain != nil {
			priorChain := *prior.Chain
			normalizeChainIdentity(&priorChain)
			if err := incoming.ValidateChainIdentity(priorChain); err != nil {
				return fmt.Errorf("snapshots: remote manifest chain identity conflicts with local staged manifest: %w", err)
			}
		}
		if incoming.HistoryStagingResetEpoch < prior.HistoryStagingResetEpoch {
			return errors.New("snapshots: cold publication dropped durable history staging reset epoch")
		}
		if incoming.Generation < prior.Generation {
			return fmt.Errorf("snapshots: remote manifest generation %d regresses below local staged generation %d", incoming.Generation, prior.Generation)
		}
	}
	if binding == nil || binding.manager == nil {
		return nil
	}
	isolated, err := binding.resetColdIsolated(incoming)
	if err != nil {
		return fmt.Errorf("snapshots: check remote manifest reset cold isolation: %w", err)
	}
	if !isolated {
		return fmt.Errorf("snapshots: remote manifest reset epoch %d incompatible with local staging reset isolation", incoming.HistoryStagingResetEpoch)
	}
	if _, hasIntent, intentErr := binding.manager.ReadResetIntent(); intentErr != nil {
		return fmt.Errorf("snapshots: read local staging reset intent before remote install: %w", intentErr)
	} else if !hasIntent {
		wantEpoch := uint64(0)
		if prior != nil {
			wantEpoch = prior.HistoryStagingResetEpoch
		}
		if incoming.HistoryStagingResetEpoch != wantEpoch {
			return fmt.Errorf("snapshots: remote manifest reset epoch %d mismatches local staging epoch %d without reset intent", incoming.HistoryStagingResetEpoch, wantEpoch)
		}
	}
	_, incomingActiveIDs, err := activeHistoryStagingTrios(incoming)
	if err != nil {
		return err
	}
	incomingActiveSet := make(map[[32]byte]struct{}, len(incomingActiveIDs))
	for _, id := range incomingActiveIDs {
		incomingActiveSet[id] = struct{}{}
	}
	_, incomingRetiredIDs, err := retiredHistoryStagingTrios(incoming)
	if err != nil {
		return err
	}
	incomingRetiredSet := make(map[[32]byte]struct{}, len(incomingRetiredIDs))
	for _, id := range incomingRetiredIDs {
		incomingRetiredSet[id] = struct{}{}
	}

	// Verify every active local staging cold binding against incoming BEFORE
	// touching manifest.json. Any bound ContentID absent from BOTH
	// incoming.Segments and incoming.Retired would be skipped by
	// reconcileHistoryStagingColdDependencies (and crash recovery) and is
	// therefore rejected fail-closed.
	var after []byte
	for {
		routes, next, done, err := binding.manager.ScanRoutes(ctx, after, 256)
		if err != nil {
			return fmt.Errorf("snapshots: scan local staging routes before remote install: %w", err)
		}
		for _, route := range routes {
			coldBinding, hasBinding, err := binding.manager.ReadColdBindingAt(route.Epoch, route.Bucket)
			if err != nil {
				return fmt.Errorf("snapshots: read local cold binding bucket %d before remote install: %w", route.Bucket, err)
			}
			if !hasBinding || len(coldBinding.Spans) == 0 {
				continue
			}
			if coldBinding.ManifestEpoch > 0 && incoming.Generation < coldBinding.ManifestEpoch {
				return fmt.Errorf("snapshots: remote manifest generation %d regresses below local cold binding manifest epoch %d (bucket %d)",
					incoming.Generation, coldBinding.ManifestEpoch, route.Bucket)
			}
			needsRebind := false
			for _, span := range coldBinding.Spans {
				if _, active := incomingActiveSet[span.ContentID]; active {
					continue
				}
				if _, retired := incomingRetiredSet[span.ContentID]; retired {
					needsRebind = true
					continue
				}
				return fmt.Errorf("snapshots: remote manifest omits active local staging cold binding %x (bucket %d)", span.ContentID, route.Bucket)
			}
			if needsRebind {
				proof, err := binding.manager.ReadBucketBlockProofs(ctx, coldBinding.Bucket)
				if err != nil {
					return fmt.Errorf("snapshots: read bucket %d proofs for remote rebind check: %w", coldBinding.Bucket, err)
				}
				rebound, err := RebindHistoryStagingColdBinding(ctx, dir, incoming, coldBinding, proof)
				if err != nil {
					return fmt.Errorf("snapshots: remote manifest cannot rebind bucket %d cold binding: %w", coldBinding.Bucket, err)
				}
				if err := VerifyHistoryStagingColdBinding(ctx, dir, incoming, rebound, proof); err != nil {
					return fmt.Errorf("snapshots: remote manifest rebind proof failed for bucket %d: %w", coldBinding.Bucket, err)
				}
			}
		}
		if done || len(next) == 0 {
			break
		}
		after = next
	}

	// Also verify no displaced complete or incomplete active history trio from
	// prior is orphaned without GC clearance or crash-recoverable Retired entry.
	if prior != nil {
		priorActiveByPath, priorActiveIDs, err := activeHistoryStagingTrios(prior)
		if err != nil {
			return err
		}
		for _, id := range priorActiveIDs {
			if _, active := incomingActiveSet[id]; active {
				continue
			}
			if _, retired := incomingRetiredSet[id]; retired {
				continue
			}
			canGC, err := binding.manager.CanGCCold(id)
			if err != nil {
				return fmt.Errorf("snapshots: check local displaced trio %x GC eligibility: %w", id, err)
			}
			if !canGC {
				return fmt.Errorf("snapshots: remote manifest displaces active bound local history trio %x without retiring it", id)
			}
		}
		incomingActivePaths := make(map[string]struct{}, len(incoming.Segments))
		for _, ref := range incoming.Segments {
			incomingActivePaths[ref.Path] = struct{}{}
		}
		for _, ref := range prior.Segments {
			if ref.NormalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
				if _, complete := priorActiveByPath[ref.Path]; !complete {
					if _, stillActive := incomingActivePaths[ref.Path]; !stillActive {
						return fmt.Errorf("snapshots: remote manifest displaces incomplete local staged history segment %q", ref.Path)
					}
				}
			}
		}
	}
	return nil
}

// IsolateHistoryStagingResetColdTail durably removes every pre-reset state
// history trio from the active cold manifest after complete genesis replay.
// Immutable files remain Retired for published catalogs and pinned readers;
// normal cold building may subsequently publish new-epoch trios. This is an
// idempotent startup phase, before ordinary queries or maintenance start.
func IsolateHistoryStagingResetColdTail(ctx context.Context, dir string, manager *rawdb.HistoryStagingManager, expectedChain ChainIdentity) error {
	return isolateHistoryStagingResetColdTailWithSync(ctx, dir, manager, expectedChain, syncSnapshotDir)
}

func isolateHistoryStagingResetColdTailWithSync(ctx context.Context, dir string, manager *rawdb.HistoryStagingManager, expectedChain ChainIdentity, syncDir func(string) error) error {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	if ctx == nil || dir == "" || manager == nil {
		return errors.New("snapshots: missing reset cold isolation input")
	}
	normalizeChainIdentity(&expectedChain)
	if err := validateChainIdentity(&expectedChain); err != nil {
		return fmt.Errorf("snapshots: invalid reset cold chain identity: %w", err)
	}
	binding, present := historyStagingRetentionFor(dir)
	if !present || binding.manager != manager {
		return errors.New("snapshots: reset cold directory is not bound to staging manager")
	}
	intent, present, err := manager.ReadResetIntent()
	if err != nil {
		return err
	}
	if !present {
		return nil // fresh staging with no reset has no old cold epoch
	}
	if !intent.Complete {
		return rawdb.ErrHistoryStagingResetting
	}
	epoch, err := manager.CurrentEpoch()
	if err != nil || epoch != intent.NewEpoch {
		return rawdb.ErrHistoryStagingConflict
	}
	releasePublication, err := binding.publication.acquireWrite(ctx)
	if err != nil {
		return err
	}
	defer releasePublication()
	binding.mu.Lock()
	defer binding.mu.Unlock()
	// Serialize reset-epoch manifest load, construction, and publication with
	// both shared progress stage writers and ordinary manifest publishers so
	// concurrent additive publications cannot be overwritten and pre-reset
	// runners observe the new epoch atomically.
	// Canonical lock order: binding.publication -> binding.mu -> manifestProgressStageWriteMu -> manifestPublicationMu.
	manifestProgressStageWriteMu.Lock()
	defer manifestProgressStageWriteMu.Unlock()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	intent, present, err = manager.ReadResetIntent()
	if err != nil {
		return err
	}
	if !present {
		return nil
	}
	if !intent.Complete {
		return rawdb.ErrHistoryStagingResetting
	}
	epoch, err = manager.CurrentEpoch()
	if err != nil || epoch != intent.NewEpoch {
		return rawdb.ErrHistoryStagingConflict
	}

	manifest, err := LoadProductionManifest(dir)
	if os.IsNotExist(err) {
		manifest = nil
	} else if err != nil {
		binding.setReadyLocked(false)
		return err
	}
	if manifest != nil {
		if err := manifest.ValidateChainIdentity(expectedChain); err != nil {
			binding.setReadyLocked(false)
			return err
		}
	}
	if manifest != nil && manifest.HistoryStagingResetEpoch > epoch {
		binding.setReadyLocked(false)
		return rawdb.ErrHistoryStagingConflict
	}
	if manifest != nil && manifest.HistoryStagingResetEpoch == epoch {
		// A previous quarantine rename may have succeeded before directory fsync
		// failed. Reconfirm manifest directory durability and cold binding
		// coverage before restoring readiness.
		if err := syncDir(dir); err != nil {
			binding.setReadyLocked(false)
			return err
		}
		ready, readyErr := binding.verifyReadyForManifest(ctx, manifest)
		if readyErr != nil {
			binding.setReadyLocked(false)
			return readyErr
		}
		binding.setReadyLocked(ready)
		return nil
	}
	binding.setReadyLocked(false)
	if err := manager.VerifyReplayRouteCoverage(epoch, intent.TargetHeight); err != nil {
		return err
	}
	if manifest != nil && manifest.Generation == ^uint64(0) {
		return errors.New("snapshots: cold manifest generation overflow")
	}
	var next *Manifest
	if manifest == nil {
		next = NewManifestForChain(0, 0, nil, expectedChain)
	} else {
		next = cloneManifest(manifest)
		next.Generation++
	}
	next.PublishedUnix = time.Now().Unix()
	next.HistoryStagingResetEpoch = epoch
	if manifest != nil {
		next.Segments = next.Segments[:0]
		for _, ref := range manifest.Segments {
			if ref.NormalizedDataset() == SegmentDatasetStateDomainChange {
				next.Retired = append(next.Retired, ref)
			} else {
				next.Segments = append(next.Segments, ref)
			}
		}
	}
	if next.Progress != nil {
		next.Progress.HistoryBuildTxNum = 0
		next.Progress.AccessorBuildTxNum = 0
		next.Progress.HotPruneTxNum = 0
		next.Progress.HotPruneBlockNum = 0
		next.Progress.StateChangeIndexPruneBlockNum = 0
	}
	if err := publishManifestLockedWithSyncMode(dir, next, syncDir, true); err != nil {
		return err
	}
	ready, readyErr := binding.verifyReadyForManifest(ctx, next)
	if readyErr != nil {
		binding.setReadyLocked(false)
		return readyErr
	}
	binding.setReadyLocked(ready)
	return nil
}

// VerifyHistoryStagingQuarantineColdTail authenticates the durable reset
// isolation marker. The publication phase above already proved complete new
// SOURCE coverage, so later handoffs need not still have SOURCE ownership.
func VerifyHistoryStagingQuarantineColdTail(ctx context.Context, manifest *Manifest, manager *rawdb.HistoryStagingManager) error {
	if ctx == nil || manifest == nil || manager == nil {
		return errors.New("snapshots: missing reset quarantine proof")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	intent, present, err := manager.ReadResetIntent()
	if err != nil || !present || !intent.Complete {
		return rawdb.ErrHistoryStagingIncomplete
	}
	epoch, err := manager.CurrentEpoch()
	if err != nil || epoch != intent.NewEpoch || manifest.HistoryStagingResetEpoch != epoch {
		return rawdb.ErrHistoryStagingIncomplete
	}
	return nil
}

// reconcileHistoryStagingColdDependencies runs after a manifest replacement
// and at process startup, before any reader is served or retired file is
// unlinked. RebindCold scans only the old ContentID's current-epoch reverse
// refs; each affected bucket undergoes full semantic/tx-range equivalence
// authentication against the new manifest, then each bounded page of at most
// 128 bindings receives one durable hot-DB Sync.
func reconcileHistoryStagingColdDependencies(ctx context.Context, dir string, manifest *Manifest, manager *rawdb.HistoryStagingManager) error {
	if ctx == nil || manifest == nil || manager == nil {
		return errors.New("snapshots: missing cold rebind input")
	}
	proofCtx, physicalFacts, err := WithHistoryStagingPhysicalFacts(ctx, dir)
	if err != nil {
		return err
	}
	_, ids, err := retiredHistoryStagingTrios(manifest)
	if err != nil {
		return err
	}
	retiredIndex, err := buildHistoryStagingRetiredIndex(manifest)
	if err != nil {
		return err
	}
	// Keep at most one bucket's tx-range proofs resident. A manifest may have
	// millions of historical blocks; caching every retired binding here would
	// grow without bound during startup reconciliation.
	var cachedBucket uint64
	var cachedBlocks []rawdb.HistoryStagingBlockProof
	var cached bool
	blocks := func(bucket uint64) ([]rawdb.HistoryStagingBlockProof, error) {
		if cached && cachedBucket == bucket {
			return cachedBlocks, nil
		}
		found, err := manager.ReadBucketBlockProofs(ctx, bucket)
		if err != nil {
			return nil, err
		}
		cachedBucket, cachedBlocks, cached = bucket, found, true
		return found, nil
	}
	prover, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		return err
	}
	defer prover.Close()
	prover.EnableReaderReuse()
	if precomputed := historyStagingV7PrecomputedCacheFromContext(ctx); precomputed != nil && precomputed.dir == dir {
		prover.v7Cache = precomputed
	} else {
		prover.v7Cache = newHistoryStagingV7PrecomputedCache(dir)
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := manager.RebindCold(proofCtx, id, manifest.Generation,
			func(old rawdb.HistoryStagingColdBinding) (rawdb.HistoryStagingColdBinding, error) {
				proof, err := blocks(old.Bucket)
				if err != nil {
					return rawdb.HistoryStagingColdBinding{}, err
				}
				if err := prover.ensureV7PrecomputedForBucket(proofCtx, manager, retiredIndex, old, proof); err != nil {
					return rawdb.HistoryStagingColdBinding{}, err
				}
				return rebindHistoryStagingColdBinding(proofCtx, prover, old, proof)
			},
			func(old, new rawdb.HistoryStagingColdBinding) error {
				proof, err := blocks(old.Bucket)
				if err != nil {
					return err
				}
				return prover.VerifyBinding(proofCtx, new, proof)
			})
		if err != nil {
			return fmt.Errorf("snapshots: rebind retired cold ContentID %x: %w", id, err)
		}
	}
	if err := manager.SyncColdDependencyPublications(); err != nil {
		return err
	}
	if err := physicalFacts.CommitPhysicalCertificates(ctx); err != nil {
		if !errors.Is(err, ErrHistoryStagingReceiptSidecarWrite) {
			return err
		}
		coldSnapshotLog.Warn("History staging rebind certificate not saved", "err", err)
	}
	return nil
}

// ReconcileHistoryStagingColdDependencies may be used by startup repair and
// tests. It shares the publication/GC gate registered by Bind.
func ReconcileHistoryStagingColdDependencies(ctx context.Context, dir string) error {
	return reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, syncSnapshotDir)
}

// reconcileHistoryStagingColdDependenciesWithSync accepts an explicit directory
// sync dependency so fault tests can verify post-rename durability recovery
// without mutable global hooks.
func reconcileHistoryStagingColdDependenciesWithSync(ctx context.Context, dir string, syncDir func(string) error) error {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	binding, present := historyStagingRetentionFor(dir)
	if !present {
		return errors.New("snapshots: history staging manager not bound")
	}
	releasePublication, err := binding.publication.acquireWrite(ctx)
	if err != nil {
		return err
	}
	defer releasePublication()
	binding.mu.Lock()
	defer binding.mu.Unlock()
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return err
	}
	binding.setReadyLocked(false)
	// A previous manifest rename may have succeeded before directory fsync
	// failed. Confirm directory durability BEFORE rebinding hot dependencies
	// and restoring readiness so retired-file pruning cannot unlink inputs ahead
	// of a durable manifest.
	if err := syncDir(dir); err != nil {
		return err
	}
	if err := reconcileHistoryStagingColdDependencies(ctx, dir, manifest, binding.manager); err != nil {
		return err
	}
	ready, err := binding.verifyReadyForManifest(ctx, manifest)
	if err != nil {
		binding.setReadyLocked(false)
		return err
	}
	binding.setReadyLocked(ready)
	if !ready {
		return errors.New("snapshots: reset cold tail isolation pending")
	}
	return nil
}
