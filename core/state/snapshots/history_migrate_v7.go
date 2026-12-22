package snapshots

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// HistoryV7MigrationOptions controls the offline conversion of active state
// history trios. MaxTrios bounds newly rewritten trios; zero converts all
// remaining trios. The migration commits one verified trio at a time, so a
// later invocation resumes by skipping already-current active trios.
type HistoryV7MigrationOptions struct {
	Context    context.Context
	MaxTrios   uint64
	OnProgress func(HistoryV7MigrationProgress)
}

type HistoryV7MigrationProgress struct {
	TotalTrios        int
	CompletedTrios    int
	MigratedTrios     int
	CurrentHistory    string
	FromTxNum         uint64
	ToTxNum           uint64
	ActiveBytesBefore uint64
	ActiveBytesAfter  uint64
	Elapsed           time.Duration
}

type HistoryV7MigrationResult struct {
	SnapshotDir       string  `json:"snapshotDir"`
	TotalTrios        int     `json:"totalTrios"`
	AlreadyCurrent    int     `json:"alreadyCurrentTrios"`
	MigratedTrios     int     `json:"migratedTrios"`
	RemainingTrios    int     `json:"remainingTrios"`
	ActiveBytesBefore uint64  `json:"activeBytesBefore"`
	ActiveBytesAfter  uint64  `json:"activeBytesAfter"`
	RetiredBytesAdded uint64  `json:"retiredBytesAdded"`
	ElapsedSeconds    float64 `json:"elapsedSeconds"`
}

// MigrateHistoryV7 rewrites every non-current active state-domain-change trio
// using the current 128 KiB compressed history, delta-framed transaction index,
// and delta-framed key accessor. The node must be stopped: this function owns
// manifest publication for the duration of the conversion.
func MigrateHistoryV7(dir string, opts HistoryV7MigrationOptions) (*HistoryV7MigrationResult, error) {
	if dir == "" {
		return nil, errors.New("snapshots: history V7 migration directory is empty")
	}
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rootSyncFn := func(d string) error {
		return syncSnapshotOutputDirWithSync(d, filepath.Join(d, ManifestFile), nil)
	}
	// If an earlier interrupted migration (e.g. post-rename manifest dir-sync
	// failure on an earlier trio) left staging cold dependencies unreconciled
	// (ready == false), reconcile and restore readiness BEFORE attempting any
	// further trio migrations so multi-trio retries never stay blocked.
	if bound, present := historyStagingRetentionFor(dir); present && !bound.isReady() {
		if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, rootSyncFn); err != nil {
			return nil, err
		}
		if !bound.isReady() {
			return nil, errors.New("snapshots: history staging cold dependencies not reconciled")
		}
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok || (cfg.CompactHistory == nil && cfg.CompactHistoryContext == nil) {
		return nil, errors.New("snapshots: state-domain-change history compactor is unavailable")
	}
	candidates := historyCompactionCandidates(manifest, cfg)
	historyCount := activeBinaryHistoryCount(manifest, cfg)
	if len(candidates) != historyCount {
		return nil, fmt.Errorf("snapshots: found %d active binary history segments but only %d complete history trios", historyCount, len(candidates))
	}
	if manifest.HistoryStagingResetEpoch != 0 {
		// Match compactor.go and cold_builder.go reset-epoch path isolation so
		// migrated outputs never collide with retired prior-epoch paths.
		cfg.HistoryPathStem = filepath.Join(fmt.Sprintf("history-staging-epoch-%d", manifest.HistoryStagingResetEpoch), cfg.HistoryPathStem)
	}
	started := time.Now()
	result := &HistoryV7MigrationResult{
		SnapshotDir: dir,
		TotalTrios:  len(candidates),
	}
	for _, candidate := range candidates {
		bytesBefore := historyCandidateBytes(candidate)
		result.ActiveBytesBefore += bytesBefore
		current, err := historyCandidateUsesCurrentV7(dir, candidate)
		if err != nil {
			return nil, fmt.Errorf("snapshots: inspect history trio %q: %w", candidate.history.Path, err)
		}
		if current {
			result.AlreadyCurrent++
			continue
		}
		result.RemainingTrios++
	}

	completed := result.AlreadyCurrent
	migratedThisRun := uint64(0)
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		current, err := historyCandidateUsesCurrentV7(dir, candidate)
		if err != nil {
			return result, fmt.Errorf("snapshots: inspect history trio %q: %w", candidate.history.Path, err)
		}
		if current {
			continue
		}
		if opts.MaxTrios != 0 && migratedThisRun >= opts.MaxTrios {
			break
		}
		selection := historyCompactionSelection{
			candidates:       []historyCompactionCandidate{candidate},
			fromTxNum:        candidate.history.FromTxNum,
			toTxNum:          candidate.history.ToTxNum,
			aggregationSteps: candidate.history.effectiveAggregationSteps(),
		}
		trioCfg := cfg
		trioCfg.HistoryPathStem = historyV7MigrationPathStem(cfg.HistoryPathStem, candidate, manifest.Generation)
		var refs []SegmentRef
		err = func() error {
			mctx, releasePending := withPendingOutputScope(ctx, dir)
			defer releasePending()
			var built []SegmentRef
			var buildErr error
			if trioCfg.CompactHistoryContext != nil {
				// CompactHistoryContext manages its own inner beginPendingSnapshotBuild
				// and hands off per-path pins into mctx's scope, avoiding an outer
				// active-build guard that would suppress inner failure cleanup.
				built, buildErr = trioCfg.CompactHistoryContext(mctx, dir, trioCfg, selection)
			} else {
				built, buildErr = func() ([]SegmentRef, error) {
					endBuild := beginPendingSnapshotBuild(dir)
					defer endBuild()
					out, err := trioCfg.CompactHistory(dir, trioCfg, selection)
					if err == nil {
						pendingOutputScopeFromContext(mctx).PinRefs(out...)
					}
					return out, err
				}()
			}
			if buildErr != nil {
				return fmt.Errorf("snapshots: rewrite history trio %q: %w", candidate.history.Path, buildErr)
			}
			refs = built
			manifestPublished := false
			pubErr := func() error {
				var stagingBinding *historyStagingRetentionBinding
				if bound, present := historyStagingRetentionFor(dir); present {
					releasePublication, err := bound.publication.acquireWrite(ctx)
					if err != nil {
						return err
					}
					defer releasePublication()
					bound.mu.Lock()
					defer bound.mu.Unlock()
					if !bound.ready {
						return errors.New("snapshots: history staging cold dependencies not reconciled")
					}
					stagingBinding = bound
				}
				prevStagingReady := false
				publishedManifest, err := NewAggregator(dir).integrateWithPhysicalCheckCoordinatedAndSync(
					selection.fromTxNum,
					selection.toTxNum,
					refs,
					rootSyncFn,
					stagingBinding != nil,
					func(current *Manifest) error {
						if stagingBinding == nil && historyStagingColdRetentionActive(dir) {
							return errors.New("snapshots: history staging cold binding registered concurrently during history V7 migration")
						}
						if err := validateHistoryCompactionTarget(manifest, current, trioCfg.Dataset, selection, refs); err != nil {
							return err
						}
						if stagingBinding != nil {
							prevStagingReady = stagingBinding.ready
							stagingBinding.setReadyLocked(false)
						}
						return nil
					},
					func(published *Manifest) error {
						manifestPublished = true
						if stagingBinding != nil {
							if err := reconcileHistoryStagingColdDependencies(ctx, dir, published, stagingBinding.manager); err != nil {
								return fmt.Errorf("snapshots: migrated manifest published but staging cold rebind pending: %w", err)
							}
							ready, isoErr := stagingBinding.verifyReadyForManifest(ctx, published)
							if isoErr != nil || !ready {
								stagingBinding.setReadyLocked(false)
								if isoErr != nil {
									return fmt.Errorf("snapshots: migrated manifest failed staging readiness verification: %w", isoErr)
								}
								return errors.New("snapshots: migrated manifest lost reset cold isolation")
							}
							stagingBinding.setReadyLocked(true)
						}
						return nil
					},
				)
				if err != nil {
					if stagingBinding != nil && prevStagingReady && !manifestPublished && !isManifestPostRenameSyncError(err) {
						stagingBinding.setReadyLocked(prevStagingReady)
					}
					return err
				}
				if publishedManifest != nil {
					manifest = publishedManifest
				}
				return nil
			}()
			if pubErr != nil {
				if !manifestPublished && !isManifestPostRenameSyncError(pubErr) {
					// Definitive pre-rename rejection: release this migration's
					// pins while atomically preserving slot/ownership handles
					// and reclaim ONLY outputs newly created by this migration.
					created := pendingOutputScopeFromContext(mctx).ReleaseForCleanup()
					reclaimUnreferencedBuiltOutputs(dir, manifest, created...)
				}
				return fmt.Errorf("snapshots: publish rewritten history trio %q: %w", candidate.history.Path, pubErr)
			}
			return nil
		}()
		if err != nil {
			return result, err
		}
		oldBytes := historyCandidateBytes(candidate)
		newBytes := segmentRefsBytes(refs)
		result.MigratedTrios++
		result.RemainingTrios--
		result.RetiredBytesAdded += oldBytes
		migratedThisRun++
		completed++
		if opts.OnProgress != nil {
			opts.OnProgress(HistoryV7MigrationProgress{
				TotalTrios:        result.TotalTrios,
				CompletedTrios:    completed,
				MigratedTrios:     result.MigratedTrios,
				CurrentHistory:    candidate.history.Path,
				FromTxNum:         candidate.history.FromTxNum,
				ToTxNum:           candidate.history.ToTxNum,
				ActiveBytesBefore: oldBytes,
				ActiveBytesAfter:  newBytes,
				Elapsed:           time.Since(started),
			})
		}
	}
	finalManifest, err := LoadProductionManifest(dir)
	if err != nil {
		return result, err
	}
	// Reconfirm snapshot root directory durability before returning success on
	// an already-current retry following an earlier post-rename sync failure.
	if err := rootSyncFn(dir); err != nil {
		return result, err
	}
	// If a prior post-rename sync failure left staging cold dependencies
	// unreconciled (ready == false) while the migrated manifest is already
	// current on disk, reconcile and verify readiness before reporting success.
	if bound, present := historyStagingRetentionFor(dir); present && !bound.isReady() {
		if err := reconcileHistoryStagingColdDependenciesWithSync(ctx, dir, rootSyncFn); err != nil {
			return result, err
		}
		if !bound.isReady() {
			return result, errors.New("snapshots: history staging cold dependencies not reconciled")
		}
	}
	finalCandidates := historyCompactionCandidates(finalManifest, cfg)
	result.ActiveBytesAfter = 0
	result.RemainingTrios = 0
	for _, candidate := range finalCandidates {
		result.ActiveBytesAfter += historyCandidateBytes(candidate)
		current, err := historyCandidateUsesCurrentV7(dir, candidate)
		if err != nil {
			return result, err
		}
		if !current {
			result.RemainingTrios++
		}
	}
	result.ElapsedSeconds = time.Since(started).Seconds()
	return result, nil
}

func historyV7MigrationPathStem(baseStem string, candidate historyCompactionCandidate, generation uint64) string {
	parent := filepath.Dir(baseStem)
	base := filepath.Base(baseStem)
	sourceDir := filepath.ToSlash(filepath.Dir(candidate.history.Path))
	sub := fmt.Sprintf("v%d", stateDomainChangeBinaryIndexCurrentVersion)
	stem := filepath.Join(parent, sub, base)
	if filepath.ToSlash(filepath.Dir(stem)) == sourceDir {
		stem = filepath.Join(parent, fmt.Sprintf("%s-gen%d", sub, generation+1), base)
	}
	return stem
}

func activeBinaryHistoryCount(manifest *Manifest, cfg DomainCfg) int {
	count := 0
	if manifest == nil {
		return count
	}
	for _, ref := range manifest.Segments {
		if ref.normalizedDataset() == cfg.Dataset && ref.Kind == SegmentHistory && cfg.IsHistoryBinarySegmentPath(ref.Path) {
			count++
		}
	}
	return count
}

func historyCandidateUsesCurrentV7(dir string, candidate historyCompactionCandidate) (bool, error) {
	accessorRef, ok := historyCompactionCompanion(candidate, SegmentAccessor)
	if !ok {
		return false, errors.New("missing key accessor companion")
	}
	indexRef, hasIndex := historyCompactionCompanion(candidate, SegmentInverted)
	if !hasIndex && !accessorRef.SelfIndexed {
		return false, errors.New("missing transaction index companion")
	}
	history, historyHeader, _, err := openStateDomainChangeBinarySegmentReader(dir, candidate.history)
	if err != nil {
		return false, err
	}
	if err := history.Close(); err != nil {
		return false, err
	}
	accessor, accessorHeader, _, err := openStateDomainChangeBinaryAccessorReader(dir, accessorRef)
	if err != nil {
		return false, err
	}
	if err := accessor.Close(); err != nil {
		return false, err
	}
	if !hasIndex && historyHeader.version == stateDomainChangeBinaryVersionV7 && isHistoryKeyClusteredAccessor(accessorHeader.version) {
		return true, nil
	}
	currentCompression, err := historyUsesCurrentCompression(filepath.Join(dir, candidate.history.Path))
	if err != nil {
		return false, err
	}
	if !hasIndex {
		return currentCompression &&
			historyHeader.version == stateDomainChangeBinaryVersionV6 &&
			isHistoryTxAccessor(accessorHeader.version), nil
	}
	index, indexHeader, err := openStateDomainChangeBinaryIndexReader(dir, indexRef)
	if err != nil {
		return false, err
	}
	if err := index.Close(); err != nil {
		return false, err
	}
	return currentCompression &&
		historyHeader.version == stateDomainChangeBinaryVersionV6 &&
		indexHeader.version == stateDomainChangeBinaryIndexCurrentVersion &&
		isStateDomainChangeFramedAccessor(accessorHeader.version), nil
}

func historyUsesCurrentCompression(path string) (bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	var header [16]byte
	_, readErr := io.ReadFull(file, header[:])
	closeErr := file.Close()
	if readErr != nil {
		return false, readErr
	}
	if closeErr != nil {
		return false, closeErr
	}
	if string(header[:8]) == historyReferenceMagic {
		return false, errors.New("snapshots: reference history requires an explicit reference-aware migration; legacy V7 migration cannot rewrite it")
	}
	if string(header[:8]) != compressedBlockMagic {
		return false, nil
	}
	reader, err := openCompressedBlockReaderWithCacheLimit(path, 1)
	if err != nil {
		return false, err
	}
	defer reader.Close()
	version := binary.BigEndian.Uint32(header[8:12])
	format := os.Getenv("GTRON_HISTORY_COMPRESSION_FORMAT")
	switch format {
	case "3":
		return reader.cdc != nil, nil
	case "auto", historyCompressionAutoColumns:
		// An emission policy must not force existing compatible files to be
		// rewritten. Explicit numeric modes retain their stricter checks.
		if reader.cdc != nil {
			return true, nil
		}
		if version != compressedBlockFooterVersion && version != compressedBlockAccountDeltaVersion && version != compressedBlockRecordColumnsVersion {
			return false, nil
		}
	case "5":
		if version != compressedBlockRecordColumnsVersion {
			return false, nil
		}
	case "4":
		if version != compressedBlockAccountDeltaVersion {
			return false, nil
		}
	case "2":
		if version != compressedBlockFooterVersion {
			return false, nil
		}
	case "1":
		if version != 1 {
			return false, nil
		}
	case "":
		// Preserve pre-CDC callers' existing V1/V2 acceptance semantics.
		if reader.cdc != nil {
			return false, nil
		}
	default:
		return false, fmt.Errorf("snapshots: invalid history compression format %q", format)
	}
	if len(reader.table) <= 1 {
		return reader.uncSize <= historyHeaderPrefixBytes, nil
	}
	for i, block := range reader.table {
		end := reader.uncSize
		if i+1 < len(reader.table) {
			end = reader.table[i+1].uncompressedStart
		}
		if end < block.uncompressedStart {
			return false, errors.New("compressed history block bounds regress")
		}
		span := end - block.uncompressedStart
		limit := uint64(historyCompressChunkSize)
		if i == 0 {
			limit = historyHeaderPrefixBytes
		} else if i == 1 {
			limit -= historyHeaderPrefixBytes
		}
		if i+1 < len(reader.table) && span != limit || i+1 == len(reader.table) && span > limit {
			return false, nil
		}
	}
	return true, nil
}

func historyCandidateBytes(candidate historyCompactionCandidate) uint64 {
	return candidate.history.Size + segmentRefsBytes(candidate.companions)
}

func segmentRefsBytes(refs []SegmentRef) uint64 {
	var total uint64
	for _, ref := range refs {
		total += ref.Size
	}
	return total
}
