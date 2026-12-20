package snapshots

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

// RoutingV2UpgradeOptions configures direct streaming transcoding of legacy
// uncompressed routing shards (GTSTRT01 / GTAUXR01 / GTACRT01 / GTACRT02) into
// compact Merkle columnar Zstd shards (GTSTRT02 / GTAUXR02 / GTACRT03) without
// rescanning cold history .kv accessors.
type RoutingV2UpgradeOptions struct {
	// DryRun inspects active routing shards without writing files or modifying
	// manifest.json.
	DryRun bool
	// MaxShards limits how many eligible shards are upgraded in one call (0 = all).
	MaxShards uint64
	// Kinds optionally restricts which routing families are upgraded. Empty means
	// all three sharded families (storage, aux-kv, account).
	Kinds []SegmentKind
	// RetainObsolete keeps retired legacy .route files on disk instead of
	// running retired-routing cleanup immediately after publication.
	RetainObsolete bool
	// SkipShardPaths skips active shard paths present in this set.
	SkipShardPaths map[string]struct{}
	// OnProgress is invoked after each processed shard.
	OnProgress func(RoutingV2UpgradeProgress)
}

// RoutingV2UpgradeProgress reports one completed or skipped shard upgrade.
type RoutingV2UpgradeProgress struct {
	TotalEligible int
	Completed     int
	Upgraded      int
	Skipped       int
	Kind          SegmentKind
	FromTxNum     uint64
	ToTxNum       uint64
	OldPath       string
	NewPath       string
	BytesBefore   uint64
	BytesAfter    uint64
	SkipReason    string
	Elapsed       time.Duration
}

// RoutingV2UpgradeResult summarizes an UpgradeRoutingV2Context run.
type RoutingV2UpgradeResult struct {
	SnapshotDir       string   `json:"snapshotDir"`
	DryRun            bool     `json:"dryRun"`
	TotalShards       int      `json:"totalShards"`
	AlreadyCompact    int      `json:"alreadyCompact"`
	EligibleShards    int      `json:"eligibleShards"`
	Upgraded          int      `json:"upgraded"`
	Skipped           int      `json:"skipped"`
	RemainingEligible int      `json:"remainingEligible"`
	BytesBefore       uint64   `json:"bytesBefore"`
	BytesAfter        uint64   `json:"bytesAfter"`
	BytesSaved        int64    `json:"bytesSaved"`
	CleanupDeferred   int      `json:"cleanupDeferred,omitempty"`
	SkippedPaths      []string `json:"skippedPaths,omitempty"`
	ElapsedSeconds    float64  `json:"elapsedSeconds"`
}

func isRoutingV2UpgradeableKind(kind SegmentKind) bool {
	return kind == SegmentStorageHistoryRouting ||
		kind == SegmentAuxiliaryKVHistoryRouting ||
		kind == SegmentAccountHistoryRouting
}

func probeRoutingShardCompact(dir string, ref SegmentRef) (isCompact bool, isLegacy bool, err error) {
	if !isRoutingV2UpgradeableKind(ref.Kind) {
		return false, false, nil
	}
	if err := validateSegmentRef(ref); err != nil {
		return false, false, err
	}
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return false, false, err
	}
	var magic [8]byte
	_, readErr := io.ReadFull(f, magic[:])
	closeErr := f.Close()
	if readErr != nil {
		return false, false, readErr
	}
	if closeErr != nil {
		return false, false, closeErr
	}
	switch ref.Kind {
	case SegmentStorageHistoryRouting:
		switch {
		case bytes.Equal(magic[:], storageRoutingMagicV2[:]):
			return true, false, nil
		case bytes.Equal(magic[:], storageRoutingMagic[:]):
			return false, true, nil
		}
	case SegmentAuxiliaryKVHistoryRouting:
		switch {
		case bytes.Equal(magic[:], auxKVRoutingMagicV2[:]):
			return true, false, nil
		case bytes.Equal(magic[:], auxKVRoutingMagic[:]):
			return false, true, nil
		}
	case SegmentAccountHistoryRouting:
		switch {
		case bytes.Equal(magic[:], accountRoutingMagicV3[:]):
			return true, false, nil
		case bytes.Equal(magic[:], accountRoutingMagicV2[:]), bytes.Equal(magic[:], accountRoutingMagic[:]):
			return false, true, nil
		}
	}
	return false, false, fmt.Errorf("snapshots: routing shard %q has unsupported magic %q", ref.Path, string(magic[:]))
}

func collectRoutingV2Candidates(dir string, manifest *Manifest, kinds []SegmentKind, skip map[string]struct{}) (eligible []SegmentRef, alreadyCompact, total int, err error) {
	var kindFilter map[SegmentKind]struct{}
	if len(kinds) > 0 {
		kindFilter = make(map[SegmentKind]struct{}, len(kinds))
		for _, k := range kinds {
			if !isRoutingV2UpgradeableKind(k) {
				return nil, 0, 0, fmt.Errorf("snapshots: unsupported routing upgrade kind %q", k)
			}
			kindFilter[k] = struct{}{}
		}
	}
	for _, ref := range manifest.Segments {
		if ref.NormalizedDataset() != SegmentDatasetStateDomainChange || !isRoutingV2UpgradeableKind(ref.Kind) {
			continue
		}
		if kindFilter != nil {
			if _, ok := kindFilter[ref.Kind]; !ok {
				continue
			}
		}
		total++
		if _, ignored := skip[ref.Path]; ignored {
			continue
		}
		compact, legacy, probeErr := probeRoutingShardCompact(dir, ref)
		if probeErr != nil {
			return nil, 0, 0, probeErr
		}
		if compact {
			alreadyCompact++
			continue
		}
		if legacy {
			eligible = append(eligible, ref)
		}
	}
	// Process largest shards first so space reclamation lands fastest.
	sort.Slice(eligible, func(i, j int) bool {
		if eligible[i].Size == eligible[j].Size {
			if eligible[i].Kind == eligible[j].Kind {
				return eligible[i].FromTxNum < eligible[j].FromTxNum
			}
			return eligible[i].Kind < eligible[j].Kind
		}
		return eligible[i].Size > eligible[j].Size
	})
	return eligible, alreadyCompact, total, nil
}

func hasEligibleRoutingV2Upgrade(dir string, manifest *Manifest, skip map[string]struct{}) (bool, error) {
	if dir == "" || manifest == nil {
		return false, nil
	}
	for _, ref := range manifest.Segments {
		if ref.NormalizedDataset() != SegmentDatasetStateDomainChange || !isRoutingV2UpgradeableKind(ref.Kind) {
			continue
		}
		if _, ignored := skip[ref.Path]; ignored {
			continue
		}
		_, legacy, err := probeRoutingShardCompact(dir, ref)
		if err != nil {
			return false, err
		}
		if legacy {
			return true, nil
		}
	}
	return false, nil
}

// buildRoutingSourceToTxIndex builds pairID -> history.ToTxNum from both active
// and retired state-domain-change history segments in manifest.
func buildRoutingSourceToTxIndex(manifest *Manifest) map[[32]byte]uint64 {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok || manifest == nil {
		return nil
	}
	out := make(map[[32]byte]uint64, len(manifest.Segments)/2)
	addSlice := func(refs []SegmentRef) {
		byPath := make(map[string]SegmentRef, len(refs))
		for _, r := range refs {
			if r.NormalizedDataset() == SegmentDatasetStateDomainChange && r.Kind == SegmentAccessor {
				byPath[r.Path] = r
			}
		}
		for _, h := range refs {
			if h.NormalizedDataset() != SegmentDatasetStateDomainChange || h.Kind != SegmentHistory {
				continue
			}
			acc, ok := byPath[cfg.HistoryAccessorPathFor(h.Path)]
			if !ok {
				continue
			}
			id := systemHistoryRoutingPairID(h, acc)
			if _, exists := out[id]; !exists {
				out[id] = h.ToTxNum
			}
		}
	}
	addSlice(manifest.Segments)
	addSlice(manifest.Retired)
	return out
}

func resolveRoutingSourceToTx(sources [][32]byte, toTxByID map[[32]byte]uint64, fallbackToTx uint64) []uint64 {
	out := make([]uint64, len(sources))
	for i, id := range sources {
		if tx, ok := toTxByID[id]; ok && tx <= fallbackToTx {
			out[i] = tx
		} else {
			out[i] = fallbackToTx
		}
	}
	return out
}

func transcodeHashedRoutingV1ToCompactV2(ctx context.Context, dir string, f *hashedRoutingFamily, oldRef SegmentRef, toTxByID map[[32]byte]uint64) (SegmentRef, error) {
	oldReader, err := f.open(ctx, dir, oldRef)
	if err != nil {
		return SegmentRef{}, err
	}
	defer oldReader.Close()
	if oldReader.metadata.compact != nil {
		return oldRef, nil
	}
	h := oldReader.metadata.header
	ids := oldReader.metadata.sources
	sourceToTx := resolveRoutingSourceToTx(ids, toTxByID, h.to)

	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		return SegmentRef{}, err
	}
	data, err := os.CreateTemp(filepath.Join(dir, "history"), "."+f.fileStem+"-up2-data-*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	defer func() { _ = data.Close(); _ = os.Remove(data.Name()) }()
	directory, err := os.CreateTemp(filepath.Join(dir, "history"), "."+f.fileStem+"-up2-dir-*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	defer func() { _ = directory.Close(); _ = os.Remove(directory.Name()) }()

	pw := newCompactRoutingPageWriter(uint32(len(ids)), bufio.NewWriterSize(data, 1<<20), bufio.NewWriterSize(directory, 64<<10), f.corruptErr)
	cw := &compactRoutingCollapsingWriter{pw: pw, resolver: newCompactRoutingBoundResolver(sourceToTx)}
	it := &hashedRoutingIterator{reader: oldReader}
	for {
		key, bound, mask, ok, itErr := it.next(ctx)
		if itErr != nil {
			return SegmentRef{}, itErr
		}
		if !ok {
			break
		}
		if err := cw.put(hashedRoutingKeyHash64(key), min(bound, h.to), mask); err != nil {
			return SegmentRef{}, err
		}
	}
	if err := cw.finish(); err != nil {
		return SegmentRef{}, err
	}
	newRef, err := finalizeCompactRoutingFile(ctx, dir, f.kind, f.fileStem, f.compactMagic, ids, sourceToTx, h.from, h.to, pw, directory, data, f.corruptErr)
	if err != nil {
		return SegmentRef{}, err
	}
	verifyReader, err := f.open(ctx, dir, newRef)
	if err != nil {
		return SegmentRef{}, fmt.Errorf("snapshots: verify upgraded compact %s shard: %w", f.fileStem, err)
	}
	if err := verifyReader.Close(); err != nil {
		return SegmentRef{}, err
	}
	return newRef, nil
}

func transcodeAccountRoutingToCompactV3(ctx context.Context, dir string, oldRef SegmentRef, toTxByID map[[32]byte]uint64) (SegmentRef, bool, string, error) {
	oldReader, err := openAccountHistoryRouting(ctx, dir, oldRef)
	if err != nil {
		return SegmentRef{}, false, "", err
	}
	defer oldReader.Close()
	if oldReader.metadata.compact != nil {
		return oldRef, false, "already-compact", nil
	}
	h := oldReader.metadata.header
	if h.sources > compactRoutingMaxSources {
		return SegmentRef{}, false, "v1-sources-exceed-2048", nil
	}
	ids := make([][32]byte, h.sources)
	for i := uint32(0); i < h.sources; i++ {
		ids[i] = oldReader.metadata.sourceID(i)
	}
	sourceToTx := resolveRoutingSourceToTx(ids, toTxByID, h.to)
	validMask := hashedRoutingValidBucketMask(h.sources)

	collector, err := etl.NewCollector(etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: accountRoutingETLBufferLimit})
	if err != nil {
		return SegmentRef{}, false, "", err
	}
	defer collector.Close()

	it := &accountRoutingIterator{reader: oldReader}
	for {
		key, bound, mask, ok, itErr := it.next(ctx)
		if itErr != nil {
			return SegmentRef{}, false, "", itErr
		}
		if !ok {
			break
		}
		mask &= validMask
		if mask == 0 {
			return SegmentRef{}, false, "", errAccountRoutingCorrupt
		}
		kh := accountRoutingKeyHashV3(key[:])
		if err := collector.PutEncoded(compactRoutingETLRecordBytes, 0, func(out, _ []byte) {
			binary.BigEndian.PutUint64(out[0:8], kh)
			binary.BigEndian.PutUint64(out[8:16], min(bound, h.to))
			binary.BigEndian.PutUint64(out[16:24], mask)
		}); err != nil {
			return SegmentRef{}, false, "", err
		}
	}

	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		return SegmentRef{}, false, "", err
	}
	data, err := os.CreateTemp(filepath.Join(dir, "history"), ".account-routing-up3-data-*.tmp")
	if err != nil {
		return SegmentRef{}, false, "", err
	}
	defer func() { _ = data.Close(); _ = os.Remove(data.Name()) }()
	directory, err := os.CreateTemp(filepath.Join(dir, "history"), ".account-routing-up3-dir-*.tmp")
	if err != nil {
		return SegmentRef{}, false, "", err
	}
	defer func() { _ = directory.Close(); _ = os.Remove(directory.Name()) }()

	pw := newCompactRoutingPageWriter(h.sources, bufio.NewWriterSize(data, 1<<20), bufio.NewWriterSize(directory, 64<<10), errAccountRoutingCorrupt)
	cw := &compactRoutingCollapsingWriter{pw: pw, resolver: newCompactRoutingBoundResolver(sourceToTx)}
	merge := &compactRoutingHashMerge{
		ctx:        ctx,
		corruptErr: errAccountRoutingCorrupt,
		emit: func(keyHash, bound, mask uint64) error {
			return cw.put(keyHash, min(bound, h.to), mask)
		},
	}
	if _, err := loadHistoryETLContext(ctx, collector, merge); err != nil {
		return SegmentRef{}, false, "", err
	}
	if err := merge.finish(); err != nil {
		return SegmentRef{}, false, "", err
	}
	if err := cw.finish(); err != nil {
		return SegmentRef{}, false, "", err
	}
	newRef, err := finalizeCompactRoutingFile(ctx, dir, SegmentAccountHistoryRouting, "account-routing", accountRoutingMagicV3, ids, sourceToTx, h.from, h.to, pw, directory, data, errAccountRoutingCorrupt)
	if err != nil {
		return SegmentRef{}, false, "", err
	}
	verifyReader, err := openAccountHistoryRouting(ctx, dir, newRef)
	if err != nil {
		return SegmentRef{}, false, "", fmt.Errorf("snapshots: verify upgraded compact account-routing shard: %w", err)
	}
	if err := verifyReader.Close(); err != nil {
		return SegmentRef{}, false, "", err
	}
	markVerifiedAccountRoutingVersion(newRef.LookupRoot, accountRoutingVersionV3)
	return newRef, true, "", nil
}

// UpgradeRoutingV2Context streams existing uncompressed routing shards
// (GTSTRT01 / GTAUXR01 / GTACRT01 / GTACRT02) into compact Merkle columnar Zstd
// shards (GTSTRT02 / GTAUXR02 / GTACRT03) without rescanning .kv accessors,
// atomically publishes manifest.json, and reclaims retired legacy .route files.
func UpgradeRoutingV2Context(ctx context.Context, dir string, opts RoutingV2UpgradeOptions) (*RoutingV2UpgradeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dir == "" {
		return nil, errors.New("snapshots: routing V2 upgrade directory is empty")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	eligible, alreadyCompact, total, err := collectRoutingV2Candidates(dir, manifest, opts.Kinds, opts.SkipShardPaths)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	res := &RoutingV2UpgradeResult{
		SnapshotDir:       dir,
		DryRun:            opts.DryRun,
		TotalShards:       total,
		AlreadyCompact:    alreadyCompact,
		EligibleShards:    len(eligible),
		RemainingEligible: len(eligible),
	}
	for _, ref := range eligible {
		res.BytesBefore += ref.Size
	}
	if opts.DryRun || len(eligible) == 0 {
		res.BytesAfter = res.BytesBefore
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, nil
	}
	if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, jErr
	} else if pending {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, errPendingHistoryMigrationJournal
	}

	workList := eligible
	if opts.MaxShards > 0 && uint64(len(workList)) > opts.MaxShards {
		workList = workList[:opts.MaxShards]
	}
	res.BytesBefore = 0
	toTxByID := buildRoutingSourceToTxIndex(manifest)

	completed := 0
	for _, oldRef := range workList {
		if err := contextError(ctx); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		curManifest, loadErr := LoadProductionManifest(dir)
		if loadErr != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, loadErr
		}
		if !manifestHasExactActiveRefs(curManifest, oldRef) {
			completed++
			res.Skipped++
			res.RemainingEligible--
			res.BytesBefore += oldRef.Size
			res.BytesAfter += oldRef.Size
			res.SkippedPaths = append(res.SkippedPaths, oldRef.Path)
			if opts.OnProgress != nil {
				opts.OnProgress(RoutingV2UpgradeProgress{
					TotalEligible: len(workList),
					Completed:     completed,
					Upgraded:      res.Upgraded,
					Skipped:       res.Skipped,
					Kind:          oldRef.Kind,
					FromTxNum:     oldRef.FromTxNum,
					ToTxNum:       oldRef.ToTxNum,
					OldPath:       oldRef.Path,
					BytesBefore:   oldRef.Size,
					BytesAfter:    oldRef.Size,
					SkipReason:    "source-changed",
					Elapsed:       time.Since(started),
				})
			}
			continue
		}

		// Pin newly created output until manifest publication commits or rolls back.
		pubCtx, releasePending := withPendingOutputScope(ctx, dir)
		pendingScope := pendingOutputScopeFromContext(pubCtx)

		var (
			newRef     SegmentRef
			built      = true
			skipReason string
			buildErr   error
		)
		switch oldRef.Kind {
		case SegmentStorageHistoryRouting:
			newRef, buildErr = transcodeHashedRoutingV1ToCompactV2(pubCtx, dir, &storageHistoryRoutingFamily, oldRef, toTxByID)
		case SegmentAuxiliaryKVHistoryRouting:
			newRef, buildErr = transcodeHashedRoutingV1ToCompactV2(pubCtx, dir, &auxKVHistoryRoutingFamily, oldRef, toTxByID)
		case SegmentAccountHistoryRouting:
			newRef, built, skipReason, buildErr = transcodeAccountRoutingToCompactV3(pubCtx, dir, oldRef, toTxByID)
		default:
			built, skipReason = false, "unsupported-kind"
		}
		if buildErr != nil {
			created := pendingScope.ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(dir, curManifest, created...)
			releasePending()
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, buildErr
		}
		if !built {
			created := pendingScope.ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(dir, curManifest, created...)
			releasePending()
			completed++
			res.Skipped++
			res.RemainingEligible--
			res.BytesBefore += oldRef.Size
			res.BytesAfter += oldRef.Size
			res.SkippedPaths = append(res.SkippedPaths, oldRef.Path)
			if opts.OnProgress != nil {
				opts.OnProgress(RoutingV2UpgradeProgress{
					TotalEligible: len(workList),
					Completed:     completed,
					Upgraded:      res.Upgraded,
					Skipped:       res.Skipped,
					Kind:          oldRef.Kind,
					FromTxNum:     oldRef.FromTxNum,
					ToTxNum:       oldRef.ToTxNum,
					OldPath:       oldRef.Path,
					BytesBefore:   oldRef.Size,
					BytesAfter:    oldRef.Size,
					SkipReason:    skipReason,
					Elapsed:       time.Since(started),
				})
			}
			continue
		}

		errRoutingSourceChanged := errors.New("snapshots: routing V2 upgrade source shard changed")
		_, pubErr := NewAggregator(dir).integrateWithPhysicalCheckValidatedAndSync(
			curManifest.VisibleTxStart,
			curManifest.VisibleTxEnd,
			[]SegmentRef{newRef},
			manifestPublishSyncDir,
			func(current *Manifest) error {
				if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
					return jErr
				} else if pending {
					return errPendingHistoryMigrationJournal
				}
				if !manifestHasExactActiveRefs(current, oldRef) {
					return errRoutingSourceChanged
				}
				return nil
			},
		)
		if pubErr != nil {
			if !isManifestPostRenameSyncError(pubErr) {
				created := pendingScope.ReleaseForCleanup()
				reclaimUnreferencedBuiltOutputs(dir, curManifest, created...)
			}
			releasePending()
			if errors.Is(pubErr, errRoutingSourceChanged) {
				completed++
				res.Skipped++
				res.RemainingEligible--
				res.BytesBefore += oldRef.Size
				res.BytesAfter += oldRef.Size
				res.SkippedPaths = append(res.SkippedPaths, oldRef.Path)
				continue
			}
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, pubErr
		}
		releasePending()

		if !opts.RetainObsolete {
			cleanRes, cleanErr := pruneSpecificRetiredHistoryRoutingContext(ctx, dir, oldRef)
			if cleanErr != nil {
				completed++
				res.Upgraded++
				res.RemainingEligible--
				res.BytesBefore += oldRef.Size
				res.BytesAfter += newRef.Size
				res.BytesSaved += signedByteSavings(oldRef.Size, newRef.Size)
				res.CleanupDeferred++
				res.ElapsedSeconds = time.Since(started).Seconds()
				return res, cleanErr
			}
			if cleanRes.Deferred || cleanRes.FilesDeleted == 0 {
				res.CleanupDeferred++
			}
		}

		completed++
		res.Upgraded++
		res.RemainingEligible--
		res.BytesBefore += oldRef.Size
		res.BytesAfter += newRef.Size
		res.BytesSaved += signedByteSavings(oldRef.Size, newRef.Size)
		if opts.OnProgress != nil {
			opts.OnProgress(RoutingV2UpgradeProgress{
				TotalEligible: len(workList),
				Completed:     completed,
				Upgraded:      res.Upgraded,
				Skipped:       res.Skipped,
				Kind:          oldRef.Kind,
				FromTxNum:     oldRef.FromTxNum,
				ToTxNum:       oldRef.ToTxNum,
				OldPath:       oldRef.Path,
				NewPath:       newRef.Path,
				BytesBefore:   oldRef.Size,
				BytesAfter:    newRef.Size,
				Elapsed:       time.Since(started),
			})
		}
	}
	res.ElapsedSeconds = time.Since(started).Seconds()
	return res, nil
}
