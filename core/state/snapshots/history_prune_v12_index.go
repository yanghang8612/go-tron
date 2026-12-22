package snapshots

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

var errPendingHistoryMigrationJournal = errors.New("snapshots: pending history migration journal blocks V12 index mutation")

func hasPendingHistoryMigrationJournal(dir string) (bool, error) {
	for _, name := range []string{historyReferenceMigrationJournalFile, historyCDCMigrationJournalFile} {
		_, err := os.Lstat(filepath.Join(dir, name))
		if err == nil {
			return true, nil
		}
		if !os.IsNotExist(err) {
			return true, fmt.Errorf("snapshots: inspect pending migration journal %q: %w", name, err)
		}
	}
	return false, nil
}

// HistoryV12IndexPruneOptions configures pruning redundant .idx companions from
// active state-domain-change segments backed by self-indexed V11/V12 accessors.
type HistoryV12IndexPruneOptions struct {
	// DryRun inspects active manifest entries without modifying files or
	// manifest.json.
	DryRun bool
	// MaxSegments bounds how many eligible segments are pruned in one call
	// (0 = all eligible segments).
	MaxSegments uint64
	// RetainObsolete keeps superseded hard-link/index files on disk after
	// manifest publication instead of reclaiming them immediately.
	RetainObsolete bool
	// SkipHistoryPaths lists active history paths skipped in this call.
	SkipHistoryPaths map[string]struct{}
	// OnProgress is invoked after each processed segment.
	OnProgress func(HistoryV12IndexPruneProgress)
}

// HistoryV12IndexPruneProgress describes one processed segment during V12 index pruning.
type HistoryV12IndexPruneProgress struct {
	TotalEligible   int
	Completed       int
	Pruned          int
	Skipped         int
	Deferred        int
	FromTxNum       uint64
	ToTxNum         uint64
	OldIndexPath    string
	NewHistoryPath  string
	IndexBytes      uint64
	IndexBytesFreed uint64
	SkipReason      string
	Elapsed         time.Duration
}

// HistoryV12IndexPruneResult summarizes a V12 .idx prune run.
type HistoryV12IndexPruneResult struct {
	SnapshotDir           string   `json:"snapshotDir"`
	DryRun                bool     `json:"dryRun"`
	TotalSegments         int      `json:"totalSegments"`
	AlreadySelfIndexed    int      `json:"alreadySelfIndexed"`
	EligibleV12           int      `json:"eligibleV12"`
	OtherSegments         int      `json:"otherSegments"`
	Pruned                int      `json:"pruned"`
	Skipped               int      `json:"skipped"`
	Deferred              int      `json:"deferred,omitempty"`
	RemainingEligible     int      `json:"remainingEligible"`
	IndexBytesReclaimable uint64   `json:"indexBytesReclaimable"`
	IndexBytesFreed       uint64   `json:"indexBytesFreed"`
	LastFromTxNum         uint64   `json:"lastFromTxNum,omitempty"`
	LastToTxNum           uint64   `json:"lastToTxNum,omitempty"`
	SkippedPaths          []string `json:"skippedPaths,omitempty"`
	ElapsedSeconds        float64  `json:"elapsedSeconds"`
}

type historyV12IndexPruneCandidate struct {
	candidate historyCompactionCandidate
	index     SegmentRef
	accessor  SegmentRef
	version   uint32
}

func collectHistoryV12IndexPruneCandidates(dir string, manifest *Manifest, skip map[string]struct{}) (eligible []historyV12IndexPruneCandidate, alreadySelfIndexed, other, total int, err error) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, 0, 0, 0, errors.New("snapshots: state-domain-change dataset unavailable")
	}
	candidates := historyCompactionCandidates(manifest, cfg)
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].history.FromTxNum < candidates[j].history.FromTxNum
	})
	total = len(candidates)
	for _, c := range candidates {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			other++
			continue
		}
		idxRef, okIdx := historyCompactionCompanion(c, SegmentInverted)
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		if !okAcc {
			other++
			continue
		}
		if !okIdx {
			if accRef.SelfIndexed {
				alreadySelfIndexed++
			} else {
				other++
			}
			continue
		}
		if _, ignored := skip[c.history.Path]; ignored {
			other++
			continue
		}
		ver, isRawKV, probeErr := probeHistoryAccessorV12Version(dir, accRef)
		if probeErr != nil {
			return nil, 0, 0, 0, fmt.Errorf("snapshots: probe accessor %q: %w", accRef.Path, probeErr)
		}
		if !isRawKV || !isHistoryTxAccessor(ver) {
			other++
			continue
		}
		eligible = append(eligible, historyV12IndexPruneCandidate{
			candidate: c,
			index:     idxRef,
			accessor:  accRef,
			version:   ver,
		})
	}
	return eligible, alreadySelfIndexed, other, total, nil
}

func hasEligibleHistoryV12IndexPrune(dir string, manifest *Manifest, skip map[string]struct{}) (bool, error) {
	if dir == "" || manifest == nil {
		return false, nil
	}
	if pending, err := hasPendingHistoryMigrationJournal(dir); err != nil || pending {
		return false, err
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return false, nil
	}
	for _, c := range historyCompactionCandidates(manifest, cfg) {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			continue
		}
		if _, ignored := skip[c.history.Path]; ignored {
			continue
		}
		if _, okIdx := historyCompactionCompanion(c, SegmentInverted); !okIdx {
			continue
		}
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		if !okAcc {
			continue
		}
		ver, isRawKV, err := probeHistoryAccessorV12Version(dir, accRef)
		if err != nil {
			return false, err
		}
		if isRawKV && isHistoryTxAccessor(ver) {
			return true, nil
		}
	}
	return false, nil
}

// PruneV12IndexesContext converts active V11/V12 state-domain-change trios
// into self-indexed (history, accessor) pairs by verifying on-disk GTTRUN11 +
// GTOFFS09 + V6 history metadata consistency, hard-linking unchanged .seg and
// .kv under fresh immutable content-addressed stems with SelfIndexed=true,
// atomically publishing manifest.json, and reclaiming the redundant .idx files.
func PruneV12IndexesContext(ctx context.Context, dir string, opts HistoryV12IndexPruneOptions) (*HistoryV12IndexPruneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dir == "" {
		return nil, errors.New("snapshots: V12 index prune directory is empty")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	eligible, alreadySelfIndexed, other, total, err := collectHistoryV12IndexPruneCandidates(dir, manifest, opts.SkipHistoryPaths)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	res := &HistoryV12IndexPruneResult{
		SnapshotDir:        dir,
		DryRun:             opts.DryRun,
		TotalSegments:      total,
		AlreadySelfIndexed: alreadySelfIndexed,
		EligibleV12:        len(eligible),
		OtherSegments:      other,
		RemainingEligible:  len(eligible),
	}
	if opts.DryRun || len(eligible) == 0 {
		for _, e := range eligible {
			res.IndexBytesReclaimable += e.index.Size
		}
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
	if opts.MaxSegments > 0 && uint64(len(workList)) > opts.MaxSegments {
		workList = workList[:opts.MaxSegments]
	}

	completed := 0
	for _, entry := range workList {
		if err := contextError(ctx); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		if err := verifyHistoryV12IndexPruneCandidate(ctx, dir, entry); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		newHistoryPath, published, freedBytes, skipReason, transient, pubErr := publishHistoryV12IndexPruned(ctx, dir, entry, !opts.RetainObsolete)
		if pubErr != nil {
			if published {
				res.Pruned++
				res.RemainingEligible--
				res.IndexBytesReclaimable += entry.index.Size
				res.IndexBytesFreed += freedBytes
				res.LastFromTxNum = entry.candidate.history.FromTxNum
				res.LastToTxNum = entry.candidate.history.ToTxNum
			}
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, pubErr
		}
		completed++
		if !published {
			if transient {
				res.Deferred++
			} else {
				res.Skipped++
				res.RemainingEligible--
				res.SkippedPaths = append(res.SkippedPaths, entry.candidate.history.Path)
			}
			if opts.OnProgress != nil {
				opts.OnProgress(HistoryV12IndexPruneProgress{
					TotalEligible: len(workList),
					Completed:     completed,
					Pruned:        res.Pruned,
					Skipped:       res.Skipped,
					Deferred:      res.Deferred,
					FromTxNum:     entry.candidate.history.FromTxNum,
					ToTxNum:       entry.candidate.history.ToTxNum,
					OldIndexPath:  entry.index.Path,
					IndexBytes:    entry.index.Size,
					SkipReason:    skipReason,
					Elapsed:       time.Since(started),
				})
			}
			continue
		}
		res.Pruned++
		res.RemainingEligible--
		res.IndexBytesReclaimable += entry.index.Size
		res.IndexBytesFreed += freedBytes
		res.LastFromTxNum = entry.candidate.history.FromTxNum
		res.LastToTxNum = entry.candidate.history.ToTxNum
		if opts.OnProgress != nil {
			opts.OnProgress(HistoryV12IndexPruneProgress{
				TotalEligible:   len(workList),
				Completed:       completed,
				Pruned:          res.Pruned,
				Skipped:         res.Skipped,
				Deferred:        res.Deferred,
				FromTxNum:       entry.candidate.history.FromTxNum,
				ToTxNum:         entry.candidate.history.ToTxNum,
				OldIndexPath:    entry.index.Path,
				NewHistoryPath:  newHistoryPath,
				IndexBytes:      entry.index.Size,
				IndexBytesFreed: freedBytes,
				Elapsed:         time.Since(started),
			})
		}
	}
	res.ElapsedSeconds = time.Since(started).Seconds()
	return res, nil
}

func verifyHistoryV12IndexPruneCandidate(ctx context.Context, dir string, entry historyV12IndexPruneCandidate) error {
	oldH, oldI, oldA := entry.candidate.history, entry.index, entry.accessor
	if oldH.Checksum == "" || oldA.Checksum == "" || oldH.Size == 0 || oldA.Size == 0 {
		return fmt.Errorf("snapshots: V12 index prune requires complete checksum/size metadata for %q", oldH.Path)
	}
	segReader, segHeader, _, err := openStateDomainChangeBinarySegmentReader(dir, oldH)
	if err != nil {
		return fmt.Errorf("snapshots: verify V6 history header %q before index prune: %w", oldH.Path, err)
	}
	segCloseErr := segReader.Close()
	if segCloseErr != nil {
		return segCloseErr
	}
	if segHeader.version != stateDomainChangeBinaryVersionV6 {
		return fmt.Errorf("snapshots: V12 index prune requires V6 history segment %q (got v%d)", oldH.Path, segHeader.version)
	}
	if segHeader.fromTxNum != oldH.FromTxNum || segHeader.toTxNum != oldH.ToTxNum {
		return fmt.Errorf("snapshots: history %q header range [%d,%d] mismatches manifest [%d,%d]", oldH.Path, segHeader.fromTxNum, segHeader.toTxNum, oldH.FromTxNum, oldH.ToTxNum)
	}

	accFile, accHeader, accSize, err := openStateDomainChangeBinaryAccessorReader(dir, oldA)
	if err != nil {
		return fmt.Errorf("snapshots: verify V12 accessor header %q before index prune: %w", oldA.Path, err)
	}
	if !isHistoryTxAccessor(accHeader.version) {
		_ = accFile.Close()
		return fmt.Errorf("snapshots: accessor %q version %d is not self-indexed V11/V12", oldA.Path, accHeader.version)
	}
	keyHeader, keyErr := decodeStateDomainChangeBinaryAccessorKeyHeader(accFile, accSize)
	accCloseErr := accFile.Close()
	if keyErr != nil {
		return fmt.Errorf("snapshots: decode V12 accessor key header %q before index prune: %w", oldA.Path, keyErr)
	}
	if accCloseErr != nil {
		return accCloseErr
	}
	if keyHeader.offsetDirectory == 0 || keyHeader.txRuns == nil {
		return fmt.Errorf("snapshots: accessor %q is not self-indexed V11/V12 with GTOFFS09 + GTTRUN11", oldA.Path)
	}
	if accHeader.fromTxNum != oldH.FromTxNum || accHeader.toTxNum != oldH.ToTxNum || accHeader.count != segHeader.count {
		return fmt.Errorf("snapshots: accessor %q metadata [%d,%d] count=%d mismatches history %q [%d,%d] count=%d",
			oldA.Path, accHeader.fromTxNum, accHeader.toTxNum, accHeader.count,
			oldH.Path, segHeader.fromTxNum, segHeader.toTxNum, segHeader.count)
	}
	txRuns := keyHeader.txRuns
	if txRuns.from != oldH.FromTxNum || txRuns.to != oldH.ToTxNum || txRuns.recordCount != segHeader.count {
		return fmt.Errorf("snapshots: accessor %q GTTRUN11 metadata [%d,%d] records=%d mismatches history [%d,%d] records=%d",
			oldA.Path, txRuns.from, txRuns.to, txRuns.recordCount, oldH.FromTxNum, oldH.ToTxNum, segHeader.count)
	}

	idxReader, idxHeader, err := openStateDomainChangeBinaryIndexReaderContext(ctx, dir, oldI)
	if err != nil {
		return fmt.Errorf("snapshots: verify index header %q before prune: %w", oldI.Path, err)
	}
	idxCloseErr := idxReader.Close()
	if idxCloseErr != nil {
		return idxCloseErr
	}
	if idxHeader.fromTxNum != oldH.FromTxNum || idxHeader.toTxNum != oldH.ToTxNum || idxHeader.count != txRuns.runCount {
		return fmt.Errorf("snapshots: index %q metadata [%d,%d] runs=%d mismatches GTTRUN11 [%d,%d] runs=%d",
			oldI.Path, idxHeader.fromTxNum, idxHeader.toTxNum, idxHeader.count, txRuns.from, txRuns.to, txRuns.runCount)
	}
	return nil
}

func selfIndexedDestinationRefs(cfg DomainCfg, oldH, oldA SegmentRef) (SegmentRef, SegmentRef, error) {
	tagSum := sha256.Sum256([]byte("gtron-self-indexed-v12\x00" + oldH.Checksum + "\x00" + oldA.Checksum))
	newA := oldA
	newA.SelfIndexed = true
	newA.Path = contentAddressedSnapshotPath(oldA.Path, "sha256:"+hex.EncodeToString(tagSum[:]))
	if newA.Path == oldA.Path {
		tagSum = sha256.Sum256([]byte("gtron-self-indexed-v12-alt\x00" + oldH.Checksum + "\x00" + oldA.Checksum))
		newA.Path = contentAddressedSnapshotPath(oldA.Path, "sha256:"+hex.EncodeToString(tagSum[:]))
	}
	if newA.Path == oldA.Path || !strings.HasSuffix(newA.Path, ".kv") {
		return SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: invalid self-indexed destination accessor path %q", newA.Path)
	}
	newH := oldH
	newH.Path = strings.TrimSuffix(newA.Path, ".kv") + ".seg"
	if cfg.HistoryAccessorPathFor(newH.Path) != newA.Path || newH.Path == oldH.Path {
		return SegmentRef{}, SegmentRef{}, errors.New("snapshots: self-indexed destination stem mismatch")
	}
	return newH, newA, nil
}

func publishHistoryV12IndexPruned(ctx context.Context, dir string, entry historyV12IndexPruneCandidate, deleteObsolete bool) (newHistoryPath string, published bool, freedBytes uint64, skipReason string, transient bool, retErr error) {
	if err := contextError(ctx); err != nil {
		return "", false, 0, "", false, err
	}
	if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
		return "", false, 0, "", false, jErr
	} else if pending {
		return "", false, 0, "", false, errPendingHistoryMigrationJournal
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return "", false, 0, "", false, errors.New("snapshots: state-domain-change dataset unavailable")
	}
	oldH, oldI, oldA := entry.candidate.history, entry.index, entry.accessor
	newH, newA, err := selfIndexedDestinationRefs(cfg, oldH, oldA)
	if err != nil {
		return "", false, 0, "", false, err
	}

	releaseProofRange, claimed, claimErr := claimHistoryProofRange(dir, oldH.FromTxNum, oldH.ToTxNum, true)
	if claimErr != nil {
		return "", false, 0, "", false, claimErr
	}
	if !claimed {
		return "", false, 0, "proof-range-busy", true, nil
	}
	defer releaseProofRange()

	ctx, releasePending := withPendingOutputScope(ctx, dir)
	pendingScope := pendingOutputScopeFromContext(ctx)
	defer releasePending()

	latestManifest, err := LoadProductionManifest(dir)
	if err != nil {
		return "", false, 0, "", false, err
	}
	if !manifestHasExactActiveRefs(latestManifest, oldH, oldI, oldA) {
		return "", false, 0, "source-changed", false, nil
	}

	cleanupPending := func() {
		created := pendingScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, latestManifest, created...)
	}

	var (
		errPruneSourceChanged = errors.New("snapshots: V12 index prune source trio changed")
		newRefs               = []SegmentRef{newH, newA}
		manifestPublished     bool
	)

	for _, pair := range []struct {
		src string
		dst string
		ref SegmentRef
	}{
		{oldH.Path, newH.Path, newH},
		{oldA.Path, newA.Path, newA},
	} {
		if linkErr := installHistoryAccessorV12HardLink(ctx, dir, pair.src, pair.dst, pair.ref, pendingScope); linkErr != nil {
			if os.IsNotExist(linkErr) {
				if cur, curErr := LoadProductionManifest(dir); curErr == nil && !manifestHasExactActiveRefs(cur, oldH, oldI, oldA) {
					linkErr = errPruneSourceChanged
				}
			}
			cleanupPending()
			if errors.Is(linkErr, errPruneSourceChanged) {
				return "", false, 0, "source-changed", false, nil
			}
			return "", false, 0, "", false, linkErr
		}
	}
	if err := contextError(ctx); err != nil {
		cleanupPending()
		return "", false, 0, "", false, err
	}

	if err := func() error {
		var stagingBinding *historyStagingRetentionBinding
		if bound, present := historyStagingRetentionFor(dir); present {
			releasePub, err := bound.publication.acquireWrite(ctx)
			if err != nil {
				return err
			}
			defer releasePub()
			bound.mu.Lock()
			defer bound.mu.Unlock()
			if !bound.ready {
				return errors.New("snapshots: history staging cold dependencies not reconciled")
			}
			stagingBinding = bound
		}

		prevStagingReady := false
		_, err = NewAggregator(dir).integrateWithPhysicalCheckCoordinatedAndSync(
			newH.FromTxNum,
			newH.ToTxNum,
			newRefs,
			manifestPublishSyncDir,
			stagingBinding != nil,
			func(current *Manifest) error {
				if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
					return jErr
				} else if pending {
					return errPendingHistoryMigrationJournal
				}
				if stagingBinding == nil && historyStagingColdRetentionActive(dir) {
					return errors.New("snapshots: history staging cold binding registered concurrently during V12 index prune")
				}
				if !manifestHasExactActiveRefs(current, oldH, oldI, oldA) {
					return errPruneSourceChanged
				}
				if stagingBinding != nil {
					prevStagingReady = stagingBinding.ready
					stagingBinding.setReadyLocked(false)
				}
				return nil
			},
			func(mergedManifest *Manifest) error {
				manifestPublished = true
				if stagingBinding != nil {
					if err := reconcileHistoryStagingColdDependencies(ctx, dir, mergedManifest, stagingBinding.manager); err != nil {
						return fmt.Errorf("snapshots: V12 index prune manifest published but staging cold rebind pending: %w", err)
					}
					ready, isoErr := stagingBinding.verifyReadyForManifest(ctx, mergedManifest)
					if isoErr != nil || !ready {
						stagingBinding.setReadyLocked(false)
						if isoErr != nil {
							return fmt.Errorf("snapshots: V12 index prune manifest failed staging readiness verification: %w", isoErr)
						}
						return errors.New("snapshots: V12 index prune manifest lost reset cold isolation")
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
		return nil
	}(); err != nil {
		if !manifestPublished && !isManifestPostRenameSyncError(err) {
			cleanupPending()
		} else {
			releasePending()
		}
		if errors.Is(err, errPruneSourceChanged) {
			return "", false, 0, "source-changed", false, nil
		}
		if manifestPublished {
			return newH.Path, true, 0, "", false, err
		}
		return "", false, 0, "", false, err
	}
	releasePending()
	if deleteObsolete {
		unlinked, err := deleteObsoleteHistoryCompactionFilesTracked(dir, []historyCompactionCandidate{entry.candidate}, newRefs)
		freedBytes = unlinked[oldI.Path]
		if err != nil {
			return newH.Path, true, freedBytes, "", false, err
		}
	}
	return newH.Path, true, freedBytes, "", false, nil
}

// HistoryV12IndexRestoreOptions configures reconstructing canonical V7 .idx
// companions for active self-indexed V11/V12 pairs so older binaries without
// self-indexed manifest support can open manifest.json cleanly during rollback.
type HistoryV12IndexRestoreOptions struct {
	DryRun         bool
	MaxSegments    uint64
	RetainObsolete bool
	OnProgress     func(HistoryV12IndexRestoreProgress)
}

// HistoryV12IndexRestoreProgress describes one processed segment during V12 index restoration.
type HistoryV12IndexRestoreProgress struct {
	TotalEligible  int
	Completed      int
	Restored       int
	Skipped        int
	Deferred       int
	FromTxNum      uint64
	ToTxNum        uint64
	NewHistoryPath string
	NewIndexPath   string
	IndexBytes     uint64
	SkipReason     string
	Elapsed        time.Duration
}

// HistoryV12IndexRestoreResult summarizes a V12 .idx restore run.
type HistoryV12IndexRestoreResult struct {
	SnapshotDir         string  `json:"snapshotDir"`
	DryRun              bool    `json:"dryRun"`
	TotalSegments       int     `json:"totalSegments"`
	AlreadyIndexed      int     `json:"alreadyIndexed"`
	EligibleSelfIndexed int     `json:"eligibleSelfIndexed"`
	ClusteredV7Segments int     `json:"clusteredV7Segments,omitempty"`
	OtherSegments       int     `json:"otherSegments"`
	Restored            int     `json:"restored"`
	Skipped             int     `json:"skipped"`
	Deferred            int     `json:"deferred,omitempty"`
	RemainingEligible   int     `json:"remainingEligible"`
	IndexBytesWritten   uint64  `json:"indexBytesWritten"`
	ElapsedSeconds      float64 `json:"elapsedSeconds"`
}

type historyV12IndexRestoreCandidate struct {
	candidate historyCompactionCandidate
	accessor  SegmentRef
}

func collectHistoryV12IndexRestoreCandidates(dir string, manifest *Manifest) (eligible []historyV12IndexRestoreCandidate, alreadyIndexed, clusteredV7, other, total int, err error) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, 0, 0, 0, 0, errors.New("snapshots: state-domain-change dataset unavailable")
	}
	candidates := historyCompactionCandidates(manifest, cfg)
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].history.FromTxNum < candidates[j].history.FromTxNum
	})
	total = len(candidates)
	for _, c := range candidates {
		if !isStateDomainChangeBinarySegmentPath(c.history.Path) {
			other++
			continue
		}
		accRef, okAcc := historyCompactionCompanion(c, SegmentAccessor)
		if !okAcc {
			other++
			continue
		}
		if _, okIdx := historyCompactionCompanion(c, SegmentInverted); okIdx {
			alreadyIndexed++
			continue
		}
		if !accRef.SelfIndexed {
			other++
			continue
		}
		segMagic, okMagic, magicErr := probeHistorySegmentMagic(dir, c.history)
		if magicErr != nil {
			return nil, 0, 0, 0, 0, fmt.Errorf("snapshots: probe history %q: %w", c.history.Path, magicErr)
		}
		if !okMagic {
			other++
			continue
		}
		if segMagic == historyKeyClusteredSegmentMagic {
			// KC-07: Key-clustered V7+V13 segments have no GTTRUN11/GTOFFS09
			// tables and require full reverse transcoding for legacy binary
			// rollback; report them separately from generic other segments.
			clusteredV7++
			continue
		}
		accVer, isRawKV, kvErr := probeHistoryAccessorV12Version(dir, accRef)
		if kvErr != nil {
			return nil, 0, 0, 0, 0, fmt.Errorf("snapshots: probe accessor %q: %w", accRef.Path, kvErr)
		}
		if !isRawKV || !isHistoryTxAccessor(accVer) {
			other++
			continue
		}
		eligible = append(eligible, historyV12IndexRestoreCandidate{
			candidate: c,
			accessor:  accRef,
		})
	}
	return eligible, alreadyIndexed, clusteredV7, other, total, nil
}

// RestoreV12IndexesContext reconstructs canonical V7 .idx companions directly
// from GTTRUN11 + GTOFFS09 in each active self-indexed V11/V12 accessor,
// verifies full companion consistency, hard-links unchanged .seg and .kv under
// a fresh content-addressed stem with SelfIndexed=false, and atomically
// publishes complete trios for rollback compatibility.
func RestoreV12IndexesContext(ctx context.Context, dir string, opts HistoryV12IndexRestoreOptions) (*HistoryV12IndexRestoreResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dir == "" {
		return nil, errors.New("snapshots: V12 index restore directory is empty")
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	eligible, alreadyIndexed, clusteredV7, other, total, err := collectHistoryV12IndexRestoreCandidates(dir, manifest)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	res := &HistoryV12IndexRestoreResult{
		SnapshotDir:         dir,
		DryRun:              opts.DryRun,
		TotalSegments:       total,
		AlreadyIndexed:      alreadyIndexed,
		EligibleSelfIndexed: len(eligible),
		ClusteredV7Segments: clusteredV7,
		OtherSegments:       other,
		RemainingEligible:   len(eligible),
	}
	if opts.DryRun || len(eligible) == 0 {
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
	if opts.MaxSegments > 0 && uint64(len(workList)) > opts.MaxSegments {
		workList = workList[:opts.MaxSegments]
	}

	completed := 0
	for _, entry := range workList {
		if err := contextError(ctx); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		newHPath, newIPath, idxSize, published, skipReason, transient, pubErr := restoreAndPublishHistoryV12Index(ctx, dir, entry, !opts.RetainObsolete)
		if pubErr != nil {
			if published {
				res.Restored++
				res.RemainingEligible--
				res.IndexBytesWritten += idxSize
			}
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, pubErr
		}
		completed++
		if !published {
			if transient {
				res.Deferred++
			} else {
				res.Skipped++
				res.RemainingEligible--
			}
			if opts.OnProgress != nil {
				opts.OnProgress(HistoryV12IndexRestoreProgress{
					TotalEligible: len(workList),
					Completed:     completed,
					Restored:      res.Restored,
					Skipped:       res.Skipped,
					Deferred:      res.Deferred,
					FromTxNum:     entry.candidate.history.FromTxNum,
					ToTxNum:       entry.candidate.history.ToTxNum,
					SkipReason:    skipReason,
					Elapsed:       time.Since(started),
				})
			}
			continue
		}
		res.Restored++
		res.RemainingEligible--
		res.IndexBytesWritten += idxSize
		if opts.OnProgress != nil {
			opts.OnProgress(HistoryV12IndexRestoreProgress{
				TotalEligible:  len(workList),
				Completed:      completed,
				Restored:       res.Restored,
				Skipped:        res.Skipped,
				Deferred:       res.Deferred,
				FromTxNum:      entry.candidate.history.FromTxNum,
				ToTxNum:        entry.candidate.history.ToTxNum,
				NewHistoryPath: newHPath,
				NewIndexPath:   newIPath,
				IndexBytes:     idxSize,
				Elapsed:        time.Since(started),
			})
		}
	}
	res.ElapsedSeconds = time.Since(started).Seconds()
	return res, nil
}

func buildRestoredV7IndexFromV12Accessor(ctx context.Context, dir string, oldH, oldA SegmentRef) (tmpPath string, size uint64, checksum string, retErr error) {
	if oldH.Checksum == "" || oldA.Checksum == "" || oldH.Size == 0 || oldA.Size == 0 {
		return "", 0, "", fmt.Errorf("snapshots: V12 index restore requires complete checksum/size metadata for %q", oldH.Path)
	}
	segReader, segHeader, _, err := openStateDomainChangeBinarySegmentReader(dir, oldH)
	if err != nil {
		return "", 0, "", fmt.Errorf("snapshots: verify V6 history header %q before index restore: %w", oldH.Path, err)
	}
	if err := segReader.Close(); err != nil {
		return "", 0, "", err
	}
	if segHeader.version != stateDomainChangeBinaryVersionV6 {
		return "", 0, "", fmt.Errorf("snapshots: V12 index restore requires V6 history segment %q (got v%d)", oldH.Path, segHeader.version)
	}
	if segHeader.fromTxNum != oldH.FromTxNum || segHeader.toTxNum != oldH.ToTxNum {
		return "", 0, "", fmt.Errorf("snapshots: history %q header range [%d,%d] mismatches manifest [%d,%d]", oldH.Path, segHeader.fromTxNum, segHeader.toTxNum, oldH.FromTxNum, oldH.ToTxNum)
	}

	accFile, accHeader, accSize, err := openStateDomainChangeBinaryAccessorReader(dir, oldA)
	if err != nil {
		return "", 0, "", fmt.Errorf("snapshots: open V12 accessor %q for index restore: %w", oldA.Path, err)
	}
	defer func() { _ = accFile.Close() }()
	if !isHistoryTxAccessor(accHeader.version) {
		return "", 0, "", fmt.Errorf("snapshots: accessor %q version %d is not self-indexed V11/V12", oldA.Path, accHeader.version)
	}
	keyHeader, err := decodeStateDomainChangeBinaryAccessorKeyHeader(accFile, accSize)
	if err != nil {
		return "", 0, "", fmt.Errorf("snapshots: decode V12 accessor key header %q: %w", oldA.Path, err)
	}
	if keyHeader.offsetDirectory == 0 || keyHeader.txRuns == nil {
		return "", 0, "", fmt.Errorf("snapshots: accessor %q lacks GTTRUN11 + GTOFFS09 sections", oldA.Path)
	}
	if accHeader.fromTxNum != oldH.FromTxNum || accHeader.toTxNum != oldH.ToTxNum || accHeader.count != segHeader.count ||
		keyHeader.txRuns.from != oldH.FromTxNum || keyHeader.txRuns.to != oldH.ToTxNum || keyHeader.txRuns.recordCount != segHeader.count {
		return "", 0, "", fmt.Errorf("snapshots: accessor %q metadata mismatches history %q", oldA.Path, oldH.Path)
	}

	parentDir := filepath.Dir(filepath.Join(dir, oldH.Path))
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return "", 0, "", err
	}
	idxTmp, idxTmpName, err := createStateDomainChangeBinaryTempFileInDir(parentDir, filepath.Base(stateDomainChangeBinaryIndexPath(oldH.Path)))
	if err != nil {
		return "", 0, "", err
	}
	keepTmp := false
	defer func() {
		if idxTmp != nil {
			_ = idxTmp.Close()
		}
		if !keepTmp && idxTmpName != "" {
			_ = os.Remove(idxTmpName)
		}
	}()
	if err := writeStateDomainChangeBinaryHeaderTo(idxTmp, stateDomainChangeBinaryIndexMagic, oldH.FromTxNum, oldH.ToTxNum, 0); err != nil {
		return "", 0, "", err
	}
	bw := bufio.NewWriterSize(idxTmp, 256<<10)
	offsets := newHistoryAccessorOffsetResolver(accFile, keyHeader)
	var written uint64
	if err := keyHeader.txRuns.IterateRange(oldH.FromTxNum, oldH.ToTxNum, func(run historyTxRun) (bool, error) {
		if written%1024 == 0 {
			if ctxErr := contextError(ctx); ctxErr != nil {
				return false, ctxErr
			}
		}
		off, offErr := offsets.Offset(run.first)
		if offErr != nil {
			return false, offErr
		}
		entry := stateDomainChangeBinaryTxOffset{
			txNum:       run.tx,
			offset:      off,
			recordIndex: uint64(run.first),
			count:       uint64(run.count),
		}
		if err := writeStateDomainChangeBinaryIndexEntryTo(bw, entry); err != nil {
			return false, err
		}
		written++
		return true, nil
	}); err != nil {
		return "", 0, "", fmt.Errorf("snapshots: reconstruct V7 index entries for %q: %w", oldH.Path, err)
	}
	if written != keyHeader.txRuns.runCount {
		return "", 0, "", fmt.Errorf("snapshots: reconstructed %d index runs for %q, want %d", written, oldH.Path, keyHeader.txRuns.runCount)
	}
	if err := bw.Flush(); err != nil {
		return "", 0, "", err
	}
	if err := writeStateDomainChangeBinaryHeaderCount(idxTmp, written); err != nil {
		return "", 0, "", err
	}
	rewritten, rewrittenName, err := rewriteStateDomainChangeBinaryIndexV7Context(ctx, idxTmp, idxTmpName)
	if err != nil {
		return "", 0, "", fmt.Errorf("snapshots: encode restored V7 index for %q: %w", oldH.Path, err)
	}
	idxTmp, idxTmpName = rewritten, rewrittenName
	if err := idxTmp.Sync(); err != nil {
		return "", 0, "", err
	}
	if err := idxTmp.Close(); err != nil {
		idxTmp = nil
		return "", 0, "", err
	}
	idxTmp = nil
	size, checksum, err = stateDomainChangeBinaryFileMetadataContext(ctx, idxTmpName)
	if err != nil {
		return "", 0, "", err
	}
	keepTmp = true
	return idxTmpName, size, checksum, nil
}

func restoredTrioDestinationRefs(cfg DomainCfg, oldH, oldA SegmentRef, idxSize uint64, idxChecksum string) (SegmentRef, SegmentRef, SegmentRef, error) {
	tagSum := sha256.Sum256([]byte("gtron-restore-v12-idx\x00" + oldH.Checksum + "\x00" + idxChecksum + "\x00" + oldA.Checksum))
	newA := oldA
	newA.SelfIndexed = false
	newA.Path = contentAddressedSnapshotPath(oldA.Path, "sha256:"+hex.EncodeToString(tagSum[:]))
	if newA.Path == oldA.Path {
		tagSum = sha256.Sum256([]byte("gtron-restore-v12-idx-alt\x00" + oldH.Checksum + "\x00" + idxChecksum + "\x00" + oldA.Checksum))
		newA.Path = contentAddressedSnapshotPath(oldA.Path, "sha256:"+hex.EncodeToString(tagSum[:]))
	}
	if newA.Path == oldA.Path || !strings.HasSuffix(newA.Path, ".kv") {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: invalid restored accessor path %q", newA.Path)
	}
	newH := oldH
	newH.Path = strings.TrimSuffix(newA.Path, ".kv") + ".seg"
	newI := SegmentRef{
		Dataset:          oldH.Dataset,
		Domain:           oldH.Domain,
		Kind:             SegmentInverted,
		FromTxNum:        oldH.FromTxNum,
		ToTxNum:          oldH.ToTxNum,
		AggregationSteps: oldH.AggregationSteps,
		Path:             cfg.HistoryIndexPathFor(newH.Path),
		Size:             idxSize,
		Checksum:         idxChecksum,
	}
	if cfg.HistoryAccessorPathFor(newH.Path) != newA.Path || newH.Path == oldH.Path || newI.Path == "" {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, errors.New("snapshots: restored trio destination stem mismatch")
	}
	return newH, newI, newA, nil
}

func restoreAndPublishHistoryV12Index(ctx context.Context, dir string, entry historyV12IndexRestoreCandidate, deleteObsolete bool) (newHistoryPath, newIndexPath string, idxSize uint64, published bool, skipReason string, transient bool, retErr error) {
	if err := contextError(ctx); err != nil {
		return "", "", 0, false, "", false, err
	}
	if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
		return "", "", 0, false, "", false, jErr
	} else if pending {
		return "", "", 0, false, "", false, errPendingHistoryMigrationJournal
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return "", "", 0, false, "", false, errors.New("snapshots: state-domain-change dataset unavailable")
	}
	oldH, oldA := entry.candidate.history, entry.accessor

	releaseProofRange, claimed, claimErr := claimHistoryProofRange(dir, oldH.FromTxNum, oldH.ToTxNum, true)
	if claimErr != nil {
		return "", "", 0, false, "", false, claimErr
	}
	if !claimed {
		return "", "", 0, false, "proof-range-busy", true, nil
	}
	defer releaseProofRange()

	tmpIdxPath, size, idxChecksum, err := buildRestoredV7IndexFromV12Accessor(ctx, dir, oldH, oldA)
	if err != nil {
		return "", "", 0, false, "", false, err
	}
	defer func() {
		if tmpIdxPath != "" {
			_ = os.Remove(tmpIdxPath)
		}
	}()

	newH, newI, newA, err := restoredTrioDestinationRefs(cfg, oldH, oldA, size, idxChecksum)
	if err != nil {
		return "", "", 0, false, "", false, err
	}

	ctx, releasePending := withPendingOutputScope(ctx, dir)
	pendingScope := pendingOutputScopeFromContext(ctx)
	defer releasePending()

	latestManifest, err := LoadProductionManifest(dir)
	if err != nil {
		return "", "", 0, false, "", false, err
	}
	sourceStillSelfIndexed := func(m *Manifest) bool {
		if !manifestHasExactActiveRefs(m, oldH, oldA) {
			return false
		}
		_, hasIdx := cfg.HistoryIndexRef(m, oldH)
		return !hasIdx
	}
	if !sourceStillSelfIndexed(latestManifest) {
		return "", "", 0, false, "source-changed", false, nil
	}

	cleanupPending := func() {
		created := pendingScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, latestManifest, created...)
	}

	var (
		errRestoreSourceChanged = errors.New("snapshots: V12 index restore source pair changed")
		newRefs                 = []SegmentRef{newH, newI, newA}
		manifestPublished       bool
	)

	for _, pair := range []struct {
		src string
		dst string
		ref SegmentRef
	}{
		{oldH.Path, newH.Path, newH},
		{oldA.Path, newA.Path, newA},
	} {
		if linkErr := installHistoryAccessorV12HardLink(ctx, dir, pair.src, pair.dst, pair.ref, pendingScope); linkErr != nil {
			if os.IsNotExist(linkErr) {
				if cur, curErr := LoadProductionManifest(dir); curErr == nil && !sourceStillSelfIndexed(cur) {
					linkErr = errRestoreSourceChanged
				}
			}
			cleanupPending()
			if errors.Is(linkErr, errRestoreSourceChanged) {
				return "", "", 0, false, "source-changed", false, nil
			}
			return "", "", 0, false, "", false, linkErr
		}
	}
	idxOutcome, idxErr := installImmutableSnapshotFile(dir, newI.Path, tmpIdxPath, newI.Size, newI.Checksum, pendingScope)
	if idxOutcome.SrcConsumed {
		tmpIdxPath = ""
	}
	if idxErr != nil {
		cleanupPending()
		return "", "", 0, false, "", false, idxErr
	}
	// Verify complete restored trio (history + reconstructed V7 .idx + accessor) before publishing.
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx, dir, newH, newI, newA); err != nil {
		cleanupPending()
		return "", "", 0, false, "", false, fmt.Errorf("snapshots: verify restored V7 index %q: %w", newI.Path, err)
	}
	if err := contextError(ctx); err != nil {
		cleanupPending()
		return "", "", 0, false, "", false, err
	}

	if err := func() error {
		var stagingBinding *historyStagingRetentionBinding
		if bound, present := historyStagingRetentionFor(dir); present {
			releasePub, err := bound.publication.acquireWrite(ctx)
			if err != nil {
				return err
			}
			defer releasePub()
			bound.mu.Lock()
			defer bound.mu.Unlock()
			if !bound.ready {
				return errors.New("snapshots: history staging cold dependencies not reconciled")
			}
			stagingBinding = bound
		}

		prevStagingReady := false
		_, err = NewAggregator(dir).integrateWithPhysicalCheckCoordinatedAndSync(
			newH.FromTxNum,
			newH.ToTxNum,
			newRefs,
			manifestPublishSyncDir,
			stagingBinding != nil,
			func(current *Manifest) error {
				if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
					return jErr
				} else if pending {
					return errPendingHistoryMigrationJournal
				}
				if stagingBinding == nil && historyStagingColdRetentionActive(dir) {
					return errors.New("snapshots: history staging cold binding registered concurrently during V12 index restore")
				}
				if !sourceStillSelfIndexed(current) {
					return errRestoreSourceChanged
				}
				if stagingBinding != nil {
					prevStagingReady = stagingBinding.ready
					stagingBinding.setReadyLocked(false)
				}
				return nil
			},
			func(mergedManifest *Manifest) error {
				manifestPublished = true
				if stagingBinding != nil {
					if err := reconcileHistoryStagingColdDependencies(ctx, dir, mergedManifest, stagingBinding.manager); err != nil {
						return fmt.Errorf("snapshots: V12 index restore manifest published but staging cold rebind pending: %w", err)
					}
					ready, isoErr := stagingBinding.verifyReadyForManifest(ctx, mergedManifest)
					if isoErr != nil || !ready {
						stagingBinding.setReadyLocked(false)
						if isoErr != nil {
							return fmt.Errorf("snapshots: V12 index restore manifest failed staging readiness verification: %w", isoErr)
						}
						return errors.New("snapshots: V12 index restore manifest lost reset cold isolation")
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
		return nil
	}(); err != nil {
		if !manifestPublished && !isManifestPostRenameSyncError(err) {
			cleanupPending()
		} else {
			releasePending()
		}
		if errors.Is(err, errRestoreSourceChanged) {
			return "", "", 0, false, "source-changed", false, nil
		}
		if manifestPublished {
			return newH.Path, newI.Path, newI.Size, true, "", false, err
		}
		return "", "", 0, false, "", false, err
	}
	releasePending()
	if deleteObsolete {
		if err := deleteObsoleteHistoryCompactionFiles(dir, []historyCompactionCandidate{entry.candidate}, newRefs); err != nil {
			return newH.Path, newI.Path, newI.Size, true, "", false, err
		}
	}
	return newH.Path, newI.Path, newI.Size, true, "", false, nil
}
