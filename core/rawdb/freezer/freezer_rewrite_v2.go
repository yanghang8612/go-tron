package freezer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// V2TxInfoRewriteOptions controls an offline, resumable rewrite of already
// published V2 tx_infos segments. Transform receives the tx_infos row and its
// matching bodies row. A manifest replacement is the commit point.
type V2TxInfoRewriteOptions struct {
	Context          context.Context
	MaxSegments      uint64
	ProgressInterval time.Duration
	Transform        func(number uint64, txInfo, body []byte) (data []byte, removed uint64, err error)
	// Observe runs exactly once per source row before transformation. It is
	// intended for safe prerequisite work such as upgrading hot reverse indexes.
	Observe func(number uint64, txInfo, body []byte) error
	// BeforePublish runs after the replacement segment verifies and before its
	// manifest is committed, inside the v2BuildMu/v2Migrate rewrite critical
	// section. Returning an error leaves the old segment active. Callbacks must
	// not re-enter mutating or closing Freezer methods (MigrateV2,
	// RewriteV2TransactionInfos, TruncateHead, TruncateTail, Expire*,
	// AdvanceExpiredV2Range, Close).
	BeforePublish func() error
	// Progress reports rewrite checkpoints inside the v2BuildMu/v2Migrate
	// critical section. Callbacks must not re-enter mutating or closing Freezer
	// methods (MigrateV2, RewriteV2TransactionInfos, TruncateHead, TruncateTail,
	// Expire*, AdvanceExpiredV2Range, Close).
	Progress func(V2TxInfoRewriteProgress)
}

type V2TxInfoRewriteProgress struct {
	Stage        string
	Segment      uint64
	Start        uint64
	End          uint64
	Rows         uint64
	RemovedBytes uint64
	Elapsed      time.Duration
}

type V2TxInfoRewriteResult struct {
	Segments            uint64
	RewrittenSegments   uint64
	Rows                uint64
	RemovedBytes        uint64
	PhysicalBytesBefore uint64
	PhysicalBytesAfter  uint64
	Elapsed             time.Duration
}

// RewriteV2TransactionInfos atomically replaces existing V2 tx_infos files
// while retaining their bodies files. It is offline-only: callers must stop
// the node so no process holds the manifest or segment files open.
func (f *Freezer) RewriteV2TransactionInfos(options V2TxInfoRewriteOptions) (V2TxInfoRewriteResult, error) {
	var result V2TxInfoRewriteResult
	endRewritePub, err := f.beginV2RewritePublication()
	if err != nil {
		return result, err
	}
	defer endRewritePub()
	f.v2BuildMu.Lock()
	defer f.v2BuildMu.Unlock()
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	if err := f.withRecoveryCheckReadLock(false, nil); err != nil {
		return result, err
	}
	if f.readonly {
		return result, errReadOnly
	}
	if options.Transform == nil {
		return result, fmt.Errorf("ancient V2 tx_infos rewrite: transform is required")
	}
	if options.Context == nil {
		options.Context = context.Background()
	}
	started := time.Now()
	result.PhysicalBytesBefore = f.v2TableSize("tx_infos")
	base := filepath.Join(f.datadir, "v2")
	installedCov := f.V2Coverage()
	installedTail := f.V2Tail()
	// Always verify persisted v2/tail.json matches live installed bounds before
	// rewriting or marking any manifest, independent of the in-memory pending
	// flag, so an unresolved tail publication can never be flushed implicitly.
	checkPersistedTailConsistent := func() error {
		tailState, hasTail, err := readV2TailState(base)
		if err != nil {
			return fmt.Errorf("ancient V2 tx_infos rewrite: inspect V2 tail state: %w", err)
		}
		if installedTail > 0 && !hasTail {
			return fmt.Errorf("ancient V2 tx_infos rewrite: missing persisted V2 tail state for installed tail %d", installedTail)
		}
		if hasTail && (tailState.Tail != installedTail || tailState.Head > installedCov) {
			return fmt.Errorf("ancient V2 tx_infos rewrite: %w tail state [%d,%d) conflicts with live [%d,%d)", ErrUnresolvedV2Publication, tailState.Tail, tailState.Head, installedTail, installedCov)
		}
		return nil
	}
	if err := checkPersistedTailConsistent(); err != nil {
		return result, err
	}
	if f.hasUnresolvedV2Publication() {
		durableCov := f.v2DurableCoverage.Load()
		diskTail, diskCov, err := durableV2StateOnDisk(f.datadir)
		if err != nil {
			return result, fmt.Errorf("ancient V2 tx_infos rewrite: inspect unresolved V2 publication: %w", err)
		}
		if diskCov > durableCov {
			durableCov = diskCov
			f.recordDurableV2Coverage(diskCov)
		}
		if durableCov > installedCov {
			return result, fmt.Errorf("ancient V2 tx_infos rewrite: cannot rewrite while %w exists through %d (installed %d)", ErrUnresolvedV2Publication, durableCov, installedCov)
		}
		if diskTail != installedTail {
			return result, fmt.Errorf("ancient V2 tx_infos rewrite: %w tail %d conflicts with live tail %d", ErrUnresolvedV2Publication, diskTail, installedTail)
		}
	}
	if f.v2RewriteManifestsSyncPending.Load() {
		if err := f.withRecoveryCheckReadLock(false, func() error {
			return f.flushPendingRewriteManifestsDirSync(base)
		}); err != nil {
			return result, err
		}
	}
	if f.v2RewriteTxInfoSyncPending {
		if err := f.withRecoveryCheckReadLock(false, func() error {
			return f.flushPendingRewriteTxInfoDirSync(base)
		}); err != nil {
			return result, err
		}
	}
	expectedTables := f.configuredTableSet()
	manifests, err := readV2Manifests(base)
	if err != nil {
		return result, err
	}
	expectedStart := installedTail
	for _, manifest := range manifests {
		end, err := validateV2ManifestIdentity("", manifest)
		if err != nil {
			return result, fmt.Errorf("ancient V2 tx_infos rewrite: %w", err)
		}
		if end <= installedTail {
			continue
		}
		if manifest.Start != expectedStart {
			return result, fmt.Errorf("ancient V2 tx_infos rewrite: persisted manifest gap at %d (want %d)", manifest.Start, expectedStart)
		}
		if end > installedCov {
			return result, fmt.Errorf("ancient V2 tx_infos rewrite: persisted manifest [%d,%d) exceeds installed V2 coverage %d", manifest.Start, end, installedCov)
		}
		if len(manifest.Tables) != len(expectedTables) {
			return result, fmt.Errorf("ancient V2 tx_infos rewrite: persisted manifest [%d,%d) table count %d != configured %d", manifest.Start, end, len(manifest.Tables), len(expectedTables))
		}
		for kind := range expectedTables {
			if _, ok := manifest.Tables[kind]; !ok {
				return result, fmt.Errorf("ancient V2 tx_infos rewrite: persisted manifest [%d,%d) missing configured table %s", manifest.Start, end, kind)
			}
		}
		expectedStart = end
	}
	if expectedStart != installedCov {
		return result, fmt.Errorf("ancient V2 tx_infos rewrite: persisted manifests cover %d, want installed V2 coverage %d", expectedStart, installedCov)
	}
	for _, manifest := range manifests {
		if manifest.Start+manifest.Count <= installedTail {
			continue
		}
		if err := options.Context.Err(); err != nil {
			return result, err
		}
		oldName, ok := manifest.Tables["tx_infos"]
		if !ok {
			return result, fmt.Errorf("ancient V2 manifest at %d has no tx_infos table", manifest.Start)
		}
		if manifest.TxInfoIDsCompacted {
			if err := f.withRecoveryCheckReadLock(false, func() error {
				needsReload := !f.v2SegmentMatchesFile("tx_infos", manifest.Start, oldName)
				if needsReload {
					if err := syncRewrittenTxInfoDirs(base); err != nil {
						return err
					}
					newStore, err := openV2Store(f.datadir)
					if err != nil {
						return fmt.Errorf("reload rewritten ancient V2 segment %d: %w", manifest.Start, err)
					}
					if err := validateV2StoreTableSet(newStore, expectedTables); err != nil {
						_ = newStore.Close()
						return fmt.Errorf("reload rewritten ancient V2 segment %d: %w", manifest.Start, err)
					}
					if newStore.coverage != installedCov || newStore.tail != installedTail {
						gotTail, gotCov := newStore.tail, newStore.coverage
						_ = newStore.Close()
						return fmt.Errorf("reload rewritten ancient V2 segment %d: store bounds [%d,%d) differ from installed [%d,%d)", manifest.Start, gotTail, gotCov, installedTail, installedCov)
					}
					if !v2StoreSegmentMatchesFile(newStore, "tx_infos", manifest.Start, manifest.Count, manifest.FrameBlocks, oldName) {
						_ = newStore.Close()
						return fmt.Errorf("reload rewritten ancient V2 segment %d: reopened store did not select expected tx_infos file %q", manifest.Start, oldName)
					}
					legacyName := v2SegmentName(manifest.Start, manifest.Count)
					replInfo, err := verifyRewrittenTxInfoReplacement(base, manifest.Start, manifest.Count, manifest.FrameBlocks, legacyName, oldName)
					if err != nil {
						_ = newStore.Close()
						return fmt.Errorf("verify rewritten ancient V2 tx_infos segment %d before install: %w", manifest.Start, err)
					}
					if !v2StoreSegmentMatchesFileInfo(newStore, "tx_infos", manifest.Start, replInfo) {
						_ = newStore.Close()
						return fmt.Errorf("reload rewritten ancient V2 segment %d: reopened tx_infos descriptor identity changed", manifest.Start)
					}
					if err := f.replaceRewrittenV2Store(newStore, "tx_infos", manifest.Start); err != nil {
						_ = newStore.Close()
						return err
					}
					if active, _, _ := f.getPendingTailAdvance(); !active && f.v2DurableCoverage.Load() <= installedCov {
						f.clearPendingV2Publication()
					}
				}
				return f.removeSupersededTxInfoSegment(base, manifest, oldName)
			}); err != nil {
				return result, err
			}
			continue
		}
		if options.MaxSegments > 0 && result.Segments >= options.MaxSegments {
			break
		}
		segmentStarted := time.Now()

		var (
			segmentRemoved uint64
			segmentChanged bool
		)
		// Acquire leaf v2Mu.RLock ONLY around source reads (never across
		// externally supplied Observe, Transform, or Progress callbacks) so
		// callbacks calling read-only Freezer queries cannot participate in a
		// v2Mu.RLock <-> writeLock lock-order inversion.
		readSourcePair := func(number uint64) ([]byte, []byte, error) {
			f.v2Mu.RLock()
			source := f.v2
			if source == nil || source.coverage < manifest.Start+manifest.Count {
				f.v2Mu.RUnlock()
				return nil, nil, fmt.Errorf("ancient V2 store does not cover manifest [%d,%d)", manifest.Start, manifest.Start+manifest.Count)
			}
			txInfo, err := source.read("tx_infos", number)
			if err != nil {
				f.v2Mu.RUnlock()
				return nil, nil, err
			}
			body, err := source.read("bodies", number)
			f.v2Mu.RUnlock()
			if err != nil {
				return nil, nil, err
			}
			return txInfo, body, nil
		}
		if err := func() error {
			lastProgress := time.Now()
			for number := manifest.Start; number < manifest.Start+manifest.Count; number++ {
				if err := options.Context.Err(); err != nil {
					return err
				}
				txInfo, body, err := readSourcePair(number)
				if err != nil {
					return fmt.Errorf("audit ancient V2 tx_infos segment %d row %d: %w", manifest.Start, number, err)
				}
				origTxInfo := append([]byte(nil), txInfo...)
				if options.Observe != nil {
					if err := options.Observe(number, append([]byte(nil), origTxInfo...), append([]byte(nil), body...)); err != nil {
						return err
					}
				}
				data, removed, err := options.Transform(number, txInfo, body)
				if err != nil {
					return fmt.Errorf("audit ancient V2 tx_infos segment %d row %d: %w", manifest.Start, number, err)
				}
				segmentRemoved += removed
				if !bytes.Equal(data, origTxInfo) {
					segmentChanged = true
				}
				if options.Progress != nil && options.ProgressInterval > 0 && time.Since(lastProgress) >= options.ProgressInterval {
					options.Progress(V2TxInfoRewriteProgress{
						Stage: "auditing", Segment: result.Segments + 1,
						Start: manifest.Start, End: manifest.Start + manifest.Count,
						Rows: number - manifest.Start + 1, RemovedBytes: segmentRemoved,
						Elapsed: time.Since(segmentStarted),
					})
					lastProgress = time.Now()
				}
			}
			return nil
		}(); err != nil {
			return result, err
		}

		if !segmentChanged {
			if options.BeforePublish != nil {
				if err := options.BeforePublish(); err != nil {
					return result, fmt.Errorf("prepare audited V2 manifest %d: %w", manifest.Start, err)
				}
			}
			manifest.TxInfoIDsCompacted = true
			if err := f.withRecoveryCheckReadLock(false, func() error {
				if active, _, _ := f.getPendingTailAdvance(); active || f.v2DurableCoverage.Load() > installedCov {
					return fmt.Errorf("ancient V2 tx_infos rewrite: %w blocks manifest commit at %d", ErrUnresolvedV2Publication, manifest.Start)
				}
				if err := checkPersistedTailConsistent(); err != nil {
					return err
				}
				f.v2RewriteManifestsSyncPending.Store(true)
				renamed, err := publishV2ManifestWithRenamed(base, manifest)
				if err != nil {
					f.v2OrphanTempsDirty.Store(true)
					if !renamed {
						f.v2RewriteManifestsSyncPending.Store(false)
					}
					return err
				}
				f.v2RewriteManifestsSyncPending.Store(false)
				return nil
			}); err != nil {
				return result, fmt.Errorf("publish audited V2 manifest %d: %w", manifest.Start, err)
			}
			result.Segments++
			result.Rows += manifest.Count
			if options.Progress != nil {
				options.Progress(V2TxInfoRewriteProgress{
					Stage: "marked", Segment: result.Segments,
					Start: manifest.Start, End: manifest.Start + manifest.Count,
					Rows: manifest.Count, Elapsed: time.Since(segmentStarted),
				})
			}
			continue
		}

		newName := v2RewrittenTxInfoSegmentName(manifest.Start, manifest.Count)
		if newName == oldName || f.v2SegmentMatchesFile("tx_infos", manifest.Start, newName) {
			return result, fmt.Errorf("rewrite ancient V2 tx_infos segment %d: candidate path %q aliases currently selected segment %q", manifest.Start, newName, oldName)
		}
		newPath := filepath.Join(base, "tx_infos", newName)
		err = func() error {
			lastProgress := time.Now()
			var writeRows uint64
			readTransformed := func(number uint64) ([]byte, error) {
				txInfo, body, err := readSourcePair(number)
				if err != nil {
					return nil, err
				}
				data, _, err := options.Transform(number, txInfo, body)
				writeRows++
				if options.Progress != nil && options.ProgressInterval > 0 && time.Since(lastProgress) >= options.ProgressInterval {
					options.Progress(V2TxInfoRewriteProgress{
						Stage: "rewriting", Segment: result.Segments + 1,
						Start: manifest.Start, End: manifest.Start + manifest.Count,
						Rows: writeRows, RemovedBytes: segmentRemoved,
						Elapsed: time.Since(segmentStarted),
					})
					lastProgress = time.Now()
				}
				return data, err
			}
			if err := writeV2Segment(newPath, manifest.Start, manifest.Count, manifest.FrameBlocks, readTransformed); err != nil {
				return err
			}
			return verifyV2Segment(options.Context, newPath, "tx_infos", manifest.Start, manifest.Count, func(number uint64) ([]byte, error) {
				txInfo, body, readErr := readSourcePair(number)
				if readErr != nil {
					return nil, readErr
				}
				data, _, transformErr := options.Transform(number, txInfo, body)
				return data, transformErr
			})
		}()
		if err != nil {
			f.v2OrphanTempsDirty.Store(true)
			if newName != oldName {
				_ = os.Remove(newPath)
			}
			return result, fmt.Errorf("rewrite ancient V2 tx_infos segment %d: %w", manifest.Start, err)
		}
		if options.BeforePublish != nil {
			if err := options.BeforePublish(); err != nil {
				if newName != oldName {
					_ = os.Remove(newPath)
				}
				return result, fmt.Errorf("prepare rewritten ancient V2 manifest %d: %w", manifest.Start, err)
			}
		}

		manifest.Tables["tx_infos"] = newName
		manifest.TxInfoIDsCompacted = true
		if err := f.withRecoveryCheckReadLock(false, func() error {
			if active, _, _ := f.getPendingTailAdvance(); active || f.v2DurableCoverage.Load() > installedCov {
				return fmt.Errorf("ancient V2 tx_infos rewrite: %w blocks manifest commit at %d", ErrUnresolvedV2Publication, manifest.Start)
			}
			if err := checkPersistedTailConsistent(); err != nil {
				return err
			}
			wasPending := f.hasUnresolvedV2Publication()
			wasPendingRewrite := f.hasPendingManifestRewrite()
			f.setPendingManifestRewrite()
			f.v2RewriteManifestsSyncPending.Store(true)
			renamed, err := publishV2ManifestWithRenamed(base, manifest)
			if err != nil {
				f.v2OrphanTempsDirty.Store(true)
				if !renamed {
					f.v2RewriteManifestsSyncPending.Store(false)
					if newName != oldName {
						_ = os.Remove(newPath)
					}
					if !wasPending {
						if active, _, _ := f.getPendingTailAdvance(); !active && f.v2DurableCoverage.Load() <= installedCov {
							f.clearPendingV2Publication()
						}
					} else if !wasPendingRewrite {
						f.v2Mu.Lock()
						f.v2PendingManifestRewrite = false
						f.v2Mu.Unlock()
					}
				}
				return fmt.Errorf("publish rewritten ancient V2 manifest %d: %w", manifest.Start, err)
			}
			f.v2RewriteManifestsSyncPending.Store(false)
			newStore, err := openV2Store(f.datadir)
			if err != nil {
				return fmt.Errorf("reload rewritten ancient V2 segment %d: %w", manifest.Start, err)
			}
			if err := validateV2StoreTableSet(newStore, expectedTables); err != nil {
				_ = newStore.Close()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: %w", manifest.Start, err)
			}
			if newStore.coverage != installedCov || newStore.tail != installedTail {
				gotTail, gotCov := newStore.tail, newStore.coverage
				_ = newStore.Close()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: store bounds [%d,%d) differ from installed [%d,%d)", manifest.Start, gotTail, gotCov, installedTail, installedCov)
			}
			if !v2StoreSegmentMatchesFile(newStore, "tx_infos", manifest.Start, manifest.Count, manifest.FrameBlocks, newName) {
				_ = newStore.Close()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: reopened store did not select expected tx_infos file %q", manifest.Start, newName)
			}
			replInfo, err := verifyRewrittenTxInfoReplacement(base, manifest.Start, manifest.Count, manifest.FrameBlocks, oldName, newName)
			if err != nil {
				_ = newStore.Close()
				return fmt.Errorf("verify rewritten ancient V2 tx_infos segment %d before install: %w", manifest.Start, err)
			}
			if !v2StoreSegmentMatchesFileInfo(newStore, "tx_infos", manifest.Start, replInfo) {
				_ = newStore.Close()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: reopened tx_infos descriptor identity changed", manifest.Start)
			}
			if err := f.replaceRewrittenV2Store(newStore, "tx_infos", manifest.Start); err != nil {
				_ = newStore.Close()
				return err
			}
			if active, _, _ := f.getPendingTailAdvance(); !active && f.v2DurableCoverage.Load() <= installedCov {
				f.clearPendingV2Publication()
			}
			if oldName != newName {
				return f.removeSupersededTxInfoFile(base, manifest, oldName, newName)
			}
			return nil
		}); err != nil {
			return result, err
		}
		result.Segments++
		result.RewrittenSegments++
		result.Rows += manifest.Count
		result.RemovedBytes += segmentRemoved
		if options.Progress != nil {
			options.Progress(V2TxInfoRewriteProgress{
				Stage: "rewritten", Segment: result.Segments, Start: manifest.Start, End: manifest.Start + manifest.Count,
				Rows: manifest.Count, RemovedBytes: segmentRemoved, Elapsed: time.Since(segmentStarted),
			})
		}
	}
	result.PhysicalBytesAfter = f.v2TableSize("tx_infos")
	result.Elapsed = time.Since(started)
	return result, nil
}

func (f *Freezer) v2TableSize(kind string) uint64 {
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.v2 == nil {
		return 0
	}
	return f.v2.size(kind)
}

func readV2Manifests(base string) ([]v2Manifest, error) {
	durableV2CoverageScanCount.Add(1)
	dir := filepath.Join(base, "manifests")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	manifests := make([]v2Manifest, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return nil, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if _, err := validateV2ManifestIdentity(entry.Name(), manifest); err != nil {
			return nil, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		manifests = append(manifests, manifest)
	}
	sort.Slice(manifests, func(i, j int) bool { return manifests[i].Start < manifests[j].Start })
	return manifests, nil
}

func (f *Freezer) v2SegmentMatchesFile(kind string, start uint64, wantFile string) bool {
	f.v2Mu.RLock()
	defer f.v2Mu.RUnlock()
	if f.v2 == nil {
		return false
	}
	seg, ok := f.v2.find(kind, start)
	return ok && filepath.Base(seg.path) == wantFile
}

func syncRewrittenTxInfoDirs(base string) error {
	txInfosDir := filepath.Join(base, "tx_infos")
	if err := v2ReconcileSyncDir(txInfosDir); err != nil {
		return fmt.Errorf("sync ancient V2 tx_infos directory: %w", err)
	}
	manifestsDir := filepath.Join(base, "manifests")
	if err := v2ReconcileSyncDir(manifestsDir); err != nil {
		return fmt.Errorf("sync ancient V2 manifests directory: %w", err)
	}
	return nil
}

func v2StoreSegmentMatchesFile(store *v2Store, kind string, start, count uint64, frameBlocks uint32, fileName string) bool {
	if store == nil {
		return false
	}
	for _, seg := range store.segments[kind] {
		if seg.start == start {
			return seg.count == count && seg.frameBlocks == frameBlocks && filepath.Base(seg.path) == fileName
		}
	}
	return false
}

func v2StoreSegmentMatchesFileInfo(store *v2Store, kind string, start uint64, want os.FileInfo) bool {
	if store == nil || want == nil {
		return false
	}
	for _, seg := range store.segments[kind] {
		if seg.start == start {
			if seg.file == nil {
				return false
			}
			openInfo, err := seg.file.Stat()
			return err == nil && os.SameFile(openInfo, want)
		}
	}
	return false
}

func (f *Freezer) flushPendingRewriteManifestsDirSync(base string) error {
	if !f.v2RewriteManifestsSyncPending.Load() {
		return nil
	}
	manifestsDir := filepath.Join(base, "manifests")
	if err := atomicRenameSyncDir(manifestsDir); err != nil {
		return fmt.Errorf("sync ancient V2 manifests directory: %w", err)
	}
	if err := v2ReconcileSyncDir(manifestsDir); err != nil {
		return fmt.Errorf("sync ancient V2 manifests directory: %w", err)
	}
	f.v2RewriteManifestsSyncPending.Store(false)
	return nil
}

func (f *Freezer) flushPendingRewriteTxInfoDirSync(base string) error {
	if !f.v2RewriteTxInfoSyncPending {
		return nil
	}
	txInfosDir := filepath.Join(base, "tx_infos")
	if err := v2ReconcileSyncDir(txInfosDir); err != nil {
		return fmt.Errorf("sync ancient V2 tx_infos directory after removing superseded segment: %w", err)
	}
	f.v2RewriteTxInfoSyncPending = false
	return nil
}

func (f *Freezer) removeSupersededTxInfoSegment(base string, manifest v2Manifest, current string) error {
	legacy := v2SegmentName(manifest.Start, manifest.Count)
	return f.removeSupersededTxInfoFile(base, manifest, legacy, current)
}

func (f *Freezer) removeSupersededTxInfoFile(base string, manifest v2Manifest, legacy, current string) error {
	if legacy == "" || legacy == current {
		return nil
	}
	removed, err := verifyAndRemoveSupersededTxInfoFile(base, manifest.Start, manifest.Count, manifest.FrameBlocks, legacy, current)
	if err != nil {
		return err
	}
	if !removed {
		return f.flushPendingRewriteTxInfoDirSync(base)
	}
	f.v2RewriteTxInfoSyncPending = true
	return f.flushPendingRewriteTxInfoDirSync(base)
}

// replaceRewrittenV2Store verifies under v2Mu.Lock that EVERY non-target
// sibling segment in newStore matches the currently installed f.v2 reader in
// filename, geometry, size, inode identity (os.SameFile), and modification
// timestamp before swapping f.v2, preventing a whole-store reload from
// silently installing an unverified corrupted sibling replacement (R25-P2-1).
func (f *Freezer) replaceRewrittenV2Store(newStore *v2Store, targetKind string, targetStart uint64) error {
	if newStore == nil {
		return errors.New("reload rewritten ancient V2 store: replacement store is nil")
	}
	f.v2Mu.Lock()
	oldStore := f.v2
	if oldStore == nil {
		f.v2Mu.Unlock()
		return errors.New("ancient V2 store is closed")
	}
	if newStore.tail != oldStore.tail || newStore.coverage != oldStore.coverage {
		gotTail, gotCov, wantTail, wantCov := newStore.tail, newStore.coverage, oldStore.tail, oldStore.coverage
		f.v2Mu.Unlock()
		return fmt.Errorf("reload rewritten ancient V2 segment %d: store bounds [%d,%d) differ from installed [%d,%d)", targetStart, gotTail, gotCov, wantTail, wantCov)
	}
	if len(newStore.segments) != len(oldStore.segments) {
		f.v2Mu.Unlock()
		return fmt.Errorf("reload rewritten ancient V2 segment %d: table count %d differs from installed %d", targetStart, len(newStore.segments), len(oldStore.segments))
	}
	for kind, oldSegs := range oldStore.segments {
		newSegs := newStore.segments[kind]
		if len(newSegs) != len(oldSegs) {
			f.v2Mu.Unlock()
			return fmt.Errorf("reload rewritten ancient V2 segment %d: table %s segment count %d differs from installed %d", targetStart, kind, len(newSegs), len(oldSegs))
		}
		for i, oldSeg := range oldSegs {
			newSeg := newSegs[i]
			if newSeg.start != oldSeg.start || newSeg.count != oldSeg.count || newSeg.frameBlocks != oldSeg.frameBlocks {
				f.v2Mu.Unlock()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: sibling %s[%d,%d) geometry changed", targetStart, kind, oldSeg.start, oldSeg.start+oldSeg.count)
			}
			if kind == targetKind && oldSeg.start == targetStart {
				continue
			}
			if filepath.Base(newSeg.path) != filepath.Base(oldSeg.path) {
				f.v2Mu.Unlock()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: unrelated sibling %s[%d,%d) file %q changed to %q",
					targetStart, kind, oldSeg.start, oldSeg.start+oldSeg.count, filepath.Base(oldSeg.path), filepath.Base(newSeg.path))
			}
			if newSeg.size != oldSeg.size {
				f.v2Mu.Unlock()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: unrelated sibling %s[%d,%d) size %d changed to %d",
					targetStart, kind, oldSeg.start, oldSeg.start+oldSeg.count, oldSeg.size, newSeg.size)
			}
			if oldSeg.openInfo == nil || newSeg.openInfo == nil || !os.SameFile(oldSeg.openInfo, newSeg.openInfo) {
				f.v2Mu.Unlock()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: unrelated sibling %s[%d,%d) on-disk file identity changed",
					targetStart, kind, oldSeg.start, oldSeg.start+oldSeg.count)
			}
			if !oldSeg.openInfo.ModTime().Equal(newSeg.openInfo.ModTime()) {
				f.v2Mu.Unlock()
				return fmt.Errorf("reload rewritten ancient V2 segment %d: unrelated sibling %s[%d,%d) was modified on disk",
					targetStart, kind, oldSeg.start, oldSeg.start+oldSeg.count)
			}
		}
	}
	f.v2 = newStore
	f.v2Tail.Store(newStore.tail)
	f.v2Mu.Unlock()
	_ = oldStore.Close()
	return nil
}
