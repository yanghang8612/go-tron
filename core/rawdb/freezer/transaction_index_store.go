package freezer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"sync"
)

const (
	transactionIndexManifestVersion   = uint32(1)
	transactionIndexDirectoryName     = "tx-index"
	transactionIndexRunsDirectory     = "runs"
	transactionIndexManifestName      = "manifest.json"
	transactionIndexExpiryPendingName = "expiry-pending.json"
	// TransactionIndexCompactionLeafBlocks is the bounded online build unit.
	// Larger fused runs start at the equivalent geometric compaction level so
	// they do not merge prematurely with a single maintenance leaf.
	TransactionIndexCompactionLeafBlocks = uint64(8_192)
)

type transactionIndexPendingExpiry struct {
	Version        uint32 `json:"version"`
	AuthorizedTail uint64 `json:"authorized_tail"`
}

type transactionIndexManifest struct {
	Version   uint32                        `json:"version"`
	TailBlock uint64                        `json:"tail_block,omitempty"`
	Runs      []transactionIndexManifestRun `json:"runs"`
}

type transactionIndexManifestRun struct {
	File               string `json:"file"`
	StartBlock         uint64 `json:"start_block"`
	EndBlock           uint64 `json:"end_block"`
	Rows               uint64 `json:"rows"`
	CompactionLevel    uint32 `json:"compaction_level,omitempty"`
	CompactionLevelSet bool   `json:"compaction_level_set,omitempty"`
}

// TransactionIndexStore is the manifest-selected set of immutable runs. Runs
// currently cover disjoint contiguous block ranges. Lookup probes every run;
// later geometric merging keeps that fan-out logarithmically bounded.
type TransactionIndexStore struct {
	closed       bool
	mu           sync.RWMutex
	base         string
	runs         []*TransactionIndexRun
	manifestRuns []transactionIndexManifestRun
	tail         uint64
	coverage     uint64
}

type transactionIndexOrphanCleanupResult struct {
	Files int
	Bytes uint64
}

// TransactionIndexRunPath returns the canonical destination for a run. The
// filename includes its half-open block range and is safe to publish in the
// transaction-index manifest after BuildTransactionIndexRun succeeds.
func TransactionIndexRunPath(ancientDir string, startBlock, endBlock uint64) string {
	name := fmt.Sprintf("%020d-%020d.gtxi", startBlock, endBlock)
	return filepath.Join(ancientDir, transactionIndexDirectoryName, transactionIndexRunsDirectory, name)
}

// OpenTransactionIndexStore opens only runs referenced by the atomic manifest.
// Missing manifests are a valid empty store; unreferenced temporary/run files
// are ignored after an interrupted build.
func OpenTransactionIndexStore(ancientDir string) (*TransactionIndexStore, error) {
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	store := &TransactionIndexStore{base: base}
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	}
	if err != nil {
		return nil, err
	}
	if err := validateTransactionIndexManifest(manifest); err != nil {
		return nil, err
	}
	expectedStart := manifest.TailBlock
	store.tail = manifest.TailBlock
	for _, declared := range manifest.Runs {
		if declared.StartBlock != expectedStart || declared.EndBlock <= declared.StartBlock {
			store.Close()
			return nil, fmt.Errorf("transaction index manifest: run range [%d,%d) does not continue at %d", declared.StartBlock, declared.EndBlock, expectedStart)
		}
		if filepath.Base(declared.File) != declared.File {
			store.Close()
			return nil, fmt.Errorf("transaction index manifest: invalid run filename %q", declared.File)
		}
		run, err := OpenTransactionIndexRun(filepath.Join(base, transactionIndexRunsDirectory, declared.File))
		if err != nil {
			store.Close()
			return nil, fmt.Errorf("open transaction index run %q: %w", declared.File, err)
		}
		if run.StartBlock() != declared.StartBlock || run.EndBlock() != declared.EndBlock || run.Rows() != declared.Rows {
			run.Close()
			store.Close()
			return nil, fmt.Errorf("transaction index manifest: run %q metadata mismatch", declared.File)
		}
		store.runs = append(store.runs, run)
		store.manifestRuns = append(store.manifestRuns, declared)
		expectedStart = declared.EndBlock
	}
	store.coverage = expectedStart
	return store, nil
}

// cleanupUnreferencedTransactionIndexRuns removes immutable runs made obsolete
// by an already-published manifest. The selected store must have opened and
// validated every manifest entry before this destructive step is reached.
//
// A run extending beyond the published coverage is an interrupted/future build
// and is deliberately retained for recovery. Unknown names and non-regular
// entries are also left untouched.
var transactionIndexCleanupSyncDir = syncDir

func cleanupUnreferencedTransactionIndexRuns(ancientDir string, selected *TransactionIndexStore) (transactionIndexOrphanCleanupResult, error) {
	return cleanupUnreferencedTransactionIndexRunsWithFloor(context.Background(), ancientDir, selected, 0, false)
}

func cleanupUnreferencedTransactionIndexRunsContext(ctx context.Context, ancientDir string, selected *TransactionIndexStore) (transactionIndexOrphanCleanupResult, error) {
	return cleanupUnreferencedTransactionIndexRunsWithFloor(ctx, ancientDir, selected, 0, false)
}

func cleanupUnreferencedTransactionIndexRunsWithSyncContext(ctx context.Context, ancientDir string, selected *TransactionIndexStore, forceSyncDir bool) (transactionIndexOrphanCleanupResult, error) {
	return cleanupUnreferencedTransactionIndexRunsWithFloor(ctx, ancientDir, selected, 0, forceSyncDir)
}

// cleanupUnreferencedTransactionIndexRunsWithFloor removes ONLY unreferenced
// regular .gtxi runs that are independently proven obsolete:
//   - superseded by active runs in selected (len(selected.runs) > 0 &&
//     start >= selected.Tail() && end <= selected.Coverage()), OR
//   - expired at or below the explicitly authorized floor maxExpiredEnd
//     (end <= maxExpiredEnd), OR
//   - straddling an authorized expiry floor and active coverage
//     (len(selected.runs) > 0 && maxExpiredEnd >= selected.Tail() &&
//     end <= selected.Coverage(), e.g. a canceled compaction run whose prefix
//     is authorized expired and whose suffix is covered by active runs).
//
// Any unreferenced run extending beyond selected.Coverage() or overlapping an
// unauthorized tail gap (selected.Tail() > maxExpiredEnd) is preserved
// (R25-P1-5, R27-P2-1, R28-P2-1).
func cleanupUnreferencedTransactionIndexRunsWithFloor(ctx context.Context, ancientDir string, selected *TransactionIndexStore, maxExpiredEnd uint64, forceSyncDir bool, pinned ...string) (transactionIndexOrphanCleanupResult, error) {
	var result transactionIndexOrphanCleanupResult
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if selected == nil || selected.Coverage() == 0 {
		return result, nil
	}
	if err := validateSelectedTransactionIndexStoreContext(ctx, ancientDir, selected); err != nil {
		return result, err
	}
	runsDir := filepath.Join(ancientDir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
	dir, err := os.Open(runsDir)
	if errors.Is(err, os.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, fmt.Errorf("transaction index orphan cleanup: open runs: %w", err)
	}
	defer dir.Close()
	active := make(map[string]struct{}, len(selected.runs))
	for _, p := range pinned {
		if p != "" {
			active[filepath.Base(p)] = struct{}{}
		}
	}
	for _, run := range selected.runs {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		active[filepath.Base(run.Path())] = struct{}{}
	}
	selectedTail := selected.Tail()
	selectedCov := selected.Coverage()
	hasActiveRuns := len(selected.runs) > 0
	manifestSynced := false
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		entries, readErr := dir.ReadDir(256)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			name := entry.Name()
			if _, ok := active[name]; ok {
				continue
			}
			start, end, ok := parseTransactionIndexRunFilename(name)
			if !ok || end > selectedCov {
				continue
			}
			supersededByActive := hasActiveRuns && start >= selectedTail && end <= selectedCov
			authorizedExpired := end <= maxExpiredEnd
			// A canceled compaction can leave a merged unreferenced run that
			// straddles selectedTail (e.g., [0,16) when active is [8,16) and
			// expiry is authorized through 8). Every block in [start, selectedTail)
			// is authorized expired (<= maxExpiredEnd) and every block in
			// [selectedTail, end) is durably covered by active runs (R27-P2-1).
			straddlingExpiredAndActive := hasActiveRuns && maxExpiredEnd >= selectedTail && end <= selectedCov
			if !supersededByActive && !authorizedExpired && !straddlingExpiredAndActive {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				return result, fmt.Errorf("transaction index orphan cleanup: stat %q: %w", name, err)
			}
			if !info.Mode().IsRegular() {
				continue
			}
			if !manifestSynced {
				if err := syncPublishedTransactionIndexDirs(ancientDir, selected); err != nil {
					return result, fmt.Errorf("transaction index orphan cleanup: %w", err)
				}
				manifestSynced = true
			}
			if err := os.Remove(filepath.Join(runsDir, name)); err != nil {
				return result, fmt.Errorf("transaction index orphan cleanup: remove %q: %w", name, err)
			}
			result.Files++
			if info.Size() > 0 {
				result.Bytes += uint64(info.Size())
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return result, fmt.Errorf("transaction index orphan cleanup: read runs: %w", readErr)
		}
	}
	if result.Files > 0 || forceSyncDir {
		if err := transactionIndexCleanupSyncDir(runsDir); err != nil {
			return result, fmt.Errorf("transaction index orphan cleanup: sync runs directory: %w", err)
		}
	}
	return result, nil
}

// findUnexplainedAdvancedTransactionIndexRun reports whether any unreferenced
// canonical .gtxi run on disk overlaps (v2Tail, selected.Tail()) when
// selected.Tail() > v2Tail. Shared by startup validation and pending-expiry
// marker retention so intentionally preserved future-build runs keep durable
// authorization until superseded or expired (R25-P1-5, R28-P2-1).
func findUnexplainedAdvancedTransactionIndexRun(ancientDir string, selected *TransactionIndexStore, v2Tail uint64) (name string, start, end uint64, found bool, err error) {
	if selected == nil || selected.Tail() <= v2Tail {
		return "", 0, 0, false, nil
	}
	runsDir := filepath.Join(ancientDir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
	entries, err := os.ReadDir(runsDir)
	if errors.Is(err, os.ErrNotExist) {
		return "", 0, 0, false, nil
	}
	if err != nil {
		return "", 0, 0, false, fmt.Errorf("inspect transaction index runs for advanced tail %d (v2 tail %d): %w", selected.Tail(), v2Tail, err)
	}
	active := make(map[string]struct{}, len(selected.runs))
	for _, run := range selected.runs {
		active[filepath.Base(run.Path())] = struct{}{}
	}
	for _, entry := range entries {
		n := entry.Name()
		if _, ok := active[n]; ok {
			continue
		}
		s, e, ok := parseTransactionIndexRunFilename(n)
		if !ok {
			continue
		}
		if e > v2Tail && s < selected.Tail() {
			return n, s, e, true, nil
		}
	}
	return "", 0, 0, false, nil
}

// checkUnexplainedAdvancedTransactionIndexTail rejects writable startup when
// txIndex.Tail() exceeds the authoritative V2 tail while unreferenced .gtxi
// runs still cover blocks in (v2Tail, txIndex.Tail()], preventing a tampered or
// unexplained empty/advanced manifest from silently dropping retained lookup
// coverage or triggering destructive orphan cleanup (R25-P1-5).
func checkUnexplainedAdvancedTransactionIndexTail(ancientDir string, selected *TransactionIndexStore, v2Tail uint64) error {
	name, start, end, found, err := findUnexplainedAdvancedTransactionIndexRun(ancientDir, selected, v2Tail)
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("transaction index tail %d exceeds ancient V2 tail %d while unreferenced run %s covers [%d,%d)",
			selected.Tail(), v2Tail, name, start, end)
	}
	return nil
}

func validateSelectedTransactionIndexStore(ancientDir string, selected *TransactionIndexStore) error {
	return validateSelectedTransactionIndexStoreContext(context.Background(), ancientDir, selected)
}

func validateSelectedTransactionIndexStoreContext(ctx context.Context, ancientDir string, selected *TransactionIndexStore) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if selected == nil {
		return errors.New("transaction index orphan cleanup: selected store is nil")
	}
	wantBase := filepath.Clean(filepath.Join(ancientDir, transactionIndexDirectoryName))
	if filepath.Clean(selected.base) != wantBase {
		return errors.New("transaction index orphan cleanup: selected store belongs to another database")
	}
	manifest, err := readTransactionIndexManifest(filepath.Join(ancientDir, transactionIndexDirectoryName))
	if errors.Is(err, os.ErrNotExist) && len(selected.runs) == 0 && selected.Coverage() == 0 {
		return nil
	}
	if err != nil {
		return fmt.Errorf("transaction index orphan cleanup: read selected manifest: %w", err)
	}
	if err := validateTransactionIndexManifestContext(ctx, manifest); err != nil {
		return err
	}
	if len(manifest.Runs) != len(selected.runs) || len(manifest.Runs) != len(selected.manifestRuns) || manifest.TailBlock != selected.Tail() {
		return errors.New("transaction index orphan cleanup: selected store is stale")
	}
	for i, declared := range manifest.Runs {
		if err := ctx.Err(); err != nil {
			return err
		}
		run := selected.runs[i]
		if selected.manifestRuns[i] != declared || run == nil || filepath.Base(run.Path()) != declared.File || run.StartBlock() != declared.StartBlock ||
			run.EndBlock() != declared.EndBlock || run.Rows() != declared.Rows {
			return errors.New("transaction index orphan cleanup: selected store does not match manifest")
		}
	}
	if len(manifest.Runs) == 0 {
		if selected.Coverage() != manifest.TailBlock {
			return errors.New("transaction index orphan cleanup: empty manifest coverage mismatch")
		}
		return nil
	}
	if selected.Coverage() != manifest.Runs[len(manifest.Runs)-1].EndBlock {
		return errors.New("transaction index orphan cleanup: selected coverage does not match manifest")
	}
	return nil
}

func parseTransactionIndexRunFilename(name string) (uint64, uint64, bool) {
	const (
		digits = 20
		suffix = ".gtxi"
	)
	if len(name) != digits+1+digits+len(suffix) || name[digits] != '-' || name[len(name)-len(suffix):] != suffix {
		return 0, 0, false
	}
	start, err := strconv.ParseUint(name[:digits], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	end, err := strconv.ParseUint(name[digits+1:digits+1+digits], 10, 64)
	if err != nil || end <= start {
		return 0, 0, false
	}
	if filepath.Base(TransactionIndexRunPath("", start, end)) != name {
		return 0, 0, false
	}
	return start, end, true
}

// PublishTransactionIndexRun appends one durable, already-built run to the
// manifest. Publication is atomic and requires contiguous block coverage.
func PublishTransactionIndexRun(ancientDir string, result TransactionIndexBuildResult) error {
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	if err := verifyTransactionIndexBuildResult(ancientDir, result); err != nil {
		return err
	}
	if err := v2ReconcileSyncDir(filepath.Dir(result.Path)); err != nil {
		return fmt.Errorf("transaction index publish: sync runs directory: %w", err)
	}
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) {
		manifest = transactionIndexManifest{Version: transactionIndexManifestVersion}
	} else if err != nil {
		return err
	}
	if err := validateTransactionIndexManifest(manifest); err != nil {
		return err
	}
	expectedStart := manifest.TailBlock
	if len(manifest.Runs) > 0 {
		expectedStart = manifest.Runs[len(manifest.Runs)-1].EndBlock
	}
	if result.StartBlock != expectedStart || result.EndBlock <= result.StartBlock {
		return fmt.Errorf("transaction index publish: run range [%d,%d) does not continue at %d", result.StartBlock, result.EndBlock, expectedStart)
	}
	manifest.Runs = append(manifest.Runs, transactionIndexManifestRunForResult(result))
	return writeTransactionIndexManifest(base, manifest)
}

func transactionIndexManifestRunForResult(result TransactionIndexBuildResult) transactionIndexManifestRun {
	return transactionIndexManifestRun{
		File:               filepath.Base(result.Path),
		StartBlock:         result.StartBlock,
		EndBlock:           result.EndBlock,
		Rows:               result.Rows,
		CompactionLevel:    transactionIndexBaseCompactionLevel(result.EndBlock - result.StartBlock),
		CompactionLevelSet: true,
	}
}

func verifyTransactionIndexBuildResult(ancientDir string, result TransactionIndexBuildResult) error {
	return verifyTransactionIndexBuildResultContext(context.Background(), ancientDir, result)
}

func verifyTransactionIndexBuildResultContext(ctx context.Context, ancientDir string, result TransactionIndexBuildResult) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	runsDir := filepath.Join(ancientDir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
	absPath, err := filepath.Abs(result.Path)
	if err != nil {
		return err
	}
	absRuns, err := filepath.Abs(runsDir)
	if err != nil {
		return err
	}
	if filepath.Dir(absPath) != absRuns {
		return fmt.Errorf("transaction index publish: run %q is outside %q", result.Path, runsDir)
	}
	run, err := OpenTransactionIndexRun(result.Path)
	if err != nil {
		return fmt.Errorf("transaction index publish: reopen run: %w", err)
	}
	defer run.Close()
	if err := run.VerifyContext(ctx); err != nil {
		return fmt.Errorf("transaction index publish: verify run: %w", err)
	}
	if run.StartBlock() != result.StartBlock || run.EndBlock() != result.EndBlock || run.Rows() != result.Rows || run.Size() != result.FileBytes {
		return errors.New("transaction index publish: build result does not match run")
	}
	return nil
}

func writeTransactionIndexManifest(base string, manifest transactionIndexManifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(base, 0755); err != nil {
		return err
	}
	if err := v2ReconcileSyncDir(filepath.Dir(base)); err != nil {
		return fmt.Errorf("transaction index manifest: sync ancient root directory: %w", err)
	}
	return reset(filepath.Join(base, transactionIndexManifestName), data)
}

func transactionIndexPendingExpiryPath(ancientDir string) string {
	return filepath.Join(ancientDir, transactionIndexDirectoryName, transactionIndexExpiryPendingName)
}

// readTransactionIndexPendingExpiry loads the durable authorization marker
// written ahead of an independent ExpireTransactionIndexTail call when its
// authorized tail exceeds V2 tail (R26-P2-1). Non-regular files, corrupt JSON,
// unsupported versions, or zero tails fail closed.
func readTransactionIndexPendingExpiry(ancientDir string) (transactionIndexPendingExpiry, bool, error) {
	path := transactionIndexPendingExpiryPath(ancientDir)
	var marker transactionIndexPendingExpiry
	_, exists, err := lstatRegularFile(path)
	if err != nil {
		return marker, false, fmt.Errorf("stat transaction index pending expiry marker: %w", err)
	}
	if !exists {
		return marker, false, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return marker, false, nil
	}
	if err != nil {
		return marker, false, fmt.Errorf("read transaction index pending expiry marker: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&marker); err != nil {
		return marker, false, fmt.Errorf("decode transaction index pending expiry marker: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return marker, false, errors.New("decode transaction index pending expiry marker: unexpected trailing data")
	}
	if marker.Version != transactionIndexManifestVersion {
		return marker, false, fmt.Errorf("transaction index pending expiry marker: unsupported version %d", marker.Version)
	}
	if marker.AuthorizedTail == 0 {
		return marker, false, errors.New("transaction index pending expiry marker: authorized_tail must be non-zero")
	}
	return marker, true, nil
}

// writeTransactionIndexPendingExpiry durably persists an independent
// transaction-index tail authorization before manifest mutation so a crash or
// cleanup failure before obsolete run unlinking can reopen and complete
// cleanup on writable restart without weakening unauthorized-tail detection
// (R26-P2-1).
func writeTransactionIndexPendingExpiry(ancientDir string, authorizedTail uint64) error {
	if authorizedTail == 0 {
		return nil
	}
	existing, hasExisting, err := readTransactionIndexPendingExpiry(ancientDir)
	if err != nil {
		return err
	}
	if hasExisting && existing.AuthorizedTail >= authorizedTail {
		authorizedTail = existing.AuthorizedTail
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	if err := os.MkdirAll(base, 0755); err != nil {
		return err
	}
	if err := v2ReconcileSyncDir(filepath.Dir(base)); err != nil {
		return fmt.Errorf("transaction index pending expiry: sync ancient root directory: %w", err)
	}
	data, err := json.Marshal(transactionIndexPendingExpiry{
		Version:        transactionIndexManifestVersion,
		AuthorizedTail: authorizedTail,
	})
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return reset(filepath.Join(base, transactionIndexExpiryPendingName), data)
}

func clearTransactionIndexPendingExpiry(ancientDir string, forceSyncDir bool) error {
	path := transactionIndexPendingExpiryPath(ancientDir)
	removed := false
	if err := os.Remove(path); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove transaction index pending expiry marker: %w", err)
		}
	} else {
		removed = true
	}
	if !removed && !forceSyncDir {
		return nil
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	if _, err := os.Stat(base); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("stat transaction index dir for pending expiry clear: %w", err)
	}
	if err := v2ReconcileSyncDir(base); err != nil {
		return fmt.Errorf("sync transaction index dir after pending expiry clear: %w", err)
	}
	return nil
}

func readTransactionIndexManifest(base string) (transactionIndexManifest, error) {
	var manifest transactionIndexManifest
	data, err := os.ReadFile(filepath.Join(base, transactionIndexManifestName))
	if err != nil {
		return manifest, err
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return manifest, fmt.Errorf("decode transaction index manifest: %w", err)
	}
	if manifest.Version != transactionIndexManifestVersion {
		return manifest, fmt.Errorf("transaction index manifest: unsupported version %d", manifest.Version)
	}
	return manifest, nil
}

func validateTransactionIndexManifest(manifest transactionIndexManifest) error {
	return validateTransactionIndexManifestContext(context.Background(), manifest)
}

func validateTransactionIndexManifestContext(ctx context.Context, manifest transactionIndexManifest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	expectedStart := manifest.TailBlock
	for _, run := range manifest.Runs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if run.StartBlock != expectedStart || run.EndBlock <= run.StartBlock {
			return fmt.Errorf("transaction index manifest: run range [%d,%d) does not continue at %d", run.StartBlock, run.EndBlock, expectedStart)
		}
		if filepath.Base(run.File) != run.File {
			return fmt.Errorf("transaction index manifest: invalid run filename %q", run.File)
		}
		expectedStart = run.EndBlock
	}
	return nil
}

func transactionIndexBaseCompactionLevel(blocks uint64) uint32 {
	if blocks == 0 {
		return 0
	}
	leaves := uint64(1) + (blocks-1)/TransactionIndexCompactionLeafBlocks
	return uint32(bits.Len64(leaves - 1))
}

func (s *TransactionIndexStore) Close() error {
	if s == nil {
		return nil
	}
	var errs []error
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, run := range s.runs {
		if err := run.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	s.runs = nil
	s.manifestRuns = nil
	return errors.Join(errs...)
}

func (s *TransactionIndexStore) Tail() uint64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tail
}

func (s *TransactionIndexStore) Coverage() uint64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.coverage
}

func (s *TransactionIndexStore) CoversBlock(number uint64) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return number >= s.tail && number < s.coverage
}

// ExpireTransactionIndexTail drops leading runs whose EndBlock <= targetTail
// and advances manifest.TailBlock. When all runs are dropped (or the manifest
// was absent), TailBlock advances directly to targetTail so Coverage == targetTail.
// A run that straddles targetTail is kept intact until targetTail reaches its EndBlock.
func ExpireTransactionIndexTail(ancientDir string, targetTail uint64) (newTail uint64, removed int, err error) {
	var changed bool
	newTail, removed, changed, err = expireTransactionIndexTail(ancientDir, targetTail)
	if err == nil && !changed && newTail > 0 {
		// Retry after a post-rename directory sync failure sees targetTail <=
		// manifest.TailBlock (changed == false). Complete the manifest and
		// ancient-root directory sync barriers before reporting success.
		base := filepath.Join(ancientDir, transactionIndexDirectoryName)
		if syncErr := atomicRenameSyncDir(base); syncErr != nil {
			return newTail, removed, syncErr
		}
		if syncErr := v2ReconcileSyncDir(filepath.Clean(ancientDir)); syncErr != nil {
			return newTail, removed, syncErr
		}
	}
	return newTail, removed, err
}

func expireTransactionIndexTail(ancientDir string, targetTail uint64) (newTail uint64, removed int, changed bool, err error) {
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) {
		if targetTail == 0 {
			return 0, 0, false, nil
		}
		manifest = transactionIndexManifest{
			Version:   transactionIndexManifestVersion,
			TailBlock: targetTail,
		}
		if err := writeTransactionIndexManifest(base, manifest); err != nil {
			return 0, 0, false, err
		}
		return targetTail, 0, true, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	if err := validateTransactionIndexManifest(manifest); err != nil {
		return 0, 0, false, err
	}
	if targetTail <= manifest.TailBlock {
		return manifest.TailBlock, 0, false, nil
	}
	drop := 0
	for drop < len(manifest.Runs) && manifest.Runs[drop].EndBlock <= targetTail {
		drop++
	}
	remaining := append([]transactionIndexManifestRun(nil), manifest.Runs[drop:]...)
	if len(remaining) > 0 {
		newTail = remaining[0].StartBlock
	} else {
		newTail = targetTail
	}
	if newTail == manifest.TailBlock && drop == 0 {
		return manifest.TailBlock, 0, false, nil
	}
	manifest.TailBlock = newTail
	manifest.Runs = remaining
	if err := writeTransactionIndexManifest(base, manifest); err != nil {
		return 0, 0, false, err
	}
	return newTail, drop, true, nil
}

func (s *TransactionIndexStore) Candidates(hash [32]byte) ([]uint64, error) {
	return s.CandidatesSince(hash, 0)
}

// CandidatesSince returns truncated-fingerprint matches from runs overlapping
// [minBlock, coverage). Runs are validated on open to be contiguous and sorted
// ascending by block range, so iteration stops at the first run whose EndBlock
// is <= minBlock without touching older historical runs on disk.
func (s *TransactionIndexStore) CandidatesSince(hash [32]byte, minBlock uint64) ([]uint64, error) {
	if s == nil {
		return nil, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errClosed
	}
	var candidates []uint64
	for i := len(s.runs) - 1; i >= 0; i-- {
		if s.runs[i].EndBlock() <= minBlock {
			break
		}
		found, err := s.runs[i].Candidates(hash)
		if err != nil {
			return nil, err
		}
		for _, location := range found {
			block := transactionIndexLocationBlock(location)
			if !s.runs[i].CoversBlock(block) {
				return nil, fmt.Errorf("transaction index run %q returned block %d outside [%d,%d)", s.runs[i].Path(), block, s.runs[i].StartBlock(), s.runs[i].EndBlock())
			}
			if block >= minBlock {
				candidates = append(candidates, location)
			}
		}
	}
	return candidates, nil
}
