package snapshots

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

const (
	snapshotFetchMetadataLimit       = 16 << 20
	snapshotFetchDefaultConcurrency  = 4
	snapshotFetchMaxConcurrencyLimit = 64

	defaultFetchFullBlockWindow    = 262_144
	defaultFetchMinimalBlockWindow = 65_536
)

// FetchProfile selects which immutable segment families a remote snapshot fetch
// downloads, mirroring Erigon 3.5 OtterSync mode-aware downloads.
type FetchProfile string

const (
	FetchProfileAll     FetchProfile = "all"
	FetchProfileArchive FetchProfile = "archive"
	FetchProfileBlocks  FetchProfile = "blocks"
	FetchProfileFull    FetchProfile = "full"
	FetchProfileMinimal FetchProfile = "minimal"
	FetchProfileLatest  FetchProfile = "latest"
)

// NormalizeFetchProfile validates and normalizes a snapshot fetch profile.
// An empty value defaults to FetchProfileAll.
func NormalizeFetchProfile(raw string) (FetchProfile, error) {
	switch FetchProfile(strings.ToLower(strings.TrimSpace(raw))) {
	case "", FetchProfileAll:
		return FetchProfileAll, nil
	case FetchProfileArchive:
		return FetchProfileArchive, nil
	case FetchProfileBlocks:
		return FetchProfileBlocks, nil
	case FetchProfileFull:
		return FetchProfileFull, nil
	case FetchProfileMinimal:
		return FetchProfileMinimal, nil
	case FetchProfileLatest:
		return FetchProfileLatest, nil
	default:
		return "", fmt.Errorf("snapshots: unknown fetch profile %q (expected all|full|blocks|minimal|archive|latest)", raw)
	}
}

func isLatestSegmentRef(ref SegmentRef) bool {
	if ref.Kind == SegmentLatest {
		return true
	}
	switch ref.Dataset {
	case SegmentDatasetAccountLatest,
		SegmentDatasetKVLatest,
		SegmentDatasetKVGeneration,
		SegmentDatasetCode,
		SegmentDatasetCommitmentHead,
		SegmentDatasetExecutionCheckpoint,
		SegmentDatasetCommitmentRoot,
		SegmentDatasetCommitmentCheckpoint:
		return true
	default:
		return false
	}
}

func isChainFreezerFamilyRef(ref SegmentRef) bool {
	switch ref.Kind {
	case SegmentChainFreezer, SegmentChainIndex, SegmentChainFreezerAccessor:
		return true
	default:
		return false
	}
}

// SelectManifestSegmentsForProfile partitions manifest.Segments into the subset
// required by profile (and optional rolling blockWindow for full/minimal) and
// the segments skipped to avoid unnecessary bandwidth and disk usage.
func SelectManifestSegmentsForProfile(manifest *Manifest, profile FetchProfile, blockWindow uint64) (selected []SegmentRef, skipped []SegmentRef, err error) {
	if manifest == nil {
		return nil, nil, errors.New("snapshots: nil manifest")
	}
	norm, err := NormalizeFetchProfile(string(profile))
	if err != nil {
		return nil, nil, err
	}
	switch norm {
	case FetchProfileAll, FetchProfileArchive:
		return append([]SegmentRef(nil), manifest.Segments...), nil, nil
	}

	var minKeepBlock uint64
	if norm == FetchProfileFull || norm == FetchProfileMinimal {
		window := blockWindow
		if window == 0 {
			if norm == FetchProfileMinimal {
				window = defaultFetchMinimalBlockWindow
			} else {
				window = defaultFetchFullBlockWindow
			}
		}
		var maxChainBlock uint64
		for _, ref := range manifest.Segments {
			if ref.Kind == SegmentChainFreezer && ref.ToTxNum > maxChainBlock {
				maxChainBlock = ref.ToTxNum
			}
		}
		if maxChainBlock >= window {
			minKeepBlock = maxChainBlock - window
		}
	}

	for _, ref := range manifest.Segments {
		keep := false
		switch norm {
		case FetchProfileLatest:
			keep = isLatestSegmentRef(ref)
		case FetchProfileBlocks:
			keep = isLatestSegmentRef(ref) || isChainFreezerFamilyRef(ref)
		case FetchProfileFull, FetchProfileMinimal:
			if isLatestSegmentRef(ref) {
				keep = true
			} else if isChainFreezerFamilyRef(ref) {
				// Always keep genesis #0 segment and any segment overlapping the rolling window.
				keep = ref.FromTxNum == 0 || ref.ToTxNum >= minKeepBlock
			}
		}
		if keep {
			selected = append(selected, ref)
		} else {
			skipped = append(skipped, ref)
		}
	}
	return selected, skipped, nil
}

type FetchRemoteSnapshotOptions struct {
	BaseURL                string
	Dir                    string
	Expected               ChainIdentity
	TrustedKeys            []ed25519.PublicKey
	HTTPClient             *http.Client
	CheckRetired           bool
	MaxConcurrentDownloads int
	Profile                FetchProfile
	BlockWindow            uint64
}

type FetchRemoteSnapshotResult struct {
	Catalog                *SnapshotCatalog
	Verification           ManifestVerificationReport
	FilesDownloaded        int
	BytesDownloaded        uint64
	SegmentsAlreadyPresent int
	SegmentsSkipped        int
	BytesSkipped           uint64
}

// ValidateRemoteSnapshotBaseURL applies the same URL rules used by the remote
// fetcher before callers perform local side effects such as resetting a target
// snapshot directory.
func ValidateRemoteSnapshotBaseURL(baseURL string) error {
	_, err := snapshotRemoteURL(baseURL, SnapshotCatalogFile)
	return err
}

// ValidateRemoteSnapshotFetchConcurrency applies the same bounded worker-count
// rules used by FetchRemoteSnapshot before callers perform local side effects.
func ValidateRemoteSnapshotFetchConcurrency(concurrency int) error {
	_, err := normaliseSnapshotFetchConcurrency(concurrency)
	return err
}

// FetchRemoteSnapshot downloads a signed snapshot catalog, its manifest, and
// every active segment referenced by the verified manifest. The manifest's
// segment paths are not trusted until the catalog signature and manifest
// checksum have both passed.
func FetchRemoteSnapshot(ctx context.Context, opts FetchRemoteSnapshotOptions) (*FetchRemoteSnapshotResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	baseURL := strings.TrimSpace(opts.BaseURL)
	if baseURL == "" {
		return nil, errors.New("snapshots: remote snapshot base URL is required")
	}
	if strings.TrimSpace(opts.Dir) == "" {
		return nil, errors.New("snapshots: snapshot directory is required")
	}
	canonRoot, err := resolveSnapshotRootStrict(opts.Dir)
	if err != nil {
		return nil, err
	}
	client := opts.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	if err := os.MkdirAll(canonRoot, 0o755); err != nil {
		return nil, err
	}
	canonRoot, err = resolveSnapshotRootStrict(canonRoot)
	if err != nil {
		return nil, err
	}
	result := &FetchRemoteSnapshotResult{}

	catalogURL, err := snapshotRemoteURL(baseURL, SnapshotCatalogFile)
	if err != nil {
		return nil, err
	}
	catalogBytes, err := fetchSnapshotMetadata(ctx, client, catalogURL)
	if err != nil {
		return nil, err
	}
	result.BytesDownloaded += uint64(len(catalogBytes))
	result.FilesDownloaded++
	catalog, err := decodeAndVerifyFetchedCatalog(catalogBytes, opts.Expected, opts.TrustedKeys)
	if err != nil {
		return nil, err
	}

	manifestURL, err := snapshotRemoteURL(baseURL, catalog.ManifestPath)
	if err != nil {
		return nil, err
	}
	manifestBytes, err := fetchSnapshotMetadata(ctx, client, manifestURL)
	if err != nil {
		return nil, err
	}
	result.BytesDownloaded += uint64(len(manifestBytes))
	result.FilesDownloaded++
	manifest, err := decodeAndVerifyFetchedManifest(manifestBytes, catalog, opts.Expected)
	if err != nil {
		return nil, err
	}
	profile, err := NormalizeFetchProfile(string(opts.Profile))
	if err != nil {
		return nil, err
	}
	selectedRefs, skippedRefs, err := SelectManifestSegmentsForProfile(manifest, profile, opts.BlockWindow)
	if err != nil {
		return nil, err
	}
	for _, ref := range skippedRefs {
		result.SegmentsSkipped++
		result.BytesSkipped += ref.Size
	}
	if len(skippedRefs) > 0 && historyStagingColdRetentionActive(canonRoot) {
		return nil, fmt.Errorf("snapshots: refusing to install partial fetch profile %q (%d skipped segments) into staging-bound snapshot directory", profile, len(skippedRefs))
	}
	refs := append([]SegmentRef(nil), selectedRefs...)
	if opts.CheckRetired && len(skippedRefs) == 0 {
		refs = append(refs, manifest.Retired...)
	}
	pending := newFetchOutputProtectionScope(canonRoot)
	defer pending.Release()
	pending.PinRefs(refs...)
	files, alreadyPresent, bytes, err := fetchSnapshotSegments(ctx, client, baseURL, canonRoot, refs, opts.MaxConcurrentDownloads, pending)
	if err != nil {
		return nil, err
	}
	result.FilesDownloaded += files
	result.SegmentsAlreadyPresent = alreadyPresent
	result.BytesDownloaded += bytes

	verifyOpts := VerifyManifestOptions{
		Context:           ctx,
		ExpectedChain:     &opts.Expected,
		CheckRetired:      opts.CheckRetired && len(skippedRefs) == 0,
		RequireRegistered: true,
		RequireChecksums:  true,
	}
	var report *ManifestVerificationReport
	if len(skippedRefs) == 0 {
		report, err = VerifyLoadedManifestFiles(canonRoot, manifest, verifyOpts)
		if err != nil {
			return nil, err
		}
	} else {
		report = &ManifestVerificationReport{}
		for _, ref := range selectedRefs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := verifyManifestSegmentRef(canonRoot, ref, verifyOpts); err != nil {
				return nil, err
			}
			report.ActiveSegments++
		}
	}

	// Coordinate with any active history staging binding before touching the
	// mutable production manifest, preserving staging publication -> bound.mu ->
	// manifestPublicationMu lock ordering.
	var stagingBinding *historyStagingRetentionBinding
	if bound, present := historyStagingRetentionFor(canonRoot); present {
		releasePublication, err := bound.publication.acquireWrite(ctx)
		if err != nil {
			return nil, err
		}
		defer releasePublication()
		bound.mu.Lock()
		defer bound.mu.Unlock()
		if !bound.ready {
			return nil, errors.New("snapshots: history staging cold dependencies not reconciled")
		}
		stagingBinding = bound
	}

	// Publish the immutable manifest object before the mutable root view,
	// reconcile staging cold dependencies atomically under manifestPublicationMu
	// so no uncoordinated local publisher can interleave before rebind, and
	// publish the signed catalog last.
	err = func() error {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()
		if stagingBinding == nil && historyStagingColdRetentionActive(canonRoot) {
			return errors.New("snapshots: history staging cold binding registered concurrently during remote fetch")
		}
		prior, priorErr := loadProductionManifestReadOnly(canonRoot)
		if priorErr != nil && !os.IsNotExist(priorErr) {
			return priorErr
		}
		if os.IsNotExist(priorErr) {
			prior = nil
		}
		if prior != nil && stagingBinding == nil && !historyStagingColdRetentionActive(canonRoot) && manifest.Generation < prior.Generation {
			return fmt.Errorf("snapshots: refusing to regress production manifest generation from %d to %d", prior.Generation, manifest.Generation)
		}
		if stagingBinding != nil || historyStagingColdRetentionActive(canonRoot) {
			if len(skippedRefs) > 0 {
				return fmt.Errorf("snapshots: refusing to install partial fetch profile %q (%d skipped segments) into staging-bound snapshot directory", profile, len(skippedRefs))
			}
			if err := validateRemoteManifestStagingCompatibility(ctx, canonRoot, prior, manifest, stagingBinding); err != nil {
				return err
			}
		}
		guard, guardErr := verifyAndSyncPhysicalSegmentRefsWithGuard(opts.Dir, refs, nil)
		if guardErr != nil {
			return guardErr
		}
		if guard.canonRoot != canonRoot {
			return fmt.Errorf("%w: snapshot root %q retargeted during fetch (%q -> %q)", errPendingOutputPhysicalCheck, opts.Dir, canonRoot, guard.canonRoot)
		}
		if catalog.ManifestPath != ManifestFile {
			if err := guard.revalidate(); err != nil {
				return err
			}
			if err := publishImmutableSnapshotManifestWithGuard(canonRoot, catalog.ManifestPath, manifestBytes, guard); err != nil {
				return err
			}
		}
		prevStagingReady := false
		if stagingBinding != nil {
			prevStagingReady = stagingBinding.ready
			stagingBinding.setReadyLocked(false)
		}
		rootManifest := manifest
		rootManifestBytes := manifestBytes
		if len(skippedRefs) > 0 && catalog.ManifestPath != ManifestFile {
			scoped := cloneManifest(manifest)
			scoped.Segments = append([]SegmentRef(nil), selectedRefs...)
			sortSegments(scoped.Segments)
			if profile == FetchProfileFull || profile == FetchProfileMinimal || profile == FetchProfileBlocks || profile == FetchProfileLatest {
				scoped.VisibleTxStart = 0
				scoped.VisibleTxEnd = 0
				scoped.Retired = nil
				scoped.Progress = progressFromRefs(scoped.Segments, 0)
			}
			encodedScoped, mErr := json.MarshalIndent(scoped, "", "  ")
			if mErr != nil {
				return mErr
			}
			rootManifest = scoped
			rootManifestBytes = append(encodedScoped, '\n')
		}
		if err := writeManifestBytesWithSyncAndGuard(opts.Dir, rootManifestBytes, syncSnapshotDir, guard); err != nil {
			if stagingBinding != nil && prevStagingReady && !isManifestPostRenameSyncError(err) {
				stagingBinding.setReadyLocked(prevStagingReady)
			}
			return err
		}
		rememberPublishedManifest(rootManifestBytes, rootManifest)
		if stagingBinding != nil {
			if err := reconcileHistoryStagingColdDependencies(ctx, canonRoot, manifest, stagingBinding.manager); err != nil {
				return fmt.Errorf("snapshots: remote manifest published but staging cold rebind pending: %w", err)
			}
			ready, isoErr := stagingBinding.verifyReadyForManifest(ctx, manifest)
			if isoErr != nil || !ready {
				stagingBinding.setReadyLocked(false)
				if isoErr != nil {
					return fmt.Errorf("snapshots: remote manifest failed staging readiness verification: %w", isoErr)
				}
				return errors.New("snapshots: remote manifest lost reset cold isolation")
			}
			stagingBinding.setReadyLocked(true)
		}
		if err := guard.revalidate(); err != nil {
			return err
		}
		return writeSnapshotBytesAtomicWithGuard(canonRoot, SnapshotCatalogFile, catalogBytes, guard)
	}()
	if err != nil {
		return nil, err
	}

	result.Catalog = catalog
	result.Verification = *report
	return result, nil
}

// VerifySignedSnapshotCatalogProfile verifies a local signed snapshot catalog,
// its manifest signature/checksum, and the subset of active segments selected
// by profile (and optional rolling blockWindow). When profile is all/snap/archive,
// this performs full manifest verification identical to VerifySignedSnapshotCatalog.
func VerifySignedSnapshotCatalogProfile(dir string, expected ChainIdentity, trustedKeys []ed25519.PublicKey, profile FetchProfile, blockWindow uint64) (*SnapshotCatalog, *ManifestVerificationReport, error) {
	catalog, _, report, err := VerifySignedSnapshotCatalogManifestProfile(dir, expected, trustedKeys, profile, blockWindow)
	return catalog, report, err
}

// VerifySignedSnapshotCatalogManifestProfile verifies a local signed snapshot
// catalog, its manifest signature/checksum, and the subset of active segments
// selected by profile (and optional rolling blockWindow), returning a cloned
// manifest scoped to the verified active segments for downstream restore.
func VerifySignedSnapshotCatalogManifestProfile(dir string, expected ChainIdentity, trustedKeys []ed25519.PublicKey, profile FetchProfile, blockWindow uint64) (*SnapshotCatalog, *Manifest, *ManifestVerificationReport, error) {
	norm, err := NormalizeFetchProfile(string(profile))
	if err != nil {
		return nil, nil, nil, err
	}
	if norm == FetchProfileAll || norm == FetchProfileArchive {
		return VerifySignedSnapshotCatalogManifest(dir, expected, trustedKeys)
	}
	catalogBytes, err := os.ReadFile(filepath.Join(dir, SnapshotCatalogFile))
	if err != nil {
		return nil, nil, nil, err
	}
	catalog, err := decodeAndVerifyFetchedCatalog(catalogBytes, expected, trustedKeys)
	if err != nil {
		return nil, nil, nil, err
	}
	manifestBytes, err := os.ReadFile(filepath.Join(dir, catalog.ManifestPath))
	if err != nil {
		return nil, nil, nil, err
	}
	manifest, err := decodeAndVerifyFetchedManifest(manifestBytes, catalog, expected)
	if err != nil {
		return nil, nil, nil, err
	}
	selectedRefs, _, err := SelectManifestSegmentsForProfile(manifest, norm, blockWindow)
	if err != nil {
		return nil, nil, nil, err
	}
	verifyOpts := VerifyManifestOptions{
		ExpectedChain:     &expected,
		RequireRegistered: true,
		RequireChecksums:  true,
	}
	report := &ManifestVerificationReport{}
	for _, ref := range selectedRefs {
		if err := verifyManifestSegmentRef(dir, ref, verifyOpts); err != nil {
			return nil, nil, nil, err
		}
		report.ActiveSegments++
	}
	scoped := cloneManifest(manifest)
	scoped.Segments = append([]SegmentRef(nil), selectedRefs...)
	sortSegments(scoped.Segments)
	if norm == FetchProfileFull || norm == FetchProfileMinimal || norm == FetchProfileBlocks {
		scoped.VisibleTxStart = 0
		scoped.VisibleTxEnd = 0
		scoped.Retired = nil
		scoped.Progress = progressFromRefs(scoped.Segments, 0)
	}
	return catalog, scoped, report, nil
}

func decodeAndVerifyFetchedCatalog(data []byte, expected ChainIdentity, trustedKeys []ed25519.PublicKey) (*SnapshotCatalog, error) {
	var catalog SnapshotCatalog
	if err := json.Unmarshal(data, &catalog); err != nil {
		return nil, err
	}
	normalizeSnapshotCatalog(&catalog)
	if err := catalog.Validate(); err != nil {
		return nil, err
	}
	if err := catalog.ValidateChainIdentity(expected); err != nil {
		return nil, err
	}
	if err := catalog.VerifySignature(trustedKeys); err != nil {
		return nil, err
	}
	return &catalog, nil
}

func decodeAndVerifyFetchedManifest(data []byte, catalog *SnapshotCatalog, expected ChainIdentity) (*Manifest, error) {
	if catalog == nil {
		return nil, errors.New("snapshots: nil snapshot catalog")
	}
	gotChecksum := checksumBytes(data)
	if !strings.EqualFold(gotChecksum, catalog.ManifestChecksum) {
		return nil, fmt.Errorf("snapshots: catalog manifest checksum %s, got %s", catalog.ManifestChecksum, gotChecksum)
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, err
	}
	normalizeManifest(&manifest)
	sortSegments(manifest.Segments)
	sortSegments(manifest.Retired)
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	if err := manifest.ValidateProduction(); err != nil {
		return nil, err
	}
	if err := manifest.ValidateChainIdentity(expected); err != nil {
		return nil, err
	}
	if manifest.VisibleTxStart != catalog.VisibleTxStart || manifest.VisibleTxEnd != catalog.VisibleTxEnd {
		return nil, fmt.Errorf("snapshots: catalog visible range [%d,%d], manifest range [%d,%d]",
			catalog.VisibleTxStart, catalog.VisibleTxEnd, manifest.VisibleTxStart, manifest.VisibleTxEnd)
	}
	return &manifest, nil
}

func fetchSnapshotMetadata(ctx context.Context, client *http.Client, fileURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("snapshots: GET %s: %s", fileURL, resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, snapshotFetchMetadataLimit+1))
	if err != nil {
		return nil, err
	}
	if len(data) > snapshotFetchMetadataLimit {
		return nil, fmt.Errorf("snapshots: metadata %s exceeds %d bytes", fileURL, snapshotFetchMetadataLimit)
	}
	return data, nil
}

type fetchSnapshotSegmentResult struct {
	downloaded bool
	bytes      uint64
	err        error
}

func fetchSnapshotSegments(ctx context.Context, client *http.Client, baseURL, dir string, refs []SegmentRef, concurrency int, ownerScope *pendingOutputScope) (int, int, uint64, error) {
	workers, err := normaliseSnapshotFetchConcurrency(concurrency)
	if err != nil {
		return 0, 0, 0, err
	}
	uniqueRefs := uniqueSnapshotSegmentRefs(refs)
	if len(uniqueRefs) == 0 {
		return 0, 0, 0, nil
	}
	if workers > len(uniqueRefs) {
		workers = len(uniqueRefs)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan SegmentRef)
	results := make(chan fetchSnapshotSegmentResult, len(uniqueRefs))
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ref := range jobs {
				downloaded, bytes, err := fetchSnapshotSegmentWithScope(ctx, client, baseURL, dir, ref, ownerScope)
				results <- fetchSnapshotSegmentResult{downloaded: downloaded, bytes: bytes, err: err}
				if err != nil {
					cancel()
					return
				}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, ref := range uniqueRefs {
			select {
			case <-ctx.Done():
				return
			case jobs <- ref:
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	var files int
	var alreadyPresent int
	var bytes uint64
	var firstErr error
	for result := range results {
		if result.err != nil && firstErr == nil {
			firstErr = result.err
			cancel()
			continue
		}
		if result.err == nil {
			if result.downloaded {
				files++
				bytes += result.bytes
			} else {
				alreadyPresent++
			}
		}
	}
	if firstErr != nil {
		return 0, 0, 0, firstErr
	}
	return files, alreadyPresent, bytes, nil
}

func uniqueSnapshotSegmentRefs(refs []SegmentRef) []SegmentRef {
	out := make([]SegmentRef, 0, len(refs))
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if _, ok := seen[ref.Path]; ok {
			continue
		}
		seen[ref.Path] = struct{}{}
		out = append(out, ref)
	}
	return out
}

func normaliseSnapshotFetchConcurrency(concurrency int) (int, error) {
	if concurrency < 0 {
		return 0, fmt.Errorf("snapshots: fetch concurrency %d must be non-negative", concurrency)
	}
	if concurrency == 0 {
		return snapshotFetchDefaultConcurrency, nil
	}
	if concurrency > snapshotFetchMaxConcurrencyLimit {
		return 0, fmt.Errorf("snapshots: fetch concurrency %d exceeds maximum %d", concurrency, snapshotFetchMaxConcurrencyLimit)
	}
	return concurrency, nil
}

var snapshotFetchDestLocks struct {
	mu    sync.Mutex
	locks map[string]*snapshotFetchDestLock
}

type snapshotFetchDestLock struct {
	sem  chan struct{}
	refs int
}

var testBeforeFetchDestLockWaitHook func(abs string)

// acquireSnapshotFetchDestLock serializes concurrent downloads and resumable
// .part file ownership for a single destination path so two fetches cannot open
// the same .part inode and truncate an already-promoted immutable file.
// Strictly ordered BEFORE manifestPublicationMu.
func acquireSnapshotFetchDestLock(ctx context.Context, abs string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := canonicalSnapshotPath(abs)
	snapshotFetchDestLocks.mu.Lock()
	if snapshotFetchDestLocks.locks == nil {
		snapshotFetchDestLocks.locks = make(map[string]*snapshotFetchDestLock)
	}
	entry := snapshotFetchDestLocks.locks[key]
	if entry == nil {
		entry = &snapshotFetchDestLock{sem: make(chan struct{}, 1)}
		snapshotFetchDestLocks.locks[key] = entry
	}
	entry.refs++
	snapshotFetchDestLocks.mu.Unlock()

	releaseRef := func() {
		snapshotFetchDestLocks.mu.Lock()
		entry.refs--
		if entry.refs == 0 && snapshotFetchDestLocks.locks[key] == entry {
			delete(snapshotFetchDestLocks.locks, key)
		}
		snapshotFetchDestLocks.mu.Unlock()
	}

	if hook := testBeforeFetchDestLockWaitHook; hook != nil {
		hook(key)
	}
	select {
	case entry.sem <- struct{}{}:
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			<-entry.sem
			releaseRef()
		})
	}, nil
}

func fetchSnapshotSegment(ctx context.Context, client *http.Client, baseURL, dir string, ref SegmentRef) (bool, uint64, error) {
	return fetchSnapshotSegmentWithScope(ctx, client, baseURL, dir, ref, nil)
}

func fetchSnapshotSegmentWithScope(ctx context.Context, client *http.Client, baseURL, dir string, ref SegmentRef, ownerScope *pendingOutputScope) (bool, uint64, error) {
	if err := validateSegmentRef(ref); err != nil {
		return false, 0, err
	}
	if strings.TrimSpace(ref.Checksum) == "" {
		return false, 0, fmt.Errorf("snapshots: segment %q missing required checksum", ref.Path)
	}
	fileURL, err := snapshotRemoteURL(baseURL, ref.Path)
	if err != nil {
		return false, 0, err
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return false, 0, err
	}
	normRel, _, lockedPhys, err := resolveValidatedSnapshotPath(canonRoot, ref.Path)
	if err != nil {
		return false, 0, err
	}
	releaseDest, err := acquireSnapshotFetchDestLock(ctx, lockedPhys)
	if err != nil {
		return false, 0, err
	}
	defer releaseDest()

	verifyLockedDest := func() error {
		_, _, curPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, normRel)
		if pathErr != nil {
			return pathErr
		}
		if curPhys != lockedPhys {
			return fmt.Errorf("snapshots: destination %q physical target changed from %q to %q during fetch", normRel, lockedPhys, curPhys)
		}
		return nil
	}
	if err := verifyLockedDest(); err != nil {
		return false, 0, err
	}
	// Recheck destination after acquiring exclusive per-destination ownership:
	// reuse identical-byte files (re-syncing ancestry), or reject conflicting
	// protected immutable files BEFORE issuing HTTP requests or touching .part.
	alreadyPresent, err := checkImmutableDestinationAvailableWithExpectedPhys(canonRoot, normRel, ref.Size, ref.Checksum, ownerScope, lockedPhys)
	if err != nil {
		return false, 0, err
	}
	if alreadyPresent {
		if f, sErr := os.Open(lockedPhys); sErr == nil {
			syncErr := f.Sync()
			_ = f.Close()
			if syncErr != nil {
				return false, 0, syncErr
			}
		}
		return false, 0, nil
	}
	if err := os.MkdirAll(filepath.Dir(lockedPhys), 0o755); err != nil {
		return false, 0, err
	}
	if err := verifyLockedDest(); err != nil {
		return false, 0, err
	}
	ref.Path = normRel
	if ref.Size == 0 {
		return fetchSnapshotSegmentFresh(ctx, client, fileURL, canonRoot, lockedPhys, ref, ownerScope)
	}
	return fetchSnapshotSegmentResumable(ctx, client, fileURL, canonRoot, lockedPhys, ref, ownerScope)
}

// fetchSnapshotSegmentFresh keeps the legacy full-download flow for the rare
// manifest entries without a known size. Production manifests carry a size and
// use the resumable path below.
func fetchSnapshotSegmentFresh(ctx context.Context, client *http.Client, fileURL, dir, abs string, ref SegmentRef, ownerScope *pendingOutputScope) (bool, uint64, error) {
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return false, 0, err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, nil)
	if err != nil {
		_ = tmp.Close()
		return false, 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		_ = tmp.Close()
		return false, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_ = tmp.Close()
		return false, 0, fmt.Errorf("snapshots: GET %s: %s", fileURL, resp.Status)
	}
	if ref.Size != 0 && resp.ContentLength >= 0 && uint64(resp.ContentLength) != ref.Size {
		_ = tmp.Close()
		return false, 0, fmt.Errorf("snapshots: segment %q content length %d, want %d", ref.Path, resp.ContentLength, ref.Size)
	}

	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, hash), resp.Body)
	if err != nil {
		_ = tmp.Close()
		return false, 0, err
	}
	if ref.Size != 0 && uint64(n) != ref.Size {
		_ = tmp.Close()
		return false, 0, fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, n, ref.Size)
	}
	gotChecksum := "sha256:" + hex.EncodeToString(hash.Sum(nil))
	if !strings.EqualFold(gotChecksum, ref.Checksum) {
		_ = tmp.Close()
		return false, 0, fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, gotChecksum, ref.Checksum)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return false, 0, err
	}
	fdInfo, statErr := tmp.Stat()
	if statErr != nil {
		_ = tmp.Close()
		return false, 0, statErr
	}
	pathInfo, lstatErr := os.Lstat(tmpName)
	if lstatErr != nil || !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		_ = tmp.Close()
		return false, 0, fmt.Errorf("snapshots: staged download temp file %q changed identity before install", tmpName)
	}
	if err := tmp.Close(); err != nil {
		return false, 0, err
	}
	if outcome, err := installImmutableSnapshotFileWithAuth(dir, ref.Path, tmpName, uint64(n), gotChecksum, ownerScope, abs, nil); err != nil {
		if outcome.SrcConsumed {
			cleanup = false
		}
		return false, 0, err
	}
	cleanup = false
	return true, uint64(n), nil
}

// fetchSnapshotSegmentResumable persists incomplete bytes in a checksum-bound
// partial file. A changed remote catalog receives a distinct partial path, so
// stale bytes can never be appended to a different signed segment revision.
func fetchSnapshotSegmentResumable(ctx context.Context, client *http.Client, fileURL, dir, abs string, ref SegmentRef, ownerScope *pendingOutputScope) (bool, uint64, error) {
	partialPath := snapshotSegmentPartialPath(abs, ref.Checksum)
	partial, offset, checksum, err := openSnapshotSegmentPartial(partialPath, ref.Size)
	if err != nil {
		return false, 0, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = partial.Close()
		}
	}()

	if offset == ref.Size {
		if snapshotSegmentChecksumMatches(checksum, ref.Checksum) {
			if err := promoteSnapshotSegmentPartial(partial, dir, ref.Path, partialPath, abs, ref.Size, ref.Checksum, ownerScope); err != nil {
				return false, 0, err
			}
			closed = true
			return false, 0, nil
		}
		if err := resetSnapshotSegmentPartial(partial); err != nil {
			return false, 0, err
		}
		checksum.Reset()
		offset = 0
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, nil)
	if err != nil {
		return false, 0, err
	}
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, 0, err
	}
	defer resp.Body.Close()

	if offset > 0 && resp.StatusCode == http.StatusOK {
		// Some static HTTP servers do not support Range. Reset only after the
		// server has accepted the request, then verify the full response below.
		if err := resetSnapshotSegmentPartial(partial); err != nil {
			return false, 0, err
		}
		checksum.Reset()
		offset = 0
	}
	switch {
	case offset == 0 && resp.StatusCode == http.StatusOK:
	case offset > 0 && resp.StatusCode == http.StatusPartialContent:
		if err := validateSnapshotRangeResponse(resp.Header.Get("Content-Range"), offset, ref.Size); err != nil {
			return false, 0, err
		}
	default:
		return false, 0, fmt.Errorf("snapshots: GET %s: %s", fileURL, resp.Status)
	}

	remaining := ref.Size - offset
	if resp.ContentLength >= 0 && uint64(resp.ContentLength) != remaining {
		return false, 0, fmt.Errorf("snapshots: segment %q content length %d, want %d", ref.Path, resp.ContentLength, remaining)
	}
	limited := &snapshotFetchLimitReader{r: resp.Body, remaining: remaining}
	n, err := io.Copy(io.MultiWriter(partial, checksum), limited)
	if err != nil {
		return false, 0, err
	}
	if limited.remaining != 0 {
		return false, 0, fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, offset+uint64(n), ref.Size)
	}
	if err := ensureSnapshotFetchBodyExhausted(resp.Body); err != nil {
		return false, 0, fmt.Errorf("snapshots: segment %q response exceeds expected size %d: %w", ref.Path, remaining, err)
	}
	if !snapshotSegmentChecksumMatches(checksum, ref.Checksum) {
		_ = partial.Close()
		closed = true
		_ = os.Remove(partialPath)
		return false, 0, fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, snapshotSegmentChecksum(checksum), ref.Checksum)
	}
	if err := promoteSnapshotSegmentPartial(partial, dir, ref.Path, partialPath, abs, ref.Size, ref.Checksum, ownerScope); err != nil {
		return false, 0, err
	}
	closed = true
	return true, uint64(n), nil
}

type snapshotFetchLimitReader struct {
	r         io.Reader
	remaining uint64
}

func (r *snapshotFetchLimitReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if uint64(len(p)) > r.remaining {
		p = p[:int(r.remaining)]
	}
	n, err := r.r.Read(p)
	if n > 0 {
		r.remaining -= uint64(n)
	}
	return n, err
}

func ensureSnapshotFetchBodyExhausted(body io.Reader) error {
	var extra [1]byte
	for {
		n, err := body.Read(extra[:])
		if n > 0 {
			return errors.New("unexpected extra response byte")
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func snapshotSegmentPartialPath(abs, checksum string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(checksum))))
	return filepath.Join(filepath.Dir(abs), "."+filepath.Base(abs)+"."+hex.EncodeToString(sum[:])+".part")
}

func openSnapshotSegmentPartial(path string, expectedSize uint64) (*os.File, uint64, hash.Hash, error) {
	if info, err := os.Lstat(path); err != nil {
		if !os.IsNotExist(err) {
			return nil, 0, nil, err
		}
	} else if !info.Mode().IsRegular() {
		return nil, 0, nil, fmt.Errorf("snapshots: partial segment %q is not a regular file", path)
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, 0, nil, err
	}
	closeWithError := func(err error) (*os.File, uint64, hash.Hash, error) {
		_ = file.Close()
		return nil, 0, nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return closeWithError(err)
	}
	if !info.Mode().IsRegular() {
		return closeWithError(fmt.Errorf("snapshots: partial segment %q is not a regular file", path))
	}
	pathInfo, lstatErr := os.Lstat(path)
	if lstatErr != nil || !pathInfo.Mode().IsRegular() || !os.SameFile(info, pathInfo) {
		return closeWithError(fmt.Errorf("snapshots: partial segment %q changed identity during open", path))
	}
	offset := uint64(info.Size())
	if offset > expectedSize {
		if err := resetSnapshotSegmentPartial(file); err != nil {
			return closeWithError(err)
		}
		offset = 0
	}
	checksum := sha256.New()
	if offset > 0 {
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return closeWithError(err)
		}
		if _, err := io.Copy(checksum, file); err != nil {
			return closeWithError(err)
		}
	}
	if _, err := file.Seek(int64(offset), io.SeekStart); err != nil {
		return closeWithError(err)
	}
	return file, offset, checksum, nil
}

func resetSnapshotSegmentPartial(file *os.File) error {
	if err := file.Truncate(0); err != nil {
		return err
	}
	_, err := file.Seek(0, io.SeekStart)
	return err
}

func promoteSnapshotSegmentPartial(file *os.File, dir, relPath, partialPath, expectedPhys string, size uint64, checksum string, ownerScope *pendingOutputScope) error {
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return err
	}
	normRel, _, curPhys, err := resolveValidatedSnapshotPath(canonRoot, relPath)
	if err != nil {
		return err
	}
	if expectedPhys != "" && curPhys != expectedPhys {
		return fmt.Errorf("snapshots: destination %q physical target changed from %q to %q before promotion", normRel, expectedPhys, curPhys)
	}
	if err := file.Sync(); err != nil {
		return err
	}
	fdInfo, err := file.Stat()
	if err != nil {
		return err
	}
	pathInfo, err := os.Lstat(partialPath)
	if err != nil {
		return err
	}
	if !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		return fmt.Errorf("snapshots: partial segment %q changed identity before promotion", partialPath)
	}
	if err := file.Close(); err != nil {
		return err
	}
	_, err = installImmutableSnapshotFileWithAuth(canonRoot, normRel, partialPath, size, checksum, ownerScope, expectedPhys, nil)
	return err
}

func snapshotSegmentChecksum(checksum hash.Hash) string {
	return "sha256:" + hex.EncodeToString(checksum.Sum(nil))
}

func snapshotSegmentChecksumMatches(checksum hash.Hash, expected string) bool {
	return strings.EqualFold(snapshotSegmentChecksum(checksum), expected)
}

func validateSnapshotRangeResponse(value string, offset, size uint64) error {
	parts := strings.Split(strings.TrimSpace(value), "/")
	if len(parts) != 2 || !strings.HasPrefix(parts[0], "bytes ") {
		return fmt.Errorf("snapshots: invalid Content-Range %q", value)
	}
	rangeParts := strings.Split(strings.TrimPrefix(parts[0], "bytes "), "-")
	if len(rangeParts) != 2 {
		return fmt.Errorf("snapshots: invalid Content-Range %q", value)
	}
	start, err := parseSnapshotRangeUint(rangeParts[0], value)
	if err != nil {
		return err
	}
	end, err := parseSnapshotRangeUint(rangeParts[1], value)
	if err != nil {
		return err
	}
	total, err := parseSnapshotRangeUint(parts[1], value)
	if err != nil {
		return err
	}
	if start != offset || end < start || total != size || end != size-1 {
		return fmt.Errorf("snapshots: Content-Range %q does not match requested bytes=%d- or size %d", value, offset, size)
	}
	return nil
}

func parseSnapshotRangeUint(value, contentRange string) (uint64, error) {
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("snapshots: invalid Content-Range %q", contentRange)
	}
	return parsed, nil
}

var testBeforeAtomicBytesRenameHook func(dir, relPath string)

func writeSnapshotBytesAtomic(dir, relPath string, data []byte) error {
	return writeSnapshotBytesAtomicWithGuard(dir, relPath, data, nil)
}

func writeSnapshotBytesAtomicWithGuard(dir, relPath string, data []byte, guard *verifiedManifestPublicationGuard) error {
	if relPath == "" || filepath.IsAbs(relPath) || filepath.Clean(relPath) != relPath || relPath == "." || hasParentDir(relPath) {
		return fmt.Errorf("snapshots: invalid relative snapshot path %q", relPath)
	}
	targetDir := dir
	if guard != nil && guard.canonRoot != "" {
		targetDir = guard.canonRoot
	}
	abs := filepath.Join(targetDir, relPath)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if hook := testBeforeAtomicBytesRenameHook; hook != nil {
		hook(targetDir, relPath)
	}
	if err := guard.revalidate(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, abs); err != nil {
		return err
	}
	return syncSnapshotOutputDirWithSync(targetDir, abs, nil)
}

func snapshotRemoteURL(baseURL, relPath string) (string, error) {
	if relPath == "" || path.IsAbs(relPath) || path.Clean(relPath) != relPath || relPath == "." || hasParentDir(relPath) {
		return "", fmt.Errorf("snapshots: invalid relative remote path %q", relPath)
	}
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return "", err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("snapshots: unsupported snapshot URL scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", errors.New("snapshots: snapshot URL host is required")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("snapshots: snapshot base URL must not contain query or fragment")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/" + relPath
	return u.String(), nil
}

func checksumBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}
