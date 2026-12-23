package snapshots

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

type AggregatorDB interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
}

type Aggregator struct {
	dir string
}

type AggregatorBuildOptions struct {
	FromTxNum uint64
	ToTxNum   uint64
	KVDomains []kvdomains.KVDomain
}

type AggregatorBuildChainFreezerOptions struct {
	ETL RestoreETLOptions
}

type AggregatorBuildDerivedOptions struct {
	BalanceTraces   bool
	SectionBlooms   bool
	EventLogs       bool
	EventLogVersion uint32
	ETL             RestoreETLOptions
}

type EventLogBuildOptions struct {
	Version        uint32
	ETL            RestoreETLOptions
	TxHashResolver EventLogTxHashResolver
}

type AggregatorBuildResult struct {
	Manifest *Manifest
	Segments []SegmentRef
}

func NewAggregator(dir string) *Aggregator {
	return &Aggregator{dir: dir}
}

func (a *Aggregator) Build(db AggregatorDB, opts AggregatorBuildOptions) (*AggregatorBuildResult, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	pending := newPendingOutputScope(a.dir)
	defer pending.Release()
	refs, err := a.buildSegmentsWithScope(db, opts, pending)
	if err != nil {
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
		return nil, err
	}
	pagedCertified := false
	if certified, certErr := rawdb.ReadPagedDelegationLayout(db); certErr == nil {
		pagedCertified = certified
	}
	manifest, err := a.integrateWithOptionsPhysicalCheck(opts.FromTxNum, opts.ToTxNum, refs, &pagedCertified)
	if err != nil {
		if !isManifestPostRenameSyncError(err) {
			created := pending.ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
		} else {
			pending.Release()
		}
		return nil, err
	}
	if writer, ok := db.(ethdb.KeyValueWriter); ok {
		if err := writeManifestProgressStagesForManifest(writer, a.dir, manifest); err != nil {
			return nil, err
		}
	}
	return &AggregatorBuildResult{
		Manifest: manifest,
		Segments: append([]SegmentRef(nil), refs...),
	}, nil
}

func (a *Aggregator) buildSegmentsWithScope(db AggregatorDB, opts AggregatorBuildOptions, pending *pendingOutputScope) ([]SegmentRef, error) {
	buildCtx := withExistingPendingOutputScope(context.Background(), pending)
	refs, err := func() ([]SegmentRef, error) {
		endBuild := beginPendingSnapshotBuild(a.dir)
		defer endBuild()
		built, buildErr := a.buildLatestSegmentsContext(buildCtx, db, opts)
		if buildErr == nil {
			pending.PinRefs(built...)
		}
		return built, buildErr
	}()
	if err != nil {
		return nil, err
	}
	registry := DefaultDomainRegistry()
	for _, cfg := range registry.HistoryConfigs() {
		if cfg.BuildHistoryContext == nil && cfg.BuildHistory == nil {
			return refs, fmt.Errorf("snapshots: history domain %s has no builder", cfg.Dataset)
		}
		var historyRefs []SegmentRef
		var buildErr error
		if cfg.BuildHistoryContext != nil {
			// Context-aware streaming history builders manage their own short
			// inner beginPendingSnapshotBuild and hand off pins directly into
			// buildCtx's scope, avoiding an outer active-build guard that would
			// suppress inner cleanup if companion construction fails after .seg
			// finalization.
			historyRefs, buildErr = cfg.BuildHistoryContext(buildCtx, db, a.dir, opts.FromTxNum, opts.ToTxNum, cfg.HistoryPath(opts.FromTxNum, opts.ToTxNum))
		} else {
			historyRefs, buildErr = func() ([]SegmentRef, error) {
				endBuild := beginPendingSnapshotBuild(a.dir)
				defer endBuild()
				built, err := cfg.BuildHistory(db, a.dir, opts.FromTxNum, opts.ToTxNum, cfg.HistoryPath(opts.FromTxNum, opts.ToTxNum))
				if err == nil {
					pending.PinRefs(built...)
				}
				return built, err
			}()
		}
		if buildErr != nil {
			return refs, buildErr
		}
		refs = append(refs, historyRefs...)
	}
	sortSegments(refs)
	return refs, nil
}

func (a *Aggregator) buildLatestSegments(db AggregatorDB, opts AggregatorBuildOptions) ([]SegmentRef, error) {
	return a.buildLatestSegmentsContext(context.Background(), db, opts)
}

func (a *Aggregator) buildLatestSegmentsContext(ctx context.Context, db AggregatorDB, opts AggregatorBuildOptions) ([]SegmentRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	if db == nil {
		return nil, errors.New("snapshots: nil database")
	}
	if opts.ToTxNum < opts.FromTxNum {
		return nil, fmt.Errorf("snapshots: aggregate range [%d,%d] is inverted", opts.FromTxNum, opts.ToTxNum)
	}
	var domains []kvdomains.KVDomain
	if len(opts.KVDomains) != 0 {
		var err error
		domains, err = normalizeAggregationKVDomains(opts.KVDomains)
		if err != nil {
			return nil, err
		}
	}
	kvLatestDomains := make(map[SegmentDataset][]kvdomains.KVDomain)
	kvLatestDomains[SegmentDatasetKVLatest] = domains

	var refs []SegmentRef
	registry := DefaultDomainRegistry()
	for _, cfg := range registry.LatestConfigs() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if cfg.BuildLatest == nil && cfg.BuildLatestContext == nil && cfg.BuildLatestDomainsContext == nil {
			return nil, fmt.Errorf("snapshots: latest domain %s has no builder", cfg.Dataset)
		}
		if cfg.DomainSpecific {
			if cfg.BuildLatestDomainsContext != nil {
				built, err := cfg.BuildLatestDomainsContext(ctx, db, a.dir, kvLatestDomains[cfg.Dataset], opts.FromTxNum, opts.ToTxNum, func(domain kvdomains.KVDomain) string {
					return aggregateLatestPath(cfg.LatestPathBase(domain), opts, cfg.latestPathExt())
				})
				if err != nil {
					return nil, err
				}
				refs = append(refs, built...)
				continue
			}
			datasetDomains := kvLatestDomains[cfg.Dataset]
			if len(datasetDomains) == 0 {
				var discoverErr error
				datasetDomains, discoverErr = aggregationKVDomainsContext(ctx, db, nil)
				if discoverErr != nil {
					return nil, discoverErr
				}
			}
			for _, domain := range datasetDomains {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				built, err := cfg.buildLatestContext(ctx, db, a.dir, domain, opts.FromTxNum, opts.ToTxNum, aggregateLatestPath(cfg.LatestPathBase(domain), opts, cfg.latestPathExt()))
				if err != nil {
					return nil, err
				}
				refs = append(refs, built...)
			}
			continue
		}
		built, err := cfg.buildLatestContext(ctx, db, a.dir, 0, opts.FromTxNum, opts.ToTxNum, aggregateLatestPath(cfg.LatestPathBase(0), opts, cfg.latestPathExt()))
		if err != nil {
			return nil, err
		}
		refs = append(refs, built...)
		if hook := testAfterBuildLatestDomainHook; hook != nil {
			hook(a.dir, cfg.Dataset, built)
		}
	}
	return refs, nil
}

// testAfterBuildLatestDomainHook is a test-only seam invoked OUTSIDE
// manifestPublicationMu immediately after a single latest domain finishes
// building, allowing tests to observe per-file pending pins before bulk PinRefs
// or publication runs.
var testAfterBuildLatestDomainHook func(dir string, dataset SegmentDataset, refs []SegmentRef)

func (a *Aggregator) BuildSegments(db AggregatorDB, opts AggregatorBuildOptions) ([]SegmentRef, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	pending := newPendingOutputScope(a.dir)
	defer pending.Release()
	refs, err := a.buildSegmentsWithScope(db, opts, pending)
	if err != nil {
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
		return nil, err
	}
	return refs, nil
}

// BuildLatest builds only the registered latest-domain segments for [FromTxNum,
// ToTxNum] and integrates them into the manifest. History segments are owned by
// the cold history Runner pass and are not touched here.
func (a *Aggregator) BuildLatest(db AggregatorDB, opts AggregatorBuildOptions) (*AggregatorBuildResult, error) {
	return a.BuildLatestContext(context.Background(), db, opts)
}

func (a *Aggregator) BuildLatestContext(ctx context.Context, db AggregatorDB, opts AggregatorBuildOptions) (*AggregatorBuildResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	pending := newPendingOutputScope(a.dir)
	defer pending.Release()
	buildCtx := withExistingPendingOutputScope(ctx, pending)
	endBuild := beginPendingSnapshotBuild(a.dir)
	defer endBuild()
	refs, err := a.buildLatestSegmentsContext(buildCtx, db, opts)
	if err == nil {
		pending.PinRefs(refs...)
	}
	endBuild()
	if err != nil {
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
		return nil, err
	}
	if len(refs) == 0 {
		return &AggregatorBuildResult{}, nil
	}
	sortSegments(refs)
	if err := ctx.Err(); err != nil {
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
		return nil, err
	}
	pagedCertified, err := rawdb.ReadPagedDelegationLayout(db)
	if err != nil {
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
		return nil, err
	}
	manifest, err := a.integrateWithOptionsPhysicalCheck(opts.FromTxNum, opts.ToTxNum, refs, &pagedCertified)
	if err != nil {
		if !isManifestPostRenameSyncError(err) {
			created := pending.ReleaseForCleanup()
			reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
		} else {
			pending.Release()
		}
		return nil, err
	}
	if writer, ok := db.(ethdb.KeyValueWriter); ok {
		if err := writeManifestProgressStagesForManifest(writer, a.dir, manifest); err != nil {
			return nil, err
		}
	}
	return &AggregatorBuildResult{Manifest: manifest, Segments: append([]SegmentRef(nil), refs...)}, nil
}

func (a *Aggregator) BuildChainFreezer(reader rawdb.AncientReader, fromBlock, toBlock uint64) (*AggregatorBuildResult, error) {
	return a.BuildChainFreezerWithOptions(reader, fromBlock, toBlock, AggregatorBuildChainFreezerOptions{})
}

func (a *Aggregator) BuildChainFreezerWithOptions(reader rawdb.AncientReader, fromBlock, toBlock uint64, opts AggregatorBuildChainFreezerOptions) (*AggregatorBuildResult, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	pending := newPendingOutputScope(a.dir)
	published := false
	postRenameUncertain := false
	defer func() {
		if published || postRenameUncertain {
			pending.Release()
			return
		}
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
	}()
	refs, err := buildChainFreezerCompanionSegmentsFromAncientWithScope(reader, a.dir,
		ChainFreezerSegmentPath(fromBlock, toBlock),
		ChainFreezerAccessorSegmentPath(fromBlock, toBlock),
		ChainIndexSegmentPath(fromBlock, toBlock),
		fromBlock, toBlock, opts.ETL, pending)
	if err != nil {
		return nil, err
	}
	visibleStart, visibleEnd := uint64(0), uint64(0)
	if old, err := LoadProductionManifest(a.dir); err == nil {
		visibleStart = old.VisibleTxStart
		visibleEnd = old.VisibleTxEnd
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	manifest, err := a.integrateWithPhysicalCheck(visibleStart, visibleEnd, refs)
	if err != nil {
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return nil, err
	}
	published = true
	return &AggregatorBuildResult{Manifest: manifest, Segments: refs}, nil
}

func (a *Aggregator) BuildBalanceTraces(db AggregatorDB, fromBlock, toBlock uint64) (*AggregatorBuildResult, error) {
	return a.BuildBalanceTracesWithOptions(db, fromBlock, toBlock, RestoreETLOptions{})
}

func (a *Aggregator) BuildBalanceTracesWithOptions(db AggregatorDB, fromBlock, toBlock uint64, opts RestoreETLOptions) (*AggregatorBuildResult, error) {
	return a.BuildDerivedIndexes(db, fromBlock, toBlock, AggregatorBuildDerivedOptions{BalanceTraces: true, ETL: opts})
}

func (a *Aggregator) BuildBalanceTracesFromReader(reader rawdb.BalanceTraceReader, fromBlock, toBlock uint64) (*AggregatorBuildResult, error) {
	return a.BuildBalanceTracesFromReaderWithOptions(reader, fromBlock, toBlock, RestoreETLOptions{})
}

var testBeforeReaderSidecarIntegrateHook func(dir string, ref SegmentRef)

func (a *Aggregator) BuildBalanceTracesFromReaderWithOptions(reader rawdb.BalanceTraceReader, fromBlock, toBlock uint64, opts RestoreETLOptions) (*AggregatorBuildResult, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	pending := newPendingOutputScope(a.dir)
	published := false
	postRenameUncertain := false
	defer func() {
		if published || postRenameUncertain {
			pending.Release()
			return
		}
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
	}()
	endBuild := beginPendingSnapshotBuild(a.dir)
	defer endBuild()
	ref, err := buildBalanceTraceSegmentFromReaderWithScope(reader, a.dir, BalanceTraceSegmentPath(fromBlock, toBlock), fromBlock, toBlock, opts, pending)
	if err == nil {
		pending.PinRefs(ref)
	}
	endBuild()
	if err != nil {
		return nil, err
	}
	if hook := testBeforeReaderSidecarIntegrateHook; hook != nil {
		hook(a.dir, ref)
	}
	visibleStart, visibleEnd := uint64(0), uint64(0)
	if old, err := LoadProductionManifest(a.dir); err == nil {
		visibleStart = old.VisibleTxStart
		visibleEnd = old.VisibleTxEnd
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	manifest, err := a.integrateWithPhysicalCheck(visibleStart, visibleEnd, []SegmentRef{ref})
	if err != nil {
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return nil, err
	}
	published = true
	return &AggregatorBuildResult{Manifest: manifest, Segments: []SegmentRef{ref}}, nil
}

func (a *Aggregator) BuildSectionBlooms(db AggregatorDB, fromBlock, toBlock uint64) (*AggregatorBuildResult, error) {
	return a.BuildSectionBloomsWithOptions(db, fromBlock, toBlock, RestoreETLOptions{})
}

func (a *Aggregator) BuildSectionBloomsWithOptions(db AggregatorDB, fromBlock, toBlock uint64, opts RestoreETLOptions) (*AggregatorBuildResult, error) {
	return a.BuildDerivedIndexes(db, fromBlock, toBlock, AggregatorBuildDerivedOptions{SectionBlooms: true, ETL: opts})
}

func (a *Aggregator) BuildSectionBloomsFromReader(reader rawdb.SectionBloomReader, fromBlock, toBlock uint64) (*AggregatorBuildResult, error) {
	return a.BuildSectionBloomsFromReaderWithOptions(reader, fromBlock, toBlock, RestoreETLOptions{})
}

func (a *Aggregator) BuildSectionBloomsFromReaderWithOptions(reader rawdb.SectionBloomReader, fromBlock, toBlock uint64, opts RestoreETLOptions) (*AggregatorBuildResult, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	pending := newPendingOutputScope(a.dir)
	published := false
	postRenameUncertain := false
	defer func() {
		if published || postRenameUncertain {
			pending.Release()
			return
		}
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, nil, created...)
	}()
	endBuild := beginPendingSnapshotBuild(a.dir)
	defer endBuild()
	ref, err := buildSectionBloomSegmentFromReaderWithScope(reader, a.dir, SectionBloomSegmentPath(fromBlock, toBlock), fromBlock, toBlock, opts, pending)
	if err == nil {
		pending.PinRefs(ref)
	}
	endBuild()
	if err != nil {
		return nil, err
	}
	if hook := testBeforeReaderSidecarIntegrateHook; hook != nil {
		hook(a.dir, ref)
	}
	visibleStart, visibleEnd := uint64(0), uint64(0)
	if old, err := LoadProductionManifest(a.dir); err == nil {
		visibleStart = old.VisibleTxStart
		visibleEnd = old.VisibleTxEnd
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	manifest, err := a.integrateWithPhysicalCheck(visibleStart, visibleEnd, []SegmentRef{ref})
	if err != nil {
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return nil, err
	}
	published = true
	return &AggregatorBuildResult{Manifest: manifest, Segments: []SegmentRef{ref}}, nil
}

func (a *Aggregator) BuildEventLogs(chain *rawdb.ChainDB, fromBlock, toBlock uint64) (*AggregatorBuildResult, error) {
	return a.BuildEventLogsWithOptions(chain, fromBlock, toBlock, RestoreETLOptions{})
}

func (a *Aggregator) BuildEventLogsWithOptions(chain *rawdb.ChainDB, fromBlock, toBlock uint64, opts RestoreETLOptions) (*AggregatorBuildResult, error) {
	return a.BuildEventLogsWithBuildOptions(chain, fromBlock, toBlock, EventLogBuildOptions{Version: EventLogSegmentVersion, ETL: opts})
}

func collectDisplacedEventLogSources(dir string, manifest *Manifest, fromBlock, toBlock uint64) (all []SegmentRef, preV8 []SegmentRef, hasV8 bool, err error) {
	all, preV8, _, hasV8, err = collectDisplacedEventLogSourcesWithVersions(dir, manifest, fromBlock, toBlock)
	return all, preV8, hasV8, err
}

func collectDisplacedEventLogSourcesWithVersions(dir string, manifest *Manifest, fromBlock, toBlock uint64) (all []SegmentRef, preV8 []SegmentRef, probedVersions map[string]uint32, hasV8 bool, err error) {
	if manifest == nil {
		return nil, nil, nil, false, nil
	}
	all = eventLogRefsInRange(manifest, fromBlock, toBlock)
	if len(all) > 0 {
		probedVersions = make(map[string]uint32, len(all))
	}
	for _, ref := range all {
		ver, verErr := eventLogSegmentVersionFast(dir, ref)
		if verErr != nil {
			return nil, nil, nil, false, fmt.Errorf("snapshots: probe displaced event-log segment %q: %w", ref.Path, verErr)
		}
		probedVersions[ref.Path] = ver
		if ver == EventLogSegmentV8Version {
			hasV8 = true
		} else {
			preV8 = append(preV8, ref)
		}
	}
	return all, preV8, probedVersions, hasV8, nil
}

func authenticatedPreV8RefsFromProofs(proofs []*preV8MergeSourceProof, probedVersions map[string]uint32) ([]SegmentRef, error) {
	var out []SegmentRef
	for _, p := range proofs {
		if p == nil || p.checksum == nil || p.checksum.version == 0 {
			return nil, errors.New("snapshots: missing authenticated displaced event-log source version")
		}
		if probedVer, ok := probedVersions[p.checksum.ref.Path]; ok && probedVer != p.checksum.version {
			return nil, fmt.Errorf("snapshots: displaced event-log segment %q version changed from probed %d to authenticated %d", p.checksum.ref.Path, probedVer, p.checksum.version)
		}
		if p.checksum.version < EventLogSegmentV8Version {
			out = append(out, p.checksum.ref)
		}
	}
	return out, nil
}

// PreflightColdEventLogRebuild validates cold event-log rebuild preconditions
// BEFORE any derived dataset (balance traces, section blooms, or event logs)
// is built or published:
//   - Rebuilding active V8 event-log segments into a <V8 target requires a
//     non-nil EventLogTxHashResolver.
//   - Replacing active pre-V8 event-log segments with V8 requires a non-nil
//     EventLogTxHashResolver (full recoverability is then verified before
//     manifest publication).
func PreflightColdEventLogRebuild(dir string, fromBlock, toBlock uint64, targetVersion uint32, resolver EventLogTxHashResolver) error {
	if dir == "" {
		return errors.New("snapshots: empty directory for cold event-log preflight")
	}
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: event log block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	version, err := normalizedEventLogBuildVersion(targetVersion)
	if err != nil {
		return err
	}
	manifest, err := loadOptionalProductionManifest(dir)
	if err != nil {
		return err
	}
	if err := validateEventLogRewriteTarget(manifest, fromBlock, toBlock); err != nil {
		return err
	}
	_, preV8, hasV8, err := collectDisplacedEventLogSources(dir, manifest, fromBlock, toBlock)
	if err != nil {
		return err
	}
	if version < EventLogSegmentV8Version && hasV8 && resolver == nil {
		return errEventLogV8RequiresResolver
	}
	if version == EventLogSegmentV8Version && len(preV8) > 0 && resolver == nil {
		return errEventLogV8DestructiveRequiresResolver
	}
	return nil
}

func (a *Aggregator) BuildEventLogsWithBuildOptions(chain *rawdb.ChainDB, fromBlock, toBlock uint64, opts EventLogBuildOptions) (*AggregatorBuildResult, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	if chain == nil {
		return nil, errors.New("snapshots: nil chain database")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("snapshots: event log block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	version, err := normalizedEventLogBuildVersion(opts.Version)
	if err != nil {
		return nil, err
	}
	initialOld, err := loadOptionalProductionManifest(a.dir)
	if err != nil {
		return nil, err
	}
	if err := validateEventLogRewriteTarget(initialOld, fromBlock, toBlock); err != nil {
		return nil, err
	}
	displacedAll, displacedPreV8, probedVersions, _, err := collectDisplacedEventLogSourcesWithVersions(a.dir, initialOld, fromBlock, toBlock)
	if err != nil {
		return nil, err
	}
	var mergeProofs []*preV8MergeSourceProof
	if version == EventLogSegmentV8Version && len(displacedAll) > 0 {
		resolver := opts.TxHashResolver
		if resolver == nil {
			resolver = NewChainDBEventLogTxHashResolver(chain)
		}
		mergeProofs, err = verifyEventLogSourcesBeforeV8Build(context.Background(), a.dir, displacedAll, resolver, true)
		if err != nil {
			return nil, err
		}
		defer closePreV8MergeSourceProofs(mergeProofs)
		displacedPreV8, err = authenticatedPreV8RefsFromProofs(mergeProofs, probedVersions)
		if err != nil {
			return nil, err
		}
	}
	pending := newPendingOutputScope(a.dir)
	published := false
	postRenameUncertain := false
	defer func() {
		if published || postRenameUncertain {
			pending.Release()
			return
		}
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, initialOld, created...)
	}()
	refs, err := buildEventLogPairFromChainWithScope(chain, a.dir, fromBlock, toBlock, opts, pending)
	if err != nil {
		return nil, err
	}
	if len(mergeProofs) > 0 {
		if err := verifyPreV8MergeSourcesAfterBuild(context.Background(), mergeProofs); err != nil {
			return nil, err
		}
	}
	var clearAfterPublish func(canonRoot string, _ *Manifest) error
	if len(displacedPreV8) > 0 {
		stalePaths := make([]string, 0, len(displacedPreV8))
		for _, r := range displacedPreV8 {
			if r.Path != "" {
				stalePaths = append(stalePaths, r.Path)
			}
		}
		clearAfterPublish = func(canonRoot string, _ *Manifest) error {
			if hook := testBeforePostRenameEventLogMarkerUpdateHook; hook != nil {
				if err := hook(canonRoot); err != nil {
					return err
				}
			}
			return removeEventLogV8UnverifiedRetained(canonRoot, stalePaths)
		}
	}
	manifest, err := a.integrateWithManifestValidatedAndAfterPublish(0, 0, refs, initialOld, func(current *Manifest) error {
		if err := validateEventLogRewriteTarget(current, fromBlock, toBlock); err != nil {
			return err
		}
		curDisplaced := eventLogRefsInRange(current, fromBlock, toBlock)
		if !slices.Equal(curDisplaced, displacedAll) {
			return fmt.Errorf("snapshots: active event-log refs in [%d,%d] changed concurrently before publication", fromBlock, toBlock)
		}
		return nil
	}, clearAfterPublish)
	if err != nil {
		if manifest != nil {
			published = true
			return &AggregatorBuildResult{Manifest: manifest, Segments: refs}, err
		}
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return nil, err
	}
	published = true
	if err := writeEventLogBuildStageMonotonicForDir(chain, a.dir, manifest); err != nil {
		return nil, err
	}
	return &AggregatorBuildResult{Manifest: manifest, Segments: refs}, nil
}

func (a *Aggregator) BuildEventLogsFromReader(reader rawdb.EventLogReader, fromBlock, toBlock uint64) (*AggregatorBuildResult, error) {
	return a.BuildEventLogsFromReaderWithOptions(reader, fromBlock, toBlock, RestoreETLOptions{})
}

func (a *Aggregator) BuildEventLogsFromReaderWithOptions(reader rawdb.EventLogReader, fromBlock, toBlock uint64, opts RestoreETLOptions) (*AggregatorBuildResult, error) {
	return a.BuildEventLogsFromReaderWithBuildOptions(reader, fromBlock, toBlock, EventLogBuildOptions{Version: EventLogSegmentVersion, ETL: opts})
}

func (a *Aggregator) BuildEventLogsFromReaderWithBuildOptions(reader rawdb.EventLogReader, fromBlock, toBlock uint64, opts EventLogBuildOptions) (*AggregatorBuildResult, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	version, err := normalizedEventLogBuildVersion(opts.Version)
	if err != nil {
		return nil, err
	}
	initialOld, err := loadOptionalProductionManifest(a.dir)
	if err != nil {
		return nil, err
	}
	if err := validateEventLogRewriteTarget(initialOld, fromBlock, toBlock); err != nil {
		return nil, err
	}
	underlyingMgr, _, _, err := unwrapSnapshotEventLogManager(reader)
	if err != nil {
		return nil, err
	}
	resolver := opts.TxHashResolver
	if resolver == nil && underlyingMgr != nil {
		resolver = underlyingMgr.getEventLogTxHashResolver()
	}
	displacedAll, displacedPreV8, probedVersions, hasV8, err := collectDisplacedEventLogSourcesWithVersions(a.dir, initialOld, fromBlock, toBlock)
	if err != nil {
		return nil, err
	}
	if len(displacedAll) > 0 {
		if hook := testAfterCollectDisplacedEventLogSourcesHook; hook != nil {
			hook(a.dir, displacedAll)
		}
	}
	if version < EventLogSegmentV8Version && len(displacedAll) > 0 && resolver == nil {
		if hasV8 {
			return nil, errEventLogV8RequiresResolver
		}
		// P2-03: Authenticate each displaced active segment's SHA-256 and
		// header version (< V8) before permitting a resolver-free rebuild so a
		// V8 segment presenting fake legacy magic during initial probing cannot
		// bypass the V8 resolver requirement.
		for _, ref := range displacedAll {
			proof, authErr := verifyEventLogSourceBeforeConsume(context.Background(), a.dir, ref, nil)
			if authErr != nil {
				return nil, authErr
			}
			authVer := proof.version
			proof.close()
			if probedVer, ok := probedVersions[ref.Path]; ok && probedVer != authVer {
				return nil, fmt.Errorf("snapshots: displaced event-log segment %q version changed from probed %d to authenticated %d", ref.Path, probedVer, authVer)
			}
			if authVer >= EventLogSegmentV8Version {
				return nil, errEventLogV8RequiresResolver
			}
		}
	}
	var mergeProofs []*preV8MergeSourceProof
	if version == EventLogSegmentV8Version && len(displacedAll) > 0 {
		mergeProofs, err = verifyEventLogSourcesBeforeV8Build(context.Background(), a.dir, displacedAll, resolver, true)
		if err != nil {
			return nil, err
		}
		defer closePreV8MergeSourceProofs(mergeProofs)
		displacedPreV8, err = authenticatedPreV8RefsFromProofs(mergeProofs, probedVersions)
		if err != nil {
			return nil, err
		}
	}
	reader, pinnedMgr, release, err := pinEventLogRewriteReaderWithManager(reader)
	if err != nil {
		return nil, err
	}
	// P2-03 + P1-01b + P2-01: Whenever reader is backed by a Manager (directly
	// or via an opt-in snapshotEventLogManagerRebinder wrapper), always apply
	// explicit opts.TxHashResolver and bind verified source FDs on the private
	// pinned manager when reading from a.dir's own segments.
	if pinnedMgr != nil {
		if opts.TxHashResolver != nil {
			pinnedMgr.SetEventLogTxHashResolver(opts.TxHashResolver)
		}
		if len(mergeProofs) > 0 {
			canonAgg, errA := resolveSnapshotRootStrict(a.dir)
			if errA != nil {
				release()
				return nil, errA
			}
			canonMgr, errM := resolveSnapshotRootStrict(pinnedMgr.dir)
			if errM != nil {
				release()
				return nil, errM
			}
			if canonAgg == canonMgr {
				verifiedBindings := make(map[string]verifiedActiveV8Binding, len(mergeProofs))
				for _, p := range mergeProofs {
					verifiedBindings[p.checksum.ref.Path] = p.checksum.binding()
				}
				pinnedMgr.setVerifiedEventLogSourceBindings(verifiedBindings)
				defer pinnedMgr.setVerifiedEventLogSourceBindings(nil)
			}
		}
	} else if underlyingMgr != nil {
		release()
		return nil, errors.New("snapshots: wrapped event-log manager reader did not resolve to a pinned manager")
	}
	if len(mergeProofs) > 0 {
		if hook := testAfterVerifyV8MergeSourcesBeforeBuildHook; hook != nil {
			hook(a.dir, displacedAll)
		}
	}
	pending := newPendingOutputScope(a.dir)
	published := false
	postRenameUncertain := false
	// Release pending pins while atomically preserving slot/ownership handles,
	// release the pinned rewrite reader lease, then run coordinated unlink.
	defer func() {
		if published || postRenameUncertain {
			pending.Release()
			release()
			return
		}
		created := pending.ReleaseForCleanup()
		release()
		reclaimUnreferencedBuiltOutputs(a.dir, initialOld, created...)
	}()
	refs, err := buildEventLogPairFromReaderWithScope(reader, a.dir, fromBlock, toBlock, opts, pending)
	if err != nil {
		return nil, err
	}
	if len(mergeProofs) > 0 {
		if err := verifyPreV8MergeSourcesAfterBuild(context.Background(), mergeProofs); err != nil {
			return nil, err
		}
	}
	var clearAfterPublish func(canonRoot string, _ *Manifest) error
	if len(displacedPreV8) > 0 {
		stalePaths := make([]string, 0, len(displacedPreV8))
		for _, r := range displacedPreV8 {
			if r.Path != "" {
				stalePaths = append(stalePaths, r.Path)
			}
		}
		clearAfterPublish = func(canonRoot string, _ *Manifest) error {
			if hook := testBeforePostRenameEventLogMarkerUpdateHook; hook != nil {
				if err := hook(canonRoot); err != nil {
					return err
				}
			}
			return removeEventLogV8UnverifiedRetained(canonRoot, stalePaths)
		}
	}
	// Preserve initialOld as the reconciliation baseline through construction so
	// concurrent generation rollbacks, reset-epoch transitions, or chain-identity
	// conflicts fail closed under manifestPublicationMu. Passing visibleStart=0,
	// visibleEnd=0 adopts the reconciled base manifest's VisibleTxStart/End.
	manifest, err := a.integrateWithManifestValidatedAndAfterPublish(0, 0, refs, initialOld, func(current *Manifest) error {
		if err := validateEventLogRewriteTarget(current, fromBlock, toBlock); err != nil {
			return err
		}
		// P2-02: Enforce displaced event-log ref equality for EVERY target
		// version so concurrent V7->V8 upgrades cannot bypass downgrade checks.
		curDisplaced := eventLogRefsInRange(current, fromBlock, toBlock)
		if !slices.Equal(curDisplaced, displacedAll) {
			return fmt.Errorf("snapshots: active event-log refs in [%d,%d] changed concurrently before publication", fromBlock, toBlock)
		}
		return nil
	}, clearAfterPublish)
	if err != nil {
		if manifest != nil {
			published = true
			return &AggregatorBuildResult{Manifest: manifest, Segments: refs}, err
		}
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return nil, err
	}
	published = true
	return &AggregatorBuildResult{Manifest: manifest, Segments: refs}, nil
}

// Replacing a shorter main or lookup range would retire the entire wider ref
// and silently discard its uncovered prefix/suffix. Reject before reading or
// writing candidate payload; the dedicated migrator can instead preserve a
// crossing index after proving its candidate keys are unchanged.
func validateEventLogRewriteTarget(manifest *Manifest, from, to uint64) error {
	if manifest == nil {
		return nil
	}
	for _, ref := range manifest.Segments {
		if (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) || ref.normalizedDataset() != SegmentDatasetEventLog || ref.ToTxNum < from || ref.FromTxNum > to {
			continue
		}
		if ref.FromTxNum < from || ref.ToTxNum > to {
			return fmt.Errorf("snapshots: event-log rewrite [%d,%d] would retire wider active %s [%d,%d]", from, to, ref.Kind, ref.FromTxNum, ref.ToTxNum)
		}
	}
	return nil
}

func normalizedEventLogBuildVersion(version uint32) (uint32, error) {
	if version == 0 {
		version = EventLogSegmentVersion
	}
	if version != EventLogSegmentVersion && version != EventLogSegmentV4Version && version != EventLogSegmentV5Version && version != EventLogSegmentV6Version && version != EventLogSegmentV7Version && version != EventLogSegmentV8Version {
		return 0, fmt.Errorf("snapshots: event-log build version %d is unsupported; use 2, 4, 5, 6, 7, or 8", version)
	}
	return version, nil
}

func buildEventLogPairFromChain(chain *rawdb.ChainDB, dir string, fromBlock, toBlock uint64, opts EventLogBuildOptions) (refs []SegmentRef, buildErr error) {
	return buildEventLogPairFromChainWithScope(chain, dir, fromBlock, toBlock, opts, nil)
}

func buildEventLogPairFromChainWithScope(chain *rawdb.ChainDB, dir string, fromBlock, toBlock uint64, opts EventLogBuildOptions, pending *pendingOutputScope) (refs []SegmentRef, buildErr error) {
	anchor, err := requireSnapshotStageBoundaryHash(chain, rawdb.StageSnapshotEventLogBuild, toBlock)
	if err != nil {
		return nil, err
	}
	defer func() {
		if buildErr != nil {
			return
		}
		current, err := requireSnapshotStageBoundaryHash(chain, rawdb.StageSnapshotEventLogBuild, toBlock)
		if err != nil {
			refs, buildErr = nil, err
			return
		}
		if current != anchor {
			refs = nil
			buildErr = fmt.Errorf("snapshots: event source block %d changed during construction from %x to %x", toBlock, anchor, current)
			return
		}
		for i := range refs {
			if refs[i].Kind == SegmentEventLog {
				refs[i].SourceBlockHash = anchor.Hex()
			}
		}
	}()
	endDirBuild := beginPendingSnapshotBuild(dir)
	defer endDirBuild()
	pinAndReturn := func(built []SegmentRef) ([]SegmentRef, error) {
		pending.PinRefs(built...)
		endDirBuild()
		return built, nil
	}
	version, err := normalizedEventLogBuildVersion(opts.Version)
	if err != nil {
		return nil, err
	}
	if version == EventLogSegmentV6Version || version == EventLogSegmentV7Version || version == EventLogSegmentV8Version {
		ref, indexRef, err := buildEventLogCompactPairChainReplayWithScope(chain, dir, fromBlock, toBlock, version, pending)
		if err != nil {
			return nil, err
		}
		return pinAndReturn([]SegmentRef{ref, indexRef})
	}
	if version == EventLogSegmentV5Version {
		ref, indexRef, err := buildEventLogCompactPairChainReplayWithScope(chain, dir, fromBlock, toBlock, EventLogSegmentV5Version, pending)
		if err != nil {
			return nil, err
		}
		return pinAndReturn([]SegmentRef{ref, indexRef})
	}
	if version == EventLogSegmentV4Version {
		ref, err := buildEventLogV4SegmentFromChainWithScope(chain, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock, pending)
		if err != nil {
			return nil, err
		}
		indexRef, err := writeFreshEventLogV4IndexWithScope(dir, ref, EventLogIndexSegmentPath(fromBlock, toBlock), pending)
		if err != nil {
			return nil, err
		}
		return pinAndReturn([]SegmentRef{ref, indexRef})
	}
	build, err := buildEventLogSegmentFromChainWithScope(chain, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock, opts.ETL, pending)
	if err != nil {
		return nil, err
	}
	indexRef, err := writeFreshEventLogIndexSegmentWithScope(dir, build, EventLogIndexSegmentPath(fromBlock, toBlock), pending)
	if err != nil {
		return nil, err
	}
	return pinAndReturn([]SegmentRef{build.Ref, indexRef})
}

func buildEventLogPairFromReader(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, opts EventLogBuildOptions) (refs []SegmentRef, buildErr error) {
	return buildEventLogPairFromReaderWithScope(reader, dir, fromBlock, toBlock, opts, nil)
}

func buildEventLogPairFromReaderWithScope(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, opts EventLogBuildOptions, pending *pendingOutputScope) (refs []SegmentRef, buildErr error) {
	version, err := normalizedEventLogBuildVersion(opts.Version)
	if err != nil {
		return nil, err
	}
	anchor, err := requireEventLogReaderAnchor(reader, fromBlock, toBlock)
	if err != nil {
		return nil, err
	}
	defer func() {
		if buildErr != nil {
			return
		}
		current, err := requireEventLogReaderAnchor(reader, fromBlock, toBlock)
		if err != nil {
			refs, buildErr = nil, err
			return
		}
		if current != anchor {
			refs, buildErr = nil, fmt.Errorf("snapshots: event-log rewrite terminal source changed at block %d", toBlock)
			return
		}
		for i := range refs {
			if refs[i].Kind == SegmentEventLog {
				refs[i].SourceBlockHash = anchor.Hex()
			}
		}
	}()
	endDirBuild := beginPendingSnapshotBuild(dir)
	defer endDirBuild()
	pinAndReturn := func(built []SegmentRef) ([]SegmentRef, error) {
		pending.PinRefs(built...)
		endDirBuild()
		return built, nil
	}
	if version == EventLogSegmentV6Version || version == EventLogSegmentV7Version || version == EventLogSegmentV8Version {
		ref, indexRef, err := buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, version, eventLogPayloadWorkers(), pending)
		if err != nil {
			return nil, err
		}
		return pinAndReturn([]SegmentRef{ref, indexRef})
	}
	if version == EventLogSegmentV5Version {
		ref, indexRef, err := buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, EventLogSegmentV5Version, eventLogPayloadWorkers(), pending)
		if err != nil {
			return nil, err
		}
		return pinAndReturn([]SegmentRef{ref, indexRef})
	}
	if version == EventLogSegmentV4Version {
		ref, err := buildEventLogVersionFromReaderWithScope(reader, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock, EventLogSegmentV4Version, pending)
		if err != nil {
			return nil, err
		}
		indexRef, err := writeFreshEventLogV4IndexWithScope(dir, ref, EventLogIndexSegmentPath(fromBlock, toBlock), pending)
		if err != nil {
			return nil, err
		}
		return pinAndReturn([]SegmentRef{ref, indexRef})
	}
	build, err := buildEventLogSegmentFromReaderWithScope(reader, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock, opts.ETL, pending)
	if err != nil {
		return nil, err
	}
	indexRef, err := writeFreshEventLogIndexSegmentWithScope(dir, build, EventLogIndexSegmentPath(fromBlock, toBlock), pending)
	if err != nil {
		return nil, err
	}
	return pinAndReturn([]SegmentRef{build.Ref, indexRef})
}

func (a *Aggregator) BuildDerivedIndexes(db AggregatorDB, fromBlock, toBlock uint64, opts AggregatorBuildDerivedOptions) (*AggregatorBuildResult, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	if db == nil {
		return nil, errors.New("snapshots: nil database")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("snapshots: derived index block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if !opts.BalanceTraces && !opts.SectionBlooms && !opts.EventLogs {
		return nil, errors.New("snapshots: no derived index datasets selected")
	}
	var chain *rawdb.ChainDB
	if opts.EventLogs {
		var ok bool
		chain, ok = db.(*rawdb.ChainDB)
		if !ok {
			return nil, errors.New("snapshots: event log derived index build requires rawdb.ChainDB")
		}
	}
	initialOld, err := loadOptionalProductionManifest(a.dir)
	if err != nil {
		return nil, err
	}
	var (
		displacedAll   []SegmentRef
		displacedPreV8 []SegmentRef
		evVersion      uint32
		mergeProofs    []*preV8MergeSourceProof
	)
	if opts.EventLogs {
		if err := validateEventLogRewriteTarget(initialOld, fromBlock, toBlock); err != nil {
			return nil, err
		}
		evVersion, err = normalizedEventLogBuildVersion(opts.EventLogVersion)
		if err != nil {
			return nil, err
		}
		var probedVersions map[string]uint32
		displacedAll, displacedPreV8, probedVersions, _, err = collectDisplacedEventLogSourcesWithVersions(a.dir, initialOld, fromBlock, toBlock)
		if err != nil {
			return nil, err
		}
		if evVersion == EventLogSegmentV8Version && len(displacedAll) > 0 {
			mergeProofs, err = verifyEventLogSourcesBeforeV8Build(context.Background(), a.dir, displacedAll, NewChainDBEventLogTxHashResolver(chain), true)
			if err != nil {
				return nil, err
			}
			defer closePreV8MergeSourceProofs(mergeProofs)
			displacedPreV8, err = authenticatedPreV8RefsFromProofs(mergeProofs, probedVersions)
			if err != nil {
				return nil, err
			}
		}
	}

	pending := newPendingOutputScope(a.dir)
	published := false
	postRenameUncertain := false
	defer func() {
		if published || postRenameUncertain {
			pending.Release()
			return
		}
		created := pending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(a.dir, initialOld, created...)
	}()
	refs := make([]SegmentRef, 0, 3)
	if opts.BalanceTraces {
		ref, err := func() (SegmentRef, error) {
			endBuild := beginPendingSnapshotBuild(a.dir)
			defer endBuild()
			built, buildErr := buildBalanceTraceSegmentFromDBWithScope(db, a.dir, BalanceTraceSegmentPath(fromBlock, toBlock), fromBlock, toBlock, opts.ETL, pending)
			if buildErr == nil {
				pending.PinRefs(built)
			}
			return built, buildErr
		}()
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	if opts.SectionBlooms {
		ref, err := func() (SegmentRef, error) {
			endBuild := beginPendingSnapshotBuild(a.dir)
			defer endBuild()
			built, buildErr := buildSectionBloomSegmentFromDBWithScope(db, a.dir, SectionBloomSegmentPath(fromBlock, toBlock), fromBlock, toBlock, opts.ETL, pending)
			if buildErr == nil {
				pending.PinRefs(built)
			}
			return built, buildErr
		}()
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	if opts.EventLogs {
		eventRefs, err := buildEventLogPairFromChainWithScope(chain, a.dir, fromBlock, toBlock, EventLogBuildOptions{Version: opts.EventLogVersion, ETL: opts.ETL}, pending)
		if err != nil {
			return nil, err
		}
		if len(mergeProofs) > 0 {
			if err := verifyPreV8MergeSourcesAfterBuild(context.Background(), mergeProofs); err != nil {
				return nil, err
			}
		}
		refs = append(refs, eventRefs...)
	}
	sortSegments(refs)

	var clearAfterPublish func(canonRoot string, _ *Manifest) error
	if opts.EventLogs && len(displacedPreV8) > 0 {
		stalePaths := make([]string, 0, len(displacedPreV8))
		for _, r := range displacedPreV8 {
			if r.Path != "" {
				stalePaths = append(stalePaths, r.Path)
			}
		}
		clearAfterPublish = func(canonRoot string, _ *Manifest) error {
			if hook := testBeforePostRenameEventLogMarkerUpdateHook; hook != nil {
				if err := hook(canonRoot); err != nil {
					return err
				}
			}
			return removeEventLogV8UnverifiedRetained(canonRoot, stalePaths)
		}
	}
	manifest, err := a.integrateWithManifestValidatedAndAfterPublish(0, 0, refs, initialOld, func(current *Manifest) error {
		if opts.EventLogs {
			if err := validateEventLogRewriteTarget(current, fromBlock, toBlock); err != nil {
				return err
			}
			curDisplaced := eventLogRefsInRange(current, fromBlock, toBlock)
			if !slices.Equal(curDisplaced, displacedAll) {
				return fmt.Errorf("snapshots: active event-log refs in [%d,%d] changed concurrently before publication", fromBlock, toBlock)
			}
		}
		return nil
	}, clearAfterPublish)
	if err != nil {
		if manifest != nil {
			published = true
			return &AggregatorBuildResult{Manifest: manifest, Segments: append([]SegmentRef(nil), refs...)}, err
		}
		if isManifestPostRenameSyncError(err) {
			postRenameUncertain = true
		}
		return nil, err
	}
	published = true
	if opts.EventLogs {
		if err := writeEventLogBuildStageMonotonicForDir(db, a.dir, manifest); err != nil {
			return nil, err
		}
	}
	return &AggregatorBuildResult{Manifest: manifest, Segments: append([]SegmentRef(nil), refs...)}, nil
}

func writeEventLogBuildStage(db any, manifest *Manifest) error {
	return writeEventLogBuildStageUpTo(db, manifest, ^uint64(0))
}

func writeEventLogBuildStageUpTo(db any, manifest *Manifest, maxBlock uint64) error {
	writer, ok := db.(ethdb.KeyValueWriter)
	if !ok {
		return nil
	}
	row, ok, err := eventLogBuildStageProgressUpTo(db, manifest, maxBlock)
	if err != nil || !ok {
		return err
	}
	manifestProgressStageWriteMu.Lock()
	defer manifestProgressStageWriteMu.Unlock()
	return rawdb.WriteStageProgressRows(writer, []rawdb.StageProgress{row})
}

func writeEventLogBuildStageMonotonic(db any, manifest *Manifest) error {
	return writeEventLogBuildStageUpToMonotonicForDir(db, "", manifest, ^uint64(0))
}

func writeEventLogBuildStageMonotonicForDir(db any, dir string, manifest *Manifest) error {
	return writeEventLogBuildStageUpToMonotonicForDir(db, dir, manifest, ^uint64(0))
}

func writeEventLogBuildStageUpToMonotonic(db any, manifest *Manifest, maxBlock uint64) error {
	return writeEventLogBuildStageUpToMonotonicForDir(db, "", manifest, maxBlock)
}

func writeEventLogBuildStageUpToMonotonicForDir(db any, dir string, manifest *Manifest, maxBlock uint64) error {
	return writeEventLogBuildStageUpToMonotonicForDirValidated(db, dir, manifest, maxBlock, nil)
}

func normalizeEventLogAuthRef(ref SegmentRef) SegmentRef {
	return SegmentRef{
		Dataset:         SegmentDatasetEventLog,
		Kind:            SegmentEventLog,
		FromTxNum:       ref.FromTxNum,
		ToTxNum:         ref.ToTxNum,
		Path:            ref.Path,
		Size:            ref.Size,
		Checksum:        ref.Checksum,
		SourceBlockHash: ref.SourceBlockHash,
	}
}

type verifiedEventLogAuthCache struct {
	maxBlock uint64
	anchored map[SegmentRef]struct{}
}

func (c verifiedEventLogAuthCache) canSkipAnchored(ref SegmentRef) bool {
	if len(c.anchored) == 0 || ref.SourceBlockHash == "" || ref.ToTxNum == 0 || ref.ToTxNum > c.maxBlock {
		return false
	}
	_, ok := c.anchored[normalizeEventLogAuthRef(ref)]
	return ok
}

func collectEventLogRefsUpTo(m *Manifest, maxBlock uint64) []SegmentRef {
	if m == nil {
		return nil
	}
	var out []SegmentRef
	for i := range m.Segments {
		ref := m.Segments[i]
		// Include EVERY event payload intersecting [1, maxBlock] — even when
		// ref.ToTxNum > maxBlock (for example when an index clips the joint
		// frontier below a wider payload's terminal block).
		if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog && ref.FromTxNum <= maxBlock {
			out = append(out, normalizeEventLogAuthRef(ref))
		}
	}
	sortSegmentRefsAscending(out)
	return out
}

func filterEventLogRefsUpTo(refs []SegmentRef, maxBlock uint64) []SegmentRef {
	if len(refs) == 0 {
		return nil
	}
	var out []SegmentRef
	for _, ref := range refs {
		if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog && ref.FromTxNum <= maxBlock {
			out = append(out, ref)
		}
	}
	sortSegmentRefsAscending(out)
	return out
}

func sameEventLogRefsUpTo(a, b *Manifest, maxBlock uint64) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	ra := collectEventLogRefsUpTo(a, maxBlock)
	rb := collectEventLogRefsUpTo(b, maxBlock)
	if len(ra) != len(rb) {
		return false
	}
	for i := range ra {
		if ra[i] != rb[i] {
			return false
		}
	}
	return true
}

func readVerifiedLegacyEventStateBoundaryFromDB(reader ethdb.KeyValueReader) (uint64, error) {
	if reader == nil {
		return 0, nil
	}
	snapBlock, present, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(reader, rawdb.StageSnapshotBuild, func(n uint64) (common.Hash, bool, error) {
		return readSnapshotCanonicalBlockHashStrict(reader, n)
	})
	if err != nil {
		return 0, fmt.Errorf("snapshots: %w", err)
	}
	if !present || snapBlock == 0 {
		return 0, nil
	}
	return snapBlock, nil
}

func verifyLiveEventSourceHashesFromDB(reader ethdb.KeyValueReader, live *Manifest, maxBlock uint64) (bool, error) {
	return verifyLiveEventSourceHashesFromDBWithCache(reader, live, maxBlock, verifiedEventLogAuthCache{})
}

func verifyLiveEventSourceHashesFromDBWithCache(reader ethdb.KeyValueReader, live *Manifest, maxBlock uint64, authCache verifiedEventLogAuthCache) (bool, error) {
	if live == nil {
		return false, nil
	}
	// Always enforce revocable StageSnapshotBuild authority across every
	// intersecting unanchored legacy payload in [1, maxBlock], even when
	// already-authenticated anchored refs are skipped via authCache.
	if legacyMax := maxUnanchoredEventLogEndUpTo(live, maxBlock); legacyMax > 0 {
		boundary, err := readVerifiedLegacyEventStateBoundaryFromDB(reader)
		if err != nil {
			return false, err
		}
		if boundary == 0 || legacyMax > boundary {
			return false, nil
		}
	}
	for i := range live.Segments {
		ref := live.Segments[i]
		// Authenticate EVERY anchored payload intersecting [1, maxBlock],
		// including wider payloads whose ToTxNum extends beyond maxBlock,
		// skipping only exact anchored refs already authenticated at or below
		// authCache.maxBlock under verified canonical stage-hash continuity.
		if ref.Kind != SegmentEventLog || ref.normalizedDataset() != SegmentDatasetEventLog || ref.FromTxNum > maxBlock || ref.ToTxNum < 1 {
			continue
		}
		if ref.SourceBlockHash == "" {
			continue
		}
		if authCache.canSkipAnchored(ref) {
			continue
		}
		wantHash, err := parseEventSourceBlockHash(ref.SourceBlockHash)
		if err != nil {
			return false, nil
		}
		gotHash, ok, err := readSnapshotCanonicalBlockHashStrict(reader, ref.ToTxNum)
		if err != nil {
			return false, err
		}
		if !ok || gotHash != wantHash {
			return false, nil
		}
	}
	return true, nil
}

func hasUnanchoredEventLogRefUpTo(m *Manifest, maxBlock uint64) bool {
	if m == nil || maxBlock == 0 {
		return false
	}
	for i := range m.Segments {
		ref := m.Segments[i]
		if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog && ref.FromTxNum <= maxBlock && ref.SourceBlockHash == "" {
			return true
		}
	}
	return false
}

func maxUnanchoredEventLogEndUpTo(m *Manifest, maxBlock uint64) uint64 {
	if m == nil || maxBlock == 0 {
		return 0
	}
	var maxEnd uint64
	for i := range m.Segments {
		ref := m.Segments[i]
		if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog && ref.FromTxNum <= maxBlock && ref.SourceBlockHash == "" {
			if ref.ToTxNum > maxEnd {
				maxEnd = ref.ToTxNum
			}
		}
	}
	return maxEnd
}

func writeEventLogBuildStageUpToMonotonicForDirValidated(db any, dir string, manifest *Manifest, maxBlock uint64, verifyLive func(live *Manifest, targetBlock uint64) (bool, error)) error {
	_, _, err := writeEventLogBuildStageUpToMonotonicForDirValidatedObserved(db, dir, manifest, maxBlock, verifyLive)
	return err
}

func writeEventLogBuildStageUpToMonotonicForDirValidatedObserved(db any, dir string, manifest *Manifest, maxBlock uint64, verifyLive func(live *Manifest, targetBlock uint64) (bool, error)) (uint64, *Manifest, error) {
	return writeEventLogBuildStageUpToMonotonicForDirValidatedObservedMode(db, dir, manifest, maxBlock, false, verifyLive)
}

func writeEventLogBuildStageUpToMonotonicForDirValidatedObservedMode(db any, dir string, manifest *Manifest, maxBlock uint64, callerAuthenticated bool, verifyLive func(live *Manifest, targetBlock uint64) (bool, error)) (uint64, *Manifest, error) {
	writer, ok := db.(ethdb.KeyValueWriter)
	if !ok {
		return 0, nil, nil
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return 0, nil, errors.New("snapshots: monotonic event-log build stage write requires readable database")
	}
	proposedBlock, hasProposed := eventLogBuildBlockFromManifestUpTo(manifest, maxBlock)
	if !hasProposed {
		return 0, nil, nil
	}
	manifestProgressStageWriteMu.Lock()
	defer manifestProgressStageWriteMu.Unlock()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	liveManifest := manifest
	if dir != "" {
		current, loadErr := loadProductionManifestReadOnly(dir)
		if loadErr != nil {
			return 0, nil, loadErr
		}
		if current.HistoryStagingResetEpoch > manifest.HistoryStagingResetEpoch {
			return 0, nil, nil
		}
		if current.HistoryStagingResetEpoch < manifest.HistoryStagingResetEpoch {
			return 0, nil, fmt.Errorf("snapshots: on-disk history staging reset epoch %d regressed below committed epoch %d",
				current.HistoryStagingResetEpoch, manifest.HistoryStagingResetEpoch)
		}
		liveManifest = current
	}
	if err := checkDBHistoryStagingResetEpoch(reader, liveManifest); err != nil {
		return 0, nil, err
	}
	// Compute live supporting coverage under the original authenticated source
	// cap (maxBlock) and separately clamp the committed frontier to proposedBlock
	// so wider payloads (e.g. [1,20] clipped by index [1,5] under cap=20) still
	// advance validly to block 5.
	row, ok, err := eventLogBuildStageProgressClamped(db, liveManifest, maxBlock, proposedBlock)
	if err != nil || !ok {
		return 0, nil, err
	}
	// Short-circuit genuine no-op writes BEFORE source authentication so
	// repeated reconciliations do not re-read historical terminal blocks under
	// locks. Return (0, nil, nil) so callers never record an unauthenticated
	// live manifest into their verified-prefix cache.
	existing, exists, err := rawdb.ReadStageProgressRow(reader, row.Stage)
	if err != nil {
		return 0, nil, err
	}
	if exists && existing.BlockNum > row.BlockNum {
		return 0, nil, nil
	}
	if exists && existing.BlockNum == row.BlockNum && existing.HasBlockHash == row.HasBlockHash && existing.BlockHash == row.BlockHash {
		return 0, nil, nil
	}
	// Require source authentication on every event-stage advancement: skip only
	// when the caller ALREADY authenticated manifest up to row.BlockNum AND the
	// live manifest holds identical anchored refs with no revocable legacy refs.
	needAuth := !callerAuthenticated || !sameEventLogRefsUpTo(manifest, liveManifest, row.BlockNum) || hasUnanchoredEventLogRefUpTo(liveManifest, row.BlockNum)
	if needAuth {
		var verified bool
		var verifyErr error
		if verifyLive != nil {
			verified, verifyErr = verifyLive(liveManifest, row.BlockNum)
		} else {
			verified, verifyErr = verifyLiveEventSourceHashesFromDB(reader, liveManifest, row.BlockNum)
		}
		if verifyErr != nil || !verified {
			return 0, nil, verifyErr
		}
	}
	if dir != "" {
		// Reconfirm snapshot root directory durability before persisting
		// recovered event-log stage progress so a crash cannot roll manifest.json
		// back behind a monotonic DB stage row.
		if err := syncSnapshotOutputDirWithSync(dir, filepath.Join(dir, ManifestFile), nil); err != nil {
			return 0, nil, err
		}
	}
	if err := rawdb.WriteStageProgressRows(writer, []rawdb.StageProgress{row}); err != nil {
		return 0, nil, err
	}
	return row.BlockNum, liveManifest, nil
}

func writeEventLogBuildStageRowMonotonicLocked(writer ethdb.KeyValueWriter, row rawdb.StageProgress) error {
	if writer == nil {
		return nil
	}
	reader, ok := writer.(ethdb.KeyValueReader)
	if !ok {
		return errors.New("snapshots: monotonic event-log build stage write requires readable database")
	}
	existing, exists, err := rawdb.ReadStageProgressRow(reader, row.Stage)
	if err != nil {
		return err
	}
	if exists && existing.BlockNum > row.BlockNum {
		return nil
	}
	if exists && existing.BlockNum == row.BlockNum && existing.HasBlockHash == row.HasBlockHash && existing.BlockHash == row.BlockHash {
		return nil
	}
	return rawdb.WriteStageProgressRows(writer, []rawdb.StageProgress{row})
}

func eventLogBuildStageProgress(db any, manifest *Manifest) (rawdb.StageProgress, bool, error) {
	return eventLogBuildStageProgressUpTo(db, manifest, ^uint64(0))
}

func eventLogBuildStageProgressUpTo(db any, manifest *Manifest, maxBlock uint64) (rawdb.StageProgress, bool, error) {
	return eventLogBuildStageProgressClamped(db, manifest, maxBlock, maxBlock)
}

func eventLogBuildStageProgressClamped(db any, manifest *Manifest, sourceCap, commitCap uint64) (rawdb.StageProgress, bool, error) {
	if _, ok := db.(ethdb.KeyValueWriter); !ok {
		return rawdb.StageProgress{}, false, nil
	}
	block, ok := eventLogBuildBlockFromManifestUpTo(manifest, sourceCap)
	if !ok {
		return rawdb.StageProgress{}, false, nil
	}
	if block > commitCap {
		block = commitCap
	}
	if block == 0 {
		return rawdb.StageProgress{}, false, nil
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return rawdb.StageProgress{}, false, fmt.Errorf("snapshots: %s stage block %d requires readable database", rawdb.StageSnapshotEventLogBuild, block)
	}
	hash, err := requireSnapshotStageBoundaryHash(reader, rawdb.StageSnapshotEventLogBuild, block)
	if err != nil {
		return rawdb.StageProgress{}, false, err
	}
	return rawdb.StageProgress{
		Stage:        rawdb.StageSnapshotEventLogBuild,
		BlockNum:     block,
		BlockHash:    hash,
		HasBlockHash: true,
	}, true, nil
}

func (a *Aggregator) Integrate(visibleStart, visibleEnd uint64, refs []SegmentRef) (*Manifest, error) {
	return a.integrateWithOptions(visibleStart, visibleEnd, refs, nil)
}

func (a *Aggregator) integrateWithPhysicalCheck(visibleStart, visibleEnd uint64, refs []SegmentRef) (*Manifest, error) {
	return a.integrateWithPhysicalCheckAndSync(visibleStart, visibleEnd, refs, manifestPublishSyncDir)
}

func (a *Aggregator) integrateWithSync(visibleStart, visibleEnd uint64, refs []SegmentRef, syncDir func(string) error) (*Manifest, error) {
	return a.integrateWithOptionsAndSync(visibleStart, visibleEnd, refs, nil, syncDir)
}

func (a *Aggregator) integrateWithPhysicalCheckAndSync(visibleStart, visibleEnd uint64, refs []SegmentRef, syncDir func(string) error) (*Manifest, error) {
	return a.integrateWithPhysicalCheckValidatedAndSync(visibleStart, visibleEnd, refs, syncDir, nil)
}

func (a *Aggregator) integrateWithPhysicalCheckValidatedAndSync(visibleStart, visibleEnd uint64, refs []SegmentRef, syncDir func(string) error, validate func(current *Manifest) error) (*Manifest, error) {
	return a.integrateWithOptionsPhysicalCheckValidatedAndSync(visibleStart, visibleEnd, refs, nil, syncDir, validate)
}

func (a *Aggregator) integrateWithOptionsPhysicalCheck(visibleStart, visibleEnd uint64, refs []SegmentRef, pagedDelegationCertified *bool) (*Manifest, error) {
	return a.integrateWithOptionsPhysicalCheckValidatedAndSync(visibleStart, visibleEnd, refs, pagedDelegationCertified, syncSnapshotDir, nil)
}

func (a *Aggregator) integrateWithOptionsPhysicalCheckValidatedAndSync(visibleStart, visibleEnd uint64, refs []SegmentRef, pagedDelegationCertified *bool, syncDir func(string) error, validate func(current *Manifest) error) (*Manifest, error) {
	return a.integrateWithOptionsPhysicalCheckCoordinatedAndSync(visibleStart, visibleEnd, refs, pagedDelegationCertified, syncDir, false, validate, nil)
}

func (a *Aggregator) integrateWithPhysicalCheckCoordinatedAndSync(visibleStart, visibleEnd uint64, refs []SegmentRef, syncDir func(string) error, coordinatedStaging bool, validate func(current *Manifest) error, afterPublishLocked func(published *Manifest) error) (*Manifest, error) {
	return a.integrateWithOptionsPhysicalCheckCoordinatedAndSync(visibleStart, visibleEnd, refs, nil, syncDir, coordinatedStaging, validate, afterPublishLocked)
}

func (a *Aggregator) integrateWithOptionsPhysicalCheckCoordinatedAndSync(visibleStart, visibleEnd uint64, refs []SegmentRef, pagedDelegationCertified *bool, syncDir func(string) error, coordinatedStaging bool, validate func(current *Manifest) error, afterPublishLocked func(published *Manifest) error) (*Manifest, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(a.dir, refs, nil)
	if err != nil {
		return nil, err
	}
	var old *Manifest
	if manifest, err := loadProductionManifestReadOnly(guard.canonRoot); err == nil {
		old = manifest
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	if validate != nil {
		if err := validate(old); err != nil {
			return nil, err
		}
	}
	published, err := a.integrateWithManifestModeLockedWithSyncModeAndGuard(visibleStart, visibleEnd, refs, old, pagedDelegationCertified, syncDir, coordinatedStaging, guard)
	if err != nil {
		return nil, err
	}
	if afterPublishLocked != nil {
		if err := afterPublishLocked(published); err != nil {
			return published, err
		}
	}
	return published, nil
}

func (a *Aggregator) integrateWithOptions(visibleStart, visibleEnd uint64, refs []SegmentRef, pagedDelegationCertified *bool) (*Manifest, error) {
	return a.integrateWithOptionsAndSync(visibleStart, visibleEnd, refs, pagedDelegationCertified, syncSnapshotDir)
}

func (a *Aggregator) integrateWithOptionsAndSync(visibleStart, visibleEnd uint64, refs []SegmentRef, pagedDelegationCertified *bool, syncDir func(string) error) (*Manifest, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	guard, err := verifyAndSyncBuiltSegmentRefsWithGuard(a.dir, refs)
	if err != nil {
		return nil, err
	}
	loadDir := a.dir
	if guard != nil && guard.canonRoot != "" {
		loadDir = guard.canonRoot
	}
	var old *Manifest
	if manifest, err := loadProductionManifestReadOnly(loadDir); err == nil {
		old = manifest
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return a.integrateWithManifestModeLockedWithSyncModeAndGuard(visibleStart, visibleEnd, refs, old, pagedDelegationCertified, syncDir, false, guard)
}

// integrateWithManifest publishes refs on top of an already authenticated
// production manifest. The cold lifecycle loads the manifest once per pass and
// reuses it for visible-history, section-bloom, and integration decisions;
// generic callers should continue to use Integrate so they observe the latest
// on-disk generation themselves. Under manifestPublicationMu, any concurrent
// on-disk advancement (generation, segments, Progress, or Chain) is reconciled
// fail-closed before publication so concurrent writers cannot be silently
// overwritten or violate epoch/identity/rollback invariants.
func (a *Aggregator) integrateWithManifest(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest) (*Manifest, error) {
	return a.integrateWithManifestInternalMode(visibleStart, visibleEnd, refs, old, false, false, nil, nil, nil)
}

// integrateWithManifestValidated publishes refs under manifestPublicationMu
// while reconciling against the live on-disk manifest and executing validate
// against the reconciled base before publication. When old != nil (the caller
// observed an existing on-disk manifest), a missing manifest.json fails closed
// instead of resurrecting old; when old == nil, ENOENT preserves intentional
// first-publication behavior.
func (a *Aggregator) integrateWithManifestValidated(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, validate func(*Manifest) error) (*Manifest, error) {
	return a.integrateWithManifestInternal(visibleStart, visibleEnd, refs, old, old != nil, validate)
}

func (a *Aggregator) integrateWithManifestValidatedAndAfterPublish(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, validate func(*Manifest) error, afterPublishLocked func(canonRoot string, published *Manifest) error) (*Manifest, error) {
	return a.integrateWithManifestInternalMode(visibleStart, visibleEnd, refs, old, old != nil, true, validate, nil, afterPublishLocked)
}

func (a *Aggregator) integrateWithManifestInternal(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, requireExisting bool, validate func(*Manifest) error) (*Manifest, error) {
	return a.integrateWithManifestInternalMode(visibleStart, visibleEnd, refs, old, requireExisting, true, validate, nil, nil)
}

func (a *Aggregator) integrateWithManifestInternalWithBaseAdjust(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, requireExisting bool, validate func(*Manifest) error, adjustBaseLocked func(canonRoot string, disk, reconciled *Manifest) (*Manifest, error)) (*Manifest, error) {
	return a.integrateWithManifestInternalMode(visibleStart, visibleEnd, refs, old, requireExisting, true, validate, adjustBaseLocked, nil)
}

func (a *Aggregator) integrateWithManifestInternalMode(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, requireExisting, verifyBuilt bool, validate func(*Manifest) error, adjustBaseLocked func(canonRoot string, disk, reconciled *Manifest) (*Manifest, error), afterPublishLocked func(canonRoot string, published *Manifest) error) (*Manifest, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	var guard *verifiedManifestPublicationGuard
	var err error
	if verifyBuilt {
		guard, err = verifyAndSyncBuiltSegmentRefsWithGuard(a.dir, refs)
		if err != nil {
			return nil, err
		}
	} else {
		guard, err = captureManifestRootBindingGuard(a.dir)
		if err != nil {
			return nil, err
		}
	}
	loadDir := a.dir
	if guard != nil && guard.canonRoot != "" {
		loadDir = guard.canonRoot
	}
	var disk *Manifest
	base := old
	if loadedDisk, err := loadProductionManifestReadOnly(loadDir); err == nil {
		disk = loadedDisk
		reconciled, err := reconcileIntegrateBaseManifest(old, disk)
		if err != nil {
			return nil, err
		}
		base = reconciled
	} else if os.IsNotExist(err) {
		if requireExisting {
			return nil, fmt.Errorf("snapshots: on-disk manifest missing while updating base generation %d: %w", old.Generation, err)
		}
	} else {
		return nil, err
	}
	if adjustBaseLocked != nil {
		adjusted, adjErr := adjustBaseLocked(loadDir, disk, base)
		if adjErr != nil {
			return nil, adjErr
		}
		base = adjusted
	}
	if validate != nil {
		if err := validate(base); err != nil {
			return nil, err
		}
	}
	published, err := a.integrateWithManifestModeLockedWithSyncModeAndGuard(visibleStart, visibleEnd, refs, base, nil, syncSnapshotDir, false, guard)
	if err != nil {
		return nil, err
	}
	if afterPublishLocked != nil {
		if postErr := afterPublishLocked(loadDir, published); postErr != nil {
			return published, postErr
		}
	}
	return published, nil
}

func reconcileIntegrateBaseManifest(old, disk *Manifest) (*Manifest, error) {
	if disk == nil {
		return old, nil
	}
	if old == nil {
		return disk, nil
	}
	if disk.Generation < old.Generation {
		return nil, fmt.Errorf("snapshots: on-disk manifest generation %d regressed below base generation %d", disk.Generation, old.Generation)
	}
	if disk.HistoryStagingResetEpoch != old.HistoryStagingResetEpoch {
		return nil, fmt.Errorf("snapshots: on-disk history staging reset epoch %d diverged from base epoch %d", disk.HistoryStagingResetEpoch, old.HistoryStagingResetEpoch)
	}
	if old.Chain != nil && disk.Chain != nil {
		oldChain, diskChain := *old.Chain, *disk.Chain
		normalizeChainIdentity(&oldChain)
		normalizeChainIdentity(&diskChain)
		if oldChain != diskChain {
			return nil, errors.New("snapshots: on-disk manifest chain identity conflicts with base manifest")
		}
	}
	if disk.Generation > old.Generation {
		return disk, nil
	}
	if old == disk {
		return old, nil
	}
	// Equal generation: retired_metadata_gc intentionally trims already-unlinked
	// entries from old.Retired (a strict subset of disk.Retired) without bumping
	// Generation prior to integrateWithManifest. Any other divergence (Segments,
	// LatestStateTxNum, VisibleTxStart/End, PagedDelegationCertified, or
	// non-subset Retired) adopts disk as the authoritative base.
	if disk.LatestStateTxNum != old.LatestStateTxNum ||
		disk.VisibleTxStart != old.VisibleTxStart ||
		disk.VisibleTxEnd != old.VisibleTxEnd ||
		disk.PagedDelegationCertified != old.PagedDelegationCertified ||
		!segmentRefSlicesEqual(disk.Segments, old.Segments) ||
		!segmentRefSliceIsSubset(old.Retired, disk.Retired) {
		return disk, nil
	}
	mergedProgress := mergeProgress(old.Progress, disk.Progress)
	chain := old.Chain
	if chain == nil && disk.Chain != nil {
		chain = disk.Chain
	}
	if progressEqual(mergedProgress, old.Progress) && chain == old.Chain {
		return old, nil
	}
	merged := *old
	merged.Progress = mergedProgress
	merged.Chain = chain
	return &merged, nil
}

func segmentRefSliceIsSubset(sub, super []SegmentRef) bool {
	if len(sub) > len(super) {
		return false
	}
	if len(sub) == len(super) && segmentRefSlicesEqual(sub, super) {
		return true
	}
	if len(sub) == 0 {
		return true
	}
	superCounts := make(map[SegmentRef]int, len(super))
	for _, ref := range super {
		superCounts[ref]++
	}
	for _, ref := range sub {
		if superCounts[ref] <= 0 {
			return false
		}
		superCounts[ref]--
	}
	return true
}

func progressEqual(a, b *Progress) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func segmentRefSlicesEqual(a, b []SegmentRef) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// validateEventLogCoveragePreserved ensures integrating event-log refs never
// silently retires a wider active event-log or event-log-index segment without
// incoming refs of the same kind completely covering its block range.
func validateEventLogCoveragePreserved(old *Manifest, refs []SegmentRef) error {
	if old == nil || len(refs) == 0 {
		return nil
	}
	hasEventLog := false
	for _, cand := range refs {
		if cand.normalizedDataset() == SegmentDatasetEventLog && (cand.Kind == SegmentEventLog || cand.Kind == SegmentEventLogIndex) {
			hasEventLog = true
			break
		}
	}
	if !hasEventLog {
		return nil
	}
	for _, ref := range old.Segments {
		if ref.normalizedDataset() != SegmentDatasetEventLog || (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) {
			continue
		}
		if !segmentOverlapsAnyFamily(ref, refs) {
			continue
		}
		var covering []SegmentRef
		for _, cand := range refs {
			if cand.normalizedDataset() == SegmentDatasetEventLog && cand.Kind == ref.Kind && cand.FromTxNum <= ref.ToTxNum && ref.FromTxNum <= cand.ToTxNum {
				covering = append(covering, cand)
			}
		}
		sort.Slice(covering, func(i, j int) bool {
			if covering[i].FromTxNum != covering[j].FromTxNum {
				return covering[i].FromTxNum < covering[j].FromTxNum
			}
			if covering[i].ToTxNum != covering[j].ToTxNum {
				return covering[i].ToTxNum < covering[j].ToTxNum
			}
			return covering[i].Path < covering[j].Path
		})
		coveredEnd := uint64(0)
		started := false
		for _, cand := range covering {
			if !started {
				if cand.FromTxNum > ref.FromTxNum {
					return fmt.Errorf("snapshots: event-log integration would retire wider active %s [%d,%d] without covering [%d,%d]", ref.Kind, ref.FromTxNum, ref.ToTxNum, ref.FromTxNum, cand.FromTxNum-1)
				}
				coveredEnd = cand.ToTxNum
				started = true
				continue
			}
			if coveredEnd < ^uint64(0) && cand.FromTxNum > coveredEnd+1 {
				return fmt.Errorf("snapshots: event-log integration would retire wider active %s [%d,%d] with uncovered gap [%d,%d]", ref.Kind, ref.FromTxNum, ref.ToTxNum, coveredEnd+1, cand.FromTxNum-1)
			}
			if cand.ToTxNum > coveredEnd {
				coveredEnd = cand.ToTxNum
			}
		}
		if !started || coveredEnd < ref.ToTxNum {
			return fmt.Errorf("snapshots: event-log integration would retire wider active %s [%d,%d] without covering suffix beyond %d", ref.Kind, ref.FromTxNum, ref.ToTxNum, coveredEnd)
		}
	}
	return nil
}

// isHistoryCoverageFamilyRef reports whether ref belongs to a cold history
// range family (history payload, inverted tx index, or history key accessor)
// whose replacement must cover the full range of any intersected active ref.
func isHistoryCoverageFamilyRef(ref SegmentRef) bool {
	if ref.Kind != SegmentHistory && ref.Kind != SegmentInverted && ref.Kind != SegmentAccessor {
		return false
	}
	if IsLatestAccessorRef(ref) {
		return false
	}
	if cfg, ok := DefaultDomainRegistry().ConfigForRef(ref); ok {
		return cfg.HasHistory
	}
	return ref.Kind == SegmentHistory || ref.Kind == SegmentInverted
}

// validateHistoryCoveragePreserved ensures integrating history refs never
// retires a wider active history payload/index/accessor segment unless incoming
// refs of the exact same (dataset, domain, kind) contiguously cover its full
// [FromTxNum, ToTxNum] span.
func validateHistoryCoveragePreserved(old *Manifest, refs []SegmentRef) error {
	if old == nil || len(refs) == 0 {
		return nil
	}
	hasHistory := false
	for _, cand := range refs {
		if isHistoryCoverageFamilyRef(cand) {
			hasHistory = true
			break
		}
	}
	if !hasHistory {
		return nil
	}
	for _, ref := range old.Segments {
		if !isHistoryCoverageFamilyRef(ref) {
			continue
		}
		if !segmentOverlapsAnyFamily(ref, refs) {
			continue
		}
		var covering []SegmentRef
		for _, cand := range refs {
			kindMatches := cand.Kind == ref.Kind ||
				(ref.Kind == SegmentInverted && cand.Kind == SegmentAccessor && cand.SelfIndexed && !IsLatestAccessorRef(cand))
			if cand.normalizedDataset() == ref.normalizedDataset() &&
				cand.Domain == ref.Domain &&
				kindMatches &&
				cand.FromTxNum <= ref.ToTxNum &&
				ref.FromTxNum <= cand.ToTxNum {
				covering = append(covering, cand)
			}
		}
		sort.Slice(covering, func(i, j int) bool {
			if covering[i].FromTxNum != covering[j].FromTxNum {
				return covering[i].FromTxNum < covering[j].FromTxNum
			}
			if covering[i].ToTxNum != covering[j].ToTxNum {
				return covering[i].ToTxNum < covering[j].ToTxNum
			}
			return covering[i].Path < covering[j].Path
		})
		coveredEnd := uint64(0)
		started := false
		for _, cand := range covering {
			if !started {
				if cand.FromTxNum > ref.FromTxNum {
					return fmt.Errorf("snapshots: history integration would retire wider active %s/%s [%d,%d] without covering [%d,%d]",
						ref.normalizedDataset(), ref.Kind, ref.FromTxNum, ref.ToTxNum, ref.FromTxNum, cand.FromTxNum-1)
				}
				coveredEnd = cand.ToTxNum
				started = true
				continue
			}
			if coveredEnd < ^uint64(0) && cand.FromTxNum > coveredEnd+1 {
				return fmt.Errorf("snapshots: history integration would retire wider active %s/%s [%d,%d] with uncovered gap [%d,%d]",
					ref.normalizedDataset(), ref.Kind, ref.FromTxNum, ref.ToTxNum, coveredEnd+1, cand.FromTxNum-1)
			}
			if cand.ToTxNum > coveredEnd {
				coveredEnd = cand.ToTxNum
			}
		}
		if !started || coveredEnd < ref.ToTxNum {
			return fmt.Errorf("snapshots: history integration would retire wider active %s/%s [%d,%d] without covering suffix beyond %d",
				ref.normalizedDataset(), ref.Kind, ref.FromTxNum, ref.ToTxNum, coveredEnd)
		}
	}
	return nil
}

// errStaleLatestCut identifies an incoming latest-state publication whose
// LatestStateTxNum regresses below the live production manifest's committed
// LatestStateTxNum (or LatestBuildTxNum), preventing a delayed first-time
// publication from replacing a newer latest cut.
var errStaleLatestCut = errors.New("snapshots: stale latest state cut")

func (a *Aggregator) integrateWithManifestModeLocked(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, pagedDelegationCertified *bool) (*Manifest, error) {
	return a.integrateWithManifestModeLockedWithSyncMode(visibleStart, visibleEnd, refs, old, pagedDelegationCertified, syncSnapshotDir, false)
}

func (a *Aggregator) integrateWithManifestModeLockedWithSync(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, pagedDelegationCertified *bool, syncDir func(string) error) (*Manifest, error) {
	return a.integrateWithManifestModeLockedWithSyncMode(visibleStart, visibleEnd, refs, old, pagedDelegationCertified, syncDir, false)
}

func (a *Aggregator) integrateWithManifestModeLockedWithSyncMode(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, pagedDelegationCertified *bool, syncDir func(string) error, coordinatedStaging bool) (*Manifest, error) {
	return a.integrateWithManifestModeLockedWithSyncModeAndGuard(visibleStart, visibleEnd, refs, old, pagedDelegationCertified, syncDir, coordinatedStaging, nil)
}

func (a *Aggregator) integrateWithManifestModeLockedWithSyncModeAndGuard(visibleStart, visibleEnd uint64, refs []SegmentRef, old *Manifest, pagedDelegationCertified *bool, syncDir func(string) error, coordinatedStaging bool, guard *verifiedManifestPublicationGuard) (*Manifest, error) {
	if a == nil || a.dir == "" {
		return nil, errors.New("snapshots: nil aggregator or empty directory")
	}
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	if visibleEnd < visibleStart {
		return nil, fmt.Errorf("snapshots: aggregate range [%d,%d] is inverted", visibleStart, visibleEnd)
	}
	if err := validateEventLogCoveragePreserved(old, refs); err != nil {
		return nil, err
	}
	if err := validateHistoryCoveragePreserved(old, refs); err != nil {
		return nil, err
	}
	latestCut := uint64(0)
	if old != nil {
		latestCut = old.LatestStateTxNum
	}
	newLatest, hasHistory := false, false
	for _, ref := range refs {
		if ref.Kind == SegmentLatest && ref.Dataset == SegmentDatasetCommitmentHead {
			newLatest = true
			latestCut = ref.ToTxNum
		}
		if cfg, ok := DefaultDomainRegistry().ConfigForRef(ref); ok && cfg.HasHistory && ref.Kind == SegmentHistory {
			hasHistory = true
		}
	}
	if newLatest && old != nil {
		if old.LatestStateTxNum > 0 && latestCut < old.LatestStateTxNum {
			return nil, fmt.Errorf("%w: incoming latest cut %d regresses below active manifest latest cut %d",
				errStaleLatestCut, latestCut, old.LatestStateTxNum)
		}
		if old.Progress != nil && old.Progress.LatestBuildTxNum > 0 && latestCut < old.Progress.LatestBuildTxNum {
			return nil, fmt.Errorf("%w: incoming latest cut %d regresses below active manifest latest build progress %d",
				errStaleLatestCut, latestCut, old.Progress.LatestBuildTxNum)
		}
	}
	if newLatest && !hasHistory {
		visibleStart, visibleEnd = 0, 0
		if old != nil {
			visibleStart, visibleEnd = old.VisibleTxStart, old.VisibleTxEnd
		}
	}
	for _, ref := range refs {
		from, to := visibleStart, visibleEnd
		if cfg, ok := DefaultDomainRegistry().ConfigForRef(ref); ok && cfg.HasLatest && latestCut > 0 && (ref.Kind == SegmentLatest || ref.Kind == SegmentAccessor || ref.Kind == SegmentBTree) {
			from, to = 0, latestCut
		}
		if err := validateSegment(ref, from, to); err != nil {
			return nil, err
		}
	}
	segmentCapacity, retiredCapacity := len(refs), 0
	if old != nil {
		segmentCapacity += len(old.Segments)
		retiredCapacity = len(old.Retired) + len(refs)
	}
	var segments []SegmentRef
	if segmentCapacity > 0 {
		segments = make([]SegmentRef, 0, segmentCapacity)
	}
	generation := uint64(1)
	var retired []SegmentRef
	if retiredCapacity > 0 {
		retired = make([]SegmentRef, 0, retiredCapacity)
	}
	var progress *Progress
	var chain *ChainIdentity
	var newlyRetired []SegmentRef
	if old != nil {
		if old.VisibleTxEnd > 0 {
			if visibleEnd == 0 {
				visibleStart = old.VisibleTxStart
			} else {
				visibleStart = min(visibleStart, old.VisibleTxStart)
			}
		}
		visibleEnd = max(visibleEnd, old.VisibleTxEnd)
		if old.Generation == ^uint64(0) {
			return nil, errors.New("snapshots: cold manifest generation overflow")
		}
		generation = old.Generation + 1
		progress = cloneProgress(old.Progress)
		chain = cloneChainIdentity(old.Chain)
		// Preserve carried-over retired multiplicity intact so bounded
		// retired-metadata GC sweeps accurately govern row removal budgets.
		retired = append(retired, old.Retired...)
		for _, ref := range old.Segments {
			if segmentOverlapsAnyFamily(ref, refs) {
				newlyRetired = append(newlyRetired, ref)
			} else {
				segments = append(segments, ref)
			}
		}
	}
	if len(newlyRetired) > 0 {
		seenRetired := make(map[segmentRefKey]struct{}, len(retired)+len(newlyRetired))
		for _, ref := range retired {
			seenRetired[makeSegmentRefKey(ref)] = struct{}{}
		}
		for _, ref := range newlyRetired {
			key := makeSegmentRefKey(ref)
			if _, ok := seenRetired[key]; ok {
				continue
			}
			seenRetired[key] = struct{}{}
			retired = append(retired, ref)
		}
	}
	// Append new refs after the already-sorted existing prefix so PublishManifest
	// sorts a nearly sorted slice instead of shifting everything from index 0.
	segments = append(segments, refs...)
	// These slices are already private to this integration. PublishManifest
	// performs the one required sort and validation before durable publication.
	manifest := &Manifest{
		Version: CurrentManifestVersion, CommitmentScheme: rawdb.LatestDomainCommitmentScheme, ElementVersion: rawdb.StateCommitmentElementVersion, Generation: generation, PublishedUnix: time.Now().Unix(),
		VisibleTxStart: visibleStart, VisibleTxEnd: visibleEnd, Segments: segments,
	}
	if old != nil {
		manifest.LatestStateTxNum = old.LatestStateTxNum
		manifest.SourceRows = old.SourceRows
	}
	newLatestCut := false
	for _, ref := range refs {
		if ref.Dataset == SegmentDatasetCommitmentHead && ref.Kind == SegmentLatest {
			manifest.LatestStateTxNum = ref.ToTxNum
			manifest.SourceRows = latestSourceRowCounts(refs, ref.ToTxNum)
			newLatestCut = true
		}
	}
	if old != nil {
		manifest.HistoryStagingResetEpoch = old.HistoryStagingResetEpoch
		if !newLatestCut {
			manifest.PagedDelegationCertified = old.PagedDelegationCertified
		}
	}
	if pagedDelegationCertified != nil {
		manifest.PagedDelegationCertified = *pagedDelegationCertified
	}
	manifest.Chain = chain
	manifest.Progress = mergeProgress(progress, progressFromRefs(refs, visibleEnd))
	manifest.Retired = retired

	if err := publishManifestLockedWithSyncModeAndGuard(a.dir, manifest, syncDir, coordinatedStaging, guard); err != nil {
		return nil, err
	}
	return manifest, nil
}

func UpdateHotPruneProgress(dir string, blockNum, txNum uint64) error {
	return updateManifestPruneProgress(dir, blockNum, txNum, 0)
}

// UpdateStateChangeIndexPruneProgress records the inclusive completed sweep.
func UpdateStateChangeIndexPruneProgress(dir string, blockNum uint64) error {
	return updateManifestPruneProgress(dir, 0, 0, blockNum)
}

// manifestProgressStageWriteMu serializes shared manifest progress stage writes
// across concurrent Runners and Aggregators so monotonic conditional updates
// cannot interleave and regress shared progress rows.
var manifestProgressStageWriteMu sync.Mutex

// stagingReadOnlyProbeStore adapts an ethdb.KeyValueReader into a read-only
// store accepted by rawdb.NewHistoryStagingManager solely for ReadResetIntent
// and CurrentEpoch authentication without ever writing to the underlying DB.
type stagingReadOnlyProbeStore struct {
	ethdb.KeyValueStore
	reader ethdb.KeyValueReader
}

func (s *stagingReadOnlyProbeStore) Get(key []byte) ([]byte, error) {
	if s.reader == nil {
		return nil, errors.New("snapshots: nil staging probe reader")
	}
	return s.reader.Get(key)
}

func (s *stagingReadOnlyProbeStore) Has(key []byte) (bool, error) {
	if s.reader == nil {
		return false, errors.New("snapshots: nil staging probe reader")
	}
	return s.reader.Has(key)
}

func (s *stagingReadOnlyProbeStore) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (s *stagingReadOnlyProbeStore) SyncKeyValue() error { return nil }

func checkDBHistoryStagingResetEpoch(reader ethdb.KeyValueReader, manifest *Manifest) error {
	if reader == nil || manifest == nil {
		return nil
	}
	identity, staged, err := rawdb.ReadHistoryStagingIdentity(reader)
	if err != nil || !staged {
		return err
	}
	probe, err := rawdb.NewHistoryStagingManager(
		&stagingReadOnlyProbeStore{reader: reader},
		&stagingReadOnlyProbeStore{},
		identity,
	)
	if err != nil {
		return err
	}
	intent, hasIntent, err := probe.ReadResetIntent()
	if err != nil {
		return err
	}
	if hasIntent {
		if !intent.Complete {
			return rawdb.ErrHistoryStagingResetting
		}
		epoch, err := probe.CurrentEpoch()
		if err != nil || epoch != intent.NewEpoch {
			return rawdb.ErrHistoryStagingConflict
		}
		if manifest.HistoryStagingResetEpoch < epoch {
			return fmt.Errorf("snapshots: refusing to write stage progress for pre-reset manifest epoch %d below active history staging reset epoch %d",
				manifest.HistoryStagingResetEpoch, epoch)
		}
		if manifest.HistoryStagingResetEpoch > epoch {
			return rawdb.ErrHistoryStagingConflict
		}
		return nil
	}
	currentEpoch, err := probe.CurrentEpoch()
	if err != nil {
		return err
	}
	if manifest.HistoryStagingResetEpoch > currentEpoch {
		return rawdb.ErrHistoryStagingConflict
	}
	return nil
}

func contiguousTxRangesEnd(ranges []TxRange, startTx uint64) uint64 {
	if len(ranges) == 0 {
		return 0
	}
	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].From == ranges[j].From {
			return ranges[i].To < ranges[j].To
		}
		return ranges[i].From < ranges[j].From
	})
	next := startTx
	var visibleEnd uint64
	for _, r := range ranges {
		if r.To < next {
			continue
		}
		if r.From > next {
			break
		}
		visibleEnd = r.To
		if r.To == ^uint64(0) {
			break
		}
		next = r.To + 1
	}
	return visibleEnd
}

// manifestHistoryCoverageOrigin returns the unified contiguous history coverage
// start transaction for m, aligning coldSnapshotVisibleTxEndFromManifest,
// contiguousCoverageBoundForManifest, WriteSnapshotInstallProgress, and hot
// pruning (core/state/pruning/worker.go): windowed manifests with an explicit
// VisibleTxStart > 0 start at VisibleTxStart; genesis-rooted and unset manifests
// start at transaction 1.
func manifestHistoryCoverageOrigin(m *Manifest) uint64 {
	if m != nil && m.VisibleTxStart > 0 {
		return m.VisibleTxStart
	}
	return 1
}

// contiguousCoverageBoundForManifest derives a gap-safe upper bound for every
// Progress field from live's actual active segments and persisted Progress.
// History and history-accessor coverage MUST be contiguous from the unified
// coverage origin (and never weaker than requiredStart when validating a
// replacement manifest against a caller's proposed manifest) so neither internal
// gaps (e.g. [1,50]+[151,200]) nor leading gaps (e.g. [151,200] when
// VisibleTxStart=1 or replacing a VisibleTxStart=1 manifest) can authorize
// advancing StageSnapshotHistory, StageSnapshotAccessor, or StageSnapshotHotPrune
// past contiguous coverage.
func contiguousCoverageBoundForManifest(live *Manifest) *Progress {
	return contiguousCoverageBoundForManifestFrom(live, 0)
}

func contiguousCoverageBoundForManifestFrom(live *Manifest, requiredStart uint64) *Progress {
	if live == nil {
		return nil
	}
	if len(live.Segments) == 0 {
		return cloneProgress(live.Progress)
	}
	startTx := manifestHistoryCoverageOrigin(live)
	if requiredStart > 0 && requiredStart < startTx {
		startTx = requiredStart
	}
	registry := DefaultDomainRegistry()
	historyRanges := make(map[SegmentDataset][]TxRange)
	histAccessorRanges := make(map[SegmentDataset][]TxRange)
	var latestBound uint64
	var commitBound uint64
	var latestAccessorBound uint64
	hasHistorySegments := false

	for _, ref := range live.Segments {
		cfg, ok := registry.ConfigForRef(ref)
		switch ref.Kind {
		case SegmentLatest:
			latestBound = max(latestBound, ref.ToTxNum)
			if ok && cfg.TracksCommitmentFlush {
				commitBound = max(commitBound, ref.ToTxNum)
			}
		case SegmentHistory:
			if ok && cfg.HasHistory {
				hasHistorySegments = true
				historyRanges[cfg.Dataset] = append(historyRanges[cfg.Dataset], TxRange{From: ref.FromTxNum, To: ref.ToTxNum})
			}
		case SegmentAccessor:
			if ok && cfg.HasHistory && cfg.HasHistoryAccessor {
				histAccessorRanges[cfg.Dataset] = append(histAccessorRanges[cfg.Dataset], TxRange{From: ref.FromTxNum, To: ref.ToTxNum})
			} else if IsLatestAccessorRef(ref) {
				latestAccessorBound = max(latestAccessorBound, ref.ToTxNum)
			}
		case SegmentBTree:
			if IsLatestBTreeRef(ref) {
				latestAccessorBound = max(latestAccessorBound, ref.ToTxNum)
			}
		}
	}

	var historyBound uint64
	for _, ranges := range historyRanges {
		historyBound = max(historyBound, contiguousTxRangesEnd(ranges, startTx))
	}
	var histAccessorBound uint64
	for ds, ranges := range histAccessorRanges {
		dsHistEnd := contiguousTxRangesEnd(historyRanges[ds], startTx)
		dsAccEnd := min(contiguousTxRangesEnd(ranges, startTx), dsHistEnd)
		histAccessorBound = max(histAccessorBound, dsAccEnd)
	}
	if latestBound > 0 && latestAccessorBound > latestBound {
		latestAccessorBound = latestBound
	} else if latestBound == 0 {
		latestAccessorBound = 0
	}
	accessorBound := max(histAccessorBound, latestAccessorBound)
	if commitBound > latestBound {
		commitBound = latestBound
	}

	capWithPersisted := func(segBound, persisted uint64) uint64 {
		if persisted > 0 {
			return min(segBound, persisted)
		}
		return segBound
	}
	var p Progress
	if live.Progress != nil {
		p.LatestBuildTxNum = capWithPersisted(latestBound, live.Progress.LatestBuildTxNum)
		p.HistoryBuildTxNum = capWithPersisted(historyBound, live.Progress.HistoryBuildTxNum)
		p.AccessorBuildTxNum = capWithPersisted(accessorBound, live.Progress.AccessorBuildTxNum)
		p.CommitmentFlushTxNum = capWithPersisted(commitBound, live.Progress.CommitmentFlushTxNum)
		p.HotPruneTxNum = live.Progress.HotPruneTxNum
		if hasHistorySegments {
			p.HotPruneTxNum = min(p.HotPruneTxNum, p.HistoryBuildTxNum)
		}
		p.HotPruneBlockNum = live.Progress.HotPruneBlockNum
		p.StateChangeIndexPruneBlockNum = live.Progress.StateChangeIndexPruneBlockNum
	} else {
		p.LatestBuildTxNum = latestBound
		p.HistoryBuildTxNum = historyBound
		p.AccessorBuildTxNum = accessorBound
		p.CommitmentFlushTxNum = commitBound
	}
	return &p
}

// clampProgressToManifest bounds proposed progress fields to what live still
// contiguously covers so a same-epoch manifest replacement with shorter or
// gapped coverage never allows a stale writer to persist higher stage rows.
func clampProgressToManifest(proposed *Progress, live *Manifest) *Progress {
	return clampProgressToManifestFrom(proposed, live, 0)
}

func clampProgressToManifestFrom(proposed *Progress, live *Manifest, requiredStart uint64) *Progress {
	if proposed == nil {
		return nil
	}
	if live == nil {
		return &Progress{}
	}
	liveBound := contiguousCoverageBoundForManifestFrom(live, requiredStart)
	if liveBound == nil {
		return &Progress{}
	}
	return &Progress{
		LatestBuildTxNum:              min(proposed.LatestBuildTxNum, liveBound.LatestBuildTxNum),
		HistoryBuildTxNum:             min(proposed.HistoryBuildTxNum, liveBound.HistoryBuildTxNum),
		AccessorBuildTxNum:            min(proposed.AccessorBuildTxNum, liveBound.AccessorBuildTxNum),
		CommitmentFlushTxNum:          min(proposed.CommitmentFlushTxNum, liveBound.CommitmentFlushTxNum),
		HotPruneTxNum:                 min(proposed.HotPruneTxNum, liveBound.HotPruneTxNum),
		HotPruneBlockNum:              min(proposed.HotPruneBlockNum, liveBound.HotPruneBlockNum),
		StateChangeIndexPruneBlockNum: min(proposed.StateChangeIndexPruneBlockNum, liveBound.StateChangeIndexPruneBlockNum),
	}
}

func WriteManifestProgressStages(db ethdb.KeyValueWriter, progress *Progress) error {
	if db == nil {
		return nil
	}
	manifestProgressStageWriteMu.Lock()
	defer manifestProgressStageWriteMu.Unlock()
	return writeManifestProgressStagesLocked(db, progress)
}

func writeManifestProgressStagesLocked(db ethdb.KeyValueWriter, progress *Progress) error {
	if db == nil {
		return nil
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return errors.New("snapshots: monotonic manifest progress stage write requires readable database")
	}
	return writeManifestProgressStagesMonotonic(rawDBStageProgressStore{reader: reader, writer: db}, progress)
}

// writeManifestProgressStagesForManifest binds shared progress writes to the
// live manifest's HistoryStagingResetEpoch under manifestProgressStageWriteMu
// -> manifestPublicationMu so stale pre-reset bookkeeping never re-inflates
// rows cleared by IsolateHistoryStagingResetColdTail and ordinary publishers
// cannot interleave between manifest authentication and DB writes.
func writeManifestProgressStagesForManifest(db ethdb.KeyValueWriter, dir string, manifest *Manifest) error {
	if db == nil || manifest == nil {
		return nil
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return errors.New("snapshots: manifest progress stage write requires readable database")
	}
	manifestProgressStageWriteMu.Lock()
	defer manifestProgressStageWriteMu.Unlock()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	progressToWrite := manifest.Progress
	liveManifest := manifest
	if dir != "" {
		current, err := loadProductionManifestReadOnly(dir)
		if err != nil {
			return err
		}
		if current.HistoryStagingResetEpoch > manifest.HistoryStagingResetEpoch {
			return nil
		}
		if current.HistoryStagingResetEpoch < manifest.HistoryStagingResetEpoch {
			return fmt.Errorf("snapshots: on-disk history staging reset epoch %d regressed below committed epoch %d",
				current.HistoryStagingResetEpoch, manifest.HistoryStagingResetEpoch)
		}
		liveManifest = current
		progressToWrite = clampProgressToManifestFrom(manifest.Progress, current, manifestHistoryCoverageOrigin(manifest))
	}
	if err := checkDBHistoryStagingResetEpoch(reader, liveManifest); err != nil {
		return err
	}
	return writeManifestProgressStagesLocked(db, progressToWrite)
}

func writeSnapshotBuildStageMonotonic(writer ethdb.KeyValueWriter, stage rawdb.StageID, blockNum uint64, blockHash common.Hash) error {
	if writer == nil {
		return nil
	}
	manifestProgressStageWriteMu.Lock()
	defer manifestProgressStageWriteMu.Unlock()
	return writeSnapshotBuildStageMonotonicLocked(writer, stage, blockNum, blockHash)
}

func writeSnapshotBuildStageMonotonicLocked(writer ethdb.KeyValueWriter, stage rawdb.StageID, blockNum uint64, blockHash common.Hash) error {
	if writer == nil {
		return nil
	}
	reader, ok := writer.(ethdb.KeyValueReader)
	if !ok {
		return fmt.Errorf("snapshots: monotonic %s stage write requires readable database", stage)
	}
	existing, exists, err := rawdb.ReadStageProgressRow(reader, stage)
	if err != nil {
		return err
	}
	if exists && existing.BlockNum > blockNum {
		return nil
	}
	if exists && existing.BlockNum == blockNum && existing.HasBlockHash && existing.BlockHash == blockHash {
		return nil
	}
	return writeSnapshotBuildStage(writer, stage, blockNum, blockHash)
}

func WriteSnapshotInstallProgress(db ethdb.KeyValueWriter, manifest *Manifest) (*Progress, error) {
	if db == nil || manifest == nil {
		return nil, nil
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return nil, errors.New("snapshots: WriteSnapshotInstallProgress requires readable database")
	}
	manifestProgressStageWriteMu.Lock()
	defer manifestProgressStageWriteMu.Unlock()
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	if err := checkDBHistoryStagingResetEpoch(reader, manifest); err != nil {
		return nil, err
	}
	progress := progressForInstalledManifest(manifest)
	rows, err := snapshotInstallProgressRows(db, progress, manifest)
	if err != nil {
		return nil, err
	}
	toWrite := rows
	if len(rows) > 0 {
		filtered := make([]rawdb.StageProgress, 0, len(rows))
		for _, row := range rows {
			existing, exists, readErr := rawdb.ReadStageProgressRow(reader, row.Stage)
			if readErr != nil {
				return nil, readErr
			}
			if exists && existing.BlockNum > row.BlockNum {
				continue
			}
			if exists && existing.BlockNum == row.BlockNum && existing.HasBlockHash == row.HasBlockHash && existing.BlockHash == row.BlockHash {
				continue
			}
			filtered = append(filtered, row)
		}
		toWrite = filtered
	}
	if len(toWrite) > 0 {
		if err := rawdb.WriteStageProgressRows(db, toWrite); err != nil {
			return nil, err
		}
	}
	return progress, nil
}

func snapshotInstallProgressRows(db ethdb.KeyValueWriter, progress *Progress, manifest *Manifest) ([]rawdb.StageProgress, error) {
	rows := manifestProgressStageRows(progress)
	if manifest.VisibleTxEnd > 0 {
		rows = append(rows, rawdb.StageProgress{
			Stage:    rawdb.StageSnapshotInstall,
			BlockNum: manifest.VisibleTxEnd,
		})
	}
	// Event files can legitimately lead the state cut. Installing them must
	// not publish an execution/event stage beyond the authenticated restored
	// HEAD, nor require canonical rows that have not been replayed yet.
	eventManifest := manifest
	var headCap uint64
	var hasHeadCap bool
	if reader, ok := db.(ethdb.KeyValueReader); ok {
		head, present, err := rawdb.ReadStateCommitmentHead(reader)
		if err != nil {
			return nil, err
		}
		if present {
			headCap = head.BlockNum
			hasHeadCap = true
			eventManifest = eventManifestAtBlock(manifest, headCap)
		}
	}
	publishEventStage := true
	if reader, ok := db.(ethdb.KeyValueReader); ok {
		legacyStateCoupled := manifest.LatestStateTxNum > 0 && manifest.VisibleTxEnd > 0
		verifyAnchored := func(n uint64, expected common.Hash) (bool, error) {
			got, present, err := snapshotStageBoundaryHash(reader, rawdb.StageSnapshotEventLogBuild, n)
			if err != nil || !present {
				return false, err
			}
			if got != expected {
				return false, fmt.Errorf("snapshots: restored event source block %d hash does not match canonical", n)
			}
			return true, nil
		}
		var legacyLoaded bool
		var legacyBoundary uint64
		var legacyErr error
		getLegacyBoundary := func() (uint64, error) {
			if !legacyLoaded {
				legacyLoaded = true
				b, err := readVerifiedLegacyEventStateBoundaryFromDB(reader)
				if err != nil {
					legacyErr = err
				} else {
					if hasHeadCap && b > headCap {
						b = headCap
					}
					legacyBoundary = b
				}
			}
			return legacyBoundary, legacyErr
		}
		refs := eventLogRefs(eventManifest)
		if !legacyStateCoupled {
			policy := eventCanonicalScopePolicy{verify: verifyAnchored}
			if verified, err := verifyEventSourceRefsWithPolicy(refs, 1, ^uint64(0), policy); err != nil {
				return nil, err
			} else if !verified {
				return nil, errors.New("snapshots: restored event source canonical boundary unavailable")
			}
		} else {
			// Legacy state-coupled catalogs may contain unanchored V4 event
			// payloads before a verified StageSnapshotBuild row exists on a
			// fresh target. Always authenticate every anchored payload (failing
			// closed on malformed hash, hash mismatch, or missing canonical
			// boundary), and enforce verified StageSnapshotBuild authority
			// (capped at the restored HEAD) for unanchored payloads—deferring
			// StageSnapshotEventLogBuild advancement when no verified state-
			// build boundary covers them yet.
			for _, ref := range refs {
				if ref.SourceBlockHash != "" {
					hash, err := parseEventSourceBlockHash(ref.SourceBlockHash)
					if err != nil {
						return nil, err
					}
					ok, err := verifyAnchored(ref.ToTxNum, hash)
					if err != nil {
						return nil, err
					}
					if !ok {
						return nil, errors.New("snapshots: restored event source canonical boundary unavailable")
					}
					continue
				}
				boundary, err := getLegacyBoundary()
				if err != nil {
					return nil, err
				}
				if boundary == 0 || ref.ToTxNum > boundary {
					publishEventStage = false
				}
			}
		}
	}
	if publishEventStage {
		eventRow, ok, err := eventLogBuildStageProgress(db, eventManifest)
		if err != nil {
			return nil, err
		}
		if ok {
			rows = append(rows, eventRow)
		}
	}
	return rows, nil
}

func manifestProgressStageRows(progress *Progress) []rawdb.StageProgress {
	if progress == nil {
		return nil
	}
	stages := []rawdb.StageProgress{
		{Stage: rawdb.StageSnapshotLatest, BlockNum: progress.LatestBuildTxNum},
		{Stage: rawdb.StageSnapshotHistory, BlockNum: progress.HistoryBuildTxNum},
		{Stage: rawdb.StageSnapshotAccessor, BlockNum: progress.AccessorBuildTxNum},
		{Stage: rawdb.StageSnapshotCommitmentFlush, BlockNum: progress.CommitmentFlushTxNum},
		{Stage: rawdb.StageSnapshotHotPrune, BlockNum: progress.HotPruneTxNum},
	}
	rows := make([]rawdb.StageProgress, 0, len(stages))
	for _, row := range stages {
		if row.BlockNum == 0 {
			continue
		}
		rows = append(rows, row)
	}
	return rows
}

func writeManifestProgressStages(store stageProgressStore, progress *Progress) error {
	if store == nil {
		return nil
	}
	for _, row := range manifestProgressStageRows(progress) {
		if err := store.Write(row.Stage, row.BlockNum); err != nil {
			return err
		}
	}
	return nil
}

func writeManifestProgressStagesMonotonic(store stageProgressStore, progress *Progress) error {
	if store == nil {
		return nil
	}
	for _, row := range manifestProgressStageRows(progress) {
		existing, exists, err := store.Read(row.Stage)
		if err != nil {
			return err
		}
		if exists && existing.BlockNum >= row.BlockNum {
			continue
		}
		if err := store.Write(row.Stage, row.BlockNum); err != nil {
			return err
		}
	}
	return nil
}

type eventLogBlockRange struct {
	from uint64
	to   uint64
}

var eventLogBlockRangePool = sync.Pool{
	New: func() any {
		s := make([]eventLogBlockRange, 0, 256)
		return &s
	},
}

func eventLogBuildBlockFromManifest(manifest *Manifest) (uint64, bool) {
	return eventLogBuildBlockFromManifestUpTo(manifest, ^uint64(0))
}

// eventLogBuildBlockFromManifestUpTo computes the continuous jointly indexed
// event-log frontier using only segments whose ToTxNum <= maxBlock, without
// cloning or allocating a filtered manifest.
func eventLogBuildBlockFromManifestUpTo(manifest *Manifest, maxBlock uint64) (uint64, bool) {
	if manifest == nil {
		return 0, false
	}
	var eventCount, indexCount int
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.ToTxNum > maxBlock || (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) || ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		if ref.Kind == SegmentEventLog {
			eventCount++
		} else {
			indexCount++
		}
	}
	if eventCount == 0 || indexCount == 0 {
		return 0, false
	}
	// Frontier computation uses only bounds. Keep these ranges private to this
	// call; full references, including their path ordering, remain unchanged.
	total := eventCount + indexCount
	bufPtr := eventLogBlockRangePool.Get().(*[]eventLogBlockRange)
	if cap(*bufPtr) < total {
		*bufPtr = make([]eventLogBlockRange, total)
	} else {
		*bufPtr = (*bufPtr)[:total]
	}
	defer func() {
		if cap(*bufPtr) <= 1<<20 {
			*bufPtr = (*bufPtr)[:0]
			eventLogBlockRangePool.Put(bufPtr)
		}
	}()
	ranges := *bufPtr
	events, indexes := ranges[:eventCount:eventCount], ranges[eventCount:]
	var eventPos, indexPos int
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.ToTxNum > maxBlock || (ref.Kind != SegmentEventLog && ref.Kind != SegmentEventLogIndex) || ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		bounds := eventLogBlockRange{from: ref.FromTxNum, to: ref.ToTxNum}
		if ref.Kind == SegmentEventLog {
			events[eventPos] = bounds
			eventPos++
		} else {
			indexes[indexPos] = bounds
			indexPos++
		}
	}
	continuous := func(refs []eventLogBlockRange, limit uint64) (uint64, bool) {
		slices.SortFunc(refs, func(a, b eventLogBlockRange) int {
			if a.from < b.from || (a.from == b.from && a.to < b.to) {
				return -1
			}
			if a == b {
				return 0
			}
			return 1
		})
		next := uint64(1)
		for _, ref := range refs {
			if ref.to < next {
				continue
			}
			if ref.from > next {
				break
			}
			if ref.to >= limit {
				return limit, true // includes MaxUint64 without overflowing next
			}
			next = ref.to + 1
		}
		if next == 1 {
			return 0, false
		}
		return next - 1, true
	}
	block, ok := continuous(events, ^uint64(0))
	if !ok {
		return 0, false
	}
	return continuous(indexes, block)
}

func eventLogCoverageBlockFromRefs(refs []SegmentRef, fromBlock uint64) (uint64, bool) {
	sortSegmentRefsAscending(refs)
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			break
		}
		if ref.ToTxNum == ^uint64(0) {
			return ref.ToTxNum, true
		}
		next = ref.ToTxNum + 1
	}
	if next == fromBlock {
		return 0, false
	}
	return next - 1, true
}

func eventLogIndexedCoverageBlockFromRefs(indexRefs []SegmentRef, fromBlock, maxBlock uint64) (uint64, bool) {
	if maxBlock < fromBlock {
		return 0, false
	}
	sortSegmentRefsAscending(indexRefs)
	next := fromBlock
	for _, ref := range indexRefs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			break
		}
		if ref.ToTxNum >= maxBlock {
			return maxBlock, true
		}
		if ref.ToTxNum == ^uint64(0) {
			return 0, false
		}
		next = ref.ToTxNum + 1
	}
	if next == fromBlock {
		return 0, false
	}
	return next - 1, true
}

func progressForInstalledManifest(manifest *Manifest) *Progress {
	if manifest == nil {
		return nil
	}
	return contiguousCoverageBoundForManifest(manifest)
}

func progressFromRefs(refs []SegmentRef, _ uint64) *Progress {
	if len(refs) == 0 {
		return nil
	}
	var p Progress
	registry := DefaultDomainRegistry()
	for _, ref := range refs {
		cfg, ok := registry.ConfigForRef(ref)
		switch ref.Kind {
		case SegmentLatest:
			p.LatestBuildTxNum = max(p.LatestBuildTxNum, ref.ToTxNum)
			if ok && cfg.TracksCommitmentFlush {
				p.CommitmentFlushTxNum = max(p.CommitmentFlushTxNum, ref.ToTxNum)
			}
		case SegmentAccessor, SegmentBTree:
			p.AccessorBuildTxNum = max(p.AccessorBuildTxNum, ref.ToTxNum)
		case SegmentHistory:
			if ok && cfg.HasHistory {
				p.HistoryBuildTxNum = max(p.HistoryBuildTxNum, ref.ToTxNum)
			}
		}
	}
	if p == (Progress{}) {
		return nil
	}
	return &p
}

func mergeProgress(base, update *Progress) *Progress {
	if base == nil {
		return cloneProgress(update)
	}
	out := *base
	if update == nil {
		return &out
	}
	out.LatestBuildTxNum = max(out.LatestBuildTxNum, update.LatestBuildTxNum)
	out.HistoryBuildTxNum = max(out.HistoryBuildTxNum, update.HistoryBuildTxNum)
	out.AccessorBuildTxNum = max(out.AccessorBuildTxNum, update.AccessorBuildTxNum)
	out.CommitmentFlushTxNum = max(out.CommitmentFlushTxNum, update.CommitmentFlushTxNum)
	out.HotPruneTxNum = max(out.HotPruneTxNum, update.HotPruneTxNum)
	out.HotPruneBlockNum = max(out.HotPruneBlockNum, update.HotPruneBlockNum)
	out.StateChangeIndexPruneBlockNum = max(out.StateChangeIndexPruneBlockNum, update.StateChangeIndexPruneBlockNum)
	return &out
}

func cloneProgress(progress *Progress) *Progress {
	if progress == nil {
		return nil
	}
	out := *progress
	return &out
}

func aggregationKVDomains(db ethdb.Iteratee, configured []kvdomains.KVDomain) ([]kvdomains.KVDomain, error) {
	return aggregationKVDomainsContext(context.Background(), db, configured)
}

func aggregationKVDomainsContext(ctx context.Context, db ethdb.Iteratee, configured []kvdomains.KVDomain) ([]kvdomains.KVDomain, error) {
	if len(configured) != 0 {
		return normalizeAggregationKVDomains(configured)
	}
	seen := make(map[kvdomains.KVDomain]struct{})
	if err := rawdb.IterateStateKVLatestRowsContext(ctx, db, func(row rawdb.StateKVLatestRow) (bool, error) {
		seen[row.Domain] = struct{}{}
		return true, nil
	}); err != nil {
		return nil, err
	}
	out := make([]kvdomains.KVDomain, 0, len(seen))
	for domain := range seen {
		out = append(out, domain)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func normalizeAggregationKVDomains(domains []kvdomains.KVDomain) ([]kvdomains.KVDomain, error) {
	seen := make(map[kvdomains.KVDomain]struct{}, len(domains))
	out := make([]kvdomains.KVDomain, 0, len(domains))
	for _, domain := range domains {
		if !kvdomains.IsRegistered(domain) {
			return nil, fmt.Errorf("snapshots: unregistered kv latest domain %#04x", uint16(domain))
		}
		if _, ok := seen[domain]; ok {
			continue
		}
		seen[domain] = struct{}{}
		out = append(out, domain)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func aggregatePath(base string, opts AggregatorBuildOptions) string {
	return fmt.Sprintf("%s-%d-%d.json", base, opts.FromTxNum, opts.ToTxNum)
}

func aggregateLatestPath(base string, opts AggregatorBuildOptions, ext string) string {
	if ext == "" {
		ext = ".seg"
	}
	return fmt.Sprintf("%s-%d-%d%s", base, opts.FromTxNum, opts.ToTxNum, ext)
}

func segmentOverlapsAnyFamily(ref SegmentRef, refs []SegmentRef) bool {
	for _, candidate := range refs {
		if ref.normalizedDataset() != candidate.normalizedDataset() || ref.Domain != candidate.Domain {
			continue
		}
		if ref.Kind != candidate.Kind &&
			!(IsLatestAccessorRef(ref) && (candidate.Kind == SegmentLatest || candidate.Kind == SegmentBTree)) &&
			!(IsLatestAccessorRef(candidate) && (ref.Kind == SegmentLatest || ref.Kind == SegmentBTree)) &&
			!(ref.Kind == SegmentInverted && candidate.Kind == SegmentAccessor && candidate.SelfIndexed && !IsLatestAccessorRef(candidate)) {
			continue
		}
		if (ref.Kind == SegmentSmallSystemHistoryRouting || ref.Kind == SegmentSystemHistoryRouting) && candidate.Kind == ref.Kind {
			return true // one global exact index, including after source replacement
		}
		if ref.FromTxNum <= candidate.ToTxNum && candidate.FromTxNum <= ref.ToTxNum {
			return true
		}
	}
	return false
}

func dedupeSegmentRefs(refs []SegmentRef) []SegmentRef {
	out := dedupeSegmentRefsInPlace(append([]SegmentRef(nil), refs...))
	sortSegments(out)
	return out
}

func makeSegmentRefKey(ref SegmentRef) segmentRefKey {
	return segmentRefKey{
		dataset:  ref.normalizedDataset(),
		domain:   ref.Domain,
		kind:     ref.Kind,
		from:     ref.FromTxNum,
		to:       ref.ToTxNum,
		path:     ref.Path,
		size:     ref.Size,
		checksum: ref.Checksum,
	}
}

// The caller must own refs. Publication sorts this result together with the
// active catalog, avoiding another full retired-catalog copy and sort.
func dedupeSegmentRefsInPlace(refs []SegmentRef) []SegmentRef {
	if len(refs) == 0 {
		return nil
	}
	seen := make(map[segmentRefKey]struct{}, len(refs))
	out := refs[:0]
	for _, ref := range refs {
		key := makeSegmentRefKey(ref)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, ref)
	}
	return out
}

type segmentRefKey struct {
	dataset  SegmentDataset
	domain   kvdomains.KVDomain
	kind     SegmentKind
	from     uint64
	to       uint64
	path     string
	size     uint64
	checksum string
}
