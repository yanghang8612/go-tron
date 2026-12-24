package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

type VerifyManifestOptions struct {
	Context       context.Context
	ExpectedChain *ChainIdentity
	// StateDomainHistoryVerifier replaces the default exhaustive verifier for
	// state-domain history/index/accessor triples. The callback owns physical
	// authentication as well as semantic coverage; delegated refs are therefore
	// not checked individually before the callback runs. This is used by the
	// local lifecycle to reuse its content-addressed verification cache.
	StateDomainHistoryVerifier StateDomainHistoryVerifier
	CheckRetired               bool
	RequireRegistered          bool
	RequireChecksums           bool
	ETL                        RestoreETLOptions
}

type StateDomainHistoryVerifier func(context.Context, string, *Manifest, SegmentRef) error

type ManifestVerificationReport struct {
	ActiveSegments  int
	RetiredSegments int
}

type RestoreVerifiedLatestResult struct {
	Verification  ManifestVerificationReport
	RestoredTxNum uint64
}

type RestoreVerifiedHistoryResult struct {
	Verification     ManifestVerificationReport
	FromTxNum        uint64
	ToTxNum          uint64
	ChangesRestored  uint64
	TxRangesRestored uint64
}

type RestoreVerifiedSnapshotResult struct {
	Verification     ManifestVerificationReport
	RestoredTxNum    uint64
	ChangesRestored  uint64
	TxRangesRestored uint64
	Progress         *Progress
}

type VerifyRestoredSnapshotBoundaryOptions struct {
	RequireIndependentCommitmentRoot bool
	RebuildCommitmentRoot            func() (common.Hash, error)
}

type RestoreVerifiedSnapshotOptions struct {
	// BeforePublish validates/prepares chain payload while HEAD remains unpublished.
	BeforePublish func(ethdb.KeyValueStore, *Manifest) error
	// FinalMetadata joins required chain metadata to the final HEAD publication batch.
	FinalMetadata func(ethdb.KeyValueWriter, rawdb.StateCommitmentHead) error
	Boundary      VerifyRestoredSnapshotBoundaryOptions
	ETL           RestoreETLOptions
	// Profile and WindowBlocks enable OtterSync-style selective restore (for
	// example full/minimal/blocks), skipping pruned historical state-domain
	// segments while keeping full signed-manifest and MuHash HEAD verification.
	Profile      FetchProfile
	WindowBlocks uint64
}

// VerifyManifestFiles loads the production manifest in dir and verifies every
// active segment file it references. Registered segment families are checked by
// their format-aware checker; unregistered legacy refs fall back to path, size,
// and optional checksum validation unless RequireRegistered is set.
func VerifyManifestFiles(dir string, opts VerifyManifestOptions) (*ManifestVerificationReport, error) {
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	return VerifyLoadedManifestFiles(dir, manifest, opts)
}

// VerifyRemoteManifestFiles is the strict pre-install check for Erigon-style
// snapshot bootstrap catalogs. It rejects manifests that lack chain identity,
// reference unknown segment families, or omit per-file checksums.
func VerifyRemoteManifestFiles(dir string, expected ChainIdentity) (*ManifestVerificationReport, error) {
	_, report, err := VerifyRemoteProductionManifest(dir, expected)
	return report, err
}

func VerifyRemoteProductionManifest(dir string, expected ChainIdentity) (*Manifest, *ManifestVerificationReport, error) {
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, nil, err
	}
	// Accept legacy state-coupled V4 manifests whose unanchored event-log
	// segments sit below restored state, while strictly rejecting malformed
	// anchors everywhere and missing anchors on event-only/uncoupled catalogs.
	legacyStateCoupled := manifest.LatestStateTxNum > 0 && manifest.VisibleTxEnd > 0
	for _, ref := range manifest.Segments {
		if ref.Kind != SegmentEventLog || ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		if ref.SourceBlockHash == "" && legacyStateCoupled {
			continue
		}
		if _, err := parseEventSourceBlockHash(ref.SourceBlockHash); err != nil {
			return nil, nil, fmt.Errorf("snapshots: event source anchor %q [%d,%d]: %w", ref.Path, ref.FromTxNum, ref.ToTxNum, err)
		}
	}
	report, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{
		ExpectedChain:     &expected,
		RequireRegistered: true,
		RequireChecksums:  true,
	})
	if err != nil {
		return nil, nil, err
	}
	return manifest, report, nil
}

// RestoreLatestFromVerifiedManifest performs the strict remote-manifest
// pre-install verification and restores all latest-domain segments visible at
// the manifest boundary into db. It is intentionally limited to latest-domain
// state; callers still own chain/freezer installation and sync resumption.
func RestoreLatestFromVerifiedManifest(db ethdb.KeyValueWriter, dir string, expected ChainIdentity) (*RestoreVerifiedLatestResult, error) {
	return RestoreLatestFromVerifiedManifestWithOptions(db, dir, expected, RestoreVerifiedSnapshotOptions{})
}

func RestoreLatestFromVerifiedManifestWithOptions(db ethdb.KeyValueWriter, dir string, expected ChainIdentity, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedLatestResult, error) {
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, err
	}
	manifest, report, err := VerifyRemoteProductionManifest(dir, expected)
	if err != nil {
		return nil, err
	}
	if err := rootBinding.verify("verified latest restore"); err != nil {
		return nil, err
	}
	return restoreLatestFromVerifiedManifestBoundWithOptions(db, dir, &rootBinding, manifest, *report, opts)
}

func restoreLatestFromVerifiedManifestWithOptions(db ethdb.KeyValueWriter, dir string, manifest *Manifest, report ManifestVerificationReport, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedLatestResult, error) {
	return restoreLatestFromVerifiedManifestBoundWithOptions(db, dir, nil, manifest, report, opts)
}

func restoreLatestFromVerifiedManifestBoundWithOptions(db ethdb.KeyValueWriter, dir string, rootBinding *authenticatedSnapshotRootBinding, manifest *Manifest, report ManifestVerificationReport, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedLatestResult, error) {
	var binding authenticatedSnapshotRootBinding
	if rootBinding != nil {
		binding = *rootBinding
	} else {
		var err error
		binding, err = captureAuthenticatedSnapshotRootBinding(dir)
		if err != nil {
			return nil, err
		}
	}
	mgr, err := OpenPinnedManager(dir, manifest)
	if err != nil {
		return nil, err
	}
	manifest = mgr.Manifest()
	if manifest == nil {
		return nil, fmt.Errorf("snapshots: manifest missing after verification")
	}
	// Catalog identity does not certify the delegation representation. Never
	// let imported state inherit a fresh target's paged-layout admission bit.
	if manifest.LatestStateTxNum == 0 {
		return nil, fmt.Errorf("snapshots: full restore requires authenticated latest source/HEAD cut")
	}
	staged, err := newUnpublishedRestore(db)
	if err != nil {
		return nil, err
	}
	db = staged
	if err := rawdb.InvalidatePagedDelegationLayout(db); err != nil {
		return nil, err
	}
	if err := mgr.restoreLatestBoundWithOptions(db, manifest.LatestStateTxNum, opts.ETL, &binding); err != nil {
		return nil, err
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return nil, fmt.Errorf("snapshots: restored snapshot boundary cannot be verified with write-only database")
	}
	if err := VerifyRestoredSnapshotBoundaryWithOptions(reader, mgr, manifest, opts.Boundary); err != nil {
		return nil, err
	}
	if err := binding.verify("verified latest restore commit"); err != nil {
		return nil, err
	}
	if opts.BeforePublish != nil {
		if err := opts.BeforePublish(staged, manifest); err != nil {
			return nil, err
		}
	}
	if _, err := staged.publish(manifest, opts.FinalMetadata); err != nil {
		return nil, err
	}
	return &RestoreVerifiedLatestResult{
		Verification:  report,
		RestoredTxNum: manifest.LatestStateTxNum,
	}, nil
}

// RestoreHistoryFromVerifiedManifest performs the strict remote-manifest
// pre-install verification and restores state-domain history rows, inverse
// indexes, and block tx-range rows derivable from the history segments.
func RestoreHistoryFromVerifiedManifest(db ethdb.KeyValueWriter, dir string, expected ChainIdentity) (*RestoreVerifiedHistoryResult, error) {
	return RestoreHistoryFromVerifiedManifestWithOptions(db, dir, expected, RestoreVerifiedSnapshotOptions{})
}

func RestoreHistoryFromVerifiedManifestWithOptions(db ethdb.KeyValueWriter, dir string, expected ChainIdentity, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedHistoryResult, error) {
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, err
	}
	manifest, report, err := VerifyRemoteProductionManifest(dir, expected)
	if err != nil {
		return nil, err
	}
	if err := rootBinding.verify("verified history restore"); err != nil {
		return nil, err
	}
	return restoreHistoryFromVerifiedManifestBoundWithOptions(db, dir, &rootBinding, manifest, *report, opts)
}

func restoreHistoryFromVerifiedManifestWithOptions(db ethdb.KeyValueWriter, dir string, manifest *Manifest, report ManifestVerificationReport, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedHistoryResult, error) {
	return restoreHistoryFromVerifiedManifestBoundWithOptions(db, dir, nil, manifest, report, opts)
}

func restoreHistoryFromVerifiedManifestBoundWithOptions(db ethdb.KeyValueWriter, dir string, rootBinding *authenticatedSnapshotRootBinding, manifest *Manifest, report ManifestVerificationReport, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedHistoryResult, error) {
	var binding authenticatedSnapshotRootBinding
	if rootBinding != nil {
		binding = *rootBinding
	} else {
		var err error
		binding, err = captureAuthenticatedSnapshotRootBinding(dir)
		if err != nil {
			return nil, err
		}
	}
	mgr, err := OpenPinnedManager(dir, manifest)
	if err != nil {
		return nil, err
	}
	manifest = mgr.Manifest()
	if manifest == nil {
		return nil, fmt.Errorf("snapshots: manifest missing after verification")
	}
	if err := rawdb.InvalidatePagedDelegationLayout(db); err != nil {
		return nil, err
	}
	restored, err := mgr.restoreStateDomainHistoryBoundWithOptions(context.Background(), db, manifest.VisibleTxStart, manifest.VisibleTxEnd, opts.ETL, true, &binding)
	if err != nil {
		return nil, err
	}
	return &RestoreVerifiedHistoryResult{
		Verification:     report,
		FromTxNum:        restored.FromTxNum,
		ToTxNum:          restored.ToTxNum,
		ChangesRestored:  restored.ChangesRestored,
		TxRangesRestored: restored.TxRangesRestored,
	}, nil
}

// RestoreSnapshotFromVerifiedManifest performs the strict remote-manifest
// pre-install verification, restores latest state and state-domain history into
// db, then records the installed snapshot txNum boundary in stage progress.
func RestoreSnapshotFromVerifiedManifest(db ethdb.KeyValueWriter, dir string, expected ChainIdentity) (*RestoreVerifiedSnapshotResult, error) {
	return RestoreSnapshotFromVerifiedManifestWithOptions(db, dir, expected, RestoreVerifiedSnapshotOptions{})
}

func RestoreSnapshotFromVerifiedManifestWithOptions(db ethdb.KeyValueWriter, dir string, expected ChainIdentity, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedSnapshotResult, error) {
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, err
	}
	manifest, report, err := VerifyRemoteProductionManifest(dir, expected)
	if err != nil {
		return nil, err
	}
	if err := rootBinding.verify("verified snapshot restore"); err != nil {
		return nil, err
	}
	return restoreSnapshotFromVerifiedManifestBoundWithOptions(db, dir, &rootBinding, manifest, *report, opts)
}

func restoreSnapshotFromVerifiedManifestWithOptions(db ethdb.KeyValueWriter, dir string, manifest *Manifest, report ManifestVerificationReport, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedSnapshotResult, error) {
	return restoreSnapshotFromVerifiedManifestBoundWithOptions(db, dir, nil, manifest, report, opts)
}

func restoreSnapshotFromVerifiedManifestBoundWithOptions(db ethdb.KeyValueWriter, dir string, rootBinding *authenticatedSnapshotRootBinding, manifest *Manifest, report ManifestVerificationReport, opts RestoreVerifiedSnapshotOptions) (*RestoreVerifiedSnapshotResult, error) {
	var binding authenticatedSnapshotRootBinding
	if rootBinding != nil {
		binding = *rootBinding
	} else {
		var err error
		binding, err = captureAuthenticatedSnapshotRootBinding(dir)
		if err != nil {
			return nil, err
		}
	}
	mgr, err := OpenPinnedManager(dir, manifest)
	if err != nil {
		return nil, err
	}
	manifest = mgr.Manifest()
	if manifest == nil {
		return nil, fmt.Errorf("snapshots: manifest missing after verification")
	}
	if manifest.LatestStateTxNum == 0 {
		return nil, fmt.Errorf("snapshots: full restore requires authenticated latest source/HEAD cut")
	}
	staged, err := newUnpublishedRestore(db)
	if err != nil {
		return nil, err
	}
	db = staged
	if err := rawdb.InvalidatePagedDelegationLayout(db); err != nil {
		return nil, err
	}
	if err := mgr.restoreLatestBoundWithOptions(db, manifest.LatestStateTxNum, opts.ETL, &binding); err != nil {
		return nil, err
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return nil, fmt.Errorf("snapshots: restored snapshot boundary cannot be verified with write-only database")
	}
	if err := VerifyRestoredSnapshotBoundaryWithOptions(reader, mgr, manifest, opts.Boundary); err != nil {
		return nil, err
	}
	restoredHistory := &RestoreStateDomainHistoryResult{}
	skipHistory := opts.Profile == FetchProfileFull || opts.Profile == FetchProfileMinimal || opts.Profile == FetchProfileBlocks
	if !skipHistory {
		restoredHistory, err = mgr.restoreStateDomainHistoryBoundWithOptions(context.Background(), db, manifest.VisibleTxStart, manifest.VisibleTxEnd, opts.ETL, true, &binding)
		if err != nil {
			return nil, err
		}
	} else {
		head, ok, headErr := rawdb.ReadStateCommitmentHead(reader)
		if headErr != nil {
			return nil, headErr
		}
		if ok && head.TxNum > 0 {
			if err := staged.WriteSnapshotTxRange(rawdb.StateTxRange{
				BlockNum:   head.BlockNum,
				BlockHash:  head.BlockHash,
				BeginTxNum: head.TxNum,
				EndTxNum:   head.TxNum,
			}); err != nil {
				return nil, err
			}
			restoredHistory.TxRangesRestored = 1
		}
	}
	if err := binding.verify("verified snapshot restore commit"); err != nil {
		return nil, err
	}
	if opts.BeforePublish != nil {
		if err := opts.BeforePublish(staged, manifest); err != nil {
			return nil, err
		}
	}
	progress, err := staged.publish(manifest, opts.FinalMetadata)
	if err != nil {
		return nil, err
	}
	return &RestoreVerifiedSnapshotResult{
		Verification:     report,
		RestoredTxNum:    manifest.LatestStateTxNum,
		ChangesRestored:  restoredHistory.ChangesRestored,
		TxRangesRestored: restoredHistory.TxRangesRestored,
		Progress:         progress,
	}, nil
}

func VerifyRestoredSnapshotBoundary(db ethdb.KeyValueReader, mgr *Manager, manifest *Manifest) error {
	return VerifyRestoredSnapshotBoundaryWithOptions(db, mgr, manifest, VerifyRestoredSnapshotBoundaryOptions{})
}

func VerifyRestoredSnapshotBoundaryWithOptions(db ethdb.KeyValueReader, mgr *Manager, manifest *Manifest, opts VerifyRestoredSnapshotBoundaryOptions) error {
	if db == nil || mgr == nil || manifest == nil {
		return nil
	}
	if manifestHasLatestDataset(manifest, SegmentDatasetCommitmentRoot) || manifestHasLatestDataset(manifest, SegmentDatasetCommitmentHead) {
		if err := verifyRestoredCommitmentHead(db, mgr, manifest); err != nil {
			return err
		}
	}
	if manifestHasLatestDataset(manifest, SegmentDatasetCommitmentRoot) {
		expected, ok, err := mgr.GetCommitmentRoot(manifest.LatestStateTxNum)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("snapshots: commitment root segment present but no root at txNum %d", manifest.LatestStateTxNum)
		}
		got, ok, err := rawdb.ReadLatestDomainCommitmentRoot(db)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("snapshots: restored snapshot missing latest commitment root at txNum %d", manifest.LatestStateTxNum)
		}
		if got != expected {
			return fmt.Errorf("snapshots: restored latest commitment root %x, want %x at txNum %d", got, expected, manifest.LatestStateTxNum)
		}
		if opts.RebuildCommitmentRoot == nil {
			if opts.RequireIndependentCommitmentRoot {
				return fmt.Errorf("snapshots: restored snapshot commitment root cannot be independently rebuilt without a rebuilder")
			}
		} else {
			rebuilt, err := opts.RebuildCommitmentRoot()
			if err != nil {
				return err
			}
			if rebuilt != expected {
				return fmt.Errorf("snapshots: rebuilt latest commitment root %x, want snapshot root %x at txNum %d", rebuilt, expected, manifest.LatestStateTxNum)
			}
		}
	}
	if manifestHasLatestDataset(manifest, SegmentDatasetCommitmentCheckpoint) {
		expected, ok, err := mgr.getLatestValue(SegmentDatasetCommitmentCheckpoint, 0, rawdb.LatestStateCommitmentCheckpointLogicalKey(), manifest.LatestStateTxNum)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("snapshots: commitment checkpoint segment present but no latest checkpoint pointer at txNum %d", manifest.LatestStateTxNum)
		}
		got, ok, err := rawdb.ReadLatestStateCommitmentCheckpoint(db)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("snapshots: restored snapshot missing latest commitment checkpoint at txNum %d", manifest.LatestStateTxNum)
		}
		encoded, err := rawdb.EncodeStateCommitmentCheckpointValue(got)
		if err != nil {
			return err
		}
		if !bytes.Equal(encoded, expected) {
			return fmt.Errorf("snapshots: restored latest commitment checkpoint does not match snapshot boundary at txNum %d", manifest.LatestStateTxNum)
		}
	}
	return nil
}

func manifestHasLatestDataset(manifest *Manifest, dataset SegmentDataset) bool {
	if manifest == nil {
		return false
	}
	for _, ref := range manifest.Segments {
		if ref.Kind == SegmentLatest && ref.NormalizedDataset() == dataset {
			return true
		}
	}
	return false
}

// VerifyLoadedManifestFiles verifies an already-loaded manifest against files
// rooted at dir. This is useful for callers that fetched a manifest object from
// a catalog and have already performed signature/authentication checks.
func VerifyLoadedManifestFiles(dir string, manifest *Manifest, opts VerifyManifestOptions) (*ManifestVerificationReport, error) {
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.ETL.TempDir != "" || opts.ETL.BufferLimit > 0 {
		ctx = withHistoryChronoETLOptions(ctx, opts.ETL)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if manifest == nil {
		return nil, fmt.Errorf("snapshots: nil manifest")
	}
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	if err := manifest.ValidateProduction(); err != nil {
		return nil, err
	}
	if opts.ExpectedChain != nil {
		if err := manifest.ValidateChainIdentity(*opts.ExpectedChain); err != nil {
			return nil, err
		}
	}
	report := &ManifestVerificationReport{}
	manifest = manifestLookupView(manifest)
	var rootBinding authenticatedSnapshotRootBinding
	var hasRootBinding bool
	if dir != "" && (len(manifest.Segments) > 0 || (opts.CheckRetired && len(manifest.Retired) > 0)) {
		var bindErr error
		rootBinding, bindErr = captureAuthenticatedSnapshotRootBinding(dir)
		if bindErr != nil {
			return nil, bindErr
		}
		hasRootBinding = true
	}
	// Binary state history is checked as one authenticated triple below. Running
	// its three registered checkers first would decode the history twice and the
	// second pass is the only one that can prove companion coverage.
	delegatedStateDomainPaths, err := delegatedStateDomainHistoryPathsContext(ctx, manifest)
	if err != nil {
		return nil, err
	}
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if opts.RequireChecksums && strings.TrimSpace(ref.Checksum) == "" {
			return nil, fmt.Errorf("snapshots: segment %q missing required checksum", ref.Path)
		}
		if ref.Kind == SegmentAccountHistoryRouting {
			if err := checkAccountHistoryRoutingContext(ctx, dir, manifest, ref); err != nil {
				return nil, err
			}
		} else if ref.Kind == SegmentStorageHistoryRouting {
			if err := checkStorageHistoryRoutingContext(ctx, dir, manifest, ref); err != nil {
				return nil, err
			}
		} else if ref.Kind == SegmentAuxiliaryKVHistoryRouting {
			if err := checkAuxKVHistoryRoutingContext(ctx, dir, manifest, ref); err != nil {
				return nil, err
			}
		} else if ref.Kind == SegmentMetadataHistoryRouting {
			if err := checkMetadataHistoryRoutingContext(ctx, dir, manifest, ref); err != nil {
				return report, err
			}
		} else if ref.Kind == SegmentSmallSystemHistoryRouting {
			if err := checkSmallSystemHistoryRoutingContext(ctx, dir, manifest, ref); err != nil {
				return nil, err
			}
		} else if ref.Kind == SegmentSystemHistoryRouting {
			if err := checkSystemHistoryRoutingContext(ctx, dir, manifest, ref); err != nil {
				return nil, err
			}
		} else if _, delegated := delegatedStateDomainPaths[ref.Path]; !delegated {
			if err := verifyManifestSegmentRef(dir, ref, opts); err != nil {
				return nil, err
			}
		}
		report.ActiveSegments++
	}
	if err := verifyManifestChainFreezerSidecarsContext(ctx, dir, manifest); err != nil {
		return nil, err
	}
	if err := verifyManifestStateDomainHistorySidecarsContext(ctx, dir, manifest, opts.StateDomainHistoryVerifier); err != nil {
		return nil, err
	}
	if err := verifyManifestLatestBinarySidecarsContext(ctx, dir, manifest); err != nil {
		return nil, err
	}
	if err := verifyManifestEventLogSidecarsContext(ctx, dir, manifest); err != nil {
		return nil, err
	}
	if opts.CheckRetired {
		for _, ref := range manifest.Retired {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := verifyManifestSegmentRef(dir, ref, opts); err != nil {
				return nil, err
			}
			report.RetiredSegments++
		}
	}
	if hasRootBinding {
		if err := rootBinding.verify("manifest verification"); err != nil {
			return nil, err
		}
	}
	return report, nil
}

func verifyManifestChainFreezerSidecarsContext(ctx context.Context, dir string, manifest *Manifest) error {
	if manifest == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	freezerByRange := make(map[chainBlockSegmentRange]SegmentRef)
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ref.Kind != SegmentChainFreezer || ref.normalizedDataset() != SegmentDatasetChainFreezer {
			continue
		}
		freezerByRange[chainBlockSegmentRange{from: ref.FromTxNum, to: ref.ToTxNum}] = ref
	}
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ref.normalizedDataset() != SegmentDatasetChainFreezer {
			continue
		}
		freezerRef, ok := freezerByRange[chainBlockSegmentRange{from: ref.FromTxNum, to: ref.ToTxNum}]
		if !ok {
			continue
		}
		switch ref.Kind {
		case SegmentChainIndex:
			if err := VerifyChainIndexSegmentAgainstChainFreezer(dir, ref, freezerRef); err != nil {
				return err
			}
		case SegmentChainFreezerAccessor:
			if err := VerifyChainFreezerAccessorSegmentAgainstChainFreezer(dir, ref, freezerRef); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifyManifestStateDomainHistorySidecars(dir string, manifest *Manifest) error {
	return verifyManifestStateDomainHistorySidecarsContext(context.Background(), dir, manifest, nil)
}

func verifyManifestStateDomainHistorySidecarsContext(ctx context.Context, dir string, manifest *Manifest, verifier StateDomainHistoryVerifier) error {
	if manifest == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	registry := DefaultDomainRegistry()
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		cfg, ok := registry.ConfigForRef(ref)
		if !ok || ref.Kind != SegmentHistory || !cfg.IsHistoryBinarySegmentPath(ref.Path) {
			continue
		}
		accessorRef, ok := cfg.HistoryAccessorRef(manifest, ref)
		if !ok {
			return fmt.Errorf("snapshots: binary %s history %q missing required accessor %q", cfg.Dataset, ref.Path, cfg.HistoryAccessorPathFor(ref.Path))
		}
		idxRef, hasIdx := cfg.HistoryIndexRef(manifest, ref)
		if !hasIdx && !accessorRef.SelfIndexed {
			return fmt.Errorf("snapshots: binary %s history %q missing required index %q", cfg.Dataset, ref.Path, cfg.HistoryIndexPathFor(ref.Path))
		}
		if verifier != nil {
			if err := verifier(ctx, dir, manifest, ref); err != nil {
				return err
			}
			continue
		}
		if err := verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx, dir, ref, idxRef, accessorRef); err != nil {
			return err
		}
	}
	return nil
}

func delegatedStateDomainHistoryPathsContext(ctx context.Context, manifest *Manifest) (map[string]struct{}, error) {
	if manifest == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	paths := make(map[string]struct{})
	registry := DefaultDomainRegistry()
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cfg, ok := registry.ConfigForRef(ref)
		if !ok || ref.Kind != SegmentHistory || !cfg.IsHistoryBinarySegmentPath(ref.Path) {
			continue
		}
		paths[ref.Path] = struct{}{}
		if companion, ok := cfg.HistoryIndexRef(manifest, ref); ok {
			paths[companion.Path] = struct{}{}
		}
		if companion, ok := cfg.HistoryAccessorRef(manifest, ref); ok {
			paths[companion.Path] = struct{}{}
		}
	}
	return paths, nil
}

func verifyManifestLatestBinarySidecars(dir string, manifest *Manifest) error {
	return verifyManifestLatestBinarySidecarsContext(context.Background(), dir, manifest)
}

func verifyManifestLatestBinarySidecarsContext(ctx context.Context, dir string, manifest *Manifest) error {
	if manifest == nil {
		return nil
	}
	registry := DefaultDomainRegistry()
	for _, ref := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		cfg, ok := registry.ConfigForRef(ref)
		if !ok || ref.Kind != SegmentLatest || !cfg.HasLatest || !isLatestBinarySegmentPath(ref.Path) {
			continue
		}
		if err := verifyManifestLatestBinarySidecarSet(ctx, dir, manifest, cfg, ref); err != nil {
			return err
		}
	}
	return nil
}

func verifyManifestLatestBinarySidecarSet(ctx context.Context, dir string, manifest *Manifest, cfg DomainCfg, ref SegmentRef) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return err
	}
	segFile, segHeader, segStat, segNormRel, path, segFP, err := checkAndOpenAuthenticatedLatestBinarySegmentBoundContext(ctx, rootBinding, ref)
	if err != nil {
		return err
	}
	defer segFile.Close()

	if cfg.HasLatestAccessor {
		accessorRef, ok := latestBinaryAccessorRef(manifest, ref)
		if ok {
			accessorFile, accessorHeader, accStat, accNormRel, accPhys, accFP, err := checkAndOpenAuthenticatedLatestBinaryAccessorBoundContext(ctx, rootBinding, accessorRef)
			if err != nil {
				return err
			}
			defer accessorFile.Close()
			if err := validateLatestBinaryAccessorMatchesSegment(path, ref, segHeader, accessorHeader); err != nil {
				return err
			}
			if err := verifyLatestBinaryAccessorOffsetsAgainstSegmentContext(ctx, path, segFile, segHeader, accessorFile, accessorHeader); err != nil {
				return err
			}
			if err := verifyAuthenticatedOpenFileUnchanged(accessorFile, accStat, accFP, accessorRef.Path); err != nil {
				return err
			}
			if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, accessorRef.Path); err != nil {
				return err
			}
		}
	}
	if cfg.HasLatestBTree {
		btreeRef, ok := latestBinaryBTreeRef(manifest, ref)
		if !ok {
			return fmt.Errorf("snapshots: binary latest %q missing required btree %q", ref.Path, latestBinaryBTreePath(ref.Path))
		}
		btreeFile, btreeHeader, btStat, btNormRel, btPhys, btFP, err := checkAndOpenAuthenticatedLatestBinaryBTreeBoundContext(ctx, rootBinding, btreeRef)
		if err != nil {
			return err
		}
		defer btreeFile.Close()
		if err := validateLatestBinaryCompanionMatchesSegment(path, ref, segHeader, btreeHeader.latestBinaryAccessorHeader, SegmentBTree); err != nil {
			return err
		}
		if err := verifyLatestBinaryBTreeAgainstSegmentContext(ctx, path, segFile, segHeader, btreeFile, btreeHeader); err != nil {
			return err
		}
		if err := verifyAuthenticatedOpenFileUnchanged(btreeFile, btStat, btFP, btreeRef.Path); err != nil {
			return err
		}
		if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, btNormRel, btPhys, btStat, btreeRef.Path); err != nil {
			return err
		}
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segFile, segStat, segFP, ref.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, path, segStat, ref.Path); err != nil {
		return err
	}
	return rootBinding.verify(ref.Path)
}

func verifyManifestEventLogSidecarsContext(ctx context.Context, dir string, manifest *Manifest) error {
	if manifest == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	refs := eventLogRefs(manifest)
	for _, indexRef := range eventLogIndexRefs(manifest) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, refs); err != nil {
			return err
		}
	}
	return nil
}

func verifyManifestSegmentRef(dir string, ref SegmentRef, opts VerifyManifestOptions) error {
	if opts.RequireChecksums && strings.TrimSpace(ref.Checksum) == "" {
		return fmt.Errorf("snapshots: segment %q missing required checksum", ref.Path)
	}
	checked, err := CheckRegisteredSegment(dir, ref)
	if err != nil {
		return err
	}
	if checked {
		return nil
	}
	if opts.RequireRegistered {
		return fmt.Errorf("snapshots: segment %q has no registered checker for %s/%s", ref.Path, ref.NormalizedDataset(), ref.Kind)
	}
	return checkSegmentFileMetadata(dir, ref, opts.RequireChecksums)
}

var segmentHashCopyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 256<<10)
		return &buf
	},
}

func checkSegmentFileMetadata(dir string, ref SegmentRef, requireChecksum bool) error {
	return checkSegmentFileMetadataContext(context.Background(), dir, ref, requireChecksum)
}

func checkSegmentFileMetadataContext(ctx context.Context, dir string, ref SegmentRef, requireChecksum bool) error {
	return checkSegmentFileMetadataContextWithOpts(ctx, dir, ref, requireChecksum, false)
}

func checkSegmentFileMetadataContextWithOpts(ctx context.Context, dir string, ref SegmentRef, requireChecksum bool, dropPageCache bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	file, canonRoot, normRel, physPath, stat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return err
	}
	verifiedOK := false
	defer func() {
		if dropPageCache && verifiedOK {
			adviseDontNeed(file)
		}
		_ = file.Close()
	}()
	preFP := snapshotFileFingerprint(stat)
	if ref.Size != 0 && uint64(stat.Size()) != ref.Size {
		return fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, stat.Size(), ref.Size)
	}
	if strings.TrimSpace(ref.Checksum) == "" {
		if requireChecksum {
			return fmt.Errorf("snapshots: segment %q missing required checksum", ref.Path)
		}
		return nil
	}
	if dropPageCache {
		adviseSequentialRead(file)
	}
	bufPtr := segmentHashCopyBufPool.Get().(*[]byte)
	defer segmentHashCopyBufPool.Put(bufPtr)
	hash := sha256.New()
	if _, err := io.CopyBuffer(hash, contextReader{ctx: ctx, r: file}, *bufPtr); err != nil {
		return err
	}
	if hook := testDuringImmutableFileHashHook; hook != nil {
		hook(physPath)
	}
	got := "sha256:" + hex.EncodeToString(hash.Sum(nil))
	if !strings.EqualFold(got, ref.Checksum) {
		return fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, got, ref.Checksum)
	}
	postStat, postErr := file.Stat()
	if postErr != nil {
		return fmt.Errorf("snapshots: segment %q stat after verification: %w", ref.Path, postErr)
	}
	postFP := snapshotFileFingerprint(postStat)
	if !snapshotFileIdentityMatches(preFP, postFP) {
		return fmt.Errorf("snapshots: segment %q changed identity during verification", ref.Path)
	}
	_, _, postPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
	if pathErr != nil {
		return fmt.Errorf("snapshots: segment %q failed strict path revalidation after verification: %w", ref.Path, pathErr)
	}
	if postPhys != physPath {
		return fmt.Errorf("snapshots: segment %q changed physical binding during verification (%q -> %q)", ref.Path, physPath, postPhys)
	}
	lInfo, lErr := os.Lstat(physPath)
	if lErr != nil {
		return fmt.Errorf("snapshots: segment %q disappeared during verification: %w", ref.Path, lErr)
	}
	lFP := snapshotFileFingerprint(lInfo)
	if !lInfo.Mode().IsRegular() || !snapshotFileIdentityMatches(postFP, lFP) {
		return fmt.Errorf("snapshots: segment %q replaced during verification", ref.Path)
	}
	if ref.Kind == SegmentEventLog {
		var magic [8]byte
		if _, err := (contextReaderAt{ctx: ctx, r: file}).ReadAt(magic[:], 0); err != nil {
			return fmt.Errorf("snapshots: read event-log header %q: %w", ref.Path, err)
		}
		if magic != eventLogMagicV8 {
			return unsupportedEventLogMagicError(magic, ref.Path)
		}
	} else if ref.Kind == SegmentEventLogIndex {
		var magic [8]byte
		if _, err := (contextReaderAt{ctx: ctx, r: file}).ReadAt(magic[:], 0); err != nil {
			return fmt.Errorf("snapshots: read event-log index header %q: %w", ref.Path, err)
		}
		if magic != eventLogIndexMagicV3 {
			return unsupportedEventLogIndexMagicError(magic, ref.Path)
		}
	}
	if preFP.hasChangeTime && postFP.hasChangeTime && lFP.hasChangeTime {
		recordVerifiedSnapshotFileFingerprint(canonRoot, normRel, uint64(postStat.Size()), got, lFP, true)
	}
	verifiedOK = true
	return nil
}
