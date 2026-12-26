package snapshots

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	CurrentManifestVersion = 4
	ManifestVersion        = CurrentManifestVersion
	ManifestFile           = "manifest.json"
)

type SegmentKind string

const (
	SegmentLatest   SegmentKind = "latest"
	SegmentAccessor SegmentKind = "accessor"
	SegmentBTree    SegmentKind = "btree"
	SegmentHistory  SegmentKind = "history"
	SegmentInverted SegmentKind = "inverted"
	// Exact routing for small singleton system namespaces; never canonical state.
	SegmentSystemHistoryRouting      SegmentKind = "system-history-routing"
	SegmentSmallSystemHistoryRouting SegmentKind = "small-system-history-routing"
	SegmentMetadataHistoryRouting    SegmentKind = "metadata-history-routing"
	SegmentAccountHistoryRouting     SegmentKind = "account-history-routing"
	SegmentStorageHistoryRouting     SegmentKind = "storage-history-routing"
	SegmentAuxiliaryKVHistoryRouting SegmentKind = "auxiliary-kv-history-routing"
	// SegmentChainFreezer is a block-numbered chain-freezer snapshot family.
	// SegmentRef.FromTxNum/ToTxNum carry freezer block numbers for this kind.
	SegmentChainFreezer SegmentKind = "chain-freezer"
	// SegmentChainIndex is a block-numbered read-only lookup sidecar for
	// chain-freezer segments. SegmentRef.FromTxNum/ToTxNum carry freezer
	// block numbers for this kind.
	SegmentChainIndex SegmentKind = "chain-index"
	// SegmentChainFreezerAccessor is a block-numbered offset sidecar for
	// chain-freezer segments. SegmentRef.FromTxNum/ToTxNum carry freezer
	// block numbers for this kind.
	SegmentChainFreezerAccessor SegmentKind = "chain-freezer-accessor"
	// SegmentBalanceTrace is a block-numbered cold account/balance trace
	// segment. SegmentRef.FromTxNum/ToTxNum carry block numbers for this kind.
	SegmentBalanceTrace SegmentKind = "balance-trace"
	// SegmentSectionBloom is a block-numbered cold section-bloom segment.
	// SegmentRef.FromTxNum/ToTxNum carry the source block range.
	SegmentSectionBloom SegmentKind = "section-bloom"
	// SegmentEventLog is a block-numbered cold TVM event log segment.
	// SegmentRef.FromTxNum/ToTxNum carry the source block range.
	SegmentEventLog SegmentKind = "event-log"
	// SegmentEventLogIndex is a block-numbered global lookup sidecar for
	// event-log segments. It maps address/topic keys to candidate event-log
	// segment start blocks, avoiding unrelated segment opens on filtered reads.
	SegmentEventLogIndex SegmentKind = "event-log-index"
	// SegmentCallTraceIndex is a block-numbered cold inverted call-trace index
	// (.cti) mapping canonical 20-byte AccountIDs (including all 40 precompile
	// addresses) to (txNum, roleMask) postings with an embedded blockTxTable
	// and uint64 precompilePresenceMask header.
	SegmentCallTraceIndex SegmentKind = "call-trace-index"
	// SegmentCallTraceRouting is a block-numbered Merkle-page compact routing
	// shard (.ctr / GTCTRT01) mapping AccountID hashes to candidate .cti
	// segment spans, firstSegIdx (for O(1) ots_getContractCreator), and
	// aggRoleMask.
	SegmentCallTraceRouting SegmentKind = "call-trace-routing"
)

type SegmentDataset string

const (
	SegmentDatasetAccountLatest        SegmentDataset = "account-latest"
	SegmentDatasetKVLatest             SegmentDataset = "kv-latest"
	SegmentDatasetKVGeneration         SegmentDataset = "kv-generation"
	SegmentDatasetCode                 SegmentDataset = "code"
	SegmentDatasetCommitmentHead       SegmentDataset = "commitment-head"
	SegmentDatasetExecutionCheckpoint  SegmentDataset = "execution-checkpoint"
	SegmentDatasetCommitmentRoot       SegmentDataset = "commitment-root"
	SegmentDatasetCommitmentCheckpoint SegmentDataset = "commitment-checkpoint"
	SegmentDatasetStateDomainChange    SegmentDataset = "state-domain-change"
	SegmentDatasetChainFreezer         SegmentDataset = "chain-freezer"
	SegmentDatasetBalanceTrace         SegmentDataset = "balance-trace"
	SegmentDatasetSectionBloom         SegmentDataset = "section-bloom"
	SegmentDatasetEventLog             SegmentDataset = "event-log"
	SegmentDatasetCallTraces           SegmentDataset = "call-traces"
)

type Manifest struct {
	// LatestStateTxNum binds source tables and HEAD independently of history coverage.
	LatestStateTxNum uint64    `json:"latestStateTxNum,omitempty"`
	SourceRows       [3]uint64 `json:"sourceRows"`
	CommitmentScheme string    `json:"commitmentScheme"`
	ElementVersion   uint16    `json:"elementVersion"`
	Version          uint32    `json:"version"`
	Generation       uint64    `json:"generation,omitempty"`
	// HistoryStagingResetEpoch records a durable cold-history isolation after
	// a complete genesis replay. Subsequent cold publications must retain it.
	HistoryStagingResetEpoch uint64 `json:"historyStagingResetEpoch,omitempty"`
	// PagedDelegationCertified records that this manifest's latest-state cut was
	// built from a database certified for paged delegation storage layout.
	// Signed catalogs authenticate this bit via manifestChecksum so verified
	// restores may safely admit the database into runtime without re-syncing.
	PagedDelegationCertified bool           `json:"pagedDelegationCertified,omitempty"`
	PublishedUnix            int64          `json:"publishedUnix"`
	VisibleTxStart           uint64         `json:"visibleTxStart"`
	VisibleTxEnd             uint64         `json:"visibleTxEnd"`
	Chain                    *ChainIdentity `json:"chain,omitempty"`
	Progress                 *Progress      `json:"progress,omitempty"`
	Segments                 []SegmentRef   `json:"segments"`
	Retired                  []SegmentRef   `json:"retired,omitempty"`

	lookup *manifestLookup // private immutable read views only; excluded from JSON
}

type ChainIdentity struct {
	ChainID        int64  `json:"chainId"`
	NetworkID      int32  `json:"networkId"`
	GenesisHash    string `json:"genesisHash"`
	ForkConfigHash string `json:"forkConfigHash,omitempty"`
}

type Progress struct {
	LatestBuildTxNum              uint64 `json:"latestBuildTxNum,omitempty"`
	HistoryBuildTxNum             uint64 `json:"historyBuildTxNum,omitempty"`
	AccessorBuildTxNum            uint64 `json:"accessorBuildTxNum,omitempty"`
	CommitmentFlushTxNum          uint64 `json:"commitmentFlushTxNum,omitempty"`
	HotPruneTxNum                 uint64 `json:"hotPruneTxNum,omitempty"`
	HotPruneBlockNum              uint64 `json:"hotPruneBlockNum,omitempty"`
	StateChangeIndexPruneBlockNum uint64 `json:"stateChangeIndexPruneBlockNum,omitempty"`
}

type SegmentRef struct {
	Rows             uint64             `json:"rows,omitempty"`
	Dataset          SegmentDataset     `json:"dataset,omitempty"`
	Domain           kvdomains.KVDomain `json:"domain,omitempty"`
	Kind             SegmentKind        `json:"kind"`
	FromTxNum        uint64             `json:"fromTxNum"`
	ToTxNum          uint64             `json:"toTxNum"`
	AggregationSteps uint64             `json:"aggregationSteps,omitempty"`
	Path             string             `json:"path"`
	Size             uint64             `json:"size"`
	Checksum         string             `json:"checksum,omitempty"`
	// SourceBlockHash binds an event segment's inclusive terminal block,
	// including a terminal block with no logs. It authenticates the canonical
	// source cut independently of state-history and latest-snapshot progress.
	SourceBlockHash string `json:"sourceBlockHash,omitempty"`
	// LookupRoot authenticates the small metadata tree of a paged auxiliary
	// index. It is independent of the canonical MuHash state commitment.
	LookupRoot string `json:"lookupRoot,omitempty"`
	// SelfIndexed marks a V11/V12 state-history accessor (.kv) whose embedded
	// GTTRUN11 + GTOFFS09 tables replace the redundant companion .idx file.
	SelfIndexed bool `json:"selfIndexed,omitempty"`
}

// effectiveAggregationSteps returns the number of base cold-build steps
// represented by a history file. Zero is treated as one so additive manifests
// written before the field existed remain a single merge leaf.
func (seg SegmentRef) effectiveAggregationSteps() uint64 {
	if seg.AggregationSteps == 0 {
		return 1
	}
	return seg.AggregationSteps
}

func NewManifest(visibleTxStart, visibleTxEnd uint64, segments []SegmentRef) *Manifest {
	out := &Manifest{
		Version:          CurrentManifestVersion,
		CommitmentScheme: rawdb.LatestDomainCommitmentScheme,
		ElementVersion:   rawdb.StateCommitmentElementVersion,
		Generation:       1,
		PublishedUnix:    time.Now().Unix(),
		VisibleTxStart:   visibleTxStart,
		VisibleTxEnd:     visibleTxEnd,
		Segments:         append([]SegmentRef(nil), segments...),
	}
	for _, ref := range segments {
		if ref.Dataset == SegmentDatasetCommitmentHead && ref.Kind == SegmentLatest {
			out.LatestStateTxNum = ref.ToTxNum
		}
	}
	out.SourceRows = latestSourceRowCounts(out.Segments, out.LatestStateTxNum)
	sortSegments(out.Segments)
	return out
}

func NewManifestForChain(visibleTxStart, visibleTxEnd uint64, segments []SegmentRef, identity ChainIdentity) *Manifest {
	out := NewManifest(visibleTxStart, visibleTxEnd, segments)
	out.Chain = &identity
	normalizeManifest(out)
	return out
}

func LoadManifest(dir string) (*Manifest, error) {
	return loadManifestFile(dir, false)
}

func decodeManifest(data []byte) (*Manifest, error) {
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, err
	}
	if manifest.Version != CurrentManifestVersion || manifest.CommitmentScheme != rawdb.LatestDomainCommitmentScheme || manifest.ElementVersion != rawdb.StateCommitmentElementVersion {
		return nil, errors.New("snapshots: unsupported commitment schema; fresh-genesis resync required")
	}
	normalizeManifest(&manifest)
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	sortSegments(manifest.Segments)
	sortSegments(manifest.Retired)
	return &manifest, nil
}

func decodeProductionManifest(data []byte) (*Manifest, error) {
	manifest, err := decodeManifest(data)
	if err != nil {
		return nil, err
	}
	if err := manifest.ValidateProduction(); err != nil {
		return nil, err
	}
	return manifest, nil
}

func LoadProductionManifest(dir string) (*Manifest, error) {
	return loadManifestFile(dir, true)
}

// manifestVisibilityEpoch advances whenever any in-process publisher writes a
// manifest or any disk-based reader/pruner observes a non-nil manifest on disk.
// Manager.currentManifest uses it to invalidate short-lived negative ENOENT
// checks synchronously before any hot pruner can delete replaced rows.
var manifestVisibilityEpoch atomic.Uint64

// Serialize progress read-modify-publish against in-process publishers. The
// public API still publishes the caller's complete generation, as before.
var manifestPublicationMu sync.Mutex

func PublishManifest(dir string, manifest *Manifest) error {
	return publishManifestWithSync(dir, manifest, syncSnapshotDir)
}

func publishManifestWithSync(dir string, manifest *Manifest, syncDir func(string) error) error {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	return publishManifestLockedWithSyncMode(dir, manifest, syncDir, false)
}

func publishManifestCoordinatedWithSync(dir string, manifest *Manifest, syncDir func(string) error) error {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	return publishManifestLockedWithSyncMode(dir, manifest, syncDir, true)
}

var manifestPublishSyncDir = syncSnapshotDir

func publishManifestLocked(dir string, manifest *Manifest) error {
	return publishManifestLockedWithSyncModeAndGuard(dir, manifest, manifestPublishSyncDir, false, nil)
}

func publishManifestLockedWithGuard(dir string, manifest *Manifest, guard *verifiedManifestPublicationGuard) error {
	return publishManifestLockedWithSyncModeAndGuard(dir, manifest, manifestPublishSyncDir, false, guard)
}

func publishManifestLockedWithGuardAndDigest(dir string, manifest *Manifest, guard *verifiedManifestPublicationGuard) ([32]byte, error) {
	return publishManifestLockedWithSyncModeGuardAndDigest(dir, manifest, manifestPublishSyncDir, false, guard)
}

func publishManifestLockedWithSync(dir string, manifest *Manifest, syncDir func(string) error) error {
	return publishManifestLockedWithSyncModeAndGuard(dir, manifest, syncDir, false, nil)
}

// manifestDisplacesActiveStagedHistory reports whether publishing next over
// prior removes, alters, or replaces any active state-domain-change history
// segment (payload, inverted index, or key accessor) or changes
// HistoryStagingResetEpoch. Any such transition in a staging-bound directory
// MUST run through a coordinated staging publication that holds
// bound.publication.acquireWrite -> bound.mu and reconciles cold dependencies.
func manifestDisplacesActiveStagedHistory(prior, next *Manifest) bool {
	if prior == nil || next == nil {
		return false
	}
	if next.HistoryStagingResetEpoch != prior.HistoryStagingResetEpoch {
		return true
	}
	var nextActive map[string]SegmentRef
	for _, ref := range prior.Segments {
		if ref.NormalizedDataset() != SegmentDatasetStateDomainChange || !isHistoryCoverageFamilyRef(ref) {
			continue
		}
		if nextActive == nil {
			nextActive = make(map[string]SegmentRef, len(next.Segments))
			for _, candidate := range next.Segments {
				if candidate.NormalizedDataset() == SegmentDatasetStateDomainChange && isHistoryCoverageFamilyRef(candidate) {
					nextActive[candidate.Path] = candidate
				}
			}
		}
		got, ok := nextActive[ref.Path]
		if !ok || got != ref {
			return true
		}
	}
	return false
}

// checkStagedPublicationRetiredRetention verifies that an uncoordinated
// publication on a staging-bound directory does not drop any recovery-critical
// retired state-domain-change history trio that is still needed for rebind or
// whose physical file has not yet been pruned after GC clearance. GC
// eligibility checks are coalesced per unique contentID and containing
// directory syncs are coalesced per unique directory, followed by final
// post-sync absence revalidation across all dropped paths.
func checkStagedPublicationRetiredRetention(dir string, prior, next *Manifest, binding *historyStagingRetentionBinding) error {
	if prior == nil || next == nil || len(prior.Retired) == 0 {
		return nil
	}
	var nextPresent map[string]SegmentRef
	var nextRetiredOnly map[string]SegmentRef
	var retiredTriosByPath map[string]*historyStagingConcreteTrio
	var retiredLoaded bool
	var droppedTrios map[historyStagingTrioKey]*historyStagingConcreteTrio
	var canonRoot string
	var canGCCache map[[32]byte]bool
	type droppedPhysRef struct {
		relPath  string
		physPath string
	}
	var droppedPhysical []droppedPhysRef
	seenDroppedPaths := make(map[string]struct{})
	var dirsToSync map[string]os.FileInfo
	var seenDirIDs snapshotFileIdentitySet

	for _, ref := range prior.Retired {
		if ref.NormalizedDataset() != SegmentDatasetStateDomainChange || !isHistoryCoverageFamilyRef(ref) {
			continue
		}
		if nextPresent == nil {
			nextPresent = make(map[string]SegmentRef, len(next.Retired)+len(next.Segments))
			nextRetiredOnly = make(map[string]SegmentRef, len(next.Retired))
			for _, candidate := range next.Segments {
				if candidate.NormalizedDataset() == SegmentDatasetStateDomainChange && isHistoryCoverageFamilyRef(candidate) {
					nextPresent[candidate.Path] = candidate
				}
			}
			for _, candidate := range next.Retired {
				if candidate.NormalizedDataset() == SegmentDatasetStateDomainChange && isHistoryCoverageFamilyRef(candidate) {
					nextPresent[candidate.Path] = candidate
					nextRetiredOnly[candidate.Path] = candidate
				}
			}
		}
		if got, ok := nextPresent[ref.Path]; ok && got == ref {
			continue
		}
		if binding == nil || binding.manager == nil || !binding.readyAtomic.Load() {
			return fmt.Errorf("snapshots: refusing uncoordinated publication that drops recovery-critical retired state-history segment %q while staging reconciliation is pending", ref.Path)
		}
		if !retiredLoaded {
			var err error
			retiredTriosByPath, err = retiredHistoryStagingConcreteTrios(prior)
			if err != nil {
				return fmt.Errorf("snapshots: verify retired staged history trios before publication: %w", err)
			}
			retiredLoaded = true
			canonRoot, err = resolveSnapshotRootStrict(dir)
			if err != nil {
				return fmt.Errorf("snapshots: resolve snapshot root before dropping retired state-history segment %q: %w", ref.Path, err)
			}
			canGCCache = make(map[[32]byte]bool, 16)
			dirsToSync = make(map[string]os.FileInfo, 4)
		}
		trio, known := retiredTriosByPath[ref.Path]
		if !known {
			return fmt.Errorf("snapshots: refusing uncoordinated publication that drops incomplete retired state-history segment %q", ref.Path)
		}
		canGC, cached := canGCCache[trio.contentID]
		if !cached {
			var err error
			canGC, err = binding.manager.CanGCCold(trio.contentID)
			if err != nil {
				return fmt.Errorf("snapshots: verify staging GC eligibility for retired segment %q: %w", ref.Path, err)
			}
			canGCCache[trio.contentID] = canGC
		}
		if !canGC {
			return fmt.Errorf("snapshots: refusing uncoordinated publication that drops recovery-critical retired state-history segment %q still referenced by staging", ref.Path)
		}
		if _, checked := seenDroppedPaths[ref.Path]; !checked {
			seenDroppedPaths[ref.Path] = struct{}{}
			normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
			if pathErr != nil {
				return fmt.Errorf("snapshots: validate retired state-history segment %q before drop: %w", ref.Path, pathErr)
			}
			if _, statErr := os.Lstat(physPath); !os.IsNotExist(statErr) {
				return fmt.Errorf("snapshots: refusing uncoordinated publication that drops retired state-history segment %q while file is still present on disk", ref.Path)
			}
			// Authenticate the physical containing directory (allowing documented
			// external storage tier symlinks like state-snapshots/history ->
			// /cold/gtron/history, while deduplicating equivalent directories in
			// O(1) via snapshotFileIdentitySet).
			physDir := filepath.Clean(filepath.Dir(physPath))
			physSt, physStErr := os.Lstat(physDir)
			if physStErr != nil || !physSt.IsDir() || physSt.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("snapshots: inspect containing directory %q before dropping retired state-history segment %q: %w", physDir, ref.Path, physStErr)
			}
			addDirToSync := func(d string, st os.FileInfo) {
				if _, seen := dirsToSync[d]; seen {
					return
				}
				if seenDirIDs.contains(st) {
					return
				}
				seenDirIDs.add(st)
				dirsToSync[d] = st
			}
			addDirToSync(physDir, physSt)
			lexDir := filepath.Clean(filepath.Dir(filepath.Join(canonRoot, filepath.FromSlash(normRel))))
			if lexDir != physDir {
				lexSt, lexErr := os.Lstat(lexDir)
				if lexErr != nil {
					return fmt.Errorf("snapshots: inspect containing directory %q before dropping retired state-history segment %q: %w", lexDir, ref.Path, lexErr)
				}
				if lexSt.Mode()&os.ModeSymlink == 0 {
					if !lexSt.IsDir() {
						return fmt.Errorf("snapshots: containing directory %q before dropping retired state-history segment %q is not a directory", lexDir, ref.Path)
					}
					addDirToSync(lexDir, lexSt)
				}
			}
			droppedPhysical = append(droppedPhysical, droppedPhysRef{relPath: ref.Path, physPath: physPath})
		}
		if droppedTrios == nil {
			droppedTrios = make(map[historyStagingTrioKey]*historyStagingConcreteTrio)
		}
		droppedTrios[trio.key] = trio
	}
	for _, trio := range droppedTrios {
		for _, leg := range trio.refs {
			if _, orphaned := nextRetiredOnly[leg.Path]; orphaned {
				return fmt.Errorf("snapshots: refusing uncoordinated publication that partially drops retired state-history trio leaving orphaned segment %q", leg.Path)
			}
		}
	}
	if len(dirsToSync) > 0 {
		sortedDirs := make([]string, 0, len(dirsToSync))
		for d := range dirsToSync {
			sortedDirs = append(sortedDirs, d)
		}
		sort.Strings(sortedDirs)
		for _, d := range sortedDirs {
			observedGen, hadPending := observePendingDeletedDirSyncGen(canonRoot, d)
			if err := syncSnapshotOutputDirHook(d); err != nil {
				recordPendingDeletedDirSyncWithInfo(canonRoot, dirsToSync, d)
				return fmt.Errorf("snapshots: sync containing directory %q before dropping retired state-history segments: %w", d, err)
			}
			clearPendingDeletedDirSyncIfGen(canonRoot, d, observedGen, hadPending)
		}
	}
	// Post-sync final validation: re-verify every dropped path binding and
	// confirm none of the unlinked files reappeared during directory sync.
	for _, item := range droppedPhysical {
		_, _, postPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, item.relPath)
		if pathErr != nil || postPhys != item.physPath {
			return fmt.Errorf("snapshots: retired state-history segment %q changed physical binding during retention check", item.relPath)
		}
		if _, statErr := os.Lstat(item.physPath); !os.IsNotExist(statErr) {
			return fmt.Errorf("snapshots: refusing uncoordinated publication that drops retired state-history segment %q while file reappeared on disk", item.relPath)
		}
	}
	return nil
}

func publishManifestLockedWithSyncMode(dir string, manifest *Manifest, syncDir func(string) error, coordinatedStaging bool) error {
	return publishManifestLockedWithSyncModeAndGuard(dir, manifest, syncDir, coordinatedStaging, nil)
}

func publishManifestLockedWithSyncModeAndGuard(dir string, manifest *Manifest, syncDir func(string) error, coordinatedStaging bool, guard *verifiedManifestPublicationGuard) error {
	_, err := publishManifestLockedWithSyncModeGuardAndDigest(dir, manifest, syncDir, coordinatedStaging, guard)
	return err
}

func publishManifestLockedWithSyncModeGuardAndDigest(dir string, manifest *Manifest, syncDir func(string) error, coordinatedStaging bool, guard *verifiedManifestPublicationGuard) ([32]byte, error) {
	var zeroDigest [32]byte
	if manifest == nil {
		return zeroDigest, errors.New("snapshots: nil manifest")
	}
	targetDir := dir
	if guard != nil && guard.canonRoot != "" {
		targetDir = guard.canonRoot
	}
	normalizeManifest(manifest)
	if manifest.Version == 0 {
		manifest.Version = CurrentManifestVersion
	}
	if manifest.Generation == 0 {
		manifest.Generation = 1
	}
	normalizeChainIdentity(manifest.Chain)
	if manifest.PublishedUnix == 0 {
		manifest.PublishedUnix = time.Now().Unix()
	}
	sortSegments(manifest.Segments)
	sortSegments(manifest.Retired)
	if err := manifest.validate(true); err != nil {
		return zeroDigest, err
	}
	if binding, staged := historyStagingRetentionFor(targetDir); staged {
		prior, err := LoadProductionManifest(targetDir)
		if err != nil && !os.IsNotExist(err) {
			return zeroDigest, err
		}
		if err == nil {
			if manifest.HistoryStagingResetEpoch < prior.HistoryStagingResetEpoch {
				return zeroDigest, errors.New("snapshots: cold publication dropped durable history staging reset epoch")
			}
			if manifest.Generation < prior.Generation {
				return zeroDigest, fmt.Errorf("snapshots: refusing staged publication that regresses manifest generation %d below %d", manifest.Generation, prior.Generation)
			}
			if prior.Chain != nil {
				if manifest.Chain == nil {
					return zeroDigest, errors.New("snapshots: refusing staged publication that drops manifest chain identity")
				}
				if err := manifest.ValidateChainIdentity(*prior.Chain); err != nil {
					return zeroDigest, fmt.Errorf("snapshots: refusing staged publication with conflicting chain identity: %w", err)
				}
			}
			if !coordinatedStaging {
				if manifestDisplacesActiveStagedHistory(prior, manifest) {
					return zeroDigest, errors.New("snapshots: refusing uncoordinated publication that displaces active staged state-history segments")
				}
				if err := checkStagedPublicationRetiredRetention(targetDir, prior, manifest, binding); err != nil {
					return zeroDigest, err
				}
			}
		}
	}
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return zeroDigest, err
	}
	// Every publication is reread for byte-identity cache checks. Compact JSON
	// reduces both that input and serialization work without changing its schema.
	data, err := marshalManifestJSON(manifest)
	if err != nil {
		return zeroDigest, err
	}
	if err := writeManifestBytesWithSyncAndGuard(dir, data, syncDir, guard); err != nil {
		return zeroDigest, err
	}
	rememberPublishedManifest(data, manifest)
	return sha256.Sum256(data), nil
}

// Keep the durability boundary identical for complete and progress-only writes.
func writeManifestBytes(dir string, data []byte) error {
	return writeManifestBytesWithSyncAndGuard(dir, data, syncSnapshotDir, nil)
}

// manifestPostRenameSyncError wraps a directory-sync failure that happened
// AFTER os.Rename already replaced manifest.json on disk. Because on-disk
// publication durability is uncertain, callers MUST fail closed (keep staging
// closed and retain newly written segment files). Any error not matching this
// type is a definitive pre-rename failure where the prior manifest is intact.
type manifestPostRenameSyncError struct {
	err error
}

func (e *manifestPostRenameSyncError) Error() string { return e.err.Error() }
func (e *manifestPostRenameSyncError) Unwrap() error { return e.err }

func isManifestPostRenameSyncError(err error) bool {
	var postRename *manifestPostRenameSyncError
	return errors.As(err, &postRename)
}

var testWriteManifestPostRenameSyncHook func(string) error
var testBeforeManifestRenameHook func(suppliedDir, targetDir string)

func writeManifestBytesWithSync(dir string, data []byte, syncDir func(string) error) error {
	return writeManifestBytesWithSyncAndGuard(dir, data, syncDir, nil)
}

func writeManifestBytesWithSyncAndGuard(dir string, data []byte, syncDir func(string) error, guard *verifiedManifestPublicationGuard) error {
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	targetDir := dir
	if guard != nil && guard.canonRoot != "" {
		targetDir = guard.canonRoot
	}
	tmp, err := os.CreateTemp(targetDir, ".manifest-*.tmp")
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
	if hook := testBeforeManifestRenameHook; hook != nil {
		hook(dir, targetDir)
	}
	if err := guard.revalidate(); err != nil {
		return err
	}
	renameTarget := filepath.Join(targetDir, ManifestFile)
	syncSeq := beginManifestDirPendingSync(targetDir)
	if err := os.Rename(tmpName, renameTarget); err != nil {
		abortManifestDirPendingSync(targetDir, syncSeq)
		return err
	}
	bumpProductionManifestWriteEpoch()
	manifestVisibilityEpoch.Add(1)
	// The manifest is the publication boundary for cold coverage. Persist the
	// directory entry after the atomic rename before a caller may use that
	// coverage to delete duplicate hot rows.
	if err := runManifestPostRenameDirSync(targetDir, syncDir); err != nil {
		return &manifestPostRenameSyncError{err: err}
	}
	completeManifestDirPendingSync(targetDir, syncSeq)
	return nil
}

var (
	pendingManifestSyncMu     sync.Mutex
	pendingManifestSyncLatest = make(map[string]uint64)
	pendingManifestSyncedSeq  = make(map[string]uint64)
)

func runManifestPostRenameDirSync(targetDir string, syncDir func(string) error) error {
	if hook := testWriteManifestPostRenameSyncHook; hook != nil {
		return hook(targetDir)
	}
	if syncDir == nil {
		syncDir = syncSnapshotDir
	}
	return syncDir(targetDir)
}

func beginManifestDirPendingSync(targetDir string) uint64 {
	key := canonicalSnapshotPath(targetDir)
	pendingManifestSyncMu.Lock()
	defer pendingManifestSyncMu.Unlock()
	seq := pendingManifestSyncLatest[key] + 1
	pendingManifestSyncLatest[key] = seq
	return seq
}

func abortManifestDirPendingSync(targetDir string, seq uint64) {
	key := canonicalSnapshotPath(targetDir)
	pendingManifestSyncMu.Lock()
	defer pendingManifestSyncMu.Unlock()
	if pendingManifestSyncLatest[key] == seq && pendingManifestSyncedSeq[key] == seq-1 {
		if seq == 1 {
			delete(pendingManifestSyncLatest, key)
			delete(pendingManifestSyncedSeq, key)
		} else {
			pendingManifestSyncLatest[key] = seq - 1
		}
	}
}

func completeManifestDirPendingSync(targetDir string, seq uint64) {
	key := canonicalSnapshotPath(targetDir)
	pendingManifestSyncMu.Lock()
	defer pendingManifestSyncMu.Unlock()
	if seq > pendingManifestSyncedSeq[key] {
		pendingManifestSyncedSeq[key] = seq
	}
	if pendingManifestSyncedSeq[key] >= pendingManifestSyncLatest[key] {
		delete(pendingManifestSyncLatest, key)
		delete(pendingManifestSyncedSeq, key)
	}
}

// EnsureManifestDirSynced guarantees that any prior or concurrent in-process
// manifest.json rename in dir has durably synced its parent directory entry
// before destructive hot-history or state-code pruning relies on it.
func EnsureManifestDirSynced(dir string) error {
	if dir == "" {
		return nil
	}
	targetDir := canonicalSnapshotPath(dir)
	pendingManifestSyncMu.Lock()
	latest := pendingManifestSyncLatest[targetDir]
	synced := pendingManifestSyncedSeq[targetDir]
	pendingManifestSyncMu.Unlock()
	if latest <= synced {
		return nil
	}
	if err := runManifestPostRenameDirSync(targetDir, syncSnapshotoutputDirFn()); err != nil {
		return &manifestPostRenameSyncError{err: err}
	}
	completeManifestDirPendingSync(targetDir, latest)
	return nil
}

func syncSnapshotoutputDirFn() func(string) error {
	if hook := syncSnapshotOutputDirHook; hook != nil {
		return hook
	}
	return syncSnapshotDir
}

func (m *Manifest) Validate() error {
	if isCachedImmutableValidatedManifest(m) {
		return nil
	}
	return m.validate(false)
}

// ordered is used only immediately after sortSegments, inside publication.
// Public validation accepts arbitrary caller ordering.
func (m *Manifest) validate(ordered bool) error {
	if m == nil {
		return errors.New("snapshots: nil manifest")
	}
	if m.Version != CurrentManifestVersion {
		return fmt.Errorf("snapshots: unsupported manifest version %d", m.Version)
	}
	if m.CommitmentScheme != rawdb.LatestDomainCommitmentScheme || m.ElementVersion != rawdb.StateCommitmentElementVersion {
		return errors.New("snapshots: unsupported commitment schema; fresh-genesis resync required")
	}
	if m.VisibleTxEnd < m.VisibleTxStart {
		return fmt.Errorf("snapshots: visible range [%d,%d] is inverted", m.VisibleTxStart, m.VisibleTxEnd)
	}
	if err := validateChainIdentity(m.Chain); err != nil {
		return err
	}
	if err := validateMuHashLatestCut(m); err != nil {
		return err
	}
	// Reuse the duplicate-path index for companion validation. Scanning the
	// entire catalog for each history/index/accessor triple is quadratic in
	// the number of cold segments and competes with import on every load.
	seenPath := make(map[string]*SegmentRef, len(m.Segments))
	var systemRoutingCount int
	var smallSystemRoutingCount int
	// Overlap validation needs only bounds, not owned copies of every path,
	// checksum and other identity field. Full refs are still checked below and
	// retained in seenPath for companion validation.
	type validationRange struct{ from, to uint64 }
	var byFamily map[segmentFamily][]validationRange
	if !ordered {
		byFamily = make(map[segmentFamily][]validationRange)
	}
	for i := range m.Segments {
		seg := &m.Segments[i]
		if seg.Kind == SegmentSmallSystemHistoryRouting {
			smallSystemRoutingCount++
			if smallSystemRoutingCount > 1 {
				return errors.New("snapshots: multiple small system history routing segments")
			}
		}
		if seg.Kind == SegmentSystemHistoryRouting {
			systemRoutingCount++
			if systemRoutingCount > 1 {
				return errors.New("snapshots: multiple system history routing segments")
			}
		}
		visibleStart, visibleEnd := m.VisibleTxStart, m.VisibleTxEnd
		if cfg, ok := DefaultDomainRegistry().ConfigForRef(*seg); ok && cfg.HasLatest && m.LatestStateTxNum > 0 && (seg.Kind == SegmentLatest || seg.Kind == SegmentAccessor || seg.Kind == SegmentBTree) {
			visibleStart = 0
			visibleEnd = m.LatestStateTxNum
		}
		if err := validateActiveSegment(*seg, visibleStart, visibleEnd); err != nil {
			return err
		}
		if _, dup := seenPath[seg.Path]; dup {
			return fmt.Errorf("snapshots: duplicate segment path %q", seg.Path)
		}
		seenPath[seg.Path] = seg
		if !ordered {
			fam := segmentFamily{dataset: seg.normalizedDataset(), domain: seg.Domain, kind: seg.Kind}
			byFamily[fam] = append(byFamily[fam], validationRange{seg.FromTxNum, seg.ToTxNum})
		}
	}
	if ordered {
		// sortSegments groups exactly the same dataset/domain/kind family and
		// then orders by range start/end. Any overlap, including nesting,
		// therefore has an overlapping adjacent pair. Check after all refs so
		// malformed individual identities still fail before range overlap.
		for i := 1; i < len(m.Segments); i++ {
			prior, next := &m.Segments[i-1], &m.Segments[i]
			if prior.normalizedDataset() == next.normalizedDataset() && prior.Domain == next.Domain && prior.Kind == next.Kind && next.FromTxNum <= prior.ToTxNum {
				return fmt.Errorf("snapshots: overlapping %s segments for domain %#04x: [%d,%d] and [%d,%d]",
					next.Kind, uint16(next.Domain), prior.FromTxNum, prior.ToTxNum, next.FromTxNum, next.ToTxNum)
			}
		}
	}
	for family, segments := range byFamily {
		sort.Slice(segments, func(i, j int) bool {
			if segments[i].from == segments[j].from {
				return segments[i].to < segments[j].to
			}
			return segments[i].from < segments[j].from
		})
		for i := 1; i < len(segments); i++ {
			if segments[i].from <= segments[i-1].to {
				return fmt.Errorf("snapshots: overlapping %s segments for domain %#04x: [%d,%d] and [%d,%d]",
					family.kind, uint16(family.domain),
					segments[i-1].from, segments[i-1].to,
					segments[i].from, segments[i].to)
			}
		}
	}
	for _, seg := range m.Retired {
		if err := validateRetiredSegment(seg); err != nil {
			return err
		}
	}
	if err := validateHistoryBinaryCompanionTriples(m, seenPath); err != nil {
		return err
	}
	if err := validateLatestBinaryCompanionTriples(m); err != nil {
		return err
	}
	if err := validateChainIndexCompanions(m); err != nil {
		return err
	}
	if err := validateEventLogIndexCompanionsWithOrder(m, ordered); err != nil {
		return err
	}
	return nil
}

func (m *Manifest) ValidateProduction() error {
	if m == nil {
		return errors.New("snapshots: nil manifest")
	}
	if err := validateProductionHistorySegments(m); err != nil {
		return err
	}
	return validateProductionEventLogIndexCompanions(m)
}

func (m *Manifest) ValidateChainIdentity(expected ChainIdentity) error {
	if m == nil {
		return errors.New("snapshots: nil manifest")
	}
	normalizeChainIdentity(&expected)
	if err := validateChainIdentity(&expected); err != nil {
		return fmt.Errorf("snapshots: invalid expected chain identity: %w", err)
	}
	if m.Chain == nil {
		return errors.New("snapshots: manifest has no chain identity")
	}
	got := *m.Chain
	normalizeChainIdentity(&got)
	if got != expected {
		return fmt.Errorf("snapshots: manifest chain identity mismatch: got chainId=%d networkId=%d genesisHash=%s forkConfigHash=%s, want chainId=%d networkId=%d genesisHash=%s forkConfigHash=%s",
			got.ChainID, got.NetworkID, got.GenesisHash, got.ForkConfigHash,
			expected.ChainID, expected.NetworkID, expected.GenesisHash, expected.ForkConfigHash)
	}
	return nil
}

// EnsureProductionManifestChainIdentity attaches identity to the active
// production manifest when it is still legacy/unbound. An existing identity
// must match exactly; snapshot publishers must never relabel a manifest from a
// different chain.
func EnsureProductionManifestChainIdentity(dir string, identity ChainIdentity) (*Manifest, error) {
	normalizeChainIdentity(&identity)
	if err := validateChainIdentity(&identity); err != nil {
		return nil, fmt.Errorf("snapshots: invalid production manifest chain identity: %w", err)
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	if manifest.Chain != nil {
		if err := manifest.ValidateChainIdentity(identity); err != nil {
			return nil, err
		}
		return manifest, nil
	}
	manifest.Chain = &identity
	if err := publishManifestLocked(dir, manifest); err != nil {
		return nil, err
	}
	return manifest, nil
}

type segmentFamily struct {
	dataset SegmentDataset
	domain  kvdomains.KVDomain
	kind    SegmentKind
}

func cloneManifest(in *Manifest) *Manifest {
	if in == nil {
		return nil
	}
	out := *in
	out.lookup = nil // a detached public copy may be mutated independently
	if in.Chain != nil {
		chain := *in.Chain
		out.Chain = &chain
	}
	if in.Progress != nil {
		progress := *in.Progress
		out.Progress = &progress
	}
	out.Segments = append([]SegmentRef(nil), in.Segments...)
	out.Retired = append([]SegmentRef(nil), in.Retired...)
	return &out
}

func normalizeManifest(manifest *Manifest) {
	if manifest != nil {
		if manifest.CommitmentScheme == "" {
			manifest.CommitmentScheme = rawdb.LatestDomainCommitmentScheme
		}
		if manifest.ElementVersion == 0 {
			manifest.ElementVersion = rawdb.StateCommitmentElementVersion
		}
	}
	if manifest.Generation == 0 {
		manifest.Generation = 1
	}
	normalizeChainIdentity(manifest.Chain)
}

func normalizeChainIdentity(identity *ChainIdentity) {
	if identity == nil {
		return
	}
	identity.GenesisHash = normalizeHashLiteral(identity.GenesisHash)
	identity.ForkConfigHash = strings.ToLower(strings.TrimSpace(identity.ForkConfigHash))
}

func validateChainIdentity(identity *ChainIdentity) error {
	if identity == nil {
		return nil
	}
	if identity.GenesisHash == "" {
		return errors.New("snapshots: chain identity missing genesisHash")
	}
	if err := validateHexHash("genesisHash", identity.GenesisHash); err != nil {
		return err
	}
	if identity.ForkConfigHash != "" {
		if !strings.HasPrefix(identity.ForkConfigHash, "sha256:") {
			return fmt.Errorf("snapshots: chain identity forkConfigHash %q must use sha256:<hex>", identity.ForkConfigHash)
		}
		if err := validateHexHash("forkConfigHash", strings.TrimPrefix(identity.ForkConfigHash, "sha256:")); err != nil {
			return err
		}
	}
	return nil
}

func normalizeHashLiteral(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	return strings.TrimPrefix(s, "0x")
}

func validateHexHash(field, value string) error {
	if len(value) != 64 {
		return fmt.Errorf("snapshots: chain identity %s has %d hex chars, want 64", field, len(value))
	}
	if _, err := hex.DecodeString(value); err != nil {
		return fmt.Errorf("snapshots: chain identity %s is not hex: %w", field, err)
	}
	return nil
}

func validateHistoryBinaryCompanionTriples(manifest *Manifest, byPath map[string]*SegmentRef) error {
	if manifest == nil {
		return nil
	}
	historyByCompanion := make(map[string]struct{}, len(manifest.Segments)/2)
	registry := DefaultDomainRegistry()
	// Duplicate paths have already failed Validate. Retain every identity
	// predicate of DomainCfg.historyCompanionRef, including the legacy zero
	// aggregation-step normalization; a matching filename alone is not proof.
	companion := func(cfg DomainCfg, history SegmentRef, kind SegmentKind, path string) (*SegmentRef, bool) {
		ref := byPath[path]
		return ref, path != "" && ref != nil && ref.normalizedDataset() == cfg.Dataset &&
			ref.Kind == kind && ref.FromTxNum == history.FromTxNum && ref.ToTxNum == history.ToTxNum &&
			ref.effectiveAggregationSteps() == history.effectiveAggregationSteps()
	}
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.SelfIndexed && ref.Kind != SegmentAccessor {
			return fmt.Errorf("snapshots: non-accessor %s %s %q cannot set selfIndexed", ref.normalizedDataset(), ref.Kind, ref.Path)
		}
		if ref.Kind != SegmentHistory {
			continue
		}
		cfg, ok := registry.ConfigForRef(*ref)
		if !ok || !cfg.IsHistoryBinarySegmentPath(ref.Path) {
			continue
		}
		var accessorRef *SegmentRef
		var hasAccessor bool
		if cfg.HasHistoryAccessor {
			accessorRef, hasAccessor = companion(cfg, *ref, SegmentAccessor, cfg.HistoryAccessorPathFor(ref.Path))
			if !hasAccessor {
				return fmt.Errorf("snapshots: binary %s history %q missing required accessor %q", cfg.Dataset, ref.Path, cfg.HistoryAccessorPathFor(ref.Path))
			}
			historyByCompanion[accessorRef.Path] = struct{}{}
		}
		if cfg.HasHistoryInvertedIndex {
			idxRef, ok := companion(cfg, *ref, SegmentInverted, cfg.HistoryIndexPathFor(ref.Path))
			if !ok {
				if !(hasAccessor && accessorRef.SelfIndexed) {
					return fmt.Errorf("snapshots: binary %s history %q missing required index %q", cfg.Dataset, ref.Path, cfg.HistoryIndexPathFor(ref.Path))
				}
			} else {
				historyByCompanion[idxRef.Path] = struct{}{}
			}
		}
	}
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.Kind != SegmentInverted && ref.Kind != SegmentAccessor {
			continue
		}
		cfg, ok := registry.ConfigForRef(*ref)
		if !ok || !cfg.HasHistory {
			continue
		}
		if _, ok := historyByCompanion[ref.Path]; !ok && cfg.IsHistoryBinaryCompanionPath(ref.Path) {
			return fmt.Errorf("snapshots: binary %s %s %q has no matching history segment", cfg.Dataset, ref.Kind, ref.Path)
		}
	}
	return nil
}

func validateLatestBinaryCompanionTriples(manifest *Manifest) error {
	if manifest == nil {
		return nil
	}
	registry := DefaultDomainRegistry()
	companionByLatest := make(map[string]struct{})
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.Kind != SegmentLatest || !isLatestBinarySegmentPath(ref.Path) {
			continue
		}
		cfg, ok := registry.ConfigForRef(*ref)
		if !ok || !cfg.HasLatest {
			continue
		}
		if cfg.HasLatestAccessor {
			accessorRef, ok := latestBinaryAccessorRef(manifest, *ref)
			if ok {
				companionByLatest[accessorRef.Path] = struct{}{}
			}
		}
		if cfg.HasLatestBTree {
			btreeRef, ok := latestBinaryBTreeRef(manifest, *ref)
			if !ok {
				return fmt.Errorf("snapshots: binary latest %q missing required btree %q", ref.Path, latestBinaryBTreePath(ref.Path))
			}
			companionByLatest[btreeRef.Path] = struct{}{}
		}
	}
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.Kind != SegmentAccessor && ref.Kind != SegmentBTree {
			continue
		}
		cfg, ok := registry.ConfigForRef(*ref)
		if !ok || !cfg.HasLatest {
			continue
		}
		switch {
		case ref.Kind == SegmentAccessor && strings.EqualFold(filepath.Ext(ref.Path), ".lidx"):
			if _, ok := companionByLatest[ref.Path]; !ok {
				return fmt.Errorf("snapshots: binary latest accessor %q has no matching latest segment", ref.Path)
			}
		case ref.Kind == SegmentBTree && strings.EqualFold(filepath.Ext(ref.Path), ".bt"):
			if _, ok := companionByLatest[ref.Path]; !ok {
				return fmt.Errorf("snapshots: binary latest btree %q has no matching latest segment", ref.Path)
			}
		}
	}
	return nil
}

func validateProductionHistorySegments(manifest *Manifest) error {
	if manifest == nil {
		return nil
	}
	registry := DefaultDomainRegistry()
	byPath := make(map[string]*SegmentRef, len(manifest.Segments))
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		byPath[ref.Path] = ref
	}
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentInverted {
			return unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx companion %q", ref.Path))
		}
		if ref.Kind != SegmentHistory {
			continue
		}
		cfg, ok := registry.ConfigForRef(*ref)
		if !ok || !cfg.HasHistory {
			continue
		}
		if !cfg.IsHistoryBinarySegmentPath(ref.Path) {
			return fmt.Errorf("snapshots: production %s history segment %q must use binary .seg history with registered companions", cfg.Dataset, ref.Path)
		}
		if ref.normalizedDataset() == SegmentDatasetStateDomainChange {
			accPath := cfg.HistoryAccessorPathFor(ref.Path)
			accRef, ok := byPath[accPath]
			if !ok || accRef.Kind != SegmentAccessor || !accRef.SelfIndexed ||
				accRef.normalizedDataset() != SegmentDatasetStateDomainChange ||
				accRef.Domain != ref.Domain ||
				accRef.FromTxNum != ref.FromTxNum || accRef.ToTxNum != ref.ToTxNum ||
				accRef.AggregationSteps != ref.AggregationSteps {
				return fmt.Errorf("snapshots: production %s history segment %q requires matching self-indexed V13 accessor %q", cfg.Dataset, ref.Path, accPath)
			}
		}
	}
	return nil
}

func validateProductionEventLogIndexCompanions(manifest *Manifest) error {
	if manifest == nil {
		return nil
	}
	type blockRange struct {
		from, to uint64
	}
	var eventRanges map[blockRange]int
	var hasIndexes bool
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		if ref.Kind == SegmentEventLogIndex {
			hasIndexes = true
		}
	}
	if !hasIndexes {
		return nil
	}
	eventRanges = make(map[blockRange]int)
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() == SegmentDatasetEventLog && ref.Kind == SegmentEventLog {
			eventRanges[blockRange{from: ref.FromTxNum, to: ref.ToTxNum}]++
		}
	}
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() != SegmentDatasetEventLog || ref.Kind != SegmentEventLogIndex {
			continue
		}
		if count := eventRanges[blockRange{from: ref.FromTxNum, to: ref.ToTxNum}]; count != 1 {
			return fmt.Errorf("snapshots: production event-log-index %q [%d,%d] requires 1 exact matching event-log segment, got %d", ref.Path, ref.FromTxNum, ref.ToTxNum, count)
		}
	}
	return nil
}

func validateActiveSegment(seg SegmentRef, visibleStart, visibleEnd uint64) error {
	if err := validateSegmentRef(seg); err != nil {
		return err
	}
	if isBlockNumberedSegmentKind(seg.Kind) {
		return nil
	}
	if seg.FromTxNum < visibleStart || seg.ToTxNum > visibleEnd {
		return fmt.Errorf("snapshots: segment %q range [%d,%d] outside visible range [%d,%d]",
			seg.Path, seg.FromTxNum, seg.ToTxNum, visibleStart, visibleEnd)
	}
	return nil
}

func validateRetiredSegment(seg SegmentRef) error {
	return validateSegmentRef(seg)
}

func validateSegment(seg SegmentRef, visibleStart, visibleEnd uint64) error {
	return validateActiveSegment(seg, visibleStart, visibleEnd)
}

func validateSegmentRef(seg SegmentRef) error {
	if seg.SourceBlockHash != "" {
		if seg.Kind != SegmentEventLog && seg.Kind != SegmentCallTraceIndex {
			return errors.New("snapshots: source block hash is only valid on event-log or call-trace-index segments")
		}
		if _, err := parseEventSourceBlockHash(seg.SourceBlockHash); err != nil {
			return err
		}
	}
	switch seg.Kind {
	case SegmentLatest, SegmentAccessor, SegmentBTree, SegmentHistory, SegmentInverted, SegmentSmallSystemHistoryRouting, SegmentMetadataHistoryRouting, SegmentSystemHistoryRouting, SegmentAccountHistoryRouting, SegmentStorageHistoryRouting, SegmentAuxiliaryKVHistoryRouting, SegmentChainFreezer, SegmentChainIndex, SegmentChainFreezerAccessor, SegmentBalanceTrace, SegmentSectionBloom, SegmentEventLog, SegmentEventLogIndex, SegmentCallTraceIndex, SegmentCallTraceRouting:
	default:
		return fmt.Errorf("snapshots: unknown segment kind %q", seg.Kind)
	}
	if seg.LookupRoot != "" && seg.Kind != SegmentAccountHistoryRouting && seg.Kind != SegmentStorageHistoryRouting && seg.Kind != SegmentAuxiliaryKVHistoryRouting && seg.Kind != SegmentCallTraceRouting {
		return errors.New("snapshots: unexpected lookup root on canonical segment")
	}
	if seg.Kind == SegmentAccountHistoryRouting || seg.Kind == SegmentStorageHistoryRouting || seg.Kind == SegmentAuxiliaryKVHistoryRouting || seg.Kind == SegmentCallTraceRouting {
		if digest, ok := snapshotChecksumDigest(seg.LookupRoot); !ok || len(digest) != 64 || seg.LookupRoot != "sha256:"+digest {
			return fmt.Errorf("snapshots: %s requires a SHA256 metadata root", seg.Kind)
		}
	}
	dataset := seg.normalizedDataset()
	if seg.Kind == SegmentBalanceTrace {
		if err := validateBalanceTraceSegmentRefDataset(seg, dataset); err != nil {
			return err
		}
	} else if seg.Kind == SegmentSectionBloom {
		if err := validateSectionBloomSegmentRefDataset(seg, dataset); err != nil {
			return err
		}
	} else if seg.Kind == SegmentEventLog || seg.Kind == SegmentEventLogIndex {
		if err := validateEventLogSegmentRefDataset(seg, dataset); err != nil {
			return err
		}
	} else if seg.Kind == SegmentCallTraceIndex || seg.Kind == SegmentCallTraceRouting {
		if err := validateCallTraceSegmentRefDataset(seg, dataset); err != nil {
			return err
		}
	} else if isChainBlockSegmentKind(seg.Kind) {
		if err := validateChainFreezerSegmentRefDataset(seg, dataset); err != nil {
			return err
		}
	} else if seg.Kind == SegmentLatest {
		if err := validateLatestSegmentRefDataset(seg, dataset); err != nil {
			return err
		}
	} else {
		if err := validateIndexedSegmentRefDataset(seg, dataset); err != nil {
			return err
		}
	}
	if seg.ToTxNum < seg.FromTxNum {
		return fmt.Errorf("snapshots: segment %q range [%d,%d] is inverted", seg.Path, seg.FromTxNum, seg.ToTxNum)
	}
	if seg.Path == "" || (!isCleanRelativeSlashPath(seg.Path) && (filepath.IsAbs(seg.Path) || filepath.Clean(seg.Path) != seg.Path || seg.Path == "." || hasParentDir(seg.Path))) {
		return fmt.Errorf("snapshots: invalid relative segment path %q", seg.Path)
	}
	return nil
}

func isCleanRelativeSlashPath(path string) bool {
	if filepath.Separator != '/' || path == "" || path[0] == '/' || path[len(path)-1] == '/' {
		return false
	}
	segStart := 0
	for i := 0; i <= len(path); i++ {
		if i == len(path) {
			part := path[segStart:]
			return part != "" && part != "." && part != ".."
		}
		if path[i] == '\\' {
			return false
		}
		if path[i] == '/' {
			part := path[segStart:i]
			if part == "" || part == "." || part == ".." {
				return false
			}
			segStart = i + 1
		}
	}
	return true
}

func isChainBlockSegmentKind(kind SegmentKind) bool {
	return kind == SegmentChainFreezer || kind == SegmentChainIndex || kind == SegmentChainFreezerAccessor
}

func isBlockNumberedSegmentKind(kind SegmentKind) bool {
	return isChainBlockSegmentKind(kind) || kind == SegmentBalanceTrace || kind == SegmentSectionBloom || kind == SegmentEventLog || kind == SegmentEventLogIndex || kind == SegmentCallTraceIndex || kind == SegmentCallTraceRouting
}

func validateChainFreezerSegmentRefDataset(seg SegmentRef, dataset SegmentDataset) error {
	if dataset != SegmentDatasetChainFreezer {
		return fmt.Errorf("snapshots: %s segment %q must use dataset %q, got %q", seg.Kind, seg.Path, SegmentDatasetChainFreezer, seg.Dataset)
	}
	if seg.Domain != 0 {
		return fmt.Errorf("snapshots: %s segment %q must not set kv domain %#04x", dataset, seg.Path, uint16(seg.Domain))
	}
	return nil
}

func validateBalanceTraceSegmentRefDataset(seg SegmentRef, dataset SegmentDataset) error {
	if dataset != SegmentDatasetBalanceTrace {
		return fmt.Errorf("snapshots: %s segment %q must use dataset %q, got %q", seg.Kind, seg.Path, SegmentDatasetBalanceTrace, seg.Dataset)
	}
	if seg.Domain != 0 {
		return fmt.Errorf("snapshots: %s segment %q must not set kv domain %#04x", dataset, seg.Path, uint16(seg.Domain))
	}
	return nil
}

func validateSectionBloomSegmentRefDataset(seg SegmentRef, dataset SegmentDataset) error {
	if dataset != SegmentDatasetSectionBloom {
		return fmt.Errorf("snapshots: %s segment %q must use dataset %q, got %q", seg.Kind, seg.Path, SegmentDatasetSectionBloom, seg.Dataset)
	}
	if seg.Domain != 0 {
		return fmt.Errorf("snapshots: %s segment %q must not set kv domain %#04x", dataset, seg.Path, uint16(seg.Domain))
	}
	return nil
}

func validateEventLogSegmentRefDataset(seg SegmentRef, dataset SegmentDataset) error {
	if dataset != SegmentDatasetEventLog {
		return fmt.Errorf("snapshots: %s segment %q must use dataset %q, got %q", seg.Kind, seg.Path, SegmentDatasetEventLog, seg.Dataset)
	}
	if seg.Domain != 0 {
		return fmt.Errorf("snapshots: %s segment %q must not set kv domain %#04x", dataset, seg.Path, uint16(seg.Domain))
	}
	return nil
}

func validateCallTraceSegmentRefDataset(seg SegmentRef, dataset SegmentDataset) error {
	if dataset != SegmentDatasetCallTraces {
		return fmt.Errorf("snapshots: %s segment %q must use dataset %q, got %q", seg.Kind, seg.Path, SegmentDatasetCallTraces, seg.Dataset)
	}
	if seg.Domain != 0 {
		return fmt.Errorf("snapshots: %s segment %q must not set kv domain %#04x", dataset, seg.Path, uint16(seg.Domain))
	}
	return nil
}

// CallTraceIndexSegments returns all active cold .cti segments sorted ascending
// by FromTxNum (block number).
func (m *Manifest) CallTraceIndexSegments() []SegmentRef {
	if m == nil {
		return nil
	}
	var out []SegmentRef
	for _, ref := range m.Segments {
		if ref.Kind == SegmentCallTraceIndex && ref.normalizedDataset() == SegmentDatasetCallTraces {
			out = append(out, ref)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].FromTxNum != out[j].FromTxNum {
			return out[i].FromTxNum < out[j].FromTxNum
		}
		return out[i].ToTxNum < out[j].ToTxNum
	})
	return out
}

// CallTraceRoutingSegments returns all active cold .ctr routing shards sorted
// ascending by FromTxNum (block number).
func (m *Manifest) CallTraceRoutingSegments() []SegmentRef {
	if m == nil {
		return nil
	}
	var out []SegmentRef
	for _, ref := range m.Segments {
		if ref.Kind == SegmentCallTraceRouting && ref.normalizedDataset() == SegmentDatasetCallTraces {
			out = append(out, ref)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].FromTxNum != out[j].FromTxNum {
			return out[i].FromTxNum < out[j].FromTxNum
		}
		return out[i].ToTxNum < out[j].ToTxNum
	})
	return out
}

func validateLatestSegmentRefDataset(seg SegmentRef, dataset SegmentDataset) error {
	cfg, ok := DefaultDomainRegistry().Dataset(dataset)
	if !ok || !cfg.HasLatest {
		return fmt.Errorf("snapshots: unknown latest dataset %q", seg.Dataset)
	}
	if err := cfg.ValidateRef(seg); err != nil {
		return err
	}
	return nil
}

func validateIndexedSegmentRefDataset(seg SegmentRef, dataset SegmentDataset) error {
	cfg, ok := DefaultDomainRegistry().Dataset(dataset)
	if !ok {
		if dataset != "" {
			return fmt.Errorf("snapshots: unknown %s dataset %q", seg.Kind, seg.Dataset)
		}
		if !kvdomains.IsRegistered(seg.Domain) {
			return fmt.Errorf("snapshots: unregistered domain %#04x", uint16(seg.Domain))
		}
		return nil
	}
	if !cfg.AllowsKind(seg.Kind) {
		return fmt.Errorf("snapshots: %s is not valid for %s segment %q", dataset, seg.Kind, seg.Path)
	}
	if err := cfg.ValidateRef(seg); err != nil {
		return err
	}
	return nil
}

func (seg SegmentRef) normalizedDataset() SegmentDataset {
	return seg.NormalizedDataset()
}

func (seg SegmentRef) NormalizedDataset() SegmentDataset {
	if seg.Dataset == "" && seg.Kind == SegmentLatest {
		return SegmentDatasetKVLatest
	}
	return seg.Dataset
}

func hasParentDir(path string) bool {
	path = filepath.ToSlash(path)
	for {
		part, rest, more := strings.Cut(path, "/")
		if part == ".." {
			return true
		}
		if !more {
			return false
		}
		path = rest
	}
}

func sortSegments(segments []SegmentRef) {
	sort.Slice(segments, func(i, j int) bool {
		if segments[i].normalizedDataset() != segments[j].normalizedDataset() {
			return segments[i].normalizedDataset() < segments[j].normalizedDataset()
		}
		if segments[i].Domain != segments[j].Domain {
			return segments[i].Domain < segments[j].Domain
		}
		if segments[i].Kind != segments[j].Kind {
			return segments[i].Kind < segments[j].Kind
		}
		if segments[i].FromTxNum != segments[j].FromTxNum {
			return segments[i].FromTxNum < segments[j].FromTxNum
		}
		if segments[i].ToTxNum != segments[j].ToTxNum {
			return segments[i].ToTxNum < segments[j].ToTxNum
		}
		return segments[i].Path < segments[j].Path
	})
}
