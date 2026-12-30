package snapshots

import (
	"bytes"
	"container/heap"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"github.com/gofrs/flock"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/common/muhash3072"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	ingestRestoreMinShards       = 1
	ingestRestoreMaxShards       = 8
	ingestRestoreChunkTargetRows = 256
	ingestRestoreChunkTargetSize = 64 << 10
	ingestRestoreChanBuffer      = 4
)

// InFlightMuHashResult captures the sharded in-flight MuHash3072 commitment and
// SST ingestion placement statistics computed while streaming latest-state
// snapshot segments.
type InFlightMuHashResult struct {
	Root        common.Hash
	State       muhash3072.State
	SourceRows  [3]uint64
	Verified    bool
	IngestStats pebbledb.SSTIngestStats
}

// IngestRestoreOptions configures zero-WA parallel SST ingestion + sharded
// in-flight MuHash3072 snapshot restoration.
type IngestRestoreOptions struct {
	RestoreVerifiedSnapshotOptions
	// VerifyFullScan performs an opt-in full-database Pebble re-scan via
	// VerifyRestoredSnapshotBoundaryWithOptions after SST ingestion in addition
	// to the mandatory pre-ingest in-flight MuHash3072 check.
	VerifyFullScan bool
	// SSTWriter tunes target SSTable file rotation and L6 Bloom filter policy.
	SSTWriter pebbledb.SSTWriterOptions
	// ShardCount overrides the power-of-two parallel shard count (1, 2, 4, or 8).
	// Zero auto-selects from GOMAXPROCS.
	ShardCount int
	// SkipSourceRootReconcile preserves the verified external source directory
	// untouched during RestoreSnapshotWithSSTIngestFromPinnedCatalog when the
	// caller already reconciles local destination state-snapshots separately.
	SkipSourceRootReconcile bool
}

// AcquireSnapshotMigrationLock takes the same nonblocking directory lock as
// offline migrations and the running node. Hold it across verification,
// restore and publication when using a pinned catalog.
func AcquireSnapshotMigrationLock(dir string) (func() error, error) {
	root, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(root, ".history-reference-migration.lock")
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return nil, errors.New("snapshots: non-regular migration lock")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	lock := flock.New(path)
	ok, err := lock.TryLock()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("snapshots: migration lock held")
	}
	return sync.OnceValue(lock.Close), nil
}

// VerifiedCatalogManifest binds one authenticated profile and generation.
// The manifest remains private so callers cannot substitute refs after verification.
type VerifiedCatalogManifest struct {
	binding  authenticatedSnapshotRootBinding
	manifest *Manifest
	report   ManifestVerificationReport
	profile  FetchProfile
	window   uint64
}

func (v *VerifiedCatalogManifest) Manifest() *Manifest { return cloneManifest(v.manifest) }

// PinVerifiedCatalogManifest verifies once under the caller's migration lock.
func PinVerifiedCatalogManifest(dir string, expected ChainIdentity, keys []ed25519.PublicKey, profile FetchProfile, window uint64) (*VerifiedCatalogManifest, error) {
	p, err := NormalizeFetchProfile(string(profile))
	if err != nil {
		return nil, err
	}
	binding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, err
	}
	_, m, r, err := VerifySignedSnapshotCatalogManifestProfile(binding.canonRoot, expected, keys, p, window)
	if err != nil {
		return nil, err
	}
	if err := binding.verify("catalog verification"); err != nil {
		return nil, err
	}
	return &VerifiedCatalogManifest{binding, cloneManifest(m), *r, p, window}, nil
}

// RestoreSnapshotWithSSTIngestFromPinnedCatalog uses exactly the pinned
// generation. The caller must retain the migration lock until return.
func RestoreSnapshotWithSSTIngestFromPinnedCatalog(db ethdb.KeyValueWriter, v *VerifiedCatalogManifest, opts IngestRestoreOptions) (*RestoreVerifiedSnapshotResult, InFlightMuHashResult, error) {
	if v == nil || v.manifest == nil {
		return nil, InFlightMuHashResult{}, errors.New("snapshots: missing verified catalog")
	}
	if err := v.binding.verify("pinned restore"); err != nil {
		return nil, InFlightMuHashResult{}, err
	}
	opts.Profile, opts.WindowBlocks = v.profile, v.window
	before := opts.BeforePublish
	opts.BeforePublish = func(store ethdb.KeyValueStore, m *Manifest) error {
		if before != nil {
			if err := before(store, cloneManifest(m)); err != nil {
				return err
			}
		}
		// The durable DB marker remains set until root reconciliation and
		// its directory barrier succeed. No second catalog read is needed.
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()
		if err := v.binding.verify("restore publication"); err != nil {
			return err
		}
		if opts.SkipSourceRootReconcile {
			return nil
		}
		dir := v.binding.canonRoot
		if v.profile == FetchProfileMinimal || v.profile == FetchProfileFull {
			if err := os.Remove(filepath.Join(dir, ManifestFile)); err != nil && !os.IsNotExist(err) {
				return err
			}
			bumpProductionManifestWriteEpoch()
			manifestVisibilityEpoch.Add(1)
			return syncSnapshotDir(dir)
		}
		guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, m.Segments, nil)
		if err != nil {
			return err
		}
		return publishManifestLockedWithGuard(dir, cloneManifest(v.manifest), guard)
	}
	return restoreSnapshotWithSSTIngestBound(db, v.binding.canonRoot, &v.binding, v.manifest, v.report, opts)
}

// RestoreSnapshotWithSSTIngestFromVerifiedCatalog verifies the signed snapshot
// catalog, streams latest-state segments in parallel into L6 ZstdBetter SSTs
// while verifying sharded MuHash3072 in flight before atomic pebble.DB.Ingest,
// restores mode-selected state-domain history, and atomically publishes HEAD.
func RestoreSnapshotWithSSTIngestFromVerifiedCatalog(
	db ethdb.KeyValueWriter,
	dir string,
	expected ChainIdentity,
	trustedKeys []ed25519.PublicKey,
	opts IngestRestoreOptions,
) (*RestoreVerifiedSnapshotResult, InFlightMuHashResult, error) {
	var (
		manifest *Manifest
		report   *ManifestVerificationReport
		err      error
	)
	if opts.Profile != "" && opts.Profile != FetchProfileAll && opts.Profile != FetchProfileArchive {
		_, manifest, report, err = VerifySignedSnapshotCatalogManifestProfile(dir, expected, trustedKeys, opts.Profile, opts.WindowBlocks)
	} else {
		_, manifest, report, err = VerifySignedSnapshotCatalogManifest(dir, expected, trustedKeys)
	}
	if err != nil {
		return nil, InFlightMuHashResult{}, err
	}
	return restoreSnapshotWithSSTIngestBound(db, dir, nil, manifest, *report, opts)
}

// RestoreSnapshotWithSSTIngestFromVerifiedManifest verifies the remote
// production manifest and restores latest + historical state via the zero-WA
// parallel SST ingest + in-flight MuHash3072 path.
func RestoreSnapshotWithSSTIngestFromVerifiedManifest(
	db ethdb.KeyValueWriter,
	dir string,
	expected ChainIdentity,
	opts IngestRestoreOptions,
) (*RestoreVerifiedSnapshotResult, InFlightMuHashResult, error) {
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, InFlightMuHashResult{}, err
	}
	manifest, report, err := VerifyRemoteProductionManifest(dir, expected)
	if err != nil {
		return nil, InFlightMuHashResult{}, err
	}
	if err := rootBinding.verify("verified snapshot SST ingest restore"); err != nil {
		return nil, InFlightMuHashResult{}, err
	}
	return restoreSnapshotWithSSTIngestBound(db, dir, &rootBinding, manifest, *report, opts)
}

func restoreSnapshotWithSSTIngestBound(
	db ethdb.KeyValueWriter,
	dir string,
	rootBinding *authenticatedSnapshotRootBinding,
	manifest *Manifest,
	report ManifestVerificationReport,
	opts IngestRestoreOptions,
) (*RestoreVerifiedSnapshotResult, InFlightMuHashResult, error) {
	var (
		binding  authenticatedSnapshotRootBinding
		inFlight InFlightMuHashResult
		err      error
	)
	if rootBinding != nil {
		binding = *rootBinding
	} else {
		binding, err = captureAuthenticatedSnapshotRootBinding(dir)
		if err != nil {
			return nil, inFlight, err
		}
	}
	mgr, err := OpenPinnedManager(dir, manifest)
	if err != nil {
		return nil, inFlight, err
	}
	manifest = mgr.Manifest()
	if manifest == nil {
		return nil, inFlight, errors.New("snapshots: manifest missing after verification")
	}
	if manifest.LatestStateTxNum == 0 {
		return nil, inFlight, errors.New("snapshots: full restore requires authenticated latest source/HEAD cut")
	}
	staged, err := newUnpublishedRestore(db)
	if err != nil {
		return nil, inFlight, err
	}
	if err := rawdb.InvalidatePagedDelegationLayout(staged); err != nil {
		return nil, inFlight, err
	}

	inFlight, err = restoreLatestParallelSSTAndMuHashBoundContext(
		context.Background(),
		mgr,
		manifest,
		staged,
		manifest.LatestStateTxNum,
		binding,
		opts.SSTWriter,
		opts.ShardCount,
		true,
	)
	if err != nil {
		return nil, inFlight, err
	}

	if opts.VerifyFullScan {
		if err := VerifyRestoredSnapshotBoundaryWithOptions(staged, mgr, manifest, opts.Boundary); err != nil {
			return nil, inFlight, err
		}
	} else {
		if err := verifyRestoredSnapshotBoundaryFromInFlight(staged, mgr, manifest, inFlight, opts.Boundary); err != nil {
			return nil, inFlight, err
		}
	}

	restoredHistory := &RestoreStateDomainHistoryResult{}
	skipHistory := profileSkipsHistory(opts.Profile)
	if !skipHistory {
		restoredHistory, err = mgr.restoreStateDomainHistoryBoundWithOptions(context.Background(), staged, manifest.VisibleTxStart, manifest.VisibleTxEnd, opts.ETL, true, &binding)
		if err != nil {
			return nil, inFlight, err
		}
	} else {
		restoredHistory.TxRangesRestored, err = ensureRestoreCutRange(staged)
		if err != nil {
			return nil, inFlight, err
		}
	}
	if err := binding.verify("verified snapshot restore commit"); err != nil {
		return nil, inFlight, err
	}
	if opts.BeforePublish != nil {
		if err := opts.BeforePublish(staged, manifest); err != nil {
			return nil, inFlight, err
		}
	}
	progress, err := staged.publish(manifest, opts.FinalMetadata)
	if err != nil {
		return nil, inFlight, err
	}
	return &RestoreVerifiedSnapshotResult{
		Verification:     report,
		RestoredTxNum:    manifest.LatestStateTxNum,
		ChangesRestored:  restoredHistory.ChangesRestored,
		TxRangesRestored: restoredHistory.TxRangesRestored,
		Progress:         progress,
	}, inFlight, nil
}

// verifyRestoredSnapshotBoundaryFromInFlight enforces every commitment HEAD,
// latest root, checkpoint, execution checkpoint, and custom rebuilder check from
// VerifyRestoredSnapshotBoundaryWithOptions using the in-flight MuHash3072
// accumulator result without re-scanning all ingested SSTs from Pebble.
func verifyRestoredSnapshotBoundaryFromInFlight(
	db ethdb.KeyValueReader,
	mgr *Manager,
	manifest *Manifest,
	inFlight InFlightMuHashResult,
	opts VerifyRestoredSnapshotBoundaryOptions,
) error {
	if db == nil || mgr == nil || manifest == nil {
		return nil
	}
	if manifestHasLatestDataset(manifest, SegmentDatasetCommitmentRoot) || manifestHasLatestDataset(manifest, SegmentDatasetCommitmentHead) {
		txNum := manifest.LatestStateTxNum
		expected, ok, err := mgr.GetCommitmentHead(txNum)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("snapshots: missing complete HEAD at snapshot cut")
		}
		got, ok, err := rawdb.ReadStateCommitmentHead(db)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("snapshots: restored source has no MuHash HEAD")
		}
		a, err := rawdb.EncodeStateCommitmentHead(expected)
		if err != nil {
			return err
		}
		b, err := rawdb.EncodeStateCommitmentHead(got)
		if err != nil {
			return err
		}
		if !bytes.Equal(a, b) {
			return errors.New("snapshots: restored complete HEAD differs from source cut")
		}
		root, ok, err := rawdb.ReadLatestDomainCommitmentRoot(db)
		if err != nil {
			return err
		}
		if !ok || root != got.Root {
			return errors.New("snapshots: restored latest commitment root / HEAD mismatch")
		}
		checkpoint, ok, err := rawdb.ReadLatestStateCommitmentCheckpoint(db)
		if err != nil {
			return err
		}
		if !ok || checkpoint.BlockNum != got.BlockNum || checkpoint.BlockHash != got.BlockHash || checkpoint.Root != got.Root || checkpoint.Scheme != got.Scheme {
			return errors.New("snapshots: commitment checkpoint differs from complete HEAD cut")
		}
		if !inFlight.Verified || inFlight.Root != got.Root || inFlight.State != got.State || inFlight.SourceRows != manifest.SourceRows {
			return errors.New("snapshots: restored source collection differs from complete MuHash HEAD")
		}
		if err := verifyRestoredExecutionCheckpoint(db, mgr, got); err != nil {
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
				return errors.New("snapshots: restored snapshot commitment root cannot be independently rebuilt without a rebuilder")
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

type packedPhysicalRowSpan struct {
	keyStart, keyEnd uint32
	valStart, valEnd uint32
}

type packedPhysicalChunk struct {
	arena []byte
	rows  []packedPhysicalRowSpan
}

func newPackedPhysicalChunk() *packedPhysicalChunk {
	return &packedPhysicalChunk{
		arena: make([]byte, 0, ingestRestoreChunkTargetSize),
		rows:  make([]packedPhysicalRowSpan, 0, ingestRestoreChunkTargetRows),
	}
}

func (c *packedPhysicalChunk) appendRow(physKey, physVal []byte) {
	ks := uint32(len(c.arena))
	c.arena = append(c.arena, physKey...)
	ke := uint32(len(c.arena))
	c.arena = append(c.arena, physVal...)
	ve := uint32(len(c.arena))
	c.rows = append(c.rows, packedPhysicalRowSpan{
		keyStart: ks,
		keyEnd:   ke,
		valStart: ke,
		valEnd:   ve,
	})
}

func (c *packedPhysicalChunk) row(i int) (key, val []byte) {
	sp := c.rows[i]
	return c.arena[sp.keyStart:sp.keyEnd], c.arena[sp.valStart:sp.valEnd]
}

func (c *packedPhysicalChunk) full() bool {
	return len(c.rows) >= ingestRestoreChunkTargetRows || len(c.arena) >= ingestRestoreChunkTargetSize
}

type decodedMetadataEntry struct {
	dataset SegmentDataset
	domain  kvdomains.KVDomain
	key     []byte
	value   []byte
}

func selectIngestShardCount(requested int) (count int, shift uint) {
	n := requested
	if n <= 0 {
		n = runtime.GOMAXPROCS(0)
	}
	switch {
	case n >= 8:
		return 8, 5
	case n >= 4:
		return 4, 6
	case n >= 2:
		return 2, 7
	default:
		return 1, 8
	}
}

func streamLatestRefEntriesBoundContext(
	ctx context.Context,
	mgr *Manager,
	binding authenticatedSnapshotRootBinding,
	ref SegmentRef,
	visit func(dataset SegmentDataset, domain kvdomains.KVDomain, key, value []byte) error,
) error {
	if isLatestBinarySegmentPath(ref.Path) {
		return streamAuthenticatedLatestBinaryEntriesBoundContext(ctx, binding, ref, visit)
	}
	if err := binding.verify(ref.Path); err != nil {
		return err
	}
	seg, err := mgr.load(ref)
	if err != nil {
		return err
	}
	if err := seg.Validate(); err != nil {
		return err
	}
	dataset := seg.normalizedDataset()
	for i := range seg.Entries {
		if i&255 == 0 {
			if err := contextError(ctx); err != nil {
				return err
			}
		}
		if err := visit(dataset, seg.Domain, seg.Entries[i].Key, seg.Entries[i].Value); err != nil {
			return err
		}
	}
	return nil
}

func restoreLatestParallelSSTAndMuHashBoundContext(
	ctx context.Context,
	mgr *Manager,
	manifest *Manifest,
	db ethdb.KeyValueWriter,
	txNum uint64,
	binding authenticatedSnapshotRootBinding,
	sstOpts pebbledb.SSTWriterOptions,
	requestedShards int,
	verifyAgainstManifest bool,
) (InFlightMuHashResult, error) {
	var out InFlightMuHashResult
	if manifest == nil {
		return out, nil
	}
	var (
		accountRef   *SegmentRef
		kvGenRef     *SegmentRef
		codeRef      *SegmentRef
		kvDomainRefs []SegmentRef
		metadataRefs []SegmentRef
		seenDomains  = make(map[kvdomains.KVDomain]struct{})
		totalRefs    int
	)
	var classifyErr error
	visitLatestRefs(manifest, func(ref SegmentRef) bool {
		if txNum < ref.FromTxNum || txNum > ref.ToTxNum {
			return true
		}
		totalRefs++
		refCopy := ref
		switch ref.normalizedDataset() {
		case SegmentDatasetAccountLatest:
			if accountRef != nil {
				classifyErr = fmt.Errorf("snapshots: duplicate account-latest segment %q at txNum %d", ref.Path, txNum)
				return false
			}
			accountRef = &refCopy
		case SegmentDatasetKVGeneration:
			if kvGenRef != nil {
				classifyErr = fmt.Errorf("snapshots: duplicate kv-generation segment %q at txNum %d", ref.Path, txNum)
				return false
			}
			kvGenRef = &refCopy
		case SegmentDatasetCode:
			if codeRef != nil {
				classifyErr = fmt.Errorf("snapshots: duplicate code segment %q at txNum %d", ref.Path, txNum)
				return false
			}
			codeRef = &refCopy
		case SegmentDatasetKVLatest:
			if !kvdomains.IsRegistered(ref.Domain) {
				classifyErr = fmt.Errorf("snapshots: unregistered latest segment domain %#04x", uint16(ref.Domain))
				return false
			}
			if _, dup := seenDomains[ref.Domain]; dup {
				classifyErr = fmt.Errorf("snapshots: duplicate kv-latest domain %s segment %q at txNum %d", kvdomains.Name(ref.Domain), ref.Path, txNum)
				return false
			}
			seenDomains[ref.Domain] = struct{}{}
			kvDomainRefs = append(kvDomainRefs, refCopy)
		case SegmentDatasetCommitmentHead,
			SegmentDatasetCommitmentRoot,
			SegmentDatasetCommitmentCheckpoint,
			SegmentDatasetExecutionCheckpoint:
			metadataRefs = append(metadataRefs, refCopy)
		default:
			classifyErr = fmt.Errorf("snapshots: unknown latest dataset %q", ref.Dataset)
			return false
		}
		return true
	})
	if classifyErr != nil {
		return out, classifyErr
	}
	if totalRefs == 0 {
		return out, nil
	}
	sort.Slice(kvDomainRefs, func(i, j int) bool {
		return kvDomainRefs[i].Domain < kvDomainRefs[j].Domain
	})

	session, err := pebbledb.OpenSSTIngestSession(db, sstOpts)
	if err != nil {
		return out, err
	}
	defer func() { _ = session.Abort() }()
	if session.UsesSSTIngest() {
		empty, emptyErr := isLatestBulkRestoreTargetEmpty(db)
		if emptyErr != nil {
			return out, emptyErr
		}
		if !empty {
			return out, errors.New("snapshots: direct SST latest restore requires empty latest-state prefixes")
		}
	}

	numShards, shardShift := selectIngestShardCount(requestedShards)

	var (
		acctWriters []pebbledb.SSTShardWriter
		acctAccs    []*muhash3072.Accumulator
		acctCounts  []uint64

		kvGenWriter pebbledb.SSTShardWriter
		kvGenAcc    *muhash3072.Accumulator
		kvGenCount  uint64

		codeWriter pebbledb.SSTShardWriter

		kvWriters []pebbledb.SSTShardWriter
		kvAccs    []*muhash3072.Accumulator
		kvCounts  []uint64
	)

	if accountRef != nil {
		acctWriters = make([]pebbledb.SSTShardWriter, numShards)
		acctAccs = make([]*muhash3072.Accumulator, numShards)
		acctCounts = make([]uint64, numShards)
		for s := 0; s < numShards; s++ {
			w, wErr := session.NewShardWriter(fmt.Sprintf("acct-%02d", s))
			if wErr != nil {
				return out, wErr
			}
			acctWriters[s] = w
			acctAccs[s] = muhash3072.NewAccumulator()
		}
	}
	if kvGenRef != nil {
		w, wErr := session.NewShardWriter("kvgen")
		if wErr != nil {
			return out, wErr
		}
		kvGenWriter = w
		kvGenAcc = muhash3072.NewAccumulator()
	}
	if codeRef != nil {
		w, wErr := session.NewShardWriter("code")
		if wErr != nil {
			return out, wErr
		}
		codeWriter = w
	}
	if len(kvDomainRefs) > 0 {
		kvWriters = make([]pebbledb.SSTShardWriter, numShards)
		kvAccs = make([]*muhash3072.Accumulator, numShards)
		kvCounts = make([]uint64, numShards)
		for s := 0; s < numShards; s++ {
			w, wErr := session.NewShardWriter(fmt.Sprintf("kv3-%02d", s))
			if wErr != nil {
				return out, wErr
			}
			kvWriters[s] = w
			kvAccs[s] = muhash3072.NewAccumulator()
		}
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		errMu    sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	recordErr := func(e error) {
		if e == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
			cancel()
		}
		errMu.Unlock()
	}

	// 1. AccountLatest parallel reader + sharded SST/MuHash workers.
	if accountRef != nil {
		acctChans := make([]chan *packedPhysicalChunk, numShards)
		for s := 0; s < numShards; s++ {
			acctChans[s] = make(chan *packedPhysicalChunk, ingestRestoreChanBuffer)
		}
		wg.Add(1)
		go func(ref SegmentRef) {
			defer wg.Done()
			curShard := 0
			closedThrough := -1
			closeUpTo := func(limit int) {
				for closedThrough < limit {
					closedThrough++
					close(acctChans[closedThrough])
				}
			}
			defer func() { closeUpTo(numShards - 1) }()

			var chunk *packedPhysicalChunk
			sendChunk := func(target int) error {
				if chunk == nil || len(chunk.rows) == 0 {
					return nil
				}
				toSend := chunk
				chunk = nil
				select {
				case acctChans[target] <- toSend:
					return nil
				case <-workCtx.Done():
					return workCtx.Err()
				}
			}
			var physKeyBuf []byte
			err := streamLatestRefEntriesBoundContext(workCtx, mgr, binding, ref, func(_ SegmentDataset, _ kvdomains.KVDomain, key, value []byte) error {
				owner, decErr := decodeAccountSnapshotKey(key)
				if decErr != nil {
					return decErr
				}
				shard := int(key[0]) >> shardShift
				if shard >= numShards {
					shard = numShards - 1
				}
				if shard > curShard {
					if sErr := sendChunk(curShard); sErr != nil {
						return sErr
					}
					closeUpTo(shard - 1)
					curShard = shard
				}
				physKeyBuf = rawdb.AppendStateAccountLatestCommitmentKey(physKeyBuf[:0], owner)
				if chunk == nil {
					chunk = newPackedPhysicalChunk()
				}
				chunk.appendRow(physKeyBuf, value)
				if chunk.full() {
					if sErr := sendChunk(curShard); sErr != nil {
						return sErr
					}
				}
				return nil
			})
			if err == nil {
				err = sendChunk(curShard)
			}
			if err != nil {
				recordErr(fmt.Errorf("restore %s segment %q: %w", ref.normalizedDataset(), ref.Path, err))
			}
		}(*accountRef)

		for s := 0; s < numShards; s++ {
			wg.Add(1)
			go func(shardIdx int) {
				defer wg.Done()
				err := consumeSingleStreamShard(workCtx, acctChans[shardIdx], acctWriters[shardIdx], acctAccs[shardIdx], &acctCounts[shardIdx])
				if err != nil {
					recordErr(err)
				}
			}(s)
		}
	}

	// 2. KVGeneration dedicated streaming SST + MuHash worker.
	if kvGenRef != nil {
		wg.Add(1)
		go func(ref SegmentRef) {
			defer wg.Done()
			var (
				physKeyBuf []byte
				elemBuf    []byte
			)
			err := streamLatestRefEntriesBoundContext(workCtx, mgr, binding, ref, func(_ SegmentDataset, _ kvdomains.KVDomain, key, value []byte) error {
				owner, decErr := decodeAccountSnapshotKey(key)
				if decErr != nil {
					return decErr
				}
				gen, decErr := rawdb.DecodeStateKVGenerationValue(value)
				if decErr != nil {
					return decErr
				}
				genBytes := rawdb.EncodeStateKVGenerationValue(gen)
				physKeyBuf = rawdb.AppendStateKVGenerationCommitmentKey(physKeyBuf[:0], owner)
				if pErr := kvGenWriter.Put(physKeyBuf, genBytes); pErr != nil {
					return pErr
				}
				var encErr error
				elemBuf, encErr = rawdb.AppendStateCommitmentElement(elemBuf[:0], physKeyBuf, genBytes)
				if encErr != nil {
					return encErr
				}
				if iErr := kvGenAcc.Insert(elemBuf); iErr != nil {
					return iErr
				}
				kvGenCount++
				return nil
			})
			if err == nil {
				err = kvGenWriter.Finish()
			} else {
				kvGenWriter.Abort()
			}
			if err != nil {
				recordErr(fmt.Errorf("restore %s segment %q: %w", ref.normalizedDataset(), ref.Path, err))
			}
		}(*kvGenRef)
	}

	// 3. Code dedicated streaming SST worker (content-hash verified; excluded from MuHash3072).
	if codeRef != nil {
		wg.Add(1)
		go func(ref SegmentRef) {
			defer wg.Done()
			err := streamLatestRefEntriesBoundContext(workCtx, mgr, binding, ref, func(_ SegmentDataset, _ kvdomains.KVDomain, key, value []byte) error {
				if vErr := validateLatestEntry(SegmentDatasetCode, LatestEntry{Key: key, Value: value}); vErr != nil {
					return vErr
				}
				hash, decErr := decodeCodeSnapshotKey(key)
				if decErr != nil {
					return decErr
				}
				return codeWriter.Put(rawdb.StateCodeKey(hash), value)
			})
			if err == nil {
				err = codeWriter.Finish()
			} else {
				codeWriter.Abort()
			}
			if err != nil {
				recordErr(fmt.Errorf("restore %s segment %q: %w", ref.normalizedDataset(), ref.Path, err))
			}
		}(*codeRef)
	}

	// 4. KVLatest K-domain parallel readers -> sharded K-way merge + SST + MuHash workers.
	if len(kvDomainRefs) > 0 {
		numDomains := len(kvDomainRefs)
		kvChans := make([][]chan *packedPhysicalChunk, numShards)
		for s := 0; s < numShards; s++ {
			kvChans[s] = make([]chan *packedPhysicalChunk, numDomains)
			for d := 0; d < numDomains; d++ {
				kvChans[s][d] = make(chan *packedPhysicalChunk, ingestRestoreChanBuffer)
			}
		}

		for d, domRef := range kvDomainRefs {
			wg.Add(1)
			go func(domIdx int, ref SegmentRef) {
				defer wg.Done()
				curShard := 0
				closedThrough := -1
				closeUpTo := func(limit int) {
					for closedThrough < limit {
						closedThrough++
						close(kvChans[closedThrough][domIdx])
					}
				}
				defer func() { closeUpTo(numShards - 1) }()

				var chunk *packedPhysicalChunk
				sendChunk := func(target int) error {
					if chunk == nil || len(chunk.rows) == 0 {
						return nil
					}
					toSend := chunk
					chunk = nil
					select {
					case kvChans[target][domIdx] <- toSend:
						return nil
					case <-workCtx.Done():
						return workCtx.Err()
					}
				}
				var (
					physKeyBuf []byte
					physValBuf []byte
				)
				err := streamLatestRefEntriesBoundContext(workCtx, mgr, binding, ref, func(_ SegmentDataset, domain kvdomains.KVDomain, key, value []byte) error {
					if len(key) < common.AccountIDLength+8 {
						return fmt.Errorf("snapshots: kv latest key length %d", len(key))
					}
					owner, generation, logicalKey, decErr := decodeKVLatestSnapshotKey(key)
					if decErr != nil {
						return decErr
					}
					shard := int(key[0]) >> shardShift
					if shard >= numShards {
						shard = numShards - 1
					}
					if shard > curShard {
						if sErr := sendChunk(curShard); sErr != nil {
							return sErr
						}
						closeUpTo(shard - 1)
						curShard = shard
					}
					physKeyBuf = rawdb.AppendStateKVLatestCommitmentKey(physKeyBuf[:0], owner, generation, domain, logicalKey)
					physValBuf = rawdb.AppendStateKVLatestValue(physValBuf[:0], value)
					if vErr := rawdb.ValidateStateKVLatestValue(physValBuf); vErr != nil {
						return vErr
					}
					if chunk == nil {
						chunk = newPackedPhysicalChunk()
					}
					chunk.appendRow(physKeyBuf, physValBuf)
					if chunk.full() {
						if sErr := sendChunk(curShard); sErr != nil {
							return sErr
						}
					}
					return nil
				})
				if err == nil {
					err = sendChunk(curShard)
				}
				if err != nil {
					recordErr(fmt.Errorf("restore %s segment %q: %w", ref.normalizedDataset(), ref.Path, err))
				}
			}(d, domRef)
		}

		for s := 0; s < numShards; s++ {
			wg.Add(1)
			go func(shardIdx int) {
				defer wg.Done()
				err := mergeKVStreamsShard(workCtx, kvChans[shardIdx], kvWriters[shardIdx], kvAccs[shardIdx], &kvCounts[shardIdx])
				if err != nil {
					recordErr(err)
				}
			}(s)
		}
	}

	// 5. Decode tiny metadata segments while bulk workers run concurrently.
	var decodedMeta []decodedMetadataEntry
	for _, ref := range metadataRefs {
		if err := streamLatestRefEntriesBoundContext(workCtx, mgr, binding, ref, func(dataset SegmentDataset, domain kvdomains.KVDomain, key, value []byte) error {
			entry := LatestEntry{
				Key:   bytes.Clone(key),
				Value: bytes.Clone(value),
			}
			if err := validateLatestEntry(dataset, entry); err != nil {
				return err
			}
			decodedMeta = append(decodedMeta, decodedMetadataEntry{
				dataset: dataset,
				domain:  domain,
				key:     entry.Key,
				value:   entry.Value,
			})
			return nil
		}); err != nil {
			recordErr(fmt.Errorf("restore %s segment %q: %w", ref.normalizedDataset(), ref.Path, err))
			break
		}
	}

	wg.Wait()
	if firstErr != nil {
		return out, firstErr
	}
	if err := binding.verify("latest restore"); err != nil {
		return out, err
	}

	// 6. Combine sharded in-flight MuHash3072 accumulators and finalize BEFORE DB.Ingest.
	combinedAcc := muhash3072.NewAccumulator()
	for s := 0; s < len(acctAccs); s++ {
		if err := combinedAcc.Combine(acctAccs[s]); err != nil {
			return out, err
		}
		out.SourceRows[0] += acctCounts[s]
	}
	if kvGenAcc != nil {
		if err := combinedAcc.Combine(kvGenAcc); err != nil {
			return out, err
		}
		out.SourceRows[1] = kvGenCount
	}
	for s := 0; s < len(kvAccs); s++ {
		if err := combinedAcc.Combine(kvAccs[s]); err != nil {
			return out, err
		}
		out.SourceRows[2] += kvCounts[s]
	}
	finalized, err := combinedAcc.Finalize()
	if err != nil {
		return out, err
	}
	out.Root = common.Hash(finalized.Digest)
	out.State = finalized.State

	if err := verifyInFlightMuHashBeforeIngest(manifest, txNum, decodedMeta, &out, verifyAgainstManifest); err != nil {
		return out, err
	}

	// 7. Atomically ingest all verified SSTs into Pebble (or flush fallback batches).
	// SST ingestion requires an empty latest-state target (verified at session open)
	// and never wipes pre-existing state non-atomically.
	ingestStats, err := session.Commit()
	if err != nil {
		return out, fmt.Errorf("snapshots: commit latest SST ingest: %w", err)
	}
	rawdb.InvalidateSidecarsOnDirectMutation(db)
	out.IngestStats = ingestStats

	// 9. Apply metadata entries through db (holding HEAD/root/execution anchors in
	// unpublishedRestore overlay until final atomic stage publication).
	metaStore := newRawDBLatestHotRestoreStore(db)
	for _, meta := range decodedMeta {
		if err := restoreLatestEntryToStore(meta.dataset, meta.domain, metaStore, LatestEntry{
			Key:   meta.key,
			Value: meta.value,
		}); err != nil {
			return out, fmt.Errorf("restore %s metadata: %w", meta.dataset, err)
		}
	}
	return out, nil
}

func verifyInFlightMuHashBeforeIngest(
	manifest *Manifest,
	txNum uint64,
	decodedMeta []decodedMetadataEntry,
	inFlight *InFlightMuHashResult,
	verifyAgainstManifest bool,
) error {
	var (
		hasHead         bool
		expectedHead    rawdb.StateCommitmentHead
		hasRoot         bool
		expectedRoot    common.Hash
		hasLatestCP     bool
		latestCP        *rawdb.StateCommitmentCheckpoint
		hasExecCP       bool
		execCP          executionCheckpoint
		hasAnyCPDataset bool
	)
	for _, meta := range decodedMeta {
		switch meta.dataset {
		case SegmentDatasetCommitmentHead:
			head, err := rawdb.DecodeStateCommitmentHead(meta.value)
			if err != nil {
				return err
			}
			if head.TxNum != txNum {
				return fmt.Errorf("snapshots: HEAD tx %d differs from requested cut %d", head.TxNum, txNum)
			}
			expectedHead = head
			hasHead = true
		case SegmentDatasetCommitmentRoot:
			if len(meta.value) != common.HashLength {
				return fmt.Errorf("snapshots: commitment root length %d", len(meta.value))
			}
			expectedRoot = common.BytesToHash(meta.value)
			hasRoot = true
		case SegmentDatasetCommitmentCheckpoint:
			hasAnyCPDataset = true
			if rawdb.IsLatestStateCommitmentCheckpointLogicalKey(meta.key) {
				cp, err := rawdb.DecodeStateCommitmentCheckpointValue(meta.value)
				if err != nil {
					return err
				}
				latestCP = cp
				hasLatestCP = true
			}
		case SegmentDatasetExecutionCheckpoint:
			rec, err := decodeExecutionCheckpoint(meta.value)
			if err != nil {
				return err
			}
			execCP = rec
			hasExecCP = true
		}
	}

	if verifyAgainstManifest {
		if (manifestHasLatestDataset(manifest, SegmentDatasetCommitmentHead) || manifestHasLatestDataset(manifest, SegmentDatasetCommitmentRoot)) && !hasHead {
			return errors.New("snapshots: missing complete HEAD at snapshot cut")
		}
		if manifestHasLatestDataset(manifest, SegmentDatasetCommitmentCheckpoint) && !hasLatestCP {
			return fmt.Errorf("snapshots: commitment checkpoint segment present but no latest checkpoint pointer at txNum %d", txNum)
		}
		if hasHead && !hasExecCP {
			return errors.New("snapshots: missing execution checkpoint at latest source cut")
		}
	} else if hasAnyCPDataset && !hasLatestCP {
		return fmt.Errorf("snapshots: commitment checkpoint segment present but no latest checkpoint pointer at txNum %d", txNum)
	}

	if hasLatestCP && !hasHead {
		if inFlight.Root != latestCP.Root {
			return errors.New("snapshots: in-flight MuHash3072 differs from checkpoint")
		}
		inFlight.Verified = true
	}
	if hasHead {
		if hasRoot && expectedRoot != expectedHead.Root {
			return errors.New("snapshots: restored latest commitment root / HEAD mismatch")
		}
		if hasLatestCP {
			if latestCP.BlockNum != expectedHead.BlockNum ||
				latestCP.BlockHash != expectedHead.BlockHash ||
				latestCP.Root != expectedHead.Root ||
				latestCP.Scheme != expectedHead.Scheme {
				return errors.New("snapshots: commitment checkpoint differs from complete HEAD cut")
			}
		}
		if hasExecCP {
			if execCP.BlockHash != expectedHead.BlockHash ||
				execCP.TxNum != expectedHead.TxNum ||
				uint64(execCP.Properties.BlockNum) != expectedHead.BlockNum {
				return errors.New("snapshots: execution checkpoint / HEAD identity mismatch")
			}
		}
		if inFlight.Root != expectedHead.Root ||
			inFlight.State != expectedHead.State ||
			(verifyAgainstManifest && inFlight.SourceRows != manifest.SourceRows) {
			return errors.New("snapshots: in-flight MuHash3072 verification failed: restored source collection differs from complete MuHash HEAD")
		}
		inFlight.Verified = true
	}
	if hasRoot {
		if inFlight.Root != expectedRoot {
			return fmt.Errorf("snapshots: in-flight commitment root %x, want snapshot root %x at txNum %d", inFlight.Root, expectedRoot, txNum)
		}
		inFlight.Verified = true
	}
	return nil
}

func isLatestBulkRestoreTargetEmpty(db ethdb.KeyValueWriter) (bool, error) {
	if fresh, ok := db.(interface{ isFreshUnpublishedRestore() bool }); ok && fresh.isFreshUnpublishedRestore() {
		return true, nil
	}
	iteratee, ok := db.(ethdb.Iteratee)
	if !ok {
		return false, nil
	}
	reader, ok := db.(ethdb.KeyValueReader)
	if !ok {
		return false, nil
	}
	if _, found, err := rawdb.ReadStateCommitmentHead(reader); err != nil || found {
		return false, err
	}
	if _, found, err := rawdb.ReadLatestDomainCommitmentRoot(reader); err != nil || found {
		return false, err
	}
	if err := rawdb.CheckEmptyStateCommitmentSources(iteratee); err != nil {
		if errors.Is(err, rawdb.ErrStateCommitmentHead) {
			return false, nil
		}
		return false, err
	}
	hasCode := false
	if err := rawdb.IterateStateCode(iteratee, func(rawdb.StateCodeRow) (bool, error) { hasCode = true; return false, nil }); err != nil || hasCode {
		return false, err
	}
	return true, nil
}

func consumeSingleStreamShard(
	ctx context.Context,
	ch <-chan *packedPhysicalChunk,
	writer pebbledb.SSTShardWriter,
	acc *muhash3072.Accumulator,
	count *uint64,
) error {
	var elemBuf []byte
	for {
		select {
		case <-ctx.Done():
			writer.Abort()
			return ctx.Err()
		case chunk, ok := <-ch:
			if !ok {
				return writer.Finish()
			}
			for i := 0; i < len(chunk.rows); i++ {
				k, v := chunk.row(i)
				if err := writer.Put(k, v); err != nil {
					writer.Abort()
					return err
				}
				var err error
				elemBuf, err = rawdb.AppendStateCommitmentElement(elemBuf[:0], k, v)
				if err != nil {
					writer.Abort()
					return err
				}
				if err := acc.Insert(elemBuf); err != nil {
					writer.Abort()
					return err
				}
				*count++
			}
		}
	}
}

type kvStreamHeapItem struct {
	domIdx int
	chunk  *packedPhysicalChunk
	rowIdx int
	key    []byte
	val    []byte
}

type kvStreamMinHeap []kvStreamHeapItem

func (h kvStreamMinHeap) Len() int           { return len(h) }
func (h kvStreamMinHeap) Less(i, j int) bool { return bytes.Compare(h[i].key, h[j].key) < 0 }
func (h kvStreamMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *kvStreamMinHeap) Push(x any)        { *h = append(*h, x.(kvStreamHeapItem)) }
func (h *kvStreamMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = kvStreamHeapItem{}
	*h = old[:n-1]
	return item
}

func mergeKVStreamsShard(
	ctx context.Context,
	chans []chan *packedPhysicalChunk,
	writer pebbledb.SSTShardWriter,
	acc *muhash3072.Accumulator,
	count *uint64,
) error {
	nextChunk := func(domIdx int) (*packedPhysicalChunk, bool, error) {
		for {
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case ch, ok := <-chans[domIdx]:
				if !ok {
					return nil, false, nil
				}
				if ch != nil && len(ch.rows) > 0 {
					return ch, true, nil
				}
			}
		}
	}

	h := make(kvStreamMinHeap, 0, len(chans))
	for d := range chans {
		chunk, ok, err := nextChunk(d)
		if err != nil {
			writer.Abort()
			return err
		}
		if !ok {
			continue
		}
		k, v := chunk.row(0)
		h = append(h, kvStreamHeapItem{
			domIdx: d,
			chunk:  chunk,
			rowIdx: 0,
			key:    k,
			val:    v,
		})
	}
	heap.Init(&h)

	var elemBuf []byte
	for len(h) > 0 {
		top := &h[0]
		if err := writer.Put(top.key, top.val); err != nil {
			writer.Abort()
			return err
		}
		var err error
		elemBuf, err = rawdb.AppendStateCommitmentElement(elemBuf[:0], top.key, top.val)
		if err != nil {
			writer.Abort()
			return err
		}
		if err := acc.Insert(elemBuf); err != nil {
			writer.Abort()
			return err
		}
		*count++

		top.rowIdx++
		if top.rowIdx < len(top.chunk.rows) {
			top.key, top.val = top.chunk.row(top.rowIdx)
			heap.Fix(&h, 0)
			continue
		}
		chunk, ok, err := nextChunk(top.domIdx)
		if err != nil {
			writer.Abort()
			return err
		}
		if ok {
			top.chunk = chunk
			top.rowIdx = 0
			top.key, top.val = chunk.row(0)
			heap.Fix(&h, 0)
		} else {
			heap.Pop(&h)
		}
	}
	return writer.Finish()
}
