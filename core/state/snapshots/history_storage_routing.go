package snapshots

import (
	"context"
	"errors"
	"hash"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	storageRoutingHeaderBytes              = hashedRoutingHeaderBytes
	storageRoutingPageBytes                = hashedRoutingPageBytes
	storageRoutingKeyHashBytes             = hashedRoutingKeyHashBytes
	storageRoutingRecordBytes              = hashedRoutingRecordBytes
	storageRoutingDirectoryEntryBytes      = hashedRoutingDirectoryEntryBytes
	storageRoutingPageRecords              = hashedRoutingPageRecords
	storageRoutingDirectoryEntries         = hashedRoutingDirectoryEntries
	storageRoutingBucketSources            = hashedRoutingBucketSources
	storageRoutingShardMaxSources          = hashedRoutingShardMaxSources
	storageRoutingShardTargetRows          = hashedRoutingShardTargetRows
	storageRoutingShardTargetBytes         = hashedRoutingShardTargetBytes
	storageRoutingMaxRows                  = hashedRoutingMaxRows
	storageRoutingMaxMetadataBytes         = hashedRoutingMaxMetadataBytes
	storageRoutingMaxFileBytes             = hashedRoutingMaxFileBytes
	storageRoutingBusyMaxNewSources        = hashedRoutingBusyMaxNewSources
	storageRoutingIdleMaxNewSources        = hashedRoutingIdleMaxNewSources
	storageRoutingBusyDictionaryKeys       = hashedRoutingBusyDictionaryKeys
	storageRoutingIdleDictionaryKeys       = hashedRoutingIdleDictionaryKeys
	storageRoutingGapPreemptMinTailSources = hashedRoutingGapPreemptMinTailSources
	storageRoutingETLBufferLimit           = hashedRoutingETLBufferLimit
	storageRoutingDedupFlushEntries        = hashedRoutingDedupFlushEntries
	storageRoutingIdleWorkers              = hashedRoutingIdleWorkers
	storageRoutingWorkerBatchKeys          = hashedRoutingWorkerBatchKeys
	storageRoutingSharedMetadataEntries    = 512
	storageRoutingSharedMetadataMaxBytes   = 128 << 20
)

var storageRoutingMagic = [8]byte{'G', 'T', 'S', 'T', 'R', 'T', '0', '1'}
var errStorageRoutingCorrupt = errors.New("snapshots: corrupt storage history routing index")
var storageRoutingDedupFlushLimit = storageRoutingDedupFlushEntries

const storageRoutingKeyDomainSep = "go-tron/storage-history-routing/key/v1\x00"

var storageRoutingKeyDomainSepBytes = []byte(storageRoutingKeyDomainSep)

var sharedStorageRoutingMetadata = hashedRoutingMetadataCache{
	defaultMaxEntries: storageRoutingSharedMetadataEntries,
	defaultMaxBytes:   storageRoutingSharedMetadataMaxBytes,
	gauge:             heapCacheStorageRoutingGauge,
}

var storageHistoryRoutingFamily = hashedRoutingFamily{
	kind:              SegmentStorageHistoryRouting,
	magic:             storageRoutingMagic,
	compactMagic:      storageRoutingMagicV2,
	keyDomainSepBytes: storageRoutingKeyDomainSepBytes,
	fileStem:          "storage-routing",
	corruptErr:        errStorageRoutingCorrupt,
	keyMatch:          storageRoutingKey,
	scanSource: func(ctx context.Context, dir string, source accountRoutingHistorySource, fn func([]byte) error) error {
		return iterateHistoryRoutingSourceKeysForRanges(ctx, dir, source, storageHistoryRoutingKeyRanges, fn)
	},
	metadataCache:   &sharedStorageRoutingMetadata,
	manifestRows:    manifestStorageRoutingRows,
	defaultPolicy:   defaultStorageRoutingShardPolicy,
	dedupFlushLimit: func() int { return storageRoutingDedupFlushLimit },
}

func init() {
	storageHistoryRoutingFamily.acquireCached = func(ctx context.Context, immCache *ImmutableReadCache, dir string, ref SegmentRef) (hashedRoutingLookup, error) {
		return immCache.acquireStorageRouting(ctx, dir, ref)
	}
}

// Type aliases preserve exact compatibility for callers and tests while sharing
// the generic 32-byte Merkle-page hashed routing implementation.
type (
	storageRoutingHeader        = hashedRoutingHeader
	storageRoutingMetadata      = hashedRoutingMetadata
	storageHistoryRoutingLookup = hashedRoutingLookup
	storageRoutingEntry         = hashedRoutingEntry
	storageRoutingShardReader   = hashedRoutingShardReader
	waveStorageRouting          = waveHashedRouting
	storageHistoryRoutingSet    = hashedRoutingSet
	storageShardScanCursor      = hashedShardScanCursor
	storageHistoryRoutingReader = hashedRoutingReader
	storageRoutingIterator      = hashedRoutingIterator
	storageRoutingPageWriter    = hashedRoutingPageWriter
	storageRoutingMerge         = hashedRoutingMerge
	storageRoutingShardPolicy   = hashedRoutingShardPolicy
	storageRoutingDedupValue    = hashedRoutingDedupValue
)

// storageHistoryRoutingKeyHash hashes a canonical ContractStorage accessor key
// into a 128-bit domain-separated key digest. Because storage-history-routing
// is a pure sound negative filter (collisions merge via max(maxTxNum) and
// bitwise OR of bucketMask), hash collisions can never cause false negatives.
func storageHistoryRoutingKeyHash(key []byte) [storageRoutingKeyHashBytes]byte {
	return storageHistoryRoutingFamily.keyHash(key)
}

func storageHistoryRoutingKeyHashWith(h hash.Hash, key []byte) [storageRoutingKeyHashBytes]byte {
	return storageHistoryRoutingFamily.keyHashWith(h, key)
}

func storageRoutingKey(key []byte) bool {
	return contractStorageHistoryRoutingKey(key)
}

func storageRoutingQuery(q StateHistoryQuery) bool {
	return q.FlatDomain == rawdb.StateFlatDomainKVLatest && q.Domain == kvdomains.ContractStorage
}

func resizeSharedStorageRoutingMetadata(maxEntries, maxBytes int) {
	sharedStorageRoutingMetadata.resize(maxEntries, maxBytes)
}

func getSharedStorageRoutingMetadata(digest [32]byte) *storageRoutingMetadata {
	return sharedStorageRoutingMetadata.get(digest)
}

func putSharedStorageRoutingMetadata(digest [32]byte, meta *storageRoutingMetadata, charge int) {
	sharedStorageRoutingMetadata.put(digest, meta, charge)
}

func storageRoutingShards(manifest *Manifest) []SegmentRef {
	return storageHistoryRoutingFamily.shards(manifest)
}

func storageRoutingOverlappingShards(manifest *Manifest, from, to uint64) []SegmentRef {
	return storageHistoryRoutingFamily.overlappingShards(manifest, from, to)
}

func newWaveStorageRouting(dir string, immCache *ImmutableReadCache, refs []SegmentRef) *waveStorageRouting {
	return storageHistoryRoutingFamily.newWave(dir, immCache, refs)
}

func openStorageHistoryRoutingSet(ctx context.Context, dir string, manifest *Manifest, fromTxNum, toTxNum uint64, immCache *ImmutableReadCache) (*storageHistoryRoutingSet, error) {
	return storageHistoryRoutingFamily.openSet(ctx, dir, manifest, fromTxNum, toTxNum, immCache)
}

func openStorageHistoryRouting(ctx context.Context, dir string, ref SegmentRef) (*storageHistoryRoutingReader, error) {
	return storageHistoryRoutingFamily.open(ctx, dir, ref)
}

func decodeStorageRoutingHeader(raw []byte, ref SegmentRef) (storageRoutingHeader, error) {
	return storageHistoryRoutingFamily.decodeHeader(raw, ref)
}

func decodeStorageRoutingMetadata(raw []byte, h storageRoutingHeader) (*storageRoutingMetadata, error) {
	return storageHistoryRoutingFamily.decodeMetadata(raw, h)
}

func validateStorageRoutingDirectoryPage(meta *storageRoutingMetadata, index uint64, page []byte) error {
	return validateHashedRoutingDirectoryPage(meta, index, page, errStorageRoutingCorrupt)
}

func validateStorageRoutingDataPage(meta *storageRoutingMetadata, dir []byte, index uint64, page []byte) error {
	return validateHashedRoutingDataPage(meta, dir, index, page, errStorageRoutingCorrupt)
}

func storageRoutingValidBucketMask(sources uint32) uint64 {
	return hashedRoutingValidBucketMask(sources)
}

func lookupStorageRoutingInMetaAndPages(
	ctx context.Context,
	meta *storageRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPage func(context.Context, uint64) ([]byte, error),
	keyHash [storageRoutingKeyHashBytes]byte,
) (uint64, uint64, bool, error) {
	return lookupHashedRoutingInMetaAndPagesWithDir(
		ctx,
		meta,
		getDir,
		func(ctx context.Context, index uint64, _ []byte) ([]byte, error) {
			return getPage(ctx, index)
		},
		keyHash,
		errStorageRoutingCorrupt,
	)
}

func lookupStorageRoutingInMetaAndPagesWithDir(
	ctx context.Context,
	meta *storageRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPageWithDir func(context.Context, uint64, []byte) ([]byte, error),
	keyHash [storageRoutingKeyHashBytes]byte,
) (uint64, uint64, bool, error) {
	return lookupHashedRoutingInMetaAndPagesWithDir(ctx, meta, getDir, getPageWithDir, keyHash, errStorageRoutingCorrupt)
}

func defaultStorageRoutingShardPolicy() storageRoutingShardPolicy {
	return defaultHashedRoutingShardPolicy()
}

func storageRoutingShardSealed(ref SegmentRef, coveredCount int, policy storageRoutingShardPolicy) bool {
	return hashedRoutingShardSealed(ref, coveredCount, policy)
}

// BuildStorageHistoryRoutingContext builds a self-contained slot-level
// storage-history-routing shard covering either the frontier tail, a newest-first
// backfill gap chunk, or a refreshed interior shard after compaction.
func BuildStorageHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int) (SegmentRef, bool, error) {
	return storageHistoryRoutingFamily.buildContext(ctx, dir, manifest, maxNew)
}

func selectStorageRoutingSuffixStart(
	ctx context.Context,
	dir string,
	gapSources []accountRoutingHistorySource,
	maxAdd int,
	dictBudget uint64,
) (int, bool, error) {
	return selectHashedRoutingSuffixStart(ctx, dir, gapSources, maxAdd, dictBudget)
}

func buildStorageHistoryRoutingWithPolicy(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	maxNew int,
	dictBudget uint64,
	policy storageRoutingShardPolicy,
	allowSealedRewrite bool,
) (SegmentRef, bool, error) {
	return storageHistoryRoutingFamily.buildWithPolicy(ctx, dir, manifest, maxNew, dictBudget, policy, allowSealedRewrite)
}

func buildStorageHistoryRoutingShard(
	ctx context.Context,
	dir string,
	sources []accountRoutingHistorySource,
	windowMin, windowMax uint64,
	maxNew int,
	old *storageHistoryRoutingReader,
	dictBudget uint64,
	workers int,
) (SegmentRef, bool, error) {
	return storageHistoryRoutingFamily.buildShard(ctx, dir, sources, windowMin, windowMax, maxNew, old, dictBudget, workers, hashedRoutingShardMaxSources)
}

func CheckStorageHistoryRouting(dir string, ref SegmentRef) error {
	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		return err
	}
	return checkStorageHistoryRoutingContext(context.Background(), dir, manifest, ref)
}

func checkStorageHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) error {
	return storageHistoryRoutingFamily.checkContext(ctx, dir, manifest, ref)
}

func refreshStorageHistoryRoutingContext(ctx context.Context, dir string, busy bool) (bool, error) {
	return storageHistoryRoutingFamily.refreshContext(ctx, dir, busy)
}
