package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash"
	"hash/crc32"
	"io"
	"math"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	auxKVRoutingSharedMetadataEntries  = 256
	auxKVRoutingSharedMetadataMaxBytes = 64 << 20
	auxKVRoutingKeyDomainSep           = "go-tron/auxiliary-kv-history-routing/key/v1\x00"
)

var auxKVRoutingMagic = [8]byte{'G', 'T', 'A', 'U', 'X', 'R', '0', '1'}
var errAuxKVRoutingCorrupt = errors.New("snapshots: corrupt auxiliary-kv history routing index")
var auxKVRoutingDedupFlushLimit = hashedRoutingDedupFlushEntries
var auxKVRoutingKeyDomainSepBytes = []byte(auxKVRoutingKeyDomainSep)

var sharedAuxKVRoutingMetadata = hashedRoutingMetadataCache{
	defaultMaxEntries: auxKVRoutingSharedMetadataEntries,
	defaultMaxBytes:   auxKVRoutingSharedMetadataMaxBytes,
	gauge:             heapCacheAuxKVRoutingGauge,
}

var auxKVHistoryRoutingFamily = hashedRoutingFamily{
	kind:              SegmentAuxiliaryKVHistoryRouting,
	magic:             auxKVRoutingMagic,
	compactMagic:      auxKVRoutingMagicV2,
	keyDomainSepBytes: auxKVRoutingKeyDomainSepBytes,
	fileStem:          "aux-kv-routing",
	corruptErr:        errAuxKVRoutingCorrupt,
	keyMatch:          auxKVRoutingKey,
	scanSource: func(ctx context.Context, dir string, source accountRoutingHistorySource, fn func([]byte) error) error {
		return iterateAuxKVRoutingSourceKeysWithStats(ctx, dir, source.history, source.accessor, nil, fn)
	},
	metadataCache:   &sharedAuxKVRoutingMetadata,
	manifestRows:    manifestAuxKVRoutingRows,
	defaultPolicy:   defaultAuxKVRoutingShardPolicy,
	dedupFlushLimit: func() int { return auxKVRoutingDedupFlushLimit },
}

func init() {
	auxKVHistoryRoutingFamily.acquireCached = func(ctx context.Context, immCache *ImmutableReadCache, dir string, ref SegmentRef) (hashedRoutingLookup, error) {
		return immCache.acquireAuxKVRouting(ctx, dir, ref)
	}
}

type (
	auxKVRoutingHeader        = hashedRoutingHeader
	auxKVRoutingMetadata      = hashedRoutingMetadata
	auxKVHistoryRoutingLookup = hashedRoutingLookup
	auxKVRoutingShardReader   = hashedRoutingShardReader
	waveAuxKVRouting          = waveHashedRouting
	auxKVHistoryRoutingSet    = hashedRoutingSet
	auxKVShardScanCursor      = hashedShardScanCursor
	auxKVHistoryRoutingReader = hashedRoutingReader
	auxKVRoutingShardPolicy   = hashedRoutingShardPolicy
)

// auxKVRoutingKey matches every StateFlatDomainKVLatest key not already covered
// by storage-history-routing (ContractStorage), metadata-history-routing
// (ContractMetadata), or small-system-history-routing (SystemAccountID's
// SystemDynamicProperty & SystemForkVote). This closes all remaining KVDomains
// in a single sharded family: SystemDelegation, AccountResourceAux,
// AccountFrozenV2Aux, AccountFrozenBandwidthAux, AccountPermissionAux,
// AccountAsset*, AccountVotesAux, ContractRuntimeState, SystemReward,
// WitnessCapsule, WitnessVoteState, SystemAsset, SystemMarket, SystemExchange,
// SystemProposal, SystemAccountIndex, SystemShielded, SystemWitnessSchedule,
// and any future registered KVDomain automatically.
func auxKVRoutingKey(key []byte) bool {
	if len(key) < 31 || key[0] != byte(rawdb.StateFlatDomainKVLatest) {
		return false
	}
	domain := kvdomains.KVDomain(binary.BigEndian.Uint16(key[29:31]))
	if domain == kvdomains.ContractStorage || domain == kvdomains.ContractMetadata {
		return false
	}
	if bytes.Equal(key[1:21], common.SystemAccountID[:]) &&
		(domain == kvdomains.SystemDynamicProperty || domain == kvdomains.SystemForkVote) {
		return false
	}
	return true
}

// auxKVRoutingQuery is an exact 1-to-1 bijection with auxKVRoutingKey over
// canonical StateDomainChange accessor lookup keys.
func auxKVRoutingQuery(q StateHistoryQuery) bool {
	if q.FlatDomain != rawdb.StateFlatDomainKVLatest {
		return false
	}
	if q.Domain == kvdomains.ContractStorage || q.Domain == kvdomains.ContractMetadata {
		return false
	}
	if common.IsSystemAccount(q.Owner) &&
		(q.Domain == kvdomains.SystemDynamicProperty || q.Domain == kvdomains.SystemForkVote) {
		return false
	}
	return true
}

// compactOwnerAuxKVRoutingCandidate pre-filters a V10+ owner-compressed
// dictionary key (flat[1] || ownerID[4] || generation[8] || kvDomain[2] || ...)
// before resolving its 20-byte owner from the V10 owner dictionary.
// SystemAccountID + SystemDynamicProperty/SystemForkVote is excluded after owner
// expansion by auxKVRoutingKey.
func compactOwnerAuxKVRoutingCandidate(encoded []byte) bool {
	if len(encoded) < 15 || encoded[0] != byte(rawdb.StateFlatDomainKVLatest) {
		return false
	}
	domain := kvdomains.KVDomain(binary.BigEndian.Uint16(encoded[13:15]))
	return domain != kvdomains.ContractStorage && domain != kvdomains.ContractMetadata
}

// canSkipAuxKVBlockByFence proves from strictly sorted adjacent block directory
// fences [first, next) that no key inside the block can match auxKVRoutingKey:
//   - If next[0] < 0x02, every key k < next has k[0] < 0x02.
//   - If first and next share the exact 29-byte (0x02, owner20, generation8)
//     prefix, every key k in [first, next) shares that prefix and satisfies
//     firstDomain <= kDomain <= nextDomain. Because ContractStorage (0x0100)
//     and ContractMetadata (0x0101) are adjacent integers, when both fence
//     domains lie in {ContractStorage, ContractMetadata}, every key in the
//     block belongs to those two excluded domains and can be skipped unread.
//   - Likewise for pure SystemAccountID SystemDynamicProperty or SystemForkVote
//     blocks.
func canSkipAuxKVBlockByFence(first, next []byte) bool {
	if len(next) > 0 && next[0] < byte(rawdb.StateFlatDomainKVLatest) {
		return true
	}
	if len(first) < 31 || len(next) < 31 {
		return false
	}
	if first[0] != byte(rawdb.StateFlatDomainKVLatest) || next[0] != byte(rawdb.StateFlatDomainKVLatest) {
		return false
	}
	if !bytes.Equal(first[:29], next[:29]) {
		return false
	}
	firstDomain := kvdomains.KVDomain(binary.BigEndian.Uint16(first[29:31]))
	nextDomain := kvdomains.KVDomain(binary.BigEndian.Uint16(next[29:31]))
	if (firstDomain == kvdomains.ContractStorage || firstDomain == kvdomains.ContractMetadata) &&
		(nextDomain == kvdomains.ContractStorage || nextDomain == kvdomains.ContractMetadata) {
		return true
	}
	if bytes.Equal(first[1:21], common.SystemAccountID[:]) &&
		((firstDomain == kvdomains.SystemDynamicProperty && nextDomain == kvdomains.SystemDynamicProperty) ||
			(firstDomain == kvdomains.SystemForkVote && nextDomain == kvdomains.SystemForkVote)) {
		return true
	}
	return false
}

func iterateAuxKVRoutingSourceKeysWithStats(
	ctx context.Context,
	dir string,
	history, accessor SegmentRef,
	stats *historyRoutingKVScanStats,
	visit func([]byte) error,
) error {
	return withAuthenticatedHistoryRoutingDictionary(ctx, dir, history, accessor, func(r io.ReaderAt, size uint64, h stateDomainChangeBinaryAccessorV6Header) error {
		return iterateAuxKVRoutingDictionaryKeys(ctx, r, size, h, stats, visit)
	})
}

func iterateAuxKVRoutingDictionaryKeys(
	ctx context.Context,
	r io.ReaderAt,
	size uint64,
	h stateDomainChangeBinaryAccessorV6Header,
	stats *historyRoutingKVScanStats,
	visit func([]byte) error,
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if stats != nil {
		*stats = historyRoutingKVScanStats{TotalBlocks: h.blockCount}
	}
	if h.blockCount == 0 || h.keyCount == 0 {
		return nil
	}
	keyStart := h.headerSize + h.blockDirLen
	postingStart := keyStart + h.keyDataLen
	if historyAccessorFileEnd(h) != size {
		return errors.New("snapshots: V6 accessor key block outside key data")
	}

	win := acquireRoutingKVWindowReader(r, size)
	defer releaseRoutingKVWindowReader(&win)

	search := historyAccessorKeySearch{r: win, h: h}
	kvRange := historyRoutingKeyRange{
		Start: []byte{byte(rawdb.StateFlatDomainKVLatest)},
		End:   []byte{byte(rawdb.StateFlatDomainKVLatest) + 1},
	}
	first, lastExcl, err := findHistoryRoutingBlockBounds(&search, h.blockCount, kvRange)
	if err != nil {
		return err
	}
	if first >= lastExcl {
		if stats != nil {
			stats.SkippedBlocks = h.blockCount
		}
		return contextError(ctx)
	}

	var (
		offsetsBuf     [(routingKVDirBatchBlocks + 1) * 8]byte
		offs           [routingKVDirBatchBlocks + 1]uint64
		dirRaw         []byte
		blocksBuf      [routingKVDirBatchBlocks]stateDomainChangeBinaryAccessorV6Block
		prevBatchKey   []byte
		prevBatchIdx   uint64
		havePrevBatch  bool
		storedBuf      []byte
		decodedBuf     []byte
		prevKey        []byte
		curKey         []byte
		matchedCompact []stateDomainChangeBinaryAccessorV6Record
		decodedBlocks  uint64
	)

	for pos := first; pos < lastExcl; {
		if err := contextError(ctx); err != nil {
			return err
		}
		chunkEnd := min(pos+routingKVDirBatchBlocks, lastExcl)
		blocks, actualEnd, err := readHistoryAccessorBlockDirectoryChunk(
			win, h, pos, chunkEnd, &offsetsBuf, &offs, &dirRaw, blocksBuf[:0],
		)
		if err != nil {
			return err
		}
		if havePrevBatch && pos == prevBatchIdx+1 && bytes.Compare(prevBatchKey, blocks[0].firstKey) >= 0 {
			return errors.New("snapshots: V6 accessor block keys not sorted")
		}
		prevBatchKey = append(prevBatchKey[:0], blocks[len(blocks)-1].firstKey...)
		prevBatchIdx = actualEnd - 1
		havePrevBatch = true

		// Read one lookahead fence beyond the chunk boundary when available so
		// the final block of each chunk is also eligible for fence skipping.
		var chunkNextFirstKey []byte
		hasChunkNext := actualEnd < h.blockCount
		if hasChunkNext {
			nextBlk, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(win, h, actualEnd)
			if err != nil {
				return err
			}
			if bytes.Compare(blocks[len(blocks)-1].firstKey, nextBlk.firstKey) >= 0 {
				return errors.New("snapshots: V6 accessor block keys not sorted")
			}
			chunkNextFirstKey = nextBlk.firstKey
		}

		for i, blk := range blocks {
			if err := contextError(ctx); err != nil {
				return err
			}
			var nextFirstKey []byte
			if i+1 < len(blocks) {
				nextFirstKey = blocks[i+1].firstKey
			} else if hasChunkNext {
				nextFirstKey = chunkNextFirstKey
			}
			if len(nextFirstKey) > 0 && canSkipAuxKVBlockByFence(blk.firstKey, nextFirstKey) {
				continue
			}
			if err := scanAuxKVRoutingKeyBlock(
				ctx, win, h, keyStart, postingStart, blk,
				&storedBuf, &decodedBuf, &prevKey, &curKey, &matchedCompact, visit,
			); err != nil {
				return err
			}
			decodedBlocks++
		}
		pos = actualEnd
	}
	if stats != nil {
		stats.DecodedBlocks = decodedBlocks
		if decodedBlocks <= h.blockCount {
			stats.SkippedBlocks = h.blockCount - decodedBlocks
		}
	}
	return contextError(ctx)
}

func scanAuxKVRoutingKeyBlock(
	ctx context.Context,
	r io.ReaderAt,
	h stateDomainChangeBinaryAccessorV6Header,
	keyStart, postingStart uint64,
	block stateDomainChangeBinaryAccessorV6Block,
	storedBuf, decodedBuf, prevKey, curKey *[]byte,
	matchedCompact *[]stateDomainChangeBinaryAccessorV6Record,
	visit func([]byte) error,
) error {
	if block.keyCount == 0 || block.keyCount > h.effectiveBlockKeys() {
		return errors.New("snapshots: invalid accessor key block count")
	}
	storedLen := uint64(block.dataLen &^ stateDomainChangeBinaryAccessorV6StoredRaw)
	if block.dataOff < keyStart || block.dataOff > postingStart || storedLen > postingStart-block.dataOff {
		return errors.New("snapshots: V6 accessor key block outside key data")
	}
	if isHistoryKeyClusteredAccessor(h.version) {
		if block.rawLen == 0 || uint64(block.rawLen) > historyAccessorV13MaxRawBlockBytes {
			return errors.New("snapshots: V13 accessor key block decoded length is excessive")
		}
	} else {
		maxRaw := uint64(block.keyCount)*(math.MaxUint16+5*binary.MaxVarintLen64+binary.MaxVarintLen32) + 1
		if uint64(block.rawLen) > h.keyDataLen || uint64(block.rawLen) > maxRaw {
			return errors.New("snapshots: V6 accessor key block decoded length is excessive")
		}
	}
	if cap(*storedBuf) < int(storedLen) {
		*storedBuf = make([]byte, storedLen)
	} else {
		*storedBuf = (*storedBuf)[:storedLen]
	}
	stored := *storedBuf
	if _, err := r.ReadAt(stored, int64(block.dataOff)); err != nil {
		return err
	}
	decoded := stored
	if block.dataLen&stateDomainChangeBinaryAccessorV6StoredRaw == 0 {
		_, dec, err := cbCodec()
		if err != nil {
			return err
		}
		if cap(*decodedBuf) < int(block.rawLen) {
			*decodedBuf = make([]byte, 0, block.rawLen)
		}
		decoded, err = dec.DecodeAll(stored, (*decodedBuf)[:0:block.rawLen])
		if err != nil {
			return err
		}
	}
	if len(decoded) != int(block.rawLen) || crc32.ChecksumIEEE(decoded) != block.checksum {
		return errors.New("snapshots: V6 accessor key block checksum mismatch")
	}
	if isHistoryKeyClusteredAccessor(h.version) {
		return decodeHistoryAccessorV13KeysOnly(decoded, block, prevKey, curKey, func(key []byte) error {
			if auxKVRoutingKey(key) {
				if err := contextError(ctx); err != nil {
					return err
				}
				return visit(key)
			}
			return nil
		})
	}
	compactOwners := false
	if h.owners != nil {
		if len(decoded) == 0 || decoded[0] > 1 {
			return errors.New("snapshots: invalid V10 key page tag")
		}
		compactOwners = decoded[0] == 1
		decoded = decoded[1:]
	}

	br := bytes.NewReader(decoded)
	*prevKey = (*prevKey)[:0]
	*matchedCompact = (*matchedCompact)[:0]
	firstMatchedIsZero := false
	for i := uint32(0); i < block.keyCount; i++ {
		prefix, err := binary.ReadUvarint(br)
		if err != nil || prefix > uint64(len(*prevKey)) {
			return errors.New("snapshots: invalid V6 accessor key prefix")
		}
		suffix, err := binary.ReadUvarint(br)
		if err != nil || suffix > uint64(br.Len()) || prefix+suffix > math.MaxUint16 {
			return errors.New("snapshots: invalid V6 accessor key suffix")
		}
		at := len(decoded) - br.Len()
		suffixBytes := decoded[at : at+int(suffix)]
		if _, err := br.Seek(int64(suffix), io.SeekCurrent); err != nil {
			return err
		}
		*curKey = append((*curKey)[:0], (*prevKey)[:prefix]...)
		*curKey = append(*curKey, suffixBytes...)
		key := *curKey

		if i == 0 {
			if !compactOwners {
				if !bytes.Equal(key, block.firstKey) {
					return errors.New("snapshots: V6 accessor first key mismatch")
				}
			} else if len(key) < 5 || len(block.firstKey) != len(key)+16 || key[0] != block.firstKey[0] || !bytes.Equal(key[5:], block.firstKey[21:]) {
				return errors.New("snapshots: V10 reconstructed key mismatch/order")
			}
		} else if bytes.Compare(*prevKey, key) >= 0 {
			return errors.New("snapshots: V6 accessor keys not sorted")
		}

		if isHistoryInlineAccessor(h.version) {
			if _, err := readStateDomainChangeAccessorV8Meta(br, h); err != nil {
				return err
			}
		} else {
			postingOff, err := binary.ReadUvarint(br)
			if err != nil {
				return err
			}
			postingCount, err := binary.ReadUvarint(br)
			if err != nil || postingCount > math.MaxUint32 {
				return errors.New("snapshots: invalid V6 accessor posting count")
			}
			if postingOff > h.postingLen {
				return errors.New("snapshots: key-oriented accessor posting offset outside section")
			}
			if h.version == stateDomainChangeBinaryVersionV6 {
				postingBytes := postingCount * stateDomainChangeBinaryAccessorV6PostingSize
				if postingBytes > h.postingLen-postingOff {
					return errors.New("snapshots: V6 accessor postings outside section")
				}
			} else if postingCount != 0 && postingOff == h.postingLen {
				return errors.New("snapshots: V7 accessor posting offset at section end")
			}
		}

		if compactOwners {
			if len(key) < 5 {
				return errors.New("snapshots: truncated V10 owner reference")
			}
			id := uint64(binary.BigEndian.Uint32(key[1:5]))
			if id >= h.owners.count || len(key)+16 > math.MaxUint16 {
				return errors.New("snapshots: V10 owner reference outside dictionary")
			}
			if compactOwnerAuxKVRoutingCandidate(key) {
				if i == 0 {
					firstMatchedIsZero = true
				}
				*matchedCompact = append(*matchedCompact, stateDomainChangeBinaryAccessorV6Record{
					key: append([]byte(nil), key...),
				})
			}
		} else if auxKVRoutingKey(key) {
			if err := contextError(ctx); err != nil {
				return err
			}
			if err := visit(key); err != nil {
				return err
			}
		}

		*prevKey, *curKey = *curKey, *prevKey
	}
	if br.Len() != 0 {
		return errors.New("snapshots: V6 accessor key block trailing bytes")
	}
	if compactOwners && len(*matchedCompact) > 0 {
		if err := resolveHistoryOwnerKeys(r, h, *matchedCompact); err != nil {
			return err
		}
		for i, rec := range *matchedCompact {
			if err := contextError(ctx); err != nil {
				return err
			}
			if i == 0 && firstMatchedIsZero && !bytes.Equal(rec.key, block.firstKey) {
				return errors.New("snapshots: V10 reconstructed key mismatch/order")
			}
			if i > 0 && bytes.Compare((*matchedCompact)[i-1].key, rec.key) >= 0 {
				return errors.New("snapshots: V10 reconstructed key mismatch/order")
			}
			if !auxKVRoutingKey(rec.key) {
				continue
			}
			if err := visit(rec.key); err != nil {
				return err
			}
		}
	}
	return nil
}

func auxKVHistoryRoutingKeyHash(key []byte) [hashedRoutingKeyHashBytes]byte {
	return auxKVHistoryRoutingFamily.keyHash(key)
}

func auxKVHistoryRoutingKeyHashWith(h hash.Hash, key []byte) [hashedRoutingKeyHashBytes]byte {
	return auxKVHistoryRoutingFamily.keyHashWith(h, key)
}

func resizeSharedAuxKVRoutingMetadata(maxEntries, maxBytes int) {
	sharedAuxKVRoutingMetadata.resize(maxEntries, maxBytes)
}

func getSharedAuxKVRoutingMetadata(digest [32]byte) *auxKVRoutingMetadata {
	return sharedAuxKVRoutingMetadata.get(digest)
}

func putSharedAuxKVRoutingMetadata(digest [32]byte, meta *auxKVRoutingMetadata, charge int) {
	sharedAuxKVRoutingMetadata.put(digest, meta, charge)
}

func auxKVRoutingShards(manifest *Manifest) []SegmentRef {
	return auxKVHistoryRoutingFamily.shards(manifest)
}

func auxKVRoutingOverlappingShards(manifest *Manifest, from, to uint64) []SegmentRef {
	return auxKVHistoryRoutingFamily.overlappingShards(manifest, from, to)
}

func newWaveAuxKVRouting(dir string, immCache *ImmutableReadCache, refs []SegmentRef) *waveAuxKVRouting {
	return auxKVHistoryRoutingFamily.newWave(dir, immCache, refs)
}

func openAuxKVHistoryRoutingSet(ctx context.Context, dir string, manifest *Manifest, fromTxNum, toTxNum uint64, immCache *ImmutableReadCache) (*auxKVHistoryRoutingSet, error) {
	return auxKVHistoryRoutingFamily.openSet(ctx, dir, manifest, fromTxNum, toTxNum, immCache)
}

func openAuxKVHistoryRouting(ctx context.Context, dir string, ref SegmentRef) (*auxKVHistoryRoutingReader, error) {
	return auxKVHistoryRoutingFamily.open(ctx, dir, ref)
}

func validateAuxKVRoutingDirectoryPage(meta *auxKVRoutingMetadata, index uint64, page []byte) error {
	return validateHashedRoutingDirectoryPage(meta, index, page, errAuxKVRoutingCorrupt)
}

func validateAuxKVRoutingDataPage(meta *auxKVRoutingMetadata, dir []byte, index uint64, page []byte) error {
	return validateHashedRoutingDataPage(meta, dir, index, page, errAuxKVRoutingCorrupt)
}

func lookupAuxKVRoutingInMetaAndPagesWithDir(
	ctx context.Context,
	meta *auxKVRoutingMetadata,
	getDir func(context.Context, uint64) ([]byte, error),
	getPageWithDir func(context.Context, uint64, []byte) ([]byte, error),
	keyHash [hashedRoutingKeyHashBytes]byte,
) (uint64, uint64, bool, error) {
	return lookupHashedRoutingInMetaAndPagesWithDir(ctx, meta, getDir, getPageWithDir, keyHash, errAuxKVRoutingCorrupt)
}

func defaultAuxKVRoutingShardPolicy() auxKVRoutingShardPolicy {
	return defaultHashedRoutingShardPolicy()
}

// BuildAuxKVHistoryRoutingContext builds a self-contained auxiliary-KV
// routing shard covering either the frontier tail, a newest-first backfill gap
// chunk, or a refreshed interior shard after compaction.
func BuildAuxKVHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int) (SegmentRef, bool, error) {
	return auxKVHistoryRoutingFamily.buildContext(ctx, dir, manifest, maxNew)
}

func buildAuxKVHistoryRoutingWithPolicy(
	ctx context.Context,
	dir string,
	manifest *Manifest,
	maxNew int,
	dictBudget uint64,
	policy auxKVRoutingShardPolicy,
	allowSealedRewrite bool,
) (SegmentRef, bool, error) {
	return auxKVHistoryRoutingFamily.buildWithPolicy(ctx, dir, manifest, maxNew, dictBudget, policy, allowSealedRewrite)
}

func buildAuxKVHistoryRoutingShard(
	ctx context.Context,
	dir string,
	sources []accountRoutingHistorySource,
	windowMin, windowMax uint64,
	maxNew int,
	old *auxKVHistoryRoutingReader,
	dictBudget uint64,
	workers int,
) (SegmentRef, bool, error) {
	return auxKVHistoryRoutingFamily.buildShard(ctx, dir, sources, windowMin, windowMax, maxNew, old, dictBudget, workers, hashedRoutingShardMaxSources)
}

func CheckAuxKVHistoryRouting(dir string, ref SegmentRef) error {
	manifest, err := loadProductionManifestReadOnly(dir)
	if err != nil {
		return err
	}
	return checkAuxKVHistoryRoutingContext(context.Background(), dir, manifest, ref)
}

func checkAuxKVHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) error {
	return auxKVHistoryRoutingFamily.checkContext(ctx, dir, manifest, ref)
}

func refreshAuxKVHistoryRoutingContext(ctx context.Context, dir string, busy bool) (bool, error) {
	return auxKVHistoryRoutingFamily.refreshContext(ctx, dir, busy)
}
