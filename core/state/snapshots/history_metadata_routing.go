package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const metadataRoutingPageSources = 256
const metadataRoutingMaxShardSources = 2048
const metadataRoutingBloomBytes = 1024
const metadataRoutingHeaderBytes = 32
const metadataRoutingMaxPageBytes = metadataRoutingHeaderBytes + metadataRoutingMaxShardSources*(40+metadataRoutingBloomBytes)
const metadataRoutingSharedCachePages = 64
const metadataRoutingRequestCachePages = 128
const metadataRoutingPrefetchWorkers = 16
const metadataRoutingCoalesceMinExcess = 8
const metadataRoutingCoalesceUrgentExcess = 64
const metadataRoutingCoalesceMaxShardsPerPass = 8
const metadataRoutingCoalesceMaxInputPagesPerPass = 2048
const metadataRoutingCoalesceMaxDuration = 2 * time.Second
const metadataRoutingBusyMaxBytes = 128 << 20
const metadataRoutingBusyMaxDuration = 2 * time.Second
const metadataRoutingIdleMaxBytes = 32 << 30
const metadataRoutingIdleMaxDuration = 15 * time.Second
const metadataRoutingWaveFlushBytes = 4 << 30
const metadataRoutingBuildWorkers = 4
const metadataRoutingBuildWaveSize = 16
const metadataRoutingHashBufSize = 1 << 20

var metadataRoutingHashBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, metadataRoutingHashBufSize)
		return &buf
	},
}

var metadataRoutingMagic = [8]byte{'G', 'T', 'M', 'E', 'T', 'R', '0', '1'}

type metadataRoutingCacheKey struct {
	digest    [sha256.Size]byte
	rows      uint64
	fromTxNum uint64
	toTxNum   uint64
}

type metadataRoutingPageCache struct {
	mu      sync.Mutex
	entries map[metadataRoutingCacheKey]map[[32]byte]metadataSourceFilter
	fifo    []metadataRoutingCacheKey
	next    int
	limit   int
}

var sharedMetadataHistoryRouting = &metadataRoutingPageCache{limit: metadataRoutingSharedCachePages}

func (c *metadataRoutingPageCache) get(key metadataRoutingCacheKey) (map[[32]byte]metadataSourceFilter, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.limit <= 0 {
		return nil, false
	}
	rows, ok := c.entries[key]
	return rows, ok
}

func (c *metadataRoutingPageCache) put(key metadataRoutingCacheKey, rows map[[32]byte]metadataSourceFilter) {
	if c == nil || rows == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.limit <= 0 {
		return
	}
	if c.entries == nil {
		c.entries = make(map[metadataRoutingCacheKey]map[[32]byte]metadataSourceFilter, c.limit)
	}
	if _, ok := c.entries[key]; ok {
		return
	}
	if len(c.fifo) < c.limit {
		c.fifo = append(c.fifo, key)
	} else {
		delete(c.entries, c.fifo[c.next])
		c.fifo[c.next] = key
		c.next = (c.next + 1) % c.limit
	}
	c.entries[key] = rows
}

func (c *metadataRoutingPageCache) setLimit(limit int) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit = limit
	if limit <= 0 {
		c.entries = nil
		c.fifo = nil
		c.next = 0
		return
	}
	if len(c.fifo) <= limit {
		return
	}
	// Preserve the newest limit entries in insertion order and drop the oldest.
	n := len(c.fifo)
	ordered := make([]metadataRoutingCacheKey, 0, limit)
	drop := n - limit
	for i := 0; i < n; i++ {
		k := c.fifo[(c.next+i)%n]
		if i < drop {
			delete(c.entries, k)
		} else {
			ordered = append(ordered, k)
		}
	}
	c.fifo = ordered
	c.next = 0
}

var metadataRoutingRefreshCursor struct {
	sync.Mutex
	dir                 string
	nextTx              uint64
	tailNextTx          uint64
	urgentCoalesceYield bool
}

var errMetadataRoutingRequiresMultiPage = errors.New("snapshots: metadata routing overlap preservation exceeds single shard capacity")

type metadataSourceFilter struct {
	count uint64
	bits  []byte
}

func metadataRoutingKey(key []byte) bool {
	return len(key) >= 31 && key[0] == byte(rawdb.StateFlatDomainKVLatest) && kvdomains.KVDomain(binary.BigEndian.Uint16(key[29:31])) == kvdomains.ContractMetadata
}

// compactOwnerMetadataRoutingKey checks a V10+ owner-compressed dictionary key
// (flat[1] || ownerID[4] || generation[8] || kvDomain[2] || logicalKey...)
// before resolving its 20-byte owner address from the V10 owner dictionary.
// Expanding replaces bytes [1:5] with the 20-byte owner (+16 bytes), mapping
// encoded[13:15] bijectively to expanded[29:31] (kvdomains.KVDomain).
func compactOwnerMetadataRoutingKey(encoded []byte) bool {
	return len(encoded) >= 15 && encoded[0] == byte(rawdb.StateFlatDomainKVLatest) && kvdomains.KVDomain(binary.BigEndian.Uint16(encoded[13:15])) == kvdomains.ContractMetadata
}

// canSkipMetadataBlockByFence proves from strictly sorted adjacent block
// directory fences [first, next) that no key inside the block can match
// metadataRoutingKey:
//   - If next[0] < 0x02, every key k < next has k[0] < 0x02.
//   - If first and next share the same (0x02, owner, generation) 29-byte prefix,
//     every key k with first <= k < next has the same 29-byte prefix and
//     firstDomain <= kDomain <= nextDomain; when nextDomain < ContractMetadata
//     (e.g. pure System* or ContractStorage blocks) or firstDomain > ContractMetadata
//     (e.g. pure Account*/Witness* blocks), ContractMetadata cannot appear.
func canSkipMetadataBlockByFence(first, next []byte) bool {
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
	return nextDomain < kvdomains.ContractMetadata || firstDomain > kvdomains.ContractMetadata
}

func (f metadataSourceFilter) mayContain(key []byte) bool {
	if f.count == 0 {
		return false
	}
	h := sha256.Sum256(key)
	for i := 0; i < 6; i++ {
		bit := binary.BigEndian.Uint32(h[i*4:]) % (metadataRoutingBloomBytes * 8)
		if f.bits[bit/8]&(1<<uint(bit%8)) == 0 {
			return false
		}
	}
	return true
}

func (f *metadataSourceFilter) add(key []byte) {
	if !metadataRoutingKey(key) {
		return
	}
	if f.bits == nil {
		f.bits = make([]byte, metadataRoutingBloomBytes)
	}
	f.count++
	h := sha256.Sum256(key)
	for i := 0; i < 6; i++ {
		bit := binary.BigEndian.Uint32(h[i*4:]) % (metadataRoutingBloomBytes * 8)
		f.bits[bit/8] |= 1 << uint(bit%8)
	}
}

func metadataHistorySourceFilter(ctx context.Context, dir string, h, a SegmentRef) (metadataSourceFilter, error) {
	var f metadataSourceFilter
	err := iterateHistoryRoutingSourceKeys(ctx, dir, h, a, func(key []byte) error {
		if err := contextError(ctx); err != nil {
			return err
		}
		f.add(key)
		return nil
	})
	return f, err
}

// metadataHistorySourceFilterFast builds the exact same source Bloom filter as
// metadataHistorySourceFilter while skipping unrelated flat domains (0x01/0x03),
// non-overlapping same-(owner,generation) domain ranges (e.g. hot ContractStorage
// and System* blocks), and V10+ owner-page resolutions for non-metadata keys.
// Full .kv SHA-256 and .seg dictionary-commitment authentication remain intact;
// CheckMetadataHistoryRouting independently runs the full dictionary walk.
func metadataHistorySourceFilterFast(ctx context.Context, dir string, h, a SegmentRef) (metadataSourceFilter, error) {
	var f metadataSourceFilter
	err := withAuthenticatedMetadataRoutingDictionary(ctx, dir, h, a, func(r io.ReaderAt, size uint64, header stateDomainChangeBinaryAccessorV6Header) error {
		return iterateMetadataRoutingDictionaryKeys(ctx, r, size, header, func(key []byte) error {
			if err := contextError(ctx); err != nil {
				return err
			}
			f.add(key)
			return nil
		})
	})
	return f, err
}

// withAuthenticatedMetadataRoutingDictionary authenticates every physical byte
// of the open .kv accessor against its manifest SHA-256 checksum (using a 1 MiB
// pooled buffer) and binds it to the companion .seg dictionary commitment
// before invoking fn on the authenticated dictionary.
func withAuthenticatedMetadataRoutingDictionary(ctx context.Context, dir string, history, accessor SegmentRef, fn func(io.ReaderAt, uint64, stateDomainChangeBinaryAccessorV6Header) error) error {
	f, err := os.Open(filepath.Join(dir, accessor.Path))
	if err != nil {
		return err
	}
	var reader historySegmentReader = f
	defer func() { _ = reader.Close() }()
	stat, err := f.Stat()
	if err != nil {
		return err
	}
	if stat.Size() < 0 || uint64(stat.Size()) != accessor.Size {
		return errors.New("snapshots: routing source accessor size mismatch")
	}
	if uint64(stat.Size()) > historyRoutingMaxAccessorBytes {
		return errSystemHistoryRoutingBudget
	}
	var version [12]byte
	if _, err := f.ReadAt(version[:], 0); err != nil {
		return err
	}
	if v := binary.BigEndian.Uint32(version[8:]); !isStateDomainChangeKeyAccessor(v) {
		return errSystemHistoryRoutingBudget
	}
	hash := sha256.New()
	bufPtr := metadataRoutingHashBufPool.Get().(*[]byte)
	_, err = io.CopyBuffer(hash, contextReader{ctx: ctx, r: f}, *bufPtr)
	metadataRoutingHashBufPool.Put(bufPtr)
	if err != nil {
		return err
	}
	if fmt.Sprintf("sha256:%x", hash.Sum(nil)) != accessor.Checksum {
		return errors.New("snapshots: routing source accessor checksum mismatch")
	}
	size := uint64(stat.Size())
	reader = newHistoryAccessorPages(ctx, f, size)
	r := contextReaderAt{ctx: ctx, r: reader}
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(r, size)
	if err != nil {
		return err
	}
	if h.fromTxNum != history.FromTxNum || h.toTxNum != history.ToTxNum {
		return errors.New("snapshots: routing source accessor range mismatch")
	}
	segment, header, _, err := openStateDomainChangeBinarySegmentSequentialReader(dir, history)
	if err != nil {
		return err
	}
	if header.version != stateDomainChangeBinaryVersionV6 && header.version != stateDomainChangeBinaryVersionV7 {
		segment.Close()
		return errSystemHistoryRoutingBudget
	}
	if header.count != h.recordCount {
		segment.Close()
		return errors.New("snapshots: routing source record count mismatch")
	}
	err = verifyStateDomainChangeBinaryV6DictionaryPair(segment, r, size)
	closeErr := segment.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = fn(r, size, h); err != nil {
		return err
	}
	return contextError(ctx)
}

// iterateMetadataRoutingDictionaryKeys visits every ContractMetadata key in an
// already-authenticated V6..V12 dictionary in strictly ascending key order.
func iterateMetadataRoutingDictionaryKeys(ctx context.Context, r io.ReaderAt, size uint64, h stateDomainChangeBinaryAccessorV6Header, visit func([]byte) error) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if h.blockCount == 0 || h.keyCount == 0 {
		return nil
	}
	keyStart := h.headerSize + h.blockDirLen
	postingStart := keyStart + h.keyDataLen
	if historyAccessorFileEnd(h) != size {
		return errors.New("snapshots: V6 accessor key block outside key data")
	}

	kvStart := []byte{byte(rawdb.StateFlatDomainKVLatest)}
	kvEnd := []byte{byte(rawdb.StateFlatDomainKVLatest) + 1}
	search := historyAccessorKeySearch{r: r, h: h}
	_, startBlock, _, err := search.find(kvStart)
	if err != nil {
		return err
	}
	dirEntryAt := func(index uint64) (stateDomainChangeBinaryAccessorV6Block, error) {
		if index >= h.blockCount {
			return stateDomainChangeBinaryAccessorV6Block{}, io.EOF
		}
		if search.smallLoaded {
			return search.small[index], nil
		}
		if search.sparseLoaded && len(search.groups) > 0 {
			gi := index / h.sparseStride()
			if gi < uint64(len(search.groups)) {
				g := search.groups[gi]
				if g.length <= h.sparseReadLimit() {
					if !search.groupLoaded || search.groupIndex != g.index {
						blocks, e := readHistoryAccessorDirectoryGroup(r, h, g)
						if e != nil {
							return stateDomainChangeBinaryAccessorV6Block{}, e
						}
						search.group, search.groupIndex, search.groupLoaded = blocks, g.index, true
					}
					offset := index - g.index
					if offset < uint64(len(search.group)) {
						return search.group[offset], nil
					}
				}
			}
		}
		return stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(r, h, index)
	}

	curBlock, err := dirEntryAt(startBlock)
	if err != nil {
		return err
	}
	var storedBuf, decodedBuf, prevKey, curKey []byte
	var matchedCompact []stateDomainChangeBinaryAccessorV6Record
	for blockIndex := startBlock; blockIndex < h.blockCount; blockIndex++ {
		if err := contextError(ctx); err != nil {
			return err
		}
		if bytes.Compare(curBlock.firstKey, kvEnd) >= 0 {
			break
		}
		var nextBlock stateDomainChangeBinaryAccessorV6Block
		hasNext := blockIndex+1 < h.blockCount
		if hasNext {
			nextBlock, err = dirEntryAt(blockIndex + 1)
			if err != nil {
				return err
			}
			if bytes.Compare(curBlock.firstKey, nextBlock.firstKey) >= 0 {
				return errors.New("snapshots: V6 accessor block keys not sorted")
			}
		}
		if hasNext && canSkipMetadataBlockByFence(curBlock.firstKey, nextBlock.firstKey) {
			curBlock = nextBlock
			continue
		}
		if err := scanMetadataRoutingKeyBlock(ctx, r, h, keyStart, postingStart, curBlock, &storedBuf, &decodedBuf, &prevKey, &curKey, &matchedCompact, visit); err != nil {
			return err
		}
		if hasNext {
			curBlock = nextBlock
		}
	}
	return contextError(ctx)
}

func scanMetadataRoutingKeyBlock(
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
			if metadataRoutingKey(key) {
				if err := contextError(ctx); err != nil {
					return err
				}
				return visit(append([]byte(nil), key...))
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
			if compactOwnerMetadataRoutingKey(key) {
				if i == 0 {
					firstMatchedIsZero = true
				}
				*matchedCompact = append(*matchedCompact, stateDomainChangeBinaryAccessorV6Record{
					key: append([]byte(nil), key...),
				})
			}
		} else if metadataRoutingKey(key) {
			if err := contextError(ctx); err != nil {
				return err
			}
			if err := visit(append([]byte(nil), key...)); err != nil {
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
			if err := visit(rec.key); err != nil {
				return err
			}
		}
	}
	return nil
}

func readMetadataHistoryRouting(ctx context.Context, dir string, ref SegmentRef) (map[[32]byte]metadataSourceFilter, error) {
	if ref.Kind != SegmentMetadataHistoryRouting || ref.normalizedDataset() != SegmentDatasetStateDomainChange || ref.Rows == 0 || ref.Rows > metadataRoutingMaxShardSources || ref.Size < metadataRoutingHeaderBytes || ref.Size > metadataRoutingMaxPageBytes {
		return nil, errors.New("snapshots: invalid metadata routing reference")
	}
	if err := validateSegmentRef(ref); err != nil {
		return nil, err
	}
	f, _, _, _, stat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if uint64(stat.Size()) != ref.Size {
		return nil, errors.New("snapshots: metadata routing size mismatch")
	}
	data := make([]byte, ref.Size)
	if _, err := io.ReadFull(contextReader{ctx: ctx, r: f}, data); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if fmt.Sprintf("sha256:%x", sum) != ref.Checksum {
		return nil, errors.New("snapshots: metadata routing checksum mismatch")
	}
	cacheKey := metadataRoutingCacheKey{digest: sum, rows: ref.Rows, fromTxNum: ref.FromTxNum, toTxNum: ref.ToTxNum}
	if cached, ok := sharedMetadataHistoryRouting.get(cacheKey); ok {
		return cached, nil
	}
	if !bytes.Equal(data[:8], metadataRoutingMagic[:]) || binary.BigEndian.Uint32(data[8:12]) != 1 || binary.BigEndian.Uint32(data[12:16]) != uint32(ref.Rows) || binary.BigEndian.Uint64(data[16:24]) != ref.FromTxNum || binary.BigEndian.Uint64(data[24:32]) != ref.ToTxNum {
		return nil, errors.New("snapshots: metadata routing header mismatch")
	}
	rows := make(map[[32]byte]metadataSourceFilter, ref.Rows)
	pos := metadataRoutingHeaderBytes
	var prior [32]byte
	for i := uint64(0); i < ref.Rows; i++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		if len(data)-pos < 40 {
			return nil, io.ErrUnexpectedEOF
		}
		var id [32]byte
		copy(id[:], data[pos:pos+32])
		if i > 0 && bytes.Compare(prior[:], id[:]) >= 0 {
			return nil, errors.New("snapshots: unordered metadata routing source")
		}
		prior = id
		row := metadataSourceFilter{count: binary.BigEndian.Uint64(data[pos+32 : pos+40])}
		pos += 40
		if row.count > 0 {
			if len(data)-pos < metadataRoutingBloomBytes {
				return nil, io.ErrUnexpectedEOF
			}
			row.bits = data[pos : pos+metadataRoutingBloomBytes]
			pos += metadataRoutingBloomBytes
		}
		rows[id] = row
	}
	if pos != len(data) {
		return nil, errors.New("snapshots: trailing metadata routing data")
	}
	sharedMetadataHistoryRouting.put(cacheKey, rows)
	return rows, nil
}

// A request keeps a bounded cache of authenticated pages in FIFO order so multi-key
// batches across newHistoryCandidatePlan and FirstStateDomainChangesContext never
// repeatedly reopen or re-parse the same routing pages. When an opt-in
// ImmutableReadCache is attached to the Manager, verified pages are served directly
// from that bounded in-process cache without per-query openat/read/sha256.
type metadataHistoryRoutingReader struct {
	manifest       *Manifest
	rows           []uint32
	refs           []SegmentRef
	immutableCache *ImmutableReadCache
	pages          map[string]map[[32]byte]metadataSourceFilter
	order          []string
}

func newMetadataHistoryRoutingReader(manifest *Manifest) *metadataHistoryRoutingReader {
	return newMetadataHistoryRoutingReaderWithCache(manifest, nil)
}

func newMetadataHistoryRoutingReaderWithCache(manifest *Manifest, cache *ImmutableReadCache) *metadataHistoryRoutingReader {
	r := &metadataHistoryRoutingReader{
		manifest:       manifest,
		immutableCache: cache,
	}
	if manifest == nil {
		return r
	}
	if rows, ok := manifestMetadataRoutingRows(manifest); ok {
		r.rows = rows
		return r
	}
	for _, ref := range manifest.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting {
			r.refs = append(r.refs, ref)
		}
	}
	sort.Slice(r.refs, func(i, j int) bool { return r.refs[i].FromTxNum < r.refs[j].FromTxNum })
	return r
}

func (r *metadataHistoryRoutingReader) count() int {
	if r == nil {
		return 0
	}
	if r.rows != nil {
		return len(r.rows)
	}
	return len(r.refs)
}

func (r *metadataHistoryRoutingReader) refAt(i int) SegmentRef {
	if r.rows != nil {
		return r.manifest.Segments[r.rows[i]]
	}
	return r.refs[i]
}

func (r *metadataHistoryRoutingReader) rememberLocalPage(path string, rows map[[32]byte]metadataSourceFilter) {
	if r.pages == nil {
		r.pages = make(map[string]map[[32]byte]metadataSourceFilter)
	}
	if _, exists := r.pages[path]; exists {
		return
	}
	if len(r.order) >= metadataRoutingRequestCachePages {
		evict := r.order[0]
		r.order = r.order[1:]
		delete(r.pages, evict)
	}
	r.pages[path] = rows
	r.order = append(r.order, path)
}

// prefetchRange warms uncached metadata-history-routing pages overlapping
// [from, to] in parallel using a bounded worker pool so a cold-restart query
// does not stall on thousands of serial QD=1 openat syscalls. Page read errors
// are intentionally suppressed here so demand-order lookups decide whether an
// unreadable page belongs to a needed source.
func (r *metadataHistoryRoutingReader) prefetchRange(ctx context.Context, dir string, from, to uint64) {
	if r == nil || dir == "" || to < from {
		return
	}
	n := r.count()
	if n == 0 {
		return
	}
	first := sort.Search(n, func(i int) bool { return r.refAt(i).ToTxNum >= from })
	if first >= n {
		return
	}
	scope := routingReadScope(ctx)
	var missing []SegmentRef
	for i := first; i < n; i++ {
		ref := r.refAt(i)
		if ref.FromTxNum > to {
			break
		}
		if r.immutableCache != nil && r.immutableCache.hasMetadataRouting(ref) {
			continue
		}
		if _, ok := r.pages[ref.Path]; ok {
			continue
		}
		if scope != nil {
			if _, ok := scope.getMetadataPage(historyRoutingReadKey{dir: dir, ref: ref}); ok {
				continue
			}
		}
		missing = append(missing, ref)
	}
	if len(missing) < 2 {
		return
	}
	workers := min(len(missing), metadataRoutingPrefetchWorkers)
	var localLoaded []map[[32]byte]metadataSourceFilter
	if r.immutableCache == nil && scope == nil {
		localLoaded = make([]map[[32]byte]metadataSourceFilter, len(missing))
	}
	var next atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if err := contextError(ctx); err != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(missing) {
					return
				}
				ref := missing[idx]
				var openEpoch uint64
				if r.immutableCache != nil {
					openEpoch = r.immutableCache.currentEvictEpoch()
				}
				rows, err := readMetadataHistoryRouting(ctx, dir, ref)
				if err != nil {
					// Defer unreadable pages to demand order.
					continue
				}
				if r.immutableCache != nil {
					r.immutableCache.putMetadataRouting(ref, rows, openEpoch)
				}
				if scope != nil {
					scope.putMetadataPage(historyRoutingReadKey{dir: dir, ref: ref}, rows)
				}
				if localLoaded != nil {
					localLoaded[idx] = rows
				}
			}
		}()
	}
	wg.Wait()
	if localLoaded != nil {
		for i, rows := range localLoaded {
			if rows == nil {
				continue
			}
			if len(r.order) >= metadataRoutingRequestCachePages {
				break
			}
			r.rememberLocalPage(missing[i].Path, rows)
		}
	}
}

func (r *metadataHistoryRoutingReader) loadPageRows(ctx context.Context, dir string, ref SegmentRef) (map[[32]byte]metadataSourceFilter, error) {
	if r.immutableCache != nil {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		rows, openEpoch, ok := r.immutableCache.getMetadataRouting(ref)
		if ok {
			return rows, nil
		}
		rows, err := readMetadataHistoryRouting(ctx, dir, ref)
		if err != nil {
			return nil, err
		}
		r.immutableCache.putMetadataRouting(ref, rows, openEpoch)
		return rows, nil
	}
	rows, ok := r.pages[ref.Path]
	if !ok {
		scope := routingReadScope(ctx)
		scopeKey := historyRoutingReadKey{dir: dir, ref: ref}
		if scopedRows, hit := scope.getMetadataPage(scopeKey); hit {
			if err := contextError(ctx); err != nil {
				return nil, err
			}
			rows = scopedRows
		} else {
			var err error
			rows, err = readMetadataHistoryRouting(ctx, dir, ref)
			if err != nil {
				return nil, err
			}
			scope.putMetadataPage(scopeKey, rows)
		}
		r.rememberLocalPage(ref.Path, rows)
	}
	return rows, nil
}

// metadataShardScanCursor caches the current active metadata-routing shard map
// across monotonic segment scans so ContractMetadata candidate planning avoids
// per-segment binary search and ImmutableReadCache mutex contention.
type metadataShardScanCursor struct {
	reader    *metadataHistoryRoutingReader
	dir       string
	monotonic bool
	shardIdx  int
	hasLoaded bool
	loadedIdx int
	rows      map[[32]byte]metadataSourceFilter
	loadErr   error
}

func (r *metadataHistoryRoutingReader) newScanCursor(dir string, monotonic bool) metadataShardScanCursor {
	return metadataShardScanCursor{
		reader:    r,
		dir:       dir,
		monotonic: monotonic,
		loadedIdx: -1,
	}
}

func (c *metadataShardScanCursor) source(ctx context.Context, h SegmentRef, id [32]byte) (metadataSourceFilter, bool, error) {
	if c.reader == nil {
		return metadataSourceFilter{}, false, nil
	}
	if !c.monotonic {
		return c.reader.source(ctx, c.dir, h, id)
	}
	n := c.reader.count()
	for c.shardIdx < n && c.reader.refAt(c.shardIdx).ToTxNum < h.FromTxNum {
		c.shardIdx++
	}
	if c.shardIdx >= n {
		return metadataSourceFilter{}, false, nil
	}
	ref := c.reader.refAt(c.shardIdx)
	if ref.FromTxNum > h.FromTxNum || ref.ToTxNum < h.ToTxNum {
		return metadataSourceFilter{}, false, nil
	}
	if !c.hasLoaded || c.loadedIdx != c.shardIdx {
		c.rows, c.loadErr = c.reader.loadPageRows(ctx, c.dir, ref)
		c.hasLoaded = true
		c.loadedIdx = c.shardIdx
	}
	if c.loadErr != nil {
		return metadataSourceFilter{}, false, c.loadErr
	}
	f, found := c.rows[id]
	return f, found, nil
}

func (r *metadataHistoryRoutingReader) source(ctx context.Context, dir string, h SegmentRef, id [32]byte) (metadataSourceFilter, bool, error) {
	if r == nil {
		return metadataSourceFilter{}, false, nil
	}
	n := r.count()
	i := sort.Search(n, func(i int) bool { return r.refAt(i).ToTxNum >= h.FromTxNum })
	if i == n {
		return metadataSourceFilter{}, false, nil
	}
	ref := r.refAt(i)
	if ref.FromTxNum > h.FromTxNum || ref.ToTxNum < h.ToTxNum {
		return metadataSourceFilter{}, false, nil
	}
	rows, err := r.loadPageRows(ctx, dir, ref)
	if err != nil {
		return metadataSourceFilter{}, false, err
	}
	f, found := rows[id]
	return f, found, nil
}

// BuildMetadataHistoryRoutingContext completes one independent, bounded page.
// Existing pages are not rewritten unless the newly built range overlaps them;
// on overlap, surviving active rows are carried forward from the overlapped
// pages (returning errMetadataRoutingRequiresMultiPage if the combined active
// rows exceed single-shard capacity so valid coverage is never discarded).
func BuildMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int) (SegmentRef, bool, error) {
	return buildMetadataHistoryRoutingContext(ctx, dir, manifest, maxNew, 0, nil)
}

func buildMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64) (SegmentRef, bool, error) {
	return buildMetadataHistoryRoutingWithBudget(ctx, dir, manifest, maxNew, startTx, nextTx, smallSystemRoutingWorkLimit{})
}

func buildMetadataHistoryRoutingWithBudget(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64, work smallSystemRoutingWorkLimit) (SegmentRef, bool, error) {
	return buildMetadataHistoryRoutingWithOptions(ctx, dir, manifest, maxNew, startTx, nextTx, work, 0)
}

func buildMetadataHistoryRoutingWithOptions(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64, work smallSystemRoutingWorkLimit, minTailRows int) (SegmentRef, bool, error) {
	ref, built, _, err := buildMetadataHistoryRoutingInternal(ctx, dir, manifest, maxNew, startTx, nextTx, work, minTailRows, false)
	return ref, built, err
}

type metadataRoutingBuildCandidate struct {
	h      SegmentRef
	a      SegmentRef
	id     [32]byte
	seeded bool
}

type metadataRoutingBuildResult struct {
	row metadataSourceFilter
	err error
}

type metadataRoutingActiveEntry struct {
	id     [32]byte
	from   uint64
	to     uint64
	filter metadataSourceFilter
}

// metadataRoutingMergeableSmallPages counts metadata-routing shards in sorted
// FromTxNum order that are below metadataRoutingMaxShardSources rows AND can
// pair with an immediate neighbor without exceeding metadataRoutingMaxShardSources
// based on manifest row counts alone. Counting only mergeable shards prevents
// unmergeable large shards (e.g. >1024 rows each) from triggering fruitless
// idle wakeups or preempting tail catch-up.
func metadataRoutingMergeableSmallPages(manifest *Manifest) int {
	if manifest == nil {
		return 0
	}
	manifest = manifestLookupView(manifest)
	if manifestHistorySources(manifest) == nil {
		return 0
	}
	indices, ok := manifestMetadataRoutingRows(manifest)
	if !ok || len(indices) < 2 {
		return 0
	}
	count := 0
	for i, idx := range indices {
		rows := manifest.Segments[idx].Rows
		if rows >= metadataRoutingMaxShardSources {
			continue
		}
		canMergeLeft := i > 0 && manifest.Segments[indices[i-1]].Rows < metadataRoutingMaxShardSources &&
			manifest.Segments[indices[i-1]].Rows <= metadataRoutingMaxShardSources-rows
		canMergeRight := i+1 < len(indices) && manifest.Segments[indices[i+1]].Rows < metadataRoutingMaxShardSources &&
			manifest.Segments[indices[i+1]].Rows <= metadataRoutingMaxShardSources-rows
		if canMergeLeft || canMergeRight {
			count++
		}
	}
	return count
}

func buildMetadataHistoryRoutingInternal(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64, work smallSystemRoutingWorkLimit, minTailRows int, parallel bool) (SegmentRef, bool, bool, error) {
	refs, built, tailMode, err := buildMetadataHistoryRoutingPagesInternal(ctx, dir, manifest, maxNew, startTx, nextTx, work, minTailRows, parallel, true)
	if err != nil || !built || len(refs) == 0 {
		return SegmentRef{}, false, tailMode, err
	}
	return refs[0], true, tailMode, nil
}

func buildMetadataHistoryRoutingPagesInternal(ctx context.Context, dir string, manifest *Manifest, maxNew int, startTx uint64, nextTx *uint64, work smallSystemRoutingWorkLimit, minTailRows int, parallel bool, singlePageOnly bool) ([]SegmentRef, bool, bool, error) {
	return buildMetadataHistoryRoutingPagesWithCursors(ctx, dir, manifest, maxNew, startTx, nextTx, startTx, nextTx, work, minTailRows, parallel, singlePageOnly)
}

func buildMetadataHistoryRoutingPagesWithCursors(ctx context.Context, dir string, manifest *Manifest, maxNew int, interiorStartTx uint64, interiorNextTx *uint64, tailStartTx uint64, tailNextTx *uint64, work smallSystemRoutingWorkLimit, minTailRows int, parallel bool, singlePageOnly bool) ([]SegmentRef, bool, bool, error) {
	if manifest == nil || maxNew < 1 {
		return nil, false, false, nil
	}
	manifest = manifestLookupView(manifest)
	reader := newMetadataHistoryRoutingReader(manifest)
	indexed := reader.count() > 0
	var maxCoveredToTx uint64
	if indexed {
		for i := 0; i < reader.count(); i++ {
			ref := reader.refAt(i)
			if ref.ToTxNum > maxCoveredToTx {
				maxCoveredToTx = ref.ToTxNum
			}
		}
	}
	tailUncovered := 0
	straddleTailUncovered := 0
	if indexed || minTailRows > 0 {
		for _, h := range manifest.Segments {
			if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange || !isStateDomainChangeBinarySegmentPath(h.Path) {
				continue
			}
			if h.FromTxNum > maxCoveredToTx {
				tailUncovered++
			} else if indexed && h.ToTxNum > maxCoveredToTx {
				straddleTailUncovered++
			}
		}
	}
	// Prioritize uncovered tail segments (h.FromTxNum > maxCoveredToTx) before
	// scanning or repairing interior segments below maxCoveredToTx so recent
	// ContractMetadata lookups are never starved by interior compaction churn.
	tailPriority := indexed && tailUncovered > 0 && (minTailRows == 0 || tailUncovered >= minTailRows)
	straddlePriority := !tailPriority && indexed && straddleTailUncovered > 0 && minTailRows == 0
	tailMode := tailPriority || straddlePriority

	maxSources := min(maxNew, metadataRoutingMaxShardSources)
	waveSize := 1
	if parallel {
		waveSize = metadataRoutingBuildWaveSize
	}

	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	rows := make(map[[32]byte]metadataSourceFilter)
	builtEntries := make(map[[32]byte]metadataRoutingActiveEntry)
	var from, to uint64
	attempts := 0
	var bootstrap *historyRoutingBootstrap
	bootstrapLoaded := false
	var readBytes uint64
	var pendingBytes uint64
	pendingUnseeded := 0
	readSources := 0
	started := time.Now()
	separateTailCursor := tailNextTx != nil && tailNextTx != interiorNextTx
	activeNextTx := interiorNextTx
	if tailMode && separateTailCursor {
		activeNextTx = tailNextTx
	}
	if activeNextTx != nil {
		*activeNextTx = 0
	}

	pending := make([]metadataRoutingBuildCandidate, 0, waveSize)
	resetPending := func() {
		pending = pending[:0]
		pendingBytes = 0
		pendingUnseeded = 0
	}
	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		results := make([]metadataRoutingBuildResult, len(pending))
		unseeded := make([]int, 0, len(pending))
		for i, c := range pending {
			if !c.seeded {
				unseeded = append(unseeded, i)
			}
		}
		if parallel && len(unseeded) > 1 {
			waveCtx, waveCancel := context.WithCancel(ctx)
			defer waveCancel()
			workers := min(metadataRoutingBuildWorkers, len(unseeded))
			var nextIdx atomic.Uint64
			var wg sync.WaitGroup
			wg.Add(workers)
			for range workers {
				go func() {
					defer wg.Done()
					for {
						if err := contextError(waveCtx); err != nil {
							return
						}
						pos := int(nextIdx.Add(1) - 1)
						if pos >= len(unseeded) {
							return
						}
						idx := unseeded[pos]
						c := pending[idx]
						row, err := metadataHistorySourceFilterFast(waveCtx, dir, c.h, c.a)
						results[idx] = metadataRoutingBuildResult{row: row, err: err}
						if err != nil && !errors.Is(err, errSystemHistoryRoutingBudget) {
							waveCancel()
							return
						}
					}
				}()
			}
			wg.Wait()
			if err := contextError(ctx); err != nil {
				resetPending()
				return err
			}
			for _, idx := range unseeded {
				if e := results[idx].err; e != nil && !errors.Is(e, errSystemHistoryRoutingBudget) && !errors.Is(e, context.Canceled) {
					resetPending()
					return e
				}
			}
		} else {
			for _, idx := range unseeded {
				c := pending[idx]
				row, err := metadataHistorySourceFilterFast(ctx, dir, c.h, c.a)
				results[idx] = metadataRoutingBuildResult{row: row, err: err}
				if err != nil && !errors.Is(err, errSystemHistoryRoutingBudget) {
					break
				}
			}
		}
		for i, c := range pending {
			res := results[i]
			attempts++
			if activeNextTx != nil && c.h.ToTxNum != ^uint64(0) {
				*activeNextTx = c.h.ToTxNum + 1
			}
			if errors.Is(res.err, errSystemHistoryRoutingBudget) {
				// Unsupported/oversized sources remain unknown. Never repeatedly
				// block other routing families and canonical compaction on them.
				continue
			}
			if res.err != nil {
				resetPending()
				return res.err
			}
			if len(rows) == 0 {
				from = c.h.FromTxNum
			}
			to = c.h.ToTxNum
			rows[c.id] = res.row
			builtEntries[c.id] = metadataRoutingActiveEntry{
				id:     c.id,
				from:   c.h.FromTxNum,
				to:     c.h.ToTxNum,
				filter: res.row,
			}
		}
		resetPending()
		return contextError(ctx)
	}

	scanPass := func(passTailPriority, passStraddlePriority bool, passStartTx, passEndBeforeTx uint64) (bool, error) {
		budgetStopped := false
		for _, h := range manifest.Segments {
			if err := contextError(ctx); err != nil {
				return budgetStopped, err
			}
			if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange || !isStateDomainChangeBinarySegmentPath(h.Path) {
				continue
			}
			if passEndBeforeTx > 0 && h.FromTxNum >= passEndBeforeTx {
				break
			}
			if passTailPriority && h.FromTxNum <= maxCoveredToTx {
				continue
			}
			if passStraddlePriority && h.ToTxNum <= maxCoveredToTx {
				continue
			}
			if h.ToTxNum < passStartTx {
				continue
			}
			if minTailRows > 0 && len(rows) == 0 && len(pending) == 0 && h.FromTxNum > maxCoveredToTx && tailUncovered < minTailRows {
				if activeNextTx != nil {
					*activeNextTx = h.FromTxNum
				}
				break
			}
			a, ok := cfg.HistoryAccessorRef(manifest, h)
			if !ok {
				return budgetStopped, errors.New("snapshots: metadata source missing accessor")
			}
			id := systemHistoryRoutingPairID(h, a)
			_, covered, err := reader.source(ctx, dir, h, id)
			if err != nil {
				return budgetStopped, err
			}
			if covered {
				if err := flushPending(); err != nil {
					return budgetStopped, err
				}
				if len(rows) > 0 {
					break // Never span a retained page, even after a source replacement.
				}
				continue
			}
			if !bootstrapLoaded {
				bootstrap, err = loadHistoryRoutingBootstrap(ctx, dir, manifest)
				if err != nil {
					return budgetStopped, err
				}
				bootstrapLoaded = true
			}
			seeded := false
			if bootstrap != nil {
				if column, ok := bootstrap.columns[id]; ok && !bootstrap.metadataNonempty[column] {
					seeded = true
				}
			}
			if !seeded {
				// Page capacity is not a heavy-I/O budget. Zero-I/O broad
				// migrations can fill a page; uncached dictionaries remain bounded.
				// Oversized accessors (> historyRoutingMaxAccessorBytes) are
				// rejected on stat() without hashing, so don't let one oversized
				// tail file burn the entire byte budget and starve interior work.
				chargeBytes := a.Size
				if chargeBytes > historyRoutingMaxAccessorBytes {
					chargeBytes = 0
				}
				if readSources > 0 && (work.bytes > 0 && (readBytes >= work.bytes || chargeBytes > work.bytes-readBytes) || work.duration > 0 && time.Since(started) >= work.duration) {
					budgetStopped = true
					break
				}
				readSources++
				if chargeBytes > math.MaxUint64-readBytes {
					readBytes = math.MaxUint64
				} else {
					readBytes += chargeBytes
				}
				if chargeBytes > math.MaxUint64-pendingBytes {
					pendingBytes = math.MaxUint64
				} else {
					pendingBytes += chargeBytes
				}
				pendingUnseeded++
			}
			pending = append(pending, metadataRoutingBuildCandidate{h: h, a: a, id: id, seeded: seeded})
			waveFlush := len(pending) >= waveSize ||
				attempts+len(pending) >= maxSources ||
				(parallel && ((pendingUnseeded >= metadataRoutingBuildWorkers && pendingBytes >= metadataRoutingWaveFlushBytes) || pendingBytes >= 2*metadataRoutingWaveFlushBytes))
			if waveFlush {
				if err := flushPending(); err != nil {
					return budgetStopped, err
				}
				if attempts >= maxSources {
					budgetStopped = true
					break
				}
			}
		}
		return budgetStopped, flushPending()
	}

	initialStartTx := interiorStartTx
	if tailMode {
		initialStartTx = tailStartTx
	}
	budgetStopped, err := scanPass(tailPriority, straddlePriority, initialStartTx, 0)
	if err != nil {
		return nil, false, tailMode, err
	}
	// If tail/straddle priority built nothing (e.g. an unsupported/oversized
	// tail source returned errSystemHistoryRoutingBudget or tailStartTx was past
	// the tail) and both time and byte budgets remain, fall back to a bounded
	// interior repair pass (strictly below maxCoveredToTx+1 so rejected tail
	// sources aren't retried in the same call). When independent interior/tail
	// cursors are provided, preserve interior progress whenever remaining budget
	// blocks the next interior source instead of resetting it to zero.
	if len(rows) == 0 && tailMode && minTailRows == 0 && attempts < maxSources &&
		(work.duration == 0 || time.Since(started) < work.duration) &&
		(work.bytes == 0 || readBytes < work.bytes) {
		savedNextTx := uint64(0)
		if !separateTailCursor && interiorNextTx != nil {
			savedNextTx = *interiorNextTx
			*interiorNextTx = 0
		}
		activeNextTx = interiorNextTx
		tailMode = false
		interiorEndBefore := uint64(0)
		if maxCoveredToTx < math.MaxUint64 {
			interiorEndBefore = maxCoveredToTx + 1
		}
		priorAttempts := attempts
		intBudgetStopped, err := scanPass(false, false, interiorStartTx, interiorEndBefore)
		if err != nil {
			return nil, false, tailMode, err
		}
		if len(rows) == 0 && !intBudgetStopped && interiorStartTx > 0 && attempts == priorAttempts {
			wrapEnd := interiorStartTx
			if interiorEndBefore > 0 && interiorEndBefore < wrapEnd {
				wrapEnd = interiorEndBefore
			}
			intBudgetStopped, err = scanPass(false, false, 0, wrapEnd)
			if err != nil {
				return nil, false, tailMode, err
			}
		}
		if separateTailCursor && interiorNextTx != nil {
			if attempts == priorAttempts {
				if intBudgetStopped {
					*interiorNextTx = interiorStartTx
				} else {
					*interiorNextTx = 0
				}
			}
		} else if len(rows) == 0 && attempts == priorAttempts && interiorNextTx != nil && savedNextTx > 0 {
			*interiorNextTx = savedNextTx
		}
	} else if len(rows) == 0 && !tailMode && !budgetStopped && interiorStartTx > 0 && attempts == 0 {
		// Cursor reached the end of the manifest with zero uncovered sources
		// (zero .kv reads): wrap once to [0..interiorStartTx) in the same call so
		// earlier interior repairs do not wait for an extra no-op refresh turn.
		if _, err := scanPass(false, false, 0, interiorStartTx); err != nil {
			return nil, false, tailMode, err
		}
	}
	if len(rows) == 0 {
		return nil, false, tailMode, nil
	}

	// If the newly built range [from..to] overlaps one or more existing
	// metadata-routing shards (e.g. repairing an interior or straddling
	// Stage-2 compaction inside a coalesced shard), Aggregator.Integrate will
	// retire every overlapped shard. Carry forward their surviving active rows
	// directly from those small verified routing pages (zero .kv re-reads) so a
	// single compaction repair never wipes out hundreds of untouched rows.
	n := reader.count()
	firstOverlap := sort.Search(n, func(i int) bool { return reader.refAt(i).ToTxNum >= from })
	var overlapped []SegmentRef
	for i := firstOverlap; i < n; i++ {
		existing := reader.refAt(i)
		if existing.FromTxNum > to {
			break
		}
		overlapped = append(overlapped, existing)
	}
	if len(overlapped) > 0 {
		spanFrom := overlapped[0].FromTxNum
		spanTo := overlapped[len(overlapped)-1].ToTxNum
		lookupActive, hasUntouchedInRange := buildActiveMetadataHistoryRangeLookup(manifest, cfg, spanFrom, spanTo)
		for _, existing := range overlapped {
			// Skip reading completely superseded old routing pages whose active
			// history sources were all freshly rebuilt into builtEntries.
			if !hasUntouchedInRange(existing.FromTxNum, existing.ToTxNum, builtEntries) {
				continue
			}
			pageRows, err := reader.loadPageRows(ctx, dir, existing)
			if err != nil {
				return nil, false, tailMode, err
			}
			for id, filter := range pageRows {
				if _, exists := builtEntries[id]; exists {
					continue
				}
				h, ok := lookupActive(id)
				if !ok {
					continue
				}
				if h.FromTxNum < existing.FromTxNum || h.ToTxNum > existing.ToTxNum {
					continue
				}
				builtEntries[id] = metadataRoutingActiveEntry{
					id:     id,
					from:   h.FromTxNum,
					to:     h.ToTxNum,
					filter: filter,
				}
			}
		}
		if singlePageOnly && len(builtEntries) > metadataRoutingMaxShardSources {
			return nil, false, tailMode, errMetadataRoutingRequiresMultiPage
		}
		entries := make([]metadataRoutingActiveEntry, 0, len(builtEntries))
		for _, e := range builtEntries {
			entries = append(entries, e)
		}
		refs, err := writeMetadataHistoryRoutingShards(ctx, dir, manifest, entries, metadataRoutingMaxShardSources)
		if err != nil {
			return nil, false, tailMode, err
		}
		return refs, len(refs) > 0, tailMode, nil
	}

	ref, built, err := writeMetadataHistoryRoutingPage(ctx, dir, from, to, rows)
	if err != nil || !built {
		return nil, false, tailMode, err
	}
	return []SegmentRef{ref}, true, tailMode, nil
}

// buildActiveMetadataHistoryRangeLookup builds an exact active history-source
// lookup over [spanFrom, spanTo], using the O(1) manifestHistorySources table
// when present and falling back to a single bounded scan of manifest.Segments
// on oversized catalogs where manifestHistorySources returns nil.
func buildActiveMetadataHistoryRangeLookup(
	manifest *Manifest,
	cfg DomainCfg,
	spanFrom, spanTo uint64,
) (lookupByID func([32]byte) (SegmentRef, bool), hasUntouchedInRange func(from, to uint64, built map[[32]byte]metadataRoutingActiveEntry) bool) {
	if table := manifestHistorySources(manifest); table != nil {
		lookupByID = func(id [32]byte) (SegmentRef, bool) {
			srcIdx, ok := table.byID[id]
			if !ok {
				return SegmentRef{}, false
			}
			return manifest.Segments[table.sources[srcIdx].row], true
		}
		hasUntouchedInRange = func(from, to uint64, built map[[32]byte]metadataRoutingActiveEntry) bool {
			if table.sortedByTx {
				idx := sort.Search(len(table.sources), func(i int) bool {
					return manifest.Segments[table.sources[i].row].ToTxNum >= from
				})
				for i := idx; i < len(table.sources); i++ {
					src := table.sources[i]
					h := manifest.Segments[src.row]
					if h.FromTxNum > to {
						break
					}
					if !src.paired || h.FromTxNum < from || h.ToTxNum > to {
						continue
					}
					if _, ok := built[src.id]; !ok {
						return true
					}
				}
				return false
			}
			for _, src := range table.sources {
				if !src.paired {
					continue
				}
				h := manifest.Segments[src.row]
				if h.FromTxNum < from || h.ToTxNum > to {
					continue
				}
				if _, ok := built[src.id]; !ok {
					return true
				}
			}
			return false
		}
		return lookupByID, hasUntouchedInRange
	}
	type activeItem struct {
		id [32]byte
		h  SegmentRef
	}
	// Single O(M) pass to build a bounded companion accessor index over
	// [spanFrom, spanTo], avoiding O(H * M) fallback scans when the manifest
	// exceeds the optional manifestLookupView size limit.
	accessorByPath := make(map[string]SegmentRef)
	for _, ref := range manifest.Segments {
		if ref.Kind != SegmentAccessor || ref.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		if ref.ToTxNum < spanFrom || ref.FromTxNum > spanTo {
			continue
		}
		accessorByPath[ref.Path] = ref
	}
	byID := make(map[[32]byte]SegmentRef)
	var items []activeItem
	sortedByTx := true
	var prevTo uint64
	for _, h := range manifest.Segments {
		if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange || !isStateDomainChangeBinarySegmentPath(h.Path) {
			continue
		}
		if h.ToTxNum < spanFrom || h.FromTxNum > spanTo {
			continue
		}
		accPath := cfg.HistoryAccessorPath(h.Path)
		a, ok := accessorByPath[accPath]
		if !ok || a.FromTxNum != h.FromTxNum || a.ToTxNum != h.ToTxNum {
			continue
		}
		id := systemHistoryRoutingPairID(h, a)
		byID[id] = h
		if len(items) > 0 && (h.ToTxNum < h.FromTxNum || h.FromTxNum <= prevTo) {
			sortedByTx = false
		}
		prevTo = h.ToTxNum
		items = append(items, activeItem{id: id, h: h})
	}
	if !sortedByTx {
		sort.Slice(items, func(i, j int) bool {
			if items[i].h.FromTxNum != items[j].h.FromTxNum {
				return items[i].h.FromTxNum < items[j].h.FromTxNum
			}
			return items[i].h.ToTxNum < items[j].h.ToTxNum
		})
		sortedByTx = true
		for i := 1; i < len(items); i++ {
			if items[i].h.FromTxNum <= items[i-1].h.ToTxNum {
				sortedByTx = false
				break
			}
		}
	}
	lookupByID = func(id [32]byte) (SegmentRef, bool) {
		h, ok := byID[id]
		return h, ok
	}
	hasUntouchedInRange = func(from, to uint64, built map[[32]byte]metadataRoutingActiveEntry) bool {
		if sortedByTx {
			idx := sort.Search(len(items), func(i int) bool {
				return items[i].h.ToTxNum >= from
			})
			for i := idx; i < len(items); i++ {
				item := items[i]
				if item.h.FromTxNum > to {
					break
				}
				if item.h.FromTxNum < from || item.h.ToTxNum > to {
					continue
				}
				if _, ok := built[item.id]; !ok {
					return true
				}
			}
			return false
		}
		for _, item := range items {
			if item.h.FromTxNum < from || item.h.ToTxNum > to {
				continue
			}
			if _, ok := built[item.id]; !ok {
				return true
			}
		}
		return false
	}
	return lookupByID, hasUntouchedInRange
}

func writeMetadataHistoryRoutingShards(ctx context.Context, dir string, manifest *Manifest, entries []metadataRoutingActiveEntry, maxRowsPerShard int) ([]SegmentRef, error) {
	if len(entries) == 0 || maxRowsPerShard < 1 || maxRowsPerShard > metadataRoutingMaxShardSources {
		return nil, errors.New("snapshots: invalid metadata shard split parameters")
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].from != entries[j].from {
			return entries[i].from < entries[j].from
		}
		if entries[i].to != entries[j].to {
			return entries[i].to < entries[j].to
		}
		return bytes.Compare(entries[i].id[:], entries[j].id[:]) < 0
	})
	localCtx, releaseLocal := withPendingOutputScope(ctx, dir)
	localScope := pendingOutputScopeFromContext(localCtx)
	localReleased := false
	releaseLocalOnce := func() {
		if !localReleased {
			localReleased = true
			releaseLocal()
		}
	}
	defer releaseLocalOnce()
	var refs []SegmentRef
	cleanup := func() {
		created := localScope.ReleaseForCleanup()
		localReleased = true
		queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, manifest, created...)
	}
	for start := 0; start < len(entries); {
		end := min(start+maxRowsPerShard, len(entries))
		if end < len(entries) {
			for end > start+1 && entries[end-1].to >= entries[end].from {
				end--
			}
			if entries[end-1].to >= entries[end].from {
				cleanup()
				return nil, errors.New("snapshots: overlapping history sources while splitting metadata routing shard")
			}
		}
		chunkFrom, chunkTo := entries[start].from, entries[start].to
		chunkRows := make(map[[32]byte]metadataSourceFilter, end-start)
		for _, e := range entries[start:end] {
			if e.from < chunkFrom {
				chunkFrom = e.from
			}
			if e.to > chunkTo {
				chunkTo = e.to
			}
			chunkRows[e.id] = e.filter
		}
		ref, built, err := writeMetadataHistoryRoutingPage(localCtx, dir, chunkFrom, chunkTo, chunkRows)
		if err != nil {
			cleanup()
			return nil, err
		}
		if built {
			refs = append(refs, ref)
		}
		start = end
	}
	handoffPendingOutputsToContext(ctx, dir, localScope, refs...)
	return refs, nil
}

func writeMetadataHistoryRoutingPage(ctx context.Context, dir string, from, to uint64, rows map[[32]byte]metadataSourceFilter) (SegmentRef, bool, error) {
	if from > to || len(rows) < 1 || len(rows) > metadataRoutingMaxShardSources {
		return SegmentRef{}, false, errors.New("snapshots: invalid metadata page build bounds")
	}
	ids := make([][32]byte, 0, len(rows))
	for id := range rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	data := make([]byte, metadataRoutingHeaderBytes)
	copy(data, metadataRoutingMagic[:])
	binary.BigEndian.PutUint32(data[8:12], 1)
	binary.BigEndian.PutUint32(data[12:16], uint32(len(ids)))
	binary.BigEndian.PutUint64(data[16:24], from)
	binary.BigEndian.PutUint64(data[24:32], to)
	for _, id := range ids {
		row := rows[id]
		if row.count == 0 && len(row.bits) != 0 || row.count != 0 && len(row.bits) != metadataRoutingBloomBytes {
			return SegmentRef{}, false, errors.New("snapshots: invalid metadata filter build size")
		}
		data = append(data, id[:]...)
		data = binary.BigEndian.AppendUint64(data, row.count)
		data = append(data, row.bits...)
	}
	sum := sha256.Sum256(data)
	ref := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentMetadataHistoryRouting, FromTxNum: from, ToTxNum: to, Rows: uint64(len(ids)), Size: uint64(len(data)), Checksum: fmt.Sprintf("sha256:%x", sum)}
	ref.Path = fmt.Sprintf("history/metadata-routing-%d-%d-%x.route", from, to, sum)
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0755); err != nil {
		return SegmentRef{}, false, err
	}
	f, err := os.CreateTemp(filepath.Join(dir, "history"), ".metadata-routing-*.tmp")
	if err != nil {
		return SegmentRef{}, false, err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return SegmentRef{}, false, err
	}
	if err = contextError(ctx); err != nil {
		return SegmentRef{}, false, err
	}
	ownerScope := pendingOutputScopeFromContext(ctx)
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, name, ref.Size, ref.Checksum, ownerScope); err != nil {
		if ownerScope == nil && outcome.Created {
			queueOrReclaimUnreferencedBuiltOutcome(ctx, dir, nil, ref, outcome)
		}
		return SegmentRef{}, false, err
	}
	return ref, true, nil
}

func checkMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef) error {
	rows, err := readMetadataHistoryRouting(ctx, dir, ref)
	if err != nil {
		return err
	}
	manifest = manifestLookupView(manifest)
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if table := manifestHistorySources(manifest); table != nil {
		for id, want := range rows {
			if err := contextError(ctx); err != nil {
				return err
			}
			idx, ok := table.byID[id]
			if !ok {
				continue
			}
			h := manifest.Segments[table.sources[idx].row]
			a, ok := cfg.HistoryAccessorRef(manifest, h)
			if !ok {
				continue
			}
			if h.FromTxNum < ref.FromTxNum || h.ToTxNum > ref.ToTxNum {
				return errors.New("snapshots: metadata source outside page")
			}
			actual, err := metadataHistorySourceFilter(ctx, dir, h, a)
			if err != nil {
				return err
			}
			if actual.count != want.count || !bytes.Equal(actual.bits, want.bits) {
				return errors.New("snapshots: metadata routing source proof mismatch")
			}
		}
		return contextError(ctx)
	}
	for _, h := range manifest.Segments {
		if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange {
			continue
		}
		a, ok := cfg.HistoryAccessorRef(manifest, h)
		if !ok {
			continue
		}
		id := systemHistoryRoutingPairID(h, a)
		want, covered := rows[id]
		if !covered {
			continue
		}
		if h.FromTxNum < ref.FromTxNum || h.ToTxNum > ref.ToTxNum {
			return errors.New("snapshots: metadata source outside page")
		}
		actual, err := metadataHistorySourceFilter(ctx, dir, h, a)
		if err != nil {
			return err
		}
		if actual.count != want.count || !bytes.Equal(actual.bits, want.bits) {
			return errors.New("snapshots: metadata routing source proof mismatch")
		}
	}
	return contextError(ctx)
}

func CheckMetadataHistoryRouting(dir string, ref SegmentRef) error {
	m, err := LoadProductionManifest(dir)
	if err != nil {
		return err
	}
	return checkMetadataHistoryRoutingContext(context.Background(), dir, m, ref)
}

// coalesceMetadataHistoryRoutingContext merges fragmented adjacent small
// metadata-routing pages into range-partitioned shards of up to
// metadataRoutingMaxShardSources active sources without reopening any .kv
// accessors. Stale rows whose history sources were compacted away are dropped.
func coalesceMetadataHistoryRoutingContext(ctx context.Context, dir string, manifest *Manifest, maxShards, maxInputPages int, maxDuration time.Duration) ([]SegmentRef, bool, error) {
	if err := contextError(ctx); err != nil {
		return nil, false, err
	}
	if manifest == nil || maxShards < 1 || maxInputPages < 2 {
		return nil, false, nil
	}
	manifest = manifestLookupView(manifest)
	pageIndices, ok := manifestMetadataRoutingRows(manifest)
	if !ok || len(pageIndices) < 2 {
		return nil, false, nil
	}
	table := manifestHistorySources(manifest)
	if table == nil {
		return nil, false, nil
	}
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	_, hasActiveInRange := buildActiveMetadataHistoryRangeLookup(manifest, cfg, 0, math.MaxUint64)

	smallPages := 0
	for _, rowIdx := range pageIndices {
		if manifest.Segments[rowIdx].Rows < metadataRoutingMaxShardSources {
			smallPages++
		}
	}
	if smallPages < metadataRoutingCoalesceMinExcess {
		return nil, false, nil
	}

	started := time.Now()
	localCtx, releaseLocal := withPendingOutputScope(ctx, dir)
	localScope := pendingOutputScopeFromContext(localCtx)
	localReleased := false
	releaseLocalOnce := func() {
		if !localReleased {
			localReleased = true
			releaseLocal()
		}
	}
	defer releaseLocalOnce()
	var builtRefs []SegmentRef
	inspectedPages := 0
	cachedIdx := -1
	var cachedRows map[[32]byte]metadataSourceFilter
	cleanupBuilt := func() {
		// Atomically release this coalescing pass's pins while preserving
		// slot/ownership handles for coordinated cleanup of newly created shards.
		created := localScope.ReleaseForCleanup()
		localReleased = true
		queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, manifest, created...)
	}

	for i := 0; i < len(pageIndices) && len(builtRefs) < maxShards && inspectedPages < maxInputPages; {
		if inspectedPages >= 2 && maxDuration > 0 && time.Since(started) >= maxDuration {
			break
		}
		if err := contextError(localCtx); err != nil {
			cleanupBuilt()
			return nil, false, err
		}
		first := manifest.Segments[pageIndices[i]]
		if first.Rows >= metadataRoutingMaxShardSources {
			i++
			continue
		}
		if i+1 >= len(pageIndices) || manifest.Segments[pageIndices[i+1]].Rows >= metadataRoutingMaxShardSources {
			i++
			continue
		}

		merged := make(map[[32]byte]metadataSourceFilter)
		groupStart := i
		groupFrom := first.FromTxNum
		groupTo := first.ToTxNum
		groupPages := 0

		for i < len(pageIndices) && inspectedPages < maxInputPages {
			if (groupPages >= 2 || inspectedPages >= 2) && maxDuration > 0 && time.Since(started) >= maxDuration {
				break
			}
			ref := manifest.Segments[pageIndices[i]]
			if ref.Rows >= metadataRoutingMaxShardSources {
				break
			}
			var pageRows map[[32]byte]metadataSourceFilter
			if !hasActiveInRange(ref.FromTxNum, ref.ToTxNum, nil) {
				// Completely superseded old page (zero active history sources
				// remain inside its tx bounds): skip opening it so a corrupt
				// obsolete file cannot block coalescing or repair.
				pageRows = nil
			} else if cachedIdx == i {
				pageRows = cachedRows
				cachedIdx = -1
				cachedRows = nil
			} else {
				var err error
				pageRows, err = readMetadataHistoryRouting(localCtx, dir, ref)
				if err != nil {
					cleanupBuilt()
					return nil, false, err
				}
				inspectedPages++
			}
			candTo := max(groupTo, ref.ToTxNum)
			activeRows := make(map[[32]byte]metadataSourceFilter, len(pageRows))
			for id, f := range pageRows {
				srcIdx, ok := table.byID[id]
				if !ok {
					continue
				}
				h := manifest.Segments[table.sources[srcIdx].row]
				if h.FromTxNum < groupFrom || h.ToTxNum > candTo {
					continue
				}
				activeRows[id] = f
			}
			if groupPages > 0 && len(merged)+len(activeRows) > metadataRoutingMaxShardSources {
				// Keep the already-authenticated boundary page for the next group
				// instead of reopening and re-hashing it.
				cachedIdx = i
				cachedRows = pageRows
				break
			}
			for id, f := range activeRows {
				merged[id] = f
			}
			groupTo = candTo
			groupPages++
			i++
			if len(merged) >= metadataRoutingMaxShardSources {
				break
			}
		}

		if groupPages < 2 || len(merged) == 0 {
			if i == groupStart {
				i++
			}
			continue
		}
		shardRef, ok, err := writeMetadataHistoryRoutingPage(localCtx, dir, groupFrom, groupTo, merged)
		if err != nil {
			cleanupBuilt()
			return nil, false, err
		}
		if ok {
			builtRefs = append(builtRefs, shardRef)
		}
	}

	if len(builtRefs) == 0 {
		return nil, false, nil
	}
	// Hand off pins and creation provenance to any caller-owned
	// pendingOutputScope BEFORE defer releases localCtx's scope so protection
	// overlaps with zero gap.
	handoffPendingOutputsToContext(ctx, dir, localScope, builtRefs...)
	return builtRefs, true, nil
}

func refreshMetadataHistoryRoutingContext(ctx context.Context, dir string, busy bool) (bool, error) {
	// Defer failed-output reclamation BEFORE taking historyReadLeaseGate.TryRLock
	// so cleanup executes AFTER both pending pins and our own shared read lease
	// have been released (avoiding self-blocking tryHistoryRetirement).
	failedCleanup := &deferredFailedOutputCleanup{dir: dir}
	defer failedCleanup.Run()
	maybeDrainSaturatedAbandonedOutputs(dir)

	if !historyReadLeaseGate.TryRLock() {
		return false, nil
	}
	defer historyReadLeaseGate.RUnlock()
	ctx = withDeferredFailedOutputCleanup(ctx, failedCleanup)
	m, err := loadProductionManifestReadOnly(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var (
		count          int
		indexed        bool
		maxCoveredToTx uint64
		maxHistoryTo   uint64
	)
	for _, ref := range m.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting {
			indexed = true
			if ref.ToTxNum > maxCoveredToTx {
				maxCoveredToTx = ref.ToTxNum
			}
		}
		if ref.Kind == SegmentHistory && ref.normalizedDataset() == SegmentDatasetStateDomainChange {
			count++
			if isStateDomainChangeBinarySegmentPath(ref.Path) && ref.ToTxNum > maxHistoryTo {
				maxHistoryTo = ref.ToTxNum
			}
		}
	}
	if count < systemHistoryRoutingMaxNewSources && !indexed {
		return false, nil
	}
	runCoalesce := func() (bool, error) {
		cctx, releaseCoalesce := withPendingOutputScope(ctx, dir)
		coalesceScope := pendingOutputScopeFromContext(cctx)
		defer releaseCoalesce()
		cleanupCreated := func() {
			created := coalesceScope.ReleaseForCleanup()
			failedCleanup.AddCandidates(m, created...)
		}
		coalesced, ok, err := coalesceMetadataHistoryRoutingContext(
			cctx,
			dir,
			m,
			metadataRoutingCoalesceMaxShardsPerPass,
			metadataRoutingCoalesceMaxInputPagesPerPass,
			metadataRoutingCoalesceMaxDuration,
		)
		if err != nil {
			cleanupCreated()
			return false, err
		}
		if !ok {
			return false, nil
		}
		if err := contextError(cctx); err != nil {
			cleanupCreated()
			return false, err
		}
		if _, err := NewAggregator(dir).integrateWithPhysicalCheck(m.VisibleTxStart, m.VisibleTxEnd, coalesced); err != nil {
			if !isManifestPostRenameSyncError(err) {
				cleanupCreated()
			} else {
				releaseCoalesce()
			}
			return false, err
		}
		return true, nil
	}

	metadataRoutingRefreshCursor.Lock()
	start := uint64(0)
	tailStart := uint64(0)
	urgentYield := false
	if metadataRoutingRefreshCursor.dir == dir {
		start = metadataRoutingRefreshCursor.nextTx
		tailStart = metadataRoutingRefreshCursor.tailNextTx
		urgentYield = metadataRoutingRefreshCursor.urgentCoalesceYield
	}
	metadataRoutingRefreshCursor.Unlock()

	tailUncovered := indexed && maxHistoryTo > maxCoveredToTx
	urgentCoalesce := !busy && indexed && tailUncovered && !urgentYield && metadataRoutingMergeableSmallPages(m) >= metadataRoutingCoalesceUrgentExcess
	// Once the tail is caught up (maxCoveredToTx >= maxHistoryTo), preserve the
	// existing order: coalesce fragmented small pages before interior repair.
	// While uncovered tail history exists, build the tail first unless severe
	// small-page fragmentation (>= metadataRoutingCoalesceUrgentExcess mergeable
	// pages) has accumulated, in which case urgent coalescing alternates 1:1
	// with tail catch-up so neither can starve the other.
	if !busy && indexed && (!tailUncovered || urgentCoalesce) {
		built, err := runCoalesce()
		if err != nil {
			return false, err
		}
		if built {
			if urgentCoalesce {
				metadataRoutingRefreshCursor.Lock()
				if metadataRoutingRefreshCursor.dir != dir {
					metadataRoutingRefreshCursor.dir = dir
					metadataRoutingRefreshCursor.nextTx = 0
					metadataRoutingRefreshCursor.tailNextTx = 0
				}
				metadataRoutingRefreshCursor.urgentCoalesceYield = true
				metadataRoutingRefreshCursor.Unlock()
			}
			return true, nil
		}
	}

	next := start
	tailNext := tailStart
	maxNew := metadataRoutingPageSources
	work := smallSystemRoutingWorkLimit{bytes: metadataRoutingBusyMaxBytes, duration: metadataRoutingBusyMaxDuration}
	minTailRows := systemHistoryRoutingMaxNewSources
	if !busy {
		maxNew = metadataRoutingMaxShardSources
		work = smallSystemRoutingWorkLimit{bytes: metadataRoutingIdleMaxBytes, duration: metadataRoutingIdleMaxDuration}
		minTailRows = 0
	}
	ctx, releasePending := withPendingOutputScope(ctx, dir)
	pendingScope := pendingOutputScopeFromContext(ctx)
	defer releasePending()
	cleanupCreated := func() {
		created := pendingScope.ReleaseForCleanup()
		failedCleanup.AddCandidates(m, created...)
	}
	refs, built, tailMode, err := buildMetadataHistoryRoutingPagesWithCursors(ctx, dir, m, maxNew, start, &next, tailStart, &tailNext, work, minTailRows, !busy, false)
	if err == nil {
		metadataRoutingRefreshCursor.Lock()
		if metadataRoutingRefreshCursor.dir != dir {
			metadataRoutingRefreshCursor.dir = dir
			metadataRoutingRefreshCursor.nextTx = 0
			metadataRoutingRefreshCursor.tailNextTx = 0
			metadataRoutingRefreshCursor.urgentCoalesceYield = false
		}
		if urgentYield && !busy {
			metadataRoutingRefreshCursor.urgentCoalesceYield = false
		}
		metadataRoutingRefreshCursor.nextTx = next
		if tailMode && built {
			metadataRoutingRefreshCursor.tailNextTx = 0
			if metadataRoutingRefreshCursor.nextTx > maxCoveredToTx {
				metadataRoutingRefreshCursor.nextTx = 0
			}
		} else {
			metadataRoutingRefreshCursor.tailNextTx = tailNext
		}
		metadataRoutingRefreshCursor.Unlock()
	}
	if err != nil {
		cleanupCreated()
		return false, err
	}
	if !built {
		if !busy && indexed && tailUncovered && !urgentCoalesce {
			return runCoalesce()
		}
		return false, nil
	}
	if err := contextError(ctx); err != nil {
		cleanupCreated()
		return false, err
	}
	if _, err = NewAggregator(dir).integrateWithPhysicalCheck(m.VisibleTxStart, m.VisibleTxEnd, refs); err != nil {
		if !isManifestPostRenameSyncError(err) {
			cleanupCreated()
		} else {
			releasePending()
		}
		return false, err
	}
	return true, nil
}
