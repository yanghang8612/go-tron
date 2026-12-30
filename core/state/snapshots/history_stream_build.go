package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/maphash"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

// stateDomainChangeHistoryBuildResult keeps build-only accessor details out of
// the public snapshot API while letting tests prove bounded ETL spill behavior.
type stateDomainChangeHistoryBuildResult struct {
	recordETL   etl.Stats
	refs        []SegmentRef
	accessorETL etl.Stats
	keyETL      etl.Stats
}

var (
	errStateDomainChangeHistoryRecordsNotOrdered = errors.New("snapshots: state-domain-change history records are not ordered")
	testAfterHistorySegmentFinalizeHook          func(dir string, ref SegmentRef) error
)

type stateDomainChangeHistoryBlockRange struct {
	from uint64
	to   uint64
}

const (
	historyKeyDictCacheBlocks     = 64
	historyKeyDictTableMaxBytes   = 512 << 20
	historyKeyDictDedupMaxBytes   = 16 << 20
	historyKeyDictDedupMaxEntries = 1 << 16
	historyKeyDictDedupTrialKeys  = 4096
)

type historyKeyDictBlock struct {
	firstKey []byte
	offset   uint64
	length   uint32
	count    uint32
}

// historyKeyDictionary builds a bounded-memory, sorted unique dictionary of
// logical history keys backed by one ETL collector and a flat temp file,
// assigning dense 0..keyCount-1 IDs for direct V7+V13 construction.
type historyKeyDictionary struct {
	keys             *etl.Collector
	file             *os.File
	fileName         string
	blocks           []historyKeyDictBlock
	keyCount         uint32
	keyStats         etl.Stats
	cache            map[int][][]byte
	cacheOrder       []int
	keyScratch       []byte
	keyDedup         map[string]struct{}
	keyDedupBytes    int
	keyDedupTrial    int
	keyDedupHits     int
	keyDedupDisabled bool
	keyTable         []byte
	keyMask          uint64
	keyHashSeed      maphash.Seed
	dictionaryDigest [sha256.Size]byte
}

func newHistoryKeyDictionary(opts etl.Options, dir, base string) (*historyKeyDictionary, error) {
	if opts.TempDir == "" {
		opts.TempDir = filepath.Join(dir, "etl")
	}
	keys, err := etl.NewCollector(opts)
	if err != nil {
		return nil, fmt.Errorf("snapshots: create V7 key ETL: %w", err)
	}
	dictDir := filepath.Dir(filepath.Join(dir, base))
	if err := os.MkdirAll(dictDir, 0o755); err != nil {
		_ = keys.Close()
		return nil, err
	}
	f, name, err := createStateDomainChangeBinaryTempFileInDir(dictDir, filepath.Base(base)+".v7-dictionary")
	if err != nil {
		_ = keys.Close()
		return nil, err
	}
	return &historyKeyDictionary{
		keys:        keys,
		file:        f,
		fileName:    name,
		cache:       make(map[int][][]byte),
		keyHashSeed: maphash.MakeSeed(),
	}, nil
}

func (b *historyKeyDictionary) Close() {
	if b == nil {
		return
	}
	b.keyDedup = nil
	b.keyDedupBytes = 0
	if b.keys != nil {
		_ = b.keys.Close()
	}
	if b.file != nil {
		_ = b.file.Close()
	}
	if b.fileName != "" {
		_ = os.Remove(b.fileName)
	}
}

func (b *historyKeyDictionary) CollectKey(change *rawdb.StateDomainChange) error {
	if b == nil || b.keys == nil || change == nil {
		return errors.New("snapshots: nil V7 key collector/change")
	}
	b.keyScratch = appendStateDomainChangeBinaryAccessorLookupKey(b.keyScratch[:0], change.FlatDomain, change.Owner, change.Generation, change.Domain, change.Key)
	return b.CollectLogicalKey(b.keyScratch)
}

func (b *historyKeyDictionary) CollectLogicalKey(logicalKey []byte) error {
	if b == nil || b.keys == nil || len(logicalKey) == 0 {
		return errors.New("snapshots: nil V7 key collector/logical key")
	}
	if len(logicalKey) > math.MaxUint16 {
		return fmt.Errorf("snapshots: logical key length %d exceeds uint16", len(logicalKey))
	}
	if !b.keyDedupDisabled {
		if _, exists := b.keyDedup[string(logicalKey)]; exists {
			b.observeKeyDedup(true)
			return nil
		}
	}
	if err := b.keys.PutEncoded(len(logicalKey), 0, func(key, _ []byte) {
		copy(key, logicalKey)
	}); err != nil {
		return err
	}
	if b.keyDedupDisabled {
		return nil
	}
	b.observeKeyDedup(false)
	if b.keyDedupDisabled {
		return nil
	}
	if b.keyDedup == nil {
		b.keyDedup = make(map[string]struct{})
	} else if len(b.keyDedup) >= historyKeyDictDedupMaxEntries || len(logicalKey) > historyKeyDictDedupMaxBytes-b.keyDedupBytes {
		clear(b.keyDedup)
		b.keyDedupBytes = 0
	}
	b.keyDedup[string(logicalKey)] = struct{}{}
	b.keyDedupBytes += len(logicalKey)
	return nil
}

func (b *historyKeyDictionary) observeKeyDedup(hit bool) {
	if b.keyDedupTrial >= historyKeyDictDedupTrialKeys {
		return
	}
	b.keyDedupTrial++
	if hit {
		b.keyDedupHits++
	}
	if b.keyDedupTrial == historyKeyDictDedupTrialKeys && b.keyDedupHits*16 < b.keyDedupTrial {
		b.keyDedup = nil
		b.keyDedupBytes = 0
		b.keyDedupDisabled = true
	}
}

type historyKeyDictWriter struct {
	dict     *historyKeyDictionary
	block    [][]byte
	previous []byte
}

func (w *historyKeyDictWriter) Put(key, _ []byte) error {
	if w == nil || w.dict == nil || w.dict.file == nil || len(key) == 0 {
		return errors.New("snapshots: invalid V7 dictionary key")
	}
	if w.previous != nil && bytes.Compare(w.previous, key) >= 0 {
		return errors.New("snapshots: V7 dictionary keys are not strictly ordered")
	}
	if w.dict.keyCount == math.MaxUint32 {
		return errors.New("snapshots: V7 dictionary exceeds uint32 key IDs")
	}
	w.block = append(w.block, append([]byte(nil), key...))
	w.previous = append(w.previous[:0], key...)
	w.dict.keyCount++
	if len(w.block) == stateDomainChangeBinaryAccessorV6BlockKeys {
		return w.flush()
	}
	return nil
}

func (*historyKeyDictWriter) Delete([]byte) error {
	return errors.New("snapshots: V7 dictionary delete")
}

func (w *historyKeyDictWriter) flush() error {
	if len(w.block) == 0 {
		return nil
	}
	off, err := w.dict.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	raw := encodeHistoryKeyDictBlock(w.block)
	if _, err := w.dict.file.Write(raw); err != nil {
		return err
	}
	w.dict.blocks = append(w.dict.blocks, historyKeyDictBlock{
		firstKey: append([]byte(nil), w.block[0]...),
		offset:   uint64(off),
		length:   uint32(len(raw)),
		count:    uint32(len(w.block)),
	})
	w.block = w.block[:0]
	return nil
}

func encodeHistoryKeyDictBlock(keys [][]byte) []byte {
	var raw, previous []byte
	for _, key := range keys {
		prefix := commonPrefixLength(previous, key)
		raw = binary.AppendUvarint(raw, uint64(prefix))
		raw = binary.AppendUvarint(raw, uint64(len(key)-prefix))
		raw = append(raw, key[prefix:]...)
		previous = key
	}
	return raw
}

func decodeHistoryKeyDictBlock(raw []byte, count uint32) ([][]byte, error) {
	reader := bytes.NewReader(raw)
	keys := make([][]byte, 0, count)
	var previous []byte
	for i := uint32(0); i < count; i++ {
		prefix, err := binary.ReadUvarint(reader)
		if err != nil || prefix > uint64(len(previous)) {
			return nil, errors.New("snapshots: invalid V7 dictionary prefix")
		}
		suffix, err := binary.ReadUvarint(reader)
		if err != nil || suffix > uint64(reader.Len()) {
			return nil, errors.New("snapshots: invalid V7 dictionary suffix")
		}
		key := make([]byte, prefix+suffix)
		copy(key, previous[:prefix])
		if _, err := io.ReadFull(reader, key[prefix:]); err != nil {
			return nil, err
		}
		if i > 0 && bytes.Compare(previous, key) >= 0 {
			return nil, errors.New("snapshots: unordered V7 dictionary block")
		}
		keys = append(keys, key)
		previous = key
	}
	if reader.Len() != 0 {
		return nil, errors.New("snapshots: V7 dictionary block trailing bytes")
	}
	return keys, nil
}

func (b *historyKeyDictionary) FinishDictionaryContext(ctx context.Context) error {
	if b == nil || b.keys == nil {
		return errors.New("snapshots: nil V7 dictionary build")
	}
	writer := &historyKeyDictWriter{dict: b}
	stats, err := loadHistoryETLContext(ctx, b.keys, writer)
	if err != nil {
		return err
	}
	if err := writer.flush(); err != nil {
		return err
	}
	if err := b.file.Sync(); err != nil {
		return err
	}
	b.keyStats = stats
	_ = b.keys.Close()
	b.keys = nil
	b.keyDedup = nil
	b.keyDedupBytes = 0
	return b.buildKeyTable(ctx)
}

func (b *historyKeyDictionary) iterateDictionaryKeys(ctx context.Context, fn func(uint32, []byte) error) error {
	for blockIndex := range b.blocks {
		if err := contextError(ctx); err != nil {
			return err
		}
		keys, err := b.dictionaryBlock(blockIndex)
		if err != nil {
			return err
		}
		for i, key := range keys {
			if err := fn(uint32(blockIndex*stateDomainChangeBinaryAccessorV6BlockKeys+i), key); err != nil {
				return err
			}
		}
	}
	return nil
}

func historyKeyDictToken(seed maphash.Seed, key []byte) (token [12]byte) {
	binary.LittleEndian.PutUint64(token[:8], maphash.Bytes(seed, key))
	binary.BigEndian.PutUint32(token[8:], crc32.ChecksumIEEE(key))
	return token
}

func (b *historyKeyDictionary) buildKeyTable(ctx context.Context) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	buckets := uint64(1)
	for buckets*7 < uint64(b.keyCount)*10 {
		buckets <<= 1
	}
	useTable := b.keyCount != 0 && buckets <= uint64(historyKeyDictTableMaxBytes/16)
	if useTable {
		b.keyTable = make([]byte, buckets*16)
		b.keyMask = buckets - 1
	}
	digest := sha256.New()
	var length [4]byte
	err := b.iterateDictionaryKeys(ctx, func(keyID uint32, key []byte) error {
		binary.BigEndian.PutUint32(length[:], uint32(len(key)))
		_, _ = digest.Write(length[:])
		_, _ = digest.Write(key)
		if !useTable {
			return nil
		}
		token := historyKeyDictToken(b.keyHashSeed, key)
		slot := binary.LittleEndian.Uint64(token[:8]) & b.keyMask
		for probes := uint64(0); probes <= b.keyMask; probes++ {
			off := slot * 16
			id := binary.BigEndian.Uint32(b.keyTable[off+12 : off+16])
			if id == 0 {
				copy(b.keyTable[off:off+12], token[:12])
				binary.BigEndian.PutUint32(b.keyTable[off+12:off+16], keyID+1)
				return nil
			}
			if bytes.Equal(b.keyTable[off:off+12], token[:]) {
				return errors.New("snapshots: V7 logical-key fingerprint collision")
			}
			slot = (slot + 1) & b.keyMask
		}
		return errors.New("snapshots: V7 logical-key table is full")
	})
	if err != nil {
		return err
	}
	copy(b.dictionaryDigest[:], digest.Sum(nil))
	return nil
}

func (b *historyKeyDictionary) dictionaryBlock(index int) ([][]byte, error) {
	if keys, ok := b.cache[index]; ok {
		return keys, nil
	}
	if index < 0 || index >= len(b.blocks) {
		return nil, errors.New("snapshots: V7 dictionary block outside range")
	}
	block := b.blocks[index]
	raw := make([]byte, block.length)
	if _, err := b.file.ReadAt(raw, int64(block.offset)); err != nil {
		return nil, err
	}
	keys, err := decodeHistoryKeyDictBlock(raw, block.count)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(keys[0], block.firstKey) {
		return nil, errors.New("snapshots: V7 dictionary first key mismatch")
	}
	if len(b.cacheOrder) >= historyKeyDictCacheBlocks {
		delete(b.cache, b.cacheOrder[0])
		b.cacheOrder = b.cacheOrder[1:]
	}
	b.cache[index] = keys
	b.cacheOrder = append(b.cacheOrder, index)
	return keys, nil
}

func (b *historyKeyDictionary) KeyID(key []byte) (uint32, error) {
	if b == nil {
		return 0, errors.New("snapshots: nil V7 dictionary")
	}
	if len(b.keyTable) != 0 {
		token := historyKeyDictToken(b.keyHashSeed, key)
		slot := binary.LittleEndian.Uint64(token[:8]) & b.keyMask
		for probes := uint64(0); probes <= b.keyMask; probes++ {
			off := slot * 16
			id := binary.BigEndian.Uint32(b.keyTable[off+12 : off+16])
			if id == 0 {
				break
			}
			if bytes.Equal(b.keyTable[off:off+12], token[:]) {
				return id - 1, nil
			}
			slot = (slot + 1) & b.keyMask
		}
		return 0, fmt.Errorf("snapshots: V7 key %x not found in fingerprint table", key)
	}
	if len(b.blocks) == 0 {
		return 0, errors.New("snapshots: empty V7 dictionary")
	}
	blockIndex := sort.Search(len(b.blocks), func(i int) bool { return bytes.Compare(b.blocks[i].firstKey, key) > 0 }) - 1
	if blockIndex < 0 {
		return 0, errors.New("snapshots: V7 key not found")
	}
	keys, err := b.dictionaryBlock(blockIndex)
	if err != nil {
		return 0, err
	}
	within := sort.Search(len(keys), func(i int) bool { return bytes.Compare(keys[i], key) >= 0 })
	if within == len(keys) || !bytes.Equal(keys[within], key) {
		return 0, fmt.Errorf("snapshots: V7 key %x not found", key)
	}
	return uint32(blockIndex*stateDomainChangeBinaryAccessorV6BlockKeys + within), nil
}

// buildStateDomainChangeHistoryBinarySegmentsFromDB writes the production v1.0
// self-indexed key-clustered V7+V13 cold history pair directly from hot DB.
func buildStateDomainChangeHistoryBinarySegmentsFromDB(db ethdb.Iteratee, dir string, ref SegmentRef, cfg DomainCfg, opts etl.Options) (result stateDomainChangeHistoryBuildResult, err error) {
	return buildStateDomainChangeHistoryBinarySegmentsFromDBRange(db, dir, ref, cfg, opts, nil)
}

func buildStateDomainChangeHistoryBinarySegmentsFromDBRange(db ethdb.Iteratee, dir string, ref SegmentRef, cfg DomainCfg, opts etl.Options, blockRange *stateDomainChangeHistoryBlockRange) (result stateDomainChangeHistoryBuildResult, err error) {
	return buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContext(context.Background(), db, dir, ref, cfg, opts, blockRange)
}

func buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContext(ctx context.Context, db ethdb.Iteratee, dir string, ref SegmentRef, cfg DomainCfg, opts etl.Options, blockRange *stateDomainChangeHistoryBlockRange) (result stateDomainChangeHistoryBuildResult, err error) {
	return buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContextExecution(ctx, db, dir, ref, cfg, opts, blockRange, "", 0)
}

func buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContextExecution(ctx context.Context, db ethdb.Iteratee, dir string, ref SegmentRef, cfg DomainCfg, opts etl.Options, blockRange *stateDomainChangeHistoryBlockRange, format string, compressionWorkers int) (result stateDomainChangeHistoryBuildResult, err error) {
	if compressionWorkers != 0 && compressionWorkers != 1 {
		return result, errors.New("snapshots: history compression workers must be 0 or 1")
	}
	switch format {
	case "", "auto", "7":
	default:
		return result, unsupportedLegacyHistorySegmentError(fmt.Sprintf("compression format %q", format))
	}
	if err := contextError(ctx); err != nil {
		return result, err
	}
	// Dictionary, records and tx-range tables must observe one sequence even if
	// an independent hot-history GC removes their shared chunks during the build.
	historyView, releaseHistoryView, viewErr := rawdb.AcquireStateHistoryReadView(db)
	if viewErr != nil {
		return result, viewErr
	}
	defer func() { err = errors.Join(err, releaseHistoryView()) }()
	db = historyView
	if ref.Kind == "" {
		ref.Kind = SegmentHistory
	}
	if ref.Dataset == "" {
		ref.Dataset = SegmentDatasetStateDomainChange
	}
	if ref.AggregationSteps == 0 {
		ref.AggregationSteps = 1
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return result, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return result, err
	}
	if cfg.IterateHotHistoryTxRangeChanges == nil || cfg.IterateHotHistoryTxRanges == nil {
		return result, errors.New("snapshots: missing state-domain history iterators")
	}
	if blockRange != nil && ((cfg.IterateHotHistoryBlockTxChanges == nil && cfg.IterateHotHistoryBlockTxBorrowed == nil) ||
		(cfg.IterateHotHistoryTxRangeBlocks == nil && cfg.IterateHotHistoryTxRangeBorrowed == nil)) {
		return result, errors.New("snapshots: missing bounded state-domain history iterators")
	}
	if opts.TempDir == "" {
		opts.TempDir = filepath.Join(dir, "etl")
	}
	return buildStateDomainChangeHistoryV7DirectFromDBRangeContext(ctx, db, dir, ref, cfg, opts, blockRange)
}

// buildStateDomainChangeHistoryV7DirectFromDBRangeContext streams hot-history
// changes directly into a self-indexed key-clustered V7 (.seg gtkcseg1) + V13
// (.kv gtsdckv1 v13) pair with zero intermediate V6/.idx files.
//
// Caller has already acquired a pinned history read view on db and validated
// ref, cfg, and opts.TempDir.
func buildStateDomainChangeHistoryV7DirectFromDBRangeContext(
	ctx context.Context,
	db ethdb.Iteratee,
	dir string,
	ref SegmentRef,
	cfg DomainCfg,
	opts etl.Options,
	blockRange *stateDomainChangeHistoryBlockRange,
) (result stateDomainChangeHistoryBuildResult, err error) {
	keyDict, err := newHistoryKeyDictionary(opts, dir, ref.Path)
	if err != nil {
		return result, err
	}
	defer keyDict.Close()

	// Pass 1: Collect unique logical keys into bounded sorted dictionary.
	var pass1Seen uint64
	if err := iterateStateDomainChangeHistoryChanges(db, cfg, ref.FromTxNum, ref.ToTxNum, blockRange, func(change *rawdb.StateDomainChange) (bool, error) {
		if pass1Seen&4095 == 0 {
			if err := yieldForForegroundContext(ctx); err != nil {
				return false, err
			}
		}
		pass1Seen++
		if change == nil {
			return false, errors.New("snapshots: nil state-domain-change history key")
		}
		return true, keyDict.CollectKey(change)
	}); err != nil {
		return result, fmt.Errorf("snapshots: collect V7 state-domain history keys: %w", err)
	}
	if err := keyDict.FinishDictionaryContext(ctx); err != nil {
		return result, err
	}
	result.keyETL = keyDict.keyStats

	// Pass 2: Collect records into bounded ETL keyed by fixed 16-byte
	// (keyID:4, txNum:8, txSubSeq:4) while assigning dense 0-based per-tx
	// ordinals in canonical chronological order.
	kcCollector, err := etl.NewCollector(opts)
	if err != nil {
		return result, fmt.Errorf("snapshots: create V7 key-clustered ETL collector: %w", err)
	}
	defer func() {
		if kcCollector != nil {
			_ = kcCollector.Close()
		}
	}()

	var (
		recordCount uint64
		srcHashLo   uint64
		srcHashHi   uint64
		prevTx      uint64
		havePrevTx  bool
		txSubSeq    uint32
		prevChange  *rawdb.StateDomainChange
		keyScratch  []byte
	)
	collectOne := func(collector *etl.Collector, change *rawdb.StateDomainChange, checkOrder bool) error {
		if change == nil {
			return errors.New("snapshots: nil state-domain-change history record")
		}
		if change.TxNum < ref.FromTxNum || change.TxNum > ref.ToTxNum {
			return fmt.Errorf("snapshots: state-domain-change tx %d outside segment range [%d,%d]", change.TxNum, ref.FromTxNum, ref.ToTxNum)
		}
		if !change.PrevExists && len(change.Prev) != 0 {
			return fmt.Errorf("snapshots: state-domain-change tx %d has non-empty Prev with PrevExists=false", change.TxNum)
		}
		if recordCount >= math.MaxUint32 {
			return errors.New("snapshots: V7 state-domain-change history exceeds uint32 record count")
		}
		if checkOrder && prevChange != nil && compareStateDomainChangeForBinary(prevChange, change) > 0 {
			return errStateDomainChangeHistoryRecordsNotOrdered
		}
		if !havePrevTx || change.TxNum != prevTx {
			if havePrevTx && change.TxNum < prevTx {
				return errStateDomainChangeHistoryRecordsNotOrdered
			}
			txSubSeq = 0
			prevTx = change.TxNum
			havePrevTx = true
		} else {
			if txSubSeq == math.MaxUint32 {
				return fmt.Errorf("snapshots: V7 state-domain-change tx %d exceeds uint32 txSubSeq", change.TxNum)
			}
			txSubSeq++
		}
		if checkOrder {
			prevChange = change
		}
		keyScratch = appendStateDomainChangeBinaryAccessorLookupKey(keyScratch[:0], change.FlatDomain, change.Owner, change.Generation, change.Domain, change.Key)
		keyID, err := keyDict.KeyID(keyScratch)
		if err != nil {
			return err
		}
		lo, hi := mixHistoryV7RecordHash(keyID, change.TxNum, txSubSeq, change.PrevExists, change.Prev)
		srcHashLo += lo
		srcHashHi += hi

		if err := collector.PutEncoded(16, 1+len(change.Prev), func(k, v []byte) {
			binary.BigEndian.PutUint32(k[0:4], keyID)
			binary.BigEndian.PutUint64(k[4:12], change.TxNum)
			binary.BigEndian.PutUint32(k[12:16], txSubSeq)
			if change.PrevExists {
				v[0] = 1
			} else {
				v[0] = 0
			}
			copy(v[1:], change.Prev)
		}); err != nil {
			return err
		}
		recordCount++
		return nil
	}

	borrowedStream := blockRange != nil && cfg.IterateHotHistoryBlockTxBorrowed != nil
	streamErr := iterateStateDomainChangeHistoryChanges(db, cfg, ref.FromTxNum, ref.ToTxNum, blockRange, func(change *rawdb.StateDomainChange) (bool, error) {
		if recordCount&4095 == 0 {
			if err := yieldForForegroundContext(ctx); err != nil {
				return false, err
			}
		}
		if err := collectOne(kcCollector, change, !borrowedStream); err != nil {
			return false, err
		}
		return true, nil
	})
	if streamErr != nil && !errors.Is(streamErr, errStateDomainChangeHistoryRecordsNotOrdered) {
		return result, fmt.Errorf("snapshots: stream V7 state-domain-change history records: %w", streamErr)
	}
	if errors.Is(streamErr, errStateDomainChangeHistoryRecordsNotOrdered) {
		// Unordered repair rows: sort chronologically through bounded record
		// ETL first, then feed key-clustered ETL with exact dense per-tx ordinals.
		_ = kcCollector.Close()
		kcCollector = nil

		recordCollector, err := etl.NewCollector(opts)
		if err != nil {
			return result, fmt.Errorf("snapshots: create V7 history fallback record ETL collector: %w", err)
		}
		defer recordCollector.Close()
		expectedRecords, err := collectStateDomainChangeHistoryRecords(db, cfg, ref.FromTxNum, ref.ToTxNum, blockRange, recordCollector)
		if err != nil {
			return result, err
		}

		kcCollector, err = etl.NewCollector(opts)
		if err != nil {
			return result, fmt.Errorf("snapshots: recreate V7 key-clustered ETL collector: %w", err)
		}
		recordCount = 0
		srcHashLo = 0
		srcHashHi = 0
		prevTx = 0
		havePrevTx = false
		txSubSeq = 0
		prevChange = nil

		recordSink := &funcETLWriter{
			put: func(_, value []byte) error {
				change, err := decodeStateDomainChangeRecord(value)
				if err != nil {
					return err
				}
				return collectOne(kcCollector, change, true)
			},
		}
		result.recordETL, err = loadHistoryETLContext(ctx, recordCollector, recordSink)
		if err != nil {
			return result, fmt.Errorf("snapshots: sort fallback V7 state-domain-change history records: %w", err)
		}
		if recordCount != expectedRecords {
			return result, fmt.Errorf("snapshots: V7 fallback sorted %d records, want %d", recordCount, expectedRecords)
		}
	}

	// Pass 3: Stream StateTxRange table + sorted (keyID, txNum, txSubSeq)
	// directly into single-pass streaming V7 + V13 writer.
	baseAbs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(baseAbs), 0o755); err != nil {
		return result, err
	}
	writeTxRanges := func(dst io.Writer) (uint64, error) {
		var written uint64
		var entryRaw [stateDomainChangeBinaryTxRangeSize]byte
		err := iterateStateDomainChangeHistoryTxRanges(db, cfg, ref.FromTxNum, ref.ToTxNum, blockRange, func(row *rawdb.StateTxRange) error {
			if written&1023 == 0 {
				if err := contextError(ctx); err != nil {
					return err
				}
			}
			if err := putStateDomainChangeBinaryTxRangeEntry(&entryRaw, row); err != nil {
				return err
			}
			if _, err := dst.Write(entryRaw[:]); err != nil {
				return err
			}
			written++
			return nil
		})
		return written, err
	}

	digestCopy := keyDict.dictionaryDigest
	writer, err := newHistoryKeyClusteredWriter(ctx, historyKeyClusteredWriterOptions{
		Dir:                  filepath.Dir(baseAbs),
		BaseName:             ".v7-direct-" + filepath.Base(baseAbs),
		FromTxNum:            ref.FromTxNum,
		ToTxNum:              ref.ToTxNum,
		KnownRecordCount:     recordCount,
		KnownKeyCount:        uint64(keyDict.keyCount),
		KnownDictDigest:      &digestCopy,
		UseBetterCompression: ref.AggregationSteps >= 16,
	}, writeTxRanges)
	if err != nil {
		return result, err
	}
	writerFinished := false
	defer func() {
		if !writerFinished {
			writer.Abort()
		}
	}()

	var (
		cachedDictBlock = -1
		cachedDictKeys  [][]byte
		activeKeyID     uint32
		inKey           bool
		emittedKeys     uint64
		emittedRecs     uint64
		etlHashLo       uint64
		etlHashHi       uint64
	)
	dictKeyByID := func(keyID uint32) ([]byte, error) {
		bi := int(keyID / stateDomainChangeBinaryAccessorV6BlockKeys)
		if bi != cachedDictBlock {
			ks, err := keyDict.dictionaryBlock(bi)
			if err != nil {
				return nil, err
			}
			cachedDictBlock = bi
			cachedDictKeys = ks
		}
		within := int(keyID % stateDomainChangeBinaryAccessorV6BlockKeys)
		if within >= len(cachedDictKeys) {
			return nil, errors.New("snapshots: V7 direct build keyID outside dictionary block")
		}
		return cachedDictKeys[within], nil
	}

	etlSink := &funcETLWriter{
		put: func(k, v []byte) error {
			if emittedRecs&4095 == 0 {
				if err := yieldForForegroundContext(ctx); err != nil {
					return err
				}
			} else if emittedRecs&1023 == 0 {
				if err := contextError(ctx); err != nil {
					return err
				}
			}
			if len(k) != 16 || len(v) < 1 {
				return errors.New("snapshots: corrupt V7 direct build ETL entry")
			}
			keyID := binary.BigEndian.Uint32(k[0:4])
			txNum := binary.BigEndian.Uint64(k[4:12])
			subSeq := binary.BigEndian.Uint32(k[12:16])
			prevExists := v[0] == 1
			prev := v[1:]
			if !inKey || keyID != activeKeyID {
				if inKey {
					if keyID <= activeKeyID {
						return fmt.Errorf("snapshots: V7 direct build ETL keyID regressed (%d <= %d)", keyID, activeKeyID)
					}
					if err := writer.EndKey(); err != nil {
						return err
					}
				}
				if uint64(keyID) != emittedKeys || keyID >= keyDict.keyCount {
					return fmt.Errorf("snapshots: V7 direct build ETL keyID %d != dense %d (total %d)", keyID, emittedKeys, keyDict.keyCount)
				}
				keyBytes, err := dictKeyByID(keyID)
				if err != nil {
					return err
				}
				if err := writer.BeginKey(keyBytes); err != nil {
					return err
				}
				activeKeyID = keyID
				emittedKeys++
				inKey = true
			}
			lo, hi := mixHistoryV7RecordHash(keyID, txNum, subSeq, prevExists, prev)
			etlHashLo += lo
			etlHashHi += hi
			emittedRecs++
			return writer.AddRecord(txNum, subSeq, prevExists, prev)
		},
	}
	result.accessorETL, err = loadHistoryETLContext(ctx, kcCollector, etlSink)
	if err != nil {
		return result, fmt.Errorf("snapshots: emit V7 key-clustered history: %w", err)
	}
	if inKey {
		if err := writer.EndKey(); err != nil {
			return result, err
		}
	}
	if emittedKeys != uint64(keyDict.keyCount) || emittedRecs != recordCount || etlHashLo != srcHashLo || etlHashHi != srcHashHi {
		return result, fmt.Errorf("snapshots: V7 direct build parity mismatch (keys=%d/%d recs=%d/%d)",
			emittedKeys, keyDict.keyCount, emittedRecs, recordCount)
	}
	built, err := writer.Finish()
	if err != nil {
		return result, err
	}
	writerFinished = true
	defer func() {
		if built.SegTmpPath != "" {
			_ = os.Remove(built.SegTmpPath)
		}
		if built.AccTmpPath != "" {
			_ = os.Remove(built.AccTmpPath)
		}
	}()

	segRef := ref
	segRef.Size = built.SegSize
	segRef.Checksum = built.SegChecksum
	segRef.Rows = built.RecordCount
	segRef.Path = contentAddressedSnapshotPath(ref.Path, segRef.Checksum)
	if err := validateSegment(segRef, segRef.FromTxNum, segRef.ToTxNum); err != nil {
		return result, err
	}
	accessorRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentAccessor,
		FromTxNum:        ref.FromTxNum,
		ToTxNum:          ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps,
		Path:             stateDomainChangeBinaryAccessorPath(segRef.Path),
		Size:             built.AccSize,
		Checksum:         built.AccChecksum,
		Rows:             built.RecordCount,
		SelfIndexed:      true,
	}
	if err := validateSegment(accessorRef, accessorRef.FromTxNum, accessorRef.ToTxNum); err != nil {
		return result, err
	}

	localPending := newPendingOutputScope(dir)
	endBuild := beginPendingSnapshotBuild(dir)
	published := false
	defer func() {
		endBuild()
		if published {
			localPending.Release()
			return
		}
		created := localPending.ReleaseForCleanup()
		queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, nil, created...)
	}()

	segOutcome, segErr := installImmutableSnapshotFile(dir, segRef.Path, built.SegTmpPath, segRef.Size, segRef.Checksum, localPending)
	if segOutcome.SrcConsumed {
		built.SegTmpPath = ""
	}
	if segErr != nil {
		return result, segErr
	}
	localPending.PinRefs(segRef)
	if hook := testAfterHistorySegmentFinalizeHook; hook != nil {
		if hookErr := hook(dir, segRef); hookErr != nil {
			return result, hookErr
		}
	}

	accOutcome, accErr := installImmutableSnapshotFile(dir, accessorRef.Path, built.AccTmpPath, accessorRef.Size, accessorRef.Checksum, localPending)
	if accOutcome.SrcConsumed {
		built.AccTmpPath = ""
	}
	if accErr != nil {
		return result, accErr
	}
	localPending.PinRefs(accessorRef)
	endBuild()

	if err := validateTrustedBuiltHistorySegment(dir, segRef, built.SegLogical, built.RecordCount, built.TxRangeCount); err != nil {
		return result, fmt.Errorf("snapshots: V7 direct history segment self-check: %w", err)
	}
	if err := checkStateDomainChangeBinaryAccessorLayoutContext(ctx, dir, accessorRef); err != nil {
		return result, fmt.Errorf("snapshots: V13 direct history accessor self-check: %w", err)
	}

	handoffPendingOutputsToContext(ctx, dir, localPending, segRef, accessorRef)
	published = true
	result.refs = []SegmentRef{segRef, accessorRef}
	return result, nil
}

func collectStateDomainChangeHistoryRecords(db ethdb.Iteratee, cfg DomainCfg, fromTxNum, toTxNum uint64, blockRange *stateDomainChangeHistoryBlockRange, collector *etl.Collector) (uint64, error) {
	if collector == nil {
		return 0, errors.New("snapshots: nil state-domain-change history record ETL collector")
	}
	var count uint64
	err := iterateStateDomainChangeHistoryChanges(db, cfg, fromTxNum, toTxNum, blockRange, func(change *rawdb.StateDomainChange) (bool, error) {
		if change == nil {
			return false, errors.New("snapshots: nil state-domain-change history record")
		}
		if change.TxNum < fromTxNum || change.TxNum > toTxNum {
			return false, fmt.Errorf("snapshots: state-domain-change tx %d outside segment range [%d,%d]", change.TxNum, fromTxNum, toTxNum)
		}
		if count == math.MaxUint64 {
			return false, errors.New("snapshots: state-domain-change history record count overflows")
		}
		value, err := encodeStateDomainChangeRecord(change)
		if err != nil {
			return false, err
		}
		if err := collector.PutOwned(stateDomainChangeHistoryRecordETLSortKey(change, count), value); err != nil {
			return false, err
		}
		count++
		return true, nil
	})
	return count, err
}

func iterateStateDomainChangeHistoryTxRanges(db ethdb.Iteratee, cfg DomainCfg, fromTxNum, toTxNum uint64, blockRange *stateDomainChangeHistoryBlockRange, fn func(*rawdb.StateTxRange) error) error {
	var (
		previousBlock, previousEnd uint64
		havePrevious               bool
	)
	return iterateStateDomainChangeHistorySourceTxRanges(db, cfg, blockRange, func(row *rawdb.StateTxRange) (bool, error) {
		if row == nil {
			return false, errors.New("snapshots: nil state-domain-change tx range")
		}
		if row.EndTxNum < row.BeginTxNum {
			return false, fmt.Errorf("snapshots: state tx range for block %d is inverted", row.BlockNum)
		}
		if row.EndTxNum < fromTxNum || row.BeginTxNum > toTxNum {
			return true, nil
		}
		if havePrevious && (row.BlockNum <= previousBlock || row.BeginTxNum <= previousEnd) {
			return false, fmt.Errorf("snapshots: state-domain-change tx ranges are not ordered at block %d", row.BlockNum)
		}
		if err := fn(row); err != nil {
			return false, err
		}
		previousBlock, previousEnd = row.BlockNum, row.EndTxNum
		havePrevious = true
		return true, nil
	})
}

func iterateStateDomainChangeHistoryChanges(db ethdb.Iteratee, cfg DomainCfg, fromTxNum, toTxNum uint64, blockRange *stateDomainChangeHistoryBlockRange, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if blockRange == nil {
		return cfg.IterateHotHistoryTxRangeChanges(db, fromTxNum, toTxNum, fn)
	}
	if cfg.IterateHotHistoryBlockTxChanges == nil && cfg.IterateHotHistoryBlockTxBorrowed == nil {
		return errors.New("snapshots: missing bounded state-domain history change iterator")
	}
	if cfg.IterateHotHistoryBlockTxBorrowed != nil {
		return cfg.IterateHotHistoryBlockTxBorrowed(db, blockRange.from, blockRange.to, fromTxNum, toTxNum, fn)
	}
	return cfg.IterateHotHistoryBlockTxChanges(db, blockRange.from, blockRange.to, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeHistorySourceTxRanges(db ethdb.Iteratee, cfg DomainCfg, blockRange *stateDomainChangeHistoryBlockRange, fn func(*rawdb.StateTxRange) (bool, error)) error {
	if blockRange == nil {
		return cfg.IterateHotHistoryTxRanges(db, fn)
	}
	if cfg.IterateHotHistoryTxRangeBlocks == nil && cfg.IterateHotHistoryTxRangeBorrowed == nil {
		return errors.New("snapshots: missing bounded state-domain history tx-range iterator")
	}
	if cfg.IterateHotHistoryTxRangeBorrowed != nil {
		return cfg.IterateHotHistoryTxRangeBorrowed(db, blockRange.from, blockRange.to, fn)
	}
	return cfg.IterateHotHistoryTxRangeBlocks(db, blockRange.from, blockRange.to, fn)
}

func stateDomainChangeHistoryRecordETLSortKey(change *rawdb.StateDomainChange, ordinal uint64) []byte {
	out := make([]byte, 0, 128+len(change.Key)+len(change.Prev)+len(change.Next))
	var fixed [8]byte
	appendUint64 := func(value uint64) {
		binary.BigEndian.PutUint64(fixed[:], value)
		out = append(out, fixed[:]...)
	}
	appendUint16 := func(value uint16) {
		var raw [2]byte
		binary.BigEndian.PutUint16(raw[:], value)
		out = append(out, raw[:]...)
	}
	appendBytes := func(value []byte) {
		for _, b := range value {
			if b == 0 {
				out = append(out, 0, 0xff)
				continue
			}
			out = append(out, b)
		}
		out = append(out, 0, 0)
	}
	appendUint64(change.TxNum)
	appendUint64(change.Seq)
	appendUint64(change.BlockNum)
	out = append(out, change.BlockHash[:]...)
	out = append(out, byte(change.FlatDomain))
	out = append(out, change.Owner[:]...)
	appendUint64(change.Generation)
	appendUint16(uint16(change.Domain))
	appendBytes(change.Key)
	if change.PrevExists {
		out = append(out, 1)
	} else {
		out = append(out, 0)
	}
	appendBytes(change.Prev)
	if change.NextExists {
		out = append(out, 1)
	} else {
		out = append(out, 0)
	}
	appendBytes(change.Next)
	appendUint64(ordinal)
	return out
}
