// ChainDB composes gtron's hot KV store with an AncientReader so that
// chain accessors (slice 2) can transparently fall through to the freezer
// for blocks below the cutoff. Slice 1 ships the type + a constructor;
// callers still take `ethdb.KeyValueStore` directly until slice 2 migrates
// them.

package rawdb

import (
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// ChainDB is the gtron chain database: a hot Pebble store plus an
// AncientReader fall-through for frozen rows.
//
// Embedding `ethdb.KeyValueStore` means every existing accessor that takes
// `ethdb.KeyValueReader` / `ethdb.KeyValueWriter` keeps working without
// signature changes — the new fall-through is opt-in for accessors that
// migrate in slice 2.
type ChainDB struct {
	ethdb.KeyValueStore
	AncientReader
	chainIndex     ChainIndexReader
	balanceTrace   BalanceTraceReader
	sectionBloom   SectionBloomReader
	eventLog       EventLogReader
	callTraceCold  CallTraceColdReader
	ancientTxInfos *ancientTxInfoCache
}

func (db *ChainDB) Unwrap() ethdb.KeyValueStore { return db.KeyValueStore }

// ChainDBReadView composes an immutable hot KV snapshot with the same ancient
// reader as its live ChainDB. Derived stages use it to scan a stable canonical
// prefix without holding BlockChain.chainmu for the duration of ETL work.
type ChainDBReadView struct {
	reader   ethdb.KeyValueReader
	iteratee ethdb.Iteratee
	AncientReader
}

// NewKeyValueSnapshot forwards the optional hot-store capability, which is
// otherwise hidden by embedding the narrower ethdb.KeyValueStore interface.
// AncientTail returns the effective lowest retained non-genesis block height
// reported by the attached ancient store, or 0 when full history is retained.
func (db *ChainDB) AncientTail() (uint64, error) {
	if db == nil || db.AncientReader == nil {
		return 0, nil
	}
	if tailReader, ok := db.AncientReader.(AncientTailReader); ok {
		return tailReader.Tail()
	}
	return 0, nil
}

func (db *ChainDB) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	if db != nil {
		if factory, ok := db.KeyValueStore.(pointread.KeyValueSnapshotter); ok {
			return factory.NewKeyValueSnapshot()
		}
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (db *ChainDB) IsKeyNotFound(err error) bool {
	if db == nil || db.KeyValueStore == nil || err == nil {
		return false
	}
	if classifier, ok := db.KeyValueStore.(interface{ IsKeyNotFound(error) bool }); ok {
		return classifier.IsKeyNotFound(err)
	}
	return false
}

func (db *ChainDB) GetWithPresence(key []byte) ([]byte, bool, error) {
	if db == nil || db.KeyValueStore == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during get with presence")
	}
	if reader, ok := db.KeyValueStore.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return reader.GetWithPresence(key)
	}
	return readPresentValue(db.KeyValueStore, key, "chain db")
}

// GetPrefixedHash8 forwards fixed-width (prefix || hash) point reads to an
// allocation-free hot store when supported.
func (db *ChainDB) GetPrefixedHash8(prefix []byte, hash [32]byte) (val [8]byte, valLen int, found bool, err error) {
	if db == nil || db.KeyValueStore == nil {
		return val, 0, false, fmt.Errorf("rawdb: nil database during get prefixed hash")
	}
	if fast, ok := db.KeyValueStore.(pointread.PrefixedHash8Reader); ok {
		return fast.GetPrefixedHash8(prefix, hash)
	}
	var keyBuf [64]byte
	var key []byte
	need := len(prefix) + len(hash)
	if need <= len(keyBuf) {
		n := copy(keyBuf[:], prefix)
		copy(keyBuf[n:], hash[:])
		key = keyBuf[:need]
	} else {
		key = make([]byte, need)
		n := copy(key, prefix)
		copy(key[n:], hash[:])
	}
	data, ok, err := db.GetWithPresence(key)
	if err != nil || !ok {
		return val, 0, false, err
	}
	valLen = len(data)
	if valLen == len(val) {
		copy(val[:], data)
	}
	return val, valLen, true, nil
}

// PinChainIndexSinceReader captures a short-lived batch read view of the
// attached cold chain-index sidecar (when supported) for lookups bounded by
// >= minBlock so batch dup prechecks check manifest visibility once per batch
// instead of once per transaction. When all published chain-index segments
// lie strictly below minBlock, implementations release any retirement read
// lease immediately and return a zero-cost empty view.
func (db *ChainDB) PinChainIndexSinceReader(minBlock uint64) (ChainIndexSinceView, error) {
	if db == nil || db.chainIndex == nil {
		return nil, nil
	}
	pinner, ok := db.chainIndex.(ChainIndexSincePinner)
	if !ok {
		return nil, nil
	}
	return pinner.PinChainIndexSinceReader(minBlock)
}

// OpenPointReadSnapshotWithCapacity opens a short-lived MVCC point-read
// snapshot on the underlying hot store when supported. Intentionally named so
// ChainDB does not structurally satisfy pointread.Snapshotter when backed by
// an unsupported in-memory store.
func (db *ChainDB) OpenPointReadSnapshotWithCapacity(cursors int) (pointread.Snapshot, error) {
	if db != nil {
		if factory, ok := db.KeyValueStore.(pointread.CapacitySnapshotter); ok {
			return factory.NewPointReadSnapshotWithCapacity(cursors)
		}
		if factory, ok := db.KeyValueStore.(pointread.Snapshotter); ok {
			return factory.NewPointReadSnapshot()
		}
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (db *ChainDB) SupportsKeyValueSnapshots() bool {
	return db != nil && pointread.SupportsKeyValueSnapshots(db.KeyValueStore)
}

func (db *ChainDBReadView) IsPinnedKeyValueView() bool {
	if db == nil {
		return false
	}
	marker, ok := db.reader.(pointread.PinnedKeyValueView)
	return ok && marker.IsPinnedKeyValueView()
}

// NewChainDBReadView binds one immutable key/value view to an ancient reader.
// source must support both point reads and iterators from the same snapshot.
func NewChainDBReadView(source interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
}, ancient AncientReader) *ChainDBReadView {
	if source == nil {
		return nil
	}
	if ancient == nil {
		ancient = NoopAncient{}
	}
	return &ChainDBReadView{reader: source, iteratee: source, AncientReader: ancient}
}

func (db *ChainDBReadView) Get(key []byte) ([]byte, error) {
	return db.reader.Get(key)
}

func (db *ChainDBReadView) Has(key []byte) (bool, error) {
	return db.reader.Has(key)
}

func (db *ChainDBReadView) NewIterator(prefix, start []byte) ethdb.Iterator {
	return db.iteratee.NewIterator(prefix, start)
}

func hasAncientTransactionIndexForReader(anc AncientReader, blockNum uint64) bool {
	if anc == nil {
		return false
	}
	if exact, ok := anc.(interface{ HasTransactionIndexBlock(uint64) bool }); ok {
		return exact.HasTransactionIndexBlock(blockNum)
	}
	index, ok := anc.(AncientTransactionIndexReader)
	if !ok || blockNum >= index.TransactionIndexCoverage() {
		return false
	}
	return blockNum >= transactionIndexTail(anc)
}

// A failed tail read cannot establish coverage of any block.
func transactionIndexTail(anc AncientReader) uint64 {
	var tail uint64
	if r, ok := anc.(interface{ TransactionIndexTail() uint64 }); ok {
		tail = r.TransactionIndexTail()
	}
	if r, ok := anc.(AncientTailReader); ok {
		bodyTail, err := r.Tail()
		if err != nil {
			return ^uint64(0)
		}
		tail = max(tail, bodyTail)
	}
	return tail
}

func (db *ChainDBReadView) HasAncientTransactionIndex(blockNum uint64) bool {
	if db == nil {
		return false
	}
	return hasAncientTransactionIndexForReader(db.AncientReader, blockNum)
}

func (db *ChainDB) HasAncientTransactionIndex(blockNum uint64) bool {
	if db == nil {
		return false
	}
	return hasAncientTransactionIndexForReader(db.AncientReader, blockNum)
}

// ChainIndexReader is an optional cold lookup sidecar. It is defined in rawdb
// instead of snapshots so the chain accessors can use it without importing the
// snapshot package and creating a package cycle.
type ChainIndexReader interface {
	BlockNumberByHash(hash common.Hash) (uint64, bool, error)
	TransactionBlockNumberByHash(hash common.Hash) (uint64, bool, error)
}

var _ ChainIndexReader = (*ChainDB)(nil)

// ChainIndexTxLookup is the block-local transaction position returned by cold
// chain-index sidecars.
type ChainIndexTxLookup struct {
	BlockNum uint64
	TxIndex  uint32
}

// ChainIndexTxPositionReader is an optional extension for cold chain-index
// sidecars that can resolve a transaction hash to its block-local index, not
// just the containing block number.
type ChainIndexTxPositionReader interface {
	TransactionIndexByHash(hash common.Hash) (ChainIndexTxLookup, bool, error)
}

var _ ChainIndexTxPositionReader = (*ChainDB)(nil)

// BalanceTraceReader is an optional cold trace sidecar. It lets archive APIs
// keep account/balance trace reads working after hot rawdb trace rows are
// pruned, without tying rawdb accessors to the snapshot package.
type BalanceTraceReader interface {
	BlockBalanceTrace(blockNum int64) (*contractpb.BlockBalanceTrace, bool, error)
	AccountTraceAtOrBefore(owner []byte, blockNum int64) (traceBlock int64, balance int64, ok bool, err error)
}

var _ BalanceTraceReader = (*ChainDB)(nil)

// SectionBloomReader is an optional cold section-bloom sidecar. It lets log
// filters keep using section-bloom prefilters after hot `sb-` rows are pruned.
type SectionBloomReader interface {
	SectionBloom(section, bitIndex uint64) ([]byte, bool, error)
}

// SectionBloomBitSetReader is an optional extension for cold section-bloom
// sidecars that can return already-decoded bitsets. Strict log-prefilter reads
// use it to let verified segment readers validate payloads without forcing an
// extra decode after the raw row is returned.
type SectionBloomBitSetReader interface {
	SectionBloomBitSet(section, bitIndex uint64) ([]byte, bool, error)
}

var _ SectionBloomReader = (*ChainDB)(nil)
var _ SectionBloomBitSetReader = (*ChainDB)(nil)

// EventLogFilter is the raw cold-event-log query shape shared by snapshots and
// JSON-RPC. Topics[i] uses nil/empty as wildcard and non-empty as OR values.
type EventLogFilter struct {
	Addresses []common.Address
	Topics    [][]common.Hash
}

// EventLog is a decoded cold TVM log row with enough positional metadata to
// render an eth_getLogs-compatible response without scanning block bodies.
type EventLog struct {
	BlockNum  uint64
	TxIndex   uint64
	LogIndex  uint64
	TxHash    common.Hash
	BlockHash common.Hash
	Address   common.Address
	Log       *corepb.TransactionInfo_Log
}

// EventLogReader is an optional cold event-log sidecar. It lets log queries
// read verified immutable event-log segments after hot TransactionRet rows have
// been pruned or moved to ancient storage.
type EventLogReader interface {
	EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error)
	IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error
}

// FilteredEventLogCoverageReader is an optional extension for cold event-log
// readers with a global lookup sidecar. It allows filtered archive reads to
// verify only the immutable event-log segments that can satisfy the filter.
type FilteredEventLogCoverageReader interface {
	EventLogRangeCoveredForFilter(fromBlock, toBlock uint64, filter EventLogFilter) (bool, error)
}

// CoveredEventLogReader is an optional extension for cold event-log readers
// that can bind coverage verification and iteration to the same underlying
// immutable view.
type CoveredEventLogReader interface {
	IterateCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) (bool, error)
}

// CanonicalEventLogReader is an optional extension for cold event-log readers
// that authenticate every intersecting immutable segment against the local
// canonical solidified/Finish chain before streaming rows. When the reader
// reports segmentAuthenticated=true, IterateAuthenticatedEventLogs can skip
// per-block ancient body decompression while preserving row invariant, filter,
// and monotonic position checks.
type CanonicalEventLogReader interface {
	CoveredEventLogReader
	IterateAuthenticatedCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(row EventLog, segmentAuthenticated bool) (bool, error)) (bool, error)
}

// EventLogPrefixCoverageReader reports the highest contiguous block <= toBlock
// starting from fromBlock covered by immutable cold event-log snapshots.
// Callers use it to execute hybrid cold-prefix + hot-tail log queries across
// the cold snapshot frontier instead of falling back to full hot scans.
type EventLogPrefixCoverageReader interface {
	CoveredEventLogPrefixEnd(fromBlock, toBlock uint64) (coveredEnd uint64, ok bool, err error)
}

var _ EventLogReader = (*ChainDB)(nil)
var _ FilteredEventLogCoverageReader = (*ChainDB)(nil)
var _ CoveredEventLogReader = (*ChainDB)(nil)

// NewChainDB wraps a hot KV store and an ancient reader into a `*ChainDB`.
// `anc` may be `NoopAncient{}` when the freezer is disabled or in tests
// that don't want a freezer on disk.
func NewChainDB(kv ethdb.KeyValueStore, anc AncientReader) *ChainDB {
	if anc == nil {
		anc = NoopAncient{}
	}
	return &ChainDB{
		KeyValueStore:  kv,
		AncientReader:  anc,
		ancientTxInfos: &ancientTxInfoCache{},
	}
}

// CloneWithKeyValueStore returns a ChainDB backed by kv that inherits the
// receiver's ancient store and cold lookup sidecars (chainIndex, balanceTrace,
// sectionBloom, eventLog). The clone gets an isolated ancientTxInfos cache so
// callers that rebind sidecars (for example to a manifest-pinned snapshot
// manager) cannot cross-contaminate cached receipt hydrations.
func (db *ChainDB) CloneWithKeyValueStore(kv ethdb.KeyValueStore) *ChainDB {
	if db == nil {
		return NewChainDB(kv, nil)
	}
	view := NewChainDB(kv, db.AncientReader)
	view.chainIndex = db.chainIndex
	view.balanceTrace = db.balanceTrace
	view.sectionBloom = db.sectionBloom
	view.eventLog = db.eventLog
	view.callTraceCold = db.callTraceCold
	return view
}

// SetChainIndexReader attaches a cold hash lookup sidecar. Passing nil disables
// the sidecar and leaves all reads on the hot KV/freezer paths.
func (db *ChainDB) SetChainIndexReader(reader ChainIndexReader) {
	if db == nil {
		return
	}
	db.chainIndex = reader
}

// BlockHashByNumberStrict returns the hash of the canonical body at number through
// the composed hot/freezer view. Missing bodies return present=false; storage,
// decoding, and block-number errors are preserved for strict stage verifiers.
func (db *ChainDB) BlockHashByNumberStrict(number uint64) (common.Hash, bool, error) {
	return ReadBlockHashByNumberStrict(db, number)
}

var _ BlockHashReaderStrict = (*ChainDB)(nil)

// BlockNumberByHash implements ChainIndexReader over the composed ChainDB view:
// hot rows are preferred and the attached cold sidecar is consulted only on a
// miss.
func (db *ChainDB) BlockNumberByHash(hash common.Hash) (uint64, bool, error) {
	if db == nil {
		return 0, false, fmt.Errorf("rawdb: nil database during read block number")
	}
	return ReadBlockNumberStrict(db, hash)
}

// TransactionBlockNumberByHash implements ChainIndexReader over the composed
// ChainDB view: hot rows are preferred and the attached cold sidecar is
// consulted only on a miss.
func (db *ChainDB) TransactionBlockNumberByHash(hash common.Hash) (uint64, bool, error) {
	if db == nil {
		return 0, false, fmt.Errorf("rawdb: nil database during read transaction index")
	}
	return ReadTransactionIndexStrict(db, hash[:])
}

// TransactionIndexByHash implements ChainIndexTxPositionReader over the
// composed ChainDB view. If only a block-number lookup exists, the block-local
// transaction index is derived from the readable canonical block body.
func (db *ChainDB) TransactionIndexByHash(hash common.Hash) (ChainIndexTxLookup, bool, error) {
	var zero ChainIndexTxLookup
	if db == nil {
		return zero, false, fmt.Errorf("rawdb: nil database during read transaction index")
	}
	txHash := hash[:]
	blockNum, ordinal, hasOrdinal, ok, err := readHotTransactionLocationStrict(db, txHash)
	if err != nil {
		return zero, ok, err
	}
	if ok {
		txIndex, hasReadablePosition, err := transactionIndexInReadableBlockWithHint(db, txHash, blockNum, ordinal, hasOrdinal)
		if err != nil {
			return zero, true, err
		}
		if hasReadablePosition {
			return ChainIndexTxLookup{BlockNum: blockNum, TxIndex: txIndex}, true, nil
		}
	} else {
		if hit, hitOK, err := readAncientTransactionHitStrict(db, txHash); err != nil {
			return zero, false, err
		} else if hitOK {
			if uint64(hit.txIndex) > uint64(^uint32(0)) {
				return zero, true, fmt.Errorf("rawdb: transaction index %d exceeds uint32 for block %d", hit.txIndex, hit.blockNum)
			}
			return ChainIndexTxLookup{BlockNum: hit.blockNum, TxIndex: uint32(hit.txIndex)}, true, nil
		}
		blockNum, ok, err = readColdChainIndexBlockNumberByHash(db, txHash)
		if err != nil || !ok {
			return zero, ok, err
		}
	}
	lookup, hasPosition, err := readColdTransactionIndexByHash(db, txHash)
	if err != nil {
		return zero, false, err
	}
	if hasPosition && lookup.BlockNum == blockNum {
		matchesBlock, err := coldTransactionPositionMatchesReadableBlock(db, txHash, lookup)
		if err != nil {
			return zero, true, err
		}
		if !matchesBlock {
			return zero, true, fmt.Errorf("rawdb: cold transaction index position block %d tx %d does not match transaction %x", lookup.BlockNum, lookup.TxIndex, txHash)
		}
		return lookup, true, nil
	}
	txIndex, hasReadablePosition, err := transactionIndexInReadableBlock(db, txHash, blockNum)
	if err != nil {
		return zero, true, err
	}
	if !hasReadablePosition {
		return zero, false, nil
	}
	return ChainIndexTxLookup{BlockNum: blockNum, TxIndex: txIndex}, true, nil
}

// SetBalanceTraceReader attaches a cold account/balance trace sidecar. Passing
// nil disables the sidecar and leaves trace reads on hot rawdb rows only.
func (db *ChainDB) SetBalanceTraceReader(reader BalanceTraceReader) {
	if db == nil {
		return
	}
	db.balanceTrace = reader
}

// BlockBalanceTrace implements BalanceTraceReader over the composed ChainDB
// view: hot rows are preferred and the attached cold sidecar is consulted only
// on a miss.
func (db *ChainDB) BlockBalanceTrace(blockNum int64) (*contractpb.BlockBalanceTrace, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read block balance trace")
	}
	return readBlockBalanceTraceStrict(db, blockNum)
}

// AccountTraceAtOrBefore implements BalanceTraceReader over the composed ChainDB
// view, choosing the newest hot or cold account trace at or below blockNum.
func (db *ChainDB) AccountTraceAtOrBefore(owner []byte, blockNum int64) (int64, int64, bool, error) {
	if db == nil {
		return 0, 0, false, fmt.Errorf("account trace: nil database")
	}
	return ReadAccountTraceAtOrBefore(db, owner, blockNum)
}

// SetSectionBloomReader attaches a cold section-bloom sidecar. Passing nil
// disables the sidecar and leaves bloom reads on hot rawdb rows only.
func (db *ChainDB) SetSectionBloomReader(reader SectionBloomReader) {
	if db == nil {
		return
	}
	db.sectionBloom = reader
}

// SectionBloom implements SectionBloomReader over the composed ChainDB view:
// hot rows are preferred and the attached cold sidecar is consulted only on a
// miss.
func (db *ChainDB) SectionBloom(section, bitIndex uint64) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read section bloom")
	}
	return ReadSectionBloomStrict(db, section, bitIndex)
}

// SectionBloomBitSet implements SectionBloomBitSetReader over the composed
// ChainDB view, preserving cold sidecar errors for integrity-sensitive
// prefilter and rebuild paths.
func (db *ChainDB) SectionBloomBitSet(section, bitIndex uint64) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read section bloom")
	}
	return ReadSectionBloomBitSetStrict(db, section, bitIndex)
}

// SetEventLogReader attaches a cold event-log sidecar. Passing nil disables the
// sidecar and leaves log queries on block/TransactionRet scan paths.
func (db *ChainDB) SetEventLogReader(reader EventLogReader) {
	if db == nil {
		return
	}
	db.eventLog = reader
	db.ancientTxInfos = &ancientTxInfoCache{}
}

// SetCallTraceColdReader attaches a cold CallTraces (.cti/.ctr) snapshot reader.
func (db *ChainDB) SetCallTraceColdReader(reader CallTraceColdReader) {
	if db == nil {
		return
	}
	db.callTraceCold = reader
}

// CallTraceColdReader returns the attached cold CallTraces reader, if any.
func (db *ChainDB) CallTraceColdReader() CallTraceColdReader {
	if db == nil {
		return nil
	}
	return db.callTraceCold
}

func (db *ChainDB) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if db == nil || db.eventLog == nil {
		return false, nil
	}
	return db.eventLog.EventLogRangeCovered(fromBlock, toBlock)
}

func (db *ChainDB) EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock uint64) (bool, error) {
	if db == nil || db.eventLog == nil {
		return false, nil
	}
	if strict, ok := db.eventLog.(interface {
		EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock uint64) (bool, error)
	}); ok {
		return strict.EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock)
	}
	return db.eventLog.EventLogRangeCovered(fromBlock, toBlock)
}

func (db *ChainDB) EventLogRangeCoveredForFilter(fromBlock, toBlock uint64, filter EventLogFilter) (bool, error) {
	covered, _, err := db.eventLogRangeCoveredForFilter(fromBlock, toBlock, filter)
	return covered, err
}

func (db *ChainDB) eventLogRangeCoveredForFilter(fromBlock, toBlock uint64, filter EventLogFilter) (covered bool, forceFullScan bool, err error) {
	if db == nil || db.eventLog == nil {
		return false, false, nil
	}
	if reader, ok := db.eventLog.(FilteredEventLogCoverageReader); ok {
		filteredCovered, filteredErr := reader.EventLogRangeCoveredForFilter(fromBlock, toBlock, filter)
		if filteredErr == nil && filteredCovered {
			return true, false, nil
		}
		unfilteredCovered, unfilteredErr := db.eventLog.EventLogRangeCovered(fromBlock, toBlock)
		if unfilteredErr != nil {
			return false, false, unfilteredErr
		}
		if unfilteredCovered {
			return true, true, nil
		}
		return false, false, filteredErr
	}
	covered, err = db.eventLog.EventLogRangeCovered(fromBlock, toBlock)
	return covered, false, err
}

func (db *ChainDB) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	if db == nil || db.eventLog == nil {
		return nil
	}
	return db.eventLog.IterateEventLogs(fromBlock, toBlock, filter, fn)
}

func (db *ChainDB) IterateCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) (bool, error) {
	if db == nil || db.eventLog == nil {
		return false, nil
	}
	if reader, ok := db.eventLog.(CoveredEventLogReader); ok {
		return reader.IterateCoveredEventLogs(fromBlock, toBlock, filter, db.coveredEventLogValidator(fromBlock, toBlock, filter, fn))
	}
	covered, forceFullScan, err := db.eventLogRangeCoveredForFilter(fromBlock, toBlock, filter)
	if err != nil || !covered {
		return covered, err
	}
	iterFilter := filter
	if forceFullScan {
		iterFilter = EventLogFilter{}
	}
	return true, db.IterateEventLogs(fromBlock, toBlock, iterFilter, db.coveredEventLogValidator(fromBlock, toBlock, filter, fn))
}

// CoveredEventLogPrefixEnd returns the highest contiguous block in
// [fromBlock, toBlock] covered by the attached cold event-log reader.
// Returns ok=false when no prefix coverage reader is attached or when
// fromBlock itself is not covered.
func (db *ChainDB) CoveredEventLogPrefixEnd(fromBlock, toBlock uint64) (uint64, bool, error) {
	if db == nil || db.eventLog == nil || toBlock < fromBlock {
		return 0, false, nil
	}
	reader, ok := db.eventLog.(EventLogPrefixCoverageReader)
	if !ok {
		return 0, false, nil
	}
	return reader.CoveredEventLogPrefixEnd(fromBlock, toBlock)
}

// EventLogBlockTimestampReader is an optional capability on cold EventLogReader
// implementations whose txHash resolver already parsed the block header and
// cached the immutable (blockNum, blockHash) -> timestampMs mapping.
type EventLogBlockTimestampReader interface {
	LookupEventLogBlockTimestampMs(blockNum uint64, blockHash common.Hash) (int64, bool)
}

// LookupEventLogBlockTimestampMs returns a cached canonical block millisecond
// timestamp previously verified during cold V8 event-log txHash resolution.
func (db *ChainDB) LookupEventLogBlockTimestampMs(blockNum uint64, blockHash common.Hash) (int64, bool) {
	if db == nil || db.eventLog == nil || blockHash == (common.Hash{}) {
		return 0, false
	}
	reader, ok := db.eventLog.(EventLogBlockTimestampReader)
	if !ok {
		return 0, false
	}
	return reader.LookupEventLogBlockTimestampMs(blockNum, blockHash)
}

// IterateAuthenticatedEventLogs streams event logs from a cold CoveredEventLogReader
// while verifying structural row invariants, monotonic position, filter match,
// and canonical chain identity without re-reading full blocks or TransactionInfo
// slices for every matched row. When the attached reader implements
// CanonicalEventLogReader and confirms active segment-level canonical
// authentication for the query's manifest snapshot, per-block ancient body reads
// are skipped; otherwise each distinct block hash is checked against
// ReadBlockHashByNumberStrict.
func (db *ChainDB) IterateAuthenticatedEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) (bool, error) {
	if db == nil || db.eventLog == nil {
		return false, nil
	}
	if reader, ok := db.eventLog.(CanonicalEventLogReader); ok {
		validate := db.authenticatedEventLogRowValidator(fromBlock, toBlock, filter, fn)
		return reader.IterateAuthenticatedCoveredEventLogs(fromBlock, toBlock, filter, validate)
	}
	if reader, ok := db.eventLog.(CoveredEventLogReader); ok {
		validate := db.authenticatedEventLogRowValidator(fromBlock, toBlock, filter, fn)
		return reader.IterateCoveredEventLogs(fromBlock, toBlock, filter, func(row EventLog) (bool, error) {
			return validate(row, false)
		})
	}
	return db.IterateCoveredEventLogs(fromBlock, toBlock, filter, fn)
}

func (db *ChainDB) authenticatedEventLogRowValidator(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) func(EventLog, bool) (bool, error) {
	var (
		last            EventLog
		hasLast         bool
		canonicalHashes = make(map[uint64]common.Hash)
		canonicalExists = make(map[uint64]bool)
	)
	return func(row EventLog, segmentAuthenticated bool) (bool, error) {
		if err := validateCoveredEventLogRow(fromBlock, toBlock, row); err != nil {
			return false, err
		}
		if !coveredEventLogRowMatchesFilter(row, filter) {
			return true, nil
		}
		if db != nil && !segmentAuthenticated {
			canonicalHash, cached := canonicalHashes[row.BlockNum]
			exists := canonicalExists[row.BlockNum]
			if !cached {
				var err error
				canonicalHash, exists, err = ReadBlockHashByNumberStrict(db, row.BlockNum)
				if err != nil {
					return false, fmt.Errorf("rawdb: cold event log row block=%d canonical hash read: %w", row.BlockNum, err)
				}
				canonicalHashes[row.BlockNum] = canonicalHash
				canonicalExists[row.BlockNum] = exists
			}
			if exists && row.BlockHash != canonicalHash {
				return false, fmt.Errorf("rawdb: cold event log row block=%d hash %x does not match canonical hash %x", row.BlockNum, row.BlockHash, canonicalHash)
			}
		}
		if hasLast && compareEventLogPosition(row, last) <= 0 {
			return false, fmt.Errorf(
				"rawdb: cold event log row block=%d tx=%d log=%d is not after previous block=%d tx=%d log=%d",
				row.BlockNum, row.TxIndex, row.LogIndex,
				last.BlockNum, last.TxIndex, last.LogIndex,
			)
		}
		hasLast = true
		last = row
		return fn(row)
	}
}

func (db *ChainDB) coveredEventLogValidator(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) func(EventLog) (bool, error) {
	var (
		last        EventLog
		hasLast     bool
		blocks      = make(map[uint64]*types.Block)
		blockExists = make(map[uint64]bool)
		infos       = make(map[uint64][]*corepb.TransactionInfo)
		infoExists  = make(map[uint64]bool)
	)
	return func(row EventLog) (bool, error) {
		if err := validateCoveredEventLogRow(fromBlock, toBlock, row); err != nil {
			return false, err
		}
		if !coveredEventLogRowMatchesFilter(row, filter) {
			return true, nil
		}
		if err := db.validateCoveredEventLogCanonicalRow(row, blocks, blockExists, infos, infoExists); err != nil {
			return false, err
		}
		if hasLast && compareEventLogPosition(row, last) <= 0 {
			return false, fmt.Errorf(
				"rawdb: cold event log row block=%d tx=%d log=%d is not after previous block=%d tx=%d log=%d",
				row.BlockNum, row.TxIndex, row.LogIndex,
				last.BlockNum, last.TxIndex, last.LogIndex,
			)
		}
		hasLast = true
		last = row
		return fn(row)
	}
}

func coveredEventLogRowMatchesFilter(row EventLog, filter EventLogFilter) bool {
	if len(filter.Addresses) > 0 {
		matched := false
		for _, address := range filter.Addresses {
			if row.Address.AccountID() == address.AccountID() {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	topics := row.Log.GetTopics()
	for pos, candidates := range filter.Topics {
		if len(candidates) == 0 {
			continue
		}
		if pos >= len(topics) {
			return false
		}
		got := common.BytesToHash(topics[pos])
		matched := false
		for _, candidate := range candidates {
			if got == candidate {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func (db *ChainDB) validateCoveredEventLogCanonicalRow(row EventLog, blockCache map[uint64]*types.Block, blockOK map[uint64]bool, infoCache map[uint64][]*corepb.TransactionInfo, infoOK map[uint64]bool) error {
	if db == nil {
		return nil
	}
	block, cached := blockCache[row.BlockNum]
	ok := blockOK[row.BlockNum]
	if !cached {
		var err error
		block, ok, err = ReadBlockStrict(db, row.BlockNum)
		if err != nil {
			return fmt.Errorf("rawdb: cold event log row block=%d canonical block read: %w", row.BlockNum, err)
		}
		blockCache[row.BlockNum] = block
		blockOK[row.BlockNum] = ok
	}
	if !ok {
		return nil
	}
	canonicalHash := types.CanonicalJavaBlockHash(block)
	if row.BlockHash != canonicalHash {
		return fmt.Errorf("rawdb: cold event log row block=%d hash %x does not match canonical hash %x", row.BlockNum, row.BlockHash, canonicalHash)
	}
	txs := block.Transactions()
	if row.TxIndex >= uint64(len(txs)) {
		return fmt.Errorf("rawdb: cold event log row block=%d tx index %d outside canonical transaction count %d", row.BlockNum, row.TxIndex, len(txs))
	}
	tx := txs[int(row.TxIndex)]
	if tx == nil {
		return fmt.Errorf("rawdb: cold event log row block=%d tx index %d is nil in canonical block", row.BlockNum, row.TxIndex)
	}
	canonicalTxHash := types.CanonicalJavaTransactionHash(tx)
	if row.TxHash != canonicalTxHash {
		return fmt.Errorf("rawdb: cold event log row block=%d tx index %d hash %x does not match canonical transaction hash %x", row.BlockNum, row.TxIndex, row.TxHash, canonicalTxHash)
	}
	infos, cached := infoCache[row.BlockNum]
	hasInfos := infoOK[row.BlockNum]
	if !cached {
		var err error
		infos, hasInfos, err = ReadTransactionInfosByBlockStrict(db, row.BlockNum)
		if err != nil {
			return fmt.Errorf("rawdb: cold event log row block=%d canonical transaction infos read: %w", row.BlockNum, err)
		}
		infoCache[row.BlockNum] = infos
		infoOK[row.BlockNum] = hasInfos
	}
	if !hasInfos {
		return nil
	}
	if err := ValidateTransactionInfosForBlock(row.BlockNum, txs, infos, "covered cold event log row"); err != nil {
		if errors.Is(err, ErrIncompleteTransactionInfoCoverage) {
			return nil
		}
		return fmt.Errorf("rawdb: cold event log row block=%d canonical transaction infos: %w", row.BlockNum, err)
	}
	if err := validateCoveredEventLogCanonicalLog(row, infos); err != nil {
		return err
	}
	return nil
}

func validateCoveredEventLogCanonicalLog(row EventLog, infos []*corepb.TransactionInfo) error {
	var canonicalLogIndex uint64
	for txIndex, info := range infos {
		for _, log := range info.GetLog() {
			if log == nil {
				continue
			}
			if canonicalLogIndex != row.LogIndex {
				canonicalLogIndex++
				continue
			}
			if uint64(txIndex) != row.TxIndex {
				return fmt.Errorf("rawdb: cold event log row block=%d log index %d belongs to canonical tx index %d, not row tx index %d", row.BlockNum, row.LogIndex, txIndex, row.TxIndex)
			}
			if !proto.Equal(row.Log, log) {
				return fmt.Errorf("rawdb: cold event log row block=%d tx=%d log=%d payload does not match canonical transaction info log", row.BlockNum, row.TxIndex, row.LogIndex)
			}
			return nil
		}
	}
	return fmt.Errorf("rawdb: cold event log row block=%d log index %d outside canonical log count %d", row.BlockNum, row.LogIndex, canonicalLogIndex)
}

func validateCoveredEventLogRow(fromBlock, toBlock uint64, row EventLog) error {
	if row.BlockNum < fromBlock || row.BlockNum > toBlock {
		return fmt.Errorf("rawdb: cold event log row block %d outside covered range [%d,%d]", row.BlockNum, fromBlock, toBlock)
	}
	if row.Log == nil {
		return fmt.Errorf("rawdb: cold event log row block=%d tx=%d log=%d is nil", row.BlockNum, row.TxIndex, row.LogIndex)
	}
	payloadAddress := common.BytesToAddress(row.Log.GetAddress())
	if row.Address != payloadAddress {
		return fmt.Errorf("rawdb: cold event log row block=%d tx=%d log=%d address %x does not match payload address %x", row.BlockNum, row.TxIndex, row.LogIndex, row.Address, payloadAddress)
	}
	for i, topic := range row.Log.GetTopics() {
		if len(topic) != common.HashLength {
			return fmt.Errorf("rawdb: cold event log row block=%d tx=%d log=%d topic %d length %d, want %d", row.BlockNum, row.TxIndex, row.LogIndex, i, len(topic), common.HashLength)
		}
	}
	return nil
}

func compareEventLogPosition(a, b EventLog) int {
	if a.BlockNum != b.BlockNum {
		if a.BlockNum < b.BlockNum {
			return -1
		}
		return 1
	}
	if a.TxIndex != b.TxIndex {
		if a.TxIndex < b.TxIndex {
			return -1
		}
		return 1
	}
	if a.LogIndex != b.LogIndex {
		if a.LogIndex < b.LogIndex {
			return -1
		}
		return 1
	}
	return 0
}

// freezerReader wraps a `*freezer.Freezer` and translates the freezer's
// package-private "out of bounds" / "unknown table" errors into the public
// `ErrNotInAncient` sentinel that slice-2 accessors will key off.
//
// Slice 3 (the freezing goroutine) needs read+write access; this wrapper
// only implements the read half so it composes naturally into `ChainDB`.
type freezerReader struct {
	f *freezer.Freezer
}

// NewFreezerReader adapts a `*freezer.Freezer` so it satisfies
// `AncientReader`. Out-of-bounds reads surface as `ErrNotInAncient`.
func NewFreezerReader(f *freezer.Freezer) AncientReader {
	if f == nil {
		return NoopAncient{}
	}
	return freezerReader{f: f}
}

func (r freezerReader) Ancient(kind string, number uint64) ([]byte, error) {
	data, err := r.f.Ancient(kind, number)
	if err != nil {
		return nil, translateFreezerErr(err)
	}
	return data, nil
}

// AncientNoCopy returns a borrowed immutable view into a cached V2 frame when
// available (falling back to V1 Retrieve otherwise), translating freezer
// boundary sentinels into ErrNotInAncient. Callers must not mutate the slice.
func (r freezerReader) AncientNoCopy(kind string, number uint64) ([]byte, error) {
	data, err := r.f.AncientNoCopy(kind, number)
	if err != nil {
		return nil, translateFreezerErr(err)
	}
	return data, nil
}

func (r freezerReader) AncientRange(kind string, start, count, maxBytes uint64) ([][]byte, error) {
	out, err := r.f.AncientRange(kind, start, count, maxBytes)
	if err != nil {
		return nil, translateFreezerErr(err)
	}
	return out, nil
}

func (r freezerReader) AncientCount(kind string) (uint64, error) {
	n, err := r.f.AncientCount(kind)
	if err != nil {
		return 0, translateFreezerErr(err)
	}
	return n, nil
}

func (r freezerReader) HasAncient(kind string, number uint64) (bool, error) {
	ok, err := r.f.HasAncient(kind, number)
	if err != nil {
		return false, translateFreezerErr(err)
	}
	return ok, nil
}

func (r freezerReader) Stats() (freezer.Stats, error) {
	return r.f.Stats()
}

func (r freezerReader) Tail() (uint64, error) {
	return r.f.Tail()
}

func (r freezerReader) TransactionIndexTail() uint64 { return r.f.TransactionIndexTail() }

func (r freezerReader) TransactionIndexCandidates(hash [32]byte) ([]uint64, error) {
	return r.f.TransactionIndexCandidates(hash)
}

func (r freezerReader) TransactionIndexCandidatesSince(hash [32]byte, minBlock uint64) ([]uint64, error) {
	return r.f.TransactionIndexCandidatesSince(hash, minBlock)
}

func (r freezerReader) TransactionIndexCoverage() uint64 {
	return r.f.TransactionIndexCoverage()
}

func (r freezerReader) V2Coverage() uint64 {
	return r.f.V2Coverage()
}

// translateFreezerErr maps the freezer package's internal sentinels to
// public `core/rawdb` errors. Unknown errors pass through unchanged.
func translateFreezerErr(err error) error {
	switch {
	case errors.Is(err, freezer.ErrOutOfBounds):
		return ErrNotInAncient
	case errors.Is(err, freezer.ErrUnknownTable):
		return ErrNotInAncient
	default:
		return err
	}
}
