package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

var (
	ErrIncompleteTransactionInfoCoverage   = errors.New("rawdb: incomplete transaction info coverage")
	ErrTransactionLookupRebuildInterrupted = errors.New("rawdb: transaction lookup rebuild interrupted")
	ErrStateHistoryIndexRebuildInterrupted = errors.New("rawdb: state history index rebuild interrupted")
)

type RebuildTransactionDerivedIndexesResult struct {
	FromBlock           uint64
	ToBlock             uint64
	BlocksScanned       uint64
	TransactionsIndexed uint64
	BlocksWithTxInfo    uint64
	// TransactionInfosIndexed counts receipt entries validated and published in
	// per-block TransactionRet rows. It does not imply ti-<txid> rows were
	// materialized; receipt-by-ID resolves through tx- plus tib-.
	TransactionInfosIndexed uint64
	ETL                     etl.Stats
}

// RebuildTransactionLookupResult describes one transaction hash lookup rebuild
// pass. Unlike RebuildTransactionDerivedIndexesFromBlocks it deliberately does
// not touch transaction receipts or per-block receipt rows: those are produced
// on the canonical execution path and are not a prerequisite for tx lookup.
type RebuildTransactionLookupResult struct {
	FromBlock            uint64
	ToBlock              uint64
	ToBlockHash          common.Hash
	BlocksScanned        uint64
	AncientBlocksScanned uint64
	HotBlocksScanned     uint64
	TransactionsIndexed  uint64
	ETL                  etl.Stats
}

// RebuildStateHistoryIndexResult describes one posting-256 pass over
// authoritative temporal changesets. ChangesScanned counts journal rows;
// PostingRows counts immutable frames after latest-key/block deduplication.
type RebuildStateHistoryIndexResult struct {
	FromBlock      uint64
	ToBlock        uint64
	BlocksScanned  uint64
	ChangesScanned uint64
	DirectoryRows  uint64
	PostingRows    uint64
	ETL            etl.Stats
}

type RebuildSectionBloomsResult struct {
	FromBlock                  uint64
	ToBlock                    uint64
	BlocksScanned              uint64
	BlocksWithTransactionInfos uint64
	BlocksWithLogs             uint64
	LogEntriesIndexed          uint64
	BloomItemsIndexed          uint64
	BloomBitsIndexed           uint64
	SectionBloomRows           uint64
	ETL                        etl.Stats
}

type RebuildAccountTracesResult struct {
	FromBlock              uint64
	ToBlock                uint64
	BlocksScanned          uint64
	BlocksWithBalanceTrace uint64
	TransactionsScanned    uint64
	OperationsApplied      uint64
	AccountTraceRows       uint64
	ETL                    etl.Stats
}

type BalanceTraceCoverageIssue struct {
	BlockNum uint64
	Kind     string
	Detail   string
}

type AuditBlockBalanceTraceCoverageResult struct {
	FromBlock                   uint64
	ToBlock                     uint64
	BlocksScanned               uint64
	BlocksWithBalanceTrace      uint64
	BlocksWithEmptyTxTrace      uint64
	MissingBlockBalanceTrace    uint64
	MissingAccountTrace         uint64
	MismatchedBlockBalanceTrace uint64
	Issues                      []BalanceTraceCoverageIssue
}

func (r *AuditBlockBalanceTraceCoverageResult) Complete() bool {
	return r != nil && r.MissingBlockBalanceTrace == 0 && r.MissingAccountTrace == 0 && r.MismatchedBlockBalanceTrace == 0
}

type accountTraceRebuildReader interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
}

// RebuildTransactionDerivedIndexesFromBlocks rebuilds transaction lookup/info
// rows from retained canonical blocks plus existing per-block TransactionRet
// rows. It is intended for offline repair/backfill paths, not the per-block
// consensus execution hot path.
func RebuildTransactionDerivedIndexesFromBlocks(chain *ChainDB, writer ethdb.KeyValueWriter, fromBlock, toBlock uint64, opts etl.Options) (*RebuildTransactionDerivedIndexesResult, error) {
	if chain == nil {
		return nil, errors.New("rawdb: nil chain db")
	}
	if writer == nil {
		return nil, errors.New("rawdb: nil derived index writer")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("rawdb: inverted transaction derived index rebuild range [%d,%d]", fromBlock, toBlock)
	}
	collector, err := NewDerivedIndexCollector(opts)
	if err != nil {
		return nil, err
	}
	defer collector.Close()

	result := &RebuildTransactionDerivedIndexesResult{
		FromBlock: fromBlock,
		ToBlock:   toBlock,
	}
	for blockNum := fromBlock; ; blockNum++ {
		block, ok, err := ReadBlockStrict(chain, blockNum)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("rawdb: missing block %d during transaction derived index rebuild", blockNum)
		}
		result.BlocksScanned++
		count, err := collectBlockTransactionIndices(collector, block)
		if err != nil {
			return nil, err
		}
		result.TransactionsIndexed += count
		infos, hasInfos, err := ReadTransactionInfosByBlockStrict(chain, blockNum)
		if err != nil {
			return nil, err
		}
		if hasInfos {
			if err := ValidateTransactionInfosForBlock(blockNum, block.Transactions(), infos, "transaction derived index rebuild"); err != nil {
				return nil, err
			}
			if err := collector.PutCompactTransactionInfosByBlock(blockNum, infos); err != nil {
				return nil, err
			}
			for _, info := range infos {
				if err := collector.DeleteTransactionInfo(info.Id); err != nil {
					return nil, err
				}
			}
			result.BlocksWithTxInfo++
			// Keep the one authoritative TransactionRet payload by block. Receipt
			// reads resolve an individual transaction through tx- plus tib-, so
			// rebuilding another full ti- protobuf for every transaction would
			// only reintroduce the duplicate canonical write removed from sync. A
			// legacy ti- row is removed only after this verified coverage exists;
			// without it, that row may be the sole recoverable receipt payload.
			result.TransactionInfosIndexed += uint64(len(infos))
		}
		if blockNum == toBlock {
			break
		}
	}
	stats, err := collector.Load(writer)
	if err != nil {
		return nil, err
	}
	result.ETL = stats
	return result, nil
}

// TransactionLookupBlockReader is the stable hot/ancient read view consumed by
// the recoverable TxLookup stage.
type TransactionLookupBlockReader interface {
	ethdb.KeyValueReader
	ethdb.Iteratee
	AncientReader
	HasAncientTransactionIndex(blockNum uint64) bool
}

// CollectedTransactionLookup is a sorted, not-yet-published TxLookup rebuild.
// Snapshot-based callers collect outside their canonical-chain lock, validate
// the branch after reacquiring it, then load and advance the stage watermark
// under that lock so an orphan branch cannot leak visible tx-* rows.
type CollectedTransactionLookup struct {
	Result    *RebuildTransactionLookupResult
	collector *DerivedIndexCollector
}

func (c *CollectedTransactionLookup) Close() error {
	if c == nil || c.collector == nil {
		return nil
	}
	return c.collector.Close()
}

func (c *CollectedTransactionLookup) LoadInterruptible(writer ethdb.KeyValueWriter, interrupted func() bool) error {
	return c.LoadInterruptibleFiltered(writer, nil, interrupted)
}

func (c *CollectedTransactionLookup) LoadInterruptibleFiltered(writer ethdb.KeyValueWriter, skipBlock func(blockNum uint64) bool, interrupted func() bool) error {
	if c == nil || c.collector == nil || c.Result == nil {
		return errors.New("rawdb: nil collected transaction lookup")
	}
	if writer == nil {
		return errors.New("rawdb: nil transaction lookup writer")
	}
	target := writer
	if skipBlock != nil {
		target = &filteredTxLookupWriter{base: writer, skipBlock: skipBlock}
	}
	stats, err := c.collector.LoadInterruptible(target, interrupted)
	if err != nil {
		if errors.Is(err, etl.ErrLoadInterrupted) {
			return ErrTransactionLookupRebuildInterrupted
		}
		return err
	}
	c.Result.ETL = stats
	return nil
}

type filteredTxLookupWriter struct {
	base      ethdb.KeyValueWriter
	skipBlock func(uint64) bool
}

func (w *filteredTxLookupWriter) shouldSkip(value []byte) bool {
	if w.skipBlock == nil || len(value) != 8 {
		return false
	}
	loc := binary.BigEndian.Uint64(value)
	return w.skipBlock(transactionIndexLocationBlock(loc))
}

func (w *filteredTxLookupWriter) Put(key, value []byte) error {
	if w.shouldSkip(value) {
		return nil
	}
	return w.base.Put(key, value)
}

func (w *filteredTxLookupWriter) Delete(key []byte) error {
	return w.base.Delete(key)
}

func (w *filteredTxLookupWriter) NewBatch() ethdb.Batch {
	if batcher, ok := w.base.(ethdb.Batcher); ok {
		return &filteredTxLookupBatch{Batch: batcher.NewBatch(), skipBlock: w.skipBlock}
	}
	return nil
}

func (w *filteredTxLookupWriter) NewBatchWithSize(size int) ethdb.Batch {
	if batcher, ok := w.base.(ethdb.Batcher); ok {
		return &filteredTxLookupBatch{Batch: batcher.NewBatchWithSize(size), skipBlock: w.skipBlock}
	}
	return nil
}

type filteredTxLookupBatch struct {
	ethdb.Batch
	skipBlock func(uint64) bool
}

func (b *filteredTxLookupBatch) Put(key, value []byte) error {
	if b.skipBlock != nil && len(value) == 8 {
		loc := binary.BigEndian.Uint64(value)
		if b.skipBlock(transactionIndexLocationBlock(loc)) {
			return nil
		}
	}
	return b.Batch.Put(key, value)
}

func (b *filteredTxLookupBatch) Replay(w ethdb.KeyValueWriter) error {
	return b.Batch.Replay(w)
}

// RebuildTransactionLookupFromBlocks rebuilds only tx-hash to block-number
// rows from retained canonical block bodies. It is the recoverable TxLookup
// stage payload used after bulk sync; keeping it independent lets execution
// avoid unordered tx- writes without delaying receipt availability.
func RebuildTransactionLookupFromBlocks(chain TransactionLookupBlockReader, writer ethdb.KeyValueWriter, fromBlock, toBlock uint64, opts etl.Options) (*RebuildTransactionLookupResult, error) {
	return RebuildTransactionLookupFromBlocksInterruptible(chain, writer, fromBlock, toBlock, opts, nil)
}

// RebuildTransactionLookupFromBlocksInterruptible rebuilds tx-hash lookup
// rows while allowing a sync-service shutdown to abandon an unpublished ETL
// pass. Ancient bodies are fetched in bounded chunks and hot Pebble
// bodies are consumed by a single prefix iterator; this avoids the Has+Get
// random-point-read pair previously issued for every block.
func RebuildTransactionLookupFromBlocksInterruptible(chain TransactionLookupBlockReader, writer ethdb.KeyValueWriter, fromBlock, toBlock uint64, opts etl.Options, interrupted func() bool) (*RebuildTransactionLookupResult, error) {
	if chain == nil {
		return nil, errors.New("rawdb: nil chain db")
	}
	if writer == nil {
		return nil, errors.New("rawdb: nil transaction lookup writer")
	}
	collected, err := CollectTransactionLookupFromBlocksInterruptible(chain, fromBlock, toBlock, opts, interrupted)
	if err != nil {
		return nil, err
	}
	defer collected.Close()
	if err := collected.LoadInterruptible(writer, interrupted); err != nil {
		return nil, err
	}
	return collected.Result, nil
}

// CollectTransactionLookupFromBlocksInterruptible scans and sorts one stable
// body range without making any derived rows visible.
func CollectTransactionLookupFromBlocksInterruptible(chain TransactionLookupBlockReader, fromBlock, toBlock uint64, opts etl.Options, interrupted func() bool) (*CollectedTransactionLookup, error) {
	if chain == nil {
		return nil, errors.New("rawdb: nil chain db")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("rawdb: inverted transaction lookup rebuild range [%d,%d]", fromBlock, toBlock)
	}
	collector, err := NewDerivedIndexCollector(opts)
	if err != nil {
		return nil, err
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			collector.Close()
		}
	}()

	result := &RebuildTransactionLookupResult{FromBlock: fromBlock, ToBlock: toBlock}
	consume := func(blockNum uint64, encoded []byte, ancient bool) error {
		if interrupted != nil && interrupted() {
			return ErrTransactionLookupRebuildInterrupted
		}
		covered := chain.HasAncientTransactionIndex(blockNum)
		var block *types.Block
		var gotNum uint64
		var gotHash common.Hash
		var err error
		if covered {
			gotNum, gotHash, err = types.ExtractBlockWireHeader(context.Background(), encoded)
		} else {
			// Wire identity alone omits the original hash of noncanonical transactions.
			block, err = types.UnmarshalBlockBorrowed(encoded)
			if err == nil {
				gotNum = block.Number()
				if blockNum == toBlock {
					gotHash = types.CanonicalJavaBlockHash(block)
				}
			}
		}
		if err != nil {
			return fmt.Errorf("rawdb: block %d decode: %w", blockNum, err)
		}
		if gotNum != blockNum {
			return fmt.Errorf("rawdb: block row %d contains block number %d", blockNum, gotNum)
		}
		result.BlocksScanned++
		if blockNum == toBlock {
			result.ToBlockHash = gotHash
		}
		if ancient {
			result.AncientBlocksScanned++
		} else {
			result.HotBlocksScanned++
		}
		if covered {
			return nil
		}
		count, err := collectBlockTransactionIndices(collector, block)
		result.TransactionsIndexed += count
		return err
	}
	if err := iterateTransactionLookupBlockRange(chain, fromBlock, toBlock, interrupted, consume); err != nil {
		return nil, err
	}
	if interrupted != nil && interrupted() {
		return nil, ErrTransactionLookupRebuildInterrupted
	}
	closeOnError = false
	return &CollectedTransactionLookup{Result: result, collector: collector}, nil
}

// RebuildStateHistoryIndexInterruptible collects hash -> block postings and a
// logical-key directory from canonical temporal changesets, then loads them in
// physical key order. expectedHash binds every StateTxRange source row to the canonical
// branch before its derived rows are published. A failed or interrupted pass
// leaves the stage watermark to the caller; partially loaded puts are
// idempotently overwritten by the next pass. Keep the source scans range-based:
// per-block iterators repeatedly rebuild block-buffer snapshot overlays while
// catching up, turning this stage into the dominant early-sync CPU cost.
func RebuildStateHistoryIndexInterruptible(source StateKVHistoryReader, writer ethdb.KeyValueWriter, fromBlock, toBlock uint64, opts etl.Options, expectedHash func(uint64) (common.Hash, bool, error), interrupted func() bool) (*RebuildStateHistoryIndexResult, error) {
	if source == nil {
		return nil, errors.New("rawdb: nil state history source")
	}
	if writer == nil {
		return nil, errors.New("rawdb: nil state history index writer")
	}
	if expectedHash == nil {
		return nil, errors.New("rawdb: nil canonical hash reader")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("rawdb: inverted state history index range [%d,%d]", fromBlock, toBlock)
	}
	blockCount := toBlock - fromBlock + 1
	if blockCount == 0 || blockCount > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("rawdb: state history index range [%d,%d] is too large", fromBlock, toBlock)
	}
	blockHashes := make([]common.Hash, int(blockCount))
	result := &RebuildStateHistoryIndexResult{FromBlock: fromBlock, ToBlock: toBlock}
	if err := IterateStateTxRangesByBlockRangeBorrowed(source, fromBlock, toBlock, func(txRange *StateTxRange) (bool, error) {
		if interrupted != nil && interrupted() {
			return false, ErrStateHistoryIndexRebuildInterrupted
		}
		expectedBlock := fromBlock + result.BlocksScanned
		if txRange.BlockNum != expectedBlock {
			if txRange.BlockNum > expectedBlock {
				return false, fmt.Errorf("rawdb: missing state tx range %d during history index rebuild", expectedBlock)
			}
			return false, fmt.Errorf("rawdb: state tx ranges are not ordered at block %d during history index rebuild", txRange.BlockNum)
		}
		canonicalHash, ok, err := expectedHash(txRange.BlockNum)
		if err != nil {
			return false, fmt.Errorf("rawdb: read canonical hash %d during history index rebuild: %w", txRange.BlockNum, err)
		}
		if !ok {
			return false, fmt.Errorf("rawdb: missing canonical hash %d during history index rebuild", txRange.BlockNum)
		}
		if txRange.BlockHash != canonicalHash {
			return false, fmt.Errorf("rawdb: state tx range %d canonical mismatch: row block=%d hash=%x canonical=%x", txRange.BlockNum, txRange.BlockNum, txRange.BlockHash, canonicalHash)
		}
		blockHashes[result.BlocksScanned] = txRange.BlockHash
		result.BlocksScanned++
		return true, nil
	}); err != nil {
		return nil, err
	}
	if result.BlocksScanned != blockCount {
		return nil, fmt.Errorf("rawdb: missing state tx range %d during history index rebuild", fromBlock+result.BlocksScanned)
	}
	collector, err := newStateChangePostingCollector(fromBlock, toBlock, opts)
	if err != nil {
		return nil, err
	}
	defer func() { collector.Close() }()
	collect := func(change *StateDomainChange) (bool, error) {
		if interrupted != nil && interrupted() {
			return false, ErrStateHistoryIndexRebuildInterrupted
		}
		if change.BlockNum < fromBlock || change.BlockNum > toBlock {
			return false, fmt.Errorf("rawdb: state domain change block %d outside history index rebuild range [%d,%d]", change.BlockNum, fromBlock, toBlock)
		}
		change.BlockHash = blockHashes[change.BlockNum-fromBlock]
		if err := collector.Collect(change); err != nil {
			return false, err
		}
		result.ChangesScanned++
		return true, nil
	}
	// Fresh databases contain one block pack per block. Borrowing those rows
	// avoids reflection decode and per-field ownership for this derived-index
	// build. A transition database may still contain standalone/repair rows;
	// discard all partial ETL state before replaying the owning logical view so
	// shadowed packed rows can never leak into the rebuilt index.
	err = IterateStateDomainChangesByBlockTxRangeBorrowed(source, fromBlock, toBlock, 0, ^uint64(0), collect)
	if errors.Is(err, ErrStateDomainChangeBorrowedLegacyRows) {
		collector.Close()
		collector, err = newStateChangePostingCollector(fromBlock, toBlock, opts)
		if err != nil {
			return nil, err
		}
		result.ChangesScanned = 0
		err = IterateStateDomainChangesByBlockRange(source, fromBlock, toBlock, collect)
	}
	if err != nil {
		return nil, err
	}
	if interrupted != nil && interrupted() {
		return nil, ErrStateHistoryIndexRebuildInterrupted
	}
	build, err := collector.Load(writer, interrupted)
	if err != nil {
		return nil, err
	}
	result.DirectoryRows = build.DirectoryRows
	result.PostingRows = build.PostingRows
	result.ETL = build.ETL
	return result, nil
}

func collectBlockTransactionIndices(collector *DerivedIndexCollector, block *types.Block) (uint64, error) {
	var err error
	count := visitTransactionIndexHashes(block.Transactions(), func(hash common.Hash) {
		if err == nil {
			err = collector.PutTransactionIndex(hash[:], block.Number())
		}
	})
	return uint64(count), err
}

func iterateTransactionLookupBlockRange(chain TransactionLookupBlockReader, fromBlock, toBlock uint64, interrupted func() bool, consume func(uint64, []byte, bool) error) error {
	next := fromBlock
	for {
		if interrupted != nil && interrupted() {
			return ErrTransactionLookupRebuildInterrupted
		}
		hasAncient, err := chain.HasAncient(ancientBlocks, next)
		if err != nil {
			return fmt.Errorf("rawdb: check ancient block %d: %w", next, err)
		}
		if !hasAncient {
			break
		}
		count := min(toBlock-next, 1023) + 1
		rows, rangeErr := chain.AncientRange(ancientBlocks, next, count, 16<<20)
		if rangeErr != nil {
			return fmt.Errorf("rawdb: read ancient block range [%d,%d]: %w", next, toBlock, rangeErr)
		}
		if len(rows) == 0 || uint64(len(rows)) > count {
			return fmt.Errorf("rawdb: invalid ancient range length %d at block %d", len(rows), next)
		}
		for _, encoded := range rows {
			if len(encoded) == 0 {
				return fmt.Errorf("rawdb: empty ancient block %d during transaction lookup rebuild", next)
			}
			if err := consume(next, encoded, true); err != nil {
				return err
			}
			if next == toBlock {
				return nil
			}
			next++
		}
	}

	var seek [8]byte
	binary.BigEndian.PutUint64(seek[:], next)
	it := chain.NewIterator(blockPrefix, seek[:])
	defer it.Release()
	for expected := next; ; expected++ {
		if !it.Next() {
			if err := it.Error(); err != nil {
				return fmt.Errorf("rawdb: iterate block %d during transaction lookup rebuild: %w", expected, err)
			}
			return fmt.Errorf("rawdb: missing block %d during transaction lookup rebuild", expected)
		}
		key := it.Key()
		if len(key) != len(blockPrefix)+8 {
			return fmt.Errorf("rawdb: malformed block key %x during transaction lookup rebuild", key)
		}
		blockNum := binary.BigEndian.Uint64(key[len(blockPrefix):])
		if blockNum != expected {
			return fmt.Errorf("rawdb: missing block %d during transaction lookup rebuild (next %d)", expected, blockNum)
		}
		if err := consume(blockNum, it.Value(), false); err != nil {
			return err
		}
		if expected == toBlock {
			return nil
		}
	}
}

// RebuildAccountTracesFromBlockBalanceTraces rebuilds AccountTrace rows from
// retained BlockBalanceTrace operation diffs. It does not synthesize missing
// BlockBalanceTrace rows; callers that do not have them must re-execute blocks
// with history-balance capture enabled.
func RebuildAccountTracesFromBlockBalanceTraces(chain *ChainDB, traceReader accountTraceRebuildReader, writer ethdb.KeyValueWriter, fromBlock, toBlock uint64, opts etl.Options) (*RebuildAccountTracesResult, error) {
	if chain == nil {
		return nil, errors.New("rawdb: nil chain db")
	}
	if traceReader == nil {
		return nil, errors.New("rawdb: nil balance trace reader")
	}
	if writer == nil {
		return nil, errors.New("rawdb: nil account trace writer")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("rawdb: inverted account trace rebuild range [%d,%d]", fromBlock, toBlock)
	}
	if toBlock > math.MaxInt64 {
		return nil, fmt.Errorf("rawdb: account trace rebuild to-block %d exceeds int64 block number range", toBlock)
	}
	collector, err := NewDerivedIndexCollector(opts)
	if err != nil {
		return nil, err
	}
	defer collector.Close()

	result := &RebuildAccountTracesResult{
		FromBlock: fromBlock,
		ToBlock:   toBlock,
	}
	balances := make(map[string]int64)
	loadBalance := func(addr []byte) (int64, error) {
		key := string(addr)
		if bal, ok := balances[key]; ok {
			return bal, nil
		}
		if fromBlock == 0 {
			balances[key] = 0
			return 0, nil
		}
		_, bal, ok, err := ReadAccountTraceAtOrBefore(traceReader, addr, int64(fromBlock-1))
		if err != nil {
			return 0, err
		}
		if !ok {
			bal = 0
		}
		balances[key] = bal
		return bal, nil
	}

	for blockNum := fromBlock; ; blockNum++ {
		block, ok, err := ReadBlockStrict(chain, blockNum)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("rawdb: missing block %d during account trace rebuild", blockNum)
		}
		result.BlocksScanned++
		trace, hasTrace, err := readBlockBalanceTraceStrict(traceReader, int64(blockNum))
		if err != nil {
			return nil, err
		}
		if hasTrace {
			if err := validateBlockBalanceTraceForRebuild(blockNum, block.Hash().Bytes(), trace); err != nil {
				return nil, err
			}
			result.BlocksWithBalanceTrace++
			touched := make(map[string][]byte)
			for _, txTrace := range trace.GetTransactionBalanceTrace() {
				if txTrace == nil {
					continue
				}
				result.TransactionsScanned++
				for _, op := range txTrace.GetOperation() {
					if op == nil {
						continue
					}
					addr := op.GetAddress()
					if len(addr) != common.AddressLength {
						return nil, fmt.Errorf("rawdb: malformed balance trace address length %d at block %d", len(addr), blockNum)
					}
					bal, err := loadBalance(addr)
					if err != nil {
						return nil, err
					}
					next, err := addBalanceTraceAmount(bal, op.GetAmount(), blockNum, addr)
					if err != nil {
						return nil, err
					}
					key := string(addr)
					balances[key] = next
					touched[key] = append([]byte(nil), addr...)
					result.OperationsApplied++
				}
			}
			keys := make([]string, 0, len(touched))
			for key := range touched {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				if err := collector.PutAccountTrace(touched[key], int64(blockNum), balances[key]); err != nil {
					return nil, err
				}
				result.AccountTraceRows++
			}
		}
		if blockNum == toBlock {
			break
		}
	}
	stats, err := collector.Load(writer)
	if err != nil {
		return nil, err
	}
	result.ETL = stats
	return result, nil
}

// AuditBlockBalanceTraceCoverage checks that every retained canonical block in
// the range has a BlockBalanceTrace row whose payload identifies that block,
// and that every account touched by those trace operations has an exact-height
// hot or cold AccountTrace row. It does not require TransactionBalanceTrace entries:
// java-tron-compatible history can legitimately emit an empty per-tx trace for
// blocks that only touch balances outside a transaction or do not touch
// balances at all.
func AuditBlockBalanceTraceCoverage(chain *ChainDB, traceReader ethdb.KeyValueReader, fromBlock, toBlock uint64, maxIssues int) (*AuditBlockBalanceTraceCoverageResult, error) {
	if chain == nil {
		return nil, errors.New("rawdb: nil chain db")
	}
	if traceReader == nil {
		return nil, errors.New("rawdb: nil balance trace reader")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("rawdb: inverted balance trace coverage range [%d,%d]", fromBlock, toBlock)
	}
	if toBlock > math.MaxInt64 {
		return nil, fmt.Errorf("rawdb: balance trace coverage to-block %d exceeds int64 block number range", toBlock)
	}
	if maxIssues < 0 {
		maxIssues = 0
	}
	result := &AuditBlockBalanceTraceCoverageResult{
		FromBlock: fromBlock,
		ToBlock:   toBlock,
	}
	addIssue := func(blockNum uint64, kind, detail string) {
		if maxIssues == 0 || len(result.Issues) >= maxIssues {
			return
		}
		result.Issues = append(result.Issues, BalanceTraceCoverageIssue{
			BlockNum: blockNum,
			Kind:     kind,
			Detail:   detail,
		})
	}
	for blockNum := fromBlock; ; blockNum++ {
		block, ok, err := ReadBlockStrict(chain, blockNum)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("rawdb: missing block %d during balance trace coverage audit", blockNum)
		}
		result.BlocksScanned++
		trace, hasTrace, err := readBlockBalanceTraceStrict(traceReader, int64(blockNum))
		if err != nil {
			if trace != nil {
				result.BlocksWithBalanceTrace++
				if len(trace.GetTransactionBalanceTrace()) == 0 {
					result.BlocksWithEmptyTxTrace++
				}
			}
			result.MismatchedBlockBalanceTrace++
			addIssue(blockNum, "mismatch", err.Error())
		} else if !hasTrace {
			result.MissingBlockBalanceTrace++
			addIssue(blockNum, "missing", "missing BlockBalanceTrace")
		} else {
			result.BlocksWithBalanceTrace++
			if len(trace.GetTransactionBalanceTrace()) == 0 {
				result.BlocksWithEmptyTxTrace++
			}
			if err := validateBlockBalanceTraceForRebuild(blockNum, block.Hash().Bytes(), trace); err != nil {
				result.MismatchedBlockBalanceTrace++
				addIssue(blockNum, "mismatch", err.Error())
			} else {
				touched := make(map[string][]byte)
				for _, txTrace := range trace.GetTransactionBalanceTrace() {
					if txTrace == nil {
						continue
					}
					for _, op := range txTrace.GetOperation() {
						if op == nil {
							continue
						}
						addr := op.GetAddress()
						if len(addr) != common.AddressLength {
							result.MismatchedBlockBalanceTrace++
							addIssue(blockNum, "mismatch", fmt.Sprintf("malformed balance trace address length %d", len(addr)))
							continue
						}
						touched[string(addr)] = append([]byte(nil), addr...)
					}
				}
				for _, addr := range touched {
					if _, ok, err := ReadAccountTraceStrict(traceReader, addr, int64(blockNum)); err != nil {
						return nil, err
					} else if !ok {
						result.MissingAccountTrace++
						addIssue(blockNum, "missing-account", fmt.Sprintf("missing AccountTrace owner=%x", addr))
					}
				}
			}
		}
		if blockNum == toBlock {
			break
		}
	}
	return result, nil
}

// RebuildSectionBloomsFromTransactionInfos rebuilds java-tron-compatible
// section-bloom rows from retained canonical blocks and their TransactionRet
// log payloads. Existing section rows are read and ORed before writing so
// partial-range repair does not clear block bits outside the requested range.
func RebuildSectionBloomsFromTransactionInfos(chain *ChainDB, sectionReader ethdb.KeyValueReader, writer ethdb.KeyValueWriter, fromBlock, toBlock uint64, opts etl.Options) (*RebuildSectionBloomsResult, error) {
	if chain == nil {
		return nil, errors.New("rawdb: nil chain db")
	}
	if sectionReader == nil {
		return nil, errors.New("rawdb: nil section bloom reader")
	}
	if writer == nil {
		return nil, errors.New("rawdb: nil section bloom writer")
	}
	if toBlock < fromBlock {
		return nil, fmt.Errorf("rawdb: inverted section bloom rebuild range [%d,%d]", fromBlock, toBlock)
	}
	collector, err := NewDerivedIndexCollector(opts)
	if err != nil {
		return nil, err
	}
	defer collector.Close()

	result := &RebuildSectionBloomsResult{
		FromBlock: fromBlock,
		ToBlock:   toBlock,
	}
	var acc *sectionBloomAccumulator
	flush := func() error {
		if acc == nil {
			return nil
		}
		rows, err := acc.flush(collector)
		if err != nil {
			return err
		}
		result.SectionBloomRows += rows
		acc = nil
		return nil
	}

	for blockNum := fromBlock; ; blockNum++ {
		block, ok, err := ReadBlockStrict(chain, blockNum)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("rawdb: missing block %d during section bloom rebuild", blockNum)
		}
		result.BlocksScanned++
		infos, _, err := ReadTransactionInfosByBlockStrict(chain, blockNum)
		if err != nil {
			return nil, err
		}
		if err := ValidateTransactionInfosForBlock(blockNum, block.Transactions(), infos, "section bloom rebuild"); err != nil {
			return nil, err
		}
		if len(infos) != 0 {
			result.BlocksWithTransactionInfos++
		}
		bits, logs, items := sectionBloomBitsFromTransactionInfos(infos)
		if len(bits) != 0 {
			result.BlocksWithLogs++
			result.LogEntriesIndexed += logs
			result.BloomItemsIndexed += items
			result.BloomBitsIndexed += uint64(len(bits))
			section := blockNum / SectionBloomBlockPerSection
			if acc == nil || acc.section != section {
				if err := flush(); err != nil {
					return nil, err
				}
				acc = newSectionBloomAccumulator(sectionReader, section)
			}
			blockOffset := blockNum % SectionBloomBlockPerSection
			for _, bitIndex := range bits {
				if err := acc.set(bitIndex, blockOffset); err != nil {
					return nil, err
				}
			}
		}
		if blockNum == toBlock {
			break
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	stats, err := collector.Load(writer)
	if err != nil {
		return nil, err
	}
	result.ETL = stats
	return result, nil
}

func validateTransactionInfosHeader(blockNum uint64, txCount int, infos []*corepb.TransactionInfo, context string) (bool, error) {
	// java-tron's genesis allocation transactions materialize the initial state,
	// but they are not executed as ordinary block transactions and therefore do
	// not have TransactionInfo receipts. Preserve those transactions in the
	// canonical/cold body while accepting the intentionally empty receipt row.
	if blockNum == 0 && len(infos) == 0 {
		return true, nil
	}
	if len(infos) != txCount {
		return false, fmt.Errorf("%w for block %d during %s: have %d entries for %d transactions", ErrIncompleteTransactionInfoCoverage, blockNum, context, len(infos), txCount)
	}
	return false, nil
}

func validateTransactionInfoEntryPrefix(blockNum uint64, txIndex int, info *corepb.TransactionInfo, context string) error {
	if info == nil {
		return fmt.Errorf("rawdb: nil transaction info at block %d index %d during %s", blockNum, txIndex, context)
	}
	if info.BlockNumber != 0 && info.BlockNumber != int64(blockNum) {
		return fmt.Errorf("rawdb: transaction info block number %d at block %d index %d during %s", info.BlockNumber, blockNum, txIndex, context)
	}
	return nil
}

//go:noinline
func errTransactionInfoEntryHashMismatch(blockNum uint64, txIndex int, infoID []byte, txHash common.Hash, context string) error {
	return fmt.Errorf("rawdb: transaction info id %x does not match canonical tx %x at block %d index %d during %s", infoID, txHash[:], blockNum, txIndex, context)
}

func validateTransactionInfoEntryHash(blockNum uint64, txIndex int, info *corepb.TransactionInfo, txHash common.Hash, context string) error {
	if len(info.Id) == 0 {
		return nil
	}
	if len(info.Id) != common.HashLength {
		return fmt.Errorf("rawdb: transaction info id length %d at block %d index %d during %s", len(info.Id), blockNum, txIndex, context)
	}
	if !bytes.Equal(info.Id, txHash[:]) {
		return errTransactionInfoEntryHashMismatch(blockNum, txIndex, info.Id, txHash, context)
	}
	return nil
}

// ValidateTransactionInfosForBlock verifies that per-block TransactionInfo rows
// describe the canonical transaction list before derived log indexes trust them.
func ValidateTransactionInfosForBlock(blockNum uint64, txs []*types.Transaction, infos []*corepb.TransactionInfo, context string) error {
	if done, err := validateTransactionInfosHeader(blockNum, len(txs), infos, context); done || err != nil {
		return err
	}
	for txIndex, info := range infos {
		if err := validateTransactionInfoEntryPrefix(blockNum, txIndex, info, context); err != nil {
			return err
		}
		tx := txs[txIndex]
		if tx == nil {
			return fmt.Errorf("rawdb: nil canonical transaction at block %d index %d during %s", blockNum, txIndex, context)
		}
		if len(info.Id) == 0 || matchesTransactionIndexHash(tx, info.Id) {
			continue
		}
		if err := validateTransactionInfoEntryHash(blockNum, txIndex, info, tx.Hash(), context); err != nil {
			return err
		}
	}
	return nil
}

// ValidateTransactionInfosForHashes verifies that per-block TransactionInfo rows
// describe the canonical transaction hashes before derived log indexes trust them.
func ValidateTransactionInfosForHashes(blockNum uint64, txHashes []common.Hash, infos []*corepb.TransactionInfo, context string) error {
	if done, err := validateTransactionInfosHeader(blockNum, len(txHashes), infos, context); done || err != nil {
		return err
	}
	for txIndex, info := range infos {
		if err := validateTransactionInfoEntryPrefix(blockNum, txIndex, info, context); err != nil {
			return err
		}
		if err := validateTransactionInfoEntryHash(blockNum, txIndex, info, txHashes[txIndex], context); err != nil {
			return err
		}
	}
	return nil
}

// ValidateAndNormalizeTransactionInfosForTransactions validates infos against
// canonical txHashes on the allocation-free fast path, falling back to full
// dual-identity validation against txs when an entry retains the alternate
// non-canonical wire transaction hash, and normalizes verified non-empty
// alternate IDs in infos to canonical txHashes.
func ValidateAndNormalizeTransactionInfosForTransactions(blockNum uint64, txs []*types.Transaction, txHashes []common.Hash, infos []*corepb.TransactionInfo, op string) error {
	err := ValidateTransactionInfosForHashes(blockNum, txHashes, infos, op)
	if err == nil {
		return nil
	}
	if len(txs) != len(txHashes) {
		return err
	}
	if bErr := ValidateTransactionInfosForBlock(blockNum, txs, infos, op); bErr != nil {
		return bErr
	}
	for i, info := range infos {
		if info != nil && len(info.Id) != 0 && !bytes.Equal(info.Id, txHashes[i][:]) {
			info.Id = append([]byte(nil), txHashes[i][:]...)
		}
	}
	return nil
}

// ValidateAndNormalizeTransactionInfosForRawBlock validates infos against
// canonical txHashes, lazily decoding rawBlock only when an entry carries an
// alternate non-canonical transaction hash, and normalizes verified non-empty
// alternate IDs in infos to canonical txHashes.
func ValidateAndNormalizeTransactionInfosForRawBlock(blockNum uint64, rawBlock []byte, txHashes []common.Hash, infos []*corepb.TransactionInfo, op string) error {
	err := ValidateTransactionInfosForHashes(blockNum, txHashes, infos, op)
	if err == nil || len(rawBlock) == 0 || errors.Is(err, ErrIncompleteTransactionInfoCoverage) {
		return err
	}
	blk, decErr := types.UnmarshalBlockBorrowed(rawBlock)
	if decErr != nil || blk.Number() != blockNum {
		return err
	}
	return ValidateAndNormalizeTransactionInfosForTransactions(blockNum, blk.Transactions(), txHashes, infos, op)
}

func validateBlockBalanceTraceForRebuild(blockNum uint64, blockHash []byte, trace *contractpb.BlockBalanceTrace) error {
	id := trace.GetBlockIdentifier()
	if id == nil {
		return nil
	}
	if id.GetNumber() != int64(blockNum) {
		return fmt.Errorf("rawdb: block balance trace payload number %d does not match key %d", id.GetNumber(), blockNum)
	}
	if len(id.GetHash()) == 0 {
		return nil
	}
	if len(id.GetHash()) != common.HashLength {
		return fmt.Errorf("rawdb: block balance trace payload hash length %d at block %d", len(id.GetHash()), blockNum)
	}
	if !bytes.Equal(id.GetHash(), blockHash) {
		return fmt.Errorf("rawdb: block balance trace payload hash does not match canonical block %d", blockNum)
	}
	return nil
}

func addBalanceTraceAmount(balance, amount int64, blockNum uint64, addr []byte) (int64, error) {
	if amount > 0 && balance > math.MaxInt64-amount {
		return 0, fmt.Errorf("rawdb: account trace balance overflow at block %d account %x", blockNum, addr)
	}
	if amount == math.MinInt64 || (amount < 0 && balance < -amount) {
		return 0, fmt.Errorf("rawdb: negative account trace balance at block %d account %x", blockNum, addr)
	}
	next := balance + amount
	if next < 0 {
		return 0, fmt.Errorf("rawdb: negative account trace balance at block %d account %x", blockNum, addr)
	}
	return next, nil
}

type sectionBloomAccumulator struct {
	reader  ethdb.KeyValueReader
	section uint64
	rows    map[uint64][]byte
}

func newSectionBloomAccumulator(reader ethdb.KeyValueReader, section uint64) *sectionBloomAccumulator {
	return &sectionBloomAccumulator{
		reader:  reader,
		section: section,
		rows:    make(map[uint64][]byte),
	}
}

func (a *sectionBloomAccumulator) set(bitIndex, blockOffset uint64) error {
	row, ok := a.rows[bitIndex]
	if !ok {
		existing, exists, err := ReadSectionBloomBitSetStrict(a.reader, a.section, bitIndex)
		if err != nil {
			return err
		}
		if exists {
			row = append([]byte(nil), existing...)
		}
	}
	row = setSectionBloomBit(row, blockOffset)
	a.rows[bitIndex] = row
	return nil
}

func (a *sectionBloomAccumulator) flush(collector *DerivedIndexCollector) (uint64, error) {
	if a == nil || len(a.rows) == 0 {
		return 0, nil
	}
	bitIndexes := make([]uint64, 0, len(a.rows))
	for bitIndex := range a.rows {
		bitIndexes = append(bitIndexes, bitIndex)
	}
	sort.Slice(bitIndexes, func(i, j int) bool { return bitIndexes[i] < bitIndexes[j] })
	var rows uint64
	for _, bitIndex := range bitIndexes {
		bitset := trimTrailingZeroes(a.rows[bitIndex])
		if len(bitset) == 0 {
			continue
		}
		value, err := EncodeSectionBloomBitSet(bitset)
		if err != nil {
			return rows, err
		}
		if err := collector.PutSectionBloom(a.section, bitIndex, value); err != nil {
			return rows, err
		}
		rows++
	}
	return rows, nil
}

func sectionBloomBitsFromTransactionInfos(infos []*corepb.TransactionInfo) ([]uint64, uint64, uint64) {
	seen := make(map[uint64]struct{})
	var logs uint64
	var items uint64
	add := func(data []byte) {
		for _, bitIndex := range SectionBloomBitIndexes(data) {
			seen[bitIndex] = struct{}{}
		}
		items++
	}
	for _, info := range infos {
		if info == nil {
			continue
		}
		for _, log := range info.GetLog() {
			if log == nil {
				continue
			}
			logs++
			rawAddr := log.GetAddress()
			var addr20 [common.AccountIDLength]byte
			if len(rawAddr) >= common.AccountIDLength {
				copy(addr20[:], rawAddr[len(rawAddr)-common.AccountIDLength:])
			} else if len(rawAddr) > 0 {
				copy(addr20[common.AccountIDLength-len(rawAddr):], rawAddr)
			}
			add(addr20[:])
			for _, topic := range log.GetTopics() {
				add(topic)
			}
		}
	}
	if len(seen) == 0 {
		return nil, logs, items
	}
	bits := make([]uint64, 0, len(seen))
	for bitIndex := range seen {
		bits = append(bits, bitIndex)
	}
	sort.Slice(bits, func(i, j int) bool { return bits[i] < bits[j] })
	return bits, logs, items
}

func setSectionBloomBit(bitset []byte, bit uint64) []byte {
	byteIndex := bit / 8
	if byteIndex >= uint64(len(bitset)) {
		grown := make([]byte, byteIndex+1)
		copy(grown, bitset)
		bitset = grown
	}
	bitset[byteIndex] |= 1 << (bit % 8)
	return bitset
}
