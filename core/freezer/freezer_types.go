package freezer

import (
	"fmt"
	"strings"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
)

var log = gtronlog.NewModule("core/freezer")

const (
	defaultMarginBlocks           = uint64(128)
	defaultV2FrameBlocks          = uint32(64)
	defaultV2SegmentBlocks        = uint64(65_536)
	defaultTxIndexPrefixBits      = uint32(20)
	defaultMetricsNamespace       = "chain/freezer/"
	frozenHotDeadCompactThreshold = uint64(2 << 30)
	expiryDeleteBatchBytes        = 16 << 20
)

// rawdbAncient* aliases rawdb's per-table ancient name constants so the epoch
// finalizer, epoch runner, chain accessors, and snapshot installer stay on one
// table layout.
const (
	rawdbAncientBlocks     = rawdb.AncientBlocksTable
	rawdbAncientTxInfos    = rawdb.AncientTxInfosTable
	rawdbAncientStateRoots = rawdb.AncientStateRootsTable
)

// ChainSource is the narrow read/write interface EpochFinalizer and EpochRunner
// require from the chain database.
type ChainSource interface {
	LatestSolidifiedBlockNum() int64
	DB() ethdb.KeyValueStore
	ReadBlockRawStrict(number uint64) ([]byte, bool, error)
	ReadTransactionInfosRawStrict(number uint64) ([]byte, bool, error)
	ReadBlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error)
	ReadBlockStateRootRaw(hash tcommon.Hash) ([]byte, error)
}

// FreezerTableSet returns the table-name/config map expected when opening the
// chain freezer.
func FreezerTableSet() map[string]rawdbfreezer.TableConfig {
	return map[string]rawdbfreezer.TableConfig{
		rawdbAncientBlocks:     {NoSnappy: false, Prunable: true},
		rawdbAncientTxInfos:    {NoSnappy: false, Prunable: true},
		rawdbAncientStateRoots: {NoSnappy: true, Prunable: true},
	}
}

func normalizeMetricNamespace(namespace string) string {
	if namespace == "" {
		namespace = defaultMetricsNamespace
	}
	if !strings.HasSuffix(namespace, "/") {
		namespace += "/"
	}
	return namespace
}

func uint64GaugeValue(v uint64) int64 {
	const maxInt64GaugeValue = uint64(1<<63 - 1)
	if v > maxInt64GaugeValue {
		return int64(maxInt64GaugeValue)
	}
	return int64(v)
}

func validateFreezerStateRootRaw(blockNum uint64, raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	if len(raw) != tcommon.HashLength {
		return fmt.Errorf("freezer: state root for block %d has length %d, want %d", blockNum, len(raw), tcommon.HashLength)
	}
	return nil
}

func gcdFrameBlocks(count uint64, preferred uint32) uint32 {
	if preferred == 0 {
		preferred = defaultV2FrameBlocks
	}
	a := count
	b := uint64(preferred)
	for b != 0 {
		a, b = b, a%b
	}
	if a == 0 {
		return 1
	}
	return uint32(a)
}

func decodeDirectV2BlockBorrowed(blockNum uint64, raw []byte) (*coretypes.Block, error) {
	block, err := coretypes.UnmarshalBlockBorrowed(raw)
	if err != nil {
		return nil, fmt.Errorf("freezer: decode block %d: %w", blockNum, err)
	}
	if block.Number() != blockNum {
		return nil, fmt.Errorf("freezer: block row %d contains block number %d", blockNum, block.Number())
	}
	return block, nil
}

// MissingBlockError is returned when a solidified block's `b-<num>` row is
// missing from Pebble.
type MissingBlockError struct {
	Number uint64
}

func errMissingBlock(n uint64) error {
	return &MissingBlockError{Number: n}
}

func (e *MissingBlockError) Error() string {
	return fmt.Sprintf("freezer: solidified block missing from KV store (num=%d)", e.Number)
}

func syncKVStore(db ethdb.KeyValueStore) error {
	cur := db
	const maxUnwrapDepth = 16
	for depth := 0; cur != nil && depth < maxUnwrapDepth; depth++ {
		if syncer, ok := cur.(interface{ SyncKeyValue() error }); ok {
			return syncer.SyncKeyValue()
		}
		unwrapper, ok := cur.(interface{ Unwrap() ethdb.KeyValueStore })
		if !ok {
			return nil
		}
		next := unwrapper.Unwrap()
		if next == nil || next == cur {
			return nil
		}
		cur = next
	}
	if cur != nil {
		return fmt.Errorf("freezer: exceeded max KV store unwrap depth looking for SyncKeyValue")
	}
	return nil
}

// deleteBlockScopedDerivedHotRows removes hot block-keyed derived rows
// (at-* account traces, btrace-* balance traces, psd-* PBFT sign data, tbi-*
// shielded tree block index, mti-* shielded merkle roots by block) for [lo, hi],
// always skipping genesis block #0.
func deleteBlockScopedDerivedHotRows(db ethdb.KeyValueStore, lo, hi uint64) error {
	if db == nil {
		return nil
	}
	if lo == 0 {
		lo = 1
	}
	if lo > hi {
		return nil
	}

	var atBatch ethdb.Batch
	defer func() {
		if atBatch != nil {
			atBatch.Close()
		}
	}()
	flushAT := func() error {
		if atBatch == nil || atBatch.ValueSize() == 0 {
			return nil
		}
		if err := atBatch.Write(); err != nil {
			return err
		}
		atBatch.Reset()
		return nil
	}
	hadBalanceTraces := false
	if err := rawdb.IterateBlockBalanceTraceRows(db, int64(lo), int64(hi), func(blockNum int64, raw []byte) (bool, error) {
		hadBalanceTraces = true
		btrace, err := rawdb.DecodeBlockBalanceTraceStrict(blockNum, raw)
		if err != nil {
			return false, fmt.Errorf("freezer: read expiring balance trace %d: %w", blockNum, err)
		}
		if btrace != nil {
			if atBatch == nil {
				atBatch = db.NewBatch()
			}
			seenOwners := make(map[tcommon.Address]struct{})
			for _, txTrace := range btrace.GetTransactionBalanceTrace() {
				for _, op := range txTrace.GetOperation() {
					addrBytes := op.GetAddress()
					if len(addrBytes) != tcommon.AddressLength {
						continue
					}
					addr := tcommon.BytesToAddress(addrBytes)
					if _, dup := seenOwners[addr]; dup {
						continue
					}
					seenOwners[addr] = struct{}{}
					if err := rawdb.DeleteAccountTrace(atBatch, addr.Bytes(), blockNum); err != nil {
						return false, fmt.Errorf("freezer: delete expiring account trace %d owner %x: %w", blockNum, addr, err)
					}
				}
			}
			if atBatch.ValueSize() >= expiryDeleteBatchBytes {
				if err := flushAT(); err != nil {
					return false, err
				}
			}
		}
		return true, nil
	}); err != nil {
		return err
	}
	if err := flushAT(); err != nil {
		return err
	}
	if hadBalanceTraces {
		if err := rawdb.DeleteBlockBalanceTraceRange(db, int64(lo), int64(hi)); err != nil {
			return err
		}
	}

	if err := rawdb.DeleteTreeBlockIndexRange(db, int64(lo), int64(hi)); err != nil {
		return err
	}
	if err := rawdb.DeleteMerkleTreeRootByBlockRange(db, int64(lo), int64(hi)); err != nil {
		return err
	}

	hasPSD, err := rawdb.HasAnyBlockSignData(db)
	if err != nil {
		return err
	}
	if !hasPSD {
		return nil
	}
	psdBatch := db.NewBatch()
	defer psdBatch.Close()
	for num := lo; num <= hi; num++ {
		if err := rawdb.DeleteBlockSignData(psdBatch, int64(num)); err != nil {
			return err
		}
		if psdBatch.ValueSize() >= expiryDeleteBatchBytes {
			if err := psdBatch.Write(); err != nil {
				return err
			}
			psdBatch.Reset()
		}
	}
	if psdBatch.ValueSize() > 0 {
		return psdBatch.Write()
	}
	return nil
}

// ChainEpochFrozenBytesObserver optionally receives the measured hot rows
// instead of OnEpochFrozen. A replay without a new scan reports zero bytes.
type ChainEpochFrozenBytesObserver interface {
	OnEpochFrozenWithBytes(epochEnd, reclaimedHotBytes uint64)
}

const epochBlockMetadataOverheadB = 128

func notifyEpochFrozen(source ChainEpochSource, end, reclaimed uint64) {
	if observer, ok := source.(ChainEpochFrozenBytesObserver); ok {
		observer.OnEpochFrozenWithBytes(end, reclaimed)
	} else {
		source.OnEpochFrozen(end)
	}
}
