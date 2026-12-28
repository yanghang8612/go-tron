package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

// BlockStateRootRangeBounds returns the half-open `bsr-` key range covering all
// canonical TRON BlockIDs whose big-endian height prefix (hash[0:8]) lies in
// the inclusive block range [lo, hi].
func BlockStateRootRangeBounds(lo, hi uint64) (start, limit []byte) {
	var loBuf [8]byte
	binary.BigEndian.PutUint64(loBuf[:], lo)
	start = append(append([]byte(nil), blockStateRootPrefix...), loBuf[:]...)
	if hi == math.MaxUint64 {
		return start, prefixUpperBound(blockStateRootPrefix)
	}
	var hiBuf [8]byte
	binary.BigEndian.PutUint64(hiBuf[:], hi+1)
	limit = append(append([]byte(nil), blockStateRootPrefix...), hiBuf[:]...)
	return start, limit
}

func blockKeyHalfOpenBounds(prefix []byte, lo, hi uint64) (start, limit []byte) {
	var loBuf [8]byte
	binary.BigEndian.PutUint64(loBuf[:], lo)
	start = append(append([]byte(nil), prefix...), loBuf[:]...)
	if hi == math.MaxUint64 {
		return start, prefixUpperBound(prefix)
	}
	var hiBuf [8]byte
	binary.BigEndian.PutUint64(hiBuf[:], hi+1)
	limit = append(append([]byte(nil), prefix...), hiBuf[:]...)
	return start, limit
}

// DeleteFrozenBlockRangeO1 atomically removes hot canonical block rows for the
// inclusive range [lo, hi] using 4 O(1) DeleteRange tombstones (b-, tib-, bh-,
// bsr-) and advances StageChainFreezer, StageChainFreezerStateRootPrune, and
// StageChainFreezerBlockHashPrune to (stageTarget, stageHash) in one batch.
//
// Preconditions enforced fail-closed:
//   - Caller MUST have already durably published and synced Ancient V2 covering
//     [lo, hi] (including state_roots).
//   - Every block in [lo, hi] MUST carry a canonical TRON height-prefixed
//     BlockID (hash[0:8] == bigEndian(blockNum)), which guarantees exact
//     lexicographic key ordering for both `bh-<BlockID>` and `bsr-<BlockID>`.
//   - Genesis block #0 preservation in rolling block-expiry modes is achieved
//     simply by passing lo = 1 (all block #0 hashes start with BE64(0) < BE64(1)).
//   - stageHash MUST be non-zero, carry canonical height prefix stageTarget,
//     and stageTarget >= hi.
func DeleteFrozenBlockRangeO1(db ethdb.KeyValueStore, lo, hi uint64, stageTarget uint64, stageHash common.Hash) error {
	if db == nil {
		return errors.New("rawdb: nil database during O(1) frozen block delete")
	}
	if lo > hi {
		return fmt.Errorf("rawdb: inverted O(1) frozen block delete range [%d,%d]", lo, hi)
	}
	if stageTarget < hi {
		return fmt.Errorf("rawdb: O(1) frozen block stage target %d precedes deleted range end %d", stageTarget, hi)
	}
	if stageHash == (common.Hash{}) {
		return errors.New("rawdb: O(1) frozen block delete requires non-zero stage hash")
	}
	if got := binary.BigEndian.Uint64(stageHash[:8]); got != stageTarget {
		return fmt.Errorf("rawdb: O(1) frozen block stage hash height prefix %d does not match stage target %d", got, stageTarget)
	}

	bStart, bLimit := blockKeyHalfOpenBounds(blockPrefix, lo, hi)
	tibStart, tibLimit := blockKeyHalfOpenBounds(txInfoBlockPrefix, lo, hi)
	bhStart, bhLimit := BlockHashRangeBounds(lo, hi)
	bsrStart, bsrLimit := BlockStateRootRangeBounds(lo, hi)

	ranges := [4]struct {
		prefix []byte
		start  []byte
		limit  []byte
	}{
		{blockPrefix, bStart, bLimit},
		{txInfoBlockPrefix, tibStart, tibLimit},
		{blockHashPrefix, bhStart, bhLimit},
		{blockStateRootPrefix, bsrStart, bsrLimit},
	}

	writeStages := func(w ethdb.KeyValueWriter) error {
		val := NewStageProgressValueWithHash(stageTarget, stageHash)
		if err := val.Write(w, StageChainFreezer); err != nil {
			return fmt.Errorf("rawdb: write %s stage: %w", StageChainFreezer, err)
		}
		if err := val.Write(w, StageChainFreezerStateRootPrune); err != nil {
			return fmt.Errorf("rawdb: write %s stage: %w", StageChainFreezerStateRootPrune, err)
		}
		if err := val.Write(w, StageChainFreezerBlockHashPrune); err != nil {
			return fmt.Errorf("rawdb: write %s stage: %w", StageChainFreezerBlockHashPrune, err)
		}
		return nil
	}

	batch := db.NewBatch()
	defer batch.Close()

	// Fast path: 4 O(1) range tombstones + 3 stage updates committed atomically
	// in a single batch (natively supported by Pebble and memorydb).
	fallbackIterator := false
	for _, r := range ranges {
		err := batch.DeleteRange(r.start, r.limit)
		if err == nil {
			continue
		}
		if errors.Is(err, ethdb.ErrTooManyKeys) || errors.Is(err, errors.ErrUnsupported) {
			fallbackIterator = true
			break
		}
		return fmt.Errorf("rawdb: O(1) delete range %q [%d,%d]: %w", string(r.prefix), lo, hi, err)
	}
	if !fallbackIterator {
		if err := writeStages(batch); err != nil {
			return err
		}
		return batch.Write()
	}

	// Fallback for KV stores whose Batch.DeleteRange returns ErrTooManyKeys or
	// ErrUnsupported: delete the exact same four [start, limit) half-open key
	// spans atomically in one batch with the stage progress rows.
	batch.Reset()
	var loBuf [8]byte
	binary.BigEndian.PutUint64(loBuf[:], lo)
	for _, r := range ranges {
		// ethdb.Iteratee.NewIterator(prefix, start) concatenates prefix+start,
		// so pass the prefix-stripped BE64(lo) start key (r.start[len(r.prefix):]).
		it := db.NewIterator(r.prefix, loBuf[:])
		for it.Next() {
			k := it.Key()
			if len(r.limit) > 0 && bytes.Compare(k, r.limit) >= 0 {
				break
			}
			if bytes.Compare(k, r.start) < 0 {
				continue
			}
			if err := batch.Delete(bytes.Clone(k)); err != nil {
				it.Release()
				return err
			}
		}
		if err := it.Error(); err != nil {
			it.Release()
			return err
		}
		it.Release()
	}
	if err := writeStages(batch); err != nil {
		return err
	}
	return batch.Write()
}
