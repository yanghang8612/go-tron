package rawdb

import (
	"fmt"
)

// StateUnwindStore is the database surface required by CollectStateUnwind:
// it must support latest-domain row reads/writes (to restore pre-images).
// When db also implements StateBlockHistorySource (for example, wrapping an
// ArchiveJournal / blockbuffer / cold-snapshot source), CollectStateUnwind
// reads per-block changes from that source instead of iterating Pebble
// state-changeset-v2-* rows.
type StateUnwindStore = StateKVLatestStore

// StateBlockHistorySource supplies per-block chronological StateDomainChange
// mutations and StateTxRange metadata for inverse-delta state unwinding
// without reading history/ Pebble.
type StateBlockHistorySource interface {
	ReadStateTxRange(blockNum uint64) (*StateTxRange, bool, error)
	IterateBlockStateChanges(blockNum uint64, fn func(*StateDomainChange) (bool, error)) error
}

type rawdbBlockHistorySource struct {
	db StateUnwindStore
}

func (s rawdbBlockHistorySource) ReadStateTxRange(blockNum uint64) (*StateTxRange, bool, error) {
	return ReadStateTxRange(s.db, blockNum)
}

func (s rawdbBlockHistorySource) IterateBlockStateChanges(blockNum uint64, fn func(*StateDomainChange) (bool, error)) error {
	return IterateStateDomainChanges(s.db, blockNum, fn)
}

// CollectStateUnwind rolls back the three latest-domain tables (account-latest,
// KV-latest, KV-generation) from the current tip down to the END of toBlock, by
// restoring each touched row to the pre-image (StateDomainChange.Prev) of the
// EARLIEST change to that row in (toBlock, fromBlock], and returns the matching
// commitment inverse-delta. It does NOT delete changeset rows and does NOT touch
// the commitment branch keyspace — the caller feeds the returned updates to the
// commitment store. fromBlock must be >= toBlock (equal => no-op, returns nil).
//
// Completeness is NOT checked here: if the range's changesets are partially
// pruned the returned delta is incomplete, which the caller detects when the
// re-folded root fails to match the target block's persisted anchor.
//
// If db implements StateBlockHistorySource, per-block mutations are read from
// that source (e.g., ArchiveJournal / blockbuffer / Cold V7) instead of Pebble.
func CollectStateUnwind(db StateUnwindStore, fromBlock, toBlock uint64) ([]StateCommitmentUpdate, error) {
	if src, ok := db.(StateBlockHistorySource); ok {
		return CollectStateUnwindFromSource(db, src, fromBlock, toBlock)
	}
	return CollectStateUnwindFromSource(db, rawdbBlockHistorySource{db: db}, fromBlock, toBlock)
}

// CollectStateUnwindFromSource rolls back the latest-domain tables in db from
// fromBlock down to the END of toBlock by reading chronological per-block
// mutations from src.
func CollectStateUnwindFromSource(db StateUnwindStore, src StateBlockHistorySource, fromBlock, toBlock uint64) ([]StateCommitmentUpdate, error) {
	if fromBlock < toBlock {
		return nil, fmt.Errorf("rawdb: unwind fromBlock %d < toBlock %d", fromBlock, toBlock)
	}
	if fromBlock == toBlock {
		return nil, nil
	}
	if src == nil {
		return nil, fmt.Errorf("rawdb: nil StateBlockHistorySource for unwind [%d,%d]", toBlock+1, fromBlock)
	}

	// For each commitment key, record the chronologically earliest change in
	// (toBlock, fromBlock] (ascending blockNum, then ascending Seq within a block).
	// Its Prev field is the value the row held at the end of toBlock.
	seen := make(map[string]*StateDomainChange)
	order := make([]string, 0)

	for blockNum := toBlock + 1; blockNum <= fromBlock; blockNum++ {
		if err := src.IterateBlockStateChanges(blockNum, func(c *StateDomainChange) (bool, error) {
			if c == nil {
				return true, nil
			}
			key, err := stateDomainChangeLatestKey(c)
			if err != nil {
				return false, err
			}
			sk := string(key)
			if _, ok := seen[sk]; ok {
				// Earliest already recorded; ascending block+seq means we saw it first.
				return true, nil
			}
			seen[sk] = cloneStateDomainChange(c)
			order = append(order, sk)
			return true, nil
		}); err != nil {
			return nil, err
		}
	}

	updates := make([]StateCommitmentUpdate, 0, len(order))
	for _, sk := range order {
		c := seen[sk]
		key, err := stateDomainChangeLatestKey(c)
		if err != nil {
			return nil, err
		}
		before, beforeExists, err := ReadStateCommitmentSource(db, key)
		if err != nil {
			return nil, err
		}
		if c.PrevExists {
			if err := writeStateDomainLatestRow(db, c); err != nil {
				return nil, err
			}
			val, err := stateDomainChangeCommitmentValue(c, c.Prev)
			if err != nil {
				return nil, err
			}
			u := NewStateCommitmentPut(key, val)
			u.BeforeKnown = true
			u.BeforeExists = beforeExists
			u.Before = before
			updates = append(updates, u)
		} else {
			if err := deleteStateDomainLatestRow(db, c); err != nil {
				return nil, err
			}
			u := NewStateCommitmentDelete(key)
			u.BeforeKnown = true
			u.BeforeExists = beforeExists
			u.Before = before
			updates = append(updates, u)
		}
	}
	return CoalesceStateCommitmentUpdates(updates), nil
}
