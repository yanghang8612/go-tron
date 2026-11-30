package rawdb

import (
	"context"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// Posting seeks return candidates, never values. Merge equal candidate blocks
// before decoding canonical repaired rows, so a batch of properties does not
// decompress and scan the same block separately for every key. False positives
// continue from the following block; keys with no posting remain eligible for
// the caller's independent unindexed-tail scan.
func readFirstIndexedStateKVBatch(ctx context.Context, db StateKVHistoryReader, from, to, targetTx, headTx uint64, owner common.Address, generation uint64, domain kvdomains.KVDomain, wanted map[string][]byte, first map[string]*StateDomainChange) error {
	if from > to || len(wanted) == 0 {
		return ctx.Err()
	}
	scanPending := func(pending map[string]uint64, endBlock uint64, hits map[string]*StateDomainChange, skipped map[string]bool) error {
		for len(pending) > 0 {
			groups := make(map[uint64][]string)
			for key, start := range pending {
				if err := ctx.Err(); err != nil {
					return err
				}
				var block uint64
				ok := false
				latestKey := StateKVLatestCommitmentKey(owner, generation, domain, wanted[key])
				err := iterateStateChangePostingCandidatesContext(ctx, db, latestKey, start, endBlock, func(candidate uint64) (bool, error) {
					block, ok = candidate, true
					return false, nil
				})
				if err != nil {
					return err
				}
				if !ok {
					delete(pending, key)
					continue
				}
				groups[block] = append(groups[block], key)
			}
			blocks := make([]uint64, 0, len(groups))
			for block := range groups {
				blocks = append(blocks, block)
			}
			sort.Slice(blocks, func(i, j int) bool { return blocks[i] < blocks[j] })
			for _, block := range blocks {
				keys := make(map[string]bool, len(groups[block]))
				for _, key := range groups[block] {
					keys[key] = true
				}
				if err := IterateStateDomainChangesContext(ctx, db, block, func(row *StateDomainChange) (bool, error) {
					if row.FlatDomain != StateFlatDomainKVLatest || row.Owner != owner || row.Generation != generation || row.Domain != domain {
						return true, nil
					}
					key := string(row.Key)
					if !keys[key] {
						return true, nil
					}
					if !stateDomainChangeInTxWindow(row, targetTx, headTx) {
						if skipped != nil {
							skipped[key] = true
						}
						return true, nil
					}
					cloned := cloneStateDomainChange(row)
					first[key] = cloned
					if hits != nil {
						hits[key] = cloned
					}
					delete(keys, key)
					delete(wanted, key)
					delete(pending, key)
					return len(keys) > 0, nil
				}); err != nil {
					return err
				}
				for key := range keys {
					if block == ^uint64(0) || block >= endBlock {
						delete(pending, key)
					} else {
						pending[key] = block + 1
					}
				}
			}
		}
		return ctx.Err()
	}

	if view, ok := db.(*stateHistoryQueryTailView); ok && view.hotCache != nil && view.solidBlock > 0 {
		immutableEnd := min(to, view.solidBlock)
		if from <= immutableEnd {
			pending := make(map[string]uint64, len(wanted))
			queriedFrom := make(map[string]uint64)
			postingGens := make(map[string]uint64, len(wanted))
			latestKeys := make(map[string][]byte, len(wanted))
			for key, rawKey := range wanted {
				latestKey := StateKVLatestCommitmentKey(owner, generation, domain, rawKey)
				hit, resolved, resumeFrom, postingGen := view.hotCache.lookupSolidPosting(latestKey, from, immutableEnd, targetTx, headTx)
				if resolved {
					if hit != nil {
						first[key] = hit
						delete(wanted, key)
					}
					continue
				}
				pending[key] = resumeFrom
				queriedFrom[key] = resumeFrom
				postingGens[key] = postingGen
				latestKeys[key] = latestKey
			}
			if len(pending) > 0 {
				hits := make(map[string]*StateDomainChange, len(pending))
				skipped := make(map[string]bool)
				if err := scanPending(pending, immutableEnd, hits, skipped); err != nil {
					return err
				}
				if ctx.Err() == nil {
					for key, resumeFrom := range queriedFrom {
						if skipped[key] {
							continue
						}
						view.hotCache.recordSolidPosting(postingGens[key], latestKeys[key], from, resumeFrom, immutableEnd, hits[key])
					}
				}
			}
		}
		if immutableEnd >= to || len(wanted) == 0 {
			return ctx.Err()
		}
		from = immutableEnd + 1
	}

	pending := make(map[string]uint64, len(wanted))
	for key := range wanted {
		pending[key] = from
	}
	return scanPending(pending, to, nil, nil)
}
