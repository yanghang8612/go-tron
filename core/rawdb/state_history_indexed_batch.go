package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const indexedPrefixBatchLimit = 4096

type indexedStateKVEntry struct {
	domain    kvdomains.KVDomain
	rawKey    []byte
	latestKey []byte
}

type indexedDomainKey struct {
	domain kvdomains.KVDomain
	key    string
}

// iterateStateDomainChangesForOwnerInBlockContext visits canonical (including
// seq>0 repaired) StateDomainChange rows for a single owner in blockNum.
// For normal packed blocks (seq==0 only), it uses the owner-span sidecar
// (iterateHistoryOwnerSpans) or zero-alloc borrowed streaming
// (iteratePersistedStateDomainChangeBlockBorrowedWithScratch) instead of
// allocating and reflection-decoding all rows of all owners in the block.
// Callers retaining any matched row MUST clone it because scratch is reused.
func iterateStateDomainChangesForOwnerInBlockContext(
	ctx context.Context,
	db StateKVHistoryReader,
	blockNum uint64,
	owner common.Address,
	scratch *StateDomainChange,
	seq0Buf *[]byte,
	fn func(*StateDomainChange) (bool, error),
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	prefix := stateChangeSetBlockPrefix(blockNum)
	it := db.NewIterator(prefix, nil)
	var (
		haveSeq0 bool
		repairs  map[uint64]*StateDomainChange
	)
	for {
		if err := ctx.Err(); err != nil {
			it.Release()
			return err
		}
		if !it.Next() {
			break
		}
		key := it.Key()
		if !bytes.HasPrefix(key, prefix) || len(key) != len(stateChangeSetPrefix)+16 {
			continue
		}
		seq := binary.BigEndian.Uint64(key[len(stateChangeSetPrefix)+8:])
		if seq == 0 {
			if seq0Buf != nil {
				*seq0Buf = append((*seq0Buf)[:0], it.Value()...)
			}
			haveSeq0 = true
			continue
		}
		row, err := decodePersistedStateDomainChange(it.Value(), blockNum, seq)
		if err != nil {
			it.Release()
			return err
		}
		if repairs == nil {
			repairs = make(map[uint64]*StateDomainChange)
		}
		repairs[seq] = row
	}
	iterErr := it.Error()
	it.Release()
	if iterErr != nil {
		return iterErr
	}
	if !haveSeq0 && len(repairs) == 0 {
		return nil
	}

	var seq0Value []byte
	if haveSeq0 && seq0Buf != nil {
		seq0Value = *seq0Buf
	}
	selected := func(candidate common.Address) bool { return candidate == owner }

	if len(repairs) == 0 {
		used, err := iterateHistoryOwnerSpans(ctx, db, seq0Value, blockNum, selected, scratch, fn)
		if err != nil {
			return err
		}
		if used {
			return nil
		}
		_, err = iteratePersistedStateDomainChangeBlockBorrowedWithScratch(seq0Value, blockNum, scratch, func(row *StateDomainChange) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if row.Owner != owner {
				return true, nil
			}
			return fn(row)
		}, db)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isStateHistorySharedPack(seq0Value) {
			return err
		}
		row, legacyErr := decodePersistedStateDomainChange(seq0Value, blockNum, 0)
		if legacyErr != nil {
			return err
		}
		if row.Owner == owner {
			_, err := fn(row)
			return err
		}
		return nil
	}

	// Repaired block (seq > 0 present): merge seq0 owner rows with repairs in seq order.
	rowsBySeq := make(map[uint64]*StateDomainChange, len(repairs)+8)
	if haveSeq0 {
		collectOwner := func(row *StateDomainChange) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if row.Owner == owner {
				rowsBySeq[row.Seq] = cloneStateDomainChange(row)
			}
			return true, nil
		}
		used, err := iterateHistoryOwnerSpans(ctx, db, seq0Value, blockNum, selected, scratch, collectOwner)
		if err != nil {
			return err
		}
		if !used {
			_, err = iteratePersistedStateDomainChangeBlockBorrowedWithScratch(seq0Value, blockNum, scratch, collectOwner, db)
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if isStateHistorySharedPack(seq0Value) {
				return err
			}
			clear(rowsBySeq)
			row, legacyErr := decodePersistedStateDomainChange(seq0Value, blockNum, 0)
			if legacyErr != nil {
				return err
			}
			if row.Owner == owner {
				rowsBySeq[0] = row
			}
		}
	}
	for seq, row := range repairs {
		if row.Owner == owner {
			rowsBySeq[seq] = row
		} else {
			delete(rowsBySeq, seq)
		}
	}
	seqs := make([]uint64, 0, len(rowsBySeq))
	for seq := range rowsBySeq {
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for _, seq := range seqs {
		if err := ctx.Err(); err != nil {
			return err
		}
		cont, err := fn(rowsBySeq[seq])
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

// readFirstIndexedStateKVEntriesBatch resolves the earliest hot KV-latest
// mutation in [from, to] & (targetTx, headTx] for a batch of (domain, key)
// entries sharing one (owner, generation). It leverages StateHistoryHotTailCache
// solid-posting proofs, merges equal candidate blocks across all entries in the
// batch, and decodes each distinct candidate block at most once via
// owner-spans / zero-alloc borrowed streaming.
func readFirstIndexedStateKVEntriesBatch(
	ctx context.Context,
	db StateKVHistoryReader,
	from, to, targetTx, headTx uint64,
	owner common.Address,
	generation uint64,
	entries []indexedStateKVEntry,
	onHit func(entry indexedStateKVEntry, hit *StateDomainChange),
) error {
	if from > to || len(entries) == 0 {
		return ctx.Err()
	}
	// Deduplicate (domain, key) entries so repeated domains or keys cannot leave
	// shadowed duplicates in waitMap/pending.
	if len(entries) > 1 {
		seen := make(map[indexedDomainKey]struct{}, len(entries))
		dedup := make([]indexedStateKVEntry, 0, len(entries))
		for _, e := range entries {
			dk := indexedDomainKey{domain: e.domain, key: string(e.rawKey)}
			if _, dup := seen[dk]; dup {
				continue
			}
			seen[dk] = struct{}{}
			dedup = append(dedup, e)
		}
		entries = dedup
	}
	var (
		scratch StateDomainChange
		seq0Buf []byte
	)

	scanPending := func(pending map[int]uint64, endBlock uint64, resolved map[int]bool, hits map[int]*StateDomainChange, skipped map[int]bool) error {
		for len(pending) > 0 {
			groups := make(map[uint64][]int)
			for idx, start := range pending {
				if err := ctx.Err(); err != nil {
					return err
				}
				var block uint64
				ok := false
				err := iterateStateChangePostingCandidatesContext(ctx, db, entries[idx].latestKey, start, endBlock, func(candidate uint64) (bool, error) {
					block, ok = candidate, true
					return false, nil
				})
				if err != nil {
					return err
				}
				if !ok {
					delete(pending, idx)
					continue
				}
				groups[block] = append(groups[block], idx)
			}
			if len(groups) == 0 {
				break
			}
			blocks := make([]uint64, 0, len(groups))
			for block := range groups {
				blocks = append(blocks, block)
			}
			sort.Slice(blocks, func(i, j int) bool { return blocks[i] < blocks[j] })
			for _, block := range blocks {
				waiting := groups[block]
				waitMap := make(map[indexedDomainKey]int, len(waiting))
				for _, idx := range waiting {
					waitMap[indexedDomainKey{domain: entries[idx].domain, key: string(entries[idx].rawKey)}] = idx
				}
				if err := iterateStateDomainChangesForOwnerInBlockContext(ctx, db, block, owner, &scratch, &seq0Buf, func(row *StateDomainChange) (bool, error) {
					if row.FlatDomain != StateFlatDomainKVLatest || row.Owner != owner || row.Generation != generation {
						return true, nil
					}
					dk := indexedDomainKey{domain: row.Domain, key: string(row.Key)}
					idx, ok := waitMap[dk]
					if !ok {
						return true, nil
					}
					if !stateDomainChangeInTxWindow(row, targetTx, headTx) {
						if skipped != nil {
							skipped[idx] = true
						}
						return true, nil
					}
					cloned := cloneStateDomainChange(row)
					onHit(entries[idx], cloned)
					if resolved != nil {
						resolved[idx] = true
					}
					if hits != nil {
						hits[idx] = cloned
					}
					delete(waitMap, dk)
					delete(pending, idx)
					return len(waitMap) > 0, nil
				}); err != nil {
					return err
				}
				for _, idx := range waitMap {
					if skipped != nil {
						skipped[idx] = true
					}
					if block == ^uint64(0) || block >= endBlock {
						delete(pending, idx)
					} else {
						pending[idx] = block + 1
					}
				}
			}
		}
		return ctx.Err()
	}

	resolved := make(map[int]bool, len(entries))
	// Restrict shared solidPosting cache (keyed by 20-byte AccountID latestKey)
	// to canonical TRON 0x41 addresses so aliased non-0x41 prefixes can neither
	// read nor poison negative proofs for canonical owners.
	if view, ok := db.(*stateHistoryQueryTailView); ok && view.hotCache != nil && view.solidBlock > 0 && owner[0] == 0x41 {
		prunedHotTx, _, _ := ReadStageProgress(db, StageSnapshotHotPrune)
		immutableEnd := min(to, view.solidBlock)
		if from <= immutableEnd && targetTx >= prunedHotTx {
			pending := make(map[int]uint64, len(entries))
			queriedFrom := make(map[int]uint64, len(entries))
			postingGens := make(map[int]uint64, len(entries))
			for idx, entry := range entries {
				hit, okResolved, resumeFrom, postingGen := view.hotCache.lookupSolidPostingWithPruneTx(entry.latestKey, from, immutableEnd, targetTx, headTx, prunedHotTx)
				if okResolved && (hit == nil || hit.Owner == owner) {
					if hit != nil {
						onHit(entry, hit)
						resolved[idx] = true
					}
					continue
				}
				if !okResolved {
					pending[idx] = resumeFrom
					queriedFrom[idx] = resumeFrom
					postingGens[idx] = postingGen
				} else {
					pending[idx] = from
				}
			}
			if len(pending) > 0 {
				hits := make(map[int]*StateDomainChange, len(pending))
				skipped := make(map[int]bool)
				if err := scanPending(pending, immutableEnd, resolved, hits, skipped); err != nil {
					return err
				}
				if ctx.Err() == nil {
					for idx, resumeFrom := range queriedFrom {
						if skipped[idx] {
							continue
						}
						view.hotCache.recordSolidPostingWithPruneTx(postingGens[idx], entries[idx].latestKey, from, resumeFrom, immutableEnd, prunedHotTx, hits[idx])
					}
				}
			}
			if immutableEnd >= to || len(resolved) == len(entries) {
				return ctx.Err()
			}
			from = immutableEnd + 1
		}
	}

	pending := make(map[int]uint64, len(entries)-len(resolved))
	for idx := range entries {
		if !resolved[idx] {
			pending[idx] = from
		}
	}
	return scanPending(pending, to, resolved, nil, nil)
}

// Posting seeks return candidates, never values. Merge equal candidate blocks
// before decoding canonical repaired rows, so a batch of properties does not
// decompress and scan the same block separately for every key. False positives
// continue from the following block; keys with no posting remain eligible for
// the caller's independent unindexed-tail scan.
func readFirstIndexedStateKVBatch(ctx context.Context, db StateKVHistoryReader, from, to, targetTx, headTx uint64, owner common.Address, generation uint64, domain kvdomains.KVDomain, wanted map[string][]byte, first map[string]*StateDomainChange) error {
	if from > to || len(wanted) == 0 {
		return ctx.Err()
	}
	entries := make([]indexedStateKVEntry, 0, len(wanted))
	for _, rawKey := range wanted {
		entries = append(entries, indexedStateKVEntry{
			domain:    domain,
			rawKey:    rawKey,
			latestKey: StateKVLatestCommitmentKey(owner, generation, domain, rawKey),
		})
	}
	return readFirstIndexedStateKVEntriesBatch(ctx, db, from, to, targetTx, headTx, owner, generation, entries, func(entry indexedStateKVEntry, hit *StateDomainChange) {
		k := string(entry.rawKey)
		first[k] = hit
		delete(wanted, k)
	})
}
