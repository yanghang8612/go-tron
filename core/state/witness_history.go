package state

import (
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// PrefetchWitnessScheduleAt batch-warms both the registered witness index and
// the active witness list in a single cold-history pass.
func (r *PersistentHistoryReader) PrefetchWitnessScheduleAt(blockNum uint64) error {
	return r.PrefetchAccountKVAt(
		tcommon.SystemAccountAddress,
		kvdomains.SystemWitnessSchedule,
		[][]byte{witnessScheduleIndexKey, witnessScheduleActiveKey},
		blockNum,
	)
}

// PrefetchWitnessesAt batch-warms WitnessCapsule history lookups across all
// witness owners in bounded chunks via prefetchFirst so ListWitnessesAt shares
// immutable segment/accessor opens across hundreds of witnesses. Strictly
// advisory: context cancellation aborts immediately while non-ctx errors fall
// back to demand WitnessAt reads.
func (r *PersistentHistoryReader) PrefetchWitnessesAt(addrs []tcommon.Address, blockNum uint64) error {
	if err := r.contextError(); err != nil {
		return err
	}
	if r == nil || len(addrs) == 0 || !r.firstMemoPinned || !r.hotHistoryBounded || blockNum >= r.headNum {
		return nil
	}
	if _, ok := r.coldHistory.(stateDomainChangeColdMixedHistory); !ok {
		return nil
	}
	target, err := r.stateTxNumAtBlockEnd(blockNum)
	if err != nil {
		return r.contextError()
	}
	head, err := r.stateTxNumAtBlockEnd(r.headNum)
	if err != nil {
		return r.contextError()
	}
	if !r.coldHistoryOverlapsRange(target, head) {
		return nil
	}
	latest, err := r.latestAtHead()
	if err != nil {
		return r.contextError()
	}

	// Fast path: almost every witness has headGen == 0, which proves historical
	// generation == 0 with zero cold queries. Batch any rare headGen > 0
	// generation lookups first.
	var genQueries []snapshots.StateHistoryQuery
	headGens := make([]uint64, len(addrs))
	for i, addr := range addrs {
		if err := r.contextError(); err != nil {
			return err
		}
		hg, _, gerr := latest.KVGeneration(addr)
		if gerr != nil {
			return r.contextError()
		}
		headGens[i] = hg
		if hg > 0 {
			genQueries = append(genQueries, snapshots.StateHistoryQuery{
				FlatDomain: rawdb.StateFlatDomainKVGeneration,
				Owner:      addr,
			})
		}
	}
	for start := 0; start < len(genQueries); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return err
		}
		end := min(len(genQueries), start+historyKVBatchChunkSize)
		if err := r.prefetchFirstWithLimit(target, head, genQueries[start:end], end-start); err != nil {
			return r.contextError()
		}
	}

	for start := 0; start < len(addrs); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return err
		}
		end := min(len(addrs), start+historyKVBatchChunkSize)
		chunk := addrs[start:end]
		queries := make([]snapshots.StateHistoryQuery, 0, len(chunk))
		for i, addr := range chunk {
			var gen uint64
			if headGens[start+i] > 0 {
				var gerr error
				gen, gerr = r.accountKVGenerationAsOfTxNum(addr, target, head)
				if gerr != nil {
					return r.contextError()
				}
			}
			queries = append(queries, snapshots.StateHistoryQuery{
				FlatDomain: rawdb.StateFlatDomainKVLatest,
				Owner:      addr,
				Generation: gen,
				Domain:     kvdomains.WitnessCapsule,
				Key:        rawdb.WitnessCapsuleStateKey(addr),
			})
		}
		if err := r.prefetchFirstWithLimit(target, head, queries, len(queries)); err != nil {
			return r.contextError()
		}
	}
	return r.contextError()
}

// WitnessIndexAt reconstructs the registered witness index at the end of
// blockNum.
func (r *PersistentHistoryReader) WitnessIndexAt(blockNum uint64) ([]tcommon.Address, error) {
	raw, ok, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemWitnessSchedule, witnessScheduleIndexKey, blockNum)
	if err != nil || !ok {
		return nil, err
	}
	return decodeAddressListStrict(fmt.Sprintf("decode witness index at block %d", blockNum), raw)
}

// ActiveWitnessesAt reconstructs the active witness set at the end of blockNum.
func (r *PersistentHistoryReader) ActiveWitnessesAt(blockNum uint64) ([]tcommon.Address, error) {
	raw, ok, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemWitnessSchedule, witnessScheduleActiveKey, blockNum)
	if err != nil || !ok {
		return nil, err
	}
	return decodeAddressListStrict(fmt.Sprintf("decode active witness list at block %d", blockNum), raw)
}

// WitnessAt reconstructs a witness capsule at the end of blockNum.
func (r *PersistentHistoryReader) WitnessAt(addr tcommon.Address, blockNum uint64) (*types.Witness, error) {
	raw, ok, err := r.AccountKVAt(addr, kvdomains.WitnessCapsule, rawdb.WitnessCapsuleStateKey(addr), blockNum)
	if err != nil || !ok {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty WitnessAt row at block %d", blockNum)
	}
	pb := new(corepb.Witness)
	if err := statecodec.Unmarshal(raw, pb); err != nil {
		return nil, fmt.Errorf("decode witness at block %d: %w", blockNum, err)
	}
	return types.NewWitnessFromPB(pb), nil
}

// VotesIndexAt reconstructs the pending vote-state voter index at the end of
// blockNum, batch-reading index pages instead of scanning them serially.
func (r *PersistentHistoryReader) VotesIndexAt(blockNum uint64) ([]tcommon.Address, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	raw, ok, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.WitnessVoteState, votesStoreIndexKey, blockNum)
	if err != nil {
		return nil, fmt.Errorf("decode votes index at block %d: %w", blockNum, err)
	}
	if !ok {
		return nil, nil
	}
	n, err := decodeVotesIndexCount(raw)
	if err != nil {
		return nil, fmt.Errorf("decode votes index at block %d: %w", blockNum, err)
	}
	if n == 0 {
		return nil, nil
	}
	totalPages := (n-1)/votesIndexPageEntries + 1
	// Never preallocate directly from an untrusted/corrupt persisted count n
	// before validating that backing pages actually exist.
	const (
		maxInitialVotesIndexCap   = 4096
		initialVotesIndexPageSpan = 64
	)
	initialCap := n
	if initialCap > maxInitialVotesIndexCap {
		initialCap = maxInitialVotesIndexCap
	}
	all := make([]tcommon.Address, 0, initialCap)
	for startPage := uint64(0); startPage < totalPages; {
		if err := r.contextError(); err != nil {
			return nil, fmt.Errorf("decode votes index at block %d: %w", blockNum, err)
		}
		chunkPages := uint64(historyKVBatchChunkSize)
		if startPage == 0 && chunkPages > initialVotesIndexPageSpan {
			chunkPages = initialVotesIndexPageSpan
		}
		remPages := totalPages - startPage
		if chunkPages > remPages {
			chunkPages = remPages
		}
		endPage := startPage + chunkPages
		keys := make([][]byte, chunkPages)
		for p := startPage; p < endPage; p++ {
			keys[p-startPage] = rawdb.VotesIndexPageStateKey(p)
		}
		vals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.WitnessVoteState, keys, blockNum)
		if err != nil {
			return nil, fmt.Errorf("decode votes index at block %d: %w", blockNum, err)
		}
		for p := startPage; p < endPage; p++ {
			offset := p * votesIndexPageEntries
			pageRaw, pageOK := vals[string(keys[p-startPage])]
			entries, err := decodeVotesIndexPage(pageRaw, pageOK, p, min(n-offset, votesIndexPageEntries))
			if err != nil {
				return nil, fmt.Errorf("decode votes index at block %d: %w", blockNum, err)
			}
			all = append(all, entries...)
		}
		startPage = endPage
	}
	return uniqueVoters(all), nil
}

// VotesAt reconstructs a voter's pending vote-state record at the end of
// blockNum.
func (r *PersistentHistoryReader) VotesAt(addr tcommon.Address, blockNum uint64) (*corepb.Votes, error) {
	raw, ok, err := r.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.WitnessVoteState, votesStoreKey(addr), blockNum)
	if err != nil || !ok {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty VotesAt row at block %d", blockNum)
	}
	votes := &corepb.Votes{}
	if err := statecodec.Unmarshal(raw, votes); err != nil {
		return nil, fmt.Errorf("decode votes at block %d: %w", blockNum, err)
	}
	return votes, nil
}

// PendingVoteDeltasAt nets the rooted pending vote-state records into
// per-witness vote deltas at the end of blockNum, batch-reading voter vote
// rows in bounded chunks.
func (r *PersistentHistoryReader) PendingVoteDeltasAt(blockNum uint64) (map[tcommon.Address]int64, bool, error) {
	voters, err := r.VotesIndexAt(blockNum)
	if err != nil || len(voters) == 0 {
		return nil, false, err
	}
	deltas := make(map[tcommon.Address]int64)
	hasRecords := false
	for start := 0; start < len(voters); start += historyKVBatchChunkSize {
		if err := r.contextError(); err != nil {
			return nil, false, err
		}
		end := min(len(voters), start+historyKVBatchChunkSize)
		chunk := voters[start:end]
		keys := make([][]byte, len(chunk))
		for i, voter := range chunk {
			keys[i] = votesStoreKey(voter)
		}
		vals, err := r.AccountKVBatchAt(tcommon.SystemAccountAddress, kvdomains.WitnessVoteState, keys, blockNum)
		if err != nil {
			return nil, false, err
		}
		for i := range chunk {
			raw, ok := vals[string(keys[i])]
			if !ok {
				continue
			}
			if len(raw) == 0 {
				return nil, false, fmt.Errorf("empty PendingVoteDeltasAt row at block %d", blockNum)
			}
			votes := &corepb.Votes{}
			if err := statecodec.Unmarshal(raw, votes); err != nil {
				return nil, false, fmt.Errorf("decode votes at block %d: %w", blockNum, err)
			}
			for _, vote := range votes.OldVotes {
				if vote == nil {
					continue
				}
				addr := tcommon.BytesToAddress(vote.VoteAddress)
				deltas[addr] -= vote.VoteCount
			}
			for _, vote := range votes.NewVotes {
				if vote == nil {
					continue
				}
				addr := tcommon.BytesToAddress(vote.VoteAddress)
				deltas[addr] += vote.VoteCount
			}
			hasRecords = len(deltas) > 0
		}
	}
	return deltas, hasRecords, nil
}
