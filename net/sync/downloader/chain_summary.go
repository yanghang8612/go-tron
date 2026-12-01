// Package downloader will host the per-session block downloader extracted
// from net/sync.go in slice 4 of the refactor. For slice 1 it only carries
// the two pure helpers — BuildChainSummary and FindCommonBlock — that
// today live as methods on SyncService but do not touch sync state.
package downloader

import (
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
)

// MaxSyncChainIDs is the maximum locator length accepted by java-tron.
const MaxSyncChainIDs = 30

// BuildChainSummary creates an exponentially-spaced list of block IDs from
// `chain` anchored down to genesis (0), used in SYNC_BLOCK_CHAIN messages.
func BuildChainSummary(chain *core.BlockChain) []types.BlockID {
	return BuildChainSummaryFrom(chain, 0)
}

// BuildChainSummaryFrom creates an exponentially-spaced list of block IDs from
// `chain` down to `low` (clamped to [0, headNum]), matching java-tron's
// `SyncService.getBlockChainSummary` anchored at `solidBlockNum`.
func BuildChainSummaryFrom(chain *core.BlockChain, low uint64) []types.BlockID {
	head := chain.CurrentBlock()
	headNum := head.Number()
	if low > headNum {
		low = headNum
	}

	summary := make([]types.BlockID, 0, MaxSyncChainIDs)
	step := uint64(1)
	num := headNum

	for {
		if bid, ok := chain.BlockIDByNumber(num); ok {
			summary = append(summary, bid)
		}
		if num <= low {
			break
		}
		if num-low <= step || len(summary) == MaxSyncChainIDs-1 {
			num = low
		} else {
			num -= step
		}
		// Double step each time for exponential backoff
		step *= 2
	}

	// Reverse to ascending order: java-tron expects oldest first.
	for i, j := 0, len(summary)-1; i < j; i, j = i+1, j-1 {
		summary[i], summary[j] = summary[j], summary[i]
	}
	return summary
}

// FindCommonBlock finds the highest block in peerSummary that exists in
// `chain`. It is order-independent: java-tron summaries are oldest-first, but
// older tests and defensive callers may supply newest-first. Returns 0
// (genesis) when no positive-height entry matches.
func FindCommonBlock(chain *core.BlockChain, peerSummary []types.BlockID) uint64 {
	headNum := chain.CurrentBlock().Number()
	best := uint64(0)
	for _, bid := range peerSummary {
		number := bid.Number()
		if number <= best || number > headNum {
			continue
		}
		local, ok := chain.BlockIDByNumber(number)
		if ok && local.Hash == bid.Hash {
			best = number
		}
	}
	return best
}
