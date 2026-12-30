package main

import (
	"context"
	"fmt"
	"math/bits"
	"os"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/urfave/cli/v2"
)

const (
	freezerTableSize            = 2 * 1024 * 1024 * 1024
	epochBlockMetadataOverheadB = 128
)

// Epoch publication uses Java protobuf identity, including for historical
// blocks whose raw_data fields were encoded in a different order.
func readCanonicalJavaBlockHashByNumberStrict(chainDB ethdb.KeyValueReader, number uint64) (tcommon.Hash, bool, error) {
	raw, ok, err := rawdb.ReadBlockRawStrict(chainDB, number)
	if err != nil {
		return tcommon.Hash{}, false, err
	}
	if !ok {
		return rawdb.ReadBlockHashByNumberStrict(chainDB, number)
	}
	n, hash, err := types.ExtractBlockWireHeader(context.Background(), raw)
	if err != nil {
		return tcommon.Hash{}, true, fmt.Errorf("canonical block %d: %w", number, err)
	}
	if n != number {
		return tcommon.Hash{}, true, fmt.Errorf("canonical block %d contains height %d", number, n)
	}
	return hash, true, nil
}

// freezerChainEpochSource adapts *core.BlockChain to chainfreezer.ChainEpochSource
// with accurate, zero-drift reclaimed unfrozen-byte accounting.
type freezerChainEpochSource struct {
	chain *core.BlockChain

	mu                       sync.Mutex
	lastFrozenEnd            uint64
	lastBlockRead            uint64
	lastInfosRead            uint64
	curEpochBytes            uint64
	sampledEnd, sampledBytes uint64
}

var _ chainfreezer.ChainEpochSource = (*freezerChainEpochSource)(nil)

func newFreezerChainEpochSource(chain *core.BlockChain, initialFrozenEnd uint64) chainfreezer.ChainEpochSource {
	return &freezerChainEpochSource{
		chain:         chain,
		lastFrozenEnd: initialFrozenEnd,
	}
}

func (a *freezerChainEpochSource) LatestSolidifiedBlockNum() int64 {
	return a.chain.DynProps().LatestSolidifiedBlockNum()
}

func (a *freezerChainEpochSource) DB() ethdb.KeyValueStore {
	return a.chain.DB()
}

func (a *freezerChainEpochSource) ReadBlockRawStrict(number uint64) ([]byte, bool, error) {
	raw, ok, err := rawdb.ReadBlockRawStrict(a.chain.DB(), number)
	if err == nil && ok {
		a.mu.Lock()
		if number <= a.lastBlockRead {
			// Epoch retry restarted from an earlier block: reset accumulator so
			// retries never double-count reclaimed bytes.
			a.curEpochBytes = 0
			a.lastInfosRead = 0
		}
		a.lastBlockRead = number
		a.curEpochBytes += uint64(len(raw)) + epochBlockMetadataOverheadB
		a.mu.Unlock()
	}
	return raw, ok, err
}

func (a *freezerChainEpochSource) ReadTransactionInfosRawStrict(number uint64) ([]byte, bool, error) {
	raw, ok, err := rawdb.ReadTransactionInfosRawStrict(a.chain.DB(), number)
	if err == nil && ok {
		a.mu.Lock()
		if number >= a.lastInfosRead {
			a.lastInfosRead = number
			a.curEpochBytes += uint64(len(raw))
		}
		a.mu.Unlock()
	}
	return raw, ok, err
}

func (a *freezerChainEpochSource) ReadBlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	return readCanonicalJavaBlockHashByNumberStrict(a.chain.ChainDB(), number)
}

func (a *freezerChainEpochSource) ReadBlockStateRootRaw(hash tcommon.Hash) ([]byte, error) {
	data, _, err := rawdb.ReadBlockStateRootRawStrict(a.chain.ChainDB(), hash)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (a *freezerChainEpochSource) ReceiptLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if estimate, ok := hotRangeBytes(a.chain.DB(), fromBlock, toBlock, 64); ok {
		a.mu.Lock()
		a.sampledEnd, a.sampledBytes = toBlock+1, estimate
		a.mu.Unlock()
	}
	return a.chain.ChainDB().EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock)
}

func (a *freezerChainEpochSource) DirectV2RawReadsOwned() bool {
	if a == nil || a.chain == nil {
		return false
	}
	owned, ok := a.chain.DB().(pointread.OwnedKeyValueReader)
	return ok && owned.GetReturnsOwnedBytes()
}

// hotRangeBytes measures a short tail exactly and stratifies larger ranges
// across both endpoints. Never count an unreadable block as zero bytes.
func hotRangeBytes(db ethdb.KeyValueReader, from, to, limit uint64) (uint64, bool) {
	if to < from || limit == 0 {
		return 0, false
	}
	span := to - from + 1
	samples := min(span, limit)
	var total uint64
	for i := uint64(0); i < samples; i++ {
		n := from + mulDivUint64(i, span-1, samples-1)
		body, ok, err := rawdb.ReadBlockRawStrict(db, n)
		if err != nil || !ok {
			return 0, false
		}
		infos, _, err := rawdb.ReadTransactionInfosRawStrict(db, n)
		if err != nil {
			return 0, false
		}
		total += uint64(len(body)+len(infos)) + epochBlockMetadataOverheadB
	}
	return mulDivUint64(total, span, samples), true
}

func (a *freezerChainEpochSource) OnEpochFrozen(epochEnd uint64) {
	a.finishEpoch(epochEnd, 0, false)
}

func (a *freezerChainEpochSource) OnEpochFrozenWithBytes(epochEnd, reclaimedHotBytes uint64) {
	a.finishEpoch(epochEnd, reclaimedHotBytes, true)
}

func (a *freezerChainEpochSource) finishEpoch(epochEnd, reclaimed uint64, exact bool) {
	if a == nil || a.chain == nil {
		return
	}
	a.mu.Lock()
	if epochEnd <= a.lastFrozenEnd {
		a.mu.Unlock()
		return
	}
	a.lastFrozenEnd = epochEnd
	readBytes := a.curEpochBytes
	sample, sampleEnd := a.sampledBytes, a.sampledEnd
	a.lastInfosRead, a.lastBlockRead, a.curEpochBytes, a.sampledBytes = 0, 0, 0, 0
	a.mu.Unlock()
	if !exact {
		reclaimed = readBytes
		cur := a.chain.UnfrozenChainBytes()
		if head := a.chain.CurrentBlock(); head != nil {
			if head.Number() < epochEnd {
				reclaimed = cur
			} else if readBytes == 0 {
				// The finalizer usually reads its own pinned snapshot. Rebase against
				// the actual remaining tail instead of assuming uniform epoch sizes.
				span := head.Number() - epochEnd + 1
				samples := uint64(64)
				if span <= 4096 {
					samples = span
				}
				if want, ok := hotRangeBytes(a.chain.DB(), epochEnd, head.Number(), samples); ok {
					reclaimed = cur - min(cur, want)
				} else if sampleEnd == epochEnd {
					reclaimed = min(cur, sample)
				}
			}
		}
	}
	a.chain.OnEpochFrozen(epochEnd, reclaimed)
}

func (a *freezerChainEpochSource) UnfrozenChainBytes() uint64 {
	if a == nil || a.chain == nil {
		return 0
	}
	return a.chain.UnfrozenChainBytes()
}

func mulDivUint64(a, b, denom uint64) uint64 {
	if a == 0 || b == 0 || denom == 0 {
		return 0
	}
	hi, lo := bits.Mul64(a, b)
	if hi >= denom {
		return ^uint64(0)
	}
	q, _ := bits.Div64(hi, lo, denom)
	return q
}

// snapshotAncientStore adapts *rawdbfreezer.Freezer to
// statesnapshots.ChainFreezerAncientStore (plus windowed V2 expiry advance) for
// `gtron snapshot restore` / `gtron snapshot bootstrap`.
type snapshotAncientStore struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

var _ statesnapshots.ChainFreezerAncientStore = (*snapshotAncientStore)(nil)

func newSnapshotAncientStore(f *rawdbfreezer.Freezer) statesnapshots.ChainFreezerAncientStore {
	if f == nil {
		return nil
	}
	return &snapshotAncientStore{
		AncientReader: rawdb.NewFreezerReader(f),
		f:             f,
	}
}

func (s *snapshotAncientStore) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}

func (s *snapshotAncientStore) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}

func (s *snapshotAncientStore) Sync() error {
	return s.f.Sync()
}

func (s *snapshotAncientStore) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}

func makeEpochRunnerConfig(ctx *cli.Context) chainfreezer.EpochRunnerConfig {
	cfg := chainfreezer.DefaultEpochRunnerConfig()
	if ctx == nil {
		return cfg
	}
	cfg.Enabled = !ctx.Bool("freezer.disable")
	if ctx.IsSet("freezer.interval") {
		cfg.Interval = ctx.Duration("freezer.interval")
	}
	if ctx.IsSet("freezer.margin") {
		cfg.MarginBlocks = ctx.Uint64("freezer.margin")
	}
	return cfg
}

func shouldOpenFreezer(path string, enabled bool) bool {
	if enabled {
		return true
	}
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func defaultFreezerInterval() time.Duration {
	return chainfreezer.DefaultEpochRunnerConfig().Interval
}

func defaultFreezerMargin() uint64 {
	return chainfreezer.DefaultEpochRunnerConfig().MarginBlocks
}
