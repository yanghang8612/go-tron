package main

import (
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
	"github.com/urfave/cli/v2"
)

const (
	freezerTableSize             = 2 * 1024 * 1024 * 1024
	epochBlockMetadataOverheadB  = 128
)

// freezerChainEpochSource adapts *core.BlockChain to chainfreezer.ChainEpochSource
// with accurate, zero-drift reclaimed unfrozen-byte accounting.
type freezerChainEpochSource struct {
	chain *core.BlockChain

	mu            sync.Mutex
	lastFrozenEnd uint64
	lastBlockRead uint64
	lastInfosRead uint64
	curEpochBytes uint64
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
	return rawdb.ReadBlockHashByNumberStrict(a.chain.ChainDB(), number)
}

func (a *freezerChainEpochSource) ReadBlockStateRootRaw(hash tcommon.Hash) ([]byte, error) {
	data, _, err := rawdb.ReadBlockStateRootRawStrict(a.chain.ChainDB(), hash)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (a *freezerChainEpochSource) ReceiptLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return a.chain.ChainDB().EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock)
}

func (a *freezerChainEpochSource) DirectV2RawReadsOwned() bool {
	if a == nil || a.chain == nil {
		return false
	}
	owned, ok := a.chain.DB().(pointread.OwnedKeyValueReader)
	return ok && owned.GetReturnsOwnedBytes()
}

func (a *freezerChainEpochSource) OnEpochFrozen(epochEnd uint64) {
	if a == nil || a.chain == nil {
		return
	}
	a.mu.Lock()
	readBytes := a.curEpochBytes
	a.curEpochBytes = 0
	a.lastBlockRead = 0
	a.lastInfosRead = 0
	prevEnd := a.lastFrozenEnd
	if epochEnd > a.lastFrozenEnd {
		a.lastFrozenEnd = epochEnd
	}
	a.mu.Unlock()

	if epochEnd <= prevEnd {
		a.chain.OnEpochFrozen(epochEnd, 0)
		return
	}

	cur := a.chain.UnfrozenChainBytes()
	var head uint64
	if hb := a.chain.CurrentBlock(); hb != nil {
		head = hb.Number()
	}
	var reclaimed uint64
	switch {
	case head < epochEnd:
		reclaimed = cur
	default:
		frozenSpan := epochEnd - prevEnd
		totalSpan := head - prevEnd + 1
		prop := mulDivUint64(cur, frozenSpan, totalSpan)
		reclaimed = max(readBytes, prop)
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
