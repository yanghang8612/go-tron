package main

import (
	"context"
	"os"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/urfave/cli/v2"
)

const freezerTableSize = 2 * 1024 * 1024 * 1024

type freezerChainSource struct {
	chain *core.BlockChain
}

func newFreezerChainSource(chain *core.BlockChain) chainfreezer.ChainSource {
	return &freezerChainSource{chain: chain}
}

func (a *freezerChainSource) LatestSolidifiedBlockNum() int64 {
	return a.chain.DynProps().LatestSolidifiedBlockNum()
}

func (a *freezerChainSource) DB() ethdb.KeyValueStore {
	return a.chain.DB()
}

func (a *freezerChainSource) ReadBlockRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadBlockRawStrict(a.chain.DB(), number)
}

func (a *freezerChainSource) ReadTransactionInfosRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadTransactionInfosRawStrict(a.chain.DB(), number)
}

func (a *freezerChainSource) ReadBlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(a.chain.ChainDB(), number)
}

func (a *freezerChainSource) ReadBlockStateRootRaw(hash tcommon.Hash) ([]byte, error) {
	data, _, err := rawdb.ReadBlockStateRootRawStrict(a.chain.ChainDB(), hash)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (a *freezerChainSource) ReceiptLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return a.chain.ChainDB().EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock)
}

func (a *freezerChainSource) DirectV2RawReadsOwned() bool {
	if a == nil || a.chain == nil {
		return false
	}
	owned, ok := a.chain.DB().(pointread.OwnedKeyValueReader)
	return ok && owned.GetReturnsOwnedBytes()
}

type freezerStore struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

var _ interface {
	AncientNoCopy(string, uint64) ([]byte, error)
	TransactionIndexTail() uint64
	HasPendingV2ExpiryCleanup() bool
	HasUnresolvedV2Publication() bool
	CompactTransactionIndexTailContext(context.Context) (bool, error)
	CompactTransactionIndexTailWithStatsContext(context.Context) (rawdbfreezer.TransactionIndexCompactStats, error)
	HasBoundedTransactionIndexCompaction(uint64) bool
	CompactTransactionIndexBoundedContext(context.Context, uint64) (bool, error)
	CompactTransactionIndexBoundedWithStatsContext(context.Context, uint64) (rawdbfreezer.TransactionIndexCompactStats, error)
} = (*freezerStore)(nil)

func newFreezerStore(f *rawdbfreezer.Freezer) chainfreezer.FreezerStore {
	if f == nil {
		return nil
	}
	return &freezerStore{AncientReader: rawdb.NewFreezerReader(f), f: f}
}

func (s *freezerStore) AncientNoCopy(kind string, number uint64) ([]byte, error) {
	if nc, ok := s.AncientReader.(interface {
		AncientNoCopy(kind string, number uint64) ([]byte, error)
	}); ok {
		return nc.AncientNoCopy(kind, number)
	}
	return s.Ancient(kind, number)
}

func (s *freezerStore) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}

func (s *freezerStore) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}

func (s *freezerStore) Sync() error {
	return s.f.Sync()
}

func (s *freezerStore) V2Coverage() uint64 {
	return s.f.V2Coverage()
}

func (s *freezerStore) V2Tail() uint64 {
	return s.f.V2Tail()
}

func (s *freezerStore) ExpirableV2Tail(targetTail uint64) uint64 {
	return s.f.ExpirableV2Tail(targetTail)
}

func (s *freezerStore) Tail() (uint64, error) {
	return s.f.Tail()
}

func (s *freezerStore) ExpireV2Tail(targetTail uint64) (uint64, uint64, int, error) {
	return s.f.ExpireV2Tail(targetTail)
}

func (s *freezerStore) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}

func (s *freezerStore) CanAppendV2Direct(start uint64) bool {
	return s.f.CanAppendV2Direct(start)
}

func (s *freezerStore) MigrateV2(options rawdbfreezer.V2MigrationOptions) (rawdbfreezer.V2MigrationResult, error) {
	return s.f.MigrateV2(options)
}

func (s *freezerStore) AncientDatadir() (string, error) {
	return s.f.AncientDatadir()
}

func (s *freezerStore) TransactionIndexCoverage() uint64 {
	return s.f.TransactionIndexCoverage()
}

func (s *freezerStore) TransactionIndexTail() uint64 {
	return s.f.TransactionIndexTail()
}

func (s *freezerStore) HasPendingV2ExpiryCleanup() bool {
	return s.f.HasPendingV2ExpiryCleanup()
}

func (s *freezerStore) HasUnresolvedV2Publication() bool {
	return s.f.HasUnresolvedV2Publication()
}

func (s *freezerStore) PublishTransactionIndexRun(result rawdbfreezer.TransactionIndexBuildResult) error {
	return s.f.PublishTransactionIndexRun(result)
}

func (s *freezerStore) CompactTransactionIndexTail() (bool, error) {
	return s.f.CompactTransactionIndexTail()
}

func (s *freezerStore) CompactTransactionIndexTailContext(ctx context.Context) (bool, error) {
	return s.f.CompactTransactionIndexTailContext(ctx)
}

func (s *freezerStore) CompactTransactionIndexTailWithStatsContext(ctx context.Context) (rawdbfreezer.TransactionIndexCompactStats, error) {
	return s.f.CompactTransactionIndexTailWithStatsContext(ctx)
}

func (s *freezerStore) HasBoundedTransactionIndexCompaction(maxRows uint64) bool {
	return s.f.HasBoundedTransactionIndexCompaction(maxRows)
}

func (s *freezerStore) CompactTransactionIndexBoundedContext(ctx context.Context, maxRows uint64) (bool, error) {
	return s.f.CompactTransactionIndexBoundedContext(ctx, maxRows)
}

func (s *freezerStore) CompactTransactionIndexBoundedWithStatsContext(ctx context.Context, maxRows uint64) (rawdbfreezer.TransactionIndexCompactStats, error) {
	return s.f.CompactTransactionIndexBoundedWithStatsContext(ctx, maxRows)
}

func makeFreezerConfig(ctx *cli.Context) chainfreezer.Config {
	cfg := chainfreezer.Default()
	cfg.Enabled = !ctx.Bool("freezer.disable")
	if ctx.IsSet("freezer.interval") {
		cfg.Interval = ctx.Duration("freezer.interval")
	}
	if ctx.IsSet("freezer.margin") {
		cfg.MarginBlocks = ctx.Uint64("freezer.margin")
	}
	if ctx.IsSet("freezer.batch") {
		cfg.BatchBlocks = ctx.Uint64("freezer.batch")
	}
	cfg.TransactionIndexEnabled = true
	cfg.DirectV2 = true
	return cfg
}

func shouldOpenFreezer(path string, cfg chainfreezer.Config) bool {
	if cfg.Enabled {
		return true
	}
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func defaultFreezerInterval() time.Duration {
	return chainfreezer.Default().Interval
}

func defaultFreezerMargin() uint64 {
	return chainfreezer.Default().MarginBlocks
}

func defaultFreezerBatch() uint64 {
	return chainfreezer.Default().BatchBlocks
}
