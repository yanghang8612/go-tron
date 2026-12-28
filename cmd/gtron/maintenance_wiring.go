package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	tnet "github.com/tronprotocol/go-tron/net"
	"github.com/tronprotocol/go-tron/node"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
)

const (
	diskAvailProbeCacheTTL = 5 * time.Second
)

var (
	legacyDirectHistoryLayoutKey = []byte("direct-history-layout-v1")
	legacyDirectHistoryPairKey   = []byte("direct-history-pair-v1")
	stateTxRangeKeyPrefix        = []byte("state-tx-range-v1-")

	maintenanceMemoryBudgetMiBFlag = &cli.Uint64Flag{
		Name:   "maintenance.memory-budget-mib",
		Usage:  "Total background maintenance RAM budget in MiB (0 = auto clamp(GOMEMLIMIT/6, 256MiB, 3GiB))",
		Value:  0,
		Hidden: true,
	}
	maintenanceCPUWorkersFlag = &cli.IntFlag{
		Name:   "maintenance.cpu-workers",
		Usage:  "Total background maintenance CPU worker tokens (0 = auto GOMAXPROCS-6 sync / GOMAXPROCS-2 idle)",
		Value:  0,
		Hidden: true,
	}
	backpressureJournalHighMiBFlag = &cli.Uint64Flag{
		Name:   "backpressure.journal-high-mib",
		Usage:  "State Archive Journal sealed-byte high-water backpressure cap in MiB (0 = default 8192 MiB; low = high/2)",
		Value:  0,
		Hidden: true,
	}
	backpressureChainEpochsHighFlag = &cli.Uint64Flag{
		Name:   "backpressure.chain-epochs-high",
		Usage:  "Ready 65,536-block chain epoch high-water backpressure cap (0 = default 2; low = high/2)",
		Value:  0,
		Hidden: true,
	}
)

type maintenancePressureProvider interface {
	MaintenancePressure() maintenance.StoragePressure
}

type keyValueSyncer interface {
	SyncKeyValue() error
}

// resolveKeyValueSyncer unwraps sidecar decorators (e.g. codeSizeIndexStore,
// storageFilterStore) via Unwrap() to locate the underlying Pebble
// SyncKeyValue() method so durable stage writes fsync the WAL even when
// persistent sidecars wrap the store.
func resolveKeyValueSyncer(db ethdb.KeyValueStore) func() error {
	cur := db
	for depth := 0; depth < 8 && cur != nil; depth++ {
		if syncer, ok := cur.(keyValueSyncer); ok {
			return syncer.SyncKeyValue
		}
		unwrapper, ok := cur.(interface{ Unwrap() ethdb.KeyValueStore })
		if !ok {
			break
		}
		next := unwrapper.Unwrap()
		if next == nil || next == cur {
			break
		}
		cur = next
	}
	return nil
}

// writeMonotonicVerifiedStageSync persists a canonical hash-bound stage row
// monotonically (never regressing an already higher block) and durably fsyncs
// the Pebble WAL strictly BEFORE returning nil so callers (HistoryColdWorker /
// CallTraceColdWorker) never unlink journal extents ahead of durable stage state.
func writeMonotonicVerifiedStageSync(
	db ethdb.KeyValueStore,
	syncDB func() error,
	stage rawdb.StageID,
	toBlock uint64,
	toBlockHash tcommon.Hash,
) error {
	if db == nil {
		return fmt.Errorf("write %s stage: nil db", stage)
	}
	existing, hasExisting, err := rawdb.ReadStageProgressRow(db, stage)
	if err != nil {
		return fmt.Errorf("read %s stage before advance: %w", stage, err)
	}
	if hasExisting && existing.BlockNum > toBlock {
		return nil
	}
	if err := rawdb.WriteStageProgressWithHash(db, stage, toBlock, toBlockHash); err != nil {
		return fmt.Errorf("write %s stage block %d: %w", stage, toBlock, err)
	}
	if syncDB != nil {
		if err := syncDB(); err != nil {
			return fmt.Errorf("sync %s stage block %d: %w", stage, toBlock, err)
		}
	}
	return nil
}

// atomicSyncActive decouples early ArchiveJournal construction (which precedes
// BlockChain and SyncService) from SyncService.IsSyncing with a single
// lock-free atomic pointer load.
type atomicSyncActive struct {
	fn atomic.Pointer[func() bool]
}

func (a *atomicSyncActive) Bind(fn func() bool) {
	if a == nil {
		return
	}
	if fn == nil {
		a.fn.Store(nil)
		return
	}
	a.fn.Store(&fn)
}

func (a *atomicSyncActive) Active() bool {
	if a == nil {
		return false
	}
	if p := a.fn.Load(); p != nil && *p != nil {
		return (*p)()
	}
	return false
}

// greenfieldSnapshotChainSource adapts *core.BlockChain to
// statesnapshots.ChainSource for EventLog canonical hash authentication.
type greenfieldSnapshotChainSource struct {
	chain *core.BlockChain
}

func newGreenfieldSnapshotChainSource(chain *core.BlockChain) statesnapshots.ChainSource {
	return &greenfieldSnapshotChainSource{chain: chain}
}

func (a *greenfieldSnapshotChainSource) DB() statesnapshots.AggregatorDB {
	if a == nil || a.chain == nil {
		return nil
	}
	return a.chain.DB()
}

func (a *greenfieldSnapshotChainSource) LatestSolidifiedBlockNum() int64 {
	if a == nil || a.chain == nil {
		return 0
	}
	return a.chain.DynProps().LatestSolidifiedBlockNum()
}

func (a *greenfieldSnapshotChainSource) CanonicalBlockHash(blockNum uint64) (tcommon.Hash, bool) {
	h, ok, err := a.CanonicalBlockHashStrict(blockNum)
	if err != nil {
		return tcommon.Hash{}, false
	}
	return h, ok
}

func (a *greenfieldSnapshotChainSource) CanonicalBlockHashStrict(blockNum uint64) (tcommon.Hash, bool, error) {
	if a == nil || a.chain == nil {
		return tcommon.Hash{}, false, nil
	}
	return rawdb.ReadBlockHashByNumberStrict(a.chain.ChainDB(), blockNum)
}

// ensureGreenfieldNoLegacyHistoryDir fails closed when a legacy split-Pebble
// `<datadir>/gtron/history/` directory exists on disk so an operator never
// silently mixes a pre-greenfield history/ Pebble datadir with the greenfield
// direct-to-cold Archive Journal layout.
func ensureGreenfieldNoLegacyHistoryDir(chaindataPath string) error {
	if strings.TrimSpace(chaindataPath) == "" {
		return nil
	}
	legacyHistoryDir := filepath.Join(filepath.Dir(filepath.Clean(chaindataPath)), "history")
	if _, err := os.Stat(legacyHistoryDir); err == nil {
		return fmt.Errorf(
			"legacy history/ Pebble directory detected at %q: greenfield archive-journal layout retires history/ Pebble and requires a fresh sync from #0 into a clean datadir (zero silent data mix)",
			legacyHistoryDir,
		)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat legacy history directory %q: %w", legacyHistoryDir, err)
	}
	return nil
}

// ensureGreenfieldChaindataMetadata rejects legacy DirectHistoryStore markers
// (even if the operator manually removed history/) and legacy v3 posting rows
// inside chaindata/.
func ensureGreenfieldChaindataMetadata(db ethdb.KeyValueReader) error {
	if db == nil {
		return errors.New("greenfield chaindata: nil store")
	}
	for _, key := range [][]byte{legacyDirectHistoryLayoutKey, legacyDirectHistoryPairKey} {
		has, err := db.Has(key)
		if err != nil {
			return fmt.Errorf("check legacy direct-history marker %q: %w", string(key), err)
		}
		if has {
			return fmt.Errorf(
				"legacy DirectHistoryStore chaindata marker %q detected: greenfield archive-journal layout retires history/ Pebble and requires a fresh sync from #0 into a clean datadir (zero silent data mix)",
				string(key),
			)
		}
	}
	if iter, ok := db.(ethdb.Iteratee); ok {
		return rawdb.CheckNoLegacyStateChangePostingV3(iter)
	}
	return nil
}

// validateGreenfieldStoragePaths rejects overlapping chaindata, journal, and
// snapshot directories.
func validateGreenfieldStoragePaths(paths ...string) error {
	cleaned := make([]string, 0, len(paths))
	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return err
		}
		cleaned = append(cleaned, filepath.Clean(abs))
	}
	sep := string(filepath.Separator)
	for i := range cleaned {
		for j := i + 1; j < len(cleaned); j++ {
			a, b := cleaned[i], cleaned[j]
			if a == b || strings.HasPrefix(a, b+sep) || strings.HasPrefix(b, a+sep) {
				return fmt.Errorf("greenfield storage paths overlap: %q and %q", a, b)
			}
		}
	}
	return nil
}

// openGreenfieldChaindataDB opens the single bare chaindata/ Pebble database
// (100% of --db.cache and --db.handles dedicated to chaindata/, zero
// DirectHistoryStore, zero history/ Pebble), enforcing the fail-closed guard
// against legacy history/ Pebble layouts.
//
// Returns the opened store (wrapped with persistent sidecars when withSidecars
// is true) AND a direct SyncKeyValue callback bound to the underlying unwrapped
// Pebble database so callers can durably fsync stage progress even when
// sidecar wrappers do not forward SyncKeyValue().
func openGreenfieldChaindataDB(
	ctx *cli.Context,
	dataDir, dbPath string,
	cacheMiB, handles int,
	tune rawdb.PebbleOptions,
	withSidecars bool,
) (ethdb.KeyValueStore, func() error, error) {
	if err := ensureGreenfieldNoLegacyHistoryDir(dbPath); err != nil {
		return nil, nil, err
	}
	if err := validateGreenfieldStoragePaths(dbPath, journalDataDir(dataDir), snapshotDir(ctx, dataDir)); err != nil {
		return nil, nil, err
	}
	hot, err := rawdb.NewPebbleDBWithOptions(dbPath, cacheMiB, handles, tune)
	if err != nil {
		return nil, nil, err
	}
	if err := ensureGreenfieldChaindataMetadata(hot); err != nil {
		_ = hot.Close()
		return nil, nil, err
	}
	syncer, ok := hot.(keyValueSyncer)
	if !ok {
		_ = hot.Close()
		return nil, nil, errors.New("greenfield chaindata: underlying store lacks durable SyncKeyValue")
	}
	syncDB := syncer.SyncKeyValue
	if withSidecars {
		wrapped, _ := rawdb.EnablePersistentSidecars(hot, rawdb.ProductionPersistentSidecarOptions())
		return wrapped, syncDB, nil
	}
	return hot, syncDB, nil
}

// validateUnsupportedRuntimeSnapshotFlags fails closed when retired live-node
// snapshot catalog signing, HTTP snapshot serving, or periodic latest-snapshot
// build flags are passed to `gtron`. Operators build and sign snapshots via
// offline `gtron snapshot build-latest` + `gtron snapshot publish-catalog`.
func validateUnsupportedRuntimeSnapshotFlags(ctx *cli.Context) error {
	if ctx == nil {
		return nil
	}
	if strings.TrimSpace(ctx.String(snapshotCatalogSigningKeyFileRuntimeFlag.Name)) != "" {
		return fmt.Errorf("--%s is not supported in the live greenfield runtime; build and sign catalogs offline with 'gtron snapshot build-latest' and 'gtron snapshot publish-catalog'",
			snapshotCatalogSigningKeyFileRuntimeFlag.Name)
	}
	if ctx.Bool("snapshot.serve") {
		return errors.New("--snapshot.serve is not supported in the live greenfield runtime; serve offline-signed catalogs produced by 'gtron snapshot publish-catalog' from an external HTTP server")
	}
	if ctx.Uint64(snapshotLatestBuildBlocksFlag.Name) > 0 {
		return fmt.Errorf("--%s is not supported in the live greenfield runtime; build latest-state snapshots offline with 'gtron snapshot build-latest'",
			snapshotLatestBuildBlocksFlag.Name)
	}
	return nil
}

// openGreenfieldArchiveJournal opens the dual-stream CRC32C direct-to-cold
// Archive Journal under <datadir>/gtron/journal/ whenever state history or
// CallTraces capture is enabled.
func openGreenfieldArchiveJournal(
	dataDir string,
	chainConfig *params.ChainConfig,
	syncActive func() bool,
) (*archivejournal.Journal, string, error) {
	if chainConfig == nil || (!chainConfig.HistoryEnabled && !chainConfig.CallTracesEnabled) {
		return nil, "", nil
	}
	dir := journalDataDir(dataDir)
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:                dir,
		StateEnabled:       chainConfig.HistoryEnabled,
		CallTracesEnabled:  chainConfig.CallTracesEnabled,
		BulkStateLimits:    archivejournal.DefaultBulkStateSealLimits(),
		LiveTipStateLimits: archivejournal.DefaultLiveTipStateSealLimits(),
		SyncActive:         syncActive,
	})
	if err != nil {
		return nil, "", fmt.Errorf("open archive journal %q: %w", dir, err)
	}
	return j, dir, nil
}

// findVerifiedRestoredCutBlock inspects sparse hot StateTxRange rows written by
// `gtron snapshot restore` to locate the canonical restored cut block <= maxBlock
// when StageSnapshotBuild has not yet been written (e.g. a datadir restored by
// an older binary that subsequently synced blocks into ArchiveJournal before
// its first cold extent published). When targetEndTx > 0, it requires an exact
// EndTxNum == targetEndTx match.
func findVerifiedRestoredCutBlock(
	db ethdb.KeyValueStore,
	maxBlock uint64,
	targetEndTx uint64,
	lookup func(uint64) (tcommon.Hash, bool, error),
) (uint64, bool, error) {
	if db == nil || maxBlock == 0 {
		return 0, false, nil
	}
	it := db.NewIterator(stateTxRangeKeyPrefix, nil)
	defer it.Release()
	var (
		best  uint64
		found bool
	)
	for it.Next() {
		key := it.Key()
		if !bytes.HasPrefix(key, stateTxRangeKeyPrefix) || len(key) != len(stateTxRangeKeyPrefix)+8 {
			continue
		}
		blkNum := binary.BigEndian.Uint64(key[len(stateTxRangeKeyPrefix):])
		if blkNum == 0 || blkNum > maxBlock {
			continue
		}
		tr, ok, err := rawdb.ReadStateTxRange(db, blkNum)
		if err != nil {
			return 0, false, err
		}
		if !ok || tr == nil {
			continue
		}
		if targetEndTx > 0 && tr.EndTxNum != targetEndTx {
			continue
		}
		canonHash, hasCanon, err := lookup(blkNum)
		if err != nil {
			return 0, false, err
		}
		if !hasCanon || canonHash != tr.BlockHash {
			continue
		}
		if !found || blkNum > best {
			best = blkNum
			found = true
		}
	}
	if err := it.Error(); err != nil {
		return 0, false, err
	}
	return best, found, nil
}

// resolveGreenfieldColdCoverage resolves verified cold coverage watermarks for
// ArchiveJournal.Recover(durableHeadNum, coldStateCovered, coldCallTraceCovered)
// at startup:
//   - Normal live runs and newly restored datadirs advance verified, synced
//     StageSnapshotBuild / StageSnapshotCallTraceBuild strictly before
//     Journal.Reclaim*UpTo.
//   - Pre-existing snapshot-restored datadirs (without StageSnapshotBuild yet)
//     fall back cleanly to StageSnapshotInstall (handling BOTH head.TxNum <=
//     installTx AND head.TxNum > installTx after syncing post-restore blocks
//     into ArchiveJournal) and verified StageChainBlockExpiry (min(expBlock,
//     head.BlockNum) plus any verified restored cut tx-range row).
func resolveGreenfieldColdCoverage(
	db ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	snapMgr *statesnapshots.Manager,
) (coldStateCovered, coldCallTraceCovered uint64, err error) {
	lookup := func(n uint64) (tcommon.Hash, bool, error) {
		return rawdb.ReadBlockHashByNumberStrict(chainDB, n)
	}

	stageStateBlock, hasStageState, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(db, rawdb.StageSnapshotBuild, lookup)
	if err != nil {
		return 0, 0, fmt.Errorf("verify %s stage: %w", rawdb.StageSnapshotBuild, err)
	}
	if hasStageState {
		coldStateCovered = stageStateBlock
	} else {
		head, hasHead, headErr := rawdb.ReadStateCommitmentHead(db)
		if headErr != nil {
			return 0, 0, fmt.Errorf("read commitment head for cold state coverage: %w", headErr)
		}
		if hasHead && head.BlockNum > 0 {
			installTx, hasInstall, instErr := rawdb.ReadStageProgress(db, rawdb.StageSnapshotInstall)
			if instErr != nil {
				return 0, 0, fmt.Errorf("read %s stage: %w", rawdb.StageSnapshotInstall, instErr)
			}
			if hasInstall && installTx > 0 {
				if head.TxNum > 0 && head.TxNum <= installTx {
					coldStateCovered = head.BlockNum
				} else {
					cutBlk, okCut, cutErr := findVerifiedRestoredCutBlock(db, head.BlockNum, installTx, lookup)
					if cutErr != nil {
						return 0, 0, fmt.Errorf("resolve restored install cut block for tx %d: %w", installTx, cutErr)
					}
					if okCut && cutBlk > coldStateCovered {
						coldStateCovered = cutBlk
					}
				}
			}
			expBlock, hasExp, expErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(db, rawdb.StageChainBlockExpiry, lookup)
			if expErr != nil {
				return 0, 0, fmt.Errorf("verify %s stage: %w", rawdb.StageChainBlockExpiry, expErr)
			}
			if hasExp {
				if expCov := min(expBlock, head.BlockNum); expCov > coldStateCovered {
					coldStateCovered = expCov
				}
				// Windowed full/minimal restore may expire through WindowTailBlock
				// while restoring hot blocks through a higher cut block H (leaving
				// one canonical StateTxRange row at H and no journal files <= H).
				cutBlk, okCut, cutErr := findVerifiedRestoredCutBlock(db, head.BlockNum, 0, lookup)
				if cutErr != nil {
					return 0, 0, fmt.Errorf("resolve windowed restore cut block: %w", cutErr)
				}
				if okCut && cutBlk > coldStateCovered {
					coldStateCovered = cutBlk
				}
			}
		}
	}

	stageCTBlock, hasStageCT, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(db, rawdb.StageSnapshotCallTraceBuild, lookup)
	if err != nil {
		return 0, 0, fmt.Errorf("verify %s stage: %w", rawdb.StageSnapshotCallTraceBuild, err)
	}
	if hasStageCT {
		coldCallTraceCovered = stageCTBlock
	}
	if snapMgr != nil {
		ctFrom, ctTo, ctOK, ctErr := snapMgr.CallTraceColdCoverage()
		if ctErr != nil {
			return 0, 0, fmt.Errorf("inspect cold call-trace manifest coverage: %w", ctErr)
		}
		if ctOK && ctFrom <= 1 && ctTo > coldCallTraceCovered {
			coldCallTraceCovered = ctTo
		}
	}
	return coldStateCovered, coldCallTraceCovered, nil
}

// preflightGreenfieldRestartSync fails closed BEFORE RestartSyncFromHeightWithOptions
// mutates chaindata or retires cold manifest segments if rewinding to target
// would retire a straddling already-coldified state-history or call-trace
// segment whose underlying journal extent has already been reclaimed.
// Without this check, incremental unwind + RewindManifestAbove would retire the
// indivisible straddling extent and leave an unrecoverable coverage gap on
// blocks [extent.From .. target] at the next startup.
func preflightGreenfieldRestartSync(
	db ethdb.KeyValueReader,
	chainCfg *params.ChainConfig,
	journal *archivejournal.Journal,
	snapMgr *statesnapshots.Manager,
	target uint64,
) error {
	if target == 0 || journal == nil || chainCfg == nil || snapMgr == nil {
		return nil
	}
	manifest := snapMgr.Manifest()
	if manifest == nil || len(manifest.Segments) == 0 {
		return nil
	}

	resolveEndTxNum := func(blockNum uint64) (uint64, bool) {
		sv, release := journal.PinStateView(blockNum)
		tr, ok, err := sv.ReadStateTxRange(blockNum)
		release()
		if err == nil && ok && tr != nil {
			return tr.EndTxNum, true
		}
		if db != nil {
			if row, ok, err := rawdb.ReadStateTxRange(db, blockNum); err == nil && ok {
				return row.EndTxNum, true
			}
		}
		if coldRow, ok, err := snapMgr.StateTxRangeForBlockContext(context.Background(), blockNum); err == nil && ok && coldRow != nil {
			return coldRow.EndTxNum, true
		}
		return 0, false
	}

	if chainCfg.HistoryEnabled {
		sv, release := journal.PinStateView(target)
		jFrom, jTo, jHas := sv.Bounds()
		release()
		if !(jHas && jFrom <= 1 && jTo >= target) {
			needColdEnd := target
			if jHas && jFrom > 1 && jTo >= target {
				needColdEnd = jFrom - 1
			}
			targetTx, hasTargetTx := resolveEndTxNum(target)
			needColdTx, hasNeedColdTx := targetTx, hasTargetTx
			if needColdEnd != target {
				needColdTx, hasNeedColdTx = resolveEndTxNum(needColdEnd)
			}
			for _, seg := range manifest.Segments {
				if seg.Kind == statesnapshots.SegmentHistory && seg.NormalizedDataset() == statesnapshots.SegmentDatasetStateDomainChange {
					if !hasTargetTx || !hasNeedColdTx {
						return fmt.Errorf(
							"restart sync: cannot rewind to block %d without target txNum while cold state-history segment [tx %d..%d] is active (rewind to a cold extent boundary or to 0)",
							target, seg.FromTxNum, seg.ToTxNum,
						)
					}
					if seg.FromTxNum <= needColdTx && seg.ToTxNum > targetTx {
						return fmt.Errorf(
							"restart sync: cannot rewind to block %d (txNum=%d) strictly inside already-coldified state-history segment [tx %d..%d] whose journal extent was reclaimed (rewind to a cold extent boundary or to 0)",
							target, targetTx, seg.FromTxNum, seg.ToTxNum,
						)
					}
				}
			}
		}
	}

	if chainCfg.CallTracesEnabled {
		cv, release := journal.PinCallTraceView(target)
		cFrom, cTo, cHas := cv.Bounds()
		release()
		if !(cHas && cFrom <= 1 && cTo >= target) {
			needCTEnd := target
			if cHas && cFrom > 1 && cTo >= target {
				needCTEnd = cFrom - 1
			}
			for _, seg := range manifest.Segments {
				if seg.Kind == statesnapshots.SegmentCallTraceIndex && seg.NormalizedDataset() == statesnapshots.SegmentDatasetCallTraces {
					if seg.FromTxNum <= needCTEnd && seg.ToTxNum > target {
						return fmt.Errorf(
							"restart sync: cannot rewind to block %d strictly inside already-coldified call-trace segment [%d..%d] whose journal extent was reclaimed (rewind to a cold extent boundary or to 0)",
							target, seg.FromTxNum, seg.ToTxNum,
						)
					}
				}
			}
		}
	}

	return nil
}

// reconcileStageSnapshotBuildAfterRewind aligns rawdb.StageSnapshotBuild with
// the rewound target height, ArchiveJournal bounds, and on-disk cold manifest
// immediately after BlockChain.RestartSyncFromHeightWithOptions succeeds.
// Without this clamp, a stale StageSnapshotBuild > target would point at a
// deleted post-rewind block and fail closed on the next startup.
func reconcileStageSnapshotBuildAfterRewind(
	db ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	syncDB func() error,
	journal *archivejournal.Journal,
	snapshotDir string,
	target uint64,
) error {
	if db == nil {
		return nil
	}
	row, present, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBuild)
	if err != nil {
		return fmt.Errorf("read %s after rewind to %d: %w", rawdb.StageSnapshotBuild, target, err)
	}
	if !present {
		return nil
	}
	lookup := func(n uint64) (tcommon.Hash, bool, error) {
		return rawdb.ReadBlockHashByNumberStrict(chainDB, n)
	}
	if row.BlockNum <= target {
		if row.HasBlockHash {
			canonHash, ok, lookupErr := lookup(row.BlockNum)
			if lookupErr != nil {
				return fmt.Errorf("verify %s block %d after rewind: %w", rawdb.StageSnapshotBuild, row.BlockNum, lookupErr)
			}
			if ok && canonHash == row.BlockHash {
				return nil
			}
		}
	}

	deleteStage := func() error {
		if err := rawdb.DeleteStageProgress(db, rawdb.StageSnapshotBuild); err != nil {
			return fmt.Errorf("delete stale %s after rewind to %d: %w", rawdb.StageSnapshotBuild, target, err)
		}
		if syncDB != nil {
			if err := syncDB(); err != nil {
				return fmt.Errorf("sync %s deletion after rewind to %d: %w", rawdb.StageSnapshotBuild, target, err)
			}
		}
		return nil
	}
	writeStage := func(blockNum uint64) error {
		hash, ok, lookupErr := lookup(blockNum)
		if lookupErr != nil {
			return fmt.Errorf("lookup canonical block %d for %s after rewind: %w", blockNum, rawdb.StageSnapshotBuild, lookupErr)
		}
		if !ok {
			return fmt.Errorf("canonical block %d missing while clamping %s after rewind to %d", blockNum, rawdb.StageSnapshotBuild, target)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, blockNum, hash); err != nil {
			return fmt.Errorf("clamp %s to block %d after rewind: %w", rawdb.StageSnapshotBuild, blockNum, err)
		}
		if syncDB != nil {
			if err := syncDB(); err != nil {
				return fmt.Errorf("sync clamped %s block %d after rewind: %w", rawdb.StageSnapshotBuild, blockNum, err)
			}
		}
		return nil
	}

	if target == 0 {
		return deleteStage()
	}

	if journal != nil {
		sv, release := journal.PinStateView(target)
		jFrom, _, jHas := sv.Bounds()
		release()
		if jHas {
			if jFrom <= 1 {
				return deleteStage()
			}
			return writeStage(jFrom - 1)
		}
	}

	// Journal is empty through target (or disabled): retain StageSnapshotBuild
	// at target only if an on-disk manifest actually covers state history.
	hasColdCoverage := false
	if snapshotDir != "" {
		manifest, loadErr := statesnapshots.LoadProductionManifestReadOnly(snapshotDir)
		if loadErr != nil && !os.IsNotExist(loadErr) {
			return fmt.Errorf("load snapshot manifest after rewind to %d: %w", target, loadErr)
		}
		if manifest != nil && manifest.VisibleTxEnd > 0 {
			hasColdCoverage = true
		}
	}
	if hasColdCoverage {
		return writeStage(target)
	}
	return deleteStage()
}

func resolveGreenfieldCPUWorkers(override, gomaxprocs int) (syncWorkers, idleWorkers int, err error) {
	if override < 0 {
		return 0, 0, fmt.Errorf("--%s must be >= 0, got %d", maintenanceCPUWorkersFlag.Name, override)
	}
	if override > 0 {
		return override, override, nil
	}
	if gomaxprocs <= 0 {
		gomaxprocs = runtime.GOMAXPROCS(0)
	}
	syncWorkers = clampInt(gomaxprocs-6, 2, maintenance.DefaultSchedulerSyncMaxCPUWorkers)
	idleWorkers = clampInt(gomaxprocs-2, 2, maintenance.DefaultSchedulerIdleMaxCPUWorkers)
	if idleWorkers < syncWorkers {
		idleWorkers = syncWorkers
	}
	return syncWorkers, idleWorkers, nil
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clampUint64Max(v, maxVal uint64) uint64 {
	if maxVal > 0 && v > maxVal {
		return maxVal
	}
	return v
}

func mibToUint64Bytes(mib uint64, flagName string) (uint64, error) {
	if mib == 0 {
		return 0, nil
	}
	if mib > ^uint64(0)>>20 {
		return 0, fmt.Errorf("--%s=%d overflows bytes", flagName, mib)
	}
	return mib << 20, nil
}

func probeFilesystemDiskUsage(path string) (vfs.DiskUsage, error) {
	cur := path
	for {
		usage, err := vfs.Default.GetDiskUsage(cur)
		if err == nil {
			return usage, nil
		}
		if !os.IsNotExist(err) {
			return usage, err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return usage, err
		}
		cur = parent
	}
}

type cachedDiskAvailProbe struct {
	mu       sync.Mutex
	paths    []string
	ttl      time.Duration
	now      func() time.Time
	diskFn   func(string) (vfs.DiskUsage, error)
	cachedAt time.Time
	avail    uint64
	total    uint64
	ok       bool
}

func newCachedDiskAvailProbe(paths ...string) func() (uint64, uint64, bool) {
	seen := make(map[string]struct{}, len(paths))
	unique := make([]string, 0, len(paths))
	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			abs = filepath.Clean(p)
		} else {
			abs = filepath.Clean(abs)
		}
		if _, dup := seen[abs]; dup {
			continue
		}
		seen[abs] = struct{}{}
		unique = append(unique, abs)
	}
	if len(unique) == 0 {
		return nil
	}
	probe := &cachedDiskAvailProbe{
		paths:  unique,
		ttl:    diskAvailProbeCacheTTL,
		now:    time.Now,
		diskFn: probeFilesystemDiskUsage,
	}
	return probe.sample
}

func (p *cachedDiskAvailProbe) sample() (uint64, uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if !p.cachedAt.IsZero() && now.Sub(p.cachedAt) < p.ttl {
		return p.avail, p.total, p.ok
	}
	var (
		minAvail uint64
		minTotal uint64
		haveAny  bool
	)
	for _, path := range p.paths {
		usage, err := p.diskFn(path)
		if err != nil || usage.TotalBytes == 0 {
			continue
		}
		if !haveAny || usage.AvailBytes < minAvail {
			minAvail = usage.AvailBytes
			minTotal = usage.TotalBytes
			haveAny = true
		}
	}
	p.cachedAt = now
	p.avail = minAvail
	p.total = minTotal
	p.ok = haveAny
	return p.avail, p.total, p.ok
}

// schedulerCloseLifecycle closes ResourceScheduler strictly AFTER all
// background workers and ManifestPublisher have stopped (registered FIRST so
// node.Node.Stop unwinds it LAST).
type schedulerCloseLifecycle struct {
	sched *maintenance.ResourceScheduler
}

func (l schedulerCloseLifecycle) Start() error { return nil }
func (l schedulerCloseLifecycle) Stop() error {
	if l.sched == nil {
		return nil
	}
	return l.sched.Close()
}

type greenfieldMaintenanceConfig struct {
	DataDir                     string
	ChainDataDir                string
	JournalDir                  string
	AncientDir                  string
	StateSnapshotDir            string
	ChainConfig                 *params.ChainConfig
	DB                          ethdb.KeyValueStore
	SyncDB                      func() error
	BlockChain                  *core.BlockChain
	AncientStore                *rawdbfreezer.Freezer
	Journal                     *archivejournal.Journal
	SnapshotManager             *statesnapshots.Manager
	VerificationCache           *statesnapshots.ChainFreezerVerificationCache
	SyncActive                  func() bool
	TipFence                    *maintenance.BlockInsertPriorityFence
	EpochRunnerConfig           chainfreezer.EpochRunnerConfig
	MemoryBudgetMiB             uint64
	CPUWorkersOverride          int
	BackpressureJournalHighMiB  uint64
	BackpressureChainEpochsHigh uint64
	DisableBackpressure         bool
}

// greenfieldMaintenanceRuntime owns the greenfield direct-to-cold control plane
// and independent node.Lifecycle workers:
//   - ResourceScheduler (shared 3 GiB RAM / 10-14 CPU worker budget)
//   - BackpressureController (closed-loop drainable-only hysteresis)
//   - ManifestPublisher (serialized group-commit manifest.json writer)
//   - HistoryColdWorker (Tier-0 LaneStateHistory: Journal -> V7+V13 + rolling expiry)
//   - CallTraceColdWorker (Tier-0 LaneCallTraces: Journal -> .cti)
//   - EpochRunner (Tier-0 LaneChainEpoch + Tier-1 tx-index merge)
//   - ColdMaintenanceWorker (Tier-1 V7/V13/.cti merges, idle routing, retired GC)
type greenfieldMaintenanceRuntime struct {
	TipFence          *maintenance.BlockInsertPriorityFence
	Scheduler         *maintenance.ResourceScheduler
	Backpressure      *maintenance.BackpressureController
	Publisher         *statesnapshots.ManifestPublisher
	EventLogPublisher *chainfreezer.ManifestEventLogPublisher
	HistoryWorker     *statesnapshots.HistoryColdWorker
	CallTraceWorker   *statesnapshots.CallTraceColdWorker
	EpochRunner       *chainfreezer.EpochRunner
	MaintenanceWorker *statesnapshots.ColdMaintenanceWorker

	closeOnce sync.Once
	closeErr  error
}

func makeGreenfieldMaintenanceConfig(
	ctx *cli.Context,
	dataDir, dbPath, journalDir, ancientPath, stateSnapshotDir string,
	chainConfig *params.ChainConfig,
	db ethdb.KeyValueStore,
	syncDB func() error,
	bc *core.BlockChain,
	ancientStore *rawdbfreezer.Freezer,
	journal *archivejournal.Journal,
	snapMgr *statesnapshots.Manager,
	verCache *statesnapshots.ChainFreezerVerificationCache,
	syncActive func() bool,
	epochCfg chainfreezer.EpochRunnerConfig,
) greenfieldMaintenanceConfig {
	return greenfieldMaintenanceConfig{
		DataDir:                     dataDir,
		ChainDataDir:                dbPath,
		JournalDir:                  journalDir,
		AncientDir:                  ancientPath,
		StateSnapshotDir:            stateSnapshotDir,
		ChainConfig:                 chainConfig,
		DB:                          db,
		SyncDB:                      syncDB,
		BlockChain:                  bc,
		AncientStore:                ancientStore,
		Journal:                     journal,
		SnapshotManager:             snapMgr,
		VerificationCache:           verCache,
		SyncActive:                  syncActive,
		TipFence:                    maintenance.GlobalPriorityFence(),
		EpochRunnerConfig:           epochCfg,
		MemoryBudgetMiB:             cliUint64(ctx, maintenanceMemoryBudgetMiBFlag.Name),
		CPUWorkersOverride:          cliInt(ctx, maintenanceCPUWorkersFlag.Name),
		BackpressureJournalHighMiB:  cliUint64(ctx, backpressureJournalHighMiBFlag.Name),
		BackpressureChainEpochsHigh: cliUint64(ctx, backpressureChainEpochsHighFlag.Name),
	}
}

func newGreenfieldMaintenanceRuntime(cfg greenfieldMaintenanceConfig) (*greenfieldMaintenanceRuntime, error) {
	if cfg.BlockChain == nil || cfg.DB == nil {
		return nil, errors.New("greenfield maintenance: BlockChain and DB are required")
	}
	syncDB := cfg.SyncDB
	if syncDB == nil {
		syncDB = resolveKeyValueSyncer(cfg.DB)
	}
	maxMemBytes, err := mibToUint64Bytes(cfg.MemoryBudgetMiB, maintenanceMemoryBudgetMiBFlag.Name)
	if err != nil {
		return nil, err
	}
	syncCPU, idleCPU, err := resolveGreenfieldCPUWorkers(cfg.CPUWorkersOverride, runtime.GOMAXPROCS(0))
	if err != nil {
		return nil, err
	}
	bpJournalHighBytes, err := mibToUint64Bytes(cfg.BackpressureJournalHighMiB, backpressureJournalHighMiBFlag.Name)
	if err != nil {
		return nil, err
	}

	tipFence := cfg.TipFence
	if tipFence == nil {
		tipFence = maintenance.GlobalPriorityFence()
	}
	if cfg.SnapshotManager != nil {
		cfg.SnapshotManager.SetPriorityFence(tipFence)
	}

	rt := &greenfieldMaintenanceRuntime{
		TipFence: tipFence,
	}
	cleanupOnErr := func() {
		_ = rt.Close()
	}

	// 1. BackpressureController (all probes strictly O(1), lock-free, drainable-only).
	bpCfg := maintenance.BackpressureConfig{
		Enabled:               !cfg.DisableBackpressure,
		StateJournalHighBytes: bpJournalHighBytes,
		ChainEpochHighEpochs:  cfg.BackpressureChainEpochsHigh,
		Probes: maintenance.BackpressureProbes{
			DiskAvailBytes: newCachedDiskAvailProbe(cfg.ChainDataDir, cfg.JournalDir, cfg.StateSnapshotDir, cfg.AncientDir),
		},
	}
	if cfg.Journal != nil && cfg.ChainConfig != nil && cfg.ChainConfig.HistoryEnabled {
		bpCfg.Probes.StateJournalBacklog = cfg.Journal.StateJournalBacklog
	}
	if cfg.Journal != nil && cfg.ChainConfig != nil && cfg.ChainConfig.CallTracesEnabled {
		bpCfg.Probes.CallTraceJournalBacklog = cfg.Journal.CallTraceJournalBacklog
	}
	if cfg.AncientStore != nil && cfg.EpochRunnerConfig.Enabled {
		bpCfg.Probes.ChainEpochBacklog = func() (uint64, uint64) {
			if rt.EpochRunner == nil {
				return 0, 0
			}
			// Drainable-only guard: when zero complete 65,536-block epochs are
			// ready to finalize, hot unfrozen bytes cannot yet be drained by
			// EpochRunner, so report (0, 0) to preserve provable deadlock freedom.
			readyEpochs, unfrozenBytes := rt.EpochRunner.ChainEpochBacklog()
			if readyEpochs == 0 {
				return 0, 0
			}
			return readyEpochs, unfrozenBytes
		}
	}
	if provider, ok := cfg.DB.(maintenancePressureProvider); ok {
		bpCfg.Probes.ChainDataPressure = provider.MaintenancePressure
	}
	rt.Backpressure, err = maintenance.NewBackpressureController(bpCfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("create backpressure controller: %w", err)
	}

	// 2. ResourceScheduler (3 GiB auto-clamped to GOMEMLIMIT/6; 10 sync / 14 idle CPU).
	rt.Scheduler = maintenance.NewResourceScheduler(maintenance.SchedulerConfig{
		MaxMemoryBytes:     maxMemBytes,
		SyncMaxCPUWorkers:  syncCPU,
		IdleMaxCPUWorkers:  idleCPU,
		SyncActive:         cfg.SyncActive,
		HasTier0Backlog:    rt.Backpressure.HasTier0Backlog,
		BackpressureActive: rt.Backpressure.HoldingFast,
		TipFence:           tipFence,
	})
	rt.Backpressure.OnRelease(rt.Scheduler.NotifyBudgetChanged)

	effectiveMaxMem := rt.Scheduler.Stats().MemoryLimitBytes

	// 3. ManifestPublisher (serialized group-commit writer for stateSnapshotDir).
	if cfg.StateSnapshotDir != "" {
		if err := os.MkdirAll(cfg.StateSnapshotDir, 0o755); err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("create snapshot dir %q: %w", cfg.StateSnapshotDir, err)
		}
		rt.Publisher = statesnapshots.NewManifestPublisher(statesnapshots.ManifestPublisherConfig{
			Dir:        cfg.StateSnapshotDir,
			SyncActive: cfg.SyncActive,
		})
	}

	// 4. Lane A: HistoryColdWorker (Tier-0 LaneStateHistory).
	if cfg.Journal != nil && rt.Publisher != nil && cfg.ChainConfig != nil && cfg.ChainConfig.HistoryEnabled {
		rt.HistoryWorker, err = statesnapshots.NewHistoryColdWorker(statesnapshots.HistoryColdWorkerConfig{
			Dir:                 cfg.StateSnapshotDir,
			Journal:             cfg.Journal,
			Scheduler:           rt.Scheduler,
			Publisher:           rt.Publisher,
			Backpressure:        rt.Backpressure,
			SyncActive:          cfg.SyncActive,
			HistoryWindowBlocks: historyRetentionWindow(cfg.ChainConfig),
			CurrentSolidifiedBlock: func() uint64 {
				if s := cfg.BlockChain.DynProps().LatestSolidifiedBlockNum(); s > 0 {
					return uint64(s)
				}
				return 0
			},
			OnStageSnapshotBuild: func(toBlock uint64, toBlockHash tcommon.Hash, _ uint64) error {
				return writeMonotonicVerifiedStageSync(cfg.DB, syncDB, rawdb.StageSnapshotBuild, toBlock, toBlockHash)
			},
			MemoryBytes:   clampUint64Max(statesnapshots.DefaultHistoryColdMemoryBytes, effectiveMaxMem),
			CPUWorkers:    clampInt(statesnapshots.DefaultHistoryColdCPUWorkers, 1, idleCPU),
			MinCPUWorkers: 1,
		})
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("create HistoryColdWorker: %w", err)
		}
	}

	// 5. Lane B: CallTraceColdWorker (Tier-0 LaneCallTraces).
	if cfg.Journal != nil && rt.Publisher != nil && cfg.ChainConfig != nil && cfg.ChainConfig.CallTracesEnabled {
		rt.CallTraceWorker, err = statesnapshots.NewCallTraceColdWorker(statesnapshots.CallTraceColdWorkerConfig{
			Dir:          cfg.StateSnapshotDir,
			Journal:      cfg.Journal,
			Scheduler:    rt.Scheduler,
			Publisher:    rt.Publisher,
			Backpressure: rt.Backpressure,
			SyncActive:   cfg.SyncActive,
			OnStageCallTraceBuild: func(toBlock uint64, toBlockHash tcommon.Hash) error {
				return writeMonotonicVerifiedStageSync(cfg.DB, syncDB, rawdb.StageSnapshotCallTraceBuild, toBlock, toBlockHash)
			},
			MemoryBytes:   clampUint64Max(statesnapshots.DefaultCallTraceColdMemoryBytes, effectiveMaxMem),
			CPUWorkers:    clampInt(statesnapshots.DefaultCallTraceColdCPUWorkers, 1, idleCPU),
			MinCPUWorkers: 1,
		})
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("create CallTraceColdWorker: %w", err)
		}
	}

	// 6. Lane C + D: EpochRunner (Tier-0 LaneChainEpoch + Tier-1 tx-index merge).
	if cfg.AncientStore != nil && cfg.EpochRunnerConfig.Enabled {
		epochCfg := cfg.EpochRunnerConfig
		archiveEventLogs := shouldBuildEventLogSnapshots(cfg.ChainConfig)
		epochCfg.BuildEventLogs = archiveEventLogs && rt.Publisher != nil
		epochCfg.ExternalizeV2ReceiptLogs = archiveEventLogs && rt.Publisher != nil
		epochCfg.BlockExpiryWindow = blockExpiryWindow(cfg.ChainConfig)
		epochCfg.Scheduler = rt.Scheduler
		epochCfg.Backpressure = rt.Backpressure
		epochCfg.SyncActive = cfg.SyncActive
		epochCfg.EpochMemoryBytes = clampUint64Max(512<<20, effectiveMaxMem)
		epochCfg.EpochCPUWorkers = clampInt(4, 1, idleCPU)
		epochCfg.EpochMinCPUWorkers = clampInt(2, 1, syncCPU)
		epochCfg.TxCompactMemoryBytes = clampUint64Max(128<<20, effectiveMaxMem)
		epochCfg.TxCompactCPUWorkers = 1
		epochCfg.TxCompactMinCPUWorkers = 1

		if epochCfg.BuildEventLogs || epochCfg.ExternalizeV2ReceiptLogs {
			rt.EventLogPublisher, err = chainfreezer.NewManifestEventLogPublisher(chainfreezer.ManifestEventLogPublisherConfig{
				Dir:               cfg.StateSnapshotDir,
				Publisher:         rt.Publisher,
				Manager:           cfg.SnapshotManager,
				VerificationCache: cfg.VerificationCache,
				DB:                cfg.DB,
				CanonicalHash: func(n uint64) (tcommon.Hash, bool, error) {
					return rawdb.ReadBlockHashByNumberStrict(cfg.BlockChain.ChainDB(), n)
				},
				Priority: statesnapshots.PublishCoalesce,
			})
			if err != nil {
				cleanupOnErr()
				return nil, fmt.Errorf("create ManifestEventLogPublisher: %w", err)
			}
			epochCfg.EventLogPublisher = rt.EventLogPublisher
		}

		epochSource := newFreezerChainEpochSource(cfg.BlockChain, cfg.AncientStore.V2Coverage())
		rt.EpochRunner = chainfreezer.NewEpochRunner(epochSource, cfg.AncientStore, epochCfg)
	}

	// 7. Lane D/E: ColdMaintenanceWorker (bounded V7/V13 & .cti merges, idle routing, retired GC).
	if rt.Publisher != nil {
		rt.MaintenanceWorker, err = statesnapshots.NewColdMaintenanceWorker(statesnapshots.ColdMaintenanceWorkerConfig{
			Dir:                      cfg.StateSnapshotDir,
			Scheduler:                rt.Scheduler,
			Publisher:                rt.Publisher,
			SyncActive:               cfg.SyncActive,
			TipFence:                 tipFence,
			SyncHistoryMemBytes:      clampUint64Max(statesnapshots.DefaultMaintSyncHistoryMemBytes, effectiveMaxMem),
			SyncHistoryCPUWorkers:    clampInt(statesnapshots.DefaultMaintSyncHistoryCPUWorkers, 1, syncCPU),
			IdleHistoryMemBytes:      clampUint64Max(statesnapshots.DefaultMaintIdleHistoryMemBytes, effectiveMaxMem),
			IdleHistoryCPUWorkers:    clampInt(statesnapshots.DefaultMaintIdleHistoryCPUWorkers, 1, idleCPU),
			CallTraceMergeMemBytes:   clampUint64Max(statesnapshots.DefaultMaintCallTraceMergeMemBytes, effectiveMaxMem),
			CallTraceMergeCPUWorkers: clampInt(statesnapshots.DefaultMaintCallTraceMergeCPUWorkers, 1, idleCPU),
			RoutingMemBytes:          clampUint64Max(statesnapshots.DefaultMaintRoutingMemBytes, effectiveMaxMem),
			RoutingCPUWorkers:        clampInt(statesnapshots.DefaultMaintRoutingCPUWorkers, 1, idleCPU),
			RetiredPruneMemBytes:     clampUint64Max(statesnapshots.DefaultMaintRetiredPruneMemBytes, effectiveMaxMem),
			RetiredPruneCPUWorker:    1,
		})
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("create ColdMaintenanceWorker: %w", err)
		}
	}

	return rt, nil
}

// AttachHooks wires BackpressureController into SyncService (must precede
// SyncService.Start), OnSolidifiedFlushed into BlockChain, and
// AddSyncCompleteHook into SyncService.
func (rt *greenfieldMaintenanceRuntime) AttachHooks(bc *core.BlockChain, syncService *tnet.SyncService) error {
	if rt == nil {
		return nil
	}
	if syncService != nil && rt.Backpressure != nil {
		if err := syncService.ConfigureBackpressure(rt.Backpressure); err != nil {
			return fmt.Errorf("configure sync backpressure: %w", err)
		}
	}
	if bc != nil {
		bc.AddOnSolidifiedFlushed(func(flushedUpTo uint64) {
			if idx := bc.UnfrozenTxIndex(); idx != nil {
				idx.SealUpTo(flushedUpTo)
			}
			if rt.EpochRunner != nil {
				rt.EpochRunner.NotifyStageFinish(flushedUpTo)
				rt.EpochRunner.NotifySolidified(flushedUpTo)
			}
			if rt.HistoryWorker != nil {
				rt.HistoryWorker.NotifyWork()
			}
			if rt.CallTraceWorker != nil {
				rt.CallTraceWorker.NotifyWork()
			}
		})
	}
	if syncService != nil {
		syncService.AddSyncCompleteHook(func() {
			if rt.Scheduler != nil {
				rt.Scheduler.UpdateSyncActive(false)
			}
			if rt.Backpressure != nil {
				rt.Backpressure.Evaluate()
			}
			if rt.HistoryWorker != nil {
				rt.HistoryWorker.NotifyWork()
			}
			if rt.CallTraceWorker != nil {
				rt.CallTraceWorker.NotifyWork()
			}
			if rt.EpochRunner != nil && bc != nil {
				if solid := bc.DynProps().LatestSolidifiedBlockNum(); solid > 0 {
					rt.EpochRunner.NotifySolidified(uint64(solid))
				}
			}
			if rt.MaintenanceWorker != nil {
				rt.MaintenanceWorker.NotifyWork()
			}
		})
	}
	return nil
}

// RegisterLifecycles registers the greenfield background services onto stack in
// clean dependency order so stack.Stop() unwinds them in reverse order:
// ColdMaintenanceWorker -> EpochRunner -> CallTraceColdWorker ->
// HistoryColdWorker -> ManifestPublisher -> ResourceScheduler.
func (rt *greenfieldMaintenanceRuntime) RegisterLifecycles(stack *node.Node) {
	if rt == nil || stack == nil {
		return
	}
	if rt.Scheduler != nil {
		stack.RegisterLifecycle(schedulerCloseLifecycle{sched: rt.Scheduler})
	}
	if rt.Publisher != nil {
		stack.RegisterLifecycle(rt.Publisher)
	}
	if rt.HistoryWorker != nil {
		stack.RegisterLifecycle(rt.HistoryWorker)
	}
	if rt.CallTraceWorker != nil {
		stack.RegisterLifecycle(rt.CallTraceWorker)
	}
	if rt.EpochRunner != nil {
		stack.RegisterLifecycle(rt.EpochRunner)
	}
	if rt.MaintenanceWorker != nil {
		stack.RegisterLifecycle(rt.MaintenanceWorker)
	}
}

// BeginStop signals non-blocking cancellation to long-running background
// workers ahead of network/sync teardown.
func (rt *greenfieldMaintenanceRuntime) BeginStop() {
	if rt == nil {
		return
	}
	if rt.EpochRunner != nil {
		rt.EpochRunner.BeginStop()
	}
}

// Close releases non-lifecycle resources (EventLogPublisher) and idempotently
// ensures Publisher and Scheduler are closed on startup-failure or shutdown paths.
func (rt *greenfieldMaintenanceRuntime) Close() error {
	if rt == nil {
		return nil
	}
	rt.closeOnce.Do(func() {
		if rt.MaintenanceWorker != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.MaintenanceWorker.Stop())
		}
		if rt.EpochRunner != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.EpochRunner.Stop())
		}
		if rt.CallTraceWorker != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.CallTraceWorker.Stop())
		}
		if rt.HistoryWorker != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.HistoryWorker.Stop())
		}
		if rt.Publisher != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.Publisher.Close())
		}
		if rt.EventLogPublisher != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.EventLogPublisher.Close())
		}
		if rt.Scheduler != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.Scheduler.Close())
		}
	})
	return rt.closeErr
}
