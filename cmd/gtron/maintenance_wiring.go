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
	return readCanonicalJavaBlockHashByNumberStrict(a.chain.ChainDB(), blockNum)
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

// ensureGreenfieldManifestDirSyncedOnStartup guarantees that any prior process's
// manifest.json rename has durably synced its parent directory strictly BEFORE
// destructive startup recovery (such as ArchiveJournal.Recover) relies on cold
// coverage (Codex P0-03).
func ensureGreenfieldManifestDirSyncedOnStartup(stateSnapshotDir string) error {
	if strings.TrimSpace(stateSnapshotDir) == "" {
		return nil
	}
	if err := statesnapshots.EnsureManifestDirSynced(stateSnapshotDir); err != nil {
		return fmt.Errorf("sync pending snapshot manifest dir %q: %w", stateSnapshotDir, err)
	}
	if err := statesnapshots.EnsureManifestDirSyncedForce(stateSnapshotDir); err != nil {
		return fmt.Errorf("sync snapshot manifest dir %q on startup: %w", stateSnapshotDir, err)
	}
	return nil
}

// validateGreenfieldCallTraceStartupCoverage fails closed with an explicit
// actionable command naming `gtron backfill-call-traces` when
// --index.call-traces is enabled on an already-synced datadir (durableHead > 0)
// that has zero cold CallTrace coverage and no CallTrace journal extents
// (DeepSeek P1-2).
func validateGreenfieldCallTraceStartupCoverage(
	chainCfg *params.ChainConfig,
	db ethdb.KeyValueReader,
	coldCallTraceCovered uint64,
	journal *archivejournal.Journal,
) error {
	if chainCfg == nil || !chainCfg.CallTracesEnabled || coldCallTraceCovered > 0 || db == nil {
		return nil
	}
	head, hasHead, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return fmt.Errorf("read commitment head for call-trace startup check: %w", err)
	}
	if !hasHead || head.BlockNum == 0 {
		return nil
	}
	if journal != nil {
		hasCTData, err := journal.HasCallTraceData()
		if err != nil {
			return fmt.Errorf("inspect call-trace journal extents: %w", err)
		}
		if hasCTData {
			return nil
		}
	}
	return fmt.Errorf(
		"--index.call-traces enabled on already-synced datadir at block %d with coldCallTraceCovered=0 and no CallTrace journal data; run 'gtron backfill-call-traces' ('gtron snapshot backfill-call-traces' + 'gtron snapshot import-call-traces') before enabling --index.call-traces",
		head.BlockNum,
	)
}

// resolveGreenfieldColdCoverage resolves verified cold coverage watermarks for
// ArchiveJournal.Recover(durableHeadNum, coldStateCovered, coldCallTraceCovered)
// at startup, enforcing Codex P0-04 verification against durable commitment
// HEAD and actual surviving cold snapshot coverage strictly before
// ArchiveJournal.Recover can unlink any journal extent.
func resolveGreenfieldColdCoverage(
	db ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	snapMgr *statesnapshots.Manager,
) (coldStateCovered, coldCallTraceCovered uint64, err error) {
	return resolveGreenfieldColdCoverageWithWindow(db, chainDB, snapMgr, 0)
}

func resolveGreenfieldColdCoverageForConfig(
	db ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	snapMgr *statesnapshots.Manager,
	chainConfig *params.ChainConfig,
) (coldStateCovered, coldCallTraceCovered uint64, err error) {
	return resolveColdCoverage(db, chainDB, snapMgr, historyRetentionWindow(chainConfig), chainConfig == nil || chainConfig.HistoryEnabled, chainConfig == nil || chainConfig.CallTracesEnabled)
}

func resolveGreenfieldColdCoverageWithWindow(
	db ethdb.KeyValueStore,
	chainDB *rawdb.ChainDB,
	snapMgr *statesnapshots.Manager,
	historyWindowBlocks uint64,
) (coldStateCovered, coldCallTraceCovered uint64, err error) {
	return resolveColdCoverage(db, chainDB, snapMgr, historyWindowBlocks, true, true)
}

// An expired body is never a substitute for a hash binding. The caller
// must also establish surviving coverage before using such a row.
func readColdStage(db ethdb.KeyValueReader, stage rawdb.StageID, lookup func(uint64) (tcommon.Hash, bool, error), floor uint64) (n uint64, present, expired bool, err error) {
	row, ok, err := rawdb.ReadStageProgressRow(db, stage)
	if err != nil || !ok {
		return 0, ok, false, err
	}
	n = row.BlockNum
	if !row.HasBlockHash || row.BlockHash == (tcommon.Hash{}) {
		return 0, true, false, fmt.Errorf("%s stage %d is not hash-bound", stage, n)
	}
	h, found, err := lookup(n)
	if err != nil {
		return 0, true, false, err
	}
	if !found && n > 0 && n < floor {
		return n, true, true, nil
	}
	if !found {
		return 0, true, false, fmt.Errorf("%s stage %d canonical block is unavailable", stage, n)
	}
	if row.BlockHash != h {
		return 0, true, false, fmt.Errorf("%s stage %d hash %x does not match canonical hash %x", stage, n, row.BlockHash, h)
	}
	return n, true, false, nil
}

func resolveColdCoverage(db ethdb.KeyValueStore, chainDB *rawdb.ChainDB, snapMgr *statesnapshots.Manager, historyWindowBlocks uint64, historyEnabled, callTracesEnabled bool) (coldStateCovered, coldCallTraceCovered uint64, err error) {
	if !historyEnabled && !callTracesEnabled {
		return 0, 0, nil
	}
	lookup := func(n uint64) (tcommon.Hash, bool, error) {
		return readCanonicalJavaBlockHashByNumberStrict(chainDB, n)
	}

	head, hasHead, headErr := rawdb.ReadStateCommitmentHead(db)
	if headErr != nil {
		return 0, 0, fmt.Errorf("read commitment head for cold state coverage: %w", headErr)
	}

	expiryFloor, _, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(db, rawdb.StageChainBlockExpiry, lookup)
	if err != nil {
		return 0, 0, fmt.Errorf("verify %s stage: %w", rawdb.StageChainBlockExpiry, err)
	}
	if !historyEnabled {
		ct, err := resolveGreenfieldColdCallTraceCoverage(db, lookup, snapMgr, head, hasHead, callTracesEnabled, expiryFloor)
		return 0, ct, err
	}
	// Resolve verified snapshot-restore ceilings BEFORE validating
	// StageSnapshotBuild so latest-only or partial-history restored datadirs
	// (where snapshot restore wrote StageSnapshotBuild = head.BlockNum alongside
	// StageSnapshotInstall or StageChainBlockExpiry without cold V7 history up
	// to head.BlockNum) boot cleanly both at the restored cut and after syncing
	// post-restore blocks, while any stale StageSnapshotBuild exceeding
	// max(coldTo, restoredCeiling) still fails closed (Codex P0-04).
	var (
		restoredInstallBlock uint64
		restoredExpiryBlock  uint64
		selectiveRestoreMode bool
	)
	if hasHead && head.BlockNum > 0 {
		persistedMode, hasMode, modeErr := rawdb.ReadHistoryPruneMode(db)
		if modeErr != nil {
			return 0, 0, fmt.Errorf("read persisted history prune mode: %w", modeErr)
		}
		selectiveRestoreMode = hasMode && (persistedMode == "blocks" || persistedMode == "full" || persistedMode == "minimal")

		installTx, hasInstall, instErr := rawdb.ReadStageProgress(db, rawdb.StageSnapshotInstall)
		if instErr != nil {
			return 0, 0, fmt.Errorf("read %s stage: %w", rawdb.StageSnapshotInstall, instErr)
		}
		if hasInstall && installTx > 0 {
			if head.TxNum > 0 && head.TxNum <= installTx {
				restoredInstallBlock = head.BlockNum
			} else {
				cutBlk, okCut, cutErr := findVerifiedRestoredCutBlock(db, head.BlockNum, installTx, lookup)
				if cutErr != nil {
					return 0, 0, fmt.Errorf("resolve restored install cut block for tx %d: %w", installTx, cutErr)
				}
				if okCut && cutBlk > restoredInstallBlock {
					restoredInstallBlock = cutBlk
				}
			}
		}
		if expiryFloor > 0 {
			restoredExpiryBlock = min(expiryFloor, head.BlockNum)
		}
		if expiryFloor > 0 || selectiveRestoreMode {
			// Selective/windowed restores (blocks, and full/minimal with or without
			// a freezer window gap) omit cold state-history segments while restoring
			// hot blocks through cut block H (leaving canonical StateTxRange at H).
			cutBlk, okCut, cutErr := findVerifiedRestoredCutBlock(db, head.BlockNum, 0, lookup)
			if cutErr != nil {
				return 0, 0, fmt.Errorf("resolve selective/windowed restore cut block: %w", cutErr)
			}
			if okCut && cutBlk > restoredExpiryBlock {
				restoredExpiryBlock = cutBlk
			}
		}
	}

	var retentionFloor uint64
	if hasHead && historyWindowBlocks > 0 && head.BlockNum > historyWindowBlocks {
		retentionFloor = head.BlockNum - historyWindowBlocks
	}
	stageStateBlock, hasStageState, expired, err := readColdStage(db, rawdb.StageSnapshotBuild, lookup, max(expiryFloor, retentionFloor))
	if err != nil {
		return 0, 0, fmt.Errorf("verify %s stage: %w", rawdb.StageSnapshotBuild, err)
	}
	if hasStageState {
		if hasHead && stageStateBlock > head.BlockNum {
			return 0, 0, fmt.Errorf(
				"stale %s stage block %d exceeds durable commitment HEAD %d (refusing ArchiveJournal.Recover to prevent unlinking uncoldified extents)",
				rawdb.StageSnapshotBuild, stageStateBlock, head.BlockNum,
			)
		}
		if (snapMgr != nil || expired) && stageStateBlock > 0 {
			coldFrom, coldTo, _, hasCold, covErr := snapMgr.StateHistoryColdBlockCoverage(context.Background())
			if covErr != nil {
				return 0, 0, fmt.Errorf("inspect surviving cold state manifest coverage: %w", covErr)
			}
			restoredCeiling := restoredInstallBlock
			if (historyWindowBlocks > 0 || selectiveRestoreMode) && restoredExpiryBlock > restoredCeiling {
				restoredCeiling = restoredExpiryBlock
			}
			covered := hasCold && stageStateBlock <= coldTo
			if expired && stageStateBlock < coldFrom {
				covered = false
			}
			if (expired || stageStateBlock >= retentionFloor) && !covered && stageStateBlock > restoredCeiling {
				return 0, 0, fmt.Errorf("stale %s stage block %d exceeds surviving cold state coverage %d and restored ceiling %d (hasCold=%t)", rawdb.StageSnapshotBuild, stageStateBlock, coldTo, restoredCeiling, hasCold)
			}
		}
		coldStateCovered = stageStateBlock
	} else {
		coldStateCovered = max(restoredInstallBlock, restoredExpiryBlock)
	}

	coldCallTraceCovered, err = resolveGreenfieldColdCallTraceCoverage(db, lookup, snapMgr, head, hasHead, callTracesEnabled, expiryFloor)
	if err != nil {
		return 0, 0, err
	}
	return coldStateCovered, coldCallTraceCovered, nil
}

func resolveGreenfieldColdCallTraceCoverage(
	db ethdb.KeyValueStore,
	lookup func(uint64) (tcommon.Hash, bool, error),
	snapMgr *statesnapshots.Manager,
	head rawdb.StateCommitmentHead,
	hasHead bool, callTracesEnabled bool, expiryFloor uint64,
) (uint64, error) {
	var coldCallTraceCovered uint64
	stageCTBlock, hasStageCT, expired, err := readColdStage(db, rawdb.StageSnapshotCallTraceBuild, lookup, expiryFloor)
	if err != nil {
		return 0, fmt.Errorf("verify %s stage: %w", rawdb.StageSnapshotCallTraceBuild, err)
	}
	if hasStageCT {
		if hasHead && stageCTBlock > head.BlockNum {
			return 0, fmt.Errorf(
				"stale %s stage block %d exceeds durable commitment HEAD %d (refusing ArchiveJournal.Recover to prevent unlinking uncoldified call-trace extents)",
				rawdb.StageSnapshotCallTraceBuild, stageCTBlock, head.BlockNum,
			)
		}
		if expired && !callTracesEnabled {
			return 0, nil
		}
		if expired && snapMgr == nil {
			return 0, fmt.Errorf("%s stage %d missing cold coverage", rawdb.StageSnapshotCallTraceBuild, stageCTBlock)
		}
		coldCallTraceCovered = stageCTBlock
	}
	if snapMgr != nil {
		ctFrom, ctTo, ctOK, ctErr := snapMgr.CallTraceColdCoverage()
		if ctErr != nil {
			return 0, fmt.Errorf("inspect cold call-trace manifest coverage: %w", ctErr)
		}
		if hasStageCT && stageCTBlock > 0 && (!ctOK || ctFrom > 1 || stageCTBlock > ctTo) {
			return 0, fmt.Errorf(
				"stale %s stage block %d exceeds surviving cold call-trace coverage [%d..%d] (ok=%t)",
				rawdb.StageSnapshotCallTraceBuild, stageCTBlock, ctFrom, ctTo, ctOK,
			)
		}
		if ctOK && ctFrom <= 1 && ctTo > coldCallTraceCovered {
			if hasHead && ctTo > head.BlockNum {
				ctTo = head.BlockNum
			}
			coldCallTraceCovered = ctTo
		}
	}
	return coldCallTraceCovered, nil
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
	if target == 0 || snapMgr == nil {
		return nil
	}
	manifest := snapMgr.Manifest()
	if manifest == nil || len(manifest.Segments) == 0 {
		return nil
	}

	_, _, _, hasHistory, err := snapMgr.StateHistoryColdBlockCoverage(context.Background())
	if err != nil {
		return fmt.Errorf("restart sync: state coverage: %w", err)
	}
	_, _, hasTraces, err := snapMgr.CallTraceColdCoverage()
	if err != nil {
		return fmt.Errorf("restart sync: call-trace coverage: %w", err)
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

	if hasHistory || (chainCfg != nil && chainCfg.HistoryEnabled) {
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

	if hasTraces || (chainCfg != nil && chainCfg.CallTracesEnabled) {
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
	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		return err
	}
	defer mgr.Close()
	return reconcileColdStages(db, chainDB, syncDB, journal, mgr, target)
}

func reconcileColdStages(db ethdb.KeyValueStore, chainDB *rawdb.ChainDB, syncDB func() error, journal *archivejournal.Journal, mgr *statesnapshots.Manager, target uint64) error {
	lookup := func(n uint64) (tcommon.Hash, bool, error) {
		return readCanonicalJavaBlockHashByNumberStrict(chainDB, n)
	}
	_, coldTo, _, hasCold, err := mgr.StateHistoryColdBlockCoverage(context.Background())
	if err != nil {
		return err
	}
	if !hasCold {
		coldTo = 0
	}
	ctFrom, ctTo, hasCT, err := mgr.CallTraceColdCoverage()
	if err != nil {
		return err
	}
	if !hasCT || ctFrom > 1 {
		ctTo = 0
	}
	install, _, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotInstall)
	if err != nil {
		return err
	}
	expiry, _, err := rawdb.ReadChainBlockExpiryTail(db)
	if err != nil {
		return err
	}
	if install > 0 || expiry > 0 {
		cut, ok, err := findVerifiedRestoredCutBlock(db, target, install, lookup)
		if err != nil {
			return err
		}
		if ok {
			coldTo = max(coldTo, cut)
		}
		if head, ok, err := rawdb.ReadStateCommitmentHead(db); err != nil {
			return err
		} else if ok && head.TxNum > 0 && head.TxNum == install && head.BlockNum == target {
			coldTo = target
		}
	}
	// A surviving journal suffix cannot be reclaimed based on stale coverage.
	sv, release := journal.PinStateView(target)
	from, _, ok := sv.Bounds()
	release()
	if ok && from > 0 {
		coldTo = min(coldTo, from-1)
	}
	for _, item := range []struct {
		stage   rawdb.StageID
		ceiling uint64
	}{{rawdb.StageSnapshotBuild, coldTo}, {rawdb.StageSnapshotCallTraceBuild, ctTo}} {
		row, present, err := rawdb.ReadStageProgressRow(db, item.stage)
		if err != nil {
			return err
		}
		if !present {
			continue
		}
		n := min(row.BlockNum, target, item.ceiling)
		if n == 0 {
			if err := rawdb.DeleteStageProgress(db, item.stage); err != nil {
				return err
			}
			continue
		}
		h, found, err := lookup(n)
		if err != nil {
			return err
		}
		if !found {
			if n < expiry && n == row.BlockNum && row.HasBlockHash {
				continue
			}
			return fmt.Errorf("canonical block %d missing while clamping %s after rewind to %d", n, item.stage, target)
		}
		if err := rawdb.WriteStageProgressWithHash(db, item.stage, n, h); err != nil {
			return err
		}
	}
	if syncDB != nil {
		return syncDB()
	}
	return nil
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
	// Reserve 6 cores for foreground on >=10-core hosts; on 6..9-core hosts
	// keep at least half the cores for foreground while giving Tier-0 up to 3
	// sync CPU tokens so History + CallTrace + Epoch lanes can run concurrently
	// without serializing (DeepSeek P2-4 / MiniMax P2-8).
	syncWorkers = gomaxprocs - 6
	if floor := min(gomaxprocs/2, 3); syncWorkers < floor {
		syncWorkers = floor
	}
	syncWorkers = clampInt(syncWorkers, 2, maintenance.DefaultSchedulerSyncMaxCPUWorkers)
	idleWorkers = clampInt(gomaxprocs-2, 2, maintenance.DefaultSchedulerIdleMaxCPUWorkers)
	if idleWorkers < syncWorkers {
		idleWorkers = syncWorkers
	}
	return syncWorkers, idleWorkers, nil
}

type tier0LaneBudgets struct {
	HistoryMemBytes      uint64
	CallTraceMemBytes    uint64
	EpochMemBytes        uint64
	HistoryCPUWorkers    int
	HistoryMinCPUWorkers int
	CallTraceCPUWorkers  int
	CallTraceMinCPU      int
	EpochCPUWorkers      int
	EpochMinCPUWorkers   int
}

// resolveTier0LaneBudgets proportionally scales Tier-0 lane memory
// (55% / 20% / 20% of effectiveMaxMem, capped at production defaults so the
// combined sum is always <= effectiveMaxMem) and scales min CPU budgets so the
// sum of enabled Tier-0 lane minimums fits within syncCPU whenever possible
// (DeepSeek P2-4, MiniMax P2-8).
func resolveTier0LaneBudgets(
	effectiveMaxMem uint64,
	syncCPU, idleCPU int,
	hasHistory, hasCallTrace, hasEpoch bool,
) tier0LaneBudgets {
	if syncCPU < 1 {
		syncCPU = 1
	}
	if idleCPU < syncCPU {
		idleCPU = syncCPU
	}
	scaleMem := func(defaultBytes uint64, pct uint64) uint64 {
		if effectiveMaxMem == 0 {
			return defaultBytes
		}
		share := (effectiveMaxMem * pct) / 100
		if share == 0 {
			share = 1
		}
		return min(defaultBytes, share)
	}
	histMem := scaleMem(statesnapshots.DefaultHistoryColdMemoryBytes, 55)
	ctMem := scaleMem(statesnapshots.DefaultCallTraceColdMemoryBytes, 20)
	epochMem := scaleMem(512<<20, 20)

	histMinCPU := 1
	ctMinCPU := 1
	otherMin := 0
	if hasHistory {
		otherMin += histMinCPU
	}
	if hasCallTrace {
		otherMin += ctMinCPU
	}
	epochMinCPU := 2
	if hasEpoch {
		if syncCPU > otherMin {
			if avail := syncCPU - otherMin; avail < epochMinCPU {
				epochMinCPU = avail
			}
		} else {
			epochMinCPU = 1
		}
	}
	epochMinCPU = clampInt(epochMinCPU, 1, syncCPU)

	// Scale desired CPUWorkers proportionally across enabled Tier-0 lanes so
	// no single lane's elastic Acquire() can consume all syncCPU tokens and
	// silently serialize sibling Tier-0 lanes on smaller hosts (e.g. 8 vCPU),
	// while preserving full production defaults (4 / 2 / 4) when syncCPU >= 10.
	histCPU := statesnapshots.DefaultHistoryColdCPUWorkers
	ctCPU := statesnapshots.DefaultCallTraceColdCPUWorkers
	epochCPU := 4
	enabledDefaults := 0
	if hasHistory {
		enabledDefaults += histCPU
	}
	if hasCallTrace {
		enabledDefaults += ctCPU
	}
	if hasEpoch {
		enabledDefaults += epochCPU
	}
	if enabledDefaults > syncCPU {
		// Allocate each enabled lane its minimum first, then distribute any
		// remaining syncCPU tokens up to each lane's default in round-robin
		// weight order (History, Epoch, CallTrace).
		if hasHistory {
			histCPU = histMinCPU
		}
		if hasCallTrace {
			ctCPU = ctMinCPU
		}
		if hasEpoch {
			epochCPU = epochMinCPU
		}
		used := 0
		if hasHistory {
			used += histCPU
		}
		if hasCallTrace {
			used += ctCPU
		}
		if hasEpoch {
			used += epochCPU
		}
		rem := syncCPU - used
		for rem > 0 {
			progressed := false
			if hasHistory && histCPU < statesnapshots.DefaultHistoryColdCPUWorkers && rem > 0 {
				histCPU++
				rem--
				progressed = true
			}
			if hasEpoch && epochCPU < 4 && rem > 0 {
				epochCPU++
				rem--
				progressed = true
			}
			if hasCallTrace && ctCPU < statesnapshots.DefaultCallTraceColdCPUWorkers && rem > 0 {
				ctCPU++
				rem--
				progressed = true
			}
			if !progressed {
				break
			}
		}
	}

	return tier0LaneBudgets{
		HistoryMemBytes:      histMem,
		CallTraceMemBytes:    ctMem,
		EpochMemBytes:        epochMem,
		HistoryCPUWorkers:    clampInt(histCPU, histMinCPU, idleCPU),
		HistoryMinCPUWorkers: histMinCPU,
		CallTraceCPUWorkers:  clampInt(ctCPU, ctMinCPU, idleCPU),
		CallTraceMinCPU:      ctMinCPU,
		EpochCPUWorkers:      clampInt(epochCPU, epochMinCPU, idleCPU),
		EpochMinCPUWorkers:   epochMinCPU,
	}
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

func diskSeverityTier(avail, total uint64) int {
	if total < 3 {
		return 0
	}
	high := max(uint64(2<<30), total/50)
	low := max(uint64(4<<30), total/25)
	if low >= total {
		high = max(uint64(1), total/50)
		low = max(high+1, total/25)
		if low >= total {
			low = total - 1
			if high >= low {
				high = low - 1
			}
		}
	}
	if avail < high {
		return 2
	}
	if avail < low {
		return 1
	}
	return 0
}

func (p *cachedDiskAvailProbe) sample() (uint64, uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if !p.cachedAt.IsZero() && now.Sub(p.cachedAt) < p.ttl {
		return p.avail, p.total, p.ok
	}
	var (
		worstAvail uint64
		worstTotal uint64
		worstTier  int
		haveAny    bool
		complete   = true
	)
	for _, path := range p.paths {
		usage, err := p.diskFn(path)
		if err != nil || usage.TotalBytes == 0 {
			complete = false
			continue
		}
		tier := diskSeverityTier(usage.AvailBytes, usage.TotalBytes)
		if !haveAny || tier > worstTier || (tier == worstTier && usage.AvailBytes < worstAvail) {
			worstAvail = usage.AvailBytes
			worstTotal = usage.TotalBytes
			worstTier = tier
			haveAny = true
		}
	}
	if !haveAny && !complete && len(p.paths) > 0 {
		// Fail safe when every volume Statfs failed so BackpressureController
		// latches BackpressureDiskSpace instead of treating (0, 0, false) on
		// startup as an unlatched outage.
		if p.total > 0 {
			worstTotal = p.total
		} else {
			worstTotal = 1
		}
	}
	p.cachedAt = now
	p.avail = worstAvail
	p.total = worstTotal
	p.ok = haveAny && complete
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

	workersOnce   sync.Once
	workers       []*onceStopLifecycle
	failureMu     sync.Mutex
	previousEpoch chainfreezer.EpochRunnerStats
	epochFailures [3]bool
	closeOnce     sync.Once
	closeErr      error
}

// currentDurableSolidifiedBlock returns the highest block number that is BOTH
// consensus-solidified at the current canonical head AND durably flushed out of
// blockbuffer into chaindata Pebble. Unlike a monotonic CAS ratchet, this never
// inflates during full Buffer.Flush() of unsolidified blocks and automatically
// rewinds across fork-LCA replay and RestartSyncFromHeight.
func currentDurableSolidifiedBlock(db ethdb.KeyValueReader, bc *core.BlockChain) uint64 {
	if db == nil {
		return 0
	}
	rawHead, ok, err := rawdb.ReadDynamicPropertyStrict(db, "latest_block_header_number")
	if err != nil || !ok || len(rawHead) != 8 {
		return 0
	}
	durableHead := int64(binary.BigEndian.Uint64(rawHead))
	if durableHead <= 0 {
		return 0
	}
	var solid int64
	if bc != nil {
		if dp := bc.DynProps(); dp != nil {
			solid = dp.LatestSolidifiedBlockNum()
		}
	} else if rawSolid, sOK, sErr := rawdb.ReadDynamicPropertyStrict(db, "latest_solidified_block_num"); sErr == nil && sOK && len(rawSolid) == 8 {
		solid = int64(binary.BigEndian.Uint64(rawSolid))
	}
	if solid <= 0 {
		return 0
	}
	return min(uint64(solid), uint64(durableHead))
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

	hasHistoryLane := cfg.Journal != nil && cfg.StateSnapshotDir != "" && cfg.ChainConfig != nil && cfg.ChainConfig.HistoryEnabled
	hasCallTraceLane := cfg.Journal != nil && cfg.StateSnapshotDir != "" && cfg.ChainConfig != nil && cfg.ChainConfig.CallTracesEnabled
	hasEpochLane := cfg.AncientStore != nil && cfg.EpochRunnerConfig.Enabled
	hasEventLogLane := hasEpochLane && cfg.StateSnapshotDir != "" && shouldBuildEventLogSnapshots(cfg.ChainConfig)
	tier0Budgets := resolveTier0LaneBudgets(effectiveMaxMem, syncCPU, idleCPU, hasHistoryLane, hasCallTraceLane, hasEpochLane)

	activePublisherLanes := 0
	if hasHistoryLane {
		activePublisherLanes++
	}
	if hasCallTraceLane {
		activePublisherLanes++
	}
	if hasEventLogLane {
		activePublisherLanes++
	}

	// 3. ManifestPublisher (serialized group-commit writer for stateSnapshotDir).
	if cfg.StateSnapshotDir != "" {
		if err := os.MkdirAll(cfg.StateSnapshotDir, 0o755); err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("create snapshot dir %q: %w", cfg.StateSnapshotDir, err)
		}
		rt.Publisher = statesnapshots.NewManifestPublisher(statesnapshots.ManifestPublisherConfig{
			Dir:                cfg.StateSnapshotDir,
			SyncActive:         cfg.SyncActive,
			BackpressureActive: rt.Backpressure.HoldingFast,
			CompetingPublishersActive: func() bool {
				if activePublisherLanes <= 1 {
					return false
				}
				readyLanes := 0
				if hasHistoryLane {
					if _, steps := cfg.Journal.StateJournalBacklog(); steps > 0 {
						readyLanes++
					}
				}
				if hasCallTraceLane {
					if _, epochs := cfg.Journal.CallTraceJournalBacklog(); epochs > 0 {
						readyLanes++
					}
				}
				if hasEventLogLane && rt.EpochRunner != nil {
					if readyEpochs, _ := rt.EpochRunner.ChainEpochBacklog(); readyEpochs > 0 {
						readyLanes++
					}
				}
				return readyLanes > 1
			},
		})
	}

	// 4. Lane A: HistoryColdWorker (Tier-0 LaneStateHistory).
	if hasHistoryLane && rt.Publisher != nil {
		rt.HistoryWorker, err = statesnapshots.NewHistoryColdWorker(statesnapshots.HistoryColdWorkerConfig{
			Dir:                 cfg.StateSnapshotDir,
			Journal:             cfg.Journal,
			Scheduler:           rt.Scheduler,
			Publisher:           rt.Publisher,
			Backpressure:        rt.Backpressure,
			SyncActive:          cfg.SyncActive,
			SyncChainData:       syncDB,
			HistoryWindowBlocks: historyRetentionWindow(cfg.ChainConfig),
			CurrentSolidifiedBlock: func() uint64 {
				return currentDurableSolidifiedBlock(cfg.DB, cfg.BlockChain)
			},
			OnStageSnapshotBuild: func(toBlock uint64, toBlockHash tcommon.Hash, _ uint64) error {
				return writeMonotonicVerifiedStageSync(cfg.DB, syncDB, rawdb.StageSnapshotBuild, toBlock, toBlockHash)
			},
			MemoryBytes:   tier0Budgets.HistoryMemBytes,
			CPUWorkers:    tier0Budgets.HistoryCPUWorkers,
			MinCPUWorkers: tier0Budgets.HistoryMinCPUWorkers,
		})
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("create HistoryColdWorker: %w", err)
		}
	}

	// 5. Lane B: CallTraceColdWorker (Tier-0 LaneCallTraces).
	if hasCallTraceLane && rt.Publisher != nil {
		rt.CallTraceWorker, err = statesnapshots.NewCallTraceColdWorker(statesnapshots.CallTraceColdWorkerConfig{
			Dir:           cfg.StateSnapshotDir,
			Journal:       cfg.Journal,
			Scheduler:     rt.Scheduler,
			Publisher:     rt.Publisher,
			Backpressure:  rt.Backpressure,
			SyncActive:    cfg.SyncActive,
			SyncChainData: syncDB,
			OnStageCallTraceBuild: func(toBlock uint64, toBlockHash tcommon.Hash) error {
				return writeMonotonicVerifiedStageSync(cfg.DB, syncDB, rawdb.StageSnapshotCallTraceBuild, toBlock, toBlockHash)
			},
			MemoryBytes:   tier0Budgets.CallTraceMemBytes,
			CPUWorkers:    tier0Budgets.CallTraceCPUWorkers,
			MinCPUWorkers: tier0Budgets.CallTraceMinCPU,
		})
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("create CallTraceColdWorker: %w", err)
		}
	}

	// 6. Lane C + D: EpochRunner (Tier-0 LaneChainEpoch + Tier-1 tx-index merge).
	if hasEpochLane {
		epochCfg := cfg.EpochRunnerConfig
		archiveEventLogs := shouldBuildEventLogSnapshots(cfg.ChainConfig)
		epochCfg.BuildEventLogs = archiveEventLogs && rt.Publisher != nil
		epochCfg.ExternalizeV2ReceiptLogs = archiveEventLogs && rt.Publisher != nil
		epochCfg.BlockExpiryWindow = blockExpiryWindow(cfg.ChainConfig)
		epochCfg.Scheduler = rt.Scheduler
		epochCfg.Backpressure = rt.Backpressure
		epochCfg.SyncActive = cfg.SyncActive
		epochCfg.EpochMemoryBytes = tier0Budgets.EpochMemBytes
		epochCfg.EpochCPUWorkers = tier0Budgets.EpochCPUWorkers
		epochCfg.EpochMinCPUWorkers = tier0Budgets.EpochMinCPUWorkers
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
					return readCanonicalJavaBlockHashByNumberStrict(cfg.BlockChain.ChainDB(), n)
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
			VerifyActive:             statesnapshots.NewScopedCachedActiveManifestVerifier(),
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
		bc.SetColdWorkersPauser(func() func() {
			var resumes []func()
			if rt.HistoryWorker != nil {
				resumes = append(resumes, rt.HistoryWorker.Pause())
			}
			if rt.CallTraceWorker != nil {
				resumes = append(resumes, rt.CallTraceWorker.Pause())
			}
			if rt.EpochRunner != nil {
				resumes = append(resumes, rt.EpochRunner.Pause())
			}
			if rt.MaintenanceWorker != nil {
				resumes = append(resumes, rt.MaintenanceWorker.Pause())
			}
			return func() {
				for i := len(resumes) - 1; i >= 0; i-- {
					resumes[i]()
				}
			}
		})
		bc.AddOnSolidifiedFlushed(func(flushedUpTo uint64) {
			if rt.EpochRunner != nil {
				rt.EpochRunner.NotifyStageFinish(flushedUpTo)
				var clampedSolid uint64
				if dp := bc.DynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
					clampedSolid = min(flushedUpTo, uint64(dp.LatestSolidifiedBlockNum()))
				}
				if clampedSolid > 0 {
					rt.EpochRunner.NotifySolidified(clampedSolid)
				}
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
	for _, worker := range rt.lifecycles() {
		stack.RegisterLifecycle(worker)
	}
}

func (rt *greenfieldMaintenanceRuntime) lifecycles() []*onceStopLifecycle {
	rt.workersOnce.Do(func() {
		add := func(lc node.Lifecycle) { rt.workers = append(rt.workers, newOnceStopLifecycle(lc)) }
		if rt.Scheduler != nil {
			add(schedulerCloseLifecycle{sched: rt.Scheduler})
		}
		if rt.Publisher != nil {
			add(rt.Publisher)
		}
		if rt.HistoryWorker != nil {
			add(rt.HistoryWorker)
		}
		if rt.CallTraceWorker != nil {
			add(rt.CallTraceWorker)
		}
		if rt.EpochRunner != nil {
			add(rt.EpochRunner)
		}
		if rt.MaintenanceWorker != nil {
			add(rt.MaintenanceWorker)
		}
	})
	return rt.workers
}

// EpochRunner exports cumulative counters. Latch each new error until its
// own lane makes progress, so a recovered transient does not page forever.
func (rt *greenfieldMaintenanceRuntime) epochFailureActive(s chainfreezer.EpochRunnerStats) bool {
	rt.failureMu.Lock()
	defer rt.failureMu.Unlock()
	prev := rt.previousEpoch
	rt.previousEpoch = s
	update := func(i int, failed, progress bool) { rt.epochFailures[i] = failed || (rt.epochFailures[i] && !progress) }
	update(0, s.EpochErrors > prev.EpochErrors, s.EpochsFrozen > prev.EpochsFrozen || s.O1HotPrunes > prev.O1HotPrunes)
	update(1, s.BlockExpiryErrors > prev.BlockExpiryErrors, s.BlockExpiryTail > prev.BlockExpiryTail)
	update(2, s.TxCompactErrors > prev.TxCompactErrors, s.TxCompactMerges > prev.TxCompactMerges)
	return rt.epochFailures != [3]bool{}
}

func (rt *greenfieldMaintenanceRuntime) failureActive() bool {
	if rt == nil {
		return false
	}
	if rt.EpochRunner != nil && rt.epochFailureActive(rt.EpochRunner.Snapshot()) {
		return true
	}
	if rt.Backpressure != nil {
		s := rt.Backpressure.Snapshot()
		if s.ChainDataStalled || s.Reasons&maintenance.BackpressureDiskSpace != 0 {
			return true
		}
	}
	return rt.HistoryWorker != nil && rt.HistoryWorker.Stats().LastError != "" ||
		rt.CallTraceWorker != nil && rt.CallTraceWorker.Stats().LastError != "" ||
		rt.MaintenanceWorker != nil && rt.MaintenanceWorker.Stats().LastError != ""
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
		workers := rt.lifecycles()
		for i := len(workers) - 1; i >= 0; i-- {
			rt.closeErr = errors.Join(rt.closeErr, workers[i].Stop())
		}
		if rt.EventLogPublisher != nil {
			rt.closeErr = errors.Join(rt.closeErr, rt.EventLogPublisher.Close())
		}
	})
	return rt.closeErr
}
