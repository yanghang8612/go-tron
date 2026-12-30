package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/gofrs/flock"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	statepruning "github.com/tronprotocol/go-tron/core/state/pruning"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
)

var (
	snapshotBootstrapFlag = &cli.BoolFlag{
		Name:  "snapshot.bootstrap",
		Usage: "Before starting a fresh node, fetch and restore a signed remote snapshot, then continue normal sync",
	}
	snapshotDirFlag = &cli.StringFlag{
		Name:  "snapshot.dir",
		Usage: "Local state snapshot directory containing snapshot-catalog.json and manifest.json",
	}
	snapshotURLFlag = &cli.StringFlag{
		Name:    "snapshot.url",
		Usage:   "HTTP(S) base URL for a remote snapshot directory",
		EnvVars: []string{"GTRON_SNAPSHOT_URL"},
	}
	snapshotResetFlag = &cli.BoolFlag{
		Name:  "snapshot.reset",
		Usage: "Delete the local snapshot directory before fetching the remote snapshot",
	}
	snapshotFetchConcurrencyFlag = &cli.IntFlag{
		Name:  "snapshot.fetch.concurrency",
		Usage: "Maximum concurrent snapshot segment downloads (0 = default)",
	}
	snapshotFetchModeFlag = &cli.StringFlag{
		Name:  "snapshot.fetch.mode",
		Usage: "Selective OtterSync-style snapshot fetch profile: all (default) | full | blocks | minimal | archive | latest",
		Value: string(statesnapshots.FetchProfileAll),
	}
	snapshotFetchWindowFlag = &cli.Uint64Flag{
		Name:  "snapshot.fetch.window",
		Usage: "Optional rolling block window override for --snapshot.fetch.mode=full|minimal (0 = mode default)",
	}
	snapshotTrustedCatalogKeyFlag = &cli.StringSliceFlag{
		Name:    "snapshot.trusted-key",
		Usage:   "Trusted Ed25519 snapshot catalog public key as hex; repeatable or comma-separated",
		EnvVars: []string{"GTRON_SNAPSHOT_TRUSTED_KEY"},
	}
	snapshotTrustedCatalogKeyFileFlag = &cli.StringFlag{
		Name:    "snapshot.trusted-key-file",
		Usage:   "File containing trusted Ed25519 snapshot catalog public keys, one per line; # comments and comma-separated entries are allowed",
		EnvVars: []string{"GTRON_SNAPSHOT_TRUSTED_KEY_FILE"},
	}
	snapshotForkConfigHashFlag = &cli.StringFlag{
		Name:    "snapshot.fork-config-hash",
		Usage:   "Expected fork config hash as sha256:<hex>; required when the catalog carries forkConfigHash",
		EnvVars: []string{"GTRON_SNAPSHOT_FORK_CONFIG_HASH"},
	}
	snapshotCatalogSigningKeyFlag = &cli.StringFlag{
		Name:    "snapshot.signing-key",
		Usage:   "Ed25519 catalog signing key as a 32-byte seed or 64-byte private key in hex",
		EnvVars: []string{"GTRON_SNAPSHOT_SIGNING_KEY"},
	}
	snapshotCatalogSigningKeyFileFlag = &cli.StringFlag{
		Name:    "snapshot.signing-key-file",
		Usage:   "File containing the Ed25519 catalog signing key as a 32-byte seed or 64-byte private key in hex",
		EnvVars: []string{"GTRON_SNAPSHOT_SIGNING_KEY_FILE"},
	}
	snapshotServeFlag = &cli.BoolFlag{
		Name:    "snapshot.serve",
		Usage:   "Serve the signed catalog and immutable published snapshot generations over a dedicated HTTP listener",
		EnvVars: []string{"GTRON_SNAPSHOT_SERVE"},
	}
	snapshotServeAddrFlag = &cli.StringFlag{
		Name:    "snapshot.serve.addr",
		Usage:   "Snapshot HTTP listener address",
		Value:   "127.0.0.1",
		EnvVars: []string{"GTRON_SNAPSHOT_SERVE_ADDR"},
	}
	snapshotServePortFlag = &cli.IntFlag{
		Name:    "snapshot.serve.port",
		Usage:   "Snapshot HTTP listener port",
		Value:   6072,
		EnvVars: []string{"GTRON_SNAPSHOT_SERVE_PORT"},
	}
	snapshotCatalogRetainFlag = &cli.IntFlag{
		Name:    "snapshot.catalog-retain",
		Usage:   "Minimum number of immutable published catalog generations retained for resumable downloads",
		Value:   statesnapshots.DefaultPublishedSnapshotRetain,
		EnvVars: []string{"GTRON_SNAPSHOT_CATALOG_RETAIN"},
	}
	snapshotCatalogGraceFlag = &cli.DurationFlag{
		Name:    "snapshot.catalog-grace",
		Usage:   "Minimum age before an obsolete published catalog generation and its segment leases may expire",
		Value:   statesnapshots.DefaultPublishedSnapshotGrace,
		EnvVars: []string{"GTRON_SNAPSHOT_CATALOG_GRACE"},
	}
	snapshotFromBlockFlag = &cli.Uint64Flag{
		Name:  "snapshot.from-block",
		Usage: "First chain-freezer block number to snapshot, inclusive",
	}
	snapshotToBlockFlag = &cli.Uint64Flag{
		Name:  "snapshot.to-block",
		Usage: "Last chain-freezer block number to snapshot, inclusive",
	}
	snapshotFromColdFlag = &cli.BoolFlag{
		Name:  "snapshot.from-cold",
		Usage: "Build derived snapshot segments from existing verified cold sidecars in --snapshot.dir instead of hot rawdb rows",
	}
	snapshotETLTempDirFlag = &cli.StringFlag{
		Name:    "snapshot.etl.tempdir",
		Usage:   "Parent directory for temporary snapshot ETL run files",
		EnvVars: []string{"GTRON_SNAPSHOT_ETL_TEMPDIR"},
		Hidden:  true,
	}
	snapshotETLBufferMiBFlag = &cli.Uint64Flag{
		Name:    "snapshot.etl.buffer",
		Usage:   "Snapshot ETL memory buffer limit in MiB (0 = default)",
		EnvVars: []string{"GTRON_SNAPSHOT_ETL_BUFFER"},
		Hidden:  true,
	}
	snapshotETLBatchMiBFlag = &cli.Uint64Flag{
		Name:    "snapshot.etl.batch",
		Usage:   "Snapshot ETL output batch size in MiB (0 = default)",
		EnvVars: []string{"GTRON_SNAPSHOT_ETL_BATCH"},
		Hidden:  true,
	}
	snapshotLatestBuildBlocksFlag = &cli.Uint64Flag{
		Name:    "snapshot.latest-build-blocks",
		Usage:   "Minimum solidified blocks between full-keyspace latest-state snapshot builds (0 disables unless --snapshot.catalog-signing-key-file is set, which defaults to 40000)",
		EnvVars: []string{"GTRON_SNAPSHOT_LATEST_BUILD_BLOCKS"},
	}
	snapshotVerifyFullScanFlag = &cli.BoolFlag{
		Name:    "snapshot.verify-full-scan",
		Usage:   "Perform an additional full-database Pebble re-scan after pre-ingest in-flight MuHash3072 verification during snapshot restore/bootstrap",
		EnvVars: []string{"GTRON_SNAPSHOT_VERIFY_FULL_SCAN"},
	}
)

func snapshotCommand() *cli.Command {
	return &cli.Command{
		Name:  "snapshot",
		Usage: "Manage verified state snapshots",
		Subcommands: []*cli.Command{
			{
				Name:  "ls",
				Usage: "List active and retired cold snapshot segments grouped by family without opening chaindata",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					dbAlertJSONFlag,
				},
				Action: snapshotLsCmd,
			},
			{
				Name:  "manifest",
				Usage: "Print active cold snapshot manifest metadata, progress watermarks, and signed catalog status",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					dbAlertJSONFlag,
				},
				Action: snapshotManifestCmd,
			},
			{
				Name:  "build-latest",
				Usage: "Build authenticated latest-state snapshot segments from local chaindata without modifying the database",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					snapshotDirFlag,
					snapshotForkConfigHashFlag,
				},
				Action: snapshotBuildLatestCmd,
			},
			{
				Name:  "restore",
				Usage: "Restore latest state and state-domain history from a signed local snapshot catalog",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotFetchModeFlag,
					snapshotFetchWindowFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
					snapshotVerifyFullScanFlag,
					snapshotETLTempDirFlag,
					snapshotETLBufferMiBFlag,
					snapshotETLBatchMiBFlag,
				},
				Action: snapshotRestoreCmd,
			},
			{
				Name:  "fetch",
				Usage: "Download a signed remote snapshot catalog, manifest, and mode-selected active segments",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					snapshotDirFlag,
					snapshotURLFlag,
					snapshotResetFlag,
					snapshotFetchConcurrencyFlag,
					snapshotFetchModeFlag,
					snapshotFetchWindowFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
				},
				Action: snapshotFetchCmd,
			},
			{
				Name:  "sync",
				Usage: "Incrementally pull newly published immutable snapshot segments into an existing local snapshot dir (OtterSync-style)",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					snapshotDirFlag,
					snapshotURLFlag,
					snapshotFetchConcurrencyFlag,
					snapshotFetchModeFlag,
					snapshotFetchWindowFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
				},
				Action: snapshotSyncCmd,
			},
			{
				Name:  "verify",
				Usage: "Verify a signed local snapshot catalog, manifest, and mode-selected active segments",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					snapshotDirFlag,
					snapshotFetchModeFlag,
					snapshotFetchWindowFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
				},
				Action: snapshotVerifyCmd,
			},
			{
				Name:  "bootstrap",
				Usage: "Fetch a signed remote snapshot and restore it into the local datadir",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotURLFlag,
					snapshotResetFlag,
					snapshotFetchConcurrencyFlag,
					snapshotFetchModeFlag,
					snapshotFetchWindowFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
					snapshotVerifyFullScanFlag,
					snapshotETLTempDirFlag,
					snapshotETLBufferMiBFlag,
					snapshotETLBatchMiBFlag,
				},
				Action: snapshotBootstrapCmd,
			},
			{
				Name:  "publish-catalog",
				Usage: "Sign the local production snapshot manifest as snapshot-catalog.json",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotCatalogSigningKeyFlag,
					snapshotCatalogSigningKeyFileFlag,
				},
				Action: snapshotPublishCatalogCmd,
			},
			{
				Name:  "build-freezer",
				Usage: "Build a chain-freezer snapshot segment from local ancient rows",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					snapshotDirFlag,
					snapshotFromBlockFlag,
					snapshotToBlockFlag,
					snapshotForkConfigHashFlag,
					snapshotETLTempDirFlag,
					snapshotETLBufferMiBFlag,
					snapshotETLBatchMiBFlag,
				},
				Action: snapshotBuildFreezerCmd,
			},
			{
				Name:  "build-balance-traces",
				Usage: "Build a cold account/balance trace snapshot segment from local rawdb trace rows",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotFromBlockFlag,
					snapshotToBlockFlag,
					snapshotFromColdFlag,
					snapshotForkConfigHashFlag,
					snapshotETLTempDirFlag,
					snapshotETLBufferMiBFlag,
					snapshotETLBatchMiBFlag,
				},
				Action: snapshotBuildBalanceTracesCmd,
			},
			{
				Name:  "build-section-blooms",
				Usage: "Build a cold section-bloom snapshot segment from local rawdb bloom rows",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotFromBlockFlag,
					snapshotToBlockFlag,
					snapshotFromColdFlag,
					snapshotForkConfigHashFlag,
					snapshotETLTempDirFlag,
					snapshotETLBufferMiBFlag,
					snapshotETLBatchMiBFlag,
				},
				Action: snapshotBuildSectionBloomsCmd,
			},
			{
				Name:  "build-event-logs",
				Usage: "Build a cold event-log snapshot segment from retained blocks and transaction infos",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotFromBlockFlag,
					snapshotToBlockFlag,
					snapshotFromColdFlag,
					snapshotForkConfigHashFlag,
					snapshotETLTempDirFlag,
					snapshotETLBufferMiBFlag,
					snapshotETLBatchMiBFlag,
				},
				Action: snapshotBuildEventLogsCmd,
			},
			{
				Name:  "build-derived-indexes",
				Usage: "Build cold balance-trace, section-bloom, and event-log snapshot segments",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotFromBlockFlag,
					snapshotToBlockFlag,
					snapshotFromColdFlag,
					snapshotForkConfigHashFlag,
					snapshotETLTempDirFlag,
					snapshotETLBufferMiBFlag,
					snapshotETLBatchMiBFlag,
				},
				Action: snapshotBuildDerivedIndexesCmd,
			},
			{
				Name:  "event-log-index-stats",
				Usage: "Print event-log address/topic index key and posting statistics",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
				},
				Action: snapshotEventLogIndexStatsCmd,
			},
			{
				Name:  "prune-chain-lookups",
				Usage: "Delete hot block/transaction lookup indexes covered by verified chain-freezer sidecars",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
				},
				Action: snapshotPruneChainLookupsCmd,
			},
			{
				Name:  "prune-balance-traces",
				Usage: "Delete hot account/balance trace rows covered by verified cold balance-trace segments",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
				},
				Action: snapshotPruneBalanceTracesCmd,
			},
			{
				Name:  "prune-section-blooms",
				Usage: "Delete hot section-bloom rows covered by verified cold section-bloom segments",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFlag,
					witnessKeyFlag,
					devFullFeaturesFlag,
					devMaintenanceIntervalFlag,
					dbCacheFlag,
					dbHandlesFlag,
					dbMemtableFlag,
					dbL0CompactionFlag,
					dbL0StopFlag,
					snapshotDirFlag,
					snapshotTrustedCatalogKeyFlag,
					snapshotTrustedCatalogKeyFileFlag,
					snapshotForkConfigHashFlag,
				},
				Action: snapshotPruneSectionBloomsCmd,
			},
			{
				Name:  "prune-retired",
				Usage: "Delete retired snapshot segment files that are no longer active",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotCatalogRetainFlag,
					snapshotCatalogGraceFlag,
				},
				Action: snapshotPruneRetiredCmd,
			},
			{
				Name:  "backfill-call-traces",
				Usage: "Offline parallel backfill of unified CallTraces (.cti + GTCTRT01 .ctr, including precompiles) from an existing archive datadir",
				Flags: []cli.Flag{
					dataDirFlag,
					testnetFlag,
					genesisFileFlag,
					devFullFeaturesFlag, devMaintenanceIntervalFlag, witnessKeyFlag, witnessKeysFileFlag,
					devFlag,
					snapshotDirFlag,
					snapshotFromBlockFlag,
					snapshotToBlockFlag,
					backfillOutputFlag,
					backfillWorkersFlag,
					backfillSegmentBlocksFlag,
					backfillCompactFlag,
					backfillColdChunkFlag,
				},
				Action: snapshotBackfillCallTracesCmd,
			},
			{
				Name:  "import-call-traces",
				Usage: "Verify and atomically publish backfilled CallTraces (.cti/.ctr) into state-snapshots/manifest.json",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					backfillInputFlag,
					backfillPruneHotFlag,
				},
				Action: snapshotImportCallTracesCmd,
			},
		},
	}
}

func snapshotFetchCmd(ctx *cli.Context) error {
	return snapshotFetchWithLockOption(ctx, true)
}

func snapshotFetchWithLockOption(ctx *cli.Context, acquireLock bool) error {
	return fetchSnapshotInto(ctx, snapshotDir(ctx, makeConfig(ctx).DataDir), acquireLock)
}

func fetchSnapshotInto(ctx *cli.Context, dir string, acquireLock bool) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	trustedKeys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		return err
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromGenesis(genesis, forkConfigHash)
	if err != nil {
		return err
	}
	baseURL, err := snapshotRemoteURL(ctx)
	if err != nil {
		return err
	}
	if err := statesnapshots.ValidateRemoteSnapshotBaseURL(baseURL); err != nil {
		return err
	}
	concurrency := ctx.Int("snapshot.fetch.concurrency")
	if err := statesnapshots.ValidateRemoteSnapshotFetchConcurrency(concurrency); err != nil {
		return err
	}
	profile, err := statesnapshots.NormalizeFetchProfile(ctx.String("snapshot.fetch.mode"))
	if err != nil {
		return err
	}
	if acquireLock {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create snapshot directory %q: %w", dir, err)
		}
		resolvedDir, _, _, _, unlock, lockErr := acquireOfflineSnapshotMigrationLocksWithChainDB(ctx, dir, "snapshot fetch")
		if lockErr != nil {
			return lockErr
		}
		defer func() { _ = unlock() }()
		dir = resolvedDir
	}
	if ctx.Bool("snapshot.reset") {
		if err := resetSnapshotFetchDir(dir, cfg.DataDir); err != nil {
			return err
		}
	}
	result, err := statesnapshots.FetchRemoteSnapshot(contextOrBackground(ctx), statesnapshots.FetchRemoteSnapshotOptions{
		BaseURL:                baseURL,
		Dir:                    dir,
		Expected:               identity,
		TrustedKeys:            trustedKeys,
		MaxConcurrentDownloads: concurrency,
		Profile:                profile,
		BlockWindow:            ctx.Uint64("snapshot.fetch.window"),
	})
	if err != nil {
		return err
	}
	fmt.Printf("Snapshot fetched: mode=%s txRange=[%d,%d] activeSegments=%d filesDownloaded=%d alreadyPresent=%d skipped=%d bytesDownloaded=%d bytesSkipped=%d\n",
		profile,
		result.Catalog.VisibleTxStart,
		result.Catalog.VisibleTxEnd,
		result.Verification.ActiveSegments,
		result.FilesDownloaded,
		result.SegmentsAlreadyPresent,
		result.SegmentsSkipped,
		result.BytesDownloaded,
		result.BytesSkipped,
	)
	return nil
}

// snapshotSyncCmd incrementally synchronizes new immutable snapshot segments
// from a signed remote catalog without wiping already-verified local segments.
func snapshotSyncCmd(ctx *cli.Context) error {
	if ctx.Bool(snapshotResetFlag.Name) {
		return errors.New("snapshot sync does not allow --snapshot.reset")
	}
	return snapshotFetchCmd(ctx)
}

func snapshotVerifyCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	trustedKeys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		return err
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromGenesis(genesis, forkConfigHash)
	if err != nil {
		return err
	}
	profile, err := statesnapshots.NormalizeFetchProfile(ctx.String("snapshot.fetch.mode"))
	if err != nil {
		return err
	}
	catalog, report, err := statesnapshots.VerifySignedSnapshotCatalogProfile(
		snapshotDir(ctx, cfg.DataDir),
		identity,
		trustedKeys,
		profile,
		ctx.Uint64("snapshot.fetch.window"),
	)
	if err != nil {
		return err
	}
	fmt.Printf("Snapshot verified: mode=%s txRange=[%d,%d] activeSegments=%d signer=%s manifestChecksum=%s\n",
		profile,
		catalog.VisibleTxStart,
		catalog.VisibleTxEnd,
		report.ActiveSegments,
		catalog.Signer,
		catalog.ManifestChecksum,
	)
	return nil
}

func snapshotBootstrapCmd(ctx *cli.Context) error {
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	if err := validateBootstrapHistory(ctx, genesis.Config); err != nil {
		return err
	}
	return snapshotBootstrapWithLockOption(ctx, true)
}

func snapshotBootstrapWithLockOption(ctx *cli.Context, acquireLock bool) error {
	profile, err := statesnapshots.NormalizeFetchProfile(ctx.String("snapshot.fetch.mode"))
	if err != nil {
		return err
	}
	if profile == statesnapshots.FetchProfileLatest {
		return fmt.Errorf("--snapshot.bootstrap requires block coverage (all|archive|blocks|full|minimal), got %q; use 'gtron snapshot fetch/sync --snapshot.fetch.mode=latest' for latest-only downloads", profile)
	}
	dataDir := makeConfig(ctx).DataDir
	rawLocal := evalAbsCleanPath(stateSnapshotsDir(dataDir))
	rawDir := evalAbsCleanPath(snapshotDir(ctx, dataDir))
	redirectToLocal := false
	if rawDir != rawLocal && !strings.HasPrefix(rawDir, rawLocal+string(filepath.Separator)) {
		if _, err := os.Lstat(filepath.Join(rawDir, statesnapshots.ManifestFile)); err == nil {
			redirectToLocal = true
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	dir, local, unlock, err := lockRestoreDirs(ctx, dataDir, acquireLock, !redirectToLocal)
	if err != nil {
		return err
	}
	defer unlock()
	// FetchRemoteSnapshot also publishes a mutable root. Preserve a shared
	// external root by fetching into the node's own directory in that case,
	// re-checking under the acquired lock in case another publisher published
	// between the pre-lock Lstat and lock acquisition.
	if !redirectToLocal && dir != local && !strings.HasPrefix(dir, local+string(filepath.Separator)) {
		if _, err := os.Lstat(filepath.Join(dir, statesnapshots.ManifestFile)); err == nil {
			redirectToLocal = true
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	if redirectToLocal {
		dir = local
	}
	if err := snapshotBootstrapPreflightRestoreTarget(ctx); err != nil {
		return err
	}
	if err := fetchSnapshotInto(ctx, dir, false); err != nil {
		return err
	}
	return restoreLockedSnapshot(ctx, dir, local, true)
}

// bootstrapRuntimeSnapshot keeps startup opt-in and reuses the same verified
// restore path as the explicit snapshot bootstrap command.
func bootstrapRuntimeSnapshot(ctx *cli.Context) error {
	return bootstrapRuntimeSnapshotWithLock(ctx, nil)
}

func bootstrapRuntimeSnapshotWithLock(ctx *cli.Context, localLock *flock.Flock) error {
	if !ctx.Bool("snapshot.bootstrap") {
		return nil
	}
	if ctx.Bool("dev") {
		return errors.New("--snapshot.bootstrap does not support --dev")
	}
	var err error
	if localLock == nil {
		err = snapshotBootstrapCmd(ctx)
	} else {
		err = snapshotBootstrapWithLockOption(ctx, false)
	}
	if err != nil {
		return fmt.Errorf("bootstrap remote snapshot: %w", err)
	}
	return nil
}

// Runtime bootstrap already holds the node's local writer lock. Offline
// commands acquire both roots and retain them across preflight and publication.
func lockRestoreDirs(ctx *cli.Context, dataDir string, lockLocal, writeSource bool) (string, string, func(), error) {
	local := stateSnapshotsDir(dataDir)
	dir := snapshotDir(ctx, dataDir)
	var locks []*flock.Flock
	unlock := func() {
		for _, l := range locks {
			_ = l.Close()
		}
	}
	if lockLocal {
		l, err := acquireRuntimeSnapshotWriterLock(local)
		if err != nil {
			return "", "", nil, err
		}
		locks = append(locks, l)
	}
	local = evalAbsCleanPath(local)
	dir = evalAbsCleanPath(dir)
	if dir != local {
		var l *flock.Flock
		var err error
		if writeSource {
			l, err = acquireRuntimeSnapshotWriterLock(dir)
		} else {
			// An external catalog can be a read-only export. Coordinate
			// with an existing writer lock without creating files there.
			l, err = trySnapshotDirectoryLock(dir, false)
		}
		if err != nil {
			unlock()
			return "", "", nil, err
		}
		if l != nil {
			locks = append(locks, l)
		}
	}
	return dir, local, unlock, nil
}

func snapshotRestoreCmd(ctx *cli.Context) error {
	dir, local, unlock, err := lockRestoreDirs(ctx, makeConfig(ctx).DataDir, true, false)
	if err != nil {
		return err
	}
	defer unlock()
	return restoreLockedSnapshot(ctx, dir, local, false)
}

func restoreLockedSnapshot(ctx *cli.Context, dir, local string, ownedSourceDir bool) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	trustedKeys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		return err
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	profile, err := statesnapshots.NormalizeFetchProfile(ctx.String("snapshot.fetch.mode"))
	if err != nil {
		return err
	}
	if profile == statesnapshots.FetchProfileLatest {
		return errors.New("snapshot restore does not support --snapshot.fetch.mode=latest; use all|archive|blocks|full|minimal")
	}
	fetchWindow := ctx.Uint64("snapshot.fetch.window")
	windowed := profile == statesnapshots.FetchProfileFull || profile == statesnapshots.FetchProfileMinimal

	cacheMiB, handles, tune, err := makePebbleConfig(ctx)
	if err != nil {
		return err
	}
	db, _, err := openGreenfieldChaindataDB(ctx, cfg.DataDir, chainDataDir(cfg.DataDir), cacheMiB, handles, tune, false)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ancientStore, ancientReader, closeAncient, err := openSnapshotRestoreAncientStore(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()

	wireGenesis, err := core.GenesisWireBlock(genesis)
	if err != nil {
		return fmt.Errorf("build wire genesis: %w", err)
	}
	chainConfig, genesisHash := genesis.Config, wireGenesis.Hash()
	if err := ensureSnapshotRestoreBootstrapDatadir(db, genesisHash); err != nil {
		return err
	}
	identity := snapshotExpectedChainIdentity(chainConfig, genesis, genesisHash, forkConfigHash)
	etlOpts, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	restoreOpts := snapshotRestoreVerificationOptions(db)
	restoreOpts.ETL = etlOpts
	restoreOpts.Profile = profile
	restoreOpts.WindowBlocks = fetchWindow
	pinned, err := statesnapshots.PinVerifiedCatalogManifest(dir, identity, trustedKeys, profile, fetchWindow)
	if err != nil {
		return err
	}
	verifiedScopedManifest := pinned.Manifest()
	if err := statesnapshots.VerifyChainFreezerRestoreTargetWithOptions(ancientReader, dir, verifiedScopedManifest, windowed); err != nil {
		return err
	}
	var freezerResult *statesnapshots.RestoreVerifiedChainFreezerResult
	var canonicalBoundary *statesnapshots.RestoreCanonicalBoundaryResult
	var genesisStateRoot common.Hash
	var restoreAlignHead, restoreAlignAnchor uint64
	var restoreAlignHash common.Hash
	restoreOpts.BeforePublish = func(staged ethdb.KeyValueStore, manifest *statesnapshots.Manifest) error {
		// The ingest API reopens the signed catalog. Pin its actual verified cut
		// and complete segment set to the preflight under the same writer lock.
		if manifest.Generation != verifiedScopedManifest.Generation || manifest.LatestStateTxNum != verifiedScopedManifest.LatestStateTxNum || !slices.Equal(manifest.Segments, verifiedScopedManifest.Segments) {
			return errors.New("snapshot catalog changed after restore preflight")
		}
		var cutBlock uint64
		if head, ok, headErr := rawdb.ReadStateCommitmentHead(staged); headErr != nil {
			return headErr
		} else if ok {
			cutBlock = head.BlockNum
		}
		var err error
		freezerResult, err = statesnapshots.RestoreChainFreezerFromPinnedManifestWithOptions(ancientStore, dir, manifest, statesnapshots.RestoreChainFreezerOptions{
			IndexWriter:       staged,
			ProgressWriter:    staged,
			HotBlockWriter:    staged,
			PreferColdIndexes: !windowed,
			WindowedRestore:   windowed,
			CutBlock:          cutBlock,
			ETL:               etlOpts,
		})
		if err != nil {
			return err
		}
		chain := rawdb.NewChainDB(staged, ancientStore)
		stored, ok, err := rawdb.ReadBlockStrict(chain, 0)
		if err != nil {
			return err
		}
		if !ok || stored.Hash() != genesisHash {
			return errors.New("snapshot restore chain genesis differs from expected wire identity")
		}
		canonicalBoundary, err = statesnapshots.VerifyCanonicalBoundaryFromRestoredSnapshot(staged, chain, manifest)
		if err != nil {
			return err
		}
		cut, cutPresent, err := rawdb.ReadBlockStrict(chain, canonicalBoundary.BlockNum)
		if err != nil {
			return err
		}
		if !cutPresent {
			return errors.New("snapshot restore missing cut block")
		}
		if err := validateSyncStopHeight(ctx, canonicalBoundary.BlockNum); err != nil {
			return err
		}
		javaRoot := cut.AccountStateRoot()
		if javaRoot != (common.Hash{}) && javaRoot != common.Hash(ethtypes.EmptyRootHash) {
			return errors.New("snapshot restore does not support a nonempty Java account-state trie root")
		}
		var taposMin uint64
		if freezerResult != nil && freezerResult.Windowed {
			taposMin = freezerResult.WindowTailBlock
		}
		if err := rebuildSnapshotTAPOSFromMin(staged, chain, taposMin, canonicalBoundary.BlockNum); err != nil {
			return err
		}
		var present bool
		genesisStateRoot, present, err = rawdb.ReadBlockStateRootStrict(chain, genesisHash)
		if err != nil {
			return err
		}
		if !present && freezerResult != nil && freezerResult.GenesisStateRoot != (common.Hash{}) {
			genesisStateRoot = freezerResult.GenesisStateRoot
			present = true
		}
		if !present {
			// The genesis body was verified by number above. Cold-only indexes
			// deliberately omit its hot hash->number row until publication.
			value, readErr := ancientReader.Ancient(rawdb.AncientStateRootsTable, 0)
			if readErr != nil {
				return readErr
			}
			if len(value) != common.HashLength {
				return errors.New("snapshot restore missing/malformed internal genesis root in chain payload")
			}
			genesisStateRoot = common.BytesToHash(value)
		}
		if ancientHead, err := ancientReader.AncientCount(rawdb.AncientBlocksTable); err != nil {
			return err
		} else if ancientHead > 0 {
			anchorBlock := ancientHead - 1
			if freezerResult != nil && freezerResult.Windowed {
				anchorBlock = ancientHead
			}
			anchorBlk, ok, err := rawdb.ReadBlockStrict(chain, anchorBlock)
			if err != nil {
				return fmt.Errorf("read restored ancient alignment anchor block %d: %w", anchorBlock, err)
			}
			if ok && anchorBlk != nil {
				restoreAlignHead = ancientHead
				restoreAlignAnchor = anchorBlock
				restoreAlignHash = anchorBlk.Hash()
			}
		}
		// Make the runtime root durable before the batch that makes HEAD visible.
		// Reconcile dir itself only when explicitly owned (e.g. bootstrap fetch);
		// never mutate an unowned external or nested --snapshot.dir.
		if dir != local && ownedSourceDir {
			if err := reconcileRestoreManifest(dir, dir, manifest, windowed); err != nil {
				return err
			}
		}
		return reconcileRestoreManifest(dir, local, manifest, windowed)
	}
	restoreOpts.FinalMetadata = func(writer ethdb.KeyValueWriter, head rawdb.StateCommitmentHead) error {
		guarded := &snapshotMetadataWriter{KeyValueWriter: writer}
		if err := rawdb.WriteBlock(guarded, wireGenesis); err != nil {
			return err
		}
		rawdb.WriteGenesisStateRoot(guarded, genesisStateRoot)
		if restoreAlignHead > 0 && restoreAlignHash != (common.Hash{}) {
			if err := rawdb.WriteAncientRestoreAlignmentBoundary(guarded, restoreAlignHead, restoreAlignAnchor, restoreAlignHash); err != nil {
				return err
			}
		}
		recipe, err := json.Marshal(genesis)
		if err != nil {
			return err
		}
		if err := rawdb.WriteStateGenesisRecipe(guarded, genesisHash, recipe); err != nil {
			return err
		}
		if err := rawdb.WriteGenesisBlackholeAddress(guarded, genesis.BlackholeAddress()); err != nil {
			return err
		}
		witnesses := make([]rawdb.GenesisWitness, 0, len(genesis.Witnesses))
		for _, w := range genesis.Witnesses {
			witnesses = append(witnesses, rawdb.GenesisWitness{Address: w.Address, VoteCount: w.VoteCount})
		}
		rawdb.WriteGenesisWitnesses(guarded, witnesses)
		if profile == statesnapshots.FetchProfileFull || profile == statesnapshots.FetchProfileMinimal || profile == statesnapshots.FetchProfileBlocks {
			if err := rawdb.WriteHistoryPruneMode(guarded, string(profile)); err != nil {
				return err
			}
		}
		if head.BlockNum > 0 && head.BlockHash != (common.Hash{}) {
			if err := rawdb.WriteStageProgressWithHash(guarded, rawdb.StageSnapshotBuild, head.BlockNum, head.BlockHash); err != nil {
				return err
			}
		}
		// Persist StageSnapshotInstall only for full-history profiles (all / archive),
		// including when LatestStateTxNum leads cold V7 VisibleTxEnd. Selective/windowed
		// profiles (blocks / full / minimal) skip state-history segments and authenticate
		// their restored cut via HistoryPruneMode + canonical cut-block StateTxRange.
		if head.TxNum > 0 && (profile == statesnapshots.FetchProfileAll || profile == statesnapshots.FetchProfileArchive) {
			if err := rawdb.WriteStageProgress(guarded, rawdb.StageSnapshotInstall, head.TxNum); err != nil {
				return err
			}
		} else {
			if err := rawdb.DeleteStageProgress(guarded, rawdb.StageSnapshotInstall); err != nil {
				return err
			}
		}
		if windowed {
			for _, stage := range []rawdb.StageID{rawdb.StageSnapshotLatest, rawdb.StageSnapshotHistory, rawdb.StageSnapshotAccessor, rawdb.StageSnapshotCommitmentFlush} {
				if err := rawdb.DeleteStageProgress(guarded, stage); err != nil {
					return err
				}
			}
		}
		return guarded.err
	}
	ownedSource := dir == local || ownedSourceDir
	result, _, err := statesnapshots.RestoreSnapshotWithSSTIngestFromPinnedCatalog(db, pinned, statesnapshots.IngestRestoreOptions{
		RestoreVerifiedSnapshotOptions: restoreOpts,
		VerifyFullScan:                 ctx.Bool(snapshotVerifyFullScanFlag.Name),
		SkipSourceRootReconcile:        !ownedSource,
	})
	if err != nil {
		return err
	}
	snapshotInstallDisplay := "none"
	if result.RestoredTxNum > 0 && (profile == statesnapshots.FetchProfileAll || profile == statesnapshots.FetchProfileArchive) {
		snapshotInstallDisplay = fmt.Sprintf("%d", result.RestoredTxNum)
	}
	fmt.Printf("Snapshot restored: txNum=%d activeSegments=%d changes=%d txRanges=%d snapshotInstall=%s\n",
		result.RestoredTxNum,
		result.Verification.ActiveSegments,
		result.ChangesRestored,
		result.TxRangesRestored,
		snapshotInstallDisplay,
	)
	if freezerResult.HasRange {
		fmt.Printf("Chain freezer restored: blocks=[%d,%d] count=%d coldIndexSegments=%d blockIndexes=%d txIndexes=%d\n",
			freezerResult.FromBlock,
			freezerResult.ToBlock,
			freezerResult.BlocksRestored,
			freezerResult.ColdIndexSegments,
			freezerResult.BlockIndexesRestored,
			freezerResult.TxIndexesRestored,
		)
	} else {
		fmt.Println("Chain freezer restored: no chain-freezer segments in snapshot.")
	}
	if canonicalBoundary != nil {
		fmt.Printf("Canonical boundary installed: block=%d hash=%x txNum=%d\n",
			canonicalBoundary.BlockNum,
			canonicalBoundary.BlockHash,
			canonicalBoundary.TxNum,
		)
		fmt.Println("Canonical Headers/Bodies/Execution stages were advanced to the verified snapshot boundary; start normal sync to resume from there.")
	} else {
		fmt.Println("Canonical Headers/Bodies/Execution stages were not advanced; start normal sync to resume from verified state.")
	}
	return nil
}

// Keep immutable segments reachable after an external catalog is taken
// offline. Never publish or remove the shared source's mutable manifest.
func reconcileRestoreManifest(src, local string, m *statesnapshots.Manifest, windowed bool) error {
	if windowed {
		if _, err := os.Stat(local); os.IsNotExist(err) {
			return nil
		}
		local = evalAbsCleanPath(local)
		if err := os.Remove(filepath.Join(local, statesnapshots.ManifestFile)); err != nil && !os.IsNotExist(err) {
			return err
		}
		return statesnapshots.EnsureManifestDirSyncedForce(local)
	}
	if err := os.MkdirAll(local, 0755); err != nil {
		return err
	}
	src = evalAbsCleanPath(src)
	local = evalAbsCleanPath(local)
	if src != local {
		parents := make(map[string]bool)
		for _, ref := range m.Segments {
			rel := filepath.FromSlash(ref.Path)
			if !filepath.IsLocal(rel) {
				return fmt.Errorf("invalid snapshot segment %q", rel)
			}
			dest := filepath.Join(local, rel)
			parent := filepath.Dir(dest)
			if err := os.MkdirAll(parent, 0755); err != nil {
				return err
			}
			if evalAbsCleanPath(parent) != parent {
				return fmt.Errorf("unsafe local snapshot segment parent %q", parent)
			}
			if err := copyOrLinkFile(filepath.Join(src, rel), dest); err != nil {
				return err
			}
			parents[parent] = true
		}
		if _, err := statesnapshots.VerifyLoadedManifestFiles(local, m, statesnapshots.VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
			return fmt.Errorf("verify installed segments: %w", err)
		}
		for parent := range parents {
			if err := statesnapshots.EnsureManifestDirSyncedForce(parent); err != nil {
				return err
			}
		}
	}
	if err := statesnapshots.PublishManifest(local, m); err != nil {
		return fmt.Errorf("publish local snapshot manifest: %w", err)
	}
	return statesnapshots.EnsureManifestDirSyncedForce(local)
}

func snapshotPublishCatalogCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	key, err := snapshotCatalogSigningKey(ctx)
	if err != nil {
		return err
	}
	snapLock, err := acquireRuntimeSnapshotWriterLock(dir)
	if err != nil {
		return err
	}
	defer snapLock.Close()
	dir = evalAbsCleanPath(dir)
	catalog, err := statesnapshots.PublishSignedSnapshotCatalog(dir, key)
	if err != nil {
		return err
	}
	fmt.Printf("Snapshot catalog published: %s signer=%s txRange=[%d,%d] manifestChecksum=%s\n",
		statesnapshots.SnapshotCatalogFile,
		catalog.Signer,
		catalog.VisibleTxStart,
		catalog.VisibleTxEnd,
		catalog.ManifestChecksum,
	)
	return nil
}

type readOnlyAggregatorDB struct {
	ethdb.KeyValueReader
	ethdb.Iteratee
}

// snapshotBuildLatestCmd builds authenticated latest-state snapshot segments
// (account-latest, kv-latest, kv-generation, code, commitment-head, and .bt
// companions) offline from local chaindata without mutating the database.
func snapshotBuildLatestCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, forkConfigHash)
	if err != nil {
		return err
	}
	cacheMiB, handles, _, err := makePebbleConfig(ctx)
	if err != nil {
		return err
	}
	chainPath := chainDataDir(cfg.DataDir)
	if err := ensureGreenfieldNoLegacyHistoryDir(chainPath); err != nil {
		return err
	}
	db, err := rawdb.NewPebbleDBReadOnly(chainPath, cacheMiB, handles)
	if err != nil {
		return fmt.Errorf("open read-only chaindata: %w", err)
	}
	defer db.Close()
	if err := ensureGreenfieldChaindataMetadata(db); err != nil {
		return err
	}

	head, ok, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return fmt.Errorf("read commitment HEAD: %w", err)
	}
	if !ok || head.TxNum == 0 {
		return errors.New("snapshot build-latest requires an initialized MuHash3072 commitment HEAD in chaindata")
	}
	if err := rawdb.ValidateStateCommitmentHead(head); err != nil {
		return fmt.Errorf("validate commitment HEAD: %w", err)
	}
	dir := snapshotDir(ctx, cfg.DataDir)
	snapLock, err := acquireRuntimeSnapshotWriterLock(dir)
	if err != nil {
		return err
	}
	defer func() { _ = snapLock.Close() }()
	roDB := readOnlyAggregatorDB{KeyValueReader: db, Iteratee: db}
	journalDir := journalDataDir(cfg.DataDir)
	buildCtx := statesnapshots.WithExecutionCheckpointTxRangeResolver(context.Background(), func(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
		return archivejournal.ReadStateTxRangeReadOnly(journalDir, blockNum)
	})
	result, err := statesnapshots.NewAggregator(dir).BuildLatestContext(buildCtx, roDB, statesnapshots.AggregatorBuildOptions{
		ExpectedChain: &identity,
		FromTxNum:     1,
		ToTxNum:       head.TxNum,
	})
	if err != nil {
		return err
	}
	if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
		return err
	}
	var generation uint64
	var certified bool
	if result.Manifest != nil {
		generation = result.Manifest.Generation
		certified = result.Manifest.PagedDelegationCertified
	}
	fmt.Printf("Latest snapshot built: block=%d txNum=%d segments=%d pagedDelegationCertified=%t manifestGeneration=%d\n",
		head.BlockNum,
		head.TxNum,
		len(result.Segments),
		certified,
		generation,
	)
	return nil
}

type offlineFreezerSource struct {
	chain *rawdb.ChainDB
	to    uint64
}

func (s offlineFreezerSource) DB() statesnapshots.AggregatorDB { return s.chain }
func (s offlineFreezerSource) LatestSolidifiedBlockNum() int64 { return int64(s.to) }
func (s offlineFreezerSource) CanonicalBlockHashStrict(n uint64) (common.Hash, bool, error) {
	return readCanonicalJavaBlockHashByNumberStrict(s.chain, n)
}

func snapshotBuildFreezerCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	if !ctx.IsSet("snapshot.to-block") {
		return errors.New("snapshot freezer build requires --snapshot.to-block")
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, forkConfigHash)
	if err != nil {
		return err
	}
	fromBlock := ctx.Uint64("snapshot.from-block")
	toBlock := ctx.Uint64("snapshot.to-block")
	if toBlock < fromBlock {
		return fmt.Errorf("snapshot freezer block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	ancientPath := ancientDataDir(cfg.DataDir)
	if info, err := os.Stat(ancientPath); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("snapshot freezer build requires existing freezer directory %s", ancientPath)
		}
		return fmt.Errorf("stat freezer: %w", err)
	} else if !info.IsDir() {
		return fmt.Errorf("stat freezer: %s is not a directory", ancientPath)
	}
	dir := snapshotDir(ctx, cfg.DataDir)
	snapLock, err := acquireRuntimeSnapshotWriterLock(dir)
	if err != nil {
		return err
	}
	defer snapLock.Close()
	dir = evalAbsCleanPath(dir)

	fz, err := rawdbfreezer.NewFreezer(ancientPath, "", true, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		return fmt.Errorf("open freezer: %w", err)
	}
	defer fz.Close()
	var db ethdb.KeyValueStore
	path := chainDataDir(cfg.DataDir)
	if _, err := os.Stat(path); os.IsNotExist(err) {
		// A standalone freezer export can have no hot store.
		db = rawdb.NewMemoryDatabase()
	} else {
		db, err = rawdb.NewPebbleDBReadOnly(path, 64, 128)
		if err != nil {
			return fmt.Errorf("open chaindata read-only: %w", err)
		}
	}
	defer db.Close()
	mgr, err := statesnapshots.OpenManager(dir)
	if err != nil {
		return err
	}
	defer mgr.Close()
	chain := rawdb.NewChainDB(db, rawdb.NewFreezerReader(fz))
	chain.SetChainIndexReader(mgr)
	// A log segment may extend past the requested export range. Bound
	// source verification by the frozen tip and the verified Finish row.
	frozen, err := fz.Ancients()
	if err != nil {
		return err
	}
	if frozen == 0 || toBlock >= frozen {
		return fmt.Errorf("freezer build through block %d exceeds frozen count %d", toBlock, frozen)
	}
	mgr.SetEventLogCanonicalSource(offlineFreezerSource{chain, frozen - 1})
	mgr.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(chain))
	chain.SetEventLogReader(mgr)
	etlOpts, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	result, err := statesnapshots.NewAggregator(dir).BuildChainFreezerWithOptions(chain, fromBlock, toBlock, statesnapshots.AggregatorBuildChainFreezerOptions{
		ExpectedChain: &identity,
		ETL:           etlOpts,
	})
	if err != nil {
		return err
	}
	if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
		return err
	}
	paths := make([]string, 0, len(result.Segments))
	for _, ref := range result.Segments {
		paths = append(paths, ref.Path)
	}
	var generation uint64
	var activeSegments int
	if result.Manifest != nil {
		generation = result.Manifest.Generation
		activeSegments = len(result.Manifest.Segments)
	}
	fmt.Printf("Chain freezer snapshot built: blocks=[%d,%d] paths=%s manifestGeneration=%d activeSegments=%d\n",
		fromBlock,
		toBlock,
		strings.Join(paths, ","),
		generation,
		activeSegments,
	)
	return nil
}

func snapshotBuildBalanceTracesCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	if !ctx.IsSet("snapshot.to-block") {
		return errors.New("snapshot balance trace build requires --snapshot.to-block")
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, forkConfigHash)
	if err != nil {
		return err
	}
	fromBlock := ctx.Uint64("snapshot.from-block")
	toBlock := ctx.Uint64("snapshot.to-block")
	if toBlock < fromBlock {
		return fmt.Errorf("snapshot balance trace block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	dir := snapshotDir(ctx, cfg.DataDir)
	etlOpts, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	snapLock, err := acquireRuntimeSnapshotWriterLock(dir)
	if err != nil {
		return err
	}
	defer snapLock.Close()
	dir = evalAbsCleanPath(dir)
	var result *statesnapshots.AggregatorBuildResult
	if ctx.Bool("snapshot.from-cold") {
		mgr, err := statesnapshots.OpenManager(dir)
		if err != nil {
			return err
		}
		defer mgr.Close()
		if err := requireSnapshotColdCoverage("balance-trace", fromBlock, toBlock, mgr.BalanceTraceRangeCovered); err != nil {
			return err
		}
		result, err = statesnapshots.NewAggregator(dir).BuildBalanceTracesFromReaderWithOptions(mgr, fromBlock, toBlock, etlOpts)
		if err != nil {
			return err
		}
		if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
			return err
		}
		printSnapshotBuildResult("Balance trace snapshot built", fromBlock, toBlock, result)
		return nil
	}
	db, err := openPebbleDB(ctx, chainDataDir(cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ancientReader, closeAncient, err := openSnapshotPruneAncientReader(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()

	chainDB := rawdb.NewChainDB(db, ancientReader)
	coverage, err := rawdb.AuditBlockBalanceTraceCoverage(chainDB, chainDB, fromBlock, toBlock, 10)
	if err != nil {
		return err
	}
	if !coverage.Complete() {
		for _, issue := range coverage.Issues {
			fmt.Printf("Balance trace coverage issue: block=%d kind=%s detail=%s\n", issue.BlockNum, issue.Kind, issue.Detail)
		}
		return fmt.Errorf("snapshot balance trace build requires complete coverage over [%d,%d]: missingBlockTraces=%d missingAccountTraces=%d mismatched=%d",
			fromBlock,
			toBlock,
			coverage.MissingBlockBalanceTrace,
			coverage.MissingAccountTrace,
			coverage.MismatchedBlockBalanceTrace,
		)
	}

	result, err = statesnapshots.NewAggregator(dir).BuildBalanceTracesWithOptions(db, fromBlock, toBlock, etlOpts)
	if err != nil {
		return err
	}
	if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
		return err
	}
	paths := make([]string, 0, len(result.Segments))
	for _, ref := range result.Segments {
		paths = append(paths, ref.Path)
	}
	var generation uint64
	var activeSegments int
	if result.Manifest != nil {
		generation = result.Manifest.Generation
		activeSegments = len(result.Manifest.Segments)
	}
	fmt.Printf("Balance trace snapshot built: blocks=[%d,%d] paths=%s manifestGeneration=%d activeSegments=%d\n",
		fromBlock,
		toBlock,
		strings.Join(paths, ","),
		generation,
		activeSegments,
	)
	return nil
}

func snapshotBuildSectionBloomsCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	if !ctx.IsSet("snapshot.to-block") {
		return errors.New("snapshot section bloom build requires --snapshot.to-block")
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, forkConfigHash)
	if err != nil {
		return err
	}
	fromBlock := ctx.Uint64("snapshot.from-block")
	toBlock := ctx.Uint64("snapshot.to-block")
	if toBlock < fromBlock {
		return fmt.Errorf("snapshot section bloom block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	dir := snapshotDir(ctx, cfg.DataDir)
	etlOpts, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	snapLock, err := acquireRuntimeSnapshotWriterLock(dir)
	if err != nil {
		return err
	}
	defer snapLock.Close()
	dir = evalAbsCleanPath(dir)
	var result *statesnapshots.AggregatorBuildResult
	if ctx.Bool("snapshot.from-cold") {
		mgr, err := statesnapshots.OpenManager(dir)
		if err != nil {
			return err
		}
		defer mgr.Close()
		if err := requireSnapshotColdCoverage("section-bloom", fromBlock, toBlock, mgr.SectionBloomRangeCovered); err != nil {
			return err
		}
		result, err = statesnapshots.NewAggregator(dir).BuildSectionBloomsFromReaderWithOptions(mgr, fromBlock, toBlock, etlOpts)
		if err != nil {
			return err
		}
		if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
			return err
		}
		printSnapshotBuildResult("Section bloom snapshot built", fromBlock, toBlock, result)
		return nil
	}
	db, err := openPebbleDB(ctx, chainDataDir(cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	result, err = statesnapshots.NewAggregator(dir).BuildSectionBloomsWithOptions(db, fromBlock, toBlock, etlOpts)
	if err != nil {
		return err
	}
	if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
		return err
	}
	paths := make([]string, 0, len(result.Segments))
	for _, ref := range result.Segments {
		paths = append(paths, ref.Path)
	}
	var generation uint64
	var activeSegments int
	if result.Manifest != nil {
		generation = result.Manifest.Generation
		activeSegments = len(result.Manifest.Segments)
	}
	fmt.Printf("Section bloom snapshot built: blocks=[%d,%d] paths=%s manifestGeneration=%d activeSegments=%d\n",
		fromBlock,
		toBlock,
		strings.Join(paths, ","),
		generation,
		activeSegments,
	)
	return nil
}

var testAfterColdRebuildLockHook func(suppliedDir, resolvedDir string)

// openOfflineEventLogTxHashResolver builds a read-only EventLogTxHashResolver
// backed by lockedKV, the resolved local ancient/ freezer, and any chain-freezer
// snapshots registered in resolvedDir (matching cmd/gtron/main.go via
// rawdb.NewFallbackAncientReader).
func openOfflineEventLogTxHashResolver(lockedKV ethdb.KeyValueStore, lockedChainPath, resolvedDir, opName string) (statesnapshots.EventLogTxHashResolver, func() error, error) {
	if lockedKV == nil {
		return nil, func() error { return nil }, nil
	}
	ancientPath := resolveOfflineAncientPath(lockedChainPath, resolvedDir)
	ancientReader, closeAncient, err := openReadOnlyAncientReaderAtPath(ancientPath)
	if err != nil {
		return nil, nil, fmt.Errorf("%s open ancient freezer %q: %w", opName, ancientPath, err)
	}
	var snapMgr *statesnapshots.Manager
	if resolvedDir != "" {
		snapMgr, err = statesnapshots.OpenManager(resolvedDir)
		if err != nil {
			closeAncient()
			return nil, nil, fmt.Errorf("%s open snapshot chain-freezer fallback %q: %w", opName, resolvedDir, err)
		}
		ancientReader = rawdb.NewFallbackAncientReader(ancientReader, snapMgr)
	}
	chainDB := rawdb.NewChainDB(lockedKV, ancientReader)
	cleanup := func() error {
		var closeErr error
		if snapMgr != nil {
			closeErr = snapMgr.Close()
		}
		closeAncient()
		return closeErr
	}
	return statesnapshots.NewChainDBEventLogTxHashResolver(chainDB), cleanup, nil
}

func snapshotBuildEventLogsCmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	if !ctx.IsSet("snapshot.to-block") {
		return errors.New("snapshot event log build requires --snapshot.to-block")
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, forkConfigHash)
	if err != nil {
		return err
	}
	fromBlock := ctx.Uint64("snapshot.from-block")
	toBlock := ctx.Uint64("snapshot.to-block")
	if toBlock < fromBlock {
		return fmt.Errorf("snapshot event log block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	dir := snapshotDir(ctx, cfg.DataDir)
	etlOpts, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	var result *statesnapshots.AggregatorBuildResult
	if ctx.Bool("snapshot.from-cold") {
		if _, statErr := os.Stat(dir); os.IsNotExist(statErr) {
			return fmt.Errorf("snapshot cold event-log build requires verified cold coverage over [%d,%d]", fromBlock, toBlock)
		}
		resolvedDir, _, lockedKV, lockedChainPath, unlock, err := acquireOfflineSnapshotMigrationLocksWithChainDB(ctx, dir, "offline cold event-log rebuild")
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, unlock()) }()
		if hook := testAfterColdRebuildLockHook; hook != nil {
			hook(dir, resolvedDir)
		}
		mgr, err := statesnapshots.OpenManager(resolvedDir)
		if err != nil {
			return err
		}
		defer mgr.Close()
		if err := requireSnapshotColdCoverage("event-log", fromBlock, toBlock, mgr.EventLogRangeCovered); err != nil {
			return err
		}
		txHashResolver, closeResolver, err := openOfflineEventLogTxHashResolver(lockedKV, lockedChainPath, resolvedDir, "offline cold event-log rebuild")
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, closeResolver()) }()
		if txHashResolver != nil {
			mgr.SetEventLogTxHashResolver(txHashResolver)
		}
		result, err = statesnapshots.NewAggregator(resolvedDir).BuildEventLogsFromReaderWithBuildOptions(mgr, fromBlock, toBlock, statesnapshots.EventLogBuildOptions{
			ETL:            etlOpts,
			TxHashResolver: txHashResolver,
		})
		if err != nil {
			return err
		}
		if err := ensureSnapshotManifestChainIdentity(resolvedDir, identity); err != nil {
			return err
		}
		printSnapshotBuildResult("Event log snapshot built", fromBlock, toBlock, result)
		return nil
	}
	snapLock, err := acquireRuntimeSnapshotWriterLock(dir)
	if err != nil {
		return err
	}
	defer snapLock.Close()
	dir = evalAbsCleanPath(dir)
	db, err := openPebbleDB(ctx, chainDataDir(cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ancientReader, closeAncient, err := openSnapshotPruneAncientReader(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()

	result, err = statesnapshots.NewAggregator(dir).BuildEventLogsWithBuildOptions(rawdb.NewChainDB(db, ancientReader), fromBlock, toBlock, statesnapshots.EventLogBuildOptions{ETL: etlOpts})
	if err != nil {
		return err
	}
	if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
		return err
	}
	paths := make([]string, 0, len(result.Segments))
	for _, ref := range result.Segments {
		paths = append(paths, ref.Path)
	}
	var generation uint64
	var activeSegments int
	if result.Manifest != nil {
		generation = result.Manifest.Generation
		activeSegments = len(result.Manifest.Segments)
	}
	fmt.Printf("Event log snapshot built: blocks=[%d,%d] paths=%s manifestGeneration=%d activeSegments=%d\n",
		fromBlock,
		toBlock,
		strings.Join(paths, ","),
		generation,
		activeSegments,
	)
	return nil
}

func snapshotBuildDerivedIndexesCmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	if !ctx.IsSet("snapshot.to-block") {
		return errors.New("snapshot derived index build requires --snapshot.to-block")
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, forkConfigHash)
	if err != nil {
		return err
	}
	fromBlock := ctx.Uint64("snapshot.from-block")
	toBlock := ctx.Uint64("snapshot.to-block")
	if toBlock < fromBlock {
		return fmt.Errorf("snapshot derived index block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	dir := snapshotDir(ctx, cfg.DataDir)
	etlOpts, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	if ctx.Bool("snapshot.from-cold") {
		if _, statErr := os.Stat(dir); os.IsNotExist(statErr) {
			return fmt.Errorf("snapshot cold balance-trace build requires verified cold coverage over [%d,%d]", fromBlock, toBlock)
		}
		resolvedDir, _, lockedKV, lockedChainPath, unlock, err := acquireOfflineSnapshotMigrationLocksWithChainDB(ctx, dir, "offline cold derived index rebuild")
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, unlock()) }()
		if hook := testAfterColdRebuildLockHook; hook != nil {
			hook(dir, resolvedDir)
		}
		result, err := snapshotBuildDerivedIndexesFromCold(resolvedDir, lockedKV, lockedChainPath, fromBlock, toBlock, etlOpts)
		if err != nil {
			return err
		}
		if err := ensureSnapshotManifestChainIdentity(resolvedDir, identity); err != nil {
			return err
		}
		printSnapshotBuildResult("Derived snapshot indexes built", fromBlock, toBlock, result)
		return nil
	}
	snapLock, err := acquireRuntimeSnapshotWriterLock(dir)
	if err != nil {
		return err
	}
	defer snapLock.Close()
	dir = evalAbsCleanPath(dir)
	db, err := openPebbleDB(ctx, chainDataDir(cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ancientReader, closeAncient, err := openSnapshotPruneAncientReader(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()

	chainDB := rawdb.NewChainDB(db, ancientReader)
	coverage, err := rawdb.AuditBlockBalanceTraceCoverage(chainDB, chainDB, fromBlock, toBlock, 10)
	if err != nil {
		return err
	}
	if !coverage.Complete() {
		for _, issue := range coverage.Issues {
			fmt.Printf("Balance trace coverage issue: block=%d kind=%s detail=%s\n", issue.BlockNum, issue.Kind, issue.Detail)
		}
		return fmt.Errorf("snapshot derived index build requires complete balance trace coverage over [%d,%d]: missingBlockTraces=%d missingAccountTraces=%d mismatched=%d",
			fromBlock,
			toBlock,
			coverage.MissingBlockBalanceTrace,
			coverage.MissingAccountTrace,
			coverage.MismatchedBlockBalanceTrace,
		)
	}

	result, err := statesnapshots.NewAggregator(dir).BuildDerivedIndexes(chainDB, fromBlock, toBlock, statesnapshots.AggregatorBuildDerivedOptions{
		BalanceTraces: true,
		SectionBlooms: true,
		EventLogs:     true,
		ETL:           etlOpts,
	})
	if err != nil {
		return err
	}
	if err := ensureSnapshotManifestChainIdentity(dir, identity); err != nil {
		return err
	}
	paths := make([]string, 0, len(result.Segments))
	for _, ref := range result.Segments {
		paths = append(paths, ref.Path)
	}
	var generation uint64
	var activeSegments int
	if result.Manifest != nil {
		generation = result.Manifest.Generation
		activeSegments = len(result.Manifest.Segments)
	}
	fmt.Printf("Derived snapshot indexes built: blocks=[%d,%d] paths=%s manifestGeneration=%d activeSegments=%d\n",
		fromBlock,
		toBlock,
		strings.Join(paths, ","),
		generation,
		activeSegments,
	)
	return nil
}

func snapshotBuildDerivedIndexesFromCold(resolvedDir string, lockedKV ethdb.KeyValueStore, lockedChainPath string, fromBlock, toBlock uint64, etlOpts statesnapshots.RestoreETLOptions) (res *statesnapshots.AggregatorBuildResult, retErr error) {
	mgr, err := statesnapshots.OpenManager(resolvedDir)
	if err != nil {
		return nil, err
	}
	defer mgr.Close()
	if err := requireSnapshotColdCoverage("balance-trace", fromBlock, toBlock, mgr.BalanceTraceRangeCovered); err != nil {
		return nil, err
	}
	if err := requireSnapshotColdCoverage("section-bloom", fromBlock, toBlock, mgr.SectionBloomRangeCovered); err != nil {
		return nil, err
	}
	if err := requireSnapshotColdCoverage("event-log", fromBlock, toBlock, mgr.EventLogRangeCovered); err != nil {
		return nil, err
	}

	txHashResolver, closeResolver, err := openOfflineEventLogTxHashResolver(lockedKV, lockedChainPath, resolvedDir, "offline cold derived index rebuild")
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, closeResolver()) }()
	if txHashResolver != nil {
		mgr.SetEventLogTxHashResolver(txHashResolver)
	}

	aggregator := statesnapshots.NewAggregator(resolvedDir)
	combined := &statesnapshots.AggregatorBuildResult{}
	for _, build := range []func() (*statesnapshots.AggregatorBuildResult, error){
		func() (*statesnapshots.AggregatorBuildResult, error) {
			return aggregator.BuildEventLogsFromReaderWithBuildOptions(mgr, fromBlock, toBlock, statesnapshots.EventLogBuildOptions{
				ETL:            etlOpts,
				TxHashResolver: txHashResolver,
			})
		},
		func() (*statesnapshots.AggregatorBuildResult, error) {
			return aggregator.BuildBalanceTracesFromReaderWithOptions(mgr, fromBlock, toBlock, etlOpts)
		},
		func() (*statesnapshots.AggregatorBuildResult, error) {
			return aggregator.BuildSectionBloomsFromReaderWithOptions(mgr, fromBlock, toBlock, etlOpts)
		},
	} {
		result, err := build()
		if err != nil {
			return nil, err
		}
		combined.Manifest = result.Manifest
		combined.Segments = append(combined.Segments, result.Segments...)
	}
	return combined, nil
}

func requireSnapshotColdCoverage(label string, fromBlock, toBlock uint64, check func(uint64, uint64) (bool, error)) error {
	covered, err := check(fromBlock, toBlock)
	if err != nil {
		return err
	}
	if !covered {
		return fmt.Errorf("snapshot cold %s build requires verified cold coverage over [%d,%d]", label, fromBlock, toBlock)
	}
	return nil
}

func printSnapshotBuildResult(label string, fromBlock, toBlock uint64, result *statesnapshots.AggregatorBuildResult) {
	var paths []string
	var generation uint64
	var activeSegments int
	if result != nil {
		paths = make([]string, 0, len(result.Segments))
		for _, ref := range result.Segments {
			paths = append(paths, ref.Path)
		}
		if result.Manifest != nil {
			generation = result.Manifest.Generation
			activeSegments = len(result.Manifest.Segments)
		}
	}
	fmt.Printf("%s: blocks=[%d,%d] paths=%s manifestGeneration=%d activeSegments=%d\n",
		label,
		fromBlock,
		toBlock,
		strings.Join(paths, ","),
		generation,
		activeSegments,
	)
}

func ensureSnapshotManifestChainIdentity(dir string, identity statesnapshots.ChainIdentity) error {
	_, err := statesnapshots.EnsureProductionManifestChainIdentity(dir, identity)
	return err
}

func snapshotETLOptions(ctx *cli.Context) (statesnapshots.RestoreETLOptions, error) {
	buffer, err := mibToIntBytes(ctx.Uint64("snapshot.etl.buffer"), "snapshot.etl.buffer")
	if err != nil {
		return statesnapshots.RestoreETLOptions{}, err
	}
	batch, err := mibToIntBytes(ctx.Uint64("snapshot.etl.batch"), "snapshot.etl.batch")
	if err != nil {
		return statesnapshots.RestoreETLOptions{}, err
	}
	return statesnapshots.RestoreETLOptions{
		TempDir:     strings.TrimSpace(ctx.String("snapshot.etl.tempdir")),
		BufferLimit: buffer,
		BatchSize:   batch,
	}, nil
}

// A signed catalog can outlive a rewind or a selective restore. Only
// identical active refs in the durable runtime root can replace hot rows.
func verifyActivePruneSegments(local string, identity statesnapshots.ChainIdentity, signed *statesnapshots.Manifest, dataset statesnapshots.SegmentDataset) error {
	active, err := statesnapshots.LoadProductionManifestReadOnly(local)
	if err != nil {
		return fmt.Errorf("read active runtime manifest: %w", err)
	}
	if active == nil {
		return errors.New("missing active runtime snapshot manifest")
	}
	if err := active.ValidateChainIdentity(identity); err != nil {
		return err
	}
	refs := make(map[statesnapshots.SegmentRef]bool, len(active.Segments))
	for _, ref := range active.Segments {
		refs[ref] = true
	}
	for _, ref := range signed.Segments {
		if ref.NormalizedDataset() != dataset {
			continue
		}
		if !refs[ref] {
			return fmt.Errorf("refusing hot prune: %q is not active in runtime manifest", ref.Path)
		}
		switch ref.Kind {
		case statesnapshots.SegmentChainFreezer:
			err = statesnapshots.CheckChainFreezerSegment(local, ref)
		case statesnapshots.SegmentChainFreezerAccessor:
			err = statesnapshots.CheckChainFreezerAccessorSegment(local, ref)
		case statesnapshots.SegmentChainIndex:
			err = statesnapshots.CheckChainIndexSegment(local, ref)
		case statesnapshots.SegmentBalanceTrace:
			err = statesnapshots.CheckBalanceTraceSegment(local, ref)
		case statesnapshots.SegmentSectionBloom:
			err = statesnapshots.CheckSectionBloomSegment(local, ref)
		}
		if err != nil {
			return fmt.Errorf("verify active runtime segment %q: %w", ref.Path, err)
		}
	}
	return statesnapshots.EnsureManifestDirSyncedForce(local)
}

func snapshotPruneChainLookupsCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	dir, local, unlock, err := lockRestoreDirs(ctx, cfg.DataDir, true, false)
	if err != nil {
		return err
	}
	defer unlock()
	trustedKeys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		return err
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}

	db, err := openPebbleDB(ctx, chainDataDir(cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ancientReader, closeAncient, err := openSnapshotPruneAncientReader(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()

	chainConfig, genesisHash, err := core.SetupGenesisBlockWithAncient(db, ancientReader, genesis)
	if err != nil {
		return fmt.Errorf("setup genesis: %w", err)
	}
	identity := snapshotExpectedChainIdentity(chainConfig, genesis, genesisHash, forkConfigHash)
	result, err := pruneVerifiedHotChainLookups(rawdb.NewChainDB(db, ancientReader), dir, identity, trustedKeys, local)
	if err != nil {
		return err
	}
	prunedRange := "none"
	if result.HasRange {
		prunedRange = fmt.Sprintf("[%d,%d]", result.FromBlock, result.ToBlock)
	}
	fmt.Printf("Chain lookup rows pruned: range=%s coldIndexSegments=%d missingIndexSegments=%d blockIndexes=%d stateRoots=%d txIndexes=%d txInfos=%d\n",
		prunedRange,
		result.ColdIndexSegments,
		result.MissingIndexSegments,
		result.BlockIndexesDeleted,
		result.StateRootsDeleted,
		result.TxIndexesDeleted,
		result.TxInfosDeleted,
	)
	return nil
}

func pruneVerifiedHotChainLookups(db ethdb.KeyValueStore, dir string, identity statesnapshots.ChainIdentity, trustedKeys []ed25519.PublicKey, lockedLocalDirs ...string) (*statesnapshots.PruneHotChainLookupResult, error) {
	_, manifest, _, err := statesnapshots.VerifySignedSnapshotCatalogManifest(dir, identity, trustedKeys)
	if err != nil {
		return nil, err
	}
	local := dir
	if len(lockedLocalDirs) > 0 {
		local = lockedLocalDirs[0]
	}
	if err := verifyActivePruneSegments(local, identity, manifest, statesnapshots.SegmentDatasetChainFreezer); err != nil {
		return nil, err
	}
	return statesnapshots.PruneHotChainLookupsWithOptions(db, local, manifest, statesnapshots.SnapshotPruneOptions{WithProgress: true, MigrationLockHeld: len(lockedLocalDirs) > 0})
}

func snapshotPruneBalanceTracesCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	dir, local, unlock, err := lockRestoreDirs(ctx, cfg.DataDir, true, false)
	if err != nil {
		return err
	}
	defer unlock()
	trustedKeys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		return err
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}

	db, err := openPebbleDB(ctx, chainDataDir(cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ancientReader, closeAncient, err := openSnapshotPruneAncientReader(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()

	chainConfig, genesisHash, err := core.SetupGenesisBlockWithAncient(db, ancientReader, genesis)
	if err != nil {
		return fmt.Errorf("setup genesis: %w", err)
	}
	identity := snapshotExpectedChainIdentity(chainConfig, genesis, genesisHash, forkConfigHash)
	result, err := pruneVerifiedHotBalanceTraces(db, dir, identity, trustedKeys, local)
	if err != nil {
		return err
	}
	prunedRange := "none"
	if result.HasRange {
		prunedRange = fmt.Sprintf("[%d,%d]", result.FromBlock, result.ToBlock)
	}
	fmt.Printf("Balance trace rows pruned: range=%s coldTraceSegments=%d blockTraces=%d accountTraces=%d\n",
		prunedRange,
		result.ColdTraceSegments,
		result.BlockTracesDeleted,
		result.AccountTracesDeleted,
	)
	return nil
}

func pruneVerifiedHotBalanceTraces(db ethdb.KeyValueStore, dir string, identity statesnapshots.ChainIdentity, trustedKeys []ed25519.PublicKey, lockedLocalDirs ...string) (*statesnapshots.PruneHotBalanceTraceResult, error) {
	_, manifest, _, err := statesnapshots.VerifySignedSnapshotCatalogManifest(dir, identity, trustedKeys)
	if err != nil {
		return nil, err
	}
	local := dir
	if len(lockedLocalDirs) > 0 {
		local = lockedLocalDirs[0]
	}
	if err := verifyActivePruneSegments(local, identity, manifest, statesnapshots.SegmentDatasetBalanceTrace); err != nil {
		return nil, err
	}
	return statesnapshots.PruneHotBalanceTracesWithOptions(db, local, manifest, statesnapshots.SnapshotPruneOptions{WithProgress: true, MigrationLockHeld: len(lockedLocalDirs) > 0})
}

func snapshotPruneSectionBloomsCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	dir, local, unlock, err := lockRestoreDirs(ctx, cfg.DataDir, true, false)
	if err != nil {
		return err
	}
	defer unlock()
	trustedKeys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		return err
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}

	db, err := openPebbleDB(ctx, chainDataDir(cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ancientReader, closeAncient, err := openSnapshotPruneAncientReader(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()

	chainConfig, genesisHash, err := core.SetupGenesisBlockWithAncient(db, ancientReader, genesis)
	if err != nil {
		return fmt.Errorf("setup genesis: %w", err)
	}
	identity := snapshotExpectedChainIdentity(chainConfig, genesis, genesisHash, forkConfigHash)
	result, err := pruneVerifiedHotSectionBlooms(rawdb.NewChainDB(db, ancientReader), dir, identity, trustedKeys, local)
	if err != nil {
		return err
	}
	prunedRange := "none"
	if result.HasRange {
		prunedRange = fmt.Sprintf("[%d,%d]", result.FromSection, result.ToSection)
	}
	fmt.Printf("Section bloom rows pruned: sections=%s coldBloomSegments=%d rows=%d\n",
		prunedRange,
		result.ColdBloomSegments,
		result.RowsDeleted,
	)
	return nil
}

func pruneVerifiedHotSectionBlooms(db *rawdb.ChainDB, dir string, identity statesnapshots.ChainIdentity, trustedKeys []ed25519.PublicKey, lockedLocalDirs ...string) (*statesnapshots.PruneHotSectionBloomResult, error) {
	_, manifest, _, err := statesnapshots.VerifySignedSnapshotCatalogManifest(dir, identity, trustedKeys)
	if err != nil {
		return nil, err
	}
	local := dir
	if len(lockedLocalDirs) > 0 {
		local = lockedLocalDirs[0]
	}
	if err := verifyActivePruneSegments(local, identity, manifest, statesnapshots.SegmentDatasetSectionBloom); err != nil {
		return nil, err
	}
	return statesnapshots.PruneHotSectionBloomsWithOptions(db, local, manifest, statesnapshots.SnapshotPruneOptions{WithProgress: true, MigrationLockHeld: len(lockedLocalDirs) > 0})
}

func snapshotPruneRetiredCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	retain := ctx.Int("snapshot.catalog-retain")
	if retain <= 0 {
		if ctx.IsSet("snapshot.catalog-retain") {
			return fmt.Errorf("--snapshot.catalog-retain must be positive, got %d", retain)
		}
		retain = statesnapshots.DefaultPublishedSnapshotRetain
	}
	grace := ctx.Duration("snapshot.catalog-grace")
	if grace <= 0 {
		if ctx.IsSet("snapshot.catalog-grace") {
			return fmt.Errorf("--snapshot.catalog-grace must be positive, got %s", grace)
		}
		grace = statesnapshots.DefaultPublishedSnapshotGrace
	}
	if info, statErr := os.Stat(dir); statErr == nil && info.IsDir() {
		resolvedDir, _, _, _, unlock, lockErr := acquireOfflineSnapshotMigrationLocksWithChainDB(ctx, dir, "snapshot prune-retired")
		if lockErr != nil {
			return lockErr
		}
		defer func() { _ = unlock() }()
		dir = resolvedDir
	}
	published, err := statesnapshots.PrunePublishedSnapshotManifests(
		dir,
		retain,
		grace,
	)
	if err != nil {
		return err
	}
	result, err := statepruning.PruneRetiredSnapshotFilesContext(ctx.Context, dir)
	if err != nil {
		return err
	}
	fmt.Printf("Retired snapshot segments pruned: publishedExpired=%d retired=%d deleted=%d missing=%d skippedActive=%d skippedPublished=%d bytesDeleted=%d\n",
		published.Deleted,
		result.RetiredSegments,
		result.FilesDeleted,
		result.FilesMissing,
		result.FilesSkippedActive,
		result.FilesSkippedPublished,
		result.BytesDeleted,
	)
	return nil
}

func snapshotEventLogIndexStatsCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	inspection, err := statesnapshots.InspectEventLogIndexes(dir)
	if err != nil {
		return err
	}
	fromBlock, toBlock := "-1", "-1"
	var minBlock, maxBlock uint64
	for i, stats := range inspection.Segments {
		if i == 0 || stats.FromBlock < minBlock {
			minBlock = stats.FromBlock
		}
		if i == 0 || stats.ToBlock > maxBlock {
			maxBlock = stats.ToBlock
		}
	}
	if len(inspection.Segments) > 0 {
		fromBlock = strconv.FormatUint(minBlock, 10)
		toBlock = strconv.FormatUint(maxBlock, 10)
	}
	fmt.Printf("Event log index stats: dir=%s segments=%d fromBlock=%s toBlock=%s addressKeys=%d addressPostings=%d addressAvgPostingsMilli=%d addressMaxPostings=%d addressSingletonKeys=%d addressMultiPostingKeys=%d topicKeys=%d topicPostings=%d topicAvgPostingsMilli=%d topicMaxPostings=%d topicSingletonKeys=%d topicMultiPostingKeys=%d\n",
		dir,
		len(inspection.Segments),
		fromBlock,
		toBlock,
		inspection.Address.Keys,
		inspection.Address.Postings,
		inspection.Address.AveragePostingsPerKeyMilli,
		inspection.Address.MaxPostingsPerKey,
		inspection.Address.SingletonKeys,
		inspection.Address.MultiPostingKeys,
		inspection.Topic.Keys,
		inspection.Topic.Postings,
		inspection.Topic.AveragePostingsPerKeyMilli,
		inspection.Topic.MaxPostingsPerKey,
		inspection.Topic.SingletonKeys,
		inspection.Topic.MultiPostingKeys,
	)
	for _, stats := range inspection.Segments {
		fmt.Printf("Event log index segment: path=%s range=[%d,%d] size=%d addressKeys=%d addressPostings=%d addressAvgPostingsMilli=%d addressMaxPostings=%d addressSingletonKeys=%d addressMultiPostingKeys=%d topicKeys=%d topicPostings=%d topicAvgPostingsMilli=%d topicMaxPostings=%d topicSingletonKeys=%d topicMultiPostingKeys=%d\n",
			stats.Path,
			stats.FromBlock,
			stats.ToBlock,
			stats.Size,
			stats.Address.Keys,
			stats.Address.Postings,
			stats.Address.AveragePostingsPerKeyMilli,
			stats.Address.MaxPostingsPerKey,
			stats.Address.SingletonKeys,
			stats.Address.MultiPostingKeys,
			stats.Topic.Keys,
			stats.Topic.Postings,
			stats.Topic.AveragePostingsPerKeyMilli,
			stats.Topic.MaxPostingsPerKey,
			stats.Topic.SingletonKeys,
			stats.Topic.MultiPostingKeys,
		)
	}
	return nil
}

// Full-source/state/digest/census verification is mandatory in the restore
// implementation. Do not repeat the same primitive's full scan in a callback.
func snapshotRestoreVerificationOptions(db ethdb.KeyValueStore) statesnapshots.RestoreVerifiedSnapshotOptions {
	return statesnapshots.RestoreVerifiedSnapshotOptions{}
}

type runtimeChainFreezerSnapshotSource struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *runtimeChainFreezerSnapshotSource) Tail() (uint64, error) {
	if s == nil || s.f == nil {
		return 0, nil
	}
	return s.f.Tail()
}

func newChainFreezerSnapshotSource(f *rawdbfreezer.Freezer) statesnapshots.ChainFreezerSnapshotSource {
	if f == nil {
		return nil
	}
	return &runtimeChainFreezerSnapshotSource{
		AncientReader: rawdb.NewFreezerReader(f),
		f:             f,
	}
}

type snapshotMetadataWriter struct {
	ethdb.KeyValueWriter
	err error
}

func (w *snapshotMetadataWriter) Put(key, value []byte) error {
	err := w.KeyValueWriter.Put(key, value)
	if w.err == nil {
		w.err = err
	}
	return err
}
func (w *snapshotMetadataWriter) Delete(key []byte) error {
	err := w.KeyValueWriter.Delete(key)
	if w.err == nil {
		w.err = err
	}
	return err
}

func contextOrBackground(ctx *cli.Context) context.Context {
	if ctx != nil && ctx.Context != nil {
		return ctx.Context
	}
	return context.Background()
}

func absCleanPath(p string) string {
	p = filepath.Clean(p)
	if abs, err := filepath.Abs(p); err == nil {
		p = filepath.Clean(abs)
	}
	return p
}

func evalAbsCleanPath(p string) string {
	p = absCleanPath(p)
	if sym, err := filepath.EvalSymlinks(p); err == nil {
		return absCleanPath(sym)
	}
	return p
}

// resolveOfflineAncientPath prefers the logical sibling ancient/ directory
// next to lockedChainPath (matching cmd/gtron/config.go even when chaindata is
// a symlink), and falls back to the symlink-resolved chaindata/snapshot
// sibling ancient/ directory ONLY when the logical ancient/ does not exist.
func resolveOfflineAncientPath(lockedChainPath, resolvedDir string) string {
	logicalChain := absCleanPath(lockedChainPath)
	logicalAncient := filepath.Join(filepath.Dir(logicalChain), "ancient")
	if info, err := os.Stat(logicalAncient); err == nil && info.IsDir() {
		return logicalAncient
	} else if err != nil && !os.IsNotExist(err) {
		return logicalAncient
	}
	resolvedChain := evalAbsCleanPath(logicalChain)
	if resolvedChain != logicalChain {
		resolvedChainAncient := filepath.Join(filepath.Dir(resolvedChain), "ancient")
		if info, err := os.Stat(resolvedChainAncient); err == nil && info.IsDir() {
			return resolvedChainAncient
		}
	}
	if resolvedDir != "" && filepath.Base(resolvedDir) == "state-snapshots" {
		resolvedSnapAncient := filepath.Join(filepath.Dir(resolvedDir), "ancient")
		if info, err := os.Stat(resolvedSnapAncient); err == nil && info.IsDir() {
			return resolvedSnapAncient
		}
	}
	return logicalAncient
}

func acquireOfflineSnapshotMigrationLocksWithChainDB(ctx *cli.Context, dir, opName string) (resolvedDir string, chainVerified bool, lockedChainKV ethdb.KeyValueStore, lockedChainPath string, unlock func() error, err error) {
	if dir == "" {
		return "", false, nil, "", nil, fmt.Errorf("%s requires a non-empty snapshot directory", opName)
	}
	cleanDir := absCleanPath(dir)
	dirInfo, err := os.Stat(cleanDir)
	if err != nil {
		return "", false, nil, "", nil, fmt.Errorf("%s inspect snapshot directory %q: %w", opName, cleanDir, err)
	}
	if !dirInfo.IsDir() {
		return "", false, nil, "", nil, fmt.Errorf("%s snapshot path %q is not a directory", opName, cleanDir)
	}
	resolvedDir, err = filepath.EvalSymlinks(cleanDir)
	if err != nil {
		return "", false, nil, "", nil, fmt.Errorf("%s resolve snapshot directory %q: %w", opName, cleanDir, err)
	}
	resolvedDir = absCleanPath(resolvedDir)

	var closers []func() error
	release := func() error {
		var joined error
		for i := len(closers) - 1; i >= 0; i-- {
			joined = errors.Join(joined, closers[i]())
		}
		return joined
	}

	var owningChainKey string
	if filepath.Base(resolvedDir) == "state-snapshots" {
		owningChainKey = evalAbsCleanPath(filepath.Join(filepath.Dir(resolvedDir), "chaindata"))
	}

	var chainCandidates []string
	if strings.TrimSpace(ctx.String("snapshot.dir")) == "" {
		// Datadir-backed operation (including default --datadir): always lock datadir's chaindata.
		chainCandidates = append(chainCandidates, chainDataDir(makeConfig(ctx).DataDir))
	} else {
		if ctx.IsSet("datadir") {
			chainCandidates = append(chainCandidates, chainDataDir(makeConfig(ctx).DataDir))
		}
		if filepath.Base(cleanDir) == "state-snapshots" {
			chainCandidates = append(chainCandidates, filepath.Join(filepath.Dir(cleanDir), "chaindata"))
		}
	}
	// Always lock the resolved snapshot directory's owning sibling chaindata
	// whenever resolvedDir is a state-snapshots directory — even when
	// --snapshot.dir is unset and <datadir>/gtron/state-snapshots is a symlink
	// pointing into another node's datadir.
	if filepath.Base(resolvedDir) == "state-snapshots" {
		chainCandidates = append(chainCandidates, filepath.Join(filepath.Dir(resolvedDir), "chaindata"))
	}
	seenChain := make(map[string]struct{}, len(chainCandidates))
	for _, chainPath := range chainCandidates {
		if chainPath == "" {
			continue
		}
		logicalChainPath := absCleanPath(chainPath)
		key := evalAbsCleanPath(logicalChainPath)
		if _, dup := seenChain[key]; dup {
			continue
		}
		seenChain[key] = struct{}{}
		if info, statErr := os.Stat(logicalChainPath); statErr == nil {
			if info.IsDir() {
				if err := ensureGreenfieldNoLegacyHistoryDir(logicalChainPath); err != nil {
					_ = release()
					return "", false, nil, "", nil, fmt.Errorf("%s rejected legacy datadir %q: %w", opName, logicalChainPath, err)
				}
				db, dbErr := rawdb.NewPebbleDBReadOnly(logicalChainPath, 64, 128)
				if dbErr != nil {
					_ = release()
					return "", false, nil, "", nil, fmt.Errorf("%s requires an exclusive database lock (stop gtron first): %w", opName, dbErr)
				}
				closers = append(closers, db.Close)
				if err := ensureGreenfieldChaindataMetadata(db); err != nil {
					_ = release()
					return "", false, nil, "", nil, fmt.Errorf("%s rejected legacy chaindata %q: %w", opName, logicalChainPath, err)
				}
				// Prefer the canonical owning sibling chaindata when present;
				// otherwise keep the first locked chaindata (e.g. explicit --datadir).
				// Preserve the logical (non-symlink-resolved) chainPath so sibling
				// ancient/ discovery matches cmd/gtron/config.go even when chaindata
				// itself is a symlink to another volume.
				if owningChainKey != "" && key == owningChainKey {
					chainVerified = true
					lockedChainKV = db
					lockedChainPath = logicalChainPath
				} else if lockedChainKV == nil {
					lockedChainKV = db
					lockedChainPath = logicalChainPath
				}
			}
		} else if !os.IsNotExist(statErr) {
			_ = release()
			return "", false, nil, "", nil, fmt.Errorf("%s inspect chaindata %q: %w", opName, logicalChainPath, statErr)
		}
	}

	lockPath := filepath.Join(resolvedDir, ".history-reference-migration.lock")
	if lockInfo, statErr := os.Lstat(lockPath); statErr == nil && !lockInfo.Mode().IsRegular() {
		_ = release()
		return "", false, nil, "", nil, fmt.Errorf("%s refuses non-regular lock file %q", opName, lockPath)
	} else if statErr != nil && !os.IsNotExist(statErr) {
		_ = release()
		return "", false, nil, "", nil, fmt.Errorf("%s inspect lock file %q: %w", opName, lockPath, statErr)
	}
	migLock := flock.New(lockPath)
	locked, lockErr := migLock.TryLock()
	if lockErr != nil {
		_ = release()
		return "", false, nil, "", nil, fmt.Errorf("%s acquire snapshot migration lock: %w", opName, lockErr)
	}
	if !locked {
		_ = release()
		return "", false, nil, "", nil, fmt.Errorf("%s requires an exclusive snapshot migration lock (another gtron node or snapshot migration/upgrade is running)", opName)
	}
	closers = append(closers, migLock.Close)
	// NEW-01: Refuse offline mutation whenever manifest.json records an active
	// history staging reset epoch, even if the local chaindata is absent or
	// belongs to a non-staged sibling node.
	if m, mErr := statesnapshots.LoadProductionManifest(resolvedDir); mErr == nil && m != nil && m.HistoryStagingResetEpoch != 0 {
		_ = release()
		return "", false, nil, "", nil, fmt.Errorf("%s refuses offline mutation of staged snapshot directory %q (historyStagingResetEpoch=%d; run online)", opName, resolvedDir, m.HistoryStagingResetEpoch)
	}
	return resolvedDir, chainVerified, lockedChainKV, lockedChainPath, release, nil
}

func snapshotDir(ctx *cli.Context, dataDir string) string {
	if dir := strings.TrimSpace(cliString(ctx, "snapshot.dir")); dir != "" {
		return dir
	}
	return stateSnapshotsDir(dataDir)
}

func snapshotRemoteURL(ctx *cli.Context) (string, error) {
	url := strings.TrimSpace(cliString(ctx, "snapshot.url"))
	if url == "" {
		return "", errors.New("snapshot fetch requires --snapshot.url or GTRON_SNAPSHOT_URL")
	}
	return url, nil
}

func snapshotBootstrapPreflightRestoreTarget(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	forkConfigHash, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		return err
	}
	identity, err := snapshotExpectedChainIdentityFromGenesis(genesis, forkConfigHash)
	if err != nil {
		return err
	}

	dbPath := chainDataDir(cfg.DataDir)
	if info, err := os.Stat(dbPath); err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("stat database: %w", err)
		}
	} else {
		if !info.IsDir() {
			return fmt.Errorf("stat database: %s is not a directory", dbPath)
		}
		db, err := openPebbleDB(ctx, dbPath)
		if err != nil {
			return fmt.Errorf("open database: %w", err)
		}
		defer db.Close()
		if err := ensureSnapshotRestoreBootstrapDatadir(db, common.HexToHash(identity.GenesisHash)); err != nil {
			return err
		}
	}

	ancientReader, closeAncient, err := openSnapshotPruneAncientReader(cfg.DataDir)
	if err != nil {
		return err
	}
	defer closeAncient()
	return ensureSnapshotRestoreEmptyFreezer(ancientReader)
}

func acquireRuntimeSnapshotWriterLock(dir string) (*flock.Flock, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create state snapshot directory %q: %w", dir, err)
	}
	resolvedSnapDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, fmt.Errorf("resolve state snapshot directory %q: %w", dir, err)
	}
	return trySnapshotDirectoryLock(resolvedSnapDir, true)
}

func trySnapshotDirectoryLock(resolvedSnapDir string, create bool) (*flock.Flock, error) {
	lockPath := filepath.Join(filepath.Clean(resolvedSnapDir), ".history-reference-migration.lock")
	if lockInfo, statErr := os.Lstat(lockPath); statErr == nil && !lockInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("refusing non-regular snapshot writer lock file %q", lockPath)
	} else if statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("inspect snapshot writer lock file %q: %w", lockPath, statErr)
	}
	var snapLock *flock.Flock
	if create {
		snapLock = flock.New(lockPath)
	} else {
		snapLock = flock.New(lockPath, flock.SetFlag(os.O_RDONLY))
	}
	locked, lockErr := snapLock.TryLock()
	if !create && errors.Is(lockErr, os.ErrNotExist) {
		_ = snapLock.Close()
		return nil, nil
	}
	if lockErr != nil {
		_ = snapLock.Close()
		return nil, fmt.Errorf("acquire snapshot writer lock %q: %w", lockPath, lockErr)
	}
	if !locked {
		_ = snapLock.Close()
		return nil, fmt.Errorf("snapshot directory %q is locked by another gtron node or offline snapshot migration/upgrade", resolvedSnapDir)
	}
	return snapLock, nil
}

// Resolve missing leaf paths through their closest existing ancestor too.
func canonicalStoragePath(path string) (string, error) {
	path = absCleanPath(path)
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil {
		return resolved, nil
	}
	if !os.IsNotExist(err) || filepath.Dir(path) == path {
		return "", err
	}
	parent, err := canonicalStoragePath(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(path)), nil
}

func resetSnapshotFetchDir(dir string, dataDirs ...string) error {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." || clean == string(filepath.Separator) {
		return fmt.Errorf("refusing to reset unsafe snapshot directory %q", dir)
	}
	info, err := os.Lstat(clean)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect snapshot directory %s: %w", clean, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to reset non-directory or symlink %q", dir)
	}
	clean, err = canonicalStoragePath(clean)
	if err != nil {
		return err
	}
	if clean == string(filepath.Separator) || clean == evalAbsCleanPath(".") {
		return fmt.Errorf("refusing to reset unsafe snapshot directory %q", dir)
	}
	for _, data := range dataDirs {
		for _, protected := range []string{data, filepath.Join(data, "gtron"), chainDataDir(data), journalDataDir(data), ancientDataDir(data), filepath.Join(data, "gtron", "syncdata")} {
			path, err := canonicalStoragePath(protected)
			if err != nil {
				return err
			}
			if err := validateGreenfieldStoragePaths(clean, path); err != nil {
				return fmt.Errorf("refusing to reset snapshot directory: %w", err)
			}
		}
	}
	entries, err := os.ReadDir(clean)
	if err != nil {
		return fmt.Errorf("read snapshot directory %s: %w", clean, err)
	}
	// Inspect every entry before removing even the first one.
	for _, entry := range entries {
		if entry.IsDir() {
			switch entry.Name() {
			case "history", "latest", "chain", "trace", "traces", "log", "etl", "published":
			default:
				return fmt.Errorf("refusing to reset %q containing non-snapshot directory %q", clean, entry.Name())
			}
		} else if entry.Type()&os.ModeSymlink != 0 || entry.Name() == "CURRENT" || entry.Name() == "LOCK" || strings.HasPrefix(entry.Name(), "MANIFEST-") {
			return fmt.Errorf("refusing to reset %q containing %q", clean, entry.Name())
		}
	}
	for _, entry := range entries {
		// Preserve the shared snapshot writer lock inode when resetting so an
		// active runtime/bootstrap flock cannot be unlinked and bypassed.
		if entry.Name() == ".history-reference-migration.lock" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(clean, entry.Name())); err != nil {
			return fmt.Errorf("reset snapshot entry %s: %w", filepath.Join(clean, entry.Name()), err)
		}
	}
	return nil
}

func snapshotTrustedCatalogKeys(ctx *cli.Context) ([]ed25519.PublicKey, error) {
	values := append([]string(nil), ctx.StringSlice("snapshot.trusted-key")...)
	if path := strings.TrimSpace(ctx.String("snapshot.trusted-key-file")); path != "" {
		fileValues, err := readSnapshotTrustedCatalogKeyFile(path)
		if err != nil {
			return nil, err
		}
		values = append(values, fileValues...)
	}
	return parseSnapshotTrustedCatalogKeys(values)
}

func readSnapshotTrustedCatalogKeyFile(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read snapshot trusted key file %s: %w", path, err)
	}
	var values []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if cut := strings.IndexByte(line, '#'); cut >= 0 {
			line = strings.TrimSpace(line[:cut])
		}
		if line == "" {
			continue
		}
		values = append(values, line)
	}
	return values, nil
}

func parseSnapshotTrustedCatalogKeys(values []string) ([]ed25519.PublicKey, error) {
	var out []ed25519.PublicKey
	for _, value := range values {
		for _, part := range strings.Split(value, ",") {
			key, err := parseSnapshotCatalogPublicKey(part)
			if err != nil {
				return nil, err
			}
			if key != nil {
				out = append(out, key)
			}
		}
	}
	if len(out) == 0 {
		return nil, errors.New("snapshot catalog verification requires at least one --snapshot.trusted-key, --snapshot.trusted-key-file, GTRON_SNAPSHOT_TRUSTED_KEY, or GTRON_SNAPSHOT_TRUSTED_KEY_FILE")
	}
	return out, nil
}

func snapshotCatalogSigningKey(ctx *cli.Context) (ed25519.PrivateKey, error) {
	if path := strings.TrimSpace(ctx.String("snapshot.signing-key-file")); path != "" {
		raw, err := readSnapshotCatalogSigningKeyFile(path)
		if err != nil {
			return nil, err
		}
		return parseSnapshotCatalogPrivateKey(raw)
	}
	return parseSnapshotCatalogPrivateKey(ctx.String("snapshot.signing-key"))
}

func runtimeSnapshotCatalogSigningKey(ctx *cli.Context) (ed25519.PrivateKey, bool, error) {
	path := strings.TrimSpace(ctx.String("snapshot.catalog-signing-key-file"))
	if path == "" {
		return nil, false, nil
	}
	raw, err := readSnapshotCatalogSigningKeyFile(path)
	if err != nil {
		return nil, false, err
	}
	key, err := parseSnapshotCatalogPrivateKey(raw)
	if err != nil {
		return nil, false, err
	}
	return key, true, nil
}

// runtimeSnapshotLatestBuildBlocks selects the periodic full-keyspace latest
// state snapshot cadence for a running node.
//   - An explicit --snapshot.latest-build-blocks / GTRON_SNAPSHOT_LATEST_BUILD_BLOCKS
//     value always wins (including 0 to disable).
//   - When unset, nodes with snapshot catalog signing enabled default to
//     DefaultLatestBuildBlocks (40,000 blocks) so hosted/signed generations stay
//     fresh, while ordinary non-publishing nodes disable periodic latest builds
//     to avoid unnecessary full-state scans and duplicate latest segments.
func runtimeSnapshotLatestBuildBlocks(ctx *cli.Context, catalogSigningEnabled bool) uint64 {
	if ctx != nil && ctx.IsSet(snapshotLatestBuildBlocksFlag.Name) {
		return ctx.Uint64(snapshotLatestBuildBlocksFlag.Name)
	}
	if catalogSigningEnabled {
		return statesnapshots.DefaultLatestBuildBlocks
	}
	return 0
}

func readSnapshotCatalogSigningKeyFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read snapshot signing key file %s: %w", path, err)
	}
	var value string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if cut := strings.IndexByte(line, '#'); cut >= 0 {
			line = strings.TrimSpace(line[:cut])
		}
		if line == "" {
			continue
		}
		if value != "" {
			return "", fmt.Errorf("snapshot signing key file %s contains multiple keys", path)
		}
		value = line
	}
	if value == "" {
		return "", fmt.Errorf("snapshot signing key file %s is empty", path)
	}
	return value, nil
}

func parseSnapshotCatalogPublicKey(raw string) (ed25519.PublicKey, error) {
	data, err := decodeSnapshotHex("snapshot trusted key", raw)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	if len(data) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("snapshot trusted key length %d, want %d", len(data), ed25519.PublicKeySize)
	}
	return ed25519.PublicKey(data), nil
}

func parseSnapshotCatalogPrivateKey(raw string) (ed25519.PrivateKey, error) {
	data, err := decodeSnapshotHex("snapshot signing key", raw)
	if err != nil {
		return nil, err
	}
	switch len(data) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(data), nil
	case ed25519.PrivateKeySize:
		return ed25519.PrivateKey(data), nil
	default:
		return nil, fmt.Errorf("snapshot signing key length %d, want %d-byte seed or %d-byte private key", len(data), ed25519.SeedSize, ed25519.PrivateKeySize)
	}
}

func decodeSnapshotHex(field, raw string) ([]byte, error) {
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return nil, nil
	}
	value = strings.TrimPrefix(value, "ed25519:")
	value = strings.TrimPrefix(value, "0x")
	data, err := hex.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("%s is not valid hex: %w", field, err)
	}
	return data, nil
}

func normaliseSnapshotForkConfigHash(raw string) (string, error) {
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return "", nil
	}
	value = strings.TrimPrefix(value, "sha256:")
	if len(value) != 64 {
		return "", fmt.Errorf("snapshot fork config hash has %d hex chars, want 64", len(value))
	}
	if _, err := hex.DecodeString(value); err != nil {
		return "", fmt.Errorf("snapshot fork config hash is not hex: %w", err)
	}
	return "sha256:" + value, nil
}

func snapshotExpectedChainIdentityFromContext(ctx *cli.Context, forkConfigHash string) (statesnapshots.ChainIdentity, error) {
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return statesnapshots.ChainIdentity{}, err
	}
	return snapshotExpectedChainIdentityFromGenesis(genesis, forkConfigHash)
}

func snapshotGenesisFromContext(ctx *cli.Context) (*params.Genesis, error) {
	genesis, err := makeGenesis(ctx)
	if err != nil {
		return nil, err
	}
	if !cliBool(ctx, "dev") {
		return genesis, nil
	}
	key, err := parseWitnessKey(ctx)
	if err != nil {
		return nil, fmt.Errorf("dev snapshot command requires --witness.key: %w", err)
	}
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	return makeDevGenesis(witnessAddr, cliBool(ctx, "dev.full-features"), cliInt64(ctx, "dev.maintenance-interval")), nil
}

func snapshotExpectedChainIdentityFromGenesis(genesis *params.Genesis, forkConfigHash string) (statesnapshots.ChainIdentity, error) {
	if genesis == nil || genesis.Config == nil {
		return statesnapshots.ChainIdentity{}, errors.New("snapshot chain identity requires genesis config")
	}
	block, err := core.GenesisWireBlock(genesis)
	if err != nil {
		return statesnapshots.ChainIdentity{}, fmt.Errorf("build genesis block: %w", err)
	}
	return snapshotExpectedChainIdentity(genesis.Config, genesis, block.Hash(), forkConfigHash), nil
}

func snapshotExpectedChainIdentity(chainConfig *params.ChainConfig, genesis *params.Genesis, genesisHash common.Hash, forkConfigHash string) statesnapshots.ChainIdentity {
	var chainID int64
	if chainConfig != nil {
		chainID = chainConfig.ChainID
	}
	return statesnapshots.ChainIdentity{
		ChainID:        chainID,
		NetworkID:      resolveNetworkID(genesis),
		GenesisHash:    hex.EncodeToString(genesisHash[:]),
		ForkConfigHash: forkConfigHash,
	}
}

func ensureSnapshotRestoreBootstrapDatadir(db ethdb.KeyValueReader, genesisHash common.Hash) error {
	head, ok, err := rawdb.ReadHeadBlockHashStrict(db)
	if err != nil {
		return fmt.Errorf("snapshot restore read head block hash: %w", err)
	}
	if !ok || head == (common.Hash{}) || head == genesisHash {
		return nil
	}
	return fmt.Errorf("snapshot restore refuses non-genesis datadir: head=%x genesis=%x; use a fresh datadir or an explicit reset workflow", head, genesisHash)
}

func openSnapshotRestoreAncientStore(dataDir string) (statesnapshots.ChainFreezerAncientStore, rawdb.AncientReader, func(), error) {
	ancientPath := ancientDataDir(dataDir)
	if info, err := os.Stat(ancientPath); err != nil && !os.IsNotExist(err) {
		return nil, nil, func() {}, fmt.Errorf("stat freezer: %w", err)
	} else if err == nil && !info.IsDir() {
		return nil, nil, func() {}, fmt.Errorf("stat freezer: %s is not a directory", ancientPath)
	}
	fz, err := rawdbfreezer.NewFreezer(ancientPath, "", false, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		return nil, nil, func() {}, fmt.Errorf("open freezer: %w", err)
	}
	reader := rawdb.NewFreezerReader(fz)
	if err := ensureSnapshotRestoreEmptyFreezer(reader); err != nil {
		_ = fz.Close()
		return nil, nil, func() {}, err
	}
	store := newSnapshotAncientStore(fz)
	return store, reader, func() { _ = fz.Close() }, nil
}

func ensureSnapshotRestoreEmptyFreezer(reader rawdb.AncientReader) error {
	if reader == nil {
		return nil
	}
	var nonEmpty []string
	for _, table := range []string{rawdb.AncientBlocksTable, rawdb.AncientTxInfosTable, rawdb.AncientStateRootsTable} {
		count, err := reader.AncientCount(table)
		if err != nil {
			return fmt.Errorf("inspect freezer %s count: %w", table, err)
		}
		if count != 0 {
			nonEmpty = append(nonEmpty, fmt.Sprintf("%s=%d", table, count))
		}
	}
	if len(nonEmpty) == 0 {
		return nil
	}
	return fmt.Errorf("snapshot restore refuses non-empty freezer: %s; use a fresh datadir or an explicit reset workflow", strings.Join(nonEmpty, " "))
}

func openSnapshotPruneAncientReader(dataDir string) (rawdb.AncientReader, func(), error) {
	return openReadOnlyAncientReaderAtPath(ancientDataDir(dataDir))
}

func openReadOnlyAncientReaderAtPath(ancientPath string) (rawdb.AncientReader, func(), error) {
	if info, err := os.Stat(ancientPath); err != nil {
		if os.IsNotExist(err) {
			return rawdb.NoopAncient{}, func() {}, nil
		}
		return nil, func() {}, fmt.Errorf("stat freezer: %w", err)
	} else if !info.IsDir() {
		return nil, func() {}, fmt.Errorf("stat freezer: %s is not a directory", ancientPath)
	}
	fz, err := rawdbfreezer.NewFreezer(ancientPath, "", true, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		return nil, func() {}, fmt.Errorf("open freezer: %w", err)
	}
	return rawdb.NewFreezerReader(fz), func() { _ = fz.Close() }, nil
}

// Build only the ring visible to the authenticated cut. Blocks after the cut
// may exist in a history-only extension, but must never enter its TAPOS view.
func rebuildSnapshotTAPOS(target ethdb.KeyValueStore, chain *rawdb.ChainDB, cut uint64) error {
	return rebuildSnapshotTAPOSFromMin(target, chain, 0, cut)
}

func rebuildSnapshotTAPOSFromMin(target ethdb.KeyValueStore, chain *rawdb.ChainDB, minBlock, cut uint64) error {
	from := uint64(0)
	if cut >= 65536 {
		from = cut - 65535
	}
	if minBlock > from {
		from = minBlock
	}
	if from > cut {
		return fmt.Errorf("snapshot restore TAPOS range [%d,%d] is empty", from, cut)
	}
	batch := target.NewBatch()
	defer batch.Close()
	if minBlock > 0 {
		if gen, ok, err := rawdb.ReadBlockStrict(chain, 0); err != nil {
			return err
		} else if ok {
			if err := rawdb.WriteTaposRef(batch, 0, gen.Hash()); err != nil {
				return err
			}
		}
	}
	for n := from; ; n++ {
		block, present, err := rawdb.ReadBlockStrict(chain, n)
		if err != nil {
			return err
		}
		if !present {
			return fmt.Errorf("snapshot restore TAPOS missing block %d", n)
		}
		if err := rawdb.WriteTaposRef(batch, n, block.Hash()); err != nil {
			return err
		}
		if batch.ValueSize() >= 1024*1024 || n == cut {
			if err := batch.Write(); err != nil {
				return err
			}
			batch.Reset()
		}
		if n == cut {
			return nil
		}
	}
}

type snapshotFamilySummary struct {
	Family       string `json:"family"`
	Kind         string `json:"kind"`
	Dataset      string `json:"dataset,omitempty"`
	Files        int    `json:"files"`
	Bytes        uint64 `json:"bytes"`
	MissingFiles int    `json:"missingFiles,omitempty"`
	MinRange     uint64 `json:"minRange"`
	MaxRange     uint64 `json:"maxRange"`
	TotalRows    uint64 `json:"totalRows,omitempty"`
}

type snapshotLsOutput struct {
	SnapshotDir    string                  `json:"snapshotDir"`
	ManifestFound  bool                    `json:"manifestFound"`
	Generation     uint64                  `json:"generation,omitempty"`
	VisibleTxStart uint64                  `json:"visibleTxStart,omitempty"`
	VisibleTxEnd   uint64                  `json:"visibleTxEnd,omitempty"`
	ActiveSegments int                     `json:"activeSegments"`
	ActiveBytes    uint64                  `json:"activeBytes"`
	RetiredFiles   int                     `json:"retiredFiles"`
	RetiredBytes   uint64                  `json:"retiredBytes"`
	Families       []snapshotFamilySummary `json:"families"`
}

func summarizeSnapshotDir(dir string) (*snapshotLsOutput, *statesnapshots.Manifest, error) {
	out := &snapshotLsOutput{SnapshotDir: dir}
	manifest, err := statesnapshots.LoadProductionManifestReadOnly(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return out, nil, nil
		}
		return nil, nil, err
	}
	out.ManifestFound = true
	out.Generation = manifest.Generation
	out.VisibleTxStart = manifest.VisibleTxStart
	out.VisibleTxEnd = manifest.VisibleTxEnd
	out.ActiveSegments = len(manifest.Segments)

	byFamily := make(map[string]*snapshotFamilySummary)
	for _, seg := range manifest.Segments {
		family := string(seg.Kind)
		if seg.Dataset != "" {
			family = string(seg.Dataset) + "/" + string(seg.Kind)
		}
		summary, ok := byFamily[family]
		if !ok {
			summary = &snapshotFamilySummary{
				Family:   family,
				Kind:     string(seg.Kind),
				Dataset:  string(seg.Dataset),
				MinRange: seg.FromTxNum,
				MaxRange: seg.ToTxNum,
			}
			byFamily[family] = summary
		}
		summary.Files++
		summary.TotalRows += seg.Rows
		if seg.FromTxNum < summary.MinRange {
			summary.MinRange = seg.FromTxNum
		}
		if seg.ToTxNum > summary.MaxRange {
			summary.MaxRange = seg.ToTxNum
		}
		fileSize := seg.Size
		if info, statErr := os.Stat(filepath.Join(dir, seg.Path)); statErr == nil {
			fileSize = uint64(info.Size())
		} else if os.IsNotExist(statErr) {
			summary.MissingFiles++
		}
		summary.Bytes += fileSize
		out.ActiveBytes += fileSize
	}
	for _, seg := range manifest.Retired {
		if info, statErr := os.Stat(filepath.Join(dir, seg.Path)); statErr == nil {
			out.RetiredFiles++
			out.RetiredBytes += uint64(info.Size())
		}
	}
	out.Families = make([]snapshotFamilySummary, 0, len(byFamily))
	for _, summary := range byFamily {
		out.Families = append(out.Families, *summary)
	}
	sort.Slice(out.Families, func(i, j int) bool {
		if out.Families[i].Bytes != out.Families[j].Bytes {
			return out.Families[i].Bytes > out.Families[j].Bytes
		}
		return out.Families[i].Family < out.Families[j].Family
	})
	return out, manifest, nil
}

func snapshotLsCmd(ctx *cli.Context) error {
	dir := snapshotDir(ctx, ctx.String("datadir"))
	summary, _, err := summarizeSnapshotDir(dir)
	if err != nil {
		return fmt.Errorf("inspect snapshot dir %q: %w", dir, err)
	}
	writer := ctx.App.Writer
	if writer == nil {
		writer = os.Stdout
	}
	if ctx.Bool(dbAlertJSONFlag.Name) {
		enc := json.NewEncoder(writer)
		enc.SetIndent("", "  ")
		return enc.Encode(summary)
	}
	fmt.Fprintf(writer, "Snapshot dir: %s\n", summary.SnapshotDir)
	if !summary.ManifestFound {
		fmt.Fprintln(writer, "No active manifest.json found.")
		return nil
	}
	fmt.Fprintf(writer, "Generation: %d  VisibleTx: [%d,%d]  Active: %d files (%s)  Retired: %d files (%s)\n\n",
		summary.Generation, summary.VisibleTxStart, summary.VisibleTxEnd,
		summary.ActiveSegments, formatIEC(summary.ActiveBytes),
		summary.RetiredFiles, formatIEC(summary.RetiredBytes))
	tw := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "FAMILY\tFILES\tMISSING\tBYTES\tRANGE\tROWS")
	for _, fam := range summary.Families {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%s\t[%d,%d]\t%d\n",
			fam.Family, fam.Files, fam.MissingFiles, formatIEC(fam.Bytes), fam.MinRange, fam.MaxRange, fam.TotalRows)
	}
	_ = tw.Flush()
	return nil
}

type snapshotManifestOutput struct {
	SnapshotDir      string                   `json:"snapshotDir"`
	ManifestPath     string                   `json:"manifestPath"`
	CatalogPath      string                   `json:"catalogPath"`
	CatalogPresent   bool                     `json:"catalogPresent"`
	CatalogSizeBytes int64                    `json:"catalogSizeBytes,omitempty"`
	Manifest         *statesnapshots.Manifest `json:"manifest"`
}

func snapshotManifestCmd(ctx *cli.Context) error {
	dir := snapshotDir(ctx, ctx.String("datadir"))
	manifest, err := statesnapshots.LoadProductionManifestReadOnly(dir)
	if err != nil {
		return fmt.Errorf("load snapshot manifest %q: %w", dir, err)
	}
	catalogPath := filepath.Join(dir, statesnapshots.SnapshotCatalogFile)
	out := snapshotManifestOutput{
		SnapshotDir:  dir,
		ManifestPath: filepath.Join(dir, statesnapshots.ManifestFile),
		CatalogPath:  catalogPath,
		Manifest:     manifest,
	}
	if info, statErr := os.Stat(catalogPath); statErr == nil && info.Mode().IsRegular() {
		out.CatalogPresent = true
		out.CatalogSizeBytes = info.Size()
	}
	writer := ctx.App.Writer
	if writer == nil {
		writer = os.Stdout
	}
	if ctx.Bool(dbAlertJSONFlag.Name) {
		enc := json.NewEncoder(writer)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}
	fmt.Fprintf(writer, "Manifest: %s\n", out.ManifestPath)
	fmt.Fprintf(writer, "Version: %d  Generation: %d  Commitment: %s (v%d)\n",
		manifest.Version, manifest.Generation, manifest.CommitmentScheme, manifest.ElementVersion)
	fmt.Fprintf(writer, "VisibleTx: [%d,%d]  LatestStateTxNum: %d  Segments: %d  Retired: %d\n",
		manifest.VisibleTxStart, manifest.VisibleTxEnd, manifest.LatestStateTxNum, len(manifest.Segments), len(manifest.Retired))
	if manifest.PublishedUnix > 0 {
		fmt.Fprintf(writer, "PublishedAt: %s\n", time.Unix(manifest.PublishedUnix, 0).UTC().Format(time.RFC3339))
	}
	if manifest.Chain != nil {
		fmt.Fprintf(writer, "Chain: id=%d networkId=%d genesis=%s\n",
			manifest.Chain.ChainID, manifest.Chain.NetworkID, manifest.Chain.GenesisHash)
	}
	if manifest.Progress != nil {
		fmt.Fprintf(writer, "Progress: latestTx=%d historyTx=%d accessorTx=%d hotPruneBlock=%d hotPruneTx=%d postingPruneBlock=%d\n",
			manifest.Progress.LatestBuildTxNum, manifest.Progress.HistoryBuildTxNum,
			manifest.Progress.AccessorBuildTxNum, manifest.Progress.HotPruneBlockNum,
			manifest.Progress.HotPruneTxNum, manifest.Progress.StateChangeIndexPruneBlockNum)
	}
	fmt.Fprintf(writer, "Signed catalog: present=%t", out.CatalogPresent)
	if out.CatalogPresent {
		fmt.Fprintf(writer, " size=%s", formatIEC(uint64(out.CatalogSizeBytes)))
	}
	fmt.Fprintln(writer)
	return nil
}
