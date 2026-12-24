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
		Usage: "Selective OtterSync-style snapshot fetch profile: all (default) | full | blocks | minimal | snap | archive | latest",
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
	}
	snapshotETLBufferMiBFlag = &cli.Uint64Flag{
		Name:    "snapshot.etl.buffer",
		Usage:   "Snapshot ETL memory buffer limit in MiB (0 = default)",
		EnvVars: []string{"GTRON_SNAPSHOT_ETL_BUFFER"},
	}
	snapshotETLBatchMiBFlag = &cli.Uint64Flag{
		Name:    "snapshot.etl.batch",
		Usage:   "Snapshot ETL output batch size in MiB (0 = default)",
		EnvVars: []string{"GTRON_SNAPSHOT_ETL_BATCH"},
	}
	snapshotEventLogSampleSegmentsFlag = &cli.Uint64Flag{
		Name:  "snapshot.event-log.sample-segments",
		Usage: "Evenly sample this many whole active event-log segments (0 = scan all)",
		Value: 16,
	}
	snapshotHistorySampleSegmentsFlag = &cli.Uint64Flag{
		Name:  "snapshot.history.sample-segments",
		Usage: "Sample this many active state history/accessor/index trios",
		Value: 8,
	}
	snapshotHistorySampleIndexEntriesFlag = &cli.Uint64Flag{
		Name:  "snapshot.history.sample-index-entries",
		Usage: "Maximum transaction index entries sampled per selected history segment",
		Value: 32 * 1024,
	}
	snapshotHistorySampleAccessorBlocksFlag = &cli.Uint64Flag{
		Name:  "snapshot.history.sample-accessor-blocks",
		Usage: "Maximum key-oriented accessor blocks sampled per selected history segment",
		Value: 64,
	}
	snapshotHistorySampleMiBFlag = &cli.Uint64Flag{
		Name:  "snapshot.history.sample-mib",
		Usage: "Approximate uncompressed history MiB recompressed per selected segment and candidate frame size",
		Value: 8,
	}
	snapshotHistoryProgressFlag = &cli.DurationFlag{
		Name:  "progress",
		Usage: "History-space benchmark progress reporting interval (0 disables)",
		Value: 30 * time.Second,
	}
	snapshotHistoryMigrateYesFlag = &cli.BoolFlag{
		Name:  "yes",
		Usage: "Confirm the offline rewrite and atomic publication of active history trios",
	}
	snapshotHistoryMigrateMaxTriosFlag = &cli.Uint64Flag{
		Name:  "max-trios",
		Usage: "Maximum non-current history trios to rewrite in this run (0 = all)",
	}
	snapshotHistoryMigrateJSONFlag = &cli.BoolFlag{
		Name:  "json",
		Usage: "Write the migration summary as JSON",
	}
	snapshotEventLogVersionFlag = &cli.UintFlag{
		Name:    "snapshot.event-log.version",
		Usage:   "Main event-log snapshot writer version: 2 (legacy), 4 (topic-deduplicated dictionary + framed Zstd), 5 (compressed row/lookup + bloom sidecar), 6 (unified 32B topic dictionary + Zstd-framed/chunked postings + bloom sidecar), 7 (columnar 2048-row frames + 128 KiB compact-word Zstd-Better payloads + unified topic lookup), or 8 (txDict-free V7; resolves txHash on read from ancient/v2/bodies)",
		Value:   statesnapshots.EventLogSegmentV6Version,
		EnvVars: []string{"GTRON_SNAPSHOT_EVENT_LOG_VERSION"},
	}
	snapshotCompactEventLogsFlag = &cli.BoolFlag{
		Name:    "snapshot.compact-event-logs",
		Usage:   "Enable gated background compaction of legacy/small event-log segments into 65k-block V6+V3 pairs",
		Value:   true,
		EnvVars: []string{"GTRON_SNAPSHOT_COMPACT_EVENT_LOGS"},
	}
	snapshotUpgradeHistoryAccessorsV12Flag = &cli.BoolFlag{
		Name:    "snapshot.upgrade-history-accessors-v12",
		Usage:   "Enable lowest-priority idle background upgrades of existing V9/V10 state-domain-change accessors to V12",
		Value:   false,
		EnvVars: []string{"GTRON_SNAPSHOT_UPGRADE_HISTORY_ACCESSORS_V12"},
	}
	snapshotOmitV12IndexFlag = &cli.BoolFlag{
		Name:    "snapshot.omit-v12-index",
		Usage:   "Omit redundant .idx companions on newly built V11/V12 self-indexed state-domain-change segments and enable lowest-priority idle pruning of existing V12 .idx files",
		Value:   false,
		EnvVars: []string{"GTRON_SNAPSHOT_OMIT_V12_INDEX"},
	}
	snapshotCompactRoutingV2Flag = &cli.BoolFlag{
		Name:    "snapshot.compact-routing-v2",
		Usage:   "Emit compact Merkle columnar Zstd routing shards (GTSTRT02/GTAUXR02/GTACRT03) and enable lowest-priority idle upgrades of legacy uncompressed routing shards",
		Value:   false,
		EnvVars: []string{"GTRON_SNAPSHOT_COMPACT_ROUTING_V2"},
	}
	snapshotUpgradeHistoryV7Flag = &cli.BoolFlag{
		Name:    "snapshot.upgrade-history-v7",
		Usage:   "Enable lowest-priority idle background transcoding of chronological V6 state-domain-change segments into key-clustered self-indexed V7+V13 pairs",
		Value:   false,
		EnvVars: []string{"GTRON_SNAPSHOT_UPGRADE_HISTORY_V7"},
	}
	snapshotRoutingV2MaxShardsFlag = &cli.Uint64Flag{
		Name:  "max-shards",
		Usage: "Maximum eligible legacy routing shards to upgrade in this run (0 = all)",
	}
	snapshotRoutingV2KindsFlag = &cli.StringFlag{
		Name:  "kinds",
		Usage: "Optional comma-separated routing kinds to upgrade: storage, aux-kv, account (empty = all)",
	}
	snapshotLatestBuildBlocksFlag = &cli.Uint64Flag{
		Name:    "snapshot.latest-build-blocks",
		Usage:   "Minimum solidified blocks between full-keyspace latest-state snapshot builds (0 disables unless --snapshot.catalog-signing-key-file is set, which defaults to 40000)",
		EnvVars: []string{"GTRON_SNAPSHOT_LATEST_BUILD_BLOCKS"},
	}
	snapshotHistoryV12WorkersFlag = &cli.IntFlag{
		Name:  "workers",
		Usage: "Parallel worker goroutines for V9/V10 -> V12 accessor transcoding (0 = min(4, GOMAXPROCS))",
	}
	snapshotHistoryV12MaxSegmentsFlag = &cli.Uint64Flag{
		Name:  "max-segments",
		Usage: "Maximum eligible V9/V10 accessors to process in this run (0 = all)",
	}
	snapshotHistoryV12MinSavingsFlag = &cli.Uint64Flag{
		Name:  "min-savings-percent",
		Usage: "Minimum required accessor byte reduction percentage before publishing V12",
		Value: 1,
	}
	snapshotEventLogV8WorkersFlag = &cli.IntFlag{
		Name:  "workers",
		Usage: "Parallel worker goroutines for V8 event-log upgrades (default 4, max 16)",
		Value: 4,
	}
	snapshotEventLogV8MaxSegmentsFlag = &cli.IntFlag{
		Name:  "max-segments",
		Usage: "Maximum eligible <V8 event-log segments to upgrade in this run (0 = all)",
	}
	snapshotEventLogCompactTargetBlocksFlag = &cli.Uint64Flag{
		Name:  "target-blocks",
		Usage: "Target maximum block span per compacted event-log segment",
		Value: 65_536,
	}
	snapshotEventLogCompactMaxSourcesFlag = &cli.IntFlag{
		Name:  "max-source-segments",
		Usage: "Maximum source segments merged in a single batch",
		Value: 128,
	}
	snapshotEventLogCompactMaxSourceMiBFlag = &cli.Uint64Flag{
		Name:  "max-source-mib",
		Usage: "Soft cap on total source main segment bytes (MiB) per compaction batch",
		Value: 256,
	}
	snapshotEventLogCompactMaxPassesFlag = &cli.IntFlag{
		Name:  "max-passes",
		Usage: "Maximum compaction batches to run (0 = drain until settled)",
	}
	snapshotEventLogCompactDryRunFlag = &cli.BoolFlag{
		Name:  "dry-run",
		Usage: "Plan the next event-log compaction batches without writing or publishing changes",
	}
	snapshotEventLogCompactRetainFlag = &cli.BoolFlag{
		Name:  "retain-obsolete",
		Usage: "Keep replaced event-log files on disk instead of deleting retired obsolete files",
	}
	snapshotEventLogV4MergeFlag = &cli.Uint64Flag{
		Name:  "snapshot.event-log.merge",
		Usage: "Number of consecutive active event-log segments to merge when --snapshot.to-block is omitted",
		Value: 8,
	}
	snapshotEventLogV4PublishFlag = &cli.BoolFlag{
		Name:  "publish",
		Usage: "Atomically publish the verified V4 segment pair into manifest.json (otherwise build and verify only)",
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
					historyStoreFlag,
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
					historyStoreFlag,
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
					historyStoreFlag,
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
					snapshotEventLogVersionFlag,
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
					snapshotEventLogVersionFlag,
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
				Name:  "event-log-space-benchmark",
				Usage: "Inspect active event-log physical layout and simulate space candidates without opening chaindata",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotEventLogSampleSegmentsFlag,
				},
				Action: snapshotEventLogSpaceBenchmarkCmd,
			},
			{
				Name:  "history-space-benchmark",
				Usage: "Inspect active state history/accessor/index layout and simulate compact formats without opening chaindata",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotHistorySampleSegmentsFlag,
					snapshotHistorySampleIndexEntriesFlag,
					snapshotHistorySampleAccessorBlocksFlag,
					snapshotHistorySampleMiBFlag,
					snapshotHistoryProgressFlag,
				},
				Action: snapshotHistorySpaceBenchmarkCmd,
			},
			{
				Name:        "migrate-history-v7",
				Usage:       "Rewrite active state history trios into the current compact V7 layout",
				Description: "The node using this snapshot directory must be stopped. Each verified trio is published atomically, and rerunning resumes by skipping trios already in the current layout.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotHistoryMigrateYesFlag,
					snapshotHistoryMigrateMaxTriosFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotMigrateHistoryV7Cmd,
			},
			{
				Name:  "migrate-event-logs-v4",
				Usage: "Rewrite consecutive active event-log segments as a compact V4 main segment without opening chaindata",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotFromBlockFlag,
					snapshotToBlockFlag,
					snapshotEventLogV4MergeFlag,
					snapshotEventLogV4PublishFlag,
				},
				Action: snapshotMigrateEventLogsV4Cmd,
			},
			{
				Name:        "compact-event-logs",
				Usage:       "Compact legacy or small event-log segments into 65k-block V6+V3 pairs",
				Description: "Merges consecutive event-log segments into compressed V6 main segments + V3 bloom filter indexes, verifies outputs, atomically updates manifest.json, and reclaims obsolete retired files.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotEventLogVersionFlag,
					snapshotEventLogCompactTargetBlocksFlag,
					snapshotEventLogCompactMaxSourcesFlag,
					snapshotEventLogCompactMaxSourceMiBFlag,
					snapshotEventLogCompactMaxPassesFlag,
					snapshotEventLogCompactDryRunFlag,
					snapshotEventLogCompactRetainFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotCompactEventLogsCmd,
			},
			{
				Name:        "upgrade-event-logs-v8",
				Usage:       "Upgrade active <V8 event-log segments into txDict-free V8 segments in parallel batches",
				Description: "Default is a read-only dry-run inventory (or when --dry-run is set). Pass --yes with gtron stopped to fast-transcode V6/V7 segments (and upgrade older V2/V4/V5 segments) to txDict-free V8 in bounded parallel batches, verify every output, atomically update manifest.json, and unlink obsolete replaced files unless --retain-obsolete is set.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotEventLogV8WorkersFlag,
					snapshotEventLogV8MaxSegmentsFlag,
					snapshotEventLogCompactRetainFlag,
					snapshotEventLogCompactDryRunFlag,
					snapshotHistoryMigrateYesFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotUpgradeEventLogsV8Cmd,
			},
			{
				Name:        "upgrade-history-accessors-v12",
				Usage:       "Upgrade active V9/V10 state-domain-change accessors directly to V12 without decompressing .seg files",
				Description: "Default is a read-only dry-run inventory. --yes streams each V9/V10 .kv + .idx into a verified V12 .kv (dropping per-posting delta_txNum and singleton txNum/offset), hard-links unchanged .seg/.idx under a content-addressed stem, atomically publishes manifest.json, and reclaims replaced files. Stop gtron before running with --yes.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotHistoryMigrateYesFlag,
					snapshotHistoryV12WorkersFlag,
					snapshotHistoryV12MaxSegmentsFlag,
					snapshotHistoryV12MinSavingsFlag,
					snapshotEventLogCompactRetainFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotUpgradeHistoryAccessorsV12Cmd,
			},
			{
				Name:        "prune-v12-indexes",
				Usage:       "Prune redundant .idx companions from active self-indexed V11/V12 state-domain-change segments",
				Description: "Default is a read-only dry-run inventory. --yes verifies V6 history + V11/V12 GTTRUN11 + GTOFFS09 + .idx header consistency, hard-links unchanged .seg/.kv under a content-addressed stem with SelfIndexed=true, atomically publishes manifest.json, and reclaims redundant .idx files. Stop gtron before running with --yes.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotHistoryMigrateYesFlag,
					snapshotHistoryV12MaxSegmentsFlag,
					snapshotEventLogCompactRetainFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotPruneV12IndexesCmd,
			},
			{
				Name:        "restore-v12-indexes",
				Usage:       "Reconstruct canonical V7 .idx companions for self-indexed V11/V12 state-domain-change pairs (for binary rollback)",
				Description: "Default is a read-only dry-run inventory. --yes reconstructs canonical V7 .idx files directly from GTTRUN11 + GTOFFS09 in each self-indexed V11/V12 accessor without decompressing .seg payloads, verifies full companion consistency, hard-links .seg/.kv with SelfIndexed=false, and atomically publishes complete trios so older binaries can open manifest.json cleanly. Key-clustered V7+V13 segments are excluded and reported separately (rolling back to a pre-V7 binary requires full reverse transcoding of those pairs). Stop gtron before running with --yes.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotHistoryMigrateYesFlag,
					snapshotHistoryV12MaxSegmentsFlag,
					snapshotEventLogCompactRetainFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotRestoreV12IndexesCmd,
			},
			{
				Name:        "upgrade-routing-v2",
				Usage:       "Stream existing uncompressed routing shards (GTSTRT01/GTAUXR01/GTACRT01/02) into compact Merkle columnar Zstd shards (GTSTRT02/GTAUXR02/GTACRT03)",
				Description: "Default is a read-only dry-run inventory. --yes streams legacy routing shards directly into compact V2/V3 without rescanning .kv accessors, atomically updates manifest.json, and reclaims replaced .route files. Stop gtron before running with --yes.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotHistoryMigrateYesFlag,
					snapshotRoutingV2MaxShardsFlag,
					snapshotRoutingV2KindsFlag,
					snapshotEventLogCompactRetainFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotUpgradeRoutingV2Cmd,
			},
			{
				Name:        "upgrade-history-v7",
				Usage:       "Transcode chronological V6 state-domain-change history segments into key-clustered self-indexed V7 (.seg gtkcseg1) + V13 (.kv) pairs",
				Description: "Default is a read-only dry-run inventory sorted largest-first. --yes transcodes V6 segments via bounded ETL, verifies bit-exact StateTxRange SHA-256 + 128-bit record multiset + V7<->V13 companion parity before atomic manifest publication, and always retains replaced files in manifest.Retired so any external staged node can reconcile safely (online gtron GC reclaims them). Stop gtron before running with --yes.",
				Flags: []cli.Flag{
					dataDirFlag,
					snapshotDirFlag,
					snapshotHistoryMigrateYesFlag,
					snapshotHistoryV12WorkersFlag,
					snapshotHistoryV12MaxSegmentsFlag,
					snapshotHistoryV12MinSavingsFlag,
					snapshotETLBufferMiBFlag,
					snapshotEventLogCompactRetainFlag,
					snapshotHistoryMigrateJSONFlag,
				},
				Action: snapshotUpgradeHistoryV7Cmd,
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
		},
	}
}

func snapshotFetchCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := makeGenesis(ctx)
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
	dir := snapshotDir(ctx, cfg.DataDir)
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
	if ctx.Bool("snapshot.reset") {
		if err := resetSnapshotFetchDir(dir); err != nil {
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
	return snapshotFetchCmd(ctx)
}

func snapshotVerifyCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := makeGenesis(ctx)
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
	profile, err := statesnapshots.NormalizeFetchProfile(ctx.String("snapshot.fetch.mode"))
	if err != nil {
		return err
	}
	if profile == statesnapshots.FetchProfileLatest {
		return fmt.Errorf("--snapshot.bootstrap requires block coverage (all|snap|archive|blocks|full|minimal), got %q; use 'gtron snapshot fetch/sync --snapshot.fetch.mode=latest' for latest-only downloads", profile)
	}
	if err := snapshotBootstrapPreflightRestoreTarget(ctx); err != nil {
		return err
	}
	if err := snapshotFetchCmd(ctx); err != nil {
		return err
	}
	return snapshotRestoreCmd(ctx)
}

// bootstrapRuntimeSnapshot keeps startup opt-in and reuses the same verified
// restore path as the explicit snapshot bootstrap command.
func bootstrapRuntimeSnapshot(ctx *cli.Context) error {
	if !ctx.Bool("snapshot.bootstrap") {
		return nil
	}
	if ctx.Bool("dev") {
		return errors.New("--snapshot.bootstrap does not support --dev")
	}
	if err := snapshotBootstrapCmd(ctx); err != nil {
		return fmt.Errorf("bootstrap remote snapshot: %w", err)
	}
	return nil
}

func snapshotRestoreCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := makeGenesis(ctx)
	if err != nil {
		return err
	}
	dir := snapshotDir(ctx, cfg.DataDir)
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
		return errors.New("snapshot restore does not support --snapshot.fetch.mode=latest; use all|snap|archive|blocks|full|minimal")
	}
	fetchWindow := ctx.Uint64("snapshot.fetch.window")
	windowed := profile == statesnapshots.FetchProfileFull || profile == statesnapshots.FetchProfileMinimal

	cacheMiB, handles, tune, err := makePebbleConfig(ctx)
	if err != nil {
		return err
	}
	db, _, err := openDirectHistoryRuntime(ctx, cfg.DataDir, chainDataDir(cfg.DataDir), cacheMiB, handles, tune)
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
	_, verifiedScopedManifest, _, err := statesnapshots.VerifySignedSnapshotCatalogManifestProfile(dir, identity, trustedKeys, profile, fetchWindow)
	if err != nil {
		return err
	}
	if err := statesnapshots.VerifyChainFreezerRestoreTargetWithOptions(ancientReader, dir, verifiedScopedManifest, windowed); err != nil {
		return err
	}
	var freezerResult *statesnapshots.RestoreVerifiedChainFreezerResult
	var canonicalBoundary *statesnapshots.RestoreCanonicalBoundaryResult
	var genesisStateRoot common.Hash
	restoreOpts.BeforePublish = func(staged ethdb.KeyValueStore, manifest *statesnapshots.Manifest) error {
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
		return nil
	}
	restoreOpts.FinalMetadata = func(writer ethdb.KeyValueWriter, head rawdb.StateCommitmentHead) error {
		guarded := &snapshotMetadataWriter{KeyValueWriter: writer}
		if err := rawdb.WriteBlock(guarded, wireGenesis); err != nil {
			return err
		}
		rawdb.WriteGenesisStateRoot(guarded, genesisStateRoot)
		recipe, err := json.Marshal(genesis)
		if err != nil {
			return err
		}
		if err := rawdb.WriteStateGenesisRecipe(guarded, genesisHash, recipe); err != nil {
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
		return guarded.err
	}
	result, err := statesnapshots.RestoreSnapshotFromVerifiedCatalogWithOptions(db, dir, identity, trustedKeys, restoreOpts)
	if err != nil {
		return err
	}
	// Reconcile the mutable root manifest.json with the restored profile so
	// stateSnapshotManager on subsequent startup never opens skipped cold
	// segments (ENOENT). Signed snapshot-catalog.json and its immutable
	// published manifest remain untouched.
	switch profile {
	case statesnapshots.FetchProfileFull, statesnapshots.FetchProfileMinimal:
		if err := os.Remove(filepath.Join(dir, statesnapshots.ManifestFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("reconcile local snapshot manifest for %s mode: %w", profile, err)
		}
	case statesnapshots.FetchProfileBlocks:
		if verifiedScopedManifest != nil {
			if err := statesnapshots.PublishManifest(dir, verifiedScopedManifest); err != nil {
				return fmt.Errorf("publish scoped local snapshot manifest for %s mode: %w", profile, err)
			}
		}
	}
	var snapshotInstallTxNum uint64
	if result.Progress != nil {
		snapshotInstallTxNum = result.Progress.HistoryBuildTxNum
	}
	fmt.Printf("Snapshot restored: txNum=%d activeSegments=%d changes=%d txRanges=%d snapshotInstall=%d\n",
		result.RestoredTxNum,
		result.Verification.ActiveSegments,
		result.ChangesRestored,
		result.TxRangesRestored,
		snapshotInstallTxNum,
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

func snapshotPublishCatalogCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	key, err := snapshotCatalogSigningKey(ctx)
	if err != nil {
		return err
	}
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
	db, err := rawdb.NewPebbleDBReadOnly(chainDataDir(cfg.DataDir), cacheMiB, handles)
	if err != nil {
		return fmt.Errorf("open read-only chaindata: %w", err)
	}
	defer db.Close()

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
	roDB := readOnlyAggregatorDB{KeyValueReader: db, Iteratee: db}
	result, err := statesnapshots.NewAggregator(dir).BuildLatestContext(context.Background(), roDB, statesnapshots.AggregatorBuildOptions{
		FromTxNum: 1,
		ToTxNum:   head.TxNum,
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
	fz, err := rawdbfreezer.NewFreezer(ancientPath, "", false, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		return fmt.Errorf("open freezer: %w", err)
	}
	defer fz.Close()

	dir := snapshotDir(ctx, cfg.DataDir)
	etlOpts, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	result, err := statesnapshots.NewAggregator(dir).BuildChainFreezerWithOptions(rawdb.NewFreezerReader(fz), fromBlock, toBlock, statesnapshots.AggregatorBuildChainFreezerOptions{
		ETL: etlOpts,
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
	var result *statesnapshots.AggregatorBuildResult
	if ctx.Bool("snapshot.from-cold") {
		mgr, err := statesnapshots.OpenManager(dir)
		if err != nil {
			return err
		}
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
	var result *statesnapshots.AggregatorBuildResult
	if ctx.Bool("snapshot.from-cold") {
		mgr, err := statesnapshots.OpenManager(dir)
		if err != nil {
			return err
		}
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
	eventLogVersion, err := snapshotEventLogBuildVersion(ctx)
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
		// P1-04: Open reader Manager and Aggregator strictly against canonical
		// locked resolvedDir AFTER acquiring migration locks, holding locks all
		// the way through ensureSnapshotManifestChainIdentity.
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
		if err := statesnapshots.PreflightColdEventLogRebuild(resolvedDir, fromBlock, toBlock, eventLogVersion, txHashResolver); err != nil {
			return err
		}
		result, err = statesnapshots.NewAggregator(resolvedDir).BuildEventLogsFromReaderWithBuildOptions(mgr, fromBlock, toBlock, statesnapshots.EventLogBuildOptions{
			Version:        eventLogVersion,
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

	result, err = statesnapshots.NewAggregator(dir).BuildEventLogsWithBuildOptions(rawdb.NewChainDB(db, ancientReader), fromBlock, toBlock, statesnapshots.EventLogBuildOptions{Version: eventLogVersion, ETL: etlOpts})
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
	eventLogVersion, err := snapshotEventLogBuildVersion(ctx)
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
		// P1-04: Hold offline migration locks all the way through
		// ensureSnapshotManifestChainIdentity on canonical resolvedDir.
		defer func() { retErr = errors.Join(retErr, unlock()) }()
		if hook := testAfterColdRebuildLockHook; hook != nil {
			hook(dir, resolvedDir)
		}
		result, err := snapshotBuildDerivedIndexesFromCold(resolvedDir, lockedKV, lockedChainPath, fromBlock, toBlock, eventLogVersion, etlOpts)
		if err != nil {
			return err
		}
		if err := ensureSnapshotManifestChainIdentity(resolvedDir, identity); err != nil {
			return err
		}
		printSnapshotBuildResult("Derived snapshot indexes built", fromBlock, toBlock, result)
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
		return fmt.Errorf("snapshot derived index build requires complete balance trace coverage over [%d,%d]: missingBlockTraces=%d missingAccountTraces=%d mismatched=%d",
			fromBlock,
			toBlock,
			coverage.MissingBlockBalanceTrace,
			coverage.MissingAccountTrace,
			coverage.MismatchedBlockBalanceTrace,
		)
	}

	result, err := statesnapshots.NewAggregator(dir).BuildDerivedIndexes(chainDB, fromBlock, toBlock, statesnapshots.AggregatorBuildDerivedOptions{
		BalanceTraces:   true,
		SectionBlooms:   true,
		EventLogs:       true,
		EventLogVersion: eventLogVersion,
		ETL:             etlOpts,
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

func snapshotBuildDerivedIndexesFromCold(resolvedDir string, lockedKV ethdb.KeyValueStore, lockedChainPath string, fromBlock, toBlock uint64, eventLogVersion uint32, etlOpts statesnapshots.RestoreETLOptions) (res *statesnapshots.AggregatorBuildResult, retErr error) {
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
	// Preflight V8 rebuild/replacement preconditions BEFORE building or
	// publishing ANY derived dataset (balance traces, section blooms, event logs).
	if err := statesnapshots.PreflightColdEventLogRebuild(resolvedDir, fromBlock, toBlock, eventLogVersion, txHashResolver); err != nil {
		return nil, err
	}

	aggregator := statesnapshots.NewAggregator(resolvedDir)
	combined := &statesnapshots.AggregatorBuildResult{}
	// Build event logs FIRST so missing block bodies for V8 hydration or pre-V8
	// recoverability fail closed BEFORE publishing balance traces or section blooms.
	for _, build := range []func() (*statesnapshots.AggregatorBuildResult, error){
		func() (*statesnapshots.AggregatorBuildResult, error) {
			return aggregator.BuildEventLogsFromReaderWithBuildOptions(mgr, fromBlock, toBlock, statesnapshots.EventLogBuildOptions{
				Version:        eventLogVersion,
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

func snapshotPruneChainLookupsCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	dir := snapshotDir(ctx, cfg.DataDir)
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
	result, err := pruneVerifiedHotChainLookups(rawdb.NewChainDB(db, ancientReader), dir, identity, trustedKeys)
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

func pruneVerifiedHotChainLookups(db ethdb.KeyValueStore, dir string, identity statesnapshots.ChainIdentity, trustedKeys []ed25519.PublicKey) (*statesnapshots.PruneHotChainLookupResult, error) {
	_, manifest, _, err := statesnapshots.VerifySignedSnapshotCatalogManifest(dir, identity, trustedKeys)
	if err != nil {
		return nil, err
	}
	return statesnapshots.PruneHotChainLookupsWithProgress(db, dir, manifest)
}

func snapshotPruneBalanceTracesCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	dir := snapshotDir(ctx, cfg.DataDir)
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
	result, err := pruneVerifiedHotBalanceTraces(db, dir, identity, trustedKeys)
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

func pruneVerifiedHotBalanceTraces(db ethdb.KeyValueStore, dir string, identity statesnapshots.ChainIdentity, trustedKeys []ed25519.PublicKey) (*statesnapshots.PruneHotBalanceTraceResult, error) {
	_, manifest, _, err := statesnapshots.VerifySignedSnapshotCatalogManifest(dir, identity, trustedKeys)
	if err != nil {
		return nil, err
	}
	return statesnapshots.PruneHotBalanceTracesWithProgress(db, dir, manifest)
}

func snapshotPruneSectionBloomsCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		return err
	}
	dir := snapshotDir(ctx, cfg.DataDir)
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
	result, err := pruneVerifiedHotSectionBlooms(rawdb.NewChainDB(db, ancientReader), dir, identity, trustedKeys)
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

func pruneVerifiedHotSectionBlooms(db *rawdb.ChainDB, dir string, identity statesnapshots.ChainIdentity, trustedKeys []ed25519.PublicKey) (*statesnapshots.PruneHotSectionBloomResult, error) {
	_, manifest, _, err := statesnapshots.VerifySignedSnapshotCatalogManifest(dir, identity, trustedKeys)
	if err != nil {
		return nil, err
	}
	return statesnapshots.PruneHotSectionBloomsWithProgress(db, dir, manifest)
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

func snapshotEventLogSpaceBenchmarkCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	inspection, err := statesnapshots.InspectEventLogSpace(dir, statesnapshots.EventLogSpaceInspectOptions{
		SampleSegments: ctx.Uint64("snapshot.event-log.sample-segments"),
		Context:        contextOrBackground(ctx),
	})
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(inspection)
}

func snapshotHistorySpaceBenchmarkCmd(ctx *cli.Context) error {
	const mib = uint64(1 << 20)
	sampleMiB := ctx.Uint64("snapshot.history.sample-mib")
	if sampleMiB > ^uint64(0)/mib {
		return errors.New("--snapshot.history.sample-mib is too large")
	}
	progressInterval := ctx.Duration("progress")
	if progressInterval < 0 {
		return errors.New("--progress must not be negative")
	}
	cfg := makeConfig(ctx)
	inspection, err := statesnapshots.InspectHistorySpace(snapshotDir(ctx, cfg.DataDir), statesnapshots.HistorySpaceInspectOptions{
		SampleSegments:       ctx.Uint64("snapshot.history.sample-segments"),
		SampleIndexEntries:   ctx.Uint64("snapshot.history.sample-index-entries"),
		SampleAccessorBlocks: ctx.Uint64("snapshot.history.sample-accessor-blocks"),
		SampleHistoryBytes:   sampleMiB * mib,
		ProgressInterval:     progressInterval,
		Progress: func(progress statesnapshots.HistorySpaceInspectProgress) {
			fmt.Fprintf(os.Stderr, "history-space benchmark phase=%s trios=%d/%d elapsed=%s path=%s\n",
				progress.Phase,
				progress.CompletedTrios,
				progress.TotalTrios,
				progress.Elapsed.Round(time.Millisecond),
				progress.HistoryPath,
			)
		},
		Context: contextOrBackground(ctx),
	})
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(inspection)
}

func snapshotMigrateHistoryV7Cmd(ctx *cli.Context) error {
	if !ctx.Bool("yes") {
		return errors.New("refusing to migrate history without --yes; stop gtron and rerun with explicit confirmation")
	}
	cfg := makeConfig(ctx)
	result, err := statesnapshots.MigrateHistoryV7(snapshotDir(ctx, cfg.DataDir), statesnapshots.HistoryV7MigrationOptions{
		Context:  contextOrBackground(ctx),
		MaxTrios: ctx.Uint64("max-trios"),
		OnProgress: func(progress statesnapshots.HistoryV7MigrationProgress) {
			fmt.Fprintf(os.Stderr, "history V7 migration trios=%d/%d migrated=%d range=[%d,%d] active=%s->%s elapsed=%s path=%s\n",
				progress.CompletedTrios,
				progress.TotalTrios,
				progress.MigratedTrios,
				progress.FromTxNum,
				progress.ToTxNum,
				formatIEC(progress.ActiveBytesBefore),
				formatIEC(progress.ActiveBytesAfter),
				progress.Elapsed.Round(time.Millisecond),
				progress.CurrentHistory,
			)
		},
	})
	if err != nil {
		return err
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	fmt.Printf("History V7 migration completed: trios=%d current=%d migrated=%d remaining=%d active=%s->%s retiredAdded=%s elapsed=%s\n",
		result.TotalTrios,
		result.AlreadyCurrent,
		result.MigratedTrios,
		result.RemainingTrios,
		formatIEC(result.ActiveBytesBefore),
		formatIEC(result.ActiveBytesAfter),
		formatIEC(result.RetiredBytesAdded),
		time.Duration(result.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond),
	)
	return nil
}

func snapshotMigrateEventLogsV4Cmd(ctx *cli.Context) error {
	if !ctx.IsSet("snapshot.from-block") {
		return errors.New("snapshot V4 migration requires --snapshot.from-block at an active event-log segment boundary")
	}
	cfg := makeConfig(ctx)
	result, err := statesnapshots.MigrateEventLogsV4(snapshotDir(ctx, cfg.DataDir), statesnapshots.EventLogV4MigrationOptions{
		FromBlock:  ctx.Uint64("snapshot.from-block"),
		ToBlock:    ctx.Uint64("snapshot.to-block"),
		ToBlockSet: ctx.IsSet("snapshot.to-block"),
		Merge:      ctx.Uint64("snapshot.event-log.merge"),
		Publish:    ctx.Bool("publish"),
	})
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}

// Full-source/state/digest/census verification is mandatory in the restore
// implementation. Do not repeat the same primitive's full scan in a callback.
func snapshotRestoreVerificationOptions(db ethdb.KeyValueStore) statesnapshots.RestoreVerifiedSnapshotOptions {
	return statesnapshots.RestoreVerifiedSnapshotOptions{}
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

func snapshotCompactEventLogsCmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	maxPasses := ctx.Int("max-passes")
	maxSourceMiB := ctx.Uint64("max-source-mib")
	targetVersion := uint32(ctx.Uint("snapshot.event-log.version"))
	if targetVersion == 0 {
		targetVersion = statesnapshots.EventLogSegmentV6Version
	}
	if targetVersion != statesnapshots.EventLogSegmentV6Version && targetVersion != statesnapshots.EventLogSegmentV7Version && targetVersion != statesnapshots.EventLogSegmentV8Version {
		return fmt.Errorf("--snapshot.event-log.version for compaction must be 6, 7, or 8, got %d", targetVersion)
	}
	compCfg := statesnapshots.EventLogCompactionConfig{
		TargetBlocks:           ctx.Uint64("target-blocks"),
		TargetVersion:          targetVersion,
		MaxSourceSegments:      ctx.Int("max-source-segments"),
		MaxSourceMainBytes:     maxSourceMiB << 20,
		RetainObsoleteSegments: ctx.Bool("retain-obsolete"),
		DryRun:                 ctx.Bool("dry-run"),
	}
	if !compCfg.DryRun {
		resolvedDir, _, lockedKV, lockedChainPath, unlock, err := acquireOfflineSnapshotMigrationLocksWithChainDB(ctx, dir, "offline event-log compaction")
		if err != nil {
			return err
		}
		dir = resolvedDir
		defer func() { retErr = errors.Join(retErr, unlock()) }()
		errOut := ctx.App.ErrWriter
		if errOut == nil {
			errOut = os.Stderr
		}
		verCache := statesnapshots.NewChainFreezerVerificationCache(resolvedDir)
		defer func() {
			if flushErr := verCache.Flush(); flushErr != nil {
				fmt.Fprintf(errOut, "warning: flush event-log verification cache: %v\n", flushErr)
			}
		}()
		compCfg.VerificationCache = verCache
		if targetVersion == statesnapshots.EventLogSegmentV8Version && !compCfg.RetainObsoleteSegments && lockedKV != nil {
			resolver, closeResolver, err := openOfflineEventLogTxHashResolver(lockedKV, lockedChainPath, resolvedDir, "offline event-log compaction")
			if err != nil {
				return err
			}
			defer func() { retErr = errors.Join(retErr, closeResolver()) }()
			compCfg.TxHashResolver = resolver
		}
	}
	var results []statesnapshots.EventLogCompactionResult
	for pass := 0; maxPasses <= 0 || pass < maxPasses; pass++ {
		res, err := statesnapshots.CompactEventLogsContext(contextOrBackground(ctx), dir, compCfg)
		if err != nil {
			return err
		}
		if !res.Compacted && !res.DryRun {
			if compCfg.MinFromBlockHint > 0 {
				compCfg.MinFromBlockHint = 0
				res, err = statesnapshots.CompactEventLogsContext(contextOrBackground(ctx), dir, compCfg)
				if err != nil {
					return err
				}
			}
			if !res.Compacted {
				break
			}
		}
		results = append(results, res)
		if res.DryRun {
			break
		}
		compCfg.MinFromBlockHint = res.FromBlock
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(results)
	}
	var totalBefore, totalAfter uint64
	var deletedFiles, retiredTrimmed int
	for _, r := range results {
		totalBefore += r.SourceMainBytes + r.SourceIndexBytes
		totalAfter += r.NewMainBytes + r.NewIndexBytes
		deletedFiles += r.DeletedFiles
		retiredTrimmed += r.RetiredTrimmed
	}
	fmt.Printf("Event-log compaction finished: batches=%d before=%s after=%s deletedFiles=%d retiredTrimmed=%d\n",
		len(results), formatIEC(totalBefore), formatIEC(totalAfter), deletedFiles, retiredTrimmed)
	return nil
}

func snapshotUpgradeEventLogsV8Cmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	maxSegments := ctx.Int("max-segments")
	if maxSegments < 0 {
		return fmt.Errorf("--max-segments must be >= 0, got %d", maxSegments)
	}
	dryRun := ctx.Bool("dry-run") || !ctx.Bool("yes")
	retainObsolete := ctx.Bool("retain-obsolete")
	out := ctx.App.Writer
	if out == nil {
		out = os.Stdout
	}
	errOut := ctx.App.ErrWriter
	if errOut == nil {
		errOut = os.Stderr
	}
	var txHashResolver statesnapshots.EventLogTxHashResolver
	var verCache *statesnapshots.ChainFreezerVerificationCache
	if !dryRun {
		resolvedDir, _, lockedKV, lockedChainPath, unlock, err := acquireOfflineSnapshotMigrationLocksWithChainDB(ctx, dir, "offline V8 event-log upgrade")
		if err != nil {
			return err
		}
		dir = resolvedDir
		defer func() { retErr = errors.Join(retErr, unlock()) }()
		verCache = statesnapshots.NewChainFreezerVerificationCache(resolvedDir)
		defer func() {
			if flushErr := verCache.Flush(); flushErr != nil {
				fmt.Fprintf(errOut, "warning: flush event-log verification cache: %v\n", flushErr)
			}
		}()
		if !retainObsolete && lockedKV != nil {
			resolver, closeResolver, err := openOfflineEventLogTxHashResolver(lockedKV, lockedChainPath, resolvedDir, "offline V8 event-log upgrade")
			if err != nil {
				return err
			}
			defer func() { retErr = errors.Join(retErr, closeResolver()) }()
			txHashResolver = resolver
		}
	}
	result, err := statesnapshots.UpgradeEventLogsV8Context(contextOrBackground(ctx), dir, statesnapshots.EventLogV8UpgradeOptions{
		Workers:           ctx.Int("workers"),
		DryRun:            dryRun,
		MaxSegments:       maxSegments,
		RetainObsolete:    retainObsolete,
		TxHashResolver:    txHashResolver,
		VerificationCache: verCache,
		Progress: func(p statesnapshots.EventLogV8UpgradeProgress) {
			fmt.Fprintf(errOut, "event-log V8 upgrade %d/%d upgraded=%d range=[%d,%d] v%d->v8 size=%s->%s elapsed=%s\n",
				p.Completed, p.TotalEligible, p.Upgraded, p.FromBlock, p.ToBlock, p.SourceVersion,
				formatIEC(p.BytesBefore), formatIEC(p.BytesAfter), p.Elapsed.Round(time.Millisecond))
		},
	})
	if err != nil {
		return err
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	if result.DryRun {
		fmt.Fprintf(out, "Event-log V8 upgrade plan (dry-run; pass --yes with gtron stopped to apply): segments=%d alreadyV8=%d eligible=%d eligibleBytes=%s\n",
			result.TotalSegments, result.AlreadyV8, result.EligibleSegments, formatIEC(result.BytesBefore))
		return nil
	}
	savedStr := formatIEC(0)
	if result.BytesSaved > 0 {
		savedStr = formatIEC(uint64(result.BytesSaved))
	}
	fmt.Fprintf(out, "Event-log V8 upgrade finished: segments=%d upgraded=%d remaining=%d batches=%d before=%s after=%s saved=%s deletedFiles=%d retiredTrimmed=%d elapsed=%s\n",
		result.TotalSegments, result.Upgraded, result.RemainingEligible, result.BatchesPublished,
		formatIEC(result.BytesBefore), formatIEC(result.BytesAfter), savedStr,
		result.DeletedFiles, result.RetiredTrimmed,
		time.Duration(result.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond))
	return nil
}

func snapshotUpgradeHistoryAccessorsV12Cmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	dryRun := !ctx.Bool("yes")
	if !dryRun {
		resolvedDir, unlock, err := acquireOfflineSnapshotMigrationLocks(ctx, dir, "offline V12 accessor upgrade")
		if err != nil {
			return err
		}
		dir = resolvedDir
		defer func() { retErr = errors.Join(retErr, unlock()) }()
	}
	out := ctx.App.Writer
	if out == nil {
		out = os.Stdout
	}
	errOut := ctx.App.ErrWriter
	if errOut == nil {
		errOut = os.Stderr
	}
	result, err := statesnapshots.UpgradeHistoryAccessorsV12Context(contextOrBackground(ctx), dir, statesnapshots.HistoryAccessorV12UpgradeOptions{
		DryRun:            dryRun,
		Workers:           ctx.Int("workers"),
		MaxSegments:       ctx.Uint64("max-segments"),
		MinSavingsPercent: ctx.Uint64("min-savings-percent"),
		RetainObsolete:    ctx.Bool("retain-obsolete"),
		OnProgress: func(p statesnapshots.HistoryAccessorV12UpgradeProgress) {
			if p.SkipReason != "" {
				fmt.Fprintf(errOut, "history V12 upgrade %d/%d skipped (%s) range=[%d,%d] v%d size=%s elapsed=%s\n",
					p.Completed, p.TotalEligible, p.SkipReason, p.FromTxNum, p.ToTxNum, p.SourceVersion,
					formatIEC(p.BytesBefore), p.Elapsed.Round(time.Millisecond))
				return
			}
			fmt.Fprintf(errOut, "history V12 upgrade %d/%d upgraded=%d range=[%d,%d] v%d->v12 size=%s->%s elapsed=%s\n",
				p.Completed, p.TotalEligible, p.Upgraded, p.FromTxNum, p.ToTxNum, p.SourceVersion,
				formatIEC(p.BytesBefore), formatIEC(p.BytesAfter), p.Elapsed.Round(time.Millisecond))
		},
	})
	if err != nil {
		return err
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	if result.DryRun {
		fmt.Fprintf(out, "History V12 accessor upgrade plan (dry-run; pass --yes with gtron stopped to apply): trios=%d alreadyV12=%d eligibleV9=%d eligibleV10=%d other=%d eligibleBytes=%s\n",
			result.TotalTrios, result.AlreadyV12, result.EligibleV9, result.EligibleV10, result.OtherTrios, formatIEC(result.BytesBefore))
		return nil
	}
	savedStr := formatIEC(0)
	if result.BytesSaved > 0 {
		savedStr = formatIEC(uint64(result.BytesSaved))
	}
	fmt.Fprintf(out, "History V12 accessor upgrade finished: trios=%d upgraded=%d skipped=%d remaining=%d before=%s after=%s saved=%s elapsed=%s\n",
		result.TotalTrios, result.Upgraded, result.Skipped, result.RemainingEligible,
		formatIEC(result.BytesBefore), formatIEC(result.BytesAfter), savedStr,
		time.Duration(result.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond))
	return nil
}

func snapshotUpgradeHistoryV7Cmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	dryRun := !ctx.Bool("yes")
	retainObsolete := ctx.Bool("retain-obsolete")
	out := ctx.App.Writer
	if out == nil {
		out = os.Stdout
	}
	errOut := ctx.App.ErrWriter
	if errOut == nil {
		errOut = os.Stderr
	}
	if !dryRun {
		resolvedDir, _, unlock, err := acquireOfflineSnapshotMigrationLocksChecked(ctx, dir, "offline V7 key-clustered history upgrade")
		if err != nil {
			return err
		}
		dir = resolvedDir
		defer func() { retErr = errors.Join(retErr, unlock()) }()
		if !retainObsolete {
			// NEW-01: Offline CLI cannot rule out an external staged node mounting
			// this snapshot directory via --history.staging.cold at epoch 0. Always
			// retain replaced files in manifest.Retired; online gtron GC safely
			// reclaims them after verifying staging bindings.
			retainObsolete = true
			fmt.Fprintf(errOut, "NOTE: offline V7 upgrade forcing --retain-obsolete for %q to preserve replaced files in manifest.Retired against potential external staging references\n", dir)
		}
	}
	etlBufBytes := 0
	if mib := ctx.Int(snapshotETLBufferMiBFlag.Name); mib > 0 {
		etlBufBytes = mib << 20
	}
	result, err := statesnapshots.UpgradeHistoryV7Context(contextOrBackground(ctx), dir, statesnapshots.HistoryV7UpgradeOptions{
		DryRun:            dryRun,
		Workers:           ctx.Int("workers"),
		MaxSegments:       ctx.Uint64("max-segments"),
		MinSavingsPercent: ctx.Uint64("min-savings-percent"),
		ETLBufferLimit:    etlBufBytes,
		RetainObsolete:    retainObsolete,
		OnProgress: func(p statesnapshots.HistoryV7UpgradeProgress) {
			if p.SkipReason != "" {
				fmt.Fprintf(errOut, "history V7 upgrade %d/%d skipped (%s) range=[%d,%d] size=%s elapsed=%s\n",
					p.Completed, p.TotalEligible, p.SkipReason, p.FromTxNum, p.ToTxNum,
					formatIEC(p.BytesBefore), p.Elapsed.Round(time.Millisecond))
				return
			}
			fmt.Fprintf(errOut, "history V7 upgrade %d/%d upgraded=%d range=[%d,%d] size=%s->%s elapsed=%s\n",
				p.Completed, p.TotalEligible, p.Upgraded, p.FromTxNum, p.ToTxNum,
				formatIEC(p.BytesBefore), formatIEC(p.BytesAfter), p.Elapsed.Round(time.Millisecond))
		},
	})
	if err != nil {
		return err
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	if result.DryRun {
		fmt.Fprintf(out, "History V7 key-clustered upgrade plan (dry-run; pass --yes with gtron stopped to apply): segments=%d alreadyV7=%d eligibleV6=%d other=%d eligibleBytes=%s (seg=%s acc=%s idx=%s)\n",
			result.TotalSegments, result.AlreadyV7, result.EligibleV6, result.OtherSegments,
			formatIEC(result.BytesBefore), formatIEC(result.SegBytesBefore), formatIEC(result.AccBytesBefore), formatIEC(result.IdxBytesBefore))
		return nil
	}
	savedStr := formatIEC(0)
	if result.BytesSaved > 0 {
		savedStr = formatIEC(uint64(result.BytesSaved))
	}
	fmt.Fprintf(out, "History V7 key-clustered upgrade finished: segments=%d upgraded=%d skipped=%d deferred=%d remaining=%d before=%s after=%s saved=%s elapsed=%s\n",
		result.TotalSegments, result.Upgraded, result.Skipped, result.Deferred, result.RemainingEligible,
		formatIEC(result.BytesBefore), formatIEC(result.BytesAfter), savedStr,
		time.Duration(result.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond))
	return nil
}

func acquireOfflineSnapshotMigrationLocks(ctx *cli.Context, dir, opName string) (resolvedDir string, unlock func() error, err error) {
	resolvedDir, _, unlock, err = acquireOfflineSnapshotMigrationLocksChecked(ctx, dir, opName)
	return resolvedDir, unlock, err
}

func acquireOfflineSnapshotMigrationLocksChecked(ctx *cli.Context, dir, opName string) (resolvedDir string, chainVerified bool, unlock func() error, err error) {
	resolvedDir, chainVerified, _, _, unlock, err = acquireOfflineSnapshotMigrationLocksWithChainDB(ctx, dir, opName)
	return resolvedDir, chainVerified, unlock, err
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
				db, dbErr := rawdb.NewPebbleDBReadOnly(logicalChainPath, 64, 128)
				if dbErr != nil {
					_ = release()
					return "", false, nil, "", nil, fmt.Errorf("%s requires an exclusive database lock (stop gtron first): %w", opName, dbErr)
				}
				closers = append(closers, db.Close)
				// NEW-01: Refuse offline snapshot mutation when durable history
				// staging metadata is present in chaindata. Offline commands do
				// not register a HistoryStagingManager, so mutating/deleting
				// segments here could violate durable staging cold retention.
				if _, staged, stErr := rawdb.ReadHistoryStagingIdentity(db); stErr != nil {
					_ = release()
					return "", false, nil, "", nil, fmt.Errorf("%s inspect history staging identity in %q: %w", opName, logicalChainPath, stErr)
				} else if staged {
					_ = release()
					return "", false, nil, "", nil, fmt.Errorf("%s refuses offline mutation of staged history inventory in %q (run online or complete staging migration first)", opName, logicalChainPath)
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

func snapshotPruneV12IndexesCmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	dryRun := !ctx.Bool("yes")
	if !dryRun {
		resolvedDir, unlock, err := acquireOfflineSnapshotMigrationLocks(ctx, dir, "offline V12 index prune")
		if err != nil {
			return err
		}
		dir = resolvedDir
		defer func() { retErr = errors.Join(retErr, unlock()) }()
	}
	out := ctx.App.Writer
	if out == nil {
		out = os.Stdout
	}
	errOut := ctx.App.ErrWriter
	if errOut == nil {
		errOut = os.Stderr
	}
	result, err := statesnapshots.PruneV12IndexesContext(contextOrBackground(ctx), dir, statesnapshots.HistoryV12IndexPruneOptions{
		DryRun:         dryRun,
		MaxSegments:    ctx.Uint64("max-segments"),
		RetainObsolete: ctx.Bool("retain-obsolete"),
		OnProgress: func(p statesnapshots.HistoryV12IndexPruneProgress) {
			if p.SkipReason != "" {
				fmt.Fprintf(errOut, "history V12 index prune %d/%d skipped (%s) range=[%d,%d] idx=%s elapsed=%s\n",
					p.Completed, p.TotalEligible, p.SkipReason, p.FromTxNum, p.ToTxNum, formatIEC(p.IndexBytes), p.Elapsed.Round(time.Millisecond))
				return
			}
			fmt.Fprintf(errOut, "history V12 index prune %d/%d pruned=%d range=[%d,%d] freed=%s reclaimable=%s elapsed=%s\n",
				p.Completed, p.TotalEligible, p.Pruned, p.FromTxNum, p.ToTxNum, formatIEC(p.IndexBytesFreed), formatIEC(p.IndexBytes), p.Elapsed.Round(time.Millisecond))
		},
	})
	if err != nil {
		return err
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	if result.DryRun {
		fmt.Fprintf(out, "History V12 index prune plan (dry-run; pass --yes with gtron stopped to apply): segments=%d alreadySelfIndexed=%d eligibleV12=%d other=%d reclaimableIdx=%s\n",
			result.TotalSegments, result.AlreadySelfIndexed, result.EligibleV12, result.OtherSegments, formatIEC(result.IndexBytesReclaimable))
		return nil
	}
	fmt.Fprintf(out, "History V12 index prune finished: segments=%d pruned=%d skipped=%d deferred=%d remaining=%d freed=%s reclaimable=%s elapsed=%s\n",
		result.TotalSegments, result.Pruned, result.Skipped, result.Deferred, result.RemainingEligible,
		formatIEC(result.IndexBytesFreed), formatIEC(result.IndexBytesReclaimable), time.Duration(result.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond))
	return nil
}

func snapshotRestoreV12IndexesCmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	dryRun := !ctx.Bool("yes")
	if !dryRun {
		resolvedDir, unlock, err := acquireOfflineSnapshotMigrationLocks(ctx, dir, "offline V12 index restore")
		if err != nil {
			return err
		}
		dir = resolvedDir
		defer func() { retErr = errors.Join(retErr, unlock()) }()
	}
	out := ctx.App.Writer
	if out == nil {
		out = os.Stdout
	}
	errOut := ctx.App.ErrWriter
	if errOut == nil {
		errOut = os.Stderr
	}
	result, err := statesnapshots.RestoreV12IndexesContext(contextOrBackground(ctx), dir, statesnapshots.HistoryV12IndexRestoreOptions{
		DryRun:         dryRun,
		MaxSegments:    ctx.Uint64("max-segments"),
		RetainObsolete: ctx.Bool("retain-obsolete"),
		OnProgress: func(p statesnapshots.HistoryV12IndexRestoreProgress) {
			if p.SkipReason != "" {
				fmt.Fprintf(errOut, "history V12 index restore %d/%d skipped (%s) range=[%d,%d] elapsed=%s\n",
					p.Completed, p.TotalEligible, p.SkipReason, p.FromTxNum, p.ToTxNum, p.Elapsed.Round(time.Millisecond))
				return
			}
			fmt.Fprintf(errOut, "history V12 index restore %d/%d restored=%d range=[%d,%d] idx=%s elapsed=%s\n",
				p.Completed, p.TotalEligible, p.Restored, p.FromTxNum, p.ToTxNum, formatIEC(p.IndexBytes), p.Elapsed.Round(time.Millisecond))
		},
	})
	if err != nil {
		return err
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	if result.DryRun {
		fmt.Fprintf(out, "History V12 index restore plan (dry-run; pass --yes with gtron stopped to apply): segments=%d alreadyIndexed=%d eligibleSelfIndexed=%d clusteredV7=%d other=%d\n",
			result.TotalSegments, result.AlreadyIndexed, result.EligibleSelfIndexed, result.ClusteredV7Segments, result.OtherSegments)
		if result.ClusteredV7Segments > 0 {
			fmt.Fprintf(out, "WARNING: %d key-clustered V7+V13 segments cannot be rolled back via restore-v12-indexes; rolling back to a pre-V7 binary requires full reverse transcoding of those pairs.\n",
				result.ClusteredV7Segments)
		}
		return nil
	}
	fmt.Fprintf(out, "History V12 index restore finished: segments=%d restored=%d skipped=%d deferred=%d remaining=%d clusteredV7=%d idxWritten=%s elapsed=%s\n",
		result.TotalSegments, result.Restored, result.Skipped, result.Deferred, result.RemainingEligible,
		result.ClusteredV7Segments, formatIEC(result.IndexBytesWritten), time.Duration(result.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond))
	if result.ClusteredV7Segments > 0 {
		fmt.Fprintf(out, "WARNING: %d key-clustered V7+V13 segments remain and require a V7-capable binary (full reverse transcoding is required before rolling back to a pre-V7 binary).\n",
			result.ClusteredV7Segments)
	}
	return nil
}

func parseRoutingUpgradeKinds(raw string) ([]statesnapshots.SegmentKind, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var kinds []statesnapshots.SegmentKind
	for _, part := range strings.Split(raw, ",") {
		switch strings.ToLower(strings.TrimSpace(part)) {
		case "":
			continue
		case "storage", string(statesnapshots.SegmentStorageHistoryRouting):
			kinds = append(kinds, statesnapshots.SegmentStorageHistoryRouting)
		case "aux-kv", "aux", string(statesnapshots.SegmentAuxiliaryKVHistoryRouting):
			kinds = append(kinds, statesnapshots.SegmentAuxiliaryKVHistoryRouting)
		case "account", string(statesnapshots.SegmentAccountHistoryRouting):
			kinds = append(kinds, statesnapshots.SegmentAccountHistoryRouting)
		default:
			return nil, fmt.Errorf("unsupported --kinds value %q (want storage, aux-kv, account)", part)
		}
	}
	return kinds, nil
}

func snapshotUpgradeRoutingV2Cmd(ctx *cli.Context) (retErr error) {
	cfg := makeConfig(ctx)
	dir := snapshotDir(ctx, cfg.DataDir)
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	kinds, err := parseRoutingUpgradeKinds(ctx.String("kinds"))
	if err != nil {
		return err
	}
	dryRun := !ctx.Bool("yes")
	if !dryRun {
		resolvedDir, unlock, err := acquireOfflineSnapshotMigrationLocks(ctx, dir, "offline routing V2 upgrade")
		if err != nil {
			return err
		}
		dir = resolvedDir
		defer func() { retErr = errors.Join(retErr, unlock()) }()
	}
	out := ctx.App.Writer
	if out == nil {
		out = os.Stdout
	}
	errOut := ctx.App.ErrWriter
	if errOut == nil {
		errOut = os.Stderr
	}
	result, err := statesnapshots.UpgradeRoutingV2Context(contextOrBackground(ctx), dir, statesnapshots.RoutingV2UpgradeOptions{
		DryRun:         dryRun,
		MaxShards:      ctx.Uint64("max-shards"),
		Kinds:          kinds,
		RetainObsolete: ctx.Bool("retain-obsolete"),
		OnProgress: func(p statesnapshots.RoutingV2UpgradeProgress) {
			if p.SkipReason != "" {
				fmt.Fprintf(errOut, "routing V2 upgrade %d/%d skipped (%s) kind=%s range=[%d,%d] size=%s elapsed=%s\n",
					p.Completed, p.TotalEligible, p.SkipReason, p.Kind, p.FromTxNum, p.ToTxNum, formatIEC(p.BytesBefore), p.Elapsed.Round(time.Millisecond))
				return
			}
			fmt.Fprintf(errOut, "routing V2 upgrade %d/%d upgraded=%d kind=%s range=[%d,%d] size=%s->%s elapsed=%s\n",
				p.Completed, p.TotalEligible, p.Upgraded, p.Kind, p.FromTxNum, p.ToTxNum,
				formatIEC(p.BytesBefore), formatIEC(p.BytesAfter), p.Elapsed.Round(time.Millisecond))
		},
	})
	if err != nil {
		return err
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	if result.DryRun {
		fmt.Fprintf(out, "History routing V2 upgrade plan (dry-run; pass --yes with gtron stopped to apply): shards=%d alreadyCompact=%d eligible=%d eligibleBytes=%s\n",
			result.TotalShards, result.AlreadyCompact, result.EligibleShards, formatIEC(result.BytesBefore))
		return nil
	}
	saved := uint64(0)
	if result.BytesSaved > 0 {
		saved = uint64(result.BytesSaved)
	}
	fmt.Fprintf(out, "History routing V2 upgrade finished: shards=%d upgraded=%d skipped=%d remaining=%d before=%s after=%s saved=%s elapsed=%s\n",
		result.TotalShards, result.Upgraded, result.Skipped, result.RemainingEligible,
		formatIEC(result.BytesBefore), formatIEC(result.BytesAfter), formatIEC(saved),
		time.Duration(result.ElapsedSeconds*float64(time.Second)).Round(time.Millisecond))
	return nil
}

func snapshotEventLogBuildVersion(ctx *cli.Context) (uint32, error) {
	version := uint32(ctx.Uint("snapshot.event-log.version"))
	if version != statesnapshots.EventLogSegmentVersion && version != statesnapshots.EventLogSegmentV4Version && version != statesnapshots.EventLogSegmentV5Version && version != statesnapshots.EventLogSegmentV6Version && version != statesnapshots.EventLogSegmentV7Version && version != statesnapshots.EventLogSegmentV8Version {
		return 0, fmt.Errorf("--snapshot.event-log.version must be 2, 4, 5, 6, 7, or 8, got %d", version)
	}
	return version, nil
}

func snapshotDir(ctx *cli.Context, dataDir string) string {
	if dir := strings.TrimSpace(ctx.String("snapshot.dir")); dir != "" {
		return dir
	}
	return stateSnapshotsDir(dataDir)
}

func snapshotRemoteURL(ctx *cli.Context) (string, error) {
	url := strings.TrimSpace(ctx.String("snapshot.url"))
	if url == "" {
		return "", errors.New("snapshot fetch requires --snapshot.url or GTRON_SNAPSHOT_URL")
	}
	return url, nil
}

func snapshotBootstrapPreflightRestoreTarget(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := makeGenesis(ctx)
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
	lockPath := filepath.Join(filepath.Clean(resolvedSnapDir), ".history-reference-migration.lock")
	if lockInfo, statErr := os.Lstat(lockPath); statErr == nil && !lockInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("refusing non-regular snapshot writer lock file %q", lockPath)
	} else if statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("inspect snapshot writer lock file %q: %w", lockPath, statErr)
	}
	snapLock := flock.New(lockPath)
	locked, lockErr := snapLock.TryLock()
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

func resetSnapshotFetchDir(dir string) error {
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
		if err := os.RemoveAll(clean); err != nil {
			return fmt.Errorf("reset snapshot directory %s: %w", clean, err)
		}
		return nil
	}
	entries, err := os.ReadDir(clean)
	if err != nil {
		return fmt.Errorf("read snapshot directory %s: %w", clean, err)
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
	if !ctx.Bool("dev") {
		return genesis, nil
	}
	key, err := parseWitnessKey(ctx)
	if err != nil {
		return nil, fmt.Errorf("dev snapshot command requires --witness.key: %w", err)
	}
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	return makeDevGenesis(witnessAddr, ctx.Bool("dev.full-features"), ctx.Int64("dev.maintenance-interval")), nil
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
	store := newFreezerStore(fz)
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
