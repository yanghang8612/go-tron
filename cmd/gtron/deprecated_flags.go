package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
)

// Deprecated / transition flags retained as Hidden: true so existing production
// systemd drop-ins (e.g. zz-memory-budget-20260918.conf) continue to start
// cleanly until operator unit files are consolidated to the minimal v1.0 CLI.
// All defaults below reflect the locked v1.0 production baseline.
var (
	historyEnabledFlag = &cli.BoolFlag{
		Name:   "history.enabled",
		Usage:  "Deprecated: history capture is enabled by default; use --prune.mode=minimal for lightweight nodes",
		Hidden: true,
	}
	historyBlockDedupFlag = &cli.BoolFlag{
		Name:   "history.block-dedup",
		Usage:  "Deprecated: hot history block deduplication is enabled by default in v1.0",
		Value:  true,
		Hidden: true,
	}
	historyCrossBlockDedupFlag = &cli.BoolFlag{
		Name:   "history.cross-block-dedup",
		Usage:  "Deprecated: archive-mode hot history cross-block shared chunks are enabled by default in v1.0 (disabled outside archive mode)",
		Value:  true,
		Hidden: true,
	}
	historyCompressionFormatFlag = &cli.StringFlag{
		Name:    "history.compression-format",
		Value:   "auto",
		EnvVars: []string{"GTRON_HISTORY_COMPRESSION_FORMAT"},
		Usage:   "Deprecated: cold history compression format is automatically managed in v1.0",
		Hidden:  true,
	}
	historyCatchupModeFlag = &cli.StringFlag{
		Name:   "history.catchup-mode",
		Value:  string(snapshots.HistoryCatchupThroughput),
		Usage:  "Deprecated: history maintenance scheduling defaults to throughput in v1.0",
		Hidden: true,
	}
	historyReferenceContainerFlag = &cli.BoolFlag{
		Name:   "history.reference-container",
		Value:  false,
		Usage:  "Deprecated: removed in v1.0 (only false is accepted for existing unit compatibility)",
		Hidden: true,
	}
	historySharedReadWorkersFlag = &cli.IntFlag{
		Name:   "history.shared-read-workers",
		Value:  0,
		Usage:  "Deprecated: maximum history shared-pack read workers (0 serial, 2, 4 or 8)",
		Hidden: true,
	}
	historySharedChunkCacheFlag = &cli.BoolFlag{
		Name:   "history.shared-chunk-cache",
		Value:  true,
		Usage:  "Deprecated: authenticated shared-chunk cache is enabled by default in v1.0",
		Hidden: true,
	}
	snapshotCompactEventLogsFlag = &cli.BoolFlag{
		Name:    "snapshot.compact-event-logs",
		Usage:   "Deprecated: background event-log compaction is enabled by default in v1.0",
		Value:   true,
		EnvVars: []string{"GTRON_SNAPSHOT_COMPACT_EVENT_LOGS"},
		Hidden:  true,
	}
	snapshotEventLogVersionFlag = &cli.UintFlag{
		Name:    "snapshot.event-log.version",
		Usage:   "Deprecated: cold event-log format is locked to V8 in v1.0 (only 8 is accepted)",
		Value:   snapshots.EventLogSegmentV8Version,
		EnvVars: []string{"GTRON_SNAPSHOT_EVENT_LOG_VERSION"},
		Hidden:  true,
	}
	execParallelTransfersFlag = &cli.BoolFlag{
		Name:    "exec.parallel-transfers",
		Usage:   "Removed in v1.0: speculative/parallel execution is permanently disabled (only false is accepted for transition compatibility)",
		Value:   false,
		EnvVars: []string{"GTRON_EXEC_PARALLEL_TRANSFERS"},
		Hidden:  true,
	}
	execParallelVMFlag = &cli.BoolFlag{
		Name:    "exec.parallel-vm",
		Usage:   "Removed in v1.0: speculative/parallel VM execution is permanently disabled (only false is accepted for transition compatibility)",
		Value:   false,
		EnvVars: []string{"GTRON_EXEC_PARALLEL_VM"},
		Hidden:  true,
	}
	execShadowSampleFlag = &cli.BoolFlag{
		Name:    "exec.shadow-sample",
		Usage:   "Removed in v1.0: shadow execution sampling is permanently disabled (only false is accepted for transition compatibility)",
		Value:   false,
		EnvVars: []string{"GTRON_EXEC_SHADOW_SAMPLE"},
		Hidden:  true,
	}
	syncAsyncCommitFlag = &cli.BoolFlag{
		Name:   "sync.async-commit",
		Usage:  "Deprecated: pipelined async commit is enabled by default in v1.0",
		Value:  true,
		Hidden: true,
	}
	syncImportBatchFlag = &cli.IntFlag{
		Name:    "sync.import-batch",
		Usage:   "Maximum staged block bodies imported per local sync pass (1-1024; wire fetch batch stays 100)",
		Value:   64,
		EnvVars: []string{"GTRON_SYNC_IMPORT_BATCH"},
		Hidden:  true,
	}
	stateTrieCacheFlag = &cli.IntFlag{
		Name:   "state.trie.cache",
		Usage:  "Hash-trie clean-node cache size in MiB (-1 auto from --db.cache, 0 disables)",
		Value:  -1,
		Hidden: true,
	}
	stateLatestCacheFlag = &cli.IntFlag{
		Name:   "state.latest.cache",
		Usage:  "Flat latest state/SLOAD read cache size in MiB (0 disables)",
		Value:  128,
		Hidden: true,
	}
)

func validateDeprecatedEventLogVersionFlag(ctx *cli.Context) error {
	if ctx == nil || !ctx.IsSet(snapshotEventLogVersionFlag.Name) {
		return nil
	}
	if ver := ctx.Uint(snapshotEventLogVersionFlag.Name); ver != snapshots.EventLogSegmentV8Version {
		return fmt.Errorf("--%s=%d is no longer supported in v1.0 (cold event logs are locked to V8; use archive/pre-v1-legacy-cleanup to upgrade or omit this flag)", snapshotEventLogVersionFlag.Name, ver)
	}
	return nil
}

// effectiveCrossBlockDedupEnabled restricts cross-block shared chunk writes to
// archive mode, which is the only mode whose pruner runs HistorySharedChunkGC.
// Outside archive mode, explicit =true is downgraded with a warning while v3
// shared-chunk readers remain unconditionally enabled.
func effectiveCrossBlockDedupEnabled(ctx *cli.Context, chainConfig *params.ChainConfig, logger log.Module) bool {
	if ctx == nil || chainConfig == nil || !chainConfig.HistoryEnabled {
		return false
	}
	want := ctx.Bool(historyCrossBlockDedupFlag.Name)
	if !want {
		return false
	}
	if chainConfig.EffectiveHistoryMode() != params.HistoryModeArchive {
		if ctx.IsSet(historyCrossBlockDedupFlag.Name) {
			logger.Warn("Disabling --history.cross-block-dedup writes outside archive mode (shared chunk GC requires archive mode; existing shared chunks remain readable)",
				"mode", chainConfig.EffectiveHistoryMode())
		}
		return false
	}
	return true
}

// validateRetiredMaintenanceHoldEnv rejects retired pre-v1.0 environment holds
// before opening databases so an upgraded unit carrying an explicit safety hold
// never silently resumes background cold publication or pruning.
func validateRetiredMaintenanceHoldEnv() error {
	if raw, ok := os.LookupEnv("GTRON_HISTORY_ROLLOUT_READERS_ONLY"); ok {
		trimmed := strings.TrimSpace(raw)
		if trimmed != "" {
			enabled, err := strconv.ParseBool(trimmed)
			if err != nil {
				return fmt.Errorf("invalid GTRON_HISTORY_ROLLOUT_READERS_ONLY=%q (removed in v1.0; unset it to run normal maintenance): %w", raw, err)
			}
			if enabled {
				return fmt.Errorf("GTRON_HISTORY_ROLLOUT_READERS_ONLY=%q is no longer supported in v1.0; remove this maintenance hold before upgrading or stay on archive/pre-v1-legacy-cleanup", raw)
			}
		}
	}
	for _, envName := range []string{
		"GTRON_POSTING_PRUNE",
		"GTRON_HISTORY_RANGE_PRUNE",
		"GTRON_HISTORY_RANGE_QUEUE",
	} {
		raw, ok := os.LookupEnv(envName)
		if !ok {
			continue
		}
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || trimmed == "1" {
			continue
		}
		if trimmed == "0" {
			return fmt.Errorf("%s=0 is no longer supported in v1.0 (history pruning/range maintenance is locked on when history is enabled); unset it before upgrading or stay on archive/pre-v1-legacy-cleanup", envName)
		}
		return fmt.Errorf("invalid %s=%q (removed in v1.0; unset it or set 1)", envName, raw)
	}
	return nil
}

// validateAndWarnDeprecatedFlags rejects removed opt-in combinations and emits
// a single concise warning when retired flags are still supplied on ExecStart.
func validateAndWarnDeprecatedFlags(ctx *cli.Context, logger log.Module) error {
	if ctx == nil {
		return nil
	}
	if err := validateRetiredMaintenanceHoldEnv(); err != nil {
		return err
	}
	if ctx.Bool(historyReferenceContainerFlag.Name) {
		return fmt.Errorf("--%s=true is no longer supported in v1.0; omit this flag", historyReferenceContainerFlag.Name)
	}
	if format := ctx.String(historyCompressionFormatFlag.Name); format != "" && format != "auto" && format != "7" {
		return fmt.Errorf("--%s=%q is no longer supported in v1.0 (only key-clustered V7+V13 is written; omit this flag)", historyCompressionFormatFlag.Name, format)
	}
	if err := validateDeprecatedEventLogVersionFlag(ctx); err != nil {
		return err
	}
	for _, flag := range []*cli.BoolFlag{
		execParallelTransfersFlag,
		execParallelVMFlag,
		execShadowSampleFlag,
	} {
		if ctx.Bool(flag.Name) {
			return fmt.Errorf("--%s=true is permanently removed in v1.0 (deterministic serial execution only); omit this flag or set =false", flag.Name)
		}
	}
	var passed []string
	for _, name := range []string{
		historyEnabledFlag.Name,
		historyReferenceContainerFlag.Name,
		historyBlockDedupFlag.Name,
		historyCrossBlockDedupFlag.Name,
		historySharedChunkCacheFlag.Name,
		historySharedReadWorkersFlag.Name,
		historyCompressionFormatFlag.Name,
		historyCatchupModeFlag.Name,
		snapshotCompactEventLogsFlag.Name,
		snapshotEventLogVersionFlag.Name,
		syncAsyncCommitFlag.Name,
		execParallelTransfersFlag.Name,
		execParallelVMFlag.Name,
		execShadowSampleFlag.Name,
	} {
		if ctx.IsSet(name) {
			passed = append(passed, "--"+name)
		}
	}
	if len(passed) > 0 {
		logger.Warn("Deprecated flags passed (retained for v1.0 transition compatibility; keep explicit --history.cross-block-dedup on shared-reader-guarded units)", "flags", passed)
	}
	return nil
}
