package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/tronprotocol/go-tron/common/log"
	"github.com/urfave/cli/v2"
)

// Hidden transition/internal flags and fail-closed guards for permanently
// removed pre-greenfield execution and history/ Pebble options.
var (
	historyEnabledFlag = &cli.BoolFlag{
		Name:   "history.enabled",
		Usage:  "Deprecated: history capture is enabled by default; use --prune.mode=minimal for lightweight nodes",
		Hidden: true,
	}
	historyBlockDedupFlag = &cli.BoolFlag{
		Name:   "history.block-dedup",
		Usage:  "Deprecated: retired in greenfield archive-journal layout (ignored with warning for systemd unit compatibility)",
		Value:  true,
		Hidden: true,
	}
	historyCrossBlockDedupFlag = &cli.BoolFlag{
		Name:   "history.cross-block-dedup",
		Usage:  "Deprecated: retired in greenfield archive-journal layout (ignored with warning for systemd drop-in compatibility; legacy history/ dirs still fail closed)",
		Value:  false,
		Hidden: true,
	}
	historyCompressionFormatFlag = &cli.StringFlag{
		Name:    "history.compression-format",
		Value:   "auto",
		EnvVars: []string{"GTRON_HISTORY_COMPRESSION_FORMAT"},
		Usage:   "Deprecated: cold history format is locked to key-clustered V7+V13 in v1.0",
		Hidden:  true,
	}
	historyCatchupModeFlag = &cli.StringFlag{
		Name:   "history.catchup-mode",
		Value:  "throughput",
		Usage:  "Deprecated: history maintenance scheduling is managed by ResourceScheduler in greenfield v1.0",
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
		Usage:  "Deprecated: retired in greenfield archive-journal layout (ignored with warning)",
		Hidden: true,
	}
	historySharedChunkCacheFlag = &cli.BoolFlag{
		Name:   "history.shared-chunk-cache",
		Value:  true,
		Usage:  "Deprecated: retired in greenfield archive-journal layout (ignored with warning)",
		Hidden: true,
	}
	snapshotCompactEventLogsFlag = &cli.BoolFlag{
		Name:    "snapshot.compact-event-logs",
		Usage:   "Deprecated: cold event-log epochs are streamed directly in single-pass V8+V3",
		Value:   true,
		EnvVars: []string{"GTRON_SNAPSHOT_COMPACT_EVENT_LOGS"},
		Hidden:  true,
	}
	snapshotEventLogVersionFlag = &cli.UintFlag{
		Name:    "snapshot.event-log.version",
		Usage:   "Deprecated: cold event-log format is locked to V8 in v1.0 (only 8 is accepted)",
		Value:   8,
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
			return fmt.Errorf("%s=0 is no longer supported in v1.0 (history maintenance is locked on when history is enabled); unset it before upgrading or stay on archive/pre-v1-legacy-cleanup", envName)
		}
		return fmt.Errorf("invalid %s=%q (removed in v1.0; unset it or set 1)", envName, raw)
	}
	return nil
}

// validateAndWarnDeprecatedFlags rejects retired opt-in combinations and emits
// a single concise warning when deprecated transition flags are still passed.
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
	if ctx.IsSet(snapshotEventLogVersionFlag.Name) {
		if ver := ctx.Uint(snapshotEventLogVersionFlag.Name); ver != 8 {
			return fmt.Errorf("--%s=%d is no longer supported in v1.0 (cold event logs are locked to V8; omit this flag)", snapshotEventLogVersionFlag.Name, ver)
		}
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
		historyBlockDedupFlag.Name,
		historyCrossBlockDedupFlag.Name,
		historyCompressionFormatFlag.Name,
		historyCatchupModeFlag.Name,
		historyReferenceContainerFlag.Name,
		historySharedReadWorkersFlag.Name,
		historySharedChunkCacheFlag.Name,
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
		logger.Warn("Deprecated flags passed (omit retired flags from systemd unit files)", "flags", passed)
	}
	return nil
}
