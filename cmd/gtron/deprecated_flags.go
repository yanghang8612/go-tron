package main

import (
	"fmt"

	"github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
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
		Usage:  "Deprecated: hot history cross-block shared chunks are enabled by default in v1.0",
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

// validateAndWarnDeprecatedFlags rejects removed opt-in combinations and emits
// a single concise warning when retired flags are still supplied on ExecStart.
func validateAndWarnDeprecatedFlags(ctx *cli.Context, logger log.Module) error {
	if ctx == nil {
		return nil
	}
	if ctx.Bool(historyReferenceContainerFlag.Name) {
		return fmt.Errorf("--%s=true is no longer supported in v1.0; omit this flag", historyReferenceContainerFlag.Name)
	}
	if format := ctx.String(historyCompressionFormatFlag.Name); format != "" && format != "auto" && format != "7" {
		return fmt.Errorf("--%s=%q is no longer supported in v1.0 (only key-clustered V7+V13 is written; omit this flag)", historyCompressionFormatFlag.Name, format)
	}
	var passed []string
	for _, name := range []string{
		historyReferenceContainerFlag.Name,
		historyBlockDedupFlag.Name,
		historyCrossBlockDedupFlag.Name,
		historySharedChunkCacheFlag.Name,
		historySharedReadWorkersFlag.Name,
		historyCompressionFormatFlag.Name,
		historyCatchupModeFlag.Name,
		snapshotCompactEventLogsFlag.Name,
	} {
		if ctx.IsSet(name) {
			passed = append(passed, "--"+name)
		}
	}
	if len(passed) > 0 {
		logger.Warn("Deprecated storage flags passed (now built-in v1.0 defaults; safe to remove from unit files)", "flags", passed)
	}
	return nil
}
