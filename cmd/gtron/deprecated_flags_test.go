package main

import (
	"context"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/params"
)

// TestMainnetLiveExecStartFlagsRemainAccepted pins every CLI flag passed by
// a production mainnet systemd drop-in (e.g. zz-memory-budget-20260918.conf)
// so automated deploy timers never fail startup with "flag provided but not defined".
func TestMainnetLiveExecStartFlagsRemainAccepted(t *testing.T) {
	ctx := storedReplayTestContext(t,
		"--history.reference-container=false",
		"--history.shared-read-workers=0",
		"--history.shared-chunk-cache=true",
		"--history.cross-block-dedup=true",
		"--datadir", "/data/gtron/main/datadir",
		"--prune.mode", "snap",
		"--history.enabled=true",
		"--history.block-dedup=true",
		"--history.compression-format=auto",
		"--history.catchup-mode=throughput",
		"--sync.async-commit",
		"--sync.import-batch", "64",
		"--p2p.port", "18890",
		"--discover.port", "18890",
		"--external.ip", "203.0.113.10",
		"--http.port", "8090",
		"--jsonrpc.port", "8545",
		"--grpc.port", "50051",
		"--pprof.port", "6062",
		"--pprof.addr", "127.0.0.1",
		"--metrics",
		"--metrics.addr", "127.0.0.1",
		"--metrics.port", "6071",
		"--maxpeers", "30",
		"--db.cache", "12288",
		"--db.handles", "8192",
		"--state.trie.cache", "128",
		"--log.file", "/data/gtron/main/gtron.log",
		"--log.file.format", "terminal",
		"--state.latest.cache", "128",
		"--snapshot.compact-event-logs",
	)
	if err := validateAndWarnDeprecatedFlags(ctx, nodeLog); err != nil {
		t.Fatalf("live mainnet ExecStart flags rejected: %v", err)
	}
}

func TestDeprecatedHistoryReferenceContainerRejectsTrue(t *testing.T) {
	ctx := storedReplayTestContext(t, "--history.reference-container=true")
	err := validateAndWarnDeprecatedFlags(ctx, nodeLog)
	if err == nil || !strings.Contains(err.Error(), "no longer supported") {
		t.Fatalf("expected fail-closed error for --history.reference-container=true, got %v", err)
	}
}

func TestV1AuditF03_CrossBlockDedupRestrictedToSnapMode(t *testing.T) {
	modes := []struct {
		mode    string
		wantDef bool
		wantOn  bool
	}{
		{params.HistoryModeSnap, true, true},
		{params.HistoryModeArchive, false, false},
		{params.HistoryModeFull, false, false},
		{params.HistoryModeMinimal, false, false},
		{params.HistoryModeBlocks, false, false},
	}
	for _, tc := range modes {
		t.Run(tc.mode+"/default", func(t *testing.T) {
			ctx := storedReplayTestContext(t, "--prune.mode", tc.mode)
			cfg := &params.ChainConfig{}
			if err := applyHistoryConfig(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			if got := effectiveCrossBlockDedupEnabled(ctx, cfg, nodeLog); got != tc.wantDef {
				t.Fatalf("mode=%s default crossDedup = %v, want %v", tc.mode, got, tc.wantDef)
			}
		})
		t.Run(tc.mode+"/explicit_true", func(t *testing.T) {
			ctx := storedReplayTestContext(t, "--prune.mode", tc.mode, "--history.cross-block-dedup=true")
			cfg := &params.ChainConfig{}
			if err := applyHistoryConfig(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			if got := effectiveCrossBlockDedupEnabled(ctx, cfg, nodeLog); got != tc.wantOn {
				t.Fatalf("mode=%s explicit=true crossDedup = %v, want %v", tc.mode, got, tc.wantOn)
			}
		})
		t.Run(tc.mode+"/explicit_false", func(t *testing.T) {
			ctx := storedReplayTestContext(t, "--prune.mode", tc.mode, "--history.cross-block-dedup=false")
			cfg := &params.ChainConfig{}
			if err := applyHistoryConfig(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			if got := effectiveCrossBlockDedupEnabled(ctx, cfg, nodeLog); got {
				t.Fatalf("mode=%s explicit=false crossDedup = true, want false", tc.mode)
			}
		})
	}
}

func TestV1AuditF09_RetiredMaintenanceHoldEnvRejected(t *testing.T) {
	rejectCases := []struct {
		env, val string
	}{
		{"GTRON_HISTORY_ROLLOUT_READERS_ONLY", "1"},
		{"GTRON_HISTORY_ROLLOUT_READERS_ONLY", "true"},
		{"GTRON_HISTORY_ROLLOUT_READERS_ONLY", "bogus"},
		{"GTRON_POSTING_PRUNE", "0"},
		{"GTRON_POSTING_PRUNE", "bogus"},
		{"GTRON_HISTORY_RANGE_PRUNE", "0"},
		{"GTRON_HISTORY_RANGE_QUEUE", "0"},
	}
	for _, tc := range rejectCases {
		t.Run("reject_"+tc.env+"="+tc.val, func(t *testing.T) {
			t.Setenv(tc.env, tc.val)
			ctx := storedReplayTestContext(t)
			if err := validateAndWarnDeprecatedFlags(ctx, nodeLog); err == nil {
				t.Fatalf("expected %s=%q to fail closed", tc.env, tc.val)
			}
		})
	}
	acceptCases := []struct {
		env, val string
	}{
		{"GTRON_HISTORY_ROLLOUT_READERS_ONLY", "0"},
		{"GTRON_HISTORY_ROLLOUT_READERS_ONLY", "false"},
		{"GTRON_POSTING_PRUNE", "1"},
		{"GTRON_HISTORY_RANGE_PRUNE", "1"},
		{"GTRON_HISTORY_RANGE_QUEUE", "1"},
	}
	for _, tc := range acceptCases {
		t.Run("accept_"+tc.env+"="+tc.val, func(t *testing.T) {
			t.Setenv(tc.env, tc.val)
			ctx := storedReplayTestContext(t)
			if err := validateAndWarnDeprecatedFlags(ctx, nodeLog); err != nil {
				t.Fatalf("expected %s=%q accepted, got %v", tc.env, tc.val, err)
			}
		})
	}
}

func TestV1AuditF10_ExplicitCompressionCLIOverridesStaleEnvInColdBuild(t *testing.T) {
	origVal := historyCompressionFormatFlag.Value
	t.Cleanup(func() { historyCompressionFormatFlag.Value = origVal })
	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "3")
	ctx := storedReplayTestContext(t, "--history.compression-format=auto")
	if err := validateAndWarnDeprecatedFlags(ctx, nodeLog); err != nil {
		t.Fatalf("explicit CLI auto failed validation despite overriding stale env: %v", err)
	}
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	if err := rawdb.WriteStateTxRange(db, 1, common.Hash{1}, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, []*rawdb.StateDomainChange{{
		BlockNum: 1, Seq: 1, TxNum: 1, BlockHash: common.Hash{1},
		FlatDomain: rawdb.StateFlatDomainKVLatest, Domain: kvdomains.SystemDynamicProperty,
		Key: []byte("k"), PrevExists: true, Prev: []byte("v"),
	}}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	refs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDBByBlockRangeReadContext(
		context.Background(), db, dir, 1, 1, 1, 1, "history/state-domain-change-1-1.seg", statesnapshots.HistoryReadOptions{},
	)
	if err != nil || len(refs) != 2 {
		t.Fatalf("cold build failed under stale GTRON_HISTORY_COMPRESSION_FORMAT=3: refs=%d err=%v", len(refs), err)
	}
}

func TestV1AuditF11_DeprecatedEventLogAndExecFlagBridges(t *testing.T) {
	// Safe transition values are accepted.
	okCtx := storedReplayTestContext(t,
		"--snapshot.event-log.version=8",
		"--exec.parallel-transfers=false",
		"--exec.parallel-vm=false",
		"--exec.shadow-sample=false",
	)
	if err := validateAndWarnDeprecatedFlags(okCtx, nodeLog); err != nil {
		t.Fatalf("safe deprecated flag values rejected: %v", err)
	}

	// Unsupported/removed opt-in values MUST fail closed.
	for _, bad := range []string{
		"--snapshot.event-log.version=0",
		"--snapshot.event-log.version=7",
		"--exec.parallel-transfers",
		"--exec.parallel-transfers=true",
		"--exec.parallel-vm=true",
		"--exec.shadow-sample=true",
	} {
		t.Run(bad, func(t *testing.T) {
			ctx := storedReplayTestContext(t, bad)
			if err := validateAndWarnDeprecatedFlags(ctx, nodeLog); err == nil {
				t.Fatalf("expected %s to fail closed", bad)
			}
		})
	}

	// Environment variable overrides for --snapshot.event-log.version must also
	// fail closed on retired versions (including 0) and accept 8.
	for _, tc := range []struct {
		val     string
		wantErr bool
	}{
		{val: "8", wantErr: false},
		{val: "7", wantErr: true},
		{val: "0", wantErr: true},
	} {
		t.Run("env_GTRON_SNAPSHOT_EVENT_LOG_VERSION="+tc.val, func(t *testing.T) {
			origVal := snapshotEventLogVersionFlag.Value
			origSet := snapshotEventLogVersionFlag.HasBeenSet
			t.Cleanup(func() {
				snapshotEventLogVersionFlag.Value = origVal
				snapshotEventLogVersionFlag.HasBeenSet = origSet
			})
			t.Setenv("GTRON_SNAPSHOT_EVENT_LOG_VERSION", tc.val)
			ctx := storedReplayTestContext(t)
			err := validateAndWarnDeprecatedFlags(ctx, nodeLog)
			if tc.wantErr && err == nil {
				t.Fatalf("expected GTRON_SNAPSHOT_EVENT_LOG_VERSION=%s to fail closed", tc.val)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("expected GTRON_SNAPSHOT_EVENT_LOG_VERSION=%s accepted, got %v", tc.val, err)
			}
		})
	}
}
