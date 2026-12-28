package main

import (
	"strings"
	"testing"
)

// TestGreenfieldProductionExecStartFlagsAccepted pins the clean greenfield
// systemd ExecStart flags (and greenfield hidden maintenance/backpressure
// overrides) so automated deploys never fail with "flag provided but not defined".
func TestGreenfieldProductionExecStartFlagsAccepted(t *testing.T) {
	ctx := storedReplayTestContext(t,
		"--datadir", "/data/gtron/main/datadir",
		"--prune.mode", "archive",
		"--index.call-traces",
		"--sync.async-commit",
		"--sync.import-batch", "64",
		"--maintenance.memory-budget-mib", "3072",
		"--maintenance.cpu-workers", "10",
		"--backpressure.journal-high-mib", "6144",
		"--backpressure.chain-epochs-high", "2",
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
		"--db.cache", "8192",
		"--db.handles", "8192",
		"--state.trie.cache", "128",
		"--log.file", "/data/gtron/main/gtron.log",
		"--log.file.format", "json",
		"--state.latest.cache", "128",
	)
	if err := validateAndWarnDeprecatedFlags(ctx, nodeLog); err != nil {
		t.Fatalf("greenfield ExecStart flags rejected: %v", err)
	}
}

func TestRetiredCrossBlockDedupRejectsTrueAndAcceptsFalse(t *testing.T) {
	for _, arg := range []string{"--history.cross-block-dedup", "--history.cross-block-dedup=true"} {
		t.Run(arg, func(t *testing.T) {
			ctx := storedReplayTestContext(t, arg)
			err := validateAndWarnDeprecatedFlags(ctx, nodeLog)
			if err == nil || !strings.Contains(err.Error(), "permanently retired") {
				t.Fatalf("expected fail-closed error for %s, got %v", arg, err)
			}
		})
	}
	okCtx := storedReplayTestContext(t, "--history.cross-block-dedup=false")
	if err := validateAndWarnDeprecatedFlags(okCtx, nodeLog); err != nil {
		t.Fatalf("--history.cross-block-dedup=false rejected: %v", err)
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

func TestV1AuditF11_DeprecatedExecFlagBridges(t *testing.T) {
	// Safe transition values are accepted.
	okCtx := storedReplayTestContext(t,
		"--exec.parallel-transfers=false",
		"--exec.parallel-vm=false",
		"--exec.shadow-sample=false",
	)
	if err := validateAndWarnDeprecatedFlags(okCtx, nodeLog); err != nil {
		t.Fatalf("safe deprecated flag values rejected: %v", err)
	}

	// Unsupported/removed opt-in values MUST fail closed.
	for _, bad := range []string{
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
}
