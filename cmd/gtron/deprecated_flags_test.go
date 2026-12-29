package main

import (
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

func TestTransitionHistoryDropInFlagsWarnAndAcceptSafeValues(t *testing.T) {
	// Existing systemd drop-ins (e.g. zz-memory-budget-20260918.conf) must parse
	// and warn without failing node startup; legacy history/ dirs are blocked by
	// ensureGreenfieldNoLegacyHistoryDir instead.
	okCtx := storedReplayTestContext(t,
		"--history.cross-block-dedup",
		"--history.cross-block-dedup=true",
		"--history.block-dedup=true",
		"--history.compression-format=auto",
		"--history.catchup-mode=throughput",
		"--history.reference-container=false",
		"--history.shared-read-workers=4",
		"--history.shared-chunk-cache=true",
		"--snapshot.compact-event-logs=true",
		"--snapshot.event-log.version=8",
	)
	if err := validateAndWarnDeprecatedFlags(okCtx, nodeLog); err != nil {
		t.Fatalf("transition systemd drop-in flags rejected: %v", err)
	}

	// Unsupported removed formats/containers must still fail closed.
	for _, bad := range [][]string{
		{"--history.reference-container=true"},
		{"--history.compression-format=v5"},
		{"--snapshot.event-log.version=7"},
	} {
		badCtx := storedReplayTestContext(t, bad...)
		if err := validateAndWarnDeprecatedFlags(badCtx, nodeLog); err == nil {
			t.Fatalf("expected %v to fail closed", bad)
		}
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
