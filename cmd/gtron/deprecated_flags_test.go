package main

import (
	"strings"
	"testing"
)

// TestMainnetLiveExecStartFlagsRemainAccepted pins every CLI flag passed by
// java-tron-statistics's live zz-memory-budget-20260918.conf drop-in so
// gtron-deploy.timer can never fail startup with "flag provided but not defined".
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
		"--external.ip", "3.12.206.71",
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
