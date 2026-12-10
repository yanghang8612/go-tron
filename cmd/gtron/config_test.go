package main

import (
	"flag"
	"strings"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	tsync "github.com/tronprotocol/go-tron/net/sync"
	"github.com/tronprotocol/go-tron/node"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
)

var testWitnessAddr = tcommon.Address{0x01}

func makeNodeConfigFlagSet(t *testing.T, argv []string) *cli.Context {
	t.Helper()
	app := cli.NewApp()
	app.Flags = []cli.Flag{
		dataDirFlag,
		p2pPortFlag,
		discoverPortFlag,
		externalIPFlag,
		externalIPv6Flag,
		httpPortFlag,
		jsonrpcPortFlag,
		grpcPortFlag,
		grpcMaxConcurrentStreamsFlag,
		rpcLogsMaxBlockRangeFlag,
		rpcLogsMaxSubTopicsFlag,
		rpcMaxBatchSizeFlag,
		rpcMaxResponseSizeFlag,
		rpcMaxRequestSizeFlag,
		rateLimitDisableFlag,
		rateLimitGlobalQPSFlag,
		rateLimitGlobalIPQPSFlag,
		rateLimitGlobalAPIQPSFlag,
		rateLimitAPINonBlockingFlag,
		rateLimitTrustProxyHeadersFlag,
		rateLimitTrustedProxiesFlag,
		rateLimitHTTPFlag,
		rateLimitRPCFlag,
		pprofPortFlag,
		pprofAddrFlag,
		metricsEnabledFlag,
		metricsAddrFlag,
		metricsPortFlag,
		witnessAddressFlag,
		seednodeFlag,
		maxpeersFlag,
		p2pActiveFlag,
		p2pPassiveFlag,
		p2pTrustIPFlag,
		p2pMinActiveFlag,
		p2pMaxOutboundFlag,
		p2pInboundBanFlag,
		p2pRandomEvictFlag,
		p2pNodeDetectFlag,
		p2pEnableIPv6Flag,
		p2pDNSTreeFlag,
		p2pFastForwardFlag,
		p2pFastForwardNodesFlag,
		p2pMaxFastForwardNumFlag,
		pbftAgreeNodeCountFlag,
		syncImportBatchFlag,
		syncETLTempDirFlag,
		syncETLBufferMiBFlag,
		syncETLBatchMiBFlag,
		syncAsyncCommitFlag,
		execParallelTransfersFlag,
		execParallelVMFlag,
		vmConstantCallTimeoutFlag,
		vmSaveInternalTxFlag,
		vmSaveFeaturedInternalTxFlag,
		vmSaveCancelAllUnfreezeV2DetailsFlag,
	}
	set := flag.NewFlagSet("test", flag.ContinueOnError)
	for _, f := range app.Flags {
		if err := f.Apply(set); err != nil {
			t.Fatalf("apply flag: %v", err)
		}
	}
	if err := set.Parse(argv); err != nil {
		t.Fatalf("parse argv: %v", err)
	}
	return cli.NewContext(app, set, nil)
}

func makeFreezerConfigFlagSet(t *testing.T, argv []string) *cli.Context {
	t.Helper()
	app := cli.NewApp()
	app.Flags = []cli.Flag{
		freezerDisableFlag,
		freezerIntervalFlag,
		freezerMarginFlag,
		freezerBatchFlag,
		freezerTxIndexDisableFlag,
		freezerDirectV2DisableFlag,
	}
	set := flag.NewFlagSet("freezer-test", flag.ContinueOnError)
	for _, cliFlag := range app.Flags {
		if err := cliFlag.Apply(set); err != nil {
			t.Fatalf("apply freezer flag: %v", err)
		}
	}
	if err := set.Parse(argv); err != nil {
		t.Fatalf("parse freezer argv: %v", err)
	}
	return cli.NewContext(app, set, nil)
}

func TestMakeFreezerConfigDirectV2KillSwitch(t *testing.T) {
	cfg := makeFreezerConfig(makeFreezerConfigFlagSet(t, nil))
	if !cfg.Enabled || !cfg.V2Enabled || !cfg.DirectV2 || !cfg.TransactionIndexEnabled {
		t.Fatalf("default freezer config does not use direct V2: %+v", cfg)
	}

	cfg = makeFreezerConfig(makeFreezerConfigFlagSet(t, []string{"--freezer.direct-v2.disable"}))
	if cfg.DirectV2 {
		t.Fatalf("direct V2 kill switch was ignored: %+v", cfg)
	}
}

func TestMakeConfigGRPCAndVMTimeout(t *testing.T) {
	cfg := makeConfig(makeNodeConfigFlagSet(t, nil))
	if cfg.GRPCMaxConcurrentStreams != 100 || cfg.ConstantCallTimeoutMs != 0 {
		t.Fatalf("default gRPC streams %d, VM timeout %d", cfg.GRPCMaxConcurrentStreams, cfg.ConstantCallTimeoutMs)
	}

	cfg = makeConfig(makeNodeConfigFlagSet(t, []string{
		"--grpc.max-concurrent-streams", "25", "--vm.constant-call-timeout-ms", "250",
	}))
	if cfg.GRPCMaxConcurrentStreams != 25 || cfg.ConstantCallTimeoutMs != 250 {
		t.Fatalf("configured gRPC streams %d, VM timeout %d", cfg.GRPCMaxConcurrentStreams, cfg.ConstantCallTimeoutMs)
	}
}

func TestMakeConfigRateLimitAndJSONRPCLimits(t *testing.T) {
	cfg := makeConfig(makeNodeConfigFlagSet(t, nil))
	if cfg.RPCMaxBatchSize != 100 || cfg.RPCMaxResponseSize != 25*1024*1024 || cfg.RPCMaxRequestSize != 4*1024*1024 {
		t.Fatalf("unexpected default JSON-RPC limits: batch=%d resp=%d req=%d",
			cfg.RPCMaxBatchSize, cfg.RPCMaxResponseSize, cfg.RPCMaxRequestSize)
	}
	if cfg.RateLimitDisabled || cfg.RateLimitGlobalQPS != 50000 || cfg.RateLimitGlobalIPQPS != 10000 || cfg.RateLimitGlobalAPIQPS != 1000 {
		t.Fatalf("unexpected default rate limit config: %+v", cfg)
	}
	mgr, err := buildRateLimitManager(cfg)
	if err != nil || !mgr.Enabled() {
		t.Fatalf("expected enabled default rate limit manager, err=%v", err)
	}

	cfgOff := makeConfig(makeNodeConfigFlagSet(t, []string{"--ratelimit.disable"}))
	mgrOff, err := buildRateLimitManager(cfgOff)
	if err != nil || mgrOff != nil {
		t.Fatalf("expected nil manager when disabled, mgr=%v err=%v", mgrOff, err)
	}

	cfgCustom := makeConfig(makeNodeConfigFlagSet(t, []string{
		"--ratelimit.global-qps", "200",
		"--ratelimit.global-ip-qps", "50",
		"--ratelimit.global-api-qps", "25",
		"--ratelimit.api-non-blocking",
		"--ratelimit.trust-proxy-headers",
		"--ratelimit.trusted-proxies", "127.0.0.1/32,10.0.0.0/8",
		"--ratelimit.http", "GetAccountServlet:IPQPSRateLimiterAdapter:qps=5",
		"--ratelimit.rpc", "protocol.Wallet/GetNowBlock:GlobalPreemptibleAdapter:permit=2",
	}))
	mgrCustom, err := buildRateLimitManager(cfgCustom)
	if err != nil || !mgrCustom.Enabled() {
		t.Fatalf("expected valid custom rate limit manager, err=%v", err)
	}

	for _, args := range [][]string{
		{"--ratelimit.http", "GetAccountServlet:NoSuchAdapter:qps=5"},
		{"--ratelimit.http", "GetAccountServlet:QpsRateLimiterAdapter:qsp=5"},
		{"--ratelimit.http", "GetAccountServlet:QpsRateLimiterAdapter:qps=-1"},
		{"--ratelimit.http", "GetAccountServlet:GlobalPreemptibleAdapter:qps=5"},
		{"--ratelimit.trusted-proxies", "not-a-cidr"},
	} {
		cfgBad := makeConfig(makeNodeConfigFlagSet(t, args))
		if _, err := buildRateLimitManager(cfgBad); err == nil {
			t.Fatalf("expected error for invalid rate limit flags %v", args)
		}
	}
}

func TestMakeConfigSyncImportBatchDefault(t *testing.T) {
	cfg := makeConfig(makeNodeConfigFlagSet(t, nil))
	if cfg.SyncImportBatch != tsync.MaxImportBatch {
		t.Fatalf("SyncImportBatch default = %d, want %d", cfg.SyncImportBatch, tsync.MaxImportBatch)
	}
}

func TestMakeConfigVMInternalTransactionPersistence(t *testing.T) {
	cfg := makeConfig(makeNodeConfigFlagSet(t, nil))
	if cfg.SaveInternalTx || cfg.SaveFeaturedInternalTx || cfg.SaveCancelAllUnfreezeV2Details {
		t.Fatalf("default VM internal transaction config = %+v", cfg)
	}

	cfg = makeConfig(makeNodeConfigFlagSet(t, []string{
		"--vm.save-internal-tx",
		"--vm.save-featured-internal-tx",
		"--vm.save-cancel-all-unfreeze-v2-details",
	}))
	if !cfg.SaveInternalTx || !cfg.SaveFeaturedInternalTx || !cfg.SaveCancelAllUnfreezeV2Details {
		t.Fatalf("overridden VM internal transaction config = %+v", cfg)
	}
}

func TestMakeConfigMetrics(t *testing.T) {
	cfg := makeConfig(makeNodeConfigFlagSet(t, nil))
	if cfg.MetricsEnabled {
		t.Fatal("metrics enabled by default")
	}
	if cfg.MetricsAddr != "127.0.0.1" || cfg.MetricsPort != 6061 {
		t.Fatalf("default metrics endpoint = %s:%d", cfg.MetricsAddr, cfg.MetricsPort)
	}

	cfg = makeConfig(makeNodeConfigFlagSet(t, []string{
		"--metrics",
		"--metrics.addr", "0.0.0.0",
		"--metrics.port", "9091",
	}))
	if !cfg.MetricsEnabled || cfg.MetricsAddr != "0.0.0.0" || cfg.MetricsPort != 9091 {
		t.Fatalf("overridden metrics config = %+v", cfg)
	}
}

func TestValidateMetricsConfig(t *testing.T) {
	if err := validateMetricsConfig(&node.Config{}); err != nil {
		t.Fatalf("disabled metrics config: %v", err)
	}
	for _, cfg := range []*node.Config{
		{MetricsEnabled: true, MetricsPort: 6061},
		{MetricsEnabled: true, MetricsAddr: "127.0.0.1", MetricsPort: 0},
		{MetricsEnabled: true, MetricsAddr: "127.0.0.1", MetricsPort: 65536},
	} {
		if err := validateMetricsConfig(cfg); err == nil {
			t.Fatalf("invalid metrics config accepted: %+v", cfg)
		}
	}
	if err := validateMetricsConfig(&node.Config{
		MetricsEnabled: true,
		MetricsAddr:    "127.0.0.1",
		MetricsPort:    6061,
	}); err != nil {
		t.Fatalf("valid metrics config: %v", err)
	}
}

func TestMakeConfigSyncImportBatchOverride(t *testing.T) {
	cfg := makeConfig(makeNodeConfigFlagSet(t, []string{"--sync.import-batch", "12"}))
	if cfg.SyncImportBatch != 12 {
		t.Fatalf("SyncImportBatch override = %d, want 12", cfg.SyncImportBatch)
	}
}

func TestValidateSyncImportBatch(t *testing.T) {
	for _, size := range []int{0, -1, tsync.MaxStagedImportBatch + 1} {
		if err := validateSyncImportBatch(size); err == nil {
			t.Fatalf("validateSyncImportBatch(%d) succeeded", size)
		}
	}
	if err := validateSyncImportBatch(tsync.MaxStagedImportBatch); err != nil {
		t.Fatalf("validateSyncImportBatch(max) = %v", err)
	}
}

func TestGtronRejectsInvalidSyncImportBatchBeforeStartup(t *testing.T) {
	ctx := makeNodeConfigFlagSet(t, []string{"--sync.import-batch", "0"})
	if err := gtron(ctx); err == nil || !strings.Contains(err.Error(), "sync import batch") {
		t.Fatalf("gtron invalid sync import batch error = %v, want startup validation error", err)
	}
}

func TestSyncImportBatchEnvironmentAlias(t *testing.T) {
	t.Setenv("GTRON_SYNC_IMPORT_BATCH", "12")
	app := cli.NewApp()
	app.Flags = []cli.Flag{syncImportBatchFlag}
	var got int
	app.Action = func(ctx *cli.Context) error {
		got = makeConfig(ctx).SyncImportBatch
		return nil
	}
	if err := app.Run([]string{"gtron"}); err != nil {
		t.Fatalf("run sync import batch environment alias: %v", err)
	}
	if got != 12 {
		t.Fatalf("SyncImportBatch environment value = %d, want 12", got)
	}
}

func TestSyncTransactionLookupETLOptions(t *testing.T) {
	tempDir := t.TempDir()
	cfg := makeConfig(makeNodeConfigFlagSet(t, []string{
		"--sync.etl.tempdir", tempDir,
		"--sync.etl.buffer", "12",
		"--sync.etl.batch", "3",
	}))
	opts, err := syncTransactionLookupETLOptions(cfg)
	if err != nil {
		t.Fatalf("syncTransactionLookupETLOptions: %v", err)
	}
	if opts.TempDir != tempDir || opts.BufferLimit != 12*1024*1024 || opts.BatchSize != 3*1024*1024 {
		t.Fatalf("sync TxLookup ETL options = %+v", opts)
	}
}

func TestSyncTransactionLookupETLOptionsDefaultsAndOverflow(t *testing.T) {
	opts, err := syncTransactionLookupETLOptions(makeConfig(makeNodeConfigFlagSet(t, nil)))
	if err != nil {
		t.Fatalf("default syncTransactionLookupETLOptions: %v", err)
	}
	if opts.TempDir != "" || opts.BufferLimit != 0 || opts.BatchSize != 0 {
		t.Fatalf("default sync TxLookup ETL options = %+v, want zero values", opts)
	}
	if _, err := syncTransactionLookupETLOptions(&node.Config{SyncETLBufferMiB: ^uint64(0)}); err == nil {
		t.Fatal("syncTransactionLookupETLOptions accepted overflowing buffer")
	}
}

func TestShouldEnableAsyncCommit(t *testing.T) {
	if shouldEnableAsyncCommit(makeNodeConfigFlagSet(t, nil)) {
		t.Fatal("async commit enabled by default")
	}
	if !shouldEnableAsyncCommit(makeNodeConfigFlagSet(t, []string{"--sync.async-commit"})) {
		t.Fatal("explicit async commit flag was ignored")
	}
}

func TestParallelTransferExecutionFlagDefaultsOff(t *testing.T) {
	if makeNodeConfigFlagSet(t, nil).Bool(execParallelTransfersFlag.Name) {
		t.Fatal("parallel Transfer execution enabled by default")
	}
	if !makeNodeConfigFlagSet(t, []string{"--exec.parallel-transfers"}).Bool(execParallelTransfersFlag.Name) {
		t.Fatal("explicit parallel Transfer execution flag was ignored")
	}
}

func TestParallelVMExecutionFlagDefaultsOff(t *testing.T) {
	if makeNodeConfigFlagSet(t, nil).Bool(execParallelVMFlag.Name) {
		t.Fatal("parallel VM execution enabled by default")
	}
	if !makeNodeConfigFlagSet(t, []string{"--exec.parallel-vm"}).Bool(execParallelVMFlag.Name) {
		t.Fatal("explicit parallel VM execution flag was ignored")
	}
}

func TestResolveNetworkID_Mainnet(t *testing.T) {
	got := resolveNetworkID(params.DefaultMainnetGenesis())
	if got != params.MainnetNetworkID {
		t.Fatalf("mainnet networkID: got %d, want %d", got, params.MainnetNetworkID)
	}
}

func TestResolveNetworkID_Nile(t *testing.T) {
	got := resolveNetworkID(params.DefaultNileGenesis())
	if got != params.NileNetworkID {
		t.Fatalf("Nile networkID: got %d, want %d", got, params.NileNetworkID)
	}
}

func TestResolveNetworkID_PrivateChainP2PVersionZero(t *testing.T) {
	g := &params.Genesis{Config: &params.ChainConfig{P2PVersion: 0}}
	if got := resolveNetworkID(g); got != 0 {
		t.Fatalf("private chain (P2PVersion=0) networkID: got %d, want 0", got)
	}
}

func TestResolveNetworkID_CustomP2PVersion(t *testing.T) {
	g := &params.Genesis{Config: &params.ChainConfig{P2PVersion: 42}}
	if got := resolveNetworkID(g); got != 42 {
		t.Fatalf("custom P2PVersion=42 networkID: got %d, want 42", got)
	}
}

func TestMakeDevGenesisFullFeatures(t *testing.T) {
	g := makeDevGenesis(testWitnessAddr, true, 21600000)
	dp := g.DynamicProperties

	checks := []string{
		"allow_new_resource_model",
		"allow_creation_of_contracts",
		"allow_tvm_istanbul",
	}
	for _, key := range checks {
		if dp[key] != 1 {
			t.Errorf("expected DynamicProperties[%q] == 1, got %d", key, dp[key])
		}
	}
	if dp["maintenance_time_interval"] != 21600000 {
		t.Errorf("expected maintenance_time_interval == 21600000, got %d", dp["maintenance_time_interval"])
	}
}

func TestMakeDevGenesisNoFullFeatures(t *testing.T) {
	g := makeDevGenesis(testWitnessAddr, false, 21600000)
	dp := g.DynamicProperties

	if _, ok := dp["allow_new_resource_model"]; ok {
		if dp["allow_new_resource_model"] != 0 {
			t.Errorf("expected allow_new_resource_model absent or 0, got %d", dp["allow_new_resource_model"])
		}
	}
	if dp["maintenance_time_interval"] != 21600000 {
		t.Errorf("expected maintenance_time_interval == 21600000, got %d", dp["maintenance_time_interval"])
	}
}

func TestMakeDevGenesisCustomInterval(t *testing.T) {
	g := makeDevGenesis(testWitnessAddr, false, 30000)
	if g.DynamicProperties["maintenance_time_interval"] != 30000 {
		t.Errorf("expected maintenance_time_interval == 30000, got %d", g.DynamicProperties["maintenance_time_interval"])
	}
}

func TestMakeConfigPhase2To5FlagsAndHelpers(t *testing.T) {
	ctx := makeNodeConfigFlagSet(t, []string{
		"--external.ip", "198.51.100.1",
		"--external.ipv6", "2001:db8::1",
		"--p2p.enable-ipv6",
		"--p2p.dns-tree", "tree://AM5X3E7P@example.trondisco.net",
		"--p2p.fast-forward",
		"--p2p.fast-forward-nodes", "198.51.100.2:18888",
		"--p2p.fast-forward-nodes", "198.51.100.3:18888",
		"--p2p.max-fast-forward-num", "5",
		"--witness.address", "410101010101010101010101010101010101010101",
		"--p2p.active", "198.51.100.2:18888",
		"--p2p.passive", "198.51.100.4",
		"--p2p.trust-ip", "198.51.100.5",
		"--p2p.min-active", "4",
		"--p2p.inbound-ban", "15s",
		"--p2p.random-evict",
		"--p2p.node-detect",
		"--pbft.agree-node-count", "7",
	})
	cfg := makeConfig(ctx)
	if cfg.ExternalIP != "198.51.100.1" || cfg.ExternalIPv6 != "2001:db8::1" || !cfg.EnableIPv6 {
		t.Fatalf("external/ipv6 config mismatch: %+v", cfg)
	}
	if len(cfg.DNSTreeURLs) != 1 || cfg.DNSTreeURLs[0] != "tree://AM5X3E7P@example.trondisco.net" {
		t.Fatalf("DNSTreeURLs = %v", cfg.DNSTreeURLs)
	}
	if !cfg.FastForward || len(cfg.FastForwardNodes) != 2 || cfg.MaxFastForwardNum != 5 {
		t.Fatalf("fast-forward config mismatch: %+v", cfg)
	}
	if cfg.WitnessAddress != "410101010101010101010101010101010101010101" {
		t.Fatalf("WitnessAddress = %q", cfg.WitnessAddress)
	}
	if len(cfg.ActiveNodes) != 1 || len(cfg.PassiveNodes) != 1 || len(cfg.TrustIPs) != 1 {
		t.Fatalf("peer list config mismatch: %+v", cfg)
	}
	if cfg.MinActiveConnections != 4 || cfg.InboundBanDuration != 15*time.Second || !cfg.DisconnectionPolicy || !cfg.NodeDetectEnable || cfg.PbftAgreeNodeCount != 7 {
		t.Fatalf("p2p/pbft config mismatch: %+v", cfg)
	}

	merged := mergeActiveNodes(cfg.ActiveNodes, cfg.FastForwardNodes)
	if len(merged) != 2 || merged[0] != "198.51.100.2:18888" || merged[1] != "198.51.100.3:18888" {
		t.Fatalf("mergeActiveNodes = %v, want deduplicated 2 entries", merged)
	}

	// parseWitnessAddress accepts 41-prefixed hex, 0x-prefixed 20-byte hex, and Base58Check; rejects garbage.
	wantAddr := tcommon.BytesToAddress([]byte{0x41, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1})
	if got, err := parseWitnessAddress(cfg.WitnessAddress); err != nil || got != wantAddr {
		t.Fatalf("parseWitnessAddress(41-hex) = (%x, %v), want %x", got, err, wantAddr)
	}
	if got, err := parseWitnessAddress("0x0101010101010101010101010101010101010101"); err != nil || got != wantAddr {
		t.Fatalf("parseWitnessAddress(0x-20B) = (%x, %v), want %x", got, err, wantAddr)
	}
	if got, err := parseWitnessAddress("T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"); err != nil || got[0] != 0x41 {
		t.Fatalf("parseWitnessAddress(base58) = (%x, %v)", got, err)
	}
	if _, err := parseWitnessAddress("not-an-address"); err == nil {
		t.Fatal("expected parseWitnessAddress to reject invalid input")
	}

	// validateExternalIPs rejects v6 passed as v4, v4 passed as v6, and non-IP strings.
	if err := validateExternalIPs("198.51.100.1", "2001:db8::1"); err != nil {
		t.Fatalf("validateExternalIPs valid: %v", err)
	}
	if err := validateExternalIPs("2001:db8::1", ""); err == nil {
		t.Fatal("expected IPv6 in --external.ip to fail")
	}
	if err := validateExternalIPs("", "198.51.100.1"); err == nil {
		t.Fatal("expected IPv4 in --external.ipv6 to fail")
	}
	if err := validateExternalIPs("not-an-ip", ""); err == nil {
		t.Fatal("expected non-IP in --external.ip to fail")
	}
	for _, badV4 := range []string{"0.0.0.0", "255.255.255.255", "224.0.0.1"} {
		if err := validateExternalIPs(badV4, ""); err == nil {
			t.Fatalf("expected %q in --external.ip to fail", badV4)
		}
	}
	for _, badV6 := range []string{"::", "ff02::1", "fe80::1%en0", "::ffff:198.51.100.1"} {
		if err := validateExternalIPs("", badV6); err == nil {
			t.Fatalf("expected %q in --external.ipv6 to fail", badV6)
		}
	}
	if err := validateDNSTreeURLs([]string{"tree://AM5X3E7P@example.trondisco.net"}); err == nil {
		t.Fatal("expected invalid DNS tree URL pubkey to fail validateDNSTreeURLs")
	}
	if err := validateDNSTreeURLs([]string{"tree://AKPYQIUQIL7CSVVO5QNITGBUOWEBKUZXNII5EYHA7BZP6Q6L24G3A@example.trondisco.net"}); err != nil {
		t.Fatalf("expected valid DNS tree URL to pass validateDNSTreeURLs: %v", err)
	}
}

func TestMakeConfigMaxOutboundPeersDefaultsAndClamping(t *testing.T) {
	// Default mainnet maxpeers=30 -> auto 2/3 = 20 outbound, 10 reserved inbound.
	cfgDefault := makeConfig(makeNodeConfigFlagSet(t, nil))
	if cfgDefault.MaxPeers != 30 || cfgDefault.MinActiveConnections != 3 || cfgDefault.MaxOutboundPeers != 20 {
		t.Fatalf("default config = max:%d minActive:%d maxOut:%d, want 30/3/20",
			cfgDefault.MaxPeers, cfgDefault.MinActiveConnections, cfgDefault.MaxOutboundPeers)
	}

	// Small maxpeers<6 -> no separate outbound cap.
	cfgSmall := makeConfig(makeNodeConfigFlagSet(t, []string{"--maxpeers", "5"}))
	if cfgSmall.MaxOutboundPeers != 0 {
		t.Fatalf("small maxpeers MaxOutboundPeers = %d, want 0", cfgSmall.MaxOutboundPeers)
	}

	// Explicit 0 disables outbound cap.
	cfgUnlimited := makeConfig(makeNodeConfigFlagSet(t, []string{"--p2p.max-outbound", "0"}))
	if cfgUnlimited.MaxOutboundPeers != 0 {
		t.Fatalf("explicit 0 MaxOutboundPeers = %d, want 0", cfgUnlimited.MaxOutboundPeers)
	}

	// Explicit value below min-active is clamped up to min-active.
	cfgClamped := makeConfig(makeNodeConfigFlagSet(t, []string{"--p2p.min-active", "6", "--p2p.max-outbound", "2"}))
	if cfgClamped.MaxOutboundPeers != 6 {
		t.Fatalf("clamped MaxOutboundPeers = %d, want 6", cfgClamped.MaxOutboundPeers)
	}
}
