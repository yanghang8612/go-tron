package main

import (
	"crypto/ecdsa"
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	tsync "github.com/tronprotocol/go-tron/net/sync"
	"github.com/tronprotocol/go-tron/node"
	"github.com/tronprotocol/go-tron/p2p/dns"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
)

func defaultDataDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".gtron")
}

// resolveNetworkID returns the libp2p networkId derived from the genesis
// configuration. genesis.Config.P2PVersion is the authoritative source:
// 11111 for mainnet, 201910292 for Nile, and a custom value (often 0) for
// private chains. Mirrors java-tron's `Parameter.nodeP2pVersion` resolution.
func resolveNetworkID(g *params.Genesis) int32 {
	return g.Config.P2PVersion
}

// cliContextForFlag returns the nearest context in ctx.Lineage() where name was
// explicitly set on the command line, preventing duplicate subcommand flag
// definitions from shadowing global flags placed before `db` / `snapshot`.
func cliContextForFlag(ctx *cli.Context, name string) *cli.Context {
	if ctx == nil || ctx.IsSet(name) {
		return ctx
	}
	for _, parent := range ctx.Lineage()[1:] {
		if parent != nil && parent.IsSet(name) {
			return parent
		}
	}
	return ctx
}

func cliIsSet(ctx *cli.Context, name string) bool {
	if ctx == nil {
		return false
	}
	if ctx.IsSet(name) {
		return true
	}
	for _, parent := range ctx.Lineage()[1:] {
		if parent != nil && parent.IsSet(name) {
			return true
		}
	}
	return false
}

func cliString(ctx *cli.Context, name string) string {
	c := cliContextForFlag(ctx, name)
	if c == nil {
		return ""
	}
	return c.String(name)
}

func cliBool(ctx *cli.Context, name string) bool {
	c := cliContextForFlag(ctx, name)
	return c != nil && c.Bool(name)
}

func cliInt(ctx *cli.Context, name string) int {
	c := cliContextForFlag(ctx, name)
	if c == nil {
		return 0
	}
	return c.Int(name)
}

func cliInt64(ctx *cli.Context, name string) int64 {
	c := cliContextForFlag(ctx, name)
	if c == nil {
		return 0
	}
	return c.Int64(name)
}

func cliUint64(ctx *cli.Context, name string) uint64 {
	c := cliContextForFlag(ctx, name)
	if c == nil {
		return 0
	}
	return c.Uint64(name)
}

func cliFloat64(ctx *cli.Context, name string) float64 {
	c := cliContextForFlag(ctx, name)
	if c == nil {
		return 0
	}
	return c.Float64(name)
}

func cliDuration(ctx *cli.Context, name string) time.Duration {
	c := cliContextForFlag(ctx, name)
	if c == nil {
		return 0
	}
	return c.Duration(name)
}

func cliStringSlice(ctx *cli.Context, name string) []string {
	c := cliContextForFlag(ctx, name)
	if c == nil {
		return nil
	}
	return c.StringSlice(name)
}

func makeConfig(ctx *cli.Context) *node.Config {
	maxPeers := cliInt(ctx, "maxpeers")
	minActive := cliInt(ctx, "p2p.min-active")
	if minActive < 0 {
		if maxPeers >= 8 {
			minActive = 3
		} else {
			minActive = 0
		}
	}
	maxOutbound := cliInt(ctx, "p2p.max-outbound")
	if maxOutbound < 0 {
		if maxPeers >= 6 {
			maxOutbound = maxPeers - maxPeers/3
		} else {
			maxOutbound = 0
		}
	}
	if maxOutbound > 0 {
		if maxPeers > 0 && maxOutbound > maxPeers {
			maxOutbound = maxPeers
		}
		if minActive > 0 && maxOutbound < minActive {
			maxOutbound = minActive
			if maxPeers > 0 && maxOutbound > maxPeers {
				maxOutbound = maxPeers
			}
		}
	}
	inboundBan := cliDuration(ctx, "p2p.inbound-ban")
	if inboundBan < 0 {
		if cliBool(ctx, "dev") {
			inboundBan = 0
		} else {
			inboundBan = 60 * time.Second
		}
	}

	return &node.Config{
		DataDir:                        cliString(ctx, "datadir"),
		P2PPort:                        cliInt(ctx, "p2p.port"),
		DiscoverPort:                   cliInt(ctx, "discover.port"),
		ExternalIP:                     cliString(ctx, "external.ip"),
		ExternalIPv6:                   cliString(ctx, "external.ipv6"),
		EnableIPv6:                     cliBool(ctx, "p2p.enable-ipv6"),
		DNSTreeURLs:                    cliStringSlice(ctx, "p2p.dns-tree"),
		FastForward:                    cliBool(ctx, "p2p.fast-forward"),
		FastForwardNodes:               cliStringSlice(ctx, "p2p.fast-forward-nodes"),
		MaxFastForwardNum:              cliInt(ctx, "p2p.max-fast-forward-num"),
		WitnessAddress:                 strings.TrimSpace(cliString(ctx, "witness.address")),
		HTTPPort:                       cliInt(ctx, "http.port"),
		JSONRPCPort:                    cliInt(ctx, "jsonrpc.port"),
		RPCMaxLogBlockRange:            cliUint64(ctx, rpcLogsMaxBlockRangeFlag.Name),
		RPCMaxLogSubTopics:             cliInt(ctx, rpcLogsMaxSubTopicsFlag.Name),
		RPCMaxBatchSize:                cliInt(ctx, rpcMaxBatchSizeFlag.Name),
		RPCMaxResponseSize:             cliInt(ctx, rpcMaxResponseSizeFlag.Name),
		RPCMaxRequestSize:              cliInt(ctx, rpcMaxRequestSizeFlag.Name),
		GRPCMaxConcurrentStreams:       cliInt64(ctx, grpcMaxConcurrentStreamsFlag.Name),
		GRPCPort:                       cliInt(ctx, "grpc.port"),
		RateLimitDisabled:              cliBool(ctx, rateLimitDisableFlag.Name),
		RateLimitGlobalQPS:             cliFloat64(ctx, rateLimitGlobalQPSFlag.Name),
		RateLimitGlobalIPQPS:           cliFloat64(ctx, rateLimitGlobalIPQPSFlag.Name),
		RateLimitGlobalAPIQPS:          cliFloat64(ctx, rateLimitGlobalAPIQPSFlag.Name),
		RateLimitAPINonBlocking:        cliBool(ctx, rateLimitAPINonBlockingFlag.Name),
		RateLimitTrustProxyHeaders:     cliBool(ctx, rateLimitTrustProxyHeadersFlag.Name),
		RateLimitTrustedProxies:        cliStringSlice(ctx, rateLimitTrustedProxiesFlag.Name),
		RateLimitHTTPRules:             cliStringSlice(ctx, rateLimitHTTPFlag.Name),
		RateLimitRPCRules:              cliStringSlice(ctx, rateLimitRPCFlag.Name),
		PProfPort:                      cliInt(ctx, "pprof.port"),
		PProfAddr:                      cliString(ctx, "pprof.addr"),
		MetricsEnabled:                 cliBool(ctx, "metrics"),
		MetricsAddr:                    strings.TrimSpace(cliString(ctx, "metrics.addr")),
		MetricsPort:                    cliInt(ctx, "metrics.port"),
		SeedNodes:                      cliStringSlice(ctx, "seednode"),
		ActiveNodes:                    cliStringSlice(ctx, "p2p.active"),
		PassiveNodes:                   cliStringSlice(ctx, "p2p.passive"),
		TrustIPs:                       cliStringSlice(ctx, "p2p.trust-ip"),
		MaxPeers:                       maxPeers,
		MinActiveConnections:           minActive,
		MaxOutboundPeers:               maxOutbound,
		InboundBanDuration:             inboundBan,
		DisconnectionPolicy:            cliBool(ctx, "p2p.random-evict"),
		NodeDetectEnable:               cliBool(ctx, "p2p.node-detect"),
		PbftAgreeNodeCount:             cliInt(ctx, "pbft.agree-node-count"),
		PbftExpireNum:                  cliInt(ctx, "pbft.expire-num"),
		SyncImportBatch:                cliInt(ctx, "sync.import-batch"),
		ConstantCallTimeoutMs:          cliInt64(ctx, vmConstantCallTimeoutFlag.Name),
		SaveInternalTx:                 cliBool(ctx, vmSaveInternalTxFlag.Name),
		SaveFeaturedInternalTx:         cliBool(ctx, vmSaveFeaturedInternalTxFlag.Name),
		SaveCancelAllUnfreezeV2Details: cliBool(ctx, vmSaveCancelAllUnfreezeV2DetailsFlag.Name),
	}
}

func validateMetricsConfig(cfg *node.Config) error {
	if cfg == nil {
		return fmt.Errorf("metrics: nil node config")
	}
	if cfg.MetricsPort < 0 || cfg.MetricsPort > 65535 {
		return fmt.Errorf("metrics port must be between 0 and 65535")
	}
	if !cfg.MetricsEnabled {
		return nil
	}
	if cfg.MetricsAddr == "" {
		return fmt.Errorf("metrics address must not be empty")
	}
	if cfg.MetricsPort == 0 {
		return fmt.Errorf("metrics port must be between 1 and 65535")
	}
	return nil
}

type apiServerConfig struct {
	HTTPAddr            string
	HTTPPort            int
	HTTPCORSAllowed     []string
	HTTPWriteTimeout    time.Duration
	JSONRPCAddr         string
	JSONRPCPort         int
	RPCCORSAllowed      []string
	RPCTimeout          time.Duration
	RPCMaxLogAddresses  int
	RPCMaxFilters       int
	RPCMaxFilterItems   int
	RPCWSMaxConns       int
	RPCWSMaxSubsPerConn int
	RPCWSPingInterval   time.Duration
	GRPCAddr            string
	GRPCPort            int
	GRPCSolidityAddr    string
}

func parseCORSDomains(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		s := strings.TrimSpace(part)
		if s == "" {
			continue
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func formatServerListenAddr(host string, port int) string {
	h := strings.TrimSpace(host)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	return net.JoinHostPort(h, strconv.Itoa(port))
}

func formatOptionalListenAddr(host string, port int) string {
	if port <= 0 {
		return "disabled"
	}
	return formatServerListenAddr(host, port)
}

func positiveDurationFlag(ctx *cli.Context, name string, fallback time.Duration) (time.Duration, error) {
	val := ctx.Duration(name)
	if ctx.IsSet(name) {
		if val <= 0 {
			return 0, fmt.Errorf("--%s must be > 0, got %s", name, val)
		}
		return val, nil
	}
	if val <= 0 {
		return fallback, nil
	}
	return val, nil
}

func positiveIntFlag(ctx *cli.Context, name string, fallback int) (int, error) {
	val := ctx.Int(name)
	if ctx.IsSet(name) {
		if val < 1 {
			return 0, fmt.Errorf("--%s must be >= 1, got %d", name, val)
		}
		return val, nil
	}
	if val < 1 {
		return fallback, nil
	}
	return val, nil
}

func resolveAPIServerConfig(ctx *cli.Context) (apiServerConfig, error) {
	httpPort := ctx.Int(httpPortFlag.Name)
	jsonrpcPort := ctx.Int(jsonrpcPortFlag.Name)
	grpcPort := ctx.Int(grpcPortFlag.Name)
	for _, p := range []struct {
		name string
		val  int
	}{
		{httpPortFlag.Name, httpPort},
		{jsonrpcPortFlag.Name, jsonrpcPort},
		{grpcPortFlag.Name, grpcPort},
		{grpcSolidityPortFlag.Name, ctx.Int(grpcSolidityPortFlag.Name)},
		{pprofPortFlag.Name, ctx.Int(pprofPortFlag.Name)},
		{metricsPortFlag.Name, ctx.Int(metricsPortFlag.Name)},
	} {
		if p.val < 0 || p.val > 65535 {
			return apiServerConfig{}, fmt.Errorf("--%s must be between 0 and 65535, got %d", p.name, p.val)
		}
	}

	var solidityAddr string
	if port := ctx.Int(grpcSolidityPortFlag.Name); port > 0 {
		if grpcPort == 0 {
			return apiServerConfig{}, fmt.Errorf("--grpc.solidity.port requires --grpc.port > 0")
		}
		host := strings.TrimSpace(ctx.String(grpcSolidityAddrFlag.Name))
		if host == "" {
			host = ctx.String(grpcAddrFlag.Name)
		}
		solidityAddr = formatServerListenAddr(host, port)
	}
	httpWriteTimeout, err := positiveDurationFlag(ctx, httpWriteTimeoutFlag.Name, tronapi.DefaultHTTPWriteTimeout)
	if err != nil {
		return apiServerConfig{}, err
	}
	rpcTimeout, err := positiveDurationFlag(ctx, rpcTimeoutFlag.Name, jsonrpc.DefaultHTTPWriteTimeout)
	if err != nil {
		return apiServerConfig{}, err
	}
	rpcMaxLogAddresses, err := positiveIntFlag(ctx, rpcLogsMaxAddressesFlag.Name, jsonrpc.MaxFilterAddresses)
	if err != nil {
		return apiServerConfig{}, err
	}
	rpcMaxFilters, err := positiveIntFlag(ctx, rpcMaxFiltersFlag.Name, jsonrpc.DefaultMaxFilters)
	if err != nil {
		return apiServerConfig{}, err
	}
	rpcMaxFilterItems, err := positiveIntFlag(ctx, rpcMaxFilterItemsFlag.Name, jsonrpc.DefaultMaxFilterItems)
	if err != nil {
		return apiServerConfig{}, err
	}
	wsMaxConns, err := positiveIntFlag(ctx, rpcWSMaxConnsFlag.Name, jsonrpc.DefaultMaxWSConnections)
	if err != nil {
		return apiServerConfig{}, err
	}
	wsMaxSubsPerConn, err := positiveIntFlag(ctx, rpcWSMaxSubsPerConnFlag.Name, jsonrpc.DefaultMaxWSSubsPerConn)
	if err != nil {
		return apiServerConfig{}, err
	}
	wsPingInterval, err := positiveDurationFlag(ctx, rpcWSPingIntervalFlag.Name, jsonrpc.DefaultWSPingInterval)
	if err != nil {
		return apiServerConfig{}, err
	}

	return apiServerConfig{
		HTTPAddr:            strings.TrimSpace(ctx.String(httpAddrFlag.Name)),
		HTTPPort:            httpPort,
		HTTPCORSAllowed:     parseCORSDomains(ctx.String(httpCORSDomainFlag.Name)),
		HTTPWriteTimeout:    httpWriteTimeout,
		JSONRPCAddr:         strings.TrimSpace(ctx.String(jsonrpcAddrFlag.Name)),
		JSONRPCPort:         jsonrpcPort,
		RPCCORSAllowed:      parseCORSDomains(ctx.String(rpcCORSDomainFlag.Name)),
		RPCTimeout:          rpcTimeout,
		RPCMaxLogAddresses:  rpcMaxLogAddresses,
		RPCMaxFilters:       rpcMaxFilters,
		RPCMaxFilterItems:   rpcMaxFilterItems,
		RPCWSMaxConns:       wsMaxConns,
		RPCWSMaxSubsPerConn: wsMaxSubsPerConn,
		RPCWSPingInterval:   wsPingInterval,
		GRPCAddr:            strings.TrimSpace(ctx.String(grpcAddrFlag.Name)),
		GRPCPort:            grpcPort,
		GRPCSolidityAddr:    solidityAddr,
	}, nil
}

func buildRateLimitManager(cfg *node.Config) (*ratelimit.Manager, error) {
	return buildRateLimitManagerWithContext(nil, cfg)
}
func buildRateLimitManagerWithContext(ctx *cli.Context, cfg *node.Config) (*ratelimit.Manager, error) {
	if cfg == nil || cfg.RateLimitDisabled {
		return nil, nil
	}
	rlCfg := ratelimit.DefaultConfig()
	if cfg.RateLimitGlobalQPS != 0 {
		rlCfg.GlobalQPS = cfg.RateLimitGlobalQPS
	}
	if cfg.RateLimitGlobalIPQPS != 0 {
		rlCfg.GlobalIPQPS = cfg.RateLimitGlobalIPQPS
	}
	if cfg.RateLimitGlobalAPIQPS != 0 {
		rlCfg.GlobalAPIQPS = cfg.RateLimitGlobalAPIQPS
	}
	rlCfg.APINonBlocking = cfg.RateLimitAPINonBlocking
	rlCfg.TrustProxyHeaders = cfg.RateLimitTrustProxyHeaders
	rlCfg.GRPCTrustProxyHeaders = ctx != nil && cliBool(ctx, rateLimitGRPCTrustProxyHeadersFlag.Name)
	rlCfg.TrustedProxies = cfg.RateLimitTrustedProxies
	for _, spec := range cfg.RateLimitHTTPRules {
		rule, err := ratelimit.ParseRuleSpec(spec)
		if err != nil {
			return nil, fmt.Errorf("--%s: %w", rateLimitHTTPFlag.Name, err)
		}
		rlCfg.HTTPRules = append(rlCfg.HTTPRules, rule)
	}
	for _, spec := range cfg.RateLimitRPCRules {
		rule, err := ratelimit.ParseRuleSpec(spec)
		if err != nil {
			return nil, fmt.Errorf("--%s: %w", rateLimitRPCFlag.Name, err)
		}
		rlCfg.RPCRules = append(rlCfg.RPCRules, rule)
	}
	return ratelimit.NewManager(rlCfg)
}

func validateSyncImportBatch(size int) error {
	if size < 1 {
		return fmt.Errorf("sync import batch must be >= 1")
	}
	if size > tsync.MaxStagedImportBatch {
		return fmt.Errorf("sync import batch %d exceeds staged import batch cap %d", size, tsync.MaxStagedImportBatch)
	}
	return nil
}

func makeGenesis(ctx *cli.Context) (*params.Genesis, error) {
	gFile := cliString(ctx, "genesis")
	if gFile != "" {
		if cliBool(ctx, "testnet") || cliBool(ctx, "dev") {
			return nil, fmt.Errorf("--genesis is mutually exclusive with --testnet and --dev")
		}
		g, err := loadGenesisFile(gFile)
		if err != nil {
			return nil, err
		}
		return g, nil
	}
	var g *params.Genesis
	if cliBool(ctx, "testnet") {
		g = params.DefaultNileGenesis()
	} else {
		g = params.DefaultMainnetGenesis()
	}
	// Operator retention overrides must never mutate shared network defaults.
	cfg := *g.Config
	g.Config = &cfg
	return g, nil
}

func chainDataDir(dataDir string) string {
	return filepath.Join(dataDir, "gtron", "chaindata")
}

func journalDataDir(dataDir string) string {
	return filepath.Join(dataDir, "gtron", "journal")
}

func historyDataDir(dataDir string) string {
	return filepath.Join(dataDir, "gtron", "history")
}

func ancientDataDir(dataDir string) string {
	return filepath.Join(dataDir, "gtron", "ancient")
}

func stateSnapshotsDir(dataDir string) string {
	return filepath.Join(dataDir, "gtron", "state-snapshots")
}

func parseWitnessKey(ctx *cli.Context) (*ecdsa.PrivateKey, error) {
	hexKey := strings.TrimSpace(cliString(ctx, "witness.key"))
	if hexKey == "" {
		if path := strings.TrimSpace(cliString(ctx, "witness.keys-file")); path != "" {
			keys, err := parseWitnessKeysFile(path)
			if err != nil {
				return nil, fmt.Errorf("witness.keys-file: %w", err)
			}
			return keys[0], nil
		}
		return nil, fmt.Errorf("--witness.key (or GTRON_WITNESS_KEY / --witness.keys-file) is required when --witness is set")
	}
	hexKey = strings.TrimPrefix(strings.TrimPrefix(hexKey, "0x"), "0X")
	keyBytes, err := hex.DecodeString(hexKey)
	if err != nil {
		return nil, fmt.Errorf("invalid hex key: %w", err)
	}
	return crypto.BytesToPrivateKey(keyBytes)
}

type producerTuning struct {
	NeedSyncCheck         bool
	MinParticipationRate  int
	ProduceTimeoutPercent int
}

func resolveProducerTuning(ctx *cli.Context) (producerTuning, error) {
	needSyncCheck := ctx.Bool("block.need-sync-check")
	if ctx.Bool("dev") && !ctx.IsSet("block.need-sync-check") {
		needSyncCheck = false
	}
	minPart := ctx.Int("witness.min-participation-rate")
	if ctx.Bool("dev") && !ctx.IsSet("witness.min-participation-rate") {
		minPart = 0
	}
	if minPart < 0 || minPart > 100 {
		return producerTuning{}, fmt.Errorf("--witness.min-participation-rate must be between 0 and 100, got %d", minPart)
	}
	timeoutPct := ctx.Int("witness.produce-timeout-percent")
	// Match java-tron NodeConfig.java:422-428: clamp blockProducedTimeOut to [30, 100].
	if timeoutPct < 30 {
		timeoutPct = 30
	} else if timeoutPct > 100 {
		timeoutPct = 100
	}
	return producerTuning{
		NeedSyncCheck:         needSyncCheck,
		MinParticipationRate:  minPart,
		ProduceTimeoutPercent: timeoutPct,
	}, nil
}

// parseWitnessAddress parses a TRON Base58Check address, 41-prefixed 21-byte
// hex address, or 0x-prefixed 20-byte EVM hex address into common.Address.
func parseWitnessAddress(raw string) (tcommon.Address, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return tcommon.Address{}, fmt.Errorf("witness address must not be empty")
	}
	if strings.HasPrefix(s, "T") {
		addr, err := crypto.Base58ToAddress(s)
		if err != nil {
			return tcommon.Address{}, fmt.Errorf("invalid base58 witness address %q: %w", s, err)
		}
		return addr, nil
	}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	b, err := hex.DecodeString(trimmed)
	if err != nil {
		return tcommon.Address{}, fmt.Errorf("invalid hex witness address %q: %w", s, err)
	}
	switch len(b) {
	case tcommon.AddressLength:
		if b[0] != 0x41 {
			return tcommon.Address{}, fmt.Errorf("invalid TRON witness address prefix %#x", b[0])
		}
		return tcommon.BytesToAddress(b), nil
	case tcommon.AddressLength - 1:
		var addr tcommon.Address
		addr[0] = 0x41
		copy(addr[1:], b)
		return addr, nil
	default:
		return tcommon.Address{}, fmt.Errorf("invalid witness address byte length %d", len(b))
	}
}

func validateExternalIPs(ipv4, ipv6 string) error {
	if s := strings.TrimSpace(ipv4); s != "" {
		raw := strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
		addr, err := netip.ParseAddr(raw)
		if err != nil || !addr.Is4() || addr.IsUnspecified() || addr.IsMulticast() || addr.As4()[0] == 0 || addr.As4() == [4]byte{255, 255, 255, 255} {
			return fmt.Errorf("invalid --external.ip %q: must be a valid IPv4 literal", s)
		}
	}
	if s := strings.TrimSpace(ipv6); s != "" {
		raw := strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
		if strings.ContainsRune(raw, '%') {
			return fmt.Errorf("invalid --external.ipv6 %q: zone identifier not allowed", s)
		}
		addr, err := netip.ParseAddr(raw)
		if err != nil || !addr.Is6() || addr.Is4In6() || addr.IsUnspecified() || addr.IsMulticast() {
			return fmt.Errorf("invalid --external.ipv6 %q: must be a valid IPv6 literal", s)
		}
	}
	return nil
}

func validateDNSTreeURLs(urls []string) error {
	for _, raw := range urls {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return fmt.Errorf("invalid --p2p.dns-tree %q: empty URL", raw)
		}
		if _, err := dns.ParseLinkEntry(trimmed); err != nil {
			return fmt.Errorf("invalid --p2p.dns-tree %q: %w", raw, err)
		}
	}
	return nil
}

func mergeActiveNodes(active, fastForward []string) []string {
	seen := make(map[string]struct{}, len(active)+len(fastForward))
	out := make([]string, 0, len(active)+len(fastForward))
	for _, list := range [][]string{active, fastForward} {
		for _, entry := range list {
			s := strings.TrimSpace(entry)
			if s == "" {
				continue
			}
			if _, ok := seen[s]; ok {
				continue
			}
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

// parseWitnessKeysFile reads N hex-encoded private keys, one per line, from
// path. Used by --witness.keys-file for multi-SR PBFT testing where one
// process holds multiple SR keys. Lines starting with `#` and blank lines
// are ignored.
func parseWitnessKeysFile(path string) ([]*ecdsa.PrivateKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var keys []*ecdsa.PrivateKey
	for i, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		raw, err := hex.DecodeString(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: invalid hex: %w", i+1, err)
		}
		k, err := crypto.BytesToPrivateKey(raw)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", i+1, err)
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("no keys found in %s", path)
	}
	return keys, nil
}

// makeDevGenesis creates a minimal single-witness development genesis.
// fullFeatures enables all mainnet-activated allow_* flags in DynamicProperties.
// maintenanceInterval sets the maintenance_time_interval (ms).
func makeDevGenesis(witnessAddr tcommon.Address, fullFeatures bool, maintenanceInterval int64) *params.Genesis {
	nowMs := time.Now().UnixMilli()
	dp := map[string]int64{
		"maintenance_time_interval": maintenanceInterval,
		"next_maintenance_time":     nowMs + maintenanceInterval,
		"transaction_fee":           10,
		"witness_pay_per_block":     16000000,
		"witness_standby_allowance": 115200000000,
		"total_net_limit":           43200000000,
	}
	if fullFeatures {
		featureFlags := map[string]int64{
			"allow_new_resource_model":           1,
			"allow_same_token_name":              1,
			"allow_delegate_resource":            1,
			"allow_multi_sign":                   1,
			"change_delegation":                  1,
			"allow_creation_of_contracts":        1,
			"allow_tvm_transfer_trc10":           1,
			"allow_tvm_constantinople":           1,
			"allow_tvm_solidity059":              1,
			"allow_tvm_istanbul":                 1,
			"allow_market_transaction":           1,
			"allow_tvm_freeze":                   1,
			"allow_tvm_vote":                     1,
			"allow_pbft":                         1,
			"allow_tvm_london":                   1,
			"allow_tvm_compatible_evm":           1,
			"allow_tvm_blob":                     1,
			"allow_tvm_cancun":                   1,
			"allow_cancel_all_unfreeze_v2":       1,
			"unfreeze_delay_days":                14,
			"allow_delegate_optimization":        1,
			"allow_update_account_name":          1,
			"allow_strict_math":                  1,
			"allow_tvm_selfdestruct_restriction": 1,
			"allow_tvm_shanghai":                 1,
			"allow_tvm_osaka":                    1,
			"allow_account_asset_optimization":   1,
			"allow_asset_optimization":           1,
			"allow_blackhole_optimization":       1,
			"allow_harden_exchange_calculation":  1,
		}
		for k, v := range featureFlags {
			dp[k] = v
		}
	}
	blockNumForEnergyLimit := params.MainnetChainConfig.BlockNumForEnergyLimit
	if fullFeatures {
		zero := int64(0)
		blockNumForEnergyLimit = &zero
	}
	return &params.Genesis{
		Config: &params.ChainConfig{
			ChainID:                9999,
			P2PVersion:             1,
			BlockNumForEnergyLimit: blockNumForEnergyLimit,
		},
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 99_000_000_000_000_000, AccountName: "dev"},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 100000, URL: "http://dev-witness"},
		},
		DynamicProperties: dp,
	}
}
