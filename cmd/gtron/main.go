package main

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	gethmetrics "github.com/ethereum/go-ethereum/metrics"
	"github.com/gofrs/flock"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/producer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbetl "github.com/tronprotocol/go-tron/core/rawdb/etl"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	statepruning "github.com/tronprotocol/go-tron/core/state/pruning"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/core/zksnark"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/debugapi"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/metricsapi"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	tnet "github.com/tronprotocol/go-tron/net"
	tsync "github.com/tronprotocol/go-tron/net/sync"
	"github.com/tronprotocol/go-tron/node"
	"github.com/tronprotocol/go-tron/p2p"
	"github.com/tronprotocol/go-tron/p2p/discover"
	"github.com/tronprotocol/go-tron/params"
	"github.com/tronprotocol/go-tron/version"
	"github.com/urfave/cli/v2"
)

var nodeLog = log.NewModule("node")

const (
	domainStateReorgWindow           uint64 = 128
	runtimeSnapshotETLBuffer                = 256 << 20
	snapshotCatchupBuildInterval            = time.Minute
	snapshotCatchupHeavyWorkCooldown        = 3 * time.Second
	snapshotSteadyMinBatchBlocks     uint64 = 500
	snapshotSteadyMinBatchTxNums     uint64 = 195_312
	heavyWorkRecoveryCooldown               = 15 * time.Second
	heavyWorkCooldownMinDuration            = 250 * time.Millisecond
)

func steadyColdHistoryMinBatch(historyWindow uint64) (blocks, txNums uint64) {
	if historyWindow < 1024 {
		return 0, 0
	}
	return snapshotSteadyMinBatchBlocks, snapshotSteadyMinBatchTxNums
}

var metricsOnce sync.Once

// closeRuntimeStore converts a cleanup panic into an ordinary shutdown error
// with a complete stack. The chain state has already been synchronously
// flushed before runtime stores are closed, so one faulty file-cache close
// must not turn a requested systemd stop into an abnormal exit and restart
// loop. The stack keeps the underlying close bug diagnosable in production.
func closeRuntimeStore(name string, closeFn func() error) (err error) {
	if closeFn == nil {
		return nil
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("%s close panic: %v\n%s", name, recovered, debug.Stack())
		}
	}()
	if err := closeFn(); err != nil {
		return fmt.Errorf("%s close: %w", name, err)
	}
	return nil
}

func applyRuntimeSnapshotETLDefaults(opts statesnapshots.RestoreETLOptions) statesnapshots.RestoreETLOptions {
	if opts.BufferLimit == 0 {
		// Production history builds own two independently sorted accessor
		// streams. The 64 MiB library default forced dozens of NVMe spill runs
		// in dense mainnet windows despite a low live heap. Four times the
		// per-collector buffer remains comfortably below the service memory
		// budget and materially shortens the external tournament merge.
		opts.BufferLimit = runtimeSnapshotETLBuffer
	}
	return opts
}

func enableMetrics() {
	metricsOnce.Do(func() {
		gethmetrics.Enable()
		gethmetrics.GetOrRegisterGauge("gtron/info", nil).Update(1)
		go gethmetrics.CollectProcessMetrics(3 * time.Second)
	})
}

var (
	dataDirFlag = &cli.StringFlag{
		Name:  "datadir",
		Usage: "Data directory for the database and keystore",
		Value: defaultDataDir(),
	}
	p2pPortFlag = &cli.IntFlag{
		Name:  "p2p.port",
		Usage: "P2P listening port",
		Value: 18888,
	}
	discoverPortFlag = &cli.IntFlag{
		Name:  "discover.port",
		Usage: "Kademlia discovery UDP port (0 → reuse --p2p.port)",
		Value: 0,
	}
	externalIPFlag = &cli.StringFlag{
		Name:  "external.ip",
		Usage: "IPv4 address advertised in P2P discovery and hello messages (auto-detected on public chains if unset)",
	}
	externalIPv6Flag = &cli.StringFlag{
		Name:  "external.ipv6",
		Usage: "IPv6 address advertised in P2P discovery and hello messages",
	}
	httpAddrFlag = &cli.StringFlag{
		Name:    "http.addr",
		Usage:   "HTTP API listening host/IP (empty binds all interfaces)",
		EnvVars: []string{"GTRON_HTTP_ADDR"},
	}
	httpPortFlag = &cli.IntFlag{
		Name:  "http.port",
		Usage: "HTTP API port (0 = disabled)",
		Value: 8090,
	}
	httpCORSDomainFlag = &cli.StringFlag{
		Name:    "http.corsdomain",
		Usage:   "Comma-separated list of allowed CORS origins for TRON HTTP API (e.g. \"*\" or \"https://a.com,https://b.com\"; empty = disabled)",
		EnvVars: []string{"GTRON_HTTP_CORSDOMAIN"},
	}
	httpWriteTimeoutFlag = &cli.DurationFlag{
		Name:    "http.write-timeout",
		Usage:   "HTTP API server write timeout",
		Value:   tronapi.DefaultHTTPWriteTimeout,
		EnvVars: []string{"GTRON_HTTP_WRITE_TIMEOUT"},
	}
	jsonrpcAddrFlag = &cli.StringFlag{
		Name:    "jsonrpc.addr",
		Usage:   "JSON-RPC listening host/IP (empty binds all interfaces)",
		EnvVars: []string{"GTRON_JSONRPC_ADDR"},
	}
	jsonrpcPortFlag = &cli.IntFlag{
		Name:  "jsonrpc.port",
		Usage: "JSON-RPC port (0 = disabled)",
		Value: 8545,
	}
	rpcCORSDomainFlag = &cli.StringFlag{
		Name:    "rpc.corsdomain",
		Usage:   "Comma-separated list of allowed CORS origins for JSON-RPC API (e.g. \"*\" or \"https://a.com,https://b.com\"; empty = disabled)",
		EnvVars: []string{"GTRON_RPC_CORSDOMAIN"},
	}
	rpcTimeoutFlag = &cli.DurationFlag{
		Name:    "rpc.timeout",
		Usage:   "JSON-RPC HTTP server write/request timeout",
		Value:   jsonrpc.DefaultHTTPWriteTimeout,
		EnvVars: []string{"GTRON_RPC_TIMEOUT"},
	}
	testnetFlag = &cli.BoolFlag{
		Name:  "testnet",
		Usage: "Use Nile testnet",
	}
	witnessFlag = &cli.BoolFlag{
		Name:  "witness",
		Usage: "Enable block production",
	}
	witnessKeyFlag = &cli.StringFlag{
		Name:    "witness.key",
		Usage:   "Witness private key (hex-encoded; also configurable via GTRON_WITNESS_KEY)",
		EnvVars: []string{"GTRON_WITNESS_KEY"},
	}
	witnessAddressFlag = &cli.StringFlag{
		Name:  "witness.address",
		Usage: "Witness account address (Base58 or hex; overrides --witness.key derived address for multi-sign SRs)",
	}
	witnessKeysFileFlag = &cli.StringFlag{
		Name:  "witness.keys-file",
		Usage: "Path to a file with one hex-encoded SR private key per line (multi-SR block production and PBFT; can be used standalone without --witness.key)",
	}
	blockNeedSyncCheckFlag = &cli.BoolFlag{
		Name:  "block.need-sync-check",
		Usage: "Require chain head to catch up to wall clock before producing blocks (default true; false in --dev; matches java-tron block.needSyncCheck)",
		Value: true,
	}
	witnessMinParticipationRateFlag = &cli.IntFlag{
		Name:  "witness.min-participation-rate",
		Usage: "Minimum rolling 128-slot fill rate (%) required to produce blocks (0-100; default 15, 0 in --dev; matches java-tron node.minParticipationRate)",
		Value: params.MinParticipationRate,
	}
	witnessProduceTimeoutPercentFlag = &cli.IntFlag{
		Name:  "witness.produce-timeout-percent",
		Usage: "Percentage (clamped to 30-100) of the 1500ms half-slot window allowed for transaction packing (default 50 = 750ms; matches java-tron node.blockProducedTimeOut)",
		Value: params.BlockProduceTimeoutPercent,
	}
	backupMembersFlag = &cli.StringSliceFlag{
		Name:  "backup.members",
		Usage: "SR backup failover peer IPs/hosts (host or host:port), can be specified multiple times",
	}
	backupPriorityFlag = &cli.IntFlag{
		Name:  "backup.priority",
		Usage: "SR backup failover priority (higher wins Master; use >= 1 with java-tron; matches java-tron node.backup.priority)",
		Value: int(producer.DefaultBackupPriority),
	}
	backupPortFlag = &cli.IntFlag{
		Name:  "backup.port",
		Usage: "UDP port for SR backup keep-alive messages (matches java-tron node.backup.port)",
		Value: producer.DefaultBackupPort,
	}
	backupKeepAliveFlag = &cli.IntFlag{
		Name:  "backup.keepalive",
		Usage: "SR backup keep-alive interval in ms (matches java-tron node.backup.keepAliveInterval)",
		Value: int(producer.DefaultBackupKeepAliveInterval / time.Millisecond),
	}
	backupLocalIPFlag = &cli.StringFlag{
		Name:  "backup.local-ip",
		Usage: "Override local IP used in SR backup equal-priority tie-breaking (recommended when peering with java-tron across NAT or Debian 127.0.1.1)",
	}
	backupListenAddrFlag = &cli.StringFlag{
		Name:  "backup.listen-addr",
		Usage: "UDP bind address for SR backup failover (default \":<backup.port>\"; bind to a private/VPN interface when possible)",
	}
	backupAuthKeyFlag = &cli.StringFlag{
		Name:  "backup.auth-key",
		Usage: "Optional shared secret for HMAC-SHA256 authenticated SR backup keep-alive packets (rejects unauthenticated legacy 0x05 packets when set)",
	}
	devFlag = &cli.BoolFlag{
		Name:  "dev",
		Usage: "Dev mode: single-witness chain using the provided witness key",
	}
	devFullFeaturesFlag = &cli.BoolFlag{
		Name:  "dev.full-features",
		Usage: "Enable all mainnet-activated allow_* feature flags in dev genesis (default true)",
		Value: true,
	}
	devMaintenanceIntervalFlag = &cli.Int64Flag{
		Name:  "dev.maintenance-interval",
		Usage: "Maintenance interval in ms for dev genesis (set 30000 to test proposal activation quickly)",
		Value: 21600000,
	}
	genesisFileFlag = &cli.StringFlag{
		Name:  "genesis",
		Usage: "Path to a JSON genesis file (custom-chain bootstrap; mutually exclusive with --testnet/--dev)",
	}
	seednodeFlag = &cli.StringSliceFlag{
		Name:  "seednode",
		Usage: "Seed node address (host:port), can be specified multiple times",
	}
	maxpeersFlag = &cli.IntFlag{
		Name:  "maxpeers",
		Usage: "Maximum number of P2P peers",
		Value: 30,
	}
	p2pActiveFlag = &cli.StringSliceFlag{
		Name:  "p2p.active",
		Usage: "Persistent outbound peer address (host:port), can be specified multiple times",
	}
	p2pPassiveFlag = &cli.StringSliceFlag{
		Name:  "p2p.passive",
		Usage: "Trusted inbound peer address or IP (host[:port]), can be specified multiple times",
	}
	p2pTrustIPFlag = &cli.StringSliceFlag{
		Name:  "p2p.trust-ip",
		Usage: "Trusted peer IP bypassing inbound bans, per-IP limits, and outbound slot reservation",
	}
	p2pMinActiveFlag = &cli.IntFlag{
		Name:  "p2p.min-active",
		Usage: "Minimum outbound peer slots reserved out of maxpeers (-1 = auto 3 when maxpeers>=8)",
		Value: -1,
	}
	p2pMaxOutboundFlag = &cli.IntFlag{
		Name:  "p2p.max-outbound",
		Usage: "Maximum automatic outbound peers out of maxpeers (-1 = auto 2/3 when maxpeers>=6, 0 = unlimited)",
		Value: -1,
	}
	p2pInboundBanFlag = &cli.DurationFlag{
		Name:  "p2p.inbound-ban",
		Usage: "Cooldown applied to disconnected non-trust inbound IPs (-1s = auto 60s outside --dev)",
		Value: -1 * time.Second,
	}
	p2pRandomEvictFlag = &cli.BoolFlag{
		Name:  "p2p.random-evict",
		Usage: "Periodically evict a random non-trusted inbound peer when P2P connections reach maxpeers",
	}
	p2pNodeDetectFlag = &cli.BoolFlag{
		Name:  "p2p.node-detect",
		Usage: "Enable background libp2p STATUS (0xFC) probing of discovered candidate peers",
	}
	p2pEnableIPv6Flag = &cli.BoolFlag{
		Name:  "p2p.enable-ipv6",
		Usage: "Enable IPv6 external IP probing and dual-stack peer address preference",
	}
	p2pDNSTreeFlag = &cli.StringSliceFlag{
		Name:  "p2p.dns-tree",
		Usage: "EIP-1459 TRON DNS tree URL (tree://<base32-pubkey>@<domain>), overrides built-in network trees",
	}
	p2pFastForwardFlag = &cli.BoolFlag{
		Name:  "p2p.fast-forward",
		Usage: "Enable SR Fast-Forward relay Hello authentication and direct block push",
	}
	p2pFastForwardNodesFlag = &cli.StringSliceFlag{
		Name:  "p2p.fast-forward-nodes",
		Usage: "Fast-Forward relay host:port entries for outbound witness Hello authentication",
	}
	p2pMaxFastForwardNumFlag = &cli.IntFlag{
		Name:  "p2p.max-fast-forward-num",
		Usage: "Number of next scheduled witnesses to push directly in Fast-Forward mode",
		Value: 3,
	}
	pbftAgreeNodeCountFlag = &cli.IntFlag{
		Name:  "pbft.agree-node-count",
		Usage: "PBFT quorum signature count override (0 = mainnet default 19)",
		Value: 0,
	}
	grpcAddrFlag = &cli.StringFlag{
		Name:    "grpc.addr",
		Usage:   "gRPC Wallet service listening host/IP (empty binds all interfaces)",
		EnvVars: []string{"GTRON_GRPC_ADDR"},
	}
	grpcPortFlag = &cli.IntFlag{
		Name:  "grpc.port",
		Usage: "gRPC Wallet service port (0 = disabled)",
		Value: 50051,
	}
	grpcMaxConcurrentStreamsFlag = &cli.Int64Flag{
		Name:  "grpc.max-concurrent-streams",
		Usage: "Maximum concurrent gRPC calls per connection (0 uses the default of 100)",
		Value: grpcapi.DefaultMaxConcurrentStreams,
	}
	rpcLogsMaxBlockRangeFlag = &cli.Uint64Flag{
		Name:    "rpc.logs.max-block-range",
		Usage:   "Maximum block span accepted by eth_getLogs / eth_getFilterLogs",
		Value:   jsonrpc.MaxLogBlockRange,
		EnvVars: []string{"GTRON_RPC_LOGS_MAX_BLOCK_RANGE"},
	}
	rpcLogsMaxSubTopicsFlag = &cli.IntFlag{
		Name:    "rpc.logs.max-subtopics",
		Usage:   "Maximum OR-topic alternatives per topic position in eth_getLogs / eth_newFilter / eth_subscribe",
		Value:   jsonrpc.DefaultMaxSubTopics,
		EnvVars: []string{"GTRON_RPC_LOGS_MAX_SUBTOPICS"},
	}
	rpcLogsMaxAddressesFlag = &cli.IntFlag{
		Name:    "rpc.logs.max-addresses",
		Usage:   "Maximum addresses accepted in a single eth_getLogs / eth_newFilter / eth_subscribe query",
		Value:   jsonrpc.MaxFilterAddresses,
		EnvVars: []string{"GTRON_RPC_LOGS_MAX_ADDRESSES"},
	}
	rpcMaxFiltersFlag = &cli.IntFlag{
		Name:    "rpc.max-filters",
		Usage:   "Maximum concurrent active JSON-RPC poll filters (eth_newFilter / eth_newBlockFilter)",
		Value:   jsonrpc.DefaultMaxFilters,
		EnvVars: []string{"GTRON_RPC_MAX_FILTERS"},
	}
	rpcMaxFilterItemsFlag = &cli.IntFlag{
		Name:    "rpc.max-filter-items",
		Usage:   "Maximum buffered pending items per active JSON-RPC poll filter",
		Value:   jsonrpc.DefaultMaxFilterItems,
		EnvVars: []string{"GTRON_RPC_MAX_FILTER_ITEMS"},
	}
	rpcWSMaxConnsFlag = &cli.IntFlag{
		Name:    "rpc.ws.max-conns",
		Usage:   "Maximum concurrent JSON-RPC WebSocket connections",
		Value:   jsonrpc.DefaultMaxWSConnections,
		EnvVars: []string{"GTRON_RPC_WS_MAX_CONNS"},
	}
	rpcWSMaxSubsPerConnFlag = &cli.IntFlag{
		Name:    "rpc.ws.max-subs-per-conn",
		Usage:   "Maximum active subscriptions per JSON-RPC WebSocket connection",
		Value:   jsonrpc.DefaultMaxWSSubsPerConn,
		EnvVars: []string{"GTRON_RPC_WS_MAX_SUBS_PER_CONN"},
	}
	rpcWSPingIntervalFlag = &cli.DurationFlag{
		Name:    "rpc.ws.ping-interval",
		Usage:   "Keepalive ping interval for JSON-RPC WebSocket connections",
		Value:   jsonrpc.DefaultWSPingInterval,
		EnvVars: []string{"GTRON_RPC_WS_PING_INTERVAL"},
	}
	rpcMaxBatchSizeFlag = &cli.IntFlag{
		Name:    "rpc.max-batch-size",
		Usage:   "Maximum JSON-RPC batch request count (<=0 disables limit, java-tron default 100)",
		Value:   jsonrpc.DefaultMaxBatchSize,
		EnvVars: []string{"GTRON_RPC_MAX_BATCH_SIZE"},
	}
	rpcMaxResponseSizeFlag = &cli.IntFlag{
		Name:    "rpc.max-response-size",
		Usage:   "Maximum JSON-RPC batch response payload bytes (<=0 disables limit, java-tron default 26214400)",
		Value:   jsonrpc.DefaultMaxResponseSize,
		EnvVars: []string{"GTRON_RPC_MAX_RESPONSE_SIZE"},
	}
	rpcMaxRequestSizeFlag = &cli.IntFlag{
		Name:    "rpc.max-request-size",
		Usage:   "Maximum JSON-RPC HTTP request body bytes (java-tron default 4194304)",
		Value:   jsonrpc.DefaultMaxRequestSize,
		EnvVars: []string{"GTRON_RPC_MAX_REQUEST_SIZE"},
	}
	rateLimitDisableFlag = &cli.BoolFlag{
		Name:    "ratelimit.disable",
		Usage:   "Disable shared HTTP/JSON-RPC/gRPC API rate limiting",
		EnvVars: []string{"GTRON_RATELIMIT_DISABLE"},
	}
	rateLimitGlobalQPSFlag = &cli.Float64Flag{
		Name:    "ratelimit.global-qps",
		Usage:   "Node-wide QPS ceiling across all HTTP, JSON-RPC, and gRPC requests (java-tron rate.limiter.global.qps)",
		Value:   ratelimit.DefaultGlobalQPS,
		EnvVars: []string{"GTRON_RATELIMIT_GLOBAL_QPS"},
	}
	rateLimitGlobalIPQPSFlag = &cli.Float64Flag{
		Name:    "ratelimit.global-ip-qps",
		Usage:   "Per-source-IP QPS ceiling across all HTTP, JSON-RPC, and gRPC requests (java-tron rate.limiter.global.ip.qps)",
		Value:   ratelimit.DefaultGlobalIPQPS,
		EnvVars: []string{"GTRON_RATELIMIT_GLOBAL_IP_QPS"},
	}
	rateLimitGlobalAPIQPSFlag = &cli.Float64Flag{
		Name:    "ratelimit.global-api-qps",
		Usage:   "Default per-endpoint QPS limit for endpoints without an explicit rule (java-tron rate.limiter.global.api.qps)",
		Value:   ratelimit.DefaultGlobalAPIQPS,
		EnvVars: []string{"GTRON_RATELIMIT_GLOBAL_API_QPS"},
	}
	rateLimitAPINonBlockingFlag = &cli.BoolFlag{
		Name:    "ratelimit.api-non-blocking",
		Usage:   "Immediately reject over-limit API requests instead of blocking/queueing (java-tron rate.limiter.apiNonBlocking)",
		EnvVars: []string{"GTRON_RATELIMIT_API_NON_BLOCKING"},
	}
	rateLimitTrustProxyHeadersFlag = &cli.BoolFlag{
		Name:    "ratelimit.trust-proxy-headers",
		Usage:   "Extract client IP from X-Forwarded-For / X-Real-IP headers for rate limiting (only enable behind a trusted proxy)",
		EnvVars: []string{"GTRON_RATELIMIT_TRUST_PROXY_HEADERS"},
	}
	rateLimitTrustedProxiesFlag = &cli.StringSliceFlag{
		Name:    "ratelimit.trusted-proxies",
		Usage:   "Trusted reverse-proxy IP or CIDR list for --ratelimit.trust-proxy-headers (repeatable or comma-separated, e.g. 127.0.0.1/32,10.0.0.0/8)",
		EnvVars: []string{"GTRON_RATELIMIT_TRUSTED_PROXIES"},
	}
	rateLimitHTTPFlag = &cli.StringSliceFlag{
		Name:    "ratelimit.http",
		Usage:   "Per-endpoint HTTP/JSON-RPC rate-limit rule '<component>:<strategy>[:<params>]' (repeatable, e.g. GetAccountServlet:IPQPSRateLimiterAdapter:qps=10)",
		EnvVars: []string{"GTRON_RATELIMIT_HTTP"},
	}
	rateLimitRPCFlag = &cli.StringSliceFlag{
		Name:    "ratelimit.rpc",
		Usage:   "Per-method gRPC rate-limit rule '<Service/Method>:<strategy>[:<params>]' (repeatable, e.g. protocol.Wallet/GetAccount:QpsRateLimiterAdapter:qps=50)",
		EnvVars: []string{"GTRON_RATELIMIT_RPC"},
	}
	pprofPortFlag = &cli.IntFlag{
		Name:  "pprof.port",
		Usage: "HTTP port for pprof + debug endpoints (0 = disabled)",
		Value: 0,
	}
	pprofAddrFlag = &cli.StringFlag{
		Name:  "pprof.addr",
		Usage: "Bind address for the pprof endpoint (defaults to 127.0.0.1)",
		Value: "127.0.0.1",
	}
	metricsEnabledFlag = &cli.BoolFlag{
		Name:    "metrics",
		Usage:   "Enable the dedicated Prometheus metrics endpoint",
		EnvVars: []string{"GTRON_METRICS"},
	}
	metricsAddrFlag = &cli.StringFlag{
		Name:    "metrics.addr",
		Usage:   "Bind address for Prometheus metrics",
		Value:   "127.0.0.1",
		EnvVars: []string{"GTRON_METRICS_ADDR"},
	}
	metricsPortFlag = &cli.IntFlag{
		Name:    "metrics.port",
		Usage:   "HTTP port for Prometheus metrics",
		Value:   6061,
		EnvVars: []string{"GTRON_METRICS_PORT"},
	}
	verbosityFlag = &cli.IntFlag{
		Name:    "verbosity",
		Usage:   "Log verbosity (0=Crit 1=Error 2=Warn 3=Info 4=Debug 5=Trace)",
		Value:   3,
		EnvVars: []string{"GTRON_VERBOSITY"},
	}
	logFormatFlag = &cli.StringFlag{
		Name:    "log.format",
		Usage:   "Log output format: terminal|json|logfmt",
		Value:   "terminal",
		EnvVars: []string{"GTRON_LOG_FORMAT"},
	}
	logColorFlag = &cli.StringFlag{
		Name:    "log.color",
		Usage:   "Terminal ANSI color mode: auto|always|never",
		Value:   "auto",
		EnvVars: []string{"GTRON_LOG_COLOR"},
	}
	logFileFlag = &cli.StringFlag{
		Name:    "log.file",
		Usage:   "Optional rotating log file path",
		EnvVars: []string{"GTRON_LOG_FILE"},
	}
	logDirFlag = &cli.StringFlag{
		Name:    "log.dir",
		Usage:   "Optional Erigon-style rotating log directory (writes gtron.log when --log.file is unset)",
		EnvVars: []string{"GTRON_LOG_DIR"},
	}
	logFileFormatFlag = &cli.StringFlag{
		Name:    "log.file.format",
		Usage:   "File log format: terminal|json|logfmt",
		Value:   "json",
		EnvVars: []string{"GTRON_LOG_FILE_FORMAT"},
	}
	logFileVerbosityFlag = &cli.IntFlag{
		Name:    "log.file.verbosity",
		Usage:   "File log verbosity (0-5; -1 inherits --verbosity)",
		Value:   -1,
		EnvVars: []string{"GTRON_LOG_FILE_VERBOSITY"},
	}
	logFileMaxSizeFlag = &cli.IntFlag{
		Name:    "log.file.max-size",
		Usage:   "Rotate the log file after it reaches this size in MiB",
		Value:   100,
		EnvVars: []string{"GTRON_LOG_FILE_MAX_SIZE"},
	}
	logFileMaxBackupsFlag = &cli.IntFlag{
		Name:    "log.file.max-backups",
		Usage:   "Maximum number of rotated log files to retain (0 = unlimited by count)",
		Value:   3,
		EnvVars: []string{"GTRON_LOG_FILE_MAX_BACKUPS"},
	}
	logFileMaxAgeFlag = &cli.IntFlag{
		Name:    "log.file.max-age",
		Usage:   "Maximum age in days for rotated log files (0 = unlimited by age)",
		Value:   28,
		EnvVars: []string{"GTRON_LOG_FILE_MAX_AGE"},
	}
	logFileCompressFlag = &cli.BoolFlag{
		Name:    "log.file.compress",
		Usage:   "Compress rotated log files",
		Value:   true,
		EnvVars: []string{"GTRON_LOG_FILE_COMPRESS"},
	}
	logModuleFlag = &cli.StringSliceFlag{
		Name:    "log.module",
		Usage:   "Per-module log level override (module=trace|debug|info|warn|error|crit or 0-5); repeatable, e.g. --log.module net/sync=debug --log.module p2p=warn",
		EnvVars: []string{"GTRON_LOG_MODULE"},
	}
	logVmoduleFlag = &cli.StringFlag{
		Name:    "log.vmodule",
		Usage:   "Per-file/path log level ruleset (e.g. sync.go=debug,core/freezer/*=warn)",
		EnvVars: []string{"GTRON_LOG_VMODULE"},
	}
	pruneModeFlag = &cli.StringFlag{
		Name:  "prune.mode",
		Usage: "Erigon 3.5-aligned retention mode: full (262,144 state+blocks) | blocks (262,144 state, all blocks) | minimal (65,536 state+blocks) | snap (cold snapshots) | archive (full cold history)",
	}
	pruneDistanceBlocksFlag = &cli.Uint64Flag{
		Name:  "prune.distance.blocks",
		Usage: "Fine-grained rolling block/receipt/tx-index retention distance for full/minimal modes (0 = mode/history default; minimum 65,536 blocks for TRON TAPOS/tx-dedup)",
	}
	pruneDistanceHistoryFlag = &cli.Uint64Flag{
		Name:  "prune.distance.history",
		Usage: "Fine-grained hot state history retention distance in blocks (0 = mode default; minimum 256 blocks in finite state modes, 65,536 when also governing block expiry)",
	}
	prunePostingFlag = &cli.BoolFlag{
		Name:  "prune.posting",
		Usage: "Enable bounded background pruning of stale state-change posting and directory rows (default true when history is enabled)",
		Value: true,
	}
	pruneHistoryRangeFlag = &cli.BoolFlag{
		Name:  "prune.history-range",
		Usage: "Enable Pebble DeleteRange batching for hot state history pruning (default true when history is enabled)",
		Value: true,
	}
	pruneHistoryRangeQueueFlag = &cli.BoolFlag{
		Name:  "prune.history-range-queue",
		Usage: "Allow bounded queued chain-lock acquisition during hot history range pruning",
		Value: false,
	}
	historyEnabledFlag = &cli.BoolFlag{
		Name:  "history.enabled",
		Usage: "Turn on flat temporal state capture. Explicit prune modes imply it.",
	}
	snapshotCatalogSigningKeyFileRuntimeFlag = &cli.StringFlag{
		Name:    "snapshot.catalog-signing-key-file",
		Usage:   "File with the Ed25519 key used to sign each newly published runtime cold snapshot catalog (snap/archive modes)",
		EnvVars: []string{"GTRON_SNAPSHOT_CATALOG_SIGNING_KEY_FILE"},
	}
	stateTrieCacheFlag = &cli.IntFlag{
		Name:  "state.trie.cache",
		Usage: "Hash-trie clean-node cache size in MiB (-1 auto from --db.cache, 0 disables)",
		Value: -1,
	}
	stateCodeCacheFlag = &cli.IntFlag{
		Name:  "state.code.cache",
		Usage: "Immutable contract bytecode cache size in MiB (0 disables)",
		Value: state.DefaultStateCodeCacheSizeBytes / (1024 * 1024),
	}
	stateStoragePreimagesFlag = &cli.BoolFlag{
		Name:  "state.storage-preimages",
		Usage: "Persist reverse mappings from physical ContractStorage row keys to original 32-byte TVM storage slots (sp1- prefix)",
	}
	stateStoragePreimagesCacheFlag = &cli.IntFlag{
		Name:  "state.storage-preimages.cache",
		Usage: "Dedup cache size in MiB for --state.storage-preimages (0 disables cross-block dedup)",
		Value: state.DefaultStoragePreimageCacheSizeBytes / (1024 * 1024),
	}
	stateLatestCacheFlag = &cli.IntFlag{Name: "state.latest.cache", Usage: "Flat latest state/SLOAD read cache size in MiB (0 disables)", Value: 128}
	configFileFlag       = &cli.StringFlag{
		Name:  "config",
		Usage: "Path to a TOML config file (currently understood: [history])",
	}
	dbCacheFlag = &cli.IntFlag{
		Name:  "db.cache",
		Usage: "Pebble read cache size in MiB",
		Value: 256,
	}
	historyStagingFlag = &cli.BoolFlag{
		Name:  "history.staging",
		Usage: "Initialize a fresh chain with separate history staging; migrated nodes auto-enable from the reader marker",
	}
	dbHandlesFlag = &cli.IntFlag{
		Name:  "db.handles",
		Usage: "Maximum number of Pebble files to keep open",
		Value: 500,
	}
	dbMemtableFlag = &cli.Uint64Flag{
		Name:  "db.memtable",
		Usage: "Pebble memtable size in MiB",
		Value: 256,
	}
	dbTargetFileSizeFlag = &cli.Uint64Flag{
		Name:  "db.target-file-size",
		Usage: "Pebble L0 target SST size in MiB (doubles per level)",
		Value: 8,
	}
	dbLBaseMaxSizeFlag = &cli.Uint64Flag{
		Name:  "db.lbase-max-size",
		Usage: "Pebble dynamic base-level maximum size in MiB",
		Value: 1024,
	}
	dbL0CompactionFlag = &cli.IntFlag{
		Name:  "db.l0.compact",
		Usage: "Pebble L0 compaction threshold",
		Value: 8,
	}
	dbL0StopFlag = &cli.IntFlag{
		Name:  "db.l0.stop",
		Usage: "Pebble L0 stop-writes threshold",
		Value: 64,
	}
	freezerDisableFlag = &cli.BoolFlag{
		Name:  "freezer.disable",
		Usage: "Disable background freezing; existing ancient data remains readable",
	}
	freezerIntervalFlag = &cli.DurationFlag{
		Name:  "freezer.interval",
		Usage: "Interval between chain freezer passes",
		Value: defaultFreezerInterval(),
	}
	freezerMarginFlag = &cli.Uint64Flag{
		Name:  "freezer.margin",
		Usage: "Blocks to keep hot below the solidified line",
		Value: defaultFreezerMargin(),
	}
	freezerBatchFlag = &cli.Uint64Flag{
		Name:  "freezer.batch",
		Usage: "Maximum blocks frozen per freezer pass",
		Value: defaultFreezerBatch(),
	}
	freezerTxIndexDisableFlag = &cli.BoolFlag{
		Name:  "freezer.tx-index.disable",
		Usage: "Disable automatic archival of V2-covered transaction indexes",
	}
	freezerDirectV2DisableFlag = &cli.BoolFlag{
		Name:  "freezer.direct-v2.disable",
		Usage: "Disable direct Ancient V2 publication; an existing direct-only layout pauses instead of falling back to V1",
	}
	syncRestartFromFlag = &cli.Uint64Flag{
		Name:  "sync.restart-from",
		Usage: "Before starting P2P sync, rebuild local state to this canonical historical block height and continue syncing from height+1",
	}
	syncRestartRequireIncrementalFlag = &cli.BoolFlag{
		Name:  "sync.restart-require-incremental",
		Usage: "Refuse sync.restart-from when inverse-delta rewind is unavailable; never reset or replay from genesis",
	}
	syncRestartOnlyFlag = &cli.BoolFlag{
		Name:  "sync.restart-only",
		Usage: "Offline: complete sync.restart-from, close the databases and exit before starting listeners",
	}
	syncImportBatchFlag = &cli.IntFlag{
		Name:    "sync.import-batch",
		Usage:   "Maximum staged block bodies imported per local sync pass (1-1024; wire fetch batch stays 100)",
		Value:   tsync.MaxImportBatch,
		EnvVars: []string{"GTRON_SYNC_IMPORT_BATCH"},
	}
	syncETLTempDirFlag = &cli.StringFlag{
		Name:    "sync.etl.tempdir",
		Usage:   "Parent directory for sorted TxLookup ETL run files during bulk sync",
		EnvVars: []string{"GTRON_SYNC_ETL_TEMPDIR"},
	}
	syncETLBufferMiBFlag = &cli.Uint64Flag{
		Name:    "sync.etl.buffer",
		Usage:   "TxLookup ETL memory buffer in MiB during bulk sync (0 = default)",
		EnvVars: []string{"GTRON_SYNC_ETL_BUFFER"},
	}
	syncETLBatchMiBFlag = &cli.Uint64Flag{
		Name:    "sync.etl.batch",
		Usage:   "TxLookup ETL output batch size in MiB during bulk sync (0 = default)",
		EnvVars: []string{"GTRON_SYNC_ETL_BATCH"},
	}
	syncAsyncCommitFlag = &cli.BoolFlag{
		Name:  "sync.async-commit",
		Usage: "Pipeline staged-sync state commits",
	}
	execParallelTransfersFlag = &cli.BoolFlag{
		Name:    "exec.parallel-transfers",
		Usage:   "Pre-execute plain transfers, require exact balance/read-version admission, canonical-boundary serial verification, and post-apply audit, publish in block order, and replay conflicts serially",
		EnvVars: []string{"GTRON_EXEC_PARALLEL_TRANSFERS"},
	}
	execParallelVMFlag = &cli.BoolFlag{
		Name:    "exec.parallel-vm",
		Usage:   "Enable sparse speculative VM publication with canonical-boundary serial verification and serial fallback",
		EnvVars: []string{"GTRON_EXEC_PARALLEL_VM"},
	}
	execShadowSampleFlag = &cli.BoolFlag{
		Name:    "exec.shadow-sample",
		Usage:   "Enable 1/64 periodic shadow-oracle sampling on serial blocks (diagnostic only; off by default)",
		EnvVars: []string{"GTRON_EXEC_SHADOW_SAMPLE"},
	}
	vmConstantCallTimeoutFlag = &cli.Int64Flag{
		Name:  "vm.constant-call-timeout-ms",
		Usage: "TVM constant-call timeout in milliseconds (zero uses max_cpu_time_of_one_tx)",
	}
	vmSaveInternalTxFlag = &cli.BoolFlag{
		Name:    "vm.save-internal-tx",
		Usage:   "Persist VM internal transactions in TransactionInfo (java-tron vm.saveInternalTx)",
		EnvVars: []string{"GTRON_VM_SAVE_INTERNAL_TX"},
	}
	vmSaveFeaturedInternalTxFlag = &cli.BoolFlag{
		Name:    "vm.save-featured-internal-tx",
		Usage:   "Also persist native freeze/vote/reward/delegation internal transactions",
		EnvVars: []string{"GTRON_VM_SAVE_FEATURED_INTERNAL_TX"},
	}
	vmSaveCancelAllUnfreezeV2DetailsFlag = &cli.BoolFlag{
		Name:    "vm.save-cancel-all-unfreeze-v2-details",
		Usage:   "Persist CANCELALLUNFREEZEV2 per-resource amounts in internal-transaction Extra",
		EnvVars: []string{"GTRON_VM_SAVE_CANCEL_ALL_UNFREEZE_V2_DETAILS"},
	}
	syncStopAtFlag = &cli.Uint64Flag{
		Name:  "sync.stop-at",
		Usage: "Pause block sync after importing this height (inclusive), for database parity audits",
	}
)

var app = &cli.App{
	Name:    "gtron",
	Usage:   "TRON blockchain node (Go implementation)",
	Version: version.WithCommit(),
	Flags: []cli.Flag{
		dataDirFlag,
		p2pPortFlag,
		discoverPortFlag,
		externalIPFlag,
		externalIPv6Flag,
		httpAddrFlag,
		httpPortFlag,
		httpCORSDomainFlag,
		httpWriteTimeoutFlag,
		jsonrpcAddrFlag,
		jsonrpcPortFlag,
		rpcCORSDomainFlag,
		rpcTimeoutFlag,
		grpcAddrFlag,
		grpcPortFlag,
		grpcMaxConcurrentStreamsFlag,
		rpcLogsMaxBlockRangeFlag,
		rpcLogsMaxSubTopicsFlag,
		rpcLogsMaxAddressesFlag,
		rpcMaxFiltersFlag,
		rpcMaxFilterItemsFlag,
		rpcWSMaxConnsFlag,
		rpcWSMaxSubsPerConnFlag,
		rpcWSPingIntervalFlag,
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
		testnetFlag,
		witnessFlag,
		witnessKeyFlag,
		witnessAddressFlag,
		witnessKeysFileFlag,
		blockNeedSyncCheckFlag,
		witnessMinParticipationRateFlag,
		witnessProduceTimeoutPercentFlag,
		backupMembersFlag,
		backupPriorityFlag,
		backupPortFlag,
		backupKeepAliveFlag,
		backupLocalIPFlag,
		backupListenAddrFlag,
		backupAuthKeyFlag,
		devFlag,
		devFullFeaturesFlag,
		devMaintenanceIntervalFlag,
		genesisFileFlag,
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
		verbosityFlag,
		logFormatFlag,
		logColorFlag,
		logFileFlag,
		logDirFlag,
		logFileFormatFlag,
		logFileVerbosityFlag,
		logFileMaxSizeFlag,
		logFileMaxBackupsFlag,
		logFileMaxAgeFlag,
		logFileCompressFlag,
		logModuleFlag,
		logVmoduleFlag,
		pruneModeFlag,
		pruneDistanceBlocksFlag,
		pruneDistanceHistoryFlag,
		prunePostingFlag,
		pruneHistoryRangeFlag,
		pruneHistoryRangeQueueFlag,
		historyEnabledFlag,
		historyBlockDedupFlag,
		historyCrossBlockDedupFlag,
		historyCompressionFormatFlag,
		historyCatchupModeFlag,
		historyReferenceContainerFlag,
		historySharedReadWorkersFlag,
		historySharedChunkCacheFlag,
		historyBacklogAdmissionFlag,
		historyBacklogHighFlag,
		historyBacklogLowFlag,
		historyPressureHotFlag,
		historyPressureFreeFlag,
		historyBuildMinFreeFlag,
		snapshotBootstrapFlag,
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
		snapshotEventLogVersionFlag,
		snapshotCompactEventLogsFlag,
		snapshotUpgradeHistoryAccessorsV12Flag,
		snapshotOmitV12IndexFlag,
		snapshotCompactRoutingV2Flag,
		snapshotUpgradeHistoryV7Flag,
		snapshotLatestBuildBlocksFlag,
		snapshotCatalogSigningKeyFileRuntimeFlag,
		snapshotServeFlag,
		snapshotServeAddrFlag,
		snapshotServePortFlag,
		snapshotCatalogRetainFlag,
		snapshotCatalogGraceFlag,
		stateTrieCacheFlag,
		stateCodeCacheFlag,
		stateStoragePreimagesFlag,
		stateStoragePreimagesCacheFlag,
		stateLatestCacheFlag,
		configFileFlag,
		dbCacheFlag,
		historyStoreFlag,
		dbHandlesFlag,
		dbMemtableFlag,
		dbTargetFileSizeFlag,
		dbLBaseMaxSizeFlag,
		dbL0CompactionFlag,
		dbL0StopFlag,
		freezerDisableFlag,
		freezerIntervalFlag,
		freezerMarginFlag,
		freezerBatchFlag,
		freezerTxIndexDisableFlag,
		freezerDirectV2DisableFlag,
		syncRestartFromFlag,
		syncRestartRequireIncrementalFlag,
		syncRestartOnlyFlag,
		syncImportBatchFlag,
		syncETLTempDirFlag,
		syncETLBufferMiBFlag,
		syncETLBatchMiBFlag,
		syncAsyncCommitFlag,
		execParallelTransfersFlag,
		execParallelVMFlag,
		execShadowSampleFlag,
		vmConstantCallTimeoutFlag,
		vmSaveInternalTxFlag,
		vmSaveFeaturedInternalTxFlag,
		vmSaveCancelAllUnfreezeV2DetailsFlag,
		syncStopAtFlag,
		syncReplayStoredToFlag,
		syncReplayAuditFlag,
		syncReplayCPUProfileFlag,
	},
	Before: func(ctx *cli.Context) error {
		if err := log.SetupWithOptions(log.SetupOptions{
			Verbosity:      ctx.Int(verbosityFlag.Name),
			Format:         ctx.String(logFormatFlag.Name),
			Color:          ctx.String(logColorFlag.Name),
			File:           ctx.String(logFileFlag.Name),
			Dir:            ctx.String(logDirFlag.Name),
			FileFormat:     ctx.String(logFileFormatFlag.Name),
			Modules:        ctx.StringSlice(logModuleFlag.Name),
			Vmodule:        ctx.String(logVmoduleFlag.Name),
			FileVerbosity:  ctx.Int(logFileVerbosityFlag.Name),
			FileMaxSizeMB:  ctx.Int(logFileMaxSizeFlag.Name),
			FileMaxBackups: ctx.Int(logFileMaxBackupsFlag.Name),
			FileMaxAgeDays: ctx.Int(logFileMaxAgeFlag.Name),
			FileCompress:   ctx.Bool(logFileCompressFlag.Name),
		}); err != nil {
			return err
		}
		nodeLog.Info("Starting gtron", "version", version.ClientCodeVersion(), "protocol", version.ProtocolVersion)
		nodeLog.Debug("Startup arguments",
			"command", redactStartupArgs(os.Args))
		if ctx.Bool(metricsEnabledFlag.Name) {
			enableMetrics()
		}
		return nil
	},
	After: func(_ *cli.Context) error {
		return log.Close()
	},
	Action: gtron,
	Commands: []*cli.Command{
		{
			Name:   "version",
			Usage:  "Print version information",
			Action: versionCmd,
		},
		{
			Name:  "init",
			Usage: "Initialize genesis block",
			Flags: []cli.Flag{
				dataDirFlag,
				snapshotDirFlag,
				historyStoreFlag,
				testnetFlag,
				genesisFileFlag,
				dbCacheFlag,
				dbHandlesFlag,
				dbMemtableFlag,
				dbTargetFileSizeFlag,
				dbLBaseMaxSizeFlag,
				dbL0CompactionFlag,
				dbL0StopFlag,
			},
			Action: initCmd,
		},
		dbCommand(),
		snapshotCommand(),
	},
}

func initCmd(ctx *cli.Context) error {
	cfg := makeConfig(ctx)
	genesis, err := makeGenesis(ctx)
	if err != nil {
		return err
	}
	dbPath := chainDataDir(cfg.DataDir)
	db, err := openPebbleDB(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	// A new init must create the same physical layout as normal fresh startup.
	_, hasHead, err := rawdb.ReadHeadBlockHashStrict(db)
	if err != nil {
		db.Close()
		return err
	}
	if !hasHead {
		if err := db.Close(); err != nil {
			return err
		}
		cache, handles, tune, err := makePebbleConfig(ctx)
		if err != nil {
			return err
		}
		db, _, err = openDirectHistoryRuntime(ctx, cfg.DataDir, dbPath, cache, handles, tune)
		if err != nil {
			return err
		}
	}
	defer db.Close()
	if err := ensurePagedDelegationLayout(db); err != nil {
		return err
	}

	ancientReader := rawdb.AncientReader(rawdb.NoopAncient{})
	ancientPath := ancientDataDir(cfg.DataDir)
	if info, err := os.Stat(ancientPath); err == nil && info.IsDir() {
		fz, err := rawdbfreezer.NewFreezer(ancientPath, "", false, freezerTableSize, chainfreezer.FreezerTableSet())
		if err != nil {
			return fmt.Errorf("open freezer: %w", err)
		}
		defer fz.Close()
		ancientReader = rawdb.NewFreezerReader(fz)
	}
	stateSnapshotManager, err := statesnapshots.OpenManager(snapshotDir(ctx, cfg.DataDir))
	if err != nil {
		return fmt.Errorf("open state snapshots: %w", err)
	}
	ancientReader = rawdb.NewFallbackAncientReader(ancientReader, stateSnapshotManager)

	config, hash, err := core.SetupGenesisBlockWithAncient(db, ancientReader, genesis)
	if err != nil {
		return fmt.Errorf("setup genesis: %w", err)
	}
	fmt.Printf("Genesis initialized: chain=%d hash=%x\n", config.ChainID, hash)
	return nil
}

func gtron(ctx *cli.Context) error {
	for _, name := range []string{syncRestartRequireIncrementalFlag.Name, syncRestartOnlyFlag.Name} {
		if ctx.Bool(name) && !ctx.IsSet(syncRestartFromFlag.Name) {
			return fmt.Errorf("--%s requires --%s", name, syncRestartFromFlag.Name)
		}
	}
	postingPruneEnv, postingPruneEnvSet := os.LookupEnv("GTRON_POSTING_PRUNE")
	if postingPruneEnvSet && postingPruneEnv != "" {
		if _, err := postingPruneEnabled(postingPruneEnv); err != nil {
			return err
		}
	}
	historyRangePruneEnv, historyRangePruneEnvSet := os.LookupEnv("GTRON_HISTORY_RANGE_PRUNE")
	if historyRangePruneEnvSet && historyRangePruneEnv != "" {
		if _, err := historyRangePruneEnabled(historyRangePruneEnv); err != nil {
			return err
		}
	}
	historyRangeQueueEnv, historyRangeQueueEnvSet := os.LookupEnv("GTRON_HISTORY_RANGE_QUEUE")
	if historyRangeQueueEnvSet && historyRangeQueueEnv != "" {
		if _, err := historyRangeQueueEnabled(historyRangeQueueEnv, true); err != nil {
			return err
		}
	}
	if err := validateStoredReplayOptions(ctx); err != nil {
		return err
	}
	cfg := makeConfig(ctx)
	apiCfg, err := resolveAPIServerConfig(ctx)
	if err != nil {
		return err
	}
	if cfg.ConstantCallTimeoutMs < 0 || cfg.ConstantCallTimeoutMs > math.MaxInt64/int64(time.Millisecond) {
		return fmt.Errorf("--%s must be between 0 and %d", vmConstantCallTimeoutFlag.Name, math.MaxInt64/int64(time.Millisecond))
	}
	if cfg.GRPCMaxConcurrentStreams < 0 || cfg.GRPCMaxConcurrentStreams > math.MaxInt32 {
		return fmt.Errorf("--%s must be between 0 and %d", grpcMaxConcurrentStreamsFlag.Name, math.MaxInt32)
	}
	if ctx.IsSet(rpcLogsMaxBlockRangeFlag.Name) && cfg.RPCMaxLogBlockRange == 0 {
		return fmt.Errorf("--%s must be >= 1", rpcLogsMaxBlockRangeFlag.Name)
	}
	if ctx.IsSet(rpcLogsMaxSubTopicsFlag.Name) && cfg.RPCMaxLogSubTopics <= 0 {
		return fmt.Errorf("--%s must be >= 1", rpcLogsMaxSubTopicsFlag.Name)
	}
	if ctx.IsSet(rpcMaxRequestSizeFlag.Name) && cfg.RPCMaxRequestSize <= 0 {
		return fmt.Errorf("--%s must be >= 1", rpcMaxRequestSizeFlag.Name)
	}
	if !cfg.RateLimitDisabled {
		for _, fc := range []struct {
			name string
			val  float64
		}{
			{rateLimitGlobalQPSFlag.Name, cfg.RateLimitGlobalQPS},
			{rateLimitGlobalIPQPSFlag.Name, cfg.RateLimitGlobalIPQPS},
			{rateLimitGlobalAPIQPSFlag.Name, cfg.RateLimitGlobalAPIQPS},
		} {
			if ctx.IsSet(fc.name) && (math.IsNaN(fc.val) || math.IsInf(fc.val, 0) || fc.val < ratelimit.MinQPS) {
				return fmt.Errorf("--%s must be a finite number >= %g", fc.name, ratelimit.MinQPS)
			}
		}
	}
	rateLimitMgr, err := buildRateLimitManager(cfg)
	if err != nil {
		return err
	}
	if rateLimitMgr.Enabled() {
		log.Info("Shared API rate limiter enabled",
			"globalQPS", cfg.RateLimitGlobalQPS,
			"globalIPQPS", cfg.RateLimitGlobalIPQPS,
			"globalAPIQPS", cfg.RateLimitGlobalAPIQPS,
			"nonBlocking", cfg.RateLimitAPINonBlocking,
			"trustProxyHeaders", cfg.RateLimitTrustProxyHeaders,
			"trustedProxies", len(cfg.RateLimitTrustedProxies),
			"httpRules", len(cfg.RateLimitHTTPRules),
			"rpcRules", len(cfg.RateLimitRPCRules),
		)
	} else {
		log.Info("Shared API rate limiter disabled")
	}
	if err := validateMetricsConfig(cfg); err != nil {
		return err
	}
	if cfg.MetricsEnabled {
		enableMetrics()
	}
	snapshotETL, err := snapshotETLOptions(ctx)
	if err != nil {
		return err
	}
	snapshotETL = applyRuntimeSnapshotETLDefaults(snapshotETL)
	historyCompressionFormat, err := applyRuntimeHistoryCompression(ctx)
	if err != nil {
		return err
	}
	historyCatchupMode, err := runtimeHistoryCatchupMode(ctx)
	if err != nil {
		return err
	}
	historyReads, err := runtimeHistorySharedReadOptions(ctx)
	if err != nil {
		return err
	}
	historyBacklog, err := runtimeHistoryBacklogOptions(ctx)
	if err != nil {
		return err
	}
	historyReadersOnly, err := runtimeHistoryReadersOnly()
	if err != nil {
		return err
	}
	rawdb.SetStateHistoryBlockDedup(ctx.Bool(historyBlockDedupFlag.Name))
	rawdb.SetStateHistoryCrossBlockDedup(ctx.Bool(historyCrossBlockDedupFlag.Name))
	if err := validateSyncImportBatch(cfg.SyncImportBatch); err != nil {
		return err
	}
	nodeLog.Info("History pipeline configured",
		"catchup", historyCatchupMode,
		"compression", historyCompressionFormat,
		"blockDedup", ctx.Bool(historyBlockDedupFlag.Name),
		"crossDedup", ctx.Bool(historyCrossBlockDedupFlag.Name),
		"chunkCache", historyReads.ChunkCache)
	nodeLog.Debug("History pipeline details",
		"sharedReadWorkers", historyReads.Workers,
		"crossDedupBucketBlocks", rawdb.StateHistoryChunkBucketBlocks,
		"compressHistory", true,
		"compressLatest", true)
	dbPath := chainDataDir(cfg.DataDir)

	// In dev mode, parse witness key early so we can build the genesis with it
	var devWitnessKey *ecdsa.PrivateKey
	if ctx.Bool("dev") {
		key, err := parseWitnessKey(ctx)
		if err != nil {
			return fmt.Errorf("dev mode requires --witness.key: %w", err)
		}
		devWitnessKey = key
	}

	genesis, err := makeGenesis(ctx)
	if err != nil {
		return err
	}
	if ctx.Bool("dev") {
		witnessAddr := crypto.PubkeyToAddress(&devWitnessKey.PublicKey)
		genesis = makeDevGenesis(witnessAddr, ctx.Bool("dev.full-features"), ctx.Int64("dev.maintenance-interval"))
		nodeLog.Info("Dev genesis configured", "witness", witnessAddr)
	}
	if ctx.String("genesis") != "" {
		nodeLog.Info("Custom genesis loaded",
			"chain", genesis.Config.ChainID,
			"p2pVersion", genesis.Config.P2PVersion,
			"witnesses", len(genesis.Witnesses),
			"accounts", len(genesis.Accounts))
	}
	stateSnapshotDir := snapshotDir(ctx, cfg.DataDir)
	var snapshotWriterLock *flock.Flock
	releaseSnapshotWriterLock := func() {
		if snapshotWriterLock != nil {
			_ = snapshotWriterLock.Close()
			snapshotWriterLock = nil
		}
	}
	if stateSnapshotDir != "" {
		snapLock, lockErr := acquireRuntimeSnapshotWriterLock(stateSnapshotDir)
		if lockErr != nil {
			return lockErr
		}
		snapshotWriterLock = snapLock
	}
	if err := bootstrapRuntimeSnapshot(ctx); err != nil {
		releaseSnapshotWriterLock()
		return err
	}

	latestCacheBytes, err := stateLatestCacheSizeBytes(ctx.Int(stateLatestCacheFlag.Name))
	if err != nil {
		releaseSnapshotWriterLock()
		return err
	}
	cacheMiB, handles, tune, err := makePebbleConfig(ctx)
	if err != nil {
		releaseSnapshotWriterLock()
		return err
	}
	db, historyPath, err := openDirectHistoryRuntime(ctx, cfg.DataDir, dbPath, cacheMiB, handles, tune)
	if err != nil {
		releaseSnapshotWriterLock()
		return err
	}
	if err := ensurePagedDelegationLayout(db); err != nil {
		releaseSnapshotWriterLock()
		return errors.Join(err, db.Close())
	}
	nodeLog.Debug("History writes use independent database", "dir", historyPath)
	var ancientStore *rawdbfreezer.Freezer
	var stateSnapshotManager *statesnapshots.Manager
	var storesCloseOnce sync.Once
	var storesCloseErr error
	closeStores := func() {
		storesCloseOnce.Do(func() {
			if stateSnapshotManager != nil {
				if err := closeRuntimeStore("state snapshots", stateSnapshotManager.Close); err != nil {
					storesCloseErr = errors.Join(storesCloseErr, err)
					nodeLog.Error("State snapshots close failed", "err", err)
				}
				stateSnapshotManager = nil
			}
			if snapshotWriterLock != nil {
				if err := snapshotWriterLock.Close(); err != nil {
					storesCloseErr = errors.Join(storesCloseErr, err)
					nodeLog.Error("State snapshots lock close failed", "err", err)
				}
				snapshotWriterLock = nil
			}
			if ancientStore != nil {
				if err := closeRuntimeStore("ancient database", ancientStore.Close); err != nil {
					storesCloseErr = errors.Join(storesCloseErr, err)
					nodeLog.Error("Ancient database close failed", "err", err)
				}
				ancientStore = nil
			}
			if err := closeRuntimeStore("chaindata", db.Close); err != nil {
				storesCloseErr = errors.Join(storesCloseErr, err)
				nodeLog.Error("Chaindata close failed", "err", err)
			}
		})
	}

	freezerCfg := makeFreezerConfig(ctx)
	ancientReader := rawdb.AncientReader(rawdb.NoopAncient{})
	ancientPath := ancientDataDir(cfg.DataDir)
	if shouldOpenFreezer(ancientPath, freezerCfg) {
		ancientStore, err = rawdbfreezer.NewFreezer(ancientPath, "", false, freezerTableSize, chainfreezer.FreezerTableSet())
		if err != nil {
			closeStores()
			return fmt.Errorf("open freezer: %w", err)
		}
		ancientReader = rawdb.NewFreezerReader(ancientStore)
	}
	eventLogVersion, err := snapshotEventLogBuildVersion(ctx)
	if err != nil {
		closeStores()
		return err
	}
	nodeLog.Debug("Event-log snapshot writer configured", "version", eventLogVersion)
	if snapshotETL.TempDir == "" {
		stats, cleanupErr := rawdbetl.CleanupStaleCollectors(filepath.Join(stateSnapshotDir, "etl"))
		if cleanupErr != nil {
			nodeLog.Warn("Stale snapshot ETL cleanup failed", "dir", filepath.Join(stateSnapshotDir, "etl"), "err", cleanupErr)
		} else if stats.Directories != 0 {
			nodeLog.Info("Cleaned stale snapshot ETL scratch",
				"dir", filepath.Join(stateSnapshotDir, "etl"),
				"dirs", stats.Directories,
				"files", stats.Files,
				"size", log.Bytes(uint64(stats.Bytes)))
		}
	}
	if stats, cleanupErr := statesnapshots.CleanupStaleTempFiles(stateSnapshotDir, statesnapshots.DefaultStaleTempFileAge); cleanupErr != nil {
		nodeLog.Warn("Stale snapshot temp cleanup failed", "dir", stateSnapshotDir, "err", cleanupErr)
	} else if stats.Files != 0 {
		nodeLog.Info("Cleaned stale snapshot temp files",
			"dir", stateSnapshotDir,
			"files", stats.Files,
			"size", log.Bytes(uint64(stats.Bytes)),
			"minAge", log.Duration(statesnapshots.DefaultStaleTempFileAge))
	}
	if stats, cleanupErr := statesnapshots.CleanupOrphanRoutingFiles(context.Background(), stateSnapshotDir, statesnapshots.DefaultStaleTempFileAge); cleanupErr != nil {
		nodeLog.Warn("Orphan routing cleanup failed", "dir", stateSnapshotDir, "err", cleanupErr)
	} else if stats.Files != 0 {
		nodeLog.Info("Cleaned orphan routing files",
			"dir", stateSnapshotDir,
			"files", stats.Files,
			"size", log.Bytes(uint64(stats.Bytes)),
			"minAge", log.Duration(statesnapshots.DefaultStaleTempFileAge))
	}
	// One process-wide verification cache connects the trusted handoff from
	// cold-history/freezer builders to the live snapshot reader. Keeping the
	// manager on a private cache would force it to replay freshly built event-log
	// segments before the direct V2 freezer could consume their coverage.
	chainFreezerVerificationCache := statesnapshots.NewChainFreezerVerificationCache(stateSnapshotDir)
	if err := chainFreezerVerificationCache.LoadError(); err != nil {
		nodeLog.Warn("Freezer verify cache ignored (rebuilding)", "err", err)
	}
	stateSnapshotManager, err = statesnapshots.OpenManagerWithChainVerificationCache(stateSnapshotDir, chainFreezerVerificationCache)
	if err != nil {
		closeStores()
		return fmt.Errorf("open state snapshots: %w", err)
	}
	snapshotHeapBudget := statesnapshots.ApplySnapshotHeapCacheBudgetForRuntime()
	stateSnapshotManager.EnableImmutableReadCache(snapshotHeapBudget.ImmutableReadCache)
	ancientReader = rawdb.NewFallbackAncientReader(ancientReader, stateSnapshotManager)

	// Setup genesis (idempotent)
	chainConfig, genesisHash, err := core.SetupGenesisBlockWithAncient(db, ancientReader, genesis)
	if err != nil {
		closeStores()
		return fmt.Errorf("setup genesis: %w", err)
	}

	// Apply operator-supplied flat temporal-state retention settings
	// (--prune.mode / [history] in --config). Done after SetupGenesisBlock
	// because it returns a pointer into genesis.Config we now mutate.
	// HistoryMode is operator-level (not consensus-relevant) so this
	// mutation is safe.
	if err := applyHistoryConfig(ctx, chainConfig); err != nil {
		closeStores()
		return err
	}
	domainPrunerActive := shouldEnableDomainStatePruner(chainConfig)
	postingPrune, postingPruneExplicit, err := resolvePostingPruneOption(ctx, postingPruneEnv, postingPruneEnvSet, domainPrunerActive)
	if err != nil {
		closeStores()
		return err
	}
	historyRangePrune, historyRangePruneExplicit, err := resolveHistoryRangePruneOption(ctx, historyRangePruneEnv, historyRangePruneEnvSet, domainPrunerActive)
	if err != nil {
		closeStores()
		return err
	}
	historyRangeQueue, _, err := resolveHistoryRangeQueueOption(ctx, historyRangeQueueEnv, historyRangeQueueEnvSet, historyRangePrune)
	if err != nil {
		closeStores()
		return err
	}
	if postingPrune && postingPruneExplicit && !domainPrunerActive {
		closeStores()
		return errors.New("--prune.posting / GTRON_POSTING_PRUNE requires history enabled")
	}
	if historyRangePrune && historyRangePruneExplicit && !domainPrunerActive {
		closeStores()
		return errors.New("--prune.history-range / GTRON_HISTORY_RANGE_PRUNE requires history enabled")
	}
	if err := ensureHistoryPruneModeLocked(db, chainConfig.EffectiveHistoryMode()); err != nil {
		closeStores()
		return err
	}
	// Snap mode continuously publishes authenticated event-log segments ahead
	// of the direct V2 freezer. Once a complete freezer segment is covered, its
	// receipt rows can omit duplicate logs and reconstruct them from the cold
	// sidecar. Other modes retain self-contained receipts because they do not
	// guarantee that lifecycle.
	freezerCfg.ExternalizeV2ReceiptLogs = chainConfig.EffectiveHistoryMode() == params.HistoryModeSnap && chainConfig.HistoryEnabled
	freezerCfg.BlockExpiryWindow = blockExpiryWindow(chainConfig)
	freezerCfg.DisableStateHistoryIndexExpiryGuard = disableStateHistoryIndexExpiryGuard(chainConfig)
	if ancientStore != nil {
		if err := validateAncientV2PruneMode(chainConfig, ancientStore.V2Coverage()); err != nil {
			closeStores()
			return err
		}
	}
	snapshotCatalogSigningKey, snapshotCatalogSigningEnabled, err := runtimeSnapshotCatalogSigningKey(ctx)
	if err != nil {
		closeStores()
		return err
	}
	snapshotCatalogHistoryMode := chainConfig.EffectiveHistoryMode()
	if snapshotCatalogSigningEnabled && (!chainConfig.HistoryEnabled ||
		(snapshotCatalogHistoryMode != params.HistoryModeSnap && snapshotCatalogHistoryMode != params.HistoryModeArchive)) {
		closeStores()
		return errors.New("--snapshot.catalog-signing-key-file requires snap or archive history mode with history capture enabled")
	}
	snapshotServeEnabled := ctx.Bool("snapshot.serve")
	if snapshotServeEnabled && !snapshotCatalogSigningEnabled {
		closeStores()
		return errors.New("--snapshot.serve requires --snapshot.catalog-signing-key-file so every hosted generation is signed")
	}
	if snapshotServeEnabled {
		port := ctx.Int("snapshot.serve.port")
		if port <= 0 || port > 65535 {
			closeStores()
			return fmt.Errorf("--snapshot.serve.port must be between 1 and 65535, got %d", port)
		}
	}
	snapshotCatalogRetain := ctx.Int("snapshot.catalog-retain")
	if snapshotCatalogRetain <= 0 {
		closeStores()
		return fmt.Errorf("--snapshot.catalog-retain must be positive, got %d", snapshotCatalogRetain)
	}
	snapshotCatalogGrace := ctx.Duration("snapshot.catalog-grace")
	if snapshotCatalogGrace <= 0 {
		closeStores()
		return fmt.Errorf("--snapshot.catalog-grace must be positive, got %s", snapshotCatalogGrace)
	}
	var snapshotCatalogChain *statesnapshots.ChainIdentity
	if snapshotCatalogSigningEnabled {
		identity := snapshotExpectedChainIdentity(chainConfig, genesis, genesisHash, "")
		snapshotCatalogChain = &identity
	}
	// Create blockchain
	stateDBConfig, err := makeStateDatabaseConfig(ctx)
	if err != nil {
		closeStores()
		return err
	}
	sdb := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(db), stateDBConfig)
	bc, err := core.NewBlockChainWithAncient(db, sdb, chainConfig, ancientReader)
	if err != nil {
		closeStores()
		return fmt.Errorf("create blockchain: %w", err)
	}
	bc.SetInternalTransactionPersistence(cfg.SaveInternalTx, cfg.SaveFeaturedInternalTx, cfg.SaveCancelAllUnfreezeV2Details)
	if cfg.SaveFeaturedInternalTx && !cfg.SaveInternalTx {
		nodeLog.Warn("Featured internal txs need --vm.save-internal-tx")
	}
	if cfg.SaveCancelAllUnfreezeV2Details && (!cfg.SaveInternalTx || !cfg.SaveFeaturedInternalTx) {
		nodeLog.Warn("Cancel-all-unfreeze details need internal+featured txs")
	}
	parallelTransferEnabled := false
	if ctx.Bool(execShadowSampleFlag.Name) {
		bc.SetShadowSampleExecution(true)
	}
	if ctx.Bool(execParallelTransfersFlag.Name) {
		parallelTransferEnabled = bc.SetParallelTransferExecution(true)
		if !parallelTransferEnabled {
			nodeLog.Warn("Parallel transfers refused by safety qualification")
		}
	}
	parallelVMRequested := ctx.Bool(execParallelVMFlag.Name)
	parallelVMEnabled := bc.SetParallelVMExecution(parallelVMRequested)
	bc.SetStateLatestCacheSize(latestCacheBytes)
	asyncCommitDepth := 0
	if shouldEnableAsyncCommit(ctx) {
		bc.SetAsyncCommit(true)
		asyncCommitDepth = bc.PipelinedCommitDepth()
	}
	nodeLog.Info("Execution & state configured",
		"trieCache", log.Bytes(uint64(stateDBConfig.CleanTrieCacheSizeBytes)),
		"codeCache", log.Bytes(uint64(stateDBConfig.CodeCacheSizeBytes)),
		"latestCache", log.Bytes(uint64(latestCacheBytes)),
		"storagePreimages", stateDBConfig.RecordStoragePreimages,
		"asyncCommit", asyncCommitDepth,
		"parallelTransfer", parallelTransferEnabled,
		"speculativeVM", parallelVMEnabled)
	if !stateDBConfig.RecordStoragePreimages {
		if hasPreimages, checkErr := rawdb.HasAnyStateStoragePreimages(db); checkErr == nil && hasPreimages {
			nodeLog.Warn("Database contains contract storage preimages (sp1-) while --state.storage-preimages is disabled; new storage writes will not be recorded")
		}
	}
	storagePreimagesCacheBytes := uint64(0)
	if stateDBConfig.RecordStoragePreimages && stateDBConfig.StoragePreimageCacheSizeBytes > 0 {
		storagePreimagesCacheBytes = uint64(stateDBConfig.StoragePreimageCacheSizeBytes)
	}
	nodeLog.Debug("Execution & state details",
		"storageMode", "latest",
		"storagePreimagesCache", log.Bytes(storagePreimagesCacheBytes),
		"saveInternalTx", cfg.SaveInternalTx,
		"saveFeaturedInternalTx", cfg.SaveFeaturedInternalTx,
		"saveCancelAllUnfreezeV2Details", cfg.SaveCancelAllUnfreezeV2Details,
		"speculativeVMRequested", parallelVMRequested,
		"eventLogVersion", eventLogVersion)
	// Create DPoS engine and wire it into the chain for header verification
	// in applyBlock (signature recovery, scheduled-witness match, post-fork
	// timestamp alignment). Without SetEngine, applyBlock skips verification —
	// fine for tests but not for production. Wire it and the read-only cold
	// snapshot readers before --sync.restart-from so offline rewind/replay
	// enforces identical DPoS verification and cold-reader coverage as live sync.
	engine := dpos.New(bc)
	bc.SetEngine(engine)

	bc.SetStateCodeColdHistory(stateSnapshotManager)
	bc.ChainDB().SetChainIndexReader(stateSnapshotManager)
	bc.ChainDB().SetBalanceTraceReader(stateSnapshotManager)
	bc.ChainDB().SetSectionBloomReader(stateSnapshotManager)
	stateSnapshotManager.SetEventLogCanonicalSource(newStateSnapshotChainSource(bc))
	stateSnapshotManager.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(bc.ChainDB()))
	bc.ChainDB().SetEventLogReader(stateSnapshotManager)
	if manifest := stateSnapshotManager.Manifest(); manifest != nil {
		nodeLog.Info("State snapshots loaded",
			"segments", len(manifest.Segments),
			"fromTx", manifest.VisibleTxStart,
			"toTx", manifest.VisibleTxEnd,
			"dir", stateSnapshotDir)
	}

	if ctx.IsSet("sync.restart-from") {
		target := ctx.Uint64("sync.restart-from")
		var restartAncient rawdb.AncientWriter
		if ancientStore != nil {
			restartAncient = ancientStore
		}
		lastProgress := uint64(0)
		nodeLog.Info("Historical sync restart requested", "target", target, "head", bc.CurrentBlock().Number())
		if err := bc.RestartSyncFromHeightWithOptions(target, genesis, restartAncient, func(p core.RestartSyncProgress) {
			switch p.Phase {
			case "replay":
				if p.Block == p.Target || p.Block-lastProgress >= 10000 {
					lastProgress = p.Block
					nodeLog.Info("Historical sync restart replaying", "block", p.Block, "target", p.Target)
				}
			default:
				nodeLog.Info("Historical sync restart phase", "phase", p.Phase, "block", p.Block, "target", p.Target)
			}
		}, core.RestartSyncOptions{RequireIncremental: ctx.Bool(syncRestartRequireIncrementalFlag.Name)}); err != nil {
			// A failed --sync.restart-from leaves a partial materialized image.
			// Drain in-flight async commit/flush workers scheduled by earlier
			// replayed blocks before closing Pebble, without calling bc.Close so
			// no additional partial buffer state or head update is flushed; the
			// operator re-runs the command.
			drainAndCloseRestartFailure(bc.WaitForCommitSettled, bc.WaitForFlushSettled, closeStores)
			return err
		}
		nodeLog.Info("Historical sync restart complete", "head", bc.CurrentBlock().Number(), "hash", bc.CurrentBlock().Hash())
		if ctx.Bool(syncRestartOnlyFlag.Name) {
			closeErr := bc.Close()
			closeStores()
			return errors.Join(closeErr, storesCloseErr)
		}
	}
	// Create transaction pool
	pool := newProductionTxPool(bc)

	// Create backend + API server
	backend := core.NewTronBackend(bc, pool)
	backend.SetConstantCallTimeout(time.Duration(cfg.ConstantCallTimeoutMs) * time.Millisecond)
	backend.SetStateColdHistory(stateSnapshotManager)
	if ctx.IsSet(syncReplayStoredToFlag.Name) {
		return runStoredReplay(ctx, bc, chainConfig.HistoryEnabled, func() error {
			closeStores()
			return storesCloseErr
		})
	}
	bc.SetFlushSolidifiedOnClose(true)
	backend.SetMaxLogBlockRange(cfg.RPCMaxLogBlockRange)

	var (
		startupComplete    bool
		netServicesStarted bool
		jrpcLifecycle      *onceStopLifecycle
		broadcaster        *tnet.BroadcastService
		handler            *tnet.TronHandler
		syncService        *tnet.SyncService
		discSvc            *discover.Service
	)
	defer func() {
		if startupComplete {
			return
		}
		var stopJSONRPC func() error
		if jrpcLifecycle != nil {
			stopJSONRPC = jrpcLifecycle.Stop
		}
		var stopDisc func()
		if discSvc != nil {
			stopDisc = discSvc.Stop
		}
		var stopBroadcaster, stopHandler, stopSync func()
		if broadcaster != nil {
			stopBroadcaster = broadcaster.Stop
		}
		if handler != nil {
			stopHandler = handler.Stop
		}
		if syncService != nil {
			stopSync = syncService.Stop
		}
		runStartupFailureTeardown(startupTeardownHooks{
			netServicesStarted: netServicesStarted,
			stopBroadcaster:    stopBroadcaster,
			stopHandler:        stopHandler,
			stopSyncService:    stopSync,
			stopDiscovery:      stopDisc,
			stopJSONRPC:        stopJSONRPC,
			closeBlockchain:    bc.Close,
			closeStores:        closeStores,
		})
	}()

	var apiServer *tronapi.Server
	if apiCfg.HTTPPort > 0 {
		apiServer = tronapi.NewServerWithOptions(backend, apiCfg.HTTPPort, tronapi.ServerOptions{
			Addr:               apiCfg.HTTPAddr,
			RateLimiter:        rateLimitMgr,
			MaxRequestSize:     cfg.RPCMaxRequestSize,
			CORSAllowedOrigins: apiCfg.HTTPCORSAllowed,
			WriteTimeout:       apiCfg.HTTPWriteTimeout,
		})
	}
	var jrpcServer *jsonrpc.Server
	if apiCfg.JSONRPCPort > 0 {
		jrpcServer = jsonrpc.NewServerWithOptions(backend, apiCfg.JSONRPCPort, jsonrpc.ServerOptions{
			Addr: apiCfg.JSONRPCAddr,
			LogQueryLimits: jsonrpc.LogQueryLimits{
				MaxBlockRange: cfg.RPCMaxLogBlockRange,
				MaxSubTopics:  cfg.RPCMaxLogSubTopics,
				MaxAddresses:  apiCfg.RPCMaxLogAddresses,
			},
			MaxBatchSize:       cfg.RPCMaxBatchSize,
			MaxResponseSize:    cfg.RPCMaxResponseSize,
			MaxRequestSize:     cfg.RPCMaxRequestSize,
			MaxFilters:         apiCfg.RPCMaxFilters,
			MaxFilterItems:     apiCfg.RPCMaxFilterItems,
			RateLimiter:        rateLimitMgr,
			CORSAllowedOrigins: apiCfg.RPCCORSAllowed,
			WriteTimeout:       apiCfg.RPCTimeout,
			WSMaxConns:         apiCfg.RPCWSMaxConns,
			WSMaxSubsPerConn:   apiCfg.RPCWSMaxSubsPerConn,
			WSPingInterval:     apiCfg.RPCWSPingInterval,
		})
		jrpcLifecycle = newOnceStopLifecycle(jrpcServer)
	}
	var grpcServer *grpcapi.Server
	if apiCfg.GRPCPort > 0 {
		grpcServer = grpcapi.NewServerWithOptions(backend, formatServerListenAddr(apiCfg.GRPCAddr, apiCfg.GRPCPort), grpcapi.ServerOptions{
			MaxConcurrentStreams: uint32(cfg.GRPCMaxConcurrentStreams),
			RateLimiter:          rateLimitMgr,
		})
	}

	// Create P2P layer
	broadcaster = tnet.NewBroadcastService(nil)
	handler = tnet.NewTronHandler(bc, pool, broadcaster)
	handler.SetPbftAgreeNodeCount(cfg.PbftAgreeNodeCount)
	syncService = tnet.NewSyncService(bc, handler)
	if ctx.IsSet("sync.stop-at") {
		stopHeight := ctx.Uint64("sync.stop-at")
		if bc.CurrentBlock().Number() > stopHeight {
			return fmt.Errorf("--sync.stop-at %d is below current head %d", stopHeight, bc.CurrentBlock().Number())
		}
		syncService.SetStopAtHeight(stopHeight)
		nodeLog.Info("Sync stop height configured", "target", stopHeight)
	}
	handler.SetSyncService(syncService)

	nodeID, err := node.LoadOrCreateNodeID(cfg.DataDir)
	if err != nil {
		return fmt.Errorf("load node ID: %w", err)
	}

	networkID := resolveNetworkID(genesis)

	externalIP := strings.TrimSpace(cfg.ExternalIP)
	externalIPv6 := strings.TrimSpace(cfg.ExternalIPv6)
	if err := validateExternalIPs(externalIP, externalIPv6); err != nil {
		return err
	}
	if !cfg.EnableIPv6 && externalIPv6 != "" {
		nodeLog.Warn("Ignoring --external.ipv6 because --p2p.enable-ipv6 is disabled", "ipv6", externalIPv6)
		externalIPv6 = ""
	}
	if err := validateDNSTreeURLs(cfg.DNSTreeURLs); err != nil {
		return err
	}
	isCustomOrDev := ctx.String("genesis") != "" || ctx.Bool("dev")
	if externalIP == "" {
		if !isCustomOrDev {
			probeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if detected := p2p.DetectExternalIPv4(probeCtx); detected != "" {
				externalIP = detected
				nodeLog.Info("Auto-detected P2P external IPv4", "ip", externalIP)
			}
			cancel()
		}
		if externalIP == "" {
			externalIP = "127.0.0.1"
			nodeLog.Warn("P2P external IP unset (loopback)",
				"advertised", externalIP,
				"hint", "set --external.ip for inbound peers")
		}
	}
	if cfg.EnableIPv6 && externalIPv6 == "" && !isCustomOrDev {
		probeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if detected := p2p.DetectExternalIPv6(probeCtx); detected != "" {
			externalIPv6 = detected
			nodeLog.Info("Auto-detected P2P external IPv6", "ip", externalIPv6)
		}
		cancel()
	}

	// Construct Kademlia discovery service. The UDP port mirrors the TCP P2P
	// port unless --discover.port was set explicitly. SetOnNewPeer is patched
	// in below once p2pServer exists.
	discoverPort := cfg.DiscoverPort
	if discoverPort == 0 {
		discoverPort = cfg.P2PPort
	}
	discSvc, err = discover.NewServiceWithIPv6(
		fmt.Sprintf(":%d", discoverPort), nodeID, networkID, cfg.EnableIPv6, nil,
	)
	if err != nil {
		return fmt.Errorf("create discovery service: %w", err)
	}
	discSvc.SetEnableIPv6(cfg.EnableIPv6)
	if externalIP != "" {
		discSvc.SetExternalIP(externalIP)
	}
	if externalIPv6 != "" {
		discSvc.SetExternalIPv6(externalIPv6)
	}
	discSvc.SetTablePath(filepath.Join(cfg.DataDir, "p2p-discover-nodes.json"))

	// Built-in bootstrap nodes and DNS discovery trees are fed into discovery /
	// P2P servers so the node can find peers even when no --seednode is set or
	// all of them are rate-limited. Skipped for private chains (--genesis / --dev).
	var bootstrapNodes []string
	var dnsTreeURLs []string
	switch {
	case isCustomOrDev || cfg.FastForward:
		// private/dev chain or isolated SR fast-forward relay — leave defaults empty
	case ctx.Bool("testnet"):
		bootstrapNodes = params.NileBootstrapNodes
		dnsTreeURLs = params.NileDNSTreeURLs
	default:
		bootstrapNodes = params.MainnetBootstrapNodes
		dnsTreeURLs = params.MainnetDNSTreeURLs
	}
	if len(cfg.DNSTreeURLs) > 0 {
		dnsTreeURLs = cfg.DNSTreeURLs
	}

	activeNodes := cfg.ActiveNodes
	if !ctx.Bool("witness") {
		activeNodes = mergeActiveNodes(cfg.ActiveNodes, cfg.FastForwardNodes)
	}
	p2pServer := p2p.NewServer(p2p.ServerConfig{
		ListenAddr:           fmt.Sprintf(":%d", cfg.P2PPort),
		MaxPeers:             cfg.MaxPeers,
		SeedNodes:            cfg.SeedNodes,
		ActiveNodes:          activeNodes,
		PassiveNodes:         cfg.PassiveNodes,
		TrustIPs:             mergeActiveNodes(cfg.TrustIPs, cfg.FastForwardNodes),
		MinActiveConnections: cfg.MinActiveConnections,
		MaxOutboundPeers:     cfg.MaxOutboundPeers,
		InboundBanDuration:   cfg.InboundBanDuration,
		DisconnectionPolicy:  cfg.DisconnectionPolicy,
		NodeDetectEnable:     cfg.NodeDetectEnable,
		DNSTreeURLs:          dnsTreeURLs,
		EnableIPv6:           cfg.EnableIPv6,
		BootstrapNodes:       bootstrapNodes,
		Discovery:            discSvc,
		PeerCachePath:        filepath.Join(cfg.DataDir, "p2p-peers"),
		NodeID:               nodeID,
		NetworkID:            networkID,
		ExternalIP:           externalIP,
		ExternalIPv6:         externalIPv6,
		Port:                 int32(cfg.P2PPort),
	}, handler)
	// onNewPeer fires on every pong, including from already-connected peers.
	// The server suppresses dial-throttle noise while retaining real failures
	// at debug level so low-peer incidents are diagnosable.
	discSvc.SetOnNewPeer(p2pServer.AddDiscoveredPeer)
	handler.SetServer(p2pServer)

	var witnessKey *ecdsa.PrivateKey
	var witnessAddr tcommon.Address
	if ctx.Bool("witness") {
		if devWitnessKey != nil {
			witnessKey = devWitnessKey
		} else {
			witnessKey, err = parseWitnessKey(ctx)
			if err != nil {
				return fmt.Errorf("witness key: %w", err)
			}
		}
		witnessAddr = crypto.PubkeyToAddress(&witnessKey.PublicKey)
	}
	if cfg.WitnessAddress != "" {
		witnessAddr, err = parseWitnessAddress(cfg.WitnessAddress)
		if err != nil {
			return err
		}
	}
	var relayService *tnet.RelayService
	if cfg.FastForward || len(cfg.FastForwardNodes) > 0 {
		relayService = tnet.NewRelayService(bc, handler, tnet.RelayConfig{
			FastForward:       cfg.FastForward,
			FastForwardNodes:  cfg.FastForwardNodes,
			MaxFastForwardNum: cfg.MaxFastForwardNum,
			WitnessKey:        witnessKey,
			WitnessAddress:    witnessAddr,
		})
		handler.SetRelayService(relayService)
		bc.AddMaintenanceHook(relayService.OnMaintenance)
	}
	broadcaster.SetPeersFunc(handler.SyncedPeers)
	handler.StartKeepAlive()
	syncService.Start()
	broadcaster.Start()
	netServicesStarted = true
	backend.SetTxBroadcaster(broadcaster)
	backend.SetPeerLister(func() []*tronapi.PeerInfo {
		peers := handler.HandshakedPeers()
		result := make([]*tronapi.PeerInfo, 0, len(peers))
		for _, p := range peers {
			host, portStr, err := net.SplitHostPort(p.ID())
			if err != nil {
				continue
			}
			port, _ := strconv.Atoi(portStr)
			result = append(result, &tronapi.PeerInfo{Host: host, Port: port})
		}
		return result
	})
	backend.SetSyncInfoProvider(func() tronapi.SyncInfo {
		status := syncService.Status()
		info := tronapi.SyncInfo{
			Active:                status.Active,
			Paused:                status.Paused,
			PeerCount:             handler.HandshakedPeerCount(),
			SyncPeerCount:         status.SyncPeerCount,
			TargetHead:            status.TargetHead,
			AppliedTip:            status.AppliedTip,
			SessionBlocks:         status.SessionBlocks,
			SessionTransactions:   status.SessionTransactions,
			Remaining:             status.Remaining,
			Inflight:              status.Inflight,
			BufferedBlocks:        status.BufferedBlocks,
			BufferedBytes:         status.BufferedBytes,
			FetchBackpressured:    status.FetchBackpressured,
			HistoryBacklog:        historyBacklogSyncInfo(status.HistoryBacklog),
			RequestedBlocks:       status.RequestedBlocks,
			RetryBlocks:           status.RetryBlocks,
			RetainedDecodedBlocks: status.RetainedDecodedBlocks,
			RetainedDecodedBytes:  status.RetainedDecodedBytes,
			PauseBlock:            status.PauseBlock,
			LastPeerFailure:       status.LastPeerFailure,
		}
		if !status.PauseTime.IsZero() {
			info.PauseTime = status.PauseTime.UTC().Format(time.RFC3339Nano)
		}
		if status.PauseError != nil {
			info.PauseError = status.PauseError.Error()
		}
		if !status.LastPeerFailureTime.IsZero() {
			info.LastPeerFailureTime = status.LastPeerFailureTime.UTC().Format(time.RFC3339Nano)
		}
		return info
	})

	// Wire PBFT hooks before node start so commit results are validated and
	// local PREPREPARE transitions run when blocks/maintenance apply on any node.
	pbftDataSync := handler.PbftDataSync()
	bc.AddBlockHook(pbftDataSync.ProcessOnBlock)
	bc.AddPBFTBlockHook(handler.PbftHandler().OnBlockAppliedWithEpoch)
	bc.AddPBFTMaintenanceHook(handler.PbftHandler().OnMaintenanceWithEpoch)

	// Create node and register services
	stack, err := node.New(cfg)
	if err != nil {
		return err
	}
	stack.RegisterLifecycle(p2pServer)
	if snapshotServeEnabled {
		addr := strings.TrimSpace(ctx.String("snapshot.serve.addr"))
		if addr == "" {
			addr = "127.0.0.1"
		}
		stack.RegisterLifecycle(statesnapshots.NewHTTPServer(statesnapshots.HTTPServerConfig{
			Addr: net.JoinHostPort(addr, strconv.Itoa(ctx.Int("snapshot.serve.port"))),
			Dir:  stateSnapshotDir,
		}))
	}
	if apiServer != nil {
		stack.RegisterLifecycle(apiServer)
	}
	if jrpcLifecycle != nil {
		stack.RegisterLifecycle(jrpcLifecycle)
	}
	if grpcServer != nil {
		stack.RegisterLifecycle(grpcServer)
	}
	if cfg.PProfPort > 0 {
		addr := cfg.PProfAddr
		if addr == "" {
			addr = "127.0.0.1"
		}
		stack.RegisterLifecycle(debugapi.NewServer(fmt.Sprintf("%s:%d", addr, cfg.PProfPort)))
	}
	if cfg.MetricsEnabled {
		stack.RegisterLifecycle(metricsapi.NewNodeCollector(metricsapi.NodeSources{
			RefreshMaintenanceMetrics: rawdbfreezer.RefreshV2WorkMetrics,
			HeadBlock: func() uint64 {
				return bc.CurrentBlock().Number()
			},
			SolidifiedBlock: func() int64 {
				return bc.DynProps().LatestSolidifiedBlockNum()
			},
			LowestBlock: bc.LowestBlockNum,
			MuHashHeadBlock: func() uint64 {
				if head, ok, err := rawdb.ReadStateCommitmentHead(bc.DB()); err == nil && ok {
					return head.BlockNum
				}
				return 0
			},
			ConnectedPeers:      p2pServer.PeerCount,
			HandshakedPeers:     handler.HandshakedPeerCount,
			PendingTransactions: pool.Count,
			Syncing:             syncService.IsSyncing,
			SyncRemainingBlocks: syncService.SyncRemainingBlocks,
			P2PTraffic: func() (int64, int64, int64, int64, int64, int64, int64, int64) {
				tcp, udp := p2p.TrafficStatsSnapshot()
				return tcp.InBytes, tcp.OutBytes, tcp.InPackets, tcp.OutPackets,
					udp.InBytes, udp.OutBytes, udp.InPackets, udp.OutPackets
			},
			APIRateLimitStats: func() metricsapi.APIRateLimitSnapshot {
				if rateLimitMgr == nil {
					return metricsapi.APIRateLimitSnapshot{}
				}
				st := rateLimitMgr.Stats()
				return metricsapi.APIRateLimitSnapshot{
					AllowedTotal:      st.AllowedTotal,
					RejectedEndpoint:  st.RejectedEndpointTotal,
					RejectedGlobalIP:  st.RejectedGlobalIPTotal,
					RejectedGlobal:    st.RejectedGlobalTotal,
					HTTPAllowed:       st.HTTPAllowed,
					HTTPRejected:      st.HTTPRejected,
					JSONRPCAllowed:    st.JSONRPCAllowed,
					JSONRPCRejected:   st.JSONRPCRejected,
					GRPCAllowed:       st.GRPCAllowed,
					GRPCRejected:      st.GRPCRejected,
					GlobalIPCacheSize: st.GlobalIPCacheSize,
				}
			},
		}))
		chainMetrics := metricsapi.NewChainMetrics()
		bc.AddBlockHook(chainMetrics.ObserveBlock)
		bc.SetWitnessSetObserver(chainMetrics.ObserveWitnessSet)
		stack.RegisterLifecycle(metricsapi.NewServerWithChainMetrics(fmt.Sprintf("%s:%d", cfg.MetricsAddr, cfg.MetricsPort), chainMetrics))
	}
	stack.RegisterLifecycle(handler.PbftHandler())
	stack.RegisterLifecycle(pbftDataSync)

	chainLookupPruneLifecycleWired := false
	sectionBloomPruneLifecycleWired := false
	balanceTracePruneLifecycleWired := false
	retiredPruneLifecycleWired := false
	heavyWorkGate := maintenance.NewHeavyWorkGateWithCooldownAfter(heavyWorkRecoveryCooldown, heavyWorkCooldownMinDuration)
	historyResources := newRuntimeHistoryResources(db, dbPath, snapshotETL.BufferLimit)
	// Register before consumers: node shutdown stops them before the sampler,
	// and failed startup unwinds the sampler before the stores are closed.
	stack.RegisterLifecycle(historyResources)
	historyLoadProbe := historyResources.sampleLoad
	historyParallelReady := historyResources.parallelReady
	heavyWorkGate.SetAdmissionCheck(func() bool {
		return !historyResources.enginePressure().HardLimitReached(time.Now())
	})
	var domainLifecycle *statepruning.SnapshotLifecycle
	var chainFreezerSnapshotBuild statepruning.ChainFreezerBuildFunc
	if shouldEnableChainFreezerSnapshotBuilder(chainConfig, ancientStore != nil, freezerCfg.Enabled) {
		chainFreezerSnapshotBuild = func() (statesnapshots.ChainFreezerSnapshotPassResult, error) {
			return statesnapshots.BuildChainFreezerSnapshotPass(ancientStore, bc.ChainDB(), statesnapshots.ChainFreezerSnapshotConfig{
				Dir:               stateSnapshotDir,
				BuildEventLogs:    true,
				EventLogVersion:   eventLogVersion,
				HeavyWorkGate:     heavyWorkGate,
				VerificationCache: chainFreezerVerificationCache,
			})
		}
	}
	if shouldEnableDomainStatePruner(chainConfig) {
		prunePolicy := domainStatePrunePolicy(chainConfig, domainStateReorgWindow)
		maxDeferredHistoryBlocks := maxDeferredColdHistoryBlocks(prunePolicy.HistoryWindow)
		syncHistoryBuildAdmission := newSyncImporterMaintenanceAdmission(30 * time.Second)
		historyMode := chainConfig.EffectiveHistoryMode()
		coldStateSnapshotsEnabled := (historyMode == params.HistoryModeSnap || historyMode == params.HistoryModeArchive) && chainConfig.HistoryEnabled
		if historyBacklog.enabled && !coldStateSnapshotsEnabled {
			return fmt.Errorf("history backlog admission requires enabled cold state history")
		}
		var pressureProbe func(context.Context) (statesnapshots.HistoryPressure, error)
		var pressureLimits historyPressureLimits
		if coldStateSnapshotsEnabled {
			probe, limits, err := makeRuntimeHistoryPressure(ctx, db, dbPath, stateSnapshotDir, snapshotETL.TempDir)
			if err != nil {
				return err
			}
			pressureProbe, pressureLimits = probe.read, limits
		}
		buildDerivedSnapshots := historyMode == params.HistoryModeSnap
		buildEventLogSnapshots := shouldBuildEventLogSnapshots(chainConfig)
		historyDataset := statesnapshots.SegmentDatasetStateDomainChange
		var syncEventLogTargetBlock func() (uint64, bool, bool)
		if buildDerivedSnapshots && freezerCfg.Enabled && freezerCfg.V2Enabled && freezerCfg.DirectV2 &&
			freezerCfg.ExternalizeV2ReceiptLogs && ancientStore != nil && freezerCfg.V2SegmentBlocks > 0 {
			syncEventLogTargetBlock = makeSyncEventLogTargetBlock(ancientStore, freezerCfg.V2SegmentBlocks, freezerCfg.V2PromotionAllowed)
		}
		var chainLookupPrune statepruning.ChainLookupPruneFunc
		var sectionBloomPrune statepruning.SectionBloomPruneFunc
		var balanceTracePrune statepruning.BalanceTracePruneFunc
		if shouldEnableChainLookupPruner(chainConfig) {
			chainLookupPrune = func() (*statesnapshots.PruneHotChainLookupResult, error) {
				manifest, err := statesnapshots.LoadProductionManifestReadOnly(stateSnapshotDir)
				if err != nil {
					if os.IsNotExist(err) {
						return nil, nil
					}
					return nil, err
				}
				return statesnapshots.PruneHotChainLookupsWithProgress(rawdb.NewChainDB(db, ancientReader), stateSnapshotDir, manifest)
			}
			sectionBloomPrune = func() (*statesnapshots.PruneHotSectionBloomResult, error) {
				manifest, err := statesnapshots.LoadProductionManifestReadOnly(stateSnapshotDir)
				if err != nil {
					if os.IsNotExist(err) {
						return nil, nil
					}
					return nil, err
				}
				return statesnapshots.PruneHotSectionBloomsWithProgress(rawdb.NewChainDB(db, ancientReader), stateSnapshotDir, manifest)
			}
			balanceTracePrune = func() (*statesnapshots.PruneHotBalanceTraceResult, error) {
				manifest, err := statesnapshots.LoadProductionManifestReadOnly(stateSnapshotDir)
				if err != nil {
					if os.IsNotExist(err) {
						return nil, nil
					}
					return nil, err
				}
				return statesnapshots.PruneHotBalanceTracesWithProgress(db, stateSnapshotDir, manifest)
			}
		}
		// A full directory sweep cannot race ordinary block/solid flush writes.
		// Keep it offline; the separately fenced bounded posting worker remains
		// controlled by postingPrune below.
		var fullIndexPrune statepruning.StateChangeIndexPruneFunc
		statesnapshots.SetOmitV12HistoryIndex(ctx.Bool(snapshotOmitV12IndexFlag.Name))
		statesnapshots.SetCompactRoutingV2Enabled(ctx.Bool(snapshotCompactRoutingV2Flag.Name))
		steadyMinBlocks, steadyMinTxNums := steadyColdHistoryMinBatch(prunePolicy.HistoryWindow)
		domainLifecycle = statepruning.NewSnapshotLifecycle(newDomainPrunerChainSource(bc, syncService), statepruning.SnapshotLifecycleConfig{
			ReadersOnly: historyReadersOnly,
			Snapshot: statesnapshots.Config{
				Dir:                         stateSnapshotDir,
				Enabled:                     coldStateSnapshotsEnabled,
				HistoryDataset:              historyDataset,
				HistoryWindow:               prunePolicy.HistoryWindow,
				MinSteadyBatchBlocks:        steadyMinBlocks,
				MinSteadyBatchTxNums:        steadyMinTxNums,
				ETL:                         snapshotETL,
				CatchupBuildMinInterval:     snapshotCatchupBuildInterval,
				HistoryCatchupMode:          historyCatchupMode,
				HistorySharedReadWorkers:    historyReads.Workers,
				HistorySharedChunkCache:     historyReads.ChunkCache,
				HistoryReferenceContainer:   historyReads.ReferenceContainer,
				HistoryReadResourceProbe:    historyResources.sharedReadResources,
				HistoryLoadProbe:            historyLoadProbe,
				HistoryRecoveryLoadProbe:    historyResources.postingPressure,
				ParallelHistoryEventReady:   historyParallelReady,
				BusyHistoryBuildReady:       historyResources.busyBuildReady,
				CatchupUnthrottledLagBlocks: prunePolicy.HistoryWindow,
				CatchupHeavyWorkCooldown:    snapshotCatchupHeavyWorkCooldown,
				HeavyWorkGate:               heavyWorkGate,
				HistoryPressureProbe:        pressureProbe,
				HistoryPressureHotBytes:     pressureLimits.hot,
				HistoryPressureFreeBytes:    pressureLimits.free,
				MinHistoryBuildFreeBytes:    pressureLimits.minimum,
				MaxCompactionPasses:         1,
				BuildSectionBlooms:          buildDerivedSnapshots,
				BuildBalanceTraces:          buildDerivedSnapshots,
				BuildEventLogs:              buildEventLogSnapshots,
				CompactEventLogs:            buildEventLogSnapshots && ctx.Bool(snapshotCompactEventLogsFlag.Name),
				UpgradeHistoryAccessorsV12:  ctx.Bool(snapshotUpgradeHistoryAccessorsV12Flag.Name),
				OmitV12HistoryIndex:         ctx.Bool(snapshotOmitV12IndexFlag.Name),
				CompactRoutingV2:            ctx.Bool(snapshotCompactRoutingV2Flag.Name),
				UpgradeHistoryV7:            ctx.Bool(snapshotUpgradeHistoryV7Flag.Name),
				EventLogVersion:             eventLogVersion,
				EventLogTxHashResolver:      statesnapshots.NewChainDBEventLogTxHashResolver(bc.ChainDB()),
				ColdChainVerificationCache:  chainFreezerVerificationCache,
				CatalogSigningKey:           snapshotCatalogSigningKey,
				CatalogChain:                snapshotCatalogChain,
				// LatestBuildBlocks controls how often latest-dataset snapshots
				// (accounts, KV, commitment-branch, etc.) are rebuilt; all latest
				// datasets share this single coarse cadence. Ordinary non-seeding
				// nodes disable periodic full-keyspace latest builds by default
				// unless snapshot catalog signing is enabled or the operator sets
				// --snapshot.latest-build-blocks explicitly.
				LatestBuildBlocks:            runtimeSnapshotLatestBuildBlocks(ctx, snapshotCatalogSigningEnabled),
				DeferLatestBuildWhileSyncing: true,
				// Periodic sync-time rotation is disabled until immutable-base point
				// reads and full-base rewrite amortization meet the replay release gate.
				// A 40k-block cadence can otherwise continuously rewrite a large base.
				DeferHistoryBuildWhileSyncing: shouldDeferColdSnapshotHistoryWhileSyncing(chainConfig),
				MaxDeferredHistoryBlocks:      maxDeferredHistoryBlocks,
				MaxBusyDeferredHistoryBlocks:  maxBusyDeferredColdHistoryBlocks(maxDeferredHistoryBlocks),
				SyncBuildReady: func() bool {
					return syncHistoryBuildAdmission.Ready(syncService.Status(), time.Now())
				},
				DeferDerivedSidecarsWhileSyncing: buildDerivedSnapshots || buildEventLogSnapshots,
				BuildEventLogsWhileSyncing:       buildDerivedSnapshots && freezerCfg.ExternalizeV2ReceiptLogs,
				EventLogIndependentFrontier:      syncEventLogTargetBlock != nil,
				SyncEventLogCatchupBlocks:        freezerCfg.V2SegmentBlocks,
				SyncEventLogTargetBlock:          syncEventLogTargetBlock,
			},
			Pruner: statepruning.PrunerConfig{
				HistoryRangePrune:               historyRangePrune,
				HistoryRangeQueue:               historyRangeQueue,
				HistorySharedChunkGC:            chainConfig.HistoryEnabled && prunePolicy.Mode == statepruning.ModeSnap,
				Policy:                          prunePolicy,
				SnapshotDir:                     stateSnapshotDir,
				ChainFreezerVerificationCache:   chainFreezerVerificationCache,
				MaxSyncLag:                      domainStatePrunerMaxSyncLag(chainConfig, prunePolicy),
				DeferStateCodePruneWhileSyncing: prunePolicy.Mode == statepruning.ModeSnap,
			},
			ChainFreezerBuild:     chainFreezerSnapshotBuild,
			ChainLookupPrune:      chainLookupPrune,
			SectionBloomPrune:     sectionBloomPrune,
			BalanceTracePrune:     balanceTracePrune,
			StateChangeIndexPrune: fullIndexPrune,
			// Retired-file deletion verifies the complete active manifest first.
			// Keep that CPU/IO-heavy safety gate off the historical import path;
			// AddSyncCompleteHook below wakes the lifecycle as soon as sync ends.
			DeferRetiredPruneWhileSyncing:   true,
			DeferPruneOnSyncHistoryDeferral: true,
			RetiredPrune: func(ctx context.Context, verifyActive statesnapshots.ActiveManifestVerifier) (*statesnapshots.PruneRetiredSegmentFilesResult, error) {
				if _, err := statesnapshots.LoadProductionManifestReadOnly(stateSnapshotDir); err != nil {
					if os.IsNotExist(err) {
						return nil, nil
					}
					return nil, err
				}
				if _, err := statesnapshots.PrunePublishedSnapshotManifests(stateSnapshotDir, snapshotCatalogRetain, snapshotCatalogGrace); err != nil {
					return nil, err
				}
				return statesnapshots.PruneRetiredSegmentFilesContextWithVerifier(ctx, stateSnapshotDir, verifyActive)
			},
		})
		stack.RegisterLifecycle(domainLifecycle)
		if err := configureRuntimeHistoryBacklog(syncService, bc, prunePolicy.HistoryWindow, historyBacklog); err != nil {
			return err
		}
		if historyBacklog.enabled {
			nodeLog.Info("History backlog admission enabled", "highBlocks", historyBacklog.high, "lowBlocks", historyBacklog.low, "historyWindow", prunePolicy.HistoryWindow)
		}
		if postingPrune {
			postingLimits := runtimePostingPruneLimits()
			idlePostingLimits := runtimeIdlePostingPruneLimits()
			cursorHintPath := filepath.Join(cfg.DataDir, "posting-prune.cursor")
			stack.RegisterLifecycle(statepruning.NewPostingPruneWorker(statepruning.PostingPruneWorkerConfig{
				Boundary:       domainLifecycle.PostingPruneBoundary,
				Chunk:          runtimePostingPruneChunk(bc, heavyWorkGate, historyResources.postingPressure),
				DirectoryChunk: runtimeDirectoryPruneChunk(bc, heavyWorkGate, historyResources.postingPressure),
				DropV4Epochs:   runtimePostingDropV4Epochs(bc, heavyWorkGate, historyResources.enginePressure),
				CompactSlice:   runtimePostingCompactSlice(bc),
				LoadCursorHint: func() []byte { return loadPostingPruneCursorHint(cursorHintPath) },
				SaveCursorHint: func(cursor []byte) { savePostingPruneCursorHint(cursorHintPath, cursor) },
				Limits:         postingLimits,
				IdleLimits:     idlePostingLimits,
				SyncActive:     syncService.IsSyncing,
				LoadProbe:      historyLoadProbe,
				HeavyWorkGate:  heavyWorkGate,
			}))
			nodeLog.Debug("Bounded posting-only pruning enabled",
				"interval", log.Duration(time.Second),
				"scanRows", postingLimits.MaxScannedRows,
				"scanBytes", log.Bytes(uint64(postingLimits.MaxScannedBytes)),
				"deleteLogicalBytes", log.Bytes(uint64(postingLimits.MaxDeleteBytes)),
				"scanDuration", log.Duration(postingLimits.MaxDuration),
				"directoryChunkPrune", true)
		}
		syncService.AddSyncCompleteHook(domainLifecycle.RequestPass)
		chainLookupPruneLifecycleWired = chainLookupPrune != nil
		sectionBloomPruneLifecycleWired = sectionBloomPrune != nil
		balanceTracePruneLifecycleWired = balanceTracePrune != nil
		retiredPruneLifecycleWired = true
		nodeLog.Debug("State lifecycle enabled",
			"mode", prunePolicy.Mode,
			"snapshots", coldStateSnapshotsEnabled,
			"historyWindow", prunePolicy.HistoryWindow,
			"reorgWindow", prunePolicy.ReorgWindow,
			"postingPrune", postingPrune,
			"dir", stateSnapshotDir)
		nodeLog.Debug("State lifecycle policy details",
			"readerFirstHold", historyReadersOnly,
			"chainFreezerBuild", chainFreezerSnapshotBuild != nil,
			"chainLookupPrune", chainLookupPrune != nil,
			"sectionBloomPrune", sectionBloomPrune != nil,
			"balanceTracePrune", balanceTracePrune != nil,
			"stateChangeIndexPrune", fullIndexPrune != nil,
			"historyRangePrune", historyRangePrune,
			"historyRangeQueue", historyRangeQueue,
			"retiredPrune", true,
			"dataset", historyDataset,
			"etlTempDir", snapshotETL.TempDir,
			"etlBuffer", log.Bytes(uint64(snapshotETL.BufferLimit)),
			"etlBatch", log.Bytes(uint64(snapshotETL.BatchSize)),
			"catchupBuildMinInterval", log.Duration(snapshotCatchupBuildInterval),
			"catchupUnthrottledLagBlocks", prunePolicy.HistoryWindow,
			"catchupHeavyWorkCooldown", log.Duration(snapshotCatchupHeavyWorkCooldown),
			"steadyMinBatchBlocks", steadyMinBlocks,
			"steadyMinBatchTxNums", steadyMinTxNums,
			"deferHistoryBuildWhileSyncing", shouldDeferColdSnapshotHistoryWhileSyncing(chainConfig),
			"maxDeferredHistoryBlocks", maxDeferredHistoryBlocks,
			"maxBusyDeferredHistoryBlocks", maxBusyDeferredColdHistoryBlocks(maxDeferredHistoryBlocks),
			"historyPressureHot", log.Bytes(pressureLimits.hot),
			"historyPressureFree", log.Bytes(pressureLimits.free),
			"historyBuildMinFree", log.Bytes(pressureLimits.minimum),
			"maxCompactionPasses", 1,
			"syncBuildRequiresImporterCapacity", true,
			"deferDerivedSidecarsWhileSyncing", buildDerivedSnapshots,
			"buildEventLogsWhileSyncing", buildDerivedSnapshots && freezerCfg.ExternalizeV2ReceiptLogs,
			"eventLogIndependentFrontier", syncEventLogTargetBlock != nil,
			"syncEventLogCatchupBlocks", freezerCfg.V2SegmentBlocks,
			"syncEventLogFreezerHandoff", syncEventLogTargetBlock != nil,
			"maxPruneSyncLag", domainStatePrunerMaxSyncLag(chainConfig, prunePolicy),
			"deferStateCodePruneWhileSyncing", prunePolicy.Mode == statepruning.ModeSnap,
			"deferPruneOnSyncHistoryDeferral", true,
			"heavyWorkRecoveryCooldown", log.Duration(heavyWorkRecoveryCooldown),
			"heavyWorkCooldownMinDuration", log.Duration(heavyWorkCooldownMinDuration),
			"sharedHeavyWorkGate", true,
			"catalogRetain", snapshotCatalogRetain,
			"catalogGrace", log.Duration(snapshotCatalogGrace))
	} else {
		if historyBacklog.enabled {
			return fmt.Errorf("history backlog admission requires the cold state snapshot lifecycle")
		}
		nodeLog.Warn("State history capture disabled via --history.enabled=false; /walletsolidity/* and historical state queries below head will fail", "mode", chainConfig.EffectiveHistoryMode())
	}
	if !chainLookupPruneLifecycleWired && shouldEnableChainLookupPruner(chainConfig) {
		stack.RegisterLifecycle(statesnapshots.NewChainLookupPruneLifecycle(rawdb.NewChainDB(db, ancientReader), statesnapshots.ChainLookupPruneLifecycleConfig{
			Dir: stateSnapshotDir,
		}))
		nodeLog.Debug("Chain lookup prune lifecycle enabled",
			"mode", chainConfig.EffectiveHistoryMode(),
			"dir", stateSnapshotDir)
	}
	if !sectionBloomPruneLifecycleWired && shouldEnableChainLookupPruner(chainConfig) {
		stack.RegisterLifecycle(statesnapshots.NewSectionBloomPruneLifecycle(rawdb.NewChainDB(db, ancientReader), statesnapshots.SectionBloomPruneLifecycleConfig{
			Dir: stateSnapshotDir,
		}))
		nodeLog.Debug("Section bloom prune lifecycle enabled",
			"mode", chainConfig.EffectiveHistoryMode(),
			"dir", stateSnapshotDir)
	}
	if !balanceTracePruneLifecycleWired && shouldEnableChainLookupPruner(chainConfig) {
		stack.RegisterLifecycle(statesnapshots.NewBalanceTracePruneLifecycle(db, statesnapshots.BalanceTracePruneLifecycleConfig{
			Dir: stateSnapshotDir,
		}))
		nodeLog.Debug("Balance trace prune lifecycle enabled",
			"mode", chainConfig.EffectiveHistoryMode(),
			"dir", stateSnapshotDir)
	}
	if !retiredPruneLifecycleWired && shouldEnableChainLookupPruner(chainConfig) {
		stack.RegisterLifecycle(statesnapshots.NewRetiredPruneLifecycle(statesnapshots.RetiredPruneLifecycleConfig{
			Dir:             stateSnapshotDir,
			PublishedRetain: snapshotCatalogRetain,
			PublishedGrace:  snapshotCatalogGrace,
		}))
		nodeLog.Debug("Retired snapshot segment prune enabled",
			"mode", chainConfig.EffectiveHistoryMode(),
			"dir", stateSnapshotDir)
	}
	if ancientStore != nil && shouldEnableChainFreezerTailPruner(chainConfig) {
		retainBlocks := statesnapshots.EffectiveChainFreezerTailRetainBlocks(chainConfig.EffectiveHistoryPruneWindow())
		chainFreezerTailLifecycle := statesnapshots.NewChainFreezerTailPruneLifecycle(bc.ChainDB(), ancientStore, stateSnapshotManager, statesnapshots.ChainFreezerTailPruneLifecycleConfig{
			RetainBlocks:  retainBlocks,
			HeavyWorkGate: heavyWorkGate,
			HeadBlock: func() uint64 {
				if head := bc.CurrentBlock(); head != nil {
					return head.Number()
				}
				return 0
			},
		})
		stack.RegisterLifecycle(chainFreezerTailLifecycle)
		if domainLifecycle != nil {
			domainLifecycle.AddPassCompleteHook(chainFreezerTailLifecycle.RequestPass)
		}
		nodeLog.Debug("Chain freezer tail prune enabled",
			"mode", chainConfig.EffectiveHistoryMode(),
			"retainBlocks", retainBlocks,
			"dir", stateSnapshotDir)
	}

	var freezerRunner *chainfreezer.Runner
	if ancientStore != nil && freezerCfg.Enabled {
		freezerCfg.SyncActive = syncService.IsSyncing
		freezerCfg.HeavyWorkGate = heavyWorkGate
		freezerCfg.TransactionIndexLoadProbe = historyLoadProbe
		freezerRunner = chainfreezer.New(newFreezerChainSource(bc), newFreezerStore(ancientStore), freezerCfg)
		if freezerRunner != nil {
			syncService.AddSyncCompleteHook(freezerRunner.RequestPass)
			if domainLifecycle != nil {
				freezerRunner.AddChainFreezerAdvanceHook(domainLifecycle.RequestPass)
			}
			stack.RegisterLifecycle(freezerRunner)
			nodeLog.Info("Chain freezer enabled",
				"ancient", ancientPath,
				"margin", freezerCfg.MarginBlocks,
				"batch", freezerCfg.BatchBlocks,
				"interval", log.Duration(freezerCfg.Interval),
				"v2", freezerCfg.V2Enabled,
				"externalLogs", freezerCfg.ExternalizeV2ReceiptLogs,
				"txIndex", freezerCfg.TransactionIndexEnabled,
				"blockExpiryWindow", freezerCfg.BlockExpiryWindow)
		}
	} else if ancientStore != nil {
		nodeLog.Info("Chain freezer disabled (read-only)", "ancient", ancientPath)
	}

	// Start block producer only when --witness is explicitly set.
	// A node can join a dev chain with --dev --witness.key (for genesis) without
	// producing blocks by omitting --witness.
	bc.AddReorgHook(func(dropped, applied []*types.Block) {
		// Re-push dropped-fork transactions off chainmu so ECDSA validation
		// on large reorgs never delays the next 750ms SR packing window
		// (matching java-tron Manager.rePush async cycle thread).
		droppedCopy := append([]*types.Block(nil), dropped...)
		appliedCopy := append([]*types.Block(nil), applied...)
		go pool.ReorgRePush(droppedCopy, appliedCopy, bc.ValidateTransaction)
	})
	bc.AddBlockHook(func(*types.Block) {
		// Non-blocking single-flight trigger so SendPendingSyncAcks never runs
		// under chainmu or on the async-commit worker.
		handler.TriggerPendingSyncAcks()
	})
	var prod *producer.Producer
	var backupMgr *producer.BackupManager
	if ctx.Bool("witness") {
		key := witnessKey
		if key == nil {
			return fmt.Errorf("witness key: not configured")
		}
		// Load optional multi-SR keys from --witness.keys-file so both the
		// DPoS block producer and the PBFT producer can act for multiple SRs
		// in a single process (matching java-tron Param.miners). Deduplicate
		// by signer address so standalone --witness.keys-file (where keys[0]
		// is also the primary key) never registers duplicate miners/PBFT keys.
		srKeys := []*ecdsa.PrivateKey{key}
		primarySignerAddr := crypto.PubkeyToAddress(&key.PublicKey)
		seenSigners := map[tcommon.Address]struct{}{primarySignerAddr: {}}
		var extraKeys []*ecdsa.PrivateKey
		if path := ctx.String("witness.keys-file"); path != "" {
			extra, err := parseWitnessKeysFile(path)
			if err != nil {
				return fmt.Errorf("witness keys file: %w", err)
			}
			for _, ek := range extra {
				signer := crypto.PubkeyToAddress(&ek.PublicKey)
				if _, dup := seenSigners[signer]; dup {
					continue
				}
				seenSigners[signer] = struct{}{}
				extraKeys = append(extraKeys, ek)
				srKeys = append(srKeys, ek)
			}
		}

		prod = producer.New(bc, pool, engine, key)
		// On Mainnet, Nile, or any non-dev chain with shielded transactions or
		// shielded TRC-20 enabled, a witness node MUST be built with CGO + sapling
		// and have sapling-{spend,output}.params available; otherwise encountering
		// a shielded proof would fail closed mid-slot or diverge from java-tron.
		if !ctx.Bool("dev") {
			var genHash tcommon.Hash
			if gb := bc.GetBlockByNumber(0); gb != nil {
				genHash = gb.Hash()
			}
			dp := bc.DynProps()
			needSapling := genHash == params.MainnetGenesisHash ||
				genHash == params.NileGenesisHash ||
				(dp != nil && (dp.AllowShieldedTransaction() || dp.AllowShieldedTrc20Transaction()))
			if needSapling {
				if !zksnark.Available() {
					return fmt.Errorf("witness mode on shielded-enabled network requires a sapling-enabled build (rebuild with `make gtron`, CGO_ENABLED=1 -tags=sapling): %w", zksnark.ErrPedersenUnimplemented)
				}
				if err := zksnark.CheckProofParams(); err != nil {
					return fmt.Errorf("witness mode on shielded-enabled network requires sapling-{spend,output}.params: %w", err)
				}
			}
		}
		prod.SetWitnessAddress(witnessAddr)
		backend.SetMiningInfo(true, witnessAddr)
		for _, ek := range extraKeys {
			if crypto.PubkeyToAddress(&ek.PublicKey) == primarySignerAddr {
				continue
			}
			prod.AddMiner(tcommon.Address{}, ek)
			if relayService != nil {
				relayService.AddWitness(tcommon.Address{}, ek)
			}
		}

		// Verify at least one configured miner is in active list
		activeWitnesses := bc.ActiveWitnesses()
		activeSet := make(map[tcommon.Address]struct{}, len(activeWitnesses))
		for _, aw := range activeWitnesses {
			activeSet[aw] = struct{}{}
		}
		matchedActive := 0
		for _, m := range prod.Miners() {
			if _, ok := activeSet[m.WitnessAddr]; ok {
				matchedActive++
			}
		}
		if matchedActive == 0 {
			nodeLog.Warn("Witness key not in active set",
				"witness", witnessAddr,
				"miners", len(prod.Miners()),
				"activeWitnesses", len(activeWitnesses),
				"hint", "use --dev for a single-witness dev chain")
		} else {
			nodeLog.Info("Witness mode enabled",
				"witness", witnessAddr,
				"miners", len(prod.Miners()),
				"activeMiners", matchedActive)
		}

		tuning, err := resolveProducerTuning(ctx)
		if err != nil {
			return err
		}

		if backupMembers := ctx.StringSlice("backup.members"); len(backupMembers) > 0 {
			if prio := ctx.Int("backup.priority"); prio <= 0 {
				nodeLog.Warn("SR backup priority <= 0 is incompatible with java-tron PacketDecoder (1-byte priority=0 BackupMessage frames are dropped); configure --backup.priority >= 1",
					"priority", prio)
			}
			var backupAuthKey []byte
			if keyStr := strings.TrimSpace(ctx.String("backup.auth-key")); keyStr != "" {
				backupAuthKey = []byte(keyStr)
			}
			bm, err := producer.NewBackupManager(producer.BackupConfig{
				Port:              ctx.Int("backup.port"),
				Priority:          int32(ctx.Int("backup.priority")),
				KeepAliveInterval: time.Duration(ctx.Int("backup.keepalive")) * time.Millisecond,
				Members:           backupMembers,
				ListenAddr:        strings.TrimSpace(ctx.String("backup.listen-addr")),
				LocalIP:           strings.TrimSpace(ctx.String("backup.local-ip")),
				AuthKey:           backupAuthKey,
				EnableIPv6:        cfg.EnableIPv6,
			})
			if err != nil {
				return fmt.Errorf("backup manager: %w", err)
			}
			prod.SetBackupManager(bm)
			backupMgr = bm
			if relayService != nil {
				relayService.SetMasterFunc(bm.IsMaster)
				bm.SetStatusChangeHook(func(producer.BackupStatus) {
					relayService.ReconcileActiveNodes()
				})
			}
			stack.RegisterLifecycle(bm)
		}
		if relayService != nil {
			relayService.ReconcileActiveNodes()
		}

		prod.SetNeedSyncCheck(tuning.NeedSyncCheck)
		prod.SetMinParticipationRate(tuning.MinParticipationRate)
		prod.SetProduceTimeoutPercent(tuning.ProduceTimeoutPercent)
		prod.SetSyncingFunc(func() bool {
			return syncService != nil && (syncService.IsSyncing() || syncService.IsPaused())
		})
		bc.AddBlockReceivedHook(prod.ObserveBlock)
		prod.BlockCallback = func(block *types.Block) {
			if relayService != nil {
				relayService.BroadcastBlock(block)
			}
			broadcaster.BroadcastBlock(block)
		}
		stack.RegisterLifecycle(prod)

		// M6b slice 2: wire the SR-side PBFT producer. The producer:
		//   - emits a BLOCK PREPREPARE on every successful InsertBlock
		//   - emits an SRL PREPREPARE on every maintenance boundary
		//   - emits PREPARE / COMMIT in response to inbound state-machine
		//     transitions (via PbftHandler.SetProducer)
		pbftProducer := tnet.NewPbftProducer(bc, bc.DB(), p2pServer, syncService, srKeys...)
		if pbftProducer != nil {
			pbftProducer.SetHandler(handler.PbftHandler())
			pbftProducer.SetPeersFunc(handler.HandshakedPeers)
			handler.PbftHandler().SetProducer(pbftProducer)
		}
	}

	// Start
	if err := stack.Start(); err != nil {
		return err
	}
	startupComplete = true
	stopEventLogPrewarm := stateSnapshotManager.StartEventLogVerificationPrewarm(context.Background())

	nodeLog.Info("gtron started",
		"chain", chainConfig.ChainID,
		"head", bc.CurrentBlock().Number(),
		"http", formatOptionalListenAddr(apiCfg.HTTPAddr, apiCfg.HTTPPort),
		"jsonrpc", formatOptionalListenAddr(apiCfg.JSONRPCAddr, apiCfg.JSONRPCPort),
		"grpc", formatOptionalListenAddr(apiCfg.GRPCAddr, apiCfg.GRPCPort),
		"p2p", fmt.Sprintf(":%d", cfg.P2PPort),
		"datadir", cfg.DataDir)

	// Wait for interrupt
	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
	<-sigc

	shutdownStart := time.Now()
	nodeLog.Info("Shutting down")
	// Signal event-log prewarm cancellation non-blockingly first so block
	// production and network teardown are never delayed by a storage read.
	stateSnapshotManager.BeginStopEventLogVerificationPrewarm()
	// Stop block production and Master/Slave failover FIRST so the SR never
	// signs an unbroadcast local block after P2P/broadcaster shutdown begins.
	if prod != nil {
		_ = prod.Stop()
	}
	if backupMgr != nil {
		_ = backupMgr.Stop()
	}
	// Stop network ingress next so live peers cannot deliver frames to already-stopped
	// handlers/broadcaster/sync or closed Pebble stores.
	_ = p2pServer.Stop()
	// Signal freezer cancellation before draining sync. The lifecycle Stop call
	// below still joins the goroutine before any store is closed, while safe
	// rollback/fsync work overlaps the active sync-import drain.
	if freezerRunner != nil {
		freezerRunner.BeginStop()
	}
	broadcaster.Stop()
	handler.Stop()
	syncService.Stop()
	stack.Stop()
	stopEventLogPrewarm()
	var shutdownHead uint64
	if head := bc.CurrentBlock(); head != nil {
		shutdownHead = head.Number()
	}
	// Flush the BlockChain's per-block buffer before closing the underlying
	// store so LastBlock, state roots, and latest-domain rows restart from the
	// same head.
	return finalizeNodeShutdown(
		shutdownStart,
		shutdownHead,
		chainFreezerVerificationCache.Flush,
		bc.Close,
		func() error {
			closeStores()
			return storesCloseErr
		},
	)
}

var startupSensitiveArgFlags = []string{
	"witness.key",
	"witness.keys-file",
	"backup.auth-key",
	"snapshot.signing-key",
	"snapshot.signing-key-file",
	"snapshot.catalog-signing-key-file",
	"snapshot.url",
}

func redactStartupArgs(argv []string) []string {
	return log.RedactArgs(argv, startupSensitiveArgFlags...)
}

type onceStopLifecycle struct {
	node.Lifecycle
	stopOnce sync.Once
	stopErr  error
}

func newOnceStopLifecycle(lc node.Lifecycle) *onceStopLifecycle {
	if lc == nil {
		return nil
	}
	return &onceStopLifecycle{Lifecycle: lc}
}

func (l *onceStopLifecycle) Stop() error {
	if l == nil || l.Lifecycle == nil {
		return nil
	}
	l.stopOnce.Do(func() {
		l.stopErr = l.Lifecycle.Stop()
	})
	return l.stopErr
}

type startupTeardownHooks struct {
	netServicesStarted bool
	stopBroadcaster    func()
	stopHandler        func()
	stopSyncService    func()
	stopDiscovery      func()
	stopJSONRPC        func() error
	closeBlockchain    func() error
	closeStores        func()
}

func drainAndCloseRestartFailure(waitCommit, waitFlush, closeStores func()) {
	if waitCommit != nil {
		waitCommit()
	}
	if waitFlush != nil {
		waitFlush()
	}
	if closeStores != nil {
		closeStores()
	}
}

func runStartupFailureTeardown(h startupTeardownHooks) {
	if h.netServicesStarted {
		if h.stopBroadcaster != nil {
			h.stopBroadcaster()
		}
		if h.stopHandler != nil {
			h.stopHandler()
		}
		if h.stopSyncService != nil {
			h.stopSyncService()
		}
	}
	if h.stopDiscovery != nil {
		h.stopDiscovery()
	}
	if h.stopJSONRPC != nil {
		if err := h.stopJSONRPC(); err != nil {
			nodeLog.Warn("JSON-RPC startup-failure stop failed", "err", err)
		}
	}
	if h.closeBlockchain != nil {
		if err := h.closeBlockchain(); err != nil {
			nodeLog.Warn("Blockchain startup-failure close failed", "err", err)
		}
	}
	if h.closeStores != nil {
		h.closeStores()
	}
}

func finalizeNodeShutdown(
	shutdownStart time.Time,
	shutdownHead uint64,
	flushVerifyCache func() error,
	closeBlockchain func() error,
	closeStores func() error,
) error {
	var shutdownErr error
	if flushVerifyCache != nil {
		if err := flushVerifyCache(); err != nil {
			shutdownErr = errors.Join(shutdownErr, err)
			nodeLog.Warn("Freezer verify cache flush failed", "err", err)
		}
	}
	if closeBlockchain != nil {
		if err := closeBlockchain(); err != nil {
			shutdownErr = errors.Join(shutdownErr, err)
			nodeLog.Error("Blockchain close failed", "err", err)
		}
	}
	if closeStores != nil {
		if err := closeStores(); err != nil {
			shutdownErr = errors.Join(shutdownErr, err)
		}
	}
	if shutdownErr != nil {
		nodeLog.Warn("Shutdown completed with errors", "head", shutdownHead, "err", shutdownErr, "elapsed", log.Duration(time.Since(shutdownStart)))
	} else {
		nodeLog.Info("Shutdown complete", "head", shutdownHead, "elapsed", log.Duration(time.Since(shutdownStart)))
	}
	return shutdownErr
}

// An indexed prefix may legitimately lag the executed head. The constructor
// preserves and verifies that prefix; later index passes advance it. Require
// a present, canonical hash-bound row no higher than head before construction
// so a missing or corrupt row cannot be silently initialized at genesis.
func verifyHistoryStagingConstructorIndex(hot ethdb.KeyValueReader, canonical *rawdb.ChainDB, boundary offlineChainBoundary) error {
	index, present, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(hot,
		rawdb.StageStateHistoryIndex, canonical.BlockHashByNumberStrict)
	if err != nil {
		return fmt.Errorf("history staging requires canonical hash-bound StateHistoryIndex at or below head before constructor: %w", err)
	}
	if !present || index > boundary.HeadBlock {
		return errors.New("history staging requires canonical hash-bound StateHistoryIndex at or below head before constructor")
	}
	return nil
}

func newProductionTxPool(bc *core.BlockChain) *txpool.TxPool {
	return txpool.NewWithExchangePolicy(func() bool {
		if bc == nil {
			return false
		}
		dp := bc.DynProps()
		return dp != nil && dp.AllowHardenExchangeCalculation()
	}, txpool.WithCanonicalHeadTimeFunc(func() int64 {
		if bc == nil {
			return 0
		}
		if head := bc.CurrentBlock(); head != nil {
			return head.Timestamp()
		}
		return 0
	}))
}

func shouldEnableAsyncCommit(ctx *cli.Context) bool {
	return ctx != nil && ctx.Bool("sync.async-commit")
}

func versionCmd(ctx *cli.Context) error {
	saplingStatus := "disabled (pure-Go)"
	if zksnark.Available() {
		if err := zksnark.CheckProofParams(); err == nil {
			saplingStatus = "enabled (params ready)"
		} else {
			saplingStatus = fmt.Sprintf("enabled (params unavailable: %v)", err)
		}
	}
	fmt.Printf("gtron version %s (client: %s, protocol: %s, sapling: %s, %s/%s, %s)\n",
		ctx.App.Version, version.ClientCodeVersion(), version.ProtocolVersion, saplingStatus, runtime.GOOS, runtime.GOARCH, runtime.Version())
	return nil
}

func main() {
	if err := app.Run(os.Args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
