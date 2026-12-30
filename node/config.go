package node

import "time"

type Config struct {
	DataDir string
	P2PPort int
	// DiscoverPort is the UDP port used by Kademlia discovery. 0 → reuse P2PPort
	// (java-tron's default; UDP and TCP share the same port number).
	DiscoverPort               int
	HTTPPort                   int
	JSONRPCPort                int
	RPCMaxLogBlockRange        uint64
	RPCMaxLogSubTopics         int
	RPCMaxBatchSize            int
	RPCMaxResponseSize         int
	RPCMaxRequestSize          int
	GRPCPort                   int // gRPC Wallet service port; 0 = disabled
	GRPCMaxConcurrentStreams   int64
	RateLimitDisabled          bool
	RateLimitGlobalQPS         float64
	RateLimitGlobalIPQPS       float64
	RateLimitGlobalAPIQPS      float64
	RateLimitAPINonBlocking    bool
	RateLimitTrustProxyHeaders bool
	RateLimitTrustedProxies    []string
	RateLimitHTTPRules         []string
	RateLimitRPCRules          []string
	// PProfPort enables the runtime debug/pprof HTTP server when > 0. Default
	// off — pprof exposes process internals and is not authenticated.
	PProfPort int
	// PProfAddr is the bind address for the pprof endpoint. Defaults to
	// "127.0.0.1" so remote profiling is opt-in.
	PProfAddr string
	// MetricsEnabled enables the dedicated Prometheus listener. The listener
	// never serves pprof or other debug endpoints.
	MetricsEnabled       bool
	MetricsAddr          string
	MetricsPort          int
	SeedNodes            []string      // "host:port" entries for initial peer discovery
	ActiveNodes          []string      // persistent outbound peers (like java-tron node.active)
	PassiveNodes         []string      // trusted inbound peers/IPs (like java-tron node.passive)
	TrustIPs             []string      // trusted IPs bypassing ban, per-IP limits, and outbound reserve
	MaxPeers             int           // max simultaneous peers, default 30
	MinActiveConnections int           // reserved outbound slots (0 = no reservation)
	MaxOutboundPeers     int           // max automatic outbound peers out of MaxPeers (0 = unlimited up to MaxPeers)
	InboundBanDuration   time.Duration // cooldown for disconnected non-trust inbound IPs
	DisconnectionPolicy  bool          // periodically evict random non-trust inbound peer at capacity
	NodeDetectEnable     bool          // enables background 0xFC STATUS detector
	DNSTreeURLs          []string      // EIP-1459 TRON DNS discovery trees
	EnableIPv6           bool          // prefer IPv6 endpoints when dialing dual-stack peers
	FastForward          bool          // enables SR Fast-Forward relay Hello checks and direct block push
	FastForwardNodes     []string      // relay hosts for outbound SR Fast-Forward authentication
	MaxFastForwardNum    int           // number of next scheduled SRs pushed in Fast-Forward mode (0 = 3)
	WitnessAddress       string        // optional explicit witness account address (Base58/hex)
	PbftAgreeNodeCount   int           // 0 = default 19 (27*2/3+1), override for custom SR sets
	PbftExpireNum        int           // 0 = default 20 (java-tron node.pBFTExpireNum)

	// SyncImportBatch bounds local staged block import chunks. It does not
	// affect wire-level fetch batch size.
	SyncImportBatch int
	// SyncETL* tune the sorted TxLookup catch-up stage used after bulk block
	// import. Zero buffer/batch values retain the collector defaults.
	SyncETLTempDir   string
	SyncETLBufferMiB uint64
	SyncETLBatchMiB  uint64

	// ConstantCallTimeoutMs is the local TVM constant-call budget. Zero uses the chain limit.
	ConstantCallTimeoutMs int64

	// VM receipt persistence mirrors java-tron's node-local vm.save* options.
	// These do not affect block execution or consensus state.
	SaveInternalTx                 bool
	SaveFeaturedInternalTx         bool
	SaveCancelAllUnfreezeV2Details bool

	// NetworkID matches the value java-tron peers send in HelloMessage.networkId
	// (java-tron's p2p.version). Zero is preserved for private/custom chains;
	// public networks set it via params (11111 = Mainnet, 201910292 = Nile, 1 = Shasta).
	NetworkID int32

	// PersistentNodeID is a 64-byte random node ID. If empty, the node will
	// generate one on first start and persist to <DataDir>/nodekey.
	PersistentNodeID []byte

	// ExternalIP is the IPv4 address this node advertises in HelloMessage.from.
	// If empty on public networks, auto-detection is attempted with LAN/loopback fallback.
	ExternalIP   string
	ExternalIPv6 string
}
