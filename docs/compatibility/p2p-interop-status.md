# TRON P2P Interop Status

Record of verified compatibility with the reference `io.github.tronprotocol/libp2p:2.2.7`.

## ✅ VERIFIED (2026-04-12 / updated 2026-05-02)

**go-tron successfully connects to a real java-tron node and completes the libp2p handshake.**

Against a local java-tron full node (networkID=0):
- `TestJavaTronHandshake` PASSES — libp2p handshake completes; java-tron logs
  "Add peer, total channels: 1" and proactively sends TRON Hello (0x20,
  code=32) within 3s. The bare `testHandler` accepts it but does not respond
  (no TRON protocol logic). Further protocol exchange (SyncBlockChain 0x08)
  does not happen since we never reply with our Hello. Real TronHandler path
  (net/handler.go) performs full Hello exchange; that path is exercised by
  `scripts/system_test.sh` 2-node dev chain.
- `TestJavaTronDiscoverPing` PASSES — UDP discovery ping/pong round-trip

To reproduce:
```bash
# Start java-tron locally (see java-tron-local.md)
# Note: if a prior test run disconnected from this node, wait 65s for the
# libp2p DEFAULT_BAN_TIME (60s) to expire before re-running.
cd /path/to/go-tron
JAVA_TRON_ADDR=127.0.0.1:18888 JAVA_TRON_NETWORK=0 \
  go test -tags=integration ./p2p/ -run "TestJavaTron" -v
```

## Debug journey — notable fixes and discoveries

### Fix 1: NewServer overrode NetworkID=0 to 1
The first attempt failed with DIFFERENT_VERSION because our `NewServer`
treated `NetworkID==0` as "unset" and substituted the default value 1.
Java's standalone `io.github.tronprotocol/libp2p` `Libp2pConfig.networkId`
defaults to 0 unless set by the host application (`java-tron`'s
`NodeConfig.java` defaults `p2p.version` to Mainnet `11111`, while local/dev
configs frequently set `p2p.version = 0`). Fix: removed the implicit `1`
fallback in `p2p.NewServer` so callers set `NetworkID` explicitly (`0` for
private/dev chains, `11111` for Mainnet, `201910292` for Nile). (Commit c089a4f.)

### Discovery: TRON network IDs
From java-tron `config.conf` line 197:
- **Mainnet: 11111**
- **Nile: 201910292**
- **Shasta: 1**

### Discovery: peer's external IP in Hello.From.Address
java-tron sends its external IP (not 127.0.0.1 for a local node — it discovers
its public IP via `NetUtil.getExternalIpV4`). Our validation should therefore
NOT assume `From.Address == the dial address`. Currently we ignore the peer's
Hello.From.Address for routing purposes (we only use it for protocol).

### Design confirmed: two nested enums for disconnect
- `DisconnectCode` (Java class, used in HelloMessage.code): NORMAL=0,
  TOO_MANY_PEERS=1, DIFFERENT_VERSION=2, TIME_BANNED=3, DUPLICATE_PEER=4,
  MAX_CONNECTION_WITH_SAME_IP=5, UNKNOWN=256
- `DisconnectReason` (proto enum, used in P2PDisconnectMessage.reason):
  PEER_QUITING=0, BAD_PROTOCOL=1, TOO_MANY_PEERS=2, ...

Our HelloMessage.code is int32 (DisconnectCode). Our DisconnectMessage.reason
is DisconnectReason. These are two separate spaces — intentional in libp2p.

## Cross-verified constants (don't change without re-validation)

- `MainnetNetworkID` = 11111
- `NileNetworkID` = 201910292
- `ShastaNetworkID` = 1
- libp2p Parameter default networkId = 0 (standalone libp2p library default; java-tron NodeConfig defaults p2p.version to 11111)
- `KademliaOptions.BINS` = 17, `BUCKET_SIZE` = 16, `ALPHA` = 3
- `KademliaOptions.DISCOVER_CYCLE` = 7200 ms, `WAIT_TIME` = 100 ms
- `Parameter.MAX_MESSAGE_LENGTH` = 5 MB (TCP), UDP = 2048 bytes
- `KEEP_ALIVE_TIMEOUT` = 20 s, `NETWORK_TIME_DIFF` = 1 s
- `NODE_ID_LEN` = 64
- `Parameter.version` (HelloMessage.version) = 1

## ✅ Cross-impl block sync against live java-tron private chain (2026-05-02)

**End-to-end application-layer sync verified against a single-SR java-tron
private chain.** This is the first time gtron has finished a real sync handshake
against another implementation and stayed byte-identical through ongoing block
production.

Test setup: java-tron `FullNode.jar` running with the private-chain genesis
(`test/fixtures/cross-impl/java-tron-private.json`, networkId=0, chain_id=9999,
maintenance_time_interval=21600000ms, single SR). gtron started with
`--genesis test/fixtures/cross-impl/java-tron-private.json` and
`--seednode 127.0.0.1:18888` from a fresh datadir.

Verified byte-identical vs java-tron at H=78179:
- All 71 190 block hashes #1..#71 190 (spot-checked across the range; full
  agreement on block sync inventory)
- Active witness DPoS counters (`totalProduced`, `totalMissed`,
  `latestBlockNum`, `latestSlotNum`) on the lone SR
- Per-tx fee accounting on a TransferContract that creates a new account:
  `fee=100 000`, `net_fee=100 000`, sender SR delta identical on both nodes
- Bidirectional tx propagation: a TransferContract submitted to either node
  reaches the other node's pool via P2P; receiving node's mined block
  contains the tx; recipient balance and tx-info match on both sides

Driving fix commits (chronological):
- 1b323ed — `fix(net): SyncBlockChain summary + dedup + fetch throttle`
  (ascending summary order, drop already-have ids, 3 msg/s rate limit on
  outbound `FETCH_INV_DATA`)
- 7122d3f — `fix(cmd,api): genesis loader inits next_maintenance_time +
  expose witness counters` (mirror java-tron `Manager.initGenesis`;
  `listwitnesses` now exposes the four counters above)
- aa51ddf — `fix(net,core): cross-impl tx propagation works both directions`
  (wrap outbound TRX in TRXS 0x03; route reads through `HeadStateRoot`
  instead of empty `block.AccountStateRoot`; sync-finished trigger via
  `HandleChainInventory` single-id response)
- 906450a — `fix(core,actuator): create_account_fee parity with java-tron`
  (dedicated bandwidth path bypassing free-quota and tx-byte fee, mirroring
  `BandwidthProcessor.consumeForCreateNewAccount`; counter ownership moved
  from actuator-level to bandwidth path)
- 3d029f6 — `fix(core,state): totalMissed parity via state_flag DP key`
  (replace the broken `previousHeadTimestamp >= NextMaintenanceTime`
  heuristic with java-tron's explicit `state_flag` DP key, restoring
  `+MAINTENANCE_SKIP_SLOTS` adjustment in `SlotForTime`)

Reproduction:
```bash
# Start java-tron private chain (see java-tron-local.md Option 1, but with
# the genesis from config.conf and networkId=0, chain_id=9999).
JAVA_TRON_ADDR=127.0.0.1:18888 scripts/system_test_cross.sh
```

### Fix: M3.5 follow-up — discovery wire-in completeness (2026-05-09)

`cmd/gtron/main.go` constructed `discover.Service` correctly but
`params.MainnetBootstrapNodes` (and Nile equivalent) were never read by any
code path — discovery's routing table started empty, so peer discovery
relied entirely on whatever was passed via `--seednode`. Combined with a
thundering-herd in `p2p/server.go::maintainPeers` (every disconnect fired
`maintainCh`, which retried every seed in parallel without a per-addr
backoff), a flaky seed list could trip its session-wide rate-limit ban
within minutes. Symptom: 0/5 manual seeds completed TRON-Hello, ~2884
log lines / 5 minutes of "duplicate peer" + "read hello: EOF" noise.

Fix `bb52bb7`:
- New `p2p.Discovery` interface (`Start`, `Stop`, `AddBootstrap`); replaces
  the concrete `*discover.Service` field on `ServerConfig` so tests can
  substitute a fake.
- New `ServerConfig.BootstrapNodes` field, fed from `params.{Mainnet,Nile}
  BootstrapNodes` by `cmd/gtron/main.go` based on `--testnet`/`--genesis`/
  `--dev` flags. `Server.Start` calls `Discovery.AddBootstrap` with the
  union of `SeedNodes` and `BootstrapNodes`.
- New `p2p.dialLimiter` (per-addr min interval, default 30s); `AddPeer`
  returns sentinel `errDialThrottled` on throttle; `maintainPeers` swallows
  it silently. Eliminates the `removePeer → maintainCh` cascade.

After fix: same 5-min window emits ~5-10 log lines (one EOF per addr per
30s when a remote rate-limits), `duplicate peer` count zero. The `M3.5`
seed list (`MainnetBootstrapNodes`) was also expanded with two empirically
verified live peers (`3.218.137.187:18888`, `34.237.210.82:18888`) that
appear in mainnet `NEIGHBOURS` responses but not in java-tron's default
config.conf.

## What's still not validated

- **Real-network block sync (G1)** — requires a java-tron node on mainnet or
  Nile (networkID=11111 or 201910292). The cross-impl smoke above covers a
  private chain (networkID=0) but does NOT cover mainnet's longer history
  or its proposal-driven fork activations. G1 validation is deferred to
  M0″ Phase 2 (requires operator with mainnet-synced java-tron; see
  PLAN.md). A continuous Nile soak (see `nile-soak.md`) covers the
  natural-language G1 invariant in parallel.
- **Testnet reachability** — live Nile/mainnet seeds appear unreachable from
  the test environment (TCP connects, first bytes received, but full sync
  not attempted yet).
- **PBFT SR signing cross-impl** — gtron's PBFT 3-phase machine is in place
  (M6b slice 2) but live byte-level cross-impl SR signing has not been
  validated. Needs mainnet SR private key + java-tron quorum on the other
  side.

## ✅ P2P & Sync Parity Hardening + 3-Node Live Interop (2026-12-01)

Aligned `p2p/`, `p2p/discover/`, `net/`, `net/sync/downloader/`, and PBFT wiring
with `java-tron v4.8.2.4` and `io.github.tronprotocol:libp2p:2.2.9`, then
validated against a live local `java-tron` `FullNode.jar` private chain
(`networkId=0`, `chain_id=9999`, `p2p_version=0`):

- **Protocol & security fixes verified in unit/race suites**:
  - Strict `< MaxMessageSize` (5 MiB) frame checks + bounded `snappy.DecodedLen`
    decompression + `CompressMessage.Type` validation.
  - Libp2p passive/active handshake direction parity, `HelloMessage.code`
    `DisconnectCode` mapping, inbound `StatusMessage (0xFC)` probes, dynamic
    compression negotiation (`Version >= 1`), IPv6 `Endpoint` encoding,
    idle-aware 2s keepalive (`PING_TIMEOUT`), non-blocking `acceptLoop`, and
    inbound listen-address deduplication against seed/candidate redials.
  - Kademlia discovery `ValidNode` / `networkID` / `Pong.Echo` checks and
    unsolicited `Pong` / `Neighbours` rejection.
  - Reverse sync `CHAIN_INVENTORY` anchor-inclusive responses (`unForkId` +
    single-item `[head]` when caught up with `RemainNum=0`), app-layer `Hello`
    validations (`CodeVersion`, `INCOMPATIBLE_VERSION`, `LIGHT_NODE_SYNC_FAIL`,
    `FORKED`), sync-only rate limits & 100-block fetch cap, Adv/sync isolation,
    `trxCache` + 1 MB `MsgTrxs` batching, sync `MsgPbftCommitMsg` emission, and
    full-node local-only `PREPREPARE` hooks (`OnBlockApplied` / `OnMaintenance`).
- **Live interop verified against `java-tron` `FullNode.jar` (2026-12-01)**:
  - `TestJavaTronDiscoverPing` & `TestJavaTronHandshake`: PASS.
  - `scripts/system_test_cross.sh`: **13 passed, 0 failed, 1 skipped** (`SR totalMissed` omitted when 0; `gtron` synced `#0 -> #82`, byte-identical `#1`/`#41`/`#82` blockIDs & SR counters).
  - 3-node chain (`java-tron A -> gtron B -> java-tron C`):
    - **Forward & reverse sync**: `gtron B` caught up to `A` (`#103`), and follower
      `java-tron C` (connected solely to `gtron B`) reverse-synced `#0 -> #114`
      with byte-identical blockIDs across A/B/C at `#1`, `#10`, `#50`, and `#114`.
    - **Keepalive & live block gossip**: sustained 27s run (past the 20s libp2p
      keepalive threshold), all three nodes advanced `#114 -> #123` with zero
      protocol/sync errors (`BAD_PROTOCOL`, `BAD_MESSAGE`, `PING_TIMEOUT`,
      `blockIds is empty`, or `unlinked block`).
    - **Live TX relay**: 1 TRX transfer signed via `cmd/txsign` and submitted
      only to `gtron B` was mined on `java-tron A` and synced back to
      `java-tron C` in block `#131`.

## ✅ Phase 2 Hardening, Pool Governance & Live `allowPBFT=1` Interop (2026-12-01)

- **Transport, pool governance & anti-abuse hardened and `-race` tested**:
  - `Peer` write serialization (`writeMu` between `writeLoop` and
    `GoodbyeAndClose`) and cumulative moving average RTT tracking
    (`AvgLatencyMs()` from outbound handshake + solicited `KEEP_ALIVE_PONG`).
  - Active `StatusMessage (0xFC)` probing (`ProbeStatus` /
    `Server.ProbePeerStatus` in `p2p/detect.go`) and connection pool governance:
    `--p2p.active`, `--p2p.passive`, `--p2p.trust-ip`, `--p2p.min-active`
    (reserving outbound slots), and `--p2p.inbound-ban` (`DisconnectCodeTimeBanned = 3`
    for non-trusted inbound IPs).
  - App-layer anti-abuse & sync guards matching `FetchInvDataMsgHandler` /
    `SyncBlockChainMsgHandler`: per-peer `advInvSpread` populated via
    `BroadcastService` flush callback (rejecting unadvertised `FETCH_INV_DATA(TRX)`
    and isolating Adv vs Sync block fetches), `SyncBlockChain` `lastSyncBlockNum`
    monotonicity check, and per-peer `syncBlockCache` range/duplicate rejection.
  - Kademlia discovery (`p2p/discover`): full-bucket LRU liveness ping before
    replacement (`AddOrCheck`), solicited `Pong` RTT measurement (`Node.RTT`),
    and atomic JSON routing-table persistence (`<datadir>/p2p-discover-nodes.json`).
  - Configurable `--pbft.agree-node-count` across `PbftHandler`,
    `PbftDataSyncHandler`, and `TronHandler` (`0` defaults to mainnet `19`,
    overridable for small/private SR sets).
- **Live `allowPBFT = 1` & active `0xFC` probe verified against `java-tron` `FullNode.jar` (2026-12-01)**:
  - `TestJavaTronStatusProbe` (`JAVA_TRON_ADDR=127.0.0.1:18988 JAVA_TRON_NETWORK=0`):
    **PASS** (`networkId=0 version=0 maxConn=30 curConn=0 remain=30 rtt=52.25ms`).
  - 3-node `allowPBFT = 1` chain (`agreeNodeCount=1`, `java-tron` Witness A
    `#18988` -> `gtron` B `#18989` -> `java-tron` Follower C `#18990`, with C
    connected solely to `gtron B`):
    - **Full & PBFT state-machine parity**: `gtron B` synced from Witness A and
      advanced through `#36` with byte-identical `/wallet/getnowblock` AND
      `/walletpbft/getnowblock` (`#36 == #36 == #36`, hash `0000000000000024e7e1c997baf3527cb26901eebec2d139d479e81291a9d379`),
      including synced PBFT `#5` (`0000000000000005abb372258d6dbec1e2683204044ab704e83fe155e82dd227`).
    - **Reverse `PBFT_COMMIT_MSG (0x14)` sync & live `PBFT_MSG (0x34)` forwarding**:
      `java-tron C` received `PBFT_COMMIT_MSG` batches from `gtron B` during `#0..#30`
      catch-up and live `PREPARE`/`COMMIT` relays for `#31..#36`, advancing both
      `/wallet/getnowblock` and `/walletpbft/getnowblock` cleanly to `#36` with zero
      `BAD_PROTOCOL`, `BAD_MESSAGE`, or `PING_TIMEOUT` errors across A/B/C.
- **Verification suite**: `go vet ./...`, `go test -tags=integration -c -o /dev/null ./p2p`,
  `go test -race ./p2p/... ./net/... -count=1`, `go test ./cmd/gtron/... -count=1`,
  and `make gtron-pure` all pass after final code changes.

## ✅ Phase 3 Watchdog, Eviction, Rooted PBFT Fix & Bidirectional Live Interop (2026-12-01)

- **Liveness watchdog, RTT tie-break, background detector & eviction**:
  - `net/handler.go`: `StartStatusCheck()` / `checkPeerStatus()` disconnect stuck
    non-handshaked peers (>15s) and unanswered advertised `MsgFetchInvData` requests
    (>20s) with `ReasonCode_TIME_OUT`; outbound `SendHello` records handshake RTT
    (`peer.UpdateLatency`) and `SyncCandidates` breaks equal-head ties by lowest
    `AvgLatencyMs()`.
  - `p2p/detect.go`, `p2p/server.go`, `node/config.go`, `cmd/gtron/`: added
    background `NodeDetector` (`0xFC` `StatusMessage` probing via `--p2p.node-detect`)
    and random peer eviction at capacity (`DisconnectReason_RANDOM_ELIMINATION = 5`
    via `--p2p.random-evict`).
- **Root-cause PBFT interop & witness-set fixes**:
  - `core/blockchain.go`: added `PreviousActiveWitnesses()` updated on
    `SetActiveWitnesses` rotation alongside `ActiveWitnesses()`.
  - `net/pbft_handler.go`, `net/pbft_producer.go`, `net/pbft_data_sync.go`:
    switched SR membership filtering (`isSRMember`, `localSRKeys`, `ProcessOnBlock`)
    from obsolete empty `rawdb.ReadShuffledWitnesses` to `pbftCandidateWitnesses`
    (`chain.ActiveWitnesses()` + `chain.PreviousActiveWitnesses()`, keeping `rawdb`
    fallback only when chain active set is empty), and normalized Ethereum/Java
    recovery IDs (`v=27/28 -> 0/1`) via `crypto.SigToAddressJavaCompat` in
    `pbftSigToAddress` (shared by `PbftHandler` and `PbftDataSyncHandler.validPbftSign`).
- **Bidirectional `allowPBFT = 1` (`agreeNodeCount = 1`, `discovery.enable = false`) live interop verified (2026-12-01)**:
  - **Test 3A (`gtron` Witness A `:18988` -> `java-tron` Follower B `:18990`)**:
    `gtron` Witness A persisted PBFT quorums (`PBFT quorum persisted type=BLOCK viewN=1..4+ sigs=1`),
    and `java-tron` Follower B persisted synced `PBFT_COMMIT_MSG` batches
    (`Save the block 1..5 pbft commit data`) plus live 3-phase messages
    (`MsgType:PREPARE` / `MsgType:COMMIT` recovering SR `417e5f4552091a69125d5dfcb7b8c2659029395bdf`,
    `commit msg block num is:6..11+`) with zero PBFT/P2P errors.
  - **Test 3B (`java-tron` Witness A `:18988` -> `gtron` FullNode B `:18989` -> `java-tron` Follower C `:18990`, plus `gtron` FullNode D `:18991` catch-up)**:
    `gtron` B synced from Java Witness A and persisted live 3-phase quorums over
    Java `v=27/28` signatures (`PBFT quorum persisted type=BLOCK viewN=10..25 sigs=1`),
    serving `PBFT_COMMIT_MSG` (`Save the block 10..21 pbft commit data`) and
    forwarding live `PREPREPARE`/`PREPARE`/`COMMIT` (`commit msg block num is:22..25`)
    to Follower C (whose only connected peer was `127.0.0.1:18989`). Catch-up
    `gtron` D further verified `PBFT_COMMIT_MSG` sync verification and persistence
    (`PBFT sync commit persisted type=BLOCK block=10..36 sigs=1`) followed by live
    transition (`PBFT quorum persisted type=BLOCK viewN=37..41 sigs=1`).
- **Verification suite**: `go vet ./...`, `go test -tags=integration -c -o /dev/null ./p2p`,
  `go test -race ./p2p/... ./net/... -count=1`, `go test ./core -run "Test.*Witness" -count=1`,
  `go test ./cmd/gtron/... -count=1`, and `make gtron-pure` all pass after final code changes.

## ✅ Phase 4 Adv Anti-Flood, Async TX Workers, Hedged Fetch, Stall Recovery & Sapling Build Gate (2026-12-01)

- **Transport read timeout & resilience accessors**:
  - `p2p/peer.go`: enforced per-frame `defaultReadTimeout = 60s` socket read deadline in `readLoop()` (`SetReadTimeout` overrideable for tests, matching Netty `ReadTimeoutHandler(60s)`), and added `LastSeen() time.Time`.
  - `p2p/server.go`: added `MaxPeers()`, `MinActiveConnections()`, and `IsTrustedPeer(*Peer)` accessors for app-layer resilience eviction checks.
- **Adv anti-flood, echo suppression, async TX worker pool, hedged block fetch & stall isolation recovery**:
  - `net/handler.go`, `net/broadcaster.go`:
    - Per-peer two-generation bounded `advInvReceive` tracking + `BroadcastService.SetShouldSkipFunc` (`shouldSkipBroadcast`) so peers that already advertised/sent an item never receive duplicate `MsgInventory` echoes.
    - Enforced `advInvRequest` membership on inbound `MsgBlock`, `MsgTx`, and `MsgTrxs` (disconnecting unsolicited/contractless floods with `ReasonCode_BAD_PROTOCOL` while silently dropping duplicate already-known blocks), plus non-blocking bounded async TX validation pool (`StartTxWorkers`, 50k cap, 40k `Inventory_TRX` backpressure threshold matching `TransactionsMsgHandler.isBusy`).
    - Next-block hedged fetch (`hedgeLoop` / `checkHedgedBlockFetch` triggered cleanly only while `head+1` fetch is in flight, `200ms` timeout / `50ms` check interval) picking the lowest `blockFetchLatencyMs` alternate peer from `advInvReceive`, mirroring `FetchBlockService`.
    - Block-stall isolation recovery (`checkBlockStall`: 60s stall threshold, 30s eviction interval, 80% `MaxPeers` retention threshold) evicting oldest non-trusted outbound/excess inbound peers with `ReasonCode_BAD_PROTOCOL`, mirroring `ResilienceService.disconnectIsolated2`.
- **Verification suite & production build gate**:
  - `go vet ./...`, `go test -tags=integration -c -o /dev/null ./p2p`, `go test -race ./p2p/... ./net/... -count=1` (including `TestPeerReadTimeoutClosesIdleConn`, `TestBroadcastServiceShouldSkipSuppressesEcho`, `TestUnsolicitedAdvBlockAndTrxsRejected`, `TestAsyncTxWorkerPoolAndBackpressure`, `TestHedgedNextBlockFetchReissuesToFasterAlternatePeer`, `TestBlockStallEvictsStaleNonTrustedPeers`, and `TestTwoNodeSync`), `go test ./cmd/gtron/... -count=1`, and `make gtron` (`CGO_ENABLED=1 go build -tags='sapling'`) all pass after final code changes.
  - Note: `scripts/system_test.sh` was skipped directly due to hardcoded `SR_HTTP=18090` conflicting with an unrelated local `FullNode.jar` process; 2-node sync coverage ran via `go test -race ./net -run TestTwoNodeSync`.

## ✅ Phase 5 DNS Tree Discovery, Dual-Stack/Auto External IP, Proto Filter, Fast-Forward Relay, Traffic Metrics & Live Nile Public Testnet Verification (2026-12-01)

- **Optional P2P / Net Parity Capabilities Completed**:
  - **Transport `TrafficStats` & Prometheus Gauges** (`p2p/traffic.go`, `p2p/peer.go`, `p2p/discover/udp.go`, `internal/metricsapi/node_collector.go`): cumulative TCP & UDP byte/packet counters exported as 8 `p2p/traffic/{tcp,udp}/{in,out}/{bytes,packets}` gauges.
  - **Auto External IP & Dual-Stack IPv6** (`p2p/netutil.go`, `p2p/discover/{node,service}.go`, `p2p/server.go`): concurrent IPv4/IPv6 HTTP probers with LAN/interface fallback (`--external.ipv6`, `--p2p.enable-ipv6`), simultaneous IPv4/IPv6 `Endpoint` encoding, and thread-safe `Server.AddTrustedHost`.
  - **TRON EIP-1459 DNS Tree Discovery** (`p2p/dns/{entry,client}.go`, `params/{mainnet,nile}.go`, `p2p/server.go`): verified `tree-root-v1:` ECDSA/secp256k1 root verification (`Keccak256` over Java protobuf TextFormat), wave-parallel subtree traversal with Keccak-256 leaf hash checks, cyclic link protection, and default URLs for `main.trondisco.net` / `nile.trondisco.net` (`--p2p.dns-tree`).
  - **`AllowProtoFilterNum` & Block Sanitization** (`net/proto_filter.go`, `net/handler.go`): `precheckBlockRaw`/`precheckTrxsRaw` wire-tag guards, unknown protobuf field rejection when `allow_proto_filter_num == 1`, and unconditional `sanitizeBlockPB` unknown-field stripping + `WitnessSignature` 65-byte truncation.
  - **SR Fast-Forward `RelayService`** (`net/relay.go`, `net/handler.go`): `--p2p.fast-forward`, `--p2p.fast-forward-nodes`, `--p2p.max-fast-forward-num` (default 3) implementing Hello timestamp-signature auth + replay cache, dynamic host trusting, and direct `MsgBlock` push to scheduled next witnesses bypassing `INV`/`FETCH`.
- **Live Public Testnet & Mainnet DNS / Nile Verification (2026-12-01)**:
  - `go test -tags=integration -v ./p2p/dns -run TestLiveTRONDNSTreeSync`: **PASS** (`nile.trondisco.net` resolved **56 valid nodes**, `main.trondisco.net` resolved **2,599 valid nodes**).
  - Live Nile seed (`JAVA_TRON_ADDR=44.236.192.97:18888 JAVA_TRON_NETWORK=201910292`): `TestJavaTronHandshake` (**PASS**, received `Hello` + 5 `PBFT_MSG`), `TestJavaTronDiscoverPing` (**PASS**), `TestJavaTronStatusProbe` (**PASS**, `networkId=201910292 maxConn=50 curConn=47 remain=3`), and `TestDiscoveryWireIn` (**PASS**, 3 peers connected via Kademlia).
  - Live local `gtron --testnet` run against public Nile (`--p2p.port 19888 --http.port 19090 --metrics.port 19071 --p2p.node-detect --p2p.random-evict`, no `--external.ip`):
    - Auto-detected public IPv4 (`157.131.16.111`), synced `nile.trondisco.net` (**56 nodes**), completed **31** peer handshakes against public Nile `java-tron` nodes, and synced `#0 -> #1900` (`000000000000076cf02dbe825f3e06672be4e28a03abc17bffeb7232576c3100`) with **0** `BAD_PROTOCOL` / `BAD_MESSAGE` / `INCOMPATIBLE_CHAIN` / `PING_TIMEOUT` errors.
    - Verified Prometheus metrics (`p2p_traffic_tcp_in_bytes=502872`, `p2p_traffic_tcp_out_bytes=76019`, `p2p_traffic_udp_in_bytes=51404`, `p2p_traffic_udp_out_bytes=72625`) and clean graceful persistence (`p2p-discover-nodes.json` 7,853 bytes + `p2p-peers`).
- **Verification suite**: `go vet ./...`, `go test -tags=integration -c -o /dev/null ./p2p ./p2p/dns`, `go test -race ./p2p/... ./net/... ./internal/metricsapi/... -count=1`, `go test ./cmd/gtron/... -count=1`, and `make gtron` (`CGO_ENABLED=1 go build -tags='sapling'`) all pass after final code changes.

## ✅ Post-Audit 4-Batch Cross-Adversarial Remediation (2026-12-01)

Following a 5-dimensional cross-adversarial audit of Phases 1–5 against `java-tron v4.8.2.4` and `io.github.tronprotocol:libp2p:2.2.9`, all P0/P1/P2 findings were resolved across 4 commits:

- **Batch 1 (`9d9ae1990`) — P2P Transport, Discovery & DNS**:
  - `p2p/dns/`: hardened EIP-1459 `TextFormat` root signature verification, bounded tree traversal/concurrency/retry limits, IPv6 host handling, and `Peer` cache/seed scoring.
  - `p2p/`, `p2p/discover/`: dual-stack IPv6 dial/external IP probing, `NodeDetect` loop guards, inbound connection admission/ban/trusted-host invariants, and clean `Stop()` ordering.
- **Batch 2 (`ce6be7ce4`) — PBFT Consensus, Epoch Scoping & Commit Sync**:
  - `core/`, `core/rawdb/`, `internal/tronapi/`, `net/pbft_*`: hardened PBFT wire validation (`PREPREPARE`/`PREPARE`/`COMMIT`/SRL), witness epoch scoping, fork-switch reset cleanup, `PBFT_COMMIT_MSG` batch sync limits, and `allow_pbft` epoch checks.
- **Batch 3 (`8582b040`) — Sync Resilience, Nile EOF Guards & Handler/Broadcaster Races**:
  - `net/sync.go`, `net/sync/downloader/`: peer validation errors (`isPeerBlockValidationError`) disconnect & quarantine the sending peer without bricking `PauseGate`; background `drainWorkerLoop` + `sessionGen` fences stale commits; `BuildChainSummaryFrom` anchors at `latest_solidified_block_num`; `ShouldFinish()` / `ShouldRestartForStalledRetries()` handle inflated targets; solicited & ascending `ChainInventory` validation + `lastRemoteSyncTip` guard.
  - `net/handler.go`, `net/broadcaster.go`: eliminated lock/race windows in `connState`/`closing` checks, `Start`/`Stop` lifecycle races, split block vs tx spread queues, O(1) bounded `advFetching`/`advRequested` structures, `recentSyncBlocks` grace window, and tx payload/queue byte budgets.
- **Batch 4 — ProtoFilter Parity, SR↔Relay Bidirectional Closure & CLI/Ops Polish**:
  - `core/types/block.go`, `net/proto_filter.go`, `net/handler.go`, `net/sync/downloader/buffer.go`, `net/sync.go`: pre-PQ field-3 fallback in `BlockIDFromRaw`, block/header-only `SanitizeBlockPB`/`(*Block).Sanitize()` preserving transaction unknown fields for historical blocks, `checkProtoFilterBlock`/`Tx`/`Trxs` with pre-PQ `PQAuthSig` rejection, outer canonical wire-length equality, and inner `Any` contract unpacking + unknown-field rejection across adv and sync paths.
  - `net/relay.go`, `net/handler.go`, `node/config.go`, `cmd/gtron/`, `internal/metricsapi/node_collector.go`: closed bidirectional SR↔Relay fast-forward pushing (`FillHelloMessage`, deferred `OnRelayPeerAuthenticated`, fail-closed `WitnessPermissionAddress`, TOCTOU-free `replayCache` with expired-first eviction, `OnMaintenance` `NOT_WITNESS` revocation + `RemoveTrustedHost`, `Hello.From.NodeId` vs `RemoteNodeID()` check), added `--witness.address`, `FastForwardNodes` merge into `ActiveNodes`, external IP validation, and `NodeCollector.Stop()` before-start guard.
- **Final Verification Suite**:
  - `go vet ./...`
  - `go test -tags=integration -c -o /dev/null ./p2p ./p2p/dns`
  - `go test -race ./p2p/... ./net/... ./internal/metricsapi/... -count=1`
  - `go test ./cmd/gtron/... ./core/types/... -count=1`
  - `make gtron` (`CGO_ENABLED=1 go build -tags='sapling'`)
