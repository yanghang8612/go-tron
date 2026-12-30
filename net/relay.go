package net

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/binary"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	defaultMaxFastForwardNum       = 4
	maxFastForwardPeersPerAddress  = 5
	fastForwardHelloWindow         = 5 * time.Minute
	fastForwardReplayCacheMax      = 100
	defaultRelayDNSRefreshInterval = time.Minute
	defaultRelayDNSTimeout         = 2 * time.Second
)

// RelayConfig configures java-tron SR Fast-Forward / RelayService behavior.
type RelayConfig struct {
	FastForward       bool
	FastForwardNodes  []string
	MaxFastForwardNum int
	WitnessKey        *ecdsa.PrivateKey
	WitnessAddress    tcommon.Address
	// IsMaster optionally reports whether this SR is currently the BackupManager
	// MASTER (matching java-tron RelayService.java:90,192). Nil means Master.
	IsMaster func() bool
}

// RelayService implements java-tron's Fast-Forward SR relay protocol:
// - Witness outbound Hello signing when dialing configured FastForwardNodes
// - Fast-Forward relay inbound Hello verification + dynamic host trusting
// - Direct MsgBlock push to the next N scheduled witnesses bypassing INV/FETCH
type RelayService struct {
	chain   *core.BlockChain
	handler *TronHandler
	cfg     RelayConfig

	fastForwardEndpoints map[string]struct{}
	fastForwardHosts     map[string]struct{}
	fastForwardDomains   []string

	ctx                context.Context
	cancel             context.CancelFunc
	lookupIPFn         func(ctx context.Context, host string) ([]net.IP, error)
	dnsRefreshInterval time.Duration
	dnsTimeout         time.Duration

	mu                  sync.Mutex
	isMasterFn          func() bool
	extraKeys           map[tcommon.Address]*ecdsa.PrivateKey
	resolvedByDomain    map[string][]string
	resolvedSnapshot    atomic.Pointer[map[string]struct{}]
	lastDNSLookupNanos  atomic.Int64
	dnsRefreshing       atomic.Bool
	stopped             atomic.Bool
	stopOnce            sync.Once
	dnsWG               sync.WaitGroup
	replayCache         map[tcommon.Address]int64
	nextAuthSeq         uint64
	trustedByHost       map[string]map[*p2p.Peer]trustedRelayEntry
	dynamicTrustedHosts map[string]struct{}

	// Optional test hook fired between OnMaintenance's handler.mu snapshot and
	// r.mu reconciliation for deterministic concurrency verification.
	testAfterMaintenanceSnapshot atomic.Pointer[func()]
}

type trustedRelayEntry struct {
	witness tcommon.Address
	seq     uint64
}

func defaultRelayLookupIP(ctx context.Context, host string) ([]net.IP, error) {
	return net.DefaultResolver.LookupIP(ctx, "ip", host)
}

// NewRelayService constructs a RelayService bound to chain and handler.
func NewRelayService(chain *core.BlockChain, handler *TronHandler, cfg RelayConfig) *RelayService {
	return newRelayServiceWithResolver(chain, handler, cfg, nil)
}

func newRelayServiceWithResolver(chain *core.BlockChain, handler *TronHandler, cfg RelayConfig, lookupFn func(ctx context.Context, host string) ([]net.IP, error)) *RelayService {
	if cfg.MaxFastForwardNum <= 0 {
		cfg.MaxFastForwardNum = defaultMaxFastForwardNum
	}
	if cfg.WitnessKey != nil && cfg.WitnessAddress == (tcommon.Address{}) {
		cfg.WitnessAddress = crypto.PubkeyToAddress(&cfg.WitnessKey.PublicKey)
	}
	if lookupFn == nil {
		lookupFn = defaultRelayLookupIP
	}
	endpoints := make(map[string]struct{}, len(cfg.FastForwardNodes))
	hosts := make(map[string]struct{})
	var domains []string
	for _, entry := range cfg.FastForwardNodes {
		ep, hostOnly := normalizeRelayEndpoint(entry)
		if ep != "" {
			endpoints[ep] = struct{}{}
			if h, _, err := net.SplitHostPort(ep); err == nil && net.ParseIP(h) == nil {
				domains = append(domains, ep)
			}
		} else if hostOnly != "" {
			hosts[hostOnly] = struct{}{}
			if net.ParseIP(hostOnly) == nil {
				domains = append(domains, hostOnly)
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &RelayService{
		chain:                chain,
		handler:              handler,
		cfg:                  cfg,
		fastForwardEndpoints: endpoints,
		fastForwardHosts:     hosts,
		fastForwardDomains:   domains,
		ctx:                  ctx,
		cancel:               cancel,
		lookupIPFn:           lookupFn,
		dnsRefreshInterval:   defaultRelayDNSRefreshInterval,
		dnsTimeout:           defaultRelayDNSTimeout,
		isMasterFn:           cfg.IsMaster,
		resolvedByDomain:     make(map[string][]string, len(domains)),
		replayCache:          make(map[tcommon.Address]int64),
		trustedByHost:        make(map[string]map[*p2p.Peer]trustedRelayEntry),
		dynamicTrustedHosts:  make(map[string]struct{}),
	}
	empty := make(map[string]struct{})
	r.resolvedSnapshot.Store(&empty)
	if len(domains) > 0 {
		// Single bounded startup pre-warm; subsequent refreshes run asynchronously
		// so handshake/readLoop goroutines never block on DNS.
		r.refreshDNSOnce()
	} else {
		r.lastDNSLookupNanos.Store(time.Now().UnixNano())
	}
	return r
}

// Stop cancels any in-flight asynchronous DNS refreshes and waits for them to exit.
func (r *RelayService) Stop() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.stopped.Store(true)
	r.stopOnce.Do(func() {
		if r.cancel != nil {
			r.cancel()
		}
	})
	r.mu.Unlock()
	r.dnsWG.Wait()
}

func (r *RelayService) lookupDomainEntry(domainEntry string) ([]string, bool) {
	timeout := r.dnsTimeout
	if timeout <= 0 {
		timeout = defaultRelayDNSTimeout
	}
	qctx, cancel := context.WithTimeout(r.ctx, timeout)
	defer cancel()

	lookup := r.lookupIPFn
	if lookup == nil {
		lookup = defaultRelayLookupIP
	}
	if h, p, err := net.SplitHostPort(domainEntry); err == nil && p != "" {
		ips, lerr := lookup(qctx, h)
		if lerr != nil || len(ips) == 0 {
			return nil, false
		}
		out := make([]string, 0, len(ips))
		for _, ip := range ips {
			out = append(out, net.JoinHostPort(ip.String(), p))
		}
		return out, true
	}
	ips, lerr := lookup(qctx, domainEntry)
	if lerr != nil || len(ips) == 0 {
		return nil, false
	}
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		out = append(out, ip.String())
	}
	return out, true
}

func (r *RelayService) refreshDNSOnce() {
	updated := make(map[string][]string, len(r.fastForwardDomains))
	for _, domainEntry := range r.fastForwardDomains {
		if keys, ok := r.lookupDomainEntry(domainEntry); ok {
			updated[domainEntry] = keys
		}
	}
	r.mu.Lock()
	if r.resolvedByDomain == nil {
		r.resolvedByDomain = make(map[string][]string, len(r.fastForwardDomains))
	}
	for domainEntry, keys := range updated {
		r.resolvedByDomain[domainEntry] = keys
	}
	// Rebuild immutable merged snapshot preserving last-known-good IPs for any
	// domains that failed transiently in this refresh pass.
	merged := make(map[string]struct{})
	for _, keys := range r.resolvedByDomain {
		for _, k := range keys {
			merged[k] = struct{}{}
		}
	}
	r.resolvedSnapshot.Store(&merged)
	r.lastDNSLookupNanos.Store(time.Now().UnixNano())
	r.mu.Unlock()
}

func (r *RelayService) triggerAsyncDNSRefresh() {
	if r == nil || len(r.fastForwardDomains) == 0 {
		return
	}
	if !r.dnsRefreshing.CompareAndSwap(false, true) {
		return
	}
	r.mu.Lock()
	if r.stopped.Load() {
		r.mu.Unlock()
		r.dnsRefreshing.Store(false)
		return
	}
	r.dnsWG.Add(1)
	r.mu.Unlock()
	go func() {
		defer r.dnsWG.Done()
		defer r.dnsRefreshing.Store(false)
		r.refreshDNSOnce()
	}()
}

// SetMasterFunc wires a BackupManager.IsMaster predicate into RelayService so
// standby Slave SRs do not authenticate to or dial Fast-Forward relays.
func (r *RelayService) SetMasterFunc(fn func() bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.isMasterFn = fn
	r.mu.Unlock()
	r.ReconcileActiveNodes()
}

// AddWitness registers an additional local SR signing key (from
// --witness.keys-file) so multi-SR nodes can fast-forward blocks produced by
// any local SR.
func (r *RelayService) AddWitness(witnessAddr tcommon.Address, key *ecdsa.PrivateKey) {
	if r == nil || key == nil {
		return
	}
	if witnessAddr == (tcommon.Address{}) {
		witnessAddr = crypto.PubkeyToAddress(&key.PublicKey)
	}
	r.mu.Lock()
	if r.extraKeys == nil {
		r.extraKeys = make(map[tcommon.Address]*ecdsa.PrivateKey)
	}
	r.extraKeys[witnessAddr] = key
	r.mu.Unlock()
}

func (r *RelayService) isMaster() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	fn := r.isMasterFn
	r.mu.Unlock()
	return fn == nil || fn()
}

func (r *RelayService) activeLocalWitnessKeyFrom(activeSet map[tcommon.Address]struct{}) (tcommon.Address, *ecdsa.PrivateKey, bool) {
	if r.cfg.WitnessKey != nil {
		if activeSet != nil {
			if _, ok := activeSet[r.cfg.WitnessAddress]; ok {
				return r.cfg.WitnessAddress, r.cfg.WitnessKey, true
			}
		} else if r.isActiveWitness(r.cfg.WitnessAddress) {
			return r.cfg.WitnessAddress, r.cfg.WitnessKey, true
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for addr, k := range r.extraKeys {
		if activeSet != nil {
			if _, ok := activeSet[addr]; ok {
				return addr, k, true
			}
		} else if r.isActiveWitness(addr) {
			return addr, k, true
		}
	}
	return tcommon.Address{}, nil, false
}

func (r *RelayService) activeLocalWitnessKey() (tcommon.Address, *ecdsa.PrivateKey, bool) {
	return r.activeLocalWitnessKeyFrom(nil)
}

func (r *RelayService) ownsWitness(addr tcommon.Address) bool {
	if r.cfg.WitnessKey != nil && addr == r.cfg.WitnessAddress {
		return true
	}
	r.mu.Lock()
	_, ok := r.extraKeys[addr]
	r.mu.Unlock()
	return ok
}

// ReconcileActiveNodes dynamically adds or removes FastForwardNodes from
// p2p.Server's active dial list based on active-witness membership and
// BackupManager Master status (matching java-tron RelayService.java:89-100).
func (r *RelayService) ReconcileActiveNodes() {
	r.reconcileActiveNodesWithSet(nil)
}

func (r *RelayService) reconcileActiveNodesWithSet(activeSet map[tcommon.Address]struct{}) {
	if r == nil || len(r.cfg.FastForwardNodes) == 0 || r.handler == nil {
		return
	}
	_, _, hasActive := r.activeLocalWitnessKeyFrom(activeSet)
	if r.isMaster() && hasActive {
		if r.handler.server != nil {
			r.handler.server.SetDynamicActiveNodes(r.cfg.FastForwardNodes)
		}
		return
	}
	if r.handler.server != nil {
		r.handler.server.SetDynamicActiveNodes(nil)
	}
	var toDisconnect []*p2p.Peer
	r.handler.mu.RLock()
	for _, ps := range r.handler.peers {
		if ps != nil && ps.peer != nil && ps.isFastForwardRelay.Load() {
			toDisconnect = append(toDisconnect, ps.peer)
		}
	}
	r.handler.mu.RUnlock()
	for _, peer := range toDisconnect {
		r.handler.disconnectPeer(peer, corepb.ReasonCode_NOT_WITNESS)
	}
}

// IsFastForward reports whether fast-forward relay verification & direct block
// push are enabled on this node.
func (r *RelayService) IsFastForward() bool {
	return r != nil && r.cfg.FastForward
}

// IsConfiguredRelayPeer reports whether peer matches a configured SR
// Fast-Forward relay node (by exact host:port endpoint when configured with a
// port, or by IP/DNS-resolved host when configured bare). Inbound connections
// match by host IP (for direct block push) while FillHelloMessage still
// requires an outbound connection before signing a witness Hello.
func (r *RelayService) IsConfiguredRelayPeer(peer *p2p.Peer) bool {
	if r == nil || peer == nil {
		return false
	}
	if len(r.fastForwardEndpoints) == 0 && len(r.fastForwardHosts) == 0 {
		return false
	}
	ep, _ := normalizeRelayEndpoint(peer.ID())
	if ep != "" {
		if _, ok := r.fastForwardEndpoints[ep]; ok {
			return true
		}
	}
	host := normalizeRelayHost(peer.ID())
	if len(r.fastForwardHosts) > 0 && host != "" {
		if _, ok := r.fastForwardHosts[host]; ok {
			return true
		}
	}
	if peer.Inbound() && host != "" {
		// An inbound relay connection originates from an ephemeral TCP source
		// port, so match its remote IP against the host part of configured
		// FastForwardNodes endpoints.
		for configuredEP := range r.fastForwardEndpoints {
			if normalizeRelayHost(configuredEP) == host {
				return true
			}
		}
	}
	if len(r.fastForwardDomains) > 0 {
		refreshInterval := r.dnsRefreshInterval
		if refreshInterval <= 0 {
			refreshInterval = defaultRelayDNSRefreshInterval
		}
		last := r.lastDNSLookupNanos.Load()
		if last == 0 || time.Since(time.Unix(0, last)) >= refreshInterval {
			r.triggerAsyncDNSRefresh()
		}
		if snapPtr := r.resolvedSnapshot.Load(); snapPtr != nil {
			resolved := *snapPtr
			if ep != "" {
				if _, ok := resolved[ep]; ok {
					return true
				}
			}
			if host != "" {
				if _, ok := resolved[host]; ok {
					return true
				}
				if peer.Inbound() {
					for resolvedKey := range resolved {
						if normalizeRelayHost(resolvedKey) == host {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

// FillHelloMessage populates HelloMessage.Address and HelloMessage.Signature
// when this node is an active MASTER witness handshaking with a configured
// fastForward relay node (inbound or outbound, mirroring
// java-tron RelayService.fillHelloMessage).
func (r *RelayService) FillHelloMessage(hello *corepb.HelloMessage, peer *p2p.Peer) {
	if r == nil || hello == nil || peer == nil || !r.isMaster() {
		return
	}
	if !r.IsConfiguredRelayPeer(peer) {
		return
	}
	witnessAddr, witnessKey, ok := r.activeLocalWitnessKey()
	if !ok {
		return
	}
	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(hello.Timestamp))
	digest := sha256.Sum256(tsBuf[:])
	sig, err := crypto.Sign(digest[:], witnessKey)
	if err != nil || len(sig) != 65 {
		return
	}
	sig[64] += 27 // java-tron Ethereum recovery byte convention
	hello.Address = append([]byte(nil), witnessAddr[:]...)
	hello.Signature = sig
}

// CheckHelloMessage authenticates an inbound SR fast-forward Hello when
// FastForward is enabled. Returns (witnessAddress, true) on pass (or when
// FastForward is disabled). Dynamic host trust is deferred to
// OnRelayPeerAuthenticated once all Hello checks commit peerStateHandshaked.
func (r *RelayService) CheckHelloMessage(hello *corepb.HelloMessage, peer *p2p.Peer) (tcommon.Address, bool) {
	if r == nil || !r.cfg.FastForward {
		return tcommon.Address{}, true
	}
	if r.chain == nil || hello == nil || peer == nil || len(hello.Address) != tcommon.AddressLength {
		return tcommon.Address{}, false
	}
	addr := tcommon.BytesToAddress(hello.Address)
	if !r.isActiveWitness(addr) {
		return tcommon.Address{}, false
	}
	if r.countPeersByWitness(addr) >= maxFastForwardPeersPerAddress {
		return tcommon.Address{}, false
	}
	if !core.ValidateTxSignatureLength(hello.Signature) {
		return tcommon.Address{}, false
	}
	nowMs := time.Now().UnixMilli()
	winMs := fastForwardHelloWindow.Milliseconds()
	if hello.Timestamp < nowMs-winMs || hello.Timestamp > nowMs+winMs {
		return tcommon.Address{}, false
	}

	r.mu.Lock()
	if lastTs, seen := r.replayCache[addr]; seen && hello.Timestamp <= lastTs {
		r.mu.Unlock()
		return tcommon.Address{}, false
	}
	r.mu.Unlock()

	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(hello.Timestamp))
	digest := sha256.Sum256(tsBuf[:])
	recSig, err := types.SignatureForRecovery(hello.Signature)
	if err != nil {
		return tcommon.Address{}, false
	}
	sigAddr, err := crypto.SigToAddressStrictJava(digest[:], recSig)
	if err != nil {
		return tcommon.Address{}, false
	}

	expectedSigner, ok := r.chain.WitnessPermissionAddress(addr)
	if !ok || sigAddr != expectedSigner {
		return tcommon.Address{}, false
	}

	r.mu.Lock()
	if lastTs, seen := r.replayCache[addr]; seen && hello.Timestamp <= lastTs {
		r.mu.Unlock()
		return tcommon.Address{}, false
	}
	if len(r.replayCache) >= fastForwardReplayCacheMax {
		if _, exists := r.replayCache[addr]; !exists {
			cutoff := time.Now().UnixMilli() - winMs
			for k, ts := range r.replayCache {
				if ts < cutoff {
					delete(r.replayCache, k)
				}
			}
			if len(r.replayCache) >= fastForwardReplayCacheMax {
				var oldestAddr tcommon.Address
				var oldestTs int64
				first := true
				for k, ts := range r.replayCache {
					if first || ts < oldestTs {
						oldestAddr = k
						oldestTs = ts
						first = false
					}
				}
				if !first {
					delete(r.replayCache, oldestAddr)
				}
			}
		}
	}
	r.replayCache[addr] = hello.Timestamp
	r.mu.Unlock()

	return addr, true
}

// OnRelayPeerAuthenticated grants dynamic trusted-host status after full Hello
// validation commits peerStateHandshaked on an inbound SR relay connection.
func (r *RelayService) OnRelayPeerAuthenticated(peer *p2p.Peer) {
	if r == nil || !r.cfg.FastForward || peer == nil || r.handler == nil || r.handler.server == nil {
		return
	}
	host := normalizeRelayHost(peer.ID())
	if host == "" {
		return
	}
	var witnessAddr tcommon.Address
	if ps := r.handler.lookupPeerState(peer); ps != nil {
		r.handler.mu.RLock()
		witnessAddr = ps.witnessAddr
		r.handler.mu.RUnlock()
	}
	r.mu.Lock()
	if r.trustedByHost == nil {
		r.trustedByHost = make(map[string]map[*p2p.Peer]trustedRelayEntry)
	}
	if r.dynamicTrustedHosts == nil {
		r.dynamicTrustedHosts = make(map[string]struct{})
	}
	if r.trustedByHost[host] == nil {
		r.trustedByHost[host] = make(map[*p2p.Peer]trustedRelayEntry)
	}
	r.nextAuthSeq++
	r.trustedByHost[host][peer] = trustedRelayEntry{witness: witnessAddr, seq: r.nextAuthSeq}
	r.dynamicTrustedHosts[host] = struct{}{}
	// Serialize dynamic host trust updates under r.mu so a concurrent disconnect
	// on the same host cannot revoke trust added for this peer.
	r.handler.server.AddTrustedHost(host)
	r.mu.Unlock()
}

// OnPeerDisconnected revokes dynamic relay host trust when the last
// authenticated relay peer on that host disconnects.
func (r *RelayService) OnPeerDisconnected(peer *p2p.Peer) {
	if r == nil || !r.cfg.FastForward || peer == nil || r.handler == nil || r.handler.server == nil {
		return
	}
	host := normalizeRelayHost(peer.ID())
	if host == "" {
		return
	}
	shouldCheck := false
	r.mu.Lock()
	if peers := r.trustedByHost[host]; peers != nil {
		delete(peers, peer)
		if len(peers) == 0 {
			shouldCheck = true
		}
	}
	r.mu.Unlock()
	if !shouldCheck {
		return
	}
	// Defensive check against any other active relay peer sharing the host.
	stillHasRelay := false
	r.handler.mu.RLock()
	for _, ps := range r.handler.peers {
		if ps != nil && ps.peer != nil && ps.peer != peer && ps.isRelayPeer.Load() {
			if normalizeRelayHost(ps.peer.ID()) == host {
				stillHasRelay = true
				break
			}
		}
	}
	r.handler.mu.RUnlock()
	if stillHasRelay {
		return
	}
	// Re-verify under r.mu before revoking so a newly authenticated peer on the
	// same host that called AddTrustedHost concurrently is never stripped.
	r.mu.Lock()
	if _, tracked := r.dynamicTrustedHosts[host]; tracked && len(r.trustedByHost[host]) == 0 {
		delete(r.trustedByHost, host)
		delete(r.dynamicTrustedHosts, host)
		r.handler.server.RemoveTrustedHost(host)
	}
	r.mu.Unlock()
}

// BroadcastBlock pushes block directly as MsgBlock (bypassing INV/FETCH):
// - In FastForward relay mode: pushes to the next MaxFastForwardNum scheduled witnesses.
// - In SR mode (with FastForwardNodes): pushes locally produced blocks to configured relay peers.
func (r *RelayService) BroadcastBlock(block *types.Block) {
	if r == nil || block == nil || r.handler == nil || r.chain == nil {
		return
	}
	var targets map[tcommon.Address]struct{}
	relayMode := r.cfg.FastForward
	srMode := !relayMode && (len(r.fastForwardEndpoints) > 0 || len(r.fastForwardHosts) > 0)
	switch {
	case relayMode:
		targets = r.nextWitnesses(block.WitnessAddress(), r.cfg.MaxFastForwardNum)
		if len(targets) == 0 {
			return
		}
	case srMode:
		if !r.isMaster() || !r.ownsWitness(block.WitnessAddress()) || !r.isActiveWitness(block.WitnessAddress()) {
			return
		}
	default:
		return
	}

	blockHash := block.Hash()
	r.handler.mu.RLock()
	var dest []*peerState
	for _, ps := range r.handler.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked || ps.needSyncFromUs || ps.peerSawUsBehind {
			continue
		}
		if relayMode {
			if !ps.isRelayPeer.Load() {
				continue
			}
			if _, ok := targets[ps.witnessAddr]; !ok {
				continue
			}
		} else {
			if !ps.isFastForwardRelay.Load() {
				continue
			}
		}
		if ps.hasAdvReceived(corepb.Inventory_BLOCK, blockHash) || ps.hasAdvSpread(corepb.Inventory_BLOCK, blockHash) {
			continue
		}
		dest = append(dest, ps)
	}
	r.handler.mu.RUnlock()
	if len(dest) == 0 {
		return
	}

	payload, err := proto.Marshal(block.Proto())
	if err != nil {
		return
	}
	prepared := p2p.NewPreparedMsg(p2p.MsgBlock, payload)
	for _, ps := range dest {
		if peerTrySendPrepared(ps.peer, prepared) {
			ps.recordAdvSpread(corepb.Inventory_BLOCK, []tcommon.Hash{blockHash})
		}
	}
}

// OnMaintenance enforces SR witness rotation for fast-forward links:
//   - In FastForward relay mode: disconnects relay peers that dropped out of activeWitnesses
//     with NOT_WITNESS and revokes their dynamic trusted host if no active relay peer remains on that host.
//   - In SR mode (with FastForwardNodes): disconnects outbound relay peers with NOT_WITNESS if this
//     node is no longer in activeWitnesses.
func (r *RelayService) OnMaintenance(_ *types.Block, activeWitnesses []tcommon.Address) {
	if r == nil || r.handler == nil {
		return
	}
	if len(activeWitnesses) == 0 && r.chain != nil {
		activeWitnesses = r.chain.ActiveWitnesses()
	}
	activeSet := make(map[tcommon.Address]struct{}, len(activeWitnesses))
	for _, w := range activeWitnesses {
		activeSet[w] = struct{}{}
	}

	if r.cfg.FastForward {
		var toDisconnect []*p2p.Peer
		toDisconnectSet := make(map[*p2p.Peer]struct{})
		connectedRelayPeers := make(map[*p2p.Peer]struct{})
		revokedHosts := make(map[string]struct{})
		stillTrustedHosts := make(map[string]bool)

		r.mu.Lock()
		snapAuthSeq := r.nextAuthSeq
		r.mu.Unlock()

		r.handler.mu.RLock()
		for _, ps := range r.handler.peers {
			if ps == nil || ps.peer == nil || !ps.isRelayPeer.Load() {
				continue
			}
			connectedRelayPeers[ps.peer] = struct{}{}
			host := normalizeRelayHost(ps.peer.ID())
			if _, ok := activeSet[ps.witnessAddr]; ok {
				if host != "" {
					stillTrustedHosts[host] = true
				}
				continue
			}
			toDisconnect = append(toDisconnect, ps.peer)
			toDisconnectSet[ps.peer] = struct{}{}
			if host != "" {
				revokedHosts[host] = struct{}{}
			}
		}
		r.handler.mu.RUnlock()

		if hook := r.testAfterMaintenanceSnapshot.Load(); hook != nil && *hook != nil {
			(*hook)()
		}

		// Reconcile tracked dynamic trusted hosts against both active witnesses
		// and currently connected relay peers so offline/rotated witnesses cannot
		// retain permanent dynamic trust bypass.
		r.mu.Lock()
		for host := range r.dynamicTrustedHosts {
			peers := r.trustedByHost[host]
			for p, entry := range peers {
				_, isConnected := connectedRelayPeers[p]
				_, disconnecting := toDisconnectSet[p]
				_, isActive := activeSet[entry.witness]
				staleDisconnected := !isConnected && entry.seq <= snapAuthSeq
				if staleDisconnected || disconnecting || p.IsClosed() || (entry.witness != (tcommon.Address{}) && !isActive) {
					delete(peers, p)
				}
			}
			if len(peers) == 0 {
				delete(r.trustedByHost, host)
				delete(r.dynamicTrustedHosts, host)
				if !stillTrustedHosts[host] {
					revokedHosts[host] = struct{}{}
				}
			} else if !stillTrustedHosts[host] {
				// Any remaining tracked peer is connected and active.
				stillTrustedHosts[host] = true
			}
		}
		if r.handler.server != nil {
			for host := range revokedHosts {
				if !stillTrustedHosts[host] && len(r.trustedByHost[host]) == 0 {
					r.handler.server.RemoveTrustedHost(host)
				}
			}
		}
		r.mu.Unlock()

		for _, peer := range toDisconnect {
			r.handler.disconnectPeer(peer, corepb.ReasonCode_NOT_WITNESS)
		}
		return
	}

	if len(r.fastForwardEndpoints) > 0 || len(r.fastForwardHosts) > 0 {
		r.reconcileActiveNodesWithSet(activeSet)
	}
}

func (r *RelayService) isActiveWitness(addr tcommon.Address) bool {
	if r.chain == nil {
		return false
	}
	for _, w := range r.chain.ActiveWitnesses() {
		if w == addr {
			return true
		}
	}
	return false
}

func (r *RelayService) countPeersByWitness(addr tcommon.Address) int {
	if r.handler == nil {
		return 0
	}
	r.handler.mu.RLock()
	defer r.handler.mu.RUnlock()
	return r.handler.countPeersByWitnessLocked(addr)
}

func (h *TronHandler) countPeersByWitnessLocked(addr tcommon.Address) int {
	cnt := 0
	for _, ps := range h.peers {
		if ps != nil && ps.connState == peerStateHandshaked && ps.witnessAddr == addr {
			cnt++
		}
	}
	return cnt
}

func (r *RelayService) nextWitnesses(current tcommon.Address, count int) map[tcommon.Address]struct{} {
	active := r.chain.ActiveWitnesses()
	out := make(map[tcommon.Address]struct{})
	if len(active) == 0 {
		return out
	}
	idx := -1
	for i, w := range active {
		if w == current {
			idx = i
			break
		}
	}
	if idx < 0 {
		for _, w := range active {
			out[w] = struct{}{}
		}
		return out
	}
	for range count {
		idx = (idx + 1) % len(active)
		out[active[idx]] = struct{}{}
	}
	return out
}

func normalizeRelayEndpoint(entry string) (endpoint string, hostOnly string) {
	s := strings.TrimSpace(entry)
	if s == "" {
		return "", ""
	}
	if host, port, err := net.SplitHostPort(s); err == nil && port != "" {
		h := normalizeRelayHost(host)
		if h == "" {
			return "", ""
		}
		return net.JoinHostPort(h, port), ""
	}
	return "", normalizeRelayHost(s)
}

func normalizeRelayHost(entry string) string {
	s := strings.TrimSpace(entry)
	if s == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		s = host
	}
	s = strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
	if ip := net.ParseIP(s); ip != nil {
		return ip.String()
	}
	return s
}
