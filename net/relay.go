package net

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/binary"
	"net"
	"strings"
	"sync"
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
	defaultMaxFastForwardNum      = 3
	maxFastForwardPeersPerAddress = 5
	fastForwardHelloWindow        = 5 * time.Minute
	fastForwardReplayCacheMax     = 100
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

	mu            sync.Mutex
	isMasterFn    func() bool
	extraKeys     map[tcommon.Address]*ecdsa.PrivateKey
	resolvedHosts map[string]struct{}
	lastDNSLookup time.Time
	replayCache   map[tcommon.Address]int64
}

// NewRelayService constructs a RelayService bound to chain and handler.
func NewRelayService(chain *core.BlockChain, handler *TronHandler, cfg RelayConfig) *RelayService {
	if cfg.MaxFastForwardNum <= 0 {
		cfg.MaxFastForwardNum = defaultMaxFastForwardNum
	}
	if cfg.WitnessKey != nil && cfg.WitnessAddress == (tcommon.Address{}) {
		cfg.WitnessAddress = crypto.PubkeyToAddress(&cfg.WitnessKey.PublicKey)
	}
	endpoints := make(map[string]struct{}, len(cfg.FastForwardNodes))
	hosts := make(map[string]struct{})
	var domains []string
	resolved := make(map[string]struct{})
	for _, entry := range cfg.FastForwardNodes {
		ep, hostOnly := normalizeRelayEndpoint(entry)
		if ep != "" {
			endpoints[ep] = struct{}{}
			if h, p, err := net.SplitHostPort(ep); err == nil && net.ParseIP(h) == nil {
				domains = append(domains, ep)
				if ips, lerr := net.LookupIP(h); lerr == nil {
					for _, ip := range ips {
						resolved[net.JoinHostPort(ip.String(), p)] = struct{}{}
					}
				}
			}
		} else if hostOnly != "" {
			hosts[hostOnly] = struct{}{}
			if net.ParseIP(hostOnly) == nil {
				domains = append(domains, hostOnly)
				if ips, lerr := net.LookupIP(hostOnly); lerr == nil {
					for _, ip := range ips {
						resolved[ip.String()] = struct{}{}
					}
				}
			}
		}
	}
	return &RelayService{
		chain:                chain,
		handler:              handler,
		cfg:                  cfg,
		fastForwardEndpoints: endpoints,
		fastForwardHosts:     hosts,
		fastForwardDomains:   domains,
		isMasterFn:           cfg.IsMaster,
		resolvedHosts:        resolved,
		lastDNSLookup:        time.Now(),
		replayCache:          make(map[tcommon.Address]int64),
	}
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
		matchResolved := func() bool {
			if ep != "" {
				if _, ok := r.resolvedHosts[ep]; ok {
					return true
				}
			}
			if host != "" {
				if _, ok := r.resolvedHosts[host]; ok {
					return true
				}
				if peer.Inbound() {
					for resolvedKey := range r.resolvedHosts {
						if normalizeRelayHost(resolvedKey) == host {
							return true
						}
					}
				}
			}
			return false
		}
		r.mu.Lock()
		expired := time.Since(r.lastDNSLookup) >= time.Minute
		if !expired && matchResolved() {
			r.mu.Unlock()
			return true
		}
		shouldRefresh := expired
		if shouldRefresh {
			r.lastDNSLookup = time.Now()
		}
		r.mu.Unlock()
		if shouldRefresh {
			fresh := make(map[string]struct{})
			anySuccess := false
			for _, domainEntry := range r.fastForwardDomains {
				if h, p, err := net.SplitHostPort(domainEntry); err == nil && p != "" {
					if ips, lerr := net.LookupIP(h); lerr == nil {
						anySuccess = true
						for _, ip := range ips {
							fresh[net.JoinHostPort(ip.String(), p)] = struct{}{}
						}
					}
				} else if ips, lerr := net.LookupIP(domainEntry); lerr == nil {
					anySuccess = true
					for _, ip := range ips {
						fresh[ip.String()] = struct{}{}
					}
				}
			}
			r.mu.Lock()
			if anySuccess {
				// Replace superseded DNS answers so retired IPs do not keep
				// relay classification indefinitely.
				r.resolvedHosts = fresh
			}
			ok := matchResolved()
			r.mu.Unlock()
			return ok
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
	if len(hello.Signature) != 65 {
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
	var norm [65]byte
	copy(norm[:], hello.Signature)
	switch norm[64] {
	case 0, 1:
	case 27, 28:
		norm[64] -= 27
	default:
		return tcommon.Address{}, false
	}
	sigAddr, err := crypto.SigToAddressStrict(digest[:], norm[:])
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
	if host := normalizeRelayHost(peer.ID()); host != "" {
		r.handler.server.AddTrustedHost(host)
	}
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
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked || ps.needSyncFromUs {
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
	for _, ps := range dest {
		ps.recordAdvSpread(corepb.Inventory_BLOCK, []tcommon.Hash{blockHash})
		ps.peer.Send(p2p.MsgBlock, payload)
	}
}

// OnMaintenance enforces SR witness rotation for fast-forward links:
// - In FastForward relay mode: disconnects relay peers that dropped out of activeWitnesses
//   with NOT_WITNESS and revokes their dynamic trusted host if no active relay peer remains on that host.
// - In SR mode (with FastForwardNodes): disconnects outbound relay peers with NOT_WITNESS if this
//   node is no longer in activeWitnesses.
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
		revokedHosts := make(map[string]struct{})
		stillTrustedHosts := make(map[string]bool)

		r.handler.mu.RLock()
		for _, ps := range r.handler.peers {
			if ps == nil || ps.peer == nil || !ps.isRelayPeer.Load() {
				continue
			}
			host := normalizeRelayHost(ps.peer.ID())
			if _, ok := activeSet[ps.witnessAddr]; ok {
				if host != "" {
					stillTrustedHosts[host] = true
				}
				continue
			}
			toDisconnect = append(toDisconnect, ps.peer)
			if host != "" {
				revokedHosts[host] = struct{}{}
			}
		}
		r.handler.mu.RUnlock()

		for _, peer := range toDisconnect {
			r.handler.disconnectPeer(peer, corepb.ReasonCode_NOT_WITNESS)
		}
		if r.handler.server != nil {
			for host := range revokedHosts {
				if !stillTrustedHosts[host] {
					r.handler.server.RemoveTrustedHost(host)
				}
			}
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
	cnt := 0
	for _, ps := range r.handler.peers {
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
