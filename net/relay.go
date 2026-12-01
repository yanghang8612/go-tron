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

	mu          sync.Mutex
	replayCache map[tcommon.Address]int64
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
	for _, entry := range cfg.FastForwardNodes {
		ep, hostOnly := normalizeRelayEndpoint(entry)
		if ep != "" {
			endpoints[ep] = struct{}{}
		} else if hostOnly != "" {
			hosts[hostOnly] = struct{}{}
		}
	}
	return &RelayService{
		chain:                chain,
		handler:              handler,
		cfg:                  cfg,
		fastForwardEndpoints: endpoints,
		fastForwardHosts:     hosts,
		replayCache:          make(map[tcommon.Address]int64),
	}
}

// IsFastForward reports whether fast-forward relay verification & direct block
// push are enabled on this node.
func (r *RelayService) IsFastForward() bool {
	return r != nil && r.cfg.FastForward
}

// IsConfiguredRelayPeer reports whether peer is a configured outbound SR
// Fast-Forward relay node matching FastForwardNodes.
func (r *RelayService) IsConfiguredRelayPeer(peer *p2p.Peer) bool {
	if r == nil || peer == nil || peer.Inbound() {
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
	if len(r.fastForwardHosts) > 0 {
		if host := normalizeRelayHost(peer.ID()); host != "" {
			if _, ok := r.fastForwardHosts[host]; ok {
				return true
			}
		}
	}
	return false
}

// FillHelloMessage populates HelloMessage.Address and HelloMessage.Signature
// when this node is an active witness connecting to a configured fastForward
// relay node (mirrors RelayService.fillHelloMessage).
func (r *RelayService) FillHelloMessage(hello *corepb.HelloMessage, peer *p2p.Peer) {
	if r == nil || hello == nil || peer == nil || r.cfg.WitnessKey == nil {
		return
	}
	if !r.IsConfiguredRelayPeer(peer) || !r.isActiveWitness(r.cfg.WitnessAddress) {
		return
	}
	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(hello.Timestamp))
	digest := sha256.Sum256(tsBuf[:])
	sig, err := crypto.Sign(digest[:], r.cfg.WitnessKey)
	if err != nil || len(sig) != 65 {
		return
	}
	sig[64] += 27 // java-tron Ethereum recovery byte convention
	hello.Address = append([]byte(nil), r.cfg.WitnessAddress[:]...)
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
	if norm[64] >= 27 {
		norm[64] -= 27
	}
	sigAddr, err := crypto.SigToAddressJavaCompat(digest[:], norm[:])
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
		if !r.isActiveWitness(r.cfg.WitnessAddress) || block.WitnessAddress() != r.cfg.WitnessAddress {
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
			if !ps.isRelayPeer {
				continue
			}
			if _, ok := targets[ps.witnessAddr]; !ok {
				continue
			}
		} else {
			if !ps.isFastForwardRelay {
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
			if ps == nil || ps.peer == nil || !ps.isRelayPeer {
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
		if _, ok := activeSet[r.cfg.WitnessAddress]; ok {
			return
		}
		var toDisconnect []*p2p.Peer
		r.handler.mu.RLock()
		for _, ps := range r.handler.peers {
			if ps != nil && ps.peer != nil && ps.isFastForwardRelay {
				toDisconnect = append(toDisconnect, ps.peer)
			}
		}
		r.handler.mu.RUnlock()
		for _, peer := range toDisconnect {
			r.handler.disconnectPeer(peer, corepb.ReasonCode_NOT_WITNESS)
		}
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
