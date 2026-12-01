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
	"github.com/tronprotocol/go-tron/core/state"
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

	fastForwardHosts map[string]struct{}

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
	hosts := make(map[string]struct{}, len(cfg.FastForwardNodes))
	for _, entry := range cfg.FastForwardNodes {
		if h := normalizeRelayHost(entry); h != "" {
			hosts[h] = struct{}{}
		}
	}
	return &RelayService{
		chain:            chain,
		handler:          handler,
		cfg:              cfg,
		fastForwardHosts: hosts,
		replayCache:      make(map[tcommon.Address]int64),
	}
}

// IsFastForward reports whether fast-forward relay verification & direct block
// push are enabled on this node.
func (r *RelayService) IsFastForward() bool {
	return r != nil && r.cfg.FastForward
}

// FillHelloMessage populates HelloMessage.Address and HelloMessage.Signature
// when this node is an active witness connecting to a configured fastForward
// relay node (mirrors RelayService.fillHelloMessage).
func (r *RelayService) FillHelloMessage(hello *corepb.HelloMessage, peer *p2p.Peer) {
	if r == nil || hello == nil || peer == nil || r.cfg.WitnessKey == nil || len(r.fastForwardHosts) == 0 {
		return
	}
	if !r.isActiveWitness(r.cfg.WitnessAddress) {
		return
	}
	host := normalizeRelayHost(peer.ID())
	if _, ok := r.fastForwardHosts[host]; !ok {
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
// FastForward is disabled).
func (r *RelayService) CheckHelloMessage(hello *corepb.HelloMessage, peer *p2p.Peer) (tcommon.Address, bool) {
	if r == nil || !r.cfg.FastForward {
		return tcommon.Address{}, true
	}
	if hello == nil || peer == nil || len(hello.Address) != tcommon.AddressLength {
		return tcommon.Address{}, false
	}
	addr := tcommon.BytesToAddress(hello.Address)
	if !r.isActiveWitness(addr) {
		return tcommon.Address{}, false
	}
	if r.countPeersByWitness(addr) > maxFastForwardPeersPerAddress {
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

	expectedSigner := addr
	if r.chain != nil && r.chain.BufferedDPInt64("allow_multi_sign") == 1 {
		if statedb, err := state.New(r.chain.HeadStateRoot(), r.chain.StateDB()); err == nil && statedb != nil {
			if acc := statedb.GetAccount(addr); acc != nil {
				expectedSigner = acc.WitnessPermissionAddress()
			}
		}
	}
	if sigAddr != expectedSigner {
		return tcommon.Address{}, false
	}

	r.mu.Lock()
	if len(r.replayCache) >= fastForwardReplayCacheMax {
		r.replayCache = make(map[tcommon.Address]int64)
	}
	r.replayCache[addr] = hello.Timestamp
	r.mu.Unlock()

	if r.handler != nil && r.handler.server != nil {
		if host := normalizeRelayHost(peer.ID()); host != "" {
			r.handler.server.AddTrustedHost(host)
		}
	}
	return addr, true
}

// BroadcastBlock pushes block directly as MsgBlock (bypassing INV/FETCH) to the
// next MaxFastForwardNum scheduled witnesses after block.WitnessAddress().
func (r *RelayService) BroadcastBlock(block *types.Block) {
	if r == nil || !r.cfg.FastForward || block == nil || r.handler == nil || r.chain == nil {
		return
	}
	targets := r.nextWitnesses(block.WitnessAddress(), r.cfg.MaxFastForwardNum)
	if len(targets) == 0 {
		return
	}
	payload, err := proto.Marshal(block.Proto())
	if err != nil {
		return
	}
	blockHash := block.Hash()

	r.handler.mu.RLock()
	var dest []*peerState
	for _, ps := range r.handler.peers {
		if ps == nil || ps.peer == nil || ps.connState != peerStateHandshaked {
			continue
		}
		if ps.needSyncFromUs || !ps.isRelayPeer {
			continue
		}
		if _, ok := targets[ps.witnessAddr]; !ok {
			continue
		}
		if ps.hasAdvReceived(corepb.Inventory_BLOCK, blockHash) || ps.hasAdvSpread(corepb.Inventory_BLOCK, blockHash) {
			continue
		}
		dest = append(dest, ps)
	}
	r.handler.mu.RUnlock()

	for _, ps := range dest {
		ps.recordAdvSpread(corepb.Inventory_BLOCK, []tcommon.Hash{blockHash})
		ps.peer.Send(p2p.MsgBlock, payload)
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
