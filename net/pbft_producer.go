// PBFT proposals are local. Eligible witnesses broadcast PREPARE and COMMIT
// for the same proposal and feed those signatures back to the local round.
package net

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"fmt"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// PbftProducer holds the local SR signing keys and constructs / broadcasts
// PBFT_MSG payloads. Wire compatibility with java-tron is locked by the
// round-trip tests in pbft_producer_test.go and pbft_handler_test.go.
type PbftProducer struct {
	chain   *core.BlockChain
	db      ethdb.KeyValueStore
	server  *p2p.Server
	sync    *SyncService
	handler *PbftHandler // optional: when set, self-emitted msgs re-enter the SM here

	mu        sync.RWMutex
	srKeys    []*ecdsa.PrivateKey
	srAddrs   []tcommon.Address
	peersFunc func() []*p2p.Peer
	peerCount func() int
	owner     *PbftHandler

	// broadcast is the per-payload fan-out callback. In production it sends
	// to every handshaked peer via peersFunc (or p.server.Peers() fallback);
	// tests override it to capture outbound traffic. Set via SetBroadcastFunc.
	broadcast func(payload []byte)
}

// NewPbftProducer builds a producer bound to the given SR keys. Returns nil
// if keys is empty so callers can detect a misconfigured witness mode.
func NewPbftProducer(chain *core.BlockChain, db ethdb.KeyValueStore, server *p2p.Server, sync *SyncService, keys ...*ecdsa.PrivateKey) *PbftProducer {
	// Filter out nil and duplicate keys defensively.
	filtered := make([]*ecdsa.PrivateKey, 0, len(keys))
	addrs := make([]tcommon.Address, 0, len(keys))
	seen := make(map[tcommon.Address]struct{}, len(keys))
	for _, k := range keys {
		if k == nil {
			continue
		}
		addr := crypto.PubkeyToAddress(&k.PublicKey)
		if _, dup := seen[addr]; dup {
			continue
		}
		seen[addr] = struct{}{}
		filtered = append(filtered, k)
		addrs = append(addrs, addr)
	}
	if len(filtered) == 0 {
		return nil
	}
	p := &PbftProducer{
		chain:   chain,
		db:      db,
		server:  server,
		sync:    sync,
		srKeys:  filtered,
		srAddrs: addrs,
	}
	if chain != nil {
		pbftChainFor(chain)
	}
	if server != nil {
		p.peerCount = server.PeerCount
	}
	p.broadcast = p.defaultBroadcast
	return p
}

// AddWitnessAccountKey associates a configured witness owner with its
// signing key, as in ConsensusService.start. The owner controls miner
// selection only. Peers still verify the recovered signer against the SR list.
func (p *PbftProducer) AddWitnessAccountKey(owner tcommon.Address, key *ecdsa.PrivateKey) {
	if p == nil || key == nil || owner == (tcommon.Address{}) {
		return
	}
	signer := crypto.PubkeyToAddress(&key.PublicKey)
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, k := range p.srKeys {
		if p.srAddrs[i] == owner || crypto.PubkeyToAddress(&k.PublicKey) == signer {
			p.srKeys[i], p.srAddrs[i] = key, owner
			return
		}
	}
	p.srKeys = append(p.srKeys, key)
	p.srAddrs = append(p.srAddrs, owner)
}

// SetWitnessAddress associates a configured witness owner address with the
// producer's single signing key (ConsensusService.java:52-81).
func (p *PbftProducer) SetWitnessAddress(owner tcommon.Address) {
	if p == nil || owner == (tcommon.Address{}) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.srKeys) == 1 {
		p.srAddrs[0] = owner
	}
}

func (p *PbftProducer) SetSyncService(ss *SyncService) {
	p.mu.Lock()
	p.sync = ss
	p.mu.Unlock()
}

func (p *PbftProducer) SetPeerCountFunc(fn func() int) {
	p.mu.Lock()
	p.peerCount = fn
	p.mu.Unlock()
}

// SetBroadcastFunc overrides the outbound fan-out — used by tests to capture
// payloads. Call before any emit.
func (p *PbftProducer) SetBroadcastFunc(fn func([]byte)) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if fn == nil {
		p.broadcast = p.defaultBroadcast
		return
	}
	p.broadcast = fn
}

// SetHandler wires the receive-side state machine so self-emitted PBFT
// messages re-enter onPrePrepare/onPrepare/onCommit for self-counting,
// matching java-tron's `forwardMessage(...); onPrepare(paMessage)` pattern
// (PbftMessageHandle.java:130).
func (p *PbftProducer) SetHandler(h *PbftHandler) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handler = h
}

// SetPeersFunc overrides the peer list used by defaultBroadcast (e.g.
// TronHandler.HandshakedPeers). Falls back to p.server.Peers() when unset.
func (p *PbftProducer) SetPeersFunc(fn func() []*p2p.Peer) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.peersFunc = fn
}

// SrAddresses returns the addresses derived from the configured SR keys.
func (p *PbftProducer) SrAddresses() []tcommon.Address {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]tcommon.Address, len(p.srAddrs))
	copy(out, p.srAddrs)
	return out
}

func (p *PbftProducer) defaultBroadcast(payload []byte) {
	p.mu.RLock()
	fn := p.peersFunc
	p.mu.RUnlock()
	var peers []*p2p.Peer
	if fn != nil {
		peers = fn()
	} else if p.server != nil {
		peers = p.server.Peers()
	}
	if len(peers) == 0 {
		return
	}
	prepared := p2p.NewPreparedMsg(p2p.MsgPbftMsg, payload)
	for _, peer := range peers {
		peerTrySendPrepared(peer, prepared)
	}
}

// signPbftRaw marshals raw, signs SHA-256(rawBytes) with key, and returns the
// wire-encoded PBFTMessage payload.
func signPbftRaw(raw *corepb.PBFTMessage_Raw, key *ecdsa.PrivateKey) ([]byte, error) {
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("marshal raw: %w", err)
	}
	hash := sha256.Sum256(rawBytes)
	sig, err := crypto.Sign(hash[:], key)
	if err != nil {
		return nil, fmt.Errorf("sign: %w", err)
	}
	if len(sig) != 65 {
		return nil, fmt.Errorf("unexpected signature length %d (want 65)", len(sig))
	}
	msg := &corepb.PBFTMessage{RawData: raw, Signature: sig}
	return proto.Marshal(msg)
}

// BuildBlockPrePrepareMsg constructs a signed PREPREPARE for the given block,
// using the producer's first SR key. Mirrors java-tron
// PbftMessage.prePrepareBlockMsg (consensus/.../message/PbftMessage.java:31).
//
//	Raw {
//	  msg_type  = PREPREPARE
//	  data_type = BLOCK
//	  view_n    = block.Number()
//	  epoch     = epoch
//	  data      = block.ID().Hash[:]
//	}
func (p *PbftProducer) BuildBlockPrePrepareMsg(block *types.Block, epoch int64) ([]byte, error) {
	return p.BuildBlockPrePrepareMsgWith(block, epoch, p.firstKey())
}

// BuildBlockPrePrepareMsgWith is the multi-key variant.
func (p *PbftProducer) BuildBlockPrePrepareMsgWith(block *types.Block, epoch int64, key *ecdsa.PrivateKey) ([]byte, error) {
	if block == nil {
		return nil, fmt.Errorf("nil block")
	}
	if key == nil {
		return nil, fmt.Errorf("nil key")
	}
	id := block.ID()
	raw := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_PREPREPARE,
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    int64(block.Number()),
		Epoch:    epoch,
		Data:     id.Hash[:],
	}
	return signPbftRaw(raw, key)
}

// BuildSrlPrePrepareMsg constructs a signed SRL PREPREPARE carrying the
// given witness set. Mirrors java-tron PbftMessage.prePrepareSRLMsg
// (PbftMessage.java:42). For SRL viewN == epoch == nextMaintenanceTime.
func (p *PbftProducer) BuildSrlPrePrepareMsg(witnesses []tcommon.Address, epoch int64, key *ecdsa.PrivateKey) ([]byte, error) {
	if key == nil {
		return nil, fmt.Errorf("nil key")
	}
	srl := &corepb.SRL{}
	for _, w := range witnesses {
		// Java SRL.sr_address is bytes; pass full 21-byte TRON address.
		addr := w
		srl.SrAddress = append(srl.SrAddress, addr[:])
	}
	srlBytes, err := proto.Marshal(srl)
	if err != nil {
		return nil, fmt.Errorf("marshal SRL: %w", err)
	}
	raw := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_PREPREPARE,
		DataType: corepb.PBFTMessage_SRL,
		ViewN:    epoch,
		Epoch:    epoch,
		Data:     srlBytes,
	}
	return signPbftRaw(raw, key)
}

// BuildPrepareMsg derives a signed PREPARE from a parsed parent Raw, using
// the producer's first SR key.
func (p *PbftProducer) BuildPrepareMsg(parent *corepb.PBFTMessage_Raw) ([]byte, error) {
	return p.deriveAndSign(parent, corepb.PBFTMessage_PREPARE, p.firstKey())
}

// BuildPrepareMsgWith is the multi-key variant.
func (p *PbftProducer) BuildPrepareMsgWith(parent *corepb.PBFTMessage_Raw, key *ecdsa.PrivateKey) ([]byte, error) {
	return p.deriveAndSign(parent, corepb.PBFTMessage_PREPARE, key)
}

// BuildCommitMsg derives a signed COMMIT from a parsed parent Raw.
func (p *PbftProducer) BuildCommitMsg(parent *corepb.PBFTMessage_Raw) ([]byte, error) {
	return p.deriveAndSign(parent, corepb.PBFTMessage_COMMIT, p.firstKey())
}

// BuildCommitMsgWith is the multi-key variant.
func (p *PbftProducer) BuildCommitMsgWith(parent *corepb.PBFTMessage_Raw, key *ecdsa.PrivateKey) ([]byte, error) {
	return p.deriveAndSign(parent, corepb.PBFTMessage_COMMIT, key)
}

func (p *PbftProducer) deriveAndSign(parent *corepb.PBFTMessage_Raw, mt corepb.PBFTMessage_MsgType, key *ecdsa.PrivateKey) ([]byte, error) {
	if parent == nil {
		return nil, fmt.Errorf("nil parent raw")
	}
	if key == nil {
		return nil, fmt.Errorf("nil key")
	}
	data := append([]byte(nil), parent.GetData()...)
	raw := &corepb.PBFTMessage_Raw{
		MsgType:  mt,
		DataType: parent.GetDataType(),
		ViewN:    parent.GetViewN(),
		Epoch:    parent.GetEpoch(),
		Data:     data,
	}
	return signPbftRaw(raw, key)
}

func (p *PbftProducer) firstKey() *ecdsa.PrivateKey {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if len(p.srKeys) == 0 {
		return nil
	}
	return p.srKeys[0]
}

// allowPBFT mirrors net/pbft_handler.go: gate on the AllowPbft fork bit.
func (p *PbftProducer) allowPBFT() bool {
	if p == nil || p.chain == nil || p.db == nil {
		return false
	}
	s, ok := readPbftSnapshot(p.chain, p.db)
	return ok && s.enabled
}

// localSRKeys returns the subset of (key, addr) pairs whose address is an
// authorized PBFT signer for epoch.
func (p *PbftProducer) localSRKeys(epoch int64) ([]*ecdsa.PrivateKey, []tcommon.Address) {
	if p == nil {
		return nil, nil
	}
	if p.db == nil {
		// In tests with a nil db, treat all configured keys as local SRs.
		p.mu.RLock()
		defer p.mu.RUnlock()
		ks := make([]*ecdsa.PrivateKey, len(p.srKeys))
		copy(ks, p.srKeys)
		as := make([]tcommon.Address, len(p.srAddrs))
		copy(as, p.srAddrs)
		return ks, as
	}
	return p.keysFor(pbftWitnessSignersForEpoch(p.chain, p.db, epoch))
}

func (p *PbftProducer) keysFor(witnesses []tcommon.Address) ([]*ecdsa.PrivateKey, []tcommon.Address) {
	inSet := make(map[tcommon.Address]struct{}, len(witnesses))
	for _, w := range witnesses {
		inSet[w] = struct{}{}
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	n := min(len(p.srAddrs), len(p.srKeys))
	keys := make([]*ecdsa.PrivateKey, 0, n)
	addrs := make([]tcommon.Address, 0, n)
	for i := 0; i < n; i++ {
		addr := p.srAddrs[i]
		if _, ok := inSet[addr]; ok {
			keys = append(keys, p.srKeys[i])
			addrs = append(addrs, addr)
		}
	}
	return keys, addrs
}

// IsLocalSR reports whether ANY of the producer's configured keys is an active
// epoch SR signer.
func (p *PbftProducer) IsLocalSR() bool {
	keys, _ := p.localSRKeys(0)
	return len(keys) > 0
}

// canSendForEpoch gates outbound PBFT messages on (allow_pbft fork active) AND
// (not currently syncing) AND (at least one local SR for epoch). Mirrors
// java-tron `PbftMessageHandle.checkIsCanSendMsg(epoch)` (lines 250-260), so
// outgoing SRs can still sign a maintenance-boundary block's pre-maintenance
// epoch even after rotating out of the new epoch's active set.
func (p *PbftProducer) canSendForEpoch(epoch int64) ([]*ecdsa.PrivateKey, bool) {
	if p == nil || p.db == nil {
		return nil, false
	}
	s, ok := readPbftSnapshot(p.chain, p.db)
	if !ok {
		return nil, false
	}
	return p.canSendSnapshot(s, epoch)
}

func (p *PbftProducer) canSendSnapshot(s pbftSnapshot, epoch int64) ([]*ecdsa.PrivateKey, bool) {
	if !s.enabled || s.head == nil {
		return nil, false
	}
	p.mu.RLock()
	ss, count, peers, h := p.sync, p.peerCount, p.peersFunc, p.handler
	if h == nil {
		h = p.owner
	}
	p.mu.RUnlock()
	if h != nil && h.stopped.Load() || ss != nil && (ss.IsSyncing() || ss.IsPaused()) {
		return nil, false
	}
	if count != nil && count() == 0 || peers != nil && len(peers()) == 0 {
		return nil, false
	}
	keys, _ := p.keysFor(s.witnesses(epoch))
	return keys, len(keys) != 0
}

func (p *PbftProducer) canSend() bool {
	_, ok := p.canSendForEpoch(0)
	return ok
}

// OnBlockApplied triggers local PREPREPARE state-machine entry via p.handler
// without broadcasting PREPREPARE over TCP P2P (matching java-tron PbftManager).
func (p *PbftProducer) OnBlockApplied(block *types.Block) {
	if p == nil || block == nil {
		return
	}
	p.mu.RLock()
	h := p.handler
	p.mu.RUnlock()
	if h != nil {
		h.OnBlockApplied(block)
	}
}

// OnMaintenance triggers local SRL PREPREPARE state-machine entry via p.handler
// without broadcasting PREPREPARE over TCP P2P (matching java-tron PbftManager).
func (p *PbftProducer) OnMaintenance(block *types.Block, newWitnesses []tcommon.Address) {
	if p == nil || block == nil {
		return
	}
	p.mu.RLock()
	h := p.handler
	p.mu.RUnlock()
	if h != nil {
		h.OnMaintenance(block, newWitnesses)
	}
}

// EmitPrepare is invoked by pbft_handler.go onPrePrepare *after* the SR
// membership and dedup checks pass. For each local SR key it builds a
// PREPARE derived from parent and dispatches it.
//
// Java parallel: PbftMessageHandle.onPrePrepare's loop at line 128.
func (p *PbftProducer) EmitPrepare(parent *corepb.PBFTMessage_Raw) {
	p.emitPrepareForSlot(parent, "", 0, [32]byte{})
}

func (p *PbftProducer) emitPrepareForSlot(parent *corepb.PBFTMessage_Raw, no string, gen uint64, hash [32]byte) {
	p.emit(parent, corepb.PBFTMessage_PREPARE, no, gen, hash)
}

func (p *PbftProducer) EmitCommit(parent *corepb.PBFTMessage_Raw) {
	if parent != nil {
		p.emitCommitForSlot(parent, "", 0, sha256.Sum256(parent.Data))
	}
}

func (p *PbftProducer) emitCommitForSlot(parent *corepb.PBFTMessage_Raw, no string, gen uint64, hash [32]byte) bool {
	return p.emit(parent, corepb.PBFTMessage_COMMIT, no, gen, hash)
}

func (p *PbftProducer) emit(parent *corepb.PBFTMessage_Raw, mt corepb.PBFTMessage_MsgType, no string, gen uint64, hash [32]byte) bool {
	if p == nil || parent == nil || parent.Epoch <= 0 {
		return false
	}
	keys, ok := p.canSendForEpoch(parent.Epoch)
	if !ok {
		return false
	}
	if gen == 0 {
		p.mu.RLock()
		h := p.owner
		if h == nil {
			h = p.handler
		}
		p.mu.RUnlock()
		if h != nil {
			no = pbftNo(parent.ViewN, parent.DataType)
			h.smMu.Lock()
			gen = h.slotGen[no]
			epoch := h.preEpochs[no]
			h.smMu.Unlock()
			if gen == 0 || epoch != parent.Epoch {
				return false
			}
			hash = sha256.Sum256(parent.Data)
		}
	}
	sent := false
	for _, k := range keys {
		payload, err := p.deriveAndSign(parent, mt, k)
		if err != nil {
			pbftLog.Warn("PBFT sign failed", "err", err)
			continue
		}
		dk := pbftDedupKeyWithEpoch(parent.ViewN, parent.Epoch, parent.DataType, crypto.PubkeyToAddress(&k.PublicKey), mt, parent.Data)
		if p.dispatchForSlot(payload, no, gen, hash, dk) {
			sent = true
		}
	}
	return sent
}

// The callback admits the message to the peer queues. Hold the generation
// stable through admission, without holding smMu across the callback. Feed
// the vote back synchronously with the same generation after releasing locks
// so PREPARE -> COMMIT -> persistence can re-enter the handler.
func (p *PbftProducer) dispatchForSlot(payload []byte, no string, gen uint64, hash [32]byte, dk string) bool {
	p.mu.RLock()
	broadcast, h, owner := p.broadcast, p.handler, p.owner
	p.mu.RUnlock()
	if owner == nil {
		owner = h
	}
	if gen != 0 {
		if owner == nil || !owner.enter() {
			return false
		}
		defer owner.wg.Done()
		if !owner.broadcastForSlot(no, gen, hash, dk, broadcast, payload) {
			return false
		}
	} else if broadcast != nil {
		broadcast(payload)
	}
	if h != nil {
		h.handleSelfPbftMsgForSlot(payload, no, gen, hash, gen != 0)
	}
	return true
}

func (h *PbftHandler) broadcastForSlot(no string, gen uint64, hash [32]byte, dk string, send func([]byte), payload []byte) bool {
	h.shared.fence.RLock()
	defer h.shared.fence.RUnlock()
	stripe := h.slotPersistLock(no)
	stripe.Lock()
	defer stripe.Unlock()
	h.emitMu.RLock()
	defer h.emitMu.RUnlock()
	if h.stopped.Load() || h.syncing() || !h.isSlotActive(no, gen, hash, true) || send == nil {
		return false
	}
	h.recordSelfDedup(dk, time.Now())
	send(payload)
	return true
}
