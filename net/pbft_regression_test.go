package net

import (
	"bytes"
	"crypto/sha256"
	stdnet "net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestPbftMixedEpochCorrection(t *testing.T) {
	for _, correctFirst := range []bool{false, true} {
		t.Run(map[bool]string{true: "correctFirst", false: "correctLast"}[correctFirst], func(t *testing.T) {
			r := newPbftRig(t, 27, 0)
			b := insertCanonicalStubBlocks(t, r.bc, 1)
			data := b.Hash().Bytes()
			send := func(i int, mt corepb.PBFTMessage_MsgType, ep int64) error {
				return r.h.HandlePbftMsg(nil, makePbftPayloadWithDataEpoch(t, r.srKeys[i], 1, ep, mt, corepb.PBFTMessage_BLOCK, data))
			}
			const prep, commit = corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT
			for _, phase := range []corepb.PBFTMessage_MsgType{commit, prep} {
				a, b := testPbftEpoch-1, testPbftEpoch
				if correctFirst {
					a, b = b, a
				}
				if send(0, phase, a) != nil || send(0, phase, b) != nil {
					t.Fatal("early vote rejected")
				}
			}
			r.h.OnBlockApplied(b)
			for i := 1; i < 18; i++ {
				if send(i, prep, testPbftEpoch) != nil || send(i, commit, testPbftEpoch) != nil {
					t.Fatal("valid vote rejected")
				}
			}
			if send(18, prep, 0) == nil || send(18, commit, 0) == nil || send(18, commit, -1) == nil {
				t.Fatal("invalid epoch accepted")
			}
			if err := send(18, prep, testPbftEpoch-1); err != nil {
				t.Fatal(err)
			}
			if err := send(18, commit, testPbftEpoch); err != nil {
				t.Fatal(err)
			}
			if rawdb.ReadBlockSignData(r.bc.DB(), 1) != nil {
				t.Fatal("mismatched prepare satisfied commit prerequisite")
			}
			if err := send(18, prep, testPbftEpoch); err != nil {
				t.Fatal(err)
			}
			proof := rawdb.ReadBlockSignData(r.bc.DB(), 1)
			ds := NewPbftDataSyncHandler(r.bc, r.bc.DB())
			defer ds.Stop()
			if proof == nil || len(proof.Signature) != 19 || !ds.validPbftSign(proof.Data, proof.Signature, r.srAddrs) {
				t.Fatal("corrected quorum not independently verifiable")
			}
			var raw corepb.PBFTMessage_Raw
			if proto.Unmarshal(proof.Data, &raw) != nil || raw.Epoch != testPbftEpoch || raw.MsgType != commit {
				t.Fatal("wrong proof identity")
			}
		})
	}
}

func TestPbftSkippedBoundaryAndEarlyVoteRotation(t *testing.T) {
	r := newPbftRig(t, 2, 0)
	b := insertCanonicalStubBlocks(t, r.bc, 2)
	old, newSR := r.srAddrs[0], r.srAddrs[1]
	r.bc.SetActiveWitnessesForTest([]common.Address{old})
	rawdb.WritePreviousShuffledWitnesses(r.bc.DB(), []common.Address{newSR})
	if !r.h.isSRMemberForEpoch(old, 1) || r.h.isSRMemberForEpoch(newSR, 1) {
		t.Fatal("uninitialized previous schedule selected at startup")
	}
	const before, after int64 = 1000, 25_000
	dp := r.bc.DynProps()
	dp.Set("maintenance_time_interval", 6000)
	dp.Set("next_maintenance_time", before)
	r.bc.SetDynPropsCacheForTest(dp)
	srl := pbftSRLBytes([]common.Address{newSR})
	payload := func(i int, mt corepb.PBFTMessage_MsgType) []byte {
		return makePbftPayloadWithDataEpoch(t, r.srKeys[i], after, after, mt, corepb.PBFTMessage_SRL, srl)
	}
	// A negative historical dedup entry from the old schedule must not
	// suppress Java's post-application active-witness verification.
	ds := NewPbftDataSyncHandler(r.bc, r.bc.DB())
	defer ds.Stop()
	ds.SetAgreeNodeCount(1)
	proof, _ := buildCommitResultWithData(t, r.srKeys[1:], 2, before, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	ds.HandleCommitMsg(nil, proof)
	if ds.blockCache[2] != nil || ds.validSignCalls.Load() != 1 {
		t.Fatal("historical proof accepted before signer joined")
	}
	// Future BLOCK from a newly elected signer is suppressed until rotation.
	early := makePbftPayloadWithDataEpoch(t, r.srKeys[1], 3, after, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	for range 8 {
		if err := r.h.HandlePbftMsg(nil, early); err != nil {
			t.Fatal(err)
		}
	}
	if r.h.sigRecoverCalls.Load() != 1 {
		t.Fatal("recovered a duplicate future vote")
	}
	// Signer zero is authorized when these early messages arrive.
	for _, mt := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
		vote := makePbftPayloadWithDataEpoch(t, r.srKeys[0], 3, after, mt, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
		if err := r.h.HandlePbftMsg(nil, vote); err != nil {
			t.Fatal(err)
		}
	}
	r.bc.SetActiveWitnessesForTest([]common.Address{newSR})
	rawdb.WritePreviousShuffledWitnesses(r.bc.DB(), []common.Address{old})
	dp.Set("next_maintenance_time", after)
	r.bc.SetDynPropsCacheForTest(dp)
	r.h.shared.observeBlock(buildPbftBoundaryBlock(2, 24_000), before, after)
	r.h.OnMaintenanceWithEpoch(b, []common.Address{newSR}, after, false)
	ds.HandleCommitMsg(nil, proof)
	ds.ProcessOnBlock(b)
	if !pbftBlockSignDataMatches(rawdb.ReadBlockSignData(r.bc.DB(), 2), 2, b.Hash()) {
		t.Fatal("negative historical dedup survived a schedule change")
	}
	if !r.h.isSRMemberForEpoch(old, before) || r.h.isSRMemberForEpoch(old, before+1) || !r.h.isSRMemberForEpoch(newSR, before+1) {
		t.Fatal("incorrect crossed boundary")
	}
	if err := r.h.HandlePbftMsg(nil, early); err != nil {
		t.Fatal(err)
	}
	raw := &corepb.PBFTMessage_Raw{ViewN: 3, DataType: corepb.PBFTMessage_BLOCK, MsgType: corepb.PBFTMessage_PREPREPARE, Epoch: after, Data: b.Hash().Bytes()}
	r.h.onPrePrepare(raw, nil, nil, common.Address{}, false)
	if err := r.h.HandlePbftMsg(nil, payload(1, corepb.PBFTMessage_PREPARE)); err != nil {
		t.Fatal(err)
	}
	r.h.smMu.Lock()
	defer r.h.smMu.Unlock()
	if len(r.h.pareVoteMap) != 2 || len(r.h.commitVoteMap) != 0 {
		t.Fatalf("cached retired signer counted: prepare=%d commit=%d", len(r.h.pareVoteMap), len(r.h.commitVoteMap))
	}
}

func TestPbftJavaRecoveryHeaders(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	want := crypto.PubkeyToAddress(&key.PublicKey)
	digest := sha256.Sum256([]byte("PBFT header compatibility"))
	sig, err := crypto.Sign(digest[:], key)
	if err != nil {
		t.Fatal(err)
	}
	for v := range 256 {
		id, ok := pbftRecoveryID(byte(v))
		valid := v <= 7 || v >= 27 && v <= 34
		if ok != valid {
			t.Fatalf("header %d accepted=%v", v, ok)
		}
		if !valid {
			continue
		}
		base := v
		if v >= 27 {
			base -= 27
		}
		if id != byte(base%4) {
			t.Fatalf("header %d -> %d", v, id)
		}
		// Exercise successful recovery for the less common IDs too, using
		// the small-r fixture from TestSigToAddressStrictJava_RecID2And3.
		canonical := slices.Clone(sig)
		if id >= 2 {
			clear(canonical)
			canonical[31], canonical[63] = 2, 7
		}
		canonical[64] = id
		ref, refErr := crypto.SigToAddressJavaCompat(digest[:], canonical)
		if refErr != nil {
			t.Fatalf("canonical recovery id %d: %v", id, refErr)
		}
		for _, extra := range []int{0, 5} {
			encoded := append(slices.Clone(canonical), make([]byte, extra)...)
			encoded[64] = byte(v)
			got, err := pbftDigestToAddress(digest[:], encoded)
			if err != nil || got != ref || id == sig[64] && got != want {
				t.Fatalf("header=%d length=%d: %v, %v", v, len(encoded), got, err)
			}
		}
	}
	if _, err := pbftDigestToAddress(digest[:], sig[:64]); err == nil {
		t.Fatal("accepted short signature")
	}
}

func TestPbftWirePhasesWindowAndBadProtocol(t *testing.T) {
	r := newPbftRig(t, 1, 0)
	b := insertCanonicalStubBlocks(t, r.bc, 3)
	h := r.h
	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "pbft-wire", false, &testCollector{})
	peer.Start()
	defer peer.Stop()
	defer c2.Close()
	h.SetPeersFunc(func() []*p2p.Peer { return []*p2p.Peer{peer} })
	if err := c2.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	h.SetBlockWindow(1, 1)
	msg := func(n int64, mt corepb.PBFTMessage_MsgType) []byte {
		return makePbftPayloadWithData(t, r.srKeys[0], n, mt, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	}
	for _, n := range []int64{1, 5} {
		if err := h.HandlePbftMsg(nil, msg(n, corepb.PBFTMessage_COMMIT)); err != nil {
			t.Fatal(err)
		}
	}
	if h.sigRecoverCalls.Load() != 0 {
		t.Fatal("out-of-window message reached recovery")
	}
	for _, mt := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_VIEW_CHANGE, corepb.PBFTMessage_REQUEST, corepb.PBFTMessage_PREPREPARE, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
		payload := msg(3, mt)
		if err := h.HandlePbftMsg(nil, payload); err != nil {
			t.Fatal(err)
		}
		frame, err := p2p.ReadFrameBody(c2)
		code, body, decodeErr := p2p.UnwrapPostHandshake(frame)
		if err != nil || decodeErr != nil || code != p2p.MsgPbftMsg || !bytes.Equal(body, payload) {
			t.Fatalf("relay phase %v: %v", mt, err)
		}
		h.smMu.Lock()
		opened := len(h.preVotes) != 0
		h.smMu.Unlock()
		if opened != (mt >= corepb.PBFTMessage_PREPREPARE) {
			t.Fatalf("phase %s changed slot incorrectly", mt)
		}
	}
	if h.HandlePbftMsg(nil, msg(3, 99)) == nil {
		t.Fatal("unknown phase accepted")
	}
	if h.HandlePbftMsg(nil, makePbftPayloadWithDataEpoch(t, r.srKeys[0], 1, 0, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte{1})) == nil {
		t.Fatal("invalid SRL accepted")
	}
	th := NewTronHandler(r.bc, txpool.New(), nil)
	defer th.Stop()
	th.handleProtocolMessage(peer, p2p.MsgPbftMsg, []byte{0xff})
	frame, err := p2p.ReadFrameBody(c2)
	var d corepb.DisconnectMessage
	code, body, decodeErr := p2p.UnwrapPostHandshake(frame)
	if err != nil || decodeErr != nil || code != p2p.MsgDisconnect || proto.Unmarshal(body, &d) != nil || d.Reason != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("missing BAD_PROTOCOL frame %x: %v", frame, err)
	}
}

func TestPbftExpiredVariantAccounting(t *testing.T) {
	r := newPbftRig(t, 1, 0)
	h := r.h
	data := r.bc.CurrentBlock().Hash().Bytes()
	dk := pbftDedupKeyWithEpoch(0, testPbftEpoch, corepb.PBFTMessage_BLOCK, r.srAddrs[0], corepb.PBFTMessage_PREPARE, data)
	vk := pbftSlotVariantKeyFromDedupKey(dk)
	h.mu.Lock()
	h.dedup[dk] = time.Now().Add(-time.Second)
	h.dedupSlotVariants[vk] = 1
	h.mu.Unlock()
	if err := h.HandlePbftMsg(nil, makePbftPayloadWithData(t, r.srKeys[0], 0, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, data)); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.dedupSlotVariants[vk] != 1 {
		t.Fatal("double-counted expired variant")
	}
	h.deleteDedupEntryLocked(dk)
	if h.dedupSlotVariants[vk] != 0 {
		t.Fatal("leaked expired variant")
	}
}

func TestPbftCanonicalCertificateAndSignerBounds(t *testing.T) {
	r := newPbftRig(t, 27, 0)
	ds := NewPbftDataSyncHandler(r.bc, r.bc.DB())
	defer ds.Stop()
	b := insertCanonicalStubBlocks(t, r.bc, 1)
	hash := b.Hash().Bytes()
	for n := 19; n <= 27; n++ {
		payload, result := buildCommitResultWithData(t, r.srKeys[:n], 1, testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, hash)
		if !ds.validPbftSign(result.Data, result.Signature, r.srAddrs) {
			t.Fatalf("rejected %d distinct SRs", n)
		}
		if n != 27 {
			continue
		}
		if err := proto.Unmarshal(payload, result); err != nil {
			t.Fatal(err)
		}
		canonical := slices.Clone(result.Data)
		// An explicit default and unknown fields change the wire bytes.
		// Signatures are over the parsed canonical COMMIT.
		result.Data = append([]byte{0x10, 0}, result.Data...)
		padding := protowire.AppendBytes(protowire.AppendTag(nil, 99, protowire.BytesType), make([]byte, 5000))
		result.Data = append(result.Data, padding...)
		for i, sig := range result.Signature {
			sig[64] += 31
			result.Signature[i] = append(sig, 1, 2, 3)
		}
		wire, err := proto.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		ds.HandleCommitMsg(nil, append(wire, padding...))
		ds.ProcessOnBlock(b)
		got := rawdb.ReadBlockSignData(r.bc.DB(), 1)
		if got == nil || !bytes.Equal(got.Data, canonical) || len(got.ProtoReflect().GetUnknown()) != 0 || len(got.Signature) != n || len(got.Signature[0]) != 65 ||
			!ds.validPbftSign(got.Data, got.Signature, r.srAddrs) {
			t.Fatal("historical proof was not canonicalized")
		}
		if rawdb.ReadLatestPbftBlockNum(r.bc.DB()) != -1 {
			t.Fatal("historical proof advanced live cursor")
		}
	}
	_, cert := buildCommitResultWithData(t, r.srKeys[:19], 1, testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, hash)
	dup := slices.Clone(cert.Signature[0])
	dup[64] += 27
	if ds.validPbftSign(cert.Data, append(cert.Signature, dup), r.srAddrs) {
		t.Fatal("same signer counted twice with different header")
	}
	if ds.validPbftSign(cert.Data, cert.Signature, r.srAddrs[:18]) {
		t.Fatal("accepted more signatures than active SRs")
	}

	// A valid historical proof may not suppress an authoritative live
	// quorum. Replaying a different historical certificate must preserve it.
	r.h.OnBlockApplied(b)
	for _, key := range r.srKeys[:19] {
		for _, mt := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
			wire := makePbftPayloadWithData(t, key, 1, mt, corepb.PBFTMessage_BLOCK, hash)
			var msg corepb.PBFTMessage
			if err := proto.Unmarshal(wire, &msg); err != nil {
				t.Fatal(err)
			}
			msg.RawData.ProtoReflect().SetUnknown([]byte{0x78, 1})
			msg.Signature[64] += 4
			msg.Signature = append(msg.Signature, 0xff)
			wire, _ = proto.Marshal(&msg)
			if err := r.h.HandlePbftMsg(nil, wire); err != nil {
				t.Fatal(err)
			}
		}
	}
	live := rawdb.ReadBlockSignData(r.bc.DB(), 1)
	if len(live.GetSignature()) != 19 || rawdb.ReadLatestPbftBlockNum(r.bc.DB()) != 1 || !ds.validPbftSign(live.Data, live.Signature, r.srAddrs) {
		t.Fatal("invalid live proof")
	}
	other, _ := buildCommitResultWithData(t, r.srKeys[1:21], 1, testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, hash)
	ds.HandleCommitMsg(nil, other)
	if !proto.Equal(rawdb.ReadBlockSignData(r.bc.DB(), 1), live) {
		t.Fatal("historical proof overwrote live quorum")
	}
}

func TestPbftDeferredAlternativesAndCacheShrink(t *testing.T) {
	r := newPbftRig(t, 2, 0)
	r.bc.SetActiveWitnessesForTest(r.srAddrs[:1])
	ds := NewPbftDataSyncHandler(r.bc, r.bc.DB())
	defer ds.Stop()
	ds.SetAgreeNodeCount(1)
	ss := &SyncService{}
	ss.syncing.Store(true)
	ds.SetSyncService(ss)
	const epoch = testPbftEpoch * 2
	b := buildPbftBoundaryBlock(1, testPbftEpoch+3000)
	b.Proto().BlockHeader.RawData.ParentHash = r.bc.CurrentBlock().Hash().Bytes()
	b = types.NewBlockFromPB(b.Proto())
	cache := func(i int, n, ep int64, dt corepb.PBFTMessage_DataType, data []byte) {
		payload, _ := buildCommitResultWithData(t, r.srKeys[i:i+1], n, ep, corepb.PBFTMessage_COMMIT, dt, data)
		ds.HandleCommitMsg(nil, payload)
	}
	for _, ep := range []int64{0, -1, 1, 1 << 60} {
		cache(0, 1, ep, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	}
	if ds.blockCache[1] != nil {
		t.Fatal("implausible height/epoch pair cached")
	}
	// Forged first and last candidates exercise both orders under deferral.
	cache(0, 1, epoch, corepb.PBFTMessage_BLOCK, make([]byte, 32))
	cache(1, 1, epoch, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	cache(1, epoch, epoch, corepb.PBFTMessage_SRL, []byte("valid"))
	cache(0, epoch, epoch, corepb.PBFTMessage_SRL, []byte("invalid"))
	if ds.validSignCalls.Load() != 0 {
		t.Fatal("future proofs verified before sync reached their epoch")
	}
	if err := r.bc.InsertBlockWithoutVerify(b); err != nil {
		t.Fatal(err)
	}
	dp := r.bc.DynProps()
	dp.Set("next_maintenance_time", epoch)
	r.bc.SetDynPropsCacheForTest(dp)
	r.bc.SetActiveWitnessesForTest(r.srAddrs[1:])
	ds.ProcessOnBlock(b)
	if !pbftBlockSignDataMatches(rawdb.ReadBlockSignData(r.bc.DB(), 1), 1, b.Hash()) {
		t.Fatal("first deferred proof blocked canonical replacement")
	}
	var raw corepb.PBFTMessage_Raw
	if proto.Unmarshal(rawdb.ReadSrSignData(r.bc.DB(), epoch).GetData(), &raw) != nil || string(raw.Data) != "valid" {
		t.Fatal("valid SRL alternative lost")
	}
	for n := int64(2); n < 82; n++ {
		cache(0, n, epoch+testPbftEpoch, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
		cache(0, epoch+n, epoch+n, corepb.PBFTMessage_SRL, []byte("pending"))
	}
	if len(ds.blockCache) != 80 || len(ds.srlCache) != 80 {
		t.Fatal("sync mode prematurely evicted deferred certificates")
	}
	ss.syncing.Store(false)
	ds.SetSyncService(nil)
	if len(ds.blockCache) != 32 || len(ds.srlCache) != 32 {
		t.Fatal("leaving sync did not shrink both caches")
	}

	// The same future certificate can be authenticated after sync stops.
	// It should then survive eviction of other deferred entries.
	ss.syncing.Store(true)
	ds.SetSyncService(ss)
	// Leave room for the new entry so trimming cannot mask the upgrade.
	clear(ds.blockCache)
	pending, _ := buildCommitResultWithData(t, r.srKeys[1:], 82, epoch+testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	ds.HandleCommitMsg(nil, pending)
	if e := ds.blockCache[82]; e == nil || e.verified {
		t.Fatal("expected a deferred copy")
	}
	ss.syncing.Store(false)
	ds.HandleCommitMsg(nil, pending)
	if e := ds.blockCache[82]; e == nil || !e.verified {
		t.Fatal("deferred copy blocked verification of a re-fetched proof")
	}
}

func TestPbftGridFallbackAndProofRepair(t *testing.T) {
	r := newPbftRig(t, 2, 0)
	ds := NewPbftDataSyncHandler(r.bc, r.bc.DB())
	defer ds.Stop()
	ds.SetAgreeNodeCount(1)
	b := insertCanonicalStubBlocks(t, r.bc, 3) // ts 9000, Java grid 12000, offset grid 15000
	dp := r.bc.DynProps()
	dp.Set("next_maintenance_time", 15000)
	dp.Set("maintenance_time_interval", 6000)
	r.bc.SetDynPropsCacheForTest(dp)
	wrong, _ := buildCommitResultWithData(t, r.srKeys[:1], 3, 15000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, make([]byte, 32))
	good, cert := buildCommitResultWithData(t, r.srKeys[:1], 12000, 12000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, []byte("grid"))
	if err := rawdb.WriteSrSignData(r.bc.DB(), 12000, &corepb.PBFTCommitResult{Data: cert.Data}); err != nil {
		t.Fatal(err)
	}
	ds.HandleCommitMsg(nil, wrong)
	ds.HandleCommitMsg(nil, good)
	ds.ProcessOnBlock(b)
	if !proto.Equal(rawdb.ReadSrSignData(r.bc.DB(), 12000), cert) || rawdb.ReadBlockSignData(r.bc.DB(), 3) != nil {
		t.Fatal("invalid block redirected historical SRL lookup")
	}
	valid, blockCert := buildCommitResultWithData(t, r.srKeys[:1], 3, 15000, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	if err := rawdb.WriteBlockSignData(r.bc.DB(), 3, &corepb.PBFTCommitResult{Data: blockCert.Data}); err != nil {
		t.Fatal(err)
	}
	ds.HandleCommitMsg(nil, valid)
	if !proto.Equal(rawdb.ReadBlockSignData(r.bc.DB(), 3), blockCert) {
		t.Fatal("late valid proof did not replace invalid quorum")
	}
}

func TestPbftTerminalPersistenceRetries(t *testing.T) {
	r := newPbftRig(t, 19, 0)
	db := &faultInjectDB{Database: ethrawdb.NewMemoryDatabase()}
	h := NewPbftHandler(r.bc, db, nil, nil)
	defer h.Stop()
	ds := NewPbftDataSyncHandler(r.bc, db)
	defer ds.Stop()
	// Test at the actual storage boundary, including autonomous retries.
	// Each handler is constructed independently for this chain.
	assertLocked := func() {
		if r.h.shared.fence.TryLock() {
			r.h.shared.fence.Unlock()
			t.Error("proof write outside the chain fork fence")
		}
		if r.h.shared.proofs.TryLock() {
			r.h.shared.proofs.Unlock()
			t.Error("live and historical proof writes are not serialized")
		}
	}
	db.onPut.Store(&assertLocked)
	db.onBatchWrite.Store(&assertLocked)
	r.bc.SetActiveWitnessesForTest(r.srAddrs)
	b := insertCanonicalStubBlocks(t, r.bc, 1)
	h.OnBlockApplied(b)
	db.failBatch.Store(true)
	for _, k := range r.srKeys {
		for _, phase := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
			if err := h.HandlePbftMsg(nil, makePbftPayloadWithData(t, k, 1, phase, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())); err != nil {
				t.Fatal(err)
			}
		}
	}
	if rawdb.ReadBlockSignData(db, 1) != nil || rawdb.ReadLatestPbftBlockNum(db) != -1 {
		t.Fatal("failed batch published")
	}
	db.failBatch.Store(false)
	if !waitUntil(3*time.Second, func() bool { return rawdb.ReadLatestPbftBlockNum(db) == 1 && rawdb.ReadBlockSignData(db, 1) != nil }) {
		t.Fatal("terminal quorum needed a twentieth vote")
	}
	b = insertCanonicalStubBlocks(t, r.bc, 2)
	payload, _ := buildCommitResultWithData(t, r.srKeys, 2, testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())
	srl, _ := buildCommitResultWithData(t, r.srKeys, testPbftEpoch, testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, pbftSRLBytes(r.srAddrs))
	ds.HandleCommitMsg(nil, payload)
	ds.HandleCommitMsg(nil, srl)
	db.failPut.Store(true)
	ds.ProcessOnBlock(b)
	if rawdb.ReadBlockSignData(db, 2) != nil || rawdb.ReadSrSignData(db, testPbftEpoch) != nil {
		t.Fatal("failed historical writes published")
	}
	db.failPut.Store(false)
	if !waitUntil(3*time.Second, func() bool {
		return rawdb.ReadBlockSignData(db, 2) != nil && rawdb.ReadSrSignData(db, testPbftEpoch) != nil
	}) || rawdb.ReadLatestPbftBlockNum(db) != 1 {
		t.Fatal("historical retry required a second block hook or advanced live cursor")
	}
}

func TestPbftProducerEligibilityAndCommitGate(t *testing.T) {
	r := newPbftRig(t, 4, 1)
	b := insertCanonicalStubBlocks(t, r.bc, 1)
	r.h.SetAgreeNodeCount(2)
	var peers atomic.Int32
	r.p.SetPeerCountFunc(func() int { return int(peers.Load()) })
	counts := func() (int, int, int) {
		r.h.smMu.Lock()
		defer r.h.smMu.Unlock()
		return len(r.h.preVotes), len(r.h.pareVoteMap), len(r.h.doneMsg)
	}
	r.h.OnBlockApplied(b)
	if proposals, _, _ := counts(); r.outboundCount() != 0 || proposals != 0 {
		t.Fatal("disconnected miner opened round")
	}
	peers.Store(1)
	r.h.OnBlockApplied(b)
	if _, votes, _ := counts(); votes != 1 || r.outboundCount() != 1 {
		t.Fatal("broadcast and self-vote were not completed in order")
	}
	peers.Store(0)
	if err := r.h.HandlePbftMsg(nil, makePbftPayloadWithData(t, r.srKeys[1], 1, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())); err != nil {
		t.Fatal(err)
	}
	if _, _, done := counts(); done != 0 || r.outboundCount() != 1 {
		t.Fatal("ineligible COMMIT latched")
	}
	peers.Store(1)
	if err := r.h.HandlePbftMsg(nil, makePbftPayloadWithData(t, r.srKeys[2], 1, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK, b.Hash().Bytes())); err != nil {
		t.Fatal(err)
	}
	if _, _, done := counts(); len(r.outboundFiltered(corepb.PBFTMessage_COMMIT)) != 1 || done != 1 {
		t.Fatal("eligible follow-up vote failed to trigger COMMIT")
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	p := NewPbftProducer(r.bc, r.bc.DB(), nil, nil, key)
	if p.IsLocalSR() {
		t.Fatal("unconfigured signing key selected")
	}
	p.AddWitnessAccountKey(r.srAddrs[0], key)
	keys, ok := p.canSendForEpoch(testPbftEpoch)
	if !ok || len(keys) != 1 || keys[0] != key || !slices.Equal(p.SrAddresses(), r.srAddrs[:1]) {
		t.Fatal("delegated witness account not associated")
	}
}

func TestPbftLifecycleAndNilHead(t *testing.T) {
	empty := new(core.BlockChain)
	h := NewPbftHandler(empty, nil, nil, nil)
	ds := NewPbftDataSyncHandler(empty, nil)
	if h.allowPBFT() || ds.allowPBFT() {
		t.Fatal("empty head activated PBFT")
	}
	h.HandlePbftMsg(nil, nil)
	ds.HandleCommitMsg(nil, nil)
	h.OnBlockApplied(buildPbftBoundaryBlock(1, 1))
	ds.ProcessOnBlock(buildPbftBoundaryBlock(1, 1))
	_ = h.Stop()
	_ = ds.Stop()
	r := newPbftRig(t, 1, 1)
	ds = NewPbftDataSyncHandler(r.bc, r.bc.DB())
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				_ = r.h.Start()
				_ = ds.Start()
				r.h.SetSyncService(nil)
				r.h.SetServer(nil)
				ds.SetSyncService(nil)
				r.h.SetProducer(r.p)
				r.p.SetHandler(r.h)
				r.h.SetPeersFunc(nil)
				r.p.SetPeerCountFunc(nil)
				r.p.canSend()
				r.h.getPeers()
				_ = r.h.Stop()
				_ = ds.Stop()
			}
		})
	}
	wg.Wait()
	_ = r.h.Start()
	_ = ds.Start()
	r.h.OnBlockApplied(r.bc.CurrentBlock())
	r.h.HandlePbftMsg(nil, makePbftPayloadWithData(t, r.srKeys[0], 0, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_BLOCK, r.bc.CurrentBlock().Hash().Bytes()))
	if !r.h.stopped.Load() || !ds.stopped.Load() || r.outboundCount() != 0 || r.h.sigRecoverCalls.Load() != 0 {
		t.Fatal("handler revived after Stop")
	}
}

func TestPbftBroadcastGenerationFence(t *testing.T) {
	r := newPbftRig(t, 1, 1)
	b := insertCanonicalStubBlocks(t, r.bc, 1)
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	r.p.SetBroadcastFunc(func([]byte) { close(started); <-release })
	go func() { r.h.OnBlockApplied(b); close(done) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("no broadcast")
	}
	no := pbftNo(1, corepb.PBFTMessage_BLOCK)
	stripe := r.h.slotPersistLock(no)
	if stripe.TryLock() {
		stripe.Unlock()
		t.Fatal("slot could rotate during send")
	}
	if r.h.shared.fence.TryLock() {
		r.h.shared.fence.Unlock()
		t.Fatal("fork could publish during send")
	}
	r.h.smMu.Lock()
	gen := r.h.slotGen[no]
	r.h.smMu.Unlock()
	close(release)
	<-done
	r.h.OnBlockAppliedWithEpoch(b, testPbftEpoch, true)
	if r.p.dispatchForSlot(nil, no, gen, sha256.Sum256(b.Hash().Bytes()), "") {
		t.Fatal("stale generation broadcast")
	}
}

func TestPbftSRLRetryGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newPbftRig(t, 2, 1)
		no := pbftNo(testPbftEpoch, corepb.PBFTMessage_SRL)
		trigger := func() {
			r.h.OnMaintenance(r.bc.CurrentBlock(), r.srAddrs)
			r.h.smMu.Lock()
			r.h.timeOuts[no] = time.Now().Add(-pbftSMTimeout - time.Second)
			r.h.smMu.Unlock()
			r.h.gcSMTimeout()
			synctest.Wait()
		}
		trigger()
		r.h.OnMaintenanceWithEpoch(r.bc.CurrentBlock(), r.srAddrs, testPbftEpoch, true)
		time.Sleep(2 * pbftSRLRetryDelay) // virtual clock
		synctest.Wait()
		if r.outboundCount() != 1 || r.h.lastSRLPrePrepare != nil || len(r.h.srlRetried) != 0 || len(r.h.preVotes) != 0 {
			t.Fatal("stale timer revived SRL")
		}
		trigger()
		time.Sleep(2 * pbftSRLRetryDelay)
		synctest.Wait()
		if r.outboundCount() != 3 || len(r.h.srlRetried) != 1 || len(r.h.pareVoteMap) != 1 {
			t.Fatal("expected a single retry preserving the original vote")
		}
		r.h.SetAgreeNodeCount(1)
		if err := r.h.HandlePbftMsg(nil, makePbftPayloadWithDataEpoch(t, r.srKeys[0], testPbftEpoch, testPbftEpoch, corepb.PBFTMessage_COMMIT, corepb.PBFTMessage_SRL, pbftSRLBytes(r.srAddrs))); err != nil {
			t.Fatal(err)
		}
		if rawdb.ReadSrSignData(r.bc.DB(), testPbftEpoch) == nil || len(r.h.srlRetried) != 0 || r.h.lastSRLPrePrepare != nil {
			t.Fatal("completed SRL retained timeout state")
		}
	})
}

func TestPbftProducerSetWitnessAddressSingleKey(t *testing.T) {
	r := newPbftRig(t, 1, 1)
	delegated := common.Address{0x41, 0x77}
	r.p.SetWitnessAddress(delegated)
	r.p.mu.Lock()
	got := r.p.srAddrs[0]
	r.p.mu.Unlock()
	if got != delegated {
		t.Fatalf("SetWitnessAddress = %x, want %x", got, delegated)
	}
}

func TestPbftHistoricalProvenanceBoundedUnknownAndExpireNum(t *testing.T) {
	r := newPbftRig(t, 27, 0)
	ds := NewPbftDataSyncHandler(r.bc, r.bc.DB())
	defer ds.Stop()

	// B-11: SetExpireNum updates past window from default 20 to custom 35.
	r.h.SetExpireNum(35)
	if got := r.h.window.Load().past; got != 35 {
		t.Fatalf("SetExpireNum(35) past = %d, want 35", got)
	}
	r.h.SetExpireNum(0)
	if got := r.h.window.Load().past; got != pbftBlockExpiry {
		t.Fatalf("SetExpireNum(0) past = %d, want %d", got, pbftBlockExpiry)
	}

	b1 := insertCanonicalStubBlocks(t, r.bc, 1)
	b2 := insertCanonicalStubBlocks(t, r.bc, 2)
	b3 := insertCanonicalStubBlocks(t, r.bc, 3)

	// Block 1: live quorum confirmation with genuine bounded unknown fields signed by SRs (B-05).
	r.h.OnBlockApplied(b1)
	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "pbft-extension", false, &testCollector{})
	peer.Start()
	defer peer.Stop()
	defer c2.Close()
	r.h.SetPeersFunc(func() []*p2p.Peer { return []*p2p.Peer{peer} })
	if err := c2.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	extTag := protowire.AppendVarint(protowire.AppendTag(nil, 77, protowire.VarintType), 9)
	for _, key := range r.srKeys[:19] {
		for _, mt := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
			raw := &corepb.PBFTMessage_Raw{
				MsgType:  mt,
				DataType: corepb.PBFTMessage_BLOCK,
				ViewN:    1,
				Epoch:    testPbftEpoch,
				Data:     b1.Hash().Bytes(),
			}
			raw.ProtoReflect().SetUnknown(slices.Clone(extTag))
			rawBytes, err := types.CanonicalJavaProtoBytes(raw)
			if err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(rawBytes)
			sig, err := crypto.Sign(digest[:], key)
			if err != nil {
				t.Fatal(err)
			}
			wire, err := proto.Marshal(&corepb.PBFTMessage{RawData: raw, Signature: sig})
			if err != nil {
				t.Fatal(err)
			}
			if err := r.h.HandlePbftMsg(nil, wire); err != nil {
				t.Fatalf("HandlePbftMsg with signed bounded unknown field: %v", err)
			}
			frame, err := p2p.ReadFrameBody(c2)
			if err != nil {
				t.Fatal(err)
			}
			code, body, err := p2p.UnwrapPostHandshake(frame)
			if err != nil || code != p2p.MsgPbftMsg || !bytes.Equal(body, wire) {
				t.Fatalf("relay changed authenticated %v: %x, want %x, err=%v", mt, body, wire, err)
			}
		}
	}
	r.h.SetPeersFunc(func() []*p2p.Peer { return nil })
	if got := rawdb.ReadLatestPbftBlockNum(r.bc.DB()); got != 1 {
		t.Fatalf("latest PBFT after live block 1 = %d, want 1", got)
	}

	// Block 2: historical 0x14 PBFT_COMMIT_MSG sync proof ONLY (also signed over bounded unknown field).
	raw2 := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_COMMIT,
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    2,
		Epoch:    testPbftEpoch,
		Data:     b2.Hash().Bytes(),
	}
	raw2.ProtoReflect().SetUnknown(slices.Clone(extTag))
	raw2Bytes, err := types.CanonicalJavaProtoBytes(raw2)
	if err != nil {
		t.Fatal(err)
	}
	digest2 := sha256.Sum256(raw2Bytes)
	sigs2 := make([][]byte, 19)
	for i, key := range r.srKeys[:19] {
		sig, err := crypto.Sign(digest2[:], key)
		if err != nil {
			t.Fatal(err)
		}
		sigs2[i] = sig
	}
	wire2, err := proto.Marshal(&corepb.PBFTCommitResult{Data: raw2Bytes, Signature: sigs2})
	if err != nil {
		t.Fatal(err)
	}
	ds.HandleCommitMsg(nil, wire2)
	ds.ProcessOnBlock(b2)
	if rawdb.ReadBlockSignData(r.bc.DB(), 2) == nil {
		t.Fatal("expected historical block 2 proof to be persisted")
	}

	// Block 3: live quorum advances LATEST_PBFT_BLOCK_NUM to 3.
	r.h.OnBlockApplied(b3)
	for _, key := range r.srKeys[:19] {
		for _, mt := range []corepb.PBFTMessage_MsgType{corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_COMMIT} {
			if err := r.h.HandlePbftMsg(nil, makePbftPayloadWithData(t, key, 3, mt, corepb.PBFTMessage_BLOCK, b3.Hash().Bytes())); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := rawdb.ReadLatestPbftBlockNum(r.bc.DB()); got != 3 {
		t.Fatalf("latest PBFT after live block 3 = %d, want 3", got)
	}

	// Rewind clamp to maxBlockNum=2 (B-01): block 2 has only a historical 0x14 proof,
	// so ClampLatestPbftBlockNum MUST skip block 2 and clamp back to live-confirmed block 1!
	if _, err := rawdb.DeleteBlockSignDataAbove(r.bc.DB(), r.bc.DB(), 2); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.ClampLatestPbftBlockNum(r.bc.DB(), r.bc.DB(), 2); err != nil {
		t.Fatal(err)
	}
	if got := rawdb.ReadLatestPbftBlockNum(r.bc.DB()); got != 1 {
		t.Fatalf("ClampLatestPbftBlockNum(2) promoted historical-only block 2: got %d, want 1", got)
	}
}
