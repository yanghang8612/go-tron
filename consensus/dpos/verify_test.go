package dpos

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/cloudflare/circl/sign/mldsa/mldsa44"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestVerifyHeader_MlDsa44WitnessPermission(t *testing.T) {
	var seed [mldsa44.SeedSize]byte
	for i := range seed {
		seed[i] = byte(0x40 + i)
	}
	pk, sk := mldsa44.NewKeyFromSeed(&seed)
	pkBytes, err := pk.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	signer, err := pq.Address(corepb.PQScheme_ML_DSA_44, pkBytes)
	if err != nil {
		t.Fatal(err)
	}
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witness := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	parent := genesisAt(0)
	raw := &corepb.BlockHeaderRaw{
		Number: 1, Timestamp: 3000, ParentHash: parent.Hash().Bytes(), WitnessAddress: witness.Bytes(),
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(rawBytes)
	sig := make([]byte, mldsa44.SignatureSize)
	if err := mldsa44.SignTo(sk, digest[:], nil, false, sig); err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{
		RawData: raw,
		PqAuthSig: &corepb.PQAuthSig{
			Scheme: corepb.PQScheme_ML_DSA_44, PublicKey: pkBytes, Signature: sig,
		},
	}})
	dp := state.NewDynamicProperties()
	dp.SetAllowMultiSign(true)
	dp.SetAllowMlDsa44(true)
	chain := &mockChainReader{
		currentBlock: parent, genesisTime: 0, witnesses: []common.Address{witness}, dp: dp,
		permSigner: func(common.Address) common.Address { return signer },
	}
	if err := VerifyHeaderWithDynProps(chain, block, dp); err != nil {
		t.Fatalf("valid ML-DSA witness block rejected: %v", err)
	}
	dp.SetAllowMlDsa44(false)
	if err := VerifyHeaderWithDynProps(chain, block, dp); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("disabled ML-DSA scheme: got %v", err)
	}
	dp.SetAllowMlDsa44(true)
	block.Proto().BlockHeader.WitnessSignature = make([]byte, 65)
	if err := VerifyHeaderWithDynProps(chain, block, dp); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("dual block signatures: got %v", err)
	}
}

func TestVerifyHeader_IgnoresPrePQEmptyField(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witness := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	parent := genesisAt(0)
	block := signedHeaderBlock(t, 1, 3000, parent.Hash(), witness, witnessKey)
	block.Proto().BlockHeader.PqAuthSig = &corepb.PQAuthSig{}
	dp := state.NewDynamicProperties()
	chain := &mockChainReader{
		currentBlock: parent, genesisTime: 0, witnesses: []common.Address{witness}, dp: dp,
	}

	if err := VerifyHeaderWithDynProps(chain, block, dp); err != nil {
		t.Fatalf("pre-PQ legacy header rejected: %v", err)
	}
	dp.SetAllowFnDsa512(true)
	if err := VerifyHeaderWithDynProps(chain, block, dp); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("active PQ field: got %v, want %v", err, ErrInvalidSignature)
	}
}

// buildBlock constructs a minimal types.Block with the given header fields
// and a deliberately invalid 65-byte signature so recoverWitness returns
// ErrInvalidSignature when reached. Tests use this to distinguish "rejected
// early by timestamp check" from "rejected later by signature check".
func buildBlock(number uint64, timestamp int64, parentHash [32]byte) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     int64(number),
				Timestamp:  timestamp,
				ParentHash: parentHash[:],
			},
			WitnessSignature: make([]byte, 65), // invalid (all zeros)
		},
	})
}

// genesisAt builds a number=0 block at timestamp=genesisTime to serve as
// the parent for VerifyHeader's CurrentBlock() call.
func genesisAt(genesisTime int64) *types.Block {
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 0, Timestamp: genesisTime},
		},
	})
}

// Pre-fork (ConsensusLogicOptimization=false): a mod-3000-misaligned
// timestamp must not trigger the timestamp check — verification proceeds
// to signature recovery and fails there. Mirrors java-tron's behavior
// before proposal #88 activates.
func TestVerifyHeader_PreFork_AcceptsMisalignedTimestamp(t *testing.T) {
	genesis := genesisAt(0)
	chain := &mockChainReader{
		currentBlock: genesis,
		genesisTime:  0,
		dp:           state.NewDynamicProperties(),
	}
	// ConsensusLogicOptimization left false (default).

	block := buildBlock(1, 5000 /* not 3000-aligned */, genesis.Hash())
	err := VerifyHeader(chain, block)
	if err == nil {
		t.Fatal("expected error (invalid signature) but got nil")
	}
	if errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("pre-fork must not reject on mod-3000 mismatch; got %v", err)
	}
	if !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature (proves we got past timestamp gate), got %v", err)
	}
}

// Post-fork (ConsensusLogicOptimization=true): same misaligned timestamp
// must short-circuit with ErrInvalidTimestamp before signature recovery.
func TestVerifyHeader_PostFork_RejectsMisalignedTimestamp(t *testing.T) {
	genesis := genesisAt(0)
	dp := state.NewDynamicProperties()
	dp.SetConsensusLogicOptimization(true)
	chain := &mockChainReader{
		currentBlock: genesis,
		genesisTime:  0,
		dp:           dp,
	}

	block := buildBlock(1, 5000 /* not 3000-aligned */, genesis.Hash())
	if err := VerifyHeader(chain, block); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("expected ErrInvalidTimestamp, got %v", err)
	}
}

// Slot==0 path. To exercise Check C (slot==0) in isolation, the scenario must
// pass the ungated Check B (abs-slot ordering) first. After a maintenance
// block, getTime(1) is pushed out by MaintenanceSkipSlots (=2), so a block one
// abs-slot past the parent (Check B ok) can still fall before the first
// schedulable slot ⇒ SlotForTime returns 0. This needs a non-genesis parent
// (number ≥ 1) carrying the maintenance state-flag — the earlier genesis-offset
// construction put the block in the parent's own abs-slot, which Check B now
// (correctly, matching java) rejects before Check C is reached.
//
// Pre-fork (ConsensusLogicOptimization=false): Check C is skipped, so a slot==0
// block proceeds past the timestamp gates to signature recovery and fails
// there. Mirrors java before proposal #88.
func TestVerifyHeader_PreFork_AcceptsSlotZero(t *testing.T) {
	parent := buildBlock(1, 3000, [32]byte{}) // number ≥ 1, abs-slot 1
	dp := state.NewDynamicProperties()
	dp.SetStateFlag(1) // parent was a maintenance block
	chain := &mockChainReader{
		currentBlock: parent,
		genesisTime:  0,
		dp:           dp,
	}
	// firstSlotTime = SlotTime(1, 3000, 0, maint, skip=2) = 3000 + 3000*3 = 12000.
	// block ts 6000: abs-slot 2 > parent abs-slot 1 (Check B passes), and
	// 6000 < 12000 ⇒ SlotForTime returns 0.
	block := buildBlock(2, 6000, parent.Hash())

	err := VerifyHeader(chain, block)
	if errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("pre-fork must not reject slot==0; got %v", err)
	}
	if !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}
}

func TestVerifyHeader_PostFork_RejectsSlotZero(t *testing.T) {
	parent := buildBlock(1, 3000, [32]byte{})
	dp := state.NewDynamicProperties()
	dp.SetConsensusLogicOptimization(true)
	dp.SetStateFlag(1)
	chain := &mockChainReader{
		currentBlock: parent,
		genesisTime:  0,
		dp:           dp,
	}

	block := buildBlock(2, 6000, parent.Hash())
	if err := VerifyHeader(chain, block); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("expected ErrInvalidTimestamp (slot==0 reject), got %v", err)
	}
}

// TestVerifyHeader_RejectsSameAbsSlot pins java DposService.validBlock's ungated
// Check B (bSlot <= hSlot). A mod-3000-misaligned block whose timestamp is
// strictly greater than its parent's but lands in the SAME absolute slot must
// be rejected. The earlier blockTime<=parentTime guard accepted it (4000 >
// 3000) while java rejected it (getAbSlot(4000)==getAbSlot(3000)==1) — the
// latent fork vector this check closes. Pre-fork (CLO off) so Check A's
// mod-3000 gate does not mask it.
func TestVerifyHeader_RejectsSameAbsSlot(t *testing.T) {
	parent := buildBlock(1, 3000, [32]byte{}) // abs-slot 1
	chain := &mockChainReader{
		currentBlock: parent,
		genesisTime:  0,
		dp:           state.NewDynamicProperties(), // CLO false
	}
	// block ts 4000: abs-slot (4000-0)/3000 = 1, same as parent's abs-slot 1.
	block := buildBlock(2, 4000, parent.Hash())
	if err := VerifyHeader(chain, block); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("expected ErrInvalidTimestamp (same abs-slot as parent), got %v", err)
	}
}

// signedHeaderBlock builds a slot-aligned block at the given height/timestamp,
// stamps witnessAddr into the header, and signs the canonical header hash
// (sha256 of the marshaled BlockHeaderRaw) with key — exactly as
// core.SignBlock / recoverWitness do. The recovered signer is therefore
// crypto.PubkeyToAddress(key.PublicKey), which may differ from witnessAddr (the
// delegated-signing case).
func signedHeaderBlock(t *testing.T, number uint64, ts int64, parentHash [32]byte, witnessAddr common.Address, key *ecdsa.PrivateKey) *types.Block {
	t.Helper()
	raw := &corepb.BlockHeaderRaw{
		Number:         int64(number),
		Timestamp:      ts,
		ParentHash:     parentHash[:],
		WitnessAddress: witnessAddr.Bytes(),
	}
	data, err := proto.Marshal(raw)
	if err != nil {
		t.Fatalf("marshal header: %v", err)
	}
	hash := sha256.Sum256(data)
	sig, err := crypto.Sign(hash[:], key)
	if err != nil {
		t.Fatalf("sign header: %v", err)
	}
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: raw, WitnessSignature: sig},
	})
}

// TestVerifyHeader_MultiSignWitnessPermission pins java-tron
// BlockCapsule.validateSignature: when AllowMultiSign is active, the recovered
// block signer is compared to the witness account's witness-permission address
// (AccountCapsule.getWitnessPermissionAddress — a key the SR may delegate block
// signing to), NOT block.witness_address. Pre-AllowMultiSign (and for witnesses
// that never delegated) it is still compared to block.witness_address.
//
// This is the Nile 45,490,765 stall: SR 417d6fd4 delegated block signing to
// 415624c1 via its witness permission, so a block signed by 415624c1 was valid
// on-chain, but gtron rejected it for not being signed by 417d6fd4.
func TestVerifyHeader_MultiSignWitnessPermission(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	delegKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	delegAddr := crypto.PubkeyToAddress(&delegKey.PublicKey)

	genesis := genesisAt(0)
	// Resolver mirroring an SR that delegated block signing to delegAddr.
	delegated := func(addr common.Address) common.Address {
		if addr == witnessAddr {
			return delegAddr
		}
		return addr
	}
	// run verifies a block produced by witnessAddr in slot 1 (ts 3000). CLO is
	// left off so the timestamp gates are skipped and verification reaches the
	// signature check, then the schedule check (which witnessAddr — the sole
	// active SR — satisfies). The error (or nil) is thus determined solely by
	// the signature comparison under test.
	run := func(multiSign bool, permSigner func(common.Address) common.Address, b *types.Block) error {
		dp := state.NewDynamicProperties()
		dp.SetAllowMultiSign(multiSign)
		chain := &mockChainReader{
			currentBlock: genesis,
			genesisTime:  0,
			witnesses:    []common.Address{witnessAddr},
			dp:           dp,
			permSigner:   permSigner,
		}
		return VerifyHeaderWithDynProps(chain, b, dp)
	}

	delegBlock := signedHeaderBlock(t, 1, 3000, genesis.Hash(), witnessAddr, delegKey)
	ownBlock := signedHeaderBlock(t, 1, 3000, genesis.Hash(), witnessAddr, witnessKey)
	otherBlock := signedHeaderBlock(t, 1, 3000, genesis.Hash(), witnessAddr, otherKey)

	// 1. AllowMultiSign on + delegation to delegAddr + signed by delegKey ⇒ valid.
	if err := run(true, delegated, delegBlock); err != nil {
		t.Fatalf("delegated-key block must be accepted under AllowMultiSign: %v", err)
	}
	// 2. Same delegated-key block, AllowMultiSign OFF ⇒ compared to
	//    witness_address (≠ delegAddr) ⇒ rejected.
	if err := run(false, delegated, delegBlock); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("delegated-key block must be rejected when AllowMultiSign is off, got %v", err)
	}
	// 3. AllowMultiSign on but witness did NOT delegate (resolver returns
	//    witness_address) ⇒ delegated-key signature rejected.
	if err := run(true, nil, delegBlock); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("delegated-key block must be rejected without a matching witness permission, got %v", err)
	}
	// 4. Witness signs with its own key under AllowMultiSign (no delegation) ⇒
	//    getWitnessPermissionAddress returns witness_address ⇒ valid.
	if err := run(true, nil, ownBlock); err != nil {
		t.Fatalf("own-key block must remain valid under AllowMultiSign: %v", err)
	}
	// 5. Default path unchanged: own-key block with AllowMultiSign off ⇒ valid.
	if err := run(false, nil, ownBlock); err != nil {
		t.Fatalf("own-key block must remain valid pre-AllowMultiSign: %v", err)
	}
	// 6. An unauthorized third key is rejected even with delegation in effect
	//    (only the delegated key — not any key — is accepted).
	if err := run(true, delegated, otherBlock); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("unauthorized signer must be rejected under AllowMultiSign, got %v", err)
	}
}

// P1-5a: block header signature recovery must match java-tron
// BlockCapsule.validateSignature (v=27/28 normalization and trailing bytes >65B).
func TestVerifyHeader_AcceptsJavaV27V28AndTrailingBytes(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witness := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	parent := genesisAt(0)
	dp := state.NewDynamicProperties()
	chain := &mockChainReader{
		currentBlock: parent,
		genesisTime:  0,
		witnesses:    []common.Address{witness},
		dp:           dp,
	}

	// Java v=27/28 signature.
	blockV27 := signedHeaderBlock(t, 1, 3000, parent.Hash(), witness, witnessKey)
	sigV27 := append([]byte(nil), blockV27.WitnessSignature()...)
	sigV27[64] += 27
	blockV27.Proto().BlockHeader.WitnessSignature = sigV27
	if err := VerifyHeaderWithDynProps(chain, blockV27, dp); err != nil {
		t.Fatalf("valid Java v=27/28 block header signature rejected: %v", err)
	}

	// Trailing extra byte past 65 bytes (pre-strict ECDSA compatibility).
	blockTrailing := signedHeaderBlock(t, 1, 3000, parent.Hash(), witness, witnessKey)
	sigTrail := append(append([]byte(nil), blockTrailing.WitnessSignature()...), 0x42)
	blockTrailing.Proto().BlockHeader.WitnessSignature = sigTrail
	if err := VerifyHeaderWithDynProps(chain, blockTrailing, dp); err != nil {
		t.Fatalf("valid >65B trailing-byte block header signature rejected: %v", err)
	}
}

// P2-1: pre-#88 block inside maintenance skip window (slot == 0) must select
// scheduled witness via GetScheduledWitness(0, parentTs) = parentAbsSlot + 0,
// matching java-tron DposService.validBlock rather than AbsoluteSlot(blockTs) - skip.
func TestVerifyHeader_PreForkMaintenanceSlotZeroScheduledWitness(t *testing.T) {
	k0, _ := crypto.GenerateKey()
	k1, _ := crypto.GenerateKey()
	k2, _ := crypto.GenerateKey()
	w0 := crypto.PubkeyToAddress(&k0.PublicKey)
	w1 := crypto.PubkeyToAddress(&k1.PublicKey)
	w2 := crypto.PubkeyToAddress(&k2.PublicKey)
	witnesses := []common.Address{w0, w1, w2}

	// Parent at abs-slot 10 (ts=30_000), StateFlag=1 (maintenance), skip=2.
	// firstSlotTime = 30_000 + 3*3_000 = 39_000.
	// Block at ts=33_000 (abs-slot 11): passes bSlot > hSlot, and SlotForTime == 0.
	// Java scheduled witness = witnesses[(10 + 0) % 3] = w1 (NOT witnesses[(11 - 2) % 3] = w0).
	parent := buildBlock(10, 30_000, [32]byte{})
	dp := state.NewDynamicProperties()
	dp.SetStateFlag(1) // maintenance block; ConsensusLogicOptimization stays false
	chain := &mockChainReader{
		currentBlock: parent,
		genesisTime:  0,
		witnesses:    witnesses,
		dp:           dp,
	}

	blkJava := signedHeaderBlock(t, 11, 33_000, parent.Hash(), w1, k1)
	if err := VerifyHeaderWithDynProps(chain, blkJava, dp); err != nil {
		t.Fatalf("pre-#88 maintenance slot==0 block for java-scheduled witness w1 rejected: %v", err)
	}
	blkOldWrong := signedHeaderBlock(t, 11, 33_000, parent.Hash(), w0, k0)
	if err := VerifyHeaderWithDynProps(chain, blkOldWrong, dp); !errors.Is(err, ErrInvalidWitness) {
		t.Fatalf("pre-#88 maintenance slot==0 block for non-scheduled w0: got %v, want ErrInvalidWitness", err)
	}
}

// P2-2: VerifyHeaderWithDynProps reads dp.MaintenanceSkipSlots() rather than
// hardcoding params.MaintenanceSkipSlots.
func TestVerifyHeader_RespectsDynamicMaintenanceSkipSlots(t *testing.T) {
	k0, _ := crypto.GenerateKey()
	w0 := crypto.PubkeyToAddress(&k0.PublicKey)
	parent := buildBlock(1, 3000, [32]byte{})
	dp := state.NewDynamicProperties()
	dp.SetConsensusLogicOptimization(true)
	dp.SetStateFlag(1)
	dp.Set("maintenance_skip_slots", 3) // firstSlotTime = 3000 + 4*3000 = 15000
	chain := &mockChainReader{
		currentBlock: parent,
		genesisTime:  0,
		witnesses:    []common.Address{w0},
		dp:           dp,
	}

	// ts=12000 would pass with skip=2, but must fail slot==0 with skip=3.
	early := signedHeaderBlock(t, 2, 12_000, parent.Hash(), w0, k0)
	if err := VerifyHeaderWithDynProps(chain, early, dp); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("expected ErrInvalidTimestamp at ts=12000 with skip=3, got %v", err)
	}
	// ts=15000 is slot 1 with skip=3 and must pass.
	onTime := signedHeaderBlock(t, 2, 15_000, parent.Hash(), w0, k0)
	if err := VerifyHeaderWithDynProps(chain, onTime, dp); err != nil {
		t.Fatalf("expected ts=15000 with skip=3 to pass, got %v", err)
	}
}

func TestVerifyBlockSignatureOnNetwork_RejectsHybridPQHeaderOnNilePostPQ1(t *testing.T) {
	k0, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	w0 := crypto.PubkeyToAddress(&k0.PublicKey)
	dp := state.NewDynamicProperties() // AllowPQSignatures() == false
	parent := buildBlock(1, 3000, [32]byte{})

	pureECDSA := signedHeaderBlock(t, 2, 6000, parent.Hash(), w0, k0)
	if err := VerifyBlockSignatureOnNetwork(pureECDSA, w0, true, dp); err != nil {
		t.Fatalf("pure ECDSA block rejected on Nile post-PQ1: %v", err)
	}

	hybridPB := proto.Clone(pureECDSA.Proto()).(*corepb.Block)
	hybridPB.BlockHeader.PqAuthSig = &corepb.PQAuthSig{Signature: []byte{0x01}}
	hybridBlock := types.NewBlockFromPB(hybridPB)
	if err := VerifyBlockSignatureOnNetwork(hybridBlock, w0, true, dp); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("hybrid ECDSA+PqAuthSig block on Nile post-PQ1 err = %v, want ErrInvalidSignature", err)
	}
	// On Mainnet / pre-PQ1 (nilePQ1Active == false), PqAuthSig field is ignored when PQ signatures are disabled.
	if err := VerifyBlockSignatureOnNetwork(hybridBlock, w0, false, dp); err != nil {
		t.Fatalf("pre-PQ1 block with unknown PqAuthSig field err = %v, want nil", err)
	}
}

func TestPrewarmHeaderSignatureWithMode(t *testing.T) {
	k0, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	w0 := crypto.PubkeyToAddress(&k0.PublicKey)
	parent := buildBlock(1, 3000, [32]byte{})
	engine := New(nil)

	// 1. nil block is a safe no-op for both prewarm helpers.
	engine.PrewarmHeaderSignature(nil)
	engine.PrewarmHeaderSignatureWithMode(nil, false)
	engine.PrewarmHeaderSignatureWithMode(nil, true)

	// 2. Valid canonical signature: prewarm under both strict=false and strict=true
	//    populates the mode-specific memo so subsequent lookups never re-run ecrecover.
	for _, strict := range []bool{false, true} {
		blk := signedHeaderBlock(t, 2, 6000, parent.Hash(), w0, k0)
		engine.PrewarmHeaderSignatureWithMode(blk, strict)

		calls := 0
		got, err := blk.CachedRecoveredWitnessMode(strict, func(*types.Block) (common.Address, error) {
			calls++
			return common.Address{}, errors.New("unexpected cache miss")
		})
		if err != nil || got != w0 || calls != 0 {
			t.Fatalf("strict=%v cache hit: got=%s err=%v calls=%d, want %s/nil/0", strict, got.Hex(), err, calls, w0.Hex())
		}
		dp := state.NewDynamicProperties()
		if strict {
			dp.Set("allow_strict_ecdsa_validation", 1)
		}
		if err := VerifyBlockSignatureOnNetwork(blk, w0, false, dp); err != nil {
			t.Fatalf("VerifyBlockSignatureOnNetwork(strict=%v) after prewarm: %v", strict, err)
		}
	}

	// 3. P0 Guard: A 65-byte s==0 signature is recoverable under java-tron's
	//    legacy BouncyCastle compat mode (strict=false) but MUST be rejected
	//    under Proposal 100 strict mode (strict=true, SigToAddressStrictJava).
	//    Proves PrewarmHeaderSignatureWithMode calls recoverWitnessWithMode(b, strict)
	//    and NEVER legacy recoverWitness!
	baseBlk := signedHeaderBlock(t, 2, 6000, parent.Hash(), w0, k0)
	zeroSSig := append([]byte(nil), baseBlk.WitnessSignature()...)
	clear(zeroSSig[32:64]) // s == 0, valid r on curve, len == 65

	legacyZeroS := types.NewBlockFromPB(proto.Clone(baseBlk.Proto()).(*corepb.Block))
	legacyZeroS.Proto().BlockHeader.WitnessSignature = append([]byte(nil), zeroSSig...)
	engine.PrewarmHeaderSignatureWithMode(legacyZeroS, false)
	legacyCalls := 0
	gotLegacy, errLegacy := legacyZeroS.CachedRecoveredWitnessMode(false, func(*types.Block) (common.Address, error) {
		legacyCalls++
		return common.Address{}, errors.New("unexpected cache miss")
	})
	if errLegacy != nil || gotLegacy == (common.Address{}) || legacyCalls != 0 {
		t.Fatalf("s==0 strict=false prewarm: got=%s err=%v calls=%d, want recovered addr/nil/0", gotLegacy.Hex(), errLegacy, legacyCalls)
	}

	strictZeroS := types.NewBlockFromPB(proto.Clone(baseBlk.Proto()).(*corepb.Block))
	strictZeroS.Proto().BlockHeader.WitnessSignature = append([]byte(nil), zeroSSig...)
	engine.PrewarmHeaderSignatureWithMode(strictZeroS, true)
	strictCalls := 0
	_, errStrict := strictZeroS.CachedRecoveredWitnessMode(true, func(*types.Block) (common.Address, error) {
		strictCalls++
		return gotLegacy, nil
	})
	if errStrict == nil || strictCalls != 0 {
		t.Fatalf("s==0 strict=true prewarm MUST cache rejection without re-running recover: err=%v calls=%d", errStrict, strictCalls)
	}
	dpStrict := state.NewDynamicProperties()
	dpStrict.Set("allow_strict_ecdsa_validation", 1)
	if err := VerifyBlockSignatureOnNetwork(strictZeroS, gotLegacy, false, dpStrict); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("VerifyBlockSignatureOnNetwork(strict=true) on prewarmed s==0 err = %v, want ErrInvalidSignature", err)
	}

	// 4. Trailing-byte >68B signature is accepted when strict=false and rejected
	//    when prewarmed with strict=true.
	strictLong := types.NewBlockFromPB(proto.Clone(baseBlk.Proto()).(*corepb.Block))
	strictLong.Proto().BlockHeader.WitnessSignature = append(append([]byte(nil), baseBlk.WitnessSignature()...), 1, 2, 3, 4)
	engine.PrewarmHeaderSignatureWithMode(strictLong, true)
	longCalls := 0
	_, errLong := strictLong.CachedRecoveredWitnessMode(true, func(*types.Block) (common.Address, error) {
		longCalls++
		return w0, nil
	})
	if !errors.Is(errLong, ErrInvalidSignature) || longCalls != 0 {
		t.Fatalf("69B sig strict=true prewarm: err=%v calls=%d, want ErrInvalidSignature/0", errLong, longCalls)
	}

	// 5. PQ block early return: GetPqAuthSig() != nil MUST NOT populate the ECDSA
	//    witness recovery cache.
	pqPB := proto.Clone(baseBlk.Proto()).(*corepb.Block)
	pqPB.BlockHeader.WitnessSignature = nil
	pqPB.BlockHeader.PqAuthSig = &corepb.PQAuthSig{Scheme: corepb.PQScheme_ML_DSA_44, Signature: []byte{0x01}}
	pqBlk := types.NewBlockFromPB(pqPB)
	engine.PrewarmHeaderSignatureWithMode(pqBlk, true)
	pqCalls := 0
	_, _ = pqBlk.CachedRecoveredWitnessMode(true, func(*types.Block) (common.Address, error) {
		pqCalls++
		return common.Address{}, ErrInvalidSignature
	})
	if pqCalls != 1 {
		t.Fatalf("PQ block prewarm populated ECDSA cache unexpectedly: callback calls = %d, want 1", pqCalls)
	}
}

func BenchmarkPrewarmHeaderSignatureWithMode(b *testing.B) {
	k0, err := crypto.GenerateKey()
	if err != nil {
		b.Fatal(err)
	}
	w0 := crypto.PubkeyToAddress(&k0.PublicKey)
	parent := buildBlock(1, 3000, [32]byte{})
	raw := &corepb.BlockHeaderRaw{
		Number:         2,
		Timestamp:      6000,
		ParentHash:     parent.Hash().Bytes(),
		WitnessAddress: w0.Bytes(),
	}
	data, err := proto.Marshal(raw)
	if err != nil {
		b.Fatal(err)
	}
	hash := sha256.Sum256(data)
	sig, err := crypto.Sign(hash[:], k0)
	if err != nil {
		b.Fatal(err)
	}
	basePB := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: raw, WitnessSignature: sig},
	}
	engine := New(nil)

	for _, tc := range []struct {
		name    string
		strict  bool
		prewarm bool
	}{
		{"cold_legacy", false, false},
		{"prewarmed_legacy", false, true},
		{"cold_strict", true, false},
		{"prewarmed_strict", true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dp := state.NewDynamicProperties()
			if tc.strict {
				dp.Set("allow_strict_ecdsa_validation", 1)
			}
			if tc.prewarm {
				blk := types.NewBlockFromPB(basePB)
				engine.PrewarmHeaderSignatureWithMode(blk, tc.strict)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if err := VerifyBlockSignatureOnNetwork(blk, w0, false, dp); err != nil {
						b.Fatal(err)
					}
				}
				return
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				blk := types.NewBlockFromPB(basePB)
				if err := VerifyBlockSignatureOnNetwork(blk, w0, false, dp); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestVerifyHeader_FirstBlockUsesTimestampSchedule(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer := crypto.PubkeyToAddress(&key.PublicKey)
	parent := genesisAt(0)
	chain := &mockChainReader{currentBlock: parent, witnesses: []common.Address{signer, testEngineAddr(1)}}
	if err := VerifyHeader(chain, signedHeaderBlock(t, 1, 3000, parent.Hash(), signer, key)); !errors.Is(err, ErrInvalidWitness) {
		t.Fatalf("unscheduled first witness: %v", err)
	}
	if err := VerifyHeader(chain, signedHeaderBlock(t, 1, 6000, parent.Hash(), signer, key)); err != nil {
		t.Fatalf("scheduled first witness after missed slot: %v", err)
	}
}
