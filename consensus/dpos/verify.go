package dpos

import (
	"crypto/sha256"
	"errors"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

var (
	ErrInvalidBlockNumber = errors.New("invalid block number")
	ErrInvalidParentHash  = errors.New("parent hash mismatch")
	ErrInvalidTimestamp   = errors.New("invalid timestamp")
	ErrInvalidWitness     = errors.New("not the scheduled witness")
	ErrInvalidSignature   = errors.New("invalid block signature")
)

// witnessSignerResolver is the optional capability a ChainReader exposes to
// resolve a witness's authorized block-signing address from the parent state —
// java-tron AccountCapsule.getWitnessPermissionAddress: the first key of the
// account's witness permission, or the witness address itself when no witness
// permission is set. VerifyHeaderWithDynProps consults it only when
// AllowMultiSign is active. A reader that does not implement it makes block
// validation fall back to comparing the recovered signer against
// block.witness_address, which is correct for every witness that has not
// delegated block signing via a custom witness permission.
type witnessSignerResolver interface {
	WitnessPermissionSigner(witnessAddr common.Address) common.Address
}

// VerifyHeader is the back-compat entry point that loads dp via
// chain.DynProps() (which reads through the buffer overlay). Hot-path callers
// inside applyBlock should call VerifyHeaderWithDynProps directly with a dp
// they have already loaded to avoid a redundant LoadDynamicProperties pass.
func VerifyHeader(chain consensus.ChainReader, block *types.Block) error {
	return VerifyHeaderWithDynProps(chain, block, chain.DynProps())
}

// VerifyHeaderWithDynProps verifies a block header against the supplied
// dynamic-properties snapshot. The caller owns the load — applyBlock reads dp
// from the buffer overlay once and threads it here, removing the duplicate
// LoadDynamicProperties that the chain.DynProps() fallback in VerifyHeader
// would otherwise perform.
func VerifyHeaderWithDynProps(chain consensus.ChainReader, block *types.Block, dp *state.DynamicProperties) error {
	parent := chain.CurrentBlock()
	if parent == nil {
		return errors.New("parent block not found")
	}
	if block.Number() != parent.Number()+1 {
		return ErrInvalidBlockNumber
	}
	if block.Proto() == nil || block.Proto().BlockHeader == nil || block.Proto().BlockHeader.RawData == nil {
		return ErrInvalidParentHash
	}
	rawHeader := block.Proto().BlockHeader.RawData
	if len(rawHeader.ParentHash) != common.HashLength {
		return ErrInvalidParentHash
	}
	if block.ParentHash() != parent.Hash() {
		return ErrInvalidParentHash
	}
	genesisTime := chain.GenesisTimestamp()
	// [java DposService.validBlock:126-131 — Check B, UNGATED] the block's
	// absolute slot must be strictly after the parent's. java computes
	// bSlot = getAbSlot(blockTs), hSlot = getAbSlot(parentTs) where
	// getAbSlot(t) = (t - genesis) / interval, and rejects bSlot <= hSlot.
	// This subsumes a plain blockTime <= parentTime monotonicity guard AND
	// additionally rejects a mod-3000-misaligned block that lands in the
	// parent's abs-slot (only reachable pre-#88, when misaligned timestamps
	// pass Check A). The earlier raw-timestamp compare missed that same-slot
	// case — a misaligned block with blockTime > parentTime but the same
	// abs-slot was accepted here while java rejected it, a latent fork vector.
	if AbsoluteSlot(block.Timestamp(), genesisTime) <= AbsoluteSlot(parent.Timestamp(), genesisTime) {
		return ErrInvalidTimestamp
	}
	// mod-3000 alignment + slot==0 rejection were unconditional in early
	// gtron but java-tron gates both on proposal #88 (`DposService.java:120,
	// 134`). Pre-#88, java accepts misaligned timestamps and slot-0 blocks;
	// gtron must do the same for replay parity. In practice real producers
	// only mint aligned slots, so the loosening is theoretical.
	//
	// NOTE: java's validBlock additionally returns true immediately when the
	// parent is genesis (number 0), skipping Checks A–D for block 1. gtron
	// deliberately does NOT replicate that bypass: it runs the full check set
	// for block 1 too. This is stricter than java but safe — the canonical
	// block 1 is always well-formed (aligned, scheduled witness, valid sig) so
	// it passes both, and gtron rejects only malformed block-1s that never
	// appear on the real chain. Matching java's bypass would weaken block-1
	// validation (e.g. drop the witness-schedule check that
	// TestInsertBlock_RejectsUnscheduledWitness pins) for zero real-world
	// parity benefit. Tracked as V-1 in docs/dev/cross-impl-audit-2026-05-19.md.
	isMaintenance := dp.StateFlag() == 1
	skipSlots := dp.MaintenanceSkipSlots()
	var slot int64
	if parent.Number() == 0 {
		// Mirror java-tron DposSlot.getTime(1) when latestBlockHeaderNumber == 0:
		// firstSlotTime = genesisTime + interval, ignoring isMaintenance.
		slot = SlotForTime(block.Timestamp(), genesisTime, genesisTime, false, skipSlots)
	} else {
		slot = SlotForTime(block.Timestamp(), parent.Timestamp(), genesisTime, isMaintenance, skipSlots)
	}
	if dp.ConsensusLogicOptimization() {
		if block.Timestamp()%int64(params.BlockProducedInterval) != 0 {
			return ErrInvalidTimestamp
		}
		if slot == 0 {
			return ErrInvalidTimestamp
		}
	}

	// java-tron's Manager.pushBlock → BlockCapsule.validateSignature compares
	// the recovered signer to the witness account's authorized block-signing
	// address (not the schedule). With AllowMultiSign off — and for every SR
	// that has not delegated block signing — that address is
	// BlockHeader.raw.witness_address. Without this comparison, a producer with
	// a leaked SR key could mint a block with the SR's address as the
	// schedule-side witness while stamping a different attacker-controlled
	// address into block.witness_address — applyBlock's downstream calls
	// (payBlockReward, updateSolidifiedBlock, flipWitnessIsJobs) all key off
	// block.WitnessAddress(), so the reward and is_jobs flip would route to the
	// attacker.
	//
	// When AllowMultiSign is active, java compares instead to
	// accountStore.get(witness_address).getWitnessPermissionAddress() — the
	// first key of the witness permission, which an SR may set to a separate
	// block-signing key (Nile 45,490,765: 417d6fd4 delegated signing to
	// 415624c1). The chain reader resolves that key from the parent state; a
	// reader that cannot (no witnessSignerResolver) falls back to
	// witness_address, which is correct for every non-delegating witness.
	expectedSigner := block.WitnessAddress()
	if dp.AllowMultiSign() {
		if r, ok := chain.(witnessSignerResolver); ok {
			expectedSigner = r.WitnessPermissionSigner(block.WitnessAddress())
		}
	}

	nilePQ1Active := false
	if r, ok := chain.(interface{ IsNilePQ1Active() bool }); ok {
		nilePQ1Active = r.IsNilePQ1Active()
	}
	if err := VerifyBlockSignatureOnNetwork(block, expectedSigner, nilePQ1Active, dp); err != nil {
		return err
	}

	// Schedule slot for this block. Matches java-tron DposService.validBlock:
	//   slot = dposSlot.getSlot(timestamp)
	//   scheduled = dposSlot.getScheduledWitness(slot)
	//             = activeWitnesses[(getAbSlot(parent.timestamp) + slot) % N]
	// Computing through SlotForTime + GetScheduledWitness preserves exact parity
	// with java-tron both normally (where slot >= 1) and pre-#88 when a block
	// falls inside the maintenance skip window (slot == 0, where java indexes
	// parentAbsSlot + 0 rather than blockAbsSlot - skipSlots).
	witnesses := chain.ActiveWitnesses()
	if len(witnesses) == 0 {
		log.Warn("DPoS scheduled witness check failed: no active witnesses",
			"number", block.Number(), "slot", slot, "stateFlag", dp.StateFlag(),
			"parent", parent.Number(), "parentTs", parent.Timestamp(), "blockTs", block.Timestamp())
		return ErrInvalidWitness
	}
	scheduled := GetScheduledWitness(slot, parent.Timestamp(), genesisTime, witnesses, isMaintenance, skipSlots)
	if scheduled == (common.Address{}) {
		log.Warn("DPoS scheduled witness index out of range",
			"number", block.Number(), "slot", slot, "activeWitnesses", len(witnesses),
			"stateFlag", dp.StateFlag(), "parent", parent.Number(), "parentTs", parent.Timestamp(), "blockTs", block.Timestamp())
		return ErrInvalidWitness
	}
	// Match java-tron DposService.validBlock: compare the schedule against
	// block.witness_address. The schedule is keyed on SR addresses, so this
	// uses block.witness_address directly (not the recovered signer, which may
	// be a delegated witness-permission key under AllowMultiSign). It yields the
	// more intuitive ErrInvalidWitness when an SR mints in a slot that doesn't
	// belong to it.
	if len(rawHeader.WitnessAddress) != common.AddressLength || scheduled != block.WitnessAddress() {
		log.Warn("DPoS scheduled witness mismatch",
			"number", block.Number(), "slot", slot, "activeWitnesses", len(witnesses),
			"scheduled", scheduled, "actual", block.WitnessAddress(),
			"stateFlag", dp.StateFlag(), "parent", parent.Number(), "parentTs", parent.Timestamp(), "blockTs", block.Timestamp())
		return ErrInvalidWitness
	}
	return nil
}

// VerifyBlockSignature verifies a block header's cryptographic signature
// (legacy ECDSA or PQ when enabled) against expectedSigner. Matches java-tron
// BlockCapsule.validateSignature.
func VerifyBlockSignature(block *types.Block, expectedSigner common.Address, dp *state.DynamicProperties) error {
	return VerifyBlockSignatureOnNetwork(block, expectedSigner, false, dp)
}

// VerifyBlockSignatureOnNetwork extends VerifyBlockSignature with Nile PQ1 wire
// schema awareness: once Nile VERSION_4_8_2_PQ1 (wire version 37) has activated,
// BlockHeader.pq_auth_sig is a recognized field, so hybrid ECDSA + pq_auth_sig
// headers and disabled-scheme PQ headers are rejected even when AllowPQSignatures() is false.
func VerifyBlockSignatureOnNetwork(block *types.Block, expectedSigner common.Address, nilePQ1Active bool, dp *state.DynamicProperties) error {
	if block == nil || block.Proto() == nil || block.Proto().GetBlockHeader() == nil || block.Proto().GetBlockHeader().GetRawData() == nil {
		return ErrInvalidSignature
	}
	// PQ1 makes the legacy witness_signature and pq_auth_sig mutually
	// exclusive. A PQ signature is accepted only after its scheme's proposal
	// has become effective; the public key is also bound to the witness
	// permission address before its signature is verified over the same
	// SHA256(BlockHeader.raw) digest used by legacy ECDSA.
	header := block.Proto().GetBlockHeader()
	hasLegacy := len(header.GetWitnessSignature()) != 0
	// Before PQ1 wire schema activation (or on Mainnet where tag 3 is unknown),
	// ignore unknown field data so an empty historical tag cannot turn a valid
	// ECDSA header into a hybrid one. Once Nile PQ1 activates, pq_auth_sig is a
	// known schema field and hybrid headers are rejected unconditionally.
	hasPQ := (nilePQ1Active || (dp != nil && dp.AllowPQSignatures())) && header.GetPqAuthSig() != nil
	if hasLegacy == hasPQ {
		return ErrInvalidSignature
	}
	if hasPQ {
		auth := header.GetPqAuthSig()
		if dp == nil || !pqSchemeAllowed(auth.GetScheme(), dp) {
			return ErrInvalidSignature
		}
		data, err := proto.Marshal(header.GetRawData())
		if err != nil {
			return ErrInvalidSignature
		}
		digest := sha256.Sum256(data)
		if err := pq.Validate(auth, expectedSigner, digest[:]); err != nil {
			return ErrInvalidSignature
		}
		return nil
	}
	strict := dp != nil && dp.AllowStrictEcdsaValidation()
	if strict {
		sigLen := len(block.WitnessSignature())
		if sigLen < 65 || sigLen > 68 {
			return ErrInvalidSignature
		}
	}
	// Recover through the block's memo so a parallel pre-verification pass
	// can move ECDSA recovery off the serial critical path. On a cache miss
	// this computes inline via recoverWitnessWithMode — identical result either way.
	witness, err := block.CachedRecoveredWitnessMode(strict, func(b *types.Block) (common.Address, error) {
		return recoverWitnessWithMode(b, strict)
	})
	if err != nil || witness != expectedSigner {
		return ErrInvalidSignature
	}
	return nil
}

func pqSchemeAllowed(scheme corepb.PQScheme, dp *state.DynamicProperties) bool {
	switch scheme {
	case corepb.PQScheme_FN_DSA_512:
		return dp.AllowFnDsa512()
	case corepb.PQScheme_ML_DSA_44:
		return dp.AllowMlDsa44()
	default:
		return false
	}
}

func recoverWitness(block *types.Block) (common.Address, error) {
	return recoverWitnessWithMode(block, false)
}

func recoverWitnessWithMode(block *types.Block, strict bool) (common.Address, error) {
	if block == nil || block.Proto() == nil || block.Proto().GetBlockHeader() == nil || block.Proto().GetBlockHeader().GetRawData() == nil {
		return common.Address{}, ErrInvalidSignature
	}
	if strict {
		sigLen := len(block.WitnessSignature())
		if sigLen < 65 || sigLen > 68 {
			return common.Address{}, ErrInvalidSignature
		}
	}
	// Normalize java-tron signatures (v=0/1, v=27/28, v=31..34, trailing bytes
	// past 65) and recover under the active ECDSA mode (legacy vs Proposal 100
	// strict), matching BlockCapsule.validateSignature.
	recoverySig, err := types.SignatureForRecovery(block.WitnessSignature())
	if err != nil {
		return common.Address{}, ErrInvalidSignature
	}
	headerRaw := block.Proto().BlockHeader.RawData
	data, err := proto.Marshal(headerRaw)
	if err != nil {
		return common.Address{}, err
	}
	hash := sha256.Sum256(data)

	if strict {
		addr, err := crypto.SigToAddressStrictJava(hash[:], recoverySig)
		if err != nil {
			return common.Address{}, err
		}
		return addr, nil
	}
	addr, err := crypto.SigToAddressJavaCompat(hash[:], recoverySig)
	if err != nil {
		return common.Address{}, err
	}
	return addr, nil
}
