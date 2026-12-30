package vm

import (
	"encoding/binary"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// PrecompiledContract is the interface for precompiled contracts.
// Run is called with the TVM context, caller address, input bytes, and available energy.
// Input is read-only and valid only for the duration of Run; returned output must
// not alias input. Returns (output, energyConsumed, error). On ErrOutOfEnergy,
// energyConsumed == energy.
type PrecompiledContract interface {
	Run(tvm *TVM, caller tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error)
}

type precompiledContractWithStatus interface {
	RunWithStatus(tvm *TVM, caller tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error)
}

// PrecompileCallEvent describes a single invocation of a precompiled contract.
// It is delivered to TVMConfig.PrecompileHook when installed by offline
// scanners or diagnostics; leaving PrecompileHook nil adds zero per-opcode
// overhead in the interpreter loop.
type PrecompileCallEvent struct {
	Op          OpCode
	Caller      tcommon.Address
	Target      tcommon.Address
	InputLen    int
	EnergyLimit uint64
	// EnergyUsed is the quoted precompile cost (capped by EnergyLimit).
	// A failed execution can burn the full EnergyLimit in its call frame.
	EnergyUsed uint64
	Success    bool
	Err        error
}

// Mark the frame before any transfer checks that can prevent execution.
func (tvm *TVM) resolveFramePrecompile(addr tcommon.Address, allow bool) PrecompiledContract {
	if !allow {
		return nil
	}
	p := getPrecompile(addr, tvm.cfg, tvm.GenesisHash)
	if p != nil {
		if pt, ok := tvm.cfg.Tracer.(PrecompileTracer); ok {
			pt.MarkPrecompileFrame()
		}
	}
	return p
}

func runPrecompile(tvm *TVM, op OpCode, p PrecompiledContract, caller, target tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	var (
		ret     []byte
		used    uint64
		success bool
		err     error
	)
	if ps, ok := p.(precompiledContractWithStatus); ok {
		ret, used, success, err = ps.RunWithStatus(tvm, caller, input, energy)
	} else {
		ret, used, err = p.Run(tvm, caller, input, energy)
		success = err == nil
	}
	tvm.addRawEnergyUsage(used)
	if hook := tvm.cfg.PrecompileHook; hook != nil {
		hook(PrecompileCallEvent{
			Op:          op,
			Caller:      caller,
			Target:      target,
			InputLen:    len(input),
			EnergyLimit: energy,
			EnergyUsed:  used,
			Success:     success,
			Err:         err,
		})
	}
	return ret, used, success, err
}

// addrFromUint constructs a TRON precompile address from a uint64 discriminant.
//
// TRON uses 21-byte addresses with 0x41 prefix. The CALL opcode converts a
// 256-bit stack value to an address via:
//
//	addr[0]  = 0x41
//	addr[1:] = last 20 bytes of the 256-bit value (big-endian)
//
// So addrFromUint(1) == address 0x41 00…01, which is what Solidity produces
// for address(1) in the TVM.
func addrFromUint(n uint64) tcommon.Address {
	var addr tcommon.Address
	addr[0] = 0x41
	binary.BigEndian.PutUint64(addr[13:21], n)
	return addr
}

// precompileDiscriminant recognizes the canonical address(n) layout used by
// java-tron's precompile registry. Most CALL targets are ordinary contracts;
// rejecting those with two fixed-width loads avoids hashing a 21-byte address
// for every entry in the address switch below.
// PrecompileAddress constructs a canonical TRON precompile address (0x41 00..n).
func PrecompileAddress(n uint64) tcommon.Address {
	return addrFromUint(n)
}

// PrecompileDiscriminant extracts the canonical address(n) discriminant when
// addr has the 0x41 00..00 <uint64> precompile layout.
func PrecompileDiscriminant(addr tcommon.Address) (uint64, bool) {
	return precompileDiscriminant(addr)
}

func precompileDiscriminant(addr tcommon.Address) (uint64, bool) {
	if addr[0] != 0x41 || binary.BigEndian.Uint64(addr[1:9]) != 0 || binary.BigEndian.Uint32(addr[9:13]) != 0 {
		return 0, false
	}
	return binary.BigEndian.Uint64(addr[13:21]), true
}

var (
	// Pre-allocated immutable PrecompiledContract singletons (0 allocs per getPrecompile).
	precompileEcRecover               PrecompiledContract = &ecRecover{}
	precompileSha256Hash              PrecompiledContract = &sha256hash{}
	precompileTronRipemd160           PrecompiledContract = &tronRipemd160{}
	precompileDataCopy                PrecompiledContract = &dataCopy{}
	precompileBatchValidateSign       PrecompiledContract = &batchValidateSign{}
	precompileValidateMultiSign       PrecompiledContract = &validateMultiSign{}
	precompileVerifyMintProof         PrecompiledContract = &verifyMintProof{}
	precompileVerifyTransferProof     PrecompiledContract = &verifyTransferProof{}
	precompileVerifyBurnProof         PrecompiledContract = &verifyBurnProof{}
	precompileShieldedMerkleHash      PrecompiledContract = &shieldedMerkleHash{}
	precompileRewardBalance           PrecompiledContract = &rewardBalance{}
	precompileIsSrCandidate           PrecompiledContract = &isSrCandidate{}
	precompileVoteCount               PrecompiledContract = &voteCount{}
	precompileUsedVoteCount           PrecompiledContract = &usedVoteCount{}
	precompileReceivedVoteCount       PrecompiledContract = &receivedVoteCount{}
	precompileTotalVoteCount          PrecompiledContract = &totalVoteCount{}
	precompileGetChainParameter       PrecompiledContract = &getChainParameter{}
	precompileAvailableUnfreezeV2Size PrecompiledContract = &availableUnfreezeV2Size{}
	precompileUnfreezableBalanceV2    PrecompiledContract = &unfreezableBalanceV2{}
	precompileExpireUnfreezeBalanceV2 PrecompiledContract = &expireUnfreezeBalanceV2{}
	precompileDelegatableResource     PrecompiledContract = &delegatableResource{}
	precompileResourceV2              PrecompiledContract = &resourceV2{}
	precompileCheckUnDelegateResource PrecompiledContract = &checkUnDelegateResource{}
	precompileResourceUsage           PrecompiledContract = &resourceUsage{}
	precompileTotalResource           PrecompiledContract = &totalResource{}
	precompileTotalDelegatedResource  PrecompiledContract = &totalDelegatedResource{}
	precompileTotalAcquiredResource   PrecompiledContract = &totalAcquiredResource{}
	precompileEthRipemd160            PrecompiledContract = &ethRipemd160{}
	precompileBlake2F                 PrecompiledContract = &blake2F{}
	precompileKzgPointEvaluation      PrecompiledContract = &kzgPointEvaluation{}
	precompileP256Verify              PrecompiledContract = &p256Verify{}
	precompileVerifyFnDsa512          PrecompiledContract = &verifyFnDsa512{}
	precompileBatchValidatePQFnDsa512 PrecompiledContract = &batchValidatePQ{scheme: corepb.PQScheme_FN_DSA_512}
	precompileVerifyMlDsa44           PrecompiledContract = &verifyMlDsa44{}
	precompileBatchValidatePQMlDsa44  PrecompiledContract = &batchValidatePQ{scheme: corepb.PQScheme_ML_DSA_44}
	precompileValidateMultiPQSig      PrecompiledContract = &validateMultiPQSig{}

	bigModExpTable = [2][2][2]PrecompiledContract{
		{
			{
				&bigModExp{istanbul: false, osaka: false, cpuTimeGuard: false},
				&bigModExp{istanbul: false, osaka: false, cpuTimeGuard: true},
			},
			{
				&bigModExp{istanbul: false, osaka: true, cpuTimeGuard: false},
				&bigModExp{istanbul: false, osaka: true, cpuTimeGuard: true},
			},
		},
		{
			{
				&bigModExp{istanbul: true, osaka: false, cpuTimeGuard: false},
				&bigModExp{istanbul: true, osaka: false, cpuTimeGuard: true},
			},
			{
				&bigModExp{istanbul: true, osaka: true, cpuTimeGuard: false},
				&bigModExp{istanbul: true, osaka: true, cpuTimeGuard: true},
			},
		},
	}
	bn128AddTable = [2]PrecompiledContract{
		&bn128Add{istanbul: false},
		&bn128Add{istanbul: true},
	}
	bn128MulTable = [2]PrecompiledContract{
		&bn128Mul{istanbul: false},
		&bn128Mul{istanbul: true},
	}
	bn128PairingTable = [2]PrecompiledContract{
		&bn128Pairing{istanbul: false},
		&bn128Pairing{istanbul: true},
	}
)

func boolIndex(b bool) int {
	if b {
		return 1
	}
	return 0
}

// getPrecompile returns the precompiled contract for addr given the current fork
// configuration and chain identity, or nil if addr is not a precompile (or its
// fork gate is inactive).
func getPrecompile(addr tcommon.Address, cfg TVMConfig, genesisHash tcommon.Hash) PrecompiledContract {
	discriminant, ok := precompileDiscriminant(addr)
	if !ok {
		return nil
	}
	switch discriminant {
	// ── Standard TVM precompiles (always active) ─────────────────────────
	case 0x01:
		return precompileEcRecover
	case 0x02:
		return precompileSha256Hash
	case 0x03:
		return precompileTronRipemd160
	case 0x04:
		return precompileDataCopy
	case 0x05:
		return bigModExpTable[boolIndex(cfg.Istanbul)][boolIndex(cfg.Osaka)][boolIndex(cfg.CpuTimeGuard)]
	case 0x06:
		return bn128AddTable[boolIndex(cfg.Istanbul)]
	case 0x07:
		return bn128MulTable[boolIndex(cfg.Istanbul)]
	case 0x08:
		return bn128PairingTable[boolIndex(cfg.Istanbul)]

	// ── TRON signature precompiles (AllowTvmSolidity059) ─────────────────
	case 0x09:
		if cfg.Solidity059 {
			return precompileBatchValidateSign
		}
	case 0x0a:
		if cfg.Solidity059 {
			return precompileValidateMultiSign
		}

	// ── Shielded token precompiles (AllowTvmShieldedToken) ───────────────
	case 0x01000001:
		if cfg.ShieldedToken {
			return precompileVerifyMintProof
		}
	case 0x01000002:
		if cfg.ShieldedToken {
			return precompileVerifyTransferProof
		}
	case 0x01000003:
		if cfg.ShieldedToken {
			return precompileVerifyBurnProof
		}
	case 0x01000004:
		if cfg.ShieldedToken {
			return precompileShieldedMerkleHash
		}

	// ── Voting precompiles (AllowTvmVote) ────────────────────────────────
	case 0x01000005:
		if cfg.Vote {
			return precompileRewardBalance
		}
	case 0x01000006:
		if cfg.Vote {
			return precompileIsSrCandidate
		}
	case 0x01000007:
		if cfg.Vote {
			return precompileVoteCount
		}
	case 0x01000008:
		if cfg.Vote {
			return precompileUsedVoteCount
		}
	case 0x01000009:
		if cfg.Vote {
			return precompileReceivedVoteCount
		}
	case 0x0100000a:
		if cfg.Vote {
			return precompileTotalVoteCount
		}

	// ── StakingV2 precompiles (AllowStakingV2) ───────────────────────────
	case 0x0100000b:
		if cfg.StakingV2 {
			return precompileGetChainParameter
		}
	case 0x0100000c:
		if cfg.StakingV2 {
			return precompileAvailableUnfreezeV2Size
		}
	case 0x0100000d:
		if cfg.StakingV2 {
			return precompileUnfreezableBalanceV2
		}
	case 0x0100000e:
		if cfg.StakingV2 {
			return precompileExpireUnfreezeBalanceV2
		}
	case 0x0100000f:
		if cfg.StakingV2 {
			return precompileDelegatableResource
		}
	case 0x01000010:
		if cfg.StakingV2 {
			return precompileResourceV2
		}
	case 0x01000011:
		if cfg.StakingV2 {
			return precompileCheckUnDelegateResource
		}
	case 0x01000012:
		if cfg.StakingV2 {
			return precompileResourceUsage
		}
	case 0x01000013:
		if cfg.StakingV2 {
			return precompileTotalResource
		}
	case 0x01000014:
		if cfg.StakingV2 {
			return precompileTotalDelegatedResource
		}
	case 0x01000015:
		if cfg.StakingV2 {
			return precompileTotalAcquiredResource
		}

	// ── TVM compatibility precompiles (AllowTvmCompatibleEvm) ────────────
	case 0x020003:
		if cfg.Compatibility {
			return precompileEthRipemd160
		}
	case 0x020009:
		if cfg.Compatibility {
			return precompileBlake2F
		}

	// ── EIP-4844 point-evaluation precompile (AllowTvmBlob) ──────────────
	// TRON remaps Ethereum's address(0x0a) to address(0x02000a), just as the
	// compatibility precompiles above remap 0x03/0x09 into the 0x0200xx range.
	case 0x02000a:
		// This remapping was deployed only on Nile. On mainnet, 0x02000a
		// remains an ordinary account even if allow_tvm_blob is active.
		if cfg.Blob && genesisHash == params.NileGenesisHash {
			return precompileKzgPointEvaluation
		}

	// ── Osaka precompile (AllowTvmOsaka) ─────────────────────────────────
	case 0x0100:
		if cfg.Osaka {
			return precompileP256Verify
		}

	// ── PQ1 precompiles ───────────────────────────────────────────────────
	case 0x02000016:
		if cfg.FnDsa512 {
			return precompileVerifyFnDsa512
		}
	case 0x02000017:
		if cfg.FnDsa512 {
			return precompileBatchValidatePQFnDsa512
		}
	case 0x02000018:
		if cfg.MlDsa44 {
			return precompileVerifyMlDsa44
		}
	case 0x02000019:
		if cfg.MlDsa44 {
			return precompileBatchValidatePQMlDsa44
		}
	case 0x0200001a:
		if cfg.FnDsa512 || cfg.MlDsa44 {
			return precompileValidateMultiPQSig
		}
	}
	return nil
}

// ── Input helpers ─────────────────────────────────────────────────────────────

// getInput returns input[offset:offset+size], zero-padded if the input is shorter.
func getInput(input []byte, offset, size uint64) []byte {
	result := make([]byte, size)
	if offset >= uint64(len(input)) {
		return result
	}
	copy(result, input[offset:])
	return result
}

// int64ToBytes32 encodes an int64 as a 32-byte big-endian word (right-aligned).
func int64ToBytes32(v int64) []byte {
	b := make([]byte, 32)
	binary.BigEndian.PutUint64(b[24:], uint64(v))
	return b
}

// tronAddrFromWord decodes a TRON address from a 32-byte ABI word.
// Solidity encodes an address as the last 20 bytes of a 32-byte word; TRON
// adds the 0x41 prefix to reconstruct the full 21-byte address.
func tronAddrFromWord(word []byte) tcommon.Address {
	var addr tcommon.Address
	addr[0] = 0x41
	if len(word) >= 32 {
		copy(addr[1:], word[12:32])
	} else if len(word) >= 20 {
		copy(addr[1:], word[len(word)-20:])
	}
	return addr
}

// parseWord32 returns input[offset:offset+32], zero-padded if needed.
func parseWord32(input []byte, offset int) []byte {
	return getInput(input, uint64(offset), 32)
}

// parseUint64FromWord reads a uint64 from the last 8 bytes of a 32-byte word at offset.
func parseUint64FromWord(input []byte, offset int) uint64 {
	w := parseWord32(input, offset)
	return binary.BigEndian.Uint64(w[24:])
}

// parseInt64FromWord reads an int64 from a 32-byte word (using uint64 then cast).
func parseInt64FromWord(input []byte, offset int) int64 {
	return int64(parseUint64FromWord(input, offset))
}

// parseLenIntValueSafe mirrors java PrecompiledContracts.parseLen:
// `new DataWord(parseBytes(data, idx, 32)).intValueSafe()`. A length word occupying
// more than 4 bytes (or whose low-32 is negative) saturates to Integer.MAX_VALUE, not
// its truncated low-64 bits — so a huge length no longer slips past a `> bound` guard
// as a small (or zero) value.
func parseLenIntValueSafe(input []byte, offset int) uint64 {
	w := new(uint256.Int).SetBytes(parseWord32(input, offset))
	return uint64(wordToIntValueSafe(w))
}

// parseInt64SafeFromWord mirrors java DataWord.longValueSafe(): a 32-byte word
// whose value does not fit a signed int64 (any of the high 24 bytes set, or the
// low-8 high bit set) saturates to maxInt64 instead of wrapping/truncating.
// TRON's V2 staking/freeze query precompiles decode their numeric scalar params
// (amount, time) this way; the raw parseInt64FromWord would feed a wrapped or
// negative value where java uses Long.MAX_VALUE.
func parseInt64SafeFromWord(input []byte, offset int) int64 {
	const maxInt64 = int64(^uint64(0) >> 1)
	w := parseWord32(input, offset)
	for _, b := range w[:24] {
		if b != 0 {
			return maxInt64
		}
	}
	if v := int64(binary.BigEndian.Uint64(w[24:])); v >= 0 {
		return v
	}
	return maxInt64
}

// javaIntMaxValue mirrors java's Integer.MAX_VALUE, returned by
// DataWord.intValueSafe on overflow.
const javaIntMaxValue = 2147483647

// wordCount mirrors DataWord.parseArray: words.length = data.length / WORD_SIZE
// (truncating any trailing partial word).
func wordCount(input []byte) int {
	return len(input) / tronPrecompileWordSize
}

// wordIntValueSafe reads the word at word index wordIdx of input and returns its
// value with java DataWord.intValueSafe semantics: if any byte above the low 4
// is non-zero, or the low-4-byte signed int is negative (>= 2^31), it saturates
// to Integer.MAX_VALUE. ok is false when wordIdx is out of the truncated word
// array (mirroring DataWord.parseArray's AIOOBE on words[wordIdx]).
func wordIntValueSafe(input []byte, wordIdx int) (value int, ok bool) {
	if wordIdx < 0 || wordIdx >= wordCount(input) {
		return 0, false
	}
	start := wordIdx * tronPrecompileWordSize
	w := input[start : start+tronPrecompileWordSize]
	// bytesOccupied > 4  ⇔  any non-zero byte in w[0:28].
	for i := 0; i < tronPrecompileWordSize-4; i++ {
		if w[i] != 0 {
			return javaIntMaxValue, true
		}
	}
	// low 4 bytes as a signed 32-bit int (java intValue keeps the low 32 bits).
	v := int32(uint32(w[28])<<24 | uint32(w[29])<<16 | uint32(w[30])<<8 | uint32(w[31]))
	if v < 0 {
		return javaIntMaxValue, true
	}
	return int(v), true
}
