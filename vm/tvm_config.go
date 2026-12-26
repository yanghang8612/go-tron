package vm

import (
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
)

// TraceBlockOverrides carries optional debug_traceCall block-context overrides
// for opcodes that normally return TRON constants or chain-DB lookups
// (DIFFICULTY/PREVRANDAO, GASLIMIT, BLOCKHASH). Canonical block execution
// always leaves TVMConfig.TraceBlockOverrides nil.
type TraceBlockOverrides struct {
	Difficulty  *tcommon.Hash
	GasLimit    *uint64
	BlockHashes map[uint64]tcommon.Hash
}

// TVMConfig holds per-transaction fork flags for the TVM interpreter.
// Computed once in VMActuator before constructing the TVM.
type TVMConfig struct {
	TransferTrc10        bool // allow_tvm_transfer_trc10
	Constantinople       bool // allow_tvm_constantinople: CREATE2, EXTCODEHASH, SHL/SHR/SAR
	Solidity059          bool // allow_tvm_solidity059
	Istanbul             bool // allow_tvm_istanbul: CHAINID, SELFBALANCE
	Freeze               bool // allow_tvm_freeze: TRON freeze precompiles
	ShieldedToken        bool // allow_tvm_shielded_token
	Vote                 bool // allow_tvm_vote
	StakingV2            bool // support_unfreeze_delay: FreezeV2/DelegateV2 TVM ops/precompiles
	London               bool // allow_tvm_london: BASEFEE
	Compatibility        bool // allow_tvm_compatibility
	DynamicEnergy        bool // allow_dynamic_energy
	EnergyAdjustment     bool // allow_energy_adjustment
	Shanghai             bool // allow_tvm_shanghai: PUSH0
	Blob                 bool // allow_tvm_blob
	Cancun               bool // allow_tvm_cancun: TLOAD, TSTORE, MCOPY
	SelfdestructRestrict bool // allow_tvm_selfdestruct_restriction
	Prague               bool // allow_tvm_prague
	Osaka                bool // allow_tvm_osaka: CLZ, P256VERIFY
	FnDsa512             bool // allow_fn_dsa_512: PQ signatures/precompiles
	MlDsa44              bool // allow_ml_dsa_44: PQ signatures/precompiles
	// HigherLimitForMaxCpuTimeOfOneTx mirrors java-tron proposal #65
	// (`allow_higher_limit_for_max_cpu_time_of_one_tx`). When active,
	// java-tron's `OperationRegistry.adjustMemOperations` rebases
	// MLOAD/MSTORE/MSTORE8 from the default `0 + memDelta` to
	// `SPECIAL_TIER (1) + memDelta` (see EnergyCost.java:170-196).
	HigherLimitForMaxCpuTimeOfOneTx bool
	MultiSign                       bool // allow_multi_sign
	OptimizedReturnValueOfChainId   bool // allow_optimized_return_value_of_chain_id
	// NewResourceModelPower mirrors java-tron's joint check
	// `supportUnfreezeDelay() && supportAllowNewResourceModel()` used in the
	// TotalVoteCount precompile to select getAllTronPower() vs getTronPower().
	NewResourceModelPower bool
	// MultiSigCheckV2 is true once VERSION_4_7_1 SR vote passed. Currently
	// consumed only by the 0x0a ValidateMultiSign precompile to switch its
	// duplicate-signer behaviour: pre-fork it silently skipped exact-byte
	// signature duplicates from the same address; post-fork it must report
	// failure (java-tron MUtil.checkCPUTime → OutOfTimeException). This is NOT derived from an
	// AllowFlag — VERSION_4_7_1 is a pure SR-version vote, no DP key — so
	// it cannot be set by `NewTVMConfig`; the caller wires it from the rooted
	// fork-vote store for the current execution state.
	MultiSigCheckV2 bool
	// CpuTimeGuard is true once VERSION_4_8_1_1 (block version 35) SR vote passed.
	// java-tron's MUtil.checkCPUTimeForCreate2 / checkCPUTimeForModExp throw
	// OutOfTimeException under this fork: a CREATE2 at MAX_DEPTH and the degenerate
	// ModExp input (baseLen==0 && modLen==0 && expLen>1024) abort the tx. Like
	// MultiSigCheckV2 this is a pure SR-version vote (no DP key / AllowFlag), so it
	// is caller-wired from the rooted fork-vote store, not by NewTVMConfig.
	CpuTimeGuard bool

	// StakeV2TimeGuard enables the 4.8.2.2 native Stake V2 and SELFDESTRUCT
	// checks. The caller loads it from the rooted SR fork votes.
	StakeV2TimeGuard bool
	// These gates are sourced from the software fork votes.
	ShareLegacyStorage       bool // before the historical energy-limit fork
	StorageAliasCheck        bool // 4.8.2.3, protects the legacy row key format
	ValidateDeploymentHashes bool // 4.8.2.2, protects top-level code deposit

	OptimizeStorage           bool // proposal 99 or 102
	ProtectLegacyStorageReads bool // proposal 102, defers legacy migration to writes
	StrictEcdsaValidation     bool // proposal 100, strict ECDSA checks in precompiles
	TvmVotePowerOptimization  bool // proposal 103 (TIP-944), TVM vote power state optimization
	TvmResourceOptimization   bool // proposal 104 (TIP-945 + #7105), TVM resource & failure optimization

	// Deadline is shared by all frames of one node-local execution. The zero
	// time disables wall-clock checks for signed replay and debug tracing.
	Deadline time.Time
	// IsConstantCall mirrors java-tron ProgramInvoke.isStaticCall / constant
	// execution (used by 0x09 BatchValidateSign to run inline without the
	// worker-pool timeout branch).
	IsConstantCall bool

	// Tracer, when non-nil, receives the EIP-3155 hook stream during execution
	// (per-opcode CaptureState plus frame CaptureStart/Enter/Exit/End). It is
	// left nil by NewTVMConfig — only the debug_trace* backends and the
	// GTRON_TVM_TRACE diagnostic path install one — so production execution
	// pays a single nil check per opcode.
	Tracer Tracer

	// TraceDeadline, when non-zero alongside a non-nil Tracer or IsConstantCall,
	// aborts read-only RPC/traced execution with ErrTraceTimeout once wall-clock
	// time passes this instant. Never set on canonical block execution.
	TraceDeadline time.Time

	// CancelCh, when non-nil on read-only RPC/traced simulations, is polled
	// periodically by the interpreter to abort promptly with ErrTraceTimeout on
	// client disconnect, HTTP/gRPC deadline expiry, or node shutdown.
	CancelCh <-chan struct{}

	// TraceBlockOverrides, when non-nil alongside a non-nil Tracer, overrides
	// DIFFICULTY/PREVRANDAO, GASLIMIT, and BLOCKHASH during read-only
	// debug_traceCall simulations. Never set on canonical block execution.
	TraceBlockOverrides *TraceBlockOverrides

	// PrecompileHook, when non-nil, is invoked after each precompiled contract
	// execution (including inside reverted subframes/transactions). Unlike
	// Tracer, it leaves the interpreter on its untraced fast loop with zero
	// per-opcode overhead.
	PrecompileHook func(PrecompileCallEvent)

	// CallTraceHook, when non-nil, receives lightweight call-frame,
	// self-destruct, and TRON native-opcode address events without enabling
	// per-opcode EIP-3155 tracing or leaving the untraced fast interpreter loop.
	CallTraceHook func(CallTraceEvent)

	// SkipInternalTransactions elides InternalTransaction protobuf allocation
	// and identity Keccak hashing when node-local persistence (saveInternalTx)
	// and tracing/shadow audits are disabled. Consensus-affecting tvm.Nonce
	// increments remain completely untouched.
	SkipInternalTransactions bool
}

// NewTVMConfig builds a TVMConfig from the current DynamicProperties and block number.
func NewTVMConfig(blockNum uint64, dp *state.DynamicProperties) TVMConfig {
	isActive := func(flag forks.AllowFlag) bool {
		return forks.IsActive(flag, blockNum, dp)
	}
	higherLimit := false
	unfreezeDelay := false
	if dp != nil {
		higherLimit = dp.AllowHigherLimitForMaxCpuTimeOfOneTx()
		unfreezeDelay = dp.UnfreezeDelayDays() > 0
	}
	return TVMConfig{
		TransferTrc10:        isActive(forks.AllowTvmTransferTrc10),
		Constantinople:       isActive(forks.AllowTvmConstantinople),
		Solidity059:          isActive(forks.AllowTvmSolidity059),
		Istanbul:             isActive(forks.AllowTvmIstanbul),
		Freeze:               isActive(forks.AllowTvmFreeze),
		ShieldedToken:        isActive(forks.AllowTvmShieldedToken),
		Vote:                 isActive(forks.AllowTvmVote),
		StakingV2:            unfreezeDelay,
		London:               isActive(forks.AllowTvmLondon),
		Compatibility:        isActive(forks.AllowTvmCompatibleEvm),
		DynamicEnergy:        isActive(forks.AllowDynamicEnergy),
		EnergyAdjustment:     isActive(forks.AllowEnergyAdjustment),
		Shanghai:             isActive(forks.AllowTvmShanghai),
		Blob:                 isActive(forks.AllowTvmBlob),
		Cancun:               isActive(forks.AllowTvmCancun),
		SelfdestructRestrict: isActive(forks.AllowTvmSelfdestructRestriction),
		Prague:               isActive(forks.AllowTvmPrague),
		Osaka:                isActive(forks.AllowTvmOsaka),
		FnDsa512:             dp != nil && dp.AllowFnDsa512(),
		MlDsa44:              dp != nil && dp.AllowMlDsa44(),
		// AllowHigherLimitForMaxCpuTimeOfOneTx is read directly off DP.
		// It is governed by proposal #65 but does not have an `AllowFlag`
		// entry — only the VM consumes it, and the gating is on the DP
		// boolean rather than on a fork-controller version vote.
		HigherLimitForMaxCpuTimeOfOneTx: higherLimit,
		MultiSign:                       isActive(forks.AllowMultiSign),
		OptimizedReturnValueOfChainId:   dp != nil && dp.AllowOptimizedReturnValueOfChainId(),
		NewResourceModelPower:           isActive(forks.AllowNewResourceModel) && unfreezeDelay,

		OptimizeStorage:           dp != nil && (dp.AllowOptimizeTvmStorage() || dp.AllowOptimizeTvmStorageKey()),
		ProtectLegacyStorageReads: dp != nil && dp.AllowOptimizeTvmStorageKey(),
		StrictEcdsaValidation:     dp != nil && dp.AllowStrictEcdsaValidation(),
		TvmVotePowerOptimization:  dp != nil && dp.AllowTvmVotePowerOptimization(),
		TvmResourceOptimization:   dp != nil && dp.AllowTvmResourceOptimization(),
	}
}
