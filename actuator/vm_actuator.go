package actuator

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
)

// multiSigCheckV2Pass evaluates VERSION_4_7_1 against the per-tx context.
// Returns false when DB or DynProps is missing (defensive — unit tests that
// stub a Context without DB will not have the fork stats anyway).
func multiSigCheckV2Pass(ctx *Context) bool {
	return ctx.PassVersion(27)
}

// cpuTimeGuardPass evaluates VERSION_4_8_1_1 (block version 35) against the per-tx
// context — java-tron's MUtil.checkCPUTimeForCreate2 / checkCPUTimeForModExp guard.
func cpuTimeGuardPass(ctx *Context) bool {
	return ctx.PassVersion(35)
}

const contractNameMaxLen = 32
const vmMinTokenID = 1_000_000
const creatorDefaultEnergyLimit = 1000 * 10_000

// TransactionInfo only reads ResMessage while marshaling the receipt. Share
// java-tron's fixed REVERT text instead of allocating identical bytes for
// every reverted smart-contract call; callers must keep it immutable.
var revertRuntimeMessage = []byte("REVERT opcode executed")

var emptyCodeHash = common.Keccak256(nil)

// buildBaseTVMConfig constructs the block-invariant TVMConfig fields (fork
// gates, governance DP booleans, and SR version-quorum predicates). Proposals
// only take effect at maintenance boundaries, so these fields never change
// between transactions of the same block.
func buildBaseTVMConfig(ctx *Context) vm.TVMConfig {
	cfg := vm.NewTVMConfig(ctx.BlockNumber, ctx.DynProps)
	cfg.MultiSigCheckV2 = multiSigCheckV2Pass(ctx)
	cfg.CpuTimeGuard = cpuTimeGuardPass(ctx)
	cfg.StakeV2TimeGuard = ctx.PassVersion4822()
	cfg.StorageAliasCheck = ctx.PassVersion(forks.Version4822(ctx.isNile()) + 1)
	cfg.ShareLegacyStorage = !energyLimitHardForkActive(ctx)
	return cfg
}

func (ctx *Context) buildTVMConfig(forCreate bool) vm.TVMConfig {
	var cfg vm.TVMConfig
	if ctx.BlockTVMConfig != nil && ctx.BlockTVMConfigReady != nil {
		if !*ctx.BlockTVMConfigReady {
			*ctx.BlockTVMConfig = buildBaseTVMConfig(ctx)
			*ctx.BlockTVMConfigReady = true
		}
		cfg = *ctx.BlockTVMConfig
	} else {
		cfg = buildBaseTVMConfig(ctx)
	}
	if forCreate {
		cfg.ValidateDeploymentHashes = cfg.StakeV2TimeGuard
	}
	if isReplayOutOfTime(ctx) {
		// Mirror java-tron VMActuator peer-block verification (minTimeRatio=0.0):
		// run opcode 0 validation/energy checks before triggering CPU timeout so a
		// peer cannot stamp OUT_OF_TIME onto an invalid/zero-energy transaction.
		cfg.Deadline = time.Unix(0, 1)
	} else if !ctx.TrustTransactionRet && ctx.Tracer == nil {
		cfg.Deadline = time.Now().Add(time.Duration(ctx.DynProps.MaxCpuTimeOfOneTx()) * time.Millisecond)
	}
	cfg.Tracer = ctx.Tracer
	cfg.TraceDeadline = ctx.TraceDeadline
	cfg.PrecompileHook = ctx.PrecompileHook
	cfg.CallTraceHook = ctx.CallTraceHook
	cfg.SkipInternalTransactions = ctx.SkipInternalTransactions && ctx.Tracer == nil
	return cfg
}

// VMActuator handles CreateSmartContract (type 30) and TriggerSmartContract (type 31).
type VMActuator struct{}

// Validate checks basic smart contract transaction validity.
func (a *VMActuator) Validate(ctx *Context) error {
	ctx.validatedTriggerOK = false
	ctx.validatedTriggerState = nil
	ctx.validatedTriggerContract = state.ContractRuntimeMetadata{}
	ct := ctx.Tx.ContractType()
	if !ctx.DynProps.AllowCreationOfContracts() {
		return errors.New("vm work is off, need to be opened by the committee")
	}

	switch ct {
	case corepb.Transaction_Contract_CreateSmartContract:
		csc, err := a.getCreateContract(ctx)
		if err != nil {
			return err
		}
		owner, err := checkedAddress(csc.OwnerAddress, "ownerAddress")
		if err != nil {
			return err
		}
		if !ctx.State.AccountExists(owner) {
			return errors.New("owner account does not exist")
		}
		if csc.NewContract == nil {
			return errors.New("new_contract is nil")
		}
		origin, err := checkedAddress(csc.NewContract.OriginAddress, "originAddress")
		if err != nil {
			return err
		}
		if owner != origin {
			return errors.New("ownerAddress is not equals originAddress")
		}
		// The generated Go decoder yields a UTF-8 string. Its byte length
		// matches Java's protobuf getNameBytes() check since 4.8.2.2.
		if len(csc.NewContract.Name) > contractNameMaxLen {
			return errors.New("contractName's length cannot be greater than 32")
		}
		percent := csc.NewContract.ConsumeUserResourcePercent
		if percent < 0 || percent > 100 {
			return errors.New("percent must be >= 0 and <= 100")
		}
		if err := validateVMFeeLimit(ctx); err != nil {
			return err
		}
		if energyLimitHardForkActive(ctx) {
			if csc.NewContract.CallValue < 0 {
				return errors.New("callValue must be >= 0")
			}
			if ctx.DynProps.AllowTvmTransferTrc10() && csc.CallTokenValue < 0 {
				return errors.New("tokenValue must be >= 0")
			}
			if csc.NewContract.OriginEnergyLimit <= 0 {
				return errors.New("The originEnergyLimit must be > 0")
			}
		}
		if err := validateVMTokenValueAndID(ctx, csc.CallTokenValue, csc.TokenId); err != nil {
			return err
		}
		contractAddr := generateContractAddress(ctx.Tx, owner)
		if ctx.State.AccountExists(contractAddr) {
			return fmt.Errorf("trying to create a contract with existing contract address: %s", contractAddr.Hex())
		}
		// Match java-tron VMActuator.create -> MUtil.transfer / transferToken
		// -> VMUtils.validateForSmartContract: enforce self-transfer, post-fee
		// balance, asset existence, and balance guards before TVM execution.
		if csc.NewContract.CallValue > 0 {
			if owner == contractAddr {
				return errors.New("Cannot transfer TRX to yourself.")
			}
			if csc.NewContract.CallValue > ctx.State.GetBalance(owner) {
				return errors.New("balance is not sufficient")
			}
		}
		if ctx.DynProps.AllowTvmTransferTrc10() && csc.CallTokenValue > 0 {
			if owner == contractAddr {
				return errors.New("Cannot transfer asset to yourself.")
			}
			if ctx.DynProps.AllowSameTokenName() && !ctx.State.HasAssetIssue(csc.TokenId) {
				return errors.New("No asset !")
			}
			if ctx.State.GetTRC10Balance(owner, csc.TokenId) < csc.CallTokenValue {
				return errors.New("assetBalance is not sufficient")
			}
		}
		return nil

	case corepb.Transaction_Contract_TriggerSmartContract:
		tsc, err := a.getTriggerContract(ctx)
		if err != nil {
			return err
		}
		owner, err := checkedAddress(tsc.OwnerAddress, "ownerAddress")
		if err != nil {
			return err
		}
		if !ctx.State.AccountExists(owner) {
			return errors.New("owner account does not exist")
		}
		contractAddr, err := checkedAddress(tsc.ContractAddress, "contractAddress")
		if err != nil {
			return err
		}
		contract, ok := ctx.State.ContractRuntime(contractAddr)
		if !ok {
			return errors.New("no contract or not a smart contract")
		}
		if energyLimitHardForkActive(ctx) {
			if tsc.CallValue < 0 {
				return errors.New("callValue must be >= 0")
			}
			if ctx.DynProps.AllowTvmTransferTrc10() && tsc.CallTokenValue < 0 {
				return errors.New("tokenValue must be >= 0")
			}
		}
		if err := validateVMTokenValueAndID(ctx, tsc.CallTokenValue, tsc.TokenId); err != nil {
			return err
		}
		if err := requireTriggerRuntimeCode(ctx.State, contractAddr); err != nil {
			return err
		}
		// Mirror java-tron TransactionTrace.checkIsConstant() (TransactionTrace.java:131-151):
		// before ALLOW_TVM_CONSTANTINOPLE, on-chain TriggerSmartContract calls to ABI
		// methods marked constant/view/pure are rejected with VMIllegalException.
		if ctx.DynProps != nil && !ctx.DynProps.AllowTvmConstantinople() && len(tsc.Data) >= 4 {
			if fullContract := ctx.State.GetContract(contractAddr); fullContract != nil {
				if isContractABIMethodConstant(fullContract.GetAbi(), tsc.Data) {
					return errors.New("cannot call constant method")
				}
			}
		}
		if err := validateVMFeeLimit(ctx); err != nil {
			return err
		}
		// Match java-tron VMActuator.call -> MUtil.transfer / transferToken ->
		// VMUtils.validateForSmartContract: enforce self-transfer, post-fee
		// balance, recipient overflow, and asset existence guards before TVM
		// execution so validation failures reject the tx/block rather than
		// turning into a VM ContractRet.
		if tsc.CallValue > 0 {
			if owner == contractAddr {
				return errors.New("Cannot transfer TRX to yourself.")
			}
			if tsc.CallValue > ctx.State.GetBalance(owner) {
				return errors.New("balance is not sufficient")
			}
			if toBal := ctx.State.GetBalance(contractAddr); tsc.CallValue > math.MaxInt64-toBal {
				return errors.New("long overflow")
			}
		}
		if ctx.DynProps.AllowTvmTransferTrc10() && tsc.CallTokenValue > 0 {
			if owner == contractAddr {
				return errors.New("Cannot transfer asset to yourself.")
			}
			if ctx.DynProps.AllowSameTokenName() && !ctx.State.HasAssetIssue(tsc.TokenId) {
				return errors.New("No asset !")
			}
			if ctx.State.GetTRC10Balance(owner, tsc.TokenId) < tsc.CallTokenValue {
				return errors.New("assetBalance is not sufficient")
			}
			if toAssetBal := ctx.State.GetTRC10Balance(contractAddr, tsc.TokenId); tsc.CallTokenValue > math.MaxInt64-toAssetBal {
				return errors.New("long overflow")
			}
		}
		ctx.validatedTriggerOK = true
		ctx.validatedTriggerState = ctx.State
		ctx.validatedTriggerAddr = contractAddr
		ctx.validatedTriggerJournalMark = ctx.State.JournalMark()
		ctx.validatedTriggerContract = contract
		return nil

	default:
		return errors.New("unsupported contract type for VMActuator")
	}
}

// Execute runs the smart contract creation or call.
func (a *VMActuator) Execute(ctx *Context) (*Result, error) {
	ct := ctx.Tx.ContractType()

	switch {
	case ct == 30:
		return a.executeCreate(ctx)
	case ct == 31:
		return a.executeTrigger(ctx)
	default:
		return nil, errors.New("unsupported contract type for VMActuator")
	}
}

func contractRetFromError(err error) int32 {
	var postRevertTimeout *vm.PostRevertTimeoutError
	switch {
	case errors.Is(err, vm.ErrExecutionReverted), errors.As(err, &postRevertTimeout):
		return 2 // REVERT
	case errors.Is(err, vm.ErrOutOfMemory):
		return 4 // OUT_OF_MEMORY
	case errors.Is(err, vm.ErrPrecompiledContract):
		return 5 // PRECOMPILED_CONTRACT
	case errors.Is(err, vm.ErrAlreadyTimeOut):
		return 11 // OUT_OF_TIME
	case errors.Is(err, vm.ErrTransferFailed), errors.Is(err, vm.ErrTokenTransferFailed), errors.Is(err, vm.ErrEndowmentOutOfRange), errors.Is(err, vm.ErrInvalidTokenIDTransfer):
		return 14 // TRANSFER_FAILED
	case errors.Is(err, vm.ErrInvalidJump):
		return 3 // BAD_JUMP_DESTINATION
	case errors.Is(err, vm.ErrOutOfEnergy):
		return 10 // OUT_OF_ENERGY
	case errors.Is(err, vm.ErrStackUnderflow):
		return 6 // STACK_TOO_SMALL
	case errors.Is(err, vm.ErrStackOverflow):
		return 7 // STACK_TOO_LARGE
	case errors.Is(err, vm.ErrInvalidOpCode):
		return 8 // ILLEGAL_OPERATION
	case errors.Is(err, vm.ErrDepthExceeded):
		return 9 // STACK_OVERFLOW
	case errors.Is(err, vm.ErrJVMStackOverflow):
		return 12 // JVM_STACK_OVER_FLOW
	case errors.Is(err, vm.ErrContractCodeTooLarge), errors.Is(err, vm.ErrInvalidCode):
		return 15 // INVALID_CODE
	default:
		return 13 // UNKNOWN
	}
}

func runtimeMessageFromError(err error) []byte {
	if err == nil {
		return nil
	}
	if err == vm.ErrExecutionReverted {
		return revertRuntimeMessage
	}
	return []byte(err.Error())
}

func expectedContractRet(ctx *Context) (corepb.Transaction_ResultContractResult, bool) {
	if ctx == nil || !ctx.TrustTransactionRet || ctx.Tx == nil || ctx.Tx.Proto() == nil || len(ctx.Tx.Proto().Ret) == 0 {
		return corepb.Transaction_Result_DEFAULT, false
	}
	return ctx.Tx.Proto().Ret[0].GetContractRet(), true
}

func isReplayOutOfTime(ctx *Context) bool {
	ret, ok := expectedContractRet(ctx)
	return ok && ret == corepb.Transaction_Result_OUT_OF_TIME
}

func setReplayOutOfTimeResult(result *Result, energyLimit uint64) {
	result.EnergyUsageTotal = int64(energyLimit)
	result.ContractRet = int32(corepb.Transaction_Result_OUT_OF_TIME)
	result.ContractResult = []byte{}
	result.ContractResultPresent = true
	result.ResMessage = runtimeMessageFromError(vm.ErrAlreadyTimeOut)
}

func configureTVMExecutionContext(evm *vm.TVM, ctx *Context) {
	evm.HeadSlot = ctx.HeadSlot
	evm.HasHeadSlot = ctx.HasHeadSlot
	evm.GenesisHash = ctx.GenesisHash
	evm.TrustTransactionRet = ctx.TrustTransactionRet
	if ret, ok := expectedContractRet(ctx); ok {
		evm.ExpectedContractRet = ret
	}
	evm.SetDB(ctx.DB)
	evm.SetRootTransactionID(ctx.Tx.Hash())
	if !ctx.SkipInternalTransactions || ctx.Tracer != nil {
		evm.SetInternalTransactionArena(ctx.InternalTransactionArena)
	}
	evm.SetExecutionLogArena(ctx.ExecutionLogArena)
	if ctx.State != nil {
		evm.SetBlackholeAddress(ctx.State.BlackholeAddress())
	}
}

// executeCreate runs CreateSmartContract. It populates result.EnergyUsageTotal
// with the full VM energy consumed; the on-chain balance debit and the
// EnergyUsed/EnergyFee/Fee splits are deferred to PayEnergyBill, which the
// state processor calls after Execute returns. This mirrors java-tron's
// VMActuator -> TransactionTrace.pay -> ReceiptCapsule.payEnergyBill flow.
func (a *VMActuator) executeCreate(ctx *Context) (*Result, error) {
	csc, err := a.getCreateContract(ctx)
	if err != nil {
		return nil, err
	}

	owner, err := checkedAddress(csc.OwnerAddress, "ownerAddress")
	if err != nil {
		return nil, err
	}
	callValue := csc.NewContract.CallValue
	bytecode := csc.NewContract.Bytecode
	contractAddr := generateContractAddress(ctx.Tx, owner)

	result := ctx.newResult()
	result.setContractAddress(contractAddr)
	energyLimit := uint64(accountEnergyLimit(ctx, owner, ctx.Tx.FeeLimit(), callValue, result))
	// accountEnergyLimit pre-charged the creator's energy_usage into the
	// VM-visible state; undo it after the VM on every return path (see executeTrigger).
	defer restoreEnergyPreCharges(ctx, result)
	cfg := ctx.buildTVMConfig(true)
	tokenID := int64(0)
	tokenValue := int64(0)
	if cfg.TransferTrc10 {
		tokenID = csc.TokenId
		tokenValue = csc.CallTokenValue
	}
	evm := vm.NewTVM(ctx.State, ctx.DynProps, owner, ctx.BlockNumber, ctx.BlockTime, ctx.Coinbase, 1, cfg)
	defer vm.ReleaseTVM(evm)
	configureTVMExecutionContext(evm, ctx)

	sc := proto.Clone(csc.NewContract).(*contractpb.SmartContract)
	sc.ContractAddress = contractAddr[:]
	if ctx.DynProps.AllowTvmCompatibleEvm() {
		sc.Version = 1
	} else {
		sc.Version = 0
	}

	vmStarted := time.Now()
	ret, createdAddr, energyLeft, vmErr := evm.CreateAtWithTokenAndContract(owner, contractAddr, bytecode, energyLimit, callValue, tokenID, tokenValue, sc)
	result.VMExecutionDuration = time.Since(vmStarted)
	if !createdAddr.IsEmpty() {
		contractAddr = createdAddr
		sc.ContractAddress = contractAddr[:]
	}

	energyUsed := energyLimit - energyLeft

	result.EnergyUsageTotal = int64(energyUsed)
	result.EnergyPenaltyTotal = int64(evm.EnergyPenaltyTotal)
	result.VMRawEnergyUsage = int64(energyUsed)
	if cfg.DynamicEnergy {
		result.VMRawEnergyUsage = int64(evm.RawEnergyUsage())
	}
	result.ContractResult = ret
	result.ContractResultPresent = true
	result.Logs = evm.Logs
	result.InternalTransactions = evm.InternalTransactions

	if vmErr != nil {
		if vm.IsFatalStorageError(vmErr) || vm.IsShieldedBackendUnavailableError(vmErr) || errors.Is(vmErr, vm.ErrTraceTimeout) || errors.Is(vmErr, vm.ErrUnreproducibleJavaHashMapOrder) {
			return nil, vmErr
		}
		if stErr := ctx.State.Error(); stErr != nil {
			return nil, stErr
		}
		result.ContractRet = contractRetFromError(vmErr)
		result.ResMessage = runtimeMessageFromError(vmErr)
		return result, nil
	}
	if stErr := ctx.State.Error(); stErr != nil {
		return nil, stErr
	}

	result.ContractRet = 1 // SUCCESS

	// java-tron RepositoryImpl.commitContractCache creates the dedicated ABI
	// row alongside ContractStore on first commit. Keep the ABI in its own
	// state domain as well as in the compatibility contract metadata payload.
	abi := sc.GetAbi()
	if abi == nil {
		abi = &contractpb.SmartContract_ABI{}
	}
	if err := ctx.State.WriteContractABI(contractAddr, abi); err != nil {
		return nil, fmt.Errorf("write contract ABI: %w", err)
	}

	return result, nil
}

// executeTrigger runs TriggerSmartContract. See executeCreate for the
// energy-bill deferral note.
func (a *VMActuator) executeTrigger(ctx *Context) (*Result, error) {
	tsc, err := a.getTriggerContract(ctx)
	if err != nil {
		return nil, err
	}

	owner, err := checkedAddress(tsc.OwnerAddress, "ownerAddress")
	if err != nil {
		return nil, err
	}
	contractAddr, err := checkedAddress(tsc.ContractAddress, "contractAddress")
	if err != nil {
		return nil, err
	}
	callValue := tsc.CallValue
	data := tsc.Data
	reuseValidated := ctx.validatedTriggerOK &&
		ctx.validatedTriggerState == ctx.State &&
		ctx.validatedTriggerAddr == contractAddr &&
		ctx.validatedTriggerJournalMark == ctx.State.JournalMark()
	validatedContract := ctx.validatedTriggerContract
	// Consume the handoff once so reused standalone Contexts can never observe
	// stale metadata after a commit or journal-length ABA cycle.
	ctx.validatedTriggerOK = false
	ctx.validatedTriggerState = nil
	ctx.validatedTriggerContract = state.ContractRuntimeMetadata{}
	if !reuseValidated {
		if err := requireTriggerRuntimeCode(ctx.State, contractAddr); err != nil {
			return nil, err
		}
	}

	result := ctx.newResult()
	result.setContractAddress(contractAddr)
	var (
		energyLimitVal int64
	)
	if reuseValidated {
		energyLimitVal, err = triggerEnergyLimitWithContract(ctx, owner, validatedContract, ctx.Tx.FeeLimit(), callValue, result)
	} else {
		energyLimitVal, err = triggerEnergyLimit(ctx, owner, contractAddr, ctx.Tx.FeeLimit(), callValue, result)
	}
	if err != nil {
		// java getTotalEnergyLimitWithFixRatio throws ContractValidateException
		// (e.g. origin_energy_limit < 0) before VM.play, which rejects the whole
		// block. Returning the error makes applyTransaction revert and reject the
		// block identically. No pre-charge restore is needed: the reject precedes
		// the origin pre-charge, and applyTransaction reverts the caller pre-charge.
		return nil, err
	}
	energyLimit := uint64(energyLimitVal)
	// triggerEnergyLimit pre-charged the caller/origin energy_usage into the
	// VM-visible state; undo it after the VM (java resetAccountUsage on success,
	// discard on revert) on every return path, before PayEnergyBill settles.
	defer restoreEnergyPreCharges(ctx, result)
	cfg := ctx.buildTVMConfig(false)
	tokenID := int64(0)
	tokenValue := int64(0)
	if cfg.TransferTrc10 {
		tokenID = tsc.TokenId
		tokenValue = tsc.CallTokenValue
	}
	evm := vm.NewTVM(ctx.State, ctx.DynProps, owner, ctx.BlockNumber, ctx.BlockTime, ctx.Coinbase, 1, cfg)
	defer vm.ReleaseTVM(evm)
	configureTVMExecutionContext(evm, ctx)

	var (
		ret        []byte
		energyLeft uint64
		vmErr      error
	)
	vmStarted := time.Now()
	if cfg.TransferTrc10 {
		ret, energyLeft, vmErr = evm.CallToken(owner, contractAddr, data, energyLimit, callValue, tokenID, tokenValue)
	} else {
		ret, energyLeft, vmErr = evm.Call(owner, contractAddr, data, energyLimit, callValue)
	}
	result.VMExecutionDuration = time.Since(vmStarted)

	energyUsed := energyLimit - energyLeft

	result.EnergyUsageTotal = int64(energyUsed)
	result.EnergyPenaltyTotal = int64(evm.EnergyPenaltyTotal)
	result.VMRawEnergyUsage = int64(energyUsed)
	if cfg.DynamicEnergy {
		result.VMRawEnergyUsage = int64(evm.RawEnergyUsage())
	}
	result.ContractResult = ret
	result.ContractResultPresent = true
	result.Logs = evm.Logs
	result.InternalTransactions = evm.InternalTransactions

	if vmErr != nil {
		if vm.IsFatalStorageError(vmErr) || vm.IsShieldedBackendUnavailableError(vmErr) || errors.Is(vmErr, vm.ErrTraceTimeout) || errors.Is(vmErr, vm.ErrUnreproducibleJavaHashMapOrder) {
			return nil, vmErr
		}
		if stErr := ctx.State.Error(); stErr != nil {
			return nil, stErr
		}
		result.ContractRet = contractRetFromError(vmErr)
		result.ResMessage = runtimeMessageFromError(vmErr)
		return result, nil
	}
	if stErr := ctx.State.Error(); stErr != nil {
		return nil, stErr
	}

	result.ContractRet = 1 // SUCCESS
	return result, nil
}

func isContractABIMethodConstant(abi *contractpb.SmartContract_ABI, data []byte) bool {
	if abi == nil || len(abi.Entrys) == 0 || len(data) < 4 {
		return false
	}
	selector := data[:4]
	for _, entry := range abi.Entrys {
		if entry == nil || entry.Type != contractpb.SmartContract_ABI_Entry_Function {
			continue
		}
		var sig strings.Builder
		sig.WriteString(entry.Name)
		sig.WriteByte('(')
		for i, p := range entry.Inputs {
			if i > 0 {
				sig.WriteByte(',')
			}
			if p != nil {
				sig.WriteString(p.Type)
			}
		}
		sig.WriteByte(')')
		sum := common.Keccak256([]byte(sig.String()))
		if bytes.Equal(sum[:4], selector) {
			return entry.Constant ||
				entry.StateMutability == contractpb.SmartContract_ABI_Entry_View ||
				entry.StateMutability == contractpb.SmartContract_ABI_Entry_Pure
		}
	}
	return false
}

func requireTriggerRuntimeCode(st *state.StateDB, contractAddr common.Address) error {
	if st == nil {
		return errors.New("contract runtime code check requires state")
	}
	code, codeHash, err := st.GetCodeReadOnlyStrict(contractAddr)
	if codeHash == (common.Hash{}) || codeHash == emptyCodeHash {
		// Match java-tron VMActuator.java:530-574: when runtime code is empty,
		// program is never constructed and program.getResult() throws NPE,
		// rejecting the transaction/block rather than succeeding as a no-op.
		return fmt.Errorf("contract runtime code is empty for %s", contractAddr.Hex())
	}
	if err != nil {
		return fmt.Errorf("read contract runtime code contract=%s codeHash=%s: %w", contractAddr.Hex(), codeHash.Hex(), err)
	}
	if len(code) == 0 {
		return fmt.Errorf("contract runtime code unavailable contract=%s codeHash=%s; active CodeDomain snapshot or hot state-code row is missing", contractAddr.Hex(), codeHash.Hex())
	}
	return nil
}

func validateVMFeeLimit(ctx *Context) error {
	feeLimit := ctx.Tx.FeeLimit()
	if feeLimit < 0 || feeLimit > ctx.DynProps.MaxFeeLimit() {
		return fmt.Errorf("feeLimit must be >= 0 and <= %d", ctx.DynProps.MaxFeeLimit())
	}
	return nil
}

func validateVMTokenValueAndID(ctx *Context, tokenValue, tokenID int64) error {
	if ctx == nil || ctx.DynProps == nil {
		return nil
	}
	if !ctx.DynProps.AllowTvmTransferTrc10() || !ctx.DynProps.AllowMultiSign() {
		return nil
	}
	if tokenID <= vmMinTokenID && tokenID != 0 {
		return fmt.Errorf("tokenId must be > %d", vmMinTokenID)
	}
	if tokenValue > 0 && tokenID == 0 {
		return fmt.Errorf("invalid arguments with tokenValue = %d, tokenId = %d", tokenValue, tokenID)
	}
	return nil
}

func vmEnergyFee(ctx *Context) int64 {
	if ctx == nil || ctx.DynProps == nil || ctx.DynProps.EnergyFee() <= 0 {
		return 100
	}
	return ctx.DynProps.EnergyFee()
}

func accountEnergyLimit(ctx *Context, account common.Address, feeLimit, callValue int64, result *Result) int64 {
	if energyLimitHardForkActive(ctx) {
		return accountEnergyLimitWithFixRatio(ctx, account, feeLimit, callValue, result)
	}
	return accountEnergyLimitWithFloatRatio(ctx, account, feeLimit, callValue)
}

func accountEnergyLimitWithFixRatio(ctx *Context, account common.Address, feeLimit, callValue int64, result *Result) int64 {
	acct, frozen := accountEnergyResourceView(ctx.State, ctx.DynProps, account)
	if acct == nil {
		return 0
	}
	sunPerEnergy := vmEnergyFee(ctx)
	leftFrozenEnergy := availableAccountEnergyFromView(ctx.State, ctx.DynProps, acct, frozen, account, ctx.ResourceTime())
	// Carry the exact VM-start value into billing. Re-reading after VM execution
	// can observe a different recovery state.
	if result != nil {
		result.CallerEnergyLeft = leftFrozenEnergy
		result.HasCallerEnergyLeft = true
	}
	if callValue < 0 {
		callValue = 0
	}
	energyFromBalance := maxInt64(ctx.State.GetBalance(account)-callValue, 0) / sunPerEnergy
	availableEnergy, ok := checkedAddInt64(leftFrozenEnergy, energyFromBalance)
	if !ok {
		panic(&common.ArithmeticOverflowError{Operation: "availableEnergy addExact"})
	}
	energyFromFeeLimit := feeLimit / sunPerEnergy
	// java getAccountEnergyLimitWithFixRatio pre-charges the caller's energy_usage
	// (by min(leftFrozenEnergy, energyFromFeeLimit)) into the VM-visible state
	// before VM.play, so a contract reading its own energy usage mid-VM sees the
	// charged value. Undone after the VM by restoreEnergyPreCharges. Computed AFTER
	// leftFrozenEnergy/availableEnergy so the returned limit is unaffected.
	preChargeEnergyUsage(ctx, account, minInt64(leftFrozenEnergy, energyFromFeeLimit), result)
	return minInt64(availableEnergy, energyFromFeeLimit)
}

func accountEnergyLimitWithFloatRatio(ctx *Context, account common.Address, feeLimit, callValue int64) int64 {
	acct, totalFrozen := accountEnergyResourceView(ctx.State, ctx.DynProps, account)
	if acct == nil {
		return 0
	}
	sunPerEnergy := vmEnergyFee(ctx)
	leftFrozenEnergy := availableAccountEnergyFromView(ctx.State, ctx.DynProps, acct, totalFrozen, account, ctx.ResourceTime())
	if callValue < 0 {
		callValue = 0
	}
	energyFromBalance := maxInt64(ctx.State.GetBalance(account)-callValue, 0) / sunPerEnergy

	var energyFromFeeLimit int64
	if totalFrozen == 0 {
		energyFromFeeLimit = feeLimit / sunPerEnergy
	} else {
		totalEnergyFromFreeze := calcAccountEnergyLimitFromFrozen(totalFrozen, ctx.DynProps)
		leftBalanceForEnergyFreeze := energyFeeForFrozenBalance(totalFrozen, leftFrozenEnergy, totalEnergyFromFreeze)
		if leftBalanceForEnergyFreeze >= feeLimit {
			energyFromFeeLimit = bigMulDivInt64(totalEnergyFromFreeze, feeLimit, totalFrozen)
		} else {
			energyFromFeeLimit = leftFrozenEnergy + (feeLimit-leftBalanceForEnergyFreeze)/sunPerEnergy
		}
	}
	return minInt64(leftFrozenEnergy+energyFromBalance, energyFromFeeLimit)
}

func triggerEnergyLimit(ctx *Context, caller, contractAddr common.Address, feeLimit, callValue int64, result *Result) (int64, error) {
	contract, ok := ctx.State.ContractRuntime(contractAddr)
	if !ok {
		return accountEnergyLimit(ctx, caller, feeLimit, callValue, result), nil
	}
	return triggerEnergyLimitWithContract(ctx, caller, contract, feeLimit, callValue, result)
}

func triggerEnergyLimitWithContract(ctx *Context, caller common.Address, contract state.ContractRuntimeMetadata, feeLimit, callValue int64, result *Result) (int64, error) {
	origin := contract.OriginAddress
	if origin == (common.Address{}) || origin == caller {
		return accountEnergyLimit(ctx, caller, feeLimit, callValue, result), nil
	}
	if !ctx.State.AccountExists(origin) {
		if ctx.DynProps.AllowTvmConstantinople() {
			return accountEnergyLimitWithFixRatio(ctx, caller, feeLimit, callValue, result), nil
		}
		return 0, errors.New("origin account does not exist")
	}
	if energyLimitHardForkActive(ctx) {
		return totalEnergyLimitWithFixRatioContract(ctx, origin, caller, contract, feeLimit, callValue, result)
	}
	return totalEnergyLimitWithFloatRatioContract(ctx, origin, caller, contract, feeLimit, callValue), nil
}

func totalEnergyLimitWithFixRatio(ctx *Context, origin, caller, contractAddr common.Address, feeLimit, callValue int64, result *Result) (int64, error) {
	callerEnergyLimit := accountEnergyLimitWithFixRatio(ctx, caller, feeLimit, callValue, result)
	if origin == caller {
		return callerEnergyLimit, nil
	}
	contract, ok := ctx.State.ContractRuntime(contractAddr)
	if !ok {
		return callerEnergyLimit, nil
	}
	return totalEnergyLimitWithFixRatioLoaded(ctx, origin, caller, callerEnergyLimit, contract, result)
}

func totalEnergyLimitWithFixRatioContract(ctx *Context, origin, caller common.Address, contract state.ContractRuntimeMetadata, feeLimit, callValue int64, result *Result) (int64, error) {
	callerEnergyLimit := accountEnergyLimitWithFixRatio(ctx, caller, feeLimit, callValue, result)
	if origin == caller {
		return callerEnergyLimit, nil
	}
	return totalEnergyLimitWithFixRatioLoaded(ctx, origin, caller, callerEnergyLimit, contract, result)
}

func totalEnergyLimitWithFixRatioLoaded(ctx *Context, origin, caller common.Address, callerEnergyLimit int64, contract state.ContractRuntimeMetadata, result *Result) (int64, error) {
	userPercent := clampPercent(contract.ConsumeUserResourcePercent)
	originPercent := 100 - userPercent

	// java getTotalEnergyLimitWithFixRatio rejects a stored contract whose
	// origin_energy_limit < 0 here — before the percent branches, for ALL
	// consume_user_resource_percent values — by throwing ContractValidateException
	// (VMActuator.validate -> processTransaction propagates it, rejecting the whole
	// block). A negative limit can reach state only via a pre-energy-limit-fork
	// CreateSmartContract: the `originEnergyLimit > 0` create-time validation is
	// gated behind energyLimitHardForkActive in both impls, and both store the raw
	// proto value. Match java so such a trigger is rejected identically instead of
	// silently proceeding with a negative limit (a latent consensus divergence).
	// 0 maps to creatorDefaultEnergyLimit (positive), so the guard is `< 0`.
	originLimit := contractOriginEnergyLimit(contract.OriginEnergyLimit)
	if originLimit < 0 {
		return 0, errors.New("originEnergyLimit can't be < 0")
	}

	if originPercent <= 0 {
		// consume_user_resource_percent == 100: the origin contributes 0 to the
		// limit, but java getTotalEnergyLimitWithFixRatio STILL runs the
		// allowTvmFreezeV2 origin pre-charge with creatorEnergyLimit == 0 — it
		// recovers the origin's energy_usage to now and refreshes its
		// latestConsumeTime, so a contract reading the origin's own energy usage
		// mid-VM sees the recovered value. (java skips the originEnergyLeft fetch
		// here too, matching this early branch.)
		preChargeEnergyUsage(ctx, origin, 0, result)
		return callerEnergyLimit, nil
	}

	originEnergyLeft := availableAccountEnergyForBill(ctx.State, ctx.DynProps, origin, ctx.ResourceTime())
	// Carry the exact VM-start value into billing for the same reason as the
	// caller value above.
	if result != nil {
		result.OriginEnergyLeft = originEnergyLeft
		result.HasOriginEnergyLeft = true
	}

	var originEnergyLimit int64
	if userPercent <= 0 {
		originEnergyLimit = minInt64(originEnergyLeft, originLimit)
	} else {
		originEnergyLimit = minInt64(
			bigMulDivInt64(callerEnergyLimit, originPercent, userPercent),
			minInt64(originEnergyLeft, originLimit),
		)
	}
	// java getTotalEnergyLimitWithFixRatio pre-charges the origin (creator) by
	// creatorEnergyLimit before VM.play (the caller was already pre-charged inside
	// accountEnergyLimitWithFixRatio above). Undone after the VM.
	preChargeEnergyUsage(ctx, origin, originEnergyLimit, result)
	sum, ok := checkedAddInt64(callerEnergyLimit, originEnergyLimit)
	if !ok {
		return 0, &common.ArithmeticOverflowError{Operation: "totalEnergyLimitWithFixRatio addExact"}
	}
	return sum, nil
}

func totalEnergyLimitWithFloatRatioContract(ctx *Context, origin, caller common.Address, contract state.ContractRuntimeMetadata, feeLimit, callValue int64) int64 {
	callerEnergyLimit := accountEnergyLimitWithFloatRatio(ctx, caller, feeLimit, callValue)
	if origin == caller {
		return callerEnergyLimit
	}
	creatorEnergyLimit := availableAccountEnergyForBill(ctx.State, ctx.DynProps, origin, ctx.ResourceTime())
	userPercent := clampPercent(contract.ConsumeUserResourcePercent)
	originPercent := 100 - userPercent
	if userPercent > 0 && creatorEnergyLimit*userPercent > originPercent*callerEnergyLimit {
		return bigMulDivInt64(callerEnergyLimit, 100, userPercent)
	}
	sum, ok := checkedAddInt64(callerEnergyLimit, creatorEnergyLimit)
	if !ok {
		panic(&common.ArithmeticOverflowError{Operation: "totalEnergyLimitWithFloatRatio addExact"})
	}
	return sum
}

func allFrozenBalanceForEnergy(acct *types.Account) int64 {
	if acct == nil {
		return 0
	}
	frozen := acct.FrozenEnergyAmount()
	frozen += acct.AcquiredDelegatedFrozenEnergy()
	frozen += acct.GetFrozenV2Amount(corepb.ResourceCode_ENERGY)
	frozen += acct.AcquiredDelegatedFrozenV2BalanceForEnergy()
	return frozen
}

func energyFeeForFrozenBalance(energyFrozen, energyUsage, energyTotal int64) int64 {
	if energyTotal <= 0 {
		return 0
	}
	return bigMulDivInt64(energyFrozen, energyUsage, energyTotal)
}

func contractOriginEnergyLimit(originEnergyLimit int64) int64 {
	if originEnergyLimit == 0 {
		return creatorDefaultEnergyLimit
	}
	return originEnergyLimit
}

func clampPercent(percent int64) int64 {
	if percent < 0 {
		return 0
	}
	if percent > 100 {
		return 100
	}
	return percent
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func energyLimitHardForkActive(ctx *Context) bool {
	if ctx == nil || ctx.DynProps == nil {
		return false
	}
	forkBlock := blockNumForEnergyLimit
	if ctx.HasEnergyLimitForkBlockNum {
		forkBlock = ctx.EnergyLimitForkBlockNum
	}
	return ctx.DynProps.LatestBlockHeaderNumber() >= forkBlock
}

func generateContractAddress(tx *types.Transaction, owner common.Address) common.Address {
	txHash := tx.Hash()
	input := make([]byte, 0, len(txHash)+len(owner))
	input = append(input, txHash[:]...)
	input = append(input, owner[:]...)
	hash := common.Keccak256(input)

	var addr common.Address
	addr[0] = owner[0]
	copy(addr[1:], hash[12:])
	return addr
}

func (a *VMActuator) getCreateContract(ctx *Context) (*contractpb.CreateSmartContract, error) {
	if ctx.Tx.Contract() == nil {
		return nil, errors.New("no contract in transaction")
	}
	msg, err := ctx.Tx.DecodedContract()
	if err != nil {
		return nil, errors.New("failed to unmarshal CreateSmartContract")
	}
	csc, ok := msg.(*contractpb.CreateSmartContract)
	if !ok {
		return nil, errors.New("failed to unmarshal CreateSmartContract")
	}
	return csc, nil
}

func (a *VMActuator) getTriggerContract(ctx *Context) (*contractpb.TriggerSmartContract, error) {
	if ctx.Tx.Contract() == nil {
		return nil, errors.New("no contract in transaction")
	}
	msg, err := ctx.Tx.DecodedContract()
	if err != nil {
		return nil, errors.New("failed to unmarshal TriggerSmartContract")
	}
	tsc, ok := msg.(*contractpb.TriggerSmartContract)
	if !ok {
		return nil, errors.New("failed to unmarshal TriggerSmartContract")
	}
	return tsc, nil
}
