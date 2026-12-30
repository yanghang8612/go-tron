package vm

import (
	"errors"
	"fmt"

	"github.com/tronprotocol/go-tron/core/zksnark"
)

type cpuTimeoutError string

func (e cpuTimeoutError) Error() string { return string(e) }
func (e cpuTimeoutError) Unwrap() error { return ErrAlreadyTimeOut }

// PostRevertTimeoutError records a top-level REVERT followed by a TX_LAST_OP
// CPU timeout before Proposal 104 (ALLOW_TVM_RESOURCE_OPTIMIZATION). Java's
// VMActuator spends all energy and sets the timeout message, while RuntimeImpl
// still classifies ContractRet as REVERT until Proposal 104 prioritizes
// OutOfTimeException over REVERT (#7105).
type PostRevertTimeoutError struct {
	Msg string
}

func (e *PostRevertTimeoutError) Error() string { return e.Msg }

// postTerminalOutOfTimeError records a top-level RETURN/REVERT followed by a
// TX_LAST_OP CPU timeout after Proposal 104 (ALLOW_TVM_RESOURCE_OPTIMIZATION).
// It unwraps to ErrAlreadyTimeOut (mapping ContractRet to OUT_OF_TIME) while
// signalling Depth==0 entry frames to retain HReturn in TransactionInfo
// (matching java-tron VMActuator.java:279-327).
type postTerminalOutOfTimeError struct {
	Msg string
}

func (e *postTerminalOutOfTimeError) Error() string { return e.Msg }
func (e *postTerminalOutOfTimeError) Unwrap() error { return ErrAlreadyTimeOut }

const (
	errFreezeV2AfterSelfDestructTimeout = cpuTimeoutError("CPU timeout for FreezeBalanceV2 after SELFDESTRUCT")
	errSelfDestructedBeneficiaryTimeout = cpuTimeoutError("CPU timeout for SELFDESTRUCT with selfdestructed beneficiary")
	errInvalidDelegatedV2BalanceTimeout = cpuTimeoutError("CPU timeout for invalid delegated V2 balance")
)

type precompileJVMOOMError struct{}

func (precompileJVMOOMError) Error() string { return "Unknown Throwable" }
func (precompileJVMOOMError) Unwrap() error { return ErrPrecompileUnknown }

var (
	ErrOutOfEnergy           = errors.New("out of energy")
	ErrStackOverflow         = errors.New("stack overflow")
	ErrStackUnderflow        = errors.New("stack underflow")
	ErrInvalidJump           = errors.New("invalid jump destination")
	ErrWriteProtection       = errors.New("Attempt to call a state modifying opcode inside STATICCALL")
	ErrReturnDataOutOfBounds = errors.New("return data out of bounds")
	ErrDepthExceeded         = errors.New("max call depth exceeded")
	ErrInsufficientBalance   = errors.New("insufficient balance for transfer")
	ErrContractAlreadyExists = errors.New("contract already exists")
	ErrContractCodeTooLarge  = errors.New("max code size exceeded")
	ErrInvalidCode           = errors.New("invalid code: must not begin with 0xef")
	ErrInvalidOpCode         = errors.New("opcode not available in current fork")
	ErrExecutionReverted     = errors.New("execution reverted")
	ErrAlreadyTimeOut        = errors.New("Already Time Out")
	// ErrTraceTimeout is returned exclusively by the traced interpreter loop
	// when a caller-configured RPC trace deadline expires. It is never raised
	// during consensus execution.
	ErrTraceTimeout        = errors.New("execution aborted (timeout)")
	ErrOutOfMemory         = errors.New("out of memory")
	ErrJVMStackOverflow    = errors.New("StackOverflowError:  exceed default JVM stack size!")
	ErrPrecompiledContract = errors.New("precompiled contract error")
	ErrEndowmentOutOfRange = errors.New("endowment out of long range")
	// ErrLegacyEndowmentOutOfRange mirrors BigInteger.longValueExact before
	// Program.callToAddress began converting the ArithmeticException into a
	// TransferException under ALLOW_TVM_CONSTANTINOPLE. It also applies to
	// CREATE/CREATE2 and precompile calls, whose java paths never catch it.
	ErrLegacyEndowmentOutOfRange = errors.New("BigInteger out of long range")
	// ErrLegacyCreateEmptyCode mirrors java-tron's pre-ALLOW_MULTI_SIGN
	// internal-CREATE bug. A constructor that returned empty runtime code was
	// stored in DepositImpl as a Value whose type remained nil; commitCodeCache
	// then raised a message-less NullPointerException, which VM.play converted
	// to "Unknown Exception" and which consumed the whole transaction energy.
	ErrLegacyCreateEmptyCode  = errors.New("Unknown Exception")
	ErrTransferFailed         = errors.New("transfer trx failed: Cannot transfer TRX to yourself.")
	ErrTokenTransferFailed    = errors.New("transfer trc10 failed: Cannot transfer asset to yourself.")
	ErrInvalidTokenID         = errors.New("validateForSmartContract failure:not valid token id")
	ErrInvalidTokenIDTransfer = errors.New("validateForSmartContract failure:not valid token id")
	errPrecompileFailure      = errors.New("precompile returned failure")
	errExecutionFailed        = errors.New("execution failed")
	errPrecompileOutputBounds = errors.New("precompile output exceeds Java memory bounds")
	// ErrPrecompileUnknown models an uncaught RuntimeException escaping a
	// java-tron precompile's execute() (e.g. ValidateMultiSign's words[0..3]
	// access on a short input). java's RuntimeImpl.setResultCode maps such a raw
	// exception to contractResult.UNKNOWN(13) with spendAllEnergy + tx failure;
	// gtron mirrors that by surfacing this sentinel, which contractRetFromError
	// maps to its default UNKNOWN(13) and which propagates from the direct caller
	// frame while VM.play's catch(RuntimeException) allows outer callers to
	// observe a failed sub-call.
	ErrPrecompileUnknown = errors.New("precompiled contract: uncaught exception")
	// ErrPrecompileJVMOOM models a deterministic OpenJDK HotSpot
	// OutOfMemoryError ("Requested array size exceeds VM limit") escaping an
	// unguarded precompile array allocation (e.g. pre-#94 ValidateMultiSign
	// extractBytesArray). Unlike RuntimeException (ErrPrecompileUnknown),
	// java.lang.Error is not caught by VM.play's catch(RuntimeException) and
	// escapes every nested call frame up to VMActuator (UNKNOWN + spendAllEnergy
	// + exact resMessage "Unknown Throwable").
	ErrPrecompileJVMOOM error = precompileJVMOOMError{}
	// ErrSelfDestructTransferFailure mirrors java-tron's pre-Constantinople
	// Program.suicide BytecodeExecutionException when the beneficiary transfer
	// fails validation. VM.play spends all remaining energy and records UNKNOWN
	// with the byte-exact message "transfer failure".
	ErrSelfDestructTransferFailure = errors.New("transfer failure")
	// ErrSelfDestructBalanceAllowanceOverflow mirrors Program.
	// withdrawRewardAndCancelVote's checked balance+allowance addition. The
	// BytecodeExecutionException is raised before SELFDESTRUCT records its
	// internal transaction or deletion and consumes the transaction's remaining
	// energy through the ordinary UNKNOWN error path.
	ErrSelfDestructBalanceAllowanceOverflow = errors.New("Suicide: balance and allowance out of long range.") //nolint:staticcheck // Match java-tron's byte-exact VM error.
	// ErrUnreproducibleJavaHashMapOrder is a fail-closed compatibility guard for
	// VOTEWITNESS. Once java.util.HashMap treeifies a bin, two distinct
	// ByteString keys with the same 32-bit spread hash are ordered by
	// System.identityHashCode, which is process-specific and therefore cannot be
	// reproduced deterministically across Java or Go nodes. Returning an error
	// rejects/stops an incompatible block instead of panicking the Go process or
	// silently committing a guessed vote order.
	ErrUnreproducibleJavaHashMapOrder = errors.New("unreproducible java HashMap identity-hash tie in VOTEWITNESS")
	// errSelfDestructMissingTokenBeneficiary mirrors the uncaught
	// NullPointerException from MUtil.transferAllToken when TRC10 support is on,
	// the SELFDESTRUCT balance is zero, and a pre-Solidity059 beneficiary does
	// not exist. VM.play normalises that message-less exception to this text and
	// records UNKNOWN after spending all energy.
	errSelfDestructMissingTokenBeneficiary = errors.New("Unknown Exception") //nolint:staticcheck // Match java-tron's byte-exact VM error.
	// ErrPrecompileTransferFailure mirrors java-tron
	// Program.callToPrecompiledAddress's BytecodeExecutionException("transfer
	// failure"): a TRX endowment on a precompile-targeted CALL whose
	// MUtil.transfer -> validateForSmartContract rejects the credit (the
	// precompile address has no account -> "no ToAccount", or the credit
	// would overflow long). NOT a TransferException in java, so VM.play
	// spends ALL remaining energy and the receipt records UNKNOWN(13) —
	// Nile block 18,112,819. The message must stay byte-identical to java's
	// resMessage.
	ErrPrecompileTransferFailure = errors.New("transfer failure")
	errBigIntOutOfLongRange      = errors.New("BigInteger out of long range")
)

// ErrValidateForSmartContract models the pre-Constantinople exception thrown
// by java-tron Program.callToAddress when an internal TRX transfer fails
// validation. In particular, before allow_tvm_solidity059 a contract could not
// create a missing recipient account. The raw BytecodeExecutionException
// escapes the CALL frame, consumes all remaining energy, and RuntimeImpl maps
// it to contractResult.UNKNOWN.
var ErrValidateForSmartContract = errors.New("validateForSmartContract failure")

// Legacy token ID conversion throws ArithmeticException before validation.
type tokenIDOverflowError struct{}

func (tokenIDOverflowError) Error() string { return errBigIntOutOfLongRange.Error() }
func (tokenIDOverflowError) Is(target error) bool {
	return target == ErrInvalidTokenID || target == errBigIntOutOfLongRange
}

type validationError struct {
	reason     string
	precompile bool
}

func (e validationError) Error() string {
	return ErrValidateForSmartContract.Error() + ":" + e.reason
}

func (e validationError) Is(target error) bool {
	return target == ErrValidateForSmartContract || (e.precompile && target == ErrPrecompileTransferFailure)
}

type returnDataBoundsError struct {
	offset, size [32]byte
	available    int
}

func (e returnDataBoundsError) Error() string {
	return fmt.Sprintf("Illegal RETURNDATACOPY arguments: offset (%x) + size (%x) > RETURNDATASIZE (%d)", e.offset, e.size, e.available)
}

func (returnDataBoundsError) Unwrap() error { return ErrReturnDataOutOfBounds }

type invalidJumpError struct {
	pc int64
}

type invalidOpCodeError struct {
	op OpCode
}

type stackUnderflowError struct {
	expected int
	actual   int
}

type stackOverflowError struct{}

type outOfMemoryError struct {
	op OpCode
}

// transferValidationError preserves java-tron's post-Constantinople runtime
// message while still classifying the failure as TRANSFER_FAILED.
type transferValidationError struct {
	reason string
}

func (e transferValidationError) Error() string {
	return "transfer trx failed: " + e.reason
}

func (e transferValidationError) Is(target error) bool {
	return target == ErrTransferFailed
}

type tokenTransferValidationError struct {
	reason string
}

func (e tokenTransferValidationError) Error() string {
	return "transfer trc10 failed: " + e.reason
}

func (e tokenTransferValidationError) Is(target error) bool {
	return target == ErrTokenTransferFailed
}

// selfDestructTransferValidationError mirrors java-tron's TransferException
// after ALLOW_TVM_CONSTANTINOPLE. Unlike the legacy bytecode exception, this
// classifies as TRANSFER_FAILED and preserves the remaining transaction energy.
type selfDestructTransferValidationError struct {
	reason string
}

func (e selfDestructTransferValidationError) Error() string {
	return "transfer all token or transfer all trx failed in suicide: " + e.reason
}

func (e selfDestructTransferValidationError) Is(target error) bool {
	return target == ErrTransferFailed
}

func newSelfDestructTransferError(constantinople bool, reason string) error {
	if constantinople {
		return selfDestructTransferValidationError{reason: reason}
	}
	return ErrSelfDestructTransferFailure
}

// callEndowmentOutOfRangeError selects the java exception class for CALL-like
// opcodes. Ordinary callToAddress converts the ArithmeticException only after
// ALLOW_TVM_CONSTANTINOPLE; callToPrecompiledAddress has no such catch.
func callEndowmentOutOfRangeError(constantinople, precompile bool) error {
	if constantinople && !precompile {
		return ErrEndowmentOutOfRange
	}
	return ErrLegacyEndowmentOutOfRange
}

type outOfEnergyError struct {
	op            OpCode
	invokeLimit   uint64
	opEnergy      uint64
	penaltyEnergy uint64
	usedEnergy    uint64
	hasPenalty    bool
}

func (e outOfEnergyError) Error() string {
	name := opNameForError(e.op)
	if e.hasPenalty {
		return fmt.Sprintf("Not enough energy for '%s' operation executing: curInvokeEnergyLimit[%d], curOpEnergy[%d], penaltyEnergy[%d], usedEnergy[%d]",
			name, e.invokeLimit, e.opEnergy, e.penaltyEnergy, e.usedEnergy)
	}
	return fmt.Sprintf("Not enough energy for '%s' operation executing: curInvokeEnergyLimit[%d], curOpEnergy[%d], usedEnergy[%d]",
		name, e.invokeLimit, e.opEnergy, e.usedEnergy)
}

func (e outOfEnergyError) Is(target error) bool {
	return target == ErrOutOfEnergy
}

// EnergyCost rejects an unaffordable CALL or LOG before VM.play spends energy.
type energyPrecheckError struct {
	op                      OpCode
	opEnergy, programEnergy uint64
}

func (e energyPrecheckError) Error() string {
	return fmt.Sprintf("Not enough energy for '%s' operation executing: opEnergy[%d], programEnergy[%d]",
		opNameForError(e.op), e.opEnergy, e.programEnergy)
}

func (energyPrecheckError) Unwrap() error { return ErrOutOfEnergy }

type codeDepositOutOfEnergyError struct {
	needEnergy, leftEnergy uint64
}

func (e codeDepositOutOfEnergyError) Error() string {
	return fmt.Sprintf("Not enough energy for 'save just created contract code' executing: needEnergy[%d], leftEnergy[%d];",
		e.needEnergy, e.leftEnergy)
}

func (e codeDepositOutOfEnergyError) Is(target error) bool {
	return target == ErrOutOfEnergy
}

func (e invalidJumpError) Error() string {
	return fmt.Sprintf("Operation with pc isn't 'JUMPDEST': PC[%d];", e.pc)
}

func (e invalidJumpError) Is(target error) bool {
	return target == ErrInvalidJump
}

func (e invalidOpCodeError) Error() string {
	return fmt.Sprintf("Invalid operation code: opCode[%02x];", byte(e.op))
}

func (e invalidOpCodeError) Is(target error) bool {
	return target == ErrInvalidOpCode
}

func (e stackUnderflowError) Error() string {
	return fmt.Sprintf("Expected stack size %d but actual %d;", e.expected, e.actual)
}

func (e stackUnderflowError) Is(target error) bool {
	return target == ErrStackUnderflow
}

func (e stackOverflowError) Error() string {
	return "Expected: overflow 1024 elements stack limit"
}

func (e stackOverflowError) Is(target error) bool {
	return target == ErrStackOverflow
}

func (e outOfMemoryError) Error() string {
	name := opNameForError(e.op)
	return fmt.Sprintf("Out of Memory when '%s' operation executing", name)
}

func (e outOfMemoryError) Is(target error) bool {
	return target == ErrOutOfMemory
}

func newOutOfMemoryError(op OpCode) error {
	return outOfMemoryError{op: op}
}

func newInvalidJumpError(pc int64) error {
	return invalidJumpError{pc: pc}
}

func newInvalidOpCodeError(op OpCode) error {
	return invalidOpCodeError{op: op}
}

func newStackUnderflowError(expected, actual int) error {
	return stackUnderflowError{expected: expected, actual: actual}
}

func newStackOverflowError() error {
	return stackOverflowError{}
}

// FatalStorageError wraps an unrecoverable host DB/decode error encountered
// during TVM execution so nested CALL/CREATE frames and VMActuator fail closed
// rather than converting storage corruption into a billable on-chain receipt.
type FatalStorageError struct {
	Err error
}

func (e FatalStorageError) Error() string {
	if e.Err == nil {
		return "fatal storage error"
	}
	return "fatal storage error: " + e.Err.Error()
}

func (e FatalStorageError) Unwrap() error {
	return e.Err
}

func WrapFatalStorageError(err error) error {
	if err == nil || IsFatalStorageError(err) {
		return err
	}
	return FatalStorageError{Err: err}
}

type errorUnwrapper interface {
	Unwrap() error
}

type errorMultiUnwrapper interface {
	Unwrap() []error
}

type errorAsMatcher interface {
	As(any) bool
}

type errorIsMatcher interface {
	Is(error) bool
}

func IsFatalStorageError(err error) bool {
	for err != nil {
		if _, ok := err.(FatalStorageError); ok {
			return true
		}
		if _, ok := err.(errorAsMatcher); ok {
			return isFatalStorageErrorSlow(err)
		}
		if u, ok := err.(errorUnwrapper); ok {
			err = u.Unwrap()
			continue
		}
		if _, ok := err.(errorMultiUnwrapper); ok {
			return isFatalStorageErrorSlow(err)
		}
		return false
	}
	return false
}

//go:noinline
func isFatalStorageErrorSlow(err error) bool {
	var target FatalStorageError
	return errors.As(err, &target)
}

// IsShieldedBackendUnavailableError reports whether err indicates that this
// node lacks the Sapling librustzcash backend or its parameter files, so a
// shielded precompile invocation must fail closed rather than returning a false
// "invalid proof" payload.
func IsShieldedBackendUnavailableError(err error) bool {
	if err == nil {
		return false
	}
	if err == zksnark.ErrProofVerificationUnavailable ||
		err == zksnark.ErrProofParamsUnavailable ||
		err == zksnark.ErrPedersenUnimplemented {
		return true
	}
	return isShieldedBackendUnavailableErrorSlow(err)
}

func isShieldedBackendUnavailableErrorSlow(err error) bool {
	for err != nil {
		if err == zksnark.ErrProofVerificationUnavailable ||
			err == zksnark.ErrProofParamsUnavailable ||
			err == zksnark.ErrPedersenUnimplemented {
			return true
		}
		if _, ok := err.(errorIsMatcher); ok {
			return errors.Is(err, zksnark.ErrProofVerificationUnavailable) ||
				errors.Is(err, zksnark.ErrProofParamsUnavailable) ||
				errors.Is(err, zksnark.ErrPedersenUnimplemented)
		}
		if u, ok := err.(errorUnwrapper); ok {
			err = u.Unwrap()
			continue
		}
		if _, ok := err.(errorMultiUnwrapper); ok {
			return errors.Is(err, zksnark.ErrProofVerificationUnavailable) ||
				errors.Is(err, zksnark.ErrProofParamsUnavailable) ||
				errors.Is(err, zksnark.ErrPedersenUnimplemented)
		}
		return false
	}
	return false
}

func isFatalVMError(err error) bool {
	if err == nil {
		return false
	}
	if err == ErrExecutionReverted || err == ErrOutOfEnergy || err == errExecutionFailed {
		return false
	}
	if err == ErrAlreadyTimeOut || err == ErrJVMStackOverflow || err == ErrPrecompileJVMOOM {
		return true
	}
	return errors.Is(err, ErrAlreadyTimeOut) ||
		errors.Is(err, ErrJVMStackOverflow) ||
		errors.Is(err, ErrPrecompileJVMOOM) ||
		IsShieldedBackendUnavailableError(err) ||
		IsFatalStorageError(err)
}

// shouldPropagateCreateError identifies exceptions raised by java's CREATE
// wrapper itself rather than by the constructor frame. The wrapper exception
// aborts the currently executing Program; ordinary constructor failures are
// still represented by CREATE pushing zero.
func shouldPropagateCreateError(err error) bool {
	return isFatalVMError(err) ||
		errors.Is(err, ErrTraceTimeout) ||
		errors.Is(err, ErrLegacyCreateEmptyCode) ||
		errors.Is(err, ErrValidateForSmartContract) ||
		errors.Is(err, ErrUnreproducibleJavaHashMapOrder)
}

func isTransferFailure(err error) bool {
	return errors.Is(err, ErrTransferFailed) ||
		errors.Is(err, ErrTokenTransferFailed) ||
		errors.Is(err, ErrEndowmentOutOfRange) ||
		errors.Is(err, ErrInvalidTokenIDTransfer)
}

func shouldPropagateCallError(err error) bool {
	return isFatalVMError(err) ||
		errors.Is(err, ErrTraceTimeout) ||
		errors.Is(err, ErrPrecompiledContract) ||
		errors.Is(err, ErrPrecompileUnknown) ||
		errors.Is(err, ErrPrecompileTransferFailure) ||
		errors.Is(err, ErrValidateForSmartContract) ||
		errors.Is(err, ErrUnreproducibleJavaHashMapOrder) ||
		isTransferFailure(err)
}

func childCallFailure(err error) error {
	if isFatalVMError(err) || errors.Is(err, ErrTraceTimeout) || errors.Is(err, ErrUnreproducibleJavaHashMapOrder) {
		return err
	}
	return errExecutionFailed
}

func newOutOfEnergyError(op OpCode, contract *Contract, opEnergy, penaltyEnergy uint64, hasPenalty bool) error {
	return outOfEnergyError{
		op:            op,
		invokeLimit:   contract.Energy + contract.EnergyUsed,
		opEnergy:      opEnergy,
		penaltyEnergy: penaltyEnergy,
		usedEnergy:    contract.EnergyUsed,
		hasPenalty:    hasPenalty,
	}
}

func opNameForError(op OpCode) string {
	if op == SELFDESTRUCT {
		return "SUICIDE"
	}
	name := opCodeNames[op]
	if name == "" {
		name = fmt.Sprintf("0x%02x", byte(op))
	}
	return name
}

const (
	deploymentHashTimeout = cpuTimeoutError("CPU timeout for contract hash fields")
	storageAliasTimeout   = cpuTimeoutError("CPU timeout for storage check")
)
