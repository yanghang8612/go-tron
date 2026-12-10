package vm

import (
	"encoding/binary"
	"errors"
	"math"
	"time"

	"github.com/holiman/uint256"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

// Interpreter executes TVM bytecode.
type Interpreter struct {
	tvm        *TVM
	table      *JumpTable
	readOnly   bool   // static call mode
	returnData []byte // return data from last CALL/CREATE
	tvmConfig  TVMConfig
	currentOp  OpCode
	energyErr  error

	// Dynamic-energy state — reset at the top of each Run call.
	// factor is the effective multiplier (DynamicEnergyFactorDecimal == 1.0×).
	// rawEnergyUsed accumulates the unscaled (pre-penalty) cost of every op
	// so we can feed the correct value into the ContractState feedback counter
	// at the end of execution — mirroring java-tron VM.play's energyUsage.
	factor        int64
	rawEnergyUsed uint64
	// rawEnergyUncharged is non-zero only when the current frame exits because
	// an energy charge failed. ContractState feedback intentionally records the
	// requested base cost; execution telemetry excludes that unexecuted charge.
	rawEnergyUncharged uint64

	// opBaseAccum accumulates the current opcode's pre-penalty base cost across
	// its (possibly multiple) useEnergy calls. The dynamic-energy penalty is
	// charged INCREMENTALLY so its running total equals a single floor over the
	// whole op cost — matching java VM.play, which computes one
	// `energy*factor/DECIMAL - energy` over the full op cost. Reset per op.
	opBaseAccum uint64
	// opPenaltyCharged tracks surcharge already admitted for the current
	// opcode. Some handlers discover their total base cost in multiple chunks
	// (static cost, memory growth, copy words, ...). If a later chunk is
	// rejected, java-tron rejects the one full-op charge and reports no partial
	// EnergyPenaltyTotal. Roll back only this frame/op's earlier surcharge;
	// penalties from completed opcodes and nested frames remain intact.
	opPenaltyCharged uint64
}

// NewInterpreter creates a new interpreter.
func NewInterpreter(tvm *TVM, cfg TVMConfig) *Interpreter {
	in := new(Interpreter)
	resetInterpreter(in, tvm, cfg)
	return in
}

func resetInterpreter(in *Interpreter, tvm *TVM, cfg TVMConfig) {
	*in = Interpreter{
		tvm:       tvm,
		table:     jumpTableForConfig(cfg),
		tvmConfig: cfg,
	}
}

// Run executes the contract's bytecode. Returns the result data and any error.
func (in *Interpreter) Run(contract *Contract) ([]byte, error) {
	tracer := in.tvmConfig.Tracer
	mem := acquireExecutionMemory()
	stack := acquireExecutionStack()
	pc := &stack.pc
	defer releaseExecutionMemory(mem)
	defer releaseExecutionStack(stack)
	parentFactor, parentRawEnergyUsed, parentRawEnergyUncharged := in.factor, in.rawEnergyUsed, in.rawEnergyUncharged
	parentOpBaseAccum, parentOpPenaltyCharged := in.opBaseAccum, in.opPenaltyCharged
	// The return-data buffer is per-frame state: java-tron gives every
	// Program its own returnDataBuffer, so RETURNDATASIZE is 0 at frame
	// entry until the frame completes a call of its own (EIP-211). gtron
	// shares one Interpreter across frames, so without this reset a child
	// frame would observe the parent's last call result — which breaks
	// solc's "returndatasize as cheap PUSH0" idiom in proxy fallbacks
	// (calldatacopy(ptr, returndatasize(), calldatasize())) and shifted
	// the forwarded calldata of Nile tx 62420abd… (block 14,151,095).
	parentReturnData := in.returnData
	in.returnData = nil
	defer func() {
		if in.tvmConfig.DynamicEnergy {
			// Each nested Run owns an independent rawEnergyUsed accumulator. Fold
			// successfully charged base work into the top-level TVM before restoring
			// the parent frame, so every frame is counted exactly once without
			// treating a rejected OOE charge as executed work.
			chargedRawEnergy := in.rawEnergyUsed
			if in.rawEnergyUncharged >= chargedRawEnergy {
				chargedRawEnergy = 0
			} else {
				chargedRawEnergy -= in.rawEnergyUncharged
			}
			in.tvm.addRawEnergyUsage(chargedRawEnergy)
		}
		in.factor = parentFactor
		in.rawEnergyUsed = parentRawEnergyUsed
		in.rawEnergyUncharged = parentRawEnergyUncharged
		in.opBaseAccum = parentOpBaseAccum
		in.opPenaltyCharged = parentOpPenaltyCharged
		in.returnData = parentReturnData
	}()

	// Fetch (and advance) the contract's dynamic-energy factor once at
	// the start of execution. factor is the effective multiplier in
	// units of DynamicEnergyFactorDecimal (factor==10_000 → 1.0×). We
	// only apply penalties when factor strictly exceeds the decimal;
	// otherwise opcodes charge their base cost unchanged.
	//
	// rawEnergyUsed tracks the unscaled opcode costs so we can commit
	// them to the contract's ContractState.energy_usage counter at the
	// end — that counter is the input to the next cycle's catchUp math.
	//
	// Both are stored as Interpreter fields so that instruction functions
	// (MLOAD, CODECOPY, SHA3, LOG, etc.) can call in.useEnergy() and have
	// their costs participate in penalty and raw-usage accounting without
	// any extra parameters — mirroring java-tron VM.play's single
	// energy/energyUsage variables that getEnergyCost writes into.
	in.factor = types.DynamicEnergyFactorDecimal
	in.rawEnergyUsed = 0
	in.rawEnergyUncharged = 0
	in.opBaseAccum = 0
	in.opPenaltyCharged = 0
	dynamicEnergy := in.tvmConfig.DynamicEnergy
	if dynamicEnergy {
		in.factor = updateContractEnergyFactor(in.tvm, contract.Address)
	}
	// Code and the fork-resolved jump table are immutable for this execution
	// frame. Keep both locally so the per-op dispatch path does not reload them
	// through Contract/Interpreter or repeat Contract.GetOp's bounds check after
	// the loop has already established pc < len(code).
	code := contract.Code
	codeLen := uint64(len(code))
	table := in.table
	// Canonical sync runs without tracing or per-op wall-clock deadlines.
	// Select the inline fast loop both before DynamicEnergy activates and on
	// post-DynamicEnergy 1.0x frames (in.factor == DynamicEnergyFactorDecimal),
	// where per-op penalties are provably zero and only frame-local raw energy
	// accounting needs to be updated at slowPath/exit boundaries.
	deadline := in.tvmConfig.Deadline
	checkDeadline := !deadline.IsZero()
	traceDeadline := in.tvmConfig.TraceDeadline
	checkTraceDeadline := tracer != nil && !traceDeadline.IsZero()
	if tracer == nil && !checkDeadline && (!dynamicEnergy || in.factor == types.DynamicEnergyFactorDecimal) {
		return in.runBaseEnergy(contract, mem, stack, code, codeLen, table, dynamicEnergy)
	}
	// Mirror java-tron VMActuator.java:198-202 + VM.java:110-122: VM.play
	// catches ordinary runtime failures and returns normally, then VMActuator
	// runs checkCPUTimeLimit(lastOp + "(TX_LAST_OP)") unconditionally when
	// EnergyAdjustment is enabled. Convert ordinary top-frame failures into
	// OUT_OF_TIME when the CPU deadline has already expired.
	txLastOpTimeout := func(op OpCode, err error) error {
		if checkDeadline && in.tvmConfig.EnergyAdjustment && in.tvm.Depth == 1 && !isFatalVMError(err) && !errors.Is(err, ErrTraceTimeout) && time.Now().After(deadline) {
			return cpuTimeoutError("CPU timeout for '" + opNameForError(op) + "(TX_LAST_OP)' operation executing")
		}
		return err
	}
	// Mirror java-tron Program.getCurrentOp() returning 0 (STOP) for empty
	// bytecode (e.g. empty constructor initcode): VM.play runs STOP's
	// checkCPUTimeLimit even when EnergyAdjustment is disabled.
	if codeLen == 0 {
		if checkTraceDeadline && time.Now().After(traceDeadline) {
			return nil, ErrTraceTimeout
		}
		if checkDeadline && time.Now().After(deadline) {
			return nil, cpuTimeoutError("CPU timeout for 'STOP' operation executing")
		}
		return nil, nil
	}
	var traceSteps uint64
	for {
		if *pc >= codeLen {
			break
		}
		if checkTraceDeadline {
			if traceSteps&0xff == 0 && time.Now().After(traceDeadline) {
				return nil, ErrTraceTimeout
			}
			traceSteps++
		}

		op := OpCode(code[*pc])
		operation := &table[op]
		if operation.execute == nil {
			// A known-but-disabled opcode is nil only in the config-resolved
			// table. Preserve the former runtime-gate bookkeeping/tracer order on
			// this cold error path; genuinely unknown opcodes retain the original
			// early return below.
			if isForkGatedOpcode(op) {
				in.currentOp = op
				in.energyErr = nil
				in.opBaseAccum = 0
				in.opPenaltyCharged = 0
				pcStart := *pc
				energyBefore := contract.Energy
				opErr := newInvalidOpCodeError(op)
				if tracer != nil {
					in.traceState(tracer, pcStart, op, energyBefore, 0, mem, stack, contract, opErr)
				}
				return nil, txLastOpTimeout(op, opErr)
			}
			opErr := newInvalidOpCodeError(op)
			if tracer != nil {
				in.traceState(tracer, *pc, op, contract.Energy, 0, mem, stack, contract, opErr)
			}
			return nil, txLastOpTimeout(op, opErr)
		}
		in.currentOp = op
		in.energyErr = nil
		// Per-op base accumulator for the single-floor dynamic-energy penalty.
		if dynamicEnergy {
			in.opBaseAccum = 0
			in.opPenaltyCharged = 0
		}

		// Remaining energy before this opcode's charges; the tracer reports it as
		// the step's "gas" and the energyBefore-energyAfter delta as the cost.
		pcStart := *pc
		energyBefore := contract.Energy

		// Stack validation
		stackLen := stack.len()
		if stackLen < operation.minStack {
			opErr := newStackUnderflowError(operation.minStack, stackLen)
			if tracer != nil {
				in.traceState(tracer, pcStart, op, energyBefore, 0, mem, stack, contract, opErr)
			}
			return nil, txLastOpTimeout(op, opErr)
		}
		if stackLen > operation.maxInputStack {
			opErr := newStackOverflowError()
			if tracer != nil {
				in.traceState(tracer, pcStart, op, energyBefore, 0, mem, stack, contract, opErr)
			}
			return nil, txLastOpTimeout(op, opErr)
		}

		// Static mode check
		if in.readOnly && operation.writes {
			if tracer != nil {
				in.traceState(tracer, pcStart, op, energyBefore, 0, mem, stack, contract, ErrWriteProtection)
			}
			return nil, txLastOpTimeout(op, ErrWriteProtection)
		}

		// Charge static energy cost via useEnergy so that the factor and
		// rawEnergyUsed accumulation are applied uniformly here and in all
		// instruction-function callsites.
		if operation.energyCost > 0 {
			if !dynamicEnergy {
				if !contract.UseEnergy(operation.energyCost) {
					opErr := newOutOfEnergyError(op, contract, operation.energyCost, 0, false)
					if tracer != nil {
						in.traceState(tracer, pcStart, op, energyBefore, energyBefore-contract.Energy, mem, stack, contract, opErr)
					}
					return nil, txLastOpTimeout(op, opErr)
				}
			} else if !in.useEnergy(contract, operation.energyCost) {
				opErr := in.outOfEnergyError()
				if tracer != nil {
					in.traceState(tracer, pcStart, op, energyBefore, energyBefore-contract.Energy, mem, stack, contract, opErr)
				}
				return nil, txLastOpTimeout(op, opErr)
			}
		}

		if checkDeadline && time.Now().After(deadline) {
			return nil, cpuTimeoutError("CPU timeout for '" + opNameForError(op) + "' operation executing")
		}

		// Snapshot the PRE-execute operand stack: CaptureState is emitted AFTER
		// the opcode runs (so the exact energy delta is known), but the trace must
		// still show the operands the opcode consumed — exactly java-tron's
		// pre-execute stack dump that makes a failing comparison's operands visible.
		var preStack *Stack
		if tracer != nil {
			preStack = &Stack{data: append([]uint256.Int(nil), stack.data...)}
			if op == SSTORE && stack.len() >= 2 {
				if ps, ok := tracer.(PreSStoreTracer); ok {
					slot := tcommon.Hash(stack.back(0).Bytes32())
					prev := tvmTraceStateReader{tvm: in.tvm}.GetStorageAt(contract.Address, slot)
					ps.CapturePreSStore(contract.Address, slot, prev)
				}
			} else if op == SELFDESTRUCT && stack.len() >= 1 {
				if psd, ok := tracer.(PreSelfDestructTracer); ok {
					beneficiary := uint256ToAddress(stack.back(0))
					psd.CapturePreSelfDestruct(contract.Address, beneficiary)
					oldSuicide := !in.tvmConfig.SelfdestructRestrict || in.tvm.isNewContract(contract.Address)
					if oldSuicide && sameSelfDestructAddress(contract.Address, beneficiary, in.tvmConfig.EnergyAdjustment) && in.tvmConfig.TransferTrc10 {
						if blackhole := in.tvm.blackholeAddress(); blackhole != (tcommon.Address{}) {
							psd.CapturePreSelfDestruct(contract.Address, blackhole)
						}
					}
				}
			}
		}

		// Execute. PUSH1..PUSH32 dominate deployed bytecode and all share the
		// same handler. Call that handler directly so the compiler can inline the
		// small immediate-decode path instead of paying an indirect function call
		// through operation.execute for every literal.
		var ret []byte
		var err error
		if op >= PUSH1 && op <= PUSH32 {
			ret, err = opPush(pc, in, contract, mem, stack)
		} else {
			ret, err = operation.execute(pc, in, contract, mem, stack)
		}

		if tracer != nil {
			in.traceState(tracer, pcStart, op, energyBefore, energyBefore-contract.Energy, mem, preStack, contract, err)
		}

		if err != nil {
			if dynamicEnergy {
				recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
			}
			if errors.Is(err, ErrOutOfEnergy) {
				err = in.outOfEnergyError()
			}
			return nil, txLastOpTimeout(op, err)
		}

		// Terminal opcodes
		if op == STOP || op == RETURN || op == REVERT || op == SELFDESTRUCT {
			if checkDeadline && in.tvmConfig.EnergyAdjustment && in.tvm.Depth == 1 && time.Now().After(deadline) {
				return nil, cpuTimeoutError("CPU timeout for '" + opNameForError(op) + "(TX_LAST_OP)' operation executing")
			}
			if dynamicEnergy {
				recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
			}
			if op == REVERT {
				return ret, ErrExecutionReverted
			}
			return ret, nil
		}

		(*pc)++
	}

	if checkDeadline && in.tvmConfig.EnergyAdjustment && in.tvm.Depth == 1 && time.Now().After(deadline) {
		return nil, cpuTimeoutError("CPU timeout for '" + opNameForError(in.currentOp) + "(TX_LAST_OP)' operation executing")
	}
	if dynamicEnergy {
		recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
	}
	return nil, nil
}

// runBaseEnergy is Run's no-tracer, zero-penalty execution loop (both
// pre-DynamicEnergy and post-DynamicEnergy frames whose effective factor is
// 1.0x). Keep its validation, charging, raw-energy feedback, dispatch, terminal
// and error order byte-for-byte aligned with the general loop above. Hot
// side-effect-free opcodes execute inline against local register state (pc,
// remaining energy, fixed-array stack pointer sp) so the loop avoids jump-table
// loads, indirect function calls, slice-append capacity checks, and per-op
// pointer chasing.
func (in *Interpreter) runBaseEnergy(contract *Contract, mem *Memory, stack *Stack, code []byte, codeLen uint64, table *JumpTable, dynamicEnergy bool) ([]byte, error) {
	if codeLen == 0 {
		return nil, nil
	}
	pc := &stack.pc
	pcVal := *pc
	energy := contract.Energy
	initialEnergy := energy
	backing := stack.backing
	sp := len(stack.data)
	memBaseCost := uint64(0)
	if in.tvmConfig.HigherLimitForMaxCpuTimeOfOneTx {
		memBaseCost = EnergySpecial
	}
	shanghai := in.tvmConfig.Shanghai
	constantinople := in.tvmConfig.Constantinople
	jumpdests := contract.jumpdests
	input := contract.Input
	inputLen := uint64(len(input))
	var (
		op        OpCode
		lastOp    OpCode
		hasLastOp bool
		errMin     int
		errCost    uint64
		errJumpPC  int64
		inlineUsed uint64
	)

	for pcVal < codeLen {
		op = OpCode(code[pcVal])
		switch op {
		case PUSH0:
			if !shanghai {
				goto slowPath
			}
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case PUSH1:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			if pcVal+1 < codeLen {
				backing[sp] = uint256.Int{uint64(code[pcVal+1])}
			} else {
				backing[sp] = uint256.Int{}
			}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal += 2
			continue

		case PUSH2:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			if pcVal+2 < codeLen {
				backing[sp] = uint256.Int{uint64(code[pcVal+1])<<8 | uint64(code[pcVal+2])}
			} else {
				backing[sp].SetBytes(code[pcVal+1 : codeLen])
			}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal += 3
			continue

		case PUSH4:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			if pcVal+4 < codeLen {
				backing[sp] = uint256.Int{uint64(binary.BigEndian.Uint32(code[pcVal+1 : pcVal+5]))}
			} else {
				backing[sp].SetBytes(code[pcVal+1 : codeLen])
			}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal += 5
			continue

		case PUSH3, PUSH5, PUSH6, PUSH7, PUSH8:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			size := uint64(op - PUSH0)
			end := pcVal + 1 + size
			if end > codeLen {
				end = codeLen
			}
			var v uint64
			for i := pcVal + 1; i < end; i++ {
				v = (v << 8) | uint64(code[i])
			}
			backing[sp] = uint256.Int{v}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal += size + 1
			continue

		case PUSH9, PUSH10, PUSH11, PUSH12, PUSH13, PUSH14, PUSH15, PUSH16,
			PUSH17, PUSH18, PUSH19, PUSH20, PUSH21, PUSH22, PUSH23, PUSH24,
			PUSH25, PUSH26, PUSH27, PUSH28, PUSH29, PUSH30, PUSH31, PUSH32:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			size := uint64(op - PUSH0)
			end := pcVal + 1 + size
			if end > codeLen {
				end = codeLen
			}
			backing[sp].SetBytes(code[pcVal+1 : end])
			sp++
			lastOp = op
			hasLastOp = true
			pcVal += size + 1
			continue

		case DUP1, DUP2, DUP3, DUP4, DUP5, DUP6, DUP7, DUP8,
			DUP9, DUP10, DUP11, DUP12, DUP13, DUP14, DUP15, DUP16:
			n := int(op-DUP1) + 1
			if sp < n {
				errMin = n
				goto errUnderflow
			}
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			backing[sp] = backing[sp-n]
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case SWAP1, SWAP2, SWAP3, SWAP4, SWAP5, SWAP6, SWAP7, SWAP8,
			SWAP9, SWAP10, SWAP11, SWAP12, SWAP13, SWAP14, SWAP15, SWAP16:
			n := int(op-SWAP1) + 1
			if sp < n+1 {
				errMin = n + 1
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			backing[top], backing[top-n] = backing[top-n], backing[top]
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case JUMPDEST:
			if energy < EnergyJumpDest {
				errCost = EnergyJumpDest
				goto errOOE
			}
			energy -= EnergyJumpDest
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case POP:
			if sp < 1 {
				errMin = 1
				goto errUnderflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			sp--
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case ADD:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			backing[top-1].Add(&backing[top], &backing[top-1])
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case SUB:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			backing[top-1].Sub(&backing[top], &backing[top-1])
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case MUL:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyLow {
				errCost = EnergyLow
				goto errOOE
			}
			energy -= EnergyLow
			top := sp - 1
			backing[top-1].Mul(&backing[top], &backing[top-1])
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case DIV:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyLow {
				errCost = EnergyLow
				goto errOOE
			}
			energy -= EnergyLow
			top := sp - 1
			y := &backing[top-1]
			if y.IsZero() {
				y.Clear()
			} else {
				y.Div(&backing[top], y)
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case MOD:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyLow {
				errCost = EnergyLow
				goto errOOE
			}
			energy -= EnergyLow
			top := sp - 1
			y := &backing[top-1]
			if y.IsZero() {
				y.Clear()
			} else {
				y.Mod(&backing[top], y)
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case AND:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			backing[top-1].And(&backing[top], &backing[top-1])
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case OR:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			backing[top-1].Or(&backing[top], &backing[top-1])
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case XOR:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			backing[top-1].Xor(&backing[top], &backing[top-1])
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case NOT:
			if sp < 1 {
				errMin = 1
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			x := &backing[sp-1]
			x.Not(x)
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case SHL:
			if !constantinople {
				goto slowPath
			}
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			shift := &backing[top]
			val := &backing[top-1]
			if shift.LtUint64(256) {
				val.Lsh(val, uint(shift.Uint64()))
			} else {
				val.Clear()
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case SHR:
			if !constantinople {
				goto slowPath
			}
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			shift := &backing[top]
			val := &backing[top-1]
			if shift.LtUint64(256) {
				val.Rsh(val, uint(shift.Uint64()))
			} else {
				val.Clear()
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case ISZERO:
			if sp < 1 {
				errMin = 1
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			x := &backing[sp-1]
			if x.IsZero() {
				x.SetOne()
			} else {
				x.Clear()
			}
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case EQ:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			y := &backing[top-1]
			if backing[top].Eq(y) {
				y.SetOne()
			} else {
				y.Clear()
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case LT:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			y := &backing[top-1]
			if backing[top].Lt(y) {
				y.SetOne()
			} else {
				y.Clear()
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case GT:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			y := &backing[top-1]
			if backing[top].Gt(y) {
				y.SetOne()
			} else {
				y.Clear()
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case SLT:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			y := &backing[top-1]
			if backing[top].Slt(y) {
				y.SetOne()
			} else {
				y.Clear()
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case SGT:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			top := sp - 1
			y := &backing[top-1]
			if backing[top].Sgt(y) {
				y.SetOne()
			} else {
				y.Clear()
			}
			sp = top
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case JUMP:
			if sp < 1 {
				errMin = 1
				goto errUnderflow
			}
			if energy < EnergyMid {
				errCost = EnergyMid
				goto errOOE
			}
			energy -= EnergyMid
			top := sp - 1
			pos := &backing[top]
			sp = top
			if !pos.IsUint64() || pos.Uint64() > math.MaxInt32 {
				errJumpPC = invalidJumpPCForError(pos)
				goto errBadJump
			}
			dest := pos.Uint64()
			if dest >= codeLen || !jumpdests.isSet(dest) {
				errJumpPC = int64(int32(dest))
				goto errBadJump
			}
			lastOp = op
			hasLastOp = true
			pcVal = dest
			continue

		case JUMPI:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			if energy < EnergyHigh {
				errCost = EnergyHigh
				goto errOOE
			}
			energy -= EnergyHigh
			top := sp - 1
			pos := &backing[top]
			cond := &backing[top-1]
			sp = top - 1
			if cond.IsZero() {
				lastOp = op
				hasLastOp = true
				pcVal++
				continue
			}
			if !pos.IsUint64() || pos.Uint64() > math.MaxInt32 {
				errJumpPC = invalidJumpPCForError(pos)
				goto errBadJump
			}
			dest := pos.Uint64()
			if dest >= codeLen || !jumpdests.isSet(dest) {
				errJumpPC = int64(int32(dest))
				goto errBadJump
			}
			lastOp = op
			hasLastOp = true
			pcVal = dest
			continue

		case MLOAD:
			if sp < 1 {
				errMin = 1
				goto errUnderflow
			}
			x := &backing[sp-1]
			if x.IsUint64() {
				off := x.Uint64()
				if off <= tvmMemoryLimit-32 && off+32 <= uint64(len(mem.store)) {
					if in.energyErr != nil {
						in.energyErr = nil
					}
					if memBaseCost > 0 {
						if energy < memBaseCost {
							errCost = memBaseCost
							goto errDynamicOOE
						}
						energy -= memBaseCost
					}
					x.SetBytes32(mem.store[off : off+32])
					lastOp = op
					hasLastOp = true
					pcVal++
					continue
				}
			}
			goto slowPath

		case MSTORE:
			if sp < 2 {
				errMin = 2
				goto errUnderflow
			}
			top := sp - 1
			offWord := &backing[top]
			if offWord.IsUint64() {
				off := offWord.Uint64()
				if off <= tvmMemoryLimit-32 && off+32 <= uint64(len(mem.store)) {
					if in.energyErr != nil {
						in.energyErr = nil
					}
					if memBaseCost > 0 {
						if energy < memBaseCost {
							errCost = memBaseCost
							goto errDynamicOOE
						}
						energy -= memBaseCost
					}
					backing[top-1].PutUint256(mem.store[off : off+32])
					sp = top - 1
					lastOp = op
					hasLastOp = true
					pcVal++
					continue
				}
			}
			goto slowPath

		case CALLDATALOAD:
			if sp < 1 {
				errMin = 1
				goto errUnderflow
			}
			if energy < EnergyVeryLow {
				errCost = EnergyVeryLow
				goto errOOE
			}
			energy -= EnergyVeryLow
			x := &backing[sp-1]
			if x.IsUint64() {
				off := x.Uint64()
				if off <= inputLen && inputLen-off >= 32 {
					x.SetBytes32(input[off : off+32])
				} else if off < inputLen {
					var data [32]byte
					copy(data[:], input[off:])
					x.SetBytes32(data[:])
				} else {
					x.Clear()
				}
			} else {
				x.Clear()
			}
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case CALLDATASIZE:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{inputLen}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case CODESIZE:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{codeLen}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case RETURNDATASIZE:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{uint64(len(in.returnData))}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case PC:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{pcVal}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case MSIZE:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{uint64(len(mem.store))}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case GAS:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{energy}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case CALLVALUE:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = uint256.Int{uint64(contract.Value)}
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case CALLER:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = addressToUint256(contract.Caller)
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case ADDRESS:
			if uint(sp) >= stackLimit {
				goto errOverflow
			}
			if energy < EnergyBase {
				errCost = EnergyBase
				goto errOOE
			}
			energy -= EnergyBase
			backing[sp] = addressToUint256WithMode(contract.Address, in.tvmConfig.MultiSign)
			sp++
			lastOp = op
			hasLastOp = true
			pcVal++
			continue

		case STOP:
			in.currentOp = STOP
			in.energyErr = nil
			contract.Energy = energy
			inlineUsed = initialEnergy - energy
			contract.EnergyUsed += inlineUsed
			*pc = pcVal
			stack.data = backing[:sp:stackLimit]
			if dynamicEnergy {
				in.rawEnergyUsed += inlineUsed
				recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
			}
			return nil, nil
		}

	slowPath:
		operation := &table[op]
		contract.Energy = energy
		inlineUsed = initialEnergy - energy
		contract.EnergyUsed += inlineUsed
		if dynamicEnergy {
			in.rawEnergyUsed += inlineUsed
			in.opBaseAccum = 0
			in.opPenaltyCharged = 0
		}
		*pc = pcVal
		stack.data = backing[:sp:stackLimit]
		if operation.execute == nil {
			// Preserve the general loop's bookkeeping for a known opcode disabled
			// by the resolved fork table. Unknown opcodes leave currentOp at the
			// prior completed instruction.
			if isForkGatedOpcode(op) {
				in.currentOp = op
				in.energyErr = nil
				in.opBaseAccum = 0
			} else if hasLastOp {
				in.currentOp = lastOp
			}
			return nil, newInvalidOpCodeError(op)
		}
		in.currentOp = op

		if sp < operation.minStack {
			return nil, newStackUnderflowError(operation.minStack, sp)
		}
		if sp > operation.maxInputStack {
			return nil, newStackOverflowError()
		}
		if in.readOnly && operation.writes {
			return nil, ErrWriteProtection
		}
		if operation.energyCost > 0 {
			if dynamicEnergy {
				if !in.useEnergy(contract, operation.energyCost) {
					return nil, in.outOfEnergyError()
				}
			} else if !contract.UseEnergy(operation.energyCost) {
				return nil, newOutOfEnergyError(op, contract, operation.energyCost, 0, false)
			}
		} else {
			// Dynamic-cost handlers populate energyErr through useEnergy. Clear a
			// prior opcode's detail only for those handlers; fixed-cost opcodes
			// never consult it.
			in.energyErr = nil
		}

		ret, err := operation.execute(pc, in, contract, mem, stack)
		if err != nil {
			if dynamicEnergy {
				recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
			}
			if errors.Is(err, ErrOutOfEnergy) {
				return nil, in.outOfEnergyError()
			}
			return nil, err
		}
		if op == RETURN || op == REVERT || op == SELFDESTRUCT {
			if dynamicEnergy {
				recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
			}
			if op == REVERT {
				return ret, ErrExecutionReverted
			}
			return ret, nil
		}
		pcVal = *pc + 1
		energy = contract.Energy
		initialEnergy = energy
		sp = len(stack.data)
		hasLastOp = false
	}
	if hasLastOp {
		in.currentOp = lastOp
		in.energyErr = nil
	}
	contract.Energy = energy
	inlineUsed = initialEnergy - energy
	contract.EnergyUsed += inlineUsed
	*pc = pcVal
	stack.data = backing[:sp:stackLimit]
	if dynamicEnergy {
		in.rawEnergyUsed += inlineUsed
		recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
	}
	return nil, nil

errUnderflow:
	in.currentOp = op
	in.energyErr = nil
	contract.Energy = energy
	inlineUsed = initialEnergy - energy
	contract.EnergyUsed += inlineUsed
	if dynamicEnergy {
		in.rawEnergyUsed += inlineUsed
	}
	*pc = pcVal
	stack.data = backing[:sp:stackLimit]
	return nil, newStackUnderflowError(errMin, sp)

errOverflow:
	in.currentOp = op
	in.energyErr = nil
	contract.Energy = energy
	inlineUsed = initialEnergy - energy
	contract.EnergyUsed += inlineUsed
	if dynamicEnergy {
		in.rawEnergyUsed += inlineUsed
	}
	*pc = pcVal
	stack.data = backing[:sp:stackLimit]
	return nil, newStackOverflowError()

errOOE:
	in.currentOp = op
	contract.Energy = energy
	inlineUsed = initialEnergy - energy
	contract.EnergyUsed += inlineUsed
	*pc = pcVal
	stack.data = backing[:sp:stackLimit]
	{
		opErr := newOutOfEnergyError(op, contract, errCost, 0, false)
		if dynamicEnergy {
			in.rawEnergyUsed += inlineUsed + errCost
			in.rawEnergyUncharged += errCost
			in.energyErr = opErr
		} else {
			in.energyErr = nil
		}
		return nil, opErr
	}

errDynamicOOE:
	in.currentOp = op
	contract.Energy = energy
	inlineUsed = initialEnergy - energy
	contract.EnergyUsed += inlineUsed
	*pc = pcVal
	stack.data = backing[:sp:stackLimit]
	if dynamicEnergy {
		in.rawEnergyUsed += inlineUsed + errCost
		in.rawEnergyUncharged += errCost
		recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
	}
	in.energyErr = newOutOfEnergyError(op, contract, errCost, 0, false)
	return nil, in.outOfEnergyError()

errBadJump:
	in.currentOp = op
	in.energyErr = nil
	contract.Energy = energy
	inlineUsed = initialEnergy - energy
	contract.EnergyUsed += inlineUsed
	*pc = pcVal
	stack.data = backing[:sp:stackLimit]
	if dynamicEnergy {
		in.rawEnergyUsed += inlineUsed
		recordContractEnergyUsage(in.tvm, contract.Address, int64(in.rawEnergyUsed))
	}
	return nil, newInvalidJumpError(errJumpPC)
}

func operationStackReturns(op OpCode, operation *operation) int {
	if op >= PUSH0 && op <= PUSH32 {
		return 1
	}
	if op >= DUP1 && op <= DUP16 {
		return operation.minStack + 1
	}
	if op >= SWAP1 && op <= SWAP16 {
		return operation.minStack
	}
	switch op {
	case ADD, MUL, SUB, DIV, SDIV, MOD, SMOD, ADDMOD, MULMOD, EXP, SIGNEXTEND,
		LT, GT, SLT, SGT, EQ, ISZERO, AND, OR, XOR, NOT, BYTE, SHL, SHR, SAR, CLZ,
		SHA3, ADDRESS, BALANCE, ORIGIN, CALLER, CALLVALUE, CALLDATALOAD,
		CALLDATASIZE,
		CODESIZE, GASPRICE, EXTCODESIZE, RETURNDATASIZE, EXTCODEHASH, BLOCKHASH,
		COINBASE, TIMESTAMP, NUMBER, DIFFICULTY, GASLIMIT, CHAINID, SELFBALANCE,
		BASEFEE, BLOBHASH, BLOBBASEFEE, MLOAD, SLOAD, PC, MSIZE, GAS, TLOAD,
		CALLTOKEN, TOKENBALANCE, CALLTOKENVALUE, CALLTOKENID, ISCONTRACT, FREEZE,
		UNFREEZE, FREEZEEXPIRETIME, VOTEWITNESS, WITHDRAWREWARD, FREEZEBALANCEV2,
		UNFREEZEBALANCEV2, CANCELALLUNFREEZEV2, WITHDRAWEXPIREUNFREEZE,
		DELEGATERESOURCE, UNDELEGATERESOURCE, CREATE, CREATE2, CALL, CALLCODE,
		DELEGATECALL, STATICCALL:
		return 1
	default:
		return 0
	}
}

// useEnergy is the single energy-spend point for all inline charges from
// instruction functions (memExpansion, per-word copy, SHA3 word cost, LOG
// data cost, etc.). It mirrors java-tron VM.play's pattern where
// op.getEnergyCost(program) returns the full cost before the single
// dynamic-energy penalty calculation.
//
// baseCost is the raw (pre-penalty) cost. When DynamicEnergy is active it is
// added to rawEnergyUsed (mirroring energyUsage accumulation in java-tron
// VM.play), and factor > 1.0× adds the incremental penalty. Before that fork,
// rawEnergyUsed is unobservable and the fast path debits baseCost directly.
//
// Returns false (out-of-energy) if the contract cannot pay. Callers must
// propagate ErrOutOfEnergy on false return.
func (in *Interpreter) useEnergy(contract *Contract, baseCost uint64) bool {
	if baseCost == 0 {
		return true
	}
	if !in.tvmConfig.DynamicEnergy {
		if contract.UseEnergy(baseCost) {
			return true
		}
		in.energyErr = newOutOfEnergyError(in.currentOp, contract, baseCost, 0, false)
		return false
	}
	in.rawEnergyUsed += baseCost
	cost := baseCost
	penalty := uint64(0)
	hasPenalty := false
	if in.tvmConfig.DynamicEnergy && in.factor > types.DynamicEnergyFactorDecimal {
		hasPenalty = true
		// Charge the penalty INCREMENTALLY so the running total over this op is a
		// SINGLE floor of (totalBase*factor/DECIMAL - totalBase), matching java
		// VM.play (one penalty over the full op cost). Flooring each useEnergy
		// chunk independently undercharges by up to (chunks-1).
		prevPenalty := applyDynamicEnergyPenalty(in.opBaseAccum, in.factor)
		in.opBaseAccum += baseCost
		penalty = applyDynamicEnergyPenalty(in.opBaseAccum, in.factor) - prevPenalty
		cost += penalty
	}
	if contract.UseEnergy(cost) {
		in.tvm.EnergyPenaltyTotal += penalty
		in.opPenaltyCharged += penalty
		return true
	}
	// A multi-part opcode is one java-tron energy charge. Earlier chunks may
	// have fit even though the final full cost does not. They still contribute
	// to total energy burned on the OOE path, but their provisional dynamic
	// surcharge must not leak into the receipt.
	if in.opPenaltyCharged > 0 {
		if in.tvm.EnergyPenaltyTotal >= in.opPenaltyCharged {
			in.tvm.EnergyPenaltyTotal -= in.opPenaltyCharged
		} else {
			// Defensive fail-closed accounting: this should be unreachable because
			// every increment above is paired with this interpreter-local counter.
			in.tvm.EnergyPenaltyTotal = 0
		}
		in.opPenaltyCharged = 0
	}
	// The protocol's ContractState feedback counter includes the requested raw
	// cost even when the charge fails. Keep that behavior in rawEnergyUsed, but
	// exclude the unexecuted request from process-local execution telemetry.
	in.rawEnergyUncharged += baseCost
	in.energyErr = newOutOfEnergyError(in.currentOp, contract, baseCost, penalty, hasPenalty)
	return false
}

func (in *Interpreter) outOfEnergyError() error {
	if in.energyErr != nil {
		return in.energyErr
	}
	return ErrOutOfEnergy
}

// opPush handles PUSH1..PUSH32. The current opcode already encodes the operand
// width, so every jump-table entry can share one immutable handler instead of
// loading a closure-captured size on TVM's most frequent opcode family.
func opPush(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	size := uint64(interpreter.currentOp - PUSH0)
	startMin := *pc + 1
	endMin := startMin + size
	if endMin > uint64(len(contract.Code)) {
		endMin = uint64(len(contract.Code))
	}

	if size == 1 && startMin < uint64(len(contract.Code)) {
		stack.pushByte(contract.Code[startMin])
	} else {
		stack.pushBytes(contract.Code[startMin:endMin])
	}
	*pc += size
	return nil, nil
}

// opDup handles DUP1..DUP16 using the width encoded in the current opcode.
func opDup(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.dup(int(interpreter.currentOp-DUP1) + 1)
	return nil, nil
}

// opSwap handles SWAP1..SWAP16 using the depth encoded in the current opcode.
func opSwap(pc *uint64, interpreter *Interpreter, contract *Contract, memory *Memory, stack *Stack) ([]byte, error) {
	stack.swap(int(interpreter.currentOp-SWAP1) + 1)
	return nil, nil
}
