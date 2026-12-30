package vm

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestLogDataCostPrecheck(t *testing.T) {
	for op := LOG0; op <= LOG4; op++ {
		var code []byte
		for i := LOG0; i < op; i++ {
			code = append(code, byte(PUSH1), 0)
		}
		code = append(code, byte(PUSH1), 9, byte(PUSH1), 0, byte(op))
		want := fmt.Sprintf("Not enough energy for '%s' operation executing: opEnergy[72], programEnergy[71]", op)
		for _, tracer := range []Tracer{nil, noopParityTracer{}} {
			err := runOpsErr(t, code, TVMConfig{DynamicEnergy: true, Tracer: tracer}, 71+uint64(op-LOG0+2)*EnergyVeryLow)
			if !errors.Is(err, ErrOutOfEnergy) || err.Error() != want {
				t.Fatalf("%s: %v", op, err)
			}
		}
	}
}

func TestJavaExceptionMessages(t *testing.T) {
	if err := runOpsErr(t, []byte{0x0c}, TVMConfig{}, 1000); !errors.Is(err, ErrInvalidOpCode) || err.Error() != "Invalid operation code: opCode[0c];" {
		t.Fatalf("opcode: %v", err)
	}
	err := runOpsErr(t, []byte{byte(PUSH1), 0, byte(SELFDESTRUCT)}, TVMConfig{SelfdestructRestrict: true}, 1000)
	if !errors.Is(err, ErrOutOfEnergy) || err.Error() != "Not enough energy for 'SUICIDE' operation executing: curInvokeEnergyLimit[1000], curOpEnergy[30000], usedEnergy[3]" || SELFDESTRUCT.String() != "SELFDESTRUCT" {
		t.Fatalf("SUICIDE: %v", err)
	}
	in := newTestEVM(t).interpreter
	in.returnData = []byte{1, 2, 3}
	for _, off := range []uint256.Int{{2}, {1, 0, 0, 1}} {
		stack := newStack()
		stack.pushByte(2)
		stack.push(&off)
		stack.pushByte(0)
		_, err = opReturnDataCopy(nil, in, &Contract{Energy: 1000}, newMemory(), stack)
		want := fmt.Sprintf("Illegal RETURNDATACOPY arguments: offset (%064x) + size (%064x) > RETURNDATASIZE (3)", off.ToBig(), 2)
		if !errors.Is(err, ErrReturnDataOutOfBounds) || err.Error() != want {
			t.Fatalf("return data: %v", err)
		}
	}
	for _, fork := range []bool{false, true} {
		tvm, _, _ := newTestTVMForCreate(t, TVMConfig{TransferTrc10: true, MultiSign: true, Constantinople: fork}, nil)
		for _, op := range []OpCode{CALLTOKEN, TOKENBALANCE} {
			for _, overflow := range []bool{false, true} {
				word := uint256.Int{1}
				if overflow {
					word[1] = 1
				}
				stack := newStack()
				if op == CALLTOKEN {
					stack = messageStack(op, callOOMAddr(0x62), 0, 500)
					stack.data[4] = word
				} else {
					stack.pushByte(0)
					stack.push(&word)
				}
				_, err := tvm.interpreter.table[op].execute(nil, tvm.interpreter, &Contract{Energy: 1000}, newMemory(), stack)
				want, kind := "validateForSmartContract failure:not valid token id", ErrInvalidTokenID
				if overflow && !fork {
					want = "BigInteger out of long range"
				}
				if fork && (op == CALLTOKEN || overflow) {
					kind = ErrInvalidTokenIDTransfer
				}
				if !errors.Is(err, kind) || err.Error() != want {
					t.Fatalf("%s fork=%t overflow=%t: %v", op, fork, overflow, err)
				}
			}
		}
	}
}

func TestLastOpIsFrameLocal(t *testing.T) {
	caller, parent, child := callOOMAddr(0xa0), callOOMAddr(0xa1), callOOMAddr(0xa2)
	for _, bad := range []byte{0x0c, byte(PUSH0)} {
		for _, tracer := range []Tracer{nil, noopParityTracer{}} {
			tvm, db, _ := newTestTVMForCreate(t, TVMConfig{Tracer: tracer}, nil)
			db.SetCode(child, []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(SSTORE)})
			db.SetCode(parent, append(auditMessageCall(CALL, child, 0, 1000), bad))
			_, _, err := tvm.Call(caller, parent, nil, 10000, 0)
			if !errors.Is(err, ErrInvalidOpCode) || tvm.interpreter.currentOp != CALL || tvm.interpreter.energyErr != nil {
				t.Fatalf("bad=%x last=%s detail=%v error=%v", bad, tvm.interpreter.currentOp, tvm.interpreter.energyErr, err)
			}
			// The first opcode of a fresh frame cannot inherit that CALL.
			tvm.interpreter.tvmConfig.Deadline = time.Unix(1, 0)
			tvm.interpreter.tvmConfig.EnergyAdjustment = true
			db.SetCode(parent, []byte{bad})
			_, _, err = tvm.Call(caller, parent, nil, 10000, 0)
			if !errors.Is(err, ErrAlreadyTimeOut) || err.Error() != "CPU timeout for 'STOP(TX_LAST_OP)' operation executing" {
				t.Fatalf("fresh lastOp: %v", err)
			}
		}
	}
}

func TestDynamicUsageOnlyOnLoopCompletion(t *testing.T) {
	addr := callOOMAddr(0xa1)
	for _, test := range []struct {
		name  string
		end   []byte
		err   error
		usage int64
	}{
		{"fallthrough", nil, nil, 6},
		{"stop", []byte{byte(STOP)}, nil, 6},
		{"return", []byte{byte(RETURN)}, nil, 6},
		{"revert", []byte{byte(REVERT)}, ErrExecutionReverted, 6},
		{"jump", []byte{byte(JUMP)}, ErrInvalidJump, 0},
		{"invalid", []byte{0x0c}, ErrInvalidOpCode, 0},
		{"write", []byte{byte(TSTORE)}, ErrWriteProtection, 0},
		{"ooe", []byte{byte(PUSH2), 0x40, 0x00, byte(MLOAD)}, ErrOutOfEnergy, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, factor := range []int64{0, 10000} {
				for _, tracer := range []Tracer{nil, noopParityTracer{}} {
					tvm, db, dp := newTestTVMForCreate(t, TVMConfig{DynamicEnergy: true, Cancun: true, Tracer: tracer}, nil)
					db.CreateAccount(addr, corepb.AccountType_Contract)
					cs := types.NewContractState(dp.CurrentCycleNumber())
					cs.SetEnergyFactor(factor)
					if err := db.WriteContractState(addr, cs); err != nil {
						t.Fatal(err)
					}
					tvm.interpreter.readOnly = true
					c := NewContract(addr, addr, 0, 500)
					c.SetCode(addr, append([]byte{byte(PUSH1), 0, byte(PUSH1), 0}, test.end...))
					_, err := tvm.interpreter.Run(c)
					usage := db.ReadContractState(addr).EnergyUsage()
					if !errors.Is(err, test.err) || usage != test.usage {
						t.Fatalf("factor=%d traced=%t usage=%d err=%v", factor, tracer != nil, usage, err)
					}
				}
			}
		})
	}
}

func TestTerminalProgramCounterAndOperands(t *testing.T) {
	for _, op := range []OpCode{RETURN, REVERT} {
		for _, factor := range []int64{10000, 20000} {
			for _, limit := range []uint64{1, 100} {
				tvm, _, _ := newTestTVMForCreate(t, TVMConfig{DynamicEnergy: true}, nil)
				in := tvm.interpreter
				in.factor = factor
				stack := newStack()
				stack.pushByte(32)
				stack.pushByte(0)
				c := &Contract{Energy: limit, Code: []byte{byte(op)}}
				var err error
				if factor == 10000 {
					_, err = in.runBaseEnergy(c, newMemory(), stack, c.Code, 1, in.table, true, nil, 0)
				} else {
					_, err = in.runDynamicEnergy(c, newMemory(), stack, c.Code, 1, in.table, nil, 0)
				}
				if limit == 1 {
					if !errors.Is(err, ErrOutOfEnergy) || stack.pc != 0 || stack.len() != 2 || stack.back(1).Uint64() != 32 {
						t.Fatalf("fault %s pc=%d stack=%v err=%v", op, stack.pc, stack.data, err)
					}
				} else if stack.pc != 1 || stack.len() != 0 || (op == REVERT && err != ErrExecutionReverted) || (op == RETURN && err != nil) {
					t.Fatalf("terminal %s pc=%d stack=%v err=%v", op, stack.pc, stack.data, err)
				}
			}
		}
	}
}

// Expire only after the instruction executed, without sleeping or racing a
// wall clock deadline against the opcode's own pre-execution check.
type expireTerminalTracer struct{ recorderTracer }

func (*expireTerminalTracer) CaptureState(_ uint64, op OpCode, _, _ uint64, scope *ScopeContext, _ []byte, _ int, _ error) {
	if op == REVERT || op == SELFDESTRUCT {
		scope.tvm.interpreter.tvmConfig.Deadline = time.Unix(1, 0)
	}
}

func TestRejectedSelfDestructLastOpAndLogRetention(t *testing.T) {
	for _, op := range []OpCode{SELFDESTRUCT, REVERT} {
		for _, optimized := range []bool{false, true} {
			for _, osaka := range []bool{false, true} {
				cfg := TVMConfig{EnergyAdjustment: true, Freeze: true, SelfdestructRestrict: true, TvmResourceOptimization: optimized, Osaka: osaka, Tracer: &expireTerminalTracer{}}
				tvm, db, _ := newTestTVMForCreate(t, cfg, nil)
				addr := callOOMAddr(0xa1)
				db.CreateAccount(addr, corepb.AccountType_Contract)
				db.FreezeV1Energy(addr, tvmTRXPrecision, 100000)
				db.SetCode(addr, []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(LOG0), byte(PUSH1), 0, byte(PUSH1), 0, byte(op)})
				_, left, err := tvm.Call(callOOMAddr(0xa0), addr, nil, 100000, 0)
				var prt *PostRevertTimeoutError
				name := "SUICIDE"
				if op == REVERT {
					name = "REVERT"
				}
				want := "CPU timeout for '" + name + "(TX_LAST_OP)' operation executing"
				if err == nil || err.Error() != want || errors.As(err, &prt) == optimized || errors.Is(err, ErrAlreadyTimeOut) != optimized || left != 0 || len(tvm.Logs) != map[bool]int{false: 1, true: 0}[osaka] {
					t.Fatalf("%s optimized=%t Osaka=%t left=%d logs=%d err=%T %v", op, optimized, osaka, left, len(tvm.Logs), err, err)
				}
			}
		}
	}
}

func TestDeploymentHashTimeoutLogRetention(t *testing.T) {
	for _, osaka := range []bool{false, true} {
		for _, end := range []byte{byte(STOP), 0xfe} {
			tvm, _, _ := newTestTVMForCreate(t, TVMConfig{ValidateDeploymentHashes: true, Constantinople: true, Osaka: osaka}, nil)
			code := []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(LOG0), end}
			meta := &contractpb.SmartContract{CodeHash: []byte{1}}
			_, _, left, err := tvm.CreateAtWithTokenAndContract(callOOMAddr(0xa0), callOOMAddr(0xa1), code, 100000, 0, 0, 0, meta)
			if err != deploymentHashTimeout || left != 0 || len(tvm.Logs) != map[bool]int{false: 1, true: 0}[osaka] {
				t.Fatalf("Osaka=%t end=%x left=%d logs=%d err=%v", osaka, end, left, len(tvm.Logs), err)
			}
		}
	}
}

func TestPostRevertTimeoutPrecedesDeploymentHashCheck(t *testing.T) {
	cfg := TVMConfig{EnergyAdjustment: true, ValidateDeploymentHashes: true, Constantinople: true, Tracer: &expireTerminalTracer{}}
	tvm, _, _ := newTestTVMForCreate(t, cfg, nil)
	code := []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(LOG0), byte(PUSH1), 1, byte(PUSH1), 0, byte(REVERT)}
	meta := &contractpb.SmartContract{CodeHash: []byte{1}}
	ret, _, left, err := tvm.CreateAtWithTokenAndContract(callOOMAddr(0xa0), callOOMAddr(0xa1), code, 100000, 0, 0, 0, meta)
	var prt *PostRevertTimeoutError
	if !errors.As(err, &prt) || left != 0 || len(ret) != 1 || len(tvm.Logs) != 1 {
		t.Fatalf("left=%d ret=%x logs=%d err=%v", left, ret, len(tvm.Logs), err)
	}
}
