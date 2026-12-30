package vm

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// Stack arguments are supplied in push order. Leave the token word and
// output offset accessible for tests of Java's different narrowing rules.
func messageStack(op OpCode, target tcommon.Address, value, energy uint64) *Stack {
	st := newStack()
	for range 4 {
		st.pushByte(0)
	}
	if op == CALLTOKEN {
		st.push(uint256.NewInt(1000001))
	}
	if op == CALL || op == CALLCODE || op == CALLTOKEN {
		st.push(uint256.NewInt(value))
	}
	word := addressToUint256(target)
	st.push(&word)
	st.push(uint256.NewInt(energy))
	return st
}

func TestPrecompileOutputUsesJavaInt(t *testing.T) {
	owner := callOOMAddr(0x61)
	digest := sha256.Sum256(nil)
	for _, op := range []OpCode{CALL, CALLCODE, STATICCALL, DELEGATECALL, CALLTOKEN} {
		t.Run(op.String(), func(t *testing.T) {
			tvm, _, _ := newTestTVMForCreate(t, TVMConfig{TransferTrc10: true}, nil)
			for _, off := range []uint64{1<<32 + 32, 1 << 35} {
				stack := messageStack(op, callOOMAddr(2), 0, 1000)
				stack.data[1] = uint256.Int{off, 0, 0, 1}
				mem := newMemory()
				c := NewContract(owner, owner, 0, 2000)
				_, err := tvm.interpreter.table[op].execute(nil, tvm.interpreter, c, mem, stack)
				start := int(uint32(off))
				if err != nil || stack.peek().Uint64() != 1 || mem.len() != start+32 || !bytes.Equal(mem.store[start:], digest[:]) {
					t.Fatalf("off=%d size=%d data=%x err=%v", off, mem.len(), mem.store, err)
				}
				if c.EnergyUsed != EnergyCall+60 || c.Energy+c.EnergyUsed != 2000 {
					t.Fatalf("legacy output billed: used=%d left=%d", c.EnergyUsed, c.Energy)
				}
			}
		})
	}
	mem := newMemory()
	in := &Interpreter{}
	if err := in.writeCallReturn(mem, true, errPrecompileFailure, 1<<32+32, 0, digest[:]); err != nil || mem.len() != 64 || !bytes.Equal(mem.store[32:], digest[:]) {
		t.Fatalf("failure payload: %x, %v", mem.store, err)
	}
	for _, size := range []uint64{maxJavaWordAlignedMemoryBytes + 1, 1 << 63, math.MaxUint64} {
		if mem.resize(size) || mem.len() != 64 {
			t.Fatalf("invalid resize %d", size)
		}
	}
}

func TestPrecompileOutputBoundsFailOnlyCaller(t *testing.T) {
	owner, child := callOOMAddr(0x61), callOOMAddr(0x62)
	for _, off := range []uint32{1 << 31, math.MaxInt32, maxJavaWordAlignedMemoryBytes - 31} {
		tvm, db, _ := newTestTVMForCreate(t, TVMConfig{}, nil)
		// CALL sha256 with an empty output region. A signed address, end
		// overflow or word-rounding overflow faults the child.
		code := []byte{byte(PUSH1), 0, byte(PUSH4), byte(off >> 24), byte(off >> 16), byte(off >> 8), byte(off),
			byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 2, byte(PUSH2), 3, 232, byte(CALL), byte(STOP)}
		db.SetCode(child, code)
		frame := NewContract(owner, child, 0, 5000)
		frame.SetCode(child, code)
		if _, err := tvm.interpreter.Run(frame); err != errPrecompileOutputBounds || frame.Energy != 0 || frame.EnergyUsed != 5000 {
			t.Fatalf("faulting frame: left=%d used=%d err=%v", frame.Energy, frame.EnergyUsed, err)
		}
		if _, left, err := tvm.Call(owner, child, nil, 5000, 0); !errors.Is(err, errPrecompileOutputBounds) || isFatalVMError(err) || left != 0 {
			t.Fatalf("offset %x: left=%d err=%v", off, left, err)
		}
		parent := append(auditMessageCall(CALL, child, 0, 5000), byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN))
		db.SetCode(owner, parent)
		got, left, err := tvm.Call(callOOMAddr(0x63), owner, nil, 10000, 0)
		if err != nil || !bytes.Equal(got, make([]byte, 32)) || left != 10000-5000-7*3-EnergyCall-12 {
			t.Fatalf("parent offset %x: ret=%x left=%d err=%v", off, got, left, err)
		}
		tvm.interpreter.tvmConfig.SelfdestructRestrict = true
		if _, _, err := tvm.Call(owner, child, nil, 5000, 0); err != nil {
			t.Fatalf("restricted output: %v", err)
		}
	}
}

func TestCallFamilySingleChargeAndReservation(t *testing.T) {
	owner, target := callOOMAddr(0x61), callOOMAddr(0x62)
	for _, op := range []OpCode{CALL, CALLCODE, DELEGATECALL, STATICCALL, CALLTOKEN} {
		t.Run(op.String(), func(t *testing.T) {
			for _, size := range []uint64{0, 32} {
				tvm, _, _ := newTestTVMForCreate(t, TVMConfig{DynamicEnergy: true, TransferTrc10: true}, nil)
				in := tvm.interpreter
				in.factor = 15000
				stack := messageStack(op, target, 0, 1000)
				stack.data[0].SetUint64(size)
				// 40 * 1.5 = 60, or floor((40+3) * 1.5) = 64.
				total := uint64(60)
				if size != 0 {
					total = 64
				}
				c := NewContract(owner, owner, 0, total-1)
				_, err := in.table[op].execute(nil, in, c, newMemory(), stack)
				want := fmt.Sprintf("Not enough energy for '%s' operation executing: opEnergy[%d], programEnergy[%d]", op, total, total-1)
				if !errors.Is(err, ErrOutOfEnergy) || err.Error() != want || c.Energy != total-1 || c.EnergyUsed != 0 || in.rawEnergyUsed != 0 || tvm.EnergyPenaltyTotal != 0 {
					t.Fatalf("size=%d left=%d used=%d raw=%d penalty=%d err=%v", size, c.Energy, c.EnergyUsed, in.rawEnergyUsed, tvm.EnergyPenaltyTotal, err)
				}
			}
			tvm, _, _ := newTestTVMForCreate(t, TVMConfig{TransferTrc10: true, Compatibility: true, Deadline: time.Unix(1, 0)}, nil)
			in := tvm.interpreter
			c := NewContract(owner, owner, 0, EnergyCall+6400)
			c.Version = 1
			_, err := in.table[op].execute(nil, in, c, newMemory(), messageStack(op, target, 0, 7000))
			if !errors.Is(err, ErrAlreadyTimeOut) || c.Energy != 100 || c.EnergyUsed != EnergyCall+6300 {
				t.Fatalf("deadline before reservation: left=%d used=%d err=%v", c.Energy, c.EnergyUsed, err)
			}
			if op == CALL || op == CALLTOKEN {
				in.tvmConfig.Deadline = time.Time{}
				in.readOnly = true
				c = NewContract(owner, owner, 0, 50000)
				_, err = in.table[op].execute(nil, in, c, newMemory(), messageStack(op, target, 1, 7000))
				if !errors.Is(err, ErrWriteProtection) || c.EnergyUsed != EnergyCall+EnergyCallValueTx+EnergyCallNewAcct+7000 {
					t.Fatalf("static reservation: used=%d err=%v", c.EnergyUsed, err)
				}
			}
		})
	}
}

func TestRefundPreservesInvokeLimit(t *testing.T) {
	owner, target := callOOMAddr(0x61), callOOMAddr(0x62)
	for _, op := range []OpCode{CALL, CALLCODE, CALLTOKEN, DELEGATECALL, STATICCALL, CREATE, CREATE2} {
		t.Run(op.String(), func(t *testing.T) {
			tvm, db, _ := newTestTVMForCreate(t, TVMConfig{TransferTrc10: true, Constantinople: true, MultiSign: true}, nil)
			db.CreateAccount(target, corepb.AccountType_Normal)
			db.AddBalance(owner, 10)
			db.AddTRC10Balance(owner, 1000001, 10)
			issueTestToken(t, db, 1000001)
			st := messageStack(op, target, 1, 2000)
			want := EnergyCall
			if op == CALL || op == CALLCODE || op == CALLTOKEN {
				want += EnergyCallValueTx - EnergyCallStipend
			}
			if op == CREATE || op == CREATE2 {
				st = newStack()
				for range tvm.interpreter.table[op].minStack {
					st.pushByte(0)
				}
				want = EnergyCreate
			}
			c := NewContract(owner, owner, 0, 100000)
			_, err := tvm.interpreter.table[op].execute(nil, tvm.interpreter, c, newMemory(), st)
			if err != nil || st.peek().IsZero() || c.EnergyUsed != want || c.Energy+c.EnergyUsed != 100000 {
				t.Fatalf("left=%d used=%d err=%v", c.Energy, c.EnergyUsed, err)
			}
			detail := newOutOfEnergyError(ADD, c, 3, 0, false).(outOfEnergyError)
			if detail.invokeLimit != 100000 || detail.usedEnergy != want {
				t.Fatal(detail)
			}
		})
	}
}

func TestCallTokenSignedLowLongAndFullWord(t *testing.T) {
	owner, target := callOOMAddr(0x61), callOOMAddr(0x62)
	for _, id := range []uint256.Int{{0, 1}, {1000001, 0, 1}, {1 << 63, 1}} {
		tvm, db, _ := newTestTVMForCreate(t, TVMConfig{TransferTrc10: true}, nil)
		db.SetCode(target, []byte{byte(CALLTOKENID), byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN)})
		db.AddBalance(owner, 10)
		value := uint64(0)
		want := id
		if id.Uint64() == 0 {
			value = 1
			want.Clear()
		}
		stack := messageStack(CALLTOKEN, target, value, 10000)
		stack.data[0].SetUint64(32)
		stack.data[4] = id
		mem := newMemory()
		_, err := opCallToken(nil, tvm.interpreter, NewContract(owner, owner, 0, 100000), mem, stack)
		wantWord := want.Bytes32()
		if err != nil || stack.peek().Uint64() != 1 || !bytes.Equal(mem.store, wantWord[:]) || db.GetBalance(target) != int64(value) {
			t.Fatalf("word=%x result=%x balance=%d err=%v", id.Bytes32(), mem.store, db.GetBalance(target), err)
		}
	}
	tvm, db, _ := newTestTVMForCreate(t, TVMConfig{TransferTrc10: true}, nil)
	db.CreateAccount(target, corepb.AccountType_Normal)
	if _, left, err := tvm.CallToken(owner, target, nil, 5000, 0, -1, 1); !errors.Is(err, ErrInsufficientBalance) || left != 5000 {
		t.Fatalf("unfunded negative token: left=%d err=%v", left, err)
	}
	db.SetTRC10Balance(owner, -1, 1)
	if _, _, err := tvm.CallToken(owner, target, nil, 5000, 0, -1, 1); !errors.Is(err, ErrValidateForSmartContract) || err.Error() != "validateForSmartContract failure:not valid token id" {
		t.Fatalf("funded negative token: %v", err)
	}
}

func TestCallTokenAssetAndPrecompileValidation(t *testing.T) {
	owner := callOOMAddr(0x61)
	for _, fork := range []bool{false, true} {
		for _, precompile := range []bool{false, true} {
			tvm, db, _ := newTestTVMForCreate(t, TVMConfig{Constantinople: fork, TransferTrc10: true}, nil)
			target := callOOMAddr(0x62)
			if precompile {
				target = callOOMAddr(2)
			}
			db.CreateAccount(target, corepb.AccountType_Normal)
			db.SetTRC10Balance(owner, 1000001, 5)
			tvm.Depth = 1
			for _, reason := range []string{"No asset !", "long overflow"} {
				if reason == "long overflow" {
					issueTestToken(t, db, 1000001)
					db.SetTRC10Balance(target, 1000001, math.MaxInt64)
				}
				_, left, err := tvm.CallToken(owner, target, nil, 5000, 0, 1000001, 1)
				want, wantErr, wantLeft := "validateForSmartContract failure:"+reason, ErrValidateForSmartContract, uint64(0)
				if fork && !precompile {
					want, wantErr, wantLeft = "transfer trc10 failed: "+reason, ErrTokenTransferFailed, 5000
				}
				if !errors.Is(err, wantErr) || err.Error() != want || left != wantLeft || db.GetTRC10Balance(owner, 1000001) != 5 {
					t.Fatalf("fork=%t precompile=%t left=%d err=%v want %s", fork, precompile, left, err, want)
				}
			}
		}
	}
}
