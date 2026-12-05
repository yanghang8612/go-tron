package vm

import (
	"errors"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// TestCrossReview_ECRecover0x01Returns21Byte0x41Prefix verifies opus-vm-act P1-2:
// java-tron 0x01 ECRecover returns new DataWord(21-byte 0x41 || addr), so byte
// 11 of the 32-byte word is 0x41.
func TestCrossReview_ECRecover0x01Returns21Byte0x41Prefix(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	wantAddr := crypto.PubkeyToAddress(&key.PublicKey)
	msg := make([]byte, 32)
	msg[31] = 0x7a
	sig, err := crypto.Sign(msg, key)
	if err != nil {
		t.Fatal(err)
	}
	in := make([]byte, 128)
	copy(in[0:32], msg)
	in[63] = 27 + sig[64]
	copy(in[64:96], sig[0:32])
	copy(in[96:128], sig[32:64])

	out, cost, err := (&ecRecover{}).Run(nullEVM(), zeroCaller, in, 10_000)
	if err != nil || cost != 3000 || len(out) != 32 {
		t.Fatalf("ecRecover: len=%d cost=%d err=%v", len(out), cost, err)
	}
	if out[11] != 0x41 {
		t.Fatalf("ecRecover byte[11] = 0x%02x, want 0x41 (java DataWord(21-byte TRON address))", out[11])
	}
	if tcommon.BytesToAddress(out[11:32]) != wantAddr {
		t.Fatalf("ecRecover addr = %s, want %s", tcommon.BytesToAddress(out[11:32]).Hex(), wantAddr.Hex())
	}
}

// TestCrossReview_BatchValidateSignMalformedSigNeverMatchesZeroWord verifies
// opus-vm-act P1-1 and codex VM #4:
// (a) 0x09 with 65 zero-byte signature and zero address word must return 0.
// (b) 0x09 on non-constant expired deadline returns 32 zero bytes with ok=true, err=nil.
func TestCrossReview_BatchValidateSignMalformedSigNeverMatchesZeroWord(t *testing.T) {
	// ABI encode: hash (32B) | offSigs=96 (32B) | offAddrs=256 (32B) |
	// sigs.len=1 (32B) | sigs[0].off=32 (32B) | sigs[0].len=65 (32B) | sigs[0].data (96B padded) |
	// addrs.len=1 (32B) | addrs[0]=0x00..00 (32B)
	input := make([]byte, 320)
	input[31] = 0x11         // hash
	input[63] = 96           // sigs offset
	input[94] = 1            // addrs offset = 256 (0x0100)
	input[127] = 1           // sigs.length = 1
	input[159] = 32          // sigs[0] offset
	input[191] = 65          // sigs[0] length = 65 (all-zero malformed sig)
	input[287] = 1           // addrs.length = 1 (addrs[0] = 32 zero bytes)

	tvm := &TVM{cfg: TVMConfig{SelfdestructRestrict: true}}
	out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, input, 100_000)
	if err != nil || !ok || len(out) != 32 {
		t.Fatalf("0x09 malformed sig: ok=%v len=%d err=%v", ok, len(out), err)
	}
	if out[0] != 0 {
		t.Fatalf("0x09 matched malformed signature against zero address word: out=%x", out)
	}

	// Non-constant expired deadline must match Java catch(Throwable) -> (32 zero bytes, ok=true, err=nil).
	tvmExpired := &TVM{cfg: TVMConfig{SelfdestructRestrict: true, Deadline: time.Unix(0, 1)}}
	out, _, ok, err = (&batchValidateSign{}).RunWithStatus(tvmExpired, zeroCaller, input, 100_000)
	if err != nil || !ok || len(out) != 32 {
		t.Fatalf("0x09 expired non-constant: ok=%v len=%d err=%v, want (true, 32B zeros, nil)", ok, len(out), err)
	}
	for _, b := range out {
		if b != 0 {
			t.Fatalf("0x09 expired non-constant output not all zero: %x", out)
		}
	}
}

// TestCrossReview_TXLastOpTimeoutOnErrorAndEmptyCode verifies opus-vm-act P1-3
// and codex Act #2:
// (a) Under EnergyAdjustment with expired deadline, top-frame ordinary errors
//     (e.g. INVALID opcode) convert to OUT_OF_TIME at TX_LAST_OP.
// (b) Empty init/runtime code with expired deadline (even with EnergyAdjustment=false)
//     hits implicit STOP deadline check and returns OUT_OF_TIME.
func TestCrossReview_TXLastOpTimeoutOnErrorAndEmptyCode(t *testing.T) {
	st := newWave2StateDB(t)
	caller := tcommon.Address{0x41, 0x01}
	target := tcommon.Address{0x41, 0x02}

	// (a) INVALID opcode 0xFE at Depth==1 with EnergyAdjustment & expired deadline -> ErrOutOfTime.
	tvm := NewTVM(st, state.NewDynamicProperties(), caller, 10, 1000, tcommon.Address{}, 1, TVMConfig{
		EnergyAdjustment: true,
		Deadline:         time.Unix(0, 1),
	})
	tvm.Depth = 1
	c := NewContract(caller, target, 0, 100_000)
	c.SetCode(target, []byte{0xfe})
	if _, err := tvm.interpreter.Run(c); !errors.Is(err, ErrAlreadyTimeOut) {
		t.Fatalf("INVALID with expired deadline + EnergyAdjustment: got %v, want ErrAlreadyTimeOut", err)
	}

	// (b) Empty code with expired deadline and EnergyAdjustment=false -> implicit STOP -> ErrAlreadyTimeOut.
	tvmEmpty := NewTVM(st, state.NewDynamicProperties(), caller, 10, 1000, tcommon.Address{}, 1, TVMConfig{
		EnergyAdjustment: false,
		Deadline:         time.Unix(0, 1),
	})
	tvmEmpty.Depth = 1
	cEmpty := NewContract(caller, target, 0, 100_000)
	cEmpty.SetCode(target, nil)
	if _, err := tvmEmpty.interpreter.Run(cEmpty); !errors.Is(err, ErrAlreadyTimeOut) {
		t.Fatalf("empty bytecode with expired deadline: got %v, want ErrAlreadyTimeOut", err)
	}
}

// TestCrossReview_CallPrecompileInsufficientBalanceDoesNotExpandInMemory verifies
// opus-vm-act P1/P2-4 and codex VM #2 (confirmed on live Java mainnet):
// CALL(gas, 0x02, value=1, in=0, inSize=0x1000, out=0, outSize=0) with zero
// balance must return 0 and leave MSIZE == 0 (NOT 0x1000).
func TestCrossReview_CallPrecompileInsufficientBalanceDoesNotExpandInMemory(t *testing.T) {
	st := newWave2StateDB(t)
	caller := tcommon.Address{0x41, 0x33}
	st.CreateAccount(caller, corepb.AccountType_Contract) // balance = 0

	// Stack args for CALL (pushed reverse): outSize=0, outOff=0, inSize=0x1000, inOff=0, value=1, addr=0x02, gas=5000
	// Then POP call result, MSIZE, PUSH1 0, MSTORE, PUSH1 32, PUSH1 0, RETURN
	code := []byte{
		byte(PUSH1), 0x00, // outSize = 0
		byte(PUSH1), 0x00, // outOff = 0
		byte(PUSH2), 0x10, 0x00, // inSize = 0x1000
		byte(PUSH1), 0x00, // inOff = 0
		byte(PUSH1), 0x01, // value = 1 (> balance 0)
		byte(PUSH1), 0x02, // precompile 0x02 (SHA256)
		byte(PUSH2), 0x13, 0x88, // gas = 5000
		byte(CALL),
		byte(POP),
		byte(MSIZE),
		byte(PUSH1), 0x00,
		byte(MSTORE),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x00,
		byte(RETURN),
	}
	tvm := NewTVM(st, state.NewDynamicProperties(), caller, 10, 1000, tcommon.Address{}, 1, TVMConfig{Constantinople: true})
	c := NewContract(caller, caller, 0, 100_000)
	c.SetCode(caller, code)
	ret, err := tvm.interpreter.Run(c)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if len(ret) != 32 {
		t.Fatalf("return len = %d, want 32", len(ret))
	}
	for i, b := range ret {
		if b != 0 {
			t.Fatalf("MSIZE after unfunded precompile CALL = %x (nonzero at byte %d), want 0 (java mainnet parity)", ret, i)
		}
	}
}
