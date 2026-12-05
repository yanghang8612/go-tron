package vm

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func newWave2StateDB(t *testing.T) *state.StateDB {
	t.Helper()
	db := ethrawdb.NewMemoryDatabase()
	st, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// P0-D3: JUMP and JUMPI must reject targets > math.MaxInt32 (including 2^64 + validPC)
// rather than silently truncating 256-bit stack values to uint64.
func TestWave2_JumpRejectsOver32BitTarget(t *testing.T) {
	// Bytecode: PUSH9 0x01000000000000000b JUMP JUMPDEST(pc=11) STOP
	code := []byte{
		byte(PUSH9), 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0b,
		byte(JUMP),
		byte(JUMPDEST),
		byte(STOP),
	}
	st := newWave2StateDB(t)
	tvm := NewTVM(st, state.NewDynamicProperties(), tcommon.Address{0x41, 1}, 10, 1000, tcommon.Address{}, 1, TVMConfig{})
	c := NewContract(tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}, 0, 100_000)
	c.SetCode(tcommon.Address{0x41, 2}, code)
	_, err := tvm.interpreter.Run(c)
	if !errors.Is(err, ErrInvalidJump) {
		t.Fatalf("JUMP 2^64+11 err = %v, want ErrInvalidJump", err)
	}
}

// P0-D4: RETURNDATACOPY charges copy/memory energy BEFORE bounds checking.
func TestWave2_ReturnDataCopyChargesEnergyBeforeBoundsCheck(t *testing.T) {
	// Bytecode: PUSH1 32 (len) PUSH1 64 (oob dataOffset) PUSH1 0 (memOffset) RETURNDATACOPY
	code := []byte{
		byte(PUSH1), 32,
		byte(PUSH1), 64,
		byte(PUSH1), 0,
		byte(RETURNDATACOPY),
	}
	st := newWave2StateDB(t)
	tvm := NewTVM(st, state.NewDynamicProperties(), tcommon.Address{0x41, 1}, 10, 1000, tcommon.Address{}, 1, TVMConfig{Constantinople: true})
	// 3*PUSH1 = 9 + RETURNDATACOPY base 3 = 12; remaining 1 < memCost(3)+copyCost(3)=6.
	c := NewContract(tcommon.Address{0x41, 1}, tcommon.Address{0x41, 2}, 0, 13)
	c.SetCode(tcommon.Address{0x41, 2}, code)
	_, err := tvm.interpreter.Run(c)
	if !errors.Is(err, ErrOutOfEnergy) {
		t.Fatalf("RETURNDATACOPY OOB with insufficient energy: got %v, want ErrOutOfEnergy", err)
	}
}

// P0-D5: Unfunded CREATE and CREATE2 must not increment tvm.Nonce.
func TestWave2_UnfundedCreateDoesNotIncrementNonce(t *testing.T) {
	st := newWave2StateDB(t)
	caller := tcommon.Address{0x41, 0x09}
	st.CreateAccount(caller, corepb.AccountType_Contract)
	tvm := NewTVM(st, state.NewDynamicProperties(), caller, 10, 1000, tcommon.Address{}, 1, TVMConfig{Constantinople: true})
	before := tvm.Nonce
	if _, _, _, err := tvm.Create(caller, []byte{0x00}, 50_000, 100); !errors.Is(err, ErrInsufficientBalance) {
		t.Fatalf("Create err = %v, want ErrInsufficientBalance", err)
	}
	if tvm.Nonce != before {
		t.Fatalf("Create incremented Nonce from %d to %d on insufficient balance", before, tvm.Nonce)
	}
	if _, _, _, err := tvm.Create2(caller, []byte{0x00}, 50_000, 100, [32]byte{}); !errors.Is(err, ErrInsufficientBalance) {
		t.Fatalf("Create2 err = %v, want ErrInsufficientBalance", err)
	}
	if tvm.Nonce != before {
		t.Fatalf("Create2 incremented Nonce from %d to %d on insufficient balance", before, tvm.Nonce)
	}
}

// P0-D6: UNFREEZEBALANCEV2 for TRON_POWER under AllowNewResourceModel with
// OldTronPowerIsInvalid() must proportionally scale votes instead of clearing all votes.
func TestWave2_UnfreezeV2TronPowerScalesVotesInsteadOfClearing(t *testing.T) {
	st := newWave2StateDB(t)
	dp := state.NewDynamicProperties()
	dp.Set("allow_new_resource_model", 1)
	owner := tcommon.Address{0x41, 0x22}
	sr := tcommon.Address{0x41, 0x33}
	st.CreateAccount(owner, corepb.AccountType_Contract)
	st.InvalidateOldTronPower(owner)
	// Remaining 50 TRX of V2 TRON_POWER after partial unfreeze; existing 100 votes.
	st.AddFreezeV2(owner, corepb.ResourceCode_TRON_POWER, 50*trxPrecision)
	st.SetVotes(owner, []*corepb.Vote{{VoteAddress: sr[:], VoteCount: 100}})

	tvm := NewTVM(st, dp, owner, 10, 1000, tcommon.Address{}, 1, TVMConfig{Vote: true})
	if err := updateTVMVotesAfterUnfreezeV2(tvm, owner, corepb.ResourceCode_TRON_POWER); err != nil {
		t.Fatalf("updateTVMVotesAfterUnfreezeV2: %v", err)
	}
	votes := st.GetVotes(owner)
	if len(votes) != 1 || votes[0].VoteCount != 50 {
		t.Fatalf("votes after TRON_POWER unfreeze = %+v, want single vote of 50", votes)
	}
}

// P0-D7: Under Osaka, short inputs to BatchValidateSign (0x09) and ValidateMultiSign (0x0a)
// must run validAbiEncoding BEFORE len(input) < 96 / 128 checks.
func TestWave2_OsakaShortInputPrecompileOrdering(t *testing.T) {
	tvm := &TVM{cfg: TVMConfig{Osaka: true}}
	short := make([]byte, 32)

	ret9, _, ok9, err9 := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, short, 100_000)
	if err9 != nil || ok9 || len(ret9) != 0 {
		t.Fatalf("Osaka 0x09 short input: ret=%x ok=%v err=%v, want (nil, false, nil)", ret9, ok9, err9)
	}

	retA, _, okA, errA := (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, short, 100_000)
	if errA != nil || okA || len(retA) != 0 {
		t.Fatalf("Osaka 0x0a short input: ret=%x ok=%v err=%v, want (nil, false, nil)", retA, okA, errA)
	}
}

// P0-D8 & P0-D9: VerifyTransferProof rejects legacy 2048B layout on mainnet and current Nile,
// and shieldedParseIntWord saturates >31-bit values to math.MaxInt32 (DataWord.intValueSafe).
func TestWave2_ShieldedLayoutGateAndIntWordSafe(t *testing.T) {
	mainnetTVM := &TVM{GenesisHash: params.MainnetGenesisHash, BlockNumber: 88_000_000}
	if _, _, _, ok := shieldedTransferLayoutForTVM(mainnetTVM, 2048); ok {
		t.Fatal("mainnet must reject legacy 2048B verifyTransferProof layout")
	}
	nileModern := &TVM{GenesisHash: params.NileGenesisHash, BlockNumber: shieldedTRC20NileValueBalanceCutoverBlock}
	if _, _, _, ok := shieldedTransferLayoutForTVM(nileModern, 2048); ok {
		t.Fatal("modern Nile must reject legacy 2048B verifyTransferProof layout")
	}
	nileHist := &TVM{GenesisHash: params.NileGenesisHash, BlockNumber: 6_498_505}
	if _, _, hasVB, ok := shieldedTransferLayoutForTVM(nileHist, 2048); !ok || hasVB {
		t.Fatalf("historical Nile 6,498,505 should accept legacy layout: ok=%v hasVB=%v", ok, hasVB)
	}

	// P0-D9: level = 2^64 + 0 must saturate to math.MaxInt32 (NOT truncate to 0).
	word := make([]byte, 32)
	binary.BigEndian.PutUint64(word[16:24], 1) // 2^64
	got, ok := shieldedParseIntWord(word, 0)
	if !ok || got != math.MaxInt32 {
		t.Fatalf("shieldedParseIntWord(2^64) = (%d, %v), want (%d, true)", got, ok, math.MaxInt32)
	}
}

// P1-16: CALL/CALLTOKEN/CREATE check MAX_DEPTH before endowment overflow, and
// CALLTOKEN checks endowment overflow before invalid tokenID.
func TestWave2_CallDepthAndCallTokenErrorPrecedence(t *testing.T) {
	st := newWave2StateDB(t)
	caller := tcommon.Address{0x41, 0x05}
	target := tcommon.Address{0x41, 0x06}
	st.CreateAccount(caller, corepb.AccountType_Contract)
	st.CreateAccount(target, corepb.AccountType_Contract)

	tvm := NewTVM(st, state.NewDynamicProperties(), caller, 10, 1000, tcommon.Address{}, 1, TVMConfig{
		Constantinople: true,
		MultiSign:      true,
		TransferTrc10:  true,
	})
	// Depth == maxCallDepth+1 triggers MAX_DEPTH graceful push 0 BEFORE endowment overflow.
	tvm.Depth = maxCallDepth + 1
	c := NewContract(caller, caller, 0, 200_000)
	mem := newMemory()
	stack := newStack()
	overflowVal := new(uint256.Int).Lsh(uint256.NewInt(1), 64) // > int64 max
	// opCall stack: [energy, addr, value, inOff, inSz, outOff, outSz] (pushed bottom-to-top)
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	stack.push(uint256.NewInt(0))
	stack.push(overflowVal)
	stack.push(uint256.NewInt(6))
	stack.push(uint256.NewInt(10_000))
	pc := uint64(0)
	if _, err := opCall(&pc, tvm.interpreter, c, mem, stack); err != nil {
		t.Fatalf("opCall at MAX_DEPTH with overflow value: got err=%v, want nil (push 0)", err)
	}
	if top := stack.pop(); !top.IsZero() {
		t.Fatalf("opCall at MAX_DEPTH pushed %s, want 0", top.String())
	}

	// CALLTOKEN with BOTH overflow tokenValue AND invalid tokenID (<= 1_000_000) at Depth=1:
	// 1) To precompile (0x06): endowment overflow raises ErrLegacyEndowmentOutOfRange before invalid tokenID.
	tvm.Depth = 1
	stack2 := newStack()
	// opCallToken stack top-first: gas, addr, tokenValue, tokenId, inOff, inSz, retOff, retSz
	stack2.push(uint256.NewInt(0)) // retSz
	stack2.push(uint256.NewInt(0)) // retOff
	stack2.push(uint256.NewInt(0)) // inSz
	stack2.push(uint256.NewInt(0)) // inOff
	stack2.push(uint256.NewInt(5)) // invalid tokenId <= 1_000_000
	stack2.push(overflowVal)       // overflow tokenValue
	stack2.push(uint256.NewInt(6)) // precompile 0x06
	stack2.push(uint256.NewInt(10_000))
	if _, err := opCallToken(&pc, tvm.interpreter, c, mem, stack2); !errors.Is(err, ErrLegacyEndowmentOutOfRange) {
		t.Fatalf("opCallToken to precompile overflow+badTokenID: got %v, want ErrLegacyEndowmentOutOfRange", err)
	}
	// 2) To normal address (0x66): endowment overflow raises ErrEndowmentOutOfRange before invalid tokenID.
	stack3 := newStack()
	stack3.push(uint256.NewInt(0))
	stack3.push(uint256.NewInt(0))
	stack3.push(uint256.NewInt(0))
	stack3.push(uint256.NewInt(0))
	stack3.push(uint256.NewInt(5))
	stack3.push(overflowVal)
	stack3.push(uint256.NewInt(0x66))
	stack3.push(uint256.NewInt(10_000))
	if _, err := opCallToken(&pc, tvm.interpreter, c, mem, stack3); !errors.Is(err, ErrEndowmentOutOfRange) {
		t.Fatalf("opCallToken to contract overflow+badTokenID: got %v, want ErrEndowmentOutOfRange", err)
	}
}
