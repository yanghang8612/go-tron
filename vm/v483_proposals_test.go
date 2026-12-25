package vm

import (
	"bytes"
	"errors"
	"math/big"
	"testing"
	"time"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestV483_Proposal100PrecompileStrictECDSA(t *testing.T) {
	hash := ethcrypto.Keccak256([]byte("v483-precompile-strict-ecdsa"))
	curve := ethcrypto.S256()

	// Construct point-at-infinity signature: r = Gx, s = e mod N, v = 27 + (Gy & 1).
	v := byte(27)
	if curve.Params().Gy.Bit(0) == 1 {
		v = 28
	}
	input := make([]byte, 128)
	copy(input[0:32], hash)
	input[63] = v
	curve.Params().Gx.FillBytes(input[64:96])
	new(big.Int).Mod(new(big.Int).SetBytes(hash), curve.Params().N).FillBytes(input[96:128])

	// Pre-Proposal 100: 0x01 ECRecover returns non-empty legacy ghost address.
	tvmLegacy, _, _ := newTestTVMWithDB(t)
	tvmLegacy.cfg.StrictEcdsaValidation = false
	outLegacy, _, err := (&ecRecover{}).Run(tvmLegacy, tcommon.Address{}, input, 100_000)
	if err != nil {
		t.Fatalf("legacy ecRecover err: %v", err)
	}
	if len(outLegacy) != 32 || bytes.Equal(outLegacy, make([]byte, 32)) {
		t.Fatalf("legacy ecRecover expected ghost address, got %x", outLegacy)
	}

	// Post-Proposal 100: 0x01 ECRecover rejects point-at-infinity (returns empty slice).
	tvmStrict, _, _ := newTestTVMWithDB(t)
	tvmStrict.cfg.StrictEcdsaValidation = true
	outStrict, _, err := (&ecRecover{}).Run(tvmStrict, tcommon.Address{}, input, 100_000)
	if err != nil {
		t.Fatalf("strict ecRecover err: %v", err)
	}
	if len(outStrict) != 0 {
		t.Fatalf("strict ecRecover expected empty output for infinity sig, got %x", outStrict)
	}

	// Valid high-S signature MUST still succeed under Proposal 100.
	priv, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	wantAddr := crypto.PubkeyToAddress(&priv.PublicKey)
	sig, err := ethcrypto.Sign(hash, priv)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	highS := new(big.Int).Sub(curve.Params().N, new(big.Int).SetBytes(sig[32:64]))
	highInput := make([]byte, 128)
	copy(highInput[0:32], hash)
	highInput[63] = 27 + (sig[64] ^ 1)
	copy(highInput[64:96], sig[0:32])
	highS.FillBytes(highInput[96:128])

	outHigh, _, err := (&ecRecover{}).Run(tvmStrict, tcommon.Address{}, highInput, 100_000)
	if err != nil {
		t.Fatalf("strict ecRecover high-S err: %v", err)
	}
	if len(outHigh) != 32 || !bytes.Equal(outHigh[12:32], wantAddr[1:21]) {
		t.Fatalf("strict ecRecover high-S = %x, want %x", outHigh, wantAddr[1:21])
	}
}

func TestV483_Proposal103VotePowerOptimization(t *testing.T) {
	// 1. opFreeze initializes oldTronPower when TvmVotePowerOptimization && AllowNewResourceModel.
	tvm, statedb, dp := newNonceTVM(t, TVMConfig{
		Freeze:                   true,
		Vote:                     true,
		TvmVotePowerOptimization: true,
	})
	dp.SetAllowNewResourceModel(true)
	owner := nonceAddr(0x41)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 50*tvmTRXPrecision)
	// Seed 5 TRX V1 expired bandwidth freeze BEFORE opFreeze so legacyTronPower == 5 TRX (> 0)
	// while oldTronPower is still uninitialized (0).
	statedb.FreezeV1Bandwidth(owner, 5*tvmTRXPrecision, tvm.Timestamp-1)
	if !statedb.GetAccount(owner).OldTronPowerIsNotInitialized() {
		t.Fatalf("expected initial oldTronPower not initialized, got %d", statedb.GetAccount(owner).OldTronPower())
	}
	got := callFreeze(t, tvm, owner, owner, uint256.NewInt(uint64(10*tvmTRXPrecision)), 1)
	if got != 1 {
		t.Fatalf("opFreeze = %d, want 1", got)
	}
	if gotOld := statedb.GetAccount(owner).OldTronPower(); gotOld != 5*tvmTRXPrecision {
		t.Fatalf("after opFreeze oldTronPower = %d, want %d", gotOld, 5*tvmTRXPrecision)
	}

	// 2. opUnfreeze: invalid unfreeze must NOT mutate oldTronPower, while valid unfreeze
	// invalidates oldTronPower (-1).
	badRecv := nonceAddr(0x42)
	gotUnfBad, err := callUnfreeze(t, tvm, owner, badRecv, 0)
	if err != nil || gotUnfBad != 0 {
		t.Fatalf("invalid opUnfreeze = (%d, %v), want (0, nil)", gotUnfBad, err)
	}
	if gotOld := statedb.GetAccount(owner).OldTronPower(); gotOld != 5*tvmTRXPrecision {
		t.Fatalf("failed opUnfreeze mutated oldTronPower to %d, want %d", gotOld, 5*tvmTRXPrecision)
	}
	// Valid unfreeze -> invalidates oldTronPower (-1).
	gotUnfOK, err := callUnfreeze(t, tvm, owner, owner, 0)
	if err != nil || gotUnfOK != 1 {
		t.Fatalf("valid opUnfreeze = (%d, %v), want (1, nil)", gotUnfOK, err)
	}
	if !statedb.GetAccount(owner).OldTronPowerIsInvalid() {
		t.Fatalf("valid opUnfreeze oldTronPower = %d, want invalid (-1)", statedb.GetAccount(owner).OldTronPower())
	}
}

func TestV483_Proposal104SelfdestructFrozenV2WeightAndVoteWitnessAndCreateRevertEF(t *testing.T) {
	// 1. SELFDESTRUCT transferFrozenV2BalanceToInheritor reconciles fractional TRX
	// weight rounding globally when TvmResourceOptimization is enabled (TIP-945).
	tvm, statedb, dp := newNonceTVM(t, TVMConfig{
		StakingV2:               true,
		TvmResourceOptimization: true,
	})
	owner := nonceAddr(0x51)
	inheritor := nonceAddr(0x52)
	statedb.CreateAccount(owner, corepb.AccountType_Contract)
	statedb.CreateAccount(inheritor, corepb.AccountType_Normal)
	// Owner has 0.6 TRX frozen V2 (weight 0), inheritor has 0.6 TRX frozen V2 (weight 0).
	// Combined = 1.2 TRX (weight 1) -> global TotalNetWeight must increase by +1!
	statedb.AddFreezeV2(owner, corepb.ResourceCode_BANDWIDTH, 600_000)
	statedb.AddFreezeV2(inheritor, corepb.ResourceCode_BANDWIDTH, 600_000)
	dp.SetTotalNetWeight(100)

	tvm.transferFrozenV2BalanceToInheritor(owner, inheritor)
	if got := dp.TotalNetWeight(); got != 101 {
		t.Fatalf("TotalNetWeight after fractional V2 merge = %d, want 101", got)
	}

	// 2. opVoteWitness rejects internal transaction on n != amountN and on n > 30 under Proposal 104.
	tvmVote, statedbVote, _ := newNonceTVM(t, TVMConfig{
		Vote:                    true,
		EnergyAdjustment:        true,
		TvmResourceOptimization: true,
	})
	caller := nonceAddr(0x53)
	statedbVote.CreateAccount(caller, corepb.AccountType_Normal)
	mem := newMemory()
	// n = 1, amountN = 2 -> memory lengths match their parameters (1 vs 2),
	// so n != amountN must fail (push 0) and mark internalTx Rejected under Proposal 104.
	mem.set32(0, uint256.NewInt(1))
	mem.set32(64, uint256.NewInt(2))
	gotMismatch, err := callVoteWitness(t, tvmVote, caller, mem,
		uint256.NewInt(0), uint256.NewInt(1),
		uint256.NewInt(64), uint256.NewInt(2), 1_000_000)
	if err != nil || gotMismatch != 0 {
		t.Fatalf("voteWitness mismatch = (%d, %v), want (0, nil)", gotMismatch, err)
	}
	if len(tvmVote.InternalTransactions) == 0 || !tvmVote.InternalTransactions[len(tvmVote.InternalTransactions)-1].Rejected {
		t.Fatal("expected internal transaction to be marked Rejected on n != amountN under Proposal 104")
	}

	// n = 31 (> 30) -> early reject before vote-array parsing (even without 31 words initialized).
	mem31 := newMemory()
	mem31.set32(0, uint256.NewInt(31))
	mem31.set32(64, uint256.NewInt(31))
	gotTooMany, err := callVoteWitness(t, tvmVote, caller, mem31,
		uint256.NewInt(0), uint256.NewInt(31),
		uint256.NewInt(64), uint256.NewInt(31), 1_000_000)
	if err != nil || gotTooMany != 0 {
		t.Fatalf("voteWitness n=31 = (%d, %v), want (0, nil)", gotTooMany, err)
	}
	if !tvmVote.InternalTransactions[len(tvmVote.InternalTransactions)-1].Rejected {
		t.Fatal("expected internal transaction to be marked Rejected on n > 30 under Proposal 104")
	}

	// 3. #7105: Nested CREATE returning REVERT(0xEF01):
	//    - Pre-104 (London=true, TvmResourceOptimization=false): converted to ErrInvalidCode,
	//      energyLeft=0, empty returndata.
	//    - Post-104 (London=true, TvmResourceOptimization=true): preserves ErrExecutionReverted,
	//      retains returndata 0xEF01, and refunds remaining energy.
	// Initcode: PUSH2 0xEF01 PUSH1 0x00 MSTORE PUSH1 0x02 PUSH1 0x1E REVERT
	initCode := []byte{
		0x61, 0xef, 0x01, // PUSH2 0xEF01
		0x60, 0x00, // PUSH1 0
		0x52,       // MSTORE
		0x60, 0x02, // PUSH1 2
		0x60, 0x1e, // PUSH1 30
		0xfd, // REVERT
	}

	runNestedCreate := func(opt bool) ([]byte, uint64, error) {
		tvmC, sdbC, _ := newNonceTVM(t, TVMConfig{
			Constantinople:          true,
			London:                  true,
			TvmResourceOptimization: opt,
		})
		factory := nonceAddr(0x55)
		sdbC.CreateAccount(factory, corepb.AccountType_Contract)
		tvmC.Depth = 1 // nested CREATE
		ret, _, left, err := tvmC.Create(factory, initCode, 50_000, 0)
		return ret, left, err
	}

	retPre, leftPre, errPre := runNestedCreate(false)
	if errPre != ErrInvalidCode || leftPre != 0 || len(retPre) != 0 {
		t.Fatalf("pre-104 nested CREATE REVERT(0xEF) = (ret=%x, left=%d, err=%v), want (empty, 0, ErrInvalidCode)",
			retPre, leftPre, errPre)
	}

	retPost, leftPost, errPost := runNestedCreate(true)
	if errPost != ErrExecutionReverted || leftPost == 0 || !bytes.Equal(retPost, []byte{0xef, 0x01}) {
		t.Fatalf("post-104 nested CREATE REVERT(0xEF) = (ret=%x, left=%d, err=%v), want (ef01, >0, ErrExecutionReverted)",
			retPost, leftPost, errPost)
	}

	// 4. Post-104 TX_LAST_OP REVERT timeout preserves HReturn while mapping to ErrAlreadyTimeOut,
	//    and empty initcode nested CREATE does not trigger spurious post-runContract timeout.
	tvmTimeout, sdbTimeout, _ := newNonceTVM(t, TVMConfig{
		Constantinople:          true,
		London:                  true,
		EnergyAdjustment:        true,
		TvmResourceOptimization: true,
		Deadline:                time.Now().Add(-time.Second),
	})
	callerTO := nonceAddr(0x66)
	calleeTO := nonceAddr(0x67)
	sdbTimeout.CreateAccount(callerTO, corepb.AccountType_Normal)
	sdbTimeout.CreateAccount(calleeTO, corepb.AccountType_Contract)
	sdbTimeout.SetCode(calleeTO, initCode) // returns REVERT(0xEF01)
	// Empty initcode nested CREATE with expired deadline must NOT throw CPU timeout.
	tvmTimeout.Depth = 1
	_, _, _, errEmpty := tvmTimeout.Create(callerTO, nil, 50_000, 0)
	if errors.Is(errEmpty, ErrAlreadyTimeOut) {
		t.Fatalf("empty initcode nested CREATE triggered spurious timeout: %v", errEmpty)
	}
	// Top-level REVERT hitting TX_LAST_OP timeout preserves HReturn (via postTerminalOutOfTimeError).
	tvmLastOp, sdbLastOp, _ := newNonceTVM(t, TVMConfig{
		Constantinople:          true,
		London:                  true,
		EnergyAdjustment:        true,
		TvmResourceOptimization: true,
		Deadline:                time.Now().Add(5 * time.Millisecond),
		Tracer:                  &expireOnOpTracer{target: REVERT, sleep: 10 * time.Millisecond},
	})
	sdbLastOp.CreateAccount(callerTO, corepb.AccountType_Normal)
	sdbLastOp.CreateAccount(calleeTO, corepb.AccountType_Contract)
	sdbLastOp.SetCode(calleeTO, initCode) // PUSH2 0xEF01, PUSH1 0, MSTORE, PUSH1 2, PUSH1 30, REVERT
	retLastOp, leftLastOp, errLastOp := tvmLastOp.Call(callerTO, calleeTO, nil, 50_000, 0)
	if !errors.Is(errLastOp, ErrAlreadyTimeOut) || leftLastOp != 0 || !bytes.Equal(retLastOp, []byte{0xef, 0x01}) {
		t.Fatalf("post-104 TX_LAST_OP REVERT = (ret=%x, left=%d, err=%v), want (ef01, 0, ErrAlreadyTimeOut)", retLastOp, leftLastOp, errLastOp)
	}
}

type expireOnOpTracer struct {
	target OpCode
	sleep  time.Duration
}

func (e *expireOnOpTracer) CaptureStart(from, to tcommon.Address, create bool, input []byte, energy uint64, value int64) {
}
func (e *expireOnOpTracer) CaptureEnter(typ OpCode, from, to tcommon.Address, input []byte, energy uint64, value int64) {
}
func (e *expireOnOpTracer) CaptureExit(output []byte, energyUsed uint64, err error) {}
func (e *expireOnOpTracer) CaptureState(pc uint64, op OpCode, energy, cost uint64, scope *ScopeContext, rData []byte, depth int, err error) {
	if op == e.target {
		time.Sleep(e.sleep)
	}
}
func (e *expireOnOpTracer) CaptureFault(pc uint64, op OpCode, energy, cost uint64, scope *ScopeContext, depth int, err error) {
}
func (e *expireOnOpTracer) CaptureEnd(output []byte, energyUsed uint64, err error) {}

func callUnfreeze(t *testing.T, tvm *TVM, caller, receiver tcommon.Address, resType uint64) (uint64, error) {
	t.Helper()
	stack := newStack()
	stack.push(new(uint256.Int).SetBytes(receiver.Bytes()))
	stack.push(uint256.NewInt(resType))
	contract := NewContract(caller, caller, 0, 100_000)
	if _, err := opUnfreeze(nil, tvm.interpreter, contract, nil, stack); err != nil {
		return 0, err
	}
	val := stack.pop()
	return val.Uint64(), nil
}
