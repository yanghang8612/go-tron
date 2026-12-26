package vm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestDeepReview_MSIZERoundsUpTo32ByteWords(t *testing.T) {
	// EXEC-CRIT-01: MSTORE8(0, 1); MSIZE must push 32 (not 1), and CALL with
	// non-32B retSize=4 must expand MSIZE to 32 across all 3 interpreter loops.
	code := []byte{
		byte(PUSH1), 0x01,
		byte(PUSH1), 0x00,
		byte(MSTORE8),
		byte(MSIZE),
		byte(PUSH1), 0x20,
		byte(MSTORE),
		byte(PUSH1), 0x20,
		byte(PUSH1), 0x20,
		byte(RETURN),
	}
	caller := tcommon.Address{0x41, 0x11}
	target := tcommon.Address{0x41, 0x22}

	for _, tc := range []struct {
		name      string
		dynamic   bool
		penalized bool
		traced    bool
	}{
		{"base_loop", false, false, false},
		{"dynamic_1x_loop", true, false, false},
		{"dynamic_penalized_loop", true, true, false},
		{"traced_loop", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := TVMConfig{DynamicEnergy: tc.dynamic}
			if tc.traced {
				cfg.Deadline = time.Now().Add(time.Minute)
			}
			tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
			sdb.CreateAccount(caller, corepb.AccountType_Normal)
			sdb.CreateAccount(target, corepb.AccountType_Contract)
			sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes()})
			sdb.SetCode(target, code)
			if tc.dynamic && tvm.DynProps != nil {
				tvm.DynProps.SetAllowDynamicEnergy(true)
				tvm.DynProps.SetCurrentCycleNumber(1)
				tvm.DynProps.SetDynamicEnergyThreshold(100)
				tvm.DynProps.SetDynamicEnergyIncreaseFactor(2000)
				tvm.DynProps.SetDynamicEnergyMaxFactor(10000)
				if tc.penalized {
					cs := types.NewContractState(1)
					cs.SetEnergyFactor(5000)
					if err := sdb.WriteContractState(target, cs); err != nil {
						t.Fatal(err)
					}
				}
			}
			ret, _, err := tvm.Call(caller, target, nil, 1_000_000, 0)
			if err != nil {
				t.Fatalf("Call err: %v", err)
			}
			if len(ret) != 32 || binary.BigEndian.Uint64(ret[24:32]) != 32 {
				t.Fatalf("MSIZE after MSTORE8(0,1) = %x, want 32", ret)
			}
		})
	}
}

func TestDeepReview_VoteWitnessDeferredResizeAnd32BitBounds(t *testing.T) {
	// EXEC-CRIT-02:
	// 1) Live Osaka: n != amountN early return leaves MSIZE at 64 (two header words), not 384.
	t.Run("osaka_early_return_keeps_msize_64", func(t *testing.T) {
		cfg := TVMConfig{Vote: true, EnergyAdjustment: true, Osaka: true, TvmResourceOptimization: true}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x01}
		target := tcommon.Address{0x41, 0x02}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(target, corepb.AccountType_Contract)
		sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes()})
		// Store length 5 at mem[0], length 1 at mem[32], then call VOTEWITNESS(wOff=0, wCnt=5, aOff=32, aCnt=1);
		// return MSIZE at mem[0].
		// Stack top->bottom for VOTEWITNESS: wOff, wCnt, aOff, aCnt -> push aCnt, aOff, wCnt, wOff!
		// Wait: let's check opVoteWitness stack pop order:
		// amountCount, amountOffset, witnessCount, witnessOffset? Let's verify via opVoteWitness!
		code := []byte{
			byte(PUSH1), 0x05, byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x01, byte(PUSH1), 0x20, byte(MSTORE),
			byte(PUSH1), 0x00, // witnessOffset (top)
			byte(PUSH1), 0x05, // witnessCount
			byte(PUSH1), 0x20, // amountOffset
			byte(PUSH1), 0x01, // amountCount
			byte(VOTEWITNESS),
			byte(POP),
			byte(MSIZE),
			byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
		}
		// Wait: check opVoteWitness stack pop order! Let's check below if pop order is reversed.
		sdb.SetCode(target, code)
		ret, _, err := tvm.Call(caller, target, nil, 1_000_000, 0)
		if err != nil {
			t.Fatalf("VOTEWITNESS mismatch early return err: %v", err)
		}
		if got := binary.BigEndian.Uint64(ret[24:32]); got != 64 {
			t.Fatalf("MSIZE after early-return VOTEWITNESS = %d, want 64", got)
		}
	})

	// 2) Pre-Osaka EnergyAdjustment wrap: MSTORE(0, 0x7fffffff); VOTEWITNESS(0, 1<<251, 0, 1<<251)
	// must NOT allocate 17.18 GiB or panic; must push 0 cleanly.
	t.Run("pre_osaka_wrap_no_17gib_oom", func(t *testing.T) {
		cfg := TVMConfig{Vote: true, EnergyAdjustment: true, Osaka: false}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x01}
		target := tcommon.Address{0x41, 0x02}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(target, corepb.AccountType_Contract)
		sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes()})

		var wrapCnt [32]byte
		wrapCnt[0] = 0x08 // 1 << 251
		var code []byte
		code = append(code, byte(PUSH4), 0x7f, 0xff, 0xff, 0xff, byte(PUSH1), 0x00, byte(MSTORE))
		code = append(code, byte(PUSH1), 0x00) // witnessOffset
		code = append(code, byte(PUSH32))
		code = append(code, wrapCnt[:]...)     // witnessCount
		code = append(code, byte(PUSH1), 0x00) // amountOffset
		code = append(code, byte(PUSH32))
		code = append(code, wrapCnt[:]...) // amountCount
		code = append(code, byte(VOTEWITNESS))
		code = append(code, byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN))
		sdb.SetCode(target, code)

		ret, _, err := tvm.Call(caller, target, nil, 1_000_000, 0)
		if err != nil {
			t.Fatalf("wrapped VOTEWITNESS err: %v", err)
		}
		if len(ret) != 32 || !bytes.Equal(ret, make([]byte, 32)) {
			t.Fatalf("wrapped VOTEWITNESS return = %x, want 32 zero bytes", ret)
		}
	})

	// 3) Pre-#81 (!EnergyAdjustment): VOTEWITNESS(0, 1, 32, 1) must expand [64:96] without panic.
	t.Run("pre_81_no_slice_bounds_panic", func(t *testing.T) {
		cfg := TVMConfig{Vote: true, EnergyAdjustment: false, Osaka: false}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x01}
		target := tcommon.Address{0x41, 0x02}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(target, corepb.AccountType_Contract)
		sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes()})

		code := []byte{
			byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x01, byte(PUSH1), 0x20, byte(MSTORE),
			byte(PUSH1), 0x00, // witnessOffset
			byte(PUSH1), 0x01, // witnessCount
			byte(PUSH1), 0x20, // amountOffset
			byte(PUSH1), 0x01, // amountCount
			byte(VOTEWITNESS),
			byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
		}
		sdb.SetCode(target, code)
		ret, _, err := tvm.Call(caller, target, nil, 1_000_000, 0)
		if err != nil {
			t.Fatalf("pre-#81 VOTEWITNESS err: %v", err)
		}
		if len(ret) != 32 {
			t.Fatalf("pre-#81 VOTEWITNESS return len = %d, want 32", len(ret))
		}
	})
}

func TestDeepReview_PrecompileLookupRequiresZeroHigh96Bits(t *testing.T) {
	// EXEC-CRIT-03: Calling 0x4100...0004 (21B TRON prefix in byte 11) with value=1
	// under Solidity059+Constantinople must NOT hit identity precompile 0x04
	// (which would fail with ErrPrecompileTransferFailure); it must auto-create the
	// ordinary account 0x4100...0004, increment Nonce, and return 1.
	cfg := TVMConfig{Constantinople: true, Solidity059: true}
	tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
	caller := tcommon.Address{0x41, 0x10}
	contractAddr := tcommon.Address{0x41, 0x20}
	sdb.CreateAccount(caller, corepb.AccountType_Normal)
	sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	sdb.AddBalance(contractAddr, 100)
	sdb.SetContract(contractAddr, &contractpb.SmartContract{ContractAddress: contractAddr.Bytes()})

	// Store 0xdeadbeef at mem[0], then CALL(gas=50000, addr=0x4100...0004, val=1, inOff=0, inSz=4, outOff=32, outSz=4).
	var dirtyPrecompile [21]byte
	dirtyPrecompile[0] = 0x41
	dirtyPrecompile[20] = 0x04

	var code []byte
	code = append(code, byte(PUSH4), 0xde, 0xad, 0xbe, 0xef, byte(PUSH1), 0x00, byte(MSTORE))
	code = append(code,
		byte(PUSH1), 0x04, // outSz
		byte(PUSH1), 0x20, // outOff
		byte(PUSH1), 0x04, // inSz
		byte(PUSH1), 0x00, // inOff
		byte(PUSH1), 0x01, // value = 1 SUN
		byte(PUSH21),
	)
	code = append(code, dirtyPrecompile[:]...)
	code = append(code,
		byte(PUSH2), 0xc3, 0x50, // gas = 50000
		byte(CALL),
		byte(PUSH1), 0x40, byte(MSTORE),
		byte(PUSH1), 0x20, byte(PUSH1), 0x40, byte(RETURN),
	)
	sdb.SetCode(contractAddr, code)

	ret, _, err := tvm.Call(caller, contractAddr, nil, 1_000_000, 0)
	if err != nil {
		t.Fatalf("CALL to 0x4100..04 with value=1 failed: %v", err)
	}
	if len(ret) != 32 || ret[31] != 1 {
		t.Fatalf("CALL return = %x, want 1", ret)
	}
	var targetAddr tcommon.Address
	copy(targetAddr[:], dirtyPrecompile[:])
	if got := sdb.GetBalance(targetAddr); got != 1 {
		t.Fatalf("target balance = %d, want 1", got)
	}
	if tvm.Nonce != 1 {
		t.Fatalf("tvm.Nonce = %d, want 1 (ordinary call increments nonce)", tvm.Nonce)
	}
}

func TestDeepReview_StaticCallPostPricingProposal102AliasAndDynamicPenalty(t *testing.T) {
	// EXEC-CRIT-04 Part 1: Caught STATICCALL executing SLOAD(slotA) then SSTORE(slotB, 1)
	// on an unmigrated V0 contract where slotA[16:32] == slotB[16:32] must hit
	// Proposal 102 storageAliasTimeout (ErrAlreadyTimeOut) during SSTORE pricing,
	// aborting the parent transaction instead of returning ErrWriteProtection.
	t.Run("proposal_102_v0_alias_aborts_parent", func(t *testing.T) {
		cfg := TVMConfig{
			Constantinople:            true,
			Istanbul:                  true,
			OptimizeStorage:           true,
			ProtectLegacyStorageReads: true,
			StorageAliasCheck:         true,
		}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x01}
		parent := tcommon.Address{0x41, 0x02}
		child := tcommon.Address{0x41, 0x03}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(parent, corepb.AccountType_Contract)
		sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent.Bytes(), Version: 1})
		sdb.CreateAccount(child, corepb.AccountType_Contract)
		// Child is Version 0 (legacy storage key layout: addrHash[:16] || slot[16:32]).
		sdb.SetContract(child, &contractpb.SmartContract{ContractAddress: child.Bytes(), Version: 0})

		var slotA, slotB tcommon.Hash
		slotA[0] = 0x11
		slotA[31] = 0xaa
		slotB[0] = 0x22
		slotB[31] = 0xaa // same low 16 bytes -> physical V0 row collision!

		// Seed legacy V0 row directly by executing one pre-102 write on child.
		preTVM := NewTVM(sdb, nil, caller, 1, 1000, tcommon.Address{}, 1, TVMConfig{})
		if err := preTVM.writeStorage(child, slotA, tcommon.Hash{31: 0x07}); err != nil {
			t.Fatalf("seed V0 storage: %v", err)
		}

		// Child: SLOAD(slotA); POP; PUSH1 1; PUSH32 slotB; SSTORE
		var childCode []byte
		childCode = append(childCode, byte(PUSH32))
		childCode = append(childCode, slotA[:]...)
		childCode = append(childCode, byte(SLOAD), byte(POP), byte(PUSH1), 0x01, byte(PUSH32))
		childCode = append(childCode, slotB[:]...)
		childCode = append(childCode, byte(SSTORE), byte(STOP))
		sdb.SetCode(child, childCode)

		// Parent: STATICCALL(gas=200000, addr=child[1:], 0,0,0,0); POP; STOP
		var parentCode []byte
		parentCode = append(parentCode,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		parentCode = append(parentCode, child[1:]...)
		parentCode = append(parentCode, byte(PUSH3), 0x03, 0x0d, 0x40, byte(STATICCALL), byte(POP), byte(STOP))
		sdb.SetCode(parent, parentCode)

		_, _, err := tvm.Call(caller, parent, nil, 500_000, 0)
		if !errors.Is(err, ErrAlreadyTimeOut) {
			t.Fatalf("Parent Call err = %v, want ErrAlreadyTimeOut (storageAliasTimeout)", err)
		}
	})

	// EXEC-CRIT-04 Part 2: Caught STATICCALL to penalized contract attempting SSTORE
	// charges dynamic energy penalty and retains it in parent tvm.EnergyPenaltyTotal.
	t.Run("penalized_staticcall_write_merges_penalty", func(t *testing.T) {
		cfg := TVMConfig{Constantinople: true, DynamicEnergy: true}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		tvm.DynProps.SetAllowDynamicEnergy(true)
		tvm.DynProps.SetCurrentCycleNumber(1)
		tvm.DynProps.SetDynamicEnergyThreshold(100)
		tvm.DynProps.SetDynamicEnergyIncreaseFactor(2000)
		tvm.DynProps.SetDynamicEnergyMaxFactor(10000)

		caller := tcommon.Address{0x41, 0x11}
		parent := tcommon.Address{0x41, 0x12}
		child := tcommon.Address{0x41, 0x13}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(parent, corepb.AccountType_Contract)
		sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent.Bytes(), Version: 1})
		sdb.CreateAccount(child, corepb.AccountType_Contract)
		sdb.SetContract(child, &contractpb.SmartContract{ContractAddress: child.Bytes(), Version: 1})

		// Penalize child with factor = 5000 (1.5x -> +50% penalty on SSTORE 20000 = 10000 penalty!).
		cs := types.NewContractState(1)
		cs.SetEnergyFactor(5000)
		if err := sdb.WriteContractState(child, cs); err != nil {
			t.Fatal(err)
		}

		sdb.SetCode(child, []byte{byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(SSTORE)})
		var parentCode []byte
		parentCode = append(parentCode,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		parentCode = append(parentCode, child[1:]...)
		parentCode = append(parentCode, byte(PUSH3), 0x01, 0x86, 0xa0, byte(STATICCALL), byte(POP), byte(STOP))
		sdb.SetCode(parent, parentCode)

		_, _, err := tvm.Call(caller, parent, nil, 500_000, 0)
		if err != nil {
			t.Fatalf("Parent Call err: %v", err)
		}
		// Child ran PUSH1 (3 -> +1), PUSH1 (3 -> +1), SSTORE set (20000 -> +10000): penalty >= 10000.
		if tvm.EnergyPenaltyTotal < 10_000 {
			t.Fatalf("EnergyPenaltyTotal = %d, want >= 10000 merged from failed STATICCALL SSTORE", tvm.EnergyPenaltyTotal)
		}
	})
}

func TestDeepReview_CreateHashGuardLogOverflowAndCancelCh(t *testing.T) {
	// EXEC-HIGH-03: Top-level CreateSmartContract with ValidateDeploymentHashes and
	// constructor INVALID must return deploymentHashTimeout (ErrAlreadyTimeOut) and 0 leftover.
	t.Run("top_level_create_invalid_op_checks_deployment_hashes", func(t *testing.T) {
		cfg := TVMConfig{Constantinople: true, ValidateDeploymentHashes: true}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x31}
		contractAddr := tcommon.Address{0x41, 0x32}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		meta := &contractpb.SmartContract{
			OriginAddress:   caller.Bytes(),
			ContractAddress: contractAddr.Bytes(),
			CodeHash:        []byte{0x01},
		}
		_, _, leftover, err := tvm.CreateAtWithTokenAndContract(caller, contractAddr, []byte{0xfe}, 100_000, 0, 0, 0, meta)
		if !errors.Is(err, ErrAlreadyTimeOut) || leftover != 0 {
			t.Fatalf("CreateAtWithTokenAndContract = (left=%d, err=%v), want (0, ErrAlreadyTimeOut)", leftover, err)
		}
	})

	// EXEC-HIGH-06: LOG0 with size * 8 > MaxInt64 returns errBigIntOutOfLongRange, not ErrOutOfEnergy.
	t.Run("log_oversized_length_overflow_error", func(t *testing.T) {
		tvm, sdb, _ := newTestTVMForCreate(t, TVMConfig{}, nil)
		caller := tcommon.Address{0x41, 0x41}
		target := tcommon.Address{0x41, 0x42}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(target, corepb.AccountType_Contract)
		sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes()})
		// size = 1 << 61 -> size * 8 = 1 << 64 > MaxInt64
		code := []byte{
			byte(PUSH8), 0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // size
			byte(PUSH1), 0x00, // offset
			byte(LOG0),
		}
		sdb.SetCode(target, code)
		_, _, err := tvm.Call(caller, target, nil, 100_000, 0)
		if err == nil || errors.Is(err, ErrOutOfEnergy) {
			t.Fatalf("LOG0 oversized err = %v, want non-OOE BigInteger overflow error", err)
		}
	})

	// EXEC-HIGH-08: PQ batch precompiles enforce non-constant CPU Deadline.
	t.Run("pq_batch_precompile_deadline", func(t *testing.T) {
		cfg := TVMConfig{FnDsa512: true, Deadline: time.Now().Add(-time.Millisecond)}
		tvm, _, _ := newTestTVMForCreate(t, cfg, nil)
		_, _, ok, err := (&batchValidatePQ{scheme: corepb.PQScheme_FN_DSA_512}).RunWithStatus(tvm, tcommon.Address{}, make([]byte, 128), 100_000)
		if ok || !errors.Is(err, ErrAlreadyTimeOut) {
			t.Fatalf("batchValidatePQ expired deadline = (ok=%v, err=%v), want (false, ErrAlreadyTimeOut)", ok, err)
		}
	})

	// EXEC-HIGH-09: Internal CREATE balance overflow throws ErrValidateForSmartContract.
	t.Run("internal_create_recipient_balance_overflow", func(t *testing.T) {
		cfg := TVMConfig{Constantinople: true}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x51}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.AddBalance(caller, 100)
		predicted := tvm.createAddress(0)
		sdb.CreateAccount(predicted, corepb.AccountType_Normal)
		sdb.AddBalance(predicted, math.MaxInt64)

		_, _, leftover, err := tvm.Create(caller, []byte{byte(STOP)}, 100_000, 1)
		if !errors.Is(err, ErrValidateForSmartContract) || leftover != 0 {
			t.Fatalf("Create overflow = (left=%d, err=%v), want (0, ErrValidateForSmartContract)", leftover, err)
		}
		if got := sdb.GetBalance(predicted); got != math.MaxInt64 {
			t.Fatalf("predicted balance mutated to %d", got)
		}
	})

	// ETH-H02: CancelCh aborts infinite loop promptly with ErrTraceTimeout.
	t.Run("cancel_ch_aborts_infinite_loop", func(t *testing.T) {
		cancelCh := make(chan struct{})
		close(cancelCh)
		cfg := TVMConfig{IsConstantCall: true, CancelCh: cancelCh}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x61}
		target := tcommon.Address{0x41, 0x62}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(target, corepb.AccountType_Contract)
		sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes()})
		// JUMPDEST; PUSH1 0; JUMP
		sdb.SetCode(target, []byte{byte(JUMPDEST), byte(PUSH1), 0x00, byte(JUMP)})
		_, _, err := tvm.Call(caller, target, nil, 500_000_000, 0)
		if !errors.Is(err, ErrTraceTimeout) {
			t.Fatalf("canceled infinite loop err = %v, want ErrTraceTimeout", err)
		}
	})

	// Review fix: opCreate2 inside STATICCALL must charge hashCost (6 * words)
	// and merge its TIP-1327 dynamic penalty BEFORE returning ErrWriteProtection.
	t.Run("staticcall_create2_charges_hash_cost_before_write_protection", func(t *testing.T) {
		cfg := TVMConfig{Constantinople: true, DynamicEnergy: true}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		tvm.DynProps.SetAllowDynamicEnergy(true)
		tvm.DynProps.SetCurrentCycleNumber(1)
		tvm.DynProps.SetDynamicEnergyThreshold(100)
		tvm.DynProps.SetDynamicEnergyIncreaseFactor(2000)
		tvm.DynProps.SetDynamicEnergyMaxFactor(10000)

		caller := tcommon.Address{0x41, 0x71}
		parent := tcommon.Address{0x41, 0x72}
		child := tcommon.Address{0x41, 0x73}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(parent, corepb.AccountType_Contract)
		sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent.Bytes(), Version: 1})
		sdb.CreateAccount(child, corepb.AccountType_Contract)
		sdb.SetContract(child, &contractpb.SmartContract{ContractAddress: child.Bytes(), Version: 1})

		// Penalize child with factor = 10000 (2.0x -> +100% penalty).
		cs := types.NewContractState(1)
		cs.SetEnergyFactor(10000)
		if err := sdb.WriteContractState(child, cs); err != nil {
			t.Fatal(err)
		}

		// Child: CREATE2(val=0, off=0, sz=1024 (32 words -> memCost=98, hashCost=192), salt=0)
		childCode := []byte{
			byte(PUSH1), 0x00, // salt
			byte(PUSH2), 0x04, 0x00, // size = 1024
			byte(PUSH1), 0x00, // offset
			byte(PUSH1), 0x00, // value
			byte(CREATE2),
		}
		sdb.SetCode(child, childCode)
		var parentCode []byte
		parentCode = append(parentCode,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		parentCode = append(parentCode, child[1:]...)
		parentCode = append(parentCode, byte(PUSH3), 0x03, 0x0d, 0x40, byte(STATICCALL), byte(POP), byte(STOP))
		sdb.SetCode(parent, parentCode)

		if _, _, err := tvm.Call(caller, parent, nil, 500_000, 0); err != nil {
			t.Fatalf("Parent Call err: %v", err)
		}
		// 4 PUSHes (12) + CREATE2 (32000 + 98 + 192 = 32290) = 32302 penalty at 2.0x!
		// Without hashCost (192), penalty would be only 32110.
		if tvm.EnergyPenaltyTotal != 32_302 {
			t.Fatalf("EnergyPenaltyTotal = %d, want 32302 (including CREATE2 hashCost penalty)", tvm.EnergyPenaltyTotal)
		}
	})

	// Review fix: Pre-Osaka EnergyAdjustment VOTEWITNESS with count = 2^251 - 1
	// ((count*32+32) mod 2^256 == 0 -> 0 memory energy) and offset = 0x7fffffc0
	// must fail with errVoteWitnessMemoryLength without allocating 2.0 GiB!
	t.Run("vote_witness_zero_mod_size_huge_offset_no_2gib_alloc", func(t *testing.T) {
		cfg := TVMConfig{Vote: true, EnergyAdjustment: true, Osaka: false}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x81}
		target := tcommon.Address{0x41, 0x82}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(target, corepb.AccountType_Contract)
		sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes()})

		// count = 2^251 - 1 = 0x07ff...ff
		var zeroModCnt [32]byte
		zeroModCnt[0] = 0x07
		for i := 1; i < 32; i++ {
			zeroModCnt[i] = 0xff
		}
		var code []byte
		code = append(code, byte(PUSH4), 0x7f, 0xff, 0xff, 0xc0) // witnessOffset = 0x7fffffc0 (~2 GiB)
		code = append(code, byte(PUSH32))
		code = append(code, zeroModCnt[:]...)                     // witnessCount = 2^251 - 1
		code = append(code, byte(PUSH1), 0x00, byte(PUSH1), 0x00) // aOff=0, aCnt=0
		code = append(code, byte(VOTEWITNESS))
		sdb.SetCode(target, code)

		_, _, err := tvm.Call(caller, target, nil, 100_000, 0)
		if !errors.Is(err, errVoteWitnessMemoryLength) {
			t.Fatalf("VOTEWITNESS err = %v, want errVoteWitnessMemoryLength", err)
		}
	})

	// Review fix: Multi-level Parent -> CREATE(Outer) -> CREATE(Inner) where Inner
	// hits ErrValidateForSmartContract must abort Outer ONLY and push 0 in Parent!
	t.Run("nested_create_validate_for_smart_contract_aborts_only_inner_constructor", func(t *testing.T) {
		cfg := TVMConfig{Constantinople: true, Solidity059: true, Compatibility: true}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		caller := tcommon.Address{0x41, 0x91}
		parent := tcommon.Address{0x41, 0x92}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(parent, corepb.AccountType_Contract)
		sdb.AddBalance(parent, 1000)
		sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent.Bytes(), Version: 1})

		// Outer will be created at nonce=1; inside Outer, Inner will be created at nonce=2.
		predictedInner := tvm.createAddress(2)
		sdb.CreateAccount(predictedInner, corepb.AccountType_Normal)
		sdb.AddBalance(predictedInner, math.MaxInt64)

		// Outer initcode: PUSH1 0 (sz); PUSH1 0 (off); PUSH1 1 (val=1 -> overflows predictedInner!); CREATE; STOP
		outerInit := []byte{
			byte(PUSH1), 0x00,
			byte(PUSH1), 0x00,
			byte(PUSH1), 0x01,
			byte(CREATE),
			byte(STOP),
		}
		// Parent: store outerInit in memory[0..7), call CREATE(val=10, off=0, sz=len(outerInit)),
		// then return the pushed CREATE result (must be 0, NOT aborting Parent!).
		var parentInit [32]byte
		copy(parentInit[:], outerInit)
		var parentCode []byte
		parentCode = append(parentCode, byte(PUSH32))
		parentCode = append(parentCode, parentInit[:]...)
		parentCode = append(parentCode,
			byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), byte(len(outerInit)), // sz
			byte(PUSH1), 0x00, // off
			byte(PUSH1), 0x0a, // val = 10 SUN so Outer has balance for CREATE(val=1)
			byte(CREATE),
			byte(PUSH1), 0x20, byte(MSTORE),
			byte(PUSH1), 0x20, byte(PUSH1), 0x20, byte(RETURN),
		)
		sdb.SetCode(parent, parentCode)

		ret, _, err := tvm.Call(caller, parent, nil, 1_000_000, 0)
		if err != nil {
			t.Fatalf("Parent should catch Outer constructor failure and push 0, got err: %v", err)
		}
		if len(ret) != 32 || !bytes.Equal(ret, make([]byte, 32)) {
			t.Fatalf("Parent CREATE(Outer) return = %x, want 32 zero bytes", ret)
		}
	})

	// Nested multi-frame attack: contract preloaded with Stake 2.0 + TRC-10
	// undergoes SELFDESTRUCT inside a child frame that subsequently reverts,
	// then executes VOTEWITNESS overflow (sum > tronPower with non-existent
	// witness -> REVERT refunding unused energy) and CREATE2 collision in
	// sibling frames.
	t.Run("nested_selfdestruct_revert_then_votewitness_overflow_and_create2_collision", func(t *testing.T) {
		cfg := TVMConfig{
			Constantinople:       true,
			Istanbul:             true,
			MultiSign:            true,
			Solidity059:          true,
			Compatibility:        true,
			Vote:                 true,
			StakingV2:            true,
			EnergyAdjustment:     true,
			SelfdestructRestrict: true,
		}
		tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
		blackhole := tcommon.Address{0x41, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x99}
		tvm.SetBlackholeAddress(blackhole)
		sdb.CreateAccount(blackhole, corepb.AccountType_Normal)

		caller := tcommon.Address{0x41, 0xa1}
		router := tcommon.Address{0x41, 0xa2}
		victim := tcommon.Address{0x41, 0xa3}
		voteChild := tcommon.Address{0x41, 0xa4}
		nonWitness := tcommon.Address{0x41, 0xde, 0xad}

		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(router, corepb.AccountType_Contract)
		sdb.SetContract(router, &contractpb.SmartContract{ContractAddress: router.Bytes(), Version: 1})
		sdb.CreateAccount(victim, corepb.AccountType_Contract)
		sdb.SetContract(victim, &contractpb.SmartContract{ContractAddress: victim.Bytes(), Version: 1})
		sdb.AddBalance(victim, 5_000_000)
		sdb.AddFreezeV2(victim, corepb.ResourceCode_TRON_POWER, 2_000_000)
		sdb.AddTRC10Balance(victim, 1000001, 777)
		// victim code: if calldata[0] == 0x01 -> SELFDESTRUCT(blackhole); else -> REVERT(0,0)
		victimCode := []byte{
			byte(PUSH1), 0x00, byte(CALLDATALOAD),
			byte(PUSH1), 0xf8, byte(SHR),
			byte(PUSH1), 0x01, byte(EQ),
			byte(PUSH1), 0x11, byte(JUMPI),
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT),
			byte(JUMPDEST), // pc = 0x11
			byte(PUSH20),
		}
		victimCode = append(victimCode, blackhole[1:]...)
		victimCode = append(victimCode, byte(SELFDESTRUCT))
		sdb.SetCode(victim, victimCode)

		// Mid-wrapper calls victim(0x01) (SELFDESTRUCT) and then REVERTs!
		wrapper := tcommon.Address{0x41, 0xa5}
		sdb.CreateAccount(wrapper, corepb.AccountType_Contract)
		sdb.SetContract(wrapper, &contractpb.SmartContract{ContractAddress: wrapper.Bytes(), Version: 1})
		var wrapperCode []byte
		wrapperCode = append(wrapperCode,
			byte(PUSH1), 0x01, byte(PUSH1), 0xf8, byte(SHL), byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		wrapperCode = append(wrapperCode, victim[1:]...)
		wrapperCode = append(wrapperCode,
			byte(PUSH3), 0x01, 0x86, 0xa0, byte(CALL), byte(POP),
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT),
		)
		sdb.SetCode(wrapper, wrapperCode)

		// voteChild has 1 TP (1_000_000 SUN TRON_POWER) and votes 5 TP for nonWitness:
		// must REVERT (refunding unused energy) instead of burning all 200_000 forwarded energy!
		sdb.CreateAccount(voteChild, corepb.AccountType_Contract)
		sdb.SetContract(voteChild, &contractpb.SmartContract{ContractAddress: voteChild.Bytes(), Version: 1})
		sdb.AddFreezeV2(voteChild, corepb.ResourceCode_TRON_POWER, 1_000_000)
		var voteWord [32]byte
		copy(voteWord[12:], nonWitness[1:])
		var voteCode []byte
		voteCode = append(voteCode,
			byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(MSTORE), // witnessCount header = 1 at 0x00
			byte(PUSH32),
		)
		voteCode = append(voteCode, voteWord[:]...)
		voteCode = append(voteCode,
			byte(PUSH1), 0x20, byte(MSTORE), // witness[0] = nonWitness at 0x20
			byte(PUSH1), 0x01, byte(PUSH1), 0x40, byte(MSTORE), // amountCount header = 1 at 0x40
			byte(PUSH1), 0x05, byte(PUSH1), 0x60, byte(MSTORE), // amount[0] = 5 (> 1 TP!) at 0x60
			byte(PUSH1), 0x00, // witnessOffset = 0x00
			byte(PUSH1), 0x01, // witnessCount = 1
			byte(PUSH1), 0x40, // amountOffset = 0x40
			byte(PUSH1), 0x01, // amountCount = 1
			byte(VOTEWITNESS),
			byte(STOP),
		)
		sdb.SetCode(voteChild, voteCode)

		// Pre-occupy router's CREATE2(salt=7, initcode=0x00) target so CREATE2 collides and pushes 0.
		initByte := []byte{0x00}
		collidedAddr := create2Address(router, initByte, [32]byte{31: 7})
		sdb.CreateAccount(collidedAddr, corepb.AccountType_Contract)
		sdb.SetContract(collidedAddr, &contractpb.SmartContract{ContractAddress: collidedAddr.Bytes(), Version: 1})
		sdb.SetCode(collidedAddr, []byte{byte(STOP)})

		// Router: 1) CALL wrapper (reverts SELFDESTRUCT of victim);
		//         2) CALL voteChild with 200_000 energy (reverts on sum > tronPower, refunding ~170k!);
		//         3) CREATE2 collision (pushes 0);
		//         4) MSTORE(0, create2Ret) & RETURN(0, 32).
		var routerCode []byte
		routerCode = append(routerCode,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		routerCode = append(routerCode, wrapper[1:]...)
		routerCode = append(routerCode, byte(PUSH3), 0x03, 0x0d, 0x40, byte(CALL), byte(POP))
		routerCode = append(routerCode,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		routerCode = append(routerCode, voteChild[1:]...)
		routerCode = append(routerCode, byte(PUSH3), 0x03, 0x0d, 0x40, byte(CALL), byte(POP))
		routerCode = append(routerCode,
			byte(GAS), byte(PUSH1), 0x20, byte(MSTORE), // record energy before CREATE2 at mem[32..64)
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(MSTORE8),
			byte(PUSH1), 0x07, // salt = 7
			byte(PUSH1), 0x01, // size = 1
			byte(PUSH1), 0x00, // offset = 0
			byte(PUSH1), 0x00, // value = 0
			byte(CREATE2),
			byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x40, byte(PUSH1), 0x00, byte(RETURN),
		)
		sdb.SetCode(router, routerCode)

		ret, left, err := tvm.Call(caller, router, nil, 600_000, 0)
		if err != nil {
			t.Fatalf("router Call err: %v", err)
		}
		if len(ret) != 64 || !bytes.Equal(ret[:32], make([]byte, 32)) {
			t.Fatalf("router CREATE2 collision result = %x, want 32 zero bytes", ret)
		}
		energyBeforeCreate2 := binary.BigEndian.Uint64(ret[56:64])
		// voteChild must have refunded its unused ~169k energy (leaving >520k before CREATE2).
		if energyBeforeCreate2 < 520_000 {
			t.Fatalf("energy before CREATE2 = %d, want >= 520000 (VOTEWITNESS overflow must refund unused energy)", energyBeforeCreate2)
		}
		// CREATE2 collision burns the 63/64 child allotment, leaving 1/64 (~8314) in router.
		if left < 8_000 || left > 10_000 {
			t.Fatalf("router remaining energy after CREATE2 collision = %d, want 1/64 (~8314)", left)
		}
		// Victim's SELFDESTRUCT reverted: balance, Stake 2.0 TRON_POWER, and TRC-10 must be intact!
		if got := sdb.GetBalance(victim); got != 5_000_000 {
			t.Fatalf("victim balance after reverted SELFDESTRUCT = %d, want 5000000", got)
		}
		if got := sdb.GetFrozenV2Amount(victim, corepb.ResourceCode_TRON_POWER); got != 2_000_000 {
			t.Fatalf("victim Stake 2.0 TRON_POWER after reverted SELFDESTRUCT = %d, want 2000000", got)
		}
		if got := sdb.GetTRC10Balance(victim, 1000001); got != 777 {
			t.Fatalf("victim TRC-10 after reverted SELFDESTRUCT = %d, want 777", got)
		}
	})
}

func TestDeepReview_OversizedContractCodeHashFailsThroughStateDBRuntime(t *testing.T) {
	// EXEC-MED-07: If SmartContract.CodeHash stored in StateDB exceeds 32 bytes,
	// ContractRuntimeMetadata MUST NOT silently truncate it to 32 bytes and set
	// HasCodeHash = true; EXTCODEHASH must read the raw 33-byte slice via
	// GetContractCodeHash and abort with "Data word can't exceed 32 bytes".
	cfg := TVMConfig{Constantinople: true, Solidity059: true}
	tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
	caller := tcommon.Address{0x41, 0x71}
	probe := tcommon.Address{0x41, 0x72}
	target := tcommon.Address{0x41, 0x73}
	sdb.CreateAccount(caller, corepb.AccountType_Normal)
	sdb.CreateAccount(probe, corepb.AccountType_Contract)
	sdb.SetContract(probe, &contractpb.SmartContract{ContractAddress: probe.Bytes()})

	sdb.CreateAccount(target, corepb.AccountType_Contract)
	sdb.SetCode(target, []byte{byte(STOP)})
	sdb.SetContract(target, &contractpb.SmartContract{
		ContractAddress: target.Bytes(),
		CodeHash:        bytes.Repeat([]byte{0xaa}, 33),
	})

	// Probe executes EXTCODEHASH(target[1:]) and returns the 32-byte word.
	var code []byte
	code = append(code, byte(PUSH20))
	code = append(code, target[1:]...)
	code = append(code, byte(EXTCODEHASH), byte(PUSH1), 0x00, byte(MSTORE), byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN))
	sdb.SetCode(probe, code)

	_, _, err := tvm.Call(caller, probe, nil, 200_000, 0)
	if err == nil || !strings.HasPrefix(err.Error(), "Data word can't exceed 32 bytes") {
		t.Fatalf("EXTCODEHASH on 33-byte SmartContract.CodeHash err = %v, want prefix %q", err, "Data word can't exceed 32 bytes")
	}
}

func TestDeepReview_CP_M09_WithdrawRewardStrictGenesisWitnessesFailsClosed(t *testing.T) {
	cfg := TVMConfig{Constantinople: true, Vote: true}
	tvm, sdb, _ := newTestTVMForCreate(t, cfg, nil)
	diskdb := ethrawdb.NewMemoryDatabase()
	tvm.DB = diskdb

	caller := tcommon.Address{0x41, 0xb1}
	parent := tcommon.Address{0x41, 0xb2}
	child := tcommon.Address{0x41, 0xb3}
	sdb.CreateAccount(caller, corepb.AccountType_Normal)
	sdb.CreateAccount(parent, corepb.AccountType_Contract)
	sdb.SetContract(parent, &contractpb.SmartContract{ContractAddress: parent.Bytes(), Version: 1})
	sdb.CreateAccount(child, corepb.AccountType_Contract)
	sdb.SetContract(child, &contractpb.SmartContract{ContractAddress: child.Bytes(), Version: 1})
	sdb.SetAllowance(child, 50_000_000)

	// Child executes WITHDRAWREWARD; parent calls child and tries to ignore child failure.
	sdb.SetCode(child, []byte{byte(WITHDRAWREWARD), byte(POP), byte(STOP)})
	var parentCode []byte
	parentCode = append(parentCode,
		byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
		byte(PUSH20),
	)
	parentCode = append(parentCode, child[1:]...)
	parentCode = append(parentCode, byte(PUSH3), 0x01, 0x86, 0xa0, byte(CALL), byte(POP), byte(STOP))
	sdb.SetCode(parent, parentCode)

	// Corrupt GenesisWitnesses row in diskdb: nested CALL(WITHDRAWREWARD) must
	// fail closed with FatalStorageError and record sticky StateDB.Error() rather
	// than letting child withdraw allowance or parent swallow the failure.
	rawdb.WriteGenesisWitnesses(diskdb, []rawdb.GenesisWitness{{Address: child, VoteCount: 100}})
	raw, err := diskdb.Get([]byte("GenesisWitnesses"))
	if err != nil {
		t.Fatal(err)
	}
	if err := diskdb.Put([]byte("GenesisWitnesses"), append(append([]byte(nil), raw...), 0xee)); err != nil {
		t.Fatal(err)
	}

	_, _, err = tvm.Call(caller, parent, nil, 500_000, 0)
	if !IsFatalStorageError(err) {
		t.Fatalf("nested CALL(WITHDRAWREWARD) on corrupt GenesisWitnesses err = %v, want FatalStorageError", err)
	}
	if sdb.Error() == nil {
		t.Fatal("expected StateDB.Error() to record corrupt GenesisWitnesses failure")
	}
	if got := sdb.GetAllowance(child); got != 50_000_000 {
		t.Fatalf("child allowance mutated on corrupt GenesisWitnesses: got %d, want 50000000", got)
	}
}
