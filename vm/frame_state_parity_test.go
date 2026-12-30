package vm

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/holiman/uint256"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestCreateDepositEnergyAndInvalidCodePrecedence(t *testing.T) {
	caller, target := callOOMAddr(0xa1), callOOMAddr(0xa2)
	// Two pushes and one memory word leave 91 energy for a 200-energy byte.
	code := []byte{byte(PUSH1), 1, byte(PUSH1), 0, byte(RETURN)}
	for _, constant := range []bool{false, true} {
		tvm, db, _ := newTestTVMForCreate(t, TVMConfig{Constantinople: true, IsConstantCall: constant}, nil)
		_, _, left, err := tvm.CreateAt(caller, target, code, 100, 0)
		want := uint64(0)
		if constant {
			want = 91
		}
		if !errors.Is(err, ErrOutOfEnergy) || err.Error() != "Not enough energy for 'save just created contract code' executing: needEnergy[200], leftEnergy[91];" || left != want || db.AccountExists(target) || tvm.isNewContract(target) {
			t.Fatalf("constant=%t left=%d err=%v", constant, left, err)
		}
	}
	code = append([]byte{byte(PUSH1), 0xef, byte(PUSH1), 0, byte(MSTORE8)}, code...)
	for _, op := range []OpCode{CREATE, CREATE2} {
		for _, energy := range []uint64{100, 1000} {
			tvm, _, _ := newTestTVMForCreate(t, TVMConfig{Constantinople: true, London: true, MultiSign: true}, nil)
			var err error
			if op == CREATE {
				_, _, _, err = tvm.Create(caller, code, energy, 0)
			} else {
				_, _, _, err = tvm.Create2(caller, code, energy, 0, [32]byte{})
			}
			want := ErrInvalidCode
			if energy == 100 {
				want = ErrOutOfEnergy
			}
			if !errors.Is(err, want) {
				t.Fatalf("%s energy=%d err=%v", op, energy, err)
			}
		}
	}
}

func TestCreateValidationNonceAndPrefundedAccount(t *testing.T) {
	for _, op := range []OpCode{CREATE, CREATE2} {
		t.Run(op.String(), func(t *testing.T) {
			tvm, db, _ := newTestTVMForCreate(t, TVMConfig{Constantinople: true, MultiSign: true}, nil)
			caller := callOOMAddr(0x61)
			db.AddBalance(caller, 10)
			code := []byte{byte(STOP)}
			tvm.Nonce = 7
			target := tvm.createAddress(7)
			if op == CREATE2 {
				target = create2Address(caller, code, [32]byte{})
			}
			create := func() (tcommon.Address, error) {
				var addr tcommon.Address
				var err error
				if op == CREATE {
					_, addr, _, err = tvm.Create(caller, code, 100000, 1)
				} else {
					_, addr, _, err = tvm.Create2(caller, code, 100000, 1, [32]byte{})
				}
				return addr, err
			}
			db.CreateAccount(target, corepb.AccountType_Normal)
			db.AddBalance(target, math.MaxInt64)
			_, err := create()
			if !errors.Is(err, ErrValidateForSmartContract) || err.Error() != "validateForSmartContract failure:long overflow" || tvm.Nonce != 7 || len(tvm.InternalTransactions) != 0 || db.GetBalance(caller) != 10 {
				t.Fatalf("validation err=%v nonce=%d", err, tvm.Nonce)
			}
			if err := db.SubBalance(target, math.MaxInt64-30); err != nil {
				t.Fatal(err)
			}
			// Code alone is insufficient evidence of a contract in Java.
			db.SetCode(target, []byte{byte(STOP)})
			if db.GetContract(target) != nil || db.GetAccount(target).Proto().AccountResource != nil {
				t.Fatal("unexpected metadata or resource")
			}
			addr, err := create()
			a := db.GetAccount(target)
			if err != nil || addr != target || tvm.Nonce != 8 || db.GetBalance(target) != 31 || a.Type() != corepb.AccountType_Contract || a.Proto().AccountResource == nil || db.GetContract(target) == nil || !tvm.isNewContract(target) {
				t.Fatalf("prefunded create: addr=%v nonce=%d account=%v err=%v", addr, tvm.Nonce, a.Proto(), err)
			}
		})
	}
}

func TestNewContractMarksFollowEnclosingFrame(t *testing.T) {
	for _, entry := range []OpCode{CALL, CALLCODE, DELEGATECALL, CALLTOKEN, CREATE, CREATE2} {
		for _, child := range []OpCode{CREATE, CREATE2} {
			t.Run(fmt.Sprintf("%s/%s", entry, child), func(t *testing.T) {
				caller, parent, prior := callOOMAddr(0xa0), callOOMAddr(0xa1), callOOMAddr(0xa2)
				code := []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0}
				if child == CREATE2 {
					code = append(code, byte(PUSH1), 0)
				}
				// Successful empty constructor followed by an enclosing REVERT.
				code = append(code, byte(child), byte(POP), byte(PUSH1), 0, byte(PUSH1), 0, byte(REVERT))
				var created tcommon.Address
				cfg := TVMConfig{MultiSign: true, Constantinople: true, Istanbul: true, SelfdestructRestrict: true, TransferTrc10: true}
				cfg.CallTraceHook = func(event CallTraceEvent) {
					if event.Kind == CallTraceFrameExit && event.Depth == 1 && event.Op == child && !event.Failed {
						created = event.To
					}
				}
				tvm, db, _ := newTestTVMForCreate(t, cfg, nil)
				tvm.markNewContract(prior)
				db.SetCode(parent, code)
				var err error
				switch entry {
				case CALL:
					_, _, err = tvm.Call(caller, parent, nil, 200000, 0)
				case CALLCODE:
					_, _, err = tvm.CallCode(caller, caller, parent, nil, 200000, 0, 0)
				case DELEGATECALL:
					_, _, err = tvm.DelegateCall(caller, caller, parent, nil, 200000, 0, 0)
				case CALLTOKEN:
					_, _, err = tvm.CallToken(caller, parent, nil, 200000, 0, 1000001, 0)
				case CREATE:
					_, _, _, err = tvm.Create(caller, code, 200000, 0)
				case CREATE2:
					_, _, _, err = tvm.Create2(caller, code, 200000, 0, [32]byte{})
				}
				if err != ErrExecutionReverted || created == (tcommon.Address{}) || db.AccountExists(created) || tvm.isNewContract(created) || !tvm.isNewContract(prior) || len(tvm.newContracts) != 1 || len(tvm.newContractLog) != 1 {
					t.Fatalf("err=%v child=%v marks=%v", err, created, tvm.newContractLog)
				}
			})
		}
	}
}

func TestVoteIndexFailureRevertsOpcode(t *testing.T) {
	for _, op := range []OpCode{UNFREEZE, UNFREEZEBALANCEV2, VOTEWITNESS, SELFDESTRUCT} {
		t.Run(op.String(), func(t *testing.T) {
			tvm, db, dp := newVoteRewardTVM(t)
			owner := voteRewardAddr(0x62)
			seedPendingTVMReward(db, tvm, owner, voteRewardAddr(0x63), 5, 7)
			db.AddBalance(owner, 100)
			dp.SetTotalEnergyWeight(10)
			st := newStack()
			m := newMemory()
			switch op {
			case UNFREEZE:
				db.FreezeV1Energy(owner, tvmTRXPrecision, 0)
				word := addressToUint256(owner)
				st.push(&word)
				st.pushByte(1)
			case UNFREEZEBALANCEV2:
				db.AddFreezeV2(owner, corepb.ResourceCode_ENERGY, tvmTRXPrecision)
				db.AddUnfreezeV2(owner, corepb.ResourceCode_ENERGY, 123, 0)
				st.push(uint256.NewInt(uint64(tvmTRXPrecision)))
				st.pushByte(1)
			case VOTEWITNESS:
				// Valid empty arrays clear existing votes.
				st.pushByte(0)
				st.pushByte(0)
				st.pushByte(32)
				st.pushByte(0)
			case SELFDESTRUCT:
				st.pushByte(0x64)
			}
			// The votes row is written before AppendVotesIndex reads the
			// malformed count. Exercise the opcode without an outer Call snapshot.
			if err := db.SystemKVPut(kvdomains.WitnessVoteState, rawdb.VotesIndexMetaStateKey(), []byte{1}); err != nil {
				t.Fatal(err)
			}
			before := proto.Clone(db.GetAccount(owner).Proto())
			c := NewContract(owner, owner, 0, 100000)
			execute := map[OpCode]executionFunc{UNFREEZE: opUnfreeze, UNFREEZEBALANCEV2: opUnfreezeBalanceV2, VOTEWITNESS: opVoteWitness, SELFDESTRUCT: opSelfDestruct}[op]
			_, err := execute(nil, tvm.interpreter, c, m, st)
			if !IsFatalStorageError(err) || !isFatalVMError(err) {
				t.Fatalf("index failure: %v", err)
			}
			if got := db.GetAccount(owner).Proto(); !proto.Equal(before, got) {
				t.Fatalf("opcode leaked account changes: before=%v after=%v", before, got)
			}
			if db.ReadVotes(owner) != nil || dp.TotalEnergyWeight() != 10 || db.ReadBeginCycle(owner.Bytes()) != 1 {
				t.Fatalf("leaked votes, resource weight or reward settlement")
			}
		})
	}
}

func TestPendingVotesPropagateLatchedStateError(t *testing.T) {
	tvm, db, _ := newVoteRewardTVM(t)
	if err := db.SystemKVPut(kvdomains.WitnessVoteState, rawdb.VotesIndexMetaStateKey(), []byte{1}); err != nil {
		t.Fatal(err)
	}
	db.ReadVotesIndex()
	owner := voteRewardAddr(0x65)
	if err := recordTVMPendingVotes(tvm, owner, nil, nil); err == nil || !errors.Is(err, db.Error()) || db.ReadVotes(owner) != nil {
		t.Fatalf("latched error was lost or a vote was written: %v", err)
	}
}

func TestSelfDestructTokenHashMapOrder(t *testing.T) {
	tvm, db, _ := newTestTVMForCreate(t, TVMConfig{TransferTrc10: true}, nil)
	owner, target := callOOMAddr(0xa1), callOOMAddr(0xa2)
	db.CreateAccount(owner, corepb.AccountType_Contract)
	db.CreateAccount(target, corepb.AccountType_Normal)
	db.SetTRC10Balance(owner, 1000001, 5)
	db.SetTRC10Balance(owner, 1000003, 8)
	st := newStack()
	st.pushByte(0xa2)
	if _, err := opSelfDestruct(nil, tvm.interpreter, NewContract(owner, owner, 0, 100000), nil, st); err != nil {
		t.Fatal(err)
	}
	values := tvm.InternalTransactions[0].CallValueInfo
	if len(values) != 3 || values[1].TokenId != "1000003" || values[1].CallValue != 8 || values[2].TokenId != "1000001" || values[2].CallValue != 5 {
		t.Fatalf("token order: %v", values)
	}
}

func TestChainIDWithGenesisHashWithoutDB(t *testing.T) {
	for _, post := range []bool{false, true} {
		tvm := newChainIDTVM(t, TVMConfig{Istanbul: true, Compatibility: post}, 7)
		tvm.GenesisHash = genesisWithHashTail([4]byte{1, 2, 3, 4})
		want := tvm.GenesisHash
		if post {
			clear(want[:28])
		}
		if got := runChainID(t, tvm); !bytes.Equal(got, want[:]) {
			t.Fatalf("post=%t got %x want %x", post, got, want)
		}
	}
}

// Program.cancelAllUnfreezeV2Action writes these details when enabled.
// go-tron keeps them until core.filterTransactionInfoInternalTransactions
// applies the node's SaveCancelAllUnfreezeV2Details setting at persistence.
func TestCancelAllUnfreezeV2ExtraBeforeReceiptFilter(t *testing.T) {
	for _, skip := range []bool{false, true} {
		tvm, db, dp := newNonceTVM(t, TVMConfig{StakingV2: true, SkipInternalTransactions: skip})
		owner := nonceAddr(0x42)
		db.CreateAccount(owner, corepb.AccountType_Normal)
		for i, resource := range []corepb.ResourceCode{corepb.ResourceCode_BANDWIDTH, corepb.ResourceCode_ENERGY, corepb.ResourceCode_TRON_POWER} {
			db.AddUnfreezeV2(owner, resource, int64(i+1)*tvmTRXPrecision, dp.LatestBlockHeaderTimestamp()+1)
		}
		if _, err := opCancelAllUnfreezeV2(nil, tvm.interpreter, NewContract(owner, owner, 0, 100000), nil, newStack()); err != nil {
			t.Fatal(err)
		}
		if skip {
			if len(tvm.InternalTransactions) != 0 {
				t.Fatal("unexpected record")
			}
		} else if got := tvm.InternalTransactions[0].Extra; got != "{\"BANDWIDTH\":1000000,\"ENERGY\":2000000,\"TRON_POWER\":3000000}" {
			t.Fatalf("extra: %s", got)
		}
	}
}
