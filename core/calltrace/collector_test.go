package calltrace

import (
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func testAddr(b byte) common.Address {
	var a common.Address
	a[0] = 0x41
	a[20] = b
	return a
}

func makeContractTx(t *testing.T, ct corepb.Transaction_Contract_ContractType, msg proto.Message) *types.Transaction {
	t.Helper()
	anyMsg, err := anypb.New(msg)
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      ct,
					Parameter: anyMsg,
				},
			},
		},
	}
	return types.NewTransactionFromPB(pb)
}

func TestTxCollectorNativeContractsAndBlockRoundTrip(t *testing.T) {
	a1 := testAddr(0x01)
	a2 := testAddr(0x02)
	a3 := testAddr(0x03)
	a4 := testAddr(0x04)
	w1 := testAddr(0x11)
	w2 := testAddr(0x12)
	c1 := testAddr(0x21)

	cases := []struct {
		name      string
		tx        *types.Transaction
		created   *common.Address
		txSuccess bool
		maker     *common.Address
		want      map[common.AccountID]rawdb.CallTraceRole
	}{
		{
			name: "TransferContract",
			tx: makeContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: a1[:],
				ToAddress:    a2[:],
				Amount:       100,
			}),
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
				a2.AccountID(): rawdb.CallTraceRoleTo,
			},
		},
		{
			name: "SelfTransferMergesRoles",
			tx: makeContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: a1[:],
				ToAddress:    a1[:],
				Amount:       10,
			}),
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom | rawdb.CallTraceRoleTo,
			},
		},
		{
			name: "VoteWitnessContract",
			tx: makeContractTx(t, corepb.Transaction_Contract_VoteWitnessContract, &contractpb.VoteWitnessContract{
				OwnerAddress: a1[:],
				Votes: []*contractpb.VoteWitnessContract_Vote{
					{VoteAddress: w1[:], VoteCount: 10},
					{VoteAddress: w2[:], VoteCount: 20},
				},
			}),
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
				w1.AccountID(): rawdb.CallTraceRoleTo,
				w2.AccountID(): rawdb.CallTraceRoleTo,
			},
		},
		{
			name: "DelegateResourceContract",
			tx: makeContractTx(t, corepb.Transaction_Contract_DelegateResourceContract, &contractpb.DelegateResourceContract{
				OwnerAddress:    a1[:],
				ReceiverAddress: a3[:],
				Balance:         1000,
			}),
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
				a3.AccountID(): rawdb.CallTraceRoleTo,
			},
		},
		{
			name: "AccountPermissionUpdateDoesNotPolluteRoleTo",
			tx: makeContractTx(t, corepb.Transaction_Contract_AccountPermissionUpdateContract, &contractpb.AccountPermissionUpdateContract{
				OwnerAddress: a1[:],
				Owner: &corepb.Permission{
					Keys: []*corepb.Key{{Address: a4[:], Weight: 1}},
				},
			}),
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
			},
		},
		{
			name: "CreateSmartContractCommittedSetsRoleCreate",
			tx: makeContractTx(t, corepb.Transaction_Contract_CreateSmartContract, &contractpb.CreateSmartContract{
				OwnerAddress: a1[:],
				NewContract:  &contractpb.SmartContract{OriginAddress: a1[:]},
			}),
			created:   &c1,
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
				c1.AccountID(): rawdb.CallTraceRoleTo | rawdb.CallTraceRoleCreate,
			},
		},
		{
			name: "CreateSmartContractFailedOmitsRoleCreate",
			tx: makeContractTx(t, corepb.Transaction_Contract_CreateSmartContract, &contractpb.CreateSmartContract{
				OwnerAddress: a1[:],
				NewContract:  &contractpb.SmartContract{OriginAddress: a1[:]},
			}),
			created:   &c1,
			txSuccess: false,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
				c1.AccountID(): rawdb.CallTraceRoleTo,
			},
		},
		{
			name: "MarketSellAssetCapturesMaker",
			tx: makeContractTx(t, corepb.Transaction_Contract_MarketSellAssetContract, &contractpb.MarketSellAssetContract{
				OwnerAddress: a1[:],
			}),
			maker:     &a2,
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
				a2.AccountID(): rawdb.CallTraceRoleTo | rawdb.CallTraceRoleInternal,
			},
		},
		{
			name: "ShieldedTransferTransparentOnly",
			tx: makeContractTx(t, corepb.Transaction_Contract_ShieldedTransferContract, &contractpb.ShieldedTransferContract{
				TransparentFromAddress: a1[:],
			}),
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
			},
		},
		{
			name: "SinglePartySelfOp",
			tx: makeContractTx(t, corepb.Transaction_Contract_FreezeBalanceV2Contract, &contractpb.FreezeBalanceV2Contract{
				OwnerAddress:  a1[:],
				FrozenBalance: 500,
			}),
			txSuccess: true,
			want: map[common.AccountID]rawdb.CallTraceRole{
				a1.AccountID(): rawdb.CallTraceRoleFrom,
			},
		},
	}

	var bc BlockCollector
	bc.Reset(100, len(cases))
	var tc TxCollector

	for i, tcCase := range cases {
		tc.Reset()
		tc.RecordNativeContract(tcCase.tx, tcCase.created, tcCase.txSuccess)
		if tcCase.maker != nil {
			tc.RecordMarketMaker(*tcCase.maker)
		}
		bc.FlushTx(uint32(i), tcCase.txSuccess, &tc)
	}

	rec := bc.BuildRecord()
	encoded, err := rawdb.EncodeCallTraceBlock(rec)
	if err != nil {
		t.Fatalf("EncodeCallTraceBlock: %v", err)
	}
	decoded, err := rawdb.DecodeCallTraceBlock(100, encoded)
	if err != nil {
		t.Fatalf("DecodeCallTraceBlock: %v", err)
	}
	if decoded.TxCount != uint32(len(cases)) {
		t.Fatalf("TxCount = %d, want %d", decoded.TxCount, len(cases))
	}

	gotByTx := make(map[uint32]map[common.AccountID]rawdb.CallTraceRole)
	for _, e := range decoded.Entries {
		if gotByTx[e.TxIndex] == nil {
			gotByTx[e.TxIndex] = make(map[common.AccountID]rawdb.CallTraceRole)
		}
		gotByTx[e.TxIndex][e.Addr] = e.Role
	}
	for i, tcCase := range cases {
		got := gotByTx[uint32(i)]
		if len(got) != len(tcCase.want) {
			t.Fatalf("%s: got %d entries (%v), want %d (%v)", tcCase.name, len(got), got, len(tcCase.want), tcCase.want)
		}
		for addr, wantRole := range tcCase.want {
			if got[addr] != wantRole {
				t.Fatalf("%s: addr %x role = 0x%x, want 0x%x", tcCase.name, addr, got[addr], wantRole)
			}
		}
	}
}

func TestTxCollectorVMFramesPrecompileAndAncestorRevert(t *testing.T) {
	sender := testAddr(0x01)
	router := testAddr(0x02)
	childCreated := testAddr(0x03)
	revertedCreated := testAddr(0x04)
	delegateImpl := testAddr(0x05)
	bn128Add := vm.PrecompileAddress(0x06)
	ecRecover := vm.PrecompileAddress(0x01)
	beneficiary := testAddr(0x09)

	var tc TxCollector
	tc.Reset()

	// Depth 0: sender -> router (succeeds)
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.CALL, Depth: 0, From: sender, To: router})
	// Depth 1: router DELEGATECALL delegateImpl (succeeds)
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.DELEGATECALL, Depth: 1, From: router, To: delegateImpl})
	// Depth 2: committed precompile 0x06 bn128Add
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.STATICCALL, Depth: 2, From: router, To: bn128Add})
	tc.HandlePrecompile(vm.PrecompileCallEvent{Op: vm.STATICCALL, Caller: router, Target: bn128Add, Success: true})
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameExit, Op: vm.STATICCALL, Depth: 2, From: router, To: bn128Add, IsPrecompile: true})
	// Depth 2: committed CREATE2 -> childCreated
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.CREATE2, Depth: 2, From: router, To: childCreated, IsCreate: true})
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameExit, Op: vm.CREATE2, Depth: 2, From: router, To: childCreated, IsCreate: true})
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameExit, Op: vm.DELEGATECALL, Depth: 1, From: router, To: delegateImpl})

	// Depth 1: failing subframe that succeeds internally on CREATE + ecRecover, then reverts!
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.CALL, Depth: 1, From: router, To: delegateImpl})
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.CREATE, Depth: 2, From: delegateImpl, To: revertedCreated, IsCreate: true})
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameExit, Op: vm.CREATE, Depth: 2, From: delegateImpl, To: revertedCreated, IsCreate: true})
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameEnter, Op: vm.STATICCALL, Depth: 2, From: delegateImpl, To: ecRecover})
	tc.HandlePrecompile(vm.PrecompileCallEvent{Op: vm.STATICCALL, Caller: delegateImpl, Target: ecRecover, Success: true})
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameExit, Op: vm.STATICCALL, Depth: 2, From: delegateImpl, To: ecRecover, IsPrecompile: true})
	// Depth 1 fails -> must discard revertedCreated's RoleCreate and ecRecover's RolePrecompileCommit!
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameExit, Op: vm.CALL, Depth: 1, From: router, To: delegateImpl, Failed: true})

	// SELFDESTRUCT -> beneficiary
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceSelfDestruct, Op: vm.SELFDESTRUCT, Depth: 0, From: router, To: beneficiary})
	// Depth 0 exits cleanly
	tc.HandleVMCallTrace(vm.CallTraceEvent{Kind: vm.CallTraceFrameExit, Op: vm.CALL, Depth: 0, From: sender, To: router})

	var bc BlockCollector
	bc.Reset(500, 1)
	bc.FlushTx(0, true, &tc)
	rec := bc.BuildRecord()

	wantMask := vm.PrecompileBitMask(bn128Add) | vm.PrecompileBitMask(ecRecover)
	if rec.PrecompilePresenceMask != wantMask {
		t.Fatalf("PrecompilePresenceMask = 0x%x, want 0x%x", rec.PrecompilePresenceMask, wantMask)
	}

	roles := make(map[common.AccountID]rawdb.CallTraceRole)
	for _, e := range rec.Entries {
		roles[e.Addr] = e.Role
	}
	if roles[childCreated.AccountID()]&rawdb.CallTraceRoleCreate == 0 {
		t.Fatalf("expected committed childCreated to have RoleCreate, got 0x%x", roles[childCreated.AccountID()])
	}
	if roles[revertedCreated.AccountID()]&rawdb.CallTraceRoleCreate != 0 {
		t.Fatalf("expected ancestor-reverted CREATE to NOT have RoleCreate, got 0x%x", roles[revertedCreated.AccountID()])
	}
	if roles[revertedCreated.AccountID()]&(rawdb.CallTraceRoleTo|rawdb.CallTraceRoleInternal) == 0 {
		t.Fatalf("expected ancestor-reverted CREATE to still be indexed as To|Internal, got 0x%x", roles[revertedCreated.AccountID()])
	}
	if roles[bn128Add.AccountID()]&(rawdb.CallTraceRolePrecompile|rawdb.CallTraceRolePrecompileOk|rawdb.CallTraceRolePrecompileCommit) !=
		(rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileOk | rawdb.CallTraceRolePrecompileCommit) {
		t.Fatalf("unexpected bn128Add role 0x%x", roles[bn128Add.AccountID()])
	}
	if roles[ecRecover.AccountID()]&rawdb.CallTraceRolePrecompileCommit != 0 {
		t.Fatalf("expected ancestor-reverted ecRecover to NOT have RolePrecompileCommit, got 0x%x", roles[ecRecover.AccountID()])
	}
	if roles[ecRecover.AccountID()]&(rawdb.CallTraceRolePrecompile|rawdb.CallTraceRolePrecompileOk) !=
		(rawdb.CallTraceRolePrecompile | rawdb.CallTraceRolePrecompileOk) {
		t.Fatalf("expected ancestor-reverted ecRecover to still have Precompile|Ok, got 0x%x", roles[ecRecover.AccountID()])
	}
	if roles[delegateImpl.AccountID()]&(rawdb.CallTraceRoleTo|rawdb.CallTraceRoleInternal) == 0 {
		t.Fatalf("expected DELEGATECALL target to be indexed, got 0x%x", roles[delegateImpl.AccountID()])
	}
	if roles[beneficiary.AccountID()]&(rawdb.CallTraceRoleTo|rawdb.CallTraceRoleInternal) == 0 {
		t.Fatalf("expected SELFDESTRUCT beneficiary to be indexed, got 0x%x", roles[beneficiary.AccountID()])
	}
}

func TestBlockCollectorBuildRecordDefensiveCopyAndTakeRawRecord(t *testing.T) {
	a1 := testAddr(0x01).AccountID()
	a2 := testAddr(0x02).AccountID()

	var bc BlockCollector
	bc.Reset(77, 2)
	var tc TxCollector
	tc.Reset()
	tc.Add(a2, rawdb.CallTraceRoleTo)
	tc.Add(a1, rawdb.CallTraceRoleFrom)
	bc.FlushTx(1, true, &tc)
	tc.Reset()
	tc.Add(a1, rawdb.CallTraceRoleTo)
	bc.FlushTx(1, true, &tc)

	// BuildRecord must return an independent normalized copy without mutating bc.Entries.
	built := bc.BuildRecord()
	if len(bc.Entries) != 3 {
		t.Fatalf("BuildRecord mutated bc.Entries len = %d, want 3", len(bc.Entries))
	}
	if len(built.Entries) != 2 || built.Entries[0].Addr != a1 || built.Entries[0].Role != (rawdb.CallTraceRoleFrom|rawdb.CallTraceRoleTo) {
		t.Fatalf("unexpected BuildRecord output: %+v", built.Entries)
	}

	// Mutating bc after BuildRecord (e.g. Reset) must not corrupt built.Entries.
	builtSnap := append([]rawdb.CallTraceBlockEntry(nil), built.Entries...)
	rawRec := bc.TakeRawRecord()
	if bc.Entries != nil {
		t.Fatalf("TakeRawRecord did not detach bc.Entries")
	}
	rawRec.Entries = rawdb.NormalizeCallTraceBlockEntries(rawRec.Entries)
	if len(rawRec.Entries) != len(builtSnap) {
		t.Fatalf("normalized TakeRawRecord len=%d != BuildRecord len=%d", len(rawRec.Entries), len(builtSnap))
	}
	for i := range builtSnap {
		if rawRec.Entries[i] != builtSnap[i] || built.Entries[i] != builtSnap[i] {
			t.Fatalf("entry %d mismatch: raw=%+v built=%+v snap=%+v", i, rawRec.Entries[i], built.Entries[i], builtSnap[i])
		}
	}
}

func TestBlockCollectorLazyReservationAndTakeRawRecordTrim(t *testing.T) {
	var bc BlockCollector
	var tc TxCollector

	// Empty transactions never allocate b.Entries eagerly.
	bc.Reset(101, 500)
	tc.Reset()
	bc.FlushTx(0, true, &tc)
	if bc.Entries != nil {
		t.Fatalf("expected nil b.Entries on zero-participant tx, got cap=%d", cap(bc.Entries))
	}
	emptyRec := bc.TakeRawRecord()
	if emptyRec.Entries != nil {
		t.Fatalf("expected nil empty TakeRawRecord entries")
	}

	// First non-empty FlushTx allocates bounded initial capacity (min(2*TxCount, 4096)).
	bc.Reset(102, 5000)
	tc.Reset()
	tc.Add(testAddr(0x01).AccountID(), rawdb.CallTraceRoleFrom)
	bc.FlushTx(0, true, &tc)
	if got := cap(bc.Entries); got != 4096 {
		t.Fatalf("unexpected lazy reserved cap=%d for TxCount=5000, want 4096", got)
	}
	// Oversized cap (4096 for len=1) must be trimmed to exact len on TakeRawRecord.
	trimmed := bc.TakeRawRecord()
	if len(trimmed.Entries) != 1 || cap(trimmed.Entries) != 1 {
		t.Fatalf("expected trimmed len=1 cap=1, got len=%d cap=%d", len(trimmed.Entries), cap(trimmed.Entries))
	}
	// Reuse bc and mutate Entries; trimmed must keep an independent value copy.
	bc.Reset(102, 5)
	tc.Reset()
	tc.Add(testAddr(0x02).AccountID(), rawdb.CallTraceRoleTo)
	bc.FlushTx(1, true, &tc)
	if len(trimmed.Entries) != 1 ||
		trimmed.Entries[0].Addr != testAddr(0x01).AccountID() ||
		trimmed.Entries[0].TxIndex != 0 ||
		trimmed.Entries[0].Role != rawdb.CallTraceRoleFrom {
		t.Fatalf("trimmed.Entries[0] corrupted after bc reuse: got=%+v", trimmed.Entries)
	}

	// Empty reusable non-nil slice after Reset is dropped to nil on empty TakeRawRecord.
	bc.Entries = make([]rawdb.CallTraceBlockEntry, 0, 128)
	bc.Reset(103, 5)
	if got := bc.TakeRawRecord(); got.Entries != nil {
		t.Fatalf("expected nil Entries for empty block even with pre-warmed cap, got %+v", got.Entries)
	}
}
