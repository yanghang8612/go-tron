package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type p4ColdQuery struct {
	flatDomain rawdb.StateFlatDomain
	owner      tcommon.Address
	generation uint64
	domain     kvdomains.KVDomain
	keys       [][]byte
}

// p4ColdHistoryRecorder serves pruned StateDomainChange and StateTxRange rows
// from memory while recording routed FirstStateDomainChangesByKeysContext calls
// separately from unrouted IterateStateDomainChangesByKey / IterateStateDomainChanges
// scans. Safe for concurrent use in -race tests.
type p4ColdHistoryRecorder struct {
	mu            sync.Mutex
	changes       []*rawdb.StateDomainChange
	txRanges      map[uint64]rawdb.StateTxRange
	prunedThrough uint64
	genericCalls  int
	unroutedCalls []p4ColdQuery
	routedCalls   []p4ColdQuery
}

func newP4ColdHistoryFromFixture(t *testing.T, f *historyFixture) *p4ColdHistoryRecorder {
	t.Helper()
	rec := &p4ColdHistoryRecorder{
		txRanges:      make(map[uint64]rawdb.StateTxRange, f.head),
		prunedThrough: f.head,
	}
	for blockNum := uint64(1); blockNum <= f.head; blockNum++ {
		tr, ok, err := rawdb.ReadStateTxRange(f.disk, blockNum)
		if err != nil {
			t.Fatalf("ReadStateTxRange(%d): %v", blockNum, err)
		}
		if ok {
			rec.txRanges[blockNum] = *tr
		}
		if err := rawdb.IterateStateDomainChanges(f.disk, blockNum, func(change *rawdb.StateDomainChange) (bool, error) {
			rec.changes = append(rec.changes, cloneHistoryDomainChange(change))
			return true, nil
		}); err != nil {
			t.Fatalf("IterateStateDomainChanges(%d): %v", blockNum, err)
		}
	}
	sortStateDomainChanges(rec.changes)
	f.pruneHotStateDomainHistory()
	return rec
}

func (r *p4ColdHistoryRecorder) resetCounters() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.genericCalls = 0
	r.unroutedCalls = nil
	r.routedCalls = nil
}

func (r *p4ColdHistoryRecorder) snapshotCounters() (generic int, unrouted, routed []p4ColdQuery) {
	r.mu.Lock()
	defer r.mu.Unlock()
	generic = r.genericCalls
	unrouted = append([]p4ColdQuery(nil), r.unroutedCalls...)
	routed = append([]p4ColdQuery(nil), r.routedCalls...)
	return generic, unrouted, routed
}

func (r *p4ColdHistoryRecorder) countDomainQueries(domain kvdomains.KVDomain) (routedCount, unroutedCount int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, q := range r.routedCalls {
		if q.flatDomain == rawdb.StateFlatDomainKVLatest && q.domain == domain {
			routedCount++
		}
	}
	for _, q := range r.unroutedCalls {
		if q.flatDomain == rawdb.StateFlatDomainKVLatest && q.domain == domain {
			unroutedCount++
		}
	}
	return routedCount, unroutedCount
}

func (r *p4ColdHistoryRecorder) HotPrunedThroughBlock() (uint64, bool, error) {
	return r.prunedThrough, r.prunedThrough > 0, nil
}

func (r *p4ColdHistoryRecorder) StateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	row, ok := r.txRanges[blockNum]
	if !ok {
		return nil, false, nil
	}
	cp := row
	return &cp, true, nil
}

func (r *p4ColdHistoryRecorder) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	r.mu.Lock()
	r.genericCalls++
	r.mu.Unlock()
	for _, change := range r.changes {
		if change.TxNum < fromTxNum || change.TxNum > toTxNum {
			continue
		}
		cont, err := fn(cloneHistoryDomainChange(change))
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (r *p4ColdHistoryRecorder) IterateStateDomainChangesByKey(fromTxNum, toTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	r.mu.Lock()
	r.unroutedCalls = append(r.unroutedCalls, p4ColdQuery{
		flatDomain: flatDomain,
		owner:      owner,
		generation: generation,
		domain:     domain,
		keys:       [][]byte{append([]byte(nil), key...)},
	})
	r.mu.Unlock()
	for _, change := range r.changes {
		if change.TxNum < fromTxNum || change.TxNum > toTxNum || change.FlatDomain != flatDomain || change.Owner != owner {
			continue
		}
		if flatDomain == rawdb.StateFlatDomainKVLatest && (change.Generation != generation || change.Domain != domain || !bytes.Equal(change.Key, key)) {
			continue
		}
		cont, err := fn(cloneHistoryDomainChange(change))
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (r *p4ColdHistoryRecorder) FirstStateDomainChangesByKeysContext(ctx context.Context, fromTxNum, toTxNum uint64, flatDomain rawdb.StateFlatDomain, owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, keys [][]byte) (map[string]*rawdb.StateDomainChange, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keysCopy := make([][]byte, len(keys))
	for i, k := range keys {
		keysCopy[i] = append([]byte(nil), k...)
	}
	r.mu.Lock()
	r.routedCalls = append(r.routedCalls, p4ColdQuery{
		flatDomain: flatDomain,
		owner:      owner,
		generation: generation,
		domain:     domain,
		keys:       keysCopy,
	})
	r.mu.Unlock()

	out := make(map[string]*rawdb.StateDomainChange, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, change := range r.changes {
			if change.TxNum < fromTxNum || change.TxNum > toTxNum || change.FlatDomain != flatDomain || change.Owner != owner {
				continue
			}
			if flatDomain == rawdb.StateFlatDomainKVLatest && (change.Generation != generation || change.Domain != domain || !bytes.Equal(change.Key, key)) {
				continue
			}
			cur := out[string(key)]
			if cur == nil || stateDomainChangeLess(change, cur) {
				out[string(key)] = cloneHistoryDomainChange(change)
			}
		}
	}
	return out, nil
}

func dpUint64Bytes(v uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return buf[:]
}

func openHistoricalStateDB(t *testing.T, f *historyFixture, cold StateDomainChangeColdHistory, blockNum uint64) (*StateDB, *PersistentHistoryReader) {
	t.Helper()
	reader := NewPersistentHistoryReaderWithColdHistory(f.disk, f.state, f.head, cold)
	if err := reader.SetHotHistoryBlockRange(blockNum, f.head); err != nil {
		t.Fatalf("SetHotHistoryBlockRange(%d, %d): %v", blockNum, f.head, err)
	}
	sdb, err := New(tcommon.Hash{}, NewDatabase(f.disk))
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	sdb.SetHistoricalLatestView(reader, blockNum)
	return sdb, reader
}

func mustSetCycleDP(t *testing.T, s *StateDB, cycle uint64) {
	t.Helper()
	if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("current_cycle_number"), dpUint64Bytes(cycle)); err != nil {
		t.Fatalf("set current_cycle_number=%d: %v", cycle, err)
	}
}

func mustWriteCS(t *testing.T, s *StateDB, addr tcommon.Address, usage, factor, cycle int64) {
	t.Helper()
	cs := types.NewContractStateFromPB(&contractpb.ContractState{
		EnergyUsage:  usage,
		EnergyFactor: factor,
		UpdateCycle:  cycle,
	})
	if err := s.WriteContractState(addr, cs); err != nil {
		t.Fatalf("WriteContractState(%s): %v", addr.Hex(), err)
	}
}

func TestContractRuntimeStateFastPath(t *testing.T) {
	f := newHistoryFixture(t)
	neverCalled := testAddr(0xA1)
	quietA := testAddr(0xA2)
	quietA2 := testAddr(0xA3)
	sameCycleB := testAddr(0xA4)
	laterCreatedC := testAddr(0xA5)
	laterUpdatedD := testAddr(0xA6)
	recreatedE := testAddr(0xA7)
	corruptF := testAddr(0xA8)
	boundaryG := testAddr(0xA9)
	hotHeadH := testAddr(0xAA)
	zeroCycleZ := testAddr(0xAB)

	// Block 1: cycle 10; create contracts, seed initial ContractRuntimeState rows.
	f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
		s.CreateAccount(tcommon.SystemAccountAddress, corepb.AccountType_Normal)
		mustSetCycleDP(t, s, 10)
		for _, addr := range []tcommon.Address{neverCalled, quietA, quietA2, sameCycleB, laterCreatedC, laterUpdatedD, recreatedE, corruptF, boundaryG, hotHeadH, zeroCycleZ} {
			s.CreateAccount(addr, corepb.AccountType_Contract)
		}
		mustWriteCS(t, s, quietA, 111, 1000, 10)
		mustWriteCS(t, s, quietA2, 222, 2000, 10)
		mustWriteCS(t, s, laterUpdatedD, 333, 3000, 10)
		mustWriteCS(t, s, recreatedE, 444, 4000, 10)
		mustWriteCS(t, s, corruptF, 555, 5000, 10)
		mustWriteCS(t, s, boundaryG, 600, 6000, 10)
		mustWriteCS(t, s, hotHeadH, 710, 7000, 10)
		mustWriteCS(t, s, zeroCycleZ, 810, 0, 0)
	})
	// Block 2 (maintenance boundary): boundaryG updates during cycle 10, then cycle advances to 11.
	f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
		mustWriteCS(t, s, boundaryG, 650, 6000, 10)
		mustSetCycleDP(t, s, 11)
	})
	// Block 3: cycle 11; sameCycleB written first time in cycle 11; recreatedE self-destructs.
	f.applyBlock(tcommon.Hash{3}, func(s *StateDB) {
		mustWriteCS(t, s, sameCycleB, 700, 1500, 11)
		s.SelfDestruct(recreatedE)
	})
	// Block 4: cycle 11; recreatedE recreated via CREATE2 (gen 1, no gen-1 ContractRuntimeState).
	f.applyBlock(tcommon.Hash{4}, func(s *StateDB) {
		s.CreateAccount(recreatedE, corepb.AccountType_Contract)
	})
	// Block 5: STILL cycle 11; sameCycleB updated AGAIN in the same cycle 11!
	f.applyBlock(tcommon.Hash{5}, func(s *StateDB) {
		mustWriteCS(t, s, sameCycleB, 999, 1500, 11)
	})
	// Block 6: cycle advances to 12; laterCreatedC created, laterUpdatedD updated, corruptF overwritten with corrupt bytes.
	f.applyBlock(tcommon.Hash{6}, func(s *StateDB) {
		mustSetCycleDP(t, s, 12)
		mustWriteCS(t, s, laterCreatedC, 800, 0, 12)
		mustWriteCS(t, s, laterUpdatedD, 888, 3500, 12)
		if err := s.SetAccountKV(corruptF, kvdomains.ContractRuntimeState, contractStateKVKey, []byte{0xff, 0xfe}); err != nil {
			t.Fatalf("write corruptF: %v", err)
		}
	})
	// Block 7: head at cycle 13; hotHeadH updated in head cycle, zeroCycleZ updated with synthetic cycle=0.
	f.applyBlock(tcommon.Hash{7}, func(s *StateDB) {
		mustSetCycleDP(t, s, 13)
		mustWriteCS(t, s, hotHeadH, 790, 7500, 13)
		mustWriteCS(t, s, zeroCycleZ, 890, 0, 0)
	})

	cold := newP4ColdHistoryFromFixture(t, f)

	// Query at block 4 (targetCycle = 11).
	sdb, _ := openHistoricalStateDB(t, f, cold, 4)

	// (a) Absent at head -> 0 cold ContractRuntimeState AND 0 SystemDynamicProperty scans.
	cold.resetCounters()
	if got := sdb.ReadContractState(neverCalled); got != nil {
		t.Fatalf("neverCalled at block 4 = %+v, want nil", got.Proto())
	}
	if rCRS, uCRS := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 0 || uCRS != 0 {
		t.Fatalf("neverCalled ContractRuntimeState cold queries = routed:%d unrouted:%d, want 0/0", rCRS, uCRS)
	}
	if rDP, uDP := cold.countDomainQueries(kvdomains.SystemDynamicProperty); rDP != 0 || uDP != 0 {
		t.Fatalf("neverCalled SystemDynamicProperty cold queries = routed:%d unrouted:%d, want 0/0", rDP, uDP)
	}

	// (b) head.UpdateCycle (10) < targetCycle (11) -> exact head value, 0 cold ContractRuntimeState scans!
	cold.resetCounters()
	gotA := sdb.ReadContractState(quietA)
	if gotA == nil || gotA.EnergyUsage() != 111 || gotA.EnergyFactor() != 1000 || gotA.UpdateCycle() != 10 {
		t.Fatalf("quietA at block 4 = %+v, want usage=111 factor=1000 cycle=10", gotA)
	}
	if rCRS, uCRS := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 0 || uCRS != 0 {
		t.Fatalf("quietA ContractRuntimeState cold queries = routed:%d unrouted:%d, want 0/0", rCRS, uCRS)
	}
	if rDP, uDP := cold.countDomainQueries(kvdomains.SystemDynamicProperty); rDP != 1 || uDP != 0 {
		t.Fatalf("quietA SystemDynamicProperty cold queries = routed:%d unrouted:%d, want 1/0 (routed current_cycle_number)", rDP, uDP)
	}

	// Second quiet contract at same block 4 reuses cached targetCycle -> 0 cold queries for BOTH domains!
	cold.resetCounters()
	gotA2 := sdb.ReadContractState(quietA2)
	if gotA2 == nil || gotA2.EnergyUsage() != 222 || gotA2.EnergyFactor() != 2000 || gotA2.UpdateCycle() != 10 {
		t.Fatalf("quietA2 at block 4 = %+v, want usage=222 factor=2000 cycle=10", gotA2)
	}
	if rCRS, uCRS := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 0 || uCRS != 0 {
		t.Fatalf("quietA2 ContractRuntimeState cold queries = routed:%d unrouted:%d, want 0/0", rCRS, uCRS)
	}
	if rDP, uDP := cold.countDomainQueries(kvdomains.SystemDynamicProperty); rDP != 0 || uDP != 0 {
		t.Fatalf("quietA2 SystemDynamicProperty cold queries = routed:%d unrouted:%d, want 0/0 (cached)", rDP, uDP)
	}

	// (c) head.UpdateCycle (11) == targetCycle (11) -> MUST consult cold history and return block 3/4 value (700), NOT head (999)!
	cold.resetCounters()
	gotB := sdb.ReadContractState(sameCycleB)
	if gotB == nil || gotB.EnergyUsage() != 700 || gotB.EnergyFactor() != 1500 || gotB.UpdateCycle() != 11 {
		t.Fatalf("sameCycleB at block 4 = %+v, want usage=700 factor=1500 cycle=11", gotB)
	}
	if rCRS, uCRS := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 1 || uCRS != 0 {
		t.Fatalf("sameCycleB ContractRuntimeState cold queries = routed:%d unrouted:%d, want 1/0", rCRS, uCRS)
	}

	// (d) head.UpdateCycle (12) > targetCycle (11) -> MUST consult cold history!
	cold.resetCounters()
	if gotC := sdb.ReadContractState(laterCreatedC); gotC != nil {
		t.Fatalf("laterCreatedC at block 4 = %+v, want nil (created at block 6)", gotC.Proto())
	}
	if rCRS, _ := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 1 {
		t.Fatalf("laterCreatedC ContractRuntimeState routed queries = %d, want 1", rCRS)
	}

	cold.resetCounters()
	gotD := sdb.ReadContractState(laterUpdatedD)
	if gotD == nil || gotD.EnergyUsage() != 333 || gotD.EnergyFactor() != 3000 || gotD.UpdateCycle() != 10 {
		t.Fatalf("laterUpdatedD at block 4 = %+v, want usage=333 factor=3000 cycle=10", gotD)
	}
	if rCRS, _ := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 1 {
		t.Fatalf("laterUpdatedD ContractRuntimeState routed queries = %d, want 1", rCRS)
	}

	// (e) CREATE2 gen-1 fallback to gen-0: gen=1 hits Fast Path A (!headExists), gen=0 hits Fast Path B (10 < 11) -> 0 cold ContractRuntimeState scans!
	cold.resetCounters()
	gotE := sdb.ReadContractState(recreatedE)
	if gotE == nil || gotE.EnergyUsage() != 444 || gotE.EnergyFactor() != 4000 || gotE.UpdateCycle() != 10 {
		t.Fatalf("recreatedE at block 4 = %+v, want gen-0 usage=444 factor=4000 cycle=10", gotE)
	}
	if rCRS, uCRS := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 0 || uCRS != 0 {
		t.Fatalf("recreatedE ContractRuntimeState cold queries = routed:%d unrouted:%d, want 0/0", rCRS, uCRS)
	}

	// (f) Corrupt head ContractRuntimeState bytes -> falls through cleanly to cold history, recovering valid block 1 state!
	cold.resetCounters()
	gotF := sdb.ReadContractState(corruptF)
	if gotF == nil || gotF.EnergyUsage() != 555 || gotF.EnergyFactor() != 5000 || gotF.UpdateCycle() != 10 {
		t.Fatalf("corruptF at block 4 = %+v, want block-1 usage=555 factor=5000 cycle=10", gotF)
	}
	if rCRS, _ := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 1 {
		t.Fatalf("corruptF ContractRuntimeState routed queries = %d, want 1", rCRS)
	}

	// (g) Maintenance boundary precision:
	// At block 2 (cycle just became 11 at end of block 2): boundaryG updated in block 2 with UpdateCycle=10 < 11 -> 0 cold ContractRuntimeState scans, exact value 650.
	sdbAt2, _ := openHistoricalStateDB(t, f, cold, 2)
	cold.resetCounters()
	gotG2 := sdbAt2.ReadContractState(boundaryG)
	if gotG2 == nil || gotG2.EnergyUsage() != 650 || gotG2.UpdateCycle() != 10 {
		t.Fatalf("boundaryG at block 2 = %+v, want usage=650 cycle=10", gotG2)
	}
	if rCRS, uCRS := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 0 || uCRS != 0 {
		t.Fatalf("boundaryG at block 2 ContractRuntimeState cold queries = routed:%d unrouted:%d, want 0/0", rCRS, uCRS)
	}

	// At block 1 (cycle was 10 at end of block 1): head.UpdateCycle (10) == targetCycle (10) -> MUST consult cold history and recover pre-block-2 value 600!
	sdbAt1, _ := openHistoricalStateDB(t, f, cold, 1)
	cold.resetCounters()
	gotG1 := sdbAt1.ReadContractState(boundaryG)
	if gotG1 == nil || gotG1.EnergyUsage() != 600 || gotG1.UpdateCycle() != 10 {
		t.Fatalf("boundaryG at block 1 = %+v, want usage=600 cycle=10", gotG1)
	}
	if rCRS, uCRS := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 1 || uCRS != 0 {
		t.Fatalf("boundaryG at block 1 ContractRuntimeState cold queries = routed:%d unrouted:%d, want 1/0", rCRS, uCRS)
	}

	// (h) head.UpdateCycle == headCycle (13): skips historical current_cycle_number lookup on a fresh reader
	// and falls straight through to cold ContractRuntimeState history!
	sdbFresh, _ := openHistoricalStateDB(t, f, cold, 4)
	cold.resetCounters()
	gotH := sdbFresh.ReadContractState(hotHeadH)
	if gotH == nil || gotH.EnergyUsage() != 710 || gotH.EnergyFactor() != 7000 || gotH.UpdateCycle() != 10 {
		t.Fatalf("hotHeadH at block 4 = %+v, want block-1 usage=710 factor=7000 cycle=10", gotH)
	}
	if rCRS, _ := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 1 {
		t.Fatalf("hotHeadH ContractRuntimeState routed queries = %d, want 1", rCRS)
	}
	if rDP, uDP := cold.countDomainQueries(kvdomains.SystemDynamicProperty); rDP != 0 || uDP != 0 {
		t.Fatalf("hotHeadH SystemDynamicProperty cold queries = routed:%d unrouted:%d, want 0/0", rDP, uDP)
	}

	// (i) head.UpdateCycle == 0 (synthetic/uninitialized): never falsely satisfies headUpdateCycle < targetCycle.
	cold.resetCounters()
	gotZ := sdbFresh.ReadContractState(zeroCycleZ)
	if gotZ == nil || gotZ.EnergyUsage() != 810 || gotZ.UpdateCycle() != 0 {
		t.Fatalf("zeroCycleZ at block 4 = %+v, want block-1 usage=810 cycle=0", gotZ)
	}
	if rCRS, _ := cold.countDomainQueries(kvdomains.ContractRuntimeState); rCRS != 1 {
		t.Fatalf("zeroCycleZ ContractRuntimeState routed queries = %d, want 1", rCRS)
	}
}

func TestStorageOptimizationPossiblyEnabledAtUsesRoutedLookups(t *testing.T) {
	t.Run("proposal_108_key_flag_only", func(t *testing.T) {
		f := newHistoryFixture(t)
		addr := testAddr(0xB1)
		slot1 := tcommon.Hash{0xE1}
		slot2 := tcommon.Hash{0xE2}
		meta := &contractpb.SmartContract{
			ContractAddress: addr.Bytes(),
			TrxHash:         bytes.Repeat([]byte{0x22}, 32),
			Version:         1,
		}
		legacy1 := tcommon.HexToHash("1111")
		legacy2 := tcommon.HexToHash("2222")
		opt1 := tcommon.HexToHash("3333")

		// Block 1: DP initialized, neither optimization flag active.
		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(tcommon.SystemAccountAddress, corepb.AccountType_Normal)
			if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("maintenance_time_interval"), dpUint64Bytes(21_600_000)); err != nil {
				t.Fatal(err)
			}
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetContract(addr, meta)
			s.SetState(addr, slot1, legacy1)
			s.SetState(addr, slot2, legacy2)
		})
		// Block 2: Proposal 108 activates allow_optimize_tvm_storage_key=1 (param 102 only, param 99 remains 0).
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage_key"), dpUint64Bytes(1)); err != nil {
				t.Fatal(err)
			}
			if err := s.SetAccountKV(addr, kvdomains.ContractStorage, OptimizedStorageRowKey(addr, slot1, meta), opt1[:]); err != nil {
				t.Fatal(err)
			}
		})
		// Block 3: head.
		f.applyBlock(tcommon.Hash{3}, func(*StateDB) {})

		cold := newP4ColdHistoryFromFixture(t, f)

		// Before activation (block 1): storageOptimizationPossiblyEnabledAt == false, 0 unrouted scans!
		rBefore := NewPersistentHistoryReaderWithColdHistory(f.disk, f.state, f.head, cold)
		if err := rBefore.SetHotHistoryBlockRange(1, f.head); err != nil {
			t.Fatal(err)
		}
		cold.resetCounters()
		got1, err := rBefore.StorageAt(addr, slot1, 1)
		if err != nil || got1 != legacy1 {
			t.Fatalf("StorageAt(block 1, slot1) = %x, %v; want %x", got1, err, legacy1)
		}
		generic, unrouted, routed := cold.snapshotCounters()
		if generic != 0 || len(unrouted) != 0 {
			t.Fatalf("before activation used unrouted cold scan: generic=%d unrouted=%+v", generic, unrouted)
		}
		sawDPKey := false
		for _, q := range routed {
			if q.domain == kvdomains.SystemDynamicProperty {
				for _, k := range q.keys {
					if string(k) == "allow_optimize_tvm_storage" {
						t.Fatalf("unexpected query for disabled-at-head allow_optimize_tvm_storage")
					}
					if string(k) == "allow_optimize_tvm_storage_key" {
						sawDPKey = true
					}
				}
			}
			if q.domain == kvdomains.ContractStorage {
				for _, k := range q.keys {
					if len(k) == OptimizedStorageRowKeyLength {
						t.Fatalf("unexpected 48-byte OptimizedStorageRowKey lookup before activation: %x", k)
					}
				}
			}
		}
		if !sawDPKey {
			t.Fatalf("expected routed FirstStateDomainChangesByKeysContext query for allow_optimize_tvm_storage_key, got routed=%+v", routed)
		}

		// Second slot at same block 1 must hit cacheKindStorageOpt -> 0 extra DP lookups.
		cold.resetCounters()
		got2, err := rBefore.StorageAt(addr, slot2, 1)
		if err != nil || got2 != legacy2 {
			t.Fatalf("StorageAt(block 1, slot2) = %x, %v; want %x", got2, err, legacy2)
		}
		if rDP, uDP := cold.countDomainQueries(kvdomains.SystemDynamicProperty); rDP != 0 || uDP != 0 {
			t.Fatalf("cached block 1 DP queries = routed:%d unrouted:%d, want 0/0", rDP, uDP)
		}

		// At/after activation (block 2): storageOptimizationPossiblyEnabledAt == true, 0 unrouted scans!
		rAfter := NewPersistentHistoryReaderWithColdHistory(f.disk, f.state, f.head, cold)
		if err := rAfter.SetHotHistoryBlockRange(2, f.head); err != nil {
			t.Fatal(err)
		}
		cold.resetCounters()
		gotOpt, err := rAfter.StorageAt(addr, slot1, 2)
		if err != nil || gotOpt != opt1 {
			t.Fatalf("StorageAt(block 2, slot1) = %x, %v; want %x", gotOpt, err, opt1)
		}
		generic, unrouted, routed = cold.snapshotCounters()
		if generic != 0 || len(unrouted) != 0 {
			t.Fatalf("after activation used unrouted cold scan: generic=%d unrouted=%+v", generic, unrouted)
		}
		sawOptBatch := false
		for _, q := range routed {
			if q.domain == kvdomains.ContractStorage && len(q.keys) == 2 && bytes.Equal(q.keys[0], OptimizedStorageRowKey(addr, slot1, meta)) {
				sawOptBatch = true
			}
		}
		if !sawOptBatch {
			t.Fatalf("expected routed 2-key ContractStorage batch after activation, got routed=%+v", routed)
		}

		// AccountKVAt on batched cold history also uses routed lookups (0 unrouted calls).
		cold.resetCounters()
		rawFlag, ok, err := rAfter.AccountKVAt(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage_key"), 1)
		if err != nil || ok || len(rawFlag) != 0 {
			t.Fatalf("AccountKVAt(block 1) = %x ok=%v err=%v, want absent", rawFlag, ok, err)
		}
		generic, unrouted, _ = cold.snapshotCounters()
		if generic != 0 || len(unrouted) != 0 {
			t.Fatalf("AccountKVAt used unrouted cold scan: generic=%d unrouted=%+v", generic, unrouted)
		}
	})

	t.Run("proposal_99_and_system_gen_bump", func(t *testing.T) {
		f := newHistoryFixture(t)
		addr := testAddr(0xB2)
		slot := tcommon.Hash{0xE3}
		legacyVal := tcommon.HexToHash("aaaa")
		optVal := tcommon.HexToHash("bbbb")

		// Block 1: system account gen 0, DP initialized without opt flags.
		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(tcommon.SystemAccountAddress, corepb.AccountType_Normal)
			if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("maintenance_time_interval"), dpUint64Bytes(21_600_000)); err != nil {
				t.Fatal(err)
			}
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetState(addr, slot, legacyVal)
		})
		// Block 2: Proposal 99 activates allow_optimize_tvm_storage=1 (still gen 0).
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage"), dpUint64Bytes(1)); err != nil {
				t.Fatal(err)
			}
			if err := s.SetAccountKV(addr, kvdomains.ContractStorage, OptimizedStorageRowKey(addr, slot, nil), optVal[:]); err != nil {
				t.Fatal(err)
			}
		})
		// Block 3: synthetic SystemAccountAddress generation bump to gen 1, carrying DP forward.
		f.applyBlock(tcommon.Hash{3}, func(s *StateDB) {
			if err := s.ResetAccountKV(tcommon.SystemAccountAddress); err != nil {
				t.Fatal(err)
			}
			if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("maintenance_time_interval"), dpUint64Bytes(21_600_000)); err != nil {
				t.Fatal(err)
			}
			if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage"), dpUint64Bytes(1)); err != nil {
				t.Fatal(err)
			}
		})

		cold := newP4ColdHistoryFromFixture(t, f)

		for _, tc := range []struct {
			block uint64
			want  tcommon.Hash
			opt   bool
		}{
			{1, legacyVal, false},
			{2, optVal, true},
		} {
			r := NewPersistentHistoryReaderWithColdHistory(f.disk, f.state, f.head, cold)
			if err := r.SetHotHistoryBlockRange(tc.block, f.head); err != nil {
				t.Fatal(err)
			}
			cold.resetCounters()
			enabled, err := r.storageOptimizationPossiblyEnabledAt(tc.block)
			if err != nil || enabled != tc.opt {
				t.Fatalf("block %d storageOptimizationPossiblyEnabledAt = %v, %v; want %v", tc.block, enabled, err, tc.opt)
			}
			got, err := r.StorageAt(addr, slot, tc.block)
			if err != nil || got != tc.want {
				t.Fatalf("block %d StorageAt = %x, %v; want %x", tc.block, got, err, tc.want)
			}
			generic, unrouted, _ := cold.snapshotCounters()
			if generic != 0 || len(unrouted) != 0 {
				t.Fatalf("block %d used unrouted cold scan: generic=%d unrouted=%+v", tc.block, generic, unrouted)
			}
		}
	})
}

func TestImmutableContractMetadataLayoutShortcut(t *testing.T) {
	t.Run("same_gen_skips_cold_layout_preserves_mutable_runtime", func(t *testing.T) {
		f := newHistoryFixture(t)
		contract := testAddr(0xC1)
		origin := testAddr(0xC2)
		slot := tcommon.Hash{0xF1}
		optSlot := tcommon.Hash{0xF8}
		val1 := tcommon.HexToHash("1001")
		val2 := tcommon.HexToHash("2002")
		optVal1 := tcommon.HexToHash("3003")
		optVal2 := tcommon.HexToHash("4004")
		trxHash := bytes.Repeat([]byte{0x44}, 32)
		meta1 := &contractpb.SmartContract{
			OriginAddress:              origin.Bytes(),
			ContractAddress:            contract.Bytes(),
			TrxHash:                    trxHash,
			Version:                    1,
			ConsumeUserResourcePercent: 30,
			OriginEnergyLimit:          1_000_000,
		}

		// Block 1: deploy contract with initial mutable settings (percent=30, originLimit=1_000_000).
		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(contract, corepb.AccountType_Contract)
			s.SetContract(contract, meta1)
			s.SetState(contract, slot, val1)
			if err := s.SetAccountKV(contract, kvdomains.ContractStorage, OptimizedStorageRowKey(contract, optSlot, meta1), optVal1[:]); err != nil {
				t.Fatal(err)
			}
		})
		// Block 2: UpdateSetting + UpdateEnergyLimit mutate ConsumeUserResourcePercent/OriginEnergyLimit; storage changes.
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			s.SetContract(contract, &contractpb.SmartContract{
				OriginAddress:              origin.Bytes(),
				ContractAddress:            contract.Bytes(),
				TrxHash:                    trxHash,
				Version:                    1,
				ConsumeUserResourcePercent: 95,
				OriginEnergyLimit:          9_000_000,
			})
			s.SetState(contract, slot, val2)
			if err := s.SetAccountKV(contract, kvdomains.ContractStorage, OptimizedStorageRowKey(contract, optSlot, meta1), optVal2[:]); err != nil {
				t.Fatal(err)
			}
		})
		// Block 3: head.
		f.applyBlock(tcommon.Hash{3}, func(*StateDB) {})

		cold := newP4ColdHistoryFromFixture(t, f)
		sdb, _ := openHistoricalStateDB(t, f, cold, 1)

		// 1. StateDB.GetState -> storageRowKeyForObject must skip cold ContractMetadata!
		cold.resetCounters()
		if got := sdb.GetState(contract, slot); got != val1 {
			t.Fatalf("GetState(block 1) = %x, want %x", got, val1)
		}
		if rMeta, uMeta := cold.countDomainQueries(kvdomains.ContractMetadata); rMeta != 0 || uMeta != 0 {
			t.Fatalf("GetState cold ContractMetadata queries = routed:%d unrouted:%d, want 0/0", rMeta, uMeta)
		}

		// 2. StateDB.GetContractVersion must also skip cold ContractMetadata!
		cold.resetCounters()
		if ver, ok := sdb.GetContractVersion(contract); !ok || ver != 1 {
			t.Fatalf("GetContractVersion(block 1) = (%d, %v), want (1, true)", ver, ok)
		}
		if rMeta, uMeta := cold.countDomainQueries(kvdomains.ContractMetadata); rMeta != 0 || uMeta != 0 {
			t.Fatalf("GetContractVersion cold ContractMetadata queries = routed:%d unrouted:%d, want 0/0", rMeta, uMeta)
		}

		// 3. TVMStorage{Optimize: true, ProtectLegacyReads: true}.Read must skip cold ContractMetadata
		// for BOTH legacy fallback rows and 48-byte optimized rows!
		cold.resetCounters()
		tvmStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		gotTVM, existsTVM, aliasTVM, err := tvmStore.Read(sdb, contract, slot)
		if err != nil || aliasTVM || !existsTVM || gotTVM != val1 {
			t.Fatalf("TVMStorage.Read(block 1, legacy) = (%x, exists=%v, alias=%v, err=%v), want %x", gotTVM, existsTVM, aliasTVM, err, val1)
		}
		gotOptTVM, existsOptTVM, aliasOptTVM, err := tvmStore.Read(sdb, contract, optSlot)
		if err != nil || aliasOptTVM || !existsOptTVM || gotOptTVM != optVal1 {
			t.Fatalf("TVMStorage.Read(block 1, opt) = (%x, exists=%v, alias=%v, err=%v), want %x", gotOptTVM, existsOptTVM, aliasOptTVM, err, optVal1)
		}
		if rMeta, uMeta := cold.countDomainQueries(kvdomains.ContractMetadata); rMeta != 0 || uMeta != 0 {
			t.Fatalf("TVMStorage.Read cold ContractMetadata queries = routed:%d unrouted:%d, want 0/0", rMeta, uMeta)
		}

		// 4. CRITICAL SAFETY CHECK: On the exact same StateDB, ContractRuntime MUST still
		// perform full historical ContractMetadata lookup and return block 1's mutable
		// ConsumeUserResourcePercent (30) and OriginEnergyLimit (1_000_000), NOT head's (95 / 9_000_000)!
		cold.resetCounters()
		rt, ok := sdb.ContractRuntime(contract)
		if !ok {
			t.Fatal("ContractRuntime(block 1) returned ok=false")
		}
		if rt.ConsumeUserResourcePercent != 30 || rt.OriginEnergyLimit != 1_000_000 || rt.OriginAddress != origin || rt.Version != 1 {
			t.Fatalf("ContractRuntime(block 1) = %+v, want percent=30 limit=1_000_000 origin=%s version=1", rt, origin.Hex())
		}
		if rMeta, _ := cold.countDomainQueries(kvdomains.ContractMetadata); rMeta != 1 {
			t.Fatalf("ContractRuntime cold ContractMetadata routed queries = %d, want 1", rMeta)
		}
	})

	t.Run("create2_recreation_cross_generation", func(t *testing.T) {
		f := newHistoryFixture(t)
		contract := testAddr(0xC3)
		slot := tcommon.Hash{0xF2}
		valGen0 := tcommon.HexToHash("a001")
		valGen1 := tcommon.HexToHash("b002")

		// Block 1: deploy gen 0 (Version=1, TrxHash=0x44..).
		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(contract, corepb.AccountType_Contract)
			s.SetContract(contract, &contractpb.SmartContract{
				ContractAddress: contract.Bytes(),
				TrxHash:         bytes.Repeat([]byte{0x44}, 32),
				Version:         1,
			})
			s.SetState(contract, slot, valGen0)
		})
		// Block 2: SelfDestruct.
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			s.SelfDestruct(contract)
		})
		// Block 3: CREATE2 redeploy at gen 1 (Version=0, TrxHash=0x55..).
		f.applyBlock(tcommon.Hash{3}, func(s *StateDB) {
			s.CreateAccount(contract, corepb.AccountType_Contract)
			s.SetContract(contract, &contractpb.SmartContract{
				ContractAddress: contract.Bytes(),
				TrxHash:         bytes.Repeat([]byte{0x55}, 32),
				Version:         0,
			})
			s.SetState(contract, slot, valGen1)
		})
		// Block 4: head.
		f.applyBlock(tcommon.Hash{4}, func(*StateDB) {})

		cold := newP4ColdHistoryFromFixture(t, f)

		// At block 1 (gen=0 != headGen=1): must NOT use head metadata; must reconstruct gen 0 layout & Version=1.
		sdb1, _ := openHistoricalStateDB(t, f, cold, 1)
		cold.resetCounters()
		if got := sdb1.GetState(contract, slot); got != valGen0 {
			t.Fatalf("gen-0 GetState(block 1) = %x, want %x", got, valGen0)
		}
		if ver, ok := sdb1.GetContractVersion(contract); !ok || ver != 1 {
			t.Fatalf("gen-0 GetContractVersion(block 1) = (%d, %v), want (1, true)", ver, ok)
		}

		// At block 3 (gen=1 == headGen=1): hits head shortcut with 0 cold ContractMetadata scans!
		sdb3, _ := openHistoricalStateDB(t, f, cold, 3)
		cold.resetCounters()
		if got := sdb3.GetState(contract, slot); got != valGen1 {
			t.Fatalf("gen-1 GetState(block 3) = %x, want %x", got, valGen1)
		}
		if ver, ok := sdb3.GetContractVersion(contract); !ok || ver != 0 {
			t.Fatalf("gen-1 GetContractVersion(block 3) = (%d, %v), want (0, true)", ver, ok)
		}
		if rMeta, uMeta := cold.countDomainQueries(kvdomains.ContractMetadata); rMeta != 0 || uMeta != 0 {
			t.Fatalf("gen-1 same-gen cold ContractMetadata queries = routed:%d unrouted:%d, want 0/0", rMeta, uMeta)
		}
	})

	t.Run("prefunded_eoa_upgraded_to_create2_same_gen", func(t *testing.T) {
		f := newHistoryFixture(t)
		addr := testAddr(0xC4)

		// Block 1: pre-funded EOA (AccountType_Normal, gen 0, no ContractMetadata).
		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(addr, corepb.AccountType_Normal)
			s.AddBalance(addr, 100)
		})
		// Block 2: CREATE2 deploys contract at addr (still gen 0, upgraded to AccountType_Contract).
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetContract(addr, &contractpb.SmartContract{
				ContractAddress: addr.Bytes(),
				TrxHash:         bytes.Repeat([]byte{0x66}, 32),
				Version:         1,
			})
		})
		// Block 3: head.
		f.applyBlock(tcommon.Hash{3}, func(*StateDB) {})

		cold := newP4ColdHistoryFromFixture(t, f)

		// At block 1, addr was still an EOA -> GetContractVersion MUST return (0, false), NOT head's (1, true)!
		sdb1, _ := openHistoricalStateDB(t, f, cold, 1)
		if ver, ok := sdb1.GetContractVersion(addr); ok || ver != 0 {
			t.Fatalf("pre-CREATE2 EOA GetContractVersion(block 1) = (%d, %v), want (0, false)", ver, ok)
		}
	})

	t.Run("same_gen_deleted_metadata_falls_back", func(t *testing.T) {
		f := newHistoryFixture(t)
		contract := testAddr(0xC5)
		slot := tcommon.Hash{0xF3}
		wantVal := tcommon.HexToHash("c003")

		// Block 1: contract with metadata & storage.
		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(contract, corepb.AccountType_Contract)
			s.SetContract(contract, &contractpb.SmartContract{
				ContractAddress: contract.Bytes(),
				TrxHash:         bytes.Repeat([]byte{0x77}, 32),
				Version:         1,
			})
			s.SetState(contract, slot, wantVal)
		})
		// Block 2: synthetic SetContract(nil) leaves headMetaOK == false in gen 0.
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			s.SetContract(contract, nil)
		})
		// Block 3: head.
		f.applyBlock(tcommon.Hash{3}, func(*StateDB) {})

		cold := newP4ColdHistoryFromFixture(t, f)
		sdb1, _ := openHistoricalStateDB(t, f, cold, 1)
		if got := sdb1.GetState(contract, slot); got != wantVal {
			t.Fatalf("pre-delete GetState(block 1) = %x, want %x", got, wantVal)
		}
		if ver, ok := sdb1.GetContractVersion(contract); !ok || ver != 1 {
			t.Fatalf("pre-delete GetContractVersion(block 1) = (%d, %v), want (1, true)", ver, ok)
		}
	})
}

func TestP4FastPathsConcurrentReadersRace(t *testing.T) {
	f := newHistoryFixture(t)
	contract := testAddr(0xD1)
	quiet := testAddr(0xD2)
	slot := tcommon.Hash{0xF9}
	legacyVal := tcommon.HexToHash("7777")
	optVal := tcommon.HexToHash("8888")
	meta := &contractpb.SmartContract{
		ContractAddress:            contract.Bytes(),
		TrxHash:                    bytes.Repeat([]byte{0x99}, 32),
		Version:                    1,
		ConsumeUserResourcePercent: 25,
		OriginEnergyLimit:          500_000,
	}

	f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
		s.CreateAccount(tcommon.SystemAccountAddress, corepb.AccountType_Normal)
		if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("maintenance_time_interval"), dpUint64Bytes(21_600_000)); err != nil {
			t.Fatal(err)
		}
		mustSetCycleDP(t, s, 20)
		s.CreateAccount(contract, corepb.AccountType_Contract)
		s.SetContract(contract, meta)
		s.SetState(contract, slot, legacyVal)
		s.CreateAccount(quiet, corepb.AccountType_Contract)
		mustWriteCS(t, s, quiet, 42, 0, 20)
	})
	f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
		mustSetCycleDP(t, s, 21)
		if err := s.SetAccountKV(tcommon.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("allow_optimize_tvm_storage_key"), dpUint64Bytes(1)); err != nil {
			t.Fatal(err)
		}
		if err := s.SetAccountKV(contract, kvdomains.ContractStorage, OptimizedStorageRowKey(contract, slot, meta), optVal[:]); err != nil {
			t.Fatal(err)
		}
	})
	f.applyBlock(tcommon.Hash{3}, func(s *StateDB) {
		mustSetCycleDP(t, s, 22)
	})

	cold := newP4ColdHistoryFromFixture(t, f)

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				r := NewPersistentHistoryReaderWithColdHistory(f.disk, nil, f.head, cold)
				if err := r.SetHotHistoryBlockRange(1, f.head); err != nil {
					errs <- fmt.Errorf("SetHotHistoryBlockRange: %w", err)
					return
				}
				sdb, err := New(tcommon.Hash{}, NewDatabase(f.disk))
				if err != nil {
					errs <- fmt.Errorf("state.New: %w", err)
					return
				}
				sdb.SetHistoricalLatestView(r, 2)
				if cs := sdb.ReadContractState(quiet); cs == nil || cs.EnergyUsage() != 42 || cs.UpdateCycle() != 20 {
					errs <- fmt.Errorf("ReadContractState mismatch: %+v", cs)
					return
				}
				if got, err := r.StorageAt(contract, slot, 1); err != nil || got != legacyVal {
					errs <- fmt.Errorf("StorageAt(1) = %x, %v; want %x", got, err, legacyVal)
					return
				}
				if got, err := r.StorageAt(contract, slot, 2); err != nil || got != optVal {
					errs <- fmt.Errorf("StorageAt(2) = %x, %v; want %x", got, err, optVal)
					return
				}
				if ver, ok := sdb.GetContractVersion(contract); !ok || ver != 1 {
					errs <- fmt.Errorf("GetContractVersion = (%d, %v), want (1, true)", ver, ok)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent reader mismatch: %v", err)
	}
	generic, unrouted, _ := cold.snapshotCounters()
	if generic != 0 || len(unrouted) != 0 {
		t.Fatalf("concurrent readers triggered unrouted cold scans: generic=%d unrouted=%+v", generic, unrouted)
	}
}

func TestCorruptContractMetadataFallbackAndErrorIsolation(t *testing.T) {
	t.Run("corrupt_head_falls_back_to_valid_history", func(t *testing.T) {
		f := newHistoryFixture(t)
		addr := testAddr(0xE4)
		slot := tcommon.Hash{31: 2}
		want := tcommon.Hash{31: 0x37}

		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetContract(addr, &contractpb.SmartContract{
				ContractAddress: addr.Bytes(),
				Version:         1,
				TrxHash:         bytes.Repeat([]byte{0x44}, 32),
			})
			s.SetState(addr, slot, want)
		})
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			if err := s.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, []byte{0xff, 0xff}); err != nil {
				t.Fatal(err)
			}
		})

		cold := newP4ColdHistoryFromFixture(t, f)
		db, r := openHistoricalStateDB(t, f, cold, 1)

		if gotR, errR := r.StorageAt(addr, slot, 1); errR != nil || gotR != want {
			t.Fatalf("StorageAt(block 1) = %x, %v; want %x, nil", gotR, errR, want)
		}
		if got := db.GetState(addr, slot); got != want {
			t.Fatalf("GetState(block 1) = %x, want %x (dbErr=%v)", got, want, db.Error())
		}
		if db.Error() != nil {
			t.Fatalf("GetState(block 1) unexpected db.Error() = %v", db.Error())
		}
		if strict, err := db.GetStateStrict(addr, slot); err != nil || strict != want {
			t.Fatalf("GetStateStrict(block 1) = %x, %v; want %x, nil", strict, err, want)
		}
		// Head itself (block 2) still surfaces the decode error.
		if gotHead, errHead := r.StorageAt(addr, slot, 2); errHead == nil || gotHead != (tcommon.Hash{}) {
			t.Fatalf("StorageAt(head block 2) = %x, %v; want zero + decode error", gotHead, errHead)
		}
		// Intra-block AsOf(txNum) path must share the exact same fallback semantics:
		// targetTxNum < headTxNum falls back to valid historical metadata, while
		// targetTxNum >= headTxNum surfaces the decode error.
		tr1, ok1, err1 := r.StateTxRangeForBlock(1)
		if err1 != nil || !ok1 || tr1 == nil {
			t.Fatalf("StateTxRangeForBlock(1) = (%+v, %v, %v)", tr1, ok1, err1)
		}
		tr2, ok2, err2 := r.StateTxRangeForBlock(2)
		if err2 != nil || !ok2 || tr2 == nil {
			t.Fatalf("StateTxRangeForBlock(2) = (%+v, %v, %v)", tr2, ok2, err2)
		}
		txView, err := New(tcommon.Hash{}, NewDatabase(f.disk))
		if err != nil {
			t.Fatalf("New(txView): %v", err)
		}
		txView.SetHistoricalLatestViewAtTxNum(r, 1, tr1.EndTxNum)
		if gotTx := txView.GetState(addr, slot); gotTx != want || txView.Error() != nil {
			t.Fatalf("AsOf(txNum=%d) GetState = %x (err=%v), want %x, nil", tr1.EndTxNum, gotTx, txView.Error(), want)
		}
		if strictTx, strictErr := txView.GetStateStrict(addr, slot); strictErr != nil || strictTx != want {
			t.Fatalf("AsOf(txNum=%d) GetStateStrict = %x, %v; want %x, nil", tr1.EndTxNum, strictTx, strictErr, want)
		}
		headTxView, err := New(tcommon.Hash{}, NewDatabase(f.disk))
		if err != nil {
			t.Fatalf("New(headTxView): %v", err)
		}
		headTxView.SetHistoricalLatestViewAtTxNum(r, 2, tr2.EndTxNum)
		if gotHeadTx, errHeadTx := headTxView.GetStateStrict(addr, slot); errHeadTx == nil || gotHeadTx != (tcommon.Hash{}) {
			t.Fatalf("AsOf(head txNum=%d) GetStateStrict = %x, %v; want zero + decode error", tr2.EndTxNum, gotHeadTx, errHeadTx)
		}
	})

	t.Run("corrupt_historical_metadata_surfaces_error_without_poisoning_storage_cache", func(t *testing.T) {
		f := newHistoryFixture(t)
		addr := testAddr(0xE5)
		slot := tcommon.Hash{31: 3}
		want := tcommon.Hash{31: 0x37}

		f.applyBlock(tcommon.Hash{1}, func(s *StateDB) {
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetContract(addr, &contractpb.SmartContract{
				ContractAddress: addr.Bytes(),
				Version:         1,
				TrxHash:         bytes.Repeat([]byte{0x55}, 32),
			})
			s.SetState(addr, slot, want)
		})
		f.applyBlock(tcommon.Hash{2}, func(s *StateDB) {
			if err := s.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, []byte{0xff, 0xff}); err != nil {
				t.Fatal(err)
			}
		})
		f.applyBlock(tcommon.Hash{3}, func(*StateDB) {})

		cold := newP4ColdHistoryFromFixture(t, f)
		// Block 2 (< head=3) has corrupt historical metadata itself.
		db, r := openHistoricalStateDB(t, f, cold, 2)

		gotR, errR := r.StorageAt(addr, slot, 2)
		if errR == nil || !strings.Contains(errR.Error(), "decode contract metadata") {
			t.Fatalf("StorageAt(corrupt block 2) = %x, %v; want decode contract metadata error", gotR, errR)
		}

		got := db.GetState(addr, slot)
		if got != (tcommon.Hash{}) {
			t.Fatalf("GetState(corrupt block 2) = %x, want zero", got)
		}
		if db.Error() == nil {
			t.Fatal("GetState(corrupt block 2) swallowed metadata decode error; want db.Error() != nil")
		}
		obj := db.stateObjects[addr]
		if obj == nil {
			t.Fatal("expected stateObject loaded")
		}
		if obj.storageKeyLayoutCached {
			t.Fatal("GetState poisoned obj.storageKeyLayoutCached = true on metadata decode error")
		}
		if _, poisoned := obj.storage[slot]; poisoned {
			t.Fatal("GetState poisoned obj.storage[slot] on metadata decode error")
		}

		// Subsequent GetStateStrict on the same StateDB must still surface the decode
		// error rather than returning a poisoned zero with err == nil.
		strict, strictErr := db.GetStateStrict(addr, slot)
		if strictErr == nil || strict != (tcommon.Hash{}) {
			t.Fatalf("GetStateStrict after failed GetState = %x, %v; want zero + error", strict, strictErr)
		}
	})

	t.Run("corrupt_live_metadata_records_error_without_poisoning", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			bad  []byte
		}{
			{name: "corrupt_bytes", bad: []byte{0xff, 0xff}},
			{name: "empty_bytes", bad: []byte{}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sdb := newTestStateDB(t)
				addr := testAddr(0xE6)
				slot := tcommon.Hash{31: 4}
				sdb.CreateAccount(addr, corepb.AccountType_Contract)
				sdb.SetContract(addr, &contractpb.SmartContract{
					ContractAddress: addr.Bytes(),
					Version:         1,
					TrxHash:         bytes.Repeat([]byte{0x66}, 32),
				})
				sdb.SetState(addr, slot, tcommon.Hash{31: 0x37})
				if _, err := sdb.Commit(); err != nil {
					t.Fatal(err)
				}
				if err := sdb.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, tc.bad); err != nil {
					t.Fatal(err)
				}
				root, err := sdb.Commit()
				if err != nil {
					t.Fatal(err)
				}

				// GetContractVersion -> contractStorageLayout must record error.
				viewVer, err := New(root, sdb.db)
				if err != nil {
					t.Fatal(err)
				}
				if ver, ok := viewVer.GetContractVersion(addr); ok || ver != 0 {
					t.Fatalf("GetContractVersion on %s = (%d, %v), want (0, false)", tc.name, ver, ok)
				}
				if viewVer.Error() == nil {
					t.Fatalf("GetContractVersion on %s swallowed metadata error", tc.name)
				}

				// GetState must record error and not poison obj.storageKeyLayoutCached or obj.storage.
				viewState, err := New(root, sdb.db)
				if err != nil {
					t.Fatal(err)
				}
				_ = viewState.GetState(addr, slot)
				if viewState.Error() == nil {
					t.Fatalf("GetState on %s swallowed metadata error", tc.name)
				}
				obj := viewState.stateObjects[addr]
				if obj == nil || obj.storageKeyLayoutCached {
					t.Fatalf("GetState on %s poisoned storageKeyLayoutCached", tc.name)
				}
				if _, poisoned := obj.storage[slot]; poisoned {
					t.Fatalf("GetState on %s poisoned obj.storage[slot]", tc.name)
				}
				if len(tc.bad) > 0 {
					if _, strictErr := viewState.GetStateStrict(addr, slot); strictErr == nil {
						t.Fatalf("GetStateStrict on %s returned nil error after failed GetState", tc.name)
					}
				}
			})
		}
	})
}
