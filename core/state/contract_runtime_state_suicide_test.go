package state

import (
	"fmt"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func makeTestContractState(cycle, usage, factor int64) *types.ContractState {
	return types.NewContractStateFromPB(&contractpb.ContractState{
		UpdateCycle:  cycle,
		EnergyUsage:  usage,
		EnergyFactor: factor,
	})
}

func collectContractRuntimeStateChanges(t *testing.T, disk rawdb.StateKVLatestStore, blockNum uint64, owner tcommon.Address) []*rawdb.StateDomainChange {
	t.Helper()
	var out []*rawdb.StateDomainChange
	if err := rawdb.IterateStateDomainChanges(disk, blockNum, func(c *rawdb.StateDomainChange) (bool, error) {
		if c.FlatDomain == rawdb.StateFlatDomainKVLatest && c.Owner == owner && c.Domain == kvdomains.ContractRuntimeState {
			out = append(out, c)
		}
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChanges block %d: %v", blockNum, err)
	}
	return out
}

func commitTrackedBlock(
	t *testing.T,
	disk ethdb.KeyValueStore,
	s *StateDB,
	blockNum uint64,
	blockHash, parentHash tcommon.Hash,
	lastTxNum *uint64,
	txs ...func(),
) (tcommon.Hash, uint64) {
	t.Helper()
	beginTx, endTx, err := rawdb.NextStateTxRange(*lastTxNum, uint64(len(txs)))
	if err != nil {
		t.Fatalf("NextStateTxRange block %d: %v", blockNum, err)
	}
	*lastTxNum = endTx
	s.BeginDomainChangeJournalCapture(disk, blockNum, blockHash, beginTx, endTx)
	for i, txFn := range txs {
		mark := s.DomainChangeJournalMark()
		txFn()
		s.FinalizeTransaction()
		if err := s.FlushDomainChangesSince(mark, beginTx+uint64(i)+1); err != nil {
			t.Fatalf("FlushDomainChangesSince block %d tx %d: %v", blockNum, i, err)
		}
	}
	root, _, err := s.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     blockNum,
		BlockHash:       blockHash,
		ParentHash:      parentHash,
		CommitmentTxNum: endTx,
	})
	if err != nil {
		t.Fatalf("CommitWithStatsOptions block %d: %v", blockNum, err)
	}
	head := assertCompactFullMuHash(t, disk)
	if head.Root != root {
		t.Fatalf("block %d commitment head root %x != commit root %x", blockNum, head.Root, root)
	}
	return root, endTx
}

func TestContractRuntimeStateSuicideUnwindAndReplay(t *testing.T) {
	for _, hasPrior := range []bool{true, false} {
		for _, selfDestructFirst := range []bool{false, true} {
			name := fmt.Sprintf("prior=%v/selfDestructFirst=%v", hasPrior, selfDestructFirst)
			t.Run(name, func(t *testing.T) {
				disk := rawdb.NewMemoryDatabase()
				defer disk.Close()
				db := NewDatabase(rawdb.WrapKeyValueStore(disk))
				defer db.Close()

				s, err := New(tcommon.Hash{}, db)
				if err != nil {
					t.Fatal(err)
				}

				owner, addr := testAddr(0xc0), testAddr(0xc1)
				hash1, hash2 := tcommon.Hash{0x01}, tcommon.Hash{0x02}
				var lastTx uint64

				// Block 1: deploy contract with optional prior ContractRuntimeState.
				root1, endTx1 := commitTrackedBlock(t, disk, s, 1, hash1, tcommon.Hash{}, &lastTx, func() {
					s.CreateAccount(owner, corepb.AccountType_Normal)
					s.CreateAccount(addr, corepb.AccountType_Contract)
					s.SetContract(addr, &contractpb.SmartContract{
						ContractAddress: addr.Bytes(),
						OriginAddress:   owner.Bytes(),
					})
					if hasPrior {
						if err := s.WriteContractState(addr, makeTestContractState(12, 500_000, 4_000)); err != nil {
							t.Fatal(err)
						}
					}
				})

				// Block 2: update ContractRuntimeState and SELFDESTRUCT (production order:
				// FinalizeTransaction runs before FlushDomainChangesSince).
				execBlock2 := func(st *StateDB) {
					if selfDestructFirst {
						// Mirrors TVM execution: SELFDESTRUCT opcode runs first, then dynamic
						// energy accounting writes ContractRuntimeState before FinalizeTransaction.
						st.SelfDestruct(addr)
						if err := st.WriteContractState(addr, makeTestContractState(12, 750_000, 8_000)); err != nil {
							t.Fatal(err)
						}
					} else {
						if err := st.WriteContractState(addr, makeTestContractState(12, 750_000, 8_000)); err != nil {
							t.Fatal(err)
						}
						st.SelfDestruct(addr)
					}
				}
				root2, endTx2 := commitTrackedBlock(t, disk, s, 2, hash2, hash1, &lastTx, func() {
					execBlock2(s)
				})

				// Block 2 must emit a ContractRuntimeState journal change.
				changes := collectContractRuntimeStateChanges(t, disk, 2, addr)
				if len(changes) != 1 {
					t.Fatalf("block 2 ContractRuntimeState changes = %d, want 1", len(changes))
				}
				ch := changes[0]
				if ch.Generation != 0 || string(ch.Key) != string(contractStateKVKey) {
					t.Fatalf("unexpected change identity: gen=%d key=%q", ch.Generation, ch.Key)
				}
				if ch.PrevExists != hasPrior {
					t.Fatalf("PrevExists = %v, want %v", ch.PrevExists, hasPrior)
				}

				// Historical read at block 1 must see pre-destruction state.
				hist, err := New(tcommon.Hash{}, db)
				if err != nil {
					t.Fatal(err)
				}
				hist.SetHistoricalLatestView(NewPersistentHistoryReader(disk, s, 2), 1)
				gotHist := hist.ReadContractState(addr)
				if hasPrior {
					if gotHist == nil || gotHist.EnergyUsage() != 500_000 || gotHist.EnergyFactor() != 4_000 {
						t.Fatalf("historical block 1 runtime state = %v, want usage=500000 factor=4000 (err=%v)", gotHist, hist.Error())
					}
				} else if gotHist != nil || hist.Error() != nil {
					t.Fatalf("historical block 1 runtime state = %v (err=%v), want nil", gotHist, hist.Error())
				}

				// Unwind 2 -> 1 must restore exact Block 1 MuHash root and pre-destruction state.
				unwoundRoot, err := domains.UnwindMuHashCommitment(
					disk,
					domains.CommitmentIdentity{BlockNum: 2, BlockHash: hash2, ParentHash: hash1, TxNum: endTx2},
					domains.CommitmentIdentity{BlockNum: 1, BlockHash: hash1, TxNum: endTx1},
					root1,
				)
				if err != nil {
					t.Fatalf("UnwindMuHashCommitment(2 -> 1): %v", err)
				}
				if unwoundRoot != root1 {
					t.Fatalf("unwound root = %x, want %x", unwoundRoot, root1)
				}
				assertCompactFullMuHash(t, disk)

				rew, err := New(root1, NewDatabase(rawdb.WrapKeyValueStore(disk)))
				if err != nil {
					t.Fatal(err)
				}
				gotRew := rew.ReadContractState(addr)
				if hasPrior {
					if gotRew == nil || gotRew.EnergyUsage() != 500_000 || gotRew.EnergyFactor() != 4_000 {
						t.Fatalf("unwound runtime state = %v, want usage=500000 factor=4000", gotRew)
					}
				} else if gotRew != nil || rew.Error() != nil {
					t.Fatalf("unwound runtime state = %v (err=%v), want nil", gotRew, rew.Error())
				}

				// Replaying Block 2 forward must reproduce identical Block 2 MuHash root.
				replayLastTx := endTx1
				replayedRoot2, _ := commitTrackedBlock(t, disk, rew, 2, hash2, hash1, &replayLastTx, func() {
					execBlock2(rew)
				})
				if replayedRoot2 != root2 {
					t.Fatalf("replayed block 2 root = %x, want %x", replayedRoot2, root2)
				}
			})
		}
	}
}

func TestContractRuntimeStateSameTxCreateAndSelfDestructUnwind(t *testing.T) {
	t.Run("fresh_gen0", func(t *testing.T) {
		disk := rawdb.NewMemoryDatabase()
		defer disk.Close()
		db := NewDatabase(rawdb.WrapKeyValueStore(disk))
		defer db.Close()

		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		anchor, addr := testAddr(0xd0), testAddr(0xd1)
		hash1, hash2 := tcommon.Hash{0x11}, tcommon.Hash{0x12}
		var lastTx uint64

		root1, endTx1 := commitTrackedBlock(t, disk, s, 1, hash1, tcommon.Hash{}, &lastTx, func() {
			s.CreateAccount(anchor, corepb.AccountType_Normal)
			s.AddBalance(anchor, 100)
		})

		// Post-TIP-6780 same-tx CREATE/CREATE2 + dynamic energy update + SELFDESTRUCT.
		execBlock2 := func(st *StateDB) {
			st.CreateAccount(addr, corepb.AccountType_Contract)
			st.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), OriginAddress: anchor.Bytes()})
			st.SelfDestruct(addr)
			if err := st.WriteContractState(addr, makeTestContractState(12, 333_000, 2_000)); err != nil {
				t.Fatal(err)
			}
		}
		root2, endTx2 := commitTrackedBlock(t, disk, s, 2, hash2, hash1, &lastTx, func() {
			execBlock2(s)
		})

		changes := collectContractRuntimeStateChanges(t, disk, 2, addr)
		if len(changes) != 1 {
			t.Fatalf("block 2 ContractRuntimeState changes = %d, want 1", len(changes))
		}
		if changes[0].PrevExists || changes[0].Generation != 0 {
			t.Fatalf("unexpected change: prevExists=%v gen=%d, want prevExists=false gen=0", changes[0].PrevExists, changes[0].Generation)
		}

		// Verify physical row exists at block 2 before unwind.
		if _, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil || !ok {
			t.Fatalf("expected persisted gen=0 ContractRuntimeState row before unwind: ok=%v err=%v", ok, err)
		}

		// Unwind 2 -> 1 must delete the physical row and match Block 1 MuHash root.
		if _, err := domains.UnwindMuHashCommitment(
			disk,
			domains.CommitmentIdentity{BlockNum: 2, BlockHash: hash2, ParentHash: hash1, TxNum: endTx2},
			domains.CommitmentIdentity{BlockNum: 1, BlockHash: hash1, TxNum: endTx1},
			root1,
		); err != nil {
			t.Fatalf("UnwindMuHashCommitment(2 -> 1): %v", err)
		}
		assertCompactFullMuHash(t, disk)

		if _, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil || ok {
			t.Fatalf("expected gen=0 ContractRuntimeState row deleted after unwind: ok=%v err=%v", ok, err)
		}

		// Forward replay reproduces identical Block 2 MuHash root.
		rew, err := New(root1, NewDatabase(rawdb.WrapKeyValueStore(disk)))
		if err != nil {
			t.Fatal(err)
		}
		replayLastTx := endTx1
		replayedRoot2, _ := commitTrackedBlock(t, disk, rew, 2, hash2, hash1, &replayLastTx, func() {
			execBlock2(rew)
		})
		if replayedRoot2 != root2 {
			t.Fatalf("replayed block 2 root = %x, want %x", replayedRoot2, root2)
		}
	})

	t.Run("recreated_gen1", func(t *testing.T) {
		disk := rawdb.NewMemoryDatabase()
		defer disk.Close()
		db := NewDatabase(rawdb.WrapKeyValueStore(disk))
		defer db.Close()

		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		anchor, addr := testAddr(0xd2), testAddr(0xd3)
		hash1, hash2, hash3 := tcommon.Hash{0x21}, tcommon.Hash{0x22}, tcommon.Hash{0x23}
		var lastTx uint64

		// Block 1: deploy contract with gen=0 runtime state.
		commitTrackedBlock(t, disk, s, 1, hash1, tcommon.Hash{}, &lastTx, func() {
			s.CreateAccount(anchor, corepb.AccountType_Normal)
			s.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s.WriteContractState(addr, makeTestContractState(12, 500_000, 4_000)); err != nil {
				t.Fatal(err)
			}
		})
		// Block 2: destroy contract so gen=0 tombstone exists on disk.
		root2, endTx2 := commitTrackedBlock(t, disk, s, 2, hash2, hash1, &lastTx, func() {
			s.SelfDestruct(addr)
		})
		// Block 3: same-tx CREATE2 recreate at gen=1 + dynamic energy update + SELFDESTRUCT.
		execBlock3 := func(st *StateDB) {
			st.CreateAccount(addr, corepb.AccountType_Contract)
			if err := st.WriteContractState(addr, makeTestContractState(12, 900_000, 10_000)); err != nil {
				t.Fatal(err)
			}
			st.SelfDestruct(addr)
		}
		root3, endTx3 := commitTrackedBlock(t, disk, s, 3, hash3, hash2, &lastTx, func() {
			execBlock3(s)
		})

		changes := collectContractRuntimeStateChanges(t, disk, 3, addr)
		if len(changes) != 1 || changes[0].PrevExists || changes[0].Generation != 1 {
			t.Fatalf("unexpected block 3 ContractRuntimeState changes: %+v", changes)
		}

		// Unwind 3 -> 2 must delete gen=1 row, preserve gen=0 row, and match root2.
		if _, err := domains.UnwindMuHashCommitment(
			disk,
			domains.CommitmentIdentity{BlockNum: 3, BlockHash: hash3, ParentHash: hash2, TxNum: endTx3},
			domains.CommitmentIdentity{BlockNum: 2, BlockHash: hash2, TxNum: endTx2},
			root2,
		); err != nil {
			t.Fatalf("UnwindMuHashCommitment(3 -> 2): %v", err)
		}
		assertCompactFullMuHash(t, disk)

		if _, ok, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil || ok {
			t.Fatalf("expected gen=1 row deleted after unwind: ok=%v err=%v", ok, err)
		}
		if _, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil || !ok {
			t.Fatalf("expected gen=0 row preserved after unwind: ok=%v err=%v", ok, err)
		}

		rew, err := New(root2, NewDatabase(rawdb.WrapKeyValueStore(disk)))
		if err != nil {
			t.Fatal(err)
		}
		replayLastTx := endTx2
		replayedRoot3, _ := commitTrackedBlock(t, disk, rew, 3, hash3, hash2, &replayLastTx, func() {
			execBlock3(rew)
		})
		if replayedRoot3 != root3 {
			t.Fatalf("replayed block 3 root = %x, want %x", replayedRoot3, root3)
		}
	})
}

func TestContractRuntimeStateSameBlockSuicideAndRecreateUnwind(t *testing.T) {
	for _, hasPrior := range []bool{true, false} {
		for _, revertTx2 := range []bool{false, true} {
			name := fmt.Sprintf("prior=%v/revertTx2=%v", hasPrior, revertTx2)
			t.Run(name, func(t *testing.T) {
				disk := rawdb.NewMemoryDatabase()
				defer disk.Close()
				db := NewDatabase(rawdb.WrapKeyValueStore(disk))
				defer db.Close()

				s, err := New(tcommon.Hash{}, db)
				if err != nil {
					t.Fatal(err)
				}

				owner, addr := testAddr(0xe0), testAddr(0xe1)
				hash1, hash2 := tcommon.Hash{0x31}, tcommon.Hash{0x32}
				var lastTx uint64

				// Block 1: deploy contract at gen=0.
				root1, endTx1 := commitTrackedBlock(t, disk, s, 1, hash1, tcommon.Hash{}, &lastTx, func() {
					s.CreateAccount(owner, corepb.AccountType_Normal)
					s.CreateAccount(addr, corepb.AccountType_Contract)
					s.SetContract(addr, &contractpb.SmartContract{
						ContractAddress: addr.Bytes(),
						OriginAddress:   owner.Bytes(),
					})
					if hasPrior {
						if err := s.WriteContractState(addr, makeTestContractState(12, 500_000, 4_000)); err != nil {
							t.Fatal(err)
						}
					}
				})

				// Block 2:
				//   Tx1: WriteContractState(750_000) + SelfDestruct + Finalize + Flush
				//   Tx2: CREATE2 recreate at gen=1 (committed OR reverted) + Finalize + Flush
				tx1 := func(st *StateDB) func() {
					return func() {
						if err := st.WriteContractState(addr, makeTestContractState(12, 750_000, 8_000)); err != nil {
							t.Fatal(err)
						}
						st.SelfDestruct(addr)
					}
				}
				tx2 := func(st *StateDB) func() {
					return func() {
						snap := st.Snapshot()
						st.CreateAccount(addr, corepb.AccountType_Contract)
						st.SetContract(addr, &contractpb.SmartContract{
							ContractAddress: addr.Bytes(),
							OriginAddress:   owner.Bytes(),
						})
						if revertTx2 {
							st.RevertToSnapshot(snap)
						}
					}
				}

				root2, endTx2 := commitTrackedBlock(t, disk, s, 2, hash2, hash1, &lastTx, tx1(s), tx2(s))

				// Verify post-block-2 live state.
				live, err := New(root2, NewDatabase(rawdb.WrapKeyValueStore(disk)))
				if err != nil {
					t.Fatal(err)
				}
				if !revertTx2 {
					cs := live.ReadContractState(addr)
					if cs == nil || cs.EnergyUsage() != 750_000 || cs.EnergyFactor() != 8_000 {
						t.Fatalf("committed recreate ReadContractState = %v, want usage=750000 factor=8000", cs)
					}
				} else {
					if live.AccountExists(addr) {
						t.Fatal("reverted recreate must leave account deleted")
					}
					// Block 3 recreate after reverted Tx2 must still observe Tx1's 750_000!
					live.CreateAccount(addr, corepb.AccountType_Contract)
					cs := live.ReadContractState(addr)
					if cs == nil || cs.EnergyUsage() != 750_000 || cs.EnergyFactor() != 8_000 {
						t.Fatalf("recreate after reverted Tx2 ReadContractState = %v, want usage=750000 factor=8000", cs)
					}
				}

				// Verify historical read at Block 1.
				hist, err := New(tcommon.Hash{}, db)
				if err != nil {
					t.Fatal(err)
				}
				hist.SetHistoricalLatestView(NewPersistentHistoryReader(disk, s, 2), 1)
				gotHist := hist.ReadContractState(addr)
				if hasPrior {
					if gotHist == nil || gotHist.EnergyUsage() != 500_000 || gotHist.EnergyFactor() != 4_000 {
						t.Fatalf("historical block 1 runtime state = %v, want usage=500000 factor=4000 (err=%v)", gotHist, hist.Error())
					}
				} else if gotHist != nil || hist.Error() != nil {
					t.Fatalf("historical block 1 runtime state = %v (err=%v), want nil", gotHist, hist.Error())
				}

				// Verify UnwindMuHashCommitment(2 -> 1) matches Block 1 MuHash root byte-for-byte.
				view := blockbuffer.New(disk)
				view.BeginBlock(hash1, 1)
				defer view.Discard()
				unwoundRoot, err := domains.UnwindMuHashCommitment(
					view,
					domains.CommitmentIdentity{BlockNum: 2, BlockHash: hash2, ParentHash: hash1, TxNum: endTx2},
					domains.CommitmentIdentity{BlockNum: 1, BlockHash: hash1, TxNum: endTx1},
					root1,
				)
				if err != nil {
					t.Fatalf("UnwindMuHashCommitment(2 -> 1): %v", err)
				}
				if unwoundRoot != root1 {
					t.Fatalf("unwound root = %x, want %x", unwoundRoot, root1)
				}

				// Also unwind directly on disk and verify restored state + forward replay root.
				if _, err := domains.UnwindMuHashCommitment(
					disk,
					domains.CommitmentIdentity{BlockNum: 2, BlockHash: hash2, ParentHash: hash1, TxNum: endTx2},
					domains.CommitmentIdentity{BlockNum: 1, BlockHash: hash1, TxNum: endTx1},
					root1,
				); err != nil {
					t.Fatalf("UnwindMuHashCommitment(2 -> 1) on disk: %v", err)
				}
				assertCompactFullMuHash(t, disk)

				rew, err := New(root1, NewDatabase(rawdb.WrapKeyValueStore(disk)))
				if err != nil {
					t.Fatal(err)
				}
				gotRew := rew.ReadContractState(addr)
				if hasPrior {
					if gotRew == nil || gotRew.EnergyUsage() != 500_000 || gotRew.EnergyFactor() != 4_000 {
						t.Fatalf("unwound runtime state = %v, want usage=500000 factor=4000", gotRew)
					}
				} else if gotRew != nil || rew.Error() != nil {
					t.Fatalf("unwound runtime state = %v (err=%v), want nil", gotRew, rew.Error())
				}

				replayLastTx := endTx1
				replayedRoot2, _ := commitTrackedBlock(t, disk, rew, 2, hash2, hash1, &replayLastTx, tx1(rew), tx2(rew))
				if replayedRoot2 != root2 {
					t.Fatalf("replayed block 2 root = %x, want %x", replayedRoot2, root2)
				}
				if revertTx2 {
					// A reverted Tx2 must yield the exact same Block 2 MuHash root as omitting Tx2.
					if _, err := domains.UnwindMuHashCommitment(
						disk,
						domains.CommitmentIdentity{BlockNum: 2, BlockHash: hash2, ParentHash: hash1, TxNum: endTx2},
						domains.CommitmentIdentity{BlockNum: 1, BlockHash: hash1, TxNum: endTx1},
						root1,
					); err != nil {
						t.Fatalf("second unwind: %v", err)
					}
					rew2, err := New(root1, NewDatabase(rawdb.WrapKeyValueStore(disk)))
					if err != nil {
						t.Fatal(err)
					}
					tx1OnlyLastTx := endTx1
					rootTx1Only, _ := commitTrackedBlock(t, disk, rew2, 2, hash2, hash1, &tx1OnlyLastTx, tx1(rew2))
					if rootTx1Only != root2 {
						t.Fatalf("reverted Tx2 root %x != tx1-only root %x", root2, rootTx1Only)
					}
				}
			})
		}
	}
}

func TestContractRuntimeStateDeleteKVOnAccountDeleteNoSpuriousJournal(t *testing.T) {
	for _, writeBeforeDeleteKV := range []bool{false, true} {
		t.Run(fmt.Sprintf("writeBeforeDeleteKV=%v", writeBeforeDeleteKV), func(t *testing.T) {
			disk := rawdb.NewMemoryDatabase()
			defer disk.Close()
			db := NewDatabase(rawdb.WrapKeyValueStore(disk))
			defer db.Close()

			s, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			addr := testAddr(0xf0)
			hash1, hash2 := tcommon.Hash{0x41}, tcommon.Hash{0x42}
			var lastTx uint64

			// Block 1: deploy contract with ContractRuntimeState.
			root1, endTx1 := commitTrackedBlock(t, disk, s, 1, hash1, tcommon.Hash{}, &lastTx, func() {
				s.CreateAccount(addr, corepb.AccountType_Contract)
				if err := s.WriteContractState(addr, makeTestContractState(12, 500_000, 4_000)); err != nil {
					t.Fatal(err)
				}
			})

			// Block 2: delete ContractRuntimeState KV tombstone + DeleteAccount.
			// Neither Commit nor Journal should persist or emit the deleted entry.
			_, endTx2 := commitTrackedBlock(t, disk, s, 2, hash2, hash1, &lastTx, func() {
				if writeBeforeDeleteKV {
					if err := s.WriteContractState(addr, makeTestContractState(12, 750_000, 8_000)); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.DeleteAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil {
					t.Fatal(err)
				}
				s.DeleteAccount(addr)
			})

			changes := collectContractRuntimeStateChanges(t, disk, 2, addr)
			if len(changes) != 0 {
				t.Fatalf("expected 0 ContractRuntimeState changes when deleted entry is suppressed, got %d: %+v", len(changes), changes)
			}

			// Verify original gen=0 row is still intact on disk.
			if _, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil || !ok {
				t.Fatalf("expected prior ContractRuntimeState row preserved on disk: ok=%v err=%v", ok, err)
			}

			// Unwind 2 -> 1 must match Block 1 MuHash root byte-for-byte.
			if _, err := domains.UnwindMuHashCommitment(
				disk,
				domains.CommitmentIdentity{BlockNum: 2, BlockHash: hash2, ParentHash: hash1, TxNum: endTx2},
				domains.CommitmentIdentity{BlockNum: 1, BlockHash: hash1, TxNum: endTx1},
				root1,
			); err != nil {
				t.Fatalf("UnwindMuHashCommitment(2 -> 1): %v", err)
			}
			assertCompactFullMuHash(t, disk)
		})
	}
}
