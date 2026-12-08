package core

import (
	"bytes"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestProposalAllowTvmPragueDeploysHistoryBlockHash(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	statedb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	dp := state.NewDynamicProperties()
	active := []tcommon.Address{{0x41, 0x01}, {0x41, 0x02}}
	p := &rawdb.Proposal{
		ID:             1,
		Parameters:     map[int64]int64{95: 1},
		ExpirationTime: 1000,
		Approvals:      active,
		State:          rawdb.ProposalStatePending,
	}
	if err := statedb.WriteProposal(p.ID, p); err != nil {
		t.Fatalf("WriteProposal: %v", err)
	}
	if err := statedb.WriteProposalIndex([]int64{p.ID}); err != nil {
		t.Fatalf("WriteProposalIndex: %v", err)
	}

	if err := ProcessProposals(db, statedb, dp, active, 1001, nil, nil); err != nil {
		t.Fatalf("ProcessProposals: %v", err)
	}

	if !dp.AllowTvmPrague() {
		t.Fatal("allow_tvm_prague should be enabled")
	}
	if !dp.BlockHashHistoryInstalled() {
		t.Fatal("block_hash_history_installed should be enabled")
	}
	if code := statedb.GetCode(historyStorageAddress); !bytes.Equal(code, historyStorageCode) {
		t.Fatalf("history code mismatch: got %x", code)
	}
	acct := statedb.GetAccount(historyStorageAddress)
	if acct == nil {
		t.Fatal("history account not created")
	}
	if acct.Type() != corepb.AccountType_Contract {
		t.Fatalf("history account type: got %v", acct.Type())
	}
	if acct.AccountName() != "" {
		t.Fatalf("history account name: got %q, want empty string (java-tron HistoryBlockHashUtil parity)", acct.AccountName())
	}
	meta := statedb.GetContract(historyStorageAddress)
	if meta == nil {
		t.Fatal("history contract metadata not created")
	}
	if meta.Name != historyStorageName || meta.ConsumeUserResourcePercent != 100 {
		t.Fatalf("history contract metadata mismatch: %+v", meta)
	}
}

func TestWriteHistoryBlockHashStoresParentHashBySlot(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	statedb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	dp := state.NewDynamicProperties()
	dp.SetBlockHashHistoryInstalled(true)
	parentHash := tcommon.HexToHash("1234")

	writeHistoryBlockHash(statedb, dp, historyServeWindow+1, parentHash)

	if got := statedb.GetState(historyStorageAddress, uint64ToDataWord(0)); got != parentHash {
		t.Fatalf("history slot mismatch: got %s want %s", got.Hex(), parentHash.Hex())
	}
}

// TestWriteHistoryBlockHashCapturesRingPreValue is the regression test for the
// BlockHashHistory ring-wrap pre-image. writeHistoryBlockHash calls SetState
// directly without going through opSload, so without an internal pre-warm the
// journal's storageChange.prev captures zero rather than the real disk value.
// Once the 8191-block ring wraps (block >= 8192), the temporal domain change
// at the wrapped slot must record the prior-cycle parent hash.
//
// Setup mirrors the wrap condition:
//
//  1. deployHistoryBlockHash + Commit installs the contract account on disk
//     (without it, GetState would short-circuit on a nil stateObject and the
//     pre-warm path would never reach the storage disk fallback).
//  2. Plant a known non-zero value at slot 0 directly through rawdb —
//     stand-in for "block 1's parent hash that we wrote 8191 blocks ago",
//     with the statedb's storage cache empty afterwards.
//  3. Drive writeHistoryBlockHash for blockNum = historyServeWindow + 1 so
//     the slot index wraps back to 0.
//  4. Flush flat domain changes and assert the recorded pre-value is the
//     planted priorHash, not zero.
//
// FAILS on pre-fix code (got 0x000…0), PASSES on fixed code (got priorHash).
func TestWriteHistoryBlockHashCapturesRingPreValue(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	stateDatabase := state.NewDatabase(diskdb)
	statedb, err := state.New(tcommon.Hash{}, stateDatabase)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	dp := state.NewDynamicProperties()

	// Install the BlockHashHistory contract account so GetState's disk
	// fallback actually fires. Without this, getStateObject returns nil
	// and the pre-warm becomes a no-op for the wrong reason.
	deployHistoryBlockHash(statedb, dp)
	root, err := statedb.Commit()
	if err != nil {
		t.Fatalf("seed Commit: %v", err)
	}
	// Re-open statedb from disk: this clears in-memory caches (including
	// any nascent storage entry) so a subsequent GetState is forced to
	// read from rawdb, exactly mimicking the post-cycle ring-wrap state
	// where the contract account is loaded fresh and the slot has been
	// living on disk since the previous cycle.
	statedb, err = state.New(root, stateDatabase)
	if err != nil {
		t.Fatalf("state.New post-commit: %v", err)
	}

	slotKey := uint64ToDataWord(0)
	priorHash := tcommon.HexToHash("cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe")
	statedb.SetState(historyStorageAddress, slotKey, priorHash)
	root, err = statedb.Commit()
	if err != nil {
		t.Fatalf("seed ring slot Commit: %v", err)
	}
	statedb, err = state.New(root, stateDatabase)
	if err != nil {
		t.Fatalf("state.New post-ring-seed: %v", err)
	}

	newParentHash := tcommon.HexToHash("deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	// Block number = ring + 1 → slot index wraps to 0.
	blockNum := historyServeWindow + 1

	buf := ethrawdb.NewMemoryDatabase()
	begin, end, err := rawdb.NextStateTxRange(blockNum-1, 0)
	if err != nil {
		t.Fatal(err)
	}
	statedb.BeginDomainChangeJournalCapture(buf, blockNum, tcommon.Hash{0xAB}, begin, end)
	mark := statedb.DomainChangeJournalMark()
	writeHistoryBlockHash(statedb, dp, blockNum, newParentHash)
	if err := statedb.FlushDomainChangesSince(mark, end); err != nil {
		t.Fatalf("FlushDomainChangesSince: %v", err)
	}

	var got tcommon.Hash
	var found bool
	if err := rawdb.IterateStateDomainChanges(buf, blockNum, func(change *rawdb.StateDomainChange) (bool, error) {
		if change.Owner == historyStorageAddress &&
			change.Domain == kvdomains.ContractStorage &&
			change.PrevExists {
			copy(got[:], change.Prev)
			found = true
			return false, nil
		}
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChanges: %v", err)
	}
	if !found {
		t.Fatal("StateDomainChange missing for ring slot")
	}
	if got != priorHash {
		t.Fatalf("ring slot pre-value: got %s, want %s (real prior-cycle hash, not zero)",
			got.Hex(), priorHash.Hex())
	}
}

func TestWriteHistoryBlockHashMigratesOptimizedStorage(t *testing.T) {
	for _, flag := range []string{"allow_optimize_tvm_storage", "allow_optimize_tvm_storage_key"} {
		t.Run(flag, func(t *testing.T) {
			db := ethrawdb.NewMemoryDatabase()
			statedb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
			if err != nil {
				t.Fatal(err)
			}
			dp := state.NewDynamicProperties()
			deployHistoryBlockHash(statedb, dp)
			legacy := tcommon.HexToHash("1234")
			writeHistoryBlockHash(statedb, dp, 1, legacy)
			if _, err := statedb.Commit(); err != nil {
				t.Fatal(err)
			}
			dp.Set(flag, 1)
			slot := uint64ToDataWord(0)
			parent := tcommon.HexToHash("9876")
			writeHistoryBlockHash(statedb, dp, historyServeWindow+1, parent)
			key := state.OptimizedStorageRowKey(historyStorageAddress, slot, nil)
			old := state.LegacyStorageRowKey(historyStorageAddress, slot, nil)
			raw, exists, err := statedb.GetAccountKV(historyStorageAddress, kvdomains.ContractStorage, key)
			if err != nil || !exists || !bytes.Equal(raw, parent[:]) {
				t.Fatalf("optimized row = %x, %t, %v; want %x", raw, exists, err, parent)
			}
			if _, exists, err := statedb.GetAccountKV(historyStorageAddress, kvdomains.ContractStorage, old[:]); err != nil || exists {
				t.Fatalf("legacy row exists = %t, %v", exists, err)
			}
			if got, err := statedb.GetStateStrict(historyStorageAddress, slot); err != nil || got != parent {
				t.Fatalf("strict value = %x, %v; want %x", got, err, parent)
			}
		})
	}
}

// TestProcessBlockRecordsHistoryBlockHashInNonEmptyBlockDomainChanges is the
// regression test for TIP-2935 history capture on non-empty blocks.
// writeHistoryBlockHash runs before the transaction loop in processBlockWithOptions;
// previously, tx 0 captured domainChangeMark after writeHistoryBlockHash and its
// FlushOrdinal advanced changeSet.journalMark past the pre-tx storage write,
// permanently dropping the BlockHashHistory slot pre-image from StateDomainChange
// history on every non-empty block.
func TestProcessBlockRecordsHistoryBlockHashInNonEmptyBlockDomainChanges(t *testing.T) {
	for _, tc := range []struct {
		name      string
		optimized bool
	}{
		{name: "legacy", optimized: false},
		{name: "optimized_key", optimized: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			diskdb := ethrawdb.NewMemoryDatabase()
			stateDatabase := state.NewDatabase(diskdb)
			statedb, err := state.New(tcommon.Hash{}, stateDatabase)
			if err != nil {
				t.Fatalf("state.New: %v", err)
			}
			dp := state.NewDynamicProperties()
			if tc.optimized {
				dp.Set("allow_optimize_tvm_storage_key", 1)
			}

			owner := testProcessorAddr(1)
			receiver := testProcessorAddr(2)
			witness := testProcessorAddr(0xff)
			statedb.CreateAccount(owner, corepb.AccountType_Normal)
			statedb.AddBalance(owner, 10_000_000)
			statedb.CreateAccount(receiver, corepb.AccountType_Normal)
			statedb.CreateAccount(witness, corepb.AccountType_Normal)
			deployHistoryBlockHash(statedb, dp)
			root, err := statedb.Commit()
			if err != nil {
				t.Fatalf("seed Commit: %v", err)
			}
			statedb, err = state.New(root, stateDatabase)
			if err != nil {
				t.Fatalf("state.New post-deploy: %v", err)
			}

			priorHash := tcommon.HexToHash("cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe")
			writeHistoryBlockHash(statedb, dp, 1, priorHash)
			root, err = statedb.Commit()
			if err != nil {
				t.Fatalf("seed ring Commit: %v", err)
			}
			statedb, err = state.New(root, stateDatabase)
			if err != nil {
				t.Fatalf("state.New post-ring: %v", err)
			}

			blockNum := historyServeWindow + 1
			newParentHash := tcommon.HexToHash("deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
			tx := makeTestTransferTx(1, 2, 1_000_000)
			block := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
					Number:         int64(blockNum),
					ParentHash:     newParentHash.Bytes(),
					Timestamp:      3000,
					WitnessAddress: witness.Bytes(),
				}},
				Transactions: []*corepb.Transaction{tx.Proto()},
			})

			historyDB := ethrawdb.NewMemoryDatabase()
			begin, end, err := rawdb.NextStateTxRange(100, uint64(len(block.Transactions())))
			if err != nil {
				t.Fatalf("NextStateTxRange: %v", err)
			}
			stage, err := statedb.BeginDomainChangeStage(historyDB, &rawdb.StateTxRange{
				BlockNum:   blockNum,
				BlockHash:  block.Hash(),
				BeginTxNum: begin,
				EndTxNum:   end,
			})
			if err != nil {
				t.Fatalf("BeginDomainChangeStage: %v", err)
			}
			if _, _, err := processBlock(
				statedb, dp, block, diskdb, nil, 0,
				params.DefaultBlockNumForEnergyLimit, false, tcommon.Hash{}, nil, nil,
				stage, nil, nil, false, -1, nil,
			); err != nil {
				t.Fatalf("processBlock: %v", err)
			}
			if err := stage.FlushFinal(); err != nil {
				t.Fatalf("FlushFinal: %v", err)
			}

			slotKey := uint64ToDataWord(0)
			if got, err := statedb.GetStateStrict(historyStorageAddress, slotKey); err != nil || got != newParentHash {
				t.Fatalf("live history slot = %s (%v), want %s", got.Hex(), err, newParentHash.Hex())
			}

			var wantRowKey []byte
			if tc.optimized {
				wantRowKey = state.OptimizedStorageRowKey(historyStorageAddress, slotKey, nil)
			} else {
				legacyKey := state.LegacyStorageRowKey(historyStorageAddress, slotKey, nil)
				wantRowKey = legacyKey[:]
			}

			var (
				foundHistorySlot bool
				foundOwnerChange bool
				gotPrev          tcommon.Hash
				gotTxNum         uint64
			)
			if err := rawdb.IterateStateDomainChanges(historyDB, blockNum, func(change *rawdb.StateDomainChange) (bool, error) {
				if change.FlatDomain == rawdb.StateFlatDomainKVLatest &&
					change.Owner == historyStorageAddress &&
					change.Domain == kvdomains.ContractStorage &&
					bytes.Equal(change.Key, wantRowKey) {
					foundHistorySlot = true
					gotTxNum = change.TxNum
					if !change.PrevExists {
						t.Fatalf("history slot StateDomainChange missing PrevExists")
					}
					copy(gotPrev[:], change.Prev)
				}
				if change.FlatDomain == rawdb.StateFlatDomainAccountLatest && change.Owner == owner {
					foundOwnerChange = true
				}
				return true, nil
			}); err != nil {
				t.Fatalf("IterateStateDomainChanges: %v", err)
			}
			if !foundHistorySlot {
				t.Fatalf("StateDomainChange missing TIP-2935 BlockHashHistory slot write on non-empty block")
			}
			if gotPrev != priorHash {
				t.Fatalf("history slot pre-value = %s, want %s", gotPrev.Hex(), priorHash.Hex())
			}
			if gotTxNum != begin {
				t.Fatalf("history slot txNum = %d, want %d (beginTxNum)", gotTxNum, begin)
			}
			if !foundOwnerChange {
				t.Fatalf("StateDomainChange missing tx 0 sender account change")
			}
		})
	}
}
