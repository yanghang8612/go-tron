package core

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/types/known/anypb"
)

// newPebbleArchiveReorgFixture sets up a 3-SR Pebble-backed chain (so MVCC
// ReadSnapshot is active and solidified stays 0 while only SR 0 produces,
// permitting realistic unfinalized fork switches). Optional contracts are
// pre-seeded at genesis so both eth_call/eth_estimateGas and debug_trace* can
// execute bytecode without needing a deploy tx.
func newPebbleArchiveReorgFixture(t *testing.T, historyEnabled bool, contracts map[tcommon.Address][]byte) (*TronBackend, *params.Genesis, tcommon.Address, tcommon.Address) {
	t.Helper()
	kv, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	t.Cleanup(func() { _ = kv.Close() })

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = historyEnabled
	witnessAddr := testInsertAddr(1)
	recipientAddr := testInsertAddr(2)

	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 99_000_000_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1, URL: "sr1"},
			{Address: testInsertAddr(20), VoteCount: 1, URL: "sr2"},
			{Address: testInsertAddr(21), VoteCount: 1, URL: "sr3"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":       1<<62 - 1,
			"allow_creation_of_contracts": 1,
		},
	}
	_, genesisHash, err := SetupGenesisBlock(kv, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(kv), state.DatabaseConfig{})
	if len(contracts) > 0 {
		root := rawdb.ReadGenesisStateRoot(kv)
		statedb, err := state.New(root, sdb)
		if err != nil {
			t.Fatalf("open genesis state: %v", err)
		}
		for addr, code := range contracts {
			statedb.CreateAccount(addr, corepb.AccountType_Contract)
			statedb.SetContract(addr, &contractpb.SmartContract{
				OriginAddress:   witnessAddr.Bytes(),
				ContractAddress: addr.Bytes(),
				Bytecode:        append([]byte(nil), code...),
				CodeHash:        tcommon.Keccak256(code).Bytes(),
			})
			statedb.SetCode(addr, code)
		}
		newRoot, err := commitGenesisFixture(t, kv, statedb)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(kv, newRoot)
		if err := rawdb.WriteBlockStateRoot(kv, genesisHash, newRoot); err != nil {
			t.Fatalf("WriteBlockStateRoot: %v", err)
		}
	}

	bc, err := NewBlockChain(kv, sdb, cfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	t.Cleanup(func() { bc.Close() })
	return NewTronBackend(bc, nil), genesis, witnessAddr, recipientAddr
}

func buildTransferAndTriggerBlock(t *testing.T, num, ts int64, parent tcommon.Hash, witness, contractAddr tcommon.Address, transferAmt int64, callData []byte) *types.Block {
	t.Helper()
	var txs []*corepb.Transaction
	if transferAmt > 0 {
		tc := &contractpb.TransferContract{
			OwnerAddress: witness.Bytes(),
			ToAddress:    contractAddr.Bytes(),
			Amount:       transferAmt,
		}
		param, err := anypb.New(tc)
		if err != nil {
			t.Fatalf("anypb.New TransferContract: %v", err)
		}
		txs = append(txs, &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  ts,
				Expiration: ts + 60_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		})
	}
	if callData != nil {
		trig := &contractpb.TriggerSmartContract{
			OwnerAddress:    witness.Bytes(),
			ContractAddress: contractAddr.Bytes(),
			Data:            callData,
		}
		param, err := anypb.New(trig)
		if err != nil {
			t.Fatalf("anypb.New TriggerSmartContract: %v", err)
		}
		txs = append(txs, &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  ts + 1,
				Expiration: ts + 60_000,
				FeeLimit:   100_000_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: param,
				}},
			},
			Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
		})
	}
	merkleRoot, err := types.TransactionMerkleRoot(txs)
	if err != nil {
		t.Fatalf("TransactionMerkleRoot: %v", err)
	}
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         num,
				Timestamp:      ts,
				ParentHash:     parent.Bytes(),
				WitnessAddress: witness.Bytes(),
				Version:        params.BlockVersion,
				TxTrieRoot:     merkleRoot.Bytes(),
			},
		},
		Transactions: txs,
	})
}

// Bytecode: returns 96 bytes = [TIMESTAMP (32B) | SELF_BALANCE (32B) | BLOCKHASH(NUMBER-1) (32B)].
// 42 60 00 52           TIMESTAMP; PUSH1 0; MSTORE
// 30 31 60 20 52        ADDRESS; BALANCE; PUSH1 0x20; MSTORE
// 60 01 43 03 40 60 40 52  PUSH1 1; NUMBER; SUB; BLOCKHASH; PUSH1 0x40; MSTORE
// 60 60 60 00 f3        PUSH1 0x60; PUSH1 0; RETURN
var timestampBalanceParentHashCode = mustDecodeHex("426000523031602052600143034060405260606000f3")

func encodeThreeWords(tsSec, bal int64, hash tcommon.Hash) []byte {
	out := make([]byte, 96)
	new(big.Int).SetInt64(tsSec).FillBytes(out[0:32])
	new(big.Int).SetInt64(bal).FillBytes(out[32:64])
	copy(out[64:96], hash.Bytes())
	return out
}

func TestArchiveBatchReorgConsistentAcrossAPIs(t *testing.T) {
	for _, historyEnabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("HistoryEnabled=%v/LongerBranchReorg", historyEnabled), func(t *testing.T) {
			contractAddr := tcommon.Address{0x41, 0xaa, 0xbb, 0xcc}
			b, _, witness, _ := newPebbleArchiveReorgFixture(t, historyEnabled, map[tcommon.Address][]byte{
				contractAddr: timestampBalanceParentHashCode,
			})
			bc := b.chain
			genesisHash := bc.genesisBlock.Hash()

			oldBlk := buildTransferAndTriggerBlock(t, 1, 3000, genesisHash, witness, contractAddr, 500, nil)
			if err := bc.InsertBlock(oldBlk); err != nil {
				t.Fatalf("InsertBlock old: %v", err)
			}

			batchCtx, releaseBatch := b.BeginBatchContext(context.Background())
			defer releaseBatch()

			// Prime batch.base on Branch A (head=1, oldBlk).
			balA, err := b.GetBalanceAtContext(batchCtx, contractAddr, 1)
			if err != nil || balA != 500 {
				t.Fatalf("pre-reorg GetBalanceAtContext = (%d, %v), want (500, nil)", balA, err)
			}
			callA, err := b.TriggerConstantContractAtContext(batchCtx, witness, contractAddr, nil, 30_000_000, 1)
			if err != nil {
				t.Fatalf("pre-reorg TriggerConstantContractAtContext: %v", err)
			}
			wantOld := encodeThreeWords(3, 500, genesisHash)
			if hex.EncodeToString(callA.Result) != hex.EncodeToString(wantOld) {
				t.Fatalf("pre-reorg TriggerConstantContract result = %x, want %x", callA.Result, wantOld)
			}

			// Reorg to longer Branch B: alt (height 1, ts=6000, bal=900) -> next (height 2, ts=9000, +1100 -> bal=2000).
			altBlk := buildTransferAndTriggerBlock(t, 1, 6000, genesisHash, witness, contractAddr, 900, nil)
			if err := bc.InsertBlock(altBlk); err != nil {
				t.Fatalf("InsertBlock alt: %v", err)
			}
			nextBlk := buildTransferAndTriggerBlock(t, 2, 9000, altBlk.Hash(), witness, contractAddr, 1100, nil)
			if err := bc.InsertBlock(nextBlk); err != nil {
				t.Fatalf("InsertBlock next: %v", err)
			}
			if bc.CurrentBlock().Hash() != nextBlk.Hash() {
				t.Fatalf("expected reorg to nextBlk")
			}

			wantAlt := encodeThreeWords(6, 900, genesisHash)
			wantNext := encodeThreeWords(9, 2000, altBlk.Hash())
			tr := "callTracer"
			h1 := uint64(1)
			h2 := uint64(2)

			if historyEnabled {
				// Height 1 in batch must reflect Branch B consistently across all APIs.
				s, dp, blk, done, err := b.traceStateContextContext(batchCtx, &h1, traceStateOptions{
					useTVMContext:     true,
					owner:             witness,
					contractAddr:      contractAddr,
					stakeGuardVersion: 37,
				})
				if err != nil {
					t.Fatalf("batch traceStateContextContext(1): %v", err)
				}
				if blk.Hash() != altBlk.Hash() || blk.Timestamp() != 6000 || dp.LatestBlockHeaderTimestamp() != 6000 || s.GetBalance(contractAddr) != 900 {
					done()
					t.Fatalf("batch traceStateContextContext(1) mixed/stale: hash=%x ts=%d dpTs=%d bal=%d",
						blk.Hash(), blk.Timestamp(), dp.LatestBlockHeaderTimestamp(), s.GetBalance(contractAddr))
				}
				done()

				resCall, err := b.TriggerConstantContractAtContext(batchCtx, witness, contractAddr, nil, 30_000_000, 1)
				if err != nil {
					t.Fatalf("batch TriggerConstantContractAtContext(1): %v", err)
				}
				if hex.EncodeToString(resCall.Result) != hex.EncodeToString(wantAlt) {
					t.Fatalf("batch TriggerConstantContract(1) = %x, want %x", resCall.Result, wantAlt)
				}

				if _, err := b.EstimateGasAtContext(batchCtx, &witness, &contractAddr, []byte{0x01}, 0, 1); err != nil {
					t.Fatalf("batch EstimateGasAtContext(1): %v", err)
				}

				traceRes, err := b.TraceCallContext(batchCtx, &witness, &contractAddr, nil, 0, &h1, &tracers.TraceConfig{Tracer: &tr})
				if err != nil {
					t.Fatalf("batch TraceCallContext(1): %v", err)
				}
				frame := traceRes.(*tracers.CallFrame)
				if frame.Output != "0x"+hex.EncodeToString(wantAlt) {
					t.Fatalf("batch TraceCallContext(1) = %s, want 0x%x", frame.Output, wantAlt)
				}
			} else {
				// HistoryEnabled=false: height 1 is now strictly below head (2), so batch MUST NOT
				// serve stale orphaned Branch A state — it must reject with ErrArchiveHistoryDisabled.
				if _, err := b.TriggerConstantContractAtContext(batchCtx, witness, contractAddr, nil, 30_000_000, 1); !errors.Is(err, ErrArchiveHistoryDisabled) {
					t.Fatalf("HistoryEnabled=false batch TriggerConstantContract(1) err = %v, want ErrArchiveHistoryDisabled", err)
				}
				if _, err := b.TraceCallContext(batchCtx, &witness, &contractAddr, nil, 0, &h1, &tracers.TraceConfig{Tracer: &tr}); !errors.Is(err, ErrArchiveHistoryDisabled) {
					t.Fatalf("HistoryEnabled=false batch TraceCallContext(1) err = %v, want ErrArchiveHistoryDisabled", err)
				}
				if _, err := b.GetBalanceAtContext(batchCtx, contractAddr, 1); !errors.Is(err, ErrArchiveHistoryDisabled) {
					t.Fatalf("HistoryEnabled=false batch GetBalanceAtContext(1) err = %v, want ErrArchiveHistoryDisabled", err)
				}
			}

			// Height 2 (headNum) works for BOTH HistoryEnabled=true and HistoryEnabled=false and observes BLOCKHASH(1) == altBlk.Hash()!
			resCall2, err := b.TriggerConstantContractAtContext(batchCtx, witness, contractAddr, nil, 30_000_000, 2)
			if err != nil {
				t.Fatalf("batch TriggerConstantContractAtContext(2): %v", err)
			}
			if hex.EncodeToString(resCall2.Result) != hex.EncodeToString(wantNext) {
				t.Fatalf("batch TriggerConstantContract(2) = %x, want %x", resCall2.Result, wantNext)
			}
			traceRes2, err := b.TraceCallContext(batchCtx, &witness, &contractAddr, nil, 0, &h2, &tracers.TraceConfig{Tracer: &tr})
			if err != nil {
				t.Fatalf("batch TraceCallContext(2): %v", err)
			}
			if frame := traceRes2.(*tracers.CallFrame); frame.Output != "0x"+hex.EncodeToString(wantNext) {
				t.Fatalf("batch TraceCallContext(2) = %s, want 0x%x", frame.Output, wantNext)
			}
		})

		t.Run(fmt.Sprintf("HistoryEnabled=%v/SameHeightReorg", historyEnabled), func(t *testing.T) {
			contractAddr := tcommon.Address{0x41, 0xaa, 0xbb, 0xcd}
			b, genesis, witness, _ := newPebbleArchiveReorgFixture(t, historyEnabled, map[tcommon.Address][]byte{
				contractAddr: timestampBalanceParentHashCode,
			})
			bc := b.chain
			genesisHash := bc.genesisBlock.Hash()

			// Same-height reorg via rewind to 0 and inserting alt at height 1 (especially
			// exercises HistoryEnabled=false where blockNum == headNum == 1!).
			oldBlk := buildTransferAndTriggerBlock(t, 1, 3000, genesisHash, witness, contractAddr, 500, nil)
			if err := bc.InsertBlock(oldBlk); err != nil {
				t.Fatalf("InsertBlock old: %v", err)
			}

			batchCtx, releaseBatch := b.BeginBatchContext(context.Background())
			defer releaseBatch()

			balA, err := b.GetBalanceAtContext(batchCtx, contractAddr, 1)
			if err != nil || balA != 500 {
				t.Fatalf("pre-reorg GetBalanceAtContext(1) = (%d, %v), want (500, nil)", balA, err)
			}

			// Rewind to genesis (0) and insert alternate block 1 at the exact same height 1.
			if err := bc.RestartSyncFromHeight(0, genesis, nil, nil); err != nil {
				t.Fatalf("RestartSyncFromHeight(0): %v", err)
			}
			// Re-seed contract code in genesis state isn't needed if RestartSyncFromHeight used
			// genesis without contracts; instead seed a clean non-contract recipient for the
			// same-height reorg with StateOverrides in TraceCall and plain balance check.
			altBlk := buildTransferAndTriggerBlock(t, 1, 6000, genesisHash, witness, contractAddr, 900, nil)
			if err := bc.InsertBlock(altBlk); err != nil {
				t.Fatalf("InsertBlock alt: %v", err)
			}

			h1 := uint64(1)
			s, dp, blk, done, err := b.traceStateContextContext(batchCtx, &h1, traceStateOptions{
				useTVMContext:     true,
				owner:             witness,
				contractAddr:      contractAddr,
				stakeGuardVersion: 37,
			})
			if err != nil {
				t.Fatalf("batch traceStateContextContext(1) after same-height reorg: %v", err)
			}
			if blk.Hash() != altBlk.Hash() || blk.Timestamp() != 6000 || dp.LatestBlockHeaderTimestamp() != 6000 || s.GetBalance(contractAddr) != 900 {
				done()
				t.Fatalf("same-height reorg mixed/stale: hash=%x ts=%d dpTs=%d bal=%d",
					blk.Hash(), blk.Timestamp(), dp.LatestBlockHeaderTimestamp(), s.GetBalance(contractAddr))
			}
			done()

			codeHex := "0x" + hex.EncodeToString(timestampBalanceParentHashCode)
			tr := "callTracer"
			traceRes, err := b.TraceCallContext(batchCtx, &witness, &contractAddr, nil, 0, &h1, &tracers.TraceConfig{
				Tracer: &tr,
				StateOverrides: map[string]tracers.OverrideAccount{
					"0x" + contractAddr.Hex(): {Code: &codeHex},
				},
			})
			if err != nil {
				t.Fatalf("batch TraceCallContext(1) after same-height reorg: %v", err)
			}
			wantAlt := "0x" + hex.EncodeToString(encodeThreeWords(6, 900, genesisHash))
			if frame := traceRes.(*tracers.CallFrame); frame.Output != wantAlt {
				t.Fatalf("batch TraceCallContext(1) = %s, want %s", frame.Output, wantAlt)
			}

			balAfter, err := b.GetBalanceAtContext(batchCtx, contractAddr, 1)
			if err != nil || balAfter != 900 {
				t.Fatalf("batch GetBalanceAtContext(1) = (%d, %v), want (900, nil)", balAfter, err)
			}
			if _, err := b.EstimateGasAtContext(batchCtx, &witness, &contractAddr, nil, 0, 1); err != nil {
				t.Fatalf("batch plain EstimateGasAtContext(1): %v", err)
			}
		})
	}
}

func TestArchiveBatchReorgTraceBlockAndTraceTransaction(t *testing.T) {
	contractAddr := tcommon.Address{0x41, 0xaa, 0xbb, 0xce}
	b, _, witness, _ := newPebbleArchiveReorgFixture(t, true, map[tcommon.Address][]byte{
		contractAddr: timestampBalanceParentHashCode,
	})
	bc := b.chain
	genesisHash := bc.genesisBlock.Hash()

	// Branch A: block 1 (old) transfers 500 to contract and triggers it.
	oldBlk := buildTransferAndTriggerBlock(t, 1, 3000, genesisHash, witness, contractAddr, 500, []byte{0x01})
	if err := bc.InsertBlock(oldBlk); err != nil {
		t.Fatalf("InsertBlock old: %v", err)
	}
	// Build an orphaned Branch A block 2 on top of oldBlk (never canonical after reorg).
	orphanNext := buildTransferAndTriggerBlock(t, 2, 6000, oldBlk.Hash(), witness, contractAddr, 0, []byte{0x02})

	batchCtx, releaseBatch := b.BeginBatchContext(context.Background())
	defer releaseBatch()

	// Prime batch.base on Branch A (head=1, oldBlk).
	if bal, err := b.GetBalanceAtContext(batchCtx, contractAddr, 1); err != nil || bal != 500 {
		t.Fatalf("prime batch balance = (%d, %v), want (500, nil)", bal, err)
	}

	// Reorg to Branch B: alt (height 1, ts=6000, +900, trigger) -> next (height 2, ts=9000, trigger).
	altBlk := buildTransferAndTriggerBlock(t, 1, 6000, genesisHash, witness, contractAddr, 900, []byte{0x11})
	if err := bc.InsertBlock(altBlk); err != nil {
		t.Fatalf("InsertBlock alt: %v", err)
	}
	nextBlk := buildTransferAndTriggerBlock(t, 2, 9000, altBlk.Hash(), witness, contractAddr, 0, []byte{0x22})
	if err := bc.InsertBlock(nextBlk); err != nil {
		t.Fatalf("InsertBlock next: %v", err)
	}
	if bc.CurrentBlock().Hash() != nextBlk.Hash() {
		t.Fatal("expected reorg to nextBlk")
	}

	tr := "callTracer"
	cfg := &tracers.TraceConfig{Tracer: &tr}
	wantAltOut := "0x" + hex.EncodeToString(encodeThreeWords(6, 900, genesisHash))
	wantNextOut := "0x" + hex.EncodeToString(encodeThreeWords(9, 900, altBlk.Hash()))

	// 1. TraceBlockContext on Branch B block 2 inside the pre-reorg batch.
	freshBlockRes, err := b.TraceBlockContext(context.Background(), nextBlk, cfg)
	if err != nil {
		t.Fatalf("fresh TraceBlockContext(next): %v", err)
	}
	batchBlockRes, err := b.TraceBlockContext(batchCtx, nextBlk, cfg)
	if err != nil {
		t.Fatalf("batch TraceBlockContext(next): %v", err)
	}
	freshFrame := freshBlockRes[0].Result.(*tracers.CallFrame)
	batchFrame := batchBlockRes[0].Result.(*tracers.CallFrame)
	if freshFrame.Output != wantNextOut || batchFrame.Output != wantNextOut {
		t.Fatalf("TraceBlockContext(next) outputs: fresh=%s batch=%s want=%s", freshFrame.Output, batchFrame.Output, wantNextOut)
	}

	// 2. TraceTransactionContext on Branch B block 2 tx inside the pre-reorg batch.
	nextTxHash := nextBlk.Transactions()[0].Hash()
	batchTx2Res, err := b.TraceTransactionContext(batchCtx, nextTxHash, cfg)
	if err != nil {
		t.Fatalf("batch TraceTransactionContext(nextTx): %v", err)
	}
	if out := batchTx2Res.(*tracers.CallFrame).Output; out != wantNextOut {
		t.Fatalf("batch TraceTransactionContext(nextTx) = %s, want %s", out, wantNextOut)
	}

	// 3. TraceTransactionContext on Branch B block 1 tx (parentNum=0 is genesis; exercises checkBlockHash).
	altTriggerTxHash := altBlk.Transactions()[1].Hash()
	batchTx1Res, err := b.TraceTransactionContext(batchCtx, altTriggerTxHash, cfg)
	if err != nil {
		t.Fatalf("batch TraceTransactionContext(altTx): %v", err)
	}
	if out := batchTx1Res.(*tracers.CallFrame).Output; out != wantAltOut {
		t.Fatalf("batch TraceTransactionContext(altTx) = %s, want %s", out, wantAltOut)
	}

	// 4. TraceBlockContext on orphaned Branch A block 2 MUST fail with parent hash mismatch
	// instead of executing Branch A's block on top of Branch B's parent state.
	if _, err := b.TraceBlockContext(batchCtx, orphanNext, cfg); err == nil || !strings.Contains(err.Error(), "parent block 1 hash mismatch") {
		t.Fatalf("batch TraceBlockContext(orphanNext) err = %v, want parent block 1 hash mismatch", err)
	}
	if _, err := b.TraceBlockContext(context.Background(), orphanNext, cfg); err == nil || !strings.Contains(err.Error(), "parent block 1 hash mismatch") {
		t.Fatalf("fresh TraceBlockContext(orphanNext) err = %v, want parent block 1 hash mismatch", err)
	}
}

func TestArchiveBatchReusesSnapshotAcrossNormalChainExtension(t *testing.T) {
	contractAddr := tcommon.Address{0x41, 0xaa, 0xbb, 0xcf}
	b, _, witness, _ := newPebbleArchiveReorgFixture(t, true, map[tcommon.Address][]byte{
		contractAddr: timestampBalanceParentHashCode,
	})
	bc := b.chain
	genesisHash := bc.genesisBlock.Hash()

	b1 := buildTransferAndTriggerBlock(t, 1, 3000, genesisHash, witness, contractAddr, 500, nil)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("InsertBlock 1: %v", err)
	}
	b2 := buildTransferAndTriggerBlock(t, 2, 6000, b1.Hash(), witness, contractAddr, 700, nil)
	if err := bc.InsertBlock(b2); err != nil {
		t.Fatalf("InsertBlock 2: %v", err)
	}

	batchCtx, releaseBatch := b.BeginBatchContext(context.Background())
	defer releaseBatch()
	batchState := archiveBatchFromContext(batchCtx)

	if bal, err := b.GetBalanceAtContext(batchCtx, contractAddr, 1); err != nil || bal != 500 {
		t.Fatalf("initial batch GetBalanceAtContext(1) = (%d, %v), want (500, nil)", bal, err)
	}
	batchState.mu.Lock()
	initialBase := batchState.base
	batchState.mu.Unlock()
	if initialBase == nil || initialBase.headNum != 2 {
		t.Fatalf("initial base = %+v, want headNum=2", initialBase)
	}

	// Advance canonical chain without reorging.
	b3 := buildTransferAndTriggerBlock(t, 3, 9000, b2.Hash(), witness, contractAddr, 900, nil)
	if err := bc.InsertBlock(b3); err != nil {
		t.Fatalf("InsertBlock 3: %v", err)
	}
	b4 := buildTransferAndTriggerBlock(t, 4, 12000, b3.Hash(), witness, contractAddr, 1100, nil)
	if err := bc.InsertBlock(b4); err != nil {
		t.Fatalf("InsertBlock 4: %v", err)
	}

	if bc.reorgEpoch.Load() != initialBase.reorgEpoch {
		t.Fatalf("normal chain extension incremented reorgEpoch: %d != %d", bc.reorgEpoch.Load(), initialBase.reorgEpoch)
	}

	// Historical reads <= base.headNum reuse the exact same shared base snapshot.
	session, handled, err := b.archiveStateFromBatch(batchCtx, batchState, 2)
	if err != nil || !handled || session == nil {
		t.Fatalf("archiveStateFromBatch(2) = (%v, %v, %v), want reused session", session, handled, err)
	}
	if session.headNum != 2 || session.headHash != b2.Hash() {
		session.Close()
		t.Fatalf("reused session head = (#%d, %x), want (#2, %x)", session.headNum, session.headHash, b2.Hash())
	}
	session.Close()

	call2, err := b.TriggerConstantContractAtContext(batchCtx, witness, contractAddr, nil, 30_000_000, 2)
	if err != nil {
		t.Fatalf("batch TriggerConstantContractAtContext(2): %v", err)
	}
	want2 := encodeThreeWords(6, 1200, b1.Hash())
	if hex.EncodeToString(call2.Result) != hex.EncodeToString(want2) {
		t.Fatalf("batch TriggerConstantContract(2) = %x, want %x", call2.Result, want2)
	}
}

func TestArchiveBatchSessionPinnedAcrossConcurrentReorg(t *testing.T) {
	b, _, witness, recipient := newPebbleArchiveReorgFixture(t, true, nil)
	bc := b.chain
	genesisHash := bc.genesisBlock.Hash()

	oldBlk := buildTransferBlock(t, 1, 3000, genesisHash, witness, 500)
	if err := bc.InsertBlock(oldBlk); err != nil {
		t.Fatalf("InsertBlock old: %v", err)
	}

	// Open session BEFORE the reorg happens.
	session, err := b.archiveStateAt(1, context.Background())
	if err != nil {
		t.Fatalf("archiveStateAt(1): %v", err)
	}
	defer session.Close()

	// Reorg canonical chain to Branch B WHILE session is held open.
	altBlk := buildTransferBlock(t, 1, 6000, genesisHash, witness, 900)
	if err := bc.InsertBlock(altBlk); err != nil {
		t.Fatalf("InsertBlock alt: %v", err)
	}
	nextBlk := buildTransferBlock(t, 2, 9000, altBlk.Hash(), witness, 1100)
	if err := bc.InsertBlock(nextBlk); err != nil {
		t.Fatalf("InsertBlock next: %v", err)
	}
	if bc.CurrentBlock().Hash() != nextBlk.Hash() {
		t.Fatal("expected reorg to nextBlk")
	}

	// Every view derived from the pinned session MUST remain consistently on Branch A!
	blk, err := session.blockHeaderByNumber(b, 1)
	if err != nil {
		t.Fatalf("session.blockHeaderByNumber(1): %v", err)
	}
	if blk.Hash() != oldBlk.Hash() || blk.Timestamp() != 3000 {
		t.Fatalf("session header = (%x, %d), want Branch A (%x, 3000)", blk.Hash(), blk.Timestamp(), oldBlk.Hash())
	}
	root, err := session.executionRoot(1, blk)
	if err != nil {
		t.Fatalf("session.executionRoot(1): %v", err)
	}
	if root != session.headRoot {
		t.Fatalf("session executionRoot = %x, want session headRoot %x", root, session.headRoot)
	}
	bal, err := session.reader.BalanceAt(recipient, 1)
	if err != nil || bal != 500 {
		t.Fatalf("session BalanceAt(1) = (%d, %v), want (500, nil)", bal, err)
	}
	bh, ok, err := session.vmKV(bc).BlockHashByNumberStrict(1)
	if err != nil || !ok || bh != oldBlk.Hash() {
		t.Fatalf("session vmKV BlockHashByNumberStrict(1) = (%x, %v, %v), want (%x, true, nil)", bh, ok, err, oldBlk.Hash())
	}
}
