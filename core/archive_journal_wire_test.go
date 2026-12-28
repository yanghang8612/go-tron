package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/anypb"
)

type noopDupTestEngine struct{}

func (noopDupTestEngine) VerifyHeader(consensus.ChainReader, *types.Block) error { return nil }
func (noopDupTestEngine) VerifyHeaderWithDynProps(consensus.ChainReader, *types.Block, *state.DynamicProperties) error {
	return nil
}
func (noopDupTestEngine) GetScheduledWitness(int64) (tcommon.Address, error) {
	return tcommon.Address{}, nil
}
func (noopDupTestEngine) IsInMaintenance(int64) bool                      { return false }
func (noopDupTestEngine) DoMaintenance(consensus.ChainHeaderWriter) error { return nil }
func (noopDupTestEngine) PayBlockReward(consensus.ChainHeaderWriter, tcommon.Address) {
}

// assertZeroLegacyHistoryOrHotTxKeys scans the entire Pebble keyspace and
// fails immediately if ANY legacy history, call-trace, hot tx-index, or
// legacy stage progress row was written while ArchiveJournal + UnfrozenTxIndex
// are active.
func assertZeroLegacyHistoryOrHotTxKeys(t *testing.T, db ethdb.Iteratee) {
	t.Helper()
	forbiddenPrefixes := [][]byte{
		[]byte("tx-"),
		[]byte("sc2-"),
		[]byte("str-"),
		[]byte("scp4-"),
		[]byte("ctb-"),
		[]byte("ctp-"),
		[]byte("cth-"),
		[]byte("state-changeset-v2-"),
		[]byte("state-tx-range-v1-"),
		[]byte("state-change-posting-v4-"),
		[]byte("state-change-keys-v3-"),
		[]byte("state-history-chunk-"),
		[]byte("state-history-index-meta-v1-"),
		[]byte("call-trace-block-v1-"),
		[]byte("call-trace-posting-v1-"),
		[]byte("call-trace-meta-v1-"),
	}
	it := db.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		k := it.Key()
		for _, p := range forbiddenPrefixes {
			if bytes.HasPrefix(k, p) {
				t.Fatalf("unexpected legacy key prefix %q in Pebble: %x", string(p), k)
			}
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterate Pebble keys: %v", err)
	}
	if kv, ok := db.(ethdb.KeyValueReader); ok {
		for _, stage := range []rawdb.StageID{
			rawdb.StageTxLookup,
			rawdb.StageStateHistoryIndex,
			rawdb.StageCallTraceIndex,
		} {
			if _, present, err := rawdb.ReadStageProgressRow(kv, stage); err != nil {
				t.Fatalf("ReadStageProgressRow(%s): %v", stage, err)
			} else if present {
				t.Fatalf("unexpected legacy stage %s written to Pebble", stage)
			}
		}
	}
}

// buildStorageMutatorBytecode returns tiny TVM runtime bytecode that reads a
// 32-byte value from calldata[0:32], stores it at slot 0 (SSTORE), and calls
// precompile 0x06 (bn128Add) via STATICCALL so both storage mutations and
// internal precompile CallTraces are generated on every trigger.
func buildStorageMutatorBytecode() []byte {
	return []byte{
		0x60, 0x00, // PUSH1 0
		0x35,       // CALLDATALOAD (reads value from calldata[0:32])
		0x60, 0x00, // PUSH1 0 (slot 0)
		0x55, // SSTORE
		// STATICCALL(gas=0xffff, addr=0x06, argsOff=0, argsLen=128, retOff=0, retLen=64)
		0x60, 0x40, // PUSH1 64
		0x60, 0x00, // PUSH1 0
		0x60, 0x80, // PUSH1 128
		0x60, 0x00, // PUSH1 0
		0x60, 0x06, // PUSH1 6
		0x61, 0xff, 0xff, // PUSH2 0xffff
		0xfa, // STATICCALL
		0x50, // POP
		0x00, // STOP
	}
}

// makeNonCanonicalTransferTx creates a valid TransferContract tx whose wire
// raw_data contains an extra unknown protobuf field so tx.Hash() !=
// CanonicalJavaTransactionHash(tx) (P2-R22-02 wire-alias test fixture).
func makeNonCanonicalTransferTx(t *testing.T, owner, to tcommon.Address, amount, expiration int64) *types.Transaction {
	t.Helper()
	anyParam, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       amount,
	})
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	pbTx := makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, anyParam, expiration)
	// Append out-of-order unknown varint fields (#99 before #50) to RawData so
	// protobuf-go wire hash differs from protobuf-java canonical sorted hash.
	unk := protowire.AppendTag(nil, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 7)
	unk = protowire.AppendTag(unk, 50, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 3)
	pbTx.RawData.ProtoReflect().SetUnknown(unk)
	tx := types.NewTransactionFromPB(pbTx)
	if tx.Hash() == types.CanonicalJavaTransactionHash(tx) {
		t.Fatalf("expected non-canonical wire alias hash to differ from canonical Java hash")
	}
	return tx
}

func makeArchiveJournalTestFixture(t *testing.T, witnesses []tcommon.Address) (
	kv *pebbledb.Database,
	fz *rawdbfreezer.Freezer,
	journal *archivejournal.Journal,
	genesis *params.Genesis,
	cfg *params.ChainConfig,
	sdb *state.Database,
	contractAddr tcommon.Address,
) {
	t.Helper()
	kv, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	t.Cleanup(func() { _ = kv.Close() })

	fz, err = rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	t.Cleanup(func() { _ = fz.Close() })

	sealLimits := archivejournal.StateSealLimits{
		MaxBlocks:           20,
		MaxTxNums:           4096,
		MaxLogicalPrevBytes: 8 << 20,
		MaxRecords:          4096,
		MaxFileBytes:        8 << 20,
	}
	journal, err = archivejournal.Open(archivejournal.Config{
		Dir:                     t.TempDir(),
		StateEnabled:            true,
		CallTracesEnabled:       true,
		BulkStateLimits:         sealLimits,
		LiveTipStateLimits:      sealLimits,
		CallTraceEpochBlocks:    64,
		CallTraceTipChunkBlocks: 16,
	})
	if err != nil {
		t.Fatalf("archivejournal.Open: %v", err)
	}
	t.Cleanup(func() { _ = journal.Close() })

	cfg = cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeArchive
	cfg.CallTracesEnabled = true

	accounts := make([]params.GenesisAccount, 0, len(witnesses)+2)
	genWitnesses := make([]params.GenesisWitness, 0, len(witnesses))
	for i, w := range witnesses {
		accounts = append(accounts, params.GenesisAccount{Address: w, Balance: 99_000_000_000_000_000})
		genWitnesses = append(genWitnesses, params.GenesisWitness{
			Address:   w,
			VoteCount: int64(1000 - i),
			URL:       fmt.Sprintf("sr%d", i+1),
		})
	}
	recipient := testInsertAddr(2)
	accounts = append(accounts, params.GenesisAccount{Address: recipient, Balance: 5_000_000})

	genesis = &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts:  accounts,
		Witnesses: genWitnesses,
		DynamicProperties: map[string]int64{
			"next_maintenance_time":       1<<62 - 1,
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
			"allow_tvm_solidity059":       1,
			"allow_tvm_istanbul":          1,
			"energy_fee":                  100,
		},
	}
	_, genesisHash, err := SetupGenesisBlock(kv, genesis)
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb = state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(kv), state.DatabaseConfig{})

	contractAddr = testInsertAddr(0x55)
	{
		code := buildStorageMutatorBytecode()
		root := rawdb.ReadGenesisStateRoot(kv)
		statedb, err := state.New(root, sdb)
		if err != nil {
			t.Fatalf("state.New: %v", err)
		}
		statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		statedb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:   witnesses[0].Bytes(),
			ContractAddress: contractAddr.Bytes(),
			Bytecode:        code,
			CodeHash:        tcommon.Keccak256(code).Bytes(),
		})
		statedb.SetCode(contractAddr, code)
		newRoot, err := commitGenesisFixture(t, kv, statedb)
		if err != nil {
			t.Fatalf("commitGenesisFixture: %v", err)
		}
		rawdb.WriteGenesisStateRoot(kv, newRoot)
		rawdb.WriteBlockStateRoot(kv, genesisHash, newRoot)
	}
	return kv, fz, journal, genesis, cfg, sdb, contractAddr
}

func TestArchiveJournalWire_EndToEndZeroPebbleHistoryAndUnfrozenTxIndex(t *testing.T) {
	for _, asyncCommit := range []bool{false, true} {
		name := "sync"
		if asyncCommit {
			name = "async"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			// Use 4 witnesses so LatestSolidifiedBlockNum lags behind head by ~2 blocks,
			// naturally testing BOTH flushed ArchiveJournal AND unsolidified blockbuffer layers!
			witnesses := []tcommon.Address{
				testInsertAddr(10),
				testInsertAddr(11),
				testInsertAddr(12),
				testInsertAddr(13),
			}
			recipient := testInsertAddr(2)
			kv, fz, journal, _, cfg, sdb, mutatorContract := makeArchiveJournalTestFixture(t, witnesses)

			var lastFlushed atomic.Uint64
			bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
				Ancient:        rawdb.NewFreezerReader(fz),
				ArchiveJournal: journal,
				OnSolidifiedFlushed: func(flushedUpTo uint64) {
					lastFlushed.Store(flushedUpTo)
				},
			})
			if err != nil {
				t.Fatalf("NewBlockChainWithConfig: %v", err)
			}
			closed := false
			t.Cleanup(func() {
				if !closed {
					_ = bc.Close()
				}
			})
			bc.SetAsyncCommit(asyncCommit)
			bc.SetFlushSolidifiedOnClose(false)

			if bc.ArchiveJournal() != journal {
				t.Fatal("ArchiveJournal() accessor mismatch")
			}
			if bc.UnfrozenTxIndex() == nil {
				t.Fatal("expected UnfrozenTxIndex to be enabled when ancient freezer is attached")
			}

			backend := NewTronBackend(bc, nil)
			const totalBlocks = 140
			wantRecipientBal := make([]int64, totalBlocks+1)
			wantSlot0 := make([]uint64, totalBlocks+1)
			wantRecipientBal[0] = 5_000_000
			var (
				curRecipientBal int64 = 5_000_000
				curSlot0        uint64
				deployedAddr    tcommon.Address
				aliasTx         *types.Transaction
				aliasBlockNum   uint64
				sampleTxHashes  = make(map[uint64]tcommon.Hash)
				expectedRecipCT int
			)

			// Start concurrent archive state + CallTrace reader goroutines while
			// blocks are inserted and flushed concurrently under -race!
			stopReaders := make(chan struct{})
			readerErrCh := make(chan error, 4)
			var readerWG sync.WaitGroup
			for i := 0; i < 2; i++ {
				readerWG.Add(1)
				go func() {
					defer readerWG.Done()
					for {
						select {
						case <-stopReaders:
							return
						default:
						}
						ah := bc.archiveHead.Load()
						if ah == nil || ah.Number() < 5 {
							continue
						}
						h := ah.Number()
						if _, err := backend.GetBalanceAt(recipient, 1); err != nil {
							select {
							case readerErrCh <- fmt.Errorf("concurrent GetBalanceAt(1) at head %d: %w", h, err):
							default:
							}
							return
						}
						if _, err := backend.GetBalanceAt(recipient, h); err != nil {
							select {
							case readerErrCh <- fmt.Errorf("concurrent GetBalanceAt(%d): %w", h, err):
							default:
							}
							return
						}
						if err := backend.IterateAddressCallTraces(ctx, recipient.AccountID(), 1, h, 0, false, 0, false, func(rawdb.CallTraceHit) (bool, error) {
							return true, nil
						}); err != nil {
							select {
							case readerErrCh <- fmt.Errorf("concurrent IterateAddressCallTraces [1,%d]: %w", h, err):
							default:
							}
							return
						}
					}
				}()
			}

			for num := uint64(1); num <= totalBlocks; num++ {
				parent := bc.CurrentBlock()
				w := witnesses[(num-1)%uint64(len(witnesses))]
				var txs []*corepb.Transaction

				switch {
				case num == 1:
					// Block 1: transfer + contract creation.
					trAny, _ := anypb.New(&contractpb.TransferContract{
						OwnerAddress: w.Bytes(),
						ToAddress:    recipient.Bytes(),
						Amount:       1000,
					})
					createAny, _ := anypb.New(&contractpb.CreateSmartContract{
						OwnerAddress: w.Bytes(),
						NewContract: &contractpb.SmartContract{
							OriginAddress: w.Bytes(),
							Bytecode:      buildMinimalDeployInitcode(),
						},
					})
					cTx := makeRawContractTx(t, corepb.Transaction_Contract_CreateSmartContract, createAny, int64(num*3000+60000))
					cTx.RawData.FeeLimit = 10_000_000
					txs = append(txs,
						makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000)),
						cTx,
					)
					curRecipientBal += 1000
					expectedRecipCT++

				case num == 35:
					// Non-canonical wire-alias transfer tx (P2-R22-02 parity); use long
					// expiration so duplicate submission at block 141 hits ErrDuplicateTransaction.
					aliasTx = makeNonCanonicalTransferTx(t, w, recipient, 777, int64(num*3000+3_600_000))
					aliasBlockNum = num
					txs = append(txs, aliasTx.Proto())
					curRecipientBal += 777
					expectedRecipCT++

				case num%11 == 0:
					// Empty block (0 txs) — proves gap-free State + CallTrace framing.

				case num%5 == 0:
					// Trigger mutatorContract -> SSTORE(slot 0, num*100) + STATICCALL precompile 0x06.
					var calldata [32]byte
					curSlot0 = num * 100
					binary.BigEndian.PutUint64(calldata[24:], curSlot0)
					trigAny, _ := anypb.New(&contractpb.TriggerSmartContract{
						OwnerAddress:    w.Bytes(),
						ContractAddress: mutatorContract.Bytes(),
						Data:            calldata[:],
					})
					trigTx := makeRawContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, trigAny, int64(num*3000+60000))
					trigTx.RawData.FeeLimit = 10_000_000
					txs = append(txs, trigTx)

				default:
					// Regular transfer updating recipient balance.
					amt := int64(num * 10)
					trAny, _ := anypb.New(&contractpb.TransferContract{
						OwnerAddress: w.Bytes(),
						ToAddress:    recipient.Bytes(),
						Amount:       amt,
					})
					txs = append(txs, makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000)))
					curRecipientBal += amt
					expectedRecipCT++
				}

				blk := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:         int64(num),
							Timestamp:      int64(num * 3000),
							ParentHash:     parent.Hash().Bytes(),
							WitnessAddress: w.Bytes(),
						},
					},
					Transactions: txs,
				})
				if err := bc.InsertBlock(blk); err != nil {
					t.Fatalf("InsertBlock(%d): %v", num, err)
				}
				if len(blk.Transactions()) > 0 {
					sampleTxHashes[num] = types.CanonicalJavaTransactionHash(blk.Transactions()[0])
				}
				wantRecipientBal[num] = curRecipientBal
				wantSlot0[num] = curSlot0

				if num == 1 {
					bc.WaitForCommitSettled()
					infos, err := backend.GetTransactionInfoByBlockNum(1)
					if err != nil || len(infos) < 2 || len(infos[1].ContractAddress) != tcommon.AddressLength {
						t.Fatalf("block 1 contract address missing: infos=%+v err=%v", infos, err)
					}
					deployedAddr = tcommon.BytesToAddress(infos[1].ContractAddress)
				}
				// Periodically flush solidified prefix (leaving a live unsolidified tail in blockbuffer).
				if num == 60 || num == 120 {
					bc.WaitForCommitSettled()
					if err := bc.buffer.FlushUpTo(num-15, bc.db); err != nil {
						t.Fatalf("FlushUpTo(%d): %v", num-15, err)
					}
				}
			}

			bc.WaitForCommitSettled()
			bc.WaitForFlushSettled()
			close(stopReaders)
			readerWG.Wait()
			select {
			case err := <-readerErrCh:
				t.Fatalf("concurrent reader error: %v", err)
			default:
			}

			// 1. Verify OnSolidifiedFlushed fired & UnfrozenChainBytes tracked hot metadata.
			if got := lastFlushed.Load(); got < 105 {
				t.Fatalf("OnSolidifiedFlushed lastFlushed = %d, want >= 105", got)
			}
			if bc.UnfrozenChainBytes() == 0 {
				t.Fatal("expected UnfrozenChainBytes() > 0 before epoch freeze")
			}

			// 2. Verify ZERO legacy Pebble history / calltrace / hot tx-index keys!
			assertZeroLegacyHistoryOrHotTxKeys(t, kv)

			// 3. Verify historical state reads across sealed journal (1..100), active
			//    journal (101..105), unsolidified blockbuffer (106..139), and head (140),
			//    including batched RPC via WithArchiveBatchContext!
			checkBlocks := []uint64{0, 1, 5, 11, 20, 35, 60, 100, 105, 115, 130, 139, 140}
			for _, b := range checkBlocks {
				bal, err := backend.GetBalanceAt(recipient, b)
				if err != nil {
					t.Fatalf("GetBalanceAt(recipient, %d): %v", b, err)
				}
				if bal != wantRecipientBal[b] {
					t.Fatalf("GetBalanceAt(recipient, %d) = %d, want %d", b, bal, wantRecipientBal[b])
				}
				slotVal, err := backend.GetStorageAtBlock(mutatorContract, tcommon.Hash{}, b)
				if err != nil {
					t.Fatalf("GetStorageAt(mutator, 0, %d): %v", b, err)
				}
				var wantSlotBytes [32]byte
				binary.BigEndian.PutUint64(wantSlotBytes[24:], wantSlot0[b])
				if slotVal != tcommon.BytesToHash(wantSlotBytes[:]) {
					t.Fatalf("GetStorageAt(mutator, 0, %d) = %x, want %x", b, slotVal, wantSlotBytes)
				}
			}
			// Batched archive RPC check (exercises core/archive_batch_context.go + attachSessionHotHistory).
			batchCtx, endBatch := backend.BeginBatchContext(ctx)
			for _, b := range []uint64{1, 35, 35, 120, 120, 139} {
				bal, err := backend.GetBalanceAtContext(batchCtx, recipient, b)
				if err != nil {
					endBatch()
					t.Fatalf("batched GetBalanceAt(%d): %v", b, err)
				}
				if bal != wantRecipientBal[b] {
					endBatch()
					t.Fatalf("batched GetBalanceAt(%d) = %d, want %d", b, bal, wantRecipientBal[b])
				}
			}
			endBatch()

			// 4. Verify CallTrace reads across sealed epochs, .ctip chunks, active tip,
			//    and unsolidified blockbuffer!
			ctCov, err := backend.CallTraceCoverage()
			if err != nil {
				t.Fatalf("CallTraceCoverage: %v", err)
			}
			if !ctCov.Enabled || !ctCov.HasData || ctCov.FromBlock != 1 || ctCov.ToBlock != totalBlocks {
				t.Fatalf("CallTraceCoverage = %+v, want Enabled=true HasData=true [1,%d]", ctCov, totalBlocks)
			}
			var ascHits []rawdb.CallTraceHit
			if err := backend.IterateAddressCallTraces(ctx, recipient.AccountID(), 1, totalBlocks, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
				ascHits = append(ascHits, h)
				return true, nil
			}); err != nil {
				t.Fatalf("IterateAddressCallTraces asc: %v", err)
			}
			if len(ascHits) != expectedRecipCT {
				t.Fatalf("recipient CallTrace asc count = %d, want %d", len(ascHits), expectedRecipCT)
			}
			var descHits []rawdb.CallTraceHit
			if err := backend.IterateAddressCallTraces(ctx, recipient.AccountID(), 1, totalBlocks, 0, true, ascHits[len(ascHits)-1].TxNum, true, func(h rawdb.CallTraceHit) (bool, error) {
				descHits = append(descHits, h)
				return true, nil
			}); err != nil {
				t.Fatalf("IterateAddressCallTraces desc cursor: %v", err)
			}
			if len(descHits) != len(ascHits)-1 {
				t.Fatalf("recipient CallTrace desc cursor count = %d, want %d", len(descHits), len(ascHits)-1)
			}
			createHit, foundCreate, availCreate, err := backend.FindContractCreation(ctx, deployedAddr.AccountID())
			if err != nil || !foundCreate || !availCreate || createHit.BlockNum != 1 {
				t.Fatalf("FindContractCreation = (%+v, found=%v, avail=%v, err=%v), want block 1", createHit, foundCreate, availCreate, err)
			}
			// Verify precompile 0x06 call-trace hits on mutatorContract triggers (blocks 5,10,15,... excluding multiples of 11 like 55, 110).
			var precompileAddr tcommon.Address
			precompileAddr[0] = 0x41
			precompileAddr[20] = 0x06
			cands, _, err := backend.FindCallTraceCandidates(ctx, nil, []tcommon.AccountID{precompileAddr.AccountID()}, 0, rawdb.CallTraceRolePrecompile, 1, totalBlocks, false, 0, false, 100)
			if err != nil {
				t.Fatalf("FindCallTraceCandidates(precompile 0x06): %v", err)
			}
			if len(cands) == 0 {
				t.Fatal("expected non-empty precompile 0x06 call-trace candidates")
			}

			// 5. Verify duplicate-tx exactness & P2-R22-02 wire-alias parity!
			canonAliasHash := types.CanonicalJavaTransactionHash(aliasTx)
			wireAliasHash := aliasTx.Hash()
			if !bc.HasTransaction(canonAliasHash) {
				t.Fatalf("HasTransaction(canonical alias hash) = false, want true")
			}
			if !bc.HasTransaction(wireAliasHash) {
				t.Fatalf("HasTransaction(wire alias hash) = false, want true")
			}
			if gotBlk, ok, err := backend.GetTransactionBlockNumByID(canonAliasHash); err != nil || !ok || gotBlk != aliasBlockNum {
				t.Fatalf("GetTransactionBlockNumByID(canonical) = (%d, %v, %v), want (%d, true, nil)", gotBlk, ok, err, aliasBlockNum)
			}
			if _, ok, err := backend.GetTransactionBlockNumByID(wireAliasHash); err != nil || ok {
				t.Fatalf("GetTransactionBlockNumByID(non-canonical wire alias) = (ok=%v, err=%v), want (false, nil)", ok, err)
			}
			if _, err := backend.GetTransactionByID(canonAliasHash); err != nil {
				t.Fatalf("GetTransactionByID(canonical): %v", err)
			}
			if _, err := backend.GetTransactionByID(wireAliasHash); err == nil {
				t.Fatal("GetTransactionByID(non-canonical wire alias) succeeded, want not found")
			}
			if info, err := backend.GetTransactionInfoByID(canonAliasHash); err != nil || uint64(info.BlockNumber) != aliasBlockNum {
				t.Fatalf("GetTransactionInfoByID(canonical) = (%+v, %v), want block %d", info, err, aliasBlockNum)
			}
			// Submitting a duplicate tx (BOTH canonical AND wire-alias forms) MUST fail
			// with ErrDuplicateTransaction on both ValidateTransaction AND InsertBlock
			// (exercising processorOptions.txExists -> hasTransactionBeforeWithPrecheck)!
			bc.SetEngine(noopDupTestEngine{})
			if err := bc.ValidateTransaction(types.NormalizeJavaTransaction(aliasTx)); !errors.Is(err, ErrDuplicateTransaction) {
				t.Fatalf("ValidateTransaction(canonical dup) err = %v, want ErrDuplicateTransaction", err)
			}
			if err := bc.ValidateTransaction(aliasTx); !errors.Is(err, ErrDuplicateTransaction) {
				t.Fatalf("ValidateTransaction(wire-alias dup) err = %v, want ErrDuplicateTransaction", err)
			}
			for _, dupLabel := range []struct {
				name string
				tx   *corepb.Transaction
			}{
				{"canonical", types.NormalizeJavaTransaction(aliasTx).Proto()},
				{"wire-alias", aliasTx.Proto()},
			} {
				dupTxs := []*corepb.Transaction{dupLabel.tx}
				txRoot, err := types.TransactionMerkleRoot(dupTxs)
				if err != nil {
					t.Fatalf("TransactionMerkleRoot: %v", err)
				}
				dupBlk := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:         int64(totalBlocks + 1),
							Timestamp:      int64((totalBlocks + 1) * 3000),
							ParentHash:     bc.CurrentBlock().Hash().Bytes(),
							WitnessAddress: witnesses[totalBlocks%uint64(len(witnesses))].Bytes(),
							TxTrieRoot:     txRoot.Bytes(),
						},
					},
					Transactions: dupTxs,
				})
				if err := bc.InsertBlock(dupBlk); !errors.Is(err, ErrDuplicateTransaction) {
					t.Fatalf("duplicate %s tx insert err = %v, want ErrDuplicateTransaction", dupLabel.name, err)
				}
			}
			bc.SetEngine(nil)

			// 6. Verify OnEpochFrozen advances coverage & decrements UnfrozenChainBytes with saturation.
			beforeBytes := bc.UnfrozenChainBytes()
			bc.OnEpochFrozen(10, beforeBytes/2)
			if bc.UnfrozenTxIndex().FrozenCoverage() != 10 {
				t.Fatalf("FrozenCoverage after OnEpochFrozen(10) = %d, want 10", bc.UnfrozenTxIndex().FrozenCoverage())
			}
			if bc.UnfrozenChainBytes() >= beforeBytes {
				t.Fatalf("UnfrozenChainBytes did not decrease after OnEpochFrozen: before=%d after=%d", beforeBytes, bc.UnfrozenChainBytes())
			}

			// 7. Close cleanly, inject a synthetic uncommitted synced frame at block
			//    totalBlocks+1 into ArchiveJournal (simulating crash between Journal.Sync
			//    and chaindata batch.Write), reopen BlockChain, and verify recovery +
			//    UnfrozenTxIndex hydration + post-restart block insertion!
			if err := bc.Close(); err != nil {
				t.Fatalf("bc.Close: %v", err)
			}
			closed = true
			assertZeroLegacyHistoryOrHotTxKeys(t, kv)

			// Inject uncommitted tail block totalBlocks+1 into journal (synced, NOT in Pebble).
			sv, rel := journal.PinStateView(totalBlocks)
			lastTR, ok, err := sv.ReadStateTxRange(totalBlocks)
			rel()
			if err != nil || !ok {
				t.Fatalf("ReadStateTxRange(%d) before crash inject: ok=%v err=%v", totalBlocks, ok, err)
			}
			ghostTR := &rawdb.StateTxRange{
				BlockNum:   totalBlocks + 1,
				BlockHash:  tcommon.Hash{0xDE, 0xAD},
				BeginTxNum: lastTR.EndTxNum + 1,
				EndTxNum:   lastTR.EndTxNum + 1,
			}
			ghostStateFrame, err := archivejournal.EncodeStateBlockFrame(ghostTR, nil)
			if err != nil {
				t.Fatalf("EncodeStateBlockFrame(ghost): %v", err)
			}
			ghostCTFrame, err := archivejournal.EncodeNormalizedCallTraceBlockFrame(&rawdb.CallTraceBlockRecord{
				BlockNum: totalBlocks + 1,
			}, ghostTR.BlockHash, ghostTR.BeginTxNum)
			if err != nil {
				t.Fatalf("EncodeNormalizedCallTraceBlockFrame(ghost): %v", err)
			}
			if err := journal.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{
				BlockNum:       totalBlocks + 1,
				StateFrame:     ghostStateFrame,
				CallTraceFrame: ghostCTFrame,
			}}); err != nil {
				t.Fatalf("AppendBlockFrames(ghost): %v", err)
			}
			if err := journal.Sync(); err != nil {
				t.Fatalf("journal.Sync(ghost): %v", err)
			}

			// Reopen BlockChain on same PebbleDB + ArchiveJournal + Freezer:
			// Journal.Recover(totalBlocks, 0, 0) MUST truncate ghost block totalBlocks+1!
			bc2, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
				Ancient:        rawdb.NewFreezerReader(fz),
				ArchiveJournal: journal,
			})
			if err != nil {
				t.Fatalf("reopen NewBlockChainWithConfig after crash tail: %v", err)
			}
			defer func() { _ = bc2.Close() }()
			if bc2.CurrentBlock().Number() != totalBlocks {
				t.Fatalf("reopened head = %d, want %d", bc2.CurrentBlock().Number(), totalBlocks)
			}
			if !bc2.HasTransaction(canonAliasHash) || !bc2.HasTransaction(sampleTxHashes[1]) || !bc2.HasTransaction(sampleTxHashes[totalBlocks]) {
				t.Fatal("hydrated UnfrozenTxIndex missed canonical transactions after restart")
			}
			backend2 := NewTronBackend(bc2, nil)
			if bal, err := backend2.GetBalanceAt(recipient, 35); err != nil || bal != wantRecipientBal[35] {
				t.Fatalf("post-restart GetBalanceAt(35) = (%d, %v), want %d", bal, err, wantRecipientBal[35])
			}
			// Insert new block totalBlocks+1 after restart to verify monotonic TxNum & journal continuity!
			trNextAny, _ := anypb.New(&contractpb.TransferContract{
				OwnerAddress: witnesses[totalBlocks%uint64(len(witnesses))].Bytes(),
				ToAddress:    recipient.Bytes(),
				Amount:       555,
			})
			nextBlk := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:         int64(totalBlocks + 1),
						Timestamp:      int64((totalBlocks + 1) * 3000),
						ParentHash:     bc2.CurrentBlock().Hash().Bytes(),
						WitnessAddress: witnesses[totalBlocks%uint64(len(witnesses))].Bytes(),
					},
				},
				Transactions: []*corepb.Transaction{
					makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trNextAny, int64((totalBlocks+1)*3000+60000)),
				},
			})
			if err := bc2.InsertBlock(nextBlk); err != nil {
				t.Fatalf("post-restart InsertBlock(%d): %v", totalBlocks+1, err)
			}
			if bal, err := backend2.GetBalanceAt(recipient, totalBlocks+1); err != nil || bal != curRecipientBal+555 {
				t.Fatalf("post-restart head balance = (%d, %v), want %d", bal, err, curRecipientBal+555)
			}
			assertZeroLegacyHistoryOrHotTxKeys(t, kv)
		})
	}
}

func TestArchiveJournalWire_ReorgSwitchForkDropsOrphanTxAndHistory(t *testing.T) {
	ctx := context.Background()
	witnesses := []tcommon.Address{
		testInsertAddr(20),
		testInsertAddr(21),
		testInsertAddr(22),
		testInsertAddr(23),
	}
	recipient := testInsertAddr(2)
	kv, fz, journal, _, cfg, sdb, _ := makeArchiveJournalTestFixture(t, witnesses)

	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer func() { _ = bc.Close() }()
	backend := NewTronBackend(bc, nil)

	// Build common trunk 1..8 (so solidified <= 6, leaving 7..8 unsolidified).
	for num := uint64(1); num <= 8; num++ {
		parent := bc.CurrentBlock()
		w := witnesses[(num-1)%uint64(len(witnesses))]
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: w.Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       100,
		})
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      int64(num * 3000),
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: w.Bytes(),
				},
			},
			Transactions: []*corepb.Transaction{
				makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000)),
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock trunk %d: %v", num, err)
		}
	}
	lca := bc.CurrentBlock()
	lcaBal, err := backend.GetBalanceAt(recipient, lca.Number())
	if err != nil {
		t.Fatalf("GetBalanceAt(LCA): %v", err)
	}

	// Fork A: blocks 9A..10A carrying txA (recipient += 5000).
	txAAny, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: witnesses[0].Bytes(),
		ToAddress:    recipient.Bytes(),
		Amount:       5000,
	})
	txA := makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, txAAny, 90000)
	txAHash := types.NewTransactionFromPB(txA).Hash()

	blk9A := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         9,
				Timestamp:      9 * 3000,
				ParentHash:     lca.Hash().Bytes(),
				WitnessAddress: witnesses[0].Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{txA},
	})
	if err := bc.InsertBlock(blk9A); err != nil {
		t.Fatalf("InsertBlock 9A: %v", err)
	}
	if !bc.HasTransaction(txAHash) {
		t.Fatal("expected txA to be present on Fork A")
	}

	// Fork B: heavier branch 9B -> 10B (distinct timestamps/txs) triggering switchFork!
	txBAny, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: witnesses[1].Bytes(),
		ToAddress:    recipient.Bytes(),
		Amount:       250,
	})
	txB := makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, txBAny, 95000)
	txBHash := types.NewTransactionFromPB(txB).Hash()

	blk9B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         9,
				Timestamp:      9*3000 + 3000,
				ParentHash:     lca.Hash().Bytes(),
				WitnessAddress: witnesses[1].Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{txB},
	})
	blk10B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         10,
				Timestamp:      10*3000 + 3000,
				ParentHash:     blk9B.Hash().Bytes(),
				WitnessAddress: witnesses[2].Bytes(),
			},
		},
		Transactions: nil,
	})
	if err := bc.InsertBlock(blk9B); err != nil {
		t.Fatalf("InsertBlock 9B: %v", err)
	}
	if err := bc.InsertBlock(blk10B); err != nil {
		t.Fatalf("InsertBlock 10B (reorg): %v", err)
	}
	if bc.CurrentBlock().Hash() != blk10B.Hash() {
		t.Fatalf("head after reorg = %x, want 10B %x", bc.CurrentBlock().Hash(), blk10B.Hash())
	}

	// txA MUST be gone from UnfrozenTxIndex, txB MUST be present, and txA can be
	// re-included cleanly in block 11B!
	if bc.HasTransaction(txAHash) {
		t.Fatal("orphaned txA still reported by HasTransaction after switchFork")
	}
	if !bc.HasTransaction(txBHash) {
		t.Fatal("canonical txB missing from HasTransaction after switchFork")
	}
	if _, err := backend.GetTransactionByID(txAHash); err == nil {
		t.Fatal("orphaned txA still returned by GetTransactionByID after switchFork")
	}
	if _, err := backend.GetTransactionByID(txBHash); err != nil {
		t.Fatalf("canonical txB lookup failed after switchFork: %v", err)
	}

	// Historical balance at block 9 and 10 MUST reflect Fork B (lcaBal + 250), NOT Fork A!
	for _, b := range []uint64{9, 10} {
		bal, err := backend.GetBalanceAt(recipient, b)
		if err != nil {
			t.Fatalf("GetBalanceAt(%d) after reorg: %v", b, err)
		}
		if bal != lcaBal+250 {
			t.Fatalf("GetBalanceAt(%d) after reorg = %d, want %d (Fork B)", b, bal, lcaBal+250)
		}
	}

	// CallTrace hits for recipient across [1, 10] MUST equal 8 (trunk) + 1 (txB) = 9 (no orphan txA).
	var hits []rawdb.CallTraceHit
	if err := backend.IterateAddressCallTraces(ctx, recipient.AccountID(), 1, 10, 0, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		hits = append(hits, h)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateAddressCallTraces after reorg: %v", err)
	}
	if len(hits) != 9 {
		t.Fatalf("CallTrace hits after reorg = %d, want 9", len(hits))
	}

	// Re-include txA in block 11B (proves UnfrozenTxIndex cleanly rolled back txA).
	blk11B := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         11,
				Timestamp:      11*3000 + 3000,
				ParentHash:     blk10B.Hash().Bytes(),
				WitnessAddress: witnesses[3].Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{txA},
	})
	if err := bc.InsertBlock(blk11B); err != nil {
		t.Fatalf("re-insert orphaned txA on Fork B block 11B: %v", err)
	}
	assertZeroLegacyHistoryOrHotTxKeys(t, kv)
}

func TestArchiveJournalWire_RestartSyncIncrementalRewindAndFullReset(t *testing.T) {
	witnesses := []tcommon.Address{testInsertAddr(30)}
	recipient := testInsertAddr(2)
	kv, err := pebbledb.New(t.TempDir(), 16, 16, "", false, pebbledb.DefaultOptions())
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	t.Cleanup(func() { _ = kv.Close() })
	fz, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	t.Cleanup(func() { _ = fz.Close() })
	sealLimits := archivejournal.StateSealLimits{
		MaxBlocks:           12,
		MaxTxNums:           4096,
		MaxLogicalPrevBytes: 8 << 20,
		MaxRecords:          4096,
		MaxFileBytes:        8 << 20,
	}
	journal, err := archivejournal.Open(archivejournal.Config{
		Dir:                     t.TempDir(),
		StateEnabled:            true,
		CallTracesEnabled:       true,
		BulkStateLimits:         sealLimits,
		LiveTipStateLimits:      sealLimits,
		CallTraceEpochBlocks:    32,
		CallTraceTipChunkBlocks: 8,
	})
	if err != nil {
		t.Fatalf("archivejournal.Open: %v", err)
	}
	t.Cleanup(func() { _ = journal.Close() })

	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeArchive
	cfg.CallTracesEnabled = true
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnesses[0], Balance: 99_000_000_000_000_000},
			{Address: recipient, Balance: 5_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnesses[0], VoteCount: 1000, URL: "sr1"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":       1<<62 - 1,
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
			"allow_tvm_solidity059":       1,
			"allow_tvm_istanbul":          1,
			"energy_fee":                  100,
		},
	}
	if _, _, err := SetupGenesisBlock(kv, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(kv), state.DatabaseConfig{})

	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer func() { _ = bc.Close() }()
	backend := NewTronBackend(bc, nil)

	const totalBlocks = 45 // spans 4 sealed state extents (MaxBlocks=12)
	wantBal := make([]int64, totalBlocks+1)
	wantRoot := make([]tcommon.Hash, totalBlocks+1)
	txHashByBlock := make([]tcommon.Hash, totalBlocks+1)
	curBal := int64(5_000_000)
	wantBal[0] = curBal
	wantRoot[0] = bc.HeadStateRoot()

	// Deploy a real storage-mutator contract on block 1 via CreateSmartContract
	// so full genesis reset+replay reproduces the exact deployed contract too!
	// Initcode copies runtime bytecode (buildStorageMutatorBytecode) and returns it.
	runtimeCode := buildStorageMutatorBytecode()
	deployInitcode := make([]byte, 0, 12+len(runtimeCode))
	deployInitcode = append(deployInitcode,
		0x60, byte(len(runtimeCode)), // PUSH1 runtimeLen
		0x60, 0x0c, // PUSH1 12 (offset of runtimeCode in initcode)
		0x60, 0x00, // PUSH1 0 (destOffset)
		0x39,                         // CODECOPY
		0x60, byte(len(runtimeCode)), // PUSH1 runtimeLen
		0x60, 0x00, // PUSH1 0
		0xf3, // RETURN
	)
	deployInitcode = append(deployInitcode, runtimeCode...)
	var mutatorContract tcommon.Address

	insertBlock := func(num uint64, amt int64) {
		parent := bc.CurrentBlock()
		var txs []*corepb.Transaction
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: witnesses[0].Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       amt,
		})
		txs = append(txs, makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000)))
		if num == 1 {
			createAny, _ := anypb.New(&contractpb.CreateSmartContract{
				OwnerAddress: witnesses[0].Bytes(),
				NewContract: &contractpb.SmartContract{
					OriginAddress: witnesses[0].Bytes(),
					Bytecode:      deployInitcode,
				},
			})
			cTx := makeRawContractTx(t, corepb.Transaction_Contract_CreateSmartContract, createAny, int64(num*3000+60000))
			cTx.RawData.FeeLimit = 10_000_000
			txs = append(txs, cTx)
		} else if num%4 == 0 && mutatorContract != (tcommon.Address{}) {
			var cd [32]byte
			binary.BigEndian.PutUint64(cd[24:], num*10)
			trigAny, _ := anypb.New(&contractpb.TriggerSmartContract{
				OwnerAddress:    witnesses[0].Bytes(),
				ContractAddress: mutatorContract.Bytes(),
				Data:            cd[:],
			})
			tTx := makeRawContractTx(t, corepb.Transaction_Contract_TriggerSmartContract, trigAny, int64(num*3000+60000))
			tTx.RawData.FeeLimit = 10_000_000
			txs = append(txs, tTx)
		}
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      int64(num * 3000),
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnesses[0].Bytes(),
				},
			},
			Transactions: txs,
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", num, err)
		}
		if num == 1 {
			infos, err := backend.GetTransactionInfoByBlockNum(1)
			if err != nil || len(infos) < 2 || len(infos[1].ContractAddress) != tcommon.AddressLength {
				t.Fatalf("block 1 contract deploy receipt missing: %+v err=%v", infos, err)
			}
			mutatorContract = tcommon.BytesToAddress(infos[1].ContractAddress)
		}
		curBal += amt
		if num <= totalBlocks {
			wantBal[num] = curBal
			wantRoot[num] = bc.HeadStateRoot()
			txHashByBlock[num] = blk.Transactions()[0].Hash()
		}
	}

	for num := uint64(1); num <= totalBlocks; num++ {
		insertBlock(num, int64(num*100))
		if num == 35 {
			if err := bc.buffer.FlushUpTo(30, bc.db); err != nil {
				t.Fatalf("FlushUpTo(30): %v", err)
			}
		}
	}

	// 1. Incremental unwind crossing sealed journal extent boundaries (45 -> 15)
	//    with RequireIncremental: true!
	if err := bc.RestartSyncFromHeightWithOptions(15, genesis, fz, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("incremental RestartSyncFromHeightWithOptions(15): %v", err)
	}
	if bc.CurrentBlock().Number() != 15 {
		t.Fatalf("head after incremental rewind = %d, want 15", bc.CurrentBlock().Number())
	}
	if bc.HeadStateRoot() != wantRoot[15] {
		t.Fatalf("HeadStateRoot after incremental rewind = %x, want %x", bc.HeadStateRoot(), wantRoot[15])
	}
	verifyRes, err := domains.VerifyMuHashCommitment(bc.db)
	if err != nil {
		t.Fatalf("VerifyMuHashCommitment after incremental rewind: %v", err)
	}
	if verifyRes.ComputedRoot != wantRoot[15] || verifyRes.StoredHeadRoot != wantRoot[15] || verifyRes.StoredLatestRoot != wantRoot[15] {
		t.Fatalf("MuHash verification mismatch: computed=%x head=%x latest=%x want=%x", verifyRes.ComputedRoot, verifyRes.StoredHeadRoot, verifyRes.StoredLatestRoot, wantRoot[15])
	}
	if bal, err := backend.GetBalanceAt(recipient, 15); err != nil || bal != wantBal[15] {
		t.Fatalf("GetBalanceAt(15) after incremental rewind = (%d, %v), want %d", bal, err, wantBal[15])
	}
	if bal, err := backend.GetBalanceAt(recipient, 7); err != nil || bal != wantBal[7] {
		t.Fatalf("GetBalanceAt(7) after incremental rewind = (%d, %v), want %d", bal, err, wantBal[7])
	}

	// Verify ArchiveJournal bounds were truncated cleanly to 15.
	sv, relSV := journal.PinStateView(100)
	sf, st, sok := sv.Bounds()
	relSV()
	if !sok || sf != 1 || st != 15 {
		t.Fatalf("ArchiveJournal StateView bounds after rewind(15) = [%d,%d] ok=%v, want [1,15] true", sf, st, sok)
	}
	ctv, relCT := journal.PinCallTraceView(100)
	cf, ct, cok := ctv.Bounds()
	relCT()
	if !cok || cf != 1 || ct != 15 {
		t.Fatalf("ArchiveJournal CallTraceView bounds after rewind(15) = [%d,%d] ok=%v, want [1,15] true", cf, ct, cok)
	}

	// Verify UnfrozenTxIndex kept 1..15 and dropped 16..45.
	if !bc.HasTransaction(txHashByBlock[1]) || !bc.HasTransaction(txHashByBlock[15]) {
		t.Fatal("UnfrozenTxIndex lost transactions <= 15 after incremental rewind")
	}
	if bc.HasTransaction(txHashByBlock[16]) || bc.HasTransaction(txHashByBlock[45]) {
		t.Fatal("UnfrozenTxIndex retained orphaned transactions > 15 after incremental rewind")
	}

	// Verify continuing to insert blocks 16..20 after rewind works seamlessly!
	curBal = wantBal[15]
	for num := uint64(16); num <= 20; num++ {
		insertBlock(num, int64(num*100))
	}
	if bc.HeadStateRoot() != wantRoot[20] {
		t.Fatalf("HeadStateRoot after re-inserting 16..20 = %x, want %x", bc.HeadStateRoot(), wantRoot[20])
	}
	assertZeroLegacyHistoryOrHotTxKeys(t, kv)

	// 2. Force full reset+replay path by resetting journal before RestartSyncFromHeight(10):
	//    verifies Journal.Reset() + genesis rebuild + replay 1..10 works cleanly!
	if err := journal.Reset(); err != nil {
		t.Fatalf("journal.Reset: %v", err)
	}
	if err := bc.RestartSyncFromHeight(10, genesis, fz, nil); err != nil {
		t.Fatalf("full reset+replay RestartSyncFromHeight(10): %v", err)
	}
	if bc.CurrentBlock().Number() != 10 {
		t.Fatalf("head after full reset+replay = %d, want 10", bc.CurrentBlock().Number())
	}
	if bc.HeadStateRoot() != wantRoot[10] {
		t.Fatalf("HeadStateRoot after full reset+replay = %x, want %x", bc.HeadStateRoot(), wantRoot[10])
	}
	verifyRes2, err := domains.VerifyMuHashCommitment(bc.db)
	if err != nil {
		t.Fatalf("VerifyMuHashCommitment after full reset+replay: %v", err)
	}
	if verifyRes2.ComputedRoot != wantRoot[10] {
		t.Fatalf("MuHash after full reset+replay = %x, want %x", verifyRes2.ComputedRoot, wantRoot[10])
	}
	sv2, relSV2 := journal.PinStateView(100)
	sf2, st2, sok2 := sv2.Bounds()
	relSV2()
	if !sok2 || sf2 != 1 || st2 != 10 {
		t.Fatalf("ArchiveJournal StateView bounds after full reset+replay(10) = [%d,%d] ok=%v, want [1,10] true", sf2, st2, sok2)
	}
	assertZeroLegacyHistoryOrHotTxKeys(t, kv)
}

// TestArchiveJournalWire_UnfrozenTxIndexAtomicReplacementAndMonotonicGen verifies
// audit #40 Defect 1: concurrent lookupPendingTransaction / txIndexGeneration
// across resetRuntimeStateLocked replacement is race-free under -race and
// txIndexGeneration() stays strictly monotonic (never regresses to 0).
func TestArchiveJournalWire_UnfrozenTxIndexAtomicReplacementAndMonotonicGen(t *testing.T) {
	witnesses := []tcommon.Address{testInsertAddr(40)}
	recipient := testInsertAddr(2)
	kv, fz, journal, _, cfg, sdb, _ := makeArchiveJournalTestFixture(t, witnesses)

	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer func() { _ = bc.Close() }()
	backend := NewTronBackend(bc, nil)

	var lastTxHash tcommon.Hash
	for num := uint64(1); num <= 10; num++ {
		parent := bc.CurrentBlock()
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: witnesses[0].Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       100,
		})
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      int64(num * 3000),
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnesses[0].Bytes(),
				},
			},
			Transactions: []*corepb.Transaction{
				makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000)),
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", num, err)
		}
		lastTxHash = blk.Transactions()[0].Hash()
	}

	stop := make(chan struct{})
	errCh := make(chan error, 8)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var prevGen uint64
			for {
				select {
				case <-stop:
					return
				default:
				}
				gen := bc.txIndexGeneration()
				if gen < prevGen {
					select {
					case errCh <- fmt.Errorf("txIndexGeneration regressed: %d < %d", gen, prevGen):
					default:
					}
					return
				}
				prevGen = gen
				_, _, _, _, err := backend.lookupPendingTransaction(lastTxHash)
				if err != nil {
					select {
					case errCh <- fmt.Errorf("concurrent lookupPendingTransaction: %w", err):
					default:
					}
					return
				}
				_ = bc.UnfrozenTxIndex()
			}
		}()
	}

	head := bc.CurrentBlock()
	headRoot := bc.HeadStateRoot()
	for iter := 0; iter < 12; iter++ {
		// Advance frozen coverage above ancientCov (0) so resetRuntimeStateLocked
		// takes the atomic replacement branch (ancientCov < FrozenCoverage).
		beforeGen := bc.txIndexGeneration()
		bc.OnEpochFrozen(8, 0)
		bc.chainmu.Lock()
		resetErr := bc.resetRuntimeStateLocked(head, headRoot)
		bc.chainmu.Unlock()
		if resetErr != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("resetRuntimeStateLocked iter %d: %v", iter, resetErr)
		}
		afterGen := bc.txIndexGeneration()
		if afterGen <= beforeGen {
			close(stop)
			wg.Wait()
			t.Fatalf("txIndexGeneration did not strictly advance across replacement iter %d: before=%d after=%d", iter, beforeGen, afterGen)
		}
		if !bc.HasTransaction(lastTxHash) {
			close(stop)
			wg.Wait()
			t.Fatalf("tx %x missing after atomic replacement iter %d", lastTxHash, iter)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("concurrent reader failure: %v", err)
	default:
	}
}

type mockRewindColdReader struct {
	txRanges  map[uint64]*rawdb.StateTxRange
	coveredTo uint64
	hasCov    bool
}

func (m *mockRewindColdReader) StateTxRangeForBlockContext(_ context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	tr, ok := m.txRanges[blockNum]
	if !ok {
		return nil, false, nil
	}
	cp := *tr
	return &cp, true, nil
}

func (m *mockRewindColdReader) CoveredStateDomainChangeTxRange(fromTxNum, toTxNum uint64) (uint64, bool, error) {
	if !m.hasCov || fromTxNum > m.coveredTo {
		return 0, false, nil
	}
	cov := m.coveredTo
	if toTxNum < cov {
		cov = toTxNum
	}
	return cov, true, nil
}

func (m *mockRewindColdReader) IterateStateDomainChanges(uint64, uint64, func(*rawdb.StateDomainChange) (bool, error)) error {
	return nil
}

// TestArchiveJournalWire_HasCoverageEmptyPrefixAndColdRewindBeforeCleanupDelete
// verifies audit #40 Defect 3:
//
//	(a) chainBlockHistorySource.hasCoverage never returns a false positive when
//	    fromBlock is an empty block (BeginTxNum == 0) while remEnd has EndTxNum > 0
//	    and lacks cold coverage;
//	(b) incrementalUnwindTo rewinds cold snapshots strictly BEFORE deleting
//	    StateCommitmentUnwindCleanup (closing the crash window).
func TestArchiveJournalWire_HasCoverageEmptyPrefixAndColdRewindBeforeCleanupDelete(t *testing.T) {
	// (a) hasCoverage empty-prefix regression:
	// Block 1 is empty (BeginTxNum=0, EndTxNum=0), block 2 has [1,3], block 3 has [4,6].
	cold := &mockRewindColdReader{
		txRanges: map[uint64]*rawdb.StateTxRange{
			1: {BlockNum: 1, BeginTxNum: 0, EndTxNum: 0},
			2: {BlockNum: 2, BeginTxNum: 1, EndTxNum: 3},
			3: {BlockNum: 3, BeginTxNum: 4, EndTxNum: 6},
		},
		coveredTo: 3, // ONLY covers up to tx 3, NOT tx 6!
		hasCov:    true,
	}
	src := &chainBlockHistorySource{snapMgr: cold}
	if src.hasCoverage(1, 3) {
		t.Fatal("hasCoverage(1, 3) returned true despite cold coverage 3 < lastTr.EndTxNum 6 with empty block 1")
	}
	// When cold has zero coverage at all, must return false.
	cold.hasCov = false
	if src.hasCoverage(1, 3) {
		t.Fatal("hasCoverage(1, 3) returned true with zero cold coverage")
	}
	// When cold covers through tx 6, must return true.
	cold.hasCov = true
	cold.coveredTo = 6
	if !src.hasCoverage(1, 3) {
		t.Fatal("hasCoverage(1, 3) returned false when cold coverage >= 6")
	}
	// When all blocks are empty (lastTr.EndTxNum == 0), must return true.
	if !src.hasCoverage(1, 1) {
		t.Fatal("hasCoverage(1, 1) returned false for all-empty range")
	}

	// (b) Cold manifest rewind runs strictly BEFORE DeleteStateCommitmentUnwindCleanup:
	witnesses := []tcommon.Address{testInsertAddr(41)}
	recipient := testInsertAddr(2)
	kv, fz, journal, genesis, cfg, sdb, _ := makeArchiveJournalTestFixture(t, witnesses)

	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer func() { _ = bc.Close() }()

	// Attach a real snapshots.Manager whose manifest holds a cold StateDomainChange
	// segment pair [txNum 6..25] (> target block 5's EndTxNum).
	snapDir := t.TempDir()
	baseManifest := snapshots.NewManifest(6, 25, []snapshots.SegmentRef{
		{
			Dataset:   snapshots.SegmentDatasetStateDomainChange,
			Kind:      snapshots.SegmentHistory,
			FromTxNum: 6,
			ToTxNum:   25,
			Size:      1,
			Checksum:  "sha256:" + strings.Repeat("a", 64),
			Path:      "history/state-domain-change-6-25.seg",
		},
		{
			Dataset:     snapshots.SegmentDatasetStateDomainChange,
			Kind:        snapshots.SegmentAccessor,
			SelfIndexed: true,
			FromTxNum:   6,
			ToTxNum:     25,
			Size:        1,
			Checksum:    "sha256:" + strings.Repeat("e", 64),
			Path:        "history/state-domain-change-6-25.kv",
		},
	})
	if err := snapshots.PublishManifest(snapDir, baseManifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	snapMgr, err := snapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer func() { _ = snapMgr.Close() }()
	bc.SetStateCodeColdHistory(snapMgr)

	for num := uint64(1); num <= 12; num++ {
		parent := bc.CurrentBlock()
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: witnesses[0].Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       100,
		})
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      int64(num * 3000),
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnesses[0].Bytes(),
				},
			},
			Transactions: []*corepb.Transaction{
				makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000)),
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", num, err)
		}
	}

	// Verify cleanup marker is STILL present before TruncateTo / cold rewind,
	// AND that cold manifest rewind succeeds BEFORE cleanup marker is cleared.
	var sawCleanupMarker bool
	bc.unwindCleanupTestHook = func() error {
		pending, err := rawdb.StateCommitmentUnwindCleanupPending(bc.db)
		if err != nil {
			return err
		}
		sawCleanupMarker = pending
		return nil
	}
	if err := bc.RestartSyncFromHeightWithOptions(5, genesis, fz, nil, RestartSyncOptions{RequireIncremental: true}); err != nil {
		t.Fatalf("incremental rewind to 5: %v", err)
	}
	if !sawCleanupMarker {
		t.Fatal("expected StateCommitmentUnwindCleanupPending=true during unwind cleanup phase")
	}
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(bc.db); err != nil || pending {
		t.Fatalf("expected cleanup marker cleared after rewind, pending=%v err=%v", pending, err)
	}
	// Verify cold manifest on disk was rewound so stale segments > height 5 are gone.
	rewoundManifest, err := snapshots.LoadProductionManifestReadOnly(snapDir)
	if err != nil {
		t.Fatalf("LoadProductionManifestReadOnly: %v", err)
	}
	if len(rewoundManifest.Segments) != 0 {
		t.Fatalf("expected stale cold segment > height 5 rewound from manifest, got %+v", rewoundManifest.Segments)
	}

	// (c) Fault injection: if cold manifest rewind FAILS during incrementalUnwindTo
	//     (simulated by making snapDir read-only inside unwindCleanupTestHook),
	//     StateCommitmentUnwindCleanupPending MUST remain true (fail-closed!).
	if err := snapshots.PublishManifest(snapDir, snapshots.NewManifest(4, 12, []snapshots.SegmentRef{
		{
			Dataset:   snapshots.SegmentDatasetStateDomainChange,
			Kind:      snapshots.SegmentHistory,
			FromTxNum: 4,
			ToTxNum:   12,
			Size:      1,
			Checksum:  "sha256:" + strings.Repeat("c", 64),
			Path:      "history/state-domain-change-4-12.seg",
		},
		{
			Dataset:     snapshots.SegmentDatasetStateDomainChange,
			Kind:        snapshots.SegmentAccessor,
			SelfIndexed: true,
			FromTxNum:   4,
			ToTxNum:     12,
			Size:        1,
			Checksum:    "sha256:" + strings.Repeat("d", 64),
			Path:        "history/state-domain-change-4-12.kv",
		},
	})); err != nil {
		t.Fatalf("PublishManifest fault case: %v", err)
	}
	snapMgr2, err := snapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatalf("OpenManager fault case: %v", err)
	}
	defer func() { _ = snapMgr2.Close() }()
	bc.SetStateCodeColdHistory(snapMgr2)
	bc.unwindCleanupTestHook = func() error {
		return os.Chmod(snapDir, 0o555)
	}
	t.Cleanup(func() { _ = os.Chmod(snapDir, 0o755) })
	failErr := bc.RestartSyncFromHeightWithOptions(2, genesis, fz, nil, RestartSyncOptions{RequireIncremental: true})
	_ = os.Chmod(snapDir, 0o755)
	if failErr == nil || !strings.Contains(failErr.Error(), "rewind cold snapshots") {
		t.Fatalf("expected cold snapshot rewind failure, got: %v", failErr)
	}
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(bc.db); err != nil || !pending {
		t.Fatalf("expected StateCommitmentUnwindCleanupPending=true when cold rewind fails, pending=%v err=%v", pending, err)
	}
}

// TestArchiveJournalWire_SigPrewarmHonorsEnableDupPrecheckFalse verifies
// audit #40 Defect 4: startSignaturePrewarmWithModeAndDupPrecheck skips
// dup-precheck slots when enableDupPrecheck == false even with UnfrozenTxIndex.
func TestArchiveJournalWire_SigPrewarmHonorsEnableDupPrecheckFalse(t *testing.T) {
	witnesses := []tcommon.Address{testInsertAddr(42)}
	recipient := testInsertAddr(2)
	kv, fz, journal, _, cfg, sdb, _ := makeArchiveJournalTestFixture(t, witnesses)

	bc, err := NewBlockChainWithConfig(kv, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer func() { _ = bc.Close() }()

	// Build a batch with >= ParallelSigVerifyMinTxs transactions.
	parent := bc.CurrentBlock()
	nTxs := max(ParallelSigVerifyMinTxs, 4)
	txs := make([]*corepb.Transaction, 0, nTxs)
	for i := 0; i < nTxs; i++ {
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: witnesses[0].Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       int64(i + 1),
		})
		txs = append(txs, makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, 60000+int64(i)))
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3000,
				ParentHash:     parent.Hash().Bytes(),
				WitnessAddress: witnesses[0].Bytes(),
			},
		},
		Transactions: txs,
	})

	runOff := bc.startSignaturePrewarmWithModeAndDupPrecheck([]*types.Block{blk}, false, false)
	if runOff != nil {
		runOff.Wait()
		if len(runOff.txDupBlocks) != 0 {
			t.Fatalf("enableDupPrecheck=false populated %d txDupBlocks with UnfrozenTxIndex, want 0", len(runOff.txDupBlocks))
		}
	}

	runOn := bc.startSignaturePrewarmWithModeAndDupPrecheck([]*types.Block{blk}, false, true)
	if runOn == nil {
		t.Fatal("expected non-nil SignaturePrewarmRun for enableDupPrecheck=true")
	}
	runOn.Wait()
	if len(runOn.txDupBlocks) != 1 {
		t.Fatalf("enableDupPrecheck=true txDupBlocks = %d, want 1", len(runOn.txDupBlocks))
	}
	if runOn.txDupGen != bc.txIndexGeneration() {
		t.Fatalf("prewarm txDupGen = %d, want bc.txIndexGeneration() = %d", runOn.txDupGen, bc.txIndexGeneration())
	}
}

// TestArchiveJournalWire_NonMVCCPinOrderAndIncrementalHydrationSealing verifies
// audit #40 Defects 2 & 5:
//   - Non-MVCC memorydb backend with ArchiveJournal + snapshots.Manager + asyncCommit
//     pins HotHistory before ColdManifest even across WaitForCommitSettled head advance;
//   - hydrateUnfrozenTxIndexIntoLocked seals 4,096-block slabs incrementally up to
//     solidified so startup never keeps all unfrozen blocks in active pointer maps.
func TestArchiveJournalWire_NonMVCCPinOrderAndIncrementalHydrationSealing(t *testing.T) {
	// Part A: Non-MVCC memorydb backend + ArchiveJournal + snapshots.Manager + asyncCommit.
	mem := ethrawdb.NewMemoryDatabase()
	fz, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer func() { _ = fz.Close() }()

	journal, err := archivejournal.OpenMemory(archivejournal.Config{
		StateEnabled:      true,
		CallTracesEnabled: true,
	})
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	defer func() { _ = journal.Close() }()

	witness := testInsertAddr(43)
	recipient := testInsertAddr(2)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	cfg.HistoryMode = params.HistoryModeArchive
	cfg.CallTracesEnabled = true
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 99_000_000_000_000_000},
			{Address: recipient, Balance: 5_000_000},
		},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 1000, URL: "sr1"}},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1,
		},
	}
	if _, _, err := SetupGenesisBlock(mem, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabase(mem)
	bc, err := NewBlockChainWithConfig(mem, sdb, cfg, BlockChainConfig{
		Ancient:        rawdb.NewFreezerReader(fz),
		ArchiveJournal: journal,
	})
	if err != nil {
		t.Fatalf("NewBlockChainWithConfig: %v", err)
	}
	defer func() { _ = bc.Close() }()
	bc.SetAsyncCommit(true)

	snapDir := t.TempDir()
	if err := snapshots.PublishManifest(snapDir, snapshots.NewManifest(0, 0, nil)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	snapMgr, err := snapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer func() { _ = snapMgr.Close() }()
	backend := NewTronBackend(bc, nil)
	backend.SetStateColdHistory(snapMgr)

	wantBal := int64(5_000_000)
	for num := uint64(1); num <= 12; num++ {
		parent := bc.CurrentBlock()
		trAny, _ := anypb.New(&contractpb.TransferContract{
			OwnerAddress: witness.Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       100,
		})
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(num),
					Timestamp:      int64(num * 3000),
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
				},
			},
			Transactions: []*corepb.Transaction{
				makeRawContractTx(t, corepb.Transaction_Contract_TransferContract, trAny, int64(num*3000+60000)),
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", num, err)
		}
		wantBal += 100
		if num == 6 {
			bc.WaitForCommitSettled()
			if err := bc.buffer.FlushUpTo(4, bc.db); err != nil {
				t.Fatalf("FlushUpTo(4): %v", err)
			}
		}
	}
	// Read historical balance across non-MVCC path (memorydb) while async commit
	// may still be settling, verifying zero visibility gap across journal + buffer!
	if bal, err := backend.GetBalanceAt(recipient, 2); err != nil || bal != 5_000_200 {
		t.Fatalf("non-MVCC GetBalanceAt(2) = (%d, %v), want 5000200", bal, err)
	}
	if bal, err := backend.GetBalanceAt(recipient, 12); err != nil || bal != wantBal {
		t.Fatalf("non-MVCC GetBalanceAt(12) = (%d, %v), want %d", bal, err, wantBal)
	}

	// Part B: Incremental 4,096-block slab sealing during hydrateUnfrozenTxIndexIntoLocked.
	// Populate 4,110 minimal canonical blocks directly into a memory ChainDB and hydrate
	// with solid = 4,100: blocks 1..4095 must be sealed into a pointer-free slab while
	// only 4096..4110 remain in active!
	hydDB := ethrawdb.NewMemoryDatabase()
	const totalHydBlocks = unfrozenSubEpochBlocks + 14 // 4110
	var sampleEarlyTx, sampleTailTx tcommon.Hash
	var lastBlk *types.Block
	for n := uint64(0); n <= totalHydBlocks; n++ {
		var txs []*corepb.Transaction
		if n > 0 && (n == 100 || n == totalHydBlocks) {
			txs = append(txs, makeUnfrozenTestTx(n).Proto())
		}
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: int64(n)},
			},
			Transactions: txs,
		})
		if err := rawdb.WriteBlock(hydDB, blk); err != nil {
			t.Fatalf("WriteBlock(%d): %v", n, err)
		}
		if n == 100 {
			sampleEarlyTx = blk.Transactions()[0].Hash()
		}
		if n == totalHydBlocks {
			sampleTailTx = blk.Transactions()[0].Hash()
			lastBlk = blk
		}
	}
	hydBC := &BlockChain{
		db:      hydDB,
		chaindb: rawdb.NewChainDB(hydDB, rawdb.NoopAncient{}),
	}
	hydBC.currentBlock.Store(lastBlk)
	hydIdx := NewUnfrozenTxIndex(0)
	if err := hydBC.hydrateUnfrozenTxIndexIntoLocked(hydIdx, totalHydBlocks-5); err != nil {
		t.Fatalf("hydrateUnfrozenTxIndexIntoLocked: %v", err)
	}
	hydIdx.mu.RLock()
	sealedCount := len(hydIdx.sealed)
	activeBlocks := len(hydIdx.active.byBlock)
	hydIdx.mu.RUnlock()
	if sealedCount == 0 {
		t.Fatalf("expected >= 1 sealed 4,096-block slab after hydration, got 0")
	}
	if activeBlocks > 20 {
		t.Fatalf("expected bounded active tail <= 20 blocks after incremental hydration sealing, got %d", activeBlocks)
	}
	if cands := hydIdx.LookupCandidates(sampleEarlyTx, 0, totalHydBlocks, nil); len(cands) != 1 || cands[0].BlockNum != 100 {
		t.Fatalf("hydrated sealed slab missed block 100 tx: %+v", cands)
	}
	if cands := hydIdx.LookupCandidates(sampleTailTx, 0, totalHydBlocks, nil); len(cands) != 1 || cands[0].BlockNum != totalHydBlocks {
		t.Fatalf("hydrated active tail missed block %d tx: %+v", totalHydBlocks, cands)
	}
}
