package core

import (
	"crypto/ecdsa"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestIntegrationGlue_PriorityFenceAndPersistentSidecarsOnBlockChain(t *testing.T) {
	maintenance.GlobalPriorityFence().Reset()
	t.Cleanup(func() {
		maintenance.GlobalPriorityFence().Reset()
	})

	// 1. Default startup: .cidx is ON by default, .sflt is OFF by default.
	t.Run("default_cidx_on_sflt_off", func(t *testing.T) {
		dbDir := t.TempDir()
		disk, err := rawdb.NewPebbleDB(dbDir, 16, 16)
		if err != nil {
			t.Fatalf("NewPebbleDB: %v", err)
		}
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts: []params.GenesisAccount{
				{Address: testInsertAddr(1), Balance: 99_000_000_000_000_000},
			},
			DynamicProperties: map[string]int64{},
		}
		_, genesisHash, err := SetupGenesisBlock(disk, genesis)
		if err != nil {
			_ = disk.Close()
			t.Fatalf("SetupGenesisBlock: %v", err)
		}
		sdb := state.NewDatabase(rawdb.WrapKeyValueStore(disk))
		bc, err := NewBlockChain(disk, sdb, params.MainnetChainConfig)
		if err != nil {
			_ = disk.Close()
			t.Fatalf("NewBlockChain: %v", err)
		}

		if rawdb.CodeSizeIndexFor(bc.DB()) == nil {
			t.Fatal("expected CodeSizeIndex wired by default on persistent Pebble BlockChain")
		}
		if tracker := rawdb.StorageFilterTrackerFor(bc.DB()); tracker != nil {
			t.Fatalf("expected .sflt StorageFilterTracker OFF by default, got %+v", tracker)
		}

		var observedActive atomic.Int64
		bc.AddBlockHook(func(_ *types.Block) {
			if maintenance.GlobalPriorityFence().ActiveCount() > 0 {
				observedActive.Add(1)
			}
		})

		makeTransferBlock := func(num int64, parent []byte) *types.Block {
			tc := &contractpb.TransferContract{
				OwnerAddress: testInsertAddr(1).Bytes(),
				ToAddress:    testInsertAddr(2).Bytes(),
				Amount:       1_000_000 + num,
			}
			param, _ := anypb.New(tc)
			txPB := &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Expiration: 600_000,
					Contract: []*corepb.Transaction_Contract{{
						Type:      corepb.Transaction_Contract_TransferContract,
						Parameter: param,
					}},
				},
			}
			return types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:     num,
						Timestamp:  num * 3000,
						ParentHash: parent,
					},
				},
				Transactions: []*corepb.Transaction{txPB},
			})
		}

		b1 := makeTransferBlock(1, genesisHash[:])
		if err := bc.InsertBlock(b1); err != nil {
			t.Fatalf("InsertBlock(1): %v", err)
		}
		b1Hash := b1.Hash()
		b2 := makeTransferBlock(2, b1Hash[:])
		if err := bc.InsertBlocks([]*types.Block{b2}); err != nil {
			t.Fatalf("InsertBlocks(2): %v", err)
		}
		b2Hash := b2.Hash()
		b3 := makeTransferBlock(3, b2Hash[:])
		sess := bc.BeginInsertSession()
		if err := sess.Insert([]*types.Block{b3}); err != nil {
			_ = sess.Finish()
			t.Fatalf("InsertSession.Insert(3): %v", err)
		}
		if err := sess.Finish(); err != nil {
			t.Fatalf("InsertSession.Finish: %v", err)
		}

		if got := observedActive.Load(); got != 3 {
			t.Fatalf("GlobalPriorityFence active during %d/3 foreground block insertions, want 3", got)
		}
		if got := maintenance.GlobalPriorityFence().ActiveCount(); got != 0 {
			t.Fatalf("GlobalPriorityFence leaked activeCount=%d after inserts returned", got)
		}

		code := []byte{0x60, 0x2a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
		codeHash := tcommon.Keccak256(code)
		cidx := rawdb.CodeSizeIndexFor(bc.DB())
		if err := rawdb.WriteStateCode(bc.DB(), codeHash, code); err != nil {
			t.Fatalf("WriteStateCode: %v", err)
		}
		if sz, ok := cidx.Lookup(codeHash); !ok || sz != uint32(len(code)) {
			t.Fatalf("live .cidx Lookup = (%d, %v), want (%d, true)", sz, ok, len(code))
		}

		if err := bc.Close(); err != nil {
			_ = disk.Close()
			t.Fatalf("bc.Close: %v", err)
		}
		if err := disk.Close(); err != nil {
			t.Fatalf("disk.Close: %v", err)
		}

		if _, err := os.Stat(filepath.Join(dbDir, rawdb.CodeSizeSidecarFilename)); err != nil {
			t.Fatalf("expected persisted %s after bc.Close: %v", rawdb.CodeSizeSidecarFilename, err)
		}
		if _, err := os.Stat(filepath.Join(dbDir, rawdb.StorageFilterSidecarFilename)); !os.IsNotExist(err) {
			t.Fatalf("expected no %s written when .sflt is disabled by default, got err=%v", rawdb.StorageFilterSidecarFilename, err)
		}
	})

	// 2. Explicit opt-in + P0-1 regression: compare BuildBlock (nested blockbuffer
	// over bc.buffer) against canonical InsertBlock on brand-new unsolidified
	// storage slots for BOTH 32-byte V0 legacy keys and 48-byte Proposal-102 keys!
	for _, tc := range []struct {
		name        string
		proposal102 bool
	}{
		{"v0_32byte_legacy_unsolidified_slot", false},
		{"proposal102_48byte_optimized_unsolidified_slot", true},
	} {
		t.Run("opt_in_sflt_producer_vs_canonical_"+tc.name, func(t *testing.T) {
			t.Setenv(rawdb.EnableStorageFilterEnvVar, "1")
			dbDir := t.TempDir()
			disk, err := rawdb.NewPebbleDB(dbDir, 16, 16)
			if err != nil {
				t.Fatalf("NewPebbleDB: %v", err)
			}
			defer func() { _ = disk.Close() }()

			senderKey, err := ethcrypto.HexToECDSA("1111111111111111111111111111111111111111111111111111111111111111")
			if err != nil {
				t.Fatal(err)
			}
			witnessKey, err := ethcrypto.HexToECDSA("2222222222222222222222222222222222222222222222222222222222222222")
			if err != nil {
				t.Fatal(err)
			}
			senderAddr := crypto.PubkeyToAddress(&senderKey.PublicKey)
			witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
			otherWitness := testInsertAddr(0x55)

			dp := map[string]int64{
				"allow_creation_of_contracts":    1,
				"allow_tvm_transfer_trc10":       1,
				"allow_tvm_constantinople":       1,
				"allow_tvm_solidity059":          1,
				"allow_tvm_compatible_evm":       1,
				"allow_multi_sign":               1,
				"allow_adaptive_energy":          0,
				"next_maintenance_time":          1<<62 - 1,
			}
			if tc.proposal102 {
				dp["allow_optimize_tvm_storage_key"] = 1
			}
			// Two witnesses so LatestSolidifiedBlockNum stays at 0 (keeping block 1
			// and block 2 in unsolidified bc.buffer layers, never flushed to Pebble!).
			genesis := &params.Genesis{
				Config:    params.MainnetChainConfig,
				Timestamp: 0,
				Accounts: []params.GenesisAccount{
					{Address: senderAddr, Balance: 99_000_000_000_000_000},
					{Address: witnessAddr, Balance: 10_000_000_000_000},
				},
				Witnesses: []params.GenesisWitness{
					{Address: witnessAddr, VoteCount: 100, URL: "sr1"},
					{Address: otherWitness, VoteCount: 99, URL: "sr2"},
				},
				DynamicProperties: dp,
			}
			if _, _, err := SetupGenesisBlock(disk, genesis); err != nil {
				t.Fatalf("SetupGenesisBlock: %v", err)
			}
			sdb := state.NewDatabase(rawdb.WrapKeyValueStore(disk))
			bc, err := NewBlockChain(disk, sdb, params.MainnetChainConfig)
			if err != nil {
				t.Fatalf("NewBlockChain: %v", err)
			}
			defer func() { _ = bc.Close() }()

			tracker := rawdb.StorageFilterTrackerFor(bc.DB())
			if tracker == nil || !tracker.IsSafeForNegativeReads() {
				t.Fatalf("expected opt-in .sflt active on bc.DB(), got %+v", tracker)
			}

			// Runtime bytecode:
			//   calldata[0..31] == 0: SSTORE(slot=7, 0xcafe); STOP
			//   calldata[0..31] != 0: v := SLOAD(slot=7); SSTORE(slot=7, ADD(v, 1)); MSTORE(0, v); RETURN(0, 32)
			// If SLOAD(slot=7) falsely returns 0 on BuildBlock's nested buffer,
			// SSTORE charges 20,000 zero->nonzero energy instead of 5,000 modify energy,
			// returns 0 instead of 0xcafe, and writes 1 instead of 0xcaff!
			runtimeCode := []byte{
				byte(vm.PUSH1), 0x00, byte(vm.CALLDATALOAD), // 0..2
				byte(vm.PUSH1), 0x0d, byte(vm.JUMPI), // 3..5
				// Branch 0 (init slot 7 = 0xcafe):
				byte(vm.PUSH2), 0xca, 0xfe, // 6..8
				byte(vm.PUSH1), 0x07, // 9..10
				byte(vm.SSTORE), // 11
				byte(vm.STOP), // 12
				// offset 0x0d (13):
				byte(vm.JUMPDEST),
				byte(vm.PUSH1), 0x07, byte(vm.SLOAD),
				byte(vm.DUP1),
				byte(vm.PUSH1), 0x01, byte(vm.ADD),
				byte(vm.PUSH1), 0x07, byte(vm.SSTORE),
				byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
				byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
			}
			initCode := []byte{
				byte(vm.PUSH1), byte(len(runtimeCode)),
				byte(vm.PUSH1), 0x0c,
				byte(vm.PUSH1), 0x00,
				byte(vm.CODECOPY),
				byte(vm.PUSH1), byte(len(runtimeCode)),
				byte(vm.PUSH1), 0x00,
				byte(vm.RETURN),
			}
			initCode = append(initCode, runtimeCode...)

			signTx := func(key *ecdsa.PrivateKey, refBlock *types.Block, contractType corepb.Transaction_Contract_ContractType, msg *anypb.Any, feeLimit, exp int64) *types.Transaction {
				refNum := refBlock.Number()
				refHash := refBlock.Hash()
				tx := types.NewTransactionFromPB(&corepb.Transaction{
					RawData: &corepb.TransactionRaw{
						RefBlockBytes: []byte{byte(refNum >> 8), byte(refNum)},
						RefBlockHash:  refHash[8:16],
						Expiration:    exp,
						FeeLimit:      feeLimit,
						Contract: []*corepb.Transaction_Contract{{
							Type:      contractType,
							Parameter: msg,
						}},
					},
				})
				sig, err := crypto.Sign(tx.Hash().Bytes(), key)
				if err != nil {
					t.Fatalf("sign tx: %v", err)
				}
				tx.Proto().Signature = [][]byte{sig}
				return types.NewTransactionFromPB(tx.Proto())
			}

			produceAndInsert := func(tx *types.Transaction, ts int64) *types.Block {
				p := txpool.New()
				if err := p.Add(tx); err != nil {
					t.Fatalf("pool.Add: %v", err)
				}
				res, err := BuildBlock(bc, p, witnessAddr, ts)
				if err != nil {
					t.Fatalf("BuildBlock(ts=%d): %v", ts, err)
				}
				if len(res.Block.Transactions()) != 1 {
					t.Fatalf("BuildBlock(ts=%d) packed %d txs, want 1 (failed=%v)", ts, len(res.Block.Transactions()), res.FailedTxIDs)
				}
				if err := bc.InsertBlock(res.Block); err != nil {
					t.Fatalf("InsertBlock(ts=%d): %v", ts, err)
				}
				return res.Block
			}

			// Block 1: Deploy contract (and enroll contract in .sflt BEFORE slot 7 exists!).
			deployAny, _ := anypb.New(&contractpb.CreateSmartContract{
				OwnerAddress: senderAddr.Bytes(),
				NewContract: &contractpb.SmartContract{
					OriginAddress:              senderAddr.Bytes(),
					Bytecode:                   initCode,
					ConsumeUserResourcePercent: 100,
				},
			})
			deployTx := signTx(senderKey, bc.CurrentBlock(), corepb.Transaction_Contract_CreateSmartContract, deployAny, 1_000_000_000, 600_000)
			_ = produceAndInsert(deployTx, 3000)

			deployInfo := rawdb.ReadTransactionInfo(bc.ChainDB(), deployTx.Hash().Bytes())
			if deployInfo == nil || len(deployInfo.GetContractAddress()) != tcommon.AddressLength {
				t.Fatalf("missing deployed contract address in receipt: %+v", deployInfo)
			}
			var contractAddr tcommon.Address
			copy(contractAddr[:], deployInfo.GetContractAddress())

			// Explicitly enroll contract into .sflt while slot 7 is NOT in Pebble!
			if _, err := tracker.EnrollContract(bc.DB(), contractAddr, 0); err != nil {
				t.Fatalf("EnrollContract: %v", err)
			}

			// Block 2 (still UNSOLIDIFIED in bc.buffer, NOT flushed to Pebble!):
			// Trigger branch 0 -> writes slot 7 = 0xcafe in bc.buffer!
			initSlotAny, _ := anypb.New(&contractpb.TriggerSmartContract{
				OwnerAddress:    senderAddr.Bytes(),
				ContractAddress: contractAddr.Bytes(),
				Data:            make([]byte, 32),
			})
			initSlotTx := signTx(senderKey, bc.CurrentBlock(), corepb.Transaction_Contract_TriggerSmartContract, initSlotAny, 1_000_000_000, 600_000)
			_ = produceAndInsert(initSlotTx, 6000)
			if solid := bc.DynProps().LatestSolidifiedBlockNum(); solid != 0 {
				t.Fatalf("expected LatestSolidifiedBlockNum == 0 so slot 7 remains unsolidified in bc.buffer, got %d", solid)
			}

			// Double-check directly on nested blockbuffer.New(bc.buffer) too.
			headState, err := state.New(bc.HeadStateRoot(), sdb)
			if err != nil {
				t.Fatalf("state.New(head): %v", err)
			}
			headState.SetAccountKVIndexStore(bc.buffer)
			contractMeta := headState.GetContract(contractAddr)
			nested := blockbuffer.New(bc.buffer)
			nested.BeginBlock(tcommon.Hash{}, 0)
			var logicalKey []byte
			if tc.proposal102 {
				logicalKey = state.OptimizedStorageRowKey(contractAddr, tcommon.Hash{31: 0x07}, contractMeta)
			} else {
				leg := state.LegacyStorageRowKey(contractAddr, tcommon.Hash{31: 0x07}, contractMeta)
				logicalKey = leg[:]
			}
			if rawdb.DefinitelyAbsentSolidifiedContractStorage(nested, nil, contractAddr, 0, logicalKey) {
				t.Fatalf("nested blockbuffer falsely reported unsolidified slot 7 absent (%s)", tc.name)
			}

			// Block 3: Assemble via BuildBlock (which constructs buildBuf := blockbuffer.New(bc.buffer))
			// AND then execute canonically via InsertBlock(builtBlock)!
			callData := make([]byte, 32)
			callData[31] = 1 // Branch 1: SLOAD(7) -> SSTORE(7, v+1) -> RETURN(v)
			readModAny, _ := anypb.New(&contractpb.TriggerSmartContract{
				OwnerAddress:    senderAddr.Bytes(),
				ContractAddress: contractAddr.Bytes(),
				Data:            callData,
			})
			readModTx := signTx(senderKey, bc.CurrentBlock(), corepb.Transaction_Contract_TriggerSmartContract, readModAny, 1_000_000_000, 600_000)
			_ = produceAndInsert(readModTx, 9000)
			info3 := rawdb.ReadTransactionInfo(bc.ChainDB(), readModTx.Hash().Bytes())
			if info3 == nil || len(info3.GetContractResult()) == 0 {
				t.Fatalf("missing block 3 receipt result: %+v", info3)
			}
			gotRet := tcommon.BytesToHash(info3.GetContractResult()[0])
			wantRet := tcommon.Hash{30: 0xca, 31: 0xfe}
			if gotRet != wantRet {
				t.Fatalf("SLOAD return value = %s, want %s (nested buffer saw stale zero!)", gotRet.Hex(), wantRet.Hex())
			}
		})
	}
}
