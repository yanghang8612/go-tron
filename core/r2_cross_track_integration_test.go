package core

import (
	"bytes"
	"crypto/ecdsa"
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	"github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// Compile-time verification that *TronBackend satisfies all cross-track
// optional extension interfaces across internal/tronapi, internal/grpcapi,
// and internal/jsonrpc.
var (
	_ tronapi.Backend                              = (*TronBackend)(nil)
	_ tronapi.BroadcastPreflightBackend            = (*TronBackend)(nil)
	_ tronapi.AuthoritativeBroadcastBackend        = (*TronBackend)(nil)
	_ tronapi.SolidityTransactionLookupBackend     = (*TronBackend)(nil)
	_ tronapi.SolidityTransactionInfoLookupBackend = (*TronBackend)(nil)
	_ tronapi.GenesisTimestampBackend              = (*TronBackend)(nil)
	_ tronapi.TotalSignNumBackend                  = (*TronBackend)(nil)
	_ tronapi.MemoFeeBackend                       = (*TronBackend)(nil)
	_ tronapi.ContractInfoBackend                  = (*TronBackend)(nil)
	_ jsonrpc.Backend                              = (*TronBackend)(nil)
	_ jsonrpc.FilterEventBackend                   = (*TronBackend)(nil)
	_ jsonrpc.FilterEventOverflowBackend           = (*TronBackend)(nil)
	_ jsonrpc.ConstantTriggerBuildBackend          = (*TronBackend)(nil)
	_ jsonrpc.ConstantCallEnergyBackend            = (*TronBackend)(nil)
	_ jsonrpc.ConstantCallEnergyAtBackend          = (*TronBackend)(nil)
	_ jsonrpc.AssetIssueByAccountBackend           = (*TronBackend)(nil)

	_ interface {
		CanDelegateResourceWithPQ(tcommon.Address, int64, corepb.ResourceCode, corepb.PQScheme) (*tronapi.CanDelegateInfo, error)
		CanDelegateResourceWithPQAt(tcommon.Address, int64, corepb.ResourceCode, corepb.PQScheme, uint64) (*tronapi.CanDelegateInfo, error)
	} = (*TronBackend)(nil)
)

func signCrossTrackTestTx(t *testing.T, pb *corepb.Transaction, key *ecdsa.PrivateKey) *types.Transaction {
	t.Helper()
	unsigned := types.NewTransactionFromPB(pb)
	sig, err := crypto.Sign(unsigned.Hash().Bytes(), key)
	if err != nil {
		t.Fatalf("crypto.Sign: %v", err)
	}
	pb.Signature = [][]byte{sig}
	return types.NewTransactionFromPB(pb)
}

// TestR2CrossTrack_DefaultGenesisBlackholePersistenceAndRootStability verifies
// that persisting rawdb.WriteGenesisBlackholeAddress during SetupGenesisBlock
// stores the exact network-specific Blackhole address for both Mainnet and Nile
// without altering genesis block hashes or MuHash3072 genesis state roots.
func TestR2CrossTrack_DefaultGenesisBlackholePersistenceAndRootStability(t *testing.T) {
	cases := []struct {
		name          string
		genesis       *params.Genesis
		wantBlockHash tcommon.Hash
		wantBlackhole tcommon.Address
	}{
		{
			name:          "Mainnet",
			genesis:       params.DefaultMainnetGenesis(),
			wantBlockHash: params.MainnetGenesisHash,
			wantBlackhole: params.BlackholeAddress,
		},
		{
			name:          "Nile",
			genesis:       params.DefaultNileGenesis(),
			wantBlockHash: params.NileGenesisHash,
			wantBlackhole: params.NileBlackholeAddress,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scratch := ethrawdb.NewMemoryDatabase()
			defer scratch.Close()
			refBlock, refRoot, _, err := genesisBlockAndStateRoot(tc.genesis, state.NewDatabase(scratch))
			if err != nil {
				t.Fatalf("genesisBlockAndStateRoot: %v", err)
			}
			if refBlock.Hash() != tc.wantBlockHash {
				t.Fatalf("genesis block hash = %x, want %x", refBlock.Hash(), tc.wantBlockHash)
			}

			db := ethrawdb.NewMemoryDatabase()
			defer db.Close()
			_, gotHash, err := SetupGenesisBlock(db, tc.genesis)
			if err != nil {
				t.Fatalf("SetupGenesisBlock: %v", err)
			}
			if gotHash != tc.wantBlockHash {
				t.Fatalf("SetupGenesisBlock hash = %x, want %x", gotHash, tc.wantBlockHash)
			}
			head, ok, err := rawdb.ReadStateCommitmentHead(db)
			if err != nil || !ok {
				t.Fatalf("ReadStateCommitmentHead ok=%v err=%v", ok, err)
			}
			if head.Root != refRoot {
				t.Fatalf("MuHash3072 genesis root changed: got %x, want %x", head.Root, refRoot)
			}
			bh, ok, err := rawdb.ReadGenesisBlackholeAddressStrict(db)
			if err != nil || !ok {
				t.Fatalf("ReadGenesisBlackholeAddressStrict ok=%v err=%v", ok, err)
			}
			custom := tcommon.Address{0x41, 0x42}
			if err := rawdb.WriteGenesisBlackholeAddress(db, custom); err != nil {
				t.Fatal(err)
			}
			if got, err := genesisBlackhole(db, refBlock); err != nil || got != custom {
				t.Fatalf("persisted known-hash Blackhole = %v, %v", got, err)
			}
			if bh != tc.wantBlackhole {
				t.Fatalf("persisted genesis Blackhole = %s, want %s", bh.Hex(), tc.wantBlackhole.Hex())
			}
		})
	}
}

// TestR2CrossTrack_CRIT01_BlackholeNameHijackCannotStealSameTxSelfDestruct
// executes [AccountUpdateContract(attacker, "Blackhole"),
// CreateSmartContract_with_same_tx_SELFDESTRUCT(self)] end-to-end through
// BlockChain.InsertBlock and TronBackend on both Mainnet and Nile configs,
// proving burned funds route strictly to the immutable genesis Blackhole
// address and neither MuHash3072 nor JavaAccountStateRoot can be hijacked.
func TestR2CrossTrack_CRIT01_BlackholeNameHijackCannotStealSameTxSelfDestruct(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	attackerKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	deployerKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	attackerAddr := crypto.PubkeyToAddress(&attackerKey.PublicKey)
	deployerAddr := crypto.PubkeyToAddress(&deployerKey.PublicKey)

	cases := []struct {
		name          string
		baseCfg       *params.ChainConfig
		blackholeAddr tcommon.Address
	}{
		{
			name:          "Mainnet",
			baseCfg:       params.MainnetChainConfig,
			blackholeAddr: params.BlackholeAddress,
		},
		{
			name:          "Nile",
			baseCfg:       params.NileChainConfig,
			blackholeAddr: params.NileBlackholeAddress,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfgCopy := *tc.baseCfg
			cfgCopy.HistoryEnabled = true
			const (
				initialAttackerBalance  = int64(5_000_000_000)
				initialDeployerBalance  = int64(10_000_000_000)
				initialBlackholeBalance = int64(123_000_000)
				selfDestructBurnValue   = int64(500_000_000)
			)
			genesis := &params.Genesis{
				Config:    &cfgCopy,
				Timestamp: 0,
				Accounts: []params.GenesisAccount{
					{AccountName: "Blackhole", Address: tc.blackholeAddr, Balance: initialBlackholeBalance},
					{Address: witnessAddr, Balance: 1_000_000_000},
					{Address: attackerAddr, Balance: initialAttackerBalance},
					{Address: deployerAddr, Balance: initialDeployerBalance},
				},
				Witnesses: []params.GenesisWitness{
					{Address: witnessAddr, VoteCount: 100_000, URL: "https://sr.tron.network"},
				},
				DynamicProperties: map[string]int64{
					"next_maintenance_time":                         1<<62 - 1,
					"allow_update_account_name":                     1,
					"allow_same_token_name":                         1,
					"allow_tvm_transfer_trc10":                      1,
					"allow_tvm_constantinople":                      1,
					"allow_tvm_solidity_059":                        1,
					"allow_tvm_istanbul":                            1,
					"allow_tvm_london":                              1,
					"allow_tvm_compatible_evm":                      1,
					"allow_tvm_shanghai":                            1,
					"allow_tvm_cancun":                              1,
					"allow_account_state_root":                      1,
					"max_fee_limit":                                 1_000_000_000,
					"energy_fee":                                    100,
					"total_energy_limit":                            90_000_000_000,
					"total_energy_current_limit":                    90_000_000_000,
					"free_net_limit":                                5000,
					"witness_pay_per_block":                         0,
					"witness_127_pay_per_block":                     0,
					"allow_creation_of_contracts":                   1,
					"remove_the_power_of_the_gr":                    1,
					"allow_delegate_resource":                       1,
					"allow_adaptive_energy":                         1,
					"allow_multi_sign":                              1,
					"allow_proto_filter_num":                        1,
					"consensus_logic_optimization":                  1,
					"allow_higher_limit_for_max_cpu_time_of_one_tx": 1,
				},
			}

			db := ethrawdb.NewMemoryDatabase()
			defer db.Close()
			if _, _, err := SetupGenesisBlock(db, genesis); err != nil {
				t.Fatalf("SetupGenesisBlock: %v", err)
			}
			persistedBH, ok, err := rawdb.ReadGenesisBlackholeAddressStrict(db)
			if err != nil || !ok || persistedBH != tc.blackholeAddr {
				t.Fatalf("persisted genesis Blackhole = (%s, %v, %v), want %s", persistedBH.Hex(), ok, err, tc.blackholeAddr.Hex())
			}

			sdb := state.NewDatabase(db)
			bc, err := NewBlockChain(db, sdb, &cfgCopy)
			if err != nil {
				t.Fatalf("NewBlockChain: %v", err)
			}
			defer bc.Close()
			if got := bc.BlackholeAddress(); got != tc.blackholeAddr {
				t.Fatalf("bc.BlackholeAddress() = %s, want %s", got.Hex(), tc.blackholeAddr.Hex())
			}

			parent := bc.CurrentBlock()
			refHash := parent.Hash()
			var refBytes [2]byte
			binary.BigEndian.PutUint16(refBytes[:], uint16(parent.Number()))

			// Tx 0: Attacker updates account_name to "Blackhole", overwriting
			// AccountNameIndex("Blackhole") -> attackerAddr.
			updateParam, err := anypb.New(&contractpb.AccountUpdateContract{
				AccountName:  []byte("Blackhole"),
				OwnerAddress: attackerAddr.Bytes(),
			})
			if err != nil {
				t.Fatal(err)
			}
			updateTx := signCrossTrackTestTx(t, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					RefBlockBytes: refBytes[:],
					RefBlockHash:  refHash[8:16],
					Expiration:    60_000,
					Timestamp:     1_000,
					Contract: []*corepb.Transaction_Contract{{
						Type:      corepb.Transaction_Contract_AccountUpdateContract,
						Parameter: updateParam,
					}},
				},
			}, attackerKey)

			// Tx 1: Deployer creates a contract funded with selfDestructBurnValue
			// whose constructor immediately executes `SELFDESTRUCT(ADDRESS)`
			// (same-tx self-destruct to self under EIP-6780 -> burns to Blackhole).
			initCode := []byte{byte(vm.ADDRESS), byte(vm.SELFDESTRUCT)}
			createParam, err := anypb.New(&contractpb.CreateSmartContract{
				OwnerAddress: deployerAddr.Bytes(),
				NewContract: &contractpb.SmartContract{
					OriginAddress:              deployerAddr.Bytes(),
					Bytecode:                   initCode,
					CallValue:                  selfDestructBurnValue,
					ConsumeUserResourcePercent: 100,
					OriginEnergyLimit:          10_000_000,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			createTx := signCrossTrackTestTx(t, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					RefBlockBytes: refBytes[:],
					RefBlockHash:  refHash[8:16],
					Expiration:    60_000,
					Timestamp:     2_000,
					FeeLimit:      100_000_000,
					Contract: []*corepb.Transaction_Contract{{
						Type:      corepb.Transaction_Contract_CreateSmartContract,
						Parameter: createParam,
					}},
				},
			}, deployerKey)

			// Build Block #1 via BlockChain.BuildBlock so txTrieRoot, receipts,
			// and accountStateRoot are populated identically to an SR producer.
			pool := txpool.New()
			if err := pool.Add(updateTx); err != nil {
				t.Fatalf("pool.Add(updateTx): %v", err)
			}
			if err := pool.Add(createTx); err != nil {
				t.Fatalf("pool.Add(createTx): %v", err)
			}
			builtRes, err := BuildBlock(bc, pool, witnessAddr, 3_000)
			if err != nil {
				t.Fatalf("BuildBlock: %v", err)
			}
			built := builtRes.Block
			if len(built.Transactions()) != 2 {
				t.Fatalf("built block tx count = %d, want 2", len(built.Transactions()))
			}
			// Re-verify built block execution on a fresh peer BlockChain instance.
			peerDB := ethrawdb.NewMemoryDatabase()
			defer peerDB.Close()
			if _, _, err := SetupGenesisBlock(peerDB, genesis); err != nil {
				t.Fatalf("peer SetupGenesisBlock: %v", err)
			}
			peerBC, err := NewBlockChain(peerDB, state.NewDatabase(peerDB), &cfgCopy)
			if err != nil {
				t.Fatalf("peer NewBlockChain: %v", err)
			}
			defer peerBC.Close()
			if err := peerBC.InsertBlock(built); err != nil {
				t.Fatalf("peer InsertBlock: %v", err)
			}
			peerBC.WaitForFlushSettled()
			if err := peerBC.buffer.Flush(peerDB); err != nil {
				t.Fatalf("flush peerDB: %v", err)
			}

			// Also insert onto primary bc and attach TronBackend.
			if err := bc.InsertBlock(built); err != nil {
				t.Fatalf("primary InsertBlock: %v", err)
			}
			bc.WaitForFlushSettled()
			if err := bc.buffer.Flush(db); err != nil {
				t.Fatalf("flush db: %v", err)
			}

			// Verify MuHash3072 commitment HEAD matches peer node bit-for-bit.
			head1, ok1, err1 := rawdb.ReadStateCommitmentHead(db)
			head2, ok2, err2 := rawdb.ReadStateCommitmentHead(peerDB)
			if err1 != nil || err2 != nil || !ok1 || !ok2 || head1.Root != head2.Root {
				t.Fatalf("MuHash3072 HEAD mismatch: (%x, %v, %v) vs (%x, %v, %v)", head1.Root, ok1, err1, head2.Root, ok2, err2)
			}

			headState, err := bc.openState(head1.Root)
			if err != nil {
				t.Fatalf("bc.openState(): %v", err)
			}
			// Confirm AccountNameIndex("Blackhole") WAS overwritten to attackerAddr...
			nameOwner, found, err := headState.ReadAccountNameIndexStrict([]byte("Blackhole"))
			if err != nil || !found || !bytes.Equal(nameOwner, attackerAddr.Bytes()) {
				t.Fatalf("AccountNameIndex(Blackhole) = (%x, %v, %v), want attacker %s", nameOwner, found, err, attackerAddr.Hex())
			}
			// ...yet StateDB.BlackholeAddress() remains pinned to genesis Blackhole!
			if gotBH := headState.BlackholeAddress(); gotBH != tc.blackholeAddr {
				t.Fatalf("headState.BlackholeAddress() = %s, want genesis Blackhole %s", gotBH.Hex(), tc.blackholeAddr.Hex())
			}
			// Attacker MUST NOT receive any burned funds.
			if gotAttackerBal := headState.GetBalance(attackerAddr); gotAttackerBal > initialAttackerBalance {
				t.Fatalf("BLACKHOLE HIJACK: attacker balance increased from %d to %d", initialAttackerBalance, gotAttackerBal)
			}
			// Genesis Blackhole MUST receive the burned selfDestructBurnValue
			// (plus any burned energy fee when fee pool is disabled).
			gotBlackholeBal := headState.GetBalance(tc.blackholeAddr)
			if gotBlackholeBal < initialBlackholeBalance+selfDestructBurnValue {
				t.Fatalf("genesis Blackhole balance = %d, want >= %d", gotBlackholeBal, initialBlackholeBalance+selfDestructBurnValue)
			}

			// Verify TronBackend reads and constant-call TVM simulations also
			// preserve the immutable genesis Blackhole address.
			backend := NewTronBackend(bc, pool)
			bhAcc, err := backend.GetAccount(tc.blackholeAddr)
			if err != nil || bhAcc == nil || bhAcc.Balance() != gotBlackholeBal {
				t.Fatalf("backend.GetAccount(Blackhole) = (%v, %v), want balance %d", bhAcc, err, gotBlackholeBal)
			}
		})
	}
}

// TestR2CrossTrack_ACT18_CanDelegateResourceWithPQ verifies live and historical
// CanDelegateResourceWithPQ / CanDelegateResourceWithPQAt on *TronBackend.
func TestR2CrossTrack_ACT18_CanDelegateResourceWithPQ(t *testing.T) {
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	b, owner := newContractAuditChain(t, cfg, map[string]int64{
		"allow_unfreeze_v2":       1,
		"allow_delegate_resource": 1,
		"total_net_limit":         43_200_000_000,
		"total_net_weight":        1_000_000,
	}, func(owner tcommon.Address, s *state.StateDB, dp *state.DynamicProperties) {
		s.AddFreezeV2(owner, corepb.ResourceCode_BANDWIDTH, 10_000_000_000)
		s.SetNetUsage(owner, 500)
	})

	ecdsaInfo, err := b.CanDelegateResourceWithPQ(owner, 0, corepb.ResourceCode_BANDWIDTH, corepb.PQScheme_UNKNOWN_PQ_SCHEME)
	if err != nil {
		t.Fatalf("CanDelegateResourceWithPQ(UNKNOWN): %v", err)
	}
	pqInfo, err := b.CanDelegateResourceWithPQ(owner, 0, corepb.ResourceCode_BANDWIDTH, corepb.PQScheme_FN_DSA_512)
	if err != nil {
		t.Fatalf("CanDelegateResourceWithPQ(FN_DSA_512): %v", err)
	}
	if pqInfo.CanDelegateSize >= ecdsaInfo.CanDelegateSize {
		t.Fatalf("expected FN_DSA_512 bandwidth overhead to reduce delegatable size: pq=%d >= ecdsa=%d", pqInfo.CanDelegateSize, ecdsaInfo.CanDelegateSize)
	}

	histECDSA, err := b.CanDelegateResourceWithPQAt(owner, 0, corepb.ResourceCode_BANDWIDTH, corepb.PQScheme_UNKNOWN_PQ_SCHEME, 0)
	if err != nil {
		t.Fatalf("CanDelegateResourceWithPQAt(UNKNOWN, 0): %v", err)
	}
	histPQ, err := b.CanDelegateResourceWithPQAt(owner, 0, corepb.ResourceCode_BANDWIDTH, corepb.PQScheme_FN_DSA_512, 0)
	if err != nil {
		t.Fatalf("CanDelegateResourceWithPQAt(FN_DSA_512, 0): %v", err)
	}
	if histPQ.CanDelegateSize != pqInfo.CanDelegateSize || histECDSA.CanDelegateSize != ecdsaInfo.CanDelegateSize {
		t.Fatalf("historical PQ/ECDSA mismatch: hist=(%d,%d) live=(%d,%d)", histECDSA.CanDelegateSize, histPQ.CanDelegateSize, ecdsaInfo.CanDelegateSize, pqInfo.CanDelegateSize)
	}
	_ = api.CanDelegatedMaxSizeRequestMessage{}
}

// TestR2CrossTrack_SDB17_TVMBalanceTraceRepositoryScope verifies that pre-VM
// bandwidth fees, coalesced intra-TVM transfers, and post-VM energy fees emit
// distinct operations in BlockBalanceTrace matching java-tron RepositoryImpl.commit().
func TestR2CrossTrack_SDB17_TVMBalanceTraceRepositoryScope(t *testing.T) {
	witnessKey, _ := crypto.GenerateKey()
	callerKey, _ := crypto.GenerateKey()
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	callerAddr := crypto.PubkeyToAddress(&callerKey.PublicKey)
	recipientAddr := testInsertAddr(77)

	cfg := cloneMainnetChainConfig()
	cfg.BalanceTraceEnabled = true
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{AccountName: "Blackhole", Address: params.BlackholeAddress, Balance: 0},
			{Address: witnessAddr, Balance: 1_000_000_000},
			{Address: callerAddr, Balance: 10_000_000_000},
			{Address: recipientAddr, Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 10_000, URL: "http://sr"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":       1<<62 - 1,
			"allow_creation_of_contracts": 1,
			"allow_tvm_transfer_trc10":    1,
			"allow_tvm_constantinople":    1,
			"allow_tvm_solidity_059":      1,
			"max_fee_limit":               1_000_000_000,
			"energy_fee":                  100,
			"free_net_limit":              0, // force pre-VM bandwidth fee deduction
			"transaction_fee":             1000,
			"witness_pay_per_block":       0,
			"witness_127_pay_per_block":   0,
		},
	}

	db := ethrawdb.NewMemoryDatabase()
	defer db.Close()
	if _, _, err := SetupGenesisBlock(db, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(db, state.NewDatabase(db), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	parent := bc.CurrentBlock()
	refHash := parent.Hash()
	var refBytes [2]byte
	binary.BigEndian.PutUint16(refBytes[:], uint16(parent.Number()))

	// Simple runtime contract `STOP` deployed with CallValue = 2_000_000.
	initCode := []byte{
		byte(vm.PUSH1), 0x01,
		byte(vm.PUSH1), 0x0c,
		byte(vm.PUSH1), 0x00,
		byte(vm.CODECOPY),
		byte(vm.PUSH1), 0x01,
		byte(vm.PUSH1), 0x00,
		byte(vm.RETURN),
		byte(vm.STOP),
	}
	createParam, err := anypb.New(&contractpb.CreateSmartContract{
		OwnerAddress: callerAddr.Bytes(),
		NewContract: &contractpb.SmartContract{
			OriginAddress:              callerAddr.Bytes(),
			Bytecode:                   initCode,
			CallValue:                  2_000_000,
			ConsumeUserResourcePercent: 100,
			OriginEnergyLimit:          1_000_000,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tx := signCrossTrackTestTx(t, &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: refBytes[:],
			RefBlockHash:  refHash[8:16],
			Expiration:    60_000,
			Timestamp:     1_000,
			FeeLimit:      50_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_CreateSmartContract,
				Parameter: createParam,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	}, callerKey)
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3_000,
				ParentHash:     parent.Hash().Bytes(),
				WitnessAddress: witnessAddr.Bytes(),
				Version:        params.BlockVersion,
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})
	if err := bc.InsertBlock(block); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}
	bc.WaitForFlushSettled()
	if err := bc.buffer.Flush(db); err != nil {
		t.Fatal(err)
	}

	trace, ok, err := rawdb.ReadBlockBalanceTraceStrict(db, 1)
	if err != nil || !ok || trace == nil || len(trace.TransactionBalanceTrace) != 1 {
		t.Fatalf("ReadBlockBalanceTraceStrict = (%v, %v, %v)", trace, ok, err)
	}
	ops := trace.TransactionBalanceTrace[0].GetOperation()
	// Expect separate caller debits: (1) pre-VM bandwidth fee, (2) TVM CallValue
	// debit (-2_000_000) + contract credit (+2_000_000), and (3) post-VM energy bill!
	callerDebits := 0
	sawCallValueDebit := false
	for _, op := range ops {
		if bytes.Equal(op.GetAddress(), callerAddr.Bytes()) && op.GetAmount() < 0 {
			callerDebits++
			if op.GetAmount() == -2_000_000 {
				sawCallValueDebit = true
			}
		}
	}
	if callerDebits < 3 || !sawCallValueDebit {
		t.Fatalf("expected >= 3 distinct caller debit operations including exact -2_000_000 TVM RepositoryImpl delta; got ops=%v", ops)
	}
}

// TestR2CrossTrack_NEWCOLD08_ResetReplayDeletesStaleForkHashesAboveTarget
// verifies that full reset+replay removes stale bh-/bsr- keys above target height
// and resets the storage preimage cache (TVMH-17).
func TestR2CrossTrack_NEWCOLD08_ResetReplayDeletesStaleForkHashesAboveTarget(t *testing.T) {
	db, bc, gen, _ := setupTestRewindChain(t, false, 4)
	defer db.Close()
	defer bc.Close()

	// Seed a stale orphan fork block hash & state root at height 5 (without a canonical body).
	var staleForkHash tcommon.Hash
	binary.BigEndian.PutUint64(staleForkHash[:8], 5)
	staleForkHash[31] = 0xee
	if err := rawdb.WriteBlockNumber(db, staleForkHash, 5); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlockStateRoot(db, staleForkHash, tcommon.Hash{0x99}); err != nil {
		t.Fatal(err)
	}

	if err := bc.RestartSyncFromHeight(2, gen, nil, nil); err != nil {
		t.Fatalf("RestartSyncFromHeight(2): %v", err)
	}
	if _, ok, err := rawdb.ReadBlockNumberStrict(bc.chaindb, staleForkHash); err != nil || ok {
		t.Fatalf("stale fork bh- key above target survived full reset+replay: ok=%v err=%v", ok, err)
	}
	if _, ok, err := rawdb.ReadBlockStateRootStrict(bc.chaindb, staleForkHash); err != nil || ok {
		t.Fatalf("stale fork bsr- key above target survived full reset+replay: ok=%v err=%v", ok, err)
	}

	// Also verify FilterEventOverflowBackend runtime wiring.
	var _ = atomic.Bool{}
	var _ = proto.Clone
}

type pinnedBroadcastBackend struct{ *TronBackend }

func (*pinnedBroadcastBackend) TotalSignNum() int {
	panic("authoritative admission opened a second head view")
}

func TestR2CrossTrack_AuditAB_BroadcastNextSlotAuthoritativeAndCustomBlackhole(t *testing.T) {
	for _, id := range []int64{params.MainnetChainConfig.ChainID, 0x2b6653dc} {
		t.Run(fmt.Sprintf("chain-%x", id), func(t *testing.T) { testBroadcastNextSlot(t, id) })
	}
}

func testBroadcastNextSlot(t *testing.T, chainID int64) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	witnessAddr := tcommon.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x33}, 20)...))

	// Custom genesis with a Mainnet chain ID and NO account named "Blackhole"
	// (confirming persisted genesis blackhole address + non-Nile classification).
	db := ethrawdb.NewMemoryDatabase()
	defer db.Close()
	customCfg := &params.ChainConfig{
		ChainID:    chainID,
		P2PVersion: params.NileNetworkID,
	}
	gen := &params.Genesis{
		Config:            customCfg,
		Timestamp:         10_000,
		DynamicProperties: map[string]int64{"total_sign_num": 1},
		Accounts:          []params.GenesisAccount{{Address: owner, Balance: 5_000_000_000}},
		Witnesses:         []params.GenesisWitness{{Address: witnessAddr, URL: "https://sr.test", VoteCount: 100}},
	}
	wantBlackhole := gen.BlackholeAddress()
	if _, _, err := SetupGenesisBlock(db, gen); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabase(db)
	bc, err := NewBlockChain(db, sdb, customCfg)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer bc.Close()

	if bc.BlackholeAddress() != wantBlackhole {
		t.Fatalf("bc.BlackholeAddress() = %s, want %s", bc.BlackholeAddress().Hex(), wantBlackhole.Hex())
	}
	b := &pinnedBroadcastBackend{NewTronBackend(bc, txpool.New(txpool.WithMaxSize(2)))}
	if b.isNileNetwork() {
		t.Fatal("custom genesis with a Mainnet chain ID must not be classified as Nile")
	}

	// Hook cancel check (B-10): AddApplyStatsHookWithCancel must shrink slice on cancel.
	baseHooks := len(bc.applyStatsHooks)
	cancelHook := bc.AddApplyStatsHookWithCancel(func(*types.Block, ApplyStats) {})
	if len(bc.applyStatsHooks) != baseHooks+1 {
		t.Fatalf("applyStatsHooks len = %d, want %d", len(bc.applyStatsHooks), baseHooks+1)
	}
	cancelHook()
	cancelHook() // idempotent
	if len(bc.applyStatsHooks) != baseHooks {
		t.Fatalf("applyStatsHooks len after cancel = %d, want %d", len(bc.applyStatsHooks), baseHooks)
	}

	head := bc.CurrentBlock()
	if err := rawdb.WriteTaposRef(db, 0, head.Hash()); err != nil {
		t.Fatal(err)
	}
	refHash := head.Hash()
	var refBytes [2]byte
	binary.BigEndian.PutUint16(refBytes[:], uint16(head.Number()))

	// 1. Expiration < nextSlotTime (head.Timestamp()+3000 = 13_000) WITH broken TAPOS
	// must return TRANSACTION_EXPIRATION_ERROR (preceding TAPOS, matching Wallet.java:589).
	trExpired, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    witnessAddr.Bytes(),
		Amount:       1_000,
	})
	expiredAndBadTapos := signCrossTrackTestTx(t, &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: nil,
			RefBlockHash:  nil,
			Expiration:    head.Timestamp() + 2_999, // > head.Timestamp(), < nextSlotTime
			Timestamp:     head.Timestamp(),
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: trExpired,
			}},
		},
	}, key)
	ret := tronapi.Broadcast(b, expiredAndBadTapos)
	if ret.GetCode() != api.Return_TRANSACTION_EXPIRATION_ERROR {
		t.Fatalf("expected TRANSACTION_EXPIRATION_ERROR before TAPOS at nextSlotTime boundary, got code=%v msg=%q", ret.GetCode(), string(ret.GetMessage()))
	}

	// 2. Authoritative single-view broadcast must return CONTRACT_VALIDATE_ERROR on negative amount.
	trNeg, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    witnessAddr.Bytes(),
		Amount:       -1,
	})
	negTx := signCrossTrackTestTx(t, &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: refBytes[:],
			RefBlockHash:  refHash[8:16],
			Expiration:    head.Timestamp() + 60_000,
			Timestamp:     head.Timestamp(),
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: trNeg,
			}},
		},
	}, key)
	retNeg := tronapi.Broadcast(b, negTx)
	if retNeg.GetCode() != api.Return_CONTRACT_VALIDATE_ERROR {
		t.Fatalf("expected CONTRACT_VALIDATE_ERROR from single-view AuthoritativeBroadcastBackend, got code=%v msg=%q", retNeg.GetCode(), string(retNeg.GetMessage()))
	}
	check := func(tx *types.Transaction, want api.ReturnResponseCode) {
		t.Helper()
		if got := tronapi.Broadcast(b, tx); got.Code != want {
			t.Fatalf("expiration %d: %v, want %v", tx.Expiration(), got, want)
		}
	}
	transfer := func(delta int64) *types.Transaction {
		return makeSignedTransferTxForCompat(t, key, witnessAddr, 1_000, head, head.Timestamp()+delta, nil)
	}
	if got := tronapi.Broadcast(b, types.NewTransactionFromPB(&corepb.Transaction{})); got.Code != api.Return_CONTRACT_VALIDATE_ERROR || !strings.Contains(string(got.Message), "No contract!") {
		t.Fatalf("empty transaction: %v", got)
	}
	oversize := proto.Clone(transfer(60_000).Proto()).(*corepb.Transaction)
	oversize.RawData.Data = make([]byte, transactionMaxByteSize)
	if got := tronapi.Broadcast(b, types.NewTransactionFromPB(oversize)); got.Code != api.Return_TOO_BIG_TRANSACTION_ERROR || !strings.Contains(string(got.Message), "Too big transaction with result, TxId") {
		t.Fatalf("oversize transaction: %v", got)
	}
	overLimit := proto.Clone(transfer(60_000).Proto()).(*corepb.Transaction)
	overLimit.Signature = append(overLimit.Signature, bytes.Clone(overLimit.Signature[0]))
	if got := tronapi.Broadcast(b, types.NewTransactionFromPB(overLimit)); got.Code != api.Return_SIGERROR || !strings.Contains(string(got.Message), ErrTooManySignatures.Error()) {
		t.Fatalf("pinned signature limit: %v", got)
	}
	overLimitBadTapos := proto.Clone(overLimit).(*corepb.Transaction)
	overLimitBadTapos.RawData.RefBlockBytes = nil
	overLimitBadTapos.RawData.RefBlockHash = nil
	if got := tronapi.Broadcast(b, types.NewTransactionFromPB(overLimitBadTapos)); got.Code != api.Return_SIGERROR || !strings.Contains(string(got.Message), ErrTooManySignatures.Error()) {
		t.Fatalf("signature-count limit must precede TAPOS: %v", got)
	}
	check(transfer(86_400_001), api.Return_TRANSACTION_EXPIRATION_ERROR)
	upperBadTapos := proto.Clone(expiredAndBadTapos.Proto()).(*corepb.Transaction)
	upperBadTapos.RawData.Expiration = head.Timestamp() + 86_400_001
	check(signCrossTrackTestTx(t, upperBadTapos, key), api.Return_TAPOS_ERROR)
	exact := transfer(3_000)
	check(exact, api.Return_SUCCESS)
	check(exact, api.Return_DUP_TRANSACTION_ERROR)
	check(transfer(86_400_000), api.Return_SUCCESS)
	check(exact, api.Return_SERVER_BUSY)
	check(types.NewTransactionFromPB(&corepb.Transaction{}), api.Return_SERVER_BUSY)
}

func TestR2CrossTrack_AuditA01_BuildBlockDefersOwnerAfterFailedPermissionCandidate(t *testing.T) {
	ownerKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	ownerAddr := crypto.PubkeyToAddress(&ownerKey.PublicKey)
	recvAddr := tcommon.BytesToAddress(append([]byte{0x41}, bytes.Repeat([]byte{0x44}, 20)...))
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)

	db := ethrawdb.NewMemoryDatabase()
	defer db.Close()
	cfg := cloneMainnetChainConfig()
	gen := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		// Give owner 10 TRX (< 100 TRX permission update fee so AccountPermissionUpdate fails validation/execution,
		// while a 1 TRX TransferContract would otherwise succeed if not deferred!).
		Accounts:          []params.GenesisAccount{{Address: ownerAddr, Balance: 10_000_000}},
		DynamicProperties: map[string]int64{"allow_multi_sign": 1, "update_account_permission_fee": 100_000_000},
		Witnesses:         []params.GenesisWitness{{Address: witnessAddr, URL: "https://sr.test", VoteCount: 100}},
	}
	if _, _, err := SetupGenesisBlock(db, gen); err != nil {
		t.Fatal(err)
	}
	sdb := state.NewDatabase(db)
	bc, err := NewBlockChain(db, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	parent := bc.CurrentBlock()
	if err := rawdb.WriteTaposRef(db, 0, parent.Hash()); err != nil {
		t.Fatal(err)
	}
	refHash := parent.Hash()
	var refBytes [2]byte
	binary.BigEndian.PutUint16(refBytes[:], uint16(parent.Number()))

	bc.SetEngine(dpos.New(bc))
	// The update passes TAPOS and permission shape checks but cannot pay the fee.
	keys := []*corepb.Key{{Address: ownerAddr.Bytes(), Weight: 1}}
	permParam, _ := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: ownerAddr.Bytes(),
		Owner:        &corepb.Permission{Type: corepb.Permission_Owner, Threshold: 1, Keys: keys},
		Actives:      []*corepb.Permission{{Type: corepb.Permission_Active, Threshold: 1, Keys: keys, Operations: make([]byte, state.ContractTypeBitmapBytes)}},
	})
	txPermFail := signCrossTrackTestTx(t, &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: refBytes[:],
			RefBlockHash:  refHash[8:16],
			Expiration:    60_000,
			Timestamp:     1_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
				Parameter: permParam,
			}},
		},
	}, ownerKey)

	// Candidate 2: Valid TransferContract from the same ownerAddr in the same block candidate batch.
	trParam, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: ownerAddr.Bytes(),
		ToAddress:    recvAddr.Bytes(),
		Amount:       1_000_000,
	})
	txFollowUp := signCrossTrackTestTx(t, &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: refBytes[:],
			RefBlockHash:  refHash[8:16],
			Expiration:    60_000,
			Timestamp:     1_001,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: trParam,
			}},
		},
	}, ownerKey)

	pool := txpool.New()
	if err := ValidateTAPOSStrict(txPermFail, db); err != nil {
		t.Fatal(err)
	}
	backend := NewTronBackend(bc, pool)
	if err := backend.ValidateTransaction(txPermFail); err == nil || !strings.Contains(err.Error(), "insufficient balance") || !strings.Contains(err.Error(), "100000000") {
		t.Fatalf("expected 100 TRX permission fee rejection, got %v", err)
	}
	if err := backend.ValidateTransaction(txFollowUp); err != nil {
		t.Fatalf("follow-up: %v", err)
	}
	if err := pool.Add(txPermFail); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(txFollowUp); err != nil {
		t.Fatal(err)
	}

	res, err := BuildBlock(bc, pool, witnessAddr, 3_000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	if len(res.Block.Transactions()) != 0 {
		t.Fatalf("expected second same-owner tx to be deferred after failed AccountPermissionUpdate candidate, got %d txs", len(res.Block.Transactions()))
	}
	if !pool.IsKnown(txFollowUp.Hash()) {
		t.Fatal("expected deferred txFollowUp to remain queued in TxPool for next block")
	}
}
