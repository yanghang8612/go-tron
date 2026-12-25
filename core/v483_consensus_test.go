package core

import (
	"errors"
	"math/big"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestV483_ValidateTxAccountCreateType(t *testing.T) {
	makeAcctCreate := func(typ corepb.AccountType) *types.Transaction {
		c := &contractpb.AccountCreateContract{
			OwnerAddress:   testProcessorAddr(1).Bytes(),
			AccountAddress: testProcessorAddr(2).Bytes(),
			Type:           typ,
		}
		anyP, err := anypb.New(c)
		if err != nil {
			t.Fatal(err)
		}
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_AccountCreateContract,
					Parameter: anyP,
				}},
			},
		})
	}

	if err := ValidateTxAccountCreateType(makeAcctCreate(corepb.AccountType_Normal)); err != nil {
		t.Fatalf("Normal AccountCreate rejected: %v", err)
	}
	for _, badType := range []corepb.AccountType{corepb.AccountType_AssetIssue, corepb.AccountType_Contract} {
		if err := ValidateTxAccountCreateType(makeAcctCreate(badType)); !errors.Is(err, ErrAccountCreateNonNormalType) {
			t.Fatalf("AccountCreate(%v) err = %v, want ErrAccountCreateNonNormalType", badType, err)
		}
	}
}

func TestV483_Proposal100StrictTxValidationAndMemoIsolation(t *testing.T) {
	priv, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	owner := crypto.PubkeyToAddress(&priv.PublicKey)

	makeTransfer := func() *types.Transaction {
		tc := &contractpb.TransferContract{
			OwnerAddress: owner.Bytes(),
			ToAddress:    testProcessorAddr(9).Bytes(),
			Amount:       100,
		}
		anyP, _ := anypb.New(tc)
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: anyP,
				}},
			},
		})
	}

	// 1. Legacy signature > 68 bytes (trailing padding): accepted pre-100, rejected post-100,
	// and legacy memo must NOT poison strict validation on the same *types.Transaction!
	tx := makeTransfer()
	sig, err := ethcrypto.Sign(tx.Hash().Bytes(), priv)
	if err != nil {
		t.Fatal(err)
	}
	paddedSig := append(append([]byte(nil), sig...), 0x01, 0x02, 0x03, 0x04) // 69 bytes
	tx.Proto().Signature = [][]byte{paddedSig}

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	statedb, err := state.New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 1_000_000)

	dpLegacy := state.NewDynamicProperties()
	if err := ValidateTxEnvelope(tx, statedb, true, dpLegacy); err != nil {
		t.Fatalf("pre-100 69-byte sig rejected: %v", err)
	}
	dpStrict := state.NewDynamicProperties()
	dpStrict.Set("allow_strict_ecdsa_validation", 1)
	if err := ValidateTxEnvelope(tx, statedb, true, dpStrict); err == nil {
		t.Fatal("post-100 69-byte sig accepted (memo poisoning or missing length check)")
	}

	// 2. 68-byte signature (max allowed under Proposal 100) succeeds.
	tx68 := makeTransfer()
	sig68, err := ethcrypto.Sign(tx68.Hash().Bytes(), priv)
	if err != nil {
		t.Fatal(err)
	}
	tx68.Proto().Signature = [][]byte{append(append([]byte(nil), sig68...), 0xaa, 0xbb, 0xcc)} // 68 bytes
	if err := ValidateTxEnvelope(tx68, statedb, true, dpStrict); err != nil {
		t.Fatalf("post-100 68-byte sig rejected: %v", err)
	}

	// 3. Point-at-infinity signature: accepted pre-100 for ghost owner, rejected post-100,
	// AND evicted by BuildBlock when Proposal 100 is active.
	ghostHash := ethcrypto.Keccak256(nil)
	var ghostAddr tcommon.Address
	ghostAddr[0] = tcommon.AddressPrefixMainnet
	copy(ghostAddr[1:], ghostHash[12:])

	txInf := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: func() *anypb.Any {
					a, _ := anypb.New(&contractpb.TransferContract{
						OwnerAddress: ghostAddr.Bytes(),
						ToAddress:    testProcessorAddr(9).Bytes(),
						Amount:       10,
					})
					return a
				}(),
			}},
		},
	})
	curve := ethcrypto.S256()
	infSig := make([]byte, 65)
	curve.Params().Gx.FillBytes(infSig[0:32])
	new(big.Int).Mod(new(big.Int).SetBytes(txInf.Hash().Bytes()), curve.Params().N).FillBytes(infSig[32:64])
	if curve.Params().Gy.Bit(0) == 1 {
		infSig[64] = 1
	}
	txInf.Proto().Signature = [][]byte{infSig}

	statedb.CreateAccount(ghostAddr, corepb.AccountType_Normal)
	statedb.AddBalance(ghostAddr, 1_000_000)
	if err := ValidateTxEnvelope(txInf, statedb, true, dpLegacy); err != nil {
		t.Fatalf("pre-100 infinity sig rejected: %v", err)
	}
	if err := ValidateTxEnvelope(txInf, statedb, true, dpStrict); err == nil {
		t.Fatal("post-100 infinity sig accepted")
	}

	// Verify BuildBlock refuses to pack and reports txInf in FailedTxIDs once
	// Proposal 100 is persisted in dynamic properties.
	disk2 := ethrawdb.NewMemoryDatabase()
	sdb2 := state.NewDatabase(disk2)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: ghostAddr, Balance: 10_000_000},
		},
		DynamicProperties: map[string]int64{
			"allow_strict_ecdsa_validation": 1,
		},
	}
	if _, _, err := SetupGenesisBlock(disk2, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(disk2, sdb2, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}

	pool := txpool.New()
	if err := pool.Add(txInf); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}
	res, err := BuildBlock(bc, pool, testProcessorAddr(0xFF), 3000)
	if err != nil {
		t.Fatalf("BuildBlock: %v", err)
	}
	if len(res.Block.Transactions()) != 0 {
		t.Fatalf("BuildBlock packed legacy-only infinity tx under Proposal 100")
	}
	if len(res.FailedTxIDs) != 1 || res.FailedTxIDs[0] != txInf.Hash() {
		t.Fatalf("BuildBlock FailedTxIDs = %v, want [%x]", res.FailedTxIDs, txInf.Hash())
	}
}

func TestV483_ValidateTxCloseExchange(t *testing.T) {
	dp := state.NewDynamicProperties()
	allTypes := []corepb.Transaction_Contract_ContractType{
		corepb.Transaction_Contract_ExchangeCreateContract,
		corepb.Transaction_Contract_ExchangeInjectContract,
		corepb.Transaction_Contract_ExchangeTransactionContract,
		corepb.Transaction_Contract_ExchangeWithdrawContract,
	}
	for _, ct := range allTypes {
		if err := ValidateTxCloseExchange(ct, dp); err != nil {
			t.Fatalf("close_exchange=0 rejected %v: %v", ct, err)
		}
	}

	dp.Set("close_exchange", 1)
	for _, ct := range allTypes[:3] {
		if err := ValidateTxCloseExchange(ct, dp); err == nil {
			t.Fatalf("close_exchange=1 accepted %v", ct)
		}
	}
	if err := ValidateTxCloseExchange(corepb.Transaction_Contract_ExchangeWithdrawContract, dp); err != nil {
		t.Fatalf("close_exchange=1 rejected ExchangeWithdraw: %v", err)
	}

	dp.Set("close_exchange", 2)
	for _, ct := range allTypes {
		if err := ValidateTxCloseExchange(ct, dp); err == nil {
			t.Fatalf("close_exchange=2 accepted %v", ct)
		}
	}
}

func TestV483_NewBlockChainWiresEnergyLimitForkBlockNum(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	forkBlock := int64(50)
	cfg := &params.ChainConfig{
		ChainID:                params.MainnetChainConfig.ChainID,
		P2PVersion:             params.MainnetChainConfig.P2PVersion,
		BlockNumForEnergyLimit: &forkBlock,
	}
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 1_700_000_000_000,
		Accounts: []params.GenesisAccount{
			{Address: testCoreAddr(1), Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: testCoreAddr(10), VoteCount: 1000, URL: "http://w1"},
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	// Both bc.fc and bc.stateForkController must honor BlockNumForEnergyLimit=50
	// (v5 ENERGY_LIMIT height gate, never falling back to bitmap quorum).
	const blockTs = int64(1_700_000_003_000)
	const maintInterval = int64(21_600_000)
	if bc.fc.PassAtBlock(forks.VersionEnergyLimit, 49, blockTs, maintInterval) {
		t.Fatal("bc.fc passed ENERGY_LIMIT at block 49 (< 50)")
	}
	if !bc.fc.PassAtBlock(forks.VersionEnergyLimit, 50, blockTs, maintInterval) {
		t.Fatal("bc.fc did not pass ENERGY_LIMIT at block 50 (>= 50)")
	}
	st, err := bc.openState(bc.HeadStateRoot())
	if err != nil {
		t.Fatal(err)
	}
	sfc := bc.forkControllerForState(st)
	if sfc.PassAtBlock(forks.VersionEnergyLimit, 49, blockTs, maintInterval) {
		t.Fatal("stateForkController passed ENERGY_LIMIT at block 49 (< 50)")
	}
	if !sfc.PassAtBlock(forks.VersionEnergyLimit, 50, blockTs, maintInterval) {
		t.Fatal("stateForkController did not pass ENERGY_LIMIT at block 50 (>= 50)")
	}
}
