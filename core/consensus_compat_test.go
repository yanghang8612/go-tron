package core

import (
	"bytes"
	"crypto/ecdsa"
	"errors"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func makeSignedTransferTxForCompat(t *testing.T, fromKey *ecdsa.PrivateKey, to tcommon.Address, amount int64, refBlock *types.Block, expiration int64, data []byte) *types.Transaction {
	t.Helper()
	from := crypto.PubkeyToAddress(&fromKey.PublicKey)
	tc := &contractpb.TransferContract{
		OwnerAddress: from[:],
		ToAddress:    to[:],
		Amount:       amount,
	}
	param, err := anypb.New(tc)
	if err != nil {
		t.Fatalf("anypb.New TransferContract: %v", err)
	}
	refNum := refBlock.Number()
	refHash := refBlock.Hash()
	raw := &corepb.TransactionRaw{
		RefBlockBytes: []byte{byte(refNum >> 8), byte(refNum)},
		RefBlockHash:  refHash[8:16],
		Expiration:    expiration,
		Data:          data,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_TransferContract,
			Parameter: param,
		}},
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: raw})
	txHash := tx.Hash()
	sig, err := crypto.Sign(txHash[:], fromKey)
	if err != nil {
		t.Fatalf("sign tx: %v", err)
	}
	tx.Proto().Signature = [][]byte{sig}
	return types.NewTransactionFromPB(tx.Proto())
}

func makeSignedBlockForCompat(t *testing.T, num uint64, ts int64, parent *types.Block, witnessAddr tcommon.Address, signKey *ecdsa.PrivateKey, txs ...*types.Transaction) *types.Block {
	t.Helper()
	txProtos := make([]*corepb.Transaction, len(txs))
	for i, tx := range txs {
		txProtos[i] = tx.Proto()
	}
	merkleRoot, err := types.TransactionMerkleRoot(txProtos)
	if err != nil {
		t.Fatalf("merkle root: %v", err)
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         int64(num),
				Timestamp:      ts,
				ParentHash:     parent.Hash().Bytes(),
				WitnessAddress: witnessAddr.Bytes(),
				Version:        params.BlockVersion,
				TxTrieRoot:     merkleRoot.Bytes(),
			},
		},
		Transactions: txProtos,
	})
	if signKey != nil {
		if err := SignBlock(block, signKey); err != nil {
			t.Fatalf("SignBlock: %v", err)
		}
	}
	return block
}

func setupMultiSRCompatChain(t *testing.T, witnessCount int, asyncCommit bool, withEngine bool) (*BlockChain, []*ecdsa.PrivateKey, []tcommon.Address, *ecdsa.PrivateKey) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)

	keys := make([]*ecdsa.PrivateKey, witnessCount)
	addrs := make([]tcommon.Address, witnessCount)
	witnesses := make([]params.GenesisWitness, witnessCount)
	accounts := make([]params.GenesisAccount, 0, witnessCount+1)
	for i := 0; i < witnessCount; i++ {
		k, err := crypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = k
		addrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
		witnesses[i] = params.GenesisWitness{
			Address:   addrs[i],
			VoteCount: int64(10000 - i),
			URL:       "http://sr",
		}
		accounts = append(accounts, params.GenesisAccount{
			Address: addrs[i],
			Balance: 100_000_000_000,
		})
	}
	senderKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	senderAddr := crypto.PubkeyToAddress(&senderKey.PublicKey)
	accounts = append(accounts, params.GenesisAccount{
		Address: senderAddr,
		Balance: 100_000_000_000,
	})

	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  accounts,
		Witnesses: witnesses,
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	if asyncCommit {
		bc.SetAsyncCommit(true)
	}
	if withEngine {
		bc.SetEngine(dpos.New(bc))
	}
	t.Cleanup(func() { _ = bc.Close() })
	return bc, keys, addrs, senderKey
}

func scheduledKeyForSlot(t *testing.T, bc *BlockChain, keys []*ecdsa.PrivateKey, addrs []tcommon.Address, ts int64) (tcommon.Address, *ecdsa.PrivateKey) {
	t.Helper()
	active := bc.ActiveWitnesses()
	slot := dpos.AbsoluteSlot(ts, bc.GenesisTimestamp())
	idx := dpos.WitnessIndex(slot, len(active))
	sched := active[idx]
	for i, a := range addrs {
		if a == sched {
			return a, keys[i]
		}
	}
	t.Fatalf("scheduled witness %s not in test key set", sched)
	return tcommon.Address{}, nil
}

// P0-1: intra-block duplicate transaction rejection.
func TestConsensusCompat_RejectsDuplicateTxIntraBlock(t *testing.T) {
	bc, keys, addrs, senderKey := setupMultiSRCompatChain(t, 1, false, true)
	recipient := testInsertAddr(0x55)

	gen := bc.CurrentBlock()
	tx := makeSignedTransferTxForCompat(t, senderKey, recipient, 1_000_000, gen, 60_000, nil)
	ts := int64(params.BlockProducedInterval)
	wAddr, wKey := scheduledKeyForSlot(t, bc, keys, addrs, ts)
	dupBlock := makeSignedBlockForCompat(t, 1, ts, gen, wAddr, wKey, tx, tx)

	err := bc.InsertBlock(dupBlock)
	if !errors.Is(err, ErrDuplicateTransaction) {
		t.Fatalf("expected ErrDuplicateTransaction for intra-block duplicate tx, got %v", err)
	}
	if bc.CurrentBlock().Number() != 0 {
		t.Fatalf("chain head advanced after intra-block dup rejection: got %d", bc.CurrentBlock().Number())
	}
}

// P0-1: cross-block replay rejection (sync, asyncCommit, and ValidateTransaction).
func TestConsensusCompat_RejectsDuplicateTxCrossBlock(t *testing.T) {
	for _, asyncCommit := range []bool{false, true} {
		name := "sync"
		if asyncCommit {
			name = "asyncCommit"
		}
		t.Run(name, func(t *testing.T) {
			bc, keys, addrs, senderKey := setupMultiSRCompatChain(t, 1, asyncCommit, true)
			recipient := testInsertAddr(0x56)

			gen := bc.CurrentBlock()
			tx := makeSignedTransferTxForCompat(t, senderKey, recipient, 1_000_000, gen, 120_000, nil)
			ts1 := int64(params.BlockProducedInterval)
			w1, k1 := scheduledKeyForSlot(t, bc, keys, addrs, ts1)
			b1 := makeSignedBlockForCompat(t, 1, ts1, gen, w1, k1, tx)

			ts2 := 2 * int64(params.BlockProducedInterval)
			w2, k2 := scheduledKeyForSlot(t, bc, keys, addrs, ts2)
			b2Replay := makeSignedBlockForCompat(t, 2, ts2, b1, w2, k2, tx)

			if asyncCommit {
				// Insert b1 and b2Replay in a single InsertBlocks range so b2
				// runs while b1 may still be in flight in async commit.
				err := bc.InsertBlocks([]*types.Block{b1, b2Replay})
				if !errors.Is(err, ErrDuplicateTransaction) {
					t.Fatalf("expected ErrDuplicateTransaction in async range replay, got %v", err)
				}
				bc.WaitForCommitSettled()
			} else {
				if err := bc.InsertBlock(b1); err != nil {
					t.Fatalf("insert b1: %v", err)
				}
				if err := bc.ValidateTransaction(tx); !errors.Is(err, ErrDuplicateTransaction) {
					t.Fatalf("ValidateTransaction on committed tx: got %v, want ErrDuplicateTransaction", err)
				}
				if err := bc.InsertBlock(b2Replay); !errors.Is(err, ErrDuplicateTransaction) {
					t.Fatalf("insert b2 replay: got %v, want ErrDuplicateTransaction", err)
				}
			}
			if bc.CurrentBlock().Number() != 1 {
				t.Fatalf("head = %d, want 1", bc.CurrentBlock().Number())
			}
		})
	}
}

// P0-1: a transaction from an orphaned branch MUST be re-includable on the winning branch.
func TestConsensusCompat_ReorgedOutTxCanBeReIncluded(t *testing.T) {
	// Use 4 witnesses with only 1 producing so solidified stays 0 (fork from genesis allowed).
	bc, _, addrs, senderKey := setupMultiSRCompatChain(t, 4, false, false)
	w0 := addrs[0]
	recipient := testInsertAddr(0x57)

	gen := bc.CurrentBlock()
	tx := makeSignedTransferTxForCompat(t, senderKey, recipient, 2_000_000, gen, 120_000, nil)

	// Branch A: block 1A includes tx.
	b1A := makeSignedBlockForCompat(t, 1, 3000, gen, w0, nil, tx)
	if err := bc.InsertBlock(b1A); err != nil {
		t.Fatalf("insert b1A: %v", err)
	}
	if !bc.HasTransaction(tx.Hash()) {
		t.Fatal("expected tx to be present after 1A")
	}

	// Branch B: 1B (empty) -> 2B (re-includes the same tx!) -> overtakes 1A via switchFork.
	b1B := makeSignedBlockForCompat(t, 1, 6000, gen, w0, nil)
	b2B := makeSignedBlockForCompat(t, 2, 9000, b1B, w0, nil, tx)
	if err := bc.InsertBlock(b1B); err != nil {
		t.Fatalf("insert b1B: %v", err)
	}
	if err := bc.InsertBlock(b2B); err != nil {
		t.Fatalf("reorg onto 2B re-including orphaned tx failed: %v", err)
	}
	if bc.CurrentBlock().Hash() != b2B.Hash() {
		t.Fatalf("head = %x, want b2B %x", bc.CurrentBlock().Hash(), b2B.Hash())
	}
	st, err := bc.openCurrentState()
	if err != nil {
		t.Fatal(err)
	}
	if got := st.GetBalance(recipient); got != 2_000_000 {
		t.Fatalf("recipient balance = %d, want 2_000_000", got)
	}
}

// P0-2: reject fork whose common ancestor is below latest_solidified_block_num,
// while still allowing a valid fork whose LCA == latest_solidified_block_num.
func TestConsensusCompat_FinalityFenceRejectsForkBelowSolidified(t *testing.T) {
	// 4 witnesses: solidified = sorted[floor(4*0.3)] = sorted[1].
	// After blocks 1..4 produced by all 4 distinct witnesses:
	// latestBlockNums = [1, 2, 3, 4] -> solidified = 2.
	bc, keys, addrs, _ := setupMultiSRCompatChain(t, 4, false, true)

	chainA := make([]*types.Block, 5)
	chainA[0] = bc.CurrentBlock()
	for n := 1; n <= 4; n++ {
		ts := int64(n) * int64(params.BlockProducedInterval)
		wAddr, wKey := scheduledKeyForSlot(t, bc, keys, addrs, ts)
		b := makeSignedBlockForCompat(t, uint64(n), ts, chainA[n-1], wAddr, wKey)
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("insert A%d: %v", n, err)
		}
		chainA[n] = b
	}
	solid := bc.DynProps().LatestSolidifiedBlockNum()
	if solid < 2 {
		t.Fatalf("expected solidified >= 2 after 4-SR rotation, got %d", solid)
	}

	// Build a longer fork branching from block 1 (< solid=2): blocks 2'..5'.
	// Because KhaosDB's dynamic window tracks [solid..head] and switchFork
	// enforces LCA >= solid, this fork MUST be rejected and canonical head must
	// remain at A4.
	var prev = chainA[1]
	var rejected bool
	for n := 2; n <= 5; n++ {
		ts := int64(n+10) * int64(params.BlockProducedInterval)
		wAddr, wKey := scheduledKeyForSlot(t, bc, keys, addrs, ts)
		b := makeSignedBlockForCompat(t, uint64(n), ts, prev, wAddr, wKey)
		if err := bc.InsertBlock(b); err != nil {
			if errors.Is(err, ErrForkBelowSolidified) || errors.Is(err, ErrUnlinkedBlock) || errors.Is(err, ErrNonCommonBlock) {
				rejected = true
				break
			}
			t.Fatalf("unexpected error on below-solid fork block %d: %v", n, err)
		}
		prev = b
	}
	if !rejected {
		t.Fatal("expected fork branching below solidified block to be rejected")
	}
	if bc.CurrentBlock().Hash() != chainA[4].Hash() {
		t.Fatalf("canonical head mutated after rejected below-solid fork: got %d (%x), want 4 (%x)",
			bc.CurrentBlock().Number(), bc.CurrentBlock().Hash(), chainA[4].Hash())
	}

	// Verify a valid fork branching from block 2 (LCA == solidified == 2) SUCCEEDS.
	prev = chainA[2]
	for n := 3; n <= 5; n++ {
		ts := int64(n+20) * int64(params.BlockProducedInterval)
		wAddr, wKey := scheduledKeyForSlot(t, bc, keys, addrs, ts)
		b := makeSignedBlockForCompat(t, uint64(n), ts, prev, wAddr, wKey)
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("valid fork at LCA==solidified block %d failed: %v", n, err)
		}
		prev = b
	}
	if bc.CurrentBlock().Hash() != prev.Hash() || bc.CurrentBlock().Number() != 5 {
		t.Fatalf("valid fork at LCA==solidified did not become head: got %d (%x)", bc.CurrentBlock().Number(), bc.CurrentBlock().Hash())
	}
}

// P0-3: switchFork failure partway through newBranch cleanly unwinds applied
// new-branch prefix, restores oldBranch + KhaosDB head, and permits oldBranch
// to keep extending normally.
func TestConsensusCompat_SwitchForkFailureRestoresOldBranch(t *testing.T) {
	for _, asyncCommit := range []bool{false, true} {
		name := "sync"
		if asyncCommit {
			name = "asyncCommit"
		}
		t.Run(name, func(t *testing.T) {
			// 10 witnesses with real DPoS engine enabled: after 2-3 blocks,
			// sorted[floor(10*0.3)] = sorted[3] == 0 so solidified stays 0 and
			// forks from genesis are allowed while full envelope + dup checks run.
			bc, keys, addrs, senderKey := setupMultiSRCompatChain(t, 10, asyncCommit, true)
			recipientA := testInsertAddr(0xA1)
			recipientB := testInsertAddr(0xB1)

			gen := bc.CurrentBlock()
			txA1 := makeSignedTransferTxForCompat(t, senderKey, recipientA, 1_111_000, gen, 120_000, []byte("A1"))
			txA2 := makeSignedTransferTxForCompat(t, senderKey, recipientA, 2_222_000, gen, 120_000, []byte("A2"))
			wA1, kA1 := scheduledKeyForSlot(t, bc, keys, addrs, 3000)
			b1A := makeSignedBlockForCompat(t, 1, 3000, gen, wA1, kA1, txA1)
			wA2, kA2 := scheduledKeyForSlot(t, bc, keys, addrs, 6000)
			b2A := makeSignedBlockForCompat(t, 2, 6000, b1A, wA2, kA2, txA2)

			if err := bc.InsertBlocks([]*types.Block{b1A, b2A}); err != nil {
				t.Fatalf("insert chain A: %v", err)
			}
			bc.WaitForCommitSettled()

			// Branch B: 1B (valid) -> 2B (valid) -> 3B (INVALID: duplicates txB1!).
			txB1 := makeSignedTransferTxForCompat(t, senderKey, recipientB, 5_000_000, gen, 120_000, []byte("B1"))
			txB2 := makeSignedTransferTxForCompat(t, senderKey, recipientB, 6_000_000, gen, 120_000, []byte("B2"))
			wB1, kB1 := scheduledKeyForSlot(t, bc, keys, addrs, 9000)
			b1B := makeSignedBlockForCompat(t, 1, 9000, gen, wB1, kB1, txB1)
			wB2, kB2 := scheduledKeyForSlot(t, bc, keys, addrs, 12000)
			b2B := makeSignedBlockForCompat(t, 2, 12000, b1B, wB2, kB2, txB2)
			wB3, kB3 := scheduledKeyForSlot(t, bc, keys, addrs, 15000)
			b3BInvalid := makeSignedBlockForCompat(t, 3, 15000, b2B, wB3, kB3, txB1) // duplicate txB1 fails at block 3

			if err := bc.InsertBlock(b1B); err != nil {
				t.Fatalf("insert b1B: %v", err)
			}
			if err := bc.InsertBlock(b2B); err != nil {
				t.Fatalf("insert b2B: %v", err)
			}
			if err := bc.InsertBlock(b3BInvalid); !errors.Is(err, ErrDuplicateTransaction) {
				t.Fatalf("expected ErrDuplicateTransaction on b3BInvalid, got %v", err)
			}

			// Canonical head and KhaosDB head MUST both be restored to b2A.
			if bc.CurrentBlock().Hash() != b2A.Hash() || bc.CurrentBlock().Number() != 2 {
				t.Fatalf("head after failed switchFork = %d (%x), want b2A 2 (%x)",
					bc.CurrentBlock().Number(), bc.CurrentBlock().Hash(), b2A.Hash())
			}
			if kh := bc.khaosDB.Head(); kh == nil || kh.Hash() != b2A.Hash() {
				t.Fatalf("KhaosDB head after failed switchFork = %v, want b2A (%x)", kh, b2A.Hash())
			}
			// Invalid tail block must be purged from KhaosDB while validated prefix
			// blocks b1B and b2B remain available in KhaosDB (matching java-tron
			// Manager.switchFork lines 1322, 1335-1337), and excess body cleared.
			if bc.HasBlockInKhaosDB(b3BInvalid.Hash()) {
				t.Fatal("failed invalid new-branch block b3BInvalid leaked in KhaosDB")
			}
			if !bc.HasBlockInKhaosDB(b1B.Hash()) || !bc.HasBlockInKhaosDB(b2B.Hash()) {
				t.Fatal("validated new-branch prefix blocks b1B/b2B unexpectedly evicted from KhaosDB")
			}
			if bc.GetBlockByNumber(3) != nil {
				t.Fatal("phantom block 3 persisted after failed switchFork")
			}

			// State must reflect branch A (recipientA=3_333_000, recipientB=0).
			st, err := bc.openCurrentState()
			if err != nil {
				t.Fatal(err)
			}
			if got := st.GetBalance(recipientA); got != 3_333_000 {
				t.Fatalf("recipientA balance = %d, want 3_333_000", got)
			}
			if got := st.GetBalance(recipientB); got != 0 {
				t.Fatalf("recipientB balance = %d, want 0", got)
			}

			// Branch A must still accept subsequent block 3A cleanly.
			txA3 := makeSignedTransferTxForCompat(t, senderKey, recipientA, 1_000_000, b2A, 120_000, []byte("A3"))
			wA3, kA3 := scheduledKeyForSlot(t, bc, keys, addrs, 18000)
			b3A := makeSignedBlockForCompat(t, 3, 18000, b2A, wA3, kA3, txA3)
			if err := bc.InsertBlock(b3A); err != nil {
				t.Fatalf("insert b3A after failed switchFork recovery failed: %v", err)
			}
			bc.WaitForCommitSettled()
			if bc.CurrentBlock().Hash() != b3A.Hash() {
				t.Fatalf("head after b3A = %x, want %x", bc.CurrentBlock().Hash(), b3A.Hash())
			}
		})
	}
}

// P0-4: reject any block containing more than SHIELDED_TRANS_IN_BLOCK_COUNTS (1)
// ShieldedTransferContract transactions before entering KhaosDB or execution.
func TestConsensusCompat_RejectsMultipleShieldedTxsInBlock(t *testing.T) {
	bc, keys, addrs, _ := setupMultiSRCompatChain(t, 1, false, true)
	gen := bc.CurrentBlock()

	makeShieldedTx := func(nonce byte) *types.Transaction {
		sc := &contractpb.ShieldedTransferContract{FromAmount: int64(nonce)}
		param, err := anypb.New(sc)
		if err != nil {
			t.Fatal(err)
		}
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Data: []byte{nonce},
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_ShieldedTransferContract,
					Parameter: param,
				}},
			},
		})
	}
	ts := int64(params.BlockProducedInterval)
	wAddr, wKey := scheduledKeyForSlot(t, bc, keys, addrs, ts)
	badBlock := makeSignedBlockForCompat(t, 1, ts, gen, wAddr, wKey, makeShieldedTx(1), makeShieldedTx(2))

	err := bc.InsertBlock(badBlock)
	if !errors.Is(err, ErrTooManyShieldedTxs) {
		t.Fatalf("expected ErrTooManyShieldedTxs, got %v", err)
	}
	if bc.HasBlockInKhaosDB(badBlock.Hash()) {
		t.Fatal("oversized-shielded block must not enter KhaosDB")
	}
}

// P1-5b: side-chain block with invalid signature must be rejected before KhaosDB.Push.
func TestConsensusCompat_RejectsUnsignedSideChainBeforeKhaosDB(t *testing.T) {
	bc, keys, addrs, _ := setupMultiSRCompatChain(t, 4, false, true)
	gen := bc.CurrentBlock()

	ts1 := int64(params.BlockProducedInterval)
	w1, k1 := scheduledKeyForSlot(t, bc, keys, addrs, ts1)
	b1 := makeSignedBlockForCompat(t, 1, ts1, gen, w1, k1)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("insert b1: %v", err)
	}
	ts2 := 2 * int64(params.BlockProducedInterval)
	w2, k2 := scheduledKeyForSlot(t, bc, keys, addrs, ts2)
	b2 := makeSignedBlockForCompat(t, 2, ts2, b1, w2, k2)
	if err := bc.InsertBlock(b2); err != nil {
		t.Fatalf("insert b2: %v", err)
	}

	// Side-chain block at height 2 (same height as head) signed with wrong key.
	wrongKey, _ := crypto.GenerateKey()
	sideBlock := makeSignedBlockForCompat(t, 2, ts2+3000, b1, w2, wrongKey)
	err := bc.InsertBlock(sideBlock)
	if !errors.Is(err, dpos.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for forged side-chain block, got %v", err)
	}
	if bc.HasBlockInKhaosDB(sideBlock.Hash()) {
		t.Fatal("forged side-chain block must not reside in KhaosDB")
	}
}

// P0-5: descending proposal scan must break on APPROVED/DISAPPROVED and continue on CANCELED.
func TestConsensusCompat_ProcessProposalsBreakVsContinue(t *testing.T) {
	for _, useCache := range []bool{false, true} {
		name := "uncached"
		if useCache {
			name = "cached"
		}
		t.Run(name, func(t *testing.T) {
			w1 := tcommon.Address{0x41, 0x01}
			w2 := tcommon.Address{0x41, 0x02}
			active := []tcommon.Address{w1, w2} // threshold = 1

			// Simulate Proposal #92 shortening proposal_expire_time:
			// P1 (older, longer expiry 2000), P2 (newer, shorter expiry 1000),
			// P3 (newest, CANCELED).
			p1 := &rawdb.Proposal{ID: 1, Parameters: map[int64]int64{9: 1}, ExpirationTime: 2000, Approvals: []tcommon.Address{w1}, State: rawdb.ProposalStatePending}
			p2 := &rawdb.Proposal{ID: 2, Parameters: map[int64]int64{14: 1}, ExpirationTime: 1000, Approvals: []tcommon.Address{w1}, State: rawdb.ProposalStatePending}
			p3 := &rawdb.Proposal{ID: 3, Parameters: map[int64]int64{16: 1}, ExpirationTime: 1000, Approvals: []tcommon.Address{w1}, State: rawdb.ProposalStateCanceled}
			statedb, dp, db := seedProposalScanState(t, []*rawdb.Proposal{p1, p2, p3})

			var cache *proposalScanCache
			if useCache {
				cache = newProposalScanCache()
			}

			// Boundary 1 (t=1000): P3 is CANCELED -> continue -> P2 expires -> APPROVED; P1 not yet expired -> PENDING.
			if err := ProcessProposals(db, statedb, dp, active, 1000, nil, cache); err != nil {
				t.Fatalf("boundary 1: %v", err)
			}
			if got := statedb.ReadProposal(2).State; got != rawdb.ProposalStateApproved {
				t.Fatalf("boundary 1: P2 = %d, want APPROVED", got)
			}
			if got := statedb.ReadProposal(1).State; got != rawdb.ProposalStatePending {
				t.Fatalf("boundary 1: P1 = %d, want PENDING", got)
			}

			// Boundary 2 (t=2500): P3 is CANCELED (continue), then P2 is ALREADY APPROVED -> BREAK!
			// Matching java-tron ProposalController.java:47-53, P1 MUST remain PENDING.
			if err := ProcessProposals(db, statedb, dp, active, 2500, nil, cache); err != nil {
				t.Fatalf("boundary 2: %v", err)
			}
			if got := statedb.ReadProposal(1).State; got != rawdb.ProposalStatePending {
				t.Fatalf("boundary 2: P1 = %d, want PENDING (java-tron breaks at processed P2)", got)
			}

			// Contrast: when newer proposal is CANCELED (not processed), older proposal IS still processed.
			pA := &rawdb.Proposal{ID: 1, Parameters: map[int64]int64{9: 1}, ExpirationTime: 1000, Approvals: []tcommon.Address{w1}, State: rawdb.ProposalStatePending}
			pB := &rawdb.Proposal{ID: 2, Parameters: map[int64]int64{14: 1}, ExpirationTime: 1000, Approvals: []tcommon.Address{w1}, State: rawdb.ProposalStateCanceled}
			statedb2, dp2, db2 := seedProposalScanState(t, []*rawdb.Proposal{pA, pB})
			var cache2 *proposalScanCache
			if useCache {
				cache2 = newProposalScanCache()
			}
			if err := ProcessProposals(db2, statedb2, dp2, active, 1000, nil, cache2); err != nil {
				t.Fatalf("canceled continue pass: %v", err)
			}
			if got := statedb2.ReadProposal(1).State; got != rawdb.ProposalStateApproved {
				t.Fatalf("canceled P2 must continue to process P1: got P1 state %d, want APPROVED", got)
			}
		})
	}
}

// P1-3: multi-parameter proposals touching interdependent parameters must be
// 100% deterministic across repeated runs (no Go map iteration order variance).
func TestConsensusCompat_MultiParamProposalDeterministic(t *testing.T) {
	w1 := tcommon.Address{0x41, 0x01}
	w2 := tcommon.Address{0x41, 0x02}
	active := []tcommon.Address{w1, w2}

	const newTotal int64 = 100_000_000_000
	const ratioMinutes int64 = 5
	const wantRatio int64 = 24 * 60 * ratioMinutes // 7200
	const wantTarget int64 = newTotal / wantRatio

	for run := 0; run < 20; run++ {
		p := &rawdb.Proposal{
			ID: 1,
			Parameters: map[int64]int64{
				19: newTotal,     // TOTAL_CURRENT_ENERGY_LIMIT
				21: 1,            // ALLOW_ADAPTIVE_ENERGY
				33: ratioMinutes, // ADAPTIVE_RESOURCE_LIMIT_TARGET_RATIO
			},
			ExpirationTime: 1000,
			Approvals:      []tcommon.Address{w1, w2},
			State:          rawdb.ProposalStatePending,
		}
		statedb, dp, db := seedProposalScanState(t, []*rawdb.Proposal{p})
		fc := forks.NewForkControllerFromState(statedb)
		stats := bytes.Repeat([]byte{forks.VoteUpgrade}, 27)
		statedb.WriteForkStats(version3_6_5, stats)

		if err := ProcessProposals(db, statedb, dp, active, 2000, fc, nil); err != nil {
			t.Fatalf("run %d: ProcessProposals: %v", run, err)
		}
		if dp.TotalEnergyLimit() != newTotal {
			t.Fatalf("run %d: TotalEnergyLimit = %d, want %d", run, dp.TotalEnergyLimit(), newTotal)
		}
		if dp.TotalEnergyCurrentLimit() != newTotal {
			t.Fatalf("run %d: TotalEnergyCurrentLimit = %d, want %d", run, dp.TotalEnergyCurrentLimit(), newTotal)
		}
		if dp.AdaptiveResourceLimitTargetRatio() != wantRatio {
			t.Fatalf("run %d: AdaptiveResourceLimitTargetRatio = %d, want %d", run, dp.AdaptiveResourceLimitTargetRatio(), wantRatio)
		}
		if dp.TotalEnergyTargetLimit() != wantTarget {
			t.Fatalf("run %d: TotalEnergyTargetLimit = %d, want %d", run, dp.TotalEnergyTargetLimit(), wantTarget)
		}
	}
}

// P2-4: empty OldVotes/NewVotes VotesStore record must drain cleanly without
// reporting hasPendingVotes == true (matching java-tron !countWitness.isEmpty()).
func TestConsensusCompat_EmptyVotesRecordSkipsWitnessUpdate(t *testing.T) {
	db := state.NewDatabase(ethrawdb.NewMemoryDatabase())
	statedb, err := state.New(tcommon.Hash(ethtypes.EmptyRootHash), db)
	if err != nil {
		t.Fatal(err)
	}
	voter := testCoreAddr(0x41)
	if err := statedb.WriteVotes(voter, &corepb.Votes{Address: voter.Bytes()}); err != nil {
		t.Fatal(err)
	}
	applied, err := applyPendingVotes(statedb)
	if err != nil {
		t.Fatalf("applyPendingVotes: %v", err)
	}
	if applied {
		t.Fatal("expected applied=false for VotesStore record with empty OldVotes and NewVotes")
	}
	if statedb.ReadVotes(voter) != nil {
		t.Fatal("expected empty VotesStore record to be drained")
	}
}

// P1-4: BuildBlockWithOptions enforces 2MB BlockSize, per-owner permission
// update isolation, production deadline cutoff, and AllowMultiSign signer check.
func TestConsensusCompat_BuildBlockConstraints(t *testing.T) {
	bc, _, addrs, senderKey := setupMultiSRCompatChain(t, 1, false, false)
	witnessAddr := addrs[0]
	senderAddr := crypto.PubkeyToAddress(&senderKey.PublicKey)
	otherKey, _ := crypto.GenerateKey()
	otherAddr := crypto.PubkeyToAddress(&otherKey.PublicKey)
	recipient := testInsertAddr(0x77)

	// Fund otherAddr and enable AllowMultiSign in block 1.
	gen := bc.CurrentBlock()
	fundOther := makeSignedTransferTxForCompat(t, senderKey, otherAddr, 10_000_000_000, gen, 120_000, nil)
	b1 := makeSignedBlockForCompat(t, 1, 3000, gen, witnessAddr, nil, fundOther)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("insert b1: %v", err)
	}

	// 1) Deadline cutoff: deadline already elapsed before first tx -> 0 txs packed.
	pool := txpool.New()
	tx1 := makeSignedTransferTxForCompat(t, senderKey, recipient, 100_000, b1, 120_000, []byte("t1"))
	pool.Add(tx1)
	res, err := BuildBlockWithOptions(bc, pool, witnessAddr, 6000, BuildBlockOptions{
		DeadlineMs: 1000,
		NowFunc:    func() int64 { return 1001 },
	})
	if err != nil {
		t.Fatalf("BuildBlockWithOptions deadline: %v", err)
	}
	if got := len(res.Block.Transactions()); got != 0 {
		t.Fatalf("expected 0 txs packed past deadline, got %d", got)
	}

	// 2) BlockSize (2MB) cap: 5 x 450KB txs + 1 small tx -> at most 4 large txs + 1 small tx <= 2MB.
	poolSize := txpool.New()
	bigPayload := bytes.Repeat([]byte{0xAB}, 450_000)
	for i := 0; i < 5; i++ {
		d := append([]byte{byte(i)}, bigPayload...)
		poolSize.Add(makeSignedTransferTxForCompat(t, senderKey, recipient, 10_000, b1, 120_000, d))
	}
	smallTx := makeSignedTransferTxForCompat(t, otherKey, recipient, 10_000, b1, 120_000, []byte("small"))
	poolSize.Add(smallTx)
	resSize, err := BuildBlockWithOptions(bc, poolSize, witnessAddr, 6000, BuildBlockOptions{})
	if err != nil {
		t.Fatalf("BuildBlockWithOptions size cap: %v", err)
	}
	packedBytes, err := resSize.Block.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if len(packedBytes) > params.BlockSize {
		t.Fatalf("built block size %d exceeds params.BlockSize %d", len(packedBytes), params.BlockSize)
	}
	if got := len(resSize.Block.Transactions()); got >= 6 {
		t.Fatalf("expected 2MB cap to postpone at least one 450KB tx, got %d packed", got)
	}

	// 3) AccountPermissionUpdateContract same-owner isolation:
	// enable allow_multi_sign via DP cache/state so AccountPermissionUpdateContract executes.
	// Build a fresh chain with allow_multi_sign=1 at genesis to test both owner
	// isolation and SignerAddr witness-permission validation cleanly.
	diskdb2 := ethrawdb.NewMemoryDatabase()
	sdb2 := state.NewDatabase(diskdb2)
	delegKey, _ := crypto.GenerateKey()
	delegAddr := crypto.PubkeyToAddress(&delegKey.PublicKey)
	gen2 := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 100_000_000_000},
			{Address: senderAddr, Balance: 100_000_000_000},
			{Address: otherAddr, Balance: 100_000_000_000},
		},
		Witnesses: []params.GenesisWitness{{Address: witnessAddr, VoteCount: 1000, URL: "http://sr"}},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
			"allow_multi_sign":      1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb2, gen2); err != nil {
		t.Fatal(err)
	}
	bc2, err := NewBlockChain(diskdb2, sdb2, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc2.Close()

	// Wrong signer under AllowMultiSign must be rejected.
	if _, err := BuildBlockWithOptions(bc2, txpool.New(), witnessAddr, 3000, BuildBlockOptions{
		SignerAddr: delegAddr, // witness has not delegated yet; authorized signer is witnessAddr
	}); err == nil {
		t.Fatal("expected BuildBlockWithOptions to reject unauthorized SignerAddr under AllowMultiSign")
	}

	// Correct signer succeeds, and packing AccountPermissionUpdateContract for
	// senderAddr skips a subsequent transfer from senderAddr in the same block
	// while still packing a transfer from otherAddr.
	gen2Blk := bc2.CurrentBlock()
	permContract := &contractpb.AccountPermissionUpdateContract{
		OwnerAddress: senderAddr[:],
		Owner: &corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: senderAddr[:], Weight: 1}},
		},
		Actives: []*corepb.Permission{{
			Type:           corepb.Permission_Active,
			Id:             2,
			PermissionName: "active",
			Threshold:      1,
			Operations:     make([]byte, 32),
			Keys:           []*corepb.Key{{Address: senderAddr[:], Weight: 1}},
		}},
	}
	permAny, err := anypb.New(permContract)
	if err != nil {
		t.Fatal(err)
	}
	permTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 120_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
				Parameter: permAny,
			}},
		},
	})
	permHash := permTx.Hash()
	permSig, _ := crypto.Sign(permHash[:], senderKey)
	permTx.Proto().Signature = [][]byte{permSig}
	permTx = types.NewTransactionFromPB(permTx.Proto())

	// First confirm permTx itself is valid and packs cleanly on its own.
	poolOnlyPerm := txpool.New()
	poolOnlyPerm.Add(permTx)
	resOnlyPerm, err := BuildBlockWithOptions(bc2, poolOnlyPerm, witnessAddr, 3000, BuildBlockOptions{
		SignerAddr: witnessAddr,
	})
	if err != nil {
		t.Fatalf("BuildBlockWithOptions perm-only: %v", err)
	}
	if len(resOnlyPerm.Block.Transactions()) != 1 || resOnlyPerm.Block.Transactions()[0].Hash() != permTx.Hash() {
		t.Fatalf("expected valid AccountPermissionUpdateContract to pack cleanly; failed=%v", resOnlyPerm.FailedTxIDs)
	}

	sameOwnerTx := makeSignedTransferTxForCompat(t, senderKey, recipient, 100_000, gen2Blk, 120_000, []byte("same-owner"))
	diffOwnerTx := makeSignedTransferTxForCompat(t, otherKey, recipient, 100_000, gen2Blk, 120_000, []byte("diff-owner"))

	poolMulti := txpool.New()
	poolMulti.Add(permTx)
	poolMulti.Add(sameOwnerTx)
	poolMulti.Add(diffOwnerTx)

	resMulti, err := BuildBlockWithOptions(bc2, poolMulti, witnessAddr, 3000, BuildBlockOptions{
		SignerAddr: witnessAddr,
	})
	if err != nil {
		t.Fatalf("BuildBlockWithOptions multi-sign isolation: %v", err)
	}
	var sawPerm, sawSameOwner, sawDiffOwner bool
	for _, tx := range resMulti.Block.Transactions() {
		switch tx.Hash() {
		case permTx.Hash():
			sawPerm = true
		case sameOwnerTx.Hash():
			sawSameOwner = true
		case diffOwnerTx.Hash():
			sawDiffOwner = true
		}
	}
	if !sawDiffOwner || !(sawPerm || sawSameOwner) || (sawPerm && sawSameOwner) {
		t.Fatalf("expected perm and sameOwner mutually exclusive with diffOwner=true; got perm=%v sameOwner=%v diffOwner=%v",
			sawPerm, sawSameOwner, sawDiffOwner)
	}
}

// Cross-block permission-update tracking (java-tron Manager.ownerAddressSet):
// when block N commits an AccountPermissionUpdateContract for owner A, block
// N+1 must re-verify envelopes of pending TxPool txs for A so stale signatures
// are evicted instead of packed, while valid new-key txs still succeed. Also
// verifies PrunePermissionUpdatedOwners and reorg drop tracking.
func TestConsensusCompat_BuildBlockReverifiesAfterCrossBlockPermUpdate(t *testing.T) {
	// Use 3 SRs so block 1 remains unsolidified and can be cleanly reorged to
	// exercise RecordDroppedBlocks as well as forward permission-update tracking.
	srKeys := make([]*ecdsa.PrivateKey, 3)
	srAddrs := make([]tcommon.Address, 3)
	accounts := make([]params.GenesisAccount, 0, 4)
	witnesses := make([]params.GenesisWitness, 0, 3)
	for i := 0; i < 3; i++ {
		k, _ := crypto.GenerateKey()
		a := crypto.PubkeyToAddress(&k.PublicKey)
		srKeys[i] = k
		srAddrs[i] = a
		accounts = append(accounts, params.GenesisAccount{Address: a, Balance: 100_000_000_000})
		witnesses = append(witnesses, params.GenesisWitness{Address: a, VoteCount: int64(3000 - i*100), URL: "http://sr"})
	}
	ownerKey1, _ := crypto.GenerateKey()
	ownerAddr := crypto.PubkeyToAddress(&ownerKey1.PublicKey)
	ownerKey2, _ := crypto.GenerateKey()
	ownerAddr2 := crypto.PubkeyToAddress(&ownerKey2.PublicKey)
	recipient := testInsertAddr(0x88)
	accounts = append(accounts, params.GenesisAccount{Address: ownerAddr, Balance: 100_000_000_000})

	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	gen := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  accounts,
		Witnesses: witnesses,
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
			"allow_multi_sign":      1,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, gen); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	engine := dpos.New(bc)
	bc.SetEngine(engine)

	genBlk := bc.CurrentBlock()

	// Build a transfer signed by ownerKey1 BEFORE permission rotation (valid at genesis).
	staleTx := makeSignedTransferTxForCompat(t, ownerKey1, recipient, 100_000, genBlk, 120_000, []byte("stale"))

	activeOps := make([]byte, 32)
	activeOps[0] = 1 << byte(corepb.Transaction_Contract_TransferContract)
	// Block 1 rotates ownerAddr's owner & active permissions from ownerKey1 -> ownerKey2.
	permAny, err := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: ownerAddr[:],
		Owner: &corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: ownerAddr2[:], Weight: 1}},
		},
		Actives: []*corepb.Permission{{
			Type:           corepb.Permission_Active,
			Id:             2,
			PermissionName: "active",
			Threshold:      1,
			Operations:     activeOps,
			Keys:           []*corepb.Key{{Address: ownerAddr2[:], Weight: 1}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	genHash := genBlk.Hash()
	permTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{0, 0},
			RefBlockHash:  genHash[8:16],
			Expiration:    120_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
				Parameter: permAny,
			}},
		},
	})
	permHash := permTx.Hash()
	permSig, _ := crypto.Sign(permHash[:], ownerKey1)
	permTx.Proto().Signature = [][]byte{permSig}
	permTx = types.NewTransactionFromPB(permTx.Proto())

	w1, k1 := scheduledKeyForSlot(t, bc, srKeys, srAddrs, 3000)
	b1 := makeSignedBlockForCompat(t, 1, 3000, genBlk, w1, k1, permTx)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("insert b1: %v", err)
	}
	if !bc.HasPermissionUpdatedOwner(ownerAddr) {
		t.Fatal("expected BlockChain to track ownerAddr after committing AccountPermissionUpdateContract")
	}

	// Build a fresh transfer from ownerAddr signed with the NEW ownerKey2.
	freshContractAny, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: ownerAddr[:],
		ToAddress:    recipient[:],
		Amount:       200_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	b1Hash := b1.Hash()
	freshTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{0, 1},
			RefBlockHash:  b1Hash[8:16],
			Expiration:    120_000,
			Data:          []byte("fresh"),
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: freshContractAny,
			}},
		},
	})
	freshHash := freshTx.Hash()
	freshSig, _ := crypto.Sign(freshHash[:], ownerKey2)
	freshTx.Proto().Signature = [][]byte{freshSig}
	freshTx = types.NewTransactionFromPB(freshTx.Proto())

	// Put BOTH staleTx (old key) and freshTx (new key) in the pool.
	pool := txpool.New()
	pool.Add(staleTx)
	pool.Add(freshTx)

	w2, _ := scheduledKeyForSlot(t, bc, srKeys, srAddrs, 6000)
	res, err := BuildBlockWithOptions(bc, pool, w2, 6000, BuildBlockOptions{SignerAddr: w2})
	if err != nil {
		t.Fatalf("BuildBlockWithOptions: %v", err)
	}

	var sawFresh, sawStale, staleEvicted bool
	for _, tx := range res.Block.Transactions() {
		switch tx.Hash() {
		case freshTx.Hash():
			sawFresh = true
		case staleTx.Hash():
			sawStale = true
		}
	}
	for _, id := range res.FailedTxIDs {
		if id == staleTx.Hash() {
			staleEvicted = true
		}
	}
	if sawStale || !staleEvicted {
		t.Fatalf("staleTx must be rejected & evicted on cross-block permission rotation: sawStale=%v staleEvicted=%v failed=%v",
			sawStale, staleEvicted, res.FailedTxIDs)
	}
	if !sawFresh {
		t.Fatal("freshTx signed by rotated key must be packed into block 2")
	}

	// Once pending txs for ownerAddr are removed from pool, PrunePermissionUpdatedOwners clears ownerAddr.
	pool.RemoveBatch(res.FailedTxIDs)
	pool.RemoveBatch([]tcommon.Hash{freshTx.Hash()})
	bc.PrunePermissionUpdatedOwners(pool)
	if bc.HasPermissionUpdatedOwner(ownerAddr) {
		t.Fatal("expected PrunePermissionUpdatedOwners to clear ownerAddr when pool has no remaining txs for it")
	}

	// Reorg dropping block 1 (which contained the permission update) must re-mark
	// ownerAddr so any tx signed by ownerKey2 in the pool gets re-verified!
	altW1, altK1 := scheduledKeyForSlot(t, bc, srKeys, srAddrs, 6000)
	alt1 := makeSignedBlockForCompat(t, 1, 6000, genBlk, altW1, altK1)
	if err := bc.InsertBlock(alt1); err != nil {
		t.Fatalf("insert alt1: %v", err)
	}
	altW2, altK2 := scheduledKeyForSlot(t, bc, srKeys, srAddrs, 9000)
	alt2 := makeSignedBlockForCompat(t, 2, 9000, alt1, altW2, altK2)
	if err := bc.InsertBlock(alt2); err != nil {
		t.Fatalf("insert alt2 (reorg): %v", err)
	}
	if bc.CurrentBlock().Hash() != alt2.Hash() {
		t.Fatalf("expected reorg onto alt2; head=%s", bc.CurrentBlock().Hash())
	}
	if !bc.HasPermissionUpdatedOwner(ownerAddr) {
		t.Fatal("expected reorg dropping AccountPermissionUpdateContract block to re-mark ownerAddr")
	}
}
