package core

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/vfsfault"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	modelChainDataDir = "gtron/chaindata"
	modelHistoryDir   = "gtron/history"
)

type crashModelFixture struct {
	fs        *vfsfault.FaultInjectingFS
	hot       ethdb.KeyValueStore
	hist      ethdb.KeyValueStore
	dhs       *rawdb.DirectHistoryStore
	bc        *BlockChain
	cfg       *params.ChainConfig
	genesis   *params.Genesis
	witnesses [3]tcommon.Address
	sender    tcommon.Address
	alice     tcommon.Address
	bob       tcommon.Address
}

func newCrashModelGenesis() (*params.ChainConfig, *params.Genesis, [3]tcommon.Address, tcommon.Address, tcommon.Address, tcommon.Address) {
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true

	witnesses := [3]tcommon.Address{
		testInsertAddr(11),
		testInsertAddr(12),
		testInsertAddr(13),
	}
	sender := testInsertAddr(1)
	alice := testInsertAddr(2)
	bob := testInsertAddr(3)

	// Three active witnesses -> floor(3 * 0.3) = 0 -> solidified = min(latestBlock[w0..w2]).
	// When only w0 produces, solidified stays pinned; rotating w0 -> w1 -> w2 advances
	// latest_solidified_block_num deterministically on cue without consensus timers.
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: sender, Balance: 99_000_000_000_000_000},
			{Address: witnesses[0], Balance: 10_000_000_000},
			{Address: witnesses[1], Balance: 10_000_000_000},
			{Address: witnesses[2], Balance: 10_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnesses[0], VoteCount: 1000, URL: "https://sr0.test"},
			{Address: witnesses[1], VoteCount: 1000, URL: "https://sr1.test"},
			{Address: witnesses[2], VoteCount: 1000, URL: "https://sr2.test"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":       1<<62 - 1,
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
		},
	}
	return cfg, genesis, witnesses, sender, alice, bob
}

func newCrashModelFixture(t *testing.T, asyncCommit bool) *crashModelFixture {
	t.Helper()
	cfg, genesis, witnesses, sender, alice, bob := newCrashModelGenesis()
	fs := vfsfault.NewFaultInjectingFS()

	hot, err := vfsfault.OpenPebbleStore(fs, modelChainDataDir)
	if err != nil {
		t.Fatalf("open chaindata Pebble: %v", err)
	}
	hist, err := vfsfault.OpenPebbleStore(fs, modelHistoryDir)
	if err != nil {
		hot.Close()
		t.Fatalf("open history Pebble: %v", err)
	}
	if err := rawdb.EnsureDirectHistoryPair(hot, hist, true); err != nil {
		hot.Close()
		hist.Close()
		t.Fatalf("EnsureDirectHistoryPair(create): %v", err)
	}
	if err := rawdb.MarkDirectHistoryLayout(hot); err != nil {
		t.Fatalf("MarkDirectHistoryLayout(hot): %v", err)
	}
	if err := rawdb.MarkDirectHistoryLayout(hist); err != nil {
		t.Fatalf("MarkDirectHistoryLayout(hist): %v", err)
	}

	dhs := rawdb.NewDirectHistoryStore(hot, hist)
	if _, _, err := SetupGenesisBlock(dhs, genesis); err != nil {
		dhs.Close()
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	// Persist the initial genesis baseline durably across all directories and WALs.
	if err := dhs.SyncKeyValue(); err != nil {
		dhs.Close()
		t.Fatalf("SyncKeyValue genesis: %v", err)
	}
	fs.SyncAll()

	bc, err := NewBlockChain(dhs, state.NewDatabase(rawdb.WrapKeyValueStore(dhs)), cfg)
	if err != nil {
		dhs.Close()
		t.Fatalf("NewBlockChain: %v", err)
	}
	bc.SetFlushSolidifiedOnClose(true)
	if asyncCommit {
		bc.SetAsyncCommit(true)
	}

	return &crashModelFixture{
		fs:        fs,
		hot:       hot,
		hist:      hist,
		dhs:       dhs,
		bc:        bc,
		cfg:       cfg,
		genesis:   genesis,
		witnesses: witnesses,
		sender:    sender,
		alice:     alice,
		bob:       bob,
	}
}

func (f *crashModelFixture) closeAll() {
	if f.bc != nil {
		_ = f.bc.Close()
		f.bc = nil
	}
	if f.dhs != nil {
		_ = f.dhs.Close()
		f.dhs = nil
	}
}

// makeModelTransferTx builds a signed-free deterministic TRX transfer transaction.
func makeModelTransferTx(from, to tcommon.Address, amount int64, salt int64) *types.Transaction {
	tc := &contractpb.TransferContract{
		OwnerAddress: from.Bytes(),
		ToAddress:    to.Bytes(),
		Amount:       amount,
	}
	param, _ := anypb.New(tc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
			RefBlockBytes: []byte{0, 0},
			Expiration:    600_000 + salt,
			Timestamp:     salt,
		},
	})
}

// makeModelCounterDeployTx deploys a minimal TVM contract whose runtime writes
// CALLVALUE + NUMBER into storage slot 0 and NUMBER into storage slot 1, so
// every deployment and call mutates all three MuHash3072 flat-state families
// (sa- accounts, sg- KV generations, and sk- KV latest storage slots):
//
//	Runtime (13 bytes):
//	  CALLVALUE (0x34); NUMBER (0x43); ADD (0x01); PUSH1 0 (0x60 0x00); SSTORE (0x55);
//	  NUMBER (0x43); PUSH1 1 (0x60 0x01); SSTORE (0x55); STOP (0x00)
func makeModelCounterDeployTx(owner tcommon.Address, name string, salt int64) *types.Transaction {
	runtime := []byte{
		0x34, 0x43, 0x01, 0x60, 0x00, 0x55,
		0x43, 0x60, 0x01, 0x55, 0x00,
	}
	creation := append([]byte{0x6a}, runtime...)              // PUSH11 <runtime>
	creation = append(creation, 0x60, 0x00, 0x52)             // PUSH1 0; MSTORE
	creation = append(creation, 0x60, 0x0b, 0x60, 0x15, 0xf3) // RETURN mem[21:32)
	csc := &contractpb.CreateSmartContract{
		OwnerAddress: owner.Bytes(),
		NewContract: &contractpb.SmartContract{
			OriginAddress:               owner.Bytes(),
			Name:                        name,
			Bytecode:                    creation,
			ConsumeUserResourcePercent: 100,
			OriginEnergyLimit:           10_000_000,
		},
	}
	param, _ := anypb.New(csc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration:    600_000 + salt,
			Timestamp:     salt,
			FeeLimit:      1_000_000_000,
			RefBlockBytes: []byte{0, 0},
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_CreateSmartContract,
				Parameter: param,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	})
}

func makeModelCounterTriggerTx(owner, contractAddr tcommon.Address, callValue int64, salt int64) *types.Transaction {
	tsc := &contractpb.TriggerSmartContract{
		OwnerAddress:    owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
		CallValue:       callValue,
	}
	param, _ := anypb.New(tsc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration:    600_000 + salt,
			Timestamp:     salt,
			FeeLimit:      1_000_000_000,
			RefBlockBytes: []byte{0, 0},
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: param,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	})
}

func makeModelBlock(parent *types.Block, tsOffset int64, witness tcommon.Address, txs ...*types.Transaction) *types.Block {
	num := int64(parent.Number()) + 1
	ts := parent.Timestamp() + 3000 + tsOffset
	pbTxs := make([]*corepb.Transaction, 0, len(txs))
	for _, tx := range txs {
		pbTxs = append(pbTxs, tx.Proto())
	}
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         num,
				Timestamp:      ts,
				ParentHash:     parent.Hash().Bytes(),
				WitnessAddress: witness.Bytes(),
				Version:        params.BlockVersion,
			},
		},
		Transactions: pbTxs,
	})
}

// verifyMuHashParityAgainstFullFlatScan verifies that sc3-HEAD in view is
// structurally valid, matches LatestDomainCommitmentRoot, and matches an
// independent from-scratch MuHash3072 rebuild over all three flat-state
// families (StateAccountLatest, StateKVGeneration, StateKVLatest).
func verifyMuHashParityAgainstFullFlatScan(t *testing.T, label string, view latestCommitmentView, wantBlockNum uint64, wantBlockHash tcommon.Hash) rawdb.StateCommitmentHead {
	t.Helper()
	head, present, err := rawdb.ReadStateCommitmentHead(view)
	if err != nil {
		t.Fatalf("[%s] ReadStateCommitmentHead error: %v", label, err)
	}
	if !present {
		t.Fatalf("[%s] sc3-HEAD missing", label)
	}
	if err := rawdb.ValidateStateCommitmentHead(head); err != nil {
		t.Fatalf("[%s] ValidateStateCommitmentHead failed: %v", label, err)
	}
	if head.BlockNum != wantBlockNum {
		t.Fatalf("[%s] sc3-HEAD BlockNum = %d, want %d", label, head.BlockNum, wantBlockNum)
	}
	if head.BlockHash != wantBlockHash {
		t.Fatalf("[%s] sc3-HEAD BlockHash = %x, want %x", label, head.BlockHash, wantBlockHash)
	}
	latestRoot, hasLatest, err := rawdb.ReadLatestDomainCommitmentRoot(view)
	if err != nil || !hasLatest {
		t.Fatalf("[%s] ReadLatestDomainCommitmentRoot ok=%v err=%v", label, hasLatest, err)
	}
	if latestRoot != head.Root {
		t.Fatalf("[%s] LatestDomainCommitmentRoot %x != sc3-HEAD.Root %x", label, latestRoot, head.Root)
	}

	rebuiltRoot := rebuildLatestCommitmentRootFromVisibleLatestStaged(t, view)
	if rebuiltRoot != head.Root {
		t.Fatalf("[%s] MuHash3072 sc3-HEAD parity mismatch against full flat-state scan: sc3-HEAD=%x rebuilt=%x (block=%d)",
			label, head.Root, rebuiltRoot, head.BlockNum)
	}
	return head
}

// reopenAndVerifyCrashImage opens chaindata/ + history/ + BlockChain on an
// immutable post-power-cut filesystem image and verifies:
//  1. Clean Pebble + DirectHistoryPair + NewBlockChain recovery,
//  2. Canonical chain contiguity [0..recoveredHead] and absence of post-head
//     orphaned transaction/receipt/hash metadata,
//  3. MuHash3072 sc3-HEAD exact parity against a full flat-state scan,
//  4. Forward block-insertion viability on top of the recovered chain.
func reopenAndVerifyCrashImage(
	t *testing.T,
	label string,
	crashFS vfs.FS,
	cfg *params.ChainConfig,
	witness tcommon.Address,
	sender, probeRecipient tcommon.Address,
) (recoveredNum uint64, recoveredHash tcommon.Hash, recoveredRoot tcommon.Hash) {
	t.Helper()

	hot, err := vfsfault.OpenPebbleStore(crashFS, modelChainDataDir)
	if err != nil {
		t.Fatalf("[%s] reopen chaindata Pebble failed: %v", label, err)
	}
	defer hot.Close()

	hist, err := vfsfault.OpenPebbleStore(crashFS, modelHistoryDir)
	if err != nil {
		t.Fatalf("[%s] reopen history Pebble failed: %v", label, err)
	}
	defer hist.Close()

	if err := rawdb.EnsureDirectHistoryPair(hot, hist, false); err != nil {
		t.Fatalf("[%s] EnsureDirectHistoryPair on crash image failed: %v", label, err)
	}

	dhs := rawdb.NewDirectHistoryStore(hot, hist)
	defer dhs.Close()

	bc, err := NewBlockChain(dhs, state.NewDatabase(rawdb.WrapKeyValueStore(dhs)), cfg)
	if err != nil {
		t.Fatalf("[%s] NewBlockChain recovery failed: %v", label, err)
	}
	defer bc.Close()

	head := bc.CurrentBlock()
	if head == nil {
		t.Fatalf("[%s] recovered CurrentBlock is nil", label)
	}
	headNum := head.Number()

	// 1. Canonical chain contiguity [0..headNum].
	var prevHash tcommon.Hash
	for n := uint64(0); n <= headNum; n++ {
		blk := bc.GetBlockByNumber(n)
		if blk == nil {
			t.Fatalf("[%s] missing canonical block %d (head=%d)", label, n, headNum)
		}
		if blk.Number() != n {
			t.Fatalf("[%s] canonical block %d has header number %d", label, n, blk.Number())
		}
		byHash := bc.GetBlockByHash(blk.Hash())
		if byHash == nil || byHash.Hash() != blk.Hash() {
			t.Fatalf("[%s] GetBlockByHash(%x) mismatch at height %d", label, blk.Hash(), n)
		}
		if n > 0 && blk.ParentHash() != prevHash {
			t.Fatalf("[%s] broken parent link at block %d: parent=%x want=%x", label, n, blk.ParentHash(), prevHash)
		}
		if n > 0 {
			sr, ok, err := rawdb.ReadBlockStateRootStrict(bc.ChainDB(), blk.Hash())
			if err != nil || !ok || sr == (tcommon.Hash{}) {
				t.Fatalf("[%s] missing per-block state root at %d: ok=%v err=%v", label, n, ok, err)
			}
			for _, tx := range blk.Transactions() {
				txHash := tx.Hash()
				info := rawdb.ReadTransactionInfo(bc.ChainDB(), txHash[:])
				if info == nil || uint64(info.GetBlockNumber()) != n {
					t.Fatalf("[%s] missing or mismatched tx receipt %x at block %d (info=%v)", label, txHash, n, info)
				}
			}
		}
		prevHash = blk.Hash()
	}

	// Verify cleanupOrphanedMetadataAboveHead removed any post-head tib- rows
	// and GetBlockByNumber returns nil above headNum.
	orphans, err := rawdb.HotTransactionInfoBlockNumbersAbove(dhs, headNum)
	if err != nil || len(orphans) != 0 {
		t.Fatalf("[%s] residual orphaned tib- rows above head %d: %v (err=%v)", label, headNum, orphans, err)
	}
	for above := headNum + 1; above <= headNum+4; above++ {
		if got := bc.GetBlockByNumber(above); got != nil {
			t.Fatalf("[%s] GetBlockByNumber(%d) above head %d returned non-nil", label, above, headNum)
		}
	}

	// 2. MuHash3072 sc3-HEAD exact parity against full flat-state scan (both
	//    on durable DirectHistoryStore and through BlockChain's buffer).
	scHead := verifyMuHashParityAgainstFullFlatScan(t, label+"/durable", dhs, headNum, head.Hash())
	verifyMuHashParityAgainstFullFlatScan(t, label+"/buffered", bc.buffer, headNum, head.Hash())
	if bc.HeadStateRoot() != scHead.Root {
		t.Fatalf("[%s] bc.HeadStateRoot() %x != sc3-HEAD.Root %x", label, bc.HeadStateRoot(), scHead.Root)
	}

	// 3. Verify clean forward execution on top of the recovered chain!
	probeTx := makeModelTransferTx(sender, probeRecipient, 123_456, int64(900_000+headNum))
	nextBlock := makeModelBlock(head, 0, witness, probeTx)
	if err := bc.InsertBlock(nextBlock); err != nil {
		t.Fatalf("[%s] post-recovery InsertBlock(%d) failed: %v", label, nextBlock.Number(), err)
	}
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()
	verifyMuHashParityAgainstFullFlatScan(t, label+"/post-insert-buffered", bc.buffer, nextBlock.Number(), nextBlock.Hash())

	return headNum, head.Hash(), scHead.Root
}

// runCleanOracleChain executes canonicalBlocks [1..K] from a fresh genesis in
// memory and returns the ground-truth (headHash, MuHash3072 root, aliceBalance).
func runCleanOracleChain(t *testing.T, genesis *params.Genesis, cfg *params.ChainConfig, canonicalBlocks []*types.Block, alice tcommon.Address) (tcommon.Hash, tcommon.Hash, int64) {
	t.Helper()
	mem := ethrawdb.NewMemoryDatabase()
	defer mem.Close()
	if _, _, err := SetupGenesisBlock(mem, genesis); err != nil {
		t.Fatalf("oracle SetupGenesisBlock: %v", err)
	}
	bc, err := NewBlockChain(mem, state.NewDatabase(mem), cfg)
	if err != nil {
		t.Fatalf("oracle NewBlockChain: %v", err)
	}
	defer bc.Close()

	for _, b := range canonicalBlocks {
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("oracle InsertBlock(%d): %v", b.Number(), err)
		}
	}
	head := bc.CurrentBlock()
	root := bc.HeadStateRoot()
	verifyMuHashParityAgainstFullFlatScan(t, "oracle", bc.buffer, head.Number(), head.Hash())

	sdb, err := bc.openState(root)
	if err != nil {
		t.Fatalf("oracle openState: %v", err)
	}
	return head.Hash(), root, sdb.GetBalance(alice)
}

// TestPowerLoss_DirectHistoryInterTierWindow captures CloneCrashImage snapshots
// at the exact inter-tier window inside DirectHistoryStore.Write() — immediately
// AFTER history/ WAL SyncKeyValue() completes and BEFORE chaindata/ hot.Write()
// executes (as well as across subsequent NoSync hot writes) — verifying clean
// recovery and MuHash3072 sc3-HEAD flat-state parity across sync and async_commit.
func TestPowerLoss_DirectHistoryInterTierWindow(t *testing.T) {
	for _, asyncMode := range []bool{false, true} {
		modeName := "sync_commit"
		if asyncMode {
			modeName = "async_commit"
		}
		t.Run(modeName, func(t *testing.T) {
			f := newCrashModelFixture(t, asyncMode)
			defer f.closeAll()

			// Capture crash images non-invasively right after EVERY history/ WAL
			// File.Sync() inside DirectHistoryStore mixed-batch flushes!
			var snapMu sync.Mutex
			var interTierCrashImages []vfs.FS
			f.fs.SetObserver(func(ev vfsfault.OpEvent) {
				if ev.Tier == vfsfault.TierHistory && (ev.Kind == vfsfault.OpFileSync || ev.Kind == vfsfault.OpFileSyncData) {
					snapMu.Lock()
					if len(interTierCrashImages) < 8 {
						interTierCrashImages = append(interTierCrashImages,
							f.fs.CloneCrashImage(vfsfault.DropAllUnsynced, 0),
						)
					}
					snapMu.Unlock()
				}
			})

			// Block 1 (w0): Deploy TVM counter contract + transfer to Alice.
			deployTx := makeModelCounterDeployTx(f.sender, "ModelVault", 101)
			b1 := makeModelBlock(f.bc.CurrentBlock(), 0, f.witnesses[0],
				deployTx,
				makeModelTransferTx(f.sender, f.alice, 1_000_000, 102),
			)
			if err := f.bc.InsertBlock(b1); err != nil {
				t.Fatalf("InsertBlock(1): %v", err)
			}
			f.bc.WaitForCommitSettled()
			deployInfo := rawdb.ReadTransactionInfo(f.bc.ChainDB(), deployTx.Hash().Bytes())
			if deployInfo == nil || len(deployInfo.GetContractAddress()) == 0 {
				t.Fatalf("contract deploy receipt missing at block 1: %v", deployInfo)
			}
			contractAddr := tcommon.BytesToAddress(deployInfo.GetContractAddress())

			// Block 2 (w1) & Block 3 (w2): Trigger SSTORE + transfers -> rotating
			// through all 3 witnesses advances solidified to 1, triggering FlushUpTo(1)!
			b2 := makeModelBlock(b1, 0, f.witnesses[1],
				makeModelCounterTriggerTx(f.sender, contractAddr, 500, 201),
				makeModelTransferTx(f.sender, f.alice, 2_000_000, 202),
			)
			if err := f.bc.InsertBlock(b2); err != nil {
				t.Fatalf("InsertBlock(2): %v", err)
			}
			b3 := makeModelBlock(b2, 0, f.witnesses[2],
				makeModelCounterTriggerTx(f.sender, contractAddr, 900, 301),
				makeModelTransferTx(f.alice, f.bob, 400_000, 302),
			)
			if err := f.bc.InsertBlock(b3); err != nil {
				t.Fatalf("InsertBlock(3): %v", err)
			}
			f.bc.WaitForCommitSettled()
			f.bc.WaitForFlushSettled()

			// Sync cut #1 to disk so durable sc3-HEAD advances to >= 1, then
			// advance solidified to 3 via Blocks 4 (w0) and 5 (w1) WITHOUT calling
			// hot SyncKeyValue, leaving solidified hot writes in volatile NoSync WAL!
			if err := f.dhs.SyncKeyValue(); err != nil {
				t.Fatalf("SyncKeyValue after block 3: %v", err)
			}
			b4 := makeModelBlock(b3, 0, f.witnesses[0],
				makeModelCounterTriggerTx(f.sender, contractAddr, 1300, 401),
			)
			b5 := makeModelBlock(b4, 0, f.witnesses[1],
				makeModelTransferTx(f.sender, f.bob, 750_000, 501),
			)
			for _, b := range []*types.Block{b4, b5} {
				if err := f.bc.InsertBlock(b); err != nil {
					t.Fatalf("InsertBlock(%d): %v", b.Number(), err)
				}
			}
			f.bc.WaitForCommitSettled()
			f.bc.WaitForFlushSettled()
			f.fs.SetObserver(nil)

			allBlocks := []*types.Block{b1, b2, b3, b4, b5}

			snapMu.Lock()
			captured := append([]vfs.FS(nil), interTierCrashImages...)
			snapMu.Unlock()
			if len(captured) == 0 {
				t.Fatal("expected at least one inter-tier history-sync crash snapshot")
			}

			// 1. Verify every inter-tier snapshot captured right after history/ Sync
			//    and before chaindata/ hot write!
			for idx, img := range captured {
				label := fmt.Sprintf("%s/inter-tier-hist-sync-%d", modeName, idx)
				recNum, recHash, recRoot := reopenAndVerifyCrashImage(t, label, img, f.cfg, f.witnesses[0], f.sender, f.bob)
				if recNum > uint64(len(allBlocks)) {
					t.Fatalf("[%s] unexpected recovered height %d", label, recNum)
				}
				wantHash, wantRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, allBlocks[:recNum], f.alice)
				if recHash != wantHash || recRoot != wantRoot {
					t.Fatalf("[%s] oracle mismatch at height %d: hash=%x/%x root=%x/%x",
						label, recNum, recHash, wantHash, recRoot, wantRoot)
				}
			}

			// 2. Verify DropAllUnsynced, every KeepVolatilePrefix(k), and 12 RandomUnsyncedSubset seeds.
			pending := f.fs.VolatileOpCount()
			if pending == 0 {
				t.Fatal("expected unsynced NoSync WAL operations in chaindata/")
			}
			for k := 0; k <= pending; k++ {
				img := f.fs.CloneCrashImage(vfsfault.KeepVolatilePrefix(k), 0)
				label := fmt.Sprintf("%s/keep-prefix-%d-of-%d", modeName, k, pending)
				recNum, recHash, recRoot := reopenAndVerifyCrashImage(t, label, img, f.cfg, f.witnesses[0], f.sender, f.bob)
				wantHash, wantRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, allBlocks[:recNum], f.alice)
				if recHash != wantHash || recRoot != wantRoot {
					t.Fatalf("[%s] oracle mismatch at height %d", label, recNum)
				}
			}
			for seed := int64(1); seed <= 12; seed++ {
				rng := rand.New(rand.NewSource(seed * 104729))
				img := f.fs.CloneCrashImage(vfsfault.RandomUnsyncedSubset(rng), seed)
				label := fmt.Sprintf("%s/random-subset-seed-%d", modeName, seed)
				recNum, recHash, recRoot := reopenAndVerifyCrashImage(t, label, img, f.cfg, f.witnesses[0], f.sender, f.bob)
				wantHash, wantRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, allBlocks[:recNum], f.alice)
				if recHash != wantHash || recRoot != wantRoot {
					t.Fatalf("[%s] oracle mismatch at height %d", label, recNum)
				}
			}
		})
	}
}

// TestPowerLoss_MetadataBatchBeforeCommitmentHeadSync tests power loss after
// writeBlockMetadataBatch has written NoSync block/receipt/tx-lookup rows for
// unsolidified blocks S+1..S+4 into chaindata/ WAL while sc3-HEAD and flat state
// remain unflushed in blockbuffer, verifying orphan metadata cleanup and
// conflict-free fork replacement after crash recovery.
func TestPowerLoss_MetadataBatchBeforeCommitmentHeadSync(t *testing.T) {
	for _, asyncMode := range []bool{false, true} {
		modeName := "sync_commit"
		if asyncMode {
			modeName = "async_commit"
		}
		t.Run(modeName, func(t *testing.T) {
			f := newCrashModelFixture(t, asyncMode)
			defer f.closeAll()

			// Solidify Block 1 by rotating w0 -> w1 -> w2 across Blocks 1..3, and sync!
			b1 := makeModelBlock(f.bc.CurrentBlock(), 0, f.witnesses[0],
				makeModelCounterDeployTx(f.sender, "MetaProbe", 11),
				makeModelTransferTx(f.sender, f.alice, 3_000_000, 12),
			)
			b2 := makeModelBlock(b1, 0, f.witnesses[1], makeModelTransferTx(f.sender, f.alice, 1_000_000, 21))
			b3 := makeModelBlock(b2, 0, f.witnesses[2], makeModelTransferTx(f.sender, f.bob, 1_000_000, 31))
			for _, b := range []*types.Block{b1, b2, b3} {
				if err := f.bc.InsertBlock(b); err != nil {
					t.Fatalf("InsertBlock(%d): %v", b.Number(), err)
				}
			}
			f.bc.WaitForCommitSettled()
			f.bc.WaitForFlushSettled()
			if err := f.dhs.SyncKeyValue(); err != nil {
				t.Fatalf("SyncKeyValue solidified=1: %v", err)
			}

			// Produce Blocks 4, 5, 6 with w2 (NOT w0!) so witness latest blocks become
			// [w0=1, w1=2, w2=6] -> solidified = min(1, 2, 6) = 1 (strictly pinned at 1!).
			// Blocks 2..6 sit in blockbuffer (unflushed), while writeBlockMetadataBatch
			// has written b-, bh-, bnh-, bsr-, tib-, tx- for 2..6 to chaindata/ NoSync WAL!
			reusableTx := makeModelTransferTx(f.sender, f.bob, 888_888, 4444)
			b4 := makeModelBlock(b3, 0, f.witnesses[2], reusableTx)
			b5 := makeModelBlock(b4, 0, f.witnesses[2], makeModelTransferTx(f.alice, f.bob, 250_000, 5555))
			b6 := makeModelBlock(b5, 0, f.witnesses[2], makeModelTransferTx(f.sender, f.alice, 500_000, 6666))
			for _, b := range []*types.Block{b4, b5, b6} {
				if err := f.bc.InsertBlock(b); err != nil {
					t.Fatalf("InsertBlock(%d): %v", b.Number(), err)
				}
			}
			f.bc.WaitForCommitSettled()
			f.bc.WaitForFlushSettled()

			pending := f.fs.VolatileOpCount()
			if pending == 0 {
				t.Fatal("expected volatile writeBlockMetadataBatch ops above durable sc3-HEAD")
			}

			// Across DropAllUnsynced and EVERY KeepVolatilePrefix(0..pending):
			// durable sc3-HEAD is at Block 1 (since solidified=1!), while prefix k > 0
			// retains orphaned writeBlockMetadataBatch rows for Blocks 4..6 on disk!
			for _, k := range []int{0, 1, pending / 2, pending} {
				img := f.fs.CloneCrashImage(vfsfault.KeepVolatilePrefix(k), 0)
				label := fmt.Sprintf("%s/orphan-meta-prefix-%d", modeName, k)
				recNum, _, _ := reopenAndVerifyCrashImage(t, label, img, f.cfg, f.witnesses[0], f.sender, f.bob)
				if recNum != 1 {
					t.Fatalf("[%s] recovered head = %d, want solidified head 1", label, recNum)
				}

				// Furthermore: reopen a fresh clone at k=pending (maximum orphaned metadata on disk)
				// and import an ALTERNATE branch at Block 2' that includes reusableTx (from crashed b4)!
				// If cleanupOrphanedMetadataAboveHead missed tx-, this would fail with ErrDuplicateTransaction!
				if k == pending {
					altImg := f.fs.CloneCrashImage(vfsfault.KeepVolatilePrefix(k), 0)
					hotAlt, err := vfsfault.OpenPebbleStore(altImg, modelChainDataDir)
					if err != nil {
						t.Fatal(err)
					}
					histAlt, err := vfsfault.OpenPebbleStore(altImg, modelHistoryDir)
					if err != nil {
						hotAlt.Close()
						t.Fatal(err)
					}
					dhsAlt := rawdb.NewDirectHistoryStore(hotAlt, histAlt)
					bcAlt, err := NewBlockChain(dhsAlt, state.NewDatabase(rawdb.WrapKeyValueStore(dhsAlt)), f.cfg)
					if err != nil {
						dhsAlt.Close()
						t.Fatalf("reopen for alt-branch tx reuse check: %v", err)
					}
					altB2 := makeModelBlock(bcAlt.CurrentBlock(), 300, f.witnesses[1], reusableTx)
					if err := bcAlt.InsertBlock(altB2); err != nil {
						bcAlt.Close()
						dhsAlt.Close()
						t.Fatalf("[%s] re-including tx from crashed unsolidified block 4 at alt block 2 failed: %v", label, err)
					}
					verifyMuHashParityAgainstFullFlatScan(t, label+"/alt-reuse", bcAlt.buffer, 2, altB2.Hash())
					_ = bcAlt.Close()
					_ = dhsAlt.Close()
				}
			}
		})
	}
}

// TestPowerLoss_SwitchForkShallowDeepAndSolidify exercises shallow (depth-2) and
// deep (depth-5) switchFork reorgs with contract deployment/SSTORE + transfers
// followed by solidification flushes over FaultInjectingFS, asserting clean
// recovery and MuHash3072 sc3-HEAD flat-state parity at every crash cut.
func TestPowerLoss_SwitchForkShallowDeepAndSolidify(t *testing.T) {
	for _, asyncMode := range []bool{false, true} {
		modeName := "sync_commit"
		if asyncMode {
			modeName = "async_commit"
		}
		t.Run(modeName, func(t *testing.T) {
			f := newCrashModelFixture(t, asyncMode)
			defer f.closeAll()

			// Common prefix: Block 1 (w0), Block 2 (w1), Block 3 (w2) -> solidified = 1!
			deployCommon := makeModelCounterDeployTx(f.sender, "SharedContract", 10)
			c1 := makeModelBlock(f.bc.CurrentBlock(), 0, f.witnesses[0],
				deployCommon,
				makeModelTransferTx(f.sender, f.alice, 5_000_000, 11),
			)
			if err := f.bc.InsertBlock(c1); err != nil {
				t.Fatalf("InsertBlock(c1): %v", err)
			}
			f.bc.WaitForCommitSettled()
			cAddr := tcommon.BytesToAddress(rawdb.ReadTransactionInfo(f.bc.ChainDB(), deployCommon.Hash().Bytes()).GetContractAddress())

			c2 := makeModelBlock(c1, 0, f.witnesses[1], makeModelCounterTriggerTx(f.sender, cAddr, 100, 20))
			c3 := makeModelBlock(c2, 0, f.witnesses[2], makeModelTransferTx(f.sender, f.bob, 1_000_000, 30))
			for _, b := range []*types.Block{c2, c3} {
				if err := f.bc.InsertBlock(b); err != nil {
					t.Fatalf("InsertBlock(%d): %v", b.Number(), err)
				}
			}
			f.bc.WaitForCommitSettled()
			f.bc.WaitForFlushSettled()
			if err := f.dhs.SyncKeyValue(); err != nil {
				t.Fatal(err)
			}

			// 1. Shallow reorg (depth 2 off c3):
			//    Branch A: a4, a5 (by w0 only -> solidified stays 1).
			a4 := makeModelBlock(c3, 0, f.witnesses[0],
				makeModelCounterTriggerTx(f.sender, cAddr, 444, 401),
				makeModelTransferTx(f.sender, f.alice, 111_000, 402),
			)
			a5 := makeModelBlock(a4, 0, f.witnesses[0],
				makeModelCounterDeployTx(f.sender, "OrphanOnlyA", 501),
			)
			for _, b := range []*types.Block{a4, a5} {
				if err := f.bc.InsertBlock(b); err != nil {
					t.Fatalf("insert shallow A%d: %v", b.Number(), err)
				}
			}

			//    Branch B (depth 2 -> overtakes at b6, all by w0 so solidified STILL 1,
			//    allowing a subsequent deep 5-block reorg off c2!):
			b4 := makeModelBlock(c3, 300, f.witnesses[0],
				makeModelCounterTriggerTx(f.sender, cAddr, 777, 1401),
				makeModelTransferTx(f.sender, f.bob, 222_000, 1402),
			)
			b5 := makeModelBlock(b4, 300, f.witnesses[0], makeModelTransferTx(f.alice, f.bob, 50_000, 1501))
			b6 := makeModelBlock(b5, 300, f.witnesses[0], makeModelCounterTriggerTx(f.sender, cAddr, 888, 1601))
			for _, b := range []*types.Block{b4, b5, b6} {
				if err := f.bc.InsertBlock(b); err != nil {
					t.Fatalf("insert shallow B%d: %v", b.Number(), err)
				}
			}
			f.bc.WaitForCommitSettled()
			if f.bc.CurrentBlock().Hash() != b6.Hash() {
				t.Fatalf("shallow switchFork did not switch to b6: head=%x", f.bc.CurrentBlock().Hash())
			}
			verifyMuHashParityAgainstFullFlatScan(t, modeName+"/after-shallow-reorg-live", f.bc.buffer, 6, b6.Hash())

			// Crash right after shallow switchFork (before solidify advances):
			imgAfterShallow := f.fs.CloneCrashImage(vfsfault.DropAllUnsynced, 0)
			recNum, _, _ := reopenAndVerifyCrashImage(t, modeName+"/crash-after-shallow-reorg", imgAfterShallow, f.cfg, f.witnesses[0], f.sender, f.bob)
			if recNum != 1 {
				t.Fatalf("expected durable head 1 after unsolidified shallow reorg crash, got %d", recNum)
			}

			// 2. Deep 5-block reorg off c2 (dropping c3, b4, b5, b6 -> 4 blocks dropped,
			//    5 blocks d3..d7 applied, AND rotating witnesses w0, w1, w2 on d5..d7 so
			//    solidified jumps from 1 -> 5 on Branch D, flushing Branch D to Pebble!):
			var midReorgSolidifyImages []vfs.FS
			var obsMu sync.Mutex
			f.fs.SetObserver(func(ev vfsfault.OpEvent) {
				if ev.Tier == vfsfault.TierHistory && (ev.Kind == vfsfault.OpFileSync || ev.Kind == vfsfault.OpFileSyncData) {
					obsMu.Lock()
					midReorgSolidifyImages = append(midReorgSolidifyImages, f.fs.CloneCrashImage(vfsfault.DropAllUnsynced, 0))
					obsMu.Unlock()
				}
			})

			d3 := makeModelBlock(c2, 600, f.witnesses[0],
				makeModelCounterDeployTx(f.sender, "WinnerContractD", 2301),
				makeModelTransferTx(f.sender, f.alice, 900_000, 2302),
			)
			d4 := makeModelBlock(d3, 600, f.witnesses[0], makeModelCounterTriggerTx(f.sender, cAddr, 3333, 2401))
			d5 := makeModelBlock(d4, 600, f.witnesses[0], makeModelTransferTx(f.alice, f.bob, 333_000, 2501))
			d6 := makeModelBlock(d5, 600, f.witnesses[1], makeModelCounterTriggerTx(f.sender, cAddr, 4444, 2601))
			d7 := makeModelBlock(d6, 600, f.witnesses[2], makeModelTransferTx(f.sender, f.bob, 444_000, 2701))
			for _, b := range []*types.Block{d3, d4, d5, d6, d7} {
				if err := f.bc.InsertBlock(b); err != nil {
					t.Fatalf("insert deep D%d: %v", b.Number(), err)
				}
			}
			f.bc.WaitForCommitSettled()
			f.bc.WaitForFlushSettled()
			f.fs.SetObserver(nil)

			if f.bc.CurrentBlock().Hash() != d7.Hash() {
				t.Fatalf("deep switchFork did not switch to d7: head=%x", f.bc.CurrentBlock().Hash())
			}
			canonicalD := []*types.Block{c1, c2, d3, d4, d5, d6, d7}
			wantHash7, wantRoot7, wantAlice7 := runCleanOracleChain(t, f.genesis, f.cfg, canonicalD, f.alice)
			verifyMuHashParityAgainstFullFlatScan(t, modeName+"/after-deep-reorg-live", f.bc.buffer, 7, d7.Hash())
			if f.bc.HeadStateRoot() != wantRoot7 || d7.Hash() != wantHash7 {
				t.Fatalf("deep switchFork live root %x != clean from-genesis oracle %x", f.bc.HeadStateRoot(), wantRoot7)
			}
			sdb7, err := f.bc.openState(f.bc.HeadStateRoot())
			if err != nil || sdb7.GetBalance(f.alice) != wantAlice7 {
				t.Fatalf("deep switchFork Alice balance = %d (err=%v), want %d", sdb7.GetBalance(f.alice), err, wantAlice7)
			}

			// Verify mid-solidify history-sync snapshot(s), every KeepVolatilePrefix(k),
			// and 16 RandomUnsyncedSubset crash images!
			obsMu.Lock()
			midSnaps := append([]vfs.FS(nil), midReorgSolidifyImages...)
			obsMu.Unlock()
			for idx, img := range midSnaps {
				label := fmt.Sprintf("%s/deep-reorg-mid-hist-sync-%d", modeName, idx)
				recNum, recHash, recRoot := reopenAndVerifyCrashImage(t, label, img, f.cfg, f.witnesses[0], f.sender, f.bob)
				oHash, oRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, canonicalD[:recNum], f.alice)
				if recHash != oHash || recRoot != oRoot {
					t.Fatalf("[%s] mismatch against canonicalD[:%d] oracle", label, recNum)
				}
			}

			pending := f.fs.VolatileOpCount()
			var maxRecovered uint64
			for k := 0; k <= pending; k++ {
				img := f.fs.CloneCrashImage(vfsfault.KeepVolatilePrefix(k), 0)
				label := fmt.Sprintf("%s/deep-reorg-prefix-%d-of-%d", modeName, k, pending)
				recNum, recHash, recRoot := reopenAndVerifyCrashImage(t, label, img, f.cfg, f.witnesses[0], f.sender, f.bob)
				if recNum > maxRecovered {
					maxRecovered = recNum
				}
				oHash, oRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, canonicalD[:recNum], f.alice)
				if recHash != oHash || recRoot != oRoot {
					t.Fatalf("[%s] mismatch against canonicalD[:%d] oracle: got %x want %x", label, recNum, recRoot, oRoot)
				}
			}
			// On d5(w0), d6(w1), d7(w2), solidified reached 5 on Branch D, so full
			// volatile prefix MUST recover Branch D at height 5!
			if maxRecovered < 5 {
				t.Fatalf("[%s] expected solidified post-reorg recovery to reach >= 5, got %d", modeName, maxRecovered)
			}

			for seed := int64(1); seed <= 16; seed++ {
				rng := rand.New(rand.NewSource(seed * 65537))
				img := f.fs.CloneCrashImage(vfsfault.RandomUnsyncedSubset(rng), seed)
				label := fmt.Sprintf("%s/deep-reorg-rand-%d", modeName, seed)
				recNum, recHash, recRoot := reopenAndVerifyCrashImage(t, label, img, f.cfg, f.witnesses[0], f.sender, f.bob)
				oHash, oRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, canonicalD[:recNum], f.alice)
				if recHash != oHash || recRoot != oRoot {
					t.Fatalf("[%s] mismatch against canonicalD[:%d] oracle", label, recNum)
				}
			}
		})
	}
}

// TestConsistencyModel_BFS_StateMachineCoherence is a compact state-machine
// Breadth-First Search (BFS) model checker analogous to ethrex's
// EngineApiAndReorgCoherence suite, systematically exploring multi-step
// combinations of canonical extension, sub-threshold side forks, overtaking
// switchFork reorgs, witness-driven solidification flushes, finality-fence
// rejections, durable sync barriers, and power-loss crash/recovery over
// async_commit + blockbuffer + DirectHistoryStore + FaultInjectingFS.
func TestConsistencyModel_BFS_StateMachineCoherence(t *testing.T) {
	type bfsAction uint8
	const (
		actExtendA bfsAction = iota
		actSideForkB
		actOvertakeB
		actSolidifyCanonical
		actSyncDurable
	)
	actionNames := [...]string{
		actExtendA:           "ExtendA",
		actSideForkB:         "SideForkB",
		actOvertakeB:         "OvertakeB",
		actSolidifyCanonical: "SolidifyCanonical",
		actSyncDurable:       "SyncDurable",
	}

	type bfsNode struct {
		trace []bfsAction
		aLen  int
		bLen  int
		onB   bool
		solid bool
	}

	// BFS queue up to depth 4 over valid protocol transitions.
	const maxDepth = 4
	queue := []bfsNode{{}}
	var visited []bfsNode

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		visited = append(visited, cur)
		if len(cur.trace) >= maxDepth {
			continue
		}

		// Transition 1: Extend branch A (when still on A and not yet solidified past fork root).
		if !cur.onB && cur.aLen < 3 {
			next := cur
			next.trace = append(append([]bfsAction(nil), cur.trace...), actExtendA)
			next.aLen++
			queue = append(queue, next)
		}
		// Transition 2: Insert sub-threshold side-fork B block (bLen <= aLen) when unsolidified.
		if !cur.solid && !cur.onB && cur.aLen >= 1 && cur.bLen < cur.aLen {
			next := cur
			next.trace = append(append([]bfsAction(nil), cur.trace...), actSideForkB)
			next.bLen++
			queue = append(queue, next)
		}
		// Transition 3: Overtake canonical A with longer branch B -> triggers switchFork!
		if !cur.solid && !cur.onB && cur.aLen >= 1 && cur.aLen <= 2 {
			next := cur
			next.trace = append(append([]bfsAction(nil), cur.trace...), actOvertakeB)
			next.bLen = cur.aLen + 1
			next.onB = true
			queue = append(queue, next)
		}
		// Transition 4: Rotate witnesses w1 + w2 on active canonical tip to advance solidified & flush!
		if !cur.solid && (cur.aLen >= 1 || cur.onB) {
			next := cur
			next.trace = append(append([]bfsAction(nil), cur.trace...), actSolidifyCanonical)
			next.solid = true
			queue = append(queue, next)
		}
		// Transition 5: Explicit durable disk sync barrier.
		if len(cur.trace) > 0 && cur.trace[len(cur.trace)-1] != actSyncDurable {
			next := cur
			next.trace = append(append([]bfsAction(nil), cur.trace...), actSyncDurable)
			queue = append(queue, next)
		}
	}

	if len(visited) < 25 {
		t.Fatalf("BFS state space unexpectedly small: %d nodes", len(visited))
	}

	// Execute every non-empty reachable BFS trace on real BlockChain + async_commit
	// + FaultInjectingFS, checking live + crash-recovery MuHash3072 & oracle invariants!
	checkedTraces := 0
	for idx, node := range visited {
		if len(node.trace) == 0 {
			continue
		}
		checkedTraces++
		asyncCommit := idx%2 == 1
		f := newCrashModelFixture(t, asyncCommit)

		var traceDesc bytes.Buffer
		for i, a := range node.trace {
			if i > 0 {
				traceDesc.WriteString("->")
			}
			traceDesc.WriteString(actionNames[a])
		}
		label := fmt.Sprintf("bfs#%d[async=%t](%s)", idx, asyncCommit, traceDesc.String())

		// Pre-build deterministic Root Block 1 (by w0) so forks A and B branch above height 1,
		// and pre-deploy a contract at Block 1 so all branches mutate contract storage too.
		deployTx := makeModelCounterDeployTx(f.sender, "BFSVault", 10)
		root1 := makeModelBlock(f.bc.CurrentBlock(), 0, f.witnesses[0],
			deployTx,
			makeModelTransferTx(f.sender, f.alice, 1_000_000, 11),
		)
		if err := f.bc.InsertBlock(root1); err != nil {
			f.closeAll()
			t.Fatalf("[%s] InsertBlock(root1): %v", label, err)
		}
		f.bc.WaitForCommitSettled()
		cAddr := tcommon.BytesToAddress(rawdb.ReadTransactionInfo(f.bc.ChainDB(), deployTx.Hash().Bytes()).GetContractAddress())

		chainA := []*types.Block{root1}
		chainB := []*types.Block{root1}
		canonical := []*types.Block{root1}
		onBranchB := false

		nextABlock := func() *types.Block {
			parent := chainA[len(chainA)-1]
			step := int64(len(chainA))
			b := makeModelBlock(parent, 0, f.witnesses[0],
				makeModelCounterTriggerTx(f.sender, cAddr, 100*step, 1000+step),
				makeModelTransferTx(f.sender, f.alice, 10_000*step, 2000+step),
			)
			chainA = append(chainA, b)
			return b
		}
		nextBBlock := func() *types.Block {
			parent := chainB[len(chainB)-1]
			step := int64(len(chainB))
			b := makeModelBlock(parent, 600, f.witnesses[0],
				makeModelCounterTriggerTx(f.sender, cAddr, 700*step, 5000+step),
				makeModelTransferTx(f.sender, f.bob, 30_000*step, 6000+step),
			)
			chainB = append(chainB, b)
			return b
		}

		for _, act := range node.trace {
			switch act {
			case actExtendA:
				blk := nextABlock()
				if err := f.bc.InsertBlock(blk); err != nil {
					f.closeAll()
					t.Fatalf("[%s] ExtendA(%d): %v", label, blk.Number(), err)
				}
				canonical = append([]*types.Block(nil), chainA...)

			case actSideForkB:
				prevHead := f.bc.CurrentBlock().Hash()
				blk := nextBBlock()
				if err := f.bc.InsertBlock(blk); err != nil {
					f.closeAll()
					t.Fatalf("[%s] SideForkB(%d): %v", label, blk.Number(), err)
				}
				f.bc.WaitForCommitSettled()
				// Sub-threshold side fork MUST NOT displace canonical head!
				if f.bc.CurrentBlock().Hash() != prevHead {
					f.closeAll()
					t.Fatalf("[%s] sub-threshold SideForkB displaced canonical head", label)
				}

			case actOvertakeB:
				for len(chainB) <= len(chainA) {
					blk := nextBBlock()
					if err := f.bc.InsertBlock(blk); err != nil {
						f.closeAll()
						t.Fatalf("[%s] OvertakeB(%d): %v", label, blk.Number(), err)
					}
				}
				onBranchB = true
				canonical = append([]*types.Block(nil), chainB...)

			case actSolidifyCanonical:
				tip := canonical[len(canonical)-1]
				s1 := makeModelBlock(tip, 0, f.witnesses[1], makeModelCounterTriggerTx(f.sender, cAddr, 91, 9001))
				s2 := makeModelBlock(s1, 0, f.witnesses[2], makeModelTransferTx(f.sender, f.alice, 77_000, 9002))
				for _, sb := range []*types.Block{s1, s2} {
					if err := f.bc.InsertBlock(sb); err != nil {
						f.closeAll()
						t.Fatalf("[%s] SolidifyCanonical(%d): %v", label, sb.Number(), err)
					}
				}
				canonical = append(canonical, s1, s2)
				if onBranchB {
					chainB = append(chainB, s1, s2)
				} else {
					chainA = append(chainA, s1, s2)
				}
				f.bc.WaitForCommitSettled()
				f.bc.WaitForFlushSettled()

				// Finality fence invariant: attempting an overtaking fork rooted strictly
				// below solidified (at solid-1, which remains in KhaosDB's [solid-1..head]
				// window so switchFork's finality fence is exercised directly!) MUST fail
				// with ErrForkBelowSolidified and leave canonical state + MuHash3072 untouched!
				solidNum := f.bc.cachedDynProps().LatestSolidifiedBlockNum()
				if solidNum <= 0 {
					f.closeAll()
					t.Fatalf("[%s] expected solidified > 0 after SolidifyCanonical, got %d", label, solidNum)
				}
				preRoot := f.bc.HeadStateRoot()
				preHead := f.bc.CurrentBlock().Hash()
				illegalAnchor := f.bc.genesisBlock
				if solidNum > 1 {
					illegalAnchor = canonical[solidNum-2] // height == solidNum - 1 < solidNum
				}
				illegalCur := illegalAnchor
				var illegalErr error
				for h := int(illegalAnchor.Number()) + 1; h <= len(canonical)+1; h++ {
					illegalCur = makeModelBlock(illegalCur, 1200, f.witnesses[0],
						makeModelTransferTx(f.sender, f.bob, int64(h*500), int64(80_000+h)),
					)
					if err := f.bc.InsertBlock(illegalCur); err != nil {
						illegalErr = err
						break
					}
				}
				if !errors.Is(illegalErr, ErrForkBelowSolidified) {
					f.closeAll()
					t.Fatalf("[%s] below-solidified fork (anchor=%d < solid=%d) err = %v, want ErrForkBelowSolidified",
						label, illegalAnchor.Number(), solidNum, illegalErr)
				}
				if f.bc.CurrentBlock().Hash() != preHead || f.bc.HeadStateRoot() != preRoot {
					f.closeAll()
					t.Fatalf("[%s] rejected below-solidified fork mutated canonical head or MuHash root", label)
				}

			case actSyncDurable:
				f.bc.WaitForCommitSettled()
				f.bc.WaitForFlushSettled()
				if err := f.dhs.SyncKeyValue(); err != nil {
					f.closeAll()
					t.Fatalf("[%s] SyncKeyValue: %v", label, err)
				}
			}
		}

		f.bc.WaitForCommitSettled()
		f.bc.WaitForFlushSettled()

		// Invariant A: Live canonical state matches clean linear from-genesis oracle
		// AND live BufferedDB sc3-HEAD matches full flat-state scan!
		wantTip := canonical[len(canonical)-1]
		if f.bc.CurrentBlock().Hash() != wantTip.Hash() {
			f.closeAll()
			t.Fatalf("[%s] live head %x != expected canonical tip %x (num=%d/%d)",
				label, f.bc.CurrentBlock().Hash(), wantTip.Hash(), f.bc.CurrentBlock().Number(), wantTip.Number())
		}
		verifyMuHashParityAgainstFullFlatScan(t, label+"/live", f.bc.buffer, wantTip.Number(), wantTip.Hash())
		oHash, oRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, canonical, f.alice)
		if f.bc.HeadStateRoot() != oRoot || wantTip.Hash() != oHash {
			f.closeAll()
			t.Fatalf("[%s] live MuHash root %x != clean oracle %x", label, f.bc.HeadStateRoot(), oRoot)
		}

		// Invariant B: Power-loss crash images (DropAllUnsynced + RandomUnsyncedSubset)
		// reopen cleanly, pass full flat-state MuHash3072 scan parity, and match
		// canonical[:recoveredNum] oracle!
		for _, cm := range []struct {
			name string
			mode vfsfault.CrashMode
			seed int64
		}{
			{"drop_unsynced", vfsfault.DropAllUnsynced, 0},
			{"rand_subset", vfsfault.RandomUnsyncedSubset(rand.New(rand.NewSource(int64(idx*997 + 17)))), int64(idx + 1)},
		} {
			img := f.fs.CloneCrashImage(cm.mode, cm.seed)
			recNum, recHash, recRoot := reopenAndVerifyCrashImage(
				t, label+"/"+cm.name, img, f.cfg, f.witnesses[0], f.sender, f.bob,
			)
			prefixHash, prefixRoot, _ := runCleanOracleChain(t, f.genesis, f.cfg, canonical[:recNum], f.alice)
			if recHash != prefixHash || recRoot != prefixRoot {
				f.closeAll()
				t.Fatalf("[%s/%s] crash-recovered root at %d (%x) != canonical[:%d] oracle (%x)",
					label, cm.name, recNum, recRoot, recNum, prefixRoot)
			}
		}

		f.closeAll()
	}

	t.Logf("BFS coherence model verified %d distinct multi-tier protocol traces (sync + async_commit)", checkedTraces)
}

// TestPowerLoss_DirectHistoryUnfinalizedFlushAlternateBranchProbe probes the
// exact inter-tier power-cut window during an unfinalized DirectHistoryStore
// flush (e.g., graceful Close without SetFlushSolidifiedOnClose or 1-SR devnet
// where solidified==head): power cuts right AFTER history/ WAL SyncKeyValue()
// persists StateTxRange + StateDomainChange rows for blocks 2..3 and BEFORE
// chaindata/ hot WAL syncs sc3-HEAD beyond block 1.
func TestPowerLoss_DirectHistoryUnfinalizedFlushAlternateBranchProbe(t *testing.T) {
	f := newCrashModelFixture(t, false)
	defer f.closeAll()
	// Simulate non-solidified flush (e.g. default Close() without SetFlushSolidifiedOnClose).
	f.bc.SetFlushSolidifiedOnClose(false)

	// Block 1: fund Alice with 1,000,000 and solidify + sync Block 1.
	b1 := makeModelBlock(f.bc.CurrentBlock(), 0, f.witnesses[0],
		makeModelTransferTx(f.sender, f.alice, 1_000_000, 101),
	)
	if err := f.bc.InsertBlock(b1); err != nil {
		t.Fatal(err)
	}
	// Force Block 1 durable across both tiers.
	if err := f.bc.buffer.FlushUpTo(1, f.dhs); err != nil {
		t.Fatal(err)
	}
	if err := f.dhs.SyncKeyValue(); err != nil {
		t.Fatal(err)
	}

	// Blocks 2 and 3 (unsolidified, by w0): Alice receives +500,000 at Block 2
	// and +700,000 at Block 3 (writing scs- changesets for Alice at Block 2 & 3's txNums).
	b2 := makeModelBlock(b1, 0, f.witnesses[0],
		makeModelTransferTx(f.sender, f.alice, 500_000, 201),
	)
	b3 := makeModelBlock(b2, 0, f.witnesses[0],
		makeModelTransferTx(f.sender, f.alice, 700_000, 301),
	)
	for _, b := range []*types.Block{b2, b3} {
		if err := f.bc.InsertBlock(b); err != nil {
			t.Fatal(err)
		}
	}

	// Capture crash image RIGHT AFTER history/ WAL Sync() inside coalesced
	// FlushUpTo(3, dhs) (which merges layers 2 and 3 into one mixed DirectHistoryStore
	// batch, syncing BOTH B2 and B3 changesets to history/ before hot.Write() runs!),
	// BEFORE chaindata/ hot WAL is synced!
	var interTierImg vfs.FS
	f.fs.SetObserver(func(ev vfsfault.OpEvent) {
		if interTierImg == nil && ev.Tier == vfsfault.TierHistory && (ev.Kind == vfsfault.OpFileSync || ev.Kind == vfsfault.OpFileSyncData) {
			interTierImg = f.fs.CloneCrashImage(vfsfault.DropAllUnsynced, 0)
		}
	})
	if err := f.bc.buffer.FlushUpTo(3, f.dhs); err != nil {
		t.Fatal(err)
	}
	f.fs.SetObserver(nil)

	if interTierImg == nil {
		t.Fatal("failed to capture inter-tier history-synced / hot-unsynced crash image")
	}

	// Reopen on interTierImg: chaindata/ recovers cleanly to Block 1 (Alice = 1,000,000)!
	hotRec, err := vfsfault.OpenPebbleStore(interTierImg, modelChainDataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer hotRec.Close()
	histRec, err := vfsfault.OpenPebbleStore(interTierImg, modelHistoryDir)
	if err != nil {
		t.Fatal(err)
	}
	defer histRec.Close()
	dhsRec := rawdb.NewDirectHistoryStore(hotRec, histRec)
	defer dhsRec.Close()

	// Before NewBlockChain startup recovery runs, the crashed inter-tier image
	// holds durable history/ StateTxRange(2) ahead of hot chaindata/ head 1.
	_, orphanStr2BeforeRecovery, err := rawdb.ReadStateTxRange(dhsRec, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !orphanStr2BeforeRecovery {
		t.Fatal("expected pre-crash history/ to hold synced StateTxRange(2) before NewBlockChain recovery")
	}

	bcRec, err := NewBlockChain(dhsRec, state.NewDatabase(rawdb.WrapKeyValueStore(dhsRec)), f.cfg)
	if err != nil {
		t.Fatalf("NewBlockChain recovery: %v", err)
	}
	defer bcRec.Close()

	if bcRec.CurrentBlock().Number() != 1 {
		t.Fatalf("recovered head = %d, want 1", bcRec.CurrentBlock().Number())
	}
	verifyMuHashParityAgainstFullFlatScan(t, "unfinalized-inter-tier-recovered", dhsRec, 1, b1.Hash())

	// Startup cleanupOrphanedMetadataAboveHead -> CleanupOrphanedStateHistoryAbove
	// must purge orphaned history/ StateTxRange(2..3) above recovered head 1 so an
	// alternate branch B2', B3' (touching only Bob, NEVER touching Alice, so Alice's
	// true balance stays 1,000,000 at 1, 2', 3') sees zero pre-crash history leakage.
	_, orphanStr2AfterRecovery, err := rawdb.ReadStateTxRange(dhsRec, 2)
	if err != nil {
		t.Fatal(err)
	}
	if orphanStr2AfterRecovery {
		t.Fatal("expected NewBlockChain startup recovery to purge orphaned StateTxRange(2) above head 1")
	}

	b2Alt := makeModelBlock(b1, 900, f.witnesses[1],
		makeModelTransferTx(f.sender, f.bob, 111_000, 1201),
	)
	b3Alt := makeModelBlock(b2Alt, 900, f.witnesses[2],
		makeModelTransferTx(f.sender, f.bob, 222_000, 1301),
	)
	b4Alt := makeModelBlock(b3Alt, 900, f.witnesses[0],
		makeModelTransferTx(f.sender, f.bob, 333_000, 1401),
	)
	for _, b := range []*types.Block{b2Alt, b3Alt, b4Alt} {
		if err := bcRec.InsertBlock(b); err != nil {
			t.Fatalf("insert alt block %d: %v", b.Number(), err)
		}
	}
	bcRec.WaitForCommitSettled()
	bcRec.WaitForFlushSettled()

	// Latest flat state + MuHash3072 sc3-HEAD at Block 4' MUST be 100% intact (Alice = 1,000,000).
	verifyMuHashParityAgainstFullFlatScan(t, "alt-branch-head4", bcRec.buffer, 4, b4Alt.Hash())
	sdb4, err := bcRec.openState(bcRec.HeadStateRoot())
	if err != nil || sdb4.GetBalance(f.alice) != 1_000_000 {
		t.Fatalf("latest Alice balance at B4' = %d (err=%v), want 1,000,000", sdb4.GetBalance(f.alice), err)
	}

	// Verify historical AccountAt(Alice, 1..3') through PersistentHistoryReader
	// returns exact canonical balance 1,000,000 with zero leakage from pre-crash
	// orphaned history/ rows!
	if err := bcRec.buffer.FlushUpTo(4, dhsRec); err != nil {
		t.Fatal(err)
	}
	histReader := state.NewPersistentHistoryReader(dhsRec, nil, 4)
	for _, qBlock := range []uint64{1, 2, 3} {
		accAt, histErr := histReader.AccountAt(f.alice, qBlock)
		if histErr != nil {
			t.Fatalf("AccountAt(Alice, %d') err: %v", qBlock, histErr)
		}
		if accAt == nil || accAt.Balance() != 1_000_000 {
			t.Fatalf("AccountAt(Alice, %d') = %v, want 1,000,000 (no pre-crash history leakage)", qBlock, accAt)
		}
	}
}
