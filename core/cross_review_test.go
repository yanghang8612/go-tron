package core

import (
	"crypto/ecdsa"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	params "github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// TestCrossReview_DoubleShutdownSolidOnlyPreservesDurableHead verifies
// opus-storage P0-1 / codex Core #1: on a multi-SR node with
// flushSolidifiedOnClose=true, if the node restarts from a durable commitment
// head S whose stored DP reports an earlier solid height S' < S, a second
// orderly Close() must NOT delete metadata for S (so a third startup succeeds).
func TestCrossReview_DoubleShutdownSolidOnlyPreservesDurableHead(t *testing.T) {
	keys := make([]*ecdsa.PrivateKey, 3)
	addrs := make([]tcommon.Address, 3)
	witnesses := make([]params.GenesisWitness, 3)
	accounts := make([]params.GenesisAccount, 3)
	for i := 0; i < 3; i++ {
		k, err := crypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = k
		addrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
		witnesses[i] = params.GenesisWitness{Address: addrs[i], VoteCount: int64(100 - i), URL: "http://sr"}
		accounts[i] = params.GenesisAccount{Address: addrs[i], Balance: 100_000_000}
	}

	diskdb := ethrawdb.NewMemoryDatabase()
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  accounts,
		Witnesses: witnesses,
		DynamicProperties: map[string]int64{
			"maintenance_time_interval": 21_600_000,
			"next_maintenance_time":     21_600_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc1, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), genesis.Config)
	if err != nil {
		t.Fatal(err)
	}
	engine1 := dpos.New(bc1)
	bc1.SetEngine(engine1)

	// Produce 6 blocks across the 3 SRs so solid advances (to ~4) while head=6.
	pool := txpool.New()
	keyByAddr := map[tcommon.Address]*ecdsa.PrivateKey{
		addrs[0]: keys[0], addrs[1]: keys[1], addrs[2]: keys[2],
	}
	for i := 1; i <= 6; i++ {
		ts := int64(i) * int64(params.BlockProducedInterval)
		head := bc1.CurrentBlock()
		slot := dpos.SlotForTime(ts, head.Timestamp(), 0, false, 2)
		w, err := engine1.GetScheduledWitness(slot)
		if err != nil {
			t.Fatalf("slot %d: %v", i, err)
		}
		res, err := BuildBlock(bc1, pool, w, ts)
		if err != nil {
			t.Fatalf("build %d: %v", i, err)
		}
		if err := SignBlock(res.Block, keyByAddr[w]); err != nil {
			t.Fatal(err)
		}
		if err := bc1.InsertBlock(res.Block); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	// First Close() with solid-only enabled flushes up to solid S (e.g. 4).
	bc1.SetFlushSolidifiedOnClose(true)
	if err := bc1.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	// Reopen: stored DP at S has solid S' < S! Immediately Close() again.
	bc2, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), genesis.Config)
	if err != nil {
		t.Fatalf("second startup: %v", err)
	}
	headAfterFirstClose := bc2.CurrentBlock().Number()
	bc2.SetFlushSolidifiedOnClose(true)
	if err := bc2.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Third startup MUST succeed at the exact same durable head!
	bc3, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), genesis.Config)
	if err != nil {
		t.Fatalf("third startup failed after double solid-only Close: %v", err)
	}
	defer bc3.Close()
	if got := bc3.CurrentBlock().Number(); got != headAfterFirstClose {
		t.Fatalf("third startup head = %d, want %d", got, headAfterFirstClose)
	}
}

// TestCrossReview_UnauthenticatedHeaderDoesNotTriggerObserveBlock verifies
// opus-storage P0-3 / codex Core #5: a forged block claiming a victim SR's
// witness_address with an invalid signature must NOT invoke blockReceivedHooks
// (preventing remote 81s DUP_WITNESS production DoS).
func TestCrossReview_UnauthenticatedHeaderDoesNotTriggerObserveBlock(t *testing.T) {
	bc, _, err := setupVerifyChain(t)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	victimSR := bc.ActiveWitnesses()[0]
	attackerKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}

	var hookCalls atomic.Int32
	bc.AddBlockReceivedHook(func(*types.Block) {
		hookCalls.Add(1)
	})

	forged := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				ParentHash:     bc.CurrentBlock().Hash().Bytes(),
				Timestamp:      int64(params.BlockProducedInterval),
				WitnessAddress: victimSR.Bytes(),
				Version:        params.BlockVersion,
			},
		},
	})
	if err := SignBlock(forged, attackerKey); err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(forged); err == nil {
		t.Fatal("expected forged block to be rejected")
	}
	if got := hookCalls.Load(); got != 0 {
		t.Fatalf("blockReceivedHook fired %d times on unauthenticated block, want 0", got)
	}
}

type failingKeyGetDB struct {
	ethdb.Database
	failKey []byte
	failErr error
}

func (db *failingKeyGetDB) Get(key []byte) ([]byte, error) {
	if db.failErr != nil && string(key) == string(db.failKey) {
		return nil, db.failErr
	}
	return db.Database.Get(key)
}

func (db *failingKeyGetDB) Has(key []byte) (bool, error) {
	if db.failErr != nil && string(key) == string(db.failKey) {
		return false, db.failErr
	}
	return db.Database.Has(key)
}

// TestCrossReview_SolidifiedCloseErrorNeverFlushesUnsolidified verifies CHAIN-04:
// when flushSolidifiedOnClose=true on a multi-SR node, both a ReadStateCommitmentHead
// error and a missing solidified cutoff block MUST return an error from Close()
// and MUST NOT fall through to flushing unsolidified blocks above cut to disk.
func TestCrossReview_SolidifiedCloseErrorNeverFlushesUnsolidified(t *testing.T) {
	buildMultiSRChain := func(t *testing.T, base ethdb.Database) (*BlockChain, uint64, uint64, tcommon.Address, tcommon.Hash) {
		t.Helper()
		keys := make([]*ecdsa.PrivateKey, 3)
		addrs := make([]tcommon.Address, 3)
		witnesses := make([]params.GenesisWitness, 3)
		accounts := make([]params.GenesisAccount, 3)
		for i := 0; i < 3; i++ {
			k, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			keys[i] = k
			addrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
			witnesses[i] = params.GenesisWitness{Address: addrs[i], VoteCount: int64(100 - i), URL: "http://sr"}
			accounts[i] = params.GenesisAccount{Address: addrs[i], Balance: 1_000_000_000}
		}
		genesis := &params.Genesis{
			Config:    params.MainnetChainConfig,
			Timestamp: 0,
			Accounts:  accounts,
			Witnesses: witnesses,
			DynamicProperties: map[string]int64{
				"maintenance_time_interval":   21_600_000,
				"next_maintenance_time":       21_600_000,
				"allow_creation_of_contracts": 1,
				"allow_tvm_constantinople":    1,
				"allow_tvm_solidity059":       1,
				"energy_fee":                  100,
				"total_energy_current_limit":  90_000_000_000,
				"total_energy_limit":          90_000_000_000,
			},
		}
		if _, _, err := SetupGenesisBlock(base, genesis); err != nil {
			t.Fatal(err)
		}
		stateDB := state.NewDatabaseWithConfig(base, state.DatabaseConfig{
			CleanTrieCacheSizeBytes: 1 << 20,
			CodeCacheSizeBytes:      1 << 20,
		})
		bc, err := NewBlockChain(base, stateDB, genesis.Config)
		if err != nil {
			t.Fatal(err)
		}
		engine := dpos.New(bc)
		bc.SetEngine(engine)
		pool := txpool.New()
		// Deploy a tiny contract in block 1 (solidified before Close) so we can
		// warm and verify stateDB's codeCache cleanup on Close() error exits.
		runtimeCode := []byte{0x60, 0x01, 0x60, 0x00, 0x55}
		initCode := append([]byte{0x60, 0x05, 0x80, 0x60, 0x0b, 0x60, 0x00, 0x39, 0x60, 0x00, 0xf3}, runtimeCode...)
		cParam, err := anypb.New(&contractpb.CreateSmartContract{
			OwnerAddress: addrs[0].Bytes(),
			NewContract: &contractpb.SmartContract{
				OriginAddress:              addrs[0].Bytes(),
				Bytecode:                   initCode,
				ConsumeUserResourcePercent: 100,
				OriginEnergyLimit:          10_000_000,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		genBlk := bc.CurrentBlock()
		genNum := genBlk.Number()
		genHash := genBlk.Hash()
		deployTx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockBytes: []byte{byte(genNum >> 8), byte(genNum)},
				RefBlockHash:  genHash[8:16],
				Timestamp:     3_000,
				Expiration:    63_000,
				FeeLimit:      100_000_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_CreateSmartContract,
					Parameter: cParam,
				}},
			},
		})
		sig, err := crypto.Sign(deployTx.Hash().Bytes(), keys[0])
		if err != nil {
			t.Fatal(err)
		}
		deployTx.Proto().Signature = [][]byte{sig}
		if err := pool.Add(deployTx); err != nil {
			t.Fatal(err)
		}
		dHash := deployTx.Hash()
		addrHash := tcommon.Keccak256(append(append([]byte(nil), dHash[:]...), addrs[0][:]...))
		var contractAddr tcommon.Address
		contractAddr[0] = addrs[0][0]
		copy(contractAddr[1:], addrHash[12:])
		codeHash := tcommon.Keccak256(runtimeCode)

		keyByAddr := map[tcommon.Address]*ecdsa.PrivateKey{
			addrs[0]: keys[0], addrs[1]: keys[1], addrs[2]: keys[2],
		}
		for i := 1; i <= 6; i++ {
			ts := int64(i) * int64(params.BlockProducedInterval)
			head := bc.CurrentBlock()
			slot := dpos.SlotForTime(ts, head.Timestamp(), 0, false, 2)
			w, err := engine.GetScheduledWitness(slot)
			if err != nil {
				t.Fatalf("slot %d: %v", i, err)
			}
			res, err := BuildBlock(bc, pool, w, ts)
			if err != nil {
				t.Fatalf("build %d: %v", i, err)
			}
			if err := SignBlock(res.Block, keyByAddr[w]); err != nil {
				t.Fatal(err)
			}
			if err := bc.InsertBlock(res.Block); err != nil {
				t.Fatalf("insert %d: %v", i, err)
			}
			pool.OnBlock(res.Block)
		}
		bc.WaitForFlushSettled()
		solid := uint64(bc.cachedDynProps().LatestSolidifiedBlockNum())
		headNum := bc.CurrentBlock().Number()
		if solid == 0 || solid >= headNum {
			t.Fatalf("precondition failed: solid=%d head=%d", solid, headNum)
		}
		return bc, solid, headNum, contractAddr, codeHash
	}

	t.Run("read_commitment_head_error", func(t *testing.T) {
		rawMem := ethrawdb.NewMemoryDatabase()
		db := &failingKeyGetDB{Database: rawMem}
		bc, solid, headNum, contractAddr, codeHash := buildMultiSRChain(t, db)
		bc.SetFlushSolidifiedOnClose(true)

		// Warm stateDB's codeCache from disk, then delete the backing sc- key
		// from rawMem so only codeCache holds it. After Close() fails on the
		// cutoff read error, stateDB.Close() must STILL have released codeCache
		// (and a second Close() must return the same terminal error).
		warmState, err := state.New(bc.HeadStateRoot(), bc.stateDB)
		if err != nil {
			t.Fatal(err)
		}
		if got := warmState.GetCode(contractAddr); len(got) != 5 {
			t.Fatalf("precondition: warm GetCode len = %d, want 5", len(got))
		}
		if err := rawdb.DeleteStateCode(rawMem, codeHash); err != nil {
			t.Fatal(err)
		}
		checkCached, err := state.New(bc.HeadStateRoot(), bc.stateDB)
		if err != nil {
			t.Fatal(err)
		}
		if got := checkCached.GetCode(contractAddr); len(got) != 5 {
			t.Fatalf("precondition: codeCache miss before Close(): got len %d", len(got))
		}

		db.failKey = rawdb.StateCommitmentHeadKey()
		db.failErr = errors.New("injected commitment head read error")

		err = bc.Close()
		if err == nil || !strings.Contains(err.Error(), "injected commitment head read error") {
			t.Fatalf("Close() err = %v, want injected commitment head read error", err)
		}
		// Second Close() must remain idempotent and return the terminal error (not nil).
		if err2 := bc.Close(); err2 == nil || !strings.Contains(err2.Error(), "injected commitment head read error") {
			t.Fatalf("second Close() err = %v, want terminal cutoff error", err2)
		}
		// Verify stateDB.Close() actually ran and released codeCache!
		afterCloseState, err := state.New(bc.HeadStateRoot(), bc.stateDB)
		if err != nil {
			t.Fatal(err)
		}
		if got := afterCloseState.GetCode(contractAddr); len(got) != 0 {
			t.Fatalf("stateDB.Close() was skipped on cutoff error: codeCache still served %d bytes", len(got))
		}

		db.failErr = nil
		durable, ok, rerr := rawdb.ReadStateCommitmentHead(rawMem)
		if rerr != nil || !ok {
			t.Fatalf("ReadStateCommitmentHead after failed Close: ok=%v err=%v", ok, rerr)
		}
		if durable.BlockNum > solid || durable.BlockNum >= headNum {
			t.Fatalf("Close() leaked unsolidified block to disk: durable=%d solid=%d head=%d", durable.BlockNum, solid, headNum)
		}
	})

	t.Run("missing_cutoff_block", func(t *testing.T) {
		rawMem := ethrawdb.NewMemoryDatabase()
		bc, solid, headNum, _, _ := buildMultiSRChain(t, rawMem)
		bc.SetFlushSolidifiedOnClose(true)

		durableBefore, ok, err := rawdb.ReadStateCommitmentHead(rawMem)
		if err != nil || !ok {
			t.Fatalf("precondition durable head: ok=%v err=%v", ok, err)
		}
		cut := solid
		if durableBefore.BlockNum > cut {
			cut = durableBefore.BlockNum
		}
		if err := rawdb.DeleteFrozenBlockRange(rawMem, cut, cut); err != nil {
			t.Fatalf("DeleteFrozenBlockRange(%d): %v", cut, err)
		}

		err = bc.Close()
		if err == nil || !strings.Contains(err.Error(), "solidified cutoff block") {
			t.Fatalf("Close() err = %v, want missing solidified cutoff block error", err)
		}
		if err2 := bc.Close(); err2 == nil || !strings.Contains(err2.Error(), "solidified cutoff block") {
			t.Fatalf("second Close() err = %v, want terminal missing cutoff block error", err2)
		}

		durableAfter, ok, rerr := rawdb.ReadStateCommitmentHead(rawMem)
		if rerr != nil || !ok {
			t.Fatalf("ReadStateCommitmentHead after failed Close: ok=%v err=%v", ok, rerr)
		}
		if durableAfter.BlockNum >= headNum {
			t.Fatalf("Close() leaked unsolidified block to disk despite missing cutoff block: durable=%d head=%d", durableAfter.BlockNum, headNum)
		}
	})
}

// TestCrossReview_TxPoolForkPublicationWindowIntegration verifies CHAIN-09 on a
// real BlockChain + DPoS switchFork with default production TxPool wiring (NO
// WithCanonicalHeadTimeFunc). A BlockHook barrier registered ahead of
// pool.OnBlock pauses switchFork right after publishing the earlier replacement
// tip (T+6s) and before deferred OnBlock hooks run; a real validated tx
// (exp=T+15s) admitted during that window must survive stale PruneExpired(T+18s)
// as well as full-pool count (maxSize) and byte (maxBytes) on-demand sweeps,
// while still honoring wall-clock pendingTimeout and post-hook canonical expiry.
func TestCrossReview_TxPoolForkPublicationWindowIntegration(t *testing.T) {
	keys := make([]*ecdsa.PrivateKey, 3)
	addrs := make([]tcommon.Address, 3)
	witnesses := make([]params.GenesisWitness, 3)
	accounts := make([]params.GenesisAccount, 3)
	keyByAddr := make(map[tcommon.Address]*ecdsa.PrivateKey, 3)
	for i := 0; i < 3; i++ {
		k, err := crypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = k
		addrs[i] = crypto.PubkeyToAddress(&k.PublicKey)
		keyByAddr[addrs[i]] = k
		witnesses[i] = params.GenesisWitness{Address: addrs[i], VoteCount: int64(100 - i), URL: "http://sr"}
		accounts[i] = params.GenesisAccount{Address: addrs[i], Balance: 1_000_000_000}
	}

	// Keep timestamps slightly in the past and within 30s of wall clock so real
	// DPoS header checks pass and default txpool.New() treats blocks as live.
	interval := int64(params.BlockProducedInterval)
	baseMs := (time.Now().UnixMilli()/interval)*interval - 30_000

	diskdb := ethrawdb.NewMemoryDatabase()
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: baseMs,
		Accounts:  accounts,
		Witnesses: witnesses,
		DynamicProperties: map[string]int64{
			"maintenance_time_interval": 21_600_000,
			"next_maintenance_time":     baseMs + 21_600_000,
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), genesis.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	engine := dpos.New(bc)
	bc.SetEngine(engine)

	buildEmptySignedBlock := func(num int64, parent *types.Block, ts int64) *types.Block {
		t.Helper()
		slot := dpos.SlotForTime(ts, parent.Timestamp(), baseMs, false, 2)
		if slot <= 0 {
			t.Fatalf("invalid slot %d for block #%d ts=%d parentTs=%d", slot, num, ts, parent.Timestamp())
		}
		w := dpos.GetScheduledWitness(slot, parent.Timestamp(), baseMs, bc.ActiveWitnesses(), false, 2)
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      ts,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: w.Bytes(),
					TxTrieRoot:     make([]byte, tcommon.HashLength),
					Version:        params.BlockVersion,
				},
			},
		})
		if err := SignBlock(blk, keyByAddr[w]); err != nil {
			t.Fatalf("SignBlock #%d: %v", num, err)
		}
		return blk
	}

	makeSignedTransfer := func(refBlock *types.Block, amount, ts, exp int64) *types.Transaction {
		t.Helper()
		param, err := anypb.New(&contractpb.TransferContract{
			OwnerAddress: addrs[0].Bytes(),
			ToAddress:    addrs[1].Bytes(),
			Amount:       amount,
		})
		if err != nil {
			t.Fatal(err)
		}
		refNum := refBlock.Number()
		refHash := refBlock.Hash()
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockBytes: []byte{byte(refNum >> 8), byte(refNum)},
				RefBlockHash:  refHash[8:16],
				Timestamp:     ts,
				Expiration:    exp,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		})
		sig, err := crypto.Sign(tx.Hash().Bytes(), keys[0])
		if err != nil {
			t.Fatal(err)
		}
		tx.Proto().Signature = [][]byte{sig}
		return tx
	}

	b0 := bc.CurrentBlock()
	b1Old := buildEmptySignedBlock(1, b0, baseMs+18_000)
	b1Fork := buildEmptySignedBlock(1, b0, baseMs+3_000)
	b2Fork := buildEmptySignedBlock(2, b1Fork, baseMs+6_000)
	b3Fork := buildEmptySignedBlock(3, b2Fork, baseMs+15_000)

	txValid := makeSignedTransfer(b2Fork, 1_000, baseMs+6_000, baseMs+15_000)
	txExtra := makeSignedTransfer(b2Fork, 2_000, baseMs+6_000, baseMs+30_000)

	// Construct pools using production wiring (NO WithCanonicalHeadTimeFunc).
	var capClockNs atomic.Int64
	capClockNs.Store(time.UnixMilli(baseMs + 20_000).UnixNano())
	capNow := func() time.Time { return time.Unix(0, capClockNs.Load()) }

	var timeoutClockNs atomic.Int64
	timeoutClockNs.Store(time.UnixMilli(baseMs + 20_000).UnixNano())
	timeoutNow := func() time.Time { return time.Unix(0, timeoutClockNs.Load()) }

	poolDefault := txpool.New()
	poolMaxSize := txpool.New(txpool.WithMaxSize(1), txpool.WithNowFunc(capNow))
	poolMaxBytes := txpool.New(txpool.WithMaxBytes(int64(proto.Size(txValid.Proto()))), txpool.WithNowFunc(capNow))
	poolTimeout := txpool.New(txpool.WithMaxSize(1), txpool.WithNowFunc(timeoutNow))

	// Register barrier BEFORE pool.OnBlock hooks so we deterministically pause
	// switchFork inside flushDeferredForkHooks() after b2Fork is published and
	// before any pool receives OnBlock(b1Fork/b2Fork).
	inForkWindow := make(chan struct{})
	releaseHooks := make(chan struct{})
	var barrierOnce sync.Once
	bc.AddBlockHook(func(blk *types.Block) {
		if blk != nil && blk.Hash() == b1Fork.Hash() {
			barrierOnce.Do(func() {
				close(inForkWindow)
				<-releaseHooks
			})
		}
	})
	bc.AddBlockHook(poolDefault.OnBlock)
	bc.AddBlockHook(poolMaxSize.OnBlock)
	bc.AddBlockHook(poolMaxBytes.OnBlock)
	bc.AddBlockHook(poolTimeout.OnBlock)

	// Apply discarded missed-slot block #1 (T+18s); all pools record head #1 at T+18s.
	if err := bc.InsertBlock(b1Old); err != nil {
		t.Fatalf("InsertBlock b1Old: %v", err)
	}
	// Stage competing #1 (T+3s) in KhaosDB.
	if err := bc.InsertBlock(b1Fork); err != nil {
		t.Fatalf("InsertBlock b1Fork: %v", err)
	}

	// Trigger live switchFork on a goroutine; it will pause inside barrierHook
	// right after publishing b2Fork (T+6s) and before pool.OnBlock runs.
	switchErrCh := make(chan error, 1)
	go func() {
		switchErrCh <- bc.InsertBlock(b2Fork)
	}()

	<-inForkWindow

	// Helper to ensure switchFork goroutine always unblocks on test failure.
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			close(releaseHooks)
		}
	}
	defer releaseOnce()

	if head := bc.CurrentBlock(); head.Hash() != b2Fork.Hash() || head.Timestamp() != baseMs+6_000 {
		t.Fatalf("expected published replacement head b2Fork (T+6s), got #%d %x ts=%d",
			head.Number(), head.Hash(), head.Timestamp())
	}

	// Real chain admission validation must accept txValid against b2Fork (T+6s).
	if err := bc.ValidateTransaction(txValid); err != nil {
		t.Fatalf("ValidateTransaction(txValid) against replacement head T+6s failed: %v", err)
	}
	for _, p := range []*txpool.TxPool{poolDefault, poolMaxSize, poolMaxBytes, poolTimeout} {
		if err := p.Add(txValid); err != nil {
			t.Fatalf("pool.Add(txValid) during fork window: %v", err)
		}
	}

	// 1. Stale periodic PruneExpired(T+18s) sampled before fork publication must NOT evict txValid.
	for name, p := range map[string]*txpool.TxPool{
		"default":  poolDefault,
		"maxSize":  poolMaxSize,
		"maxBytes": poolMaxBytes,
	} {
		if evicted := p.PruneExpired(baseMs + 18_000); evicted != 0 {
			t.Fatalf("%s: stale PruneExpired(T+18s) during fork window evicted %d, want 0", name, evicted)
		}
		if p.Get(txValid.Hash()) == nil {
			t.Fatalf("%s: txValid evicted by stale PruneExpired(T+18s)", name)
		}
	}

	// 2 & 3. Full-pool count (maxSize) and byte (maxBytes) exhaustion sweeps must NOT evict txValid.
	capClockNs.Store(time.UnixMilli(baseMs + 22_000).UnixNano()) // > 1s sweep interval, < 60s pendingTimeout
	if err := poolMaxSize.Add(txExtra); err != txpool.ErrPoolFull {
		t.Fatalf("poolMaxSize.Add(txExtra) during fork window = %v, want ErrPoolFull", err)
	}
	if poolMaxSize.Get(txValid.Hash()) == nil {
		t.Fatal("poolMaxSize full-pool sweep falsely evicted txValid during fork window")
	}
	if err := poolMaxBytes.Add(txExtra); err != txpool.ErrPoolFull {
		t.Fatalf("poolMaxBytes.Add(txExtra) during fork window = %v, want ErrPoolFull", err)
	}
	if poolMaxBytes.Get(txValid.Hash()) == nil {
		t.Fatal("poolMaxBytes full-pool sweep falsely evicted txValid during fork window")
	}

	// 4. Wall-clock pendingTimeout MUST still evict txValid even while hooks are deferred.
	timeoutClockNs.Store(time.UnixMilli(baseMs + 20_000 + 62_000).UnixNano())
	if err := poolTimeout.Add(txExtra); err != nil {
		t.Fatalf("poolTimeout.Add(txExtra) after pendingTimeout = %v, want nil", err)
	}
	if poolTimeout.Get(txValid.Hash()) != nil {
		t.Fatal("poolTimeout failed to evict txValid after pendingTimeout")
	}

	// Release deferred hooks and finish switchFork.
	releaseOnce()
	if err := <-switchErrCh; err != nil {
		t.Fatalf("InsertBlock b2Fork (switchFork): %v", err)
	}

	// After deferred OnBlock(b1Fork, b2Fork) ran at T+6s, txValid must still be present
	// and survive another stale PruneExpired(T+18s).
	for name, p := range map[string]*txpool.TxPool{
		"default":  poolDefault,
		"maxSize":  poolMaxSize,
		"maxBytes": poolMaxBytes,
	} {
		if p.Get(txValid.Hash()) == nil {
			t.Fatalf("%s: txValid missing after deferred OnBlock(b1Fork, b2Fork)", name)
		}
		if evicted := p.PruneExpired(baseMs + 18_000); evicted != 0 {
			t.Fatalf("%s: post-reorg stale PruneExpired(T+18s) evicted %d, want 0", name, evicted)
		}
	}

	// 5. Advancing canonical head to T+15s via b3Fork MUST evict txValid (exp=T+15s).
	if err := bc.InsertBlock(b3Fork); err != nil {
		t.Fatalf("InsertBlock b3Fork: %v", err)
	}
	for name, p := range map[string]*txpool.TxPool{
		"default":  poolDefault,
		"maxSize":  poolMaxSize,
		"maxBytes": poolMaxBytes,
	} {
		if p.Get(txValid.Hash()) != nil {
			t.Fatalf("%s: txValid (exp T+15s) not evicted after canonical head reached b3Fork (T+15s)", name)
		}
	}
}
