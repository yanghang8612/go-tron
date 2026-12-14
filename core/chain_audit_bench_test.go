package core

import (
	"bytes"
	"context"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func buildTransferBatchFixture(tb testing.TB, txCount int, multiTxSenders int) (*state.StateDB, *state.DynamicProperties, *types.Block, tcommon.Address) {
	tb.Helper()
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		tb.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.SetLatestBlockHeaderTimestamp(3_000)
	dp.SetLatestBlockHeaderNumber(0)
	dp.Set("free_net_limit", 1_000_000_000)
	dp.Set("total_net_limit", 43_200_000_000)
	dp.Set("total_net_weight", 1_000_000)
	dp.Set("transaction_fee", 1000)
	dp.Set("create_account_fee", 100_000)
	dp.Set("next_maintenance_time", 1<<62-1)
	sdb.SetDynamicProperties(dp)

	witness := testProcessorAddr(1)
	sdb.CreateAccount(witness, corepb.AccountType_Normal)
	sdb.AddBalance(witness, 1_000_000_000)

	makeAddr := func(idx int) tcommon.Address {
		var a tcommon.Address
		a[0] = 0x41
		a[18] = byte(idx >> 16)
		a[19] = byte(idx >> 8)
		a[20] = byte(idx)
		return a
	}

	txProtos := make([]*corepb.Transaction, txCount)
	receiver := makeAddr(0x7f0000)
	sdb.CreateAccount(receiver, corepb.AccountType_Normal)
	sdb.AddBalance(receiver, 1_000_000)

	for i := 0; i < txCount; i++ {
		senderIdx := i + 10
		if multiTxSenders > 0 && i < multiTxSenders*3 {
			// Group first multiTxSenders*3 txs into 3-tx chains per sender.
			senderIdx = 10 + (i / 3)
		}
		sender := makeAddr(senderIdx)
		if sdb.GetAccount(sender) == nil {
			sdb.CreateAccount(sender, corepb.AccountType_Normal)
			sdb.AddBalance(sender, 1_000_000_000)
		}
		tc := &contractpb.TransferContract{
			OwnerAddress: sender.Bytes(),
			ToAddress:    receiver.Bytes(),
			Amount:       100 + int64(i),
		}
		param, err := anypb.New(tc)
		if err != nil {
			tb.Fatal(err)
		}
		txProtos[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(3_000 + i),
				Expiration: int64(60_000 + i),
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		}
	}

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      6_000,
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: txProtos,
	})
	return sdb, dp, blk, witness
}

// TestSenderChainPreexecutionSingletonAndMultiTxParity verifies CHAIN-11:
//  1. Sequential worker reuse across [multi-tx chain writing X -> singleton ->
//     multi-tx chain whose follower reads X without writing X] leaks ZERO stale
//     version-map entries across chains.
//  2. Every read's (HasExpectedWriter, ExpectedWriter) across all chains matches
//     an independent per-chain fresh-workspace oracle bit-for-bit.
//  3. Works identically with both retainRetryState=false and retainRetryState=true.
func TestSenderChainPreexecutionSingletonAndMultiTxParity(t *testing.T) {
	makeAddr := func(idx int) tcommon.Address {
		var a tcommon.Address
		a[0] = 0x41
		a[18] = byte(idx >> 16)
		a[19] = byte(idx >> 8)
		a[20] = byte(idx)
		return a
	}

	buildIsolationFixture := func(t *testing.T) (*state.StateDB, *state.DynamicProperties, *types.Block, tcommon.Address, tcommon.Address, map[int]bool, []tcommon.Address) {
		t.Helper()
		db := ethrawdb.NewMemoryDatabase()
		sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
		if err != nil {
			t.Fatal(err)
		}
		dp := state.NewDynamicProperties()
		dp.SetLatestBlockHeaderTimestamp(3_000)
		dp.SetLatestBlockHeaderNumber(0)
		dp.Set("free_net_limit", 1_000_000_000)
		dp.Set("total_net_limit", 43_200_000_000)
		dp.Set("total_net_weight", 1_000_000)
		dp.Set("transaction_fee", 1000)
		dp.Set("create_account_fee", 100_000)
		dp.Set("next_maintenance_time", 1<<62-1)
		sdb.SetDynamicProperties(dp)

		witness := testProcessorAddr(1)
		sdb.CreateAccount(witness, corepb.AccountType_Normal)
		sdb.AddBalance(witness, 1_000_000_000)

		// sharedTargetX is written ONLY by phase-1 multi-tx chains, NEVER by phase-2 chain heads,
		// and then read/written by phase-2 chain followers. Any leaked version entry for X from
		// phase 1 into phase 2 will produce a false ExpectedWriter on phase-2 followers!
		sharedTargetX := makeAddr(0x7e0001)
		sdb.CreateAccount(sharedTargetX, corepb.AccountType_Normal)
		sdb.AddBalance(sharedTargetX, 1_000_000)

		ensureAcct := func(a tcommon.Address) {
			if sdb.GetAccount(a) == nil {
				sdb.CreateAccount(a, corepb.AccountType_Normal)
				sdb.AddBalance(a, 1_000_000_000)
			}
		}
		var txProtos []*corepb.Transaction
		var txSenders []tcommon.Address
		addTx := func(sender, to tcommon.Address, amount int64) int {
			ensureAcct(sender)
			ensureAcct(to)
			idx := len(txProtos)
			txSenders = append(txSenders, sender)
			param, err := anypb.New(&contractpb.TransferContract{
				OwnerAddress: sender.Bytes(),
				ToAddress:    to.Bytes(),
				Amount:       amount,
			})
			if err != nil {
				t.Fatal(err)
			}
			txProtos = append(txProtos, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Timestamp:  int64(3_000 + idx),
					Expiration: int64(60_000 + idx),
					Contract: []*corepb.Transaction_Contract{{
						Type:      corepb.Transaction_Contract_TransferContract,
						Parameter: param,
					}},
				},
			})
			return idx
		}

		// Phase 1: 12 distinct 2-tx sender chains whose head writes sharedTargetX.
		for c := 0; c < 12; c++ {
			s := makeAddr(100 + c)
			other := makeAddr(200 + c)
			addTx(s, sharedTargetX, 100+int64(c))
			addTx(s, other, 200+int64(c))
		}
		// Intervening singletons: 8 distinct 1-tx senders.
		for c := 0; c < 8; c++ {
			s := makeAddr(300 + c)
			to := makeAddr(400 + c)
			addTx(s, to, 300+int64(c))
		}
		// Phase 2: 12 distinct 2-tx sender chains whose head writes a private address
		// (NOT sharedTargetX!) and whose follower sends to sharedTargetX.
		phase2Followers := make(map[int]bool)
		for c := 0; c < 12; c++ {
			s := makeAddr(500 + c)
			priv := makeAddr(600 + c)
			addTx(s, priv, 400+int64(c))
			fIdx := addTx(s, sharedTargetX, 500+int64(c))
			phase2Followers[fIdx] = true
		}

		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         1,
					Timestamp:      6_000,
					WitnessAddress: witness.Bytes(),
				},
			},
			Transactions: txProtos,
		})
		return sdb, dp, blk, witness, sharedTargetX, phase2Followers, txSenders
	}

	sdb, _, blk, witness, sharedTargetX, phase2Followers, txSenders := buildIsolationFixture(t)
	txs := blk.Transactions()
	chains := transferSenderChains(txs)
	if len(chains) != 32 {
		t.Fatalf("expected 32 chains (12 phase1 + 8 singletons + 12 phase2), got %d", len(chains))
	}

	// Build an independent per-chain oracle: execute EACH chain on a completely
	// fresh StateDB + fresh versionedAccessShadow so cross-chain leakage is
	// structurally impossible in the oracle.
	db := ethrawdb.NewMemoryDatabase()
	cfg := discardShadowRunConfig{
		block:            blk,
		db:               db,
		validateEnvelope: false,
		activeWitnesses:  []tcommon.Address{witness},
		genesisTimestamp: 0,
		genesisHash:      params.MainnetGenesisHash,
		transactions:     txs,
		retainInfos:      true,
	}
	// Build a 100% independent per-chain expected-writer oracle directly from
	// predecessor WriteSets (NEVER calling production versionedAccessShadow,
	// annotateSenderChainReadVersions, or installSenderChainWrites).
	type chainWriteRecord struct {
		txIndex int
		writes  state.TransactionWriteSet
	}
	independentExpectedWriter := func(history []chainWriteRecord, read state.TransactionRead, txIndex int) (int, bool) {
		if read.Mode&state.TransactionAccessRead == 0 {
			return 0, false
		}
		for i := len(history) - 1; i >= 0; i-- {
			rec := history[i]
			if rec.txIndex >= txIndex {
				continue
			}
			for wk := range rec.writes {
				switch read.Key.Kind {
				case state.TransactionAccessAccount:
					if (wk.Kind == state.TransactionAccessAccount || wk.Kind == state.TransactionAccessAccountField) && wk.Address == read.Key.Address {
						return rec.txIndex, true
					}
				case state.TransactionAccessAccountField:
					if wk.Address == read.Key.Address && (wk.Kind == state.TransactionAccessAccount || (wk.Kind == state.TransactionAccessAccountField && wk.AccountField == read.Key.AccountField)) {
						return rec.txIndex, true
					}
				default:
					if wk == read.Key {
						return rec.txIndex, true
					}
				}
			}
		}
		return 0, false
	}

	oracleReads := make(map[int][]state.TransactionRead, len(txs))
	expectedFollowerPred := make(map[int]int)
	expectedFollowerSender := make(map[int]tcommon.Address)
	for _, chain := range chains {
		freshState, err := sdb.Copy()
		if err != nil {
			t.Fatal(err)
		}
		freshState.SetDynamicProperties(sdb.DynamicProperties().Copy())
		w := discardShadowWorker{
			state:     freshState,
			dynProps:  freshState.DynamicProperties(),
			db:        discardKVOverlay{parent: db},
			forkCache: forks.NewVersionPassCache().BlockScope(),
		}
		w.db.recorder = &w.recorder
		var history []chainWriteRecord
		for taskIdx, task := range chain {
			res := w.execute(task.txIndex, cfg)
			if res.err != nil {
				t.Fatalf("oracle tx %d err: %v", task.txIndex, res.err)
			}
			annotated := append([]state.TransactionRead(nil), res.reads.Reads...)
			if len(chain) > 1 && taskIdx > 0 {
				expectedFollowerPred[task.txIndex] = chain[taskIdx-1].txIndex
				expectedFollowerSender[task.txIndex] = txSenders[task.txIndex]
				for ri := range annotated {
					if writer, ok := independentExpectedWriter(history, annotated[ri], task.txIndex); ok {
						annotated[ri].ExpectedWriter = writer
						annotated[ri].HasExpectedWriter = true
					}
				}
			}
			oracleReads[task.txIndex] = annotated
			if err := w.advanceSenderChainWrites(res.writes, false); err != nil {
				t.Fatalf("oracle advance tx %d: %v", task.txIndex, err)
			}
			if len(chain) > 1 && taskIdx+1 < len(chain) {
				history = append(history, chainWriteRecord{
					txIndex: task.txIndex,
					writes:  cloneTransactionWriteSet(res.writes),
				})
			}
		}
	}
	if len(expectedFollowerPred) != 24 {
		t.Fatalf("expected 24 multi-tx followers (12 phase1 + 12 phase2), got %d", len(expectedFollowerPred))
	}

	assertMatchesOracle := func(t *testing.T, label string, txIndex int, got []state.TransactionRead) {
		t.Helper()
		want := oracleReads[txIndex]
		if len(got) != len(want) {
			t.Fatalf("%s tx %d read count = %d, want %d", label, txIndex, len(got), len(want))
		}
		// Compare as sets keyed by TransactionAccessKey because read-recorder
		// map iteration order is randomized across runs.
		wantByKey := make(map[state.TransactionAccessKey]state.TransactionRead, len(want))
		for _, r := range want {
			wantByKey[r.Key] = r
		}
		gotByKey := make(map[state.TransactionAccessKey]state.TransactionRead, len(got))
		wantPred, isFollower := expectedFollowerPred[txIndex]
		wantSender := expectedFollowerSender[txIndex]
		var sawSharedXRead bool
		var sawOwnSenderPositiveAnnotation bool
		for _, r := range got {
			if prev, dup := gotByKey[r.Key]; dup && prev != r {
				t.Fatalf("%s tx %d conflicting duplicate read for %+v: %+v vs %+v", label, txIndex, r.Key, prev, r)
			}
			gotByKey[r.Key] = r
			w, ok := wantByKey[r.Key]
			if !ok {
				t.Fatalf("%s tx %d unexpected read key: %+v", label, txIndex, r)
			}
			if r != w {
				t.Fatalf("%s tx %d read mismatch for key %+v:\ngot:  %+v\nwant: %+v", label, txIndex, r.Key, r, w)
			}
			if isFollower && (r.Key.Kind == state.TransactionAccessAccount || r.Key.Kind == state.TransactionAccessAccountField) && r.Key.Address == wantSender && r.HasExpectedWriter && r.ExpectedWriter == wantPred {
				sawOwnSenderPositiveAnnotation = true
			}
			if phase2Followers[txIndex] && (r.Key.Kind == state.TransactionAccessAccount || r.Key.Kind == state.TransactionAccessAccountField) && r.Key.Address == sharedTargetX {
				sawSharedXRead = true
				if r.HasExpectedWriter {
					t.Fatalf("%s phase-2 follower tx %d leaked stale ExpectedWriter=%d for sharedTargetX",
						label, txIndex, r.ExpectedWriter)
				}
			}
		}
		for k, w := range wantByKey {
			if _, ok := gotByKey[k]; !ok {
				t.Fatalf("%s tx %d missing expected read %+v", label, txIndex, w)
			}
		}
		if isFollower && !sawOwnSenderPositiveAnnotation {
			t.Fatalf("%s follower tx %d missing positive ExpectedWriter=%d annotation on own sender %x",
				label, txIndex, wantPred, wantSender)
		}
		if phase2Followers[txIndex] && !sawSharedXRead {
			t.Fatalf("%s phase-2 follower tx %d never read sharedTargetX (isolation check vacuous)", label, txIndex)
		}
	}

	// Run through the REAL production worker implementation in both:
	//   - maxWorkers=1 (100% deterministic sequential reuse of a single
	//     versionedAccessShadow across all 12 phase-1 -> 8 singleton -> 12 phase-2 chains)
	//   - default worker pool (discardShadowWorkerCount=4)
	// and in BOTH retainRetryState=false and retainRetryState=true modes!
	for _, tc := range []struct {
		name            string
		maxWorkers      int
		retainRetry     bool
		wantRetryStates int
	}{
		{"single_worker_retainRetry_false", 1, false, 0},
		{"single_worker_retainRetry_true", 1, true, 1},
		{"pool_retainRetry_false", discardShadowWorkerCount, false, 0},
		{"pool_retainRetry_true", discardShadowWorkerCount, true, discardShadowWorkerCount},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseCopy, err := sdb.Copy()
			if err != nil {
				t.Fatal(err)
			}
			baseCopy.SetDynamicProperties(sdb.DynamicProperties().Copy())
			shadow := &discardShadowBlock{base: baseCopy, sampled: false}
			var pre *discardShadowPreexecution
			if tc.maxWorkers == discardShadowWorkerCount {
				pre = shadow.preexecuteSenderChainsWithRetryState(cfg, chains, preexecutedTransferReady, false, tc.retainRetry)
			} else {
				pre = shadow.preexecuteSenderChainsWithWorkerCount(cfg, chains, preexecutedTransferReady, false, tc.retainRetry, tc.maxWorkers)
			}
			if pre == nil {
				t.Fatal("sender-chain preexecution returned nil")
			}
			if len(pre.retryStates) != tc.wantRetryStates {
				t.Fatalf("len(pre.retryStates) = %d, want %d", len(pre.retryStates), tc.wantRetryStates)
			}
			var nonzeroPredVerified int
			for i := range txs {
				resIdx := pre.resultByTx[i]
				if resIdx < 0 || resIdx >= len(pre.results) {
					t.Fatalf("missing preexecution result for tx %d", i)
				}
				res := &pre.results[resIdx]
				if res.err != nil {
					t.Fatalf("tx %d preexecution error: %v", i, res.err)
				}
				assertMatchesOracle(t, tc.name, i, res.reads.Reads)
				if pred, ok := expectedFollowerPred[i]; ok && pred > 0 {
					nonzeroPredVerified++
				}
			}
			if nonzeroPredVerified == 0 {
				t.Fatal("expected nonzero predecessor indices to be verified")
			}
		})
	}
}

func BenchmarkPreexecuteSenderChains_1000Tx(b *testing.B) {
	// 800 singleton chains + 66x3-tx chains (~1000 txs total).
	sdb, _, blk, witness := buildTransferBatchFixture(b, 998, 66)
	db := ethrawdb.NewMemoryDatabase()
	txs := blk.Transactions()
	chains := transferSenderChains(txs)
	cfg := discardShadowRunConfig{
		block:            blk,
		db:               db,
		validateEnvelope: false,
		activeWitnesses:  []tcommon.Address{witness},
		genesisTimestamp: 0,
		genesisHash:      params.MainnetGenesisHash,
		transactions:     txs,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		baseCopy, err := sdb.Copy()
		if err != nil {
			b.Fatal(err)
		}
		baseCopy.SetDynamicProperties(sdb.DynamicProperties().Copy())
		shadow := &discardShadowBlock{base: baseCopy, sampled: false}
		pre := shadow.preexecuteSenderChainsWithRetryState(cfg, chains, preexecutedTransferReady, false, false)
		if pre == nil || len(pre.results) != len(txs) {
			b.Fatal("unexpected preexecution result")
		}
	}
}

type captureStartSpyTracer struct {
	startCalls int
	from       tcommon.Address
	to         tcommon.Address
	input      []byte
}

func (s *captureStartSpyTracer) CaptureStart(from, to tcommon.Address, _ bool, input []byte, _ uint64, _ int64) {
	s.startCalls++
	s.from = from
	s.to = to
	s.input = append([]byte(nil), input...)
}
func (*captureStartSpyTracer) CaptureEnd([]byte, uint64, error) {}
func (*captureStartSpyTracer) CaptureEnter(vm.OpCode, tcommon.Address, tcommon.Address, []byte, uint64, int64) {
}
func (*captureStartSpyTracer) CaptureExit([]byte, uint64, error) {}
func (*captureStartSpyTracer) CaptureState(uint64, vm.OpCode, uint64, uint64, *vm.ScopeContext, []byte, int, error) {
}
func (*captureStartSpyTracer) CaptureFault(uint64, vm.OpCode, uint64, uint64, *vm.ScopeContext, int, error) {
}

// TestProcessBlockTracedFromContext_SingleTxWindowParity verifies CHAIN-16:
// single-tx and partial-window AsOf tracing via ProcessBlockTracedFromContext
// executes the exact requested transaction (verified via spy vm.Tracer calldata,
// TransactionInfo.Id, and full proto.Equal against canonical ProcessBlock) while
// preserving the backwards-compatible return slice contract (len == traceTxIndex+1).
func TestProcessBlockTracedFromContext_SingleTxWindowParity(t *testing.T) {
	db := ethrawdb.NewMemoryDatabase()
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(db))
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.SetLatestBlockHeaderTimestamp(3_000)
	dp.SetLatestBlockHeaderNumber(0)
	dp.Set("free_net_limit", 1_000_000_000)
	dp.Set("total_net_limit", 43_200_000_000)
	dp.Set("total_net_weight", 1_000_000)
	dp.Set("transaction_fee", 1000)
	dp.Set("create_account_fee", 100_000)
	dp.Set("energy_fee", 100)
	dp.Set("total_energy_current_limit", 90_000_000_000)
	dp.Set("total_energy_limit", 90_000_000_000)
	dp.Set("allow_creation_of_contracts", 1)
	dp.Set("allow_tvm_constantinople", 1)
	dp.Set("allow_tvm_solidity059", 1)
	dp.Set("next_maintenance_time", 1<<62-1)
	sdb.SetDynamicProperties(dp)

	witness := testProcessorAddr(1)
	sdb.CreateAccount(witness, corepb.AccountType_Normal)
	sdb.AddBalance(witness, 1_000_000_000)

	// Deploy a simple contract (PUSH1 0x00 CALLDATALOAD PUSH1 0x00 MSTORE PUSH1 0x20 PUSH1 0x00 RETURN)
	// that echoes its 32-byte calldata as ContractResult so every tx produces a unique TransactionInfo!
	contractAddr := testProcessorAddr(0xCC)
	sdb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	code := []byte{0x60, 0x00, 0x35, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
	sdb.SetCode(contractAddr, code)
	sdb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:              witness.Bytes(),
		ContractAddress:            contractAddr.Bytes(),
		Bytecode:                   code,
		ConsumeUserResourcePercent: 100,
	})

	const txCount = 20
	txProtos := make([]*corepb.Transaction, txCount)
	senders := make([]tcommon.Address, txCount)
	calldatas := make([][]byte, txCount)
	for i := 0; i < txCount; i++ {
		sender := testProcessorAddr(byte(20 + i))
		senders[i] = sender
		sdb.CreateAccount(sender, corepb.AccountType_Normal)
		sdb.AddBalance(sender, 1_000_000_000)
		data := make([]byte, 32)
		data[31] = byte(i + 1)
		calldatas[i] = data
		param, err := anypb.New(&contractpb.TriggerSmartContract{
			OwnerAddress:    sender.Bytes(),
			ContractAddress: contractAddr.Bytes(),
			Data:            data,
		})
		if err != nil {
			t.Fatal(err)
		}
		txProtos[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(3_000 + i),
				Expiration: int64(60_000 + i),
				FeeLimit:   100_000_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: param,
				}},
			},
			Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
		}
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      6_000,
				WitnessAddress: witness.Bytes(),
			},
		},
		Transactions: txProtos,
	})

	// Canonical full-block execution reference.
	refState, err := sdb.Copy()
	if err != nil {
		t.Fatal(err)
	}
	refDP := dp.Copy()
	refInfos, err := ProcessBlock(refState, refDP, blk, db, []tcommon.Address{witness}, 0, false)
	if err != nil {
		t.Fatalf("ProcessBlock ref: %v", err)
	}
	if len(refInfos) != txCount {
		t.Fatalf("refInfos len = %d, want %d", len(refInfos), txCount)
	}

	blockTxs := blk.Transactions()
	windows := []struct {
		startIdx  int
		targetIdx int
	}{
		{0, 0},
		{10, 10},
		{19, 19},
		{5, 12}, // multi-tx AsOf window
	}
	for _, w := range windows {
		preState, err := sdb.Copy()
		if err != nil {
			t.Fatal(err)
		}
		preDP := dp.Copy()
		if w.startIdx > 0 {
			if _, err := ProcessBlockTracedContext(context.Background(), preState, preDP, blk, db,
				[]tcommon.Address{witness}, 0, -1, false, forks.NewVersionPassCache(), w.startIdx-1, nil); err != nil {
				t.Fatalf("prefix replay to %d: %v", w.startIdx-1, err)
			}
		}
		spy := &captureStartSpyTracer{}
		gotInfos, err := ProcessBlockTracedFromContext(context.Background(), preState, preDP, blk, db,
			[]tcommon.Address{witness}, 0, -1, false, forks.NewVersionPassCache(), w.startIdx, w.targetIdx, spy)
		if err != nil {
			t.Fatalf("ProcessBlockTracedFromContext(%d..%d): %v", w.startIdx, w.targetIdx, err)
		}
		if len(gotInfos) != w.targetIdx+1 {
			t.Fatalf("window [%d..%d]: len(gotInfos) = %d, want %d", w.startIdx, w.targetIdx, len(gotInfos), w.targetIdx+1)
		}
		// Tracer MUST have executed ONLY on the original targetIdx transaction!
		if spy.startCalls != 1 {
			t.Fatalf("window [%d..%d]: spy.startCalls = %d, want 1", w.startIdx, w.targetIdx, spy.startCalls)
		}
		if spy.from != senders[w.targetIdx] || spy.to != contractAddr || !bytes.Equal(spy.input, calldatas[w.targetIdx]) {
			t.Fatalf("window [%d..%d]: tracer observed wrong tx: from=%x to=%x input=%x; want from=%x to=%x input=%x",
				w.startIdx, w.targetIdx, spy.from, spy.to, spy.input, senders[w.targetIdx], contractAddr, calldatas[w.targetIdx])
		}
		for j := 0; j < w.startIdx; j++ {
			if gotInfos[j] != nil {
				t.Fatalf("window [%d..%d]: unexpected non-nil entry at earlier index %d", w.startIdx, w.targetIdx, j)
			}
		}
		for j := w.startIdx; j <= w.targetIdx; j++ {
			if gotInfos[j] == nil {
				t.Fatalf("window [%d..%d]: gotInfos[%d] is nil", w.startIdx, w.targetIdx, j)
			}
			wantHash := blockTxs[j].Hash()
			if !bytes.Equal(gotInfos[j].GetId(), wantHash.Bytes()) {
				t.Fatalf("window [%d..%d]: gotInfos[%d].Id = %x, want tx hash %x", w.startIdx, w.targetIdx, j, gotInfos[j].GetId(), wantHash)
			}
			if !proto.Equal(gotInfos[j], refInfos[j]) {
				t.Fatalf("window [%d..%d]: gotInfos[%d] != refInfos[%d]:\ngot:  %v\nwant: %v", w.startIdx, w.targetIdx, j, j, gotInfos[j], refInfos[j])
			}
		}
	}
}

func BenchmarkProcessBlockTracedFromContext_500Tx(b *testing.B) {
	sdb, dp, blk, witness := buildTransferBatchFixture(b, 500, 0)
	db := ethrawdb.NewMemoryDatabase()
	witnesses := []tcommon.Address{witness}

	for _, tc := range []struct {
		name    string
		txIndex int
	}{
		{"FirstTx_0", 0},
		{"MiddleTx_250", 250},
		{"LastTx_499", 499},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snap := sdb.Snapshot()
				dpSnap := dp.Snapshot()
				infos, err := ProcessBlockTracedFromContext(context.Background(), sdb, dp, blk, db,
					witnesses, 0, -1, false, forks.NewVersionPassCache(), tc.txIndex, tc.txIndex, nil)
				if err != nil || len(infos) <= tc.txIndex || infos[tc.txIndex] == nil {
					b.Fatalf("ProcessBlockTracedFromContext failed: err=%v len=%d", err, len(infos))
				}
				sdb.RevertToSnapshot(snap)
				dp.RevertToSnapshot(dpSnap)
			}
		})
	}
}
