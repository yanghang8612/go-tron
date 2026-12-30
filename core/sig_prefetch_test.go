package core

import (
	"crypto/ecdsa"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// BenchmarkPrewarmBlockSignatures measures the parallel signature pre-pass on a
// batch of signed transfer txs (the workload the provided InsertBlocks bench
// can't show, since its txs are unsigned). It rebuilds fresh, cache-cold blocks
// each iteration so every run does real ECDSA work.
//
//	go test ./core -run '^$' -bench BenchmarkPrewarmBlockSignatures -benchmem
func BenchmarkPrewarmBlockSignatures(b *testing.B) {
	for _, workers := range []int{1, 2, 3, 4} {
		b.Run(fmt.Sprintf("workers_%d", workers), func(b *testing.B) {
			benchPrewarm(b, defaultParallelSigVerifyMinTxs, workers)
		})
	}
	b.Run("serial_killswitch", func(b *testing.B) { benchPrewarm(b, 0, 0) })
}

func benchPrewarm(b *testing.B, minTxs, maxWorkers int) {
	prev := ParallelSigVerifyMinTxs
	prevWorkers := ParallelSigVerifyMaxWorkers
	ParallelSigVerifyMinTxs = minTxs
	ParallelSigVerifyMaxWorkers = maxWorkers
	defer func() {
		ParallelSigVerifyMinTxs = prev
		ParallelSigVerifyMaxWorkers = prevWorkers
	}()

	// Build raw signed-tx blocks once; clone wrappers per-iteration so the
	// signers memo is cold each time (mirrors fresh-from-wire sync blocks).
	const nBlocks, txPerBlock = 16, 64
	key, err := crypto.GenerateKey()
	if err != nil {
		b.Fatal(err)
	}
	from := crypto.PubkeyToAddress(&key.PublicKey)
	var to tcommon.Address
	to[0] = 0x41
	to[20] = 0x99
	type rawTx struct {
		raw, sig []byte
	}
	blocksRaw := make([][]rawTx, nBlocks)
	for blk := 0; blk < nBlocks; blk++ {
		txs := make([]rawTx, txPerBlock)
		for j := 0; j < txPerBlock; j++ {
			tc := &contractpb.TransferContract{OwnerAddress: from.Bytes(), ToAddress: to.Bytes(), Amount: int64(blk*txPerBlock + j + 1)}
			param, _ := anypb.New(tc)
			rawPB := &corepb.TransactionRaw{
				Expiration: 60_000,
				Contract:   []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: param}},
			}
			tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: rawPB})
			h := tx.Hash()
			sig, err := crypto.Sign(h[:], key)
			if err != nil {
				b.Fatal(err)
			}
			rawData, _ := proto.Marshal(rawPB)
			txs[j] = rawTx{raw: rawData, sig: sig}
		}
		blocksRaw[blk] = txs
	}
	mkBlocks := func() []*types.Block {
		out := make([]*types.Block, nBlocks)
		for blk := 0; blk < nBlocks; blk++ {
			pbTxs := make([]*corepb.Transaction, txPerBlock)
			for j, rt := range blocksRaw[blk] {
				rawPB := &corepb.TransactionRaw{}
				_ = proto.Unmarshal(rt.raw, rawPB)
				pbTxs[j] = &corepb.Transaction{RawData: rawPB, Signature: [][]byte{rt.sig}}
			}
			out[blk] = types.NewBlockFromPB(&corepb.Block{
				BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(blk + 1)}},
				Transactions: pbTxs,
			})
		}
		return out
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		blocks := mkBlocks()
		b.StartTimer()
		prewarmBlockSignatures(blocks, nil)
		// Force the serial-equivalent immutable preprocessing when the kill
		// switch is on so both arms do the same total work (apples-to-apples).
		if minTxs == 0 {
			for _, blk := range blocks {
				blk.PrewarmTransactionMerkleRoot()
				for _, tx := range blk.Transactions() {
					_ = tx.SerializedSizes()
					_, _ = tx.DecodedContract()
					_, _ = tx.RecoverSigners()
				}
			}
		}
	}
}

// fixedVerifyGenesis returns a genesis with a single SR (witnessKey) plus the
// supplied funded accounts, deferred maintenance. Both the producer chain and
// the fresh verifier chain are built from the SAME genesis so signed blocks
// validate identically across them.
func fixedVerifyGenesis(witnessAddr tcommon.Address, funded ...tcommon.Address) *params.Genesis {
	accounts := []params.GenesisAccount{{Address: witnessAddr, Balance: 1_000_000_000_000}}
	for _, a := range funded {
		accounts = append(accounts, params.GenesisAccount{Address: a, Balance: 1_000_000_000_000})
	}
	return &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts:  accounts,
		Witnesses: []params.GenesisWitness{{Address: witnessAddr, VoteCount: 1000, URL: "http://sr1"}},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 9_000_000_000,
		},
	}
}

// newVerifierChain stands up a fresh DPoS-wired chain from the given genesis.
func newVerifierChain(t testing.TB, genesis *params.Genesis) *BlockChain {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	bc.SetEngine(dpos.New(bc))
	return bc
}

// produceSignedBlocks builds `n` sequential, witness-signed blocks on a private
// producer chain (each carrying the txs returned by txsFor for that height,
// already pool-added) and returns the wire bytes. Re-unmarshalling these into
// fresh *Block instances gives the verifier a cold cache, exactly like a peer
// delivering blocks during sync.
func produceSignedBlocks(t testing.TB, genesis *params.Genesis, witnessKey *ecdsa.PrivateKey, n int, txsFor func(height uint64) []*types.Transaction) [][]byte {
	t.Helper()
	bc := newVerifierChain(t, genesis)
	defer func() { _ = bc.Close() }()
	witnessAddr := bc.ActiveWitnesses()[0]
	out := make([][]byte, 0, n)
	for h := uint64(1); h <= uint64(n); h++ {
		pool := txpool.New()
		for _, tx := range txsFor(h) {
			pool.Add(tx)
		}
		res, err := BuildBlock(bc, pool, witnessAddr, int64(h)*int64(params.BlockProducedInterval))
		if err != nil {
			t.Fatalf("BuildBlock height %d: %v", h, err)
		}
		if err := SignBlock(res.Block, witnessKey); err != nil {
			t.Fatalf("SignBlock height %d: %v", h, err)
		}
		if err := bc.InsertBlock(res.Block); err != nil {
			t.Fatalf("producer InsertBlock height %d: %v", h, err)
		}
		b, err := res.Block.Marshal()
		if err != nil {
			t.Fatalf("marshal height %d: %v", h, err)
		}
		out = append(out, b)
	}
	return out
}

func unmarshalBatch(t testing.TB, raw [][]byte) []*types.Block {
	t.Helper()
	blocks := make([]*types.Block, len(raw))
	for i, b := range raw {
		blk, err := types.UnmarshalBlock(b)
		if err != nil {
			t.Fatalf("unmarshal block %d: %v", i, err)
		}
		blocks[i] = blk
	}
	return blocks
}

// withMinTxs runs fn with ParallelSigVerifyMinTxs set to v, restoring after.
func withMinTxs(v int, fn func()) {
	prev := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = v
	defer func() { ParallelSigVerifyMinTxs = prev }()
	fn()
}

// BenchmarkInsertBlocksSignaturePipeline compares the old batch barrier with
// the production pipeline. Chain construction and wire decoding stay outside the
// timed region; both arms perform the same signature recovery and block/state
// validation work on fresh memos and a fresh verifier DB.
func BenchmarkInsertBlocksSignaturePipeline(b *testing.B) {
	witnessKey, witnessAddr := keyAndAddr(b)
	senderKey, sender := keyAndAddr(b)
	_, recipient := keyAndAddr(b)
	genesis := fixedVerifyGenesis(witnessAddr, sender)
	refChain := newVerifierChain(b, genesis)
	refBytes, refHash := genesisTaposRef(b, refChain)
	_ = refChain.Close()

	const blocksPerBatch, txsPerBlock = 8, 32
	raw := produceSignedBlocks(b, genesis, witnessKey, blocksPerBatch, func(height uint64) []*types.Transaction {
		txs := make([]*types.Transaction, txsPerBlock)
		for i := range txs {
			amount := int32(height*txsPerBlock + uint64(i) + 1)
			txs[i] = buildTransferTxWithRef(b, sender, recipient, amount, 0, refBytes, refHash, senderKey)
		}
		return txs
	})

	for _, tc := range []struct {
		name        string
		synchronous bool
	}{
		{name: "batch_barrier", synchronous: true},
		{name: "overlap"},
	} {
		for _, workers := range []int{1, 2, 3, 4} {
			b.Run(fmt.Sprintf("%s/workers_%d", tc.name, workers), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					bc := newVerifierChain(b, genesis)
					blocks := unmarshalBatch(b, raw)
					prevMin := ParallelSigVerifyMinTxs
					prevWorkers := ParallelSigVerifyMaxWorkers
					ParallelSigVerifyMinTxs = 1
					ParallelSigVerifyMaxWorkers = workers
					b.StartTimer()
					if tc.synchronous {
						prewarmBlockSignatures(blocks, bc.headerSigPrewarmer())
						ParallelSigVerifyMinTxs = 0
					}
					err := bc.InsertBlocks(blocks)
					b.StopTimer()
					ParallelSigVerifyMinTxs = prevMin
					ParallelSigVerifyMaxWorkers = prevWorkers
					if closeErr := bc.Close(); err == nil {
						err = closeErr
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkInsertSessionSignatureLookahead isolates the cross-batch change used
// by sync: the second batch waits for the first batch's recovery pool, then
// starts preprocessing while ordered execution of the first batch is still in
// progress. Both arms use the same InsertSession and canonical validation path.
func BenchmarkInsertSessionSignatureLookahead(b *testing.B) {
	witnessKey, witnessAddr := keyAndAddr(b)
	senderKey, sender := keyAndAddr(b)
	_, recipient := keyAndAddr(b)
	genesis := fixedVerifyGenesis(witnessAddr, sender)
	refChain := newVerifierChain(b, genesis)
	refBytes, refHash := genesisTaposRef(b, refChain)
	_ = refChain.Close()

	// Production sync drains 32-block chunks. Sixteen blocks here keeps the
	// benchmark practical while preserving a much longer ordered execution tail
	// than the former four-block micro-batch.
	const blocksPerBatch, txsPerBlock = 16, 16
	raw := produceSignedBlocks(b, genesis, witnessKey, blocksPerBatch*2, func(height uint64) []*types.Transaction {
		txs := make([]*types.Transaction, txsPerBlock)
		for i := range txs {
			amount := int32(height*txsPerBlock + uint64(i) + 1)
			txs[i] = buildTransferTxWithRef(b, sender, recipient, amount, 0, refBytes, refHash, senderKey)
		}
		return txs
	})

	for _, tc := range []struct {
		name      string
		lookahead bool
	}{
		{name: "just_in_time"},
		{name: "one_batch_lookahead", lookahead: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				bc := newVerifierChain(b, genesis)
				blocks := unmarshalBatch(b, raw)
				first, second := blocks[:blocksPerBatch], blocks[blocksPerBatch:]
				prevMin := ParallelSigVerifyMinTxs
				prevWorkers := ParallelSigVerifyMaxWorkers
				ParallelSigVerifyMinTxs = 1
				ParallelSigVerifyMaxWorkers = 4
				sess := bc.BeginInsertSession()
				b.StartTimer()

				var err error
				if !tc.lookahead {
					err = sess.Insert(first)
					if err == nil {
						err = sess.Insert(second)
					}
				} else {
					firstRun := bc.StartSignaturePrewarm(first)
					nextRun := make(chan *SignaturePrewarmRun, 1)
					go func() {
						firstRun.Wait()
						nextRun <- bc.StartSignaturePrewarm(second)
					}()
					err = sess.InsertBlocksWithStageHookPrewarmed(first, nil, firstRun)
					secondRun := <-nextRun
					if err == nil {
						err = sess.InsertBlocksWithStageHookPrewarmed(second, nil, secondRun)
					} else {
						secondRun.Wait()
					}
				}
				if finishErr := sess.Finish(); err == nil {
					err = finishErr
				}
				b.StopTimer()
				ParallelSigVerifyMinTxs = prevMin
				ParallelSigVerifyMaxWorkers = prevWorkers
				if closeErr := bc.Close(); err == nil {
					err = closeErr
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSignaturePrewarmWorkerCount(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)
	prevWorkers := ParallelSigVerifyMaxWorkers
	defer func() { ParallelSigVerifyMaxWorkers = prevWorkers }()

	for _, tc := range []struct {
		name     string
		max      int
		jobs     int
		expected int
	}{
		{name: "auto_reserves_one", jobs: 100, expected: 3},
		{name: "explicit_cap", max: 2, jobs: 100, expected: 2},
		{name: "job_count_caps", jobs: 2, expected: 2},
		{name: "empty", jobs: 0, expected: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ParallelSigVerifyMaxWorkers = tc.max
			if got := signaturePrewarmWorkerCount(tc.jobs); got != tc.expected {
				t.Fatalf("workers = %d, want %d", got, tc.expected)
			}
		})
	}
}

func TestStartBlockSignaturePrewarmReturnsBeforeWorkersFinish(t *testing.T) {
	blocks := make([]*types.Block, 2)
	for i := range blocks {
		pbTxs := make([]*corepb.Transaction, 32)
		for j := range pbTxs {
			pbTxs[j] = &corepb.Transaction{
				RawData:   &corepb.TransactionRaw{Timestamp: int64(i*32 + j + 1)},
				Signature: [][]byte{make([]byte, 65)},
			}
		}
		blocks[i] = types.NewBlockFromPB(&corepb.Block{Transactions: pbTxs})
	}

	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()
	prevHook := sigPrewarmJobHook
	defer func() { sigPrewarmJobHook = prevHook }()

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	var jobs atomic.Int64
	sigPrewarmJobHook = func() {
		jobs.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}

	returned := make(chan *SignaturePrewarmRun, 1)
	go func() { returned <- startBlockSignaturePrewarm(blocks, nil) }()
	var run *SignaturePrewarmRun
	defer func() {
		releaseOnce.Do(func() { close(release) })
		run.Wait()
	}()
	select {
	case run = <-returned:
	case <-time.After(2 * time.Second):
		releaseOnce.Do(func() { close(release) })
		select {
		case run = <-returned:
			run.Wait()
		case <-time.After(2 * time.Second):
		}
		t.Fatal("startBlockSignaturePrewarm waited for blocked workers")
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		releaseOnce.Do(func() { close(release) })
		t.Fatal("signature prewarm workers did not start")
	}
	if run.Ready() {
		t.Fatal("blocked signature prewarm reported ready")
	}
	if !run.Matches(blocks) {
		t.Fatal("signature prewarm handle did not match its source batch")
	}
	if got, want := run.Jobs(), 66; got != want {
		t.Fatalf("prewarm handle jobs = %d, want %d", got, want)
	}

	waitDone := make(chan struct{})
	go func() {
		run.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
		releaseOnce.Do(func() { close(release) })
		t.Fatal("prewarm Wait returned before workers were released")
	case <-time.After(25 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("prewarm Wait did not join released workers")
	}
	if !run.Ready() {
		t.Fatal("joined signature prewarm did not report ready")
	}
	if run.WallTime() <= 0 {
		t.Fatalf("prewarm wall time = %v, want positive", run.WallTime())
	}
	if got, want := jobs.Load(), int64(66); got != want {
		t.Fatalf("prewarm jobs = %d, want %d", got, want)
	}
}

func TestSignaturePrewarmCancelFreezesWallTime(t *testing.T) {
	prevMin, prevMax, prevHook := ParallelSigVerifyMinTxs, ParallelSigVerifyMaxWorkers, sigPrewarmJobHook
	defer func() {
		ParallelSigVerifyMinTxs, ParallelSigVerifyMaxWorkers, sigPrewarmJobHook = prevMin, prevMax, prevHook
	}()
	// With a single worker blocked on its first job, the transaction job
	// cannot start before cancellation, even on a fast machine.
	ParallelSigVerifyMinTxs, ParallelSigVerifyMaxWorkers = 1, 1
	release := make(chan struct{})
	sigPrewarmJobHook = func() { <-release }
	block := types.NewBlockFromPB(&corepb.Block{Transactions: []*corepb.Transaction{makeBloomTestTx(1).Proto()}})
	before := blockPreprocessWallNanosCounter.Snapshot().Count()
	run := startBlockSignaturePrewarm([]*types.Block{block}, nil)
	run.Cancel()
	close(release)
	run.Wait()
	if !run.Canceled() || run.Ready() {
		t.Fatalf("canceled = %v, ready = %v, want true, false", run.Canceled(), run.Ready())
	}
	elapsed := run.WallTime()
	time.Sleep(time.Millisecond)
	if now := run.WallTime(); elapsed <= 0 || now != elapsed {
		t.Fatalf("wall time after cancellation = %v then %v, want stable positive duration", elapsed, now)
	}
	if delta := blockPreprocessWallNanosCounter.Snapshot().Count() - before; delta != 0 {
		t.Fatalf("incomplete run added %d ns to completed preprocessing", delta)
	}
}

func TestSignaturePrewarmForBlocksReusesMatchingRun(t *testing.T) {
	blocks := []*types.Block{types.NewBlockFromPB(&corepb.Block{
		Transactions: []*corepb.Transaction{{
			RawData:   &corepb.TransactionRaw{Timestamp: 1},
			Signature: [][]byte{make([]byte, 65)},
		}},
	})}
	other := []*types.Block{types.NewBlockFromPB(&corepb.Block{
		Transactions: []*corepb.Transaction{{
			RawData:   &corepb.TransactionRaw{Timestamp: 2},
			Signature: [][]byte{make([]byte, 65)},
		}},
	})}

	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()
	prevHook := sigPrewarmJobHook
	defer func() { sigPrewarmJobHook = prevHook }()
	var jobs atomic.Int64
	sigPrewarmJobHook = func() { jobs.Add(1) }

	bc := new(BlockChain)
	run := bc.StartSignaturePrewarm(blocks)
	run.Wait()
	before := jobs.Load()
	if got := bc.signaturePrewarmForBlocks(blocks, run); got != run {
		t.Fatal("matching prewarm run was not reused")
	}
	if got := jobs.Load(); got != before {
		t.Fatalf("matching reuse started duplicate jobs: before=%d after=%d", before, got)
	}
	if run.Matches(other) {
		t.Fatal("prewarm run matched a different batch")
	}
	replacement := bc.signaturePrewarmForBlocks(other, run)
	if replacement == run {
		t.Fatal("mismatched prewarm run was reused")
	}
	replacement.Wait()
}

func TestPrewarmedInsertJoinsRunWhenChainAlreadyClosed(t *testing.T) {
	blocks := []*types.Block{types.NewBlockFromPB(&corepb.Block{
		Transactions: []*corepb.Transaction{{
			RawData:   &corepb.TransactionRaw{Timestamp: 1},
			Signature: [][]byte{make([]byte, 65)},
		}},
	})}
	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()
	prevHook := sigPrewarmJobHook
	defer func() { sigPrewarmJobHook = prevHook }()

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	sigPrewarmJobHook = func() {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}

	bc := new(BlockChain)
	run := bc.StartSignaturePrewarm(blocks)
	defer func() {
		releaseOnce.Do(func() { close(release) })
		run.Wait()
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("signature prewarm worker did not start")
	}
	bc.closed.Store(true)
	returned := make(chan error, 1)
	go func() {
		returned <- bc.InsertSyncBlocksWithStageHookPrewarmed(blocks, nil, run)
	}()
	select {
	case err := <-returned:
		t.Fatalf("closed-chain insertion returned before joining prewarm: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-returned:
		if !errors.Is(err, ErrBlockChainClosed) {
			t.Fatalf("closed-chain insertion error = %v, want %v", err, ErrBlockChainClosed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("closed-chain insertion did not return after prewarm joined")
	}
}

// TestPrewarm_IdenticalAccept_OnVsOff: a batch of validly-signed blocks (header
// signatures + signed transfer txs) must insert identically whether the parallel
// pre-pass is ON (low threshold) or OFF (0). Both reach the same head; ON warms
// the cache (job counter > 0), OFF runs zero pre-pass jobs.
func TestPrewarm_IdenticalAccept_OnVsOff(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	senderKey, sender := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	genesis := fixedVerifyGenesis(witnessAddr, sender)

	// Each block carries one signed transfer from `sender`, referencing genesis
	// for TAPOS (the ring's only available block for these low heights).
	bcForRef := newVerifierChain(t, genesis)
	refBytes, refHash := genesisTaposRef(t, bcForRef)
	const nBlocks = 4
	txsFor := func(h uint64) []*types.Transaction {
		// Distinct amount per height keeps tx hashes (and thus sigs) unique.
		return []*types.Transaction{
			buildTransferTxWithRef(t, sender, recipient, int32(10+h), 0, refBytes, refHash, senderKey),
		}
	}
	raw := produceSignedBlocks(t, genesis, witnessKey, nBlocks, txsFor)

	run := func(minTxs int) (uint64, int64) {
		var head uint64
		var jobs atomic.Int64
		prevHook := sigPrewarmJobHook
		sigPrewarmJobHook = func() { jobs.Add(1) }
		defer func() { sigPrewarmJobHook = prevHook }()
		withMinTxs(minTxs, func() {
			bc := newVerifierChain(t, genesis)
			if err := bc.InsertBlocks(unmarshalBatch(t, raw)); err != nil {
				t.Fatalf("InsertBlocks (minTxs=%d): %v", minTxs, err)
			}
			head = bc.CurrentBlock().Number()
		})
		return head, jobs.Load()
	}

	headOn, jobsOn := run(1)   // pre-pass ON
	headOff, jobsOff := run(0) // pre-pass OFF (kill switch)

	if headOn != nBlocks || headOff != nBlocks {
		t.Fatalf("head mismatch: on=%d off=%d, want %d", headOn, headOff, nBlocks)
	}
	// ON must have warmed: nBlocks header jobs + nBlocks tx jobs = 8.
	if jobsOn == 0 {
		t.Fatalf("pre-pass ON ran 0 recovery jobs; cache was not warmed")
	}
	if want := int64(2 * nBlocks); jobsOn != want {
		t.Fatalf("pre-pass ON ran %d jobs, want %d (header+tx per block)", jobsOn, want)
	}
	// OFF must be a true kill switch: zero pre-pass jobs.
	if jobsOff != 0 {
		t.Fatalf("pre-pass OFF ran %d jobs, want 0 (kill switch)", jobsOff)
	}
}

func TestInsertBlocksSkipsPrewarmWithoutEngine(t *testing.T) {
	witnessKey, witnessAddr := keyAndAddr(t)
	senderKey, sender := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	genesis := fixedVerifyGenesis(witnessAddr, sender)

	refChain := newVerifierChain(t, genesis)
	refBytes, refHash := genesisTaposRef(t, refChain)
	defer func() { _ = refChain.Close() }()
	raw := produceSignedBlocks(t, genesis, witnessKey, 2, func(height uint64) []*types.Transaction {
		return []*types.Transaction{
			buildTransferTxWithRef(t, sender, recipient, int32(10+height), 0, refBytes, refHash, senderKey),
		}
	})

	diskdb := ethrawdb.NewMemoryDatabase()
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bc.Close() }()

	var jobs atomic.Int64
	prevHook := sigPrewarmJobHook
	sigPrewarmJobHook = func() { jobs.Add(1) }
	defer func() { sigPrewarmJobHook = prevHook }()
	withMinTxs(1, func() {
		if err := bc.InsertBlocks(unmarshalBatch(t, raw)); err != nil {
			t.Fatalf("engine-less InsertBlocks: %v", err)
		}
	})
	if got := jobs.Load(); got != 0 {
		t.Fatalf("engine-less prewarm jobs = %d, want 0", got)
	}
	if got := bc.CurrentBlock().Number(); got != 2 {
		t.Fatalf("engine-less replay head = %d, want 2", got)
	}
}

// TestPrewarm_IdenticalReject_BadTxSig: a batch whose 3rd block contains a tx
// signed by the wrong key must be rejected at that exact block — identically
// with the pre-pass ON and OFF. This is the load-bearing guarantee: the parallel
// pass warms the (failing) recovery but the serial envelope check still owns the
// reject, at the same index, with the same error.
func TestPrewarm_IdenticalReject_BadTxSig(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	senderKey, sender := keyAndAddr(t)
	wrongKey, _ := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	genesis := fixedVerifyGenesis(witnessAddr, sender)

	bcForRef := newVerifierChain(t, genesis)
	refBytes, refHash := genesisTaposRef(t, bcForRef)
	const badHeight = 3
	// A tx signed by wrongKey: a valid 65-byte signature that recovers fine but
	// whose signer is NOT in sender's permission set → ErrUnauthorizedSigner.
	badTx := buildTransferTxWithRef(t, sender, recipient, int32(10+badHeight), 0, refBytes, refHash, wrongKey)
	pbBlocks := produceBatchWithBadTx(t, genesis, witnessKey, badHeight, refBytes, refHash, sender, recipient, senderKey, badTx)

	run := func(minTxs int) (uint64, error) {
		var head uint64
		var insErr error
		withMinTxs(minTxs, func() {
			bc := newVerifierChain(t, genesis)
			insErr = bc.InsertBlocks(unmarshalBatch(t, pbBlocks))
			head = bc.CurrentBlock().Number()
		})
		return head, insErr
	}

	headOn, errOn := run(1)
	headOff, errOff := run(0)

	for _, c := range []struct {
		name string
		head uint64
		err  error
	}{{"on", headOn, errOn}, {"off", headOff, errOff}} {
		if c.err == nil {
			t.Fatalf("%s: expected rejection of the bad-sig block, got nil", c.name)
		}
		var rangeErr *InsertBlocksError
		if !errors.As(c.err, &rangeErr) {
			t.Fatalf("%s: error = %v, want InsertBlocksError", c.name, c.err)
		}
		if rangeErr.Index != badHeight-1 {
			t.Fatalf("%s: failed at index %d, want %d (the bad block)", c.name, rangeErr.Index, badHeight-1)
		}
		if !errors.Is(c.err, ErrUnauthorizedSigner) {
			t.Fatalf("%s: error = %v, want ErrUnauthorizedSigner", c.name, c.err)
		}
		// Only the two good blocks before the bad one committed.
		if c.head != badHeight-1 {
			t.Fatalf("%s: head = %d, want %d (committed up to the block before the bad one)", c.name, c.head, badHeight-1)
		}
	}
}

// TestPrewarm_IdenticalReject_MalformedTxSig is the recovery-FAILURE counterpart
// to the bad-signer test: the bad block's tx carries a 65-byte signature that
// passes the length/v-header gate but fails ECDSA recovery (zero r/s). The
// pre-pass memoizes the recovery error; the serial ValidateTxEnvelope reads the
// same memo and collapses it to ErrInvalidTxSignature — identically ON and OFF.
// This is the load-bearing "bad signature must still be rejected" guarantee.
func TestPrewarm_IdenticalReject_MalformedTxSig(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	senderKey, sender := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	genesis := fixedVerifyGenesis(witnessAddr, sender)

	bcForRef := newVerifierChain(t, genesis)
	refBytes, refHash := genesisTaposRef(t, bcForRef)
	const badHeight = 3
	// Build a well-formed tx, then replace its signature with a malformed but
	// right-length one (valid v=27 header, zero r/s) so SigToPub fails. The
	// envelope's len(sigs) (1) <= len(perm.Keys) (1) guard passes, so recovery
	// is reached and is the failing step.
	badTx := buildTransferTxWithRef(t, sender, recipient, int32(10+badHeight), 0, refBytes, refHash, senderKey)
	malformed := make([]byte, 65)
	malformed[64] = 27
	badTx.Proto().Signature = [][]byte{malformed}
	pbBlocks := produceBatchWithBadTx(t, genesis, witnessKey, badHeight, refBytes, refHash, sender, recipient, senderKey, badTx)

	run := func(minTxs int) (uint64, error) {
		var head uint64
		var insErr error
		withMinTxs(minTxs, func() {
			bc := newVerifierChain(t, genesis)
			insErr = bc.InsertBlocks(unmarshalBatch(t, pbBlocks))
			head = bc.CurrentBlock().Number()
		})
		return head, insErr
	}

	headOn, errOn := run(1)
	headOff, errOff := run(0)
	for _, c := range []struct {
		name string
		head uint64
		err  error
	}{{"on", headOn, errOn}, {"off", headOff, errOff}} {
		if !errors.Is(c.err, ErrInvalidTxSignature) {
			t.Fatalf("%s: error = %v, want ErrInvalidTxSignature", c.name, c.err)
		}
		var rangeErr *InsertBlocksError
		if errors.As(c.err, &rangeErr) && rangeErr.Index != badHeight-1 {
			t.Fatalf("%s: failed at index %d, want %d", c.name, rangeErr.Index, badHeight-1)
		}
		if c.head != badHeight-1 {
			t.Fatalf("%s: head = %d, want %d", c.name, c.head, badHeight-1)
		}
	}
}

// TestPrewarm_IdenticalReject_BadHeaderSig exercises the header-signature memo
// path: a batch whose 3rd block's HEADER is signed by the wrong key (so the
// recovered witness ≠ block.WitnessAddress) must be rejected at that block with
// dpos.ErrInvalidSignature — identically with the pre-pass ON and OFF. The
// pre-pass warms the (mismatching) witness recovery; the serial header check
// still owns the reject.
func TestPrewarm_IdenticalReject_BadHeaderSig(t *testing.T) {
	witnessKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&witnessKey.PublicKey)
	wrongKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	genesis := fixedVerifyGenesis(witnessAddr)
	const badHeight = 3

	// Good empty blocks 1..2 produced + applied; bad block 3 hand-built on top
	// and signed by the wrong key (header signature recovers to a non-witness).
	bc := newVerifierChain(t, genesis)
	pbBlocks := make([][]byte, 0, badHeight)
	for h := 1; h <= badHeight; h++ {
		ts := int64(h) * int64(params.BlockProducedInterval)
		if h == badHeight {
			parent := bc.CurrentBlock()
			pb := &corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
					Number:         int64(h),
					Timestamp:      ts,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnessAddr.Bytes(),
				}},
			}
			setTestBlockTransactionMerkleRoot(t, pb)
			blk := types.NewBlockFromPB(pb)
			if err := SignBlock(blk, wrongKey); err != nil { // wrong header signer
				t.Fatalf("sign bad-header block: %v", err)
			}
			b, _ := blk.Marshal()
			pbBlocks = append(pbBlocks, b)
			break
		}
		pool := txpool.New()
		res, err := BuildBlock(bc, pool, witnessAddr, ts)
		if err != nil {
			t.Fatalf("BuildBlock height %d: %v", h, err)
		}
		if err := SignBlock(res.Block, witnessKey); err != nil {
			t.Fatalf("SignBlock height %d: %v", h, err)
		}
		if err := bc.InsertBlock(res.Block); err != nil {
			t.Fatalf("producer InsertBlock height %d: %v", h, err)
		}
		b, _ := res.Block.Marshal()
		pbBlocks = append(pbBlocks, b)
	}

	run := func(minTxs int) (uint64, error) {
		var head uint64
		var insErr error
		withMinTxs(minTxs, func() {
			vc := newVerifierChain(t, genesis)
			insErr = vc.InsertBlocks(unmarshalBatch(t, pbBlocks))
			head = vc.CurrentBlock().Number()
		})
		return head, insErr
	}

	headOn, errOn := run(1)
	headOff, errOff := run(0)
	for _, c := range []struct {
		name string
		head uint64
		err  error
	}{{"on", headOn, errOn}, {"off", headOff, errOff}} {
		if !errors.Is(c.err, dpos.ErrInvalidSignature) {
			t.Fatalf("%s: error = %v, want dpos.ErrInvalidSignature", c.name, c.err)
		}
		var rangeErr *InsertBlocksError
		if errors.As(c.err, &rangeErr) && rangeErr.Index != badHeight-1 {
			t.Fatalf("%s: failed at index %d, want %d", c.name, rangeErr.Index, badHeight-1)
		}
		if c.head != badHeight-1 {
			t.Fatalf("%s: head = %d, want %d", c.name, c.head, badHeight-1)
		}
	}
}

// produceBatchWithBadTx builds a wire batch [good_1 .. good_{badHeight-1}, bad_{badHeight}].
// Good blocks each carry one signed transfer from senderKey, produced + applied on
// the running producer head so the bad block links to a real parent and carries a
// valid header signature. The bad block (height badHeight) carries the
// caller-supplied badTx and is hand-assembled — BuildBlock would silently drop a
// tx its validation rejects — and is NOT applied to the producer. The verifier
// must reject precisely at index badHeight-1, identically with the pre-pass on and
// off; the caller asserts which error.
func produceBatchWithBadTx(t *testing.T, genesis *params.Genesis, witnessKey *ecdsa.PrivateKey, badHeight int, refBytes, refHash []byte, sender, recipient tcommon.Address, senderKey *ecdsa.PrivateKey, badTx *types.Transaction) [][]byte {
	t.Helper()
	bc := newVerifierChain(t, genesis)
	witnessAddr := bc.ActiveWitnesses()[0]
	out := make([][]byte, 0, badHeight)
	for h := 1; h <= badHeight; h++ {
		ts := int64(h) * int64(params.BlockProducedInterval)
		if h == badHeight {
			// Hand-build the bad block on the producer's current head.
			parent := bc.CurrentBlock()
			pb := &corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
					Number:         int64(h),
					Timestamp:      ts,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnessAddr.Bytes(),
				}},
				Transactions: []*corepb.Transaction{badTx.Proto()},
			}
			setTestBlockTransactionMerkleRoot(t, pb)
			blk := types.NewBlockFromPB(pb)
			if err := SignBlock(blk, witnessKey); err != nil {
				t.Fatalf("sign bad block: %v", err)
			}
			b, err := blk.Marshal()
			if err != nil {
				t.Fatalf("marshal bad block: %v", err)
			}
			out = append(out, b)
			break
		}
		pool := txpool.New()
		pool.Add(buildTransferTxWithRef(t, sender, recipient, int32(10+h), 0, refBytes, refHash, senderKey))
		res, err := BuildBlock(bc, pool, witnessAddr, ts)
		if err != nil {
			t.Fatalf("BuildBlock height %d: %v", h, err)
		}
		if err := SignBlock(res.Block, witnessKey); err != nil {
			t.Fatalf("SignBlock height %d: %v", h, err)
		}
		if err := bc.InsertBlock(res.Block); err != nil {
			t.Fatalf("producer InsertBlock height %d: %v", h, err)
		}
		b, err := res.Block.Marshal()
		if err != nil {
			t.Fatalf("marshal height %d: %v", h, err)
		}
		out = append(out, b)
	}
	return out
}

func setTestBlockTransactionMerkleRoot(t *testing.T, block *corepb.Block) {
	t.Helper()
	root, err := types.TransactionMerkleRoot(block.Transactions)
	if err != nil {
		t.Fatalf("transaction merkle root: %v", err)
	}
	block.BlockHeader.RawData.TxTrieRoot = root.Bytes()
}

func TestSignaturePrewarmRejectsDifferentSourceAtSameGeneration(t *testing.T) {
	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()

	for _, tc := range []struct {
		name     string
		from, to txDupPrecheckSource
	}{
		{"pending_to_unfrozen", txDupPrecheckSourcePending, txDupPrecheckSourceUnfrozen},
		{"unfrozen_to_pending", txDupPrecheckSourceUnfrozen, txDupPrecheckSourcePending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := rawdb.NewMemoryDatabase()
			defer mem.Close()
			bc := &BlockChain{chaindb: rawdb.NewChainDB(mem, rawdb.NoopAncient{})}
			// Deliberately bypass the epoch bump to force a numerical collision.
			setSource := func(source txDupPrecheckSource) {
				if source == txDupPrecheckSourceUnfrozen {
					bc.unfrozenTxIndex.Store(NewUnfrozenTxIndex(6))
				} else {
					bc.unfrozenTxIndex.Store(nil)
				}
			}
			setSource(tc.from)
			tx := makeBloomTestTx(123)
			block := types.NewBlockFromPB(&corepb.Block{
				BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 10}},
				Transactions: []*corepb.Transaction{tx.Proto()},
			})
			blocks := []*types.Block{block}
			run := bc.StartSignaturePrewarm(blocks)
			run.Wait()
			slots, gen := run.txDupForBlock(block, nil)
			if len(slots) != 1 || slots[0].source != tc.from || slots[0].state.Load() != txDupPrecheckMiss {
				t.Fatalf("expected a prechecked miss from source %d", tc.from)
			}
			setSource(tc.to)
			if source, current := bc.currentTxDupPrecheckGen(true); source != tc.to || current != gen {
				t.Fatalf("source/gen = %d/%d, want %d/%d", source, current, tc.to, gen)
			}
			if err := rawdb.WriteTransactionIndex(mem, tx.Hash().Bytes(), 5); err != nil {
				t.Fatal(err)
			}
			before := txDupPrecheckFallbacksCounter.Snapshot().Count()
			if dup, err := bc.hasTransactionBeforeWithPrecheck(tx.Hash(), 10, true, gen, &slots[0]); err != nil || !dup {
				t.Fatalf("durable lookup after source change = (%v, %v), want (true, nil)", dup, err)
			}
			if delta := txDupPrecheckFallbacksCounter.Snapshot().Count() - before; delta != 1 {
				t.Fatalf("fallback count = %d, want 1", delta)
			}
			replacement := bc.signaturePrewarmForBlocksWithDupPrecheck(blocks, run, true)
			replacement.Wait()
			if !run.Canceled() || replacement == nil || replacement.txDupSource != tc.to {
				t.Fatalf("expected replacement with source %d", tc.to)
			}
		})
	}
}

func TestRecentTxBloomCountsOneHitAcrossUnfrozenAndDurableLookups(t *testing.T) {
	mem := rawdb.NewMemoryDatabase()
	defer mem.Close()
	bc := &BlockChain{chaindb: rawdb.NewChainDB(mem, rawdb.NoopAncient{})}
	const blockNum = recentTxWindowBlocks + 1
	bc.setUnfrozenTxIndex(NewUnfrozenTxIndex(blockNum - 2))
	for h := uint64(1); h < blockNum; h++ {
		bc.recentTxBloom.AddBlock(h, nil)
	}
	raw, canon := withDistinctTransactionIDs(t, makeBloomTestTx(999))
	for _, lookup := range []func() (bool, error){
		func() (bool, error) { return bc.hasTransactionBeforeHashes(raw, canon, true, blockNum) },
		func() (bool, error) {
			// Exercise foreground deduplication with an unmatched fallback slot;
			// a real prewarm worker may still record its own ChainDB Bloom skip in runSigJob.
			return bc.hasTransactionBeforeWithPrecheckHashes(raw, canon, true, blockNum, true, 0, &txDupPrecheckSlot{})
		},
	} {
		before := txDupBloomHitsCounter.Snapshot().Count()
		if found, err := lookup(); err != nil || found {
			t.Fatalf("absent transaction = (%v, %v), want (false, nil)", found, err)
		}
		if delta := txDupBloomHitsCounter.Snapshot().Count() - before; delta != 1 {
			t.Fatalf("Bloom hits = %d, want 1", delta)
		}
	}
	// A negative in just the unfrozen tail must still probe older durable rows.
	bc.recentTxBloom.ResetAfter(blockNum - 3)
	bc.recentTxBloom.AddBlock(blockNum-2, nil)
	bc.recentTxBloom.AddBlock(blockNum-1, nil)
	if err := rawdb.WriteTransactionIndex(mem, canon.Bytes(), 5); err != nil {
		t.Fatal(err)
	}
	if found, err := bc.hasTransactionBeforeHashes(raw, canon, true, blockNum); err != nil || !found {
		t.Fatalf("older canonical duplicate = (%v, %v), want (true, nil)", found, err)
	}
}

func TestSignaturePrewarmPrecheckInvalidatedOnAdvanceFrozenCoverage(t *testing.T) {
	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()

	mem := rawdb.NewMemoryDatabase()
	defer mem.Close()
	bc := &BlockChain{chaindb: rawdb.NewChainDB(mem, rawdb.NoopAncient{})}
	idx := NewUnfrozenTxIndex(0)
	bc.setUnfrozenTxIndex(idx)

	oldTx := makeBloomTestTx(505)
	idx.AddBlock(5, []*types.Transaction{oldTx})
	for h := uint64(1); h < 4100; h++ {
		if h == 5 {
			bc.recentTxBloom.AddBlock(h, []*types.Transaction{oldTx})
		} else {
			bc.recentTxBloom.AddBlock(h, nil)
		}
	}

	probeBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 4100}},
		Transactions: []*corepb.Transaction{oldTx.Proto()},
	})
	// Capture prewarm before block 5's tx index is durable in chaindb.
	run := bc.StartSignaturePrewarm([]*types.Block{probeBlock})
	run.Wait()
	slots, precheckGen := run.txDupForBlock(probeBlock, nil)
	if len(slots) != 1 || slots[0].source != txDupPrecheckSourceUnfrozen || slots[0].state.Load() != txDupPrecheckMiss {
		t.Fatalf("expected unfrozen precheck miss before freeze, got %+v", slots)
	}

	// Ancient/durable publication precedes OnEpochFrozen -> AdvanceFrozenCoverage.
	if err := rawdb.WriteTransactionIndex(mem, oldTx.Hash().Bytes(), 5); err != nil {
		t.Fatal(err)
	}
	idx.AdvanceFrozenCoverage(recentTxBloomSegmentBlocks)
	covered, may := bc.recentTxBloom.MayContainInRange(oldTx.Hash(), idx.FrozenCoverage(), probeBlock.Number()-1)
	if !covered || may {
		t.Fatalf("expected Bloom negative over unfrozen tail [%d, %d], got covered=%v may=%v",
			idx.FrozenCoverage(), probeBlock.Number()-1, covered, may)
	}

	bloomHitsBefore := txDupBloomHitsCounter.Snapshot().Count()
	hitsBefore := txDupPrecheckHitsCounter.Snapshot().Count()
	fbBefore := txDupPrecheckFallbacksCounter.Snapshot().Count()
	dup, err := bc.hasTransactionBeforeWithPrecheck(oldTx.Hash(), probeBlock.Number(), false, precheckGen, &slots[0])
	if err != nil || !dup {
		t.Fatalf("duplicate tx missed across AdvanceFrozenCoverage: dup=%v err=%v", dup, err)
	}
	if bloomDelta := txDupBloomHitsCounter.Snapshot().Count() - bloomHitsBefore; bloomDelta != 1 {
		t.Fatalf("expected unfrozen Bloom negative short-circuit hit, got delta=%d", bloomDelta)
	}
	if hitDelta := txDupPrecheckHitsCounter.Snapshot().Count() - hitsBefore; hitDelta != 0 {
		t.Fatalf("stale precheck slot unexpectedly hit (%d)", hitDelta)
	}
	if fbDelta := txDupPrecheckFallbacksCounter.Snapshot().Count() - fbBefore; fbDelta != 1 {
		t.Fatalf("expected 1 fallback to durable index, got %d", fbDelta)
	}
}

func TestTxDupPrecheckFastPathAndGenerationInvalidation(t *testing.T) {
	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()

	mem := ethrawdb.NewMemoryDatabase()
	bc := &BlockChain{
		db:      mem,
		chaindb: rawdb.NewChainDB(mem, rawdb.NoopAncient{}),
	}

	makeTx := func(nonce int64) *types.Transaction {
		return types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  nonce,
				Expiration: nonce + 60_000,
			},
		})
	}

	dupDurableTx := makeTx(100)
	dupPendingMovedTx := makeTx(101)
	freshTx := makeTx(102)

	// Block 5 is already durably indexed in chaindb.
	if err := rawdb.WriteTransactionIndex(mem, dupDurableTx.Hash().Bytes(), 5); err != nil {
		t.Fatal(err)
	}
	// Block 8 is still in pendingTxIndex (not yet written to chaindb).
	bc.pendingTxIndex.AddBlock(8, []*types.Transaction{dupPendingMovedTx})

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 10},
		},
		Transactions: []*corepb.Transaction{
			dupDurableTx.Proto(),
			dupPendingMovedTx.Proto(),
			freshTx.Proto(),
		},
	})

	run := bc.StartSignaturePrewarm([]*types.Block{blk})
	if run == nil {
		t.Fatal("expected non-nil prewarm run")
	}
	run.Wait()

	cursor := 0
	slots, gen := run.txDupForBlock(blk, &cursor)
	if len(slots) != 3 {
		t.Fatalf("slots = %d, want 3", len(slots))
	}

	// 1. Durable duplicate detected from precheck fast path.
	hitsBefore := txDupPrecheckHitsCounter.Snapshot().Count()
	if dup, err := bc.hasTransactionBeforeWithPrecheck(dupDurableTx.Hash(), 10, true, gen, &slots[0]); err != nil || !dup {
		t.Fatalf("expected durable duplicate to be detected, got dup=%v err=%v", dup, err)
	}
	// 2. Fresh tx confirmed miss from precheck fast path.
	if dup, err := bc.hasTransactionBeforeWithPrecheck(freshTx.Hash(), 10, true, gen, &slots[2]); err != nil || dup {
		t.Fatalf("expected fresh tx to report non-duplicate, got dup=%v err=%v", dup, err)
	}
	if txDupPrecheckHitsCounter.Snapshot().Count()-hitsBefore != 2 {
		t.Fatalf("expected 2 precheck hits, got %d", txDupPrecheckHitsCounter.Snapshot().Count()-hitsBefore)
	}

	// 3. Pending duplicate caught by pendingTxIndex before consulting precheck.
	if dup, err := bc.hasTransactionBeforeWithPrecheck(dupPendingMovedTx.Hash(), 10, true, gen, &slots[1]); err != nil || !dup {
		t.Fatalf("expected pending duplicate to be detected, got dup=%v err=%v", dup, err)
	}

	// 4. Simulate StageTxLookup moving block 8 from pendingTxIndex to chaindb
	// AFTER precheck ran: PruneUpTo bumps pruneGen, forcing synchronous fallback
	// so dupPendingMovedTx is still caught with zero false negatives.
	if err := rawdb.WriteTransactionIndex(mem, dupPendingMovedTx.Hash().Bytes(), 8); err != nil {
		t.Fatal(err)
	}
	bc.pendingTxIndex.PruneUpTo(8)
	fallbacksBefore := txDupPrecheckFallbacksCounter.Snapshot().Count()
	if dup, err := bc.hasTransactionBeforeWithPrecheck(dupPendingMovedTx.Hash(), 10, true, gen, &slots[1]); err != nil || !dup {
		t.Fatalf("expected duplicate moved from pendingTxIndex to chaindb to be caught via fallback, got dup=%v err=%v", dup, err)
	}
	if txDupPrecheckFallbacksCounter.Snapshot().Count()-fallbacksBefore != 1 {
		t.Fatalf("expected fallback after PruneUpTo generation bump")
	}

	// 5. Simulate fork rewind when pendingTxIndex is already empty: durable
	// orphaned tx- row deleted on disk + RewindAfter must still bump pruneGen so
	// a stale precheck Hit does not falsely reject a valid Fork-B re-inclusion.
	bc.pendingTxIndex.PruneUpTo(100) // drain pendingTxIndex completely
	runReorg := bc.StartSignaturePrewarm([]*types.Block{blk})
	runReorg.Wait()
	cursor = 0
	slotsReorg, genReorg := runReorg.txDupForBlock(blk, &cursor)
	if slotsReorg[0].state.Load() != txDupPrecheckHit {
		t.Fatalf("expected precheck hit on durable tx before rewind, got state=%d", slotsReorg[0].state.Load())
	}
	if err := rawdb.DeleteTransactionIndex(mem, dupDurableTx.Hash().Bytes()); err != nil {
		t.Fatal(err)
	}
	bc.pendingTxIndex.RewindAfter(4)
	if bc.pendingTxIndex.PruneGeneration() == genReorg {
		t.Fatal("RewindAfter on empty pendingTxIndex must still bump pruneGen")
	}
	if dup, err := bc.hasTransactionBeforeWithPrecheck(dupDurableTx.Hash(), 10, true, genReorg, &slotsReorg[0]); err != nil || dup {
		t.Fatalf("expected orphaned tx after rewind to report non-duplicate, got dup=%v err=%v", dup, err)
	}

	// 6. Simulate buffered non-deferred tx-lookup write: blocks fast path until flushed.
	run2 := bc.StartSignaturePrewarm([]*types.Block{blk})
	run2.Wait()
	cursor = 0
	slots2, gen2 := run2.txDupForBlock(blk, &cursor)
	bc.noteNonDeferredTxLookupBlock(9)
	fallbacksBefore = txDupPrecheckFallbacksCounter.Snapshot().Count()
	if dup, err := bc.hasTransactionBeforeWithPrecheck(freshTx.Hash(), 10, true, gen2, &slots2[2]); err != nil || dup {
		t.Fatalf("fresh tx unexpectedly duplicated or errored: dup=%v err=%v", dup, err)
	}
	if txDupPrecheckFallbacksCounter.Snapshot().Count()-fallbacksBefore != 1 {
		t.Fatal("expected fallback while non-deferred tx-lookup block is unflushed")
	}
	// While nonDeferredTxLookupMaxBlock > 0, new prewarms skip wasted DB dup precheck.
	runSkipped := bc.StartSignaturePrewarm([]*types.Block{blk})
	runSkipped.Wait()
	cursor = 0
	if skippedSlots, _ := runSkipped.txDupForBlock(blk, &cursor); len(skippedSlots) != 0 {
		t.Fatalf("expected no dup precheck slots while nonDeferredTxLookupMaxBlock > 0, got %d", len(skippedSlots))
	}
	// Partial flush up to 8 must NOT clear nonDeferredTxLookupMaxBlock (9).
	bc.clearNonDeferredTxLookupFlushed(8)
	if bc.nonDeferredTxLookupMaxBlock.Load() != 9 {
		t.Fatalf("partial flush cleared nonDeferredTxLookupMaxBlock: got %d", bc.nonDeferredTxLookupMaxBlock.Load())
	}
	// Flush up to 9 clears it and bumps pruneGen.
	genBeforeFlush := bc.pendingTxIndex.PruneGeneration()
	bc.clearNonDeferredTxLookupFlushed(9)
	if bc.nonDeferredTxLookupMaxBlock.Load() != 0 || bc.pendingTxIndex.PruneGeneration() == genBeforeFlush {
		t.Fatal("full flush must clear nonDeferredTxLookupMaxBlock and bump pruneGen")
	}

	// 7. Non-deferred signaturePrewarmForBlocks skips dup precheck slots.
	runNonDeferred := bc.signaturePrewarmForBlocks([]*types.Block{blk}, nil)
	runNonDeferred.Wait()
	cursor = 0
	if ndSlots, _ := runNonDeferred.txDupForBlock(blk, &cursor); len(ndSlots) != 0 {
		t.Fatalf("expected non-deferred prewarm to skip dup precheck slots, got %d", len(ndSlots))
	}

	// 8. Corrupt tx-index row fails closed instead of silently reporting non-duplicate.
	corruptHash := freshTx.Hash()
	corruptKey := append([]byte("tx-"), corruptHash.Bytes()...)
	if err := mem.Put(corruptKey, []byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	runCorrupt := bc.StartSignaturePrewarm([]*types.Block{blk})
	runCorrupt.Wait()
	cursor = 0
	slotsCorrupt, genCorrupt := runCorrupt.txDupForBlock(blk, &cursor)
	if slotsCorrupt[2].state.Load() != txDupPrecheckError {
		t.Fatalf("expected precheck error on corrupt tx-index row, got state=%d", slotsCorrupt[2].state.Load())
	}
	if _, err := bc.hasTransactionBeforeWithPrecheck(corruptHash, 10, true, genCorrupt, &slotsCorrupt[2]); err == nil {
		t.Fatal("expected fail-closed error on corrupt tx-index row, got nil")
	}
}

func TestPendingTxIndexOrderedPruneRemoveRewindAndOutOfOrder(t *testing.T) {
	var idx pendingTxIndex
	// Monotonic insertion across >300 blocks exercises compaction, O(1) no-op
	// prune, incremental prune, RemoveBlock, and RewindAfter.
	txs := make([]*types.Transaction, 320)
	for i := range txs {
		txs[i] = types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockBytes: []byte{byte(i >> 8), byte(i)},
				Timestamp:     int64(i) + 1000,
			},
		})
		idx.AddBlock(uint64(i+1), []*types.Transaction{txs[i]})
	}
	if !idx.ordered || idx.minBlock != 1 || idx.maxBlock != 320 {
		t.Fatalf("unexpected ordered state: ordered=%v min=%d max=%d", idx.ordered, idx.minBlock, idx.maxBlock)
	}

	// Prune below minBlock must be a no-op (no pruneGen bump).
	gen0 := idx.PruneGeneration()
	idx.PruneUpTo(0)
	if idx.PruneGeneration() != gen0 {
		t.Fatal("PruneUpTo(0) should not bump pruneGen when minBlock=1")
	}

	// RemoveBlock on interior and minBlock.
	idx.RemoveBlock(2)
	idx.RemoveBlock(1)
	if idx.minBlock != 3 {
		t.Fatalf("minBlock after removing 1 and 2 = %d, want 3", idx.minBlock)
	}
	if idx.HasBefore(txs[0].Hash(), 500) || idx.HasBefore(txs[1].Hash(), 500) {
		t.Fatal("removed blocks 1 and 2 still visible")
	}
	if !idx.HasBefore(txs[2].Hash(), 500) {
		t.Fatal("block 3 should still be visible")
	}

	// Prune through 280 triggers queue compaction and advances minBlock to 281.
	idx.PruneUpTo(280)
	if idx.minBlock != 281 {
		t.Fatalf("minBlock after PruneUpTo(280) = %d, want 281", idx.minBlock)
	}
	if idx.HasBefore(txs[279].Hash(), 500) || !idx.HasBefore(txs[280].Hash(), 500) {
		t.Fatal("PruneUpTo(280) boundary mismatch")
	}

	// RewindAfter(300) drops 301..320 and updates maxBlock to 300.
	idx.RewindAfter(300)
	if !idx.ordered || idx.maxBlock != 300 {
		t.Fatalf("post-rewind ordered=%v max=%d, want true/300", idx.ordered, idx.maxBlock)
	}
	if idx.HasBefore(txs[300].Hash(), 500) || !idx.HasBefore(txs[299].Hash(), 500) {
		t.Fatal("RewindAfter(300) boundary mismatch")
	}

	// RemoveBlock on maxBlock trims trailing tombstones, updates maxBlock, and
	// preserves ordered=true when the same height is subsequently re-inserted
	// (e.g. single-block fork replacement).
	idx.RemoveBlock(300)
	if !idx.ordered || idx.maxBlock != 299 {
		t.Fatalf("post-RemoveBlock(300) ordered=%v max=%d, want true/299", idx.ordered, idx.maxBlock)
	}
	idx.AddBlock(300, []*types.Transaction{txs[299]})
	if !idx.ordered || idx.maxBlock != 300 {
		t.Fatalf("re-insert block 300 ordered=%v max=%d, want true/300", idx.ordered, idx.maxBlock)
	}

	// Out-of-order insert falls back cleanly and restores ordered=true once drained.
	oobTx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 999999},
	})
	idx.AddBlock(250, []*types.Transaction{oobTx})
	if idx.ordered {
		t.Fatal("expected out-of-order insert to disable ordered fast path")
	}
	if !idx.HasBefore(oobTx.Hash(), 251) {
		t.Fatal("expected out-of-order tx visible")
	}
	idx.PruneUpTo(300)
	if !idx.ordered || len(idx.byBlock) != 0 || len(idx.txBlock) != 0 {
		t.Fatalf("expected full drain to restore ordered=true, ordered=%v byBlock=%d txBlock=%d", idx.ordered, len(idx.byBlock), len(idx.txBlock))
	}
}

func TestStartSignaturePrewarmWithPointReadCursor(t *testing.T) {
	hot, err := pebbledb.New(t.TempDir(), 16, 64, "", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("open hot pebble: %v", err)
	}
	defer hot.Close()

	cdb := rawdb.NewChainDB(hot, nil)
	const txCount = 32
	pbTxs := make([]*corepb.Transaction, txCount)
	hashes := make([]tcommon.Hash, txCount)
	for i := 0; i < txCount; i++ {
		pbTxs[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{Timestamp: int64(1000 + i)},
		}
		hashes[i] = types.NewTransactionFromPB(pbTxs[i]).Hash()
	}
	// Persist half in hot tx-index so cursor hits and misses are both exercised.
	for i := 0; i < txCount; i += 2 {
		if err := rawdb.WriteTransactionIndex(cdb, hashes[i][:], uint64(50+i)); err != nil {
			t.Fatalf("WriteTransactionIndex: %v", err)
		}
	}
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 500},
		},
		Transactions: pbTxs,
	})

	var pending pendingTxIndex
	var closed atomic.Bool
	run := startBlockSignaturePrewarmWithDupPrecheck([]*types.Block{blk}, nil, cdb, &pending, &closed)
	if run == nil {
		t.Fatal("expected non-nil SignaturePrewarmRun")
	}
	run.Wait()

	slots, _ := run.txDupForBlock(blk, nil)
	if len(slots) != txCount {
		t.Fatalf("dup slots = %d, want %d", len(slots), txCount)
	}
	for i := range slots {
		slot := &slots[i]
		if slot.hash != hashes[i] {
			t.Fatalf("slot[%d] hash mismatch", i)
		}
		if i%2 == 0 {
			if slot.state.Load() != txDupPrecheckHit || slot.foundBlock != uint64(50+i) {
				t.Fatalf("slot[%d] = (state=%d, block=%d), want (hit, %d)", i, slot.state.Load(), slot.foundBlock, 50+i)
			}
		} else {
			if slot.state.Load() != txDupPrecheckMiss {
				t.Fatalf("slot[%d] state = %d, want miss", i, slot.state.Load())
			}
		}
	}
}

// TestPrewarm_StrictEcdsaProposal100_ZeroLegacyWasteAndModeMismatchReplace proves:
// (a) When Proposal 100 (allow_strict_ecdsa_validation == 1) is active,
// StartSignaturePrewarm warms ONLY the strict ECDSA memo (RecoverSignersWithMode(true)),
// achieving 100% cache hit on serial envelope validation with zero legacy
// RecoverSigners() invocations; and
// (b) If a lookahead SignaturePrewarmRun was started under legacy mode right
// before Proposal 100 published to dynPropsCache, signaturePrewarmForBlocks
// joins the stale-mode run and replaces it with a strict-mode run.
func TestPrewarm_StrictEcdsaProposal100_ZeroLegacyWasteAndModeMismatchReplace(t *testing.T) {
	witnessKey, witnessAddr := keyAndAddr(t)
	senderKey, sender := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	genesis := fixedVerifyGenesis(witnessAddr, sender)
	genesis.DynamicProperties["allow_strict_ecdsa_validation"] = 1

	refChain := newVerifierChain(t, genesis)
	refBytes, refHash := genesisTaposRef(t, refChain)
	_ = refChain.Close()

	const nBlocks, txsPerBlock = 4, 6
	raw := produceSignedBlocks(t, genesis, witnessKey, nBlocks, func(h uint64) []*types.Transaction {
		txs := make([]*types.Transaction, txsPerBlock)
		for i := range txs {
			txs[i] = buildTransferTxWithRef(t, sender, recipient, int32(h*100+uint64(i)+1), 0, refBytes, refHash, senderKey)
		}
		return txs
	})

	withMinTxs(1, func() {
		bc := newVerifierChain(t, genesis)
		defer func() { _ = bc.Close() }()

		blocks := unmarshalBatch(t, raw)
		run := bc.StartSignaturePrewarm(blocks)
		if run == nil {
			t.Fatal("expected non-nil SignaturePrewarmRun")
		}
		if !run.StrictECDSA() {
			t.Fatal("expected SignaturePrewarmRun.StrictECDSA() == true when Proposal 100 is active")
		}
		run.Wait()

		for bIdx, blk := range blocks {
			for tIdx, tx := range blk.Transactions() {
				if !tx.HasVerifiedSigners(true) {
					t.Fatalf("block %d tx %d: strict signer memo not warmed", bIdx+1, tIdx)
				}
				if tx.HasCachedSigners(false) {
					t.Fatalf("block %d tx %d: legacy signer memo was unexpectedly computed under Proposal 100", bIdx+1, tIdx)
				}
			}
		}

		var extraJobs atomic.Int64
		prevHook := sigPrewarmJobHook
		sigPrewarmJobHook = func() { extraJobs.Add(1) }
		defer func() { sigPrewarmJobHook = prevHook }()

		reusedBefore := blockPreprocessReusedRunsCounter.Snapshot().Count()
		if err := bc.InsertSyncBlocksWithStageHookPrewarmed(blocks, nil, run); err != nil {
			t.Fatalf("InsertSyncBlocksWithStageHookPrewarmed: %v", err)
		}
		if blockPreprocessReusedRunsCounter.Snapshot().Count()-reusedBefore != 1 {
			t.Fatal("expected matching strict SignaturePrewarmRun to be reused")
		}
		if got := extraJobs.Load(); got != 0 {
			t.Fatalf("reused prewarm run spawned %d duplicate jobs, want 0", got)
		}
		if got := bc.CurrentBlock().Number(); got != nBlocks {
			t.Fatalf("head = %d, want %d", got, nBlocks)
		}
		// Confirm serial execution also never triggered legacy RecoverSigners().
		for bIdx, blk := range blocks {
			for tIdx, tx := range blk.Transactions() {
				if tx.HasCachedSigners(false) {
					t.Fatalf("block %d tx %d: serial execution unexpectedly computed legacy signer memo", bIdx+1, tIdx)
				}
			}
		}
	})

	// Mode-mismatch replacement: lookahead started while strict=false, then DP flips to strict=true.
	withMinTxs(1, func() {
		legacyGenesis := fixedVerifyGenesis(witnessAddr, sender)
		bc := newVerifierChain(t, legacyGenesis)
		defer func() { _ = bc.Close() }()

		blocks := unmarshalBatch(t, raw)
		staleRun := bc.StartSignaturePrewarm(blocks)
		if staleRun == nil || staleRun.StrictECDSA() {
			t.Fatalf("expected legacy lookahead run before Proposal 100 flip, got %+v", staleRun)
		}
		dpFlipped := bc.DynProps()
		dpFlipped.Set("allow_strict_ecdsa_validation", 1)
		bc.SetDynPropsCacheForTest(dpFlipped)

		mismatchBefore := blockPreprocessMismatchedRunsCounter.Snapshot().Count()
		replacement := bc.signaturePrewarmForBlocksWithDupPrecheck(blocks, staleRun, true)
		if replacement == nil || replacement == staleRun || !replacement.StrictECDSA() {
			t.Fatal("expected stale legacy lookahead run to be replaced by a strict run after Proposal 100 flip")
		}
		replacement.Wait()
		if blockPreprocessMismatchedRunsCounter.Snapshot().Count()-mismatchBefore != 1 {
			t.Fatal("expected mismatched_runs counter increment on ECDSA mode transition")
		}
		for _, blk := range blocks {
			for _, tx := range blk.Transactions() {
				if !tx.HasVerifiedSigners(true) {
					t.Fatal("replacement strict run did not warm strict signer memo")
				}
			}
		}
	})
}

// TestPrewarm_MidBatchProposal100FlipAndMidBlockPermissionUpdate exercises an
// end-to-end 6-block DPoS batch where:
//   - Block #1 records SR wire version 39 (forks.Version483).
//   - Block #2 creates Proposal #1 ({100: 1} -> allow_strict_ecdsa_validation=1)
//     expiring at the second maintenance boundary.
//   - Block #3 approves Proposal #1 AND executes a transfer with a 69-byte
//     trailing-garbage signature (legal pre-Proposal-100).
//   - Block #4 (baseTime+27_000) runs maintenance, activating Proposal 100 MID-BATCH.
//   - Block #5 rotates the owner to a 2-of-3 permission and still accepts
//     a transfer signed by the old key. Only block #6 accepts {keyB, keyC}.
//   - A companion bad batch [#1..#4, #5_bad69B] places a 69-byte trailing-garbage
//     signature in Block #5: even though pre-batch legacy prewarm succeeds on it,
//     serial post-maintenance validation MUST reject Block #5 with
//     ErrInvalidTxSignature identically with prewarm ON and OFF.
func TestPrewarm_MidBatchProposal100FlipAndMidBlockPermissionUpdate(t *testing.T) {
	witnessKey, witnessAddr := keyAndAddr(t)
	senderKey, sender := keyAndAddr(t)
	keyB, addrB := keyAndAddr(t)
	keyC, addrC := keyAndAddr(t)
	_, addrD := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	const baseTime = int64(18_000) * 100_000_000 // 1_800_000_000_000 > HardForkTime (1596780000000)
	cfg := *params.MainnetChainConfig
	cfg.BlockVersion = forks.Version483(false)
	genesis := &params.Genesis{
		Config:    &cfg,
		Timestamp: baseTime,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 5_000_000_000_000},
			{Address: sender, Balance: 5_000_000_000_000},
		},
		Witnesses: []params.GenesisWitness{{Address: witnessAddr, VoteCount: 1000, URL: "http://sr1"}},
		DynamicProperties: map[string]int64{
			"maintenance_time_interval": 18_000,
			"next_maintenance_time":     baseTime + 9_000,
			"proposal_expire_time":      1, // zero selects the three-day network default
			"allow_multi_sign":          1,
		},
	}

	newChain := func() *BlockChain {
		diskdb := ethrawdb.NewMemoryDatabase()
		if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
			t.Fatal(err)
		}
		bc, err := NewBlockChain(diskdb, state.NewDatabase(diskdb), &cfg)
		if err != nil {
			t.Fatal(err)
		}
		bc.SetEngine(dpos.New(bc))
		return bc
	}

	signTx := func(raw *corepb.TransactionRaw, keys ...*ecdsa.PrivateKey) *types.Transaction {
		tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: raw})
		h := tx.Hash()
		for _, k := range keys {
			sig, err := crypto.Sign(h[:], k)
			if err != nil {
				t.Fatal(err)
			}
			tx.Proto().Signature = append(tx.Proto().Signature, sig)
		}
		return tx
	}

	producer := newChain()
	defer func() { _ = producer.Close() }()
	refBytes, refHash := genesisTaposRef(t, producer)
	makeTransfer := func(ts int64, amount int64, permID int32, keys ...*ecdsa.PrivateKey) *types.Transaction {
		param, err := anypb.New(&contractpb.TransferContract{
			OwnerAddress: sender.Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       amount,
		})
		if err != nil {
			t.Fatal(err)
		}
		return signTx(&corepb.TransactionRaw{
			RefBlockBytes: refBytes,
			RefBlockHash:  refHash,
			Expiration:    ts + 60_000,
			Timestamp:     ts,
			Contract: []*corepb.Transaction_Contract{{
				Type:         corepb.Transaction_Contract_TransferContract,
				Parameter:    param,
				PermissionId: permID,
			}},
		}, keys...)
	}

	wireBlocks := make([][]byte, 0, 5)
	buildAndApply := func(ts int64, txs ...*types.Transaction) {
		pool := txpool.New()
		for _, tx := range txs {
			if err := pool.Add(tx); err != nil {
				t.Fatalf("pool.Add at ts=%d: %v", ts, err)
			}
		}
		res, err := BuildBlock(producer, pool, witnessAddr, ts)
		if err != nil {
			t.Fatalf("BuildBlock at ts=%d: %v", ts, err)
		}
		if len(res.FailedTxIDs) != 0 || len(res.Block.Transactions()) != len(txs) {
			t.Fatalf("BuildBlock at ts=%d packed %d/%d txs (failed=%v)", ts, len(res.Block.Transactions()), len(txs), res.FailedTxIDs)
		}
		if err := SignBlock(res.Block, witnessKey); err != nil {
			t.Fatalf("SignBlock at ts=%d: %v", ts, err)
		}
		if err := producer.InsertBlock(res.Block); err != nil {
			t.Fatalf("producer.InsertBlock at ts=%d: %v", ts, err)
		}
		b, err := res.Block.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		wireBlocks = append(wireBlocks, b)
	}

	// Block #1 (t=baseTime+3000): normal transfer + records SR block version 40 (Version483).
	buildAndApply(baseTime+3_000, makeTransfer(baseTime+3_000, 100, 0, senderKey))

	// Block #2 (t=baseTime+6000): create Proposal #1 activating parameter 100 (Proposal 100) at baseTime+27_000.
	propCreateAny, err := anypb.New(&contractpb.ProposalCreateContract{
		OwnerAddress: witnessAddr.Bytes(),
		Parameters:   map[int64]int64{100: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	propCreateTx := signTx(&corepb.TransactionRaw{
		RefBlockBytes: refBytes,
		RefBlockHash:  refHash,
		Expiration:    baseTime + 66_000,
		Timestamp:     baseTime + 6_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_ProposalCreateContract,
			Parameter: propCreateAny,
		}},
	}, witnessKey)
	buildAndApply(baseTime+6_000, propCreateTx)

	// Block #3 (t=baseTime+9000): approve Proposal #1 + include a 69-byte trailing-garbage signature tx (valid pre-100!).
	propApproveAny, err := anypb.New(&contractpb.ProposalApproveContract{
		OwnerAddress:  witnessAddr.Bytes(),
		ProposalId:    1,
		IsAddApproval: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	propApproveTx := signTx(&corepb.TransactionRaw{
		RefBlockBytes: refBytes,
		RefBlockHash:  refHash,
		Expiration:    baseTime + 69_000,
		Timestamp:     baseTime + 9_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_ProposalApproveContract,
			Parameter: propApproveAny,
		}},
	}, witnessKey)
	pre100Tx69 := makeTransfer(baseTime+9_000, 200, 0, senderKey)
	pre100Tx69.Proto().Signature[0] = append(append([]byte(nil), pre100Tx69.Proto().Signature[0]...), 0xca, 0xfe, 0xba, 0xbe)
	buildAndApply(baseTime+9_000, propApproveTx, pre100Tx69)

	// Block #4 (t=baseTime+27000): maintenance boundary #2 activates Proposal 100!
	if producer.DynProps().AllowStrictEcdsaValidation() {
		t.Fatal("Proposal 100 unexpectedly active before maintenance block #4")
	}
	buildAndApply(baseTime+27_000, makeTransfer(baseTime+27_000, 300, 0, senderKey))
	if !producer.DynProps().AllowStrictEcdsaValidation() {
		t.Fatal("expected maintenance block #4 to activate Proposal 100 (allow_strict_ecdsa_validation=1)")
	}

	// Compute exact post-maintenance timestamp for Block #5.
	dpAfter4 := producer.DynProps()
	ts5 := dpos.SlotTime(1, producer.CurrentBlock().Timestamp(), producer.GenesisTimestamp(), dpAfter4.StateFlag() == 1, dpAfter4.MaintenanceSkipSlots())
	parent4 := producer.CurrentBlock()

	// Build bad Block #5_bad69B first against parent4: a 69-byte trailing-garbage sig MUST now fail!
	post100BadTx69 := makeTransfer(ts5, 400, 0, senderKey)
	post100BadTx69.Proto().Signature[0] = append(append([]byte(nil), post100BadTx69.Proto().Signature[0]...), 0x11, 0x22, 0x33, 0x44)
	badBlk5PB := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number:         5,
			Timestamp:      ts5,
			ParentHash:     parent4.Hash().Bytes(),
			WitnessAddress: witnessAddr.Bytes(),
			Version:        cfg.EffectiveBlockVersion(),
		}},
		Transactions: []*corepb.Transaction{post100BadTx69.Proto()},
	}
	setTestBlockTransactionMerkleRoot(t, badBlk5PB)
	badBlk5 := types.NewBlockFromPB(badBlk5PB)
	if err := SignBlock(badBlk5, witnessKey); err != nil {
		t.Fatal(err)
	}
	badBlk5Bytes, err := badBlk5.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	badWireBatch := append(append([][]byte(nil), wireBlocks...), badBlk5Bytes)

	// Received block #5 verifies both transactions with the old permissions.
	ops := make([]byte, 32)
	transferOp := int(corepb.Transaction_Contract_TransferContract)
	ops[transferOp/8] |= 1 << uint(transferOp%8)
	permAny, err := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: sender.Bytes(),
		Owner: &corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      2,
			Keys: []*corepb.Key{
				{Address: addrB.Bytes(), Weight: 1},
				{Address: addrC.Bytes(), Weight: 1},
				{Address: addrD.Bytes(), Weight: 1},
			},
		},
		Actives: []*corepb.Permission{{
			Type:           corepb.Permission_Active,
			Id:             2,
			PermissionName: "active0",
			Threshold:      2,
			Operations:     ops,
			Keys: []*corepb.Key{
				{Address: addrB.Bytes(), Weight: 1},
				{Address: addrC.Bytes(), Weight: 1},
				{Address: addrD.Bytes(), Weight: 1},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	permUpdateTx := signTx(&corepb.TransactionRaw{
		RefBlockBytes: refBytes,
		RefBlockHash:  refHash,
		Expiration:    ts5 + 60_000,
		Timestamp:     ts5,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_AccountPermissionUpdateContract,
			Parameter: permAny,
		}},
	}, senderKey)
	postRotTransferTx := makeTransfer(ts5, 555, 2, keyB, keyC)

	goodBlk5PB := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number:         5,
			Timestamp:      ts5,
			ParentHash:     parent4.Hash().Bytes(),
			WitnessAddress: witnessAddr.Bytes(),
			Version:        cfg.EffectiveBlockVersion(),
		}},
		Transactions: []*corepb.Transaction{permUpdateTx.Proto(), makeTransfer(ts5, 444, 0, senderKey).Proto()},
	}
	early := proto.Clone(goodBlk5PB).(*corepb.Block)
	early.Transactions[1] = postRotTransferTx.Proto()
	setTestBlockTransactionMerkleRoot(t, early)
	earlyBlock := types.NewBlockFromPB(early)
	if err := SignBlock(earlyBlock, witnessKey); err != nil {
		t.Fatal(err)
	}
	earlyBytes, err := earlyBlock.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	for _, minTxs := range []int{1, 0} {
		withMinTxs(minTxs, func() {
			vc := newChain()
			defer vc.Close()
			err := vc.InsertBlocks(unmarshalBatch(t, append(append([][]byte(nil), wireBlocks...), earlyBytes)))
			if !errors.Is(err, ErrPermissionNotFound) || vc.CurrentBlock().Number() != 4 {
				t.Fatalf("premature keys (minTxs=%d): head %d err %v", minTxs, vc.CurrentBlock().Number(), err)
			}
		})
	}
	setTestBlockTransactionMerkleRoot(t, goodBlk5PB)
	goodBlk5 := types.NewBlockFromPB(goodBlk5PB)
	if err := SignBlock(goodBlk5, witnessKey); err != nil {
		t.Fatal(err)
	}
	if err := producer.InsertBlock(goodBlk5); err != nil {
		t.Fatalf("producer.InsertBlock(goodBlk5): %v", err)
	}
	goodBlk5Bytes, err := goodBlk5.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	wireBlocks = append(wireBlocks, goodBlk5Bytes)
	dpAfter5 := producer.DynProps()
	ts6 := dpos.SlotTime(1, ts5, producer.GenesisTimestamp(), dpAfter5.StateFlag() == 1, dpAfter5.MaintenanceSkipSlots())
	buildAndApply(ts6, postRotTransferTx)
	goodWireBatch := wireBlocks

	// 1. Valid 6-block batch [#1..#6] must commit identically with prewarm ON and OFF.
	runGood := func(minTxs int) (uint64, tcommon.Hash, int64) {
		var head uint64
		var root tcommon.Hash
		var recipBal int64
		withMinTxs(minTxs, func() {
			vc := newChain()
			defer func() { _ = vc.Close() }()
			batch := unmarshalBatch(t, goodWireBatch)
			if err := vc.InsertBlocks(batch); err != nil {
				t.Fatalf("InsertBlocks goodWireBatch (minTxs=%d): %v", minTxs, err)
			}
			if !vc.DynProps().AllowStrictEcdsaValidation() {
				t.Fatalf("minTxs=%d: Proposal 100 not active after block #5", minTxs)
			}
			if minTxs > 0 {
				// Prewarm started at genesis (strict=false), warming legacy memo, while
				// post-maintenance block #5 ALSO populated strict memo on its txs!
				for i, tx := range batch[4].Transactions() {
					if !tx.HasVerifiedSigners(true) {
						t.Fatalf("block #5 tx %d missing verified strict signer memo after mid-batch Proposal 100 flip", i)
					}
				}
			}
			head = vc.CurrentBlock().Number()
			root = vc.HeadStateRoot()
			sdb, err := vc.openCurrentState()
			if err != nil {
				t.Fatal(err)
			}
			recipBal = sdb.GetBalance(recipient)
		})
		return head, root, recipBal
	}
	headOn, rootOn, balOn := runGood(1)
	headOff, rootOff, balOff := runGood(0)
	if headOn != 6 || headOff != 6 || rootOn != rootOff || balOn != balOff || balOn != 100+200+300+444+555 {
		t.Fatalf("mid-batch Proposal 100 + mid-block permission update divergence: on=(head=%d root=%x bal=%d) off=(head=%d root=%x bal=%d)",
			headOn, rootOn, balOn, headOff, rootOff, balOff)
	}

	// 2. Bad 5-block batch [#1..#4, #5_bad69B] must reject at index 4 (Block #5) with
	// ErrInvalidTxSignature identically with prewarm ON and OFF, proving pre-batch
	// legacy prewarming never leaks across a mid-batch Proposal 100 activation.
	for _, minTxs := range []int{1, 0} {
		withMinTxs(minTxs, func() {
			vc := newChain()
			defer func() { _ = vc.Close() }()
			batch := unmarshalBatch(t, badWireBatch)
			err := vc.InsertBlocks(batch)
			if !errors.Is(err, ErrInvalidTxSignature) {
				t.Fatalf("badWireBatch (minTxs=%d) err = %v, want ErrInvalidTxSignature", minTxs, err)
			}
			var rangeErr *InsertBlocksError
			if !errors.As(err, &rangeErr) || rangeErr.Index != 4 {
				t.Fatalf("badWireBatch (minTxs=%d) rangeErr = %v, want index 4", minTxs, err)
			}
			if got := vc.CurrentBlock().Number(); got != 4 {
				t.Fatalf("badWireBatch (minTxs=%d) head = %d, want 4", minTxs, got)
			}
		})
	}
}

// TestPrewarm_OversizedMultiSigDoSCap verifies that transactions carrying more
// than maxPrewarmSignatures (5) signatures skip background ECDSA recovery
// entirely so hostile 50-signature spam is rejected with ErrTooManySignatures
// in O(1) with zero ECDSA recoveries on both worker and serial paths, while an
// six-key permission can validate inline only if total_sign_num allows it.
func TestPrewarm_OversizedMultiSigDoSCap(t *testing.T) {
	witnessKey, witnessAddr := keyAndAddr(t)
	senderKey, sender := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	genesis := fixedVerifyGenesis(witnessAddr, sender)
	genesis.DynamicProperties["allow_strict_ecdsa_validation"] = 1

	bcForRef := newVerifierChain(t, genesis)
	refBytes, refHash := genesisTaposRef(t, bcForRef)
	_ = bcForRef.Close()

	// Craft a hostile tx attaching 50 garbage 65-byte signatures (>> maxPrewarmSignatures=5).
	spamTx := buildTransferTxWithRef(t, sender, recipient, 99, 0, refBytes, refHash)
	garbageSigs := make([][]byte, 50)
	for i := range garbageSigs {
		sig := make([]byte, 65)
		sig[0] = byte(i + 1)
		sig[32] = byte(i + 1)
		sig[64] = 27
		garbageSigs[i] = sig
	}
	spamTx.Proto().Signature = garbageSigs

	const badHeight = 3
	pbBlocks := produceBatchWithBadTx(t, genesis, witnessKey, badHeight, refBytes, refHash, sender, recipient, senderKey, spamTx)

	for _, minTxs := range []int{1, 0} {
		withMinTxs(minTxs, func() {
			vc := newVerifierChain(t, genesis)
			defer func() { _ = vc.Close() }()
			batch := unmarshalBatch(t, pbBlocks)
			skippedBefore := blockPreprocessOversizedSigsSkippedCounter.Snapshot().Count()

			err := vc.InsertBlocks(batch)
			if !errors.Is(err, ErrTooManySignatures) {
				t.Fatalf("minTxs=%d: err = %v, want ErrTooManySignatures", minTxs, err)
			}
			var rangeErr *InsertBlocksError
			if !errors.As(err, &rangeErr) || rangeErr.Index != badHeight-1 {
				t.Fatalf("minTxs=%d: rangeErr = %v, want index %d", minTxs, err, badHeight-1)
			}
			if got := vc.CurrentBlock().Number(); got != badHeight-1 {
				t.Fatalf("minTxs=%d: head = %d, want %d", minTxs, got, badHeight-1)
			}

			badBlockTx := batch[badHeight-1].Transactions()[0]
			if minTxs > 0 {
				if blockPreprocessOversizedSigsSkippedCounter.Snapshot().Count()-skippedBefore != 1 {
					t.Fatal("expected oversized_sigs_skipped counter increment during prewarm")
				}
			}
			// Neither background prewarm nor serial ValidateTxEnvelopeOnNetwork may run
			// ECDSA recovery on the 50-signature spam transaction!
			if badBlockTx.HasCachedSigners(false) || badBlockTx.HasCachedSigners(true) {
				t.Fatalf("minTxs=%d: 50-sig spam tx unexpectedly ran ECDSA recovery", minTxs)
			}
		})
	}

	// A six-key permission skips prewarm. The serial path must still respect
	// total_sign_num before recovering those signers.
	const customKeys = maxPrewarmSignatures + 1
	keys := make([]*ecdsa.PrivateKey, customKeys)
	permKeys := make([]*corepb.Key, customKeys)
	for i := 0; i < customKeys; i++ {
		k, addr := keyAndAddr(t)
		keys[i] = k
		permKeys[i] = &corepb.Key{Address: addr.Bytes(), Weight: 1}
	}
	tx6 := buildTransferTxWithRef(t, sender, recipient, 123, 0, refBytes, refHash, keys...)
	blk6 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1}},
		Transactions: []*corepb.Transaction{tx6.Proto()},
	})
	withMinTxs(1, func() {
		prewarmBlockSignaturesWithMode([]*types.Block{blk6}, nil, true)
	})
	wrappedTx6 := blk6.Transactions()[0]
	if wrappedTx6.HasCachedSigners(true) || wrappedTx6.HasCachedSigners(false) {
		t.Fatal("expected 6-signature tx to skip background prewarm")
	}

	mem := ethrawdb.NewMemoryDatabase()
	statedb, err := state.New(tcommon.Hash{}, state.NewDatabase(mem))
	if err != nil {
		t.Fatal(err)
	}
	statedb.CreateAccount(sender, corepb.AccountType_Normal)
	statedb.SetPermissions(sender, &corepb.Permission{
		Type:           corepb.Permission_Owner,
		PermissionName: "owner",
		Threshold:      int64(customKeys),
		Keys:           permKeys,
	}, nil, nil)
	dpStrict := state.NewDynamicProperties()
	dpStrict.Set("allow_strict_ecdsa_validation", 1)
	if err := ValidateTxEnvelopeOnNetwork(wrappedTx6, statedb, true, false, dpStrict); !errors.Is(err, ErrTooManySignatures) {
		t.Fatalf("default total_sign_num: %v", err)
	}
	dpStrict.Set("total_sign_num", customKeys)
	if err := ValidateTxEnvelopeOnNetwork(wrappedTx6, statedb, true, false, dpStrict); err != nil {
		t.Fatalf("inline serial fallback for 6-key permission failed: %v", err)
	}
	if !wrappedTx6.HasVerifiedSigners(true) {
		t.Fatal("expected serial fallback to populate strict verified signers")
	}
}

// TestPrewarm_TxPoolSignerCacheSourceReuse proves that wiring TxPool as a
// SignerCacheSource on BlockChain lets StartSignaturePrewarm / InsertBlocks
// reuse already-verified strict ECDSA signer memos from TxPool without
// re-running cgo ECDSA recovery, while refusing any same-txHash block
// transaction whose signature bytes were tampered with.
func TestPrewarm_TxPoolSignerCacheSourceReuse(t *testing.T) {
	witnessKey, witnessAddr := keyAndAddr(t)
	senderKey, sender := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	genesis := fixedVerifyGenesis(witnessAddr, sender)
	genesis.DynamicProperties["allow_strict_ecdsa_validation"] = 1

	// Build a signed block on a producer chain while capturing the admitted pool txs.
	producer := newVerifierChain(t, genesis)
	defer func() { _ = producer.Close() }()
	refBytes, refHash := genesisTaposRef(t, producer)

	const txCount = 8
	livePool := txpool.New()
	for i := 0; i < txCount; i++ {
		tx := buildTransferTxWithRef(t, sender, recipient, int32(50+i), 0, refBytes, refHash, senderKey)
		if err := producer.ValidateTransaction(tx); err != nil {
			t.Fatalf("ValidateTransaction(%d): %v", i, err)
		}
		if !tx.HasVerifiedSigners(true) {
			t.Fatalf("ValidateTransaction(%d) did not populate verified strict signer memo", i)
		}
		if err := livePool.Add(tx); err != nil {
			t.Fatalf("livePool.Add(%d): %v", i, err)
		}
	}

	buildPool := txpool.New()
	for _, tx := range livePool.Pending() {
		_ = buildPool.Add(tx)
	}
	res, err := BuildBlock(producer, buildPool, witnessAddr, int64(params.BlockProducedInterval))
	if err != nil {
		t.Fatal(err)
	}
	if err := SignBlock(res.Block, witnessKey); err != nil {
		t.Fatal(err)
	}
	wireBytes, err := res.Block.Marshal()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Fresh wire block inserted on verifier chain wired to livePool hits TxPool memos for all 8 txs.
	withMinTxs(1, func() {
		vc := newVerifierChain(t, genesis)
		defer func() {
			vc.SetSignerCacheSource(nil)
			_ = vc.Close()
		}()
		vc.SetSignerCacheSource(livePool)

		coldBlk, err := types.UnmarshalBlock(wireBytes)
		if err != nil {
			t.Fatal(err)
		}
		hitsBefore := blockPreprocessPoolMemoHitsCounter.Snapshot().Count()
		if err := vc.InsertBlocks([]*types.Block{coldBlk}); err != nil {
			t.Fatalf("InsertBlocks with TxPool SignerCacheSource: %v", err)
		}
		if got := blockPreprocessPoolMemoHitsCounter.Snapshot().Count() - hitsBefore; got != txCount {
			t.Fatalf("pool_memo_hits = %d, want %d", got, txCount)
		}
		if vc.CurrentBlock().Number() != 1 {
			t.Fatalf("head = %d, want 1", vc.CurrentBlock().Number())
		}
	})

	// 2. Peer block tampering with signature bytes of a known pool txHash gets 0 pool hits and is rejected!
	withMinTxs(1, func() {
		vc := newVerifierChain(t, genesis)
		defer func() {
			vc.SetSignerCacheSource(livePool)
			vc.SetSignerCacheSource(nil)
			_ = vc.Close()
		}()
		vc.SetSignerCacheSource(livePool)

		tamperedBlk, err := types.UnmarshalBlock(wireBytes)
		if err != nil {
			t.Fatal(err)
		}
		// Replace tx[0]'s signature with a 69-byte trailing-garbage signature while keeping RawData (txHash) identical.
		origSig := tamperedBlk.Proto().Transactions[0].Signature[0]
		tamperedBlk.Proto().Transactions[0].Signature[0] = append(append([]byte(nil), origSig...), 0xaa, 0xbb, 0xcc, 0xdd)
		setTestBlockTransactionMerkleRoot(t, tamperedBlk.Proto())
		tamperedBlk.ResetHash()
		if err := SignBlock(tamperedBlk, witnessKey); err != nil {
			t.Fatal(err)
		}
		tamperedWire, err := tamperedBlk.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		freshTampered, err := types.UnmarshalBlock(tamperedWire)
		if err != nil {
			t.Fatal(err)
		}

		hitsBefore := blockPreprocessPoolMemoHitsCounter.Snapshot().Count()
		err = vc.InsertBlocks([]*types.Block{freshTampered})
		if !errors.Is(err, ErrInvalidTxSignature) {
			t.Fatalf("tampered-signature block err = %v, want ErrInvalidTxSignature", err)
		}
		// Remaining 7 untampered txs hit TxPool, tampered tx[0] did NOT!
		if got := blockPreprocessPoolMemoHitsCounter.Snapshot().Count() - hitsBefore; got != txCount-1 {
			t.Fatalf("pool_memo_hits on 1-of-%d tampered block = %d, want %d", txCount, got, txCount-1)
		}
	})
}

type spyPinnedChainIndex struct {
	dupHash         tcommon.Hash
	dupBlock        uint64
	pinCalls        atomic.Int64
	lastPinMinBlock atomic.Uint64
	closeCalls      atomic.Int64
	pinnedReads     atomic.Int64
	directReads     atomic.Int64
}

func (s *spyPinnedChainIndex) BlockNumberByHash(tcommon.Hash) (uint64, bool, error) {
	return 0, false, nil
}
func (s *spyPinnedChainIndex) TransactionBlockNumberByHash(h tcommon.Hash) (uint64, bool, error) {
	s.directReads.Add(1)
	if h == s.dupHash {
		return s.dupBlock, true, nil
	}
	return 0, false, nil
}
func (s *spyPinnedChainIndex) TransactionBlockNumberByHashSince(h tcommon.Hash, minBlock uint64) (uint64, bool, error) {
	s.directReads.Add(1)
	if h == s.dupHash && s.dupBlock >= minBlock {
		return s.dupBlock, true, nil
	}
	return 0, false, nil
}
func (s *spyPinnedChainIndex) PinChainIndexSinceReader(minBlock uint64) (rawdb.ChainIndexSinceView, error) {
	s.pinCalls.Add(1)
	s.lastPinMinBlock.Store(minBlock)
	return &spyPinnedChainIndexView{parent: s}, nil
}

type spyPinnedChainIndexView struct {
	parent *spyPinnedChainIndex
	closed atomic.Bool
}

func (v *spyPinnedChainIndexView) TransactionBlockNumberByHashSince(h tcommon.Hash, minBlock uint64) (uint64, bool, error) {
	v.parent.pinnedReads.Add(1)
	if h == v.parent.dupHash && v.parent.dupBlock >= minBlock {
		return v.parent.dupBlock, true, nil
	}
	return 0, false, nil
}

func (v *spyPinnedChainIndexView) Close() error {
	if v.closed.CompareAndSwap(false, true) {
		v.parent.closeCalls.Add(1)
	}
	return nil
}

func TestSignaturePrewarmPinsChainIndexOncePerBatch(t *testing.T) {
	txs := make([]*types.Transaction, 32)
	txPBs := make([]*corepb.Transaction, len(txs))
	for i := range txs {
		pb := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockBytes: []byte{0x01, byte(i)},
				Timestamp:     int64(1000 + i),
			},
		}
		txs[i] = types.NewTransactionFromPB(pb)
		txPBs[i] = pb
	}
	dupHash := txs[7].Hash()
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 10, Timestamp: 2000},
		},
		Transactions: txPBs,
	})

	// 1. Snapshot-capable Pebble backend pins chain-index view once per batch
	//    after opening txSnap and closes it when workers finish.
	pdb, err := pebbledb.New(t.TempDir(), 16, 64, "sig-prewarm-pin", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()
	chaindb := rawdb.NewChainDB(pdb, rawdb.NoopAncient{})
	spy := &spyPinnedChainIndex{dupHash: dupHash, dupBlock: 5}
	chaindb.SetChainIndexReader(spy)

	var pending pendingTxIndex
	var closed atomic.Bool
	run := startBlockSignaturePrewarmFull([]*types.Block{blk}, nil, false, nil, chaindb, &pending, &closed)
	run.Wait()

	if got := spy.pinCalls.Load(); got != 1 {
		t.Fatalf("PinChainIndexSinceReader calls = %d, want 1", got)
	}
	if got := spy.lastPinMinBlock.Load(); got != 0 {
		t.Fatalf("PinChainIndexSinceReader low-height minBlock = %d, want 0", got)
	}
	if got := spy.closeCalls.Load(); got != 1 {
		t.Fatalf("pinned view Close calls = %d, want 1", got)
	}
	if got := spy.directReads.Load(); got != 0 {
		t.Fatalf("unpinned direct chain-index reads = %d, want 0", got)
	}
	if got := spy.pinnedReads.Load(); got != int64(len(txs)) {
		t.Fatalf("pinned chain-index reads = %d, want %d", got, len(txs))
	}

	cursor := 0
	slots, _ := run.txDupForBlock(blk, &cursor)
	if len(slots) != len(txs) {
		t.Fatalf("slots = %d, want %d", len(slots), len(txs))
	}
	if slots[7].state.Load() != txDupPrecheckHit || slots[7].foundBlock != 5 || slots[7].hash != dupHash {
		t.Fatalf("dup slot[7] = (state=%d block=%d hash=%x), want hit@5", slots[7].state.Load(), slots[7].foundBlock, slots[7].hash)
	}
	if slots[0].state.Load() != txDupPrecheckMiss || slots[0].hash != txs[0].Hash() {
		t.Fatalf("fresh slot[0] = (state=%d hash=%x), want miss", slots[0].state.Load(), slots[0].hash)
	}

	// 2. Non-snapshot backend (txSnap == nil) must NOT pin chainIndexView so
	//    live hot reads never pair with an older pinned cold manifest.
	memDB := rawdb.NewChainDB(ethrawdb.NewMemoryDatabase(), rawdb.NoopAncient{})
	memSpy := &spyPinnedChainIndex{dupHash: dupHash, dupBlock: 5}
	memDB.SetChainIndexReader(memSpy)
	runMem := startBlockSignaturePrewarmFull([]*types.Block{blk}, nil, false, nil, memDB, &pending, &closed)
	runMem.Wait()

	if got := memSpy.pinCalls.Load(); got != 0 {
		t.Fatalf("non-snapshot PinChainIndexSinceReader calls = %d, want 0", got)
	}
	if got := memSpy.directReads.Load(); got != int64(len(txs)) {
		t.Fatalf("non-snapshot direct chain-index reads = %d, want %d", got, len(txs))
	}

	// 3. High-height multi-block batch must pass the minimum (blockNum - recentTxWindowBlocks)
	//    across all blocks in the batch to PinChainIndexSinceReader(minBlock).
	highBlkA := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: int64(recentTxWindowBlocks + 500), Timestamp: 3000},
		},
		Transactions: txPBs[:16],
	})
	highBlkB := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: int64(recentTxWindowBlocks + 400), Timestamp: 2900},
		},
		Transactions: txPBs[16:],
	})
	highSpy := &spyPinnedChainIndex{dupHash: dupHash, dupBlock: 5}
	chaindb.SetChainIndexReader(highSpy)
	runHigh := startBlockSignaturePrewarmFull([]*types.Block{highBlkA, highBlkB}, nil, false, nil, chaindb, &pending, &closed)
	runHigh.Wait()

	if got := highSpy.pinCalls.Load(); got != 1 {
		t.Fatalf("high-height PinChainIndexSinceReader calls = %d, want 1", got)
	}
	if got := highSpy.lastPinMinBlock.Load(); got != 400 {
		t.Fatalf("high-height PinChainIndexSinceReader minBlock = %d, want 400", got)
	}
	if got := highSpy.closeCalls.Load(); got != 1 {
		t.Fatalf("high-height pinned view Close calls = %d, want 1", got)
	}
}

func TestSignaturePrewarmPrefixMatchTxDupGenAndCancelRace(t *testing.T) {
	makeBlock := func(num uint64, txCount int) *types.Block {
		txs := make([]*corepb.Transaction, txCount)
		for i := range txs {
			txs[i] = &corepb.Transaction{
				RawData:   &corepb.TransactionRaw{Timestamp: int64(num*100 + uint64(i) + 1)},
				Signature: [][]byte{make([]byte, 65)},
			}
		}
		return types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: int64(num), Timestamp: int64(num * 3000)},
			},
			Transactions: txs,
		})
	}

	prevMin := ParallelSigVerifyMinTxs
	ParallelSigVerifyMinTxs = 1
	defer func() { ParallelSigVerifyMinTxs = prevMin }()

	// 1. Exact & prefix Matches semantics + caller slice immutability.
	b0, b1, b2, b3, b4 := makeBlock(10, 2), makeBlock(11, 2), makeBlock(12, 2), makeBlock(13, 2), makeBlock(14, 2)
	origBlocks := []*types.Block{b0, b1, b2, b3}
	mem := rawdb.NewMemoryDatabase()
	bc := &BlockChain{chaindb: rawdb.NewChainDB(mem, nil)}

	run := bc.StartSignaturePrewarm(origBlocks)
	if run == nil {
		t.Fatal("expected non-nil SignaturePrewarmRun")
	}
	run.Wait()

	// Mutating caller's slice backing array must not alter run's recorded blocks.
	origBlocks[1] = b4
	if !run.Matches([]*types.Block{b0, b1, b2, b3}) {
		t.Fatal("exact match rejected")
	}
	for _, prefix := range [][]*types.Block{{b0}, {b0, b1}, {b0, b1, b2}} {
		if !run.Matches(prefix) {
			t.Fatalf("prefix of len %d rejected", len(prefix))
		}
	}
	for name, bad := range map[string][]*types.Block{
		"empty":     nil,
		"nonPrefix": {b1, b2},
		"interior":  {b0, b2},
		"divergent": {b0, b4},
		"longer":    {b0, b1, b2, b3, b4},
	} {
		if run.Matches(bad) {
			t.Fatalf("Matches(%s) = true, want false", name)
		}
	}

	// 2. Prefix reuse with matching txDupGen reuses run without launching new jobs
	// and preserves valid txDupForBlock slots + shared txDupGen.
	prevHook := sigPrewarmJobHook
	defer func() { sigPrewarmJobHook = prevHook }()
	var spawnedJobs atomic.Int64
	sigPrewarmJobHook = func() { spawnedJobs.Add(1) }

	reusedBefore := blockPreprocessReusedRunsCounter.Snapshot().Count()
	got := bc.signaturePrewarmForBlocksWithDupPrecheck([]*types.Block{b0, b1}, run, true)
	if got != run {
		t.Fatal("matching prefix run with identical txDupGen was not reused")
	}
	if blockPreprocessReusedRunsCounter.Snapshot().Count()-reusedBefore != 1 {
		t.Fatal("expected reused_runs counter increment on prefix reuse")
	}
	if spawnedJobs.Load() != 0 {
		t.Fatalf("prefix reuse spawned %d extra jobs, want 0", spawnedJobs.Load())
	}
	cursor := 0
	slots0, gen0 := got.txDupForBlock(b0, &cursor)
	slots1, gen1 := got.txDupForBlock(b1, &cursor)
	if len(slots0) != 2 || len(slots1) != 2 || gen0 != gen1 || gen0 != bc.pendingTxIndex.PruneGeneration() {
		t.Fatalf("prefix reuse dup slots mismatch: s0=%d s1=%d gen0=%d gen1=%d wantGen=%d",
			len(slots0), len(slots1), gen0, gen1, bc.pendingTxIndex.PruneGeneration())
	}

	// 3. txDupGen mismatch MUST reject reuse and replace with fresh run.
	bc.pendingTxIndex.AddBlock(1, b0.Transactions())
	bc.pendingTxIndex.PruneUpTo(1) // bumps PruneGeneration
	mismatchBefore := blockPreprocessMismatchedRunsCounter.Snapshot().Count()
	replacement := bc.signaturePrewarmForBlocksWithDupPrecheck([]*types.Block{b0, b1}, run, true)
	if replacement == nil || replacement == run {
		t.Fatal("stale txDupGen prewarm run was unexpectedly reused")
	}
	replacement.Wait()
	if blockPreprocessMismatchedRunsCounter.Snapshot().Count()-mismatchBefore != 1 {
		t.Fatal("expected mismatched_runs counter increment on txDupGen mismatch")
	}
	if replacement.txDupGen != bc.pendingTxIndex.PruneGeneration() {
		t.Fatalf("replacement txDupGen = %d, want %d", replacement.txDupGen, bc.pendingTxIndex.PruneGeneration())
	}

	// 4. A run created WITHOUT dup precheck must not be reused when dup precheck is required.
	noDupRun := bc.signaturePrewarmForBlocks([]*types.Block{b0, b1}, nil)
	if noDupRun == nil {
		t.Fatal("expected non-nil noDupRun")
	}
	noDupRun.Wait()
	dupReplacement := bc.signaturePrewarmForBlocksWithDupPrecheck([]*types.Block{b0, b1}, noDupRun, true)
	if dupReplacement == nil || dupReplacement == noDupRun {
		t.Fatal("non-dup prewarm run was unexpectedly reused when dup precheck is enabled")
	}
	dupReplacement.Wait()

	// A caller that consumes slots still needs source compatibility when
	// non-deferred writes temporarily disable the pending precheck.
	bc.nonDeferredTxLookupMaxBlock.Store(10)
	disabled := bc.signaturePrewarmForBlocksWithDupPrecheck([]*types.Block{b0, b1}, dupReplacement, true)
	disabled.Wait()
	if !dupReplacement.Canceled() || disabled == nil || len(disabled.txDupBlocks) != 0 {
		t.Fatal("reused pending slots while the precheck source was unavailable")
	}
	bc.nonDeferredTxLookupMaxBlock.Store(0)

	// 5. Divergent batch cleanly cancels an in-flight prewarm run under -race,
	// skipping queued unstarted jobs and joining all workers before returning.
	prevMaxWorkers := ParallelSigVerifyMaxWorkers
	ParallelSigVerifyMaxWorkers = 2
	defer func() { ParallelSigVerifyMaxWorkers = prevMaxWorkers }()

	bigBatch := make([]*types.Block, 16)
	for i := range bigBatch {
		bigBatch[i] = makeBlock(uint64(100+i), 4)
	}
	var executedBig atomic.Int64
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	var bigPhase atomic.Bool
	bigPhase.Store(true)
	sigPrewarmJobHook = func() {
		if !bigPhase.Load() {
			return
		}
		executedBig.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}

	inFlight := bc.StartSignaturePrewarm(bigBatch)
	if inFlight == nil {
		t.Fatal("expected non-nil inFlight run")
	}
	// Wait until workers are blocked inside the first jobs.
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		releaseOnce.Do(func() { close(release) })
		t.Fatal("inFlight workers did not start")
	}

	// Trigger divergent replacement concurrently while unblocking the in-flight jobs.
	doneReplace := make(chan *SignaturePrewarmRun, 1)
	go func() {
		doneReplace <- bc.signaturePrewarmForBlocksWithDupPrecheck([]*types.Block{b4}, inFlight, true)
	}()
	// Wait until Cancel() is observed before releasing the blocked jobs so
	// remaining queued jobs exit early.
	deadline := time.Now().Add(2 * time.Second)
	for !inFlight.canceled.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !inFlight.canceled.Load() {
		releaseOnce.Do(func() { close(release) })
		t.Fatal("divergent signaturePrewarmForBlocksWithDupPrecheck did not cancel old run")
	}
	bigPhase.Store(false)
	releaseOnce.Do(func() { close(release) })

	select {
	case rep := <-doneReplace:
		if rep == nil || rep == inFlight {
			t.Fatalf("unexpected divergent replacement: %v", rep)
		}
		rep.Wait()
	case <-time.After(5 * time.Second):
		t.Fatal("divergent replacement timed out waiting for canceled run")
	}
	if inFlight.Matches(bigBatch[:1]) {
		t.Fatal("canceled prewarm run must not match any batch")
	}
	if gotExec, total := executedBig.Load(), int64(inFlight.Jobs()); gotExec >= total {
		t.Fatalf("cancellation failed to skip queued jobs: executed=%d total=%d", gotExec, total)
	}
}
