package core

import (
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
)

var (
	blockPreprocessBlocksCounter               = metrics.NewRegisteredCounter("core/block_preprocess/blocks", nil)
	blockPreprocessTransactionsCounter         = metrics.NewRegisteredCounter("core/block_preprocess/transactions", nil)
	blockPreprocessContractErrorsCounter       = metrics.NewRegisteredCounter("core/block_preprocess/contract_errors", nil)
	blockPreprocessRunsCounter                 = metrics.NewRegisteredCounter("core/block_preprocess/runs", nil)
	blockPreprocessWallNanosCounter            = metrics.NewRegisteredCounter("core/block_preprocess/wall_nanos", nil)
	blockPreprocessReusedRunsCounter           = metrics.NewRegisteredCounter("core/block_preprocess/reused_runs", nil)
	blockPreprocessMismatchedRunsCounter       = metrics.NewRegisteredCounter("core/block_preprocess/mismatched_runs", nil)
	blockPreprocessOversizedSigsSkippedCounter = metrics.NewRegisteredCounter("core/block_preprocess/oversized_sigs_skipped", nil)
	blockPreprocessPoolMemoHitsCounter         = metrics.NewRegisteredCounter("core/block_preprocess/pool_memo_hits", nil)
	txDupPrecheckHitsCounter                   = metrics.NewRegisteredCounter("core/tx_dup_precheck/hits", nil)
	txDupPrecheckFallbacksCounter              = metrics.NewRegisteredCounter("core/tx_dup_precheck/fallbacks", nil)
)

const (
	txDupPrecheckPending int32 = 0
	txDupPrecheckMiss    int32 = 1
	txDupPrecheckHit     int32 = 2
	txDupPrecheckError   int32 = -1
)

type txDupPrecheckSource uint8

const (
	txDupPrecheckSourceNone txDupPrecheckSource = iota
	txDupPrecheckSourcePending
	txDupPrecheckSourceUnfrozen
)

type txDupPrecheckSlot struct {
	hash       tcommon.Hash
	canonHash  tcommon.Hash
	hasCanon   bool
	source     txDupPrecheckSource
	foundBlock uint64
	state      atomic.Int32
}

type blockTxDupPrecheck struct {
	block *types.Block
	slots []txDupPrecheckSlot
}

// ParallelSigVerifyMinTxs gates the immutable block-preprocessing pass run at
// the top of InsertBlocks. Above the threshold, one bounded pool warms sender
// and witness recovery, transaction contract/size facts, and body Merkle roots.
// The historical variable name is retained because signature recovery remains
// the dominant work and the threshold is an internal test/benchmark control.
//
// 0 disables the parallel pre-pass entirely (pure inline recovery, the original
// behavior) — an operational kill switch, never a consensus toggle. Both paths
// reject EXACTLY the same signatures: the pre-pass only *warms* memos, it makes
// no accept/reject decision; the serial path still owns every check and observes
// an identical recovered value whether it was precomputed or computed inline.
//
// The default keeps light steady-state extensions serial while a real sync
// batch fans immutable work out across idle cores. The ordered path still owns
// every header, envelope, and state-dependent validation decision.
var ParallelSigVerifyMinTxs = defaultParallelSigVerifyMinTxs

// ParallelSigVerifyMaxWorkers caps the shared preprocessing worker pool. A
// positive value is an explicit cap; zero or less uses the automatic policy,
// which reserves one GOMAXPROCS slot for overlapping state/commitment work.
// ECDSA recovery runs in cgo and releases its P, so a GOMAXPROCS-sized recovery
// pool otherwise lets the Go scheduler start another GOMAXPROCS CPU-bound
// workers on the same host and oversubscribe it during sync.
var ParallelSigVerifyMaxWorkers int

const defaultParallelSigVerifyMinTxs = 16

// maxPrewarmSignatures caps per-transaction background ECDSA recovery before
// ordered state execution can inspect len(perm.Keys). TRON's total_sign_num
// dynamic property defaults to 5 on Mainnet and Nile (and legitimate txs
// almost always carry 1-3 signatures). Hostile unvalidated transactions carrying
// >5 garbage signatures skip background cgo recovery so serial validation
// rejects ErrTooManySignatures in O(1) without burning worker cores (while any
// custom private chain with >5 permission keys still recovers inline cleanly).
const maxPrewarmSignatures = 5

// headerSignaturePrewarmer is the optional capability a consensus engine exposes
// to let the pre-pass warm a block's header-signature recovery. The DPoS engine
// implements it; engines (or test mocks) that don't are simply skipped — the
// header signer is then recovered inline during VerifyHeaderWithDynProps, with an
// identical result. Kept as a duck-typed interface so the mandatory consensus
// .Engine interface (and its test mocks) need no change.
type headerSignaturePrewarmer interface {
	PrewarmHeaderSignature(block *types.Block)
}

type headerSignaturePrewarmerWithMode interface {
	PrewarmHeaderSignatureWithMode(block *types.Block, strict bool)
}

// SignerCacheSource is an optional verified-signer memo provider (implemented
// by *txpool.TxPool) consulted before running background ECDSA recovery so
// transactions already validated at mempool admission are not re-recovered.
type SignerCacheSource interface {
	PropagateSignerCache(tx *types.Transaction) bool
}

var (
	chainSignerCacheSources      sync.Map // map[*BlockChain]SignerCacheSource
	chainSignerCacheSourcesCount atomic.Int64
)

// SetSignerCacheSource attaches or clears an optional SignerCacheSource (such
// as *txpool.TxPool) consulted by StartSignaturePrewarm / InsertBlocks before
// falling back to ECDSA signature recovery. Passing nil removes any binding.
func (bc *BlockChain) SetSignerCacheSource(src SignerCacheSource) {
	if bc == nil {
		return
	}
	if src == nil {
		if _, loaded := chainSignerCacheSources.LoadAndDelete(bc); loaded {
			chainSignerCacheSourcesCount.Add(-1)
		}
		return
	}
	if _, loaded := chainSignerCacheSources.Swap(bc, src); !loaded {
		chainSignerCacheSourcesCount.Add(1)
	}
}

func (bc *BlockChain) signerCacheSource() SignerCacheSource {
	if bc == nil || chainSignerCacheSourcesCount.Load() == 0 {
		return nil
	}
	if bc.closed.Load() {
		if _, loaded := chainSignerCacheSources.LoadAndDelete(bc); loaded {
			chainSignerCacheSourcesCount.Add(-1)
		}
		return nil
	}
	v, ok := chainSignerCacheSources.Load(bc)
	if !ok {
		return nil
	}
	src, _ := v.(SignerCacheSource)
	return src
}

// sigPrewarmJobHook, when non-nil, is invoked once per recovery job executed by
// the parallel pre-pass. It is nil in production (a single branch-predicted
// nil-check, no state) and is set only by tests to assert the cache is actually
// warmed on the happy path / not touched when the kill switch is off.
var sigPrewarmJobHook func()

// SignaturePrewarmRun owns the preprocessing worker lifetime of one batch.
// Callers may execute blocks while it runs, but must Wait before releasing the
// batch. Each derived fact is protected by the transaction/block memo that the
// serial path reads, so an early consumer waits only for its own in-flight fact.
//
// The exported handle lets the sync downloader start immutable work while the
// previous batch is still importing, then hand ownership to canonical insertion
// instead of creating a duplicate worker pool for the same blocks.
type SignaturePrewarmRun struct {
	wg          sync.WaitGroup
	remaining   atomic.Int64
	wallNanos   atomic.Int64
	canceled    atomic.Bool
	started     time.Time
	jobs        int
	blockCount  int
	strictEcdsa bool
	blocks      []*types.Block
	txDupSource txDupPrecheckSource
	txDupGen    uint64
	txDupBlocks []blockTxDupPrecheck
}

func (r *SignaturePrewarmRun) txDupForBlock(block *types.Block, cursor *int) ([]txDupPrecheckSlot, uint64) {
	if r == nil || block == nil || len(r.txDupBlocks) == 0 {
		return nil, 0
	}
	if pb := block.Proto(); pb == nil || len(pb.GetTransactions()) == 0 {
		return nil, 0
	}
	if cursor != nil {
		idx := *cursor
		if idx >= 0 && idx < len(r.txDupBlocks) && r.txDupBlocks[idx].block == block {
			*cursor = idx + 1
			return r.txDupBlocks[idx].slots, r.txDupGen
		}
	}
	for i := range r.txDupBlocks {
		if r.txDupBlocks[i].block == block {
			if cursor != nil {
				*cursor = i + 1
			}
			return r.txDupBlocks[i].slots, r.txDupGen
		}
	}
	return nil, 0
}

// signaturePrewarmJob carries one immutable preprocessing item and an optional
// lock-free durable duplicate-tx precheck output slot.
type signaturePrewarmJob struct {
	block       *types.Block
	tx          *types.Transaction
	blockNum    uint64
	dupSlot     *txDupPrecheckSlot
	strictEcdsa bool
}

func (r *SignaturePrewarmRun) Wait() {
	if r != nil {
		r.wg.Wait()
	}
}

// Cancel requests cooperative early exit for unstarted jobs in a discarded or
// diverged prewarm run. Callers must still call Wait before releasing batch
// ownership so in-flight workers drain and release pinned snapshots/cursors.
func (r *SignaturePrewarmRun) Cancel() {
	if r != nil {
		r.canceled.Store(true)
	}
}

// Canceled reports whether cancellation was requested, even after Wait.
func (r *SignaturePrewarmRun) Canceled() bool {
	return r != nil && r.canceled.Load()
}

// Ready reports whether every preprocessing job has completed. A nil handle is
// ready by definition: the batch was below the parallel-preprocessing threshold.
func (r *SignaturePrewarmRun) Ready() bool {
	return r == nil || r.remaining.Load() == 0
}

// Jobs returns the number of immutable preprocessing jobs in this run.
func (r *SignaturePrewarmRun) Jobs() int {
	if r == nil {
		return 0
	}
	return r.jobs
}

// StrictECDSA reports whether this preprocessing run warmed Proposal 100 strict
// ECDSA signer memos (true) or legacy ECDSA signer memos (false).
func (r *SignaturePrewarmRun) StrictECDSA() bool {
	return r != nil && r.strictEcdsa
}

// WallTime returns the elapsed preprocessing wall time. For an in-flight run it
// returns the elapsed time so far. It is stable after Wait, including on cancellation.
func (r *SignaturePrewarmRun) WallTime() time.Duration {
	if r == nil || r.started.IsZero() {
		return 0
	}
	if elapsed := r.wallNanos.Load(); elapsed != 0 {
		return time.Duration(elapsed)
	}
	return time.Since(r.started)
}

// Matches verifies that a reusable handle covers blocks as an exact or
// non-empty prefix match of the original prewarmed batch. Sync batches are
// immutable and contiguous; checking every block pointer in the requested
// prefix guards against interior divergence and cross-batch reuse while
// letting a narrower drain selection reuse a larger in-flight lookahead.
func (r *SignaturePrewarmRun) Matches(blocks []*types.Block) bool {
	if r == nil || r.canceled.Load() || len(blocks) == 0 || len(blocks) > len(r.blocks) {
		return false
	}
	for i, b := range blocks {
		if r.blocks[i] != b {
			return false
		}
	}
	return true
}

// prewarmBlockSignatures is the historical synchronous wrapper retained for
// focused callers and benchmarks. Block insertion starts the same shared
// preprocessing asynchronously and joins it before releasing the batch.
func prewarmBlockSignatures(blocks []*types.Block, engine headerSignaturePrewarmer) {
	startBlockSignaturePrewarm(blocks, engine).Wait()
}

func prewarmBlockSignaturesWithMode(blocks []*types.Block, engine headerSignaturePrewarmer, strictEcdsa bool) {
	startBlockSignaturePrewarmWithMode(blocks, engine, strictEcdsa).Wait()
}

// startBlockSignaturePrewarm warms immutable preprocessing memos for a
// contiguous batch: transaction hash/signers, contract decode/wire sizes, each
// block's transaction Merkle root, and (when supported) recovered witness. It
// never makes an accept/reject decision; ordered verification consumes the same
// memoized values and errors.
//
// Concurrency safety: transaction signers/contract facts and block witness/body
// facts are each populated at most once from immutable protobuf fields. Blocks
// the pass never sees simply compute the same facts inline.
func startBlockSignaturePrewarm(blocks []*types.Block, engine headerSignaturePrewarmer) *SignaturePrewarmRun {
	return startBlockSignaturePrewarmFull(blocks, engine, false, nil, nil, nil, nil)
}

func startBlockSignaturePrewarmWithMode(blocks []*types.Block, engine headerSignaturePrewarmer, strictEcdsa bool) *SignaturePrewarmRun {
	return startBlockSignaturePrewarmFull(blocks, engine, strictEcdsa, nil, nil, nil, nil)
}

func startBlockSignaturePrewarmWithDupPrecheck(blocks []*types.Block, engine headerSignaturePrewarmer, chaindb *rawdb.ChainDB, pendingIdx *pendingTxIndex, closed *atomic.Bool) *SignaturePrewarmRun {
	return startBlockSignaturePrewarmFull(blocks, engine, false, nil, chaindb, pendingIdx, closed)
}

type txDupGenReader interface {
	txDupGeneration() uint64
}

func (idx *pendingTxIndex) txDupGeneration() uint64  { return idx.PruneGeneration() }
func (idx *UnfrozenTxIndex) txDupGeneration() uint64 { return idx.Generation() }

type chainTxDupGenReader struct {
	bc *BlockChain
}

func (r chainTxDupGenReader) txDupGeneration() uint64 {
	return r.bc.txIndexGeneration()
}

func startBlockSignaturePrewarmFull(blocks []*types.Block, engine headerSignaturePrewarmer, strictEcdsa bool, signerSrc SignerCacheSource, chaindb *rawdb.ChainDB, pendingIdx *pendingTxIndex, closed *atomic.Bool) *SignaturePrewarmRun {
	return startBlockSignaturePrewarmWithBloom(blocks, engine, strictEcdsa, signerSrc, chaindb, pendingIdx, nil, closed)
}

func startBlockSignaturePrewarmWithBloom(blocks []*types.Block, engine headerSignaturePrewarmer, strictEcdsa bool, signerSrc SignerCacheSource, chaindb *rawdb.ChainDB, pendingIdx *pendingTxIndex, txBloom *recentTxBloom, closed *atomic.Bool) *SignaturePrewarmRun {
	var genSrc txDupGenReader
	if pendingIdx != nil {
		genSrc = pendingIdx
	}
	return startBlockSignaturePrewarmWithGenSource(blocks, engine, strictEcdsa, signerSrc, chaindb, genSrc, txBloom, closed)
}

func startBlockSignaturePrewarmWithGenSource(blocks []*types.Block, engine headerSignaturePrewarmer, strictEcdsa bool, signerSrc SignerCacheSource, chaindb *rawdb.ChainDB, genSrc txDupGenReader, txBloom *recentTxBloom, closed *atomic.Bool) *SignaturePrewarmRun {
	if ParallelSigVerifyMinTxs <= 0 || len(blocks) == 0 {
		return nil
	}

	// Count directly from the immutable protobuf first. Besides giving the
	// flattened queue an exact capacity, this lets sub-threshold batches return
	// without constructing Transaction wrappers that the serial path may never
	// need (for example, after a header rejection).
	totalTx := 0
	blockJobs := 0
	for _, block := range blocks {
		if block == nil {
			continue
		}
		pb := block.Proto()
		if pb != nil {
			totalTx += len(pb.GetTransactions())
			blockJobs++
		}
	}
	// Gate on transaction volume: a near-empty batch is cheaper to recover
	// inline than to fan out. Block-only jobs don't count toward the gate.
	if totalTx < ParallelSigVerifyMinTxs || totalTx+blockJobs == 0 {
		return nil
	}

	// Capture the index source and generation BEFORE reading chaindb in
	// background workers. If both stay unchanged until serial
	// execution checks a tx, every block removed from pendingTxIndex was
	// already durable in chaindb before the precheck read, while every newer
	// unpruned block remains visible in pendingTxIndex.
	var (
		txDupSource txDupPrecheckSource
		txDupGen    uint64
		allDupSlots []txDupPrecheckSlot
		txDupBlocks []blockTxDupPrecheck
		dupOffset   int
	)
	enableDupPrecheck := chaindb != nil && genSrc != nil && (closed == nil || !closed.Load())
	if enableDupPrecheck {
		switch genSrc.(type) {
		case chainTxDupGenReader, *UnfrozenTxIndex:
			txDupSource = txDupPrecheckSourceUnfrozen
		default:
			txDupSource = txDupPrecheckSourcePending
		}
		txDupGen = genSrc.txDupGeneration()
		allDupSlots = make([]txDupPrecheckSlot, totalTx)
		txDupBlocks = make([]blockTxDupPrecheck, 0, len(blocks))
	}

	// Flatten the batch into independent preprocessing jobs so work is balanced
	// across goroutines regardless of how txs are distributed between blocks.
	jobs := make([]signaturePrewarmJob, 0, totalTx+blockJobs)
	var (
		hasDupJob     bool
		batchMinBlock uint64
	)
	for _, block := range blocks {
		if block == nil || block.Proto() == nil {
			continue
		}
		jobs = append(jobs, signaturePrewarmJob{
			block:       block,
			strictEcdsa: strictEcdsa,
		})
		txs := block.Transactions()
		blockNum := block.Number()
		var blockSlots []txDupPrecheckSlot
		if enableDupPrecheck && len(txs) > 0 && dupOffset+len(txs) <= len(allDupSlots) {
			var minBlock uint64
			if blockNum > recentTxWindowBlocks {
				minBlock = blockNum - recentTxWindowBlocks
			}
			if !hasDupJob || minBlock < batchMinBlock {
				batchMinBlock = minBlock
				hasDupJob = true
			}
			blockSlots = allDupSlots[dupOffset : dupOffset+len(txs)]
			dupOffset += len(txs)
			txDupBlocks = append(txDupBlocks, blockTxDupPrecheck{
				block: block,
				slots: blockSlots,
			})
		}
		for i, tx := range txs {
			var dupSlot *txDupPrecheckSlot
			if i < len(blockSlots) {
				dupSlot = &blockSlots[i]
				dupSlot.source = txDupSource
			}
			jobs = append(jobs, signaturePrewarmJob{
				tx:          tx,
				blockNum:    blockNum,
				dupSlot:     dupSlot,
				strictEcdsa: strictEcdsa,
			})
		}
	}

	workers := signaturePrewarmWorkerCount(len(jobs))

	// Pin one hot point-read snapshot AFTER capturing txDupGen so every worker
	// can reuse a single Pebble GetCursor across all hot `tx-` lookups in this
	// batch while guaranteeing visibility of every block pruned at <= txDupGen.
	// Pin the cold chain-index manifest view AFTER txSnap so any tx pruned from
	// hot Pebble before txSnap was opened is guaranteed visible in ancient or
	// the pinned chain-index view (cold publish precedes hot prune).
	var txSnap pointread.Snapshot
	var txPrefix []byte
	var chainIndexView rawdb.ChainIndexSinceView
	bloomFastPath := txBloom != nil && txBloom.IsCoveredFrom(batchMinBlock)
	if enableDupPrecheck && hasDupJob && workers > 0 && !bloomFastPath {
		if snap, err := chaindb.OpenPointReadSnapshotWithCapacity(workers); err == nil {
			txSnap = snap
			txPrefix = rawdb.TransactionIndexPrefix()
			// Only pin the cold chain-index view once the hot snapshot is
			// pinned so T_hot <= T_cold strictly holds (zero visibility gap
			// across cold-publish-before-hot-prune). Passing batchMinBlock lets
			// snapshot-bootstrapped nodes drop the retirement read lease
			// immediately once all published segments lie below batchMinBlock.
			if view, err := chaindb.PinChainIndexSinceReader(batchMinBlock); err == nil {
				chainIndexView = view
			}
		}
	}

	run := &SignaturePrewarmRun{
		started:     time.Now(),
		jobs:        len(jobs),
		blockCount:  len(blocks),
		strictEcdsa: strictEcdsa,
		blocks:      slices.Clone(blocks),
		txDupSource: txDupSource,
		txDupGen:    txDupGen,
		txDupBlocks: txDupBlocks,
	}
	run.remaining.Store(int64(len(jobs)))
	blockPreprocessRunsCounter.Inc(1)
	var next atomic.Int64
	var activeWorkers atomic.Int32
	activeWorkers.Store(int32(workers))
	n := int64(len(jobs))
	for w := 0; w < workers; w++ {
		run.wg.Add(1)
		go func() {
			defer run.wg.Done()
			var txCursor pointread.Cursor
			defer func() {
				if txCursor != nil {
					_ = txCursor.Close()
				}
				if activeWorkers.Add(-1) == 0 {
					// Cancellation can leave jobs unstarted. Freeze the handle's
					// time without counting these as completed runs or jobs.
					if run.wallNanos.Load() == 0 {
						run.wallNanos.CompareAndSwap(0, time.Since(run.started).Nanoseconds())
					}
					if chainIndexView != nil {
						_ = chainIndexView.Close()
					}
					if txSnap != nil {
						_ = txSnap.Close()
					}
				}
			}()
			var workerChainIndexView rawdb.ChainIndexSinceReader
			if txSnap != nil {
				if cur, err := pointread.NewCursorWithPurpose(txSnap, txPrefix, pointread.CursorPurposeTxIndex); err == nil {
					txCursor = cur
					workerChainIndexView = chainIndexView
				}
			}
			for {
				if run.canceled.Load() {
					return
				}
				idx := next.Add(1) - 1
				if idx >= n {
					return
				}
				runSigJob(jobs[idx], engine, signerSrc, chaindb, txCursor, workerChainIndexView, txBloom, closed)
				if run.remaining.Add(-1) == 0 {
					elapsed := time.Since(run.started).Nanoseconds()
					run.wallNanos.Store(elapsed)
					blockPreprocessWallNanosCounter.Inc(elapsed)
				}
			}
		}()
	}
	return run
}

// strictEcdsaForPrewarm reads the published head DynamicProperties snapshot to
// select Proposal 100 strict vs legacy ECDSA prewarming without acquiring
// chainmu or touching mutable buffer layers. If a maintenance cycle inside the
// batch flips Proposal 100 mid-range, ordered serial validation still queries
// RecoverSignersWithMode(actualStrict) against the separate sync.Once memo.
func (bc *BlockChain) strictEcdsaForPrewarm() bool {
	if bc == nil {
		return false
	}
	bc.dynPropsCacheMu.RLock()
	dp := bc.dynPropsCache
	strict := dp != nil && dp.AllowStrictEcdsaValidation()
	bc.dynPropsCacheMu.RUnlock()
	return strict
}

// StartSignaturePrewarm starts the same immutable preprocessing used by block
// insertion and returns its ownership handle. The caller must either pass the
// handle to a Prewarmed insertion method for the same batch or call Wait.
func (bc *BlockChain) StartSignaturePrewarm(blocks []*types.Block) *SignaturePrewarmRun {
	if bc == nil {
		return nil
	}
	return bc.startSignaturePrewarmWithDupPrecheck(blocks, true)
}

func (bc *BlockChain) startSignaturePrewarmWithDupPrecheck(blocks []*types.Block, enableDupPrecheck bool) *SignaturePrewarmRun {
	if bc == nil {
		return nil
	}
	return bc.startSignaturePrewarmWithModeAndDupPrecheck(blocks, bc.strictEcdsaForPrewarm(), enableDupPrecheck)
}

func (bc *BlockChain) startSignaturePrewarmWithModeAndDupPrecheck(blocks []*types.Block, strictEcdsa bool, enableDupPrecheck bool) *SignaturePrewarmRun {
	if bc == nil {
		return nil
	}
	signerSrc := bc.signerCacheSource()
	if enableDupPrecheck && bc.loadUnfrozenTxIndex() != nil {
		return startBlockSignaturePrewarmWithGenSource(blocks, bc.headerSigPrewarmer(), strictEcdsa, signerSrc, bc.chaindb, chainTxDupGenReader{bc: bc}, &bc.recentTxBloom, &bc.closed)
	}
	if enableDupPrecheck && bc.nonDeferredTxLookupMaxBlock.Load() == 0 {
		return startBlockSignaturePrewarmWithBloom(blocks, bc.headerSigPrewarmer(), strictEcdsa, signerSrc, bc.chaindb, &bc.pendingTxIndex, &bc.recentTxBloom, &bc.closed)
	}
	return startBlockSignaturePrewarmWithBloom(blocks, bc.headerSigPrewarmer(), strictEcdsa, signerSrc, nil, nil, nil, nil)
}

// signaturePrewarmForBlocks validates an optional reusable run and falls back
// to a fresh run when necessary. A mismatched run is joined before replacement
// so its workers never escape the lifetime promised by its original caller.
func (bc *BlockChain) signaturePrewarmForBlocks(blocks []*types.Block, reusable *SignaturePrewarmRun) *SignaturePrewarmRun {
	return bc.signaturePrewarmForBlocksWithDupPrecheck(blocks, reusable, false)
}

func (bc *BlockChain) currentTxDupPrecheckGen(enableDupPrecheck bool) (txDupPrecheckSource, uint64) {
	if bc == nil || !enableDupPrecheck || bc.chaindb == nil || bc.closed.Load() {
		return txDupPrecheckSourceNone, 0
	}
	if bc.loadUnfrozenTxIndex() != nil {
		return txDupPrecheckSourceUnfrozen, bc.txIndexGeneration()
	}
	if bc.nonDeferredTxLookupMaxBlock.Load() == 0 {
		return txDupPrecheckSourcePending, bc.pendingTxIndex.PruneGeneration()
	}
	return txDupPrecheckSourceNone, 0
}

func (bc *BlockChain) signaturePrewarmForBlocksWithDupPrecheck(blocks []*types.Block, reusable *SignaturePrewarmRun, enableDupPrecheck bool) *SignaturePrewarmRun {
	strictEcdsa := bc.strictEcdsaForPrewarm()
	wantDupSource, wantDupGen := bc.currentTxDupPrecheckGen(enableDupPrecheck)
	if reusable != nil {
		// Only signature-only callers can ignore the source. A temporarily
		// unavailable index must not let stale slots into a live executor.
		dupCompatible := !enableDupPrecheck ||
			(reusable.txDupSource == wantDupSource && reusable.txDupGen == wantDupGen)
		if reusable.Matches(blocks) && reusable.strictEcdsa == strictEcdsa && dupCompatible {
			blockPreprocessReusedRunsCounter.Inc(1)
			return reusable
		}
		blockPreprocessMismatchedRunsCounter.Inc(1)
		reusable.Cancel()
		reusable.Wait()
	}
	return bc.startSignaturePrewarmWithModeAndDupPrecheck(blocks, strictEcdsa, enableDupPrecheck)
}

func signaturePrewarmWorkerCount(jobCount int) int {
	if jobCount <= 0 {
		return 0
	}
	workers := runtime.GOMAXPROCS(0)
	if ParallelSigVerifyMaxWorkers > 0 {
		if workers > ParallelSigVerifyMaxWorkers {
			workers = ParallelSigVerifyMaxWorkers
		}
	} else if workers > 1 {
		workers--
	}
	if workers > jobCount {
		workers = jobCount
	}
	if workers < 1 {
		workers = 1
	}
	return workers
}

// runSigJob executes one immutable preprocessing job. Errors are intentionally
// discarded here: the serial path consumes the same memo and returns them at
// the original ordered validation boundary.
func runSigJob(job signaturePrewarmJob, engine headerSignaturePrewarmer, signerSrc SignerCacheSource, chaindb *rawdb.ChainDB, txCursor pointread.Cursor, chainIndexView rawdb.ChainIndexSinceReader, txBloom *recentTxBloom, closed *atomic.Bool) {
	if sigPrewarmJobHook != nil {
		sigPrewarmJobHook()
	}
	if job.block != nil {
		job.block.PrewarmTransactionMerkleRoot()
		if engine != nil {
			if modeEngine, ok := engine.(headerSignaturePrewarmerWithMode); ok {
				modeEngine.PrewarmHeaderSignatureWithMode(job.block, job.strictEcdsa)
			} else {
				engine.PrewarmHeaderSignature(job.block)
			}
		}
		blockPreprocessBlocksCounter.Inc(1)
		return
	}
	_ = job.tx.SerializedSizes()
	if _, err := job.tx.DecodedContract(); err != nil {
		blockPreprocessContractErrorsCounter.Inc(1)
	}
	if sigs := job.tx.Signatures(); len(sigs) > 0 {
		if len(sigs) > maxPrewarmSignatures {
			blockPreprocessOversizedSigsSkippedCounter.Inc(1)
		} else {
			if signerSrc != nil && !job.tx.HasCachedSigners(job.strictEcdsa) {
				if signerSrc.PropagateSignerCache(job.tx) && job.tx.HasCachedSigners(job.strictEcdsa) {
					blockPreprocessPoolMemoHitsCounter.Inc(1)
				}
			}
			_, _ = job.tx.RecoverSignersWithMode(job.strictEcdsa)
		}
	}
	if job.dupSlot != nil && chaindb != nil && (closed == nil || !closed.Load()) {
		// Store candidate hashes into the already heap-allocated precheck slot
		// before passing slices into ReadTransactionIndexSinceStrict so the
		// 32-byte hashes never trigger separate per-tx heap escapes. Consumers
		// only read dupSlot.{hash,canonHash,hasCanon} after observing a
		// published terminal state.
		rawHash, canonHash, hasCanon := txLookupHashes(job.tx)
		job.dupSlot.hash = rawHash
		job.dupSlot.canonHash = canonHash
		job.dupSlot.hasCanon = hasCanon
		var minBlock uint64
		if job.blockNum > recentTxWindowBlocks {
			minBlock = job.blockNum - recentTxWindowBlocks
		}
		needRawLookup := true
		needCanonLookup := hasCanon
		if txBloom != nil {
			rawCovered, rawMay := txBloom.MayContainInWindow(job.dupSlot.hash, minBlock)
			canonCovered, canonMay := true, false
			if hasCanon {
				canonCovered, canonMay = txBloom.MayContainInWindow(job.dupSlot.canonHash, minBlock)
			}
			if rawCovered && !rawMay {
				needRawLookup = false
			}
			if hasCanon && canonCovered && !canonMay {
				needCanonLookup = false
			}
			if !needRawLookup && !needCanonLookup {
				txDupBloomHitsCounter.Inc(1)
				txDupBloomPrecheckHitsCounter.Inc(1)
				job.dupSlot.state.Store(txDupPrecheckMiss)
				blockPreprocessTransactionsCounter.Inc(1)
				return
			}
			if (rawCovered && rawMay) || (hasCanon && canonCovered && canonMay) {
				txDupBloomFallthroughCounter.Inc(1)
				txDupBloomPrecheckFallthroughCounter.Inc(1)
			}
		}
		var (
			hitFound  bool
			hitBlock  uint64
			lookupErr error
		)
		if needRawLookup {
			num, found, err := rawdb.ReadTransactionIndexSinceStrictWithCursorAndChainIndex(chaindb, txCursor, chainIndexView, job.dupSlot.hash[:], minBlock)
			if err != nil {
				lookupErr = err
			} else if found {
				hitFound = true
				hitBlock = num
			}
		}
		if lookupErr == nil && needCanonLookup && (!hitFound || hitBlock >= job.blockNum) {
			num, found, err := rawdb.ReadTransactionIndexSinceStrictWithCursorAndChainIndex(chaindb, txCursor, chainIndexView, job.dupSlot.canonHash[:], minBlock)
			if err != nil {
				lookupErr = err
			} else if found && (!hitFound || num < hitBlock) {
				hitFound = true
				hitBlock = num
			}
		}
		if lookupErr != nil {
			job.dupSlot.state.Store(txDupPrecheckError)
		} else if !hitFound {
			job.dupSlot.state.Store(txDupPrecheckMiss)
		} else {
			job.dupSlot.foundBlock = hitBlock
			job.dupSlot.state.Store(txDupPrecheckHit)
		}
	}
	blockPreprocessTransactionsCounter.Inc(1)
}
