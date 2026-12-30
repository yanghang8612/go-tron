package core

import (
	"fmt"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	readAheadDPFlagAllowSameTokenName uint32 = 1 << iota
	readAheadDPFlagUseOptimizedStorage
	readAheadDPFlagAllowStakeV2
)

type canonicalBlockExecution struct {
	state    *state.StateDB
	commit   *state.CommitScope
	txRange  *rawdb.StateTxRange
	pipeline *canonicalStagePipeline
	// parent is the range-local tip this block builds on — the block the
	// executor last applied, NOT necessarily bc.CurrentBlock(). With async
	// commit off they are identical (the foreground advances currentBlock
	// synchronously); with async commit on the published currentBlock lags the
	// range tip, so applyBlockWithPlan must use this captured parent for
	// parent-linkage and parent-state-root reads. Nil falls back to
	// bc.CurrentBlock() for callers that do not plan a range.
	parent *types.Block
	// deferTransactionLookup is restricted to staged bulk sync. Canonical
	// execution still writes per-block receipts; the recoverable TxLookup stage
	// materializes reverse hash rows after the range settles.
	deferTransactionLookup bool
	// deferStateHistoryIndex removes posting/directory rows from bulk execution.
	// Authoritative changesets remain inline; the solidified-only
	// StateHistoryIndex stage rebuilds packed frames by ETL.
	deferStateHistoryIndex bool
	// forceSync runs this execution synchronously even when bc.asyncCommit is
	// enabled, without mutating shared BlockChain fields read off chainmu.
	forceSync bool
	// parentDynProps transfers ownership of the previous block's finalized
	// dynamic properties into this block under async commit (decision-b), so
	// execution never reads the lazily-published dynPropsCache or deep-copies the
	// full property maps a second time. The commit worker has its own immutable
	// copy before the transfer. nil ⇒ read the head cache as usual (the
	// synchronous path and the first block of a range). finalDynProps is the
	// output: this block's finalized DP, which the executor carries forward as
	// the next block's parentDynProps.
	parentDynProps *state.DynamicProperties
	finalDynProps  *state.DynamicProperties
	// txInfoBatch is range-owned receipt storage. The synchronous path returns
	// it after applyBlockWithPlan; async commit marks handedOff and returns it
	// from the worker only after metadata serialization. Stored replay with an
	// archived TransactionRet uses only the batch's execution arenas and returns
	// it from the foreground because the worker has no receipt payload to read.
	txInfoBatch          *transactionInfoBatch
	txInfoBatchPool      *transactionInfoBatchPool
	txInfoBatchHandedOff bool
	readAhead            *state.StateReadAhead
	readAheadCaches      *state.ReadAheadSharedCaches
	blockHashMemo        *vmBlockHashMemo
	taposRing            *vmTaposRing
	txDupPrecheck        []txDupPrecheckSlot
	txDupPrecheckGen     uint64
	// isForkSwitch marks blocks re-applied inside switchFork so PBFT hooks
	// propagate java-tron's BlockCapsule.isSwitch flag (clearing slot state
	// without emitting PREPARE).
	isForkSwitch bool
	// singlePassDomainStage enables SinglePassCommit on DomainChangeStage when
	// canonical execution will not invoke mid-block Copy/CopyBlockExecutionBase
	// or same-block restart (i.e. speculative parallel/shadow execution is off).
	singlePassDomainStage bool
}

type canonicalCommitResult struct {
	Root  tcommon.Hash
	Stats state.CommitStats
}

func (p *canonicalBlockExecution) Validate(block *types.Block, historyEnabled bool) error {
	if p == nil {
		return fmt.Errorf("canonical block execution: nil plan")
	}
	if block == nil {
		return fmt.Errorf("canonical block execution: nil block")
	}
	if p.state == nil {
		return fmt.Errorf("canonical block execution: nil state")
	}
	if p.pipeline == nil {
		return fmt.Errorf("canonical block execution: nil stage pipeline")
	}
	if historyEnabled {
		if p.txRange == nil {
			return fmt.Errorf("canonical block execution: missing planned state tx range for history-enabled block %d", block.Number())
		}
		if p.txRange.BlockNum != block.Number() || p.txRange.BlockHash != block.Hash() {
			return fmt.Errorf("canonical block execution: planned state tx range mismatch: got block %d %x want %d %x", p.txRange.BlockNum, p.txRange.BlockHash, block.Number(), block.Hash())
		}
	}
	return nil
}

func (p *canonicalBlockExecution) BeginDomainChangeStage(writer ethdb.KeyValueWriter) (*state.DomainChangeStage, error) {
	if p == nil || p.txRange == nil {
		return nil, nil
	}
	cfg := state.DefaultStateDomainChangePublicationConfig()
	cfg.SkipPostingIndex = p.deferStateHistoryIndex
	cfg.SinglePassCommit = p.singlePassDomainStage
	return p.state.BeginDomainChangeStageWithConfig(writer, p.txRange, cfg)
}

func (p *canonicalBlockExecution) Commit(opts state.CommitOptions) (tcommon.Hash, state.CommitStats, error) {
	if p == nil || p.state == nil {
		return tcommon.Hash{}, state.CommitStats{}, fmt.Errorf("canonical block execution: nil state")
	}
	if p.commit != nil {
		return p.state.CommitWithStatsOptionsInScope(p.commit, opts)
	}
	return p.state.CommitWithStatsOptions(opts)
}

func (p *canonicalBlockExecution) CommitState(block *types.Block, opts state.CommitOptions) (canonicalCommitResult, error) {
	if p == nil {
		return canonicalCommitResult{}, fmt.Errorf("canonical block execution: nil plan")
	}
	if block == nil {
		return canonicalCommitResult{}, fmt.Errorf("canonical block execution: nil block")
	}
	if p.pipeline == nil {
		return canonicalCommitResult{}, fmt.Errorf("canonical block execution: nil stage pipeline")
	}
	opts.BlockNumber = block.Number()
	opts.BlockHash = block.Hash()
	opts.ParentHash = block.ParentHash()
	if p.txRange != nil {
		opts.CommitmentTxNum = p.txRange.EndTxNum
	}
	if p.commit != nil {
		opts.FlushLatestDomain = func() error { return nil }
	}
	root, stats, err := p.Commit(opts)
	if err != nil {
		return canonicalCommitResult{}, fmt.Errorf("commit state: %w", err)
	}
	if err := p.finishCommitState(); err != nil {
		return canonicalCommitResult{}, err
	}
	return canonicalCommitResult{Root: root, Stats: stats}, nil
}

// finishCommitState advances the StageCommitment progress row. The internal
// root is already persisted in CommitmentDomain; fresh latest-only nodes do
// not duplicate it into a per-block checkpoint row.
func (p *canonicalBlockExecution) finishCommitState() error {
	if err := p.pipeline.Advance(rawdb.StageCommitment); err != nil {
		return err
	}
	return nil
}

// CommitStateCapture is the async-commit foreground half of CommitState: it
// writes the latest-domain rows to the in-memory scope and captures the
// commitment-fold inputs WITHOUT folding (the plan's StateDB must be in
// deferFold mode). It does not advance StageCommitment; the worker does that
// after the fold succeeds via finishCommitState.
// The caller consumes the captured fold via StateDB.TakeCapturedFold.
func (p *canonicalBlockExecution) CommitStateCapture(block *types.Block, opts state.CommitOptions) (state.CommitStats, error) {
	if p == nil || p.state == nil {
		return state.CommitStats{}, fmt.Errorf("canonical block execution: nil plan")
	}
	if block == nil {
		return state.CommitStats{}, fmt.Errorf("canonical block execution: nil block")
	}
	if p.pipeline == nil {
		return state.CommitStats{}, fmt.Errorf("canonical block execution: nil stage pipeline")
	}
	p.state.SetDeferFold(true)
	opts.BlockNumber = block.Number()
	opts.BlockHash = block.Hash()
	opts.ParentHash = block.ParentHash()
	if p.txRange != nil {
		opts.CommitmentTxNum = p.txRange.EndTxNum
	}
	if p.commit != nil {
		opts.FlushLatestDomain = func() error { return nil }
	}
	_, stats, err := p.Commit(opts)
	if err != nil {
		return stats, fmt.Errorf("commit state capture: %w", err)
	}
	return stats, nil
}

func (p *canonicalBlockExecution) FlushLatestUpTo(cutoff int64) error {
	if p == nil || p.commit == nil || cutoff <= 0 {
		return nil
	}
	if err := p.commit.FlushLatestUpTo(uint64(cutoff)); err != nil {
		return err
	}
	if p.readAheadCaches != nil {
		p.readAheadCaches.NoteAssetFlushedThrough(uint64(cutoff))
	}
	return nil
}

// AdvanceTransactionLookupStage records inline tx lookup completion only after
// Finish. Bulk sync intentionally skips this: its tx- rows are rebuilt by the
// independent TxLookup stage after the canonical range has settled, while
// receipt-by-ID reads fall back to the durable per-block TransactionRet row.
func (p *canonicalBlockExecution) AdvanceTransactionLookupStage(reader ethdb.KeyValueReader, writer ethdb.KeyValueWriter, block *types.Block) error {
	if p == nil {
		return fmt.Errorf("canonical block execution: nil plan")
	}
	if block == nil {
		return fmt.Errorf("canonical block execution: nil block")
	}
	if p.deferTransactionLookup {
		return nil
	}
	if reader != nil {
		row, ok, err := rawdb.ReadStageProgressRow(reader, rawdb.StageTxLookup)
		if err != nil {
			return fmt.Errorf("read tx lookup stage progress: %w", err)
		}
		// Never jump over a deferred/unindexed suffix merely because import
		// transitioned from bulk sync to ordinary gossip or block production.
		// The TxLookup stage must rebuild the gap first.
		if !ok || row.BlockNum == ^uint64(0) || row.BlockNum+1 != block.Number() || (row.HasBlockHash && row.BlockHash != block.ParentHash()) {
			return nil
		}
	}
	if err := rawdb.WriteStageProgressWithHash(writer, rawdb.StageTxLookup, block.Number(), block.Hash()); err != nil {
		return fmt.Errorf("write tx lookup stage progress: %w", err)
	}
	return nil
}

// AdvanceStateHistoryIndexStage records inline posting-index completion after
// Finish. Bulk sync skips it because its sorted stage advances only through the
// solidified boundary, keeping direct DB rows out of the rewindable tail.
func (p *canonicalBlockExecution) AdvanceStateHistoryIndexStage(reader ethdb.KeyValueReader, writer ethdb.KeyValueWriter, block *types.Block) error {
	if p == nil {
		return fmt.Errorf("canonical block execution: nil plan")
	}
	if block == nil {
		return fmt.Errorf("canonical block execution: nil block")
	}
	if p.deferStateHistoryIndex {
		return nil
	}
	row, ok, err := rawdb.ReadStageProgressRow(reader, rawdb.StageStateHistoryIndex)
	if err != nil {
		return fmt.Errorf("read state history index stage progress: %w", err)
	}
	// Never jump over a failed/deferred suffix merely because import changed
	// from bulk sync to ordinary gossip. The background stage must fill the gap;
	// bounded readers scan it directly until then.
	if !ok || row.BlockNum == ^uint64(0) || row.BlockNum+1 != block.Number() || !row.HasBlockHash || row.BlockHash != block.ParentHash() {
		return nil
	}
	if err := rawdb.WriteStageProgressWithHash(writer, rawdb.StageStateHistoryIndex, block.Number(), block.Hash()); err != nil {
		return fmt.Errorf("write state history index stage progress: %w", err)
	}
	return nil
}

// canonicalRangeExecutor owns the reusable state surfaces for one canonical
// range application. InsertBlocks, fork replay, and restart replay should all
// enter block execution through this object so state opening, txNum planning,
// commit-scope reuse, and per-block stage progress stay on one staged path.
type canonicalRangeExecutor struct {
	bc                     *BlockChain
	allowSharedCommit      bool
	stageHook              StageProgressHook
	deferTransactionLookup bool
	deferStateHistoryIndex bool
	state                  *state.StateDB
	commit                 *state.CommitScope
	txRanges               *stateTxRangeAllocator
	// tipBlock is the range-local tip: the block this executor last applied
	// successfully. nil means "not yet advanced in this range" → tip() falls
	// back to bc.CurrentBlock(). Reset/Abort clear it. With async commit off,
	// tip() always equals bc.CurrentBlock() because the foreground advances
	// currentBlock synchronously inside applyBlockWithPlan.
	tipBlock *types.Block
	// lastDynProps carries the previous block's finalized dynamic properties so
	// the next block threads them directly under async commit (decision-b),
	// rather than reading the lazily-published dynPropsCache. Only populated when
	// bc.asyncCommit; nil for the synchronous path (which reads the head cache).
	lastDynProps       *state.DynamicProperties
	txInfoBatches      *transactionInfoBatchPool
	readAhead          atomic.Pointer[state.StateReadAhead]
	blockHashMemo      vmBlockHashMemo
	taposRing          *vmTaposRing
	txDupPrewarm       *SignaturePrewarmRun
	txDupPrewarmCursor int
	isForkSwitch       bool
	forceSync          bool
}

func (e *canonicalRangeExecutor) useAsyncCommit() bool {
	return e != nil && e.bc != nil && e.bc.asyncCommit && !e.forceSync
}

func (e *canonicalRangeExecutor) enableStateReadAhead() {
	if e == nil || e.bc == nil || e.bc.buffer == nil || e.readAhead.Load() != nil {
		return
	}
	ra := state.NewStateReadAhead(e.bc.buffer, state.StateReadAheadConfig{
		SkipLegacyAssetPrefetch: func() bool {
			return e.bc.readAheadDPFlags.Load()&readAheadDPFlagAllowSameTokenName != 0
		},
		UseOptimizedStorage: func() bool {
			return e.bc.readAheadDPFlags.Load()&readAheadDPFlagUseOptimizedStorage != 0
		},
		AllowStakeV2: func() bool {
			return e.bc.readAheadDPFlags.Load()&readAheadDPFlagAllowStakeV2 != 0
		},
		SharedCaches: e.bc.readAheadCaches,
	})
	if e.readAhead.CompareAndSwap(nil, ra) {
		ra.Start()
	}
}

func (bc *BlockChain) invalidateReadAheadForBlock(blockNum uint64, txs []*types.Transaction, deferredLatestFlush bool) {
	if bc == nil || bc.readAheadCaches == nil || len(txs) == 0 {
		return
	}
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		if c := tx.Contract(); c != nil && c.GetType() == corepb.Transaction_Contract_UpdateAssetContract {
			if deferredLatestFlush {
				bc.readAheadCaches.MarkPendingAssetUpdate(blockNum)
			} else {
				bc.readAheadCaches.InvalidateAssetFreeNet()
			}
			return
		}
	}
}

func (e *canonicalRangeExecutor) PrepareReadAhead(blocks []*types.Block) int {
	if e == nil {
		return 0
	}
	ra := e.readAhead.Load()
	if ra == nil {
		return 0
	}
	return ra.EnqueueBlocks(blocks)
}

func (e *canonicalRangeExecutor) PrepareReadAheadBlock(block *types.Block, encodedBytes int) bool {
	if e == nil {
		return false
	}
	ra := e.readAhead.Load()
	return ra != nil && ra.EnqueueBlock(block, encodedBytes)
}

func newCanonicalRangeExecutor(bc *BlockChain, allowSharedCommit bool) *canonicalRangeExecutor {
	return newCanonicalRangeExecutorWithStageHook(bc, allowSharedCommit, nil)
}

func newCanonicalRangeExecutorWithStageHook(bc *BlockChain, allowSharedCommit bool, hook StageProgressHook) *canonicalRangeExecutor {
	return newCanonicalRangeExecutorWithOptions(bc, allowSharedCommit, hook, false)
}

func newCanonicalRangeExecutorWithOptions(bc *BlockChain, allowSharedCommit bool, hook StageProgressHook, deferTransactionLookup bool) *canonicalRangeExecutor {
	depth := 1
	if bc != nil && bc.asyncCommit {
		depth = bc.commitDepth
	}
	txInfoBatches := newTransactionInfoBatchPool(depth)
	if bc != nil && bc.txInfoBatches != nil {
		txInfoBatches = bc.txInfoBatches
	}
	return &canonicalRangeExecutor{
		bc:                     bc,
		allowSharedCommit:      allowSharedCommit,
		stageHook:              hook,
		deferTransactionLookup: deferTransactionLookup,
		deferStateHistoryIndex: deferTransactionLookup && bc != nil && bc.loadUnfrozenTxIndex() != nil && bc.config != nil && bc.config.HistoryEnabled && bc.archiveJournal == nil,
		txInfoBatches:          txInfoBatches,
	}
}

// tip returns the range-local tip — the block subsequent applies build on.
// Equals bc.CurrentBlock() until the executor has applied at least one block in
// this range (and, with async commit off, forever after, since currentBlock is
// advanced synchronously).
func (e *canonicalRangeExecutor) tip() *types.Block {
	if e != nil && e.tipBlock != nil {
		return e.tipBlock
	}
	return e.bc.CurrentBlock()
}

func (e *canonicalRangeExecutor) Apply(block *types.Block) error {
	if e == nil || e.bc == nil {
		return fmt.Errorf("canonical range executor: nil executor")
	}
	if block == nil {
		return fmt.Errorf("canonical range executor: nil block")
	}
	if ra := e.readAhead.Load(); ra != nil {
		ra.MarkApplying(block.Number())
	}
	bc := e.bc
	current := e.tip()
	if e.state == nil {
		statedb, err := bc.openCurrentState()
		if err != nil {
			return fmt.Errorf("open state: %w", err)
		}
		e.state = statedb
	}
	if e.txRanges == nil {
		txRanges, err := bc.newStateTxRangeAllocator(current.Number())
		if err != nil {
			return err
		}
		e.txRanges = txRanges
	}
	plannedTxRange, err := e.txRanges.next(block)
	if err != nil {
		return err
	}
	if e.allowSharedCommit && e.commit == nil {
		if bc.stateCommitScopeHook != nil {
			bc.stateCommitScopeHook()
		}
		e.commit = e.state.NewCommitScope()
	}
	if e.allowSharedCommit && e.taposRing == nil {
		e.taposRing = &vmTaposRing{}
	}
	plan := &canonicalBlockExecution{
		state:                  e.state,
		commit:                 e.commit,
		txRange:                plannedTxRange,
		pipeline:               newCanonicalStagePipeline(bc.buffer, block.Number(), block.Hash(), e.stageHook),
		parent:                 current,
		deferTransactionLookup: e.deferTransactionLookup,
		deferStateHistoryIndex: e.deferStateHistoryIndex,
		txInfoBatch:            e.txInfoBatches.acquire(),
		txInfoBatchPool:        e.txInfoBatches,
		readAhead:              e.readAhead.Load(),
		readAheadCaches:        bc.readAheadCaches,
		blockHashMemo:          &e.blockHashMemo,
		taposRing:              e.taposRing,
		isForkSwitch:           e.isForkSwitch,
		forceSync:              e.forceSync,
	}
	if (e.deferTransactionLookup || bc.loadUnfrozenTxIndex() != nil) && e.txDupPrewarm != nil {
		plan.txDupPrecheck, plan.txDupPrecheckGen = e.txDupPrewarm.txDupForBlock(block, &e.txDupPrewarmCursor)
	}
	defer func() {
		if !plan.txInfoBatchHandedOff {
			plan.txInfoBatchPool.release(plan.txInfoBatch)
		}
	}()
	// Under async commit, thread the previous block's finalized dynamic
	// properties into this block (decision-b). Left nil for the synchronous
	// path so applyBlockWithPlan reads the head cache exactly as before.
	if e.useAsyncCommit() {
		plan.parentDynProps = e.lastDynProps
	}
	if err := bc.applyBlockWithPlan(block, plan); err != nil {
		e.blockHashMemo.reset(0)
		e.taposRing.reset()
		return err
	}
	e.blockHashMemo.markApplied(block.Number(), block.Hash())
	e.taposRing.markApplied(block.Number(), block.Hash())
	// Advance the range-local tip. With async commit off this matches
	// bc.CurrentBlock() (already stored synchronously inside applyBlockWithPlan);
	// it is the load-bearing tip only once async commit lets currentBlock lag.
	e.tipBlock = block
	if e.useAsyncCommit() {
		e.lastDynProps = plan.finalDynProps
	}
	return nil
}

func (e *canonicalRangeExecutor) Reset() {
	if e == nil {
		return
	}
	if e.commit != nil {
		e.commit.Discard()
	}
	if ra := e.readAhead.Load(); ra != nil {
		ra.Reset()
	}
	e.state = nil
	e.commit = nil
	e.txRanges = nil
	e.tipBlock = nil
	e.lastDynProps = nil
	e.blockHashMemo.reset(0)
	e.taposRing.reset()
}

// FlushLatest makes the shared scope's latest-domain writes visible through the
// current block-buffer layers without closing the scope or its domain
// transaction. Synchronous staged sync calls this at each local chunk boundary
// so it retains ordinary InsertBlocks visibility while reusing the executor for
// the following chunk.
func (e *canonicalRangeExecutor) FlushLatest() error {
	if e == nil || e.commit == nil {
		return nil
	}
	if err := e.commit.FlushLatest(); err != nil {
		return err
	}
	if e.bc != nil && e.bc.readAheadCaches != nil {
		e.bc.readAheadCaches.NoteAllAssetsFlushed()
	}
	return nil
}

func (e *canonicalRangeExecutor) Abort() error {
	if e == nil {
		return nil
	}
	var err error
	if e.commit != nil {
		err = e.commit.Abort()
	}
	if ra := e.readAhead.Load(); ra != nil {
		ra.Reset()
	}
	e.state = nil
	e.commit = nil
	e.txRanges = nil
	e.tipBlock = nil
	e.lastDynProps = nil
	e.blockHashMemo.reset(0)
	e.taposRing.reset()
	if e.bc != nil && e.bc.rangeExecutorAbortTestHook != nil {
		if hookErr := e.bc.rangeExecutorAbortTestHook(); err == nil {
			err = hookErr
		}
	}
	return err
}

func (e *canonicalRangeExecutor) Close() error {
	if e == nil {
		return nil
	}
	if ra := e.readAhead.Swap(nil); ra != nil {
		ra.Close()
	}
	e.taposRing.reset()
	e.taposRing = nil
	if e.commit == nil {
		return nil
	}
	err := e.commit.Close()
	e.commit = nil
	if err == nil && e.bc != nil && e.bc.readAheadCaches != nil {
		e.bc.readAheadCaches.NoteAllAssetsFlushed()
	}
	return err
}
