package state

import (
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

// DomainChangeStage is the execution-stage publisher for flat temporal
// StateDomainChange rows. It is intentionally range-planner friendly: callers
// pass the already planned StateTxRange, then transaction execution asks the
// stage to flush journal deltas at ordinal txNums.
type DomainChangeStage struct {
	state                   *StateDB
	publisher               StateDomainChangePublisher
	tx                      rawdb.StateTxRange
	pending                 []*rawdb.StateDomainChange
	pendingDeltas           []*domainPublishedDelta
	captureEpoch            uint64
	stageRev                uint64
	finalized               bool
	singlePassCommit        bool
	singlePassHadNoJournal  bool
	singlePassExpectedMark  int
	failedPublishRetryReady bool
	failedPublishStageRev   uint64
	failedPublishPendingLen int
	failedPublishJournalLen int
	failedPublishWriter     ethdb.KeyValueWriter
}

func (s *StateDB) BeginDomainChangeStage(writer ethdb.KeyValueWriter, txRange *rawdb.StateTxRange) (*DomainChangeStage, error) {
	return s.BeginDomainChangeStageWithConfig(writer, txRange, DefaultStateDomainChangePublicationConfig())
}

// BeginDomainChangeStageWithConfig starts journal capture with an explicit
// publication policy. Bulk sync uses this boundary to retain authoritative
// changeset rows while deferring the rebuildable posting index to a sorted ETL
// stage after the block range is committed.
func (s *StateDB) BeginDomainChangeStageWithConfig(writer ethdb.KeyValueWriter, txRange *rawdb.StateTxRange, cfg StateDomainChangePublicationConfig) (*DomainChangeStage, error) {
	if s == nil || writer == nil || txRange == nil {
		return nil, nil
	}
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return nil, fmt.Errorf("state domain change stage: cannot start a new stage after single-pass commit stage; commit or reset StateDB first")
	}
	if txRange.EndTxNum < txRange.BeginTxNum {
		return nil, fmt.Errorf("state domain change stage: invalid tx range for block %d: [%d,%d]", txRange.BlockNum, txRange.BeginTxNum, txRange.EndTxNum)
	}
	hasSurvivingNoJournal := len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0 ||
		len(s.domainStageRetainedNoJournalAccounts) > 0 || len(s.domainStageRetainedNoJournalKVs) > 0 ||
		s.hasAnyCopiedUnpublishedHistory()
	hasSurvivingWork := s.journal.length() > 0 || hasSurvivingNoJournal
	// R22-P2-05(B): Reject implicit stage creation whenever rollback
	// invalidation remains active (including empty-journal rollbacks that keep
	// the rollback latch due to stale writers or finalized no-journal state).
	if (s.domainCaptureRevertedPastAccepted || s.changeSet.revertedPastAccepted) &&
		(hasSurvivingWork || s.hasAnyStalePublishedWriters() || s.domainCapturePublishedNoJournal) {
		return nil, fmt.Errorf("state domain change stage: cannot start implicit stage after snapshot revert below accepted mark %d; use BeginDomainChangeStageFromMark", s.domainCaptureRevertedAcceptedMark)
	}
	if s.domainCaptureReconstructPending || s.changeSet.reconstructPrefixPending {
		return nil, fmt.Errorf("state domain change stage: cannot start implicit stage while reconstructed journal prefix starting at mark %d remains un-flushed; flush existing capture or use BeginDomainChangeStageFromMark", s.domainCaptureReconstructStartMark)
	}
	if s.domainCaptureHasUnpublishedStage && hasSurvivingWork {
		return nil, fmt.Errorf("state domain change stage: cannot start implicit stage while unpublished buffered changes starting at mark %d remain un-flushed; publish existing stage or use BeginDomainChangeStageFromMark", s.domainCaptureUnpublishedStageStartMark)
	}
	if s.copiedHasUnpublishedStage {
		return nil, fmt.Errorf("state domain change stage: copy inherited buffered unpublished stage work whose per-transaction boundaries cannot be reconstructed; finish parent stage before copying")
	}
	// R22-P1-03 / R24-P1-01 / R29-P2-01: Reject implicit stage creation when
	// preserved unconsumed no-journal inputs or pre-capture journal entries on
	// a temporal-capture copy coexist with surviving journal entries not
	// covered by a matching checkpoint, or when unreplayable disabled-capture
	// mutations precede surviving no-journal inputs (even on an empty journal).
	if (hasSurvivingNoJournal || s.copiedFromTemporalCapture) && s.journal.length() > 0 &&
		!(s.domainPublishCheckpoint.hasAcceptedState() &&
			s.domainPublishCheckpoint.blockNum == txRange.BlockNum &&
			s.domainPublishCheckpoint.blockHash == tcommon.Hash(txRange.BlockHash) &&
			s.domainPublishCheckpoint.publishedMark == s.journal.length()) {
		return nil, fmt.Errorf("state domain change stage: cannot start implicit stage while unconsumed pre-capture journal prefix (len=%d) remains; use BeginDomainChangeStageFromMark", s.journal.length())
	}
	if hasSurvivingNoJournal || s.disabledCaptureUnreplayableNoJournal || s.copiedUnpublishedUnreplayable {
		if err := s.checkReconstructionReplayableFromMark(0); err != nil {
			return nil, err
		}
	}
	// R19-P1-04 / R20-P1-02 / R20-P2-01: Reject reusing ANY writer recorded
	// stale for this block height (keyed by blockNum only).
	if s.hasStalePublishedWriter(txRange.BlockNum, writer) {
		return nil, fmt.Errorf("state domain change stage: cannot reuse writer containing stale published history for block %d; supply a fresh writer", txRange.BlockNum)
	}
	// R21-P1-01: Reject implicit stage restart whenever no-journal work was
	// already finalized in this journal (even with zero written rows) or when
	// any accepted checkpoint state exists for this block.
	if s.domainCapturePublishedNoJournal {
		return nil, fmt.Errorf("state domain change stage: block %d already finalized no-journal mutations; use BeginDomainChangeStageFromMark to continue", txRange.BlockNum)
	}
	if s.domainCaptureAdoptedCopiedPrefix {
		return nil, fmt.Errorf("state domain change stage: block %d already adopted a pre-copy published prefix; use BeginDomainChangeStageFromMark to continue", txRange.BlockNum)
	}
	// R19-P2-01 / R20-P1-02 / R21-P1-01: Reject implicit same-block restarts
	// when any accepted checkpoint exists for this block, and reject reusing a
	// written checkpoint writer under a different block hash at the same height.
	if s.domainPublishCheckpoint.hasAcceptedState() &&
		s.domainPublishCheckpoint.blockNum == txRange.BlockNum {
		if s.domainPublishCheckpoint.blockHash == tcommon.Hash(txRange.BlockHash) {
			return nil, fmt.Errorf("state domain change stage: block %d already has a published prefix at journal mark %d; use BeginDomainChangeStageFromMark to continue", txRange.BlockNum, s.domainPublishCheckpoint.publishedMark)
		}
		if s.domainPublishCheckpoint.hasWrittenRows && s.domainPublishCheckpoint.writer != nil && compareKVWriters(writer, s.domainPublishCheckpoint.writer) != kvWriterDifferent {
			return nil, fmt.Errorf("state domain change stage: cannot reuse writer containing published history for block %d under a different block hash; supply a fresh writer", txRange.BlockNum)
		}
	}
	// R24-P2-04: Validate same-block copied published prefix continuation when
	// reusing parent's written writer on a Copy() (never overwriting seq 1).
	inheritCopiedPrefix, err := s.validateCopiedPublishedPrefixForInit(writer, txRange.BlockNum, tcommon.Hash(txRange.BlockHash), txRange.BeginTxNum, txRange.EndTxNum, true, cfg.WriteBlock != nil, true)
	if err != nil {
		return nil, err
	}
	if inheritCopiedPrefix {
		if cfg.SinglePassCommit {
			return nil, fmt.Errorf("state domain change stage: SinglePassCommit is unsupported when continuing a copied published prefix for block %d", txRange.BlockNum)
		}
		if s.journal.length() > 0 {
			return nil, fmt.Errorf("state domain change stage: copied block %d has surviving journal entries (len=%d) over published prefix; use BeginDomainChangeStageFromMark", txRange.BlockNum, s.journal.length())
		}
		if err := s.beginDomainChangeJournalCaptureFromMarkInternal(writer, txRange.BlockNum, tcommon.Hash(txRange.BlockHash), txRange.BeginTxNum, txRange.EndTxNum, 0, true, cfg.WriteBlock != nil); err != nil {
			return nil, err
		}
		st := &DomainChangeStage{
			state:        s,
			publisher:    NewStateDomainChangeRunner(writer, cfg),
			tx:           *txRange,
			captureEpoch: s.captureEpoch,
		}
		s.domainCaptureActiveStage = st
		s.domainCaptureActiveStageRev = 0
		return st, nil
	}
	s.BeginDomainChangeJournalCapture(writer, txRange.BlockNum, tcommon.Hash(txRange.BlockHash), txRange.BeginTxNum, txRange.EndTxNum)
	var pending []*rawdb.StateDomainChange
	if span := txRange.EndTxNum - txRange.BeginTxNum; span > 0 {
		pendingCap := 2048
		if span < 1024 {
			pendingCap = int((span + 1) * 2)
		}
		pending = make([]*rawdb.StateDomainChange, 0, pendingCap)
	}
	st := &DomainChangeStage{
		state:                  s,
		publisher:              NewStateDomainChangeRunner(writer, cfg),
		tx:                     *txRange,
		pending:                pending,
		captureEpoch:           s.captureEpoch,
		singlePassCommit:       cfg.SinglePassCommit,
		singlePassExpectedMark: s.changeSet.journalMark,
	}
	s.domainCaptureActiveStage = st
	s.domainCaptureActiveStageRev = 0
	if cfg.SinglePassCommit {
		s.domainCaptureSinglePassActive = true
	}
	return st, nil
}

// BeginDomainChangeStageFromMark reconstructs temporal journal capture starting
// from an explicit surviving journal boundary (for example startMark=0 after a
// snapshot rollback crossed an earlier accepted flush, R15-P2-04).
func (s *StateDB) BeginDomainChangeStageFromMark(writer ethdb.KeyValueWriter, txRange *rawdb.StateTxRange, startMark int) (*DomainChangeStage, error) {
	return s.BeginDomainChangeStageFromMarkWithConfig(writer, txRange, startMark, DefaultStateDomainChangePublicationConfig())
}

func (s *StateDB) BeginDomainChangeStageFromMarkWithConfig(writer ethdb.KeyValueWriter, txRange *rawdb.StateTxRange, startMark int, cfg StateDomainChangePublicationConfig) (*DomainChangeStage, error) {
	if s == nil || writer == nil || txRange == nil {
		return nil, nil
	}
	if cfg.SinglePassCommit {
		return nil, fmt.Errorf("state domain change stage: SinglePassCommit is unsupported with BeginDomainChangeStageFromMark")
	}
	if s.domainCaptureSinglePassActive || s.domainPublishCheckpoint.singlePassOnly {
		return nil, fmt.Errorf("state domain change stage: cannot start a new stage after single-pass commit stage; commit or reset StateDB first")
	}
	if txRange.EndTxNum < txRange.BeginTxNum {
		return nil, fmt.Errorf("state domain change stage: invalid tx range for block %d: [%d,%d]", txRange.BlockNum, txRange.BeginTxNum, txRange.EndTxNum)
	}
	if err := s.beginDomainChangeJournalCaptureFromMarkInternal(writer, txRange.BlockNum, tcommon.Hash(txRange.BlockHash), txRange.BeginTxNum, txRange.EndTxNum, startMark, true, cfg.WriteBlock != nil); err != nil {
		return nil, err
	}
	st := &DomainChangeStage{
		state:        s,
		publisher:    NewStateDomainChangeRunner(writer, cfg),
		tx:           *txRange,
		captureEpoch: s.captureEpoch,
	}
	s.domainCaptureActiveStage = st
	s.domainCaptureActiveStageRev = 0
	return st, nil
}

func (s *DomainChangeStage) checkActive() error {
	if s == nil || s.state == nil {
		return nil
	}
	if s.finalized {
		return fmt.Errorf("state domain change stage: handle already finalized")
	}
	// R21-P2-01 / R22-P2-02: Enforce unique active pointer ownership AND
	// matching stage revision against StateDB so neither a value copy
	// (retry := *stage) nor an in-place overwrite (*stage = saved) can steal
	// retry authorization or finalize over buffered changes.
	if s.state.domainCaptureActiveStage != s {
		return fmt.Errorf("state domain change stage: handle is not the active stage owner (copied or superseded handle)")
	}
	if s.stageRev != s.state.domainCaptureActiveStageRev {
		return fmt.Errorf("state domain change stage: handle revision %d does not match active stage revision %d", s.stageRev, s.state.domainCaptureActiveStageRev)
	}
	if s.state.captureEpoch != s.captureEpoch {
		return fmt.Errorf("state domain change stage: invalidated by capture reset or commit (stage epoch %d != state epoch %d)", s.captureEpoch, s.state.captureEpoch)
	}
	if s.state.domainCaptureRevertedPastAccepted || s.state.changeSet.revertedPastAccepted {
		return fmt.Errorf("state domain change stage: invalidated by snapshot revert to journal mark %d below accepted mark %d; reconstruct stage before publishing", s.state.domainCaptureRevertedToMark, s.state.domainCaptureRevertedAcceptedMark)
	}
	if s.state.changeSet.implicitInitErr != nil {
		return s.state.changeSet.implicitInitErr
	}
	if s.state.copiedUnpublishedUnreplayable {
		return fmt.Errorf("state domain change stage: invalidated by unreplayable pre-copy disabled-capture or detached versioned-reader mutation")
	}
	if s.state.hasUnflushedAtomicScopeHeritage() {
		return fmt.Errorf("state domain change stage: invalidated by unflushed, pending, or mutated standalone atomic commit scope")
	}
	if s.state.changeSet.invalidTxNumErr != nil {
		return s.state.changeSet.invalidTxNumErr
	}
	if s.singlePassCommit && (s.state.changeSet.blockNum != s.tx.BlockNum ||
		s.state.changeSet.blockHash != tcommon.Hash(s.tx.BlockHash) ||
		s.state.changeSet.beginTxNum != s.tx.BeginTxNum ||
		s.state.changeSet.endTxNum != s.tx.EndTxNum) {
		return fmt.Errorf("state domain change stage: single-pass planned range [%d,%d] for block %d does not match active capture range [%d,%d] for block %d",
			s.tx.BeginTxNum, s.tx.EndTxNum, s.tx.BlockNum,
			s.state.changeSet.beginTxNum, s.state.changeSet.endTxNum, s.state.changeSet.blockNum)
	}
	return nil
}

func (s *DomainChangeStage) JournalMark() int {
	if s == nil || s.state == nil {
		return 0
	}
	return s.state.DomainChangeJournalMark()
}

func (s *DomainChangeStage) TxNumAtOrdinal(ordinal uint64) (uint64, error) {
	if s == nil {
		return rawdb.StateTxNumAt(0, ordinal)
	}
	return rawdb.StateTxNumAt(s.tx.BeginTxNum, ordinal)
}

func (s *DomainChangeStage) FlushOrdinal(mark int, ordinal uint64) error {
	if s == nil || s.state == nil {
		return nil
	}
	txNum, err := s.TxNumAtOrdinal(ordinal)
	if err != nil {
		return err
	}
	// R20-P2-05(B): Reject stage ordinals exceeding the planned StateTxRange
	// before mutating state capture bounds.
	if txNum > s.tx.EndTxNum {
		return fmt.Errorf("state domain change stage: ordinal %d resolves to txNum %d outside planned range [%d,%d] for block %d", ordinal, txNum, s.tx.BeginTxNum, s.tx.EndTxNum, s.tx.BlockNum)
	}
	return s.collectPending(mark, txNum)
}

func (s *DomainChangeStage) FlushFinal() error {
	if s == nil || s.state == nil {
		return nil
	}
	if err := s.checkActive(); err != nil {
		return err
	}
	if err := s.collectPending(s.state.changeSet.journalMark, s.tx.EndTxNum); err != nil {
		return err
	}
	isPacked := false
	destWriter := s.state.changeSet.writer
	if runner, ok := s.publisher.(StateDomainChangeRunner); ok {
		isPacked = runner.cfg.WriteBlock != nil
		destWriter = runner.writer
	} else if _, ok := s.publisher.(StateDomainChangeBlockPublisher); ok {
		isPacked = true
	}
	allowRetryEpoch := uint64(0)
	if s.failedPublishRetryReady &&
		s.failedPublishStageRev == s.state.domainCaptureActiveStageRev &&
		len(s.pending) == s.failedPublishPendingLen &&
		s.state.journal.length() == s.failedPublishJournalLen &&
		compareKVWriters(destWriter, s.failedPublishWriter) == kvWriterSame {
		allowRetryEpoch = s.captureEpoch
	}
	if s.state.hasStalePublishedWriterExceptRetryEpoch(s.tx.BlockNum, destWriter, allowRetryEpoch) {
		return fmt.Errorf("state domain change stage: cannot publish to writer containing stale history for block %d; reconstruct onto a fresh writer", s.tx.BlockNum)
	}
	cp := s.state.domainPublishCheckpoint
	sameBlockCP := cp.valid && cp.hasWrittenRows && cp.blockNum == s.tx.BlockNum && cp.blockHash == tcommon.Hash(s.tx.BlockHash)
	if sameBlockCP && cp.packedBlock != isPacked {
		return fmt.Errorf("state domain change stage: publisher format mismatch for block %d (checkpoint packed=%v, stage packed=%v)", s.tx.BlockNum, cp.packedBlock, isPacked)
	}
	// R21-P2-03: Fail closed before publishing when packed destination writer
	// identity cannot be distinguished from the checkpoint writer.
	if isPacked && sameBlockCP && cp.packedBlock && cp.writer != nil && compareKVWriters(destWriter, cp.writer) == kvWriterUnknown {
		return fmt.Errorf("state domain change stage: cannot publish packed block %d onto a writer with unidentifiable relationship to previous writer", s.tx.BlockNum)
	}
	// R20-P2-06 / R21-P2-03: When continuing a packed checkpoint onto a proven
	// different writer with an empty suffix, republish cp.packedRows so the
	// destination writer actually owns the block history before checkpoint
	// ownership transfers.
	needPackedTransfer := isPacked && sameBlockCP && cp.packedBlock && len(cp.packedRows) > 0 &&
		(cp.writer == nil || compareKVWriters(destWriter, cp.writer) == kvWriterDifferent)
	if len(s.pending) == 0 && !needPackedTransfer {
		deltas := s.pendingDeltas
		s.pendingDeltas = nil
		// R23-P2-02: Advance and sync authoritative stage revision whenever
		// publication consumes pending state/deltas so an earlier saved copy
		// (*stage = saved) cannot pass checkActive() after FlushFinal().
		s.state.domainCaptureActiveStageRev++
		s.stageRev = s.state.domainCaptureActiveStageRev
		s.state.domainCaptureHasUnpublishedStage = false
		s.state.domainCaptureUnpublishedStageStartMark = 0
		s.state.domainCaptureUnpublishedStageEpoch = 0
		s.state.clearStageRetainedNoJournalTouches()
		if s.singlePassCommit {
			hadNoJournal := s.singlePassHadNoJournal
			s.singlePassHadNoJournal = false
			s.finalized = true
			s.state.captureEpoch++
			s.state.domainCaptureActiveStage = nil
			s.state.domainCaptureActiveStageRev = 0
			s.state.recordSinglePassDomainPublishCheckpoint(isPacked, false, hadNoJournal, s.tx.BeginTxNum, s.tx.EndTxNum, 0, false)
		} else {
			s.state.recordDomainPublishCheckpoint(isPacked, false, nil, 0, false, deltas)
		}
		return nil
	}
	if s.publisher == nil {
		return fmt.Errorf("state domain change stage: nil publisher")
	}
	newSuffix := s.pending
	rowsToPublish := s.pending
	if isPacked && sameBlockCP && cp.packedBlock && len(cp.packedRows) > 0 {
		if len(s.pending) == 0 {
			rowsToPublish = cp.packedRows
		} else {
			combined := make([]*rawdb.StateDomainChange, 0, len(cp.packedRows)+len(s.pending))
			combined = append(combined, cp.packedRows...)
			combined = append(combined, s.pending...)
			rowsToPublish = combined
		}
	}
	if runner, ok := s.publisher.(StateDomainChangeRunner); ok {
		var (
			attemptedWrite bool
			err            error
		)
		if isPacked {
			attemptedWrite, err = runner.publishBlock(rowsToPublish)
		} else {
			attemptedWrite, err = runner.publishChanges(rowsToPublish)
		}
		if err != nil {
			if attemptedWrite {
				s.state.recordStalePublishedWriterWithEpoch(s.tx.BlockNum, runner.writer, s.captureEpoch)
				s.failedPublishRetryReady = true
				s.failedPublishStageRev = s.state.domainCaptureActiveStageRev
				s.failedPublishPendingLen = len(s.pending)
				s.failedPublishJournalLen = s.state.journal.length()
				s.failedPublishWriter = runner.writer
			}
			return err
		}
		if allowRetryEpoch != 0 {
			s.state.clearRetryableStalePublishedWriter(s.tx.BlockNum, runner.writer, allowRetryEpoch)
		}
		s.failedPublishRetryReady = false
		s.failedPublishStageRev = 0
		s.failedPublishPendingLen = 0
		s.failedPublishJournalLen = 0
		s.failedPublishWriter = nil
	} else if publisher, ok := s.publisher.(StateDomainChangeBlockPublisher); ok {
		if err := publisher.PublishStateDomainChangeBlock(rowsToPublish); err != nil {
			return err
		}
	} else if err := s.publisher.PublishStateDomainChanges(rowsToPublish); err != nil {
		return err
	}
	var (
		lastTxNum    uint64
		hasLastTxNum bool
	)
	if lastRow := rowsToPublish[len(rowsToPublish)-1]; lastRow != nil {
		lastTxNum = lastRow.TxNum
		hasLastTxNum = true
	}
	deltas := s.pendingDeltas
	s.pending = nil
	s.pendingDeltas = nil
	// R23-P2-02: Advance and sync authoritative stage revision whenever
	// publication consumes pending rows/deltas so restoring a pre-FlushFinal
	// saved handle (*stage = saved) cannot replay duplicate pending sequences.
	s.state.domainCaptureActiveStageRev++
	s.stageRev = s.state.domainCaptureActiveStageRev
	s.state.domainCaptureHasUnpublishedStage = false
	s.state.domainCaptureUnpublishedStageStartMark = 0
	s.state.domainCaptureUnpublishedStageEpoch = 0
	s.state.clearStageRetainedNoJournalTouches()
	if s.singlePassCommit {
		hadNoJournal := s.singlePassHadNoJournal
		s.singlePassHadNoJournal = false
		s.finalized = true
		s.state.captureEpoch++
		s.state.domainCaptureActiveStage = nil
		s.state.domainCaptureActiveStageRev = 0
		s.state.recordSinglePassDomainPublishCheckpoint(isPacked, true, hadNoJournal, s.tx.BeginTxNum, s.tx.EndTxNum, lastTxNum, hasLastTxNum)
	} else {
		s.state.recordDomainPublishCheckpoint(isPacked, true, newSuffix, lastTxNum, hasLastTxNum, deltas)
	}
	return nil
}

// CollectFinal collects the remaining block-final journal deltas and, when the
// stage uses the canonical StateDomainChangeRunner, detaches the immutable change
// slice, publication config, and pooled arena release callback so an ordered
// commit worker can encode and write the history block off the foreground critical path.
func (s *DomainChangeStage) CollectFinal() ([]*rawdb.StateDomainChange, StateDomainChangePublicationConfig, func(), bool, error) {
	if s == nil || s.state == nil {
		return nil, StateDomainChangePublicationConfig{}, nil, true, nil
	}
	if err := s.checkActive(); err != nil {
		return nil, StateDomainChangePublicationConfig{}, nil, false, err
	}
	if err := s.collectPending(s.state.changeSet.journalMark, s.tx.EndTxNum); err != nil {
		return nil, StateDomainChangePublicationConfig{}, nil, false, err
	}
	runner, ok := s.publisher.(StateDomainChangeRunner)
	if !ok {
		return nil, StateDomainChangePublicationConfig{}, nil, false, nil
	}
	if s.state.hasStalePublishedWriter(s.tx.BlockNum, runner.writer) {
		return nil, StateDomainChangePublicationConfig{}, nil, false, fmt.Errorf("state domain change stage: cannot collect for writer containing stale history for block %d; reconstruct onto a fresh writer", s.tx.BlockNum)
	}
	isPacked := runner.cfg.WriteBlock != nil
	cp := s.state.domainPublishCheckpoint
	sameBlockCP := cp.valid && cp.hasWrittenRows && cp.blockNum == s.tx.BlockNum && cp.blockHash == tcommon.Hash(s.tx.BlockHash)
	if sameBlockCP && cp.packedBlock != isPacked {
		return nil, StateDomainChangePublicationConfig{}, nil, false, fmt.Errorf("state domain change stage: CollectFinal format mismatch for block %d (checkpoint packed=%v, stage packed=%v)", s.tx.BlockNum, cp.packedBlock, isPacked)
	}
	if isPacked && sameBlockCP && cp.packedBlock && cp.writer != nil && compareKVWriters(runner.writer, cp.writer) == kvWriterUnknown {
		return nil, StateDomainChangePublicationConfig{}, nil, false, fmt.Errorf("state domain change stage: CollectFinal cannot transfer packed block %d onto a writer with unidentifiable relationship to previous writer", s.tx.BlockNum)
	}
	newSuffix := s.pending
	needPackedTransfer := isPacked && sameBlockCP && cp.packedBlock && len(cp.packedRows) > 0 &&
		(cp.writer == nil || compareKVWriters(runner.writer, cp.writer) == kvWriterDifferent)
	changes := s.pending
	if isPacked && sameBlockCP && cp.packedBlock && len(cp.packedRows) > 0 {
		if len(changes) > 0 {
			combined := make([]*rawdb.StateDomainChange, 0, len(cp.packedRows)+len(changes))
			combined = append(combined, cp.packedRows...)
			combined = append(combined, changes...)
			changes = combined
		} else if needPackedTransfer {
			changes = append([]*rawdb.StateDomainChange(nil), cp.packedRows...)
		}
	}
	deltas := s.pendingDeltas
	var (
		lastTxNum    uint64
		hasLastTxNum bool
	)
	if len(changes) > 0 && changes[len(changes)-1] != nil {
		lastTxNum = changes[len(changes)-1].TxNum
		hasLastTxNum = true
	}
	s.pending = nil
	s.pendingDeltas = nil
	s.finalized = true
	s.state.captureEpoch++
	s.state.domainCaptureActiveStage = nil
	s.state.domainCaptureActiveStageRev = 0
	s.state.domainCaptureHasUnpublishedStage = false
	s.state.domainCaptureUnpublishedStageStartMark = 0
	s.state.domainCaptureUnpublishedStageEpoch = 0
	s.state.clearStageRetainedNoJournalTouches()
	if s.singlePassCommit {
		hadNoJournal := s.singlePassHadNoJournal
		s.singlePassHadNoJournal = false
		s.state.recordSinglePassDomainPublishCheckpoint(isPacked, len(changes) > 0, hadNoJournal, s.tx.BeginTxNum, s.tx.EndTxNum, lastTxNum, hasLastTxNum)
	} else {
		s.state.recordDomainPublishCheckpoint(isPacked, len(changes) > 0, newSuffix, lastTxNum, hasLastTxNum, deltas)
	}
	arena := s.state.detachDomainChangeArena()
	var release func()
	if arena != nil {
		release = arena.Release
	}
	return changes, runner.cfg, release, true, nil
}

func (s *DomainChangeStage) collectPending(mark int, txNum uint64) error {
	if err := s.checkActive(); err != nil {
		return err
	}
	if s.singlePassCommit {
		if s.state.journal.length() < s.singlePassExpectedMark {
			return fmt.Errorf("state domain change stage: single-pass journal length %d reverted below expected contiguous mark %d", s.state.journal.length(), s.singlePassExpectedMark)
		}
		if s.state.changeSet.journalMark != s.singlePassExpectedMark {
			return fmt.Errorf("state domain change stage: single-pass capture journal mark %d does not match expected contiguous mark %d", s.state.changeSet.journalMark, s.singlePassExpectedMark)
		}
		if mark != s.singlePassExpectedMark {
			return fmt.Errorf("state domain change stage: single-pass flush mark %d must equal expected contiguous mark %d", mark, s.singlePassExpectedMark)
		}
	}
	if s.state.changeSet.enabled && !s.state.changeSet.captureAtCommit && (s.state.domainCaptureReconstructPending || s.state.changeSet.reconstructPrefixPending) && mark > s.state.domainCaptureReconstructStartMark {
		return fmt.Errorf("state domain change stage: mark %d skips surviving reconstructed journal prefix starting at mark %d", mark, s.state.domainCaptureReconstructStartMark)
	}
	if s.state.changeSet.enabled && !s.state.changeSet.captureAtCommit && s.state.hasUnacceptedPreviewBefore(mark) {
		return fmt.Errorf("state domain change stage: mark %d skips unaccepted preview past journalMark %d", mark, s.state.changeSet.journalMark)
	}
	// R19-P2-02: Reject decreasing txNum before appending rows against either a
	// published same-block checkpoint or already-buffered stage rows.
	if cp := s.state.domainPublishCheckpoint; cp.valid && cp.hasWrittenRows && cp.hasLastTxNum &&
		cp.blockNum == s.tx.BlockNum && cp.blockHash == tcommon.Hash(s.tx.BlockHash) && txNum < cp.lastTxNum {
		return fmt.Errorf("state domain change stage: txNum %d precedes published checkpoint lastTxNum %d", txNum, cp.lastTxNum)
	}
	if len(s.pending) > 0 && s.pending[len(s.pending)-1] != nil && txNum < s.pending[len(s.pending)-1].TxNum {
		return fmt.Errorf("state domain change stage: txNum %d precedes buffered stage txNum %d", txNum, s.pending[len(s.pending)-1].TxNum)
	}
	origLen := len(s.pending)
	pending, err := s.state.appendDomainChangesSince(s.pending, mark, txNum)
	if err != nil {
		s.pending = s.pending[:origLen]
		return err
	}
	s.pending = pending
	// R19-P2-04 / R26-P1-03: Unconditionally retain consumed no-journal and
	// copied-unpublished inputs until FlushFinal / CollectFinal succeeds, even
	// when a zero-net ordinal emits zero rows, so subsequent rollback or
	// reconstruction never loses them.
	hadNoJournal := len(s.state.domainChangeNoJournalAccounts) > 0 || len(s.state.domainChangeNoJournalKVs) > 0 || s.state.hasCopiedUnpublishedHistory()
	if len(s.state.domainChangeNoJournalAccounts) > 0 {
		s.state.domainStageRetainedNoJournalAccounts = append(s.state.domainStageRetainedNoJournalAccounts, s.state.domainChangeNoJournalAccounts...)
	}
	if len(s.state.domainChangeNoJournalKVs) > 0 {
		s.state.domainStageRetainedNoJournalKVs = append(s.state.domainStageRetainedNoJournalKVs, s.state.domainChangeNoJournalKVs...)
	}
	if len(s.state.copiedUnpublishedJournal) > 0 {
		s.state.domainStageRetainedCopiedUnpublishedJournal = append(s.state.domainStageRetainedCopiedUnpublishedJournal, s.state.copiedUnpublishedJournal...)
	}
	if len(s.state.copiedUnpublishedNoJournalAccounts) > 0 {
		s.state.domainStageRetainedCopiedUnpublishedAccounts = append(s.state.domainStageRetainedCopiedUnpublishedAccounts, s.state.copiedUnpublishedNoJournalAccounts...)
	}
	if len(s.state.copiedUnpublishedNoJournalKVs) > 0 {
		s.state.domainStageRetainedCopiedUnpublishedKVs = append(s.state.domainStageRetainedCopiedUnpublishedKVs, s.state.copiedUnpublishedNoJournalKVs...)
	}
	var hasMeaningfulDelta bool
	if s.singlePassCommit {
		if hadNoJournal {
			s.singlePassHadNoJournal = true
		}
		hasMeaningfulDelta = s.state.hasMeaningfulPendingFlushDelta()
		s.state.finishDomainChangeFlush()
		s.singlePassExpectedMark = s.state.journal.length()
	} else {
		delta := s.state.capturePendingFlushDeltaForCheckpoint()
		s.state.finishDomainChangeFlush()
		if delta != nil {
			s.state.finalizeCapturedFlushDeltaEvictions(delta)
			s.pendingDeltas = append(s.pendingDeltas, delta)
		}
		// R19-P2-04 / R20-P1-03: Establish unpublished-stage ownership whenever
		// rows were appended, no-journal inputs were consumed, OR a meaningful
		// physical-KV/slot/owner delta was staged (preventing interleaved direct
		// publication from racing ahead of a zero-row stage's pendingDeltas).
		hasMeaningfulDelta = delta != nil && !isEmptyPublishedDeltas([]*domainPublishedDelta{delta})
	}
	if len(s.pending) > origLen || hadNoJournal || hasMeaningfulDelta {
		s.state.domainCaptureActiveStageRev++
		s.stageRev = s.state.domainCaptureActiveStageRev
		if !s.state.domainCaptureHasUnpublishedStage || mark < s.state.domainCaptureUnpublishedStageStartMark {
			s.state.domainCaptureHasUnpublishedStage = true
			s.state.domainCaptureUnpublishedStageStartMark = mark
		}
		s.state.domainCaptureUnpublishedStageEpoch = s.captureEpoch
	}
	return nil
}

func (s *DomainChangeStage) EndTxNum() uint64 {
	if s == nil {
		return 0
	}
	return s.tx.EndTxNum
}

// StateDomainChangePublisher is the stage boundary between execution journal
// capture and physical hot-history/index publication.
type StateDomainChangePublisher interface {
	PublishStateDomainChanges(changes []*rawdb.StateDomainChange) error
}

// StateDomainChangeBlockPublisher is the canonical block-final fast path.
// DomainChangeStage falls back to StateDomainChangePublisher for custom test or
// repair publishers that intentionally retain the positive-sequence row form.
type StateDomainChangeBlockPublisher interface {
	PublishStateDomainChangeBlock(changes []*rawdb.StateDomainChange) error
}

// StateDomainChangePublicationConfig registers the hot-history publication
// steps for one temporal history domain. The default config writes rawdb
// tx-ranges, rows, and posting indexes; future configs can add or replace
// accessors without changing execution journal capture.
type StateDomainChangePublicationConfig struct {
	Name              string
	WriteTxRange      func(ethdb.KeyValueWriter, uint64, tcommon.Hash, uint64, uint64) error
	WriteRow          func(ethdb.KeyValueWriter, *rawdb.StateDomainChange) error
	WriteBlock        func(ethdb.KeyValueWriter, []*rawdb.StateDomainChange) error
	WritePostingIndex func(ethdb.KeyValueWriter, *rawdb.StateDomainChange) error
	// SkipPostingIndex is a bulk-sync policy, not a history-disable switch.
	// Authoritative rows are still written and a hash-bound derived stage later
	// rebuilds their posting frames in sorted order.
	SkipPostingIndex bool
	// SinglePassCommit marks a single-pass canonical block execution stage
	// that will never mid-block Copy/CopyBlockExecutionBase or restart via
	// BeginDomainChangeStageFromMark before Commit/resetJournal. It skips
	// per-tx checkpoint delta cloning and block-final packed-row deep cloning
	// while enforcing fail-closed guards against unexpected copy or restart.
	SinglePassCommit bool
}

func DefaultStateDomainChangePublicationConfig() StateDomainChangePublicationConfig {
	cfg, ok := snapshots.DefaultDomainRegistry().Dataset(snapshots.SegmentDatasetStateDomainChange)
	if !ok {
		return StateDomainChangePublicationConfig{}
	}
	return StateDomainChangePublicationConfigFromDomain(cfg)
}

func StateDomainChangePublicationConfigFromDomain(cfg snapshots.DomainCfg) StateDomainChangePublicationConfig {
	return StateDomainChangePublicationConfig{
		Name:              cfg.Name,
		WriteTxRange:      cfg.WriteHotHistoryTxRange,
		WriteRow:          cfg.WriteHotHistoryRow,
		WriteBlock:        cfg.WriteHotHistoryBlock,
		WritePostingIndex: cfg.WriteHotHistoryIndex,
	}
}

func defaultStateDomainChangeRunner(writer ethdb.KeyValueWriter) StateDomainChangeRunner {
	return NewStateDomainChangeRunner(writer, DefaultStateDomainChangePublicationConfig())
}

type StateDomainChangeRunner struct {
	writer ethdb.KeyValueWriter
	cfg    StateDomainChangePublicationConfig
}

func NewStateDomainChangeRunner(writer ethdb.KeyValueWriter, cfg StateDomainChangePublicationConfig) StateDomainChangeRunner {
	return StateDomainChangeRunner{writer: writer, cfg: cfg}
}

func (r StateDomainChangeRunner) PublishStateTxRange(blockNum uint64, blockHash tcommon.Hash, beginTxNum, endTxNum uint64) error {
	if r.writer == nil {
		return fmt.Errorf("state domain change stage: nil publisher")
	}
	if r.cfg.Name == "" {
		return fmt.Errorf("state domain change stage: unnamed publication config")
	}
	if r.cfg.WriteTxRange == nil {
		return fmt.Errorf("state domain change stage: incomplete publication config %q", r.cfg.Name)
	}
	return r.cfg.WriteTxRange(r.writer, blockNum, blockHash, beginTxNum, endTxNum)
}

func (r StateDomainChangeRunner) publishChanges(changes []*rawdb.StateDomainChange) (bool, error) {
	if len(changes) == 0 {
		return false, nil
	}
	if r.writer == nil {
		return false, fmt.Errorf("state domain change stage: nil publisher")
	}
	if r.cfg.Name == "" {
		return false, fmt.Errorf("state domain change stage: unnamed publication config")
	}
	if r.cfg.WriteRow == nil || (!r.cfg.SkipPostingIndex && r.cfg.WritePostingIndex == nil) {
		return false, fmt.Errorf("state domain change stage: incomplete publication config %q", r.cfg.Name)
	}
	for _, change := range changes {
		if err := r.cfg.WriteRow(r.writer, change); err != nil {
			return true, err
		}
		if !r.cfg.SkipPostingIndex {
			if err := r.cfg.WritePostingIndex(r.writer, change); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

func (r StateDomainChangeRunner) publishBlock(changes []*rawdb.StateDomainChange) (bool, error) {
	if len(changes) == 0 {
		return false, nil
	}
	if r.writer == nil {
		return false, fmt.Errorf("state domain change stage: nil publisher")
	}
	if r.cfg.Name == "" {
		return false, fmt.Errorf("state domain change stage: unnamed publication config")
	}
	if r.cfg.WriteBlock == nil {
		return r.publishChanges(changes)
	}
	if !r.cfg.SkipPostingIndex && r.cfg.WritePostingIndex == nil {
		return false, fmt.Errorf("state domain change stage: incomplete publication config %q", r.cfg.Name)
	}
	if err := r.cfg.WriteBlock(r.writer, changes); err != nil {
		return true, err
	}
	if r.cfg.SkipPostingIndex {
		return true, nil
	}
	for _, change := range changes {
		if err := r.cfg.WritePostingIndex(r.writer, change); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (r StateDomainChangeRunner) PublishStateDomainChanges(changes []*rawdb.StateDomainChange) error {
	_, err := r.publishChanges(changes)
	return err
}

func (r StateDomainChangeRunner) PublishStateDomainChangeBlock(changes []*rawdb.StateDomainChange) error {
	_, err := r.publishBlock(changes)
	return err
}

// noopHistoryKVWriter is a non-zero-sized per-block no-op KeyValueWriter used
// when ArchiveJournal owns state history persistence so StateDB captures exact
// in-memory StateDomainChange deltas (via DomainChangeStage.CollectFinal)
// without writing state-tx-range-v1-* or state-changeset-v2-* rows into
// blockbuffer shards or Pebble. Having a non-zero field guarantees distinct
// heap pointer identities across blocks under compareKVWriters.
type noopHistoryKVWriter struct {
	blockNum uint64
}

func (*noopHistoryKVWriter) Put([]byte, []byte) error { return nil }
func (*noopHistoryKVWriter) Delete([]byte) error      { return nil }

// NewArchiveJournalCaptureWriter returns a unique per-block no-op writer for
// DomainChangeStage when ArchiveJournal owns durable history persistence.
func NewArchiveJournalCaptureWriter(blockNum uint64) ethdb.KeyValueWriter {
	return &noopHistoryKVWriter{blockNum: blockNum}
}
