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
	state        *StateDB
	publisher    StateDomainChangePublisher
	tx           rawdb.StateTxRange
	pending      []*rawdb.StateDomainChange
	captureEpoch uint64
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
	if txRange.EndTxNum < txRange.BeginTxNum {
		return nil, fmt.Errorf("state domain change stage: invalid tx range for block %d: [%d,%d]", txRange.BlockNum, txRange.BeginTxNum, txRange.EndTxNum)
	}
	hasSurvivingWork := s.journal.length() > 0 || len(s.domainChangeNoJournalAccounts) > 0 || len(s.domainChangeNoJournalKVs) > 0
	if (s.domainCaptureRevertedPastAccepted || s.changeSet.revertedPastAccepted) && hasSurvivingWork {
		return nil, fmt.Errorf("state domain change stage: cannot start implicit stage after snapshot revert below accepted mark %d with surviving work; use BeginDomainChangeStageFromMark", s.domainCaptureRevertedAcceptedMark)
	}
	if s.domainCaptureReconstructPending || s.changeSet.reconstructPrefixPending {
		return nil, fmt.Errorf("state domain change stage: cannot start implicit stage while reconstructed journal prefix starting at mark %d remains un-flushed; flush existing capture or use BeginDomainChangeStageFromMark", s.domainCaptureReconstructStartMark)
	}
	s.BeginDomainChangeJournalCapture(writer, txRange.BlockNum, tcommon.Hash(txRange.BlockHash), txRange.BeginTxNum, txRange.EndTxNum)
	return &DomainChangeStage{
		state:        s,
		publisher:    NewStateDomainChangeRunner(writer, cfg),
		tx:           *txRange,
		captureEpoch: s.captureEpoch,
	}, nil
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
	if txRange.EndTxNum < txRange.BeginTxNum {
		return nil, fmt.Errorf("state domain change stage: invalid tx range for block %d: [%d,%d]", txRange.BlockNum, txRange.BeginTxNum, txRange.EndTxNum)
	}
	if err := s.BeginDomainChangeJournalCaptureFromMark(writer, txRange.BlockNum, tcommon.Hash(txRange.BlockHash), txRange.BeginTxNum, txRange.EndTxNum, startMark); err != nil {
		return nil, err
	}
	return &DomainChangeStage{
		state:        s,
		publisher:    NewStateDomainChangeRunner(writer, cfg),
		tx:           *txRange,
		captureEpoch: s.captureEpoch,
	}, nil
}

func (s *DomainChangeStage) checkActive() error {
	if s == nil || s.state == nil {
		return nil
	}
	if s.state.captureEpoch != s.captureEpoch {
		return fmt.Errorf("state domain change stage: invalidated by capture reset or commit (stage epoch %d != state epoch %d)", s.captureEpoch, s.state.captureEpoch)
	}
	if s.state.domainCaptureRevertedPastAccepted || s.state.changeSet.revertedPastAccepted {
		return fmt.Errorf("state domain change stage: invalidated by snapshot revert to journal mark %d below accepted mark %d; reconstruct stage before publishing", s.state.domainCaptureRevertedToMark, s.state.domainCaptureRevertedAcceptedMark)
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
	if len(s.pending) == 0 {
		s.state.domainCaptureHasUnpublishedStage = false
		s.state.domainCaptureUnpublishedStageStartMark = 0
		return nil
	}
	if s.publisher == nil {
		return fmt.Errorf("state domain change stage: nil publisher")
	}
	if publisher, ok := s.publisher.(StateDomainChangeBlockPublisher); ok {
		if err := publisher.PublishStateDomainChangeBlock(s.pending); err != nil {
			return err
		}
	} else if err := s.publisher.PublishStateDomainChanges(s.pending); err != nil {
		return err
	}
	s.pending = nil
	s.state.domainCaptureHasUnpublishedStage = false
	s.state.domainCaptureUnpublishedStageStartMark = 0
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
	changes := s.pending
	s.pending = nil
	s.state.domainCaptureHasUnpublishedStage = false
	s.state.domainCaptureUnpublishedStageStartMark = 0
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
	if s.state.changeSet.enabled && !s.state.changeSet.captureAtCommit && (s.state.domainCaptureReconstructPending || s.state.changeSet.reconstructPrefixPending) && mark > s.state.domainCaptureReconstructStartMark {
		return fmt.Errorf("state domain change stage: mark %d skips surviving reconstructed journal prefix starting at mark %d", mark, s.state.domainCaptureReconstructStartMark)
	}
	if s.state.changeSet.enabled && !s.state.changeSet.captureAtCommit && s.state.hasUnacceptedPreviewBefore(mark) {
		return fmt.Errorf("state domain change stage: mark %d skips unaccepted preview past journalMark %d", mark, s.state.changeSet.journalMark)
	}
	origLen := len(s.pending)
	pending, err := s.state.appendDomainChangesSince(s.pending, mark, txNum)
	if err != nil {
		s.pending = s.pending[:origLen]
		return err
	}
	s.pending = pending
	s.state.finishDomainChangeFlush()
	if len(s.pending) > 0 {
		if !s.state.domainCaptureHasUnpublishedStage || mark < s.state.domainCaptureUnpublishedStageStartMark {
			s.state.domainCaptureHasUnpublishedStage = true
			s.state.domainCaptureUnpublishedStageStartMark = mark
		}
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

func (r StateDomainChangeRunner) PublishStateDomainChanges(changes []*rawdb.StateDomainChange) error {
	if len(changes) == 0 {
		return nil
	}
	if r.writer == nil {
		return fmt.Errorf("state domain change stage: nil publisher")
	}
	if r.cfg.Name == "" {
		return fmt.Errorf("state domain change stage: unnamed publication config")
	}
	if r.cfg.WriteRow == nil || (!r.cfg.SkipPostingIndex && r.cfg.WritePostingIndex == nil) {
		return fmt.Errorf("state domain change stage: incomplete publication config %q", r.cfg.Name)
	}
	for _, change := range changes {
		if err := r.cfg.WriteRow(r.writer, change); err != nil {
			return err
		}
		if !r.cfg.SkipPostingIndex {
			if err := r.cfg.WritePostingIndex(r.writer, change); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r StateDomainChangeRunner) PublishStateDomainChangeBlock(changes []*rawdb.StateDomainChange) error {
	if len(changes) == 0 {
		return nil
	}
	if r.writer == nil {
		return fmt.Errorf("state domain change stage: nil publisher")
	}
	if r.cfg.Name == "" {
		return fmt.Errorf("state domain change stage: unnamed publication config")
	}
	if r.cfg.WriteBlock == nil {
		return r.PublishStateDomainChanges(changes)
	}
	if !r.cfg.SkipPostingIndex && r.cfg.WritePostingIndex == nil {
		return fmt.Errorf("state domain change stage: incomplete publication config %q", r.cfg.Name)
	}
	if err := r.cfg.WriteBlock(r.writer, changes); err != nil {
		return err
	}
	if r.cfg.SkipPostingIndex {
		return nil
	}
	for _, change := range changes {
		if err := r.cfg.WritePostingIndex(r.writer, change); err != nil {
			return err
		}
	}
	return nil
}
