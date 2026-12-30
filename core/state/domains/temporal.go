package domains

import (
	"context"
	"errors"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

var (
	ErrTemporalTxClosed                  = errors.New("domains: temporal transaction closed")
	ErrTemporalTxPendingReadsUnsupported = errors.New("domains: pending writes are not indexed for reads")
	ErrNilCommitmentProcessor            = errors.New("domains: nil commitment processor")
)

// AsOfReader is the history side of a temporal domain. The timestamp is named
// txNum to match Erigon's TemporalTx API; gtron still maps it to block numbers
// in the current history implementation.
type AsOfReader interface {
	GetAsOf(owner common.Address, domain kvdomains.KVDomain, key []byte, txNum uint64) ([]byte, bool, error)
}

type HeadTxNumSetter interface {
	SetHeadTxNum(txNum uint64)
}

// CommitmentProcessor is the commitment side of a temporal domain transaction.
// It mirrors the small part of Erigon SharedDomains used by execution:
// locating the current commitment position and computing a root from staged
// domain updates.
type CommitmentProcessor interface {
	SeekCommitment(ctx context.Context) (txNum, blockNum uint64, err error)
	ComputeCommitment(ctx context.Context, blockNum, txNum uint64) (common.Hash, error)
}

// CommitmentMutationRecorder lets a commitment processor collect the logical
// domain keys touched by a flush before the backing latest store is mutated.
type CommitmentMutationRecorder interface {
	RecordCommitmentMutations(ctx context.Context, mutations []Mutation) error
}

// TemporalTx is the narrow local contract that future state execution should
// depend on instead of calling rawdb latest/history/commitment accessors
// directly. It is intentionally small: latest reads and writes, historical
// reads, txNum tracking, flushing, and commitment.
type TemporalTx interface {
	LatestReader
	AsOfReader
	Writer

	SetTxNum(txNum uint64)
	TxNum() uint64
	Flush(ctx context.Context) error
	Discard()
	SeekCommitment(ctx context.Context) (txNum, blockNum uint64, err error)
	ComputeCommitment(ctx context.Context, blockNum, txNum uint64) (common.Hash, error)
	Close() error
}

type SharedDomainTxConfig struct {
	Latest     LatestReader
	Writer     Writer
	History    AsOfReader
	Commitment CommitmentProcessor
	Hooks      Hooks
	// UnindexedWrites skips the overlay's read-your-writes indexes. Commit
	// plumbing uses this when the transaction only records ordered mutations
	// before flush. Reads remain available whenever no mutations are pending.
	UnindexedWrites bool
}

// SharedDomainTx is a thin adapter shaped after Erigon's SharedDomains. It
// keeps block/transaction-local mutations in an overlay, reads through to a
// latest-state parent, delegates historical reads to a single AsOfReader, and
// routes commitment work through a single processor.
//
// StateDB commit uses this transaction for generic-KV latest writes. Account
// envelope writes and parts of the history/commitment pipeline are still being
// collapsed onto the same dependency direction.
type SharedDomainTx struct {
	txNum      uint64
	overlay    *Overlay
	writer     Writer
	history    AsOfReader
	commitment CommitmentProcessor
	flushErr   error
	closed     bool
}

var _ TemporalTx = (*SharedDomainTx)(nil)
var _ OwnedWriter = (*SharedDomainTx)(nil)
var _ EncodedOwnedWriter = (*SharedDomainTx)(nil)

func NewSharedDomainTx(cfg SharedDomainTxConfig) *SharedDomainTx {
	var overlay *Overlay
	if cfg.UnindexedWrites {
		overlay = NewOverlay(cfg.Latest, WithHooks(cfg.Hooks), withoutPendingReadIndex())
	} else {
		overlay = NewOverlay(cfg.Latest, WithHooks(cfg.Hooks))
	}
	return &SharedDomainTx{
		overlay:    overlay,
		writer:     cfg.Writer,
		history:    cfg.History,
		commitment: cfg.Commitment,
	}
}

func (tx *SharedDomainTx) SetTxNum(txNum uint64) {
	if tx == nil || tx.closed {
		return
	}
	tx.txNum = txNum
	if history, ok := tx.history.(HeadTxNumSetter); ok {
		history.SetHeadTxNum(txNum)
	}
}

func (tx *SharedDomainTx) TxNum() uint64 {
	if tx == nil {
		return 0
	}
	return tx.txNum
}

func (tx *SharedDomainTx) GetLatest(owner common.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, false, err
	}
	return tx.overlay.GetLatest(owner, domain, key)
}

func (tx *SharedDomainTx) GetAsOf(owner common.Address, domain kvdomains.KVDomain, key []byte, txNum uint64) ([]byte, bool, error) {
	if err := tx.checkOpen(); err != nil {
		return nil, false, err
	}
	if tx.history == nil {
		return nil, false, nil
	}
	return tx.history.GetAsOf(owner, domain, key, txNum)
}

func (tx *SharedDomainTx) DomainPut(owner common.Address, domain kvdomains.KVDomain, key, value []byte) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	return tx.overlay.DomainPut(owner, domain, key, value)
}

func (tx *SharedDomainTx) DomainDel(owner common.Address, domain kvdomains.KVDomain, key []byte) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	return tx.overlay.DomainDel(owner, domain, key)
}

func (tx *SharedDomainTx) DomainDelPrefix(owner common.Address, domain kvdomains.KVDomain, prefix []byte) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	return tx.overlay.DomainDelPrefix(owner, domain, prefix)
}

// DomainPutOwned permanently transfers immutable key/value storage to this
// transaction. It is intentionally outside TemporalTx so ordinary callers
// keep the defensive-copy contract of DomainPut.
func (tx *SharedDomainTx) DomainPutOwned(owner common.Address, domain kvdomains.KVDomain, key, value []byte) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	return tx.overlay.appendOwnedMutation(Mutation{
		Kind:   MutationPut,
		Owner:  owner,
		Domain: domain,
		Key:    key,
		Value:  value,
	})
}

// DomainPutEncodedOwned transfers both a semantic value and its immutable
// persisted representation. State commit uses it when both are slices of the
// same freshly built presence envelope.
func (tx *SharedDomainTx) DomainPutEncodedOwned(owner common.Address, domain kvdomains.KVDomain, key, value, encodedValue []byte) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	return tx.overlay.appendOwnedMutation(Mutation{
		Kind:         MutationPut,
		Owner:        owner,
		Domain:       domain,
		Key:          key,
		Value:        value,
		EncodedValue: encodedValue,
	})
}

// DomainDelOwned is the delete counterpart of DomainPutOwned.
func (tx *SharedDomainTx) DomainDelOwned(owner common.Address, domain kvdomains.KVDomain, key []byte) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	return tx.overlay.appendOwnedMutation(Mutation{
		Kind:   MutationDel,
		Owner:  owner,
		Domain: domain,
		Key:    key,
	})
}

// ReserveMutations pre-sizes the underlying overlay's mutation slice for at
// least n expected writes before a commit flush.
func (tx *SharedDomainTx) ReserveMutations(n int) {
	if tx == nil || tx.closed || tx.overlay == nil {
		return
	}
	tx.overlay.ReserveMutations(n)
}

func (tx *SharedDomainTx) Flush(ctx context.Context) error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	if tx.writer == nil {
		return ErrNilWriter
	}
	recorded := false
	if recorder, ok := tx.commitment.(CommitmentMutationRecorder); ok {
		// The recorder consumes mutations synchronously and copies the logical
		// keys it retains. Passing the overlay-owned view avoids cloning every
		// key/value solely to enumerate them before the same Flush call discards
		// the overlay.
		if err := recorder.RecordCommitmentMutations(ctx, tx.overlay.mutationsView()); err != nil {
			// A recorder may already have consumed a prefix. Discard cannot undo it.
			tx.flushErr = err
			return err
		}
		recorded = true
	}
	if err := tx.overlay.FlushTo(tx.writer); err != nil {
		if recorded {
			tx.flushErr = err
		}
		return err
	}
	return nil
}

func (tx *SharedDomainTx) Discard() {
	if tx == nil || tx.overlay == nil {
		return
	}
	tx.overlay.Discard()
}

func (tx *SharedDomainTx) SeekCommitment(ctx context.Context) (uint64, uint64, error) {
	if err := tx.checkOpen(); err != nil {
		return 0, 0, err
	}
	if tx.commitment == nil {
		return 0, 0, ErrNilCommitmentProcessor
	}
	return tx.commitment.SeekCommitment(ctx)
}

func (tx *SharedDomainTx) ComputeCommitment(ctx context.Context, blockNum, txNum uint64) (common.Hash, error) {
	if err := tx.checkOpen(); err != nil {
		return common.Hash{}, err
	}
	if tx.commitment == nil {
		return common.Hash{}, ErrNilCommitmentProcessor
	}
	return tx.commitment.ComputeCommitment(ctx, blockNum, txNum)
}

func (tx *SharedDomainTx) Close() error {
	if tx == nil || tx.closed {
		return nil
	}
	tx.Discard()
	tx.closed = true
	return nil
}

func (tx *SharedDomainTx) Mutations() []Mutation {
	if tx == nil || tx.overlay == nil {
		return nil
	}
	return tx.overlay.Mutations()
}

func (tx *SharedDomainTx) Metrics() Metrics {
	if tx == nil || tx.overlay == nil {
		return Metrics{}
	}
	return tx.overlay.Metrics()
}

func (tx *SharedDomainTx) checkOpen() error {
	if tx == nil || tx.closed {
		return ErrTemporalTxClosed
	}
	if tx.flushErr != nil {
		return tx.flushErr
	}
	return nil
}
