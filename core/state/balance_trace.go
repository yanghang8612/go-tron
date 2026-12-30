package state

import (
	"bytes"

	tcommon "github.com/tronprotocol/go-tron/common"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

const balanceTraceSuccessStatus = "SUCCESS"

type balanceTraceDelta struct {
	addr    tcommon.Address
	amount  int64
	deleted bool
}

// Events remain append-only until commit. Snapshot headers can therefore
// restore a pending repository even after its commit was reverted.
type balanceRepository struct {
	pending  []balanceTraceDelta
	depth    int
	implicit bool
}
type balanceTraceRecorder struct {
	balanceRepository
	blockNum  int64
	blockHash []byte
	timestamp int64

	currentTx *contractpb.TransactionBalanceTrace
	txs       []*contractpb.TransactionBalanceTrace

	touched    map[tcommon.Address]struct{}
	touchOrder []tcommon.Address
}

type balanceTraceSnapshot struct {
	balanceRepository
	recorder *balanceTraceRecorder

	txCount         int
	currentTx       *contractpb.TransactionBalanceTrace
	currentTxOps    int
	currentTxStatus string
	touchCount      int
}

func newBalanceTraceRecorder(blockNum int64, blockHash []byte, timestamp int64) *balanceTraceRecorder {
	return &balanceTraceRecorder{
		blockNum:  blockNum,
		blockHash: append([]byte(nil), blockHash...),
		timestamp: timestamp,
		touched:   make(map[tcommon.Address]struct{}),
	}
}

func (r *balanceTraceRecorder) snapshot() balanceTraceSnapshot {
	snap := balanceTraceSnapshot{
		recorder:          r,
		balanceRepository: r.balanceRepository,
		txCount:           len(r.txs),
		currentTx:         r.currentTx,
		touchCount:        len(r.touchOrder),
	}
	if r.currentTx != nil {
		snap.currentTxOps = len(r.currentTx.Operation)
		snap.currentTxStatus = r.currentTx.Status
	}
	return snap
}

func (r *balanceTraceRecorder) revert(snap balanceTraceSnapshot) {
	if r == nil || snap.recorder != r {
		return
	}
	if snap.txCount < len(r.txs) {
		for i := snap.txCount; i < len(r.txs); i++ {
			r.txs[i] = nil
		}
		r.txs = r.txs[:snap.txCount]
	}
	r.balanceRepository = snap.balanceRepository
	r.currentTx = snap.currentTx
	if r.currentTx != nil {
		if snap.currentTxOps < len(r.currentTx.Operation) {
			for i := snap.currentTxOps; i < len(r.currentTx.Operation); i++ {
				r.currentTx.Operation[i] = nil
			}
			r.currentTx.Operation = r.currentTx.Operation[:snap.currentTxOps]
		}
		r.currentTx.Status = snap.currentTxStatus
	}
	if snap.touchCount < len(r.touchOrder) {
		for _, addr := range r.touchOrder[snap.touchCount:] {
			delete(r.touched, addr)
		}
		r.touchOrder = r.touchOrder[:snap.touchCount]
	}
}

func (r *balanceTraceRecorder) beginTransaction(txID []byte, txType string) {
	if r == nil {
		return
	}
	r.balanceRepository = balanceRepository{implicit: txType == "TriggerSmartContract" || txType == "CreateSmartContract"}
	r.currentTx = &contractpb.TransactionBalanceTrace{
		TransactionIdentifier: append([]byte(nil), txID...),
		Type:                  txType,
	}
}

func (r *balanceTraceRecorder) endTransaction(status string) {
	if r == nil || r.currentTx == nil {
		return
	}
	r.flushRepository(true)
	r.balanceRepository = balanceRepository{}
	if status == "" || status == "DEFAULT" {
		status = balanceTraceSuccessStatus
	}
	r.currentTx.Status = status
	if len(r.currentTx.Operation) > 0 {
		r.txs = append(r.txs, r.currentTx)
	}
	r.currentTx = nil
}

// BeginBalanceTraceRepositoryScope isolates TVM changes from fees and other
// AccountStore puts outside RepositoryImpl.commit.
func (s *StateDB) BeginBalanceTraceRepositoryScope() {
	r := s.balanceTrace
	if r == nil {
		return
	}
	if r.implicit {
		r.flushRepository(false)
		r.implicit = false
	}
	r.depth++
}

func (s *StateDB) CommitBalanceTraceRepositoryScope() {
	r := s.balanceTrace
	if r == nil || r.depth == 0 {
		return
	}
	r.depth--
	if r.depth == 0 {
		r.flushRepository(true)
	}
}

func (r *balanceTraceRecorder) flushRepository(coalesce bool) {
	if len(r.pending) == 0 {
		return
	}
	events := r.pending
	r.pending = nil
	if coalesce {
		first := make(map[tcommon.Address]int, len(events))
		net := make([]balanceTraceDelta, 0, len(events))
		for _, e := range events {
			if !e.deleted {
				if idx, ok := first[e.addr]; ok {
					net[idx].amount += e.amount
					continue
				}
				first[e.addr] = len(net)
			}
			net = append(net, e)
		}
		events = net
	}
	for _, e := range events {
		if e.deleted || e.amount != 0 {
			r.emit(e.addr, e.amount)
		}
	}
}

func (r *balanceTraceRecorder) record(addr tcommon.Address, amount int64, deleted bool) {
	if r == nil || (!deleted && amount == 0) {
		return
	}
	if r.implicit || r.depth > 0 {
		r.pending = append(r.pending, balanceTraceDelta{addr, amount, deleted})
		return
	}
	r.emit(addr, amount)
}

func (r *balanceTraceRecorder) emit(addr tcommon.Address, amount int64) {
	r.touch(addr)
	if r.currentTx == nil {
		return
	}
	r.currentTx.Operation = append(r.currentTx.Operation, &contractpb.TransactionBalanceTrace_Operation{
		OperationIdentifier: int64(len(r.currentTx.Operation)),
		Address:             addr.Bytes(),
		Amount:              amount,
	})
}

func (r *balanceTraceRecorder) touch(addr tcommon.Address) {
	if r == nil {
		return
	}
	if _, ok := r.touched[addr]; ok {
		return
	}
	r.touched[addr] = struct{}{}
	r.touchOrder = append(r.touchOrder, addr)
}

func (r *balanceTraceRecorder) blockTrace() *contractpb.BlockBalanceTrace {
	if r == nil {
		return nil
	}
	txs := make([]*contractpb.TransactionBalanceTrace, len(r.txs))
	copy(txs, r.txs)
	return &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Hash:   append([]byte(nil), r.blockHash...),
			Number: r.blockNum,
		},
		Timestamp:               r.timestamp,
		TransactionBalanceTrace: txs,
	}
}

// BeginBalanceTrace starts java-tron-compatible balance history capture for a
// canonical block. Calls outside history-enabled block replay should leave this
// disabled to keep the hot path at zero overhead.
func (s *StateDB) BeginBalanceTrace(blockNum int64, blockHash []byte, timestamp int64) {
	s.balanceTrace = newBalanceTraceRecorder(blockNum, blockHash, timestamp)
}

// BalanceTraceActive reports whether this StateDB currently owns a block-level
// balance-trace recorder. It lets nested, rollback-only execution install a
// temporary recorder without replacing a canonical recorder that already
// contains earlier transactions from the block.
func (s *StateDB) BalanceTraceActive() bool {
	return s != nil && s.balanceTrace != nil
}

// ClearBalanceTrace discards any in-progress balance trace capture.
func (s *StateDB) ClearBalanceTrace() {
	s.balanceTrace = nil
	for i := range s.balanceTraceSnapshots {
		s.balanceTraceSnapshots[i] = balanceTraceSnapshot{}
	}
}

// BeginBalanceTraceTransaction starts per-transaction operation capture. Balance
// changes made while no transaction is active still update AccountTrace state,
// but do not appear in BlockBalanceTrace.transaction_balance_trace.
func (s *StateDB) BeginBalanceTraceTransaction(txID []byte, txType string) {
	if s.balanceTrace != nil {
		s.balanceTrace.beginTransaction(txID, txType)
	}
}

// EndBalanceTraceTransaction finalizes the current transaction trace, appending
// it to the block trace only if it contains at least one balance operation.
func (s *StateDB) EndBalanceTraceTransaction(status string) {
	if s.balanceTrace != nil {
		s.balanceTrace.endTransaction(status)
	}
}

// CopyLastBalanceTraceTransaction returns an owned copy only when the most
// recently completed trace belongs to txID. Transactions without balance
// operations are deliberately absent from java-tron's block trace; checking
// the identifier prevents such a transaction from inheriting its predecessor.
func (s *StateDB) CopyLastBalanceTraceTransaction(txID []byte) *contractpb.TransactionBalanceTrace {
	if s == nil || s.balanceTrace == nil || len(s.balanceTrace.txs) == 0 {
		return nil
	}
	last := s.balanceTrace.txs[len(s.balanceTrace.txs)-1]
	if last == nil || !bytes.Equal(last.TransactionIdentifier, txID) {
		return nil
	}
	return proto.Clone(last).(*contractpb.TransactionBalanceTrace)
}

// AppendBalanceTraceTransaction publishes an already validated worker trace in
// canonical order. The clone transfers independent ownership to the block
// recorder; nil represents the java-compatible absence of a trace for a
// transaction with no balance operations.
func (s *StateDB) AppendBalanceTraceTransaction(trace *contractpb.TransactionBalanceTrace) {
	if s == nil || s.balanceTrace == nil || trace == nil {
		return
	}
	owned := proto.Clone(trace).(*contractpb.TransactionBalanceTrace)
	s.balanceTrace.txs = append(s.balanceTrace.txs, owned)
	for _, operation := range owned.Operation {
		if operation == nil || len(operation.Address) != tcommon.AddressLength {
			continue
		}
		s.balanceTrace.touch(tcommon.BytesToAddress(operation.Address))
	}
}

// FinishBalanceTrace returns the per-block operation trace plus final balances
// for every account touched during the block, then disables capture.
func (s *StateDB) FinishBalanceTrace() (*contractpb.BlockBalanceTrace, map[tcommon.Address]int64) {
	if s.balanceTrace == nil {
		return nil, nil
	}
	rec := s.balanceTrace
	trace := rec.blockTrace()
	balances := make(map[tcommon.Address]int64, len(rec.touchOrder))
	for _, addr := range rec.touchOrder {
		if s.AccountExists(addr) {
			balances[addr] = s.GetBalance(addr)
		} else {
			balances[addr] = 0
		}
	}
	s.ClearBalanceTrace()
	return trace, balances
}

func (s *StateDB) recordBalanceTraceChange(addr tcommon.Address, amount int64) {
	if s.balanceTrace != nil {
		s.balanceTrace.record(addr, amount, false)
	}
}
