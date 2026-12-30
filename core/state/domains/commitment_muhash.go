package domains

import (
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/common/muhash3072"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

const (
	muhashParallelDeltaThreshold = 64
	muhashParallelMaxWorkers     = 4
	muhashElemBufMaxCap          = 64 << 10
)

var (
	muhashChunkAccPool = sync.Pool{
		New: func() any { return muhash3072.NewAccumulator() },
	}
	muhashElemBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 512)
			return &b
		},
	}
)

func acquireMuHashElemBuf() *[]byte {
	bp := muhashElemBufPool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

func releaseMuHashElemBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > muhashElemBufMaxCap {
		return
	}
	*bp = (*bp)[:0]
	muhashElemBufPool.Put(bp)
}

func foldMuHashDeltaSlice(acc *muhash3072.Accumulator, deltas []rawdb.StateCommitmentDelta) error {
	bp := acquireMuHashElemBuf()
	defer releaseMuHashElemBuf(bp)
	element := *bp
	for _, d := range deltas {
		if d.BeforeExists {
			next, e := rawdb.AppendStateCommitmentElement(element[:0], d.Key, d.Before)
			if e != nil {
				if next != nil {
					*bp = next
				} else {
					*bp = element
				}
				return e
			}
			element = next
			if e = acc.Remove(element); e != nil {
				*bp = element
				return e
			}
		}
		if d.AfterExists {
			next, e := rawdb.AppendStateCommitmentElement(element[:0], d.Key, d.After)
			if e != nil {
				if next != nil {
					*bp = next
				} else {
					*bp = element
				}
				return e
			}
			element = next
			if e = acc.Insert(element); e != nil {
				*bp = element
				return e
			}
		}
	}
	*bp = element
	return nil
}

func foldMuHashDeltas(acc *muhash3072.Accumulator, deltas []rawdb.StateCommitmentDelta) error {
	maxProcs := runtime.GOMAXPROCS(0)
	workers := min(muhashParallelMaxWorkers, len(deltas)/32, maxProcs)
	if len(deltas) < muhashParallelDeltaThreshold || workers <= 1 {
		return foldMuHashDeltaSlice(acc, deltas)
	}
	var (
		partials [muhashParallelMaxWorkers]*muhash3072.Accumulator
		errs     [muhashParallelMaxWorkers]error
		wg       sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		pa := muhashChunkAccPool.Get().(*muhash3072.Accumulator)
		pa.ResetIdentity()
		partials[w] = pa
	}
	defer func() {
		// Always join spawned workers before resetting or returning accumulators
		// to the pool, even if inline worker 0 panics while unwinding.
		wg.Wait()
		for w := 0; w < workers; w++ {
			if partials[w] != nil {
				partials[w].ResetIdentity()
				muhashChunkAccPool.Put(partials[w])
			}
		}
	}()
	// Fold chunks concurrently; worker 0 runs inline on the caller goroutine.
	for w := 1; w < workers; w++ {
		start := w * len(deltas) / workers
		end := (w + 1) * len(deltas) / workers
		wg.Add(1)
		go func(idx, s, e int) {
			defer wg.Done()
			errs[idx] = foldMuHashDeltaSlice(partials[idx], deltas[s:e])
		}(w, start, end)
	}
	errs[0] = foldMuHashDeltaSlice(partials[0], deltas[:len(deltas)/workers])
	wg.Wait()
	for w := 0; w < workers; w++ {
		if errs[w] != nil {
			return errs[w]
		}
	}
	for w := 0; w < workers; w++ {
		if err := acc.Combine(partials[w]); err != nil {
			return err
		}
	}
	return nil
}

// mutationBatchWriter is the structural fast path exposed by blockbuffer.Buffer
// and blockbuffer.LayerView to publish a block's materialized deltas in one
// arena-packed, shard-grouped batch instead of per-key Put/Delete allocations.
type mutationBatchWriter interface {
	ApplyMutationBatch(count, totalKeyBytes, totalValBytes int, next func(i int) (key, value []byte, isDelete bool)) error
}

func materializeMuHashDeltas(db ethdb.KeyValueWriter, deltas []rawdb.StateCommitmentDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	if bw, ok := db.(mutationBatchWriter); ok {
		totalKeyBytes := 0
		totalValBytes := 0
		for i := range deltas {
			totalKeyBytes += len(deltas[i].Key)
			if deltas[i].AfterExists {
				totalValBytes += len(deltas[i].After)
			}
		}
		return bw.ApplyMutationBatch(len(deltas), totalKeyBytes, totalValBytes, func(i int) ([]byte, []byte, bool) {
			d := &deltas[i]
			if d.AfterExists {
				return d.Key, d.After, false
			}
			return d.Key, nil, true
		})
	}
	for _, d := range deltas {
		var err error
		if d.AfterExists {
			err = db.Put(d.Key, d.After)
		} else {
			err = db.Delete(d.Key)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// CommitmentIdentity binds a canonical source cut; zero Hash is reserved for
// explicitly initialized standalone state/genesis construction, never startup.
type CommitmentIdentity struct {
	BlockNum              uint64
	BlockHash, ParentHash common.Hash
	TxNum                 uint64
}

func ApplyMuHashCommitment(db CommitmentDB, updates []rawdb.StateCommitmentUpdate, id CommitmentIdentity) (common.Hash, error) {
	// applyMuHashDeltas consumes deltas synchronously and never retains slices
	// past return (db.Put copies per ethdb.KeyValueWriter contract), so borrow
	// directly from pooled updates scratch instead of allocating per block.
	var root common.Hash
	if err := rawdb.WithBorrowedStateCommitmentDeltasFromUpdates(updates, func(deltas []rawdb.StateCommitmentDelta) error {
		var applyErr error
		root, applyErr = applyMuHashDeltas(db, deltas, id, common.Hash{}, true, true, false)
		return applyErr
	}); err != nil {
		return common.Hash{}, err
	}
	return root, nil
}

// ApplyMuHashCommitmentPreMaterialized folds MuHash3072 and updates HEAD and
// LatestDomainCommitmentRoot without re-writing each delta's Key/After into db.
// Callers must guarantee that the exact same updates cut has already been
// flushed into the exact same db / active blockbuffer layer.
func ApplyMuHashCommitmentPreMaterialized(db CommitmentDB, updates []rawdb.StateCommitmentUpdate, id CommitmentIdentity) (common.Hash, error) {
	var root common.Hash
	if err := rawdb.WithBorrowedStateCommitmentDeltasFromUpdates(updates, func(deltas []rawdb.StateCommitmentDelta) error {
		var applyErr error
		root, applyErr = applyMuHashDeltas(db, deltas, id, common.Hash{}, true, false, false)
		return applyErr
	}); err != nil {
		return common.Hash{}, err
	}
	return root, nil
}

func ApplyMuHashDeltas(db CommitmentDB, deltas []rawdb.StateCommitmentDelta, id CommitmentIdentity, expected common.Hash) (common.Hash, error) {
	return applyMuHashDeltas(db, deltas, id, expected, false, true, false)
}

// ownedCanonical is only true for the private Updates path whose conversion
// already validated and coalesced deltas (borrowing directly from updates).
// Public Deltas callers retain HEAD/root-before-coalesce error order and
// defensive ownership validation.
func applyMuHashDeltas(db CommitmentDB, deltas []rawdb.StateCommitmentDelta, id CommitmentIdentity, expected common.Hash, ownedCanonical, materialize, isUnwind bool) (common.Hash, error) {
	if !isUnwind {
		if sess := lookupMuHashBatchSession(db); sess != nil {
			return sess.recordStep(db, deltas, id, expected, ownedCanonical, materialize)
		}
	}
	head, present, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return common.Hash{}, err
	}
	if !present {
		return common.Hash{}, rawdb.ErrStateCommitmentHead
	}
	currentRoot, hasRoot, err := rawdb.ReadLatestDomainCommitmentRoot(db)
	if err != nil {
		return common.Hash{}, err
	}
	if !hasRoot || currentRoot != head.Root {
		return common.Hash{}, errors.New("commitment HEAD/latest root mismatch")
	}
	if !ownedCanonical {
		deltas, err = rawdb.CoalesceStateCommitmentDeltas(deltas)
		if err != nil {
			return common.Hash{}, err
		}
	}
	deltaID := rawdb.StateCommitmentDeltaID(deltas)
	bound := id.BlockHash != (common.Hash{})
	if bound && head.BlockHash == id.BlockHash && head.BlockNum == id.BlockNum {
		if head.ParentHash != id.ParentHash || head.TxNum != id.TxNum || (head.DeltaID != (common.Hash{}) && head.DeltaID != deltaID) || (expected != (common.Hash{}) && head.Root != expected) {
			return common.Hash{}, errors.New("commitment current identity retry conflicts with parent/delta")
		}
		return head.Root, nil
	}
	if !bound && head.BlockHash != (common.Hash{}) {
		return common.Hash{}, errors.New("unbound mutation cannot update canonical commitment HEAD")
	}
	if bound && expected == (common.Hash{}) {
		if id.ParentHash != head.BlockHash || id.BlockNum != head.BlockNum+1 {
			return common.Hash{}, fmt.Errorf("commitment parent cut mismatch: head=%d/%x requested=%d/%x parent=%x", head.BlockNum, head.BlockHash, id.BlockNum, id.BlockHash, id.ParentHash)
		}
	}
	acc, err := muhash3072.FromState(head.State)
	if err != nil {
		return common.Hash{}, err
	}
	if err := foldMuHashDeltas(acc, deltas); err != nil {
		return common.Hash{}, err
	}
	final, err := acc.Finalize()
	if err != nil {
		return common.Hash{}, err
	}
	root := common.Hash(final.Digest)
	if expected != (common.Hash{}) && root != expected {
		return common.Hash{}, fmt.Errorf("MuHash inverse transition root mismatch: got%x want%x", root, expected)
	}
	// Materialize the captured source cut into the SAME bound layer unless the
	// caller already flushed the exact same latest-domain updates into db.
	var writer ethdb.KeyValueWriter = db
	var batch ethdb.Batch
	if store, ok := db.(ethdb.KeyValueStore); ok && materialize {
		// A bare store has no enclosing block layer. Publish source rows, HEAD
		// and its root mirror as one indivisible write.
		batch = store.NewBatch()
		defer batch.Close()
		writer = batch
	}
	if materialize {
		if err = materializeMuHashDeltas(writer, deltas); err != nil {
			return common.Hash{}, err
		}
	}
	next := head
	next.State = final.State
	next.Root = root
	if isUnwind {
		next.DeltaID = common.Hash{}
	} else {
		next.DeltaID = deltaID
	}
	next.BlockNum = id.BlockNum
	next.TxNum = id.TxNum
	if bound {
		next.BlockNum = id.BlockNum
		next.BlockHash = id.BlockHash
		next.ParentHash = id.ParentHash
		next.TxNum = id.TxNum
	}
	if err = rawdb.WriteStateCommitmentHead(writer, next); err != nil {
		return common.Hash{}, err
	}
	if err = rawdb.WriteLatestDomainCommitmentRoot(writer, root); err != nil {
		return common.Hash{}, err
	}
	if batch != nil {
		if err := batch.Write(); err != nil {
			return common.Hash{}, err
		}
	}
	return root, nil
}

// UnwindMuHashCommitment requires an explicit current source identity and a
// historical target digest. The caller owns a disposable atomic writer.
func UnwindMuHashCommitment(db CommitmentDB, from CommitmentIdentity, target CommitmentIdentity, expected common.Hash) (common.Hash, error) {
	if expected == (common.Hash{}) || target.BlockHash == (common.Hash{}) || target.BlockNum >= from.BlockNum {
		return common.Hash{}, errors.New("invalid inverse commitment target")
	}
	head, present, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return common.Hash{}, err
	}
	if !present || head.BlockHash != from.BlockHash || head.BlockNum != from.BlockNum || head.TxNum != from.TxNum {
		return common.Hash{}, errors.New("inverse commitment current cut mismatch")
	}
	if from.ParentHash != (common.Hash{}) && head.ParentHash != from.ParentHash {
		return common.Hash{}, errors.New("inverse commitment current parent mismatch")
	}
	if target.BlockNum+1 == from.BlockNum && head.ParentHash != (common.Hash{}) && target.BlockHash != head.ParentHash {
		return common.Hash{}, errors.New("inverse commitment single-block parent mismatch")
	}
	updates, err := rawdb.CollectStateUnwind(db, from.BlockNum, target.BlockNum)
	if err != nil {
		return common.Hash{}, err
	}
	deltas, err := rawdb.StateCommitmentDeltasFromUpdates(updates)
	if err != nil {
		return common.Hash{}, err
	}
	return applyMuHashDeltas(db, deltas, target, expected, false, true, true)
}

// MuHashVerificationResult summarizes a read-only full-state MuHash3072
// verification pass against the persisted commitment HEAD and latest root.
type MuHashVerificationResult struct {
	HeadPresent      bool        `json:"headPresent"`
	HeadBlockNum     uint64      `json:"headBlockNum"`
	HeadBlockHash    common.Hash `json:"headBlockHash"`
	HeadTxNum        uint64      `json:"headTxNum"`
	StoredHeadRoot   common.Hash `json:"storedHeadRoot"`
	LatestPresent    bool        `json:"latestRootPresent"`
	StoredLatestRoot common.Hash `json:"storedLatestRoot"`
	ComputedRoot     common.Hash `json:"computedRoot"`
	RowsScanned      uint64      `json:"rowsScanned"`
	Match            bool        `json:"match"`
}

// VerifyMuHashCommitment scans every live latest-domain commitment source row
// read-only, recomputes the MuHash3072 digest from scratch, and compares it
// against the persisted StateCommitmentHead and LatestDomainCommitmentRoot
// without mutating the database.
func VerifyMuHashCommitment(db CommitmentReader) (MuHashVerificationResult, error) {
	var res MuHashVerificationResult
	head, headPresent, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return res, fmt.Errorf("read MuHash commitment HEAD: %w", err)
	}
	res.HeadPresent = headPresent
	if headPresent {
		res.HeadBlockNum = head.BlockNum
		res.HeadBlockHash = head.BlockHash
		res.HeadTxNum = head.TxNum
		res.StoredHeadRoot = head.Root
	}
	latestRoot, latestPresent, err := rawdb.ReadLatestDomainCommitmentRoot(db)
	if err != nil {
		return res, fmt.Errorf("read latest domain commitment root: %w", err)
	}
	res.LatestPresent = latestPresent
	if latestPresent {
		res.StoredLatestRoot = latestRoot
	}

	acc := muhash3072.NewAccumulator()
	var element []byte
	if err := rawdb.IterateLatestDomainCommitmentSources(db, func(k, v []byte) (bool, error) {
		var encErr error
		element, encErr = rawdb.AppendStateCommitmentElement(element[:0], k, v)
		if encErr != nil {
			return false, encErr
		}
		if err := acc.Insert(element); err != nil {
			return false, err
		}
		res.RowsScanned++
		return true, nil
	}); err != nil {
		return res, fmt.Errorf("scan latest domain commitment sources: %w", err)
	}
	final, err := acc.Finalize()
	if err != nil {
		return res, fmt.Errorf("finalize MuHash accumulator: %w", err)
	}
	res.ComputedRoot = common.Hash(final.Digest)
	res.Match = res.HeadPresent && res.LatestPresent &&
		res.StoredHeadRoot == res.ComputedRoot &&
		res.StoredLatestRoot == res.ComputedRoot
	return res, nil
}

// RebuildMuHashCommitment is an explicit offline operation, never a startup or
// failed-update fallback. Every physical row (including old KV generations) is
// authenticated; malformed source keys fail closed.
func RebuildMuHashCommitment(db CommitmentDB) (common.Hash, error) {
	if rebuildSpyHook != nil {
		rebuildSpyHook()
	}
	acc := muhash3072.NewAccumulator()
	if err := rawdb.IterateLatestDomainCommitmentSources(db, func(k, v []byte) (bool, error) {
		element, err := rawdb.EncodeStateCommitmentElement(k, v)
		if err != nil {
			return false, err
		}
		return true, acc.Insert(element)
	}); err != nil {
		return common.Hash{}, err
	}
	final, err := acc.Finalize()
	if err != nil {
		return common.Hash{}, err
	}
	head, present, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return common.Hash{}, err
	}
	if !present {
		head = rawdb.NewStateCommitmentHead()
	}
	head.State = final.State
	head.Root = common.Hash(final.Digest)
	if err = rawdb.WriteStateCommitmentHead(db, head); err != nil {
		return common.Hash{}, err
	}
	if err = rawdb.WriteLatestDomainCommitmentRoot(db, head.Root); err != nil {
		return common.Hash{}, err
	}
	return head.Root, nil
}

var rebuildSpyHook func()

// SetRebuildSpyHook instruments explicit offline rebuilds in tests.
func SetRebuildSpyHook(fn func()) { rebuildSpyHook = fn }

var (
	activeMuHashBatchCount    atomic.Int32
	muhashBatchMu             sync.RWMutex
	muhashBatchByTarget       map[CommitmentDB]*MuHashBatchSession
	muhashBatchFinalizeCalls  atomic.Uint64
	muhashBatchFinalizeBlocks atomic.Uint64
)

// MuHashBatchFinalizeStats returns cumulative multi-block (>=2) Montgomery
// batch finalization invocations and blocks finalized across the process.
func MuHashBatchFinalizeStats() (batches, blocks uint64) {
	return muhashBatchFinalizeCalls.Load(), muhashBatchFinalizeBlocks.Load()
}

type muhashBatchEntry struct {
	db        CommitmentDB
	id        CommitmentIdentity
	deltaID   common.Hash
	retryNoOp bool
	retryRoot common.Hash
}

// MuHashBatchSession batches consecutive canonical block commitment folds
// against per-block CommitmentDB targets (such as async-commit LayerViews),
// folding all block deltas into one running MuHash3072 accumulator without
// intermediate FromState reloads or modular inversions, and finalizing all
// captured block snapshots together in one Montgomery simultaneous inversion
// (muhash3072.FinalizeSnapshots).
type MuHashBatchSession struct {
	mu           sync.Mutex
	targets      []CommitmentDB
	baseHead     rawdb.StateCommitmentHead
	acc          *muhash3072.Accumulator
	entries      []muhashBatchEntry
	snaps        []muhash3072.Snapshot
	finalBuf     []muhash3072.Finalized
	unregistered bool
	finalized    bool
}

// Interface members of an otherwise comparable struct may themselves hold
// slices or maps. Check the dynamic value before using it as a registry key.
func comparableMuHashTarget(db CommitmentDB) bool {
	return db != nil && reflect.TypeOf(db).Comparable() && reflect.ValueOf(db).Comparable()
}

// BeginMuHashBatch registers targets for deferred Montgomery batch commitment
// finalization. Callers must always defer session.Close().
func BeginMuHashBatch(targets ...CommitmentDB) *MuHashBatchSession {
	s := &MuHashBatchSession{
		targets: slices.Clone(targets),
		entries: make([]muhashBatchEntry, 0, len(targets)),
		snaps:   make([]muhash3072.Snapshot, 0, len(targets)),
	}
	if len(targets) > 0 {
		muhashBatchMu.Lock()
		if muhashBatchByTarget == nil {
			muhashBatchByTarget = make(map[CommitmentDB]*MuHashBatchSession, len(targets))
		}
		registered := false
		for _, t := range targets {
			if comparableMuHashTarget(t) {
				muhashBatchByTarget[t] = s
				registered = true
			}
		}
		if registered {
			activeMuHashBatchCount.Add(1)
		} else {
			s.unregistered = true
		}
		muhashBatchMu.Unlock()
	} else {
		s.unregistered = true
	}
	return s
}

func lookupMuHashBatchSession(db CommitmentDB) *MuHashBatchSession {
	if activeMuHashBatchCount.Load() == 0 || !comparableMuHashTarget(db) {
		return nil
	}
	muhashBatchMu.RLock()
	s := muhashBatchByTarget[db]
	muhashBatchMu.RUnlock()
	return s
}

func (s *MuHashBatchSession) unregister() {
	if s == nil {
		return
	}
	muhashBatchMu.Lock()
	if !s.unregistered {
		s.unregistered = true
		for _, t := range s.targets {
			if comparableMuHashTarget(t) && muhashBatchByTarget[t] == s {
				delete(muhashBatchByTarget, t)
			}
		}
		activeMuHashBatchCount.Add(-1)
	}
	muhashBatchMu.Unlock()
}

// Close unregisters any remaining targets and releases the running accumulator.
func (s *MuHashBatchSession) Close() {
	if s == nil {
		return
	}
	s.unregister()
	s.mu.Lock()
	s.acc = nil
	s.mu.Unlock()
}

// Len returns the number of successfully folded block steps currently buffered.
func (s *MuHashBatchSession) Len() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// Truncate drops buffered steps at or after n (used when a mid-batch block fold
// fails after earlier blocks in the batch succeeded) and restores the running
// accumulator to the exact step-(n-1) snapshot so subsequent folds cannot
// observe leaked deltas from truncated steps.
func (s *MuHashBatchSession) Truncate(n int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if n < 0 {
		n = 0
	}
	if n > len(s.entries) {
		n = len(s.entries)
	}
	s.entries = s.entries[:n]
	s.snaps = s.snaps[:n]
	if n == 0 {
		s.acc = nil
	} else if s.acc != nil {
		_ = s.acc.RestoreSnapshot(s.snaps[n-1])
	}
}

func (s *MuHashBatchSession) recordStep(db CommitmentDB, deltas []rawdb.StateCommitmentDelta, id CommitmentIdentity, expected common.Hash, ownedCanonical, materialize bool) (common.Hash, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.finalized {
		return common.Hash{}, errors.New("commitment batch session already finalized")
	}
	bound := id.BlockHash != (common.Hash{})
	if len(s.entries) == 0 {
		head, present, err := rawdb.ReadStateCommitmentHead(db)
		if err != nil {
			return common.Hash{}, err
		}
		if !present {
			return common.Hash{}, rawdb.ErrStateCommitmentHead
		}
		currentRoot, hasRoot, err := rawdb.ReadLatestDomainCommitmentRoot(db)
		if err != nil {
			return common.Hash{}, err
		}
		if !hasRoot || currentRoot != head.Root {
			return common.Hash{}, errors.New("commitment HEAD/latest root mismatch")
		}
		if !ownedCanonical {
			deltas, err = rawdb.CoalesceStateCommitmentDeltas(deltas)
			if err != nil {
				return common.Hash{}, err
			}
		}
		deltaID := rawdb.StateCommitmentDeltaID(deltas)
		if !bound || expected != (common.Hash{}) {
			return common.Hash{}, errors.New("unbound or inverse mutation cannot update canonical commitment batch")
		}
		if head.BlockHash == id.BlockHash && head.BlockNum == id.BlockNum {
			if head.ParentHash != id.ParentHash || head.TxNum != id.TxNum || (head.DeltaID != (common.Hash{}) && head.DeltaID != deltaID) {
				return common.Hash{}, errors.New("commitment current identity retry conflicts with parent/delta")
			}
			acc, err := muhash3072.FromState(head.State)
			if err != nil {
				return common.Hash{}, err
			}
			snap, err := acc.Snapshot()
			if err != nil {
				return common.Hash{}, err
			}
			s.baseHead = head
			s.acc = acc
			s.snaps = append(s.snaps, snap)
			s.entries = append(s.entries, muhashBatchEntry{
				db:        db,
				id:        id,
				deltaID:   deltaID,
				retryNoOp: true,
				retryRoot: head.Root,
			})
			return head.Root, nil
		}
		if id.ParentHash != head.BlockHash || id.BlockNum != head.BlockNum+1 {
			return common.Hash{}, fmt.Errorf("commitment parent cut mismatch: head=%d/%x requested=%d/%x parent=%x", head.BlockNum, head.BlockHash, id.BlockNum, id.BlockHash, id.ParentHash)
		}
		acc, err := muhash3072.FromState(head.State)
		if err != nil {
			return common.Hash{}, err
		}
		if err := foldMuHashDeltas(acc, deltas); err != nil {
			return common.Hash{}, err
		}
		snap, err := acc.Snapshot()
		if err != nil {
			return common.Hash{}, err
		}
		if materialize {
			if err := materializeMuHashDeltas(db, deltas); err != nil {
				return common.Hash{}, err
			}
		}
		s.baseHead = head
		s.acc = acc
		s.snaps = append(s.snaps, snap)
		s.entries = append(s.entries, muhashBatchEntry{
			db:      db,
			id:      id,
			deltaID: deltaID,
		})
		return common.Hash{}, nil
	}

	var err error
	if !ownedCanonical {
		deltas, err = rawdb.CoalesceStateCommitmentDeltas(deltas)
		if err != nil {
			return common.Hash{}, err
		}
	}
	deltaID := rawdb.StateCommitmentDeltaID(deltas)
	if !bound || expected != (common.Hash{}) {
		return common.Hash{}, errors.New("unbound or inverse mutation cannot update canonical commitment batch")
	}
	prev := s.entries[len(s.entries)-1].id
	if id.ParentHash != prev.BlockHash || id.BlockNum != prev.BlockNum+1 {
		return common.Hash{}, fmt.Errorf("commitment parent cut mismatch: head=%d/%x requested=%d/%x parent=%x", prev.BlockNum, prev.BlockHash, id.BlockNum, id.BlockHash, id.ParentHash)
	}
	prevSnap := s.snaps[len(s.snaps)-1]
	if err := foldMuHashDeltas(s.acc, deltas); err != nil {
		_ = s.acc.RestoreSnapshot(prevSnap)
		return common.Hash{}, err
	}
	snap, err := s.acc.Snapshot()
	if err != nil {
		_ = s.acc.RestoreSnapshot(prevSnap)
		return common.Hash{}, err
	}
	if materialize {
		if err := materializeMuHashDeltas(db, deltas); err != nil {
			_ = s.acc.RestoreSnapshot(prevSnap)
			return common.Hash{}, err
		}
	}
	s.snaps = append(s.snaps, snap)
	s.entries = append(s.entries, muhashBatchEntry{
		db:      db,
		id:      id,
		deltaID: deltaID,
	})
	return common.Hash{}, nil
}

// Finalize executes one Montgomery simultaneous batch inversion across all
// captured block snapshots and writes each block's canonical StateCommitmentHead
// and LatestDomainCommitmentRoot into its target CommitmentDB.
func (s *MuHashBatchSession) Finalize() ([]common.Hash, error) {
	return s.finalize(nil)
}

// The synchronous batch API owns staged rows until this call returns.
// Explicit LayerView sessions already materialized rows in disposable layers.
func (s *MuHashBatchSession) finalize(staged [][]rawdb.StateCommitmentDelta) ([]common.Hash, error) {
	if s == nil {
		return nil, nil
	}
	s.unregister()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finalized {
		return nil, errors.New("commitment batch session already finalized")
	}
	s.finalized = true
	s.acc = nil
	if len(s.entries) == 0 {
		return nil, nil
	}

	finalized, err := muhash3072.FinalizeSnapshots(s.snaps, s.finalBuf)
	if err != nil {
		return nil, err
	}
	s.finalBuf = finalized
	if len(s.entries) >= 2 {
		muhashBatchFinalizeCalls.Add(1)
		muhashBatchFinalizeBlocks.Add(uint64(len(s.entries)))
	}

	// A shared store must publish all its rows and both commitment mirrors
	// in one batch. LayerViews instead provide their own publication boundary.
	var batches []ethdb.Batch
	var byTarget map[CommitmentDB]ethdb.Batch
	if staged != nil {
		byTarget = make(map[CommitmentDB]ethdb.Batch)
		defer func() {
			for _, b := range batches {
				b.Close()
			}
		}()
	}
	roots := make([]common.Hash, len(s.entries))
	for i, entry := range s.entries {
		if entry.retryNoOp {
			roots[i] = entry.retryRoot
			continue
		}
		root := common.Hash(finalized[i].Digest)
		next := s.baseHead
		next.State = finalized[i].State
		next.Root = root
		next.DeltaID = entry.deltaID
		next.BlockNum = entry.id.BlockNum
		next.BlockHash = entry.id.BlockHash
		next.ParentHash = entry.id.ParentHash
		next.TxNum = entry.id.TxNum
		var writer ethdb.KeyValueWriter = entry.db
		if staged != nil {
			if batcher, ok := entry.db.(ethdb.Batcher); ok {
				var batch ethdb.Batch
				comparable := comparableMuHashTarget(entry.db)
				if comparable {
					batch = byTarget[entry.db]
				}
				if batch == nil {
					batch = batcher.NewBatch()
					batches = append(batches, batch)
					if comparable {
						byTarget[entry.db] = batch
					}
				}
				writer = batch
			}
			if err := materializeMuHashDeltas(writer, staged[i]); err != nil {
				return nil, err
			}
		}
		if err := rawdb.WriteStateCommitmentHead(writer, next); err != nil {
			return nil, err
		}
		if err := rawdb.WriteLatestDomainCommitmentRoot(writer, root); err != nil {
			return nil, err
		}
		roots[i] = root
	}
	for _, batch := range batches {
		if err := batch.Write(); err != nil {
			return nil, err
		}
	}
	return roots, nil
}

// MuHashBatchStep describes one consecutive block's commitment updates for
// ApplyMuHashCommitmentBatch.
type MuHashBatchStep struct {
	DB              CommitmentDB
	Updates         []rawdb.StateCommitmentUpdate
	Identity        CommitmentIdentity
	PreMaterialized bool
}

// ApplyMuHashCommitmentBatch applies N consecutive block commitment steps and
// finalizes their MuHash3072 roots together via one Montgomery batch inversion.
func ApplyMuHashCommitmentBatch(steps []MuHashBatchStep) ([]common.Hash, error) {
	if len(steps) == 0 {
		return nil, nil
	}
	if len(steps) == 1 {
		var (
			root common.Hash
			err  error
		)
		if steps[0].PreMaterialized {
			root, err = ApplyMuHashCommitmentPreMaterialized(steps[0].DB, steps[0].Updates, steps[0].Identity)
		} else {
			root, err = ApplyMuHashCommitment(steps[0].DB, steps[0].Updates, steps[0].Identity)
		}
		if err != nil {
			return nil, err
		}
		return []common.Hash{root}, nil
	}
	// Use a private session instead of routing through the global target
	// registry. This also supports non-comparable DB implementations.
	sess := BeginMuHashBatch()
	defer sess.Close()
	staged := make([][]rawdb.StateCommitmentDelta, len(steps))
	for i, st := range steps {
		if st.DB == nil {
			return nil, errors.New("nil commitment batch target")
		}
		deltas, err := rawdb.StateCommitmentDeltasFromUpdatesBorrowed(st.Updates)
		if err != nil {
			return nil, err
		}
		if _, err := sess.recordStep(st.DB, deltas, st.Identity, common.Hash{}, true, false); err != nil {
			return nil, err
		}
		if !st.PreMaterialized {
			staged[i] = deltas
		}
	}
	return sess.finalize(staged)
}
