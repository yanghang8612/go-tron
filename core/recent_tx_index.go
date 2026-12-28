package core

import (
	"sync"
	"sync/atomic"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// recentTxWindowBlocks bounds how many unindexed blocks pendingTxIndex retains
// in memory if StageTxLookup has not yet caught up during bulk sync. A TRON
// transaction cannot pass ValidateTxCommon (24h max expiration, <=28,800
// blocks) + ValidateTAPOS (65,536-block recent-block ring) beyond this window.
const recentTxWindowBlocks uint64 = 65536

// pendingTxIndex tracks canonical transaction hashes for recently executed
// blocks whose durable tx-hash index rows may still be in flight (under async
// commit) or deferred (under staged bulk sync). Together with the durable hot
// and cold transaction indexes, it gives BlockChain an exact validateDup view
// matching java-tron Manager.validateDup.
type pendingTxIndex struct {
	mu            sync.RWMutex
	txBlock       map[tcommon.Hash]uint64
	byBlock       map[uint64][]tcommon.Hash
	blockOrder    []uint64
	orderHead     int
	minBlock      uint64
	maxBlock      uint64
	ordered       bool
	peakTxEntries int
	pruneGen      atomic.Uint64
}

// PruneGeneration returns a monotonically increasing counter bumped whenever
// any previously tracked block is removed, replaced, or rewound from
// pendingTxIndex (or when a direct durable tx-lookup write bypasses it).
// Parallel durable duplicate-tx prechecks capture this generation before
// reading chaindb; an unchanged generation proves every block absent from
// pendingTxIndex was already durable in chaindb before the precheck read.
func (idx *pendingTxIndex) PruneGeneration() uint64 {
	if idx == nil {
		return 0
	}
	return idx.pruneGen.Load()
}

func (idx *pendingTxIndex) BumpPruneGeneration() {
	if idx == nil {
		return
	}
	idx.pruneGen.Add(1)
}

func (idx *pendingTxIndex) AddBlock(blockNum uint64, txs []*types.Transaction) {
	if idx == nil || len(txs) == 0 {
		return
	}
	hashes := make([]tcommon.Hash, 0, len(txs))
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		h := tx.Hash()
		hashes = append(hashes, h)
		if canon := types.CanonicalJavaTransactionHash(tx); canon != (tcommon.Hash{}) && canon != h {
			hashes = append(hashes, canon)
		}
	}
	if len(hashes) == 0 {
		return
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.txBlock == nil {
		idx.txBlock = make(map[tcommon.Hash]uint64, len(hashes))
		idx.byBlock = make(map[uint64][]tcommon.Hash)
		idx.ordered = true
	}
	mutated := false
	// Replace any stale entries at blockNum before recording.
	old, replacing := idx.byBlock[blockNum]
	if replacing {
		mutated = true
		for _, h := range old {
			if prev, exists := idx.txBlock[h]; exists && prev == blockNum {
				delete(idx.txBlock, h)
			}
		}
	}
	wasEmpty := len(idx.byBlock) == 0
	idx.byBlock[blockNum] = hashes
	if !replacing {
		if wasEmpty {
			idx.ordered = true
			idx.blockOrder = append(idx.blockOrder[:0], blockNum)
			idx.orderHead = 0
			idx.minBlock = blockNum
			idx.maxBlock = blockNum
		} else if idx.ordered && blockNum > idx.maxBlock {
			idx.blockOrder = append(idx.blockOrder, blockNum)
			idx.maxBlock = blockNum
		} else {
			idx.ordered = false
			idx.blockOrder = nil
			idx.orderHead = 0
		}
	}
	for _, h := range hashes {
		if prev, exists := idx.txBlock[h]; !exists || blockNum < prev {
			idx.txBlock[h] = blockNum
		}
	}
	if n := len(idx.txBlock); n > idx.peakTxEntries {
		idx.peakTxEntries = n
	}
	if blockNum > recentTxWindowBlocks {
		if idx.pruneUpToLocked(blockNum - recentTxWindowBlocks) {
			mutated = true
		}
	}
	if mutated {
		idx.pruneGen.Add(1)
	}
}

func (idx *pendingTxIndex) HasBefore(txHash tcommon.Hash, blockNum uint64) bool {
	if idx == nil {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	prev, ok := idx.txBlock[txHash]
	return ok && prev < blockNum
}

func (idx *pendingTxIndex) HasAtOrBefore(txHash tcommon.Hash, blockNum uint64) bool {
	if idx == nil {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	prev, ok := idx.txBlock[txHash]
	return ok && prev <= blockNum
}

// Lookup returns the block number recorded for txHash while its durable
// tx-lookup row is still in flight or deferred. Callers serving RPC reads must
// still verify canonical membership against the current chain head and block
// body before returning a transaction or receipt.
func (idx *pendingTxIndex) Lookup(txHash tcommon.Hash) (uint64, bool) {
	if idx == nil {
		return 0, false
	}
	idx.mu.RLock()
	blockNum, ok := idx.txBlock[txHash]
	idx.mu.RUnlock()
	return blockNum, ok
}

func (idx *pendingTxIndex) PruneUpTo(blockNum uint64) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.pruneUpToLocked(blockNum) {
		idx.pruneGen.Add(1)
	}
}

// RemoveBlock removes only the transactions recorded for blockNum, leaving
// earlier unindexed canonical blocks intact when StageTxLookup still lags.
func (idx *pendingTxIndex) RemoveBlock(blockNum uint64) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	hashes, ok := idx.byBlock[blockNum]
	if !ok {
		return
	}
	for _, h := range hashes {
		if prev, exists := idx.txBlock[h]; exists && prev == blockNum {
			delete(idx.txBlock, h)
		}
	}
	delete(idx.byBlock, blockNum)
	if len(idx.byBlock) == 0 {
		idx.resetOrderLocked()
	} else if idx.ordered {
		if blockNum == idx.minBlock {
			idx.advanceOrderHeadLocked()
		}
		if blockNum == idx.maxBlock {
			for len(idx.blockOrder) > idx.orderHead {
				num := idx.blockOrder[len(idx.blockOrder)-1]
				if _, ok := idx.byBlock[num]; ok {
					idx.maxBlock = num
					break
				}
				idx.blockOrder = idx.blockOrder[:len(idx.blockOrder)-1]
			}
		}
	}
	idx.maybeShrinkMapsLocked()
	idx.pruneGen.Add(1)
}

const (
	pendingTxIndexResetEmptyPeakThreshold = 4096
	pendingTxIndexShrinkPeakThreshold     = 65536
)

// maybeShrinkMapsLocked releases Go map bucket arrays that grew during a
// StageTxLookup backlog burst. Go's delete() never shrinks map backing storage,
// which otherwise pins hundreds of MiB of empty buckets in live heap.
func (idx *pendingTxIndex) maybeShrinkMapsLocked() {
	if len(idx.byBlock) == 0 {
		if idx.peakTxEntries >= pendingTxIndexResetEmptyPeakThreshold {
			idx.txBlock = nil
			idx.byBlock = nil
			idx.blockOrder = nil
			idx.orderHead = 0
			idx.peakTxEntries = 0
		}
		return
	}
	if idx.peakTxEntries >= pendingTxIndexShrinkPeakThreshold && len(idx.txBlock)*4 < idx.peakTxEntries {
		shrunkTx := make(map[tcommon.Hash]uint64, len(idx.txBlock))
		for h, b := range idx.txBlock {
			shrunkTx[h] = b
		}
		shrunkByBlock := make(map[uint64][]tcommon.Hash, len(idx.byBlock))
		for b, hs := range idx.byBlock {
			shrunkByBlock[b] = hs
		}
		idx.txBlock = shrunkTx
		idx.byBlock = shrunkByBlock
		idx.peakTxEntries = len(idx.txBlock)
	}
}

func (idx *pendingTxIndex) resetOrderLocked() {
	idx.blockOrder = idx.blockOrder[:0]
	idx.orderHead = 0
	idx.minBlock = 0
	idx.maxBlock = 0
	idx.ordered = true
}

func (idx *pendingTxIndex) compactOrderLocked() {
	if idx.orderHead >= 256 && idx.orderHead*2 >= len(idx.blockOrder) {
		n := copy(idx.blockOrder, idx.blockOrder[idx.orderHead:])
		idx.blockOrder = idx.blockOrder[:n]
		idx.orderHead = 0
	}
}

func (idx *pendingTxIndex) advanceOrderHeadLocked() {
	for idx.orderHead < len(idx.blockOrder) {
		num := idx.blockOrder[idx.orderHead]
		if _, ok := idx.byBlock[num]; ok {
			idx.minBlock = num
			idx.compactOrderLocked()
			return
		}
		idx.orderHead++
	}
	idx.resetOrderLocked()
}

func (idx *pendingTxIndex) pruneUpToLocked(blockNum uint64) bool {
	if len(idx.byBlock) == 0 {
		return false
	}
	if idx.ordered {
		if blockNum < idx.minBlock {
			return false
		}
		removed := false
		for idx.orderHead < len(idx.blockOrder) {
			num := idx.blockOrder[idx.orderHead]
			if num > blockNum {
				break
			}
			idx.orderHead++
			hashes, ok := idx.byBlock[num]
			if !ok {
				continue
			}
			removed = true
			for _, h := range hashes {
				if prev, exists := idx.txBlock[h]; exists && prev == num {
					delete(idx.txBlock, h)
				}
			}
			delete(idx.byBlock, num)
		}
		if len(idx.byBlock) == 0 {
			idx.resetOrderLocked()
		} else {
			idx.advanceOrderHeadLocked()
		}
		if removed {
			idx.maybeShrinkMapsLocked()
		}
		return removed
	}
	removed := false
	for num, hashes := range idx.byBlock {
		if num > blockNum {
			continue
		}
		removed = true
		for _, h := range hashes {
			if prev, exists := idx.txBlock[h]; exists && prev == num {
				delete(idx.txBlock, h)
			}
		}
		delete(idx.byBlock, num)
	}
	if len(idx.byBlock) == 0 {
		idx.resetOrderLocked()
	}
	if removed {
		idx.maybeShrinkMapsLocked()
	}
	return removed
}

func (idx *pendingTxIndex) RewindAfter(lca uint64) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.ordered {
		for len(idx.blockOrder) > idx.orderHead {
			num := idx.blockOrder[len(idx.blockOrder)-1]
			if num <= lca {
				break
			}
			idx.blockOrder = idx.blockOrder[:len(idx.blockOrder)-1]
			if hashes, ok := idx.byBlock[num]; ok {
				for _, h := range hashes {
					if prev, exists := idx.txBlock[h]; exists && prev == num {
						delete(idx.txBlock, h)
					}
				}
				delete(idx.byBlock, num)
			}
		}
		if len(idx.byBlock) == 0 {
			idx.resetOrderLocked()
		} else {
			for len(idx.blockOrder) > idx.orderHead {
				num := idx.blockOrder[len(idx.blockOrder)-1]
				if _, ok := idx.byBlock[num]; ok {
					idx.maxBlock = num
					break
				}
				idx.blockOrder = idx.blockOrder[:len(idx.blockOrder)-1]
			}
			idx.advanceOrderHeadLocked()
		}
	} else {
		for num, hashes := range idx.byBlock {
			if num <= lca {
				continue
			}
			for _, h := range hashes {
				if prev, exists := idx.txBlock[h]; exists && prev == num {
					delete(idx.txBlock, h)
				}
			}
			delete(idx.byBlock, num)
		}
		if len(idx.byBlock) == 0 {
			idx.resetOrderLocked()
		}
	}
	idx.maybeShrinkMapsLocked()
	// Always bump pruneGen on rewind even when pendingTxIndex was already empty
	// (e.g. after non-deferred commits drained it), because the caller may have
	// deleted orphaned durable tx-index rows from chaindb that an in-flight
	// parallel precheck already observed as hits.
	idx.pruneGen.Add(1)
}

func (idx *pendingTxIndex) Reset() {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.txBlock = nil
	idx.byBlock = nil
	idx.blockOrder = nil
	idx.orderHead = 0
	idx.minBlock = 0
	idx.maxBlock = 0
	idx.ordered = true
	idx.peakTxEntries = 0
	idx.pruneGen.Add(1)
}

// recentPermUpdateWindowBlocks bounds how long an account's permission update
// stays tracked for TxPool signature re-verification (2048 blocks ≈ 102 min,
// comfortably longer than TxPool's 1h pending timeout while staying tiny during
// multi-million-block historical sync).
const recentPermUpdateWindowBlocks uint64 = 2048

// permUpdatedOwnerSet tracks owners whose permissions changed via an
// AccountPermissionUpdateContract in a recent block or reorg. Mirrors
// java-tron Manager.ownerAddressSet (Manager.java:1600-1602, 1736-1738,
// 1404-1414) so BuildBlockWithOptions forces envelope re-verification on any
// stale TxPool transactions from those owners instead of packing invalid txs.
type permUpdatedOwnerEntry struct {
	blockNum uint64
	seq      uint64
}

type permUpdatedOwnerSet struct {
	hasAny        atomic.Bool
	hasRecent     atomic.Bool
	mu            sync.RWMutex
	seq           uint64
	byOwner       map[tcommon.Address]permUpdatedOwnerEntry
	recentByOwner map[tcommon.Address]permUpdatedOwnerEntry
}

func isPermissionMutatingContract(ct corepb.Transaction_Contract_ContractType) bool {
	return ct == corepb.Transaction_Contract_AccountPermissionUpdateContract ||
		ct == corepb.Transaction_Contract_WitnessCreateContract
}

func (s *permUpdatedOwnerSet) RecordBlock(blockNum uint64, txs []*types.Transaction) {
	if s == nil {
		return
	}
	var owners []tcommon.Address
	for _, tx := range txs {
		if tx == nil || !isPermissionMutatingContract(tx.ContractType()) {
			continue
		}
		if ownerBytes, _, err := tx.ContractOwnerAddress(); err == nil && len(ownerBytes) > 0 {
			owners = append(owners, tcommon.BytesToAddress(ownerBytes))
		}
	}
	needSweep := (blockNum&0x3FF) == 0 && (s.hasAny.Load() || s.hasRecent.Load())
	if len(owners) == 0 && !needSweep {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(owners) > 0 {
		s.seq++
		if s.byOwner == nil {
			s.byOwner = make(map[tcommon.Address]permUpdatedOwnerEntry, len(owners))
		}
		if s.recentByOwner == nil {
			s.recentByOwner = make(map[tcommon.Address]permUpdatedOwnerEntry, len(owners))
		}
		entry := permUpdatedOwnerEntry{blockNum: blockNum, seq: s.seq}
		for _, owner := range owners {
			s.byOwner[owner] = entry
			s.recentByOwner[owner] = entry
		}
	}
	if needSweep && blockNum > recentPermUpdateWindowBlocks {
		cutoff := blockNum - recentPermUpdateWindowBlocks
		for owner, entry := range s.byOwner {
			if entry.blockNum < cutoff {
				delete(s.byOwner, owner)
			}
		}
		for owner, entry := range s.recentByOwner {
			if entry.blockNum < cutoff {
				delete(s.recentByOwner, owner)
			}
		}
	}
	s.hasAny.Store(len(s.byOwner) > 0)
	s.hasRecent.Store(len(s.recentByOwner) > 0)
}

func (s *permUpdatedOwnerSet) RecordDroppedBlocks(lcaNum uint64, blocks []*types.Block) {
	if s == nil || len(blocks) == 0 {
		return
	}
	for _, b := range blocks {
		if b != nil {
			s.RecordBlock(lcaNum, b.Transactions())
		}
	}
}

func (s *permUpdatedOwnerSet) CurrentToken() uint64 {
	if s == nil {
		return 1
	}
	s.mu.RLock()
	token := s.seq + 1
	s.mu.RUnlock()
	return token
}

func (s *permUpdatedOwnerSet) HasForTx(owner tcommon.Address, tx *types.Transaction) bool {
	if s == nil {
		return false
	}
	token := tx.ValidatedPermToken()
	if token > 0 {
		if !s.hasAny.Load() && !s.hasRecent.Load() {
			return false
		}
		s.mu.RLock()
		_, inActive := s.byOwner[owner]
		recent, inRecent := s.recentByOwner[owner]
		s.mu.RUnlock()
		return inActive || (inRecent && recent.seq >= token)
	}
	return s.Has(owner)
}

func (s *permUpdatedOwnerSet) Has(owner tcommon.Address) bool {
	if s == nil || !s.hasAny.Load() {
		return false
	}
	s.mu.RLock()
	_, ok := s.byOwner[owner]
	s.mu.RUnlock()
	return ok
}

func (s *permUpdatedOwnerSet) HasAny() bool {
	return s != nil && s.hasAny.Load()
}

// PruneToPool removes any tracked owner that no longer has pending transactions
// in pool, matching java-tron Manager.java:1404-1414. Sequence-fenced so any
// owner recorded concurrently while pool.Pending() is scanned survives intact.
func (s *permUpdatedOwnerSet) PruneToPool(pool *txpool.TxPool) {
	if s == nil || !s.hasAny.Load() || pool == nil {
		return
	}
	s.mu.RLock()
	snapshotSeq := s.seq
	s.mu.RUnlock()

	pending := pool.Pending()
	var keep map[tcommon.Address]struct{}
	if len(pending) > 0 {
		keep = make(map[tcommon.Address]struct{}, len(pending))
		for _, tx := range pending {
			if tx == nil {
				continue
			}
			if ownerBytes, _, err := tx.ContractOwnerAddress(); err == nil && len(ownerBytes) > 0 {
				keep[tcommon.BytesToAddress(ownerBytes)] = struct{}{}
			}
		}
	}
	s.mu.Lock()
	for owner, entry := range s.byOwner {
		if entry.seq > snapshotSeq {
			continue
		}
		if _, ok := keep[owner]; !ok {
			delete(s.byOwner, owner)
		}
	}
	s.hasAny.Store(len(s.byOwner) > 0)
	s.mu.Unlock()
}

func (s *permUpdatedOwnerSet) Reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.byOwner = nil
	s.recentByOwner = nil
	s.hasAny.Store(false)
	s.hasRecent.Store(false)
	s.mu.Unlock()
}

// HasPermissionUpdatedOwner reports whether owner had an
// AccountPermissionUpdateContract committed or rewound recently (requiring
// TxPool envelope re-verification during block production).
func (bc *BlockChain) HasPermissionUpdatedOwner(owner tcommon.Address) bool {
	if bc == nil {
		return false
	}
	return bc.permUpdatedOwners.Has(owner)
}

// HasPermissionUpdatedOwnerForTx extends HasPermissionUpdatedOwner with
// per-transaction validation-sequence fencing so permission updates landing
// between ValidateTransaction and TxPool.Add are never lost across PruneToPool.
func (bc *BlockChain) HasPermissionUpdatedOwnerForTx(owner tcommon.Address, tx *types.Transaction) bool {
	if bc == nil {
		return false
	}
	return bc.permUpdatedOwners.HasForTx(owner, tx)
}

// PrunePermissionUpdatedOwners drops tracked permission-updated owners that no
// longer have any pending transactions in pool (mirrors Manager.java:1404-1414).
func (bc *BlockChain) PrunePermissionUpdatedOwners(pool *txpool.TxPool) {
	if bc == nil {
		return
	}
	bc.permUpdatedOwners.PruneToPool(pool)
}
