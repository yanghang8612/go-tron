package state

import (
	tcommon "github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	// Tier 0 (default): 4,096 ceiling, 2,048 post-trim survivors.
	storageCacheTier0Cap  = maxStateObjectCachedStorageSlots
	storageCacheTier0Keep = maxStateObjectCachedStorageSlots / 2

	// Tier 1 (hot contracts, >= 128 cross-tx storage cache hits, max 24 contracts):
	// 7/8 and 3/4 of 16,384 SwissTable slots (~0.98 MiB noscan per full map).
	storageCacheTier1MinHits      = 128
	storageCacheTier1MaxContracts = 24
	storageCacheTier1Cap          = 14336
	storageCacheTier1Keep         = 12288

	// Tier 2 (mega-contracts such as USDT, >= 1,024 cross-tx hits, max 4 contracts):
	// 7/8 and 3/4 of 65,536 SwissTable slots (~3.9 MiB noscan per full map).
	storageCacheTier2MinHits      = 1024
	storageCacheTier2MaxContracts = 4
	storageCacheTier2Cap          = 57344
	storageCacheTier2Keep         = 49152

	// Demoted clean-contract storage retention bounds across 4-block idle gaps:
	// Small contract working sets (<= 256 slots, e.g. WTRX, JustSwap AMM pairs,
	// staking pools) survive 4+ block idle gaps immediately on their first
	// load; larger contracts retain storage across demotion once they prove
	// cross-tx reuse (>= 8 cache hits or Tier 1/2 promotion).
	maxSmallContractDemotedSlots  = 256
	minHitsForLargeDemotedStorage = 8
	maxDemotedStorageContracts    = 2048

	// Aggregate cap across all active promoted contracts (Tier 1/2) plus all
	// demoted clean contracts in cleanAccountCache/cleanAccountCachePrev:
	// 524,288 slots * ~70 B/slot ≈ 36 MiB pointer-free noscan (0 GC pointers).
	// Non-promoted active contracts inside the 4-block stateObjects window are
	// separately bounded at storageCacheTier0Cap (4,096 slots).
	maxTotalCachedStorageSlots  = 524288
	cleanStorageQueueStaleLimit = 2048
)

// demotedStorageQueueEntry is pointer-free (noscan) and binds each FIFO entry
// to a strictly monotonic demotion sequence (StateDB.demotedAttachSeq) rather
// than a raw *stateObject pointer. Neither promote->re-demote churn on the
// same contract nor stateObjectPool reuse across accounts/StateDBs can alias a
// stale queue entry or touch a recycled wrapper.
type demotedStorageQueueEntry struct {
	addr tcommon.Address
	seq  uint64
}

func storageLimitsForTier(tier uint8) (tierCap, keepCap int) {
	switch tier {
	case 2:
		return storageCacheTier2Cap, storageCacheTier2Keep
	case 1:
		return storageCacheTier1Cap, storageCacheTier1Keep
	default:
		return storageCacheTier0Cap, storageCacheTier0Keep
	}
}

func (s *StateDB) currentStorageHitTxTag() uint16 {
	if s == nil {
		return 1
	}
	return uint16(s.storageTxEpoch%65535) + 1
}

func (s *StateDB) effectiveObjectStorageLimits(obj *stateObject) (tierCap, keepCap int) {
	if s == nil || obj == nil || !s.supportsExecutionReadCaches() {
		return storageCacheTier0Cap, storageCacheTier0Keep
	}
	if obj.storageCacheTier != 0 && s.promotedStorageObjects[obj.address] != obj {
		obj.storageCacheTier = 0
	}
	return storageLimitsForTier(obj.storageCacheTier)
}

func (s *StateDB) cleanCachedObject(addr tcommon.Address) *stateObject {
	if s == nil {
		return nil
	}
	if len(s.cleanAccountCache) > 0 {
		if obj := s.cleanAccountCache[addr]; obj != nil {
			return obj
		}
	}
	if len(s.cleanAccountCachePrev) > 0 {
		if obj := s.cleanAccountCachePrev[addr]; obj != nil {
			return obj
		}
	}
	return nil
}

func (s *StateDB) isCleanCachedObject(addr tcommon.Address, obj *stateObject) bool {
	if s == nil || obj == nil {
		return false
	}
	return s.cleanCachedObject(addr) == obj
}

func (s *StateDB) isTrackedStorageObject(addr tcommon.Address, obj *stateObject) bool {
	if s == nil || obj == nil {
		return false
	}
	if s.stateObjects[addr] == obj && !obj.deleted {
		return true
	}
	return s.isCleanCachedObject(addr, obj)
}

func (s *StateDB) pruneStalePromotedObjects() {
	if s == nil || len(s.promotedStorageObjects) == 0 {
		return
	}
	for addr, obj := range s.promotedStorageObjects {
		if !s.isTrackedStorageObject(addr, obj) {
			s.untrackPromotedEntry(addr, obj)
		}
	}
}

func (s *StateDB) decayPromotedStorageCacheHits() {
	if s == nil || len(s.promotedStorageObjects) == 0 {
		return
	}
	for addr, obj := range s.promotedStorageObjects {
		if !s.isTrackedStorageObject(addr, obj) {
			s.untrackPromotedEntry(addr, obj)
			continue
		}
		obj.storageCacheHits >>= 1
	}
}

func (s *StateDB) untrackPromotedEntry(addr tcommon.Address, obj *stateObject) {
	delete(s.promotedStorageObjects, addr)
	if obj == nil {
		return
	}
	switch obj.storageCacheTier {
	case 1:
		if s.promotedTier1Count > 0 {
			s.promotedTier1Count--
		}
	case 2:
		if s.promotedTier2Count > 0 {
			s.promotedTier2Count--
		}
	}
	obj.storageCacheTier = 0
}

func (s *StateDB) resetObjectStorageCacheTier(obj *stateObject) {
	if obj == nil {
		return
	}
	if s != nil && len(s.promotedStorageObjects) > 0 {
		if cur, ok := s.promotedStorageObjects[obj.address]; ok && cur == obj {
			s.untrackPromotedEntry(obj.address, obj)
			return
		}
	}
	obj.storageCacheTier = 0
}

func (s *StateDB) detachObjectStorageTracking(obj *stateObject) {
	if s == nil || obj == nil {
		return
	}
	s.detachDemotedStorage(obj)
	s.resetObjectStorageCacheTier(obj)
}

func (s *StateDB) resetStorageCacheTierTracking() {
	if s == nil {
		return
	}
	for _, obj := range s.promotedStorageObjects {
		if obj != nil {
			obj.storageCacheTier = 0
		}
	}
	clear(s.promotedStorageObjects)
	s.promotedTier1Count = 0
	s.promotedTier2Count = 0
	clear(s.cleanStorageQueue)
	s.cleanStorageQueue = s.cleanStorageQueue[:0]
	s.cleanStorageHead = 0
	s.demotedStorageSlots = 0
	s.demotedStorageContracts = 0
}

func (s *StateDB) trimCleanObjectToCurrentTier(obj *stateObject) {
	if s == nil || obj == nil || obj.dirty {
		return
	}
	tierCap, keepCap := s.effectiveObjectStorageLimits(obj)
	wasDemoted := obj.demotedSlots > 0 && obj.demotedSeq != 0 && s.isCleanCachedObject(obj.address, obj)
	oldDemoted := int(obj.demotedSlots)
	if len(obj.storage) > tierCap {
		s.trimAndRecordOversizedStorageWithLimits(obj, tierCap, keepCap)
	}
	if len(obj.legacyStorageRows) > tierCap {
		obj.trimLegacyStorageRowsWithKeepCap(tierCap, keepCap)
	}
	if wasDemoted {
		obj.compactSparseStorageForDemotion()
		newSlots := len(obj.legacyStorageRows) + len(obj.storage)
		if newSlots == 0 {
			s.detachDemotedStorage(obj)
			s.resetObjectStorageCacheTier(obj)
		} else {
			s.demotedStorageSlots += newSlots - oldDemoted
			if s.demotedStorageSlots < 0 {
				s.demotedStorageSlots = 0
			}
			obj.demotedSlots = uint32(newSlots)
		}
	}
}

func (s *StateDB) stepDownTier2Incumbent(inc *stateObject) {
	if s == nil || inc == nil || inc.storageCacheTier != 2 {
		return
	}
	if s.promotedTier2Count > 0 {
		s.promotedTier2Count--
	}
	if cur, ok := s.promotedStorageObjects[inc.address]; ok && cur != inc {
		s.untrackPromotedEntry(inc.address, cur)
	}
	if s.promotedTier1Count < storageCacheTier1MaxContracts {
		inc.storageCacheTier = 1
		s.promotedTier1Count++
		s.promotedStorageObjects[inc.address] = inc
	} else {
		delete(s.promotedStorageObjects, inc.address)
		inc.storageCacheTier = 0
	}
	s.trimCleanObjectToCurrentTier(inc)
}

func (s *StateDB) stepDownTier1Incumbent(inc *stateObject) {
	if s == nil || inc == nil || inc.storageCacheTier != 1 {
		return
	}
	s.resetObjectStorageCacheTier(inc)
	s.trimCleanObjectToCurrentTier(inc)
}

func (s *StateDB) findDethronableIncumbent(tier uint8, challenger *stateObject) *stateObject {
	var bestDemoted *stateObject
	var bestActive *stateObject
	for addr, inc := range s.promotedStorageObjects {
		if inc == nil || inc == challenger || inc.storageCacheTier != tier {
			continue
		}
		if !s.isTrackedStorageObject(addr, inc) {
			continue
		}
		if inc.demotedSlots > 0 && inc.demotedSeq != 0 && s.isCleanCachedObject(addr, inc) {
			if bestDemoted == nil || inc.storageCacheHits < bestDemoted.storageCacheHits {
				bestDemoted = inc
			}
			continue
		}
		if uint64(inc.storageCacheHits)*2 <= uint64(challenger.storageCacheHits) {
			if bestActive == nil || inc.storageCacheHits < bestActive.storageCacheHits {
				bestActive = inc
			}
		}
	}
	if bestDemoted != nil {
		return bestDemoted
	}
	return bestActive
}

func (s *StateDB) maybePromoteStorageCacheTier(obj *stateObject) {
	if s == nil || obj == nil || obj.deleted || !s.supportsExecutionReadCaches() {
		return
	}
	if (obj.account == nil || obj.account.Type() != corepb.AccountType_Contract) &&
		len(obj.legacyStorageRows) == 0 && len(obj.storage) == 0 {
		return
	}
	if cur, ok := s.promotedStorageObjects[obj.address]; ok && cur != obj {
		s.untrackPromotedEntry(obj.address, cur)
	}
	if obj.storageCacheTier != 0 && s.promotedStorageObjects[obj.address] != obj {
		obj.storageCacheTier = 0
	}
	if obj.storageCacheTier < 2 && obj.storageCacheHits >= storageCacheTier2MinHits {
		if s.promotedTier2Count >= storageCacheTier2MaxContracts {
			s.pruneStalePromotedObjects()
		}
		if s.promotedTier2Count >= storageCacheTier2MaxContracts {
			if inc := s.findDethronableIncumbent(2, obj); inc != nil {
				s.stepDownTier2Incumbent(inc)
			}
		}
		if s.promotedTier2Count < storageCacheTier2MaxContracts {
			if cur, ok := s.promotedStorageObjects[obj.address]; ok && cur != obj {
				s.untrackPromotedEntry(obj.address, cur)
			}
			if obj.storageCacheTier == 1 && s.promotedTier1Count > 0 {
				s.promotedTier1Count--
			}
			if s.promotedStorageObjects == nil {
				s.promotedStorageObjects = make(map[tcommon.Address]*stateObject, 16)
			}
			obj.storageCacheTier = 2
			s.promotedTier2Count++
			s.promotedStorageObjects[obj.address] = obj
			s.storageObservability.tier2Promotions++
			return
		}
	}
	if obj.storageCacheTier == 0 && obj.storageCacheHits >= storageCacheTier1MinHits {
		if s.promotedTier1Count >= storageCacheTier1MaxContracts {
			s.pruneStalePromotedObjects()
		}
		if s.promotedTier1Count >= storageCacheTier1MaxContracts {
			if inc := s.findDethronableIncumbent(1, obj); inc != nil {
				s.stepDownTier1Incumbent(inc)
			}
		}
		if s.promotedTier1Count < storageCacheTier1MaxContracts {
			if cur, ok := s.promotedStorageObjects[obj.address]; ok && cur != obj {
				s.untrackPromotedEntry(obj.address, cur)
			}
			if s.promotedStorageObjects == nil {
				s.promotedStorageObjects = make(map[tcommon.Address]*stateObject, 16)
			}
			obj.storageCacheTier = 1
			s.promotedTier1Count++
			s.promotedStorageObjects[obj.address] = obj
			s.storageObservability.tier1Promotions++
		}
	}
}

func (s *StateDB) shouldRetainStorageOnDemotion(obj *stateObject) bool {
	if s == nil || obj == nil || !s.supportsExecutionReadCaches() {
		return false
	}
	if obj.account == nil || obj.account.Type() != corepb.AccountType_Contract {
		return false
	}
	slots := len(obj.legacyStorageRows) + len(obj.storage)
	if slots == 0 {
		return false
	}
	if obj.storageCacheTier != 0 && s.promotedStorageObjects[obj.address] != obj {
		obj.storageCacheTier = 0
	}
	return obj.storageCacheTier > 0 ||
		obj.storageCacheHits >= minHitsForLargeDemotedStorage ||
		slots <= maxSmallContractDemotedSlots
}

func (s *StateDB) attachDemotedStorage(addr tcommon.Address, obj *stateObject) {
	if s == nil || obj == nil {
		return
	}
	s.detachDemotedStorage(obj)
	tierCap, keepCap := s.effectiveObjectStorageLimits(obj)
	if len(obj.storage) > tierCap {
		s.trimAndRecordOversizedStorageWithLimits(obj, tierCap, keepCap)
	}
	if len(obj.legacyStorageRows) > tierCap {
		obj.trimLegacyStorageRowsWithKeepCap(tierCap, keepCap)
	}
	obj.compactSparseStorageForDemotion()
	slots := len(obj.legacyStorageRows) + len(obj.storage)
	if slots == 0 {
		s.resetObjectStorageCacheTier(obj)
		return
	}
	s.demotedAttachSeq++
	if s.demotedAttachSeq == 0 {
		s.demotedAttachSeq = 1
	}
	obj.demotedSlots = uint32(slots)
	obj.demotedSeq = s.demotedAttachSeq
	s.demotedStorageSlots += slots
	s.demotedStorageContracts++
	s.cleanStorageQueue = append(s.cleanStorageQueue, demotedStorageQueueEntry{
		addr: addr,
		seq:  obj.demotedSeq,
	})
	for s.demotedStorageContracts > maxDemotedStorageContracts {
		if !s.evictOldestDemotedStorage() {
			break
		}
	}
	activeQueueLen := len(s.cleanStorageQueue) - s.cleanStorageHead
	if s.cleanStorageHead >= cleanStorageQueueStaleLimit ||
		activeQueueLen-s.demotedStorageContracts >= cleanStorageQueueStaleLimit {
		s.compactCleanStorageQueue()
	}
}

func (s *StateDB) detachDemotedStorage(obj *stateObject) {
	if s == nil || obj == nil || obj.demotedSlots == 0 {
		if obj != nil {
			obj.demotedSeq = 0
		}
		return
	}
	s.demotedStorageSlots -= int(obj.demotedSlots)
	if s.demotedStorageSlots < 0 {
		s.demotedStorageSlots = 0
	}
	if s.demotedStorageContracts > 0 {
		s.demotedStorageContracts--
	}
	obj.demotedSlots = 0
	obj.demotedSeq = 0
	if s.demotedStorageContracts == 0 {
		s.demotedStorageSlots = 0
		if s.cleanStorageHead >= len(s.cleanStorageQueue) {
			s.cleanStorageQueue = s.cleanStorageQueue[:0]
			s.cleanStorageHead = 0
		}
	}
}

func (s *StateDB) dropDemotedObjectStorage(obj *stateObject) {
	if s == nil || obj == nil {
		return
	}
	s.detachDemotedStorage(obj)
	s.resetObjectStorageCacheTier(obj)
	obj.releaseStorage()
	obj.releaseLegacyStorageRows()
	s.storageObservability.budgetEvictions++
}

func (s *StateDB) evictOldestDemotedStorage() bool {
	if s == nil {
		return false
	}
	for s.cleanStorageHead < len(s.cleanStorageQueue) {
		entry := s.cleanStorageQueue[s.cleanStorageHead]
		s.cleanStorageQueue[s.cleanStorageHead] = demotedStorageQueueEntry{}
		s.cleanStorageHead++
		if entry.seq == 0 {
			continue
		}
		cur := s.cleanCachedObject(entry.addr)
		if cur == nil || cur.demotedSeq != entry.seq || cur.demotedSlots == 0 {
			continue
		}
		s.dropDemotedObjectStorage(cur)
		return true
	}
	s.demotedStorageContracts = 0
	s.demotedStorageSlots = 0
	s.cleanStorageQueue = s.cleanStorageQueue[:0]
	s.cleanStorageHead = 0
	return false
}

func (s *StateDB) compactCleanStorageQueue() {
	if s == nil {
		return
	}
	writeIdx := 0
	exactSlots := 0
	for i := s.cleanStorageHead; i < len(s.cleanStorageQueue); i++ {
		entry := s.cleanStorageQueue[i]
		if entry.seq == 0 {
			continue
		}
		cur := s.cleanCachedObject(entry.addr)
		if cur == nil || cur.demotedSeq != entry.seq || cur.demotedSlots == 0 {
			continue
		}
		actual := len(cur.legacyStorageRows) + len(cur.storage)
		if actual == 0 {
			cur.demotedSlots = 0
			cur.demotedSeq = 0
			s.resetObjectStorageCacheTier(cur)
			continue
		}
		cur.demotedSlots = uint32(actual)
		exactSlots += actual
		s.cleanStorageQueue[writeIdx] = entry
		writeIdx++
	}
	clear(s.cleanStorageQueue[writeIdx:])
	s.cleanStorageQueue = s.cleanStorageQueue[:writeIdx]
	s.cleanStorageHead = 0
	s.demotedStorageContracts = writeIdx
	s.demotedStorageSlots = exactSlots
}

func (s *StateDB) enforceCachedStorageBudget() {
	if s == nil {
		return
	}
	for s.demotedStorageContracts > maxDemotedStorageContracts {
		if !s.evictOldestDemotedStorage() {
			break
		}
	}
	activePromotedSlots := 0
	for addr, obj := range s.promotedStorageObjects {
		if obj == nil {
			delete(s.promotedStorageObjects, addr)
			continue
		}
		if s.stateObjects[addr] == obj && !obj.deleted {
			activePromotedSlots += len(obj.legacyStorageRows) + len(obj.storage)
			continue
		}
		if s.isCleanCachedObject(addr, obj) {
			// Demoted objects are already counted in s.demotedStorageSlots.
			continue
		}
		s.untrackPromotedEntry(addr, obj)
	}
	for activePromotedSlots+s.demotedStorageSlots > maxTotalCachedStorageSlots && s.demotedStorageContracts > 0 {
		if !s.evictOldestDemotedStorage() {
			break
		}
	}
	// Defensive active-only guard in case dual-map synthetic workloads exceed
	// maxTotalCachedStorageSlots across active promoted objects alone.
	for activePromotedSlots > maxTotalCachedStorageSlots && len(s.promotedStorageObjects) > 0 {
		var victim *stateObject
		for addr, obj := range s.promotedStorageObjects {
			if obj == nil || obj.dirty || s.stateObjects[addr] != obj || obj.deleted {
				continue
			}
			if victim == nil ||
				(obj.storageCacheTier < victim.storageCacheTier) ||
				(obj.storageCacheTier == victim.storageCacheTier && obj.storageCacheHits < victim.storageCacheHits) {
				victim = obj
			}
		}
		if victim == nil {
			break
		}
		before := len(victim.legacyStorageRows) + len(victim.storage)
		s.resetObjectStorageCacheTier(victim)
		s.trimCleanObjectToCurrentTier(victim)
		after := len(victim.legacyStorageRows) + len(victim.storage)
		activePromotedSlots = activePromotedSlots - before + after
		s.storageObservability.budgetEvictions++
	}
	activeQueueLen := len(s.cleanStorageQueue) - s.cleanStorageHead
	if s.cleanStorageHead >= cleanStorageQueueStaleLimit ||
		activeQueueLen-s.demotedStorageContracts >= cleanStorageQueueStaleLimit {
		s.compactCleanStorageQueue()
	}
	s.storageObservability.hasGaugeSnapshot = true
	s.storageObservability.tier1Contracts = int64(s.promotedTier1Count)
	s.storageObservability.tier2Contracts = int64(s.promotedTier2Count)
	s.storageObservability.demotedContracts = int64(s.demotedStorageContracts)
	s.storageObservability.demotedSlots = int64(s.demotedStorageSlots)
}
