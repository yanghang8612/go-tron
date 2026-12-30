package state

import (
	"bytes"
	"encoding/binary"
	"math/big"
	"sync"
	"sync/atomic"

	tcommon "github.com/tronprotocol/go-tron/common"
)

const (
	maxCachedOldRewardCycle      = 100_000
	maxCachedOldRewardWitnesses  = 1024
	maxCachedWitnessVIPerWitness = 256
)

var (
	oldRewardDecimalOfVI = new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)
	zeroOldRewardBigInt  = new(big.Int)
)

type oldRewardCyclePair struct {
	reward int64
	vote   int64
}

type oldRewardWitnessCycles struct {
	hits       atomic.Uint64
	loaded     []uint64
	deltas     []*big.Int
	pairLoaded []uint64
	pairs      []oldRewardCyclePair
	vis        map[int64]*big.Int
}

func (w *oldRewardWitnessCycles) ensureCycleCapacity(cycle int) {
	needDeltas := cycle + 1
	if needDeltas > len(w.deltas) {
		grow := max(needDeltas, len(w.deltas)*2)
		if grow < 64 {
			grow = 64
		}
		next := make([]*big.Int, grow)
		copy(next, w.deltas)
		w.deltas = next
	}
	needWords := (cycle >> 6) + 1
	if needWords > len(w.loaded) {
		grow := max(needWords, len(w.loaded)*2)
		if grow < 4 {
			grow = 4
		}
		next := make([]uint64, grow)
		copy(next, w.loaded)
		w.loaded = next
	}
}

func (w *oldRewardWitnessCycles) hasCycle(cycle int64) bool {
	if w == nil || cycle < 0 {
		return false
	}
	idx := int(cycle)
	word := idx >> 6
	if word >= len(w.loaded) {
		return false
	}
	return (w.loaded[word] & (uint64(1) << (idx & 63))) != 0
}

func (w *oldRewardWitnessCycles) setCycle(cycle int64, delta *big.Int) {
	idx := int(cycle)
	w.ensureCycleCapacity(idx)
	w.loaded[idx>>6] |= uint64(1) << (idx & 63)
	w.deltas[idx] = delta
}

func (w *oldRewardWitnessCycles) ensurePairCapacity(cycle int) {
	need := cycle + 1
	if need > len(w.pairs) {
		grow := max(need, len(w.pairs)*2)
		if grow < 64 {
			grow = 64
		}
		next := make([]oldRewardCyclePair, grow)
		copy(next, w.pairs)
		w.pairs = next
	}
	needWords := (cycle >> 6) + 1
	if needWords > len(w.pairLoaded) {
		grow := max(needWords, len(w.pairLoaded)*2)
		if grow < 4 {
			grow = 4
		}
		next := make([]uint64, grow)
		copy(next, w.pairLoaded)
		w.pairLoaded = next
	}
}

func (w *oldRewardWitnessCycles) hasPair(cycle int64) bool {
	if w == nil || cycle < 0 {
		return false
	}
	idx := int(cycle)
	word := idx >> 6
	if word >= len(w.pairLoaded) {
		return false
	}
	return (w.pairLoaded[word] & (uint64(1) << (idx & 63))) != 0
}

func (w *oldRewardWitnessCycles) setPair(cycle int64, reward, vote int64) {
	idx := int(cycle)
	w.ensurePairCapacity(idx)
	w.pairLoaded[idx>>6] |= uint64(1) << (idx & 63)
	w.pairs[idx] = oldRewardCyclePair{reward: reward, vote: vote}
}

func (w *oldRewardWitnessCycles) lookupVI(cycle int64) (*big.Int, bool) {
	if w == nil || w.vis == nil {
		return nil, false
	}
	vi, ok := w.vis[cycle]
	return vi, ok
}

func (w *oldRewardWitnessCycles) setVI(cycle int64, vi *big.Int) {
	if w.vis == nil {
		w.vis = make(map[int64]*big.Int, 16)
	} else if len(w.vis) >= maxCachedWitnessVIPerWitness {
		if _, exists := w.vis[cycle]; !exists {
			clear(w.vis)
		}
	}
	w.vis[cycle] = vi
}

// OldRewardVICache caches immutable per-witness per-cycle reward snapshots
// (VI deltas, (reward, vote) pairs, and sparse settled WitnessVI values) for
// deeply settled cycles so repeated WithdrawBalance / VoteWitness queries sum
// in memory without re-reading thousands of historical SystemReward rows from
// disk.
type OldRewardVICache struct {
	mu             sync.RWMutex
	inFlight       atomic.Int64
	generation     uint64
	maxLoadedCycle int64
	witnesses      map[tcommon.Address]*oldRewardWitnessCycles
}

// NewOldRewardVICache constructs an empty historical-cycle reward cache.
func NewOldRewardVICache() *OldRewardVICache {
	return &OldRewardVICache{
		maxLoadedCycle: -1,
		witnesses:      make(map[tcommon.Address]*oldRewardWitnessCycles),
	}
}

// Reset discards all cached historical-cycle entries.
func (c *OldRewardVICache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.resetLocked()
	c.mu.Unlock()
}

func (c *OldRewardVICache) resetLocked() {
	c.generation++
	c.maxLoadedCycle = -1
	clear(c.witnesses)
}

func (c *OldRewardVICache) evictColdestWitnessLocked(keep map[tcommon.Address]struct{}) bool {
	var (
		victimAddr tcommon.Address
		victimHits uint64
		found      bool
	)
	for addr, entry := range c.witnesses {
		if _, protected := keep[addr]; protected {
			continue
		}
		h := entry.hits.Load()
		if !found || h < victimHits {
			victimAddr = addr
			victimHits = h
			found = true
		}
	}
	if found {
		delete(c.witnesses, victimAddr)
	}
	return found
}

// InvalidateCycle resets cached entries if cycle may already be cached, and
// bumps generation whenever unlocked cache-miss loads are in flight so a
// concurrent write can never be overwritten by a stale unlocked read.
func (c *OldRewardVICache) InvalidateCycle(cycle int64) {
	if c == nil || cycle < 0 {
		return
	}
	c.mu.Lock()
	if cycle <= c.maxLoadedCycle {
		c.resetLocked()
	} else {
		c.generation++
	}
	c.mu.Unlock()
}

// SetOldRewardVICache installs the node-local immutable old-cycle reward cache.
func (s *StateDB) SetOldRewardVICache(cache *OldRewardVICache) {
	if s != nil {
		s.oldRewardVICache = cache
	}
}

const (
	systemRewardAccountVoteKeyLen = 12 + tcommon.AddressLength + len("-account-vote")
	systemRewardBrokerageKeyLen   = 12 + tcommon.AddressLength + len("-brokerage")
)

func isVoterOrBrokerageSystemRewardKey(key []byte) bool {
	if len(key) < 3 || key[0] != 'd' || key[1] != 'l' || key[2] != '-' {
		return false
	}
	// CycleAccountVote: "dl-" + 8B cycle + "-" + 21B addr + "-account-vote" (exact 46B)
	if len(key) == systemRewardAccountVoteKeyLen && key[11] == '-' && bytes.HasSuffix(key, []byte("-account-vote")) {
		return true
	}
	// CycleBrokerage: "dl-" + 8B cycle + "-" + 21B addr + "-brokerage" (exact 43B)
	if len(key) == systemRewardBrokerageKeyLen && key[11] == '-' && bytes.HasSuffix(key, []byte("-brokerage")) {
		return true
	}
	// Never classify any key that structurally matches a cycle reward/vote/vi
	// key as voter-only, even for short synthetic test addresses.
	if len(key) >= 12 && key[11] == '-' &&
		(bytes.HasSuffix(key, []byte("-reward")) || bytes.HasSuffix(key, []byte("-vote")) || bytes.HasSuffix(key, []byte("-vi"))) {
		return false
	}
	// BeginCycle: "dl-" + 21-byte address
	if len(key) == 3+tcommon.AddressLength {
		return true
	}
	// EndCycle: "dl-end-" + 21-byte address
	if len(key) == 7+tcommon.AddressLength && bytes.HasPrefix(key, []byte("dl-end-")) {
		return true
	}
	return false
}

func parseSystemRewardCycleKey(key []byte) (int64, bool) {
	if len(key) < 12 || key[0] != 'd' || key[1] != 'l' || key[2] != '-' || key[11] != '-' {
		return 0, false
	}
	isAccountVote := len(key) == systemRewardAccountVoteKeyLen && bytes.HasSuffix(key, []byte("-account-vote"))
	if !bytes.HasSuffix(key, []byte("-reward")) &&
		!bytes.HasSuffix(key, []byte("-vi")) &&
		!(bytes.HasSuffix(key, []byte("-vote")) && !isAccountVote) {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(key[3:11])), true
}

func (s *StateDB) hasDirtySystemRewardCycleData() bool {
	if s == nil {
		return false
	}
	if s.systemRewardCycleDataDirty {
		return true
	}
	obj := s.stateObjects[tcommon.SystemAccountAddress]
	return obj != nil && (obj.accountKVGenerationDirty || obj.deleted || obj.created)
}

// OldRewardVISum returns the cached cumulative old-segment VI delta
// sum_{c in [begin, end)} floor(reward[c] * 1e18 / vote[c]) for witness when
// every requested cycle is strictly below currentCycle-1 and no unrooted
// SystemReward cycle-data mutations exist in StateDB. Returns (nil, false) on
// any guard fallback so callers compute directly from SnapshotReader.
func (s *StateDB) OldRewardVISum(witness tcommon.Address, begin, end, currentCycle int64) (*big.Int, bool) {
	if s == nil || s.oldRewardVICache == nil || s.Error() != nil ||
		begin < 0 || end <= begin || end > maxCachedOldRewardCycle ||
		currentCycle <= end+1 ||
		s.hasDirtySystemRewardCycleData() {
		return nil, false
	}

	cache := s.oldRewardVICache
	cache.mu.RLock()
	gen := cache.generation
	entry := cache.witnesses[witness]
	var missing []int64
	if entry == nil {
		missing = make([]int64, 0, int(end-begin))
		for cycle := begin; cycle < end; cycle++ {
			missing = append(missing, cycle)
		}
	} else {
		for cycle := begin; cycle < end; cycle++ {
			if !entry.hasCycle(cycle) {
				missing = append(missing, cycle)
			}
		}
		if len(missing) == 0 {
			entry.hits.Add(1)
			viSum := sumCachedOldRewardDeltas(entry, begin, end)
			cache.mu.RUnlock()
			return viSum, true
		}
	}
	cache.inFlight.Add(1)
	cache.mu.RUnlock()
	defer cache.inFlight.Add(-1)

	loadedDeltas := make([]*big.Int, len(missing))
	numScratch := new(big.Int)
	denScratch := new(big.Int)
	qScratch := new(big.Int)
	for i, cycle := range missing {
		totalReward := s.ReadCycleReward(cycle, witness[:])
		if s.Error() != nil {
			return nil, false
		}
		if totalReward == 0 {
			continue
		}
		totalVote := s.ReadCycleVote(cycle, witness[:])
		if s.Error() != nil {
			return nil, false
		}
		if totalVote == 0 {
			continue
		}
		numScratch.SetInt64(totalReward)
		numScratch.Mul(numScratch, oldRewardDecimalOfVI)
		denScratch.SetInt64(totalVote)
		qScratch.Quo(numScratch, denScratch)
		if qScratch.Sign() != 0 {
			loadedDeltas[i] = new(big.Int).Set(qScratch)
		}
	}

	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.generation != gen {
		return nil, false
	}
	entry = cache.witnesses[witness]
	if entry == nil {
		if len(cache.witnesses) >= maxCachedOldRewardWitnesses {
			cache.evictColdestWitnessLocked(nil)
		}
		entry = &oldRewardWitnessCycles{}
		cache.witnesses[witness] = entry
	}
	for i, cycle := range missing {
		if !entry.hasCycle(cycle) {
			entry.setCycle(cycle, loadedDeltas[i])
			cache.maxLoadedCycle = max(cache.maxLoadedCycle, cycle)
		}
	}
	for cycle := begin; cycle < end; cycle++ {
		if !entry.hasCycle(cycle) {
			return nil, false
		}
	}
	entry.hits.Add(1)
	if end-1 > cache.maxLoadedCycle {
		cache.maxLoadedCycle = end - 1
	}
	return sumCachedOldRewardDeltas(entry, begin, end), true
}

func sumCachedOldRewardDeltas(entry *oldRewardWitnessCycles, begin, end int64) *big.Int {
	viSum := new(big.Int)
	for cycle := begin; cycle < end; cycle++ {
		idx := int(cycle)
		if idx >= 0 && idx < len(entry.deltas) {
			if d := entry.deltas[idx]; d != nil {
				viSum.Add(viSum, d)
			}
		}
	}
	return viSum
}

// OldRewardVisitPairs visits cached immutable (totalReward, totalVote) pairs
// in exact (cycle outer, witnessIdx inner) order over [begin, end) for deeply
// settled cycles (every cycle c in [begin, end) satisfies c <= currentCycle-2,
// i.e., end <= currentCycle-1) when no unrooted SystemReward cycle-data writes
// exist. Returns false on any guard fallback so callers execute the direct
// SnapshotReader loop unchanged.
func (s *StateDB) OldRewardVisitPairs(witnesses []tcommon.Address, begin, end, currentCycle int64, visit func(cycle int64, witnessIdx int, totalReward, totalVote int64)) bool {
	if s == nil || s.oldRewardVICache == nil || s.Error() != nil ||
		len(witnesses) == 0 ||
		begin < 0 || end <= begin || end > maxCachedOldRewardCycle ||
		currentCycle <= end ||
		s.hasDirtySystemRewardCycleData() {
		return false
	}

	cache := s.oldRewardVICache
	var entryBuf [32]*oldRewardWitnessCycles
	var entries []*oldRewardWitnessCycles
	if len(witnesses) <= len(entryBuf) {
		entries = entryBuf[:len(witnesses)]
	} else {
		entries = make([]*oldRewardWitnessCycles, len(witnesses))
	}

	// Copy the slice headers under the lock. Loaded pairs are immutable. A
	// reset or eviction may detach an entry while the caller visits the snapshot.
	snapshotPairs := func() [][]oldRewardCyclePair {
		pairs := make([][]oldRewardCyclePair, len(entries))
		for i, entry := range entries {
			entry.hits.Add(1)
			pairs[i] = entry.pairs[begin:end]
		}
		return pairs
	}
	visitPairs := func(pairs [][]oldRewardCyclePair) {
		for cycle := begin; cycle < end; cycle++ {
			for i, rows := range pairs {
				p := rows[cycle-begin]
				visit(cycle, i, p.reward, p.vote)
			}
		}
	}
	type missingCyclePair struct {
		witness tcommon.Address
		cycle   int64
		reward  int64
		vote    int64
	}

	cache.mu.RLock()
	gen := cache.generation
	allHit := true
	for i, w := range witnesses {
		entry := cache.witnesses[w]
		entries[i] = entry
		if entry == nil {
			allHit = false
			continue
		}
		for cycle := begin; cycle < end; cycle++ {
			if !entry.hasPair(cycle) {
				allHit = false
				break
			}
		}
	}
	if allHit {
		pairs := snapshotPairs()
		cache.mu.RUnlock()
		visitPairs(pairs)
		return true
	}

	// Collect unique missing (witness, cycle) pairs while still holding RLock.
	var missing []missingCyclePair
	seenWitness := make(map[tcommon.Address]struct{}, len(witnesses))
	for i, w := range witnesses {
		if _, dup := seenWitness[w]; dup {
			continue
		}
		seenWitness[w] = struct{}{}
		entry := entries[i]
		for cycle := begin; cycle < end; cycle++ {
			if entry == nil || !entry.hasPair(cycle) {
				missing = append(missing, missingCyclePair{witness: w, cycle: cycle})
			}
		}
	}
	cache.inFlight.Add(1)
	cache.mu.RUnlock()
	defer cache.inFlight.Add(-1)

	for i := range missing {
		w := missing[i].witness
		cycle := missing[i].cycle
		totalReward := s.ReadCycleReward(cycle, w[:])
		if s.Error() != nil {
			return false
		}
		totalVote := s.ReadCycleVote(cycle, w[:])
		if s.Error() != nil {
			return false
		}
		missing[i].reward = totalReward
		missing[i].vote = totalVote
	}

	cache.mu.Lock()
	if cache.generation != gen {
		cache.mu.Unlock()
		return false
	}
	for _, m := range missing {
		entry := cache.witnesses[m.witness]
		if entry == nil {
			if len(cache.witnesses) >= maxCachedOldRewardWitnesses {
				if !cache.evictColdestWitnessLocked(seenWitness) {
					continue
				}
			}
			entry = &oldRewardWitnessCycles{}
			cache.witnesses[m.witness] = entry
		}
		if !entry.hasPair(m.cycle) {
			entry.setPair(m.cycle, m.reward, m.vote)
		}
	}
	if end-1 > cache.maxLoadedCycle {
		cache.maxLoadedCycle = end - 1
	}
	ready := true
	for i, w := range witnesses {
		entry := cache.witnesses[w]
		entries[i] = entry
		if entry == nil {
			ready = false
			break
		}
		for cycle := begin; cycle < end; cycle++ {
			if !entry.hasPair(cycle) {
				ready = false
				break
			}
		}
		if !ready {
			break
		}
	}
	if !ready {
		cache.mu.Unlock()
		return false
	}
	pairs := snapshotPairs()
	cache.mu.Unlock()
	visitPairs(pairs)
	return true
}

// SettledWitnessVI returns a read-only cached WitnessVI for a deeply settled
// cycle (cycle < currentCycle-1) when no unrooted SystemReward cycle-data
// writes exist. Callers must never mutate the returned *big.Int.
func (s *StateDB) SettledWitnessVI(witness tcommon.Address, cycle, currentCycle int64) (*big.Int, bool) {
	if s == nil || s.oldRewardVICache == nil || s.Error() != nil ||
		cycle < 0 || cycle >= maxCachedOldRewardCycle ||
		currentCycle <= cycle+1 ||
		s.hasDirtySystemRewardCycleData() {
		return nil, false
	}

	cache := s.oldRewardVICache
	cache.mu.RLock()
	gen := cache.generation
	if entry := cache.witnesses[witness]; entry != nil {
		if vi, ok := entry.lookupVI(cycle); ok {
			entry.hits.Add(1)
			cache.mu.RUnlock()
			if vi == nil {
				return zeroOldRewardBigInt, true
			}
			return vi, true
		}
	}
	cache.inFlight.Add(1)
	cache.mu.RUnlock()
	defer cache.inFlight.Add(-1)

	loaded := s.ReadWitnessVI(cycle, witness[:])
	if s.Error() != nil {
		return nil, false
	}
	var stored *big.Int
	if loaded != nil && loaded.Sign() != 0 {
		stored = loaded
	}

	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.generation != gen {
		return nil, false
	}
	entry := cache.witnesses[witness]
	if entry == nil {
		if len(cache.witnesses) >= maxCachedOldRewardWitnesses {
			cache.evictColdestWitnessLocked(nil)
		}
		entry = &oldRewardWitnessCycles{}
		cache.witnesses[witness] = entry
	}
	if _, exists := entry.lookupVI(cycle); !exists {
		entry.setVI(cycle, stored)
	}
	entry.hits.Add(1)
	if cycle > cache.maxLoadedCycle {
		cache.maxLoadedCycle = cycle
	}
	vi, _ := entry.lookupVI(cycle)
	if vi == nil {
		return zeroOldRewardBigInt, true
	}
	return vi, true
}
