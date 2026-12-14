package state

import (
	"hash"
	"slices"
	"sync"
	"sync/atomic"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"golang.org/x/crypto/sha3"
)

const (
	maxContractLayoutCacheEntries = 4096
	maxAssetFreeNetCacheEntries   = 4096
	maxSlotLearnerLearnedEntries  = 4096
	maxSlotLearnerTrackingBank    = 2048
	maxStoragePrefetchRows        = 2048
	maxLearnedMappingSlot         = 15
	maxLearnedConstSlot           = 31
	maxLearnerRejectedSamples     = 4
	maxGenericRejectedSamples     = 2
	maxTemplateSingleMapSlots     = 3
	maxTemplateNestedMapSlots     = 2
	maxTemplateConstSlots         = 4
)

var (
	selectorERC20Transfer     = [4]byte{0xa9, 0x05, 0x9c, 0xbb} // transfer(address,uint256)
	selectorERC20TransferFrom = [4]byte{0x23, 0xb8, 0x72, 0xdd} // transferFrom(address,address,uint256)
	selectorERC20Approve      = [4]byte{0x09, 0x5e, 0xa7, 0xb3} // approve(address,uint256)
)

const (
	slotActorCaller uint8 = 0
	slotActorArg0   uint8 = 1
	slotActorArg1   uint8 = 2
)

type contractGenKey struct {
	address    tcommon.Address
	generation uint64
}

type contractStorageLayout struct {
	prefix   [storageKeyPrefixBytes]byte
	addrHash tcommon.Hash
	hashSlot bool
}

type contractStorageLayoutCache struct {
	epoch       atomic.Uint64
	mu          sync.RWMutex
	entries     map[contractGenKey]contractStorageLayout
	entriesPrev map[contractGenKey]contractStorageLayout
}

func (c *contractStorageLayoutCache) currentEpoch() uint64 {
	if c == nil {
		return 0
	}
	return c.epoch.Load()
}

func newContractStorageLayoutCache() *contractStorageLayoutCache {
	return &contractStorageLayoutCache{
		entries: make(map[contractGenKey]contractStorageLayout, 256),
	}
}

func (c *contractStorageLayoutCache) get(addr tcommon.Address, generation uint64) (contractStorageLayout, bool) {
	if c == nil {
		return contractStorageLayout{}, false
	}
	key := contractGenKey{address: addr, generation: generation}
	c.mu.RLock()
	layout, ok := c.entries[key]
	if !ok && c.entriesPrev != nil {
		layout, ok = c.entriesPrev[key]
	}
	c.mu.RUnlock()
	return layout, ok
}

func (c *contractStorageLayoutCache) setEncoded(addr tcommon.Address, generation uint64, encoded []byte) {
	c.setEncodedWithEpoch(addr, generation, encoded, c.currentEpoch())
}

func (c *contractStorageLayoutCache) setEncodedWithEpoch(addr tcommon.Address, generation uint64, encoded []byte, expectedEpoch uint64) {
	if c == nil || len(encoded) == 0 || c.epoch.Load() != expectedEpoch {
		return
	}
	// Creation-time layout fields (TrxHash, Version) are immutable within a
	// single AccountKVGeneration, so skip full native ABI validation when this
	// (addr, generation) is already cached in the active bank. If it lives in
	// entriesPrev, promote it into the active bank without re-decoding.
	key := contractGenKey{address: addr, generation: generation}
	c.mu.RLock()
	if c.epoch.Load() != expectedEpoch {
		c.mu.RUnlock()
		return
	}
	_, exists := c.entries[key]
	var prevLayout contractStorageLayout
	var inPrev bool
	if !exists && c.entriesPrev != nil {
		prevLayout, inPrev = c.entriesPrev[key]
	}
	c.mu.RUnlock()
	if exists {
		return
	}
	layout := prevLayout
	if !inPrev {
		fields, err := statecodec.ReadContractRuntime(encoded)
		if err != nil {
			return
		}
		addrHash := javaStorageAddressHash(addr, fields.TrxHash)
		var prefix [storageKeyPrefixBytes]byte
		copy(prefix[:], addrHash[:storageKeyPrefixBytes])
		layout = contractStorageLayout{
			prefix:   prefix,
			addrHash: addrHash,
			hashSlot: fields.Version == 1,
		}
	}
	c.mu.Lock()
	if c.epoch.Load() == expectedEpoch {
		if len(c.entries) >= maxContractLayoutCacheEntries {
			c.entriesPrev = c.entries
			c.entries = make(map[contractGenKey]contractStorageLayout, 256)
		}
		c.entries[key] = layout
	}
	c.mu.Unlock()
}

func (c *contractStorageLayoutCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.epoch.Add(1)
	clear(c.entries)
	c.entriesPrev = nil
	c.mu.Unlock()
}

type assetPublicFreeNetCache struct {
	epoch              atomic.Uint64
	pendingUpdateBlock atomic.Uint64
	mu                 sync.RWMutex
	entries            map[int64]bool
}

func newAssetPublicFreeNetCache() *assetPublicFreeNetCache {
	return &assetPublicFreeNetCache{
		entries: make(map[int64]bool, 64),
	}
}

func (c *assetPublicFreeNetCache) currentEpoch() uint64 {
	if c == nil {
		return 0
	}
	return c.epoch.Load()
}

func (c *assetPublicFreeNetCache) has(tokenID int64) bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	_, ok := c.entries[tokenID]
	c.mu.RUnlock()
	return ok
}

func (c *assetPublicFreeNetCache) knownNoPublicFreeNet(tokenID int64) bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	hasPublicFree, ok := c.entries[tokenID]
	c.mu.RUnlock()
	return ok && !hasPublicFree
}

func (c *assetPublicFreeNetCache) setEncoded(tokenID int64, encoded []byte, expectedEpoch uint64) {
	if c == nil || len(encoded) == 0 || c.pendingUpdateBlock.Load() != 0 || c.epoch.Load() != expectedEpoch {
		return
	}
	view, err := decodeAssetBandwidthView(encoded)
	if err != nil {
		return
	}
	hasPublicFree := view.publicFreeAssetNetLimit > 0
	c.mu.Lock()
	if c.pendingUpdateBlock.Load() == 0 && c.epoch.Load() == expectedEpoch {
		if len(c.entries) >= maxAssetFreeNetCacheEntries {
			clear(c.entries)
		}
		c.entries[tokenID] = hasPublicFree
	}
	c.mu.Unlock()
}

func (c *assetPublicFreeNetCache) markPendingUpdate(blockNum uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.epoch.Add(1)
	clear(c.entries)
	if blockNum > c.pendingUpdateBlock.Load() {
		c.pendingUpdateBlock.Store(blockNum)
	}
	c.mu.Unlock()
}

func (c *assetPublicFreeNetCache) noteFlushedThrough(flushedBlock uint64) {
	if c == nil {
		return
	}
	pending := c.pendingUpdateBlock.Load()
	if pending == 0 || flushedBlock < pending {
		return
	}
	c.mu.Lock()
	if cur := c.pendingUpdateBlock.Load(); cur != 0 && flushedBlock >= cur {
		c.pendingUpdateBlock.Store(0)
		c.epoch.Add(1)
		clear(c.entries)
	}
	c.mu.Unlock()
}

func (c *assetPublicFreeNetCache) noteAllFlushed() {
	if c == nil || c.pendingUpdateBlock.Load() == 0 {
		return
	}
	c.mu.Lock()
	if c.pendingUpdateBlock.Load() != 0 {
		c.pendingUpdateBlock.Store(0)
		c.epoch.Add(1)
		clear(c.entries)
	}
	c.mu.Unlock()
}

func (c *assetPublicFreeNetCache) reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.pendingUpdateBlock.Store(0)
	c.epoch.Add(1)
	clear(c.entries)
	c.mu.Unlock()
}

// ReadAheadSharedCaches holds non-consensus read-ahead hint caches that survive
// across bulk-sync InsertSession rotations (every 4,096 blocks) so learned
// contract storage templates, creation-time layouts, and TRC10 asset free-net
// flags are not wiped and re-learned every minute. Callers must call Reset on
// reorgs/rewinds and InvalidateAssetFreeNet after UpdateAssetContract.
type ReadAheadSharedCaches struct {
	layoutCache  *contractStorageLayoutCache
	slotLearner  *contractSlotLearner
	assetFreeNet *assetPublicFreeNetCache
}

// NewReadAheadSharedCaches constructs empty persistent read-ahead hint caches.
func NewReadAheadSharedCaches() *ReadAheadSharedCaches {
	return &ReadAheadSharedCaches{
		layoutCache:  newContractStorageLayoutCache(),
		slotLearner:  newContractSlotLearner(),
		assetFreeNet: newAssetPublicFreeNetCache(),
	}
}

// Reset clears all learned hints. Safe for concurrent use; called on reorg/rewind.
func (c *ReadAheadSharedCaches) Reset() {
	if c == nil {
		return
	}
	c.layoutCache.reset()
	c.slotLearner.reset()
	c.assetFreeNet.reset()
}

// InvalidateAssetFreeNet invalidates cached TRC10 public free-net flags after
// an UpdateAssetContract mutation or fork switch.
func (c *ReadAheadSharedCaches) InvalidateAssetFreeNet() {
	if c == nil {
		return
	}
	c.assetFreeNet.reset()
}

// MarkPendingAssetUpdate records an UpdateAssetContract whose latest-domain row
// may remain buffered in CommitScope until solidification flush. While pending,
// workers will not cache pre-flush SystemAsset metadata into assetFreeNet.
func (c *ReadAheadSharedCaches) MarkPendingAssetUpdate(blockNum uint64) {
	if c == nil {
		return
	}
	c.assetFreeNet.markPendingUpdate(blockNum)
}

// NoteAssetFlushedThrough releases the pending UpdateAssetContract suppression
// once latest-domain rows through flushedBlock have been published to bc.buffer.
func (c *ReadAheadSharedCaches) NoteAssetFlushedThrough(flushedBlock uint64) {
	if c == nil {
		return
	}
	c.assetFreeNet.noteFlushedThrough(flushedBlock)
}

// NoteAllAssetsFlushed releases any pending UpdateAssetContract suppression
// after a full CommitScope latest flush or close.
func (c *ReadAheadSharedCaches) NoteAllAssetsFlushed() {
	if c == nil {
		return
	}
	c.assetFreeNet.noteAllFlushed()
}

func isABIAddressWord(word []byte) bool {
	for i := 0; i < 12; i++ {
		if word[i] != 0 {
			return false
		}
	}
	// Require at least one non-zero byte in the upper 4 bytes of the 20-byte
	// address (>= 2^128) so uint64/uint96/uint112/uint128 token amounts,
	// reserves, and timestamps are never misclassified as addresses.
	for i := 12; i < 16; i++ {
		if word[i] != 0 {
			return true
		}
	}
	return false
}

// ExtractTriggerStorageCall extracts the 4-byte ABI selector and EVM address
// arguments for TriggerSmartContract calls. Standard TRC20/ERC20 selectors
// (`transfer`, `transferFrom`, `approve`) keep their exact ABI minimum-length
// rules; other 4-byte selectors always extract caller20 and opportunistically
// extract ABI address candidates from words 0 and 1.
func ExtractTriggerStorageCall(owner, data []byte) (selector [4]byte, caller20, arg0, arg1 [20]byte, ok bool) {
	if len(owner) != tcommon.AddressLength || len(data) < 4 {
		return selector, caller20, arg0, arg1, false
	}
	copy(selector[:], data[:4])
	switch selector {
	case selectorERC20Transfer, selectorERC20Approve:
		if len(data) < 68 {
			return selector, caller20, arg0, arg1, false
		}
		copy(caller20[:], owner[1:21])
		copy(arg0[:], data[16:36])
		return selector, caller20, arg0, arg1, true
	case selectorERC20TransferFrom:
		if len(data) < 100 {
			return selector, caller20, arg0, arg1, false
		}
		copy(caller20[:], owner[1:21])
		copy(arg0[:], data[16:36])
		copy(arg1[:], data[48:68])
		return selector, caller20, arg0, arg1, true
	default:
		copy(caller20[:], owner[1:21])
		if len(data) >= 36 && isABIAddressWord(data[4:36]) {
			copy(arg0[:], data[16:36])
		}
		if len(data) >= 68 && isABIAddressWord(data[36:68]) {
			copy(arg1[:], data[48:68])
		}
		return selector, caller20, arg0, arg1, true
	}
}

func isStandardERC20Selector(selector [4]byte) bool {
	return selector == selectorERC20Transfer ||
		selector == selectorERC20TransferFrom ||
		selector == selectorERC20Approve
}

type slotLearnerKey struct {
	address    tcommon.Address
	generation uint64
	selector   [4]byte
}

const (
	slotLearnLearning    uint8 = 0
	slotLearnUnlearnable uint8 = 1
)

type nestedMapSlotSpec struct {
	outerRole uint8
	innerRole uint8
	slot      uint8
}

type storageSlotTemplate struct {
	callerMapSlots []uint8
	arg0MapSlots   []uint8
	arg1MapSlots   []uint8
	nestedMapSlots []nestedMapSlotSpec
	constSlots     []uint8
}

type slotLearnerEntry struct {
	state           uint8
	samples         uint8
	candInitialized bool
	candCallerMask  uint16
	candArg0Mask    uint16
	candArg1Mask    uint16
	candNested      []nestedMapSlotSpec
	candConstMask   uint32
}

type learnedSlotEntry struct {
	tpl      storageSlotTemplate
	lastUsed atomic.Uint64
}

// contractSlotLearner maintains learned templates separately from learning /
// unlearnable tracking banks (2-generation hot/warm rotation) so long-tail
// unlearnable selectors at high heights can never evict learned hot templates
// like USDT / USDC / WTRX / DEX pairs. When learned reaches capacity over
// millions of blocks, coldest entries by lastUsed are evicted so newly deployed
// high-height contracts are never permanently locked out.
type contractSlotLearner struct {
	mu           sync.RWMutex
	learnedSize  atomic.Int32
	useClock     atomic.Uint64
	learned      map[slotLearnerKey]*learnedSlotEntry
	tracking     map[slotLearnerKey]*slotLearnerEntry
	trackingPrev map[slotLearnerKey]*slotLearnerEntry
}

func newContractSlotLearner() *contractSlotLearner {
	return &contractSlotLearner{
		learned:  make(map[slotLearnerKey]*learnedSlotEntry, 128),
		tracking: make(map[slotLearnerKey]*slotLearnerEntry, 256),
	}
}

func (l *contractSlotLearner) needsObservation(addr tcommon.Address, generation uint64, selector [4]byte) bool {
	if l == nil {
		return false
	}
	key := slotLearnerKey{address: addr, generation: generation, selector: selector}
	l.mu.RLock()
	if _, ok := l.learned[key]; ok {
		l.mu.RUnlock()
		return false
	}
	if entry := l.tracking[key]; entry != nil {
		needs := entry.state == slotLearnLearning
		l.mu.RUnlock()
		return needs
	}
	if entry := l.trackingPrev[key]; entry != nil {
		needs := entry.state == slotLearnLearning
		l.mu.RUnlock()
		return needs
	}
	l.mu.RUnlock()
	return true
}

func (l *contractSlotLearner) learnedTemplate(addr tcommon.Address, generation uint64, selector [4]byte) (storageSlotTemplate, bool) {
	if l == nil || l.learnedSize.Load() == 0 {
		return storageSlotTemplate{}, false
	}
	key := slotLearnerKey{address: addr, generation: generation, selector: selector}
	l.mu.RLock()
	entry, ok := l.learned[key]
	if ok {
		clock := l.useClock.Add(1)
		for {
			prev := entry.lastUsed.Load()
			if clock <= prev || clock-prev < 64 {
				break
			}
			if entry.lastUsed.CompareAndSwap(prev, clock) {
				break
			}
		}
		tpl := entry.tpl
		l.mu.RUnlock()
		return tpl, true
	}
	l.mu.RUnlock()
	return storageSlotTemplate{}, false
}

func (l *contractSlotLearner) learnedCountFast() int {
	if l == nil {
		return 0
	}
	return int(l.learnedSize.Load())
}

func (l *contractSlotLearner) learnedCount() int {
	return l.learnedCountFast()
}

func (l *contractSlotLearner) reset() {
	if l == nil {
		return
	}
	l.mu.Lock()
	clear(l.learned)
	clear(l.tracking)
	clear(l.trackingPrev)
	l.learnedSize.Store(0)
	l.mu.Unlock()
}

type pooledReadAheadKeccak struct {
	h       hash.Hash
	scratch [64]byte
	out     tcommon.Hash
}

var readAheadKeccakPool = sync.Pool{
	New: func() any {
		return &pooledReadAheadKeccak{h: sha3.NewLegacyKeccak256()}
	},
}

func (p *pooledReadAheadKeccak) mappingSlot(key20 [20]byte, baseSlot uint8) tcommon.Hash {
	clear(p.scratch[:])
	copy(p.scratch[12:32], key20[:])
	p.scratch[63] = baseSlot
	p.h.Reset()
	_, _ = p.h.Write(p.scratch[:])
	p.h.Sum(p.out[:0])
	return p.out
}

func (p *pooledReadAheadKeccak) nestedMappingSlot(innerKey20 [20]byte, outerHash tcommon.Hash) tcommon.Hash {
	clear(p.scratch[:32])
	copy(p.scratch[12:32], innerKey20[:])
	copy(p.scratch[32:64], outerHash[:])
	p.h.Reset()
	_, _ = p.h.Write(p.scratch[:])
	p.h.Sum(p.out[:0])
	return p.out
}

func actorKeyByRole(role uint8, caller20, arg0, arg1 [20]byte) [20]byte {
	switch role {
	case slotActorCaller:
		return caller20
	case slotActorArg0:
		return arg0
	default:
		return arg1
	}
}

func (l *contractSlotLearner) observe(addr tcommon.Address, generation uint64, selector [4]byte, caller20, arg0, arg1 [20]byte, observed []tcommon.Hash) (newlyLearned bool) {
	if l == nil || len(observed) == 0 {
		return false
	}
	key := slotLearnerKey{address: addr, generation: generation, selector: selector}
	l.mu.RLock()
	if _, learned := l.learned[key]; learned {
		l.mu.RUnlock()
		return false
	}
	if existing := l.tracking[key]; existing != nil && existing.state != slotLearnLearning {
		l.mu.RUnlock()
		return false
	}
	if existing := l.trackingPrev[key]; existing != nil && existing.state != slotLearnLearning {
		l.mu.RUnlock()
		return false
	}
	l.mu.RUnlock()

	var (
		callerMask uint16
		arg0Mask   uint16
		arg1Mask   uint16
		constMask  uint32
		nested     []nestedMapSlotSpec
	)
	hasNonScalar := false
	for _, obs := range observed {
		if isLowScalarSlot(obs) {
			constMask |= uint32(1) << obs[31]
		} else {
			hasNonScalar = true
		}
	}
	if hasNonScalar {
		var zero20 [20]byte
		standard := isStandardERC20Selector(selector)
		hasArg0 := arg0 != zero20 && (standard || arg0 != caller20)
		hasArg1 := arg1 != zero20 && (standard || (arg1 != caller20 && arg1 != arg0))
		checkArg0Caller := hasArg0 && selector == selectorERC20TransferFrom
		checkCallerArg0 := hasArg0 && selector == selectorERC20Approve

		p := readAheadKeccakPool.Get().(*pooledReadAheadKeccak)
		var callerHashes [maxLearnedMappingSlot + 1]tcommon.Hash
		var arg0Hashes [maxLearnedMappingSlot + 1]tcommon.Hash
		var arg1Hashes [maxLearnedMappingSlot + 1]tcommon.Hash
		var nestedArg0Caller [maxLearnedMappingSlot + 1]tcommon.Hash
		var nestedCallerArg0 [maxLearnedMappingSlot + 1]tcommon.Hash
		for s := uint8(0); s <= maxLearnedMappingSlot; s++ {
			callerHashes[s] = p.mappingSlot(caller20, s)
			if hasArg0 {
				arg0Hashes[s] = p.mappingSlot(arg0, s)
			}
			if hasArg1 {
				arg1Hashes[s] = p.mappingSlot(arg1, s)
			}
			if checkArg0Caller {
				nestedArg0Caller[s] = p.nestedMappingSlot(caller20, arg0Hashes[s])
			}
			if checkCallerArg0 {
				nestedCallerArg0[s] = p.nestedMappingSlot(arg0, callerHashes[s])
			}
		}
		readAheadKeccakPool.Put(p)

		for _, obs := range observed {
			if isLowScalarSlot(obs) {
				continue
			}
			for s := uint8(0); s <= maxLearnedMappingSlot; s++ {
				bit := uint16(1) << s
				if obs == callerHashes[s] {
					callerMask |= bit
				}
				if hasArg0 && obs == arg0Hashes[s] {
					arg0Mask |= bit
				}
				if hasArg1 && obs == arg1Hashes[s] {
					arg1Mask |= bit
				}
				if checkArg0Caller && obs == nestedArg0Caller[s] {
					nested = appendUniqueNestedSpec(nested, nestedMapSlotSpec{outerRole: slotActorArg0, innerRole: slotActorCaller, slot: s})
				}
				if checkCallerArg0 && obs == nestedCallerArg0[s] {
					nested = appendUniqueNestedSpec(nested, nestedMapSlotSpec{outerRole: slotActorCaller, innerRole: slotActorArg0, slot: s})
				}
			}
		}
	}

	rejectLimit := uint8(maxGenericRejectedSamples)
	if isStandardERC20Selector(selector) {
		rejectLimit = maxLearnerRejectedSamples
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if _, learned := l.learned[key]; learned {
		return false
	}
	entry := l.tracking[key]
	if entry == nil {
		if prev := l.trackingPrev[key]; prev != nil {
			delete(l.trackingPrev, key)
			entry = prev
		}
		if len(l.tracking) >= maxSlotLearnerTrackingBank {
			l.trackingPrev = l.tracking
			l.tracking = make(map[slotLearnerKey]*slotLearnerEntry, 256)
		}
		if entry == nil {
			entry = &slotLearnerEntry{}
		}
		l.tracking[key] = entry
	}
	if entry.state != slotLearnLearning {
		return false
	}
	entry.samples++
	hasMapping := callerMask != 0 || arg0Mask != 0 || arg1Mask != 0 || len(nested) != 0
	if !entry.candInitialized {
		if hasMapping {
			entry.candInitialized = true
			entry.candCallerMask = callerMask
			entry.candArg0Mask = arg0Mask
			entry.candArg1Mask = arg1Mask
			entry.candNested = nested
			entry.candConstMask = constMask
			return false
		}
		if entry.samples >= rejectLimit {
			entry.state = slotLearnUnlearnable
		}
		return false
	}

	entry.candCallerMask &= callerMask
	entry.candArg0Mask &= arg0Mask
	entry.candArg1Mask &= arg1Mask
	entry.candNested = intersectNestedSpecs(entry.candNested, nested)
	entry.candConstMask &= constMask

	if entry.candCallerMask != 0 || entry.candArg0Mask != 0 || entry.candArg1Mask != 0 || len(entry.candNested) != 0 {
		if len(l.learned) >= maxSlotLearnerLearnedEntries {
			l.evictColdestLearnedLocked(maxSlotLearnerLearnedEntries / 4)
		}
		le := &learnedSlotEntry{
			tpl: buildStorageSlotTemplate(
				entry.candCallerMask,
				entry.candArg0Mask,
				entry.candArg1Mask,
				entry.candNested,
				entry.candConstMask,
			),
		}
		le.lastUsed.Store(l.useClock.Add(1))
		l.learned[key] = le
		delete(l.tracking, key)
		l.learnedSize.Store(int32(len(l.learned)))
		return true
	}
	if entry.samples >= rejectLimit {
		entry.candNested = nil
		entry.state = slotLearnUnlearnable
	}
	return false
}

func (l *contractSlotLearner) evictColdestLearnedLocked(count int) {
	if count <= 0 || len(l.learned) == 0 {
		return
	}
	if count >= len(l.learned) {
		clear(l.learned)
		l.learnedSize.Store(0)
		return
	}
	type rankedKey struct {
		key      slotLearnerKey
		lastUsed uint64
	}
	ranked := make([]rankedKey, 0, len(l.learned))
	for k, e := range l.learned {
		ranked = append(ranked, rankedKey{key: k, lastUsed: e.lastUsed.Load()})
	}
	slices.SortFunc(ranked, func(a, b rankedKey) int {
		if a.lastUsed < b.lastUsed {
			return -1
		}
		if a.lastUsed > b.lastUsed {
			return 1
		}
		return 0
	})
	for i := 0; i < count; i++ {
		delete(l.learned, ranked[i].key)
	}
	l.learnedSize.Store(int32(len(l.learned)))
}

func isLowScalarSlot(slot tcommon.Hash) bool {
	if slot[31] > maxLearnedConstSlot {
		return false
	}
	for i := 0; i < 31; i++ {
		if slot[i] != 0 {
			return false
		}
	}
	return true
}

func appendUniqueNestedSpec(list []nestedMapSlotSpec, spec nestedMapSlotSpec) []nestedMapSlotSpec {
	for _, existing := range list {
		if existing == spec {
			return list
		}
	}
	return append(list, spec)
}

func intersectNestedSpecs(a, b []nestedMapSlotSpec) []nestedMapSlotSpec {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	out := a[:0]
	for _, x := range a {
		for _, y := range b {
			if x == y {
				out = append(out, x)
				break
			}
		}
	}
	return out
}

func extractMaskBits(mask uint32, maxSlots, limit int) []uint8 {
	if mask == 0 {
		return nil
	}
	var out []uint8
	for s := 0; s <= maxSlots && len(out) < limit; s++ {
		if mask&(uint32(1)<<s) != 0 {
			out = append(out, uint8(s))
		}
	}
	return out
}

func buildStorageSlotTemplate(callerMask, arg0Mask, arg1Mask uint16, nested []nestedMapSlotSpec, constMask uint32) storageSlotTemplate {
	if len(nested) > maxTemplateNestedMapSlots {
		nested = append([]nestedMapSlotSpec(nil), nested[:maxTemplateNestedMapSlots]...)
	} else if len(nested) > 0 {
		nested = append([]nestedMapSlotSpec(nil), nested...)
	}
	return storageSlotTemplate{
		callerMapSlots: extractMaskBits(uint32(callerMask), maxLearnedMappingSlot, maxTemplateSingleMapSlots),
		arg0MapSlots:   extractMaskBits(uint32(arg0Mask), maxLearnedMappingSlot, maxTemplateSingleMapSlots),
		arg1MapSlots:   extractMaskBits(uint32(arg1Mask), maxLearnedMappingSlot, maxTemplateSingleMapSlots),
		nestedMapSlots: nested,
		constSlots:     extractMaskBits(constMask, maxLearnedConstSlot, maxTemplateConstSlots),
	}
}

func appendPredictedStorageSlots(dst []tcommon.Hash, tpl storageSlotTemplate, caller20, arg0, arg1 [20]byte) []tcommon.Hash {
	var zero20 [20]byte
	p := readAheadKeccakPool.Get().(*pooledReadAheadKeccak)
	for _, s := range tpl.callerMapSlots {
		dst = append(dst, p.mappingSlot(caller20, s))
	}
	if arg0 != zero20 {
		for _, s := range tpl.arg0MapSlots {
			dst = append(dst, p.mappingSlot(arg0, s))
		}
	}
	if arg1 != zero20 {
		for _, s := range tpl.arg1MapSlots {
			dst = append(dst, p.mappingSlot(arg1, s))
		}
	}
	for _, spec := range tpl.nestedMapSlots {
		outerKey := actorKeyByRole(spec.outerRole, caller20, arg0, arg1)
		innerKey := actorKeyByRole(spec.innerRole, caller20, arg0, arg1)
		if outerKey == zero20 || innerKey == zero20 {
			continue
		}
		outerHash := p.mappingSlot(outerKey, spec.slot)
		dst = append(dst, p.nestedMappingSlot(innerKey, outerHash))
	}
	readAheadKeccakPool.Put(p)
	for _, s := range tpl.constSlots {
		dst = append(dst, tcommon.Hash{31: s})
	}
	return dst
}

// countPredictedStorageSlots returns the exact number of slots
// appendPredictedStorageSlots would append for (tpl, caller20, arg0, arg1)
// without acquiring a Keccak hasher or computing any hashes.
func countPredictedStorageSlots(tpl storageSlotTemplate, caller20, arg0, arg1 [20]byte) uint64 {
	var zero20 [20]byte
	count := uint64(len(tpl.callerMapSlots) + len(tpl.constSlots))
	if arg0 != zero20 {
		count += uint64(len(tpl.arg0MapSlots))
	}
	if arg1 != zero20 {
		count += uint64(len(tpl.arg1MapSlots))
	}
	for _, spec := range tpl.nestedMapSlots {
		outerKey := actorKeyByRole(spec.outerRole, caller20, arg0, arg1)
		innerKey := actorKeyByRole(spec.innerRole, caller20, arg0, arg1)
		if outerKey == zero20 || innerKey == zero20 {
			continue
		}
		count++
	}
	return count
}
