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
	maxLearnedStructOffset        = 3
	maxLearnedConstSlot           = 31
	maxLearnerRejectedSamples     = 4
	maxGenericRejectedSamples     = 2
	maxTemplateSingleMapSlots     = 3
	maxTemplateExtraMapSlots      = 6
	maxTemplateNestedMapSlots     = 4
	maxTemplateConstSlots         = 4
	maxTemplateTotalSlots         = 16
	maxTriggerStorageArgs         = 4
	storageProbeWarmupHits        = 32
	storageProbeDominance         = 15
	storageProbeDecaySum          = 128
	storageProbeReprobeMask       = 63 // re-probe both 32B & 48B layouts every 64 blocks
)

var (
	selectorERC20Transfer     = [4]byte{0xa9, 0x05, 0x9c, 0xbb} // transfer(address,uint256)
	selectorERC20TransferFrom = [4]byte{0x23, 0xb8, 0x72, 0xdd} // transferFrom(address,address,uint256)
	selectorERC20Approve      = [4]byte{0x09, 0x5e, 0xa7, 0xb3} // approve(address,uint256)
)

const (
	slotActorCaller   uint8 = 0
	slotActorArg0     uint8 = 1
	slotActorArg1     uint8 = 2
	slotActorArg2     uint8 = 3
	slotActorArg3     uint8 = 4
	slotActorHashArg0 uint8 = 5
	numSlotActors     uint8 = 6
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

type storageLayoutProbeStats struct {
	legacyHits uint32
	optHits    uint32
}

type contractStorageLayoutCache struct {
	epoch        atomic.Uint64
	mu           sync.RWMutex
	entries      map[contractGenKey]contractStorageLayout
	entriesPrev  map[contractGenKey]contractStorageLayout
	optStats     map[contractGenKey]storageLayoutProbeStats
	optStatsPrev map[contractGenKey]storageLayoutProbeStats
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

func (c *contractStorageLayoutCache) storageProbeKinds(addr tcommon.Address, generation uint64, useOptimized bool, blockNum uint64) (probeLegacy, probeOpt bool) {
	if !useOptimized {
		return true, false
	}
	if c == nil || (blockNum&storageProbeReprobeMask) == 0 {
		return true, true
	}
	key := contractGenKey{address: addr, generation: generation}
	c.mu.RLock()
	stats, ok := c.optStats[key]
	if !ok && c.optStatsPrev != nil {
		stats, ok = c.optStatsPrev[key]
	}
	c.mu.RUnlock()
	if !ok {
		return true, true
	}
	if stats.optHits >= storageProbeWarmupHits && (stats.legacyHits == 0 || uint64(stats.optHits) >= uint64(stats.legacyHits)*storageProbeDominance) {
		return false, true
	}
	if stats.legacyHits >= storageProbeWarmupHits && (stats.optHits == 0 || uint64(stats.legacyHits) >= uint64(stats.optHits)*storageProbeDominance) {
		return true, false
	}
	return true, true
}

func (c *contractStorageLayoutCache) recordStorageProbeHitsWithEpoch(hits map[contractGenKey]storageLayoutProbeStats, expectedEpoch uint64) {
	if c == nil || len(hits) == 0 || c.epoch.Load() != expectedEpoch {
		return
	}
	c.mu.Lock()
	if c.epoch.Load() == expectedEpoch {
		if c.optStats == nil {
			c.optStats = make(map[contractGenKey]storageLayoutProbeStats, 256)
		}
		for key, delta := range hits {
			if delta.legacyHits == 0 && delta.optHits == 0 {
				continue
			}
			cur, ok := c.optStats[key]
			if !ok && c.optStatsPrev != nil {
				cur = c.optStatsPrev[key]
			}
			cur.legacyHits += delta.legacyHits
			cur.optHits += delta.optHits
			for cur.legacyHits+cur.optHits >= storageProbeDecaySum {
				cur.legacyHits >>= 1
				cur.optHits >>= 1
			}
			if len(c.optStats) >= maxContractLayoutCacheEntries {
				c.optStatsPrev = c.optStats
				c.optStats = make(map[contractGenKey]storageLayoutProbeStats, 256)
			}
			c.optStats[key] = cur
		}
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
	clear(c.optStats)
	c.optStatsPrev = nil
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

// TriggerStorageCallWords holds the 4-byte ABI selector, the 32-byte padded
// caller address word, and up to 4 raw 32-byte calldata argument words (covering
// address, uint256, int256, and bytes32 mapping keys). ArgMask bit k is set
// whenever full 32-byte word k is present in calldata (including uint256(0)).
type TriggerStorageCallWords struct {
	Selector   [4]byte
	CallerWord tcommon.Hash
	Args       [maxTriggerStorageArgs]tcommon.Hash
	ArgMask    uint8
}

func (c *TriggerStorageCallWords) hasActor(role uint8) bool {
	switch role {
	case slotActorCaller:
		return true
	case slotActorArg0, slotActorArg1, slotActorArg2, slotActorArg3:
		bit := role - slotActorArg0
		return (c.ArgMask & (uint8(1) << bit)) != 0
	case slotActorHashArg0:
		return (c.ArgMask & 1) != 0
	default:
		return false
	}
}

// ExtractTriggerStorageWords extracts the 4-byte ABI selector, 32-byte caller
// word, and up to 4 raw 32-byte calldata argument words for TriggerSmartContract
// storage slot learning and read-ahead prediction. Standard ERC20 selectors keep
// exact 20-byte address masking on their address parameters and omit non-key
// uint256 amount words.
func ExtractTriggerStorageWords(owner, data []byte) (out TriggerStorageCallWords, ok bool) {
	if len(owner) != tcommon.AddressLength || len(data) < 4 {
		return out, false
	}
	copy(out.Selector[:], data[:4])
	copy(out.CallerWord[12:32], owner[1:21])
	switch out.Selector {
	case selectorERC20Transfer, selectorERC20Approve:
		if len(data) < 68 {
			return TriggerStorageCallWords{}, false
		}
		copy(out.Args[0][12:32], data[16:36])
		out.ArgMask = 1 << 0
		return out, true
	case selectorERC20TransferFrom:
		if len(data) < 100 {
			return TriggerStorageCallWords{}, false
		}
		copy(out.Args[0][12:32], data[16:36])
		copy(out.Args[1][12:32], data[48:68])
		out.ArgMask = (1 << 0) | (1 << 1)
		return out, true
	}
	words := (len(data) - 4) / 32
	if words > maxTriggerStorageArgs {
		words = maxTriggerStorageArgs
	}
	for i := 0; i < words; i++ {
		copy(out.Args[i][:], data[4+32*i:4+32*(i+1)])
		out.ArgMask |= uint8(1) << uint8(i)
	}
	return out, true
}

func triggerStorageWordsFromLegacy(selector [4]byte, caller20, arg0, arg1 [20]byte) TriggerStorageCallWords {
	var out TriggerStorageCallWords
	var zero20 [20]byte
	out.Selector = selector
	copy(out.CallerWord[12:32], caller20[:])
	if arg0 != zero20 {
		copy(out.Args[0][12:32], arg0[:])
		out.ArgMask |= 1 << 0
	}
	if arg1 != zero20 {
		copy(out.Args[1][12:32], arg1[:])
		out.ArgMask |= 1 << 1
	}
	return out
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

type singleMapSlotSpec struct {
	role   uint8
	slot   uint8
	offset uint8
}

type nestedMapSlotSpec struct {
	outerRole uint8
	innerRole uint8
	slot      uint8
	offset    uint8
}

type storageSlotTemplate struct {
	callerMapSlots []uint8
	arg0MapSlots   []uint8
	arg1MapSlots   []uint8
	extraMapSlots  []singleMapSlotSpec
	nestedMapSlots []nestedMapSlotSpec
	constSlots     []uint8
}

type slotLearnerEntry struct {
	state           uint8
	samples         uint8
	candInitialized bool
	candSingle      []singleMapSlotSpec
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
	epoch        uint64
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
	l.epoch++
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

func (p *pooledReadAheadKeccak) hashWord32(word tcommon.Hash) tcommon.Hash {
	p.h.Reset()
	_, _ = p.h.Write(word[:])
	p.h.Sum(p.out[:0])
	return p.out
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

func (p *pooledReadAheadKeccak) mappingSlotWord(word tcommon.Hash, baseSlot uint8) tcommon.Hash {
	copy(p.scratch[:32], word[:])
	clear(p.scratch[32:63])
	p.scratch[63] = baseSlot
	p.h.Reset()
	_, _ = p.h.Write(p.scratch[:])
	p.h.Sum(p.out[:0])
	return p.out
}

func (p *pooledReadAheadKeccak) nestedMappingSlotWord(innerWord, outerHash tcommon.Hash) tcommon.Hash {
	copy(p.scratch[:32], innerWord[:])
	copy(p.scratch[32:64], outerHash[:])
	p.h.Reset()
	_, _ = p.h.Write(p.scratch[:])
	p.h.Sum(p.out[:0])
	return p.out
}

func addStorageSlotOffset(base tcommon.Hash, offset uint8) tcommon.Hash {
	if offset == 0 {
		return base
	}
	carry := uint16(offset)
	for i := 31; i >= 0 && carry > 0; i-- {
		sum := uint16(base[i]) + carry
		base[i] = byte(sum)
		carry = sum >> 8
	}
	return base
}

func matchSlotOffset(obs, base tcommon.Hash) (uint8, bool) {
	if obs == base {
		return 0, true
	}
	for off := uint8(1); off <= maxLearnedStructOffset; off++ {
		if obs == addStorageSlotOffset(base, off) {
			return off, true
		}
	}
	return 0, false
}

func actorWordByRole(role uint8, call *TriggerStorageCallWords, hashArg0 *tcommon.Hash, hashArg0Ready *bool, p *pooledReadAheadKeccak) tcommon.Hash {
	switch role {
	case slotActorCaller:
		return call.CallerWord
	case slotActorArg0, slotActorArg1, slotActorArg2, slotActorArg3:
		return call.Args[role-slotActorArg0]
	case slotActorHashArg0:
		if !*hashArg0Ready {
			*hashArg0 = p.hashWord32(call.Args[0])
			*hashArg0Ready = true
		}
		return *hashArg0
	default:
		return tcommon.Hash{}
	}
}

func (l *contractSlotLearner) observe(addr tcommon.Address, generation uint64, selector [4]byte, caller20, arg0, arg1 [20]byte, observed []tcommon.Hash) bool {
	call := triggerStorageWordsFromLegacy(selector, caller20, arg0, arg1)
	return l.observeWords(addr, generation, call, observed)
}

func (l *contractSlotLearner) observeWords(addr tcommon.Address, generation uint64, call TriggerStorageCallWords, observed []tcommon.Hash) (newlyLearned bool) {
	if l == nil || len(observed) == 0 {
		return false
	}
	selector := call.Selector
	key := slotLearnerKey{address: addr, generation: generation, selector: selector}
	l.mu.RLock()
	epoch := l.epoch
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
		constMask   uint32
		singleSpecs []singleMapSlotSpec
		nested      []nestedMapSlotSpec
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
		standard := isStandardERC20Selector(selector)
		// Keep single-mapping role deduplication separate from nested-mapping role
		// availability: single-level mappings prefer CallerWord (then earlier args)
		// when two roles carry the same value (e.g. claim(msg.sender)), whereas
		// nested mappings (e.g. holder-initiated TRC-1155 safeTransferFrom where
		// from == msg.sender, or self-approve / self-transferFrom) must preserve
		// every present argument role so role-specific nested templates are learned.
		var singleActive [numSlotActors]bool
		var nestedActive [numSlotActors]bool
		var actorWords [numSlotActors]tcommon.Hash
		singleActive[slotActorCaller] = true
		nestedActive[slotActorCaller] = true
		actorWords[slotActorCaller] = call.CallerWord

		for k := uint8(0); k < maxTriggerStorageArgs; k++ {
			if (call.ArgMask & (uint8(1) << k)) == 0 {
				continue
			}
			role := slotActorArg0 + k
			w := call.Args[k]
			if standard {
				if k < 2 {
					singleActive[role] = true
					nestedActive[role] = true
					actorWords[role] = w
				}
				continue
			}
			nestedActive[role] = true
			actorWords[role] = w
			if w == call.CallerWord {
				continue
			}
			dup := false
			for j := uint8(0); j < k; j++ {
				prevRole := slotActorArg0 + j
				if singleActive[prevRole] && actorWords[prevRole] == w {
					dup = true
					break
				}
			}
			if !dup {
				singleActive[role] = true
			}
		}

		p := readAheadKeccakPool.Get().(*pooledReadAheadKeccak)
		if !standard && (call.ArgMask&1) != 0 {
			hw := p.hashWord32(call.Args[0])
			dup := hw == call.CallerWord
			for r := slotActorArg0; r <= slotActorArg3 && !dup; r++ {
				if nestedActive[r] && actorWords[r] == hw {
					dup = true
				}
			}
			if !dup {
				singleActive[slotActorHashArg0] = true
				actorWords[slotActorHashArg0] = hw
			}
		}

		var singleHashes [numSlotActors][maxLearnedMappingSlot + 1]tcommon.Hash
		var hashesReady [numSlotActors]bool
		for r := uint8(0); r < numSlotActors; r++ {
			if !singleActive[r] && !nestedActive[r] {
				continue
			}
			reused := false
			for prev := uint8(0); prev < r; prev++ {
				if hashesReady[prev] && actorWords[prev] == actorWords[r] {
					singleHashes[r] = singleHashes[prev]
					hashesReady[r] = true
					reused = true
					break
				}
			}
			if !reused {
				for s := uint8(0); s <= maxLearnedMappingSlot; s++ {
					singleHashes[r][s] = p.mappingSlotWord(actorWords[r], s)
				}
				hashesReady[r] = true
			}
		}

		type nestedPair struct{ outer, inner uint8 }
		var candidatePairs [6]nestedPair
		pairCount := 0
		addPair := func(outer, inner uint8) {
			if nestedActive[outer] && nestedActive[inner] {
				candidatePairs[pairCount] = nestedPair{outer: outer, inner: inner}
				pairCount++
			}
		}
		switch selector {
		case selectorERC20Transfer:
			// Standard ERC20 transfer uses single-level balance mappings only.
		case selectorERC20TransferFrom:
			addPair(slotActorArg0, slotActorCaller)
		case selectorERC20Approve:
			addPair(slotActorCaller, slotActorArg0)
		default:
			addPair(slotActorArg0, slotActorCaller)
			addPair(slotActorCaller, slotActorArg0)
			addPair(slotActorArg0, slotActorArg1)
			addPair(slotActorArg1, slotActorArg0)
			addPair(slotActorArg2, slotActorArg0)
			addPair(slotActorArg2, slotActorArg1)
		}

		var nestedHashes [6][maxLearnedMappingSlot + 1]tcommon.Hash
		for pi := 0; pi < pairCount; pi++ {
			pair := candidatePairs[pi]
			innerWord := actorWords[pair.inner]
			for s := uint8(0); s <= maxLearnedMappingSlot; s++ {
				nestedHashes[pi][s] = p.nestedMappingSlotWord(innerWord, singleHashes[pair.outer][s])
			}
		}
		readAheadKeccakPool.Put(p)

		var aliasNested []nestedMapSlotSpec
		for _, obs := range observed {
			if isLowScalarSlot(obs) {
				continue
			}
			for r := uint8(0); r < numSlotActors; r++ {
				if !singleActive[r] {
					continue
				}
				for s := uint8(0); s <= maxLearnedMappingSlot; s++ {
					if off, ok := matchSlotOffset(obs, singleHashes[r][s]); ok {
						singleSpecs = appendUniqueSingleSpec(singleSpecs, singleMapSlotSpec{
							role:   r,
							slot:   s,
							offset: off,
						})
					}
				}
			}
			// Prioritize one nested candidate per distinct observed storage slot
			// before appending equal-value role aliases so multi-field structs
			// (e.g. users[pid][msg.sender] +0/+1/+2 when recipient == msg.sender)
			// retain all distinct fields within maxTemplateNestedMapSlots.
			matchedObsNested := false
			for pi := 0; pi < pairCount; pi++ {
				pair := candidatePairs[pi]
				for s := uint8(0); s <= maxLearnedMappingSlot; s++ {
					if off, ok := matchSlotOffset(obs, nestedHashes[pi][s]); ok {
						spec := nestedMapSlotSpec{
							outerRole: pair.outer,
							innerRole: pair.inner,
							slot:      s,
							offset:    off,
						}
						if !matchedObsNested {
							nested = appendUniqueNestedSpec(nested, spec)
							matchedObsNested = true
						} else {
							aliasNested = appendUniqueNestedSpec(aliasNested, spec)
						}
					}
				}
			}
		}
		for _, spec := range aliasNested {
			nested = appendUniqueNestedSpec(nested, spec)
		}
	}

	rejectLimit := uint8(maxGenericRejectedSamples)
	if isStandardERC20Selector(selector) {
		rejectLimit = maxLearnerRejectedSamples
	}

	return l.publishObservation(epoch, key, singleSpecs, nested, constMask, rejectLimit)
}

// Candidate matching runs unlocked. Only publish into the same fork's learner.
func (l *contractSlotLearner) publishObservation(epoch uint64, key slotLearnerKey, singleSpecs []singleMapSlotSpec, nested []nestedMapSlotSpec, constMask uint32, rejectLimit uint8) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if epoch != l.epoch {
		return false
	}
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
	hasMapping := len(singleSpecs) > 0 || len(nested) > 0
	if !entry.candInitialized {
		if hasMapping {
			entry.candInitialized = true
			entry.candSingle = singleSpecs
			entry.candNested = nested
			entry.candConstMask = constMask
			return false
		}
		if entry.samples >= rejectLimit {
			entry.state = slotLearnUnlearnable
		}
		return false
	}

	entry.candSingle = intersectSingleSpecs(entry.candSingle, singleSpecs)
	entry.candNested = intersectNestedSpecs(entry.candNested, nested)
	entry.candConstMask &= constMask

	if len(entry.candSingle) > 0 || len(entry.candNested) > 0 {
		if len(l.learned) >= maxSlotLearnerLearnedEntries {
			l.evictColdestLearnedLocked(maxSlotLearnerLearnedEntries / 4)
		}
		le := &learnedSlotEntry{
			tpl: buildStorageSlotTemplate(
				entry.candSingle,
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
		entry.candSingle = nil
		entry.candNested = nil
		entry.state = slotLearnUnlearnable
	} else if hasMapping {
		entry.candSingle = singleSpecs
		entry.candNested = nested
		entry.candConstMask = constMask
	} else {
		entry.candInitialized = false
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

func appendUniqueSingleSpec(list []singleMapSlotSpec, spec singleMapSlotSpec) []singleMapSlotSpec {
	for _, existing := range list {
		if existing == spec {
			return list
		}
	}
	return append(list, spec)
}

func intersectSingleSpecs(a, b []singleMapSlotSpec) []singleMapSlotSpec {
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
	if mask == 0 || limit <= 0 {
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

func buildStorageSlotTemplate(single []singleMapSlotSpec, nested []nestedMapSlotSpec, constMask uint32) storageSlotTemplate {
	var (
		callerSlots []uint8
		arg0Slots   []uint8
		arg1Slots   []uint8
		extraSpecs  []singleMapSlotSpec
		nestedSpecs []nestedMapSlotSpec
		total       int
	)
	for _, spec := range single {
		if total >= maxTemplateTotalSlots {
			break
		}
		if spec.offset == 0 {
			switch spec.role {
			case slotActorCaller:
				if len(callerSlots) < maxTemplateSingleMapSlots {
					callerSlots = append(callerSlots, spec.slot)
					total++
				}
				continue
			case slotActorArg0:
				if len(arg0Slots) < maxTemplateSingleMapSlots {
					arg0Slots = append(arg0Slots, spec.slot)
					total++
				}
				continue
			case slotActorArg1:
				if len(arg1Slots) < maxTemplateSingleMapSlots {
					arg1Slots = append(arg1Slots, spec.slot)
					total++
				}
				continue
			}
		}
		if len(extraSpecs) < maxTemplateExtraMapSlots {
			extraSpecs = append(extraSpecs, spec)
			total++
		}
	}
	for _, spec := range nested {
		if total >= maxTemplateTotalSlots || len(nestedSpecs) >= maxTemplateNestedMapSlots {
			break
		}
		nestedSpecs = append(nestedSpecs, spec)
		total++
	}
	constLimit := min(maxTemplateConstSlots, maxTemplateTotalSlots-total)
	return storageSlotTemplate{
		callerMapSlots: callerSlots,
		arg0MapSlots:   arg0Slots,
		arg1MapSlots:   arg1Slots,
		extraMapSlots:  extraSpecs,
		nestedMapSlots: nestedSpecs,
		constSlots:     extractMaskBits(constMask, maxLearnedConstSlot, constLimit),
	}
}

func appendPredictedStorageSlots(dst []tcommon.Hash, tpl storageSlotTemplate, caller20, arg0, arg1 [20]byte) []tcommon.Hash {
	call := triggerStorageWordsFromLegacy([4]byte{}, caller20, arg0, arg1)
	return appendPredictedStorageSlotWords(dst, tpl, &call)
}

func appendPredictedStorageSlotWords(dst []tcommon.Hash, tpl storageSlotTemplate, call *TriggerStorageCallWords) []tcommon.Hash {
	needKeccak := len(tpl.callerMapSlots) > 0 ||
		(len(tpl.arg0MapSlots) > 0 && (call.ArgMask&(1<<0)) != 0) ||
		(len(tpl.arg1MapSlots) > 0 && (call.ArgMask&(1<<1)) != 0) ||
		len(tpl.extraMapSlots) > 0 ||
		len(tpl.nestedMapSlots) > 0
	if needKeccak {
		var (
			hashArg0      tcommon.Hash
			hashArg0Ready bool
		)
		p := readAheadKeccakPool.Get().(*pooledReadAheadKeccak)
		for _, s := range tpl.callerMapSlots {
			dst = append(dst, p.mappingSlotWord(call.CallerWord, s))
		}
		if (call.ArgMask & (1 << 0)) != 0 {
			for _, s := range tpl.arg0MapSlots {
				dst = append(dst, p.mappingSlotWord(call.Args[0], s))
			}
		}
		if (call.ArgMask & (1 << 1)) != 0 {
			for _, s := range tpl.arg1MapSlots {
				dst = append(dst, p.mappingSlotWord(call.Args[1], s))
			}
		}
		for _, spec := range tpl.extraMapSlots {
			if !call.hasActor(spec.role) {
				continue
			}
			word := actorWordByRole(spec.role, call, &hashArg0, &hashArg0Ready, p)
			dst = append(dst, addStorageSlotOffset(p.mappingSlotWord(word, spec.slot), spec.offset))
		}
		for _, spec := range tpl.nestedMapSlots {
			if !call.hasActor(spec.outerRole) || !call.hasActor(spec.innerRole) {
				continue
			}
			outerWord := actorWordByRole(spec.outerRole, call, &hashArg0, &hashArg0Ready, p)
			innerWord := actorWordByRole(spec.innerRole, call, &hashArg0, &hashArg0Ready, p)
			outerHash := p.mappingSlotWord(outerWord, spec.slot)
			dst = append(dst, addStorageSlotOffset(p.nestedMappingSlotWord(innerWord, outerHash), spec.offset))
		}
		readAheadKeccakPool.Put(p)
	}
	for _, s := range tpl.constSlots {
		dst = append(dst, tcommon.Hash{31: s})
	}
	return dst
}

// countPredictedStorageSlots returns the exact number of slots
// appendPredictedStorageSlots would append for (tpl, caller20, arg0, arg1)
// without acquiring a Keccak hasher or computing any hashes.
func countPredictedStorageSlots(tpl storageSlotTemplate, caller20, arg0, arg1 [20]byte) uint64 {
	call := triggerStorageWordsFromLegacy([4]byte{}, caller20, arg0, arg1)
	return countPredictedStorageSlotWords(tpl, &call)
}

func countPredictedStorageSlotWords(tpl storageSlotTemplate, call *TriggerStorageCallWords) uint64 {
	count := uint64(len(tpl.callerMapSlots) + len(tpl.constSlots))
	if (call.ArgMask & (1 << 0)) != 0 {
		count += uint64(len(tpl.arg0MapSlots))
	}
	if (call.ArgMask & (1 << 1)) != 0 {
		count += uint64(len(tpl.arg1MapSlots))
	}
	for _, spec := range tpl.extraMapSlots {
		if call.hasActor(spec.role) {
			count++
		}
	}
	for _, spec := range tpl.nestedMapSlots {
		if call.hasActor(spec.outerRole) && call.hasActor(spec.innerRole) {
			count++
		}
	}
	return count
}
