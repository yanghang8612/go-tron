package state

import (
	"bytes"
	"encoding/binary"
	"strings"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	legacyDelegationCacheBytes     = 64 << 20
	legacyDelegationCacheRows      = 4096
	legacyDelegationSetMinimum     = 16
	legacyDelegationSetAddr21Bytes = 48
)

var (
	legacyDelegationHits         = metrics.NewRegisteredCounter("state/delegation_legacy/cache_hits", nil)
	legacyDelegationMisses       = metrics.NewRegisteredCounter("state/delegation_legacy/cache_misses", nil)
	legacyDelegationBypasses     = metrics.NewRegisteredCounter("state/delegation_legacy/cache_bypasses", nil)
	legacyDelegationNoops        = metrics.NewRegisteredCounter("state/delegation_legacy/unchanged_sides", nil)
	legacyDelegationChanges      = metrics.NewRegisteredCounter("state/delegation_legacy/changed_sides", nil)
	legacyDelegationBaseOversize = metrics.NewRegisteredCounter("state/delegation_legacy/cache_base_oversize_loads", nil)
	legacyDelegationMapSkipped   = metrics.NewRegisteredCounter("state/delegation_legacy/optional_map_skipped", nil)
	legacyDelegationWithoutSet   = metrics.NewRegisteredCounter("state/delegation_legacy/cache_admitted_without_set", nil)
	legacyDelegationDecoded      = metrics.NewRegisteredCounter("state/delegation_legacy/decoded_addresses", nil)
)

// legacyDelegationCache is private to the system stateObject. Encoded KV rows
// and the existing journal remain authoritative; this cache never owns a dirty
// state version. Every generic mutation invalidates the corresponding entry.
// Public readers and StateDB copies never borrow these mutable protobufs.
type legacyDelegationCache struct {
	entries    map[string]*legacyDelegationEntry
	newest     *legacyDelegationEntry
	oldest     *legacyDelegationEntry
	bytes      int
	generation uint64
}

type legacyDelegationSet struct {
	addr21 map[[tcommon.AddressLength]byte]struct{}
	other  map[string]struct{}
}

func (s *legacyDelegationSet) len() int {
	if s == nil {
		return 0
	}
	return len(s.addr21) + len(s.other)
}

func (s *legacyDelegationSet) contains(peer []byte) bool {
	if s == nil {
		return false
	}
	if len(peer) == tcommon.AddressLength {
		if s.addr21 == nil {
			return false
		}
		_, ok := s.addr21[[tcommon.AddressLength]byte(peer)]
		return ok
	}
	if s.other == nil {
		return false
	}
	_, ok := s.other[string(peer)]
	return ok
}

func (s *legacyDelegationSet) add(peer []byte) {
	if s == nil {
		return
	}
	if len(peer) == tcommon.AddressLength {
		if s.addr21 == nil {
			s.addr21 = make(map[[tcommon.AddressLength]byte]struct{}, 1)
		}
		s.addr21[[tcommon.AddressLength]byte(peer)] = struct{}{}
		return
	}
	if s.other == nil {
		s.other = make(map[string]struct{}, 1)
	}
	// Copy via string(peer) so map keys never borrow mutable caller bytes.
	s.other[string(peer)] = struct{}{}
}

func (s *legacyDelegationSet) remove(peer []byte) {
	if s == nil {
		return
	}
	if len(peer) == tcommon.AddressLength {
		delete(s.addr21, [tcommon.AddressLength]byte(peer))
		return
	}
	delete(s.other, string(peer))
}

func legacyDelegationPeerSetCharge(addr []byte) int {
	if len(addr) == tcommon.AddressLength {
		return legacyDelegationSetAddr21Bytes
	}
	return 96 + len(addr)
}

type legacyDelegationEntry struct {
	key                        string
	record                     *corepb.DelegatedResourceAccountIndex
	pages                      legacyDelegationPages
	exists                     bool
	fromSet, toSet             *legacyDelegationSet
	fromSetCharge, toSetCharge int
	charge                     int
	newer, older               *legacyDelegationEntry
}

func (c *legacyDelegationCache) remove(e *legacyDelegationEntry) {
	if e == nil || c.entries[e.key] != e {
		return
	}
	if e.newer != nil {
		e.newer.older = e.older
	} else {
		c.newest = e.older
	}
	if e.older != nil {
		e.older.newer = e.newer
	} else {
		c.oldest = e.newer
	}
	delete(c.entries, e.key)
	c.bytes -= e.charge
	e.newer, e.older = nil, nil
}

func (c *legacyDelegationCache) get(key string) *legacyDelegationEntry {
	e := c.entries[key]
	if e != nil && e != c.newest {
		c.remove(e)
		c.insert(e)
	}
	return e
}

func (c *legacyDelegationCache) insert(e *legacyDelegationEntry) {
	e.newer, e.older = nil, c.newest
	if c.newest != nil {
		c.newest.newer = e
	} else {
		c.oldest = e
	}
	c.newest = e
	c.entries[e.key] = e
	c.bytes += e.charge
}

func (c *legacyDelegationCache) admit(e *legacyDelegationEntry) {
	c.remove(c.entries[e.key])
	if e.charge > legacyDelegationCacheBytes {
		legacyDelegationBypasses.Inc(1)
		return
	}
	for c.oldest != nil && (c.bytes+e.charge > legacyDelegationCacheBytes || len(c.entries) >= legacyDelegationCacheRows) {
		c.remove(c.oldest)
	}
	if e.record != nil && ((len(e.record.FromAccounts) >= legacyDelegationSetMinimum && e.fromSet == nil) || (len(e.record.ToAccounts) >= legacyDelegationSetMinimum && e.toSet == nil)) {
		legacyDelegationWithoutSet.Inc(1)
	}
	c.insert(e)
}

func (s *stateObject) invalidateLegacyDelegation(mapKey string) {
	if s.legacyDelegation == nil || len(mapKey) < 2 || kvdomains.KVDomain(binary.BigEndian.Uint16([]byte(mapKey[:2]))) != kvdomains.SystemDelegation {
		return
	}
	key := []byte(mapKey[2:])
	if account, ok := rawdb.DrAccountIndexLegacyPageAccount(key); ok {
		key = rawdb.DrAccountIndexLegacyStateKey(account)
	}
	s.legacyDelegation.remove(s.legacyDelegation.entries[string(key)])
}

func (s *StateDB) clearLegacyDelegationCache() {
	if obj := s.stateObjects[tcommon.SystemAccountAddress]; obj != nil {
		obj.legacyDelegation = nil
	}
}

func (s *StateDB) legacyDelegationCacheFor(obj *stateObject) *legacyDelegationCache {
	// A transaction-versioned reader can change the logical base independently
	// of canonical KV writes. Its consumers use the uncached path exclusively.
	if obj == nil || obj.deleted || s.transactionVersionedReader != nil {
		return nil
	}
	if obj.legacyDelegation == nil || obj.legacyDelegation.generation != obj.accountKVGeneration {
		obj.legacyDelegation = &legacyDelegationCache{
			entries: make(map[string]*legacyDelegationEntry), generation: obj.accountKVGeneration,
		}
	}
	return obj.legacyDelegation
}

func newLegacyDelegationEntry(key []byte, rec *corepb.DelegatedResourceAccountIndex) *legacyDelegationEntry {
	return newLegacyDelegationEntryWithPages(key, rec, splitLegacyDelegationPages(rec))
}

func newLegacyDelegationEntryWithPages(key []byte, rec *corepb.DelegatedResourceAccountIndex, pages legacyDelegationPages) *legacyDelegationEntry {
	e := &legacyDelegationEntry{key: string(key), record: rec, pages: pages}
	// Include the materialized list and page header arrays, owned page byte
	// arenas (at most ten framing bytes per entry), and membership map keys.
	e.charge = 512 + len(key) + len(rec.Account) + len(rec.ProtoReflect().GetUnknown())
	for _, direction := range [][][][]byte{pages.from, pages.to} {
		e.charge += cap(direction) * 24
		for _, page := range direction {
			e.charge += cap(page)*24 + 15
		}
	}
	for _, list := range [][][]byte{rec.FromAccounts, rec.ToAccounts} {
		e.charge += cap(list) * 24
		for _, addr := range list {
			e.charge += len(addr) + 10
		}
	}
	// Membership sets are optional accelerators. A list whose owned pages fit
	// must not bypass the cache because of sets which were never allocated.
	// Budget each direction independently so one oversized side does not
	// disable O(1) lookups on the other side.
	if e.charge > legacyDelegationCacheBytes {
		legacyDelegationBaseOversize.Inc(1)
		return e
	}
	skipped := false
	if len(rec.FromAccounts) >= legacyDelegationSetMinimum {
		if fromCharge, fits := legacyDelegationMembershipCharge(rec.FromAccounts, legacyDelegationCacheBytes-e.charge); fits {
			e.charge += fromCharge
			e.fromSetCharge = fromCharge
			e.fromSet = legacyDelegationMembership(rec.FromAccounts)
		} else {
			skipped = true
		}
	}
	if len(rec.ToAccounts) >= legacyDelegationSetMinimum {
		if toCharge, fits := legacyDelegationMembershipCharge(rec.ToAccounts, legacyDelegationCacheBytes-e.charge); fits {
			e.charge += toCharge
			e.toSetCharge = toCharge
			e.toSet = legacyDelegationMembership(rec.ToAccounts)
		} else {
			skipped = true
		}
	}
	if skipped {
		legacyDelegationMapSkipped.Inc(1)
	}
	return e
}

// Return the conservative map charge only if the complete optional index fits.
// Do not charge failed construction attempts; membership without a set uses
// the original bytewise scan over the owned list.
func legacyDelegationMembershipCharge(list [][]byte, budget int) (charge int, fits bool) {
	if budget < 0 {
		return 0, false
	}
	if len(list) < legacyDelegationSetMinimum {
		return 0, true
	}
	if len(list) > budget/legacyDelegationSetAddr21Bytes {
		return 0, false
	}
	for _, addr := range list {
		entryCharge := legacyDelegationPeerSetCharge(addr)
		if budget-charge < entryCharge {
			return 0, false
		}
		charge += entryCharge
	}
	return charge, true
}

func legacyDelegationMembership(list [][]byte) *legacyDelegationSet {
	if len(list) < legacyDelegationSetMinimum {
		return nil
	}
	count21 := 0
	countOther := 0
	otherBytes := 0
	otherOverflow := false
	for _, addr := range list {
		if len(addr) == tcommon.AddressLength {
			count21++
			continue
		}
		countOther++
		if len(addr) > legacyDelegationCacheBytes-otherBytes {
			otherOverflow = true
		} else {
			otherBytes += len(addr)
		}
	}
	set := &legacyDelegationSet{}
	if count21 > 0 {
		set.addr21 = make(map[[tcommon.AddressLength]byte]struct{}, count21)
	}
	if countOther > 0 {
		set.other = make(map[string]struct{}, countOther)
	}
	if countOther == 0 || otherOverflow {
		for _, addr := range list {
			if len(addr) == tcommon.AddressLength {
				set.addr21[[tcommon.AddressLength]byte(addr)] = struct{}{}
			} else {
				set.other[string(addr)] = struct{}{}
			}
		}
		return set
	}
	// Own non-21-byte keys in one immutable string arena instead of allocating
	// a separate string per key.
	var keys strings.Builder
	keys.Grow(otherBytes)
	for _, addr := range list {
		if len(addr) != tcommon.AddressLength {
			keys.Write(addr)
		}
	}
	arena := keys.String()
	offset := 0
	for _, addr := range list {
		if len(addr) == tcommon.AddressLength {
			set.addr21[[tcommon.AddressLength]byte(addr)] = struct{}{}
			continue
		}
		end := offset + len(addr)
		set.other[arena[offset:end]] = struct{}{}
		offset = end
	}
	return set
}

func legacyDelegationContains(list [][]byte, set *legacyDelegationSet, peer []byte) bool {
	if set != nil {
		return set.contains(peer)
	}
	for _, addr := range list {
		if bytes.Equal(addr, peer) {
			return true
		}
	}
	return false
}

// loadLegacyDelegation returns a private decoded row, never borrowed raw state
// bytes. A hit still records precisely the generic point/existence dependency.
func (s *StateDB) loadLegacyDelegation(account []byte) (*legacyDelegationEntry, bool, error) {
	key := rawdb.DrAccountIndexLegacyStateKey(account)
	s.recordAccountKVRead(tcommon.SystemAccountAddress, kvdomains.SystemDelegation, key)
	obj := s.getStateObjectForField(tcommon.SystemAccountAddress, TransactionAccountFieldExistence)
	cache := s.legacyDelegationCacheFor(obj)
	if cache != nil {
		if e := cache.get(string(key)); e != nil {
			legacyDelegationHits.Inc(1)
			s.recordLegacyDelegationPageReads(e)
			return e, true, nil
		}
	}
	legacyDelegationMisses.Inc(1)
	rec, pages, exists, err := readPagedDelegationIndex(account, s.readSystemDelegationWithError)
	if err != nil {
		return nil, exists, err
	}
	if !exists {
		return newLegacyDelegationEntry(key, &corepb.DelegatedResourceAccountIndex{Account: bytes.Clone(account)}), false, nil
	}
	legacyDelegationDecoded.Inc(int64(len(rec.FromAccounts) + len(rec.ToAccounts)))
	e := newLegacyDelegationEntryWithPages(key, rec, pages)
	e.exists = true
	if cache != nil {
		cache.admit(e)
	}
	return e, true, nil
}

func (s *StateDB) detachLegacyDelegation(e *legacyDelegationEntry) {
	if obj := s.stateObjects[tcommon.SystemAccountAddress]; obj != nil && obj.legacyDelegation != nil {
		obj.legacyDelegation.remove(e)
	}
}

// changeLegacyDelegation detaches before modifying a private decoded row. Undo
// and temporal history retain only immutable encoded KV, so no cache undo or
// shared mutable snapshot is necessary. A failed write leaves no stale entry.
func (s *StateDB) changeLegacyDelegation(e *legacyDelegationEntry, peer []byte, incoming, remove bool) error {
	s.detachLegacyDelegation(e)
	oldFromPages, oldToPages := len(e.pages.from), len(e.pages.to)
	if err := s.changeLegacyDelegationPages(e, peer, incoming, remove); err != nil {
		return err
	}
	list, setPtr, setCharge := &e.record.ToAccounts, &e.toSet, &e.toSetCharge
	if incoming {
		list, setPtr, setCharge = &e.record.FromAccounts, &e.fromSet, &e.fromSetCharge
	}
	if remove {
		old := *list
		*list = removeDelegationAccount(old, peer)
		clear(old[len(*list):])
		(*setPtr).remove(peer)
	} else {
		oldCap := cap(*list)
		ownedPeer := bytes.Clone(peer)
		*list = append(*list, ownedPeer)
		// Each direction owns an independent header slice (readPagedDelegationIndex
		// allocates FromAccounts and ToAccounts separately), so reallocation only
		// adds the net header capacity delta rather than pinning oldCap.
		e.charge += 2*cap(ownedPeer) + 10
		if cap(*list) > oldCap {
			e.charge += (cap(*list) - oldCap) * 24
		}
		if *setPtr != nil {
			peerCharge := legacyDelegationPeerSetCharge(peer)
			if e.charge+peerCharge <= legacyDelegationCacheBytes {
				(*setPtr).add(peer)
				e.charge += peerCharge
				*setCharge += peerCharge
			} else {
				// Shed optional membership before exceeding the cache byte cap
				// so the owned paged row remains resident instead of bypassing.
				e.charge -= *setCharge
				*setCharge = 0
				*setPtr = nil
				if e.charge <= legacyDelegationCacheBytes {
					legacyDelegationMapSkipped.Inc(1)
				}
			}
		} else if len(*list) >= legacyDelegationSetMinimum {
			charge, fits := legacyDelegationMembershipCharge(*list, legacyDelegationCacheBytes-e.charge)
			if fits {
				e.charge += charge
				*setCharge = charge
				*setPtr = legacyDelegationMembership(*list)
			} else if e.charge <= legacyDelegationCacheBytes {
				legacyDelegationMapSkipped.Inc(1)
			}
		}
		// If base growth alone pushed charge above the byte cap while the
		// opposite direction still holds an optional set, shed that optional
		// set first so the base row stays resident when it still fits.
		if e.charge > legacyDelegationCacheBytes {
			otherSet, otherCharge := &e.fromSet, &e.fromSetCharge
			if incoming {
				otherSet, otherCharge = &e.toSet, &e.toSetCharge
			}
			if *otherSet != nil && e.charge-*otherCharge <= legacyDelegationCacheBytes {
				e.charge -= *otherCharge
				*otherCharge = 0
				*otherSet = nil
				legacyDelegationMapSkipped.Inc(1)
			}
		}
	}
	if !e.exists || oldFromPages != len(e.pages.from) || oldToPages != len(e.pages.to) {
		if err := s.writeLegacyDelegationDescriptor(e); err != nil {
			return err
		}
		e.exists = true
	}
	legacyDelegationChanges.Inc(1)
	obj := s.getStateObjectWithoutAccess(tcommon.SystemAccountAddress)
	if cache := s.legacyDelegationCacheFor(obj); cache != nil {
		cache.admit(e)
	}
	return nil
}
