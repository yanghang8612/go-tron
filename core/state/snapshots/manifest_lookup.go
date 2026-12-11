package snapshots

import (
	"slices"
	"sort"
	"sync"
)

// Only Manager-owned immutable manifests and function-local read views carry
// this index. Public loaders and clones return mutable, unindexed manifests.
// Indexes contain row numbers, not duplicate SegmentRefs or owned path strings.
// The two eager uint32 arrays plus lazy event/latest row arrays retain at most
// 12 MiB at the reference limit. Larger catalogs retain the scan path instead
// of growing an unbounded metadata cache.
const manifestLookupMaxReferences = 1 << 20

type manifestLookup struct {
	paths                  []uint32
	freezer                []uint32 // same descending range order as chainFreezerRefs
	historyOnce            sync.Once
	history                *historySourceTable
	eventOnce              sync.Once
	events                 []uint32 // ascending, non-overlapping event source ranges
	latestOnce             sync.Once
	latest                 []uint32 // manifest row order of SegmentLatest refs
	routingOnce            sync.Once
	metadataRouting        []uint32 // ascending FromTxNum order of SegmentMetadataHistoryRouting refs
	accountRouting         []uint32 // ascending FromTxNum order of SegmentAccountHistoryRouting refs
	storageRouting         []uint32 // ascending FromTxNum order of SegmentStorageHistoryRouting refs
	auxKVRouting           []uint32 // ascending FromTxNum order of SegmentAuxiliaryKVHistoryRouting refs
	systemRoutingRow       int32    // -1 none, -2 multiple, >=0 row
	smallSystemRoutingRow  int32    // -1 none, -2 multiple, >=0 row
	txRangeHistoryOnce     sync.Once
	txRangeHistory         []uint32 // SegmentHistory refs for SegmentDatasetStateDomainChange within [VisibleTxStart, VisibleTxEnd], sorted by FromTxNum asc
	txRangeHistoryDisjoint bool     // true iff every segment has FromTxNum <= ToTxNum and consecutive pairs satisfy prev.ToTxNum < next.FromTxNum
	chainIndexOnce         sync.Once
	chainIndex             []uint32 // SegmentChainIndex refs for SegmentDatasetChainFreezer sorted by ToTxNum desc, FromTxNum desc, Path asc
}

// manifestLookupView borrows m.Segments. The caller must keep that slice
// immutable for the view's lifetime. Managers already own a detached manifest;
// bulk operations use this only within one synchronous read-only call. Never
// attach an index to a caller's externally mutable Manifest in place.
func manifestLookupView(m *Manifest) *Manifest {
	if m == nil || m.lookup != nil || len(m.Segments) > manifestLookupMaxReferences {
		return m
	}
	index := &manifestLookup{paths: make([]uint32, len(m.Segments))}
	freezers := 0
	for i, ref := range m.Segments {
		index.paths[i] = uint32(i)
		if ref.Kind == SegmentChainFreezer && ref.normalizedDataset() == SegmentDatasetChainFreezer {
			freezers++
		}
	}
	slices.SortFunc(index.paths, func(a, b uint32) int {
		if m.Segments[a].Path < m.Segments[b].Path {
			return -1
		}
		if m.Segments[a].Path > m.Segments[b].Path {
			return 1
		}
		// A function-local unvalidated input may contain duplicate paths. Keep
		// its original first-matching-row behavior rather than hiding a row.
		return int(a) - int(b)
	})
	index.freezer = make([]uint32, 0, freezers)
	for i, ref := range m.Segments {
		if ref.Kind == SegmentChainFreezer && ref.normalizedDataset() == SegmentDatasetChainFreezer {
			index.freezer = append(index.freezer, uint32(i))
		}
	}
	sort.SliceStable(index.freezer, func(i, j int) bool {
		return chainFreezerRefLess(m.Segments[index.freezer[i]], m.Segments[index.freezer[j]])
	})
	out := *m
	out.lookup = index
	return &out
}

func findManifestRef(m *Manifest, path string, matches func(SegmentRef) bool) (SegmentRef, bool) {
	if m == nil || path == "" {
		return SegmentRef{}, false
	}
	if m.lookup != nil {
		rows := m.lookup.paths
		first := sort.Search(len(rows), func(i int) bool { return m.Segments[rows[i]].Path >= path })
		for _, row := range rows[first:] {
			ref := m.Segments[row]
			if ref.Path != path {
				break
			}
			if matches(ref) {
				return ref, true
			}
		}
		return SegmentRef{}, false
	}
	for _, ref := range m.Segments {
		if ref.Path == path && matches(ref) {
			return ref, true
		}
	}
	return SegmentRef{}, false
}

// visitEventSourceRefs examines only the intersecting source refs in immutable
// manager views. The lazily built row-number index avoids adding a full catalog
// copy/sort to every narrow RPC. Unindexed diagnostic inputs retain a no-copy
// scan without imposing a new cache above the existing reference limit.
func visitEventSourceRefs(m *Manifest, from, to uint64, visit func(SegmentRef) (bool, error)) (bool, error) {
	if m == nil {
		return true, nil
	}
	if m.lookup == nil {
		for _, ref := range m.Segments {
			if ref.Kind != SegmentEventLog || ref.normalizedDataset() != SegmentDatasetEventLog || ref.ToTxNum < from || ref.FromTxNum > to {
				continue
			}
			if ok, err := visit(ref); err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	}
	index := m.lookup
	index.eventOnce.Do(func() {
		count := 0
		for _, ref := range m.Segments {
			if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog {
				count++
			}
		}
		index.events = make([]uint32, 0, count)
		for i, ref := range m.Segments {
			if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog {
				index.events = append(index.events, uint32(i))
			}
		}
		slices.SortFunc(index.events, func(a, b uint32) int {
			left, right := m.Segments[a], m.Segments[b]
			if left.FromTxNum < right.FromTxNum {
				return -1
			}
			if left.FromTxNum > right.FromTxNum {
				return 1
			}
			return int(a) - int(b)
		})
	})
	first := sort.Search(len(index.events), func(i int) bool { return m.Segments[index.events[i]].ToTxNum >= from })
	for _, row := range index.events[first:] {
		ref := m.Segments[row]
		if ref.FromTxNum > to {
			break
		}
		if ok, err := visit(ref); err != nil || !ok {
			return ok, err
		}
	}
	return true, nil
}

// visitLatestRefs visits every SegmentLatest entry in manifest order. On
// indexed Manager views the lazy row-number index avoids scanning hundreds of
// thousands of history, event-log, and routing refs on every latest-state or
// CodeDomain lookup.
func visitLatestRefs(m *Manifest, visit func(SegmentRef) bool) {
	if m == nil {
		return
	}
	if m.lookup == nil {
		for _, ref := range m.Segments {
			if ref.Kind != SegmentLatest {
				continue
			}
			if !visit(ref) {
				return
			}
		}
		return
	}
	index := m.lookup
	index.latestOnce.Do(func() {
		count := 0
		for _, ref := range m.Segments {
			if ref.Kind == SegmentLatest {
				count++
			}
		}
		index.latest = make([]uint32, 0, count)
		for i, ref := range m.Segments {
			if ref.Kind == SegmentLatest {
				index.latest = append(index.latest, uint32(i))
			}
		}
	})
	for _, row := range index.latest {
		if !visit(m.Segments[row]) {
			return
		}
	}
}

func (index *manifestLookup) ensureRouting(m *Manifest) {
	index.routingOnce.Do(func() {
		index.systemRoutingRow = -1
		index.smallSystemRoutingRow = -1
		metaCount := 0
		for _, ref := range m.Segments {
			if ref.Kind == SegmentMetadataHistoryRouting {
				metaCount++
			}
		}
		if metaCount > 0 {
			index.metadataRouting = make([]uint32, 0, metaCount)
		}
		for i, ref := range m.Segments {
			switch ref.Kind {
			case SegmentMetadataHistoryRouting:
				index.metadataRouting = append(index.metadataRouting, uint32(i))
			case SegmentAccountHistoryRouting:
				index.accountRouting = append(index.accountRouting, uint32(i))
			case SegmentStorageHistoryRouting:
				index.storageRouting = append(index.storageRouting, uint32(i))
			case SegmentAuxiliaryKVHistoryRouting:
				index.auxKVRouting = append(index.auxKVRouting, uint32(i))
			case SegmentSystemHistoryRouting:
				if index.systemRoutingRow == -1 {
					index.systemRoutingRow = int32(i)
				} else {
					index.systemRoutingRow = -2
				}
			case SegmentSmallSystemHistoryRouting:
				if index.smallSystemRoutingRow == -1 {
					index.smallSystemRoutingRow = int32(i)
				} else {
					index.smallSystemRoutingRow = -2
				}
			}
		}
		if len(index.metadataRouting) > 1 {
			slices.SortFunc(index.metadataRouting, func(a, b uint32) int {
				left, right := m.Segments[a].FromTxNum, m.Segments[b].FromTxNum
				if left < right {
					return -1
				}
				if left > right {
					return 1
				}
				return int(a) - int(b)
			})
		}
		if len(index.accountRouting) > 1 {
			slices.SortFunc(index.accountRouting, func(a, b uint32) int {
				left, right := m.Segments[a].FromTxNum, m.Segments[b].FromTxNum
				if left < right {
					return -1
				}
				if left > right {
					return 1
				}
				return int(a) - int(b)
			})
		}
		if len(index.storageRouting) > 1 {
			slices.SortFunc(index.storageRouting, func(a, b uint32) int {
				left, right := m.Segments[a].FromTxNum, m.Segments[b].FromTxNum
				if left < right {
					return -1
				}
				if left > right {
					return 1
				}
				return int(a) - int(b)
			})
		}
		if len(index.auxKVRouting) > 1 {
			slices.SortFunc(index.auxKVRouting, func(a, b uint32) int {
				left, right := m.Segments[a].FromTxNum, m.Segments[b].FromTxNum
				if left < right {
					return -1
				}
				if left > right {
					return 1
				}
				return int(a) - int(b)
			})
		}
	})
}

func manifestMetadataRoutingRows(m *Manifest) ([]uint32, bool) {
	if m == nil || m.lookup == nil {
		return nil, false
	}
	m.lookup.ensureRouting(m)
	return m.lookup.metadataRouting, true
}

func manifestAccountRoutingRows(m *Manifest) ([]uint32, bool) {
	if m == nil || m.lookup == nil {
		return nil, false
	}
	m.lookup.ensureRouting(m)
	return m.lookup.accountRouting, true
}

func manifestStorageRoutingRows(m *Manifest) ([]uint32, bool) {
	if m == nil || m.lookup == nil {
		return nil, false
	}
	m.lookup.ensureRouting(m)
	return m.lookup.storageRouting, true
}

func manifestAuxKVRoutingRows(m *Manifest) ([]uint32, bool) {
	if m == nil || m.lookup == nil {
		return nil, false
	}
	m.lookup.ensureRouting(m)
	return m.lookup.auxKVRouting, true
}

func manifestSystemRoutingRef(m *Manifest) (*SegmentRef, bool) {
	if m == nil {
		return nil, false
	}
	if m.lookup != nil {
		m.lookup.ensureRouting(m)
		if m.lookup.systemRoutingRow == -2 {
			return nil, true
		}
		if m.lookup.systemRoutingRow < 0 {
			return nil, false
		}
		return &m.Segments[m.lookup.systemRoutingRow], false
	}
	var found *SegmentRef
	for i := range m.Segments {
		if m.Segments[i].Kind == SegmentSystemHistoryRouting {
			if found != nil {
				return nil, true
			}
			found = &m.Segments[i]
		}
	}
	return found, false
}

func manifestSmallSystemRoutingRef(m *Manifest) (*SegmentRef, bool) {
	if m == nil {
		return nil, false
	}
	if m.lookup != nil {
		m.lookup.ensureRouting(m)
		if m.lookup.smallSystemRoutingRow == -2 {
			return nil, true
		}
		if m.lookup.smallSystemRoutingRow < 0 {
			return nil, false
		}
		return &m.Segments[m.lookup.smallSystemRoutingRow], false
	}
	var found *SegmentRef
	for i := range m.Segments {
		if m.Segments[i].Kind == SegmentSmallSystemHistoryRouting {
			if found != nil {
				return nil, true
			}
			found = &m.Segments[i]
		}
	}
	return found, false
}

func manifestAccountRoutingRef(m *Manifest, from, to uint64) (SegmentRef, bool) {
	if m == nil {
		return SegmentRef{}, false
	}
	if m.lookup != nil {
		m.lookup.ensureRouting(m)
		for _, row := range m.lookup.accountRouting {
			ref := m.Segments[row]
			if ref.ToTxNum >= from && ref.FromTxNum <= to {
				return ref, true
			}
		}
		return SegmentRef{}, false
	}
	for _, ref := range m.Segments {
		if ref.Kind == SegmentAccountHistoryRouting && ref.ToTxNum >= from && ref.FromTxNum <= to {
			return ref, true
		}
	}
	return SegmentRef{}, false
}

// manifestTxRangeHistoryRows returns the manifest row indices of visible
// state-domain-change history segments sorted by ascending FromTxNum, plus
// whether their [FromTxNum, ToTxNum] intervals are strictly disjoint.
func manifestTxRangeHistoryRows(m *Manifest) ([]uint32, bool, bool) {
	if m == nil || m.lookup == nil {
		return nil, false, false
	}
	index := m.lookup
	index.txRangeHistoryOnce.Do(func() {
		count := 0
		for _, ref := range m.Segments {
			if ref.Dataset == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory &&
				ref.ToTxNum >= m.VisibleTxStart && ref.FromTxNum <= m.VisibleTxEnd {
				count++
			}
		}
		if count == 0 {
			index.txRangeHistoryDisjoint = true
			return
		}
		rows := make([]uint32, 0, count)
		for i, ref := range m.Segments {
			if ref.Dataset == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory &&
				ref.ToTxNum >= m.VisibleTxStart && ref.FromTxNum <= m.VisibleTxEnd {
				rows = append(rows, uint32(i))
			}
		}
		slices.SortFunc(rows, func(a, b uint32) int {
			left, right := m.Segments[a], m.Segments[b]
			if left.FromTxNum < right.FromTxNum {
				return -1
			}
			if left.FromTxNum > right.FromTxNum {
				return 1
			}
			if left.ToTxNum < right.ToTxNum {
				return -1
			}
			if left.ToTxNum > right.ToTxNum {
				return 1
			}
			return int(a) - int(b)
		})
		disjoint := true
		for i, row := range rows {
			ref := m.Segments[row]
			if ref.ToTxNum < ref.FromTxNum {
				disjoint = false
				break
			}
			if i > 0 && ref.FromTxNum <= m.Segments[rows[i-1]].ToTxNum {
				disjoint = false
				break
			}
		}
		index.txRangeHistory = rows
		index.txRangeHistoryDisjoint = disjoint
	})
	return index.txRangeHistory, index.txRangeHistoryDisjoint, true
}

func manifestChainIndexRows(m *Manifest) ([]uint32, bool) {
	if m == nil || m.lookup == nil {
		return nil, false
	}
	index := m.lookup
	index.chainIndexOnce.Do(func() {
		var rows []uint32
		for i, ref := range m.Segments {
			if ref.Kind == SegmentChainIndex && ref.normalizedDataset() == SegmentDatasetChainFreezer {
				rows = append(rows, uint32(i))
			}
		}
		if len(rows) > 1 {
			slices.SortFunc(rows, func(a, b uint32) int {
				left, right := m.Segments[a], m.Segments[b]
				if left.ToTxNum != right.ToTxNum {
					if left.ToTxNum > right.ToTxNum {
						return -1
					}
					return 1
				}
				if left.FromTxNum != right.FromTxNum {
					if left.FromTxNum > right.FromTxNum {
						return -1
					}
					return 1
				}
				if left.Path < right.Path {
					return -1
				}
				if left.Path > right.Path {
					return 1
				}
				return 0
			})
		}
		index.chainIndex = rows
	})
	return index.chainIndex, true
}
