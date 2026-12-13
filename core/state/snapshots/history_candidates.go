package snapshots

import (
	"context"
	"sort"

	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// The immutable manifest owns these identities. No decoded file bytes or
// absence proofs survive a request. Bound the additional table independently
// of the general path index (roughly 50 MiB at the source limit).
const historyCandidateMaxSources = 1 << 18

type historySource struct {
	row    uint32
	id     [32]byte
	paired bool
}

type historySourceTable struct {
	sources         []historySource // original manifest order, including legacy sources
	byID            map[[32]byte]uint32
	sortedByTx      bool
	coldMaxComputed bool
	hasCold         bool
	coldMaxTx       uint64
}

func manifestHistorySources(m *Manifest) *historySourceTable {
	if m == nil || m.lookup == nil {
		return nil
	}
	m.lookup.historyOnce.Do(func() {
		n := 0
		for _, h := range m.Segments {
			if h.Kind == SegmentHistory && h.normalizedDataset() == SegmentDatasetStateDomainChange {
				n++
			}
		}
		if n > historyCandidateMaxSources {
			return
		}
		t := &historySourceTable{
			sources:         make([]historySource, 0, n),
			byID:            make(map[[32]byte]uint32, n),
			sortedByTx:      true,
			coldMaxComputed: true,
		}
		cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
		var prevTo uint64
		for row, h := range m.Segments {
			if h.Kind != SegmentHistory || h.normalizedDataset() != SegmentDatasetStateDomainChange {
				continue
			}
			t.hasCold = true
			if h.ToTxNum > t.coldMaxTx {
				t.coldMaxTx = h.ToTxNum
			}
			if h.ToTxNum < h.FromTxNum || (len(t.sources) > 0 && h.FromTxNum <= prevTo) {
				t.sortedByTx = false
			}
			prevTo = h.ToTxNum
			s := historySource{row: uint32(row)}
			if a, ok := cfg.HistoryAccessorRef(m, h); ok {
				s.id, s.paired = systemHistoryRoutingPairID(h, a), true
				if _, duplicate := t.byID[s.id]; duplicate {
					return
				}
				t.byID[s.id] = uint32(len(t.sources))
			}
			t.sources = append(t.sources, s)
		}
		m.lookup.history = t
	})
	return m.lookup.history
}

func (t *historySourceTable) txWindow(m *Manifest, from, to uint64) (lo, hi int) {
	if t == nil || len(t.sources) == 0 {
		return 0, 0
	}
	if !t.sortedByTx {
		return 0, len(t.sources)
	}
	lo = sort.Search(len(t.sources), func(i int) bool {
		return m.Segments[t.sources[i].row].ToTxNum >= from
	})
	if lo >= len(t.sources) {
		return len(t.sources), len(t.sources)
	}
	hi = lo + sort.Search(len(t.sources)-lo, func(i int) bool {
		return m.Segments[t.sources[lo+i].row].FromTxNum > to
	})
	return lo, hi
}

type historyCandidateQuery struct {
	query            StateHistoryQuery
	lookup           []byte
	accountBound     uint64
	accountFound     bool
	storageHash      [storageRoutingKeyHashBytes]byte
	storageHashValid bool
	auxKVHash        [hashedRoutingKeyHashBytes]byte
	auxKVHashValid   bool
}

const historyCandidatePlanBytes = 16 << 20

type historyCandidateCursor struct {
	lookup []byte
	rows   []uint32
	pos    int
}

type historyCandidatePlan struct {
	table    *historySourceTable
	cursors  []historyCandidateCursor
	fallback []historySource
	pos      int
}

// Coverage and the route-column -> manifest-row translation do not depend on
// the requested key. Compile them once for the whole batch, after authenticating
// this request's route. A new plan never borrows another request's proof.
type historyCandidateRoute struct {
	unknown []uint32
	rows    []uint32 // table index + 1; zero is outside/unknown
}

type historyCandidateRoutes map[*systemHistoryRouting]*historyCandidateRoute

type historyCandidatePlanOptions struct {
	hasWindow          bool
	winLo              int
	winHi              int
	prefetchFrom       uint64
	prefetchTo         uint64
	ensureBroad        func() (*systemHistoryRouting, error)
	deferRoutingErrors bool
	auxKV              *auxKVHistoryRoutingSet
}

func newHistoryCandidatePlan(ctx context.Context, dir string, m *Manifest, from, to uint64, queries []historyCandidateQuery, broad, small *systemHistoryRouting, account *accountHistoryRoutingSet, metadata *metadataHistoryRoutingReader) (*historyCandidatePlan, error) {
	return newHistoryCandidatePlanInWindow(ctx, dir, m, from, to, queries, broad, small, account, nil, metadata, historyCandidatePlanOptions{})
}

func newHistoryCandidatePlanWithStorage(ctx context.Context, dir string, m *Manifest, from, to uint64, queries []historyCandidateQuery, broad, small *systemHistoryRouting, account *accountHistoryRoutingSet, storage *storageHistoryRoutingSet, metadata *metadataHistoryRoutingReader) (*historyCandidatePlan, error) {
	return newHistoryCandidatePlanInWindow(ctx, dir, m, from, to, queries, broad, small, account, storage, metadata, historyCandidatePlanOptions{})
}

func newHistoryCandidatePlanInWindow(ctx context.Context, dir string, m *Manifest, from, to uint64, queries []historyCandidateQuery, broad, small *systemHistoryRouting, account *accountHistoryRoutingSet, storage *storageHistoryRoutingSet, metadata *metadataHistoryRoutingReader, opts historyCandidatePlanOptions) (*historyCandidatePlan, error) {
	p := &historyCandidatePlan{table: manifestHistorySources(m)}
	routes := make(historyCandidateRoutes, 2)
	used := 0
	if p.table != nil && len(queries) <= 256 {
		for _, q := range queries {
			candidates, err := historyCandidatesInWindow(ctx, dir, m, from, to, []historyCandidateQuery{q}, broad, small, account, storage, metadata, routes, opts)
			if err != nil {
				return nil, err
			}
			used += len(candidates)*4 + len(q.lookup) + 64
			if used > historyCandidatePlanBytes {
				p.cursors = nil
				break
			}
			cursor := historyCandidateCursor{lookup: q.lookup, rows: make([]uint32, len(candidates))}
			for i, candidate := range candidates {
				cursor.rows[i] = candidate.row
			}
			p.cursors = append(p.cursors, cursor)
		}
		if len(p.cursors) == len(queries) {
			return p, nil
		}
	}
	var err error
	p.fallback, err = historyCandidatesInWindow(ctx, dir, m, from, to, queries, broad, small, account, storage, metadata, routes, opts)
	return p, err
}

// Merge only still-unresolved key cursors. A key changed in every source must
// stop contributing candidates immediately after its first authoritative hit;
// a static union would keep walking the entire catalog for a different absent key.
func (p *historyCandidatePlan) next(active func([]byte) bool) (historySource, bool) {
	if p.fallback != nil {
		if p.pos == len(p.fallback) {
			return historySource{}, false
		}
		s := p.fallback[p.pos]
		p.pos++
		return s, true
	}
	row, found := uint32(0), false
	for i := range p.cursors {
		c := &p.cursors[i]
		if c.pos == len(c.rows) || !active(c.lookup) {
			continue
		}
		if !found || c.rows[c.pos] < row {
			row, found = c.rows[c.pos], true
		}
	}
	if !found {
		return historySource{}, false
	}
	for i := range p.cursors {
		c := &p.cursors[i]
		if c.pos < len(c.rows) && c.rows[c.pos] == row {
			c.pos++
		}
	}
	i := sort.Search(len(p.table.sources), func(i int) bool { return p.table.sources[i].row >= row })
	return p.table.sources[i], true
}

// Compile inverted memberships into a union of possible sources. Uncovered,
// replaced, unsupported and unreadable auxiliary proofs always remain possible.
// The authoritative loop below still authenticates files and resolves rows in
// manifest order; a candidate is never an answer.
func historyCandidates(ctx context.Context, dir string, m *Manifest, from, to uint64, queries []historyCandidateQuery, broad, small *systemHistoryRouting, account *accountHistoryRoutingSet, metadata *metadataHistoryRoutingReader) ([]historySource, error) {
	return historyCandidatesWithRoutes(ctx, dir, m, from, to, queries, broad, small, account, nil, metadata, make(historyCandidateRoutes, 2))
}

func historyCandidatesWithRoutes(ctx context.Context, dir string, m *Manifest, from, to uint64, queries []historyCandidateQuery, broad, small *systemHistoryRouting, account *accountHistoryRoutingSet, storage *storageHistoryRoutingSet, metadata *metadataHistoryRoutingReader, routes historyCandidateRoutes) ([]historySource, error) {
	return historyCandidatesInWindow(ctx, dir, m, from, to, queries, broad, small, account, storage, metadata, routes, historyCandidatePlanOptions{})
}

func historyCandidatesInWindow(ctx context.Context, dir string, m *Manifest, from, to uint64, queries []historyCandidateQuery, broad, small *systemHistoryRouting, account *accountHistoryRoutingSet, storage *storageHistoryRoutingSet, metadata *metadataHistoryRoutingReader, routes historyCandidateRoutes, opts historyCandidatePlanOptions) ([]historySource, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	t := manifestHistorySources(m)
	if t == nil {
		var out []historySource
		for i, h := range m.Segments {
			if h.Kind == SegmentHistory && h.normalizedDataset() == SegmentDatasetStateDomainChange && h.ToTxNum >= from && h.FromTxNum <= to {
				out = append(out, historySource{row: uint32(i)})
			}
		}
		return out, nil
	}
	var lo, hi int
	if opts.hasWindow {
		lo, hi = opts.winLo, opts.winHi
	} else {
		lo, hi = t.txWindow(m, from, to)
	}
	if lo >= hi {
		return nil, contextError(ctx)
	}
	window := t.sources[lo:hi]
	possible := make([]bool, len(window))
	inside := func(rel int) bool {
		if t.sortedByTx {
			return true
		}
		h := m.Segments[window[rel].row]
		return h.ToTxNum >= from && h.FromTxNum <= to
	}
	broadAttempted := broad != nil
	resolveBroad := func() (*systemHistoryRouting, error) {
		if broad != nil || broadAttempted || opts.ensureBroad == nil {
			return broad, nil
		}
		broadAttempted = true
		loaded, err := opts.ensureBroad()
		if err != nil {
			if contextError(ctx) != nil {
				return nil, err
			}
			// Defer non-context broad routing errors to demand order in the
			// authoritative loop so an earlier resolved key never exposes an
			// unreadable broad routing object.
			return nil, nil
		}
		broad = loaded
		return broad, nil
	}
	// Build unknown columns once per authenticated route, rather than doing a
	// source membership lookup for every key at every manifest row.
	addRoute := func(r *systemHistoryRouting, key []byte) bool {
		if r == nil || contractStorageHistoryRoutingKey(key) && !r.storagePrefixes {
			return false
		}
		key = normalizedHistoryRoutingKey(key)
		if r.selection != nil && !r.selection[string(key)] {
			return false
		}
		compiled, ok := routes[r]
		if !ok {
			compiled = &historyCandidateRoute{rows: make([]uint32, len(r.sources))}
			for rel, s := range window {
				if !inside(rel) {
					continue
				}
				column, covered := r.columns[s.id]
				if !s.paired || !covered || column < 0 || column >= len(r.sources) || r.sources[column] != s.id {
					compiled.unknown = append(compiled.unknown, uint32(rel))
				} else {
					compiled.rows[column] = uint32(rel + 1)
				}
			}
			routes[r] = compiled
		}
		for _, rel := range compiled.unknown {
			possible[rel] = true
		}
		members := r.keys[string(key)]
		if len(members) > 0 {
			systemHistoryMembersIterate(members, func(column int) {
				if rel := compiled.rows[column]; rel != 0 {
					possible[rel-1] = true
				}
			})
		}
		return true
	}
	if metadata != nil && metadata.count() > 0 {
		for _, q := range queries {
			if q.query.Domain == kvdomains.ContractMetadata && metadataRoutingKey(q.lookup) {
				pFrom, pTo := from, to
				if opts.hasWindow && opts.prefetchTo >= opts.prefetchFrom {
					pFrom, pTo = opts.prefetchFrom, opts.prefetchTo
				}
				metadata.prefetchRange(ctx, dir, pFrom, pTo)
				break
			}
		}
	}
	for _, q := range queries {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		if smallSystemHistoryRoutingQuery(q.query) && addRoute(small, q.lookup) {
			continue
		}
		useStorage := storage != nil && len(storage.shards) > 0 && storageRoutingQuery(q.query)
		if !useStorage && systemHistoryRoutingQuery(q.query) && q.query.Domain != kvdomains.ContractMetadata {
			if broad == nil && opts.ensureBroad != nil {
				if _, err := resolveBroad(); err != nil {
					return nil, err
				}
			}
			if addRoute(broad, q.lookup) {
				continue
			}
		}
		useAccount := account != nil && len(account.shards) > 0 && accountRoutingQuery(q.query)
		var acctScan accountShardScanCursor
		if useAccount {
			acctScan = account.newScanCursor(q.lookup, t.sortedByTx)
			acctScan.deferErrors = opts.deferRoutingErrors
		}
		var storScan storageShardScanCursor
		if useStorage {
			if q.storageHashValid {
				storScan = storage.newScanCursorWithHash(q.storageHash, t.sortedByTx)
			} else {
				storScan = storage.newScanCursor(q.lookup, t.sortedByTx)
			}
			storScan.deferErrors = opts.deferRoutingErrors
		}
		useAuxKV := opts.auxKV != nil && len(opts.auxKV.shards) > 0 && auxKVRoutingQuery(q.query)
		var auxScan auxKVShardScanCursor
		if useAuxKV {
			if q.auxKVHashValid {
				auxScan = opts.auxKV.newScanCursorWithHash(q.auxKVHash, t.sortedByTx)
			} else {
				auxScan = opts.auxKV.newScanCursor(q.lookup, t.sortedByTx)
			}
			auxScan.deferErrors = opts.deferRoutingErrors
		}
		useMetadata := q.query.Domain == kvdomains.ContractMetadata && metadataRoutingKey(q.lookup)
		var metaScan metadataShardScanCursor
		if useMetadata && metadata != nil {
			metaScan = metadata.newScanCursor(dir, t.sortedByTx)
		}
		for rel, s := range window {
			if possible[rel] || !inside(rel) {
				continue
			}
			if rel%256 == 0 {
				if err := contextError(ctx); err != nil {
					return nil, err
				}
			}
			h := m.Segments[s.row]
			if useAccount && s.paired {
				skip, err := acctScan.canSkip(ctx, h, s.id, from)
				if err != nil {
					return nil, err
				}
				if skip {
					continue
				}
			}
			if useStorage && s.paired {
				skip, covered, err := storScan.canSkip(ctx, h, s.id, from)
				if err != nil {
					return nil, err
				}
				if covered {
					if skip {
						continue
					}
				} else {
					b, bErr := resolveBroad()
					if bErr != nil {
						return nil, bErr
					}
					if b != nil {
						if col, ok := b.columns[s.id]; ok && !b.mayContain(col, q.lookup) {
							continue
						}
					}
				}
			}
			if useAuxKV && s.paired {
				skip, covered, err := auxScan.canSkip(ctx, h, s.id, from)
				if err != nil {
					return nil, err
				}
				if covered && skip {
					continue
				}
			}
			if useMetadata && s.paired {
				f, covered, err := metaScan.source(ctx, h, s.id)
				if err == nil && covered && !f.mayContain(q.lookup) {
					continue
				}
				// Defer an unreadable page to demand order. Speculation must not
				// expose an error belonging only to a later unneeded source.
				if err == nil && !covered {
					b, bErr := resolveBroad()
					if bErr != nil {
						return nil, bErr
					}
					if b != nil {
						if col, ok := b.columns[s.id]; ok && !b.mayContain(col, q.lookup) {
							continue
						}
					}
				}
			}
			possible[rel] = true
		}
	}
	out := make([]historySource, 0)
	for rel, s := range window {
		if possible[rel] {
			out = append(out, s)
		}
	}
	return out, contextError(ctx)
}
