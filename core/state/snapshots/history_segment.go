package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const StateDomainChangeSegmentVersion = 1

type StateDomainChangeSegment struct {
	Version   uint32                     `json:"version"`
	Dataset   SegmentDataset             `json:"dataset"`
	Kind      SegmentKind                `json:"kind"`
	FromTxNum uint64                     `json:"fromTxNum"`
	ToTxNum   uint64                     `json:"toTxNum"`
	TxRanges  []*rawdb.StateTxRange      `json:"txRanges,omitempty"`
	Changes   []*rawdb.StateDomainChange `json:"changes"`
}

type RestoreStateDomainHistoryResult struct {
	FromTxNum        uint64
	ToTxNum          uint64
	ChangesRestored  uint64
	TxRangesRestored uint64
}

func BuildStateDomainChangeHistorySegmentFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) (SegmentRef, error) {
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTxNum, toTxNum, relPath)
	if err != nil {
		return SegmentRef{}, err
	}
	if len(refs) == 0 {
		return SegmentRef{}, errors.New("snapshots: state-domain-change builder produced no segment")
	}
	return refs[0], nil
}

func BuildStateDomainChangeHistorySegmentsFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string) ([]SegmentRef, error) {
	return buildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTxNum, toTxNum, relPath, nil)
}

// BuildStateDomainChangeHistorySegmentsFromDBByBlockRange is the production
// cold-builder entry point. The tx range remains the authoritative segment
// identity, while the corresponding block range lets physical hot-history
// iterators seek directly to their first input row.
func BuildStateDomainChangeHistorySegmentsFromDBByBlockRange(db ethdb.Iteratee, dir string, fromTxNum, toTxNum, fromBlock, toBlock uint64, relPath string) ([]SegmentRef, error) {
	if toBlock < fromBlock {
		return nil, fmt.Errorf("snapshots: state-domain-change block range [%d,%d] is inverted", fromBlock, toBlock)
	}
	return buildStateDomainChangeHistorySegmentsFromDB(db, dir, fromTxNum, toTxNum, relPath, &stateDomainChangeHistoryBlockRange{
		from: fromBlock,
		to:   toBlock,
	})
}

func buildStateDomainChangeHistorySegmentsFromDB(db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string, blockRange *stateDomainChangeHistoryBlockRange) ([]SegmentRef, error) {
	return buildStateDomainChangeHistorySegmentsFromDBContext(context.Background(), db, dir, fromTxNum, toTxNum, relPath, blockRange)
}

func buildStateDomainChangeHistorySegmentsFromDBContext(ctx context.Context, db ethdb.Iteratee, dir string, fromTxNum, toTxNum uint64, relPath string, blockRange *stateDomainChangeHistoryBlockRange) ([]SegmentRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	historyView, releaseHistoryView, viewErr := rawdb.AcquireStateHistoryReadView(db)
	if viewErr != nil {
		return nil, viewErr
	}
	defer func() { _ = releaseHistoryView() }()
	db = historyView
	if db == nil {
		return nil, errors.New("snapshots: nil database")
	}
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok || cfg.IterateHotHistoryTxRangeChanges == nil || cfg.IterateHotHistoryTxRanges == nil {
		return nil, errors.New("snapshots: missing state-domain history iterators")
	}
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
		Path:      relPath,
	}
	if isStateDomainChangeBinarySegmentPath(relPath) {
		result, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContext(ctx, db, dir, ref, cfg, etl.Options{}, blockRange)
		if err != nil {
			return nil, err
		}
		return result.refs, nil
	}

	var changes []*rawdb.StateDomainChange
	if err := iterateStateDomainChangeHistoryChanges(db, cfg, fromTxNum, toTxNum, blockRange, func(change *rawdb.StateDomainChange) (bool, error) {
		changes = append(changes, cloneStateDomainChangeForSegment(change))
		return true, nil
	}); err != nil {
		return nil, err
	}
	var txRanges []*rawdb.StateTxRange
	if err := iterateStateDomainChangeHistorySourceTxRanges(db, cfg, blockRange, func(row *rawdb.StateTxRange) (bool, error) {
		if row.EndTxNum < fromTxNum || row.BeginTxNum > toTxNum {
			return true, nil
		}
		txRanges = append(txRanges, cloneStateTxRangeForSegment(row))
		return true, nil
	}); err != nil {
		return nil, err
	}
	var localScope *pendingOutputScope
	writeCtx := ctx
	if pendingOutputScopeFromContext(ctx) == nil {
		localScope = newPendingOutputScope(dir)
		writeCtx = withExistingPendingOutputScope(ctx, localScope)
	}
	segRef, err := writeStateDomainChangeSegmentContext(writeCtx, dir, ref, changes, txRanges)
	if err != nil {
		if localScope != nil {
			created := localScope.ReleaseForCleanup()
			queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, nil, created...)
		}
		return nil, err
	}
	if localScope != nil {
		localScope.Release()
	}
	return []SegmentRef{segRef}, nil
}

func WriteStateDomainChangeSegment(dir string, ref SegmentRef, changes []*rawdb.StateDomainChange, txRanges ...[]*rawdb.StateTxRange) (SegmentRef, error) {
	return writeStateDomainChangeSegmentContext(context.Background(), dir, ref, changes, txRanges...)
}

func writeStateDomainChangeSegmentContext(ctx context.Context, dir string, ref SegmentRef, changes []*rawdb.StateDomainChange, txRanges ...[]*rawdb.StateTxRange) (SegmentRef, error) {
	if ref.Kind == "" {
		ref.Kind = SegmentHistory
	}
	if ref.Dataset == "" {
		ref.Dataset = SegmentDatasetStateDomainChange
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return SegmentRef{}, err
	}
	seg := &StateDomainChangeSegment{
		Version:   StateDomainChangeSegmentVersion,
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: ref.FromTxNum,
		ToTxNum:   ref.ToTxNum,
		TxRanges:  normalizeStateTxRangesForSegment(firstStateTxRangeSet(txRanges)),
		Changes:   normalizeStateDomainChanges(changes),
	}
	if err := seg.Validate(); err != nil {
		return SegmentRef{}, err
	}
	data, err := json.Marshal(seg)
	if err != nil {
		return SegmentRef{}, err
	}
	sum := sha256.Sum256(data)
	ref.Size = uint64(len(data))
	ref.Checksum = "sha256:" + hex.EncodeToString(sum[:])

	abs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return SegmentRef{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return SegmentRef{}, err
	}
	if err := tmp.Close(); err != nil {
		return SegmentRef{}, err
	}
	ownerScope := pendingOutputScopeFromContext(ctx)
	if outcome, err := installImmutableSnapshotFile(dir, ref.Path, tmpName, ref.Size, ref.Checksum, ownerScope); err != nil {
		if outcome.Created {
			if ownerScope == nil {
				queueOrReclaimUnreferencedBuiltOutcome(ctx, dir, nil, ref, outcome)
			}
			return ref, err
		}
		return SegmentRef{}, err
	}
	return ref, nil
}

func OpenStateDomainChangeSegment(dir string, ref SegmentRef) (*StateDomainChangeSegment, error) {
	return openStateDomainChangeSegmentBound(dir, nil, ref, false)
}

func openStateDomainChangeSegmentBound(dir string, rootBinding *authenticatedSnapshotRootBinding, ref SegmentRef, requireChecksum bool) (*StateDomainChangeSegment, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return nil, fmt.Errorf("snapshots: segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, err
	}
	if isStateDomainChangeBinarySegmentPath(ref.Path) {
		changes, txRanges, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, ref)
		if err != nil {
			return nil, err
		}
		if rootBinding != nil {
			if err := rootBinding.verify(ref.Path); err != nil {
				return nil, err
			}
		}
		return &StateDomainChangeSegment{
			Version:   StateDomainChangeSegmentVersion,
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: ref.FromTxNum,
			ToTxNum:   ref.ToTxNum,
			TxRanges:  txRanges,
			Changes:   changes,
		}, nil
	}
	if requireChecksum && strings.TrimSpace(ref.Checksum) == "" {
		return nil, fmt.Errorf("snapshots: segment %q missing required checksum", ref.Path)
	}
	var binding authenticatedSnapshotRootBinding
	if rootBinding != nil {
		binding = *rootBinding
	} else {
		var err error
		binding, err = captureAuthenticatedSnapshotRootBinding(dir)
		if err != nil {
			return nil, err
		}
	}
	f, normRel, physPath, preStat, err := openSnapshotRegularFileStrictBound(binding, ref.Path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	preFP := snapshotFileFingerprint(preStat)
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	if ref.Size != 0 && uint64(len(data)) != ref.Size {
		return nil, fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, len(data), ref.Size)
	}
	if ref.Checksum != "" {
		sum := sha256.Sum256(data)
		if got := "sha256:" + hex.EncodeToString(sum[:]); got != ref.Checksum {
			return nil, fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, got, ref.Checksum)
		}
	}
	if err := verifyAuthenticatedOpenFileUnchanged(f, preStat, preFP, ref.Path); err != nil {
		return nil, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(binding.canonRoot, normRel, physPath, preStat, ref.Path); err != nil {
		return nil, err
	}
	if err := binding.verify(ref.Path); err != nil {
		return nil, err
	}
	var seg StateDomainChangeSegment
	if err := json.Unmarshal(data, &seg); err != nil {
		return nil, err
	}
	if err := seg.Validate(); err != nil {
		return nil, err
	}
	if seg.FromTxNum != ref.FromTxNum || seg.ToTxNum != ref.ToTxNum {
		return nil, fmt.Errorf("snapshots: segment %q range [%d,%d], want [%d,%d]", ref.Path, seg.FromTxNum, seg.ToTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	return &seg, nil
}

func CheckStateDomainChangeIndexSegment(dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinaryIndex(dir, ref)
}

func CheckStateDomainChangeAccessorSegment(dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinaryAccessor(dir, ref)
}

func CheckStateDomainChangeAccessorSegmentContext(ctx context.Context, dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinaryAccessorContext(ctx, dir, ref)
}

func CheckStateDomainChangeSegment(dir string, ref SegmentRef) error {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if isStateDomainChangeBinarySegmentPath(ref.Path) {
		return checkStateDomainChangeBinarySegment(dir, ref)
	}
	_, err := OpenStateDomainChangeSegment(dir, ref)
	return err
}

func openStateDomainChangeHistoryChanges(dir string, ref SegmentRef) ([]*rawdb.StateDomainChange, error) {
	seg, err := OpenStateDomainChangeSegment(dir, ref)
	if err != nil {
		return nil, err
	}
	out := make([]*rawdb.StateDomainChange, 0, len(seg.Changes))
	for _, change := range seg.Changes {
		out = append(out, cloneStateDomainChangeForSegment(change))
	}
	return out, nil
}

func (m *Manager) IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if m == nil {
		return nil
	}
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	manifest, err := m.currentManifest()
	if err != nil {
		return err
	}
	if manifest == nil {
		return nil
	}
	for _, ref := range manifest.Segments {
		if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory || ref.ToTxNum < fromTxNum || ref.FromTxNum > toTxNum {
			continue
		}
		cfg, ok := DefaultDomainRegistry().ConfigForRef(ref)
		if !ok || (cfg.IterateHistoryRange == nil && cfg.ReadHistoryRange == nil) {
			return fmt.Errorf("snapshots: no history range reader registered for %s", ref.normalizedDataset())
		}
		if cfg.IterateHistoryRange != nil {
			stop := false
			if err := cfg.IterateHistoryRange(m.dir, manifest, ref, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
				cont, err := fn(cloneStateDomainChangeForSegment(change))
				if err != nil {
					return false, err
				}
				if !cont {
					stop = true
					return false, nil
				}
				return true, nil
			}); err != nil {
				return err
			}
			if stop {
				return nil
			}
			continue
		}
		changes, err := cfg.ReadHistoryRange(m.dir, manifest, ref, fromTxNum, toTxNum)
		if err != nil {
			return err
		}
		for _, change := range changes {
			cont, err := fn(cloneStateDomainChangeForSegment(change))
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
	}
	return nil
}

func (m *Manager) IterateStateDomainChangesByKey(fromTxNum, toTxNum uint64, flatDomain rawdb.StateFlatDomain, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if m == nil {
		return nil
	}
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	manifest, err := m.currentManifest()
	if err != nil {
		return err
	}
	if manifest == nil {
		return nil
	}
	lookupKey := stateDomainChangeBinaryAccessorLookupKey(flatDomain, owner, generation, domain, logicalKey)
	match := func(change *rawdb.StateDomainChange) bool {
		return stateDomainChangeMatchesAccessorLookup(change, flatDomain, owner, generation, domain, logicalKey)
	}
	for _, ref := range manifest.Segments {
		if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory || ref.ToTxNum < fromTxNum || ref.FromTxNum > toTxNum {
			continue
		}
		cfg, ok := DefaultDomainRegistry().ConfigForRef(ref)
		if !ok || (cfg.IterateHistoryByKey == nil && cfg.ReadHistoryByKey == nil) {
			return fmt.Errorf("snapshots: no history key reader registered for %s", ref.normalizedDataset())
		}
		if cfg.IterateHistoryByKey != nil {
			stop := false
			if err := cfg.IterateHistoryByKey(m.dir, manifest, ref, lookupKey, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
				if !match(change) {
					return true, nil
				}
				cont, err := fn(cloneStateDomainChangeForSegment(change))
				if err != nil {
					return false, err
				}
				if !cont {
					stop = true
					return false, nil
				}
				return true, nil
			}); err != nil {
				return err
			}
			if stop {
				return nil
			}
			continue
		}
		changes, err := cfg.ReadHistoryByKey(m.dir, manifest, ref, lookupKey, fromTxNum, toTxNum)
		if err != nil {
			return err
		}
		for _, change := range changes {
			if !match(change) {
				continue
			}
			cont, err := fn(cloneStateDomainChangeForSegment(change))
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
	}
	return nil
}

// FirstStateDomainChangesByKeysContext returns the earliest matching change in
// the requested transaction range for every logical key. Binary history files
// are opened once per segment for the entire batch; this is the primary archive
// read path used when loading the many dynamic properties required by eth_call.
func (m *Manager) FirstStateDomainChangesByKeysContext(ctx context.Context, fromTxNum, toTxNum uint64, flatDomain rawdb.StateFlatDomain, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKeys [][]byte) (map[string]*rawdb.StateDomainChange, error) {
	queries := make([]StateHistoryQuery, len(logicalKeys))
	for i, key := range logicalKeys {
		queries[i] = StateHistoryQuery{flatDomain, owner, generation, domain, key}
	}
	changes, err := m.FirstStateDomainChangesContext(ctx, fromTxNum, toTxNum, queries)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*rawdb.StateDomainChange, len(logicalKeys))
	for i, change := range changes {
		if change != nil {
			out[string(logicalKeys[i])] = change
		}
	}
	return out, nil
}

// StateHistoryQuery identifies one physical logical state key. A mixed batch
// shares each authenticated segment/accessor open across owners and domains.
// Results are positional; nil proves no change in the requested closed range.
type StateHistoryQuery struct {
	FlatDomain rawdb.StateFlatDomain
	Owner      common.Address
	Generation uint64
	Domain     kvdomains.KVDomain
	Key        []byte
}

type coldHistoryQueryEntry struct {
	query             StateHistoryQuery
	lookup            []byte
	indices           []int
	first             *rawdb.StateDomainChange
	accountBound      uint64
	accountBoundFound bool
	storageHash       [storageRoutingKeyHashBytes]byte
	storageHashValid  bool
	auxKVHash         [hashedRoutingKeyHashBytes]byte
	auxKVHashValid    bool
}

func (e *coldHistoryQueryEntry) storageKeyHash() [storageRoutingKeyHashBytes]byte {
	if !e.storageHashValid {
		e.storageHash = storageHistoryRoutingKeyHash(e.lookup)
		e.storageHashValid = true
	}
	return e.storageHash
}

func (e *coldHistoryQueryEntry) storageKeyHashWith(h hash.Hash) [storageRoutingKeyHashBytes]byte {
	if !e.storageHashValid {
		e.storageHash = storageHistoryRoutingKeyHashWith(h, e.lookup)
		e.storageHashValid = true
	}
	return e.storageHash
}

func (e *coldHistoryQueryEntry) auxKVKeyHash() [hashedRoutingKeyHashBytes]byte {
	if !e.auxKVHashValid {
		e.auxKVHash = auxKVHistoryRoutingKeyHash(e.lookup)
		e.auxKVHashValid = true
	}
	return e.auxKVHash
}

func (e *coldHistoryQueryEntry) auxKVKeyHashWith(h hash.Hash) [hashedRoutingKeyHashBytes]byte {
	if !e.auxKVHashValid {
		e.auxKVHash = auxKVHistoryRoutingKeyHashWith(h, e.lookup)
		e.auxKVHashValid = true
	}
	return e.auxKVHash
}

func (m *Manager) FirstStateDomainChangesContext(ctx context.Context, fromTxNum, toTxNum uint64, queries []StateHistoryQuery) ([]*rawdb.StateDomainChange, error) {
	out := make([]*rawdb.StateDomainChange, len(queries))
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if m == nil || len(queries) == 0 {
		return out, nil
	}
	if !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	epoch := m.historyResetEpoch.Load()
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return out, err
	}
	entries := make([]*coldHistoryQueryEntry, 0, len(queries))
	byLookup := make(map[string]*coldHistoryQueryEntry, len(queries))
	for i, query := range queries {
		switch query.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest, rawdb.StateFlatDomainKVGeneration:
		case rawdb.StateFlatDomainKVLatest:
			if !kvdomains.IsRegistered(query.Domain) {
				return nil, fmt.Errorf("snapshots: unknown history KV domain %d", query.Domain)
			}
		default:
			return nil, fmt.Errorf("snapshots: unknown history flat domain %d", query.FlatDomain)
		}
		lookup := stateDomainChangeBinaryAccessorLookupKey(query.FlatDomain, query.Owner, query.Generation, query.Domain, query.Key)
		entry := byLookup[string(lookup)]
		// Accessors omit the address prefix, while the authoritative match
		// predicate retains it. Do not merge two different full owners merely
		// because they encode the same AccountID. Advisory callers can retry
		// those unusual identities through independent demand reads.
		if entry != nil && entry.query.Owner != query.Owner {
			return nil, errors.New("snapshots: mixed history batch contains aliased owners")
		}
		if entry == nil {
			query.Key = append([]byte(nil), query.Key...)
			entry = &coldHistoryQueryEntry{query: query, lookup: lookup}
			entries = append(entries, entry)
			byLookup[string(lookup)] = entry
		}
		entry.indices = append(entry.indices, i)
	}
	if cache := m.getColdRangeCache(); cache != nil {
		coldMaxTx, rawColdMaxTx, hasContiguousCold := contiguousStateDomainHistoryEndTx(manifest)
		var (
			cacheGen uint64
			cacheOK  bool
		)
		if hasContiguousCold {
			cacheGen, cacheOK = cache.ensureEpochBound(manifest.HistoryStagingResetEpoch, manifest.VisibleTxStart, coldMaxTx, epoch)
		} else {
			cache.Reset()
		}
		hasUncoveredColdGap := rawColdMaxTx > coldMaxTx && toTxNum > coldMaxTx
		if (!hasContiguousCold && rawColdMaxTx > 0) || (hasContiguousCold && (!cacheOK || hasUncoveredColdGap)) {
			groupByLookup := make(map[string]*coldHistoryQueryEntry, len(entries))
			for _, entry := range entries {
				groupByLookup[string(entry.lookup)] = entry
			}
			if err := m.firstStateDomainChangesUncached(ctx, manifest, fromTxNum, toTxNum, entries, groupByLookup); err != nil {
				return nil, err
			}
		} else if !hasContiguousCold || fromTxNum > coldMaxTx {
			return out, nil
		} else {
			effectiveTo := min(toTxNum, coldMaxTx)
			type coldRangeWindow struct {
				from uint64
				to   uint64
			}
			groups := make(map[coldRangeWindow][]*coldHistoryQueryEntry)
			entryLookups := make(map[*coldHistoryQueryEntry]coldRangeLookupResult, len(entries))
			for _, entry := range entries {
				ck := coldRangeCacheKey{
					flat:       entry.query.FlatDomain,
					owner:      entry.query.Owner,
					generation: entry.query.Generation,
					domain:     entry.query.Domain,
					key:        string(entry.query.Key),
				}
				res := cache.lookupForHydrateMinTx(cacheGen, ck, fromTxNum, effectiveTo, coldHydrateMinTxNum(ctx))
				if res.resolved {
					entry.first = res.hit
					continue
				}
				entryLookups[entry] = res
				win := coldRangeWindow{from: res.searchFrom, to: res.searchTo}
				groups[win] = append(groups[win], entry)
			}
			if len(groups) > 0 {
				windows := make([]coldRangeWindow, 0, len(groups))
				for w := range groups {
					windows = append(windows, w)
				}
				sort.Slice(windows, func(i, j int) bool {
					if windows[i].from != windows[j].from {
						return windows[i].from < windows[j].from
					}
					return windows[i].to < windows[j].to
				})
				for _, win := range windows {
					group := groups[win]
					groupByLookup := make(map[string]*coldHistoryQueryEntry, len(group))
					for _, entry := range group {
						groupByLookup[string(entry.lookup)] = entry
					}
					if err := m.firstStateDomainChangesUncached(ctx, manifest, win.from, win.to, group, groupByLookup); err != nil {
						return nil, err
					}
					if ctx.Err() == nil {
						for _, entry := range group {
							res := entryLookups[entry]
							ck := coldRangeCacheKey{
								flat:       entry.query.FlatDomain,
								owner:      entry.query.Owner,
								generation: entry.query.Generation,
								domain:     entry.query.Domain,
								key:        string(entry.query.Key),
							}
							if entry.first == nil && res.tailProof {
								if res.tailHit != nil {
									cache.record(cacheGen, ck, fromTxNum, fromTxNum, res.tailHit.TxNum, res.tailHit)
									if res.tailHit.TxNum <= effectiveTo {
										entry.first = res.tailHit
									}
								} else {
									provedTo := max(effectiveTo, res.tailCheckedTo)
									cache.record(cacheGen, ck, fromTxNum, fromTxNum, provedTo, nil)
								}
							} else {
								cache.record(cacheGen, ck, fromTxNum, win.from, win.to, entry.first)
							}
						}
					}
				}
			}
		}
	} else {
		if err := m.firstStateDomainChangesUncached(ctx, manifest, fromTxNum, toTxNum, entries, byLookup); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, entry := range entries {
		for _, i := range entry.indices {
			out[i] = cloneStateDomainChangeForSegment(entry.first)
		}
	}
	return out, nil
}

type historyRoutingWave struct {
	lo int
	hi int
}

// partitionHistoryRoutingWaves partitions t.sources[fullLo:fullHi] into
// disjoint contiguous chronological slices aligned to expanding shard waves
// (4, 16, 32, 32, ... shards), while placing any uncovered prefix before the
// first shard, uncovered gaps between wave boundaries, and uncovered tail
// after the last shard in strict chronological order.
func partitionHistoryRoutingWaves(manifest *Manifest, t *historySourceTable, fullLo, fullHi int, primaryRefs []SegmentRef) []historyRoutingWave {
	if t == nil || fullLo >= fullHi {
		return nil
	}
	if len(primaryRefs) == 0 {
		return []historyRoutingWave{{lo: fullLo, hi: fullHi}}
	}
	sources := t.sources[fullLo:fullHi]
	n := len(sources)
	m := len(primaryRefs)
	seg := func(i int) SegmentRef { return manifest.Segments[sources[i].row] }

	var waves []historyRoutingWave
	pos := 0
	shardIdx := 0
	waveIdx := 0
	for pos < n {
		for shardIdx < m && primaryRefs[shardIdx].ToTxNum < seg(pos).FromTxNum {
			shardIdx++
		}
		if shardIdx >= m {
			waves = append(waves, historyRoutingWave{lo: fullLo + pos, hi: fullLo + n})
			break
		}
		if seg(pos).ToTxNum < primaryRefs[shardIdx].FromTxNum {
			shardFrom := primaryRefs[shardIdx].FromTxNum
			gapLen := sort.Search(n-pos, func(i int) bool {
				return seg(pos+i).ToTxNum >= shardFrom
			})
			if gapLen == 0 {
				gapLen = 1
			}
			waves = append(waves, historyRoutingWave{lo: fullLo + pos, hi: fullLo + pos + gapLen})
			pos += gapLen
			continue
		}
		wSize := historyRoutingWaveSize(waveIdx)
		shardEnd := min(shardIdx+wSize, m)
		waveMaxTx := primaryRefs[shardEnd-1].ToTxNum
		spanLen := sort.Search(n-pos, func(i int) bool {
			return seg(pos+i).FromTxNum > waveMaxTx
		})
		if spanLen == 0 {
			spanLen = 1
		}
		waves = append(waves, historyRoutingWave{lo: fullLo + pos, hi: fullLo + pos + spanLen})
		pos += spanLen
		shardIdx = shardEnd
		waveIdx++
	}
	return waves
}

func runHistoryRoutingWaveProbes(
	ctx context.Context,
	waveStorage *waveStorageRouting, sLo, sHi int, storageHashes [][storageRoutingKeyHashBytes]byte,
	waveAccount *waveAccountRouting, aLo, aHi int, accountKeys []accountRoutingProbeKey,
	waveAuxKV *waveAuxKVRouting, xLo, xHi int, auxKVHashes [][hashedRoutingKeyHashBytes]byte,
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	const (
		probeStorage = 0
		probeAccount = 1
		probeAuxKV   = 2
	)
	type probeJob struct {
		family uint8
		idx    int
	}
	var jobs []probeJob
	if waveStorage != nil && len(storageHashes) > 0 && sLo < sHi {
		for idx := sLo; idx < sHi; idx++ {
			if waveStorage.needsWork(idx, storageHashes) {
				jobs = append(jobs, probeJob{family: probeStorage, idx: idx})
			}
		}
	}
	if waveAccount != nil && len(accountKeys) > 0 && aLo < aHi {
		for idx := aLo; idx < aHi; idx++ {
			if waveAccount.needsWork(idx, accountKeys) {
				jobs = append(jobs, probeJob{family: probeAccount, idx: idx})
			}
		}
	}
	if waveAuxKV != nil && len(auxKVHashes) > 0 && xLo < xHi {
		for idx := xLo; idx < xHi; idx++ {
			if waveAuxKV.needsWork(idx, auxKVHashes) {
				jobs = append(jobs, probeJob{family: probeAuxKV, idx: idx})
			}
		}
	}
	if len(jobs) == 0 {
		return contextError(ctx)
	}
	runJob := func(job probeJob) {
		switch job.family {
		case probeStorage:
			waveStorage.openAndProbeShard(ctx, job.idx, storageHashes)
		case probeAccount:
			waveAccount.openAndProbeShard(ctx, job.idx, accountKeys)
		case probeAuxKV:
			waveAuxKV.openAndProbeShard(ctx, job.idx, auxKVHashes)
		}
	}
	if len(jobs) == 1 {
		runJob(jobs[0])
		return contextError(ctx)
	}
	workers := min(len(jobs), historyRoutingWaveWorkers)
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if err := contextError(ctx); err != nil {
					return
				}
				j := int(next.Add(1) - 1)
				if j >= len(jobs) {
					return
				}
				runJob(jobs[j])
			}
		}()
	}
	wg.Wait()
	return contextError(ctx)
}

func (m *Manager) firstStateDomainChangesUncached(ctx context.Context, manifest *Manifest, fromTxNum, toTxNum uint64, entries []*coldHistoryQueryEntry, byLookup map[string]*coldHistoryQueryEntry) error {
	immCache := m.getImmutableReadCache()
	t := manifestHistorySources(manifest)
	var fullLo, fullHi int
	if t != nil {
		fullLo, fullHi = t.txWindow(manifest, fromTxNum, toTxNum)
		if fullLo >= fullHi {
			return ctx.Err()
		}
	}

	var (
		storageRefs []SegmentRef
		accountRefs []SegmentRef
		auxKVRefs   []SegmentRef
	)
	for _, entry := range entries {
		if storageRoutingQuery(entry.query) {
			storageRefs = storageRoutingOverlappingShards(manifest, fromTxNum, toTxNum)
			break
		}
	}
	for _, entry := range entries {
		if accountRoutingQuery(entry.query) {
			accountRefs = accountRoutingOverlappingShards(manifest, fromTxNum, toTxNum)
			break
		}
	}
	for _, entry := range entries {
		if auxKVRoutingQuery(entry.query) {
			auxKVRefs = auxKVRoutingOverlappingShards(manifest, fromTxNum, toTxNum)
			break
		}
	}
	waveStorage := newWaveStorageRouting(m.dir, immCache, storageRefs)
	if waveStorage != nil {
		defer waveStorage.Close()
	}
	waveAccount := newWaveAccountRouting(m.dir, immCache, accountRefs)
	if waveAccount != nil {
		defer waveAccount.Close()
	}
	waveAuxKV := newWaveAuxKVRouting(m.dir, immCache, auxKVRefs)
	if waveAuxKV != nil {
		defer waveAuxKV.Close()
	}

	var (
		routing     *systemHistoryRouting
		broadLoaded bool
		broadErr    error
	)
	loadBroad := func() error {
		if !broadLoaded {
			broadLoaded = true
			lookups := make([][]byte, 0, len(entries))
			for _, candidate := range entries {
				// Select the whole batch on first load. Metadata/storage can
				// trigger this before an uncovered small-system source does.
				if systemHistoryRoutingQuery(candidate.query) {
					lookups = append(lookups, candidate.lookup)
				}
			}
			routing, broadErr = loadSystemHistoryRoutingForKeysWithCache(ctx, m.dir, manifest, immCache, lookups, TxRange{From: fromTxNum, To: toTxNum})
		}
		return broadErr
	}
	ensureBroad := func() (*systemHistoryRouting, error) {
		if err := loadBroad(); err != nil {
			return nil, err
		}
		return routing, nil
	}

	metadataRouting := newMetadataHistoryRoutingReaderWithCache(manifest, immCache)
	hasStorageShards := len(storageRefs) > 0
	for _, entry := range entries {
		if systemHistoryRoutingQuery(entry.query) && !smallSystemHistoryRoutingQuery(entry.query) && entry.query.Domain != kvdomains.ContractMetadata {
			if storageRoutingQuery(entry.query) && hasStorageShards {
				continue
			}
			if err := loadBroad(); err != nil {
				return err
			}
			break
		}
	}
	var smallRouting *systemHistoryRouting
	for _, entry := range entries {
		if smallSystemHistoryRoutingQuery(entry.query) {
			var err error
			smallRouting, err = loadSmallSystemHistoryRoutingWithCache(ctx, m.dir, manifest, immCache, TxRange{From: fromTxNum, To: toTxNum})
			if err != nil {
				return err
			}
			break
		}
	}

	consider := func(lookup []byte, change *rawdb.StateDomainChange) (bool, error) {
		entry := byLookup[string(lookup)]
		if entry == nil {
			return false, errors.New("snapshots: unexpected batch history lookup key")
		}
		q := entry.query
		if change == nil || change.TxNum < fromTxNum || change.TxNum > toTxNum || !stateDomainChangeMatchesAccessorLookup(change, q.FlatDomain, q.Owner, q.Generation, q.Domain, q.Key) {
			return true, nil
		}
		if entry.first == nil || change.TxNum < entry.first.TxNum || change.TxNum == entry.first.TxNum && change.Seq < entry.first.Seq {
			entry.first = cloneStateDomainChangeForSegment(change)
		}
		return false, nil
	}
	reads := newHistoryOrderedReads(ctx, func(lookup []byte, change *rawdb.StateDomainChange) bool {
		entry := byLookup[string(lookup)]
		if entry == nil || change == nil || change.TxNum < fromTxNum || change.TxNum > toTxNum {
			return false
		}
		q := entry.query
		return stateDomainChangeMatchesAccessorLookup(change, q.FlatDomain, q.Owner, q.Generation, q.Domain, q.Key)
	})
	defer reads.close()
	active := func(key []byte) bool { return byLookup[string(key)].first == nil }
	flush := func() error {
		for len(reads.queue) > 0 {
			if err := reads.consume(active, consider); err != nil {
				return err
			}
		}
		return nil
	}
	flushIfUnresolved := func(stillNeeded func() bool, cause error) error {
		if cause == nil {
			return nil
		}
		if len(reads.queue) > 0 {
			if flushErr := flush(); flushErr != nil {
				return flushErr
			}
			if !stillNeeded() {
				return nil
			}
		}
		return cause
	}
	allResolved := func() bool {
		for _, entry := range entries {
			if entry.first == nil {
				return false
			}
		}
		return true
	}

	runWindow := func(hasWindow bool, winLo, winHi int) error {
		var activeEntries []*coldHistoryQueryEntry
		for _, entry := range entries {
			if entry.first == nil {
				activeEntries = append(activeEntries, entry)
			}
		}
		if len(activeEntries) == 0 {
			return nil
		}

		var (
			sLo, sHi      int
			aLo, aHi      int
			xLo, xHi      int
			storageHashes [][storageRoutingKeyHashBytes]byte
			accountKeys   []accountRoutingProbeKey
			auxKVHashes   [][hashedRoutingKeyHashBytes]byte
		)
		var seenStorage map[[storageRoutingKeyHashBytes]byte]struct{}
		var seenAccount map[string]struct{}
		var seenAuxKV map[[hashedRoutingKeyHashBytes]byte]struct{}
		var routingHasher hash.Hash
		for _, entry := range activeEntries {
			if waveStorage != nil && storageRoutingQuery(entry.query) {
				if !entry.storageHashValid && routingHasher == nil {
					routingHasher = sha256.New()
				}
				kh := entry.storageKeyHashWith(routingHasher)
				if seenStorage == nil {
					seenStorage = make(map[[storageRoutingKeyHashBytes]byte]struct{}, len(activeEntries))
				}
				if _, ok := seenStorage[kh]; !ok {
					seenStorage[kh] = struct{}{}
					storageHashes = append(storageHashes, kh)
				}
			}
			if waveAccount != nil && accountRoutingQuery(entry.query) {
				akStr := string(entry.lookup)
				if seenAccount == nil {
					seenAccount = make(map[string]struct{}, len(activeEntries))
				}
				if _, ok := seenAccount[akStr]; !ok {
					seenAccount[akStr] = struct{}{}
					accountKeys = append(accountKeys, accountRoutingProbeKey{keyStr: akStr, key: entry.lookup})
				}
			}
			if waveAuxKV != nil && auxKVRoutingQuery(entry.query) {
				if !entry.auxKVHashValid && routingHasher == nil {
					routingHasher = sha256.New()
				}
				kh := entry.auxKVKeyHashWith(routingHasher)
				if seenAuxKV == nil {
					seenAuxKV = make(map[[hashedRoutingKeyHashBytes]byte]struct{}, len(activeEntries))
				}
				if _, ok := seenAuxKV[kh]; !ok {
					seenAuxKV[kh] = struct{}{}
					auxKVHashes = append(auxKVHashes, kh)
				}
			}
		}
		var prefetchFrom, prefetchTo uint64
		if hasWindow {
			firstSeg := manifest.Segments[t.sources[winLo].row]
			lastSeg := manifest.Segments[t.sources[winHi-1].row]
			prefetchFrom = max(fromTxNum, firstSeg.FromTxNum)
			prefetchTo = min(toTxNum, lastSeg.ToTxNum)
			if len(storageHashes) > 0 {
				sLo, sHi = waveStorage.overlappingRange(firstSeg.FromTxNum, lastSeg.ToTxNum)
			}
			if len(accountKeys) > 0 {
				aLo, aHi = waveAccount.overlappingRange(firstSeg.FromTxNum, lastSeg.ToTxNum)
			}
			if len(auxKVHashes) > 0 {
				xLo, xHi = waveAuxKV.overlappingRange(firstSeg.FromTxNum, lastSeg.ToTxNum)
			}
		} else {
			if len(storageHashes) > 0 {
				sLo, sHi = 0, len(waveStorage.shards)
			}
			if len(accountKeys) > 0 {
				aLo, aHi = 0, len(waveAccount.shards)
			}
			if len(auxKVHashes) > 0 {
				xLo, xHi = 0, len(waveAuxKV.shards)
			}
		}

		if err := runHistoryRoutingWaveProbes(ctx, waveStorage, sLo, sHi, storageHashes, waveAccount, aLo, aHi, accountKeys, waveAuxKV, xLo, xHi, auxKVHashes); err != nil {
			return err
		}

		storageRouting := waveStorage.subSet(sLo, sHi)
		accountRouting := waveAccount.subSet(aLo, aHi)
		auxKVRouting := waveAuxKV.subSet(xLo, xHi)

		planning := make([]historyCandidateQuery, len(activeEntries))
		for i, entry := range activeEntries {
			planning[i] = historyCandidateQuery{
				query:            entry.query,
				lookup:           entry.lookup,
				accountBound:     entry.accountBound,
				accountFound:     entry.accountBoundFound,
				storageHash:      entry.storageHash,
				storageHashValid: entry.storageHashValid,
				auxKVHash:        entry.auxKVHash,
				auxKVHashValid:   entry.auxKVHashValid,
			}
		}
		planOpts := historyCandidatePlanOptions{
			hasWindow:          hasWindow,
			winLo:              winLo,
			winHi:              winHi,
			prefetchFrom:       prefetchFrom,
			prefetchTo:         prefetchTo,
			ensureBroad:        ensureBroad,
			deferRoutingErrors: true,
			auxKV:              auxKVRouting,
		}
		candidatePlan, err := newHistoryCandidatePlanInWindow(ctx, m.dir, manifest, fromTxNum, toTxNum, planning, routing, smallRouting, accountRouting, storageRouting, metadataRouting, planOpts)
		if err != nil {
			return err
		}

		for source, more := candidatePlan.next(active); more; source, more = candidatePlan.next(active) {
			ref := manifest.Segments[source.row]
			if err := ctx.Err(); err != nil {
				return err
			}
			if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory || ref.ToTxNum < fromTxNum || ref.FromTxNum > toTxNum {
				continue
			}
			var lookupKeys [][]byte
			if routing == nil && smallRouting == nil && accountRouting == nil && storageRouting == nil && auxKVRouting == nil {
				lookupKeys = make([][]byte, 0, len(activeEntries))
			}
			column, covered := 0, false
			smallColumn, smallCovered := 0, false
			var metadataFilter metadataSourceFilter
			metadataCovered := false
			var pairID [32]byte
			pairFound := false
			if routing != nil || broadErr != nil || smallRouting != nil || accountRouting != nil || storageRouting != nil || auxKVRouting != nil || metadataRouting.count() > 0 || !broadLoaded {
				if accessor, ok := DefaultDomainRegistry().byDataset[SegmentDatasetStateDomainChange].HistoryAccessorRef(manifest, ref); ok {
					id := source.id
					if !source.paired {
						id = systemHistoryRoutingPairID(ref, accessor)
					}
					pairID = id
					pairFound = true
					for _, entry := range activeEntries {
						if entry.first == nil && entry.query.FlatDomain == rawdb.StateFlatDomainKVLatest && entry.query.Domain == kvdomains.ContractMetadata {
							var metaErr error
							metadataFilter, metadataCovered, metaErr = metadataRouting.source(ctx, m.dir, ref, id)
							if metaErr != nil {
								if err := flushIfUnresolved(func() bool {
									for _, candidate := range activeEntries {
										if candidate.first == nil && candidate.query.FlatDomain == rawdb.StateFlatDomainKVLatest && candidate.query.Domain == kvdomains.ContractMetadata {
											return true
										}
									}
									return false
								}, metaErr); err != nil {
									return err
								}
							}
							break
						}
					}
					if smallRouting != nil {
						smallColumn, smallCovered = smallRouting.columns[id]
					}
					if routing != nil {
						column, covered = routing.columns[id]
					}
				}
			}
			for _, entry := range activeEntries {
				if entry.first != nil {
					continue
				}
				if entry.query.FlatDomain == rawdb.StateFlatDomainKVLatest && entry.query.Domain == kvdomains.ContractMetadata {
					if metadataCovered && !metadataFilter.mayContain(entry.lookup) {
						continue
					}
					if !metadataCovered {
						if err := flushIfUnresolved(func() bool { return entry.first == nil }, loadBroad()); err != nil {
							return err
						}
						if entry.first != nil {
							continue
						}
						if routing != nil && pairFound {
							column, covered = routing.columns[pairID]
						}
					}
				}
				if accountRouting != nil && pairFound && accountRoutingQuery(entry.query) {
					skip, skipErr := accountRouting.canSkip(ctx, ref, pairID, fromTxNum, entry.lookup)
					if skipErr != nil {
						if err := flushIfUnresolved(func() bool { return entry.first == nil }, skipErr); err != nil {
							return err
						}
						if entry.first != nil {
							continue
						}
					}
					if skip {
						continue
					}
				}
				if storageRoutingQuery(entry.query) {
					storageCovered := false
					if storageRouting != nil && pairFound {
						skip, sc, skipErr := storageRouting.canSkipHash(ctx, ref, pairID, fromTxNum, entry.storageKeyHash())
						if skipErr != nil {
							if err := flushIfUnresolved(func() bool { return entry.first == nil }, skipErr); err != nil {
								return err
							}
							if entry.first != nil {
								continue
							}
						}
						storageCovered = sc
						if storageCovered {
							if skip {
								continue
							}
							lookupKeys = append(lookupKeys, entry.lookup)
							continue
						}
					}
					if !storageCovered && pairFound {
						if err := flushIfUnresolved(func() bool { return entry.first == nil }, loadBroad()); err != nil {
							return err
						}
						if entry.first != nil {
							continue
						}
						if routing != nil {
							column, covered = routing.columns[pairID]
						}
					}
				}
				if auxKVRouting != nil && pairFound && auxKVRoutingQuery(entry.query) {
					skip, auxCovered, skipErr := auxKVRouting.canSkipHash(ctx, ref, pairID, fromTxNum, entry.auxKVKeyHash())
					if skipErr != nil {
						if err := flushIfUnresolved(func() bool { return entry.first == nil }, skipErr); err != nil {
							return err
						}
						if entry.first != nil {
							continue
						}
					}
					if auxCovered {
						if skip {
							continue
						}
						lookupKeys = append(lookupKeys, entry.lookup)
						continue
					}
				}
				if smallSystemHistoryRoutingQuery(entry.query) {
					if smallCovered {
						if !smallRouting.mayContain(smallColumn, entry.lookup) {
							continue
						}
						// A complete lightweight proof needs no broad object.
						lookupKeys = append(lookupKeys, entry.lookup)
						continue
					}
					// Bootstrap must retain the old exact-pair negative proofs
					// until the new lightweight route has caught up. Otherwise
					// deployment turns formerly indexed sources into raw scans.
					if pairFound {
						if err := flushIfUnresolved(func() bool { return entry.first == nil }, loadBroad()); err != nil {
							return err
						}
						if entry.first != nil {
							continue
						}
						if routing != nil {
							column, covered = routing.columns[pairID]
						}
					}
				}
				if entry.first == nil && !(covered && systemHistoryRoutingQuery(entry.query) && !routing.mayContain(column, entry.lookup)) {
					lookupKeys = append(lookupKeys, entry.lookup)
				}
			}
			if len(lookupKeys) == 0 {
				// A negative route covers this pair only. Later uncovered segments
				// still require authoritative reads; never terminate the whole range.
				if allResolved() {
					break
				}
				continue
			}
			cfg, ok := DefaultDomainRegistry().ConfigForRef(ref)
			if !ok {
				return fmt.Errorf("snapshots: no history key reader registered for %s", ref.normalizedDataset())
			}
			if isStateDomainChangeBinarySegmentPath(ref.Path) {
				accessorRef, ok := cfg.HistoryAccessorRef(manifest, ref)
				if !ok {
					return fmt.Errorf("snapshots: binary state-domain-change history %q missing required accessor %q", ref.Path, cfg.HistoryAccessorPathFor(ref.Path))
				}
				// Immutable pairs can issue independent point reads concurrently, but
				// callbacks and query resolution retain the original manifest order.
				reads.submit(&historyReadAheadTask{keys: lookupKeys, read: func(readCtx context.Context, keys [][]byte, emit func([]byte, *rawdb.StateDomainChange) (bool, error)) error {
					return iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(readCtx, m.dir, immCache, ref, accessorRef, keys, fromTxNum, toTxNum, emit)
				}})
				if len(reads.queue) >= historyReadAheadWindow {
					if err := reads.consume(active, consider); err != nil {
						return err
					}
				}
				continue
			}
			// JSON/legacy readers retain their original sequential path.
			if err := flush(); err != nil {
				return err
			}
			if err := iterateStateDomainChangeHistoryRange(m.dir, manifest, ref, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if change != nil {
					lookup := stateDomainChangeBinaryAccessorKey(change)
					if byLookup[string(lookup)] != nil {
						_, err := consider(lookup, change)
						return true, err
					}
				}
				return true, nil
			}); err != nil {
				return err
			}
		}
		return flush()
	}

	if t != nil && t.sortedByTx && (len(storageRefs) > 0 || len(accountRefs) > 0 || len(auxKVRefs) > 0) {
		primaryRefs := storageRefs
		if len(accountRefs) > len(primaryRefs) {
			primaryRefs = accountRefs
		}
		if len(auxKVRefs) > len(primaryRefs) {
			primaryRefs = auxKVRefs
		}
		waves := partitionHistoryRoutingWaves(manifest, t, fullLo, fullHi, primaryRefs)
		for _, wave := range waves {
			if err := runWindow(true, wave.lo, wave.hi); err != nil {
				return err
			}
			if allResolved() {
				break
			}
		}
		return ctx.Err()
	}

	if err := runWindow(false, 0, 0); err != nil {
		return err
	}
	return ctx.Err()
}

func historyChangeEarlier(a, b *rawdb.StateDomainChange) bool {
	if a.TxNum != b.TxNum {
		return a.TxNum < b.TxNum
	}
	if a.BlockNum != b.BlockNum {
		return a.BlockNum < b.BlockNum
	}
	return a.Seq < b.Seq
}

func (m *Manager) orderedHistoryRefs(manifest *Manifest, fromTxNum, toTxNum uint64) []SegmentRef {
	if table := manifestHistorySources(manifest); table != nil && table.sortedByTx {
		lo, hi := table.txWindow(manifest, fromTxNum, toTxNum)
		if lo >= hi {
			return nil
		}
		refs := make([]SegmentRef, 0, hi-lo)
		for i := lo; i < hi; i++ {
			refs = append(refs, manifest.Segments[table.sources[i].row])
		}
		return refs
	}
	var refs []SegmentRef
	for _, ref := range manifest.Segments {
		if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory || ref.ToTxNum < fromTxNum || ref.FromTxNum > toTxNum {
			continue
		}
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].FromTxNum != refs[j].FromTxNum {
			return refs[i].FromTxNum < refs[j].FromTxNum
		}
		return refs[i].ToTxNum < refs[j].ToTxNum
	})
	return refs
}

// CoveredStateDomainChangeTxRange reports the highest txNum <= toTxNum such
// that cold SegmentHistory segments contiguously cover [fromTxNum, coveredThrough]
// with no gaps. Returns ok=false if the range has a gap at fromTxNum or no
// cold history segments overlap.
func (m *Manager) CoveredStateDomainChangeTxRange(fromTxNum, toTxNum uint64) (uint64, bool, error) {
	if m == nil {
		return 0, false, nil
	}
	if toTxNum < fromTxNum {
		return 0, false, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return 0, false, err
	}
	refs := m.orderedHistoryRefs(manifest, fromTxNum, toTxNum)
	if len(refs) == 0 || refs[0].FromTxNum > fromTxNum {
		return 0, false, nil
	}
	covered := refs[0].ToTxNum
	for _, ref := range refs[1:] {
		if covered >= toTxNum {
			break
		}
		if covered != ^uint64(0) && ref.FromTxNum > covered+1 {
			break
		}
		if ref.ToTxNum > covered {
			covered = ref.ToTxNum
		}
	}
	if covered > toTxNum {
		covered = toTxNum
	}
	return covered, true, nil
}

// FindFirstStateDomainChangesByPrefix returns the earliest cold mutation in
// [fromTxNum, toTxNum] for every distinct logical key under
// (owner, generation, domain, logicalPrefix). Segments are walked in ascending
// txNum order using ImmutableReadCache, opening .seg files lazily and skipping
// any key already resolved by an earlier segment (existing.TxNum < ref.FromTxNum).
func (m *Manager) FindFirstStateDomainChangesByPrefix(
	ctx context.Context,
	fromTxNum, toTxNum uint64,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	logicalPrefix []byte,
) (map[string]*rawdb.StateDomainChange, error) {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil {
		return nil, nil
	}
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if !kvdomains.IsRegistered(domain) {
		return nil, fmt.Errorf("snapshots: unknown history KV domain %d", domain)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, err
	}
	refs := m.orderedHistoryRefs(manifest, fromTxNum, toTxNum)
	if len(refs) == 0 {
		return nil, nil
	}
	const accessorKVHeaderLen = 1 + common.AccountIDLength + 8 + 2
	lookupPrefix := stateDomainChangeBinaryAccessorLookupPrefix(owner, generation, domain, logicalPrefix)
	var earliest map[string]*rawdb.StateDomainChange

	immCache := m.getImmutableReadCache()
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		segFrom := ref.FromTxNum
		skipKey := func(accessorKey []byte) bool {
			if earliest == nil || len(accessorKey) < accessorKVHeaderLen {
				return false
			}
			existing, ok := earliest[string(accessorKey[accessorKVHeaderLen:])]
			return ok && existing.TxNum < segFrom
		}
		if err := iterateStateDomainChangeHistoryByPrefixContext(
			ctx, m.dir, immCache, manifest, ref, lookupPrefix, nil, fromTxNum, toTxNum, true, skipKey,
			func(change *rawdb.StateDomainChange) (bool, error) {
				if !stateDomainChangeMatchesAccessorPrefix(change, owner, generation, domain, logicalPrefix) {
					return true, nil
				}
				if earliest == nil {
					earliest = make(map[string]*rawdb.StateDomainChange)
				}
				k := string(change.Key)
				if existing, ok := earliest[k]; ok && !historyChangeEarlier(change, existing) {
					return false, nil
				}
				earliest[k] = cloneStateDomainChangeForSegment(change)
				return false, nil
			},
		); err != nil {
			return nil, err
		}
	}
	return earliest, nil
}

// FindFirstStateDomainChangesByDomains returns the earliest cold mutation in
// [fromTxNum, toTxNum] for every distinct logical key across a set of KV
// domains for a fixed (owner, generation) in a single cached pass per segment.
func (m *Manager) FindFirstStateDomainChangesByDomains(
	ctx context.Context,
	fromTxNum, toTxNum uint64,
	owner common.Address,
	generation uint64,
	domains []kvdomains.KVDomain,
) (map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, error) {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m == nil || len(domains) == 0 {
		return nil, nil
	}
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	wantDomain := make(map[kvdomains.KVDomain]struct{}, len(domains))
	for _, d := range domains {
		if !kvdomains.IsRegistered(d) {
			return nil, fmt.Errorf("snapshots: unknown history KV domain %d", d)
		}
		wantDomain[d] = struct{}{}
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return nil, err
	}
	refs := m.orderedHistoryRefs(manifest, fromTxNum, toTxNum)
	if len(refs) == 0 {
		return nil, nil
	}
	const (
		accessorDomainOffset = 1 + common.AccountIDLength + 8
		accessorKVHeaderLen  = accessorDomainOffset + 2
	)
	lookupPrefix := stateDomainChangeBinaryAccessorDomainsPrefix(owner, generation, domains)
	var cachedLegacyPrefixes [][]byte
	legacyPrefixes := func() [][]byte {
		if cachedLegacyPrefixes == nil {
			cachedLegacyPrefixes = make([][]byte, 0, len(wantDomain))
			for d := range wantDomain {
				cachedLegacyPrefixes = append(cachedLegacyPrefixes, stateDomainChangeBinaryAccessorLookupPrefix(owner, generation, d, nil))
			}
		}
		return cachedLegacyPrefixes
	}
	var earliest map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange

	immCache := m.getImmutableReadCache()
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		segFrom := ref.FromTxNum
		skipKey := func(accessorKey []byte) bool {
			if len(accessorKey) < accessorKVHeaderLen {
				return false
			}
			d := kvdomains.KVDomain(binary.BigEndian.Uint16(accessorKey[accessorDomainOffset:accessorKVHeaderLen]))
			if _, ok := wantDomain[d]; !ok {
				return true
			}
			if earliest == nil {
				return false
			}
			byKey := earliest[d]
			if byKey == nil {
				return false
			}
			existing, ok := byKey[string(accessorKey[accessorKVHeaderLen:])]
			return ok && existing.TxNum < segFrom
		}
		if err := iterateStateDomainChangeHistoryByPrefixContext(
			ctx, m.dir, immCache, manifest, ref, lookupPrefix, legacyPrefixes, fromTxNum, toTxNum, true, skipKey,
			func(change *rawdb.StateDomainChange) (bool, error) {
				if change == nil || change.FlatDomain != rawdb.StateFlatDomainKVLatest ||
					change.Owner != owner || change.Generation != generation {
					return true, nil
				}
				if _, ok := wantDomain[change.Domain]; !ok {
					return true, nil
				}
				if earliest == nil {
					earliest = make(map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, len(wantDomain))
				}
				byKey := earliest[change.Domain]
				if byKey == nil {
					byKey = make(map[string]*rawdb.StateDomainChange)
					earliest[change.Domain] = byKey
				}
				k := string(change.Key)
				if existing, ok := byKey[k]; ok && !historyChangeEarlier(change, existing) {
					return false, nil
				}
				byKey[k] = cloneStateDomainChangeForSegment(change)
				return false, nil
			},
		); err != nil {
			return nil, err
		}
	}
	return earliest, nil
}

func (m *Manager) IterateStateDomainChangesByPrefix(fromTxNum, toTxNum uint64, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalPrefix []byte, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if m == nil {
		return nil
	}
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	manifest, err := m.currentManifest()
	if err != nil {
		return err
	}
	if manifest == nil {
		return nil
	}
	lookupPrefix := stateDomainChangeBinaryAccessorLookupPrefix(owner, generation, domain, logicalPrefix)
	match := func(change *rawdb.StateDomainChange) bool {
		return stateDomainChangeMatchesAccessorPrefix(change, owner, generation, domain, logicalPrefix)
	}
	immCache := m.getImmutableReadCache()
	for _, ref := range m.orderedHistoryRefs(manifest, fromTxNum, toTxNum) {
		stop := false
		if err := iterateStateDomainChangeHistoryByPrefixContext(context.Background(), m.dir, immCache, manifest, ref, lookupPrefix, nil, fromTxNum, toTxNum, false, nil, func(change *rawdb.StateDomainChange) (bool, error) {
			if !match(change) {
				return true, nil
			}
			cont, err := fn(cloneStateDomainChangeForSegment(change))
			if err != nil {
				return false, err
			}
			if !cont {
				stop = true
				return false, nil
			}
			return true, nil
		}); err != nil {
			return err
		}
		if stop {
			return nil
		}
	}
	return nil
}

func (m *Manager) RestoreStateDomainHistory(db ethdb.KeyValueWriter, fromTxNum, toTxNum uint64) (*RestoreStateDomainHistoryResult, error) {
	return m.RestoreStateDomainHistoryWithOptions(db, fromTxNum, toTxNum, RestoreETLOptions{})
}

func (m *Manager) RestoreStateDomainHistoryWithOptions(db ethdb.KeyValueWriter, fromTxNum, toTxNum uint64, opts RestoreETLOptions) (*RestoreStateDomainHistoryResult, error) {
	return m.restoreStateDomainHistoryBoundWithOptions(context.Background(), db, fromTxNum, toTxNum, opts, false, nil)
}

func (m *Manager) restoreStateDomainHistoryBoundWithOptions(ctx context.Context, db ethdb.KeyValueWriter, fromTxNum, toTxNum uint64, opts RestoreETLOptions, requireChecksums bool, rootBinding *authenticatedSnapshotRootBinding) (*RestoreStateDomainHistoryResult, error) {
	if m != nil && !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	if m == nil {
		return nil, errors.New("snapshots: nil manager")
	}
	if db == nil {
		return nil, errors.New("snapshots: nil database")
	}
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain history restore range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	manifest, err := m.currentManifest()
	if err != nil {
		return nil, err
	}
	if manifest == nil {
		return nil, errors.New("snapshots: manifest missing")
	}
	if fromTxNum < manifest.VisibleTxStart || toTxNum > manifest.VisibleTxEnd {
		return nil, fmt.Errorf("snapshots: state-domain history restore range [%d,%d] outside manifest visible range [%d,%d]",
			fromTxNum, toTxNum, manifest.VisibleTxStart, manifest.VisibleTxEnd)
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok || cfg.WriteHotHistoryBlock == nil || cfg.WriteHotHistoryIndex == nil || cfg.WriteHotHistoryTxRange == nil {
		return nil, errors.New("snapshots: missing state-domain hot history writers")
	}

	var binding authenticatedSnapshotRootBinding
	if rootBinding != nil {
		binding = *rootBinding
	} else {
		binding, err = captureAuthenticatedSnapshotRootBinding(m.dir)
		if err != nil {
			return nil, err
		}
	}

	result := &RestoreStateDomainHistoryResult{
		FromTxNum: fromTxNum,
		ToTxNum:   toTxNum,
	}
	collector, err := etl.NewCollector(opts.collectorOptions())
	if err != nil {
		return nil, fmt.Errorf("snapshots: create state-domain history restore ETL collector: %w", err)
	}
	defer collector.Close()
	restoreWriter := ethdb.KeyValueWriter(collector)

	txRanges := make(map[uint64]*rawdb.StateTxRange)
	// Authenticated input is chronological within each segment. Carry the
	// open block across adjacent tx-sliced segments and emit one seq-0 pack.
	var pack []*rawdb.StateDomainChange
	flush := func() error {
		if len(pack) == 0 {
			return nil
		}
		err := cfg.WriteHotHistoryBlock(restoreWriter, pack)
		clear(pack)
		pack = pack[:0]
		return err
	}
	onChange := func(change *rawdb.StateDomainChange) (bool, error) {
		if len(pack) > 0 && pack[0].BlockNum != change.BlockNum {
			if change.BlockNum < pack[0].BlockNum {
				return false, errors.New("snapshots: out of order history restore")
			}
			if err := flush(); err != nil {
				return false, err
			}
		}
		change.Seq = uint64(len(pack)) + 1
		pack = append(pack, change)
		if err := cfg.WriteHotHistoryIndex(restoreWriter, change); err != nil {
			return false, err
		}
		if err := mergeStateTxRangeFromChange(txRanges, change); err != nil {
			return false, err
		}
		result.ChangesRestored++
		return true, nil
	}
	onTxRange := func(row *rawdb.StateTxRange) (bool, error) {
		if row == nil || row.EndTxNum < fromTxNum || row.BeginTxNum > toTxNum {
			return true, nil
		}
		if row.BeginTxNum < fromTxNum || row.EndTxNum > toTxNum {
			return false, fmt.Errorf("snapshots: restore bounds split block %d [%d,%d]", row.BlockNum, row.BeginTxNum, row.EndTxNum)
		}
		return true, mergeStateTxRange(txRanges, cloneStateTxRangeForSegment(row))
	}

	// Authenticate and consume each history segment (records, explicit tx
	// ranges, index, and V6/V7 accessor) ONCE on its open descriptors under a
	// single operation-wide root binding before committing collector.Load(db).
	rows, _ := visibleTxRangeHistoryRows(manifest)
	for _, idx := range rows {
		ref := manifest.Segments[idx]
		if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory || ref.ToTxNum < fromTxNum || ref.FromTxNum > toTxNum {
			continue
		}
		if isStateDomainChangeBinarySegmentPath(ref.Path) {
			accRef, hasAcc := cfg.HistoryAccessorRef(manifest, ref)
			idxRef, hasIdx := cfg.HistoryIndexRef(manifest, ref)
			if !hasIdx && !(hasAcc && accRef.SelfIndexed) {
				return nil, fmt.Errorf("snapshots: binary state-domain-change history %q missing required index %q", ref.Path, cfg.HistoryIndexPathFor(ref.Path))
			}
			if err := restoreStateDomainChangeBinarySegmentAuthenticated(
				withHistoryChronoETLOptions(ctx, opts), binding, ref, idxRef, hasAcc, accRef, fromTxNum, toTxNum, requireChecksums, onChange, onTxRange,
			); err != nil {
				return nil, err
			}
			continue
		}
		seg, err := openStateDomainChangeSegmentBound(m.dir, &binding, ref, requireChecksums)
		if err != nil {
			return nil, err
		}
		for _, change := range seg.Changes {
			if change.TxNum >= fromTxNum && change.TxNum <= toTxNum {
				cont, err := onChange(cloneStateDomainChangeForSegment(change))
				if err != nil {
					return nil, err
				}
				if !cont {
					break
				}
			}
		}
		for _, row := range seg.TxRanges {
			if _, err := onTxRange(row); err != nil {
				return nil, err
			}
		}
	}

	if err := flush(); err != nil {
		return nil, err
	}
	blockNums := make([]uint64, 0, len(txRanges))
	for blockNum := range txRanges {
		blockNums = append(blockNums, blockNum)
	}
	sort.Slice(blockNums, func(i, j int) bool { return blockNums[i] < blockNums[j] })
	for _, blockNum := range blockNums {
		row := txRanges[blockNum]
		if err := cfg.WriteHotHistoryTxRange(restoreWriter, row.BlockNum, row.BlockHash, row.BeginTxNum, row.EndTxNum); err != nil {
			return nil, err
		}
		result.TxRangesRestored++
	}
	if err := binding.verify("state-domain history restore"); err != nil {
		return nil, err
	}
	if _, err := collector.Load(db); err != nil {
		return nil, fmt.Errorf("snapshots: load state-domain history restore ETL collector: %w", err)
	}
	return result, nil
}

func (m *Manager) restoreExplicitStateTxRanges(txRanges map[uint64]*rawdb.StateTxRange, manifest *Manifest, fromTxNum, toTxNum uint64) error {
	for _, ref := range manifest.Segments {
		if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory || ref.ToTxNum < fromTxNum || ref.FromTxNum > toTxNum {
			continue
		}
		if isStateDomainChangeBinarySegmentPath(ref.Path) {
			if err := iterateStateDomainChangeBinaryTxRanges(m.dir, ref, func(row *rawdb.StateTxRange) (bool, error) {
				if row.BeginTxNum < fromTxNum || row.EndTxNum > toTxNum {
					return true, nil
				}
				return true, mergeStateTxRange(txRanges, row)
			}); err != nil {
				return err
			}
			continue
		}
		seg, err := OpenStateDomainChangeSegment(m.dir, ref)
		if err != nil {
			return err
		}
		for _, row := range seg.TxRanges {
			if row == nil || row.BeginTxNum < fromTxNum || row.EndTxNum > toTxNum {
				continue
			}
			if err := mergeStateTxRange(txRanges, cloneStateTxRangeForSegment(row)); err != nil {
				return err
			}
		}
	}
	return nil
}

func mergeStateTxRangeFromChange(txRanges map[uint64]*rawdb.StateTxRange, change *rawdb.StateDomainChange) error {
	if change == nil {
		return nil
	}
	return mergeStateTxRange(txRanges, &rawdb.StateTxRange{
		BlockNum:   change.BlockNum,
		BlockHash:  change.BlockHash,
		BeginTxNum: change.TxNum,
		EndTxNum:   change.TxNum,
	})
}

func mergeStateTxRange(txRanges map[uint64]*rawdb.StateTxRange, row *rawdb.StateTxRange) error {
	if row == nil {
		return nil
	}
	if row.EndTxNum < row.BeginTxNum {
		return fmt.Errorf("snapshots: state tx range for block %d is inverted", row.BlockNum)
	}
	if existing := txRanges[row.BlockNum]; existing != nil {
		if existing.BlockHash != row.BlockHash {
			return fmt.Errorf("snapshots: state-domain history has multiple hashes for block %d", row.BlockNum)
		}
		if row.BeginTxNum < existing.BeginTxNum {
			existing.BeginTxNum = row.BeginTxNum
		}
		if row.EndTxNum > existing.EndTxNum {
			existing.EndTxNum = row.EndTxNum
		}
		return nil
	}
	txRanges[row.BlockNum] = cloneStateTxRangeForSegment(row)
	return nil
}

func (m *Manager) StateTxRangeForBlock(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	return m.StateTxRangeForBlockContext(context.Background(), blockNum)
}

func (m *Manager) StateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	return m.stateTxRangeForBlockContext(ctx, blockNum)
}

func readStateDomainChangeHistoryRange(dir string, manifest *Manifest, ref SegmentRef, fromTxNum, toTxNum uint64) ([]*rawdb.StateDomainChange, error) {
	var changes []*rawdb.StateDomainChange
	err := iterateStateDomainChangeHistoryRange(dir, manifest, ref, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
		changes = append(changes, change)
		return true, nil
	})
	return changes, err
}

// IterateStateDomainHistoryRangeWithOptionsContext streams state-domain history
// records in chronological tx order over [fromTxNum, toTxNum] while honoring
// cancellation and RestoreETLOptions (notably TempDir for read-only snapshot
// directories when iterating key-clustered V7 segments).
func IterateStateDomainHistoryRangeWithOptionsContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef, fromTxNum, toTxNum uint64, opts RestoreETLOptions, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	ctx = withHistoryChronoETLOptions(ctx, opts)
	return iterateStateDomainChangeHistoryRangeContext(ctx, dir, manifest, ref, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeHistoryRange(dir string, manifest *Manifest, ref SegmentRef, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return iterateStateDomainChangeHistoryRangeContext(context.Background(), dir, manifest, ref, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeHistoryRangeContext(ctx context.Context, dir string, manifest *Manifest, ref SegmentRef, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	cfg, ok := DefaultDomainRegistry().ConfigForRef(ref)
	if !ok {
		return fmt.Errorf("snapshots: no history config registered for %s", ref.normalizedDataset())
	}
	if isStateDomainChangeBinarySegmentPath(ref.Path) {
		if idxRef, ok := cfg.HistoryIndexRef(manifest, ref); ok {
			return iterateStateDomainChangeBinarySegmentTxRangeByIndexFile(dir, ref, idxRef, fromTxNum, toTxNum, fn)
		}
		if accRef, ok := cfg.HistoryAccessorRef(manifest, ref); ok && accRef.SelfIndexed {
			return iterateStateDomainChangeBinarySegmentTxRangeByAccessorFileContext(ctx, dir, ref, accRef, fromTxNum, toTxNum, fn)
		}
		return fmt.Errorf("snapshots: binary state-domain-change history %q missing required index %q", ref.Path, cfg.HistoryIndexPathFor(ref.Path))
	}
	seg, err := OpenStateDomainChangeSegment(dir, ref)
	if err != nil {
		return err
	}
	for _, change := range seg.Changes {
		if err := contextError(ctx); err != nil {
			return err
		}
		if change.TxNum >= fromTxNum && change.TxNum <= toTxNum {
			cont, err := fn(change)
			if err != nil || !cont {
				return err
			}
		}
	}
	return nil
}

func readStateDomainChangeHistoryByKey(dir string, manifest *Manifest, ref SegmentRef, lookupKey []byte, fromTxNum, toTxNum uint64) ([]*rawdb.StateDomainChange, error) {
	var changes []*rawdb.StateDomainChange
	err := iterateStateDomainChangeHistoryByKey(dir, manifest, ref, lookupKey, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
		changes = append(changes, change)
		return true, nil
	})
	return changes, err
}

func iterateStateDomainChangeHistoryByKey(dir string, manifest *Manifest, ref SegmentRef, lookupKey []byte, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	cfg, ok := DefaultDomainRegistry().ConfigForRef(ref)
	if !ok {
		return fmt.Errorf("snapshots: no history config registered for %s", ref.normalizedDataset())
	}
	if isStateDomainChangeBinarySegmentPath(ref.Path) {
		if accessorRef, ok := cfg.HistoryAccessorRef(manifest, ref); ok {
			return iterateStateDomainChangeBinarySegmentByAccessorFile(dir, ref, accessorRef, lookupKey, fromTxNum, toTxNum, fn)
		}
		return fmt.Errorf("snapshots: binary state-domain-change history %q missing required accessor %q", ref.Path, cfg.HistoryAccessorPathFor(ref.Path))
	}
	return iterateStateDomainChangeHistoryRange(dir, manifest, ref, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeHistoryByPrefix(dir string, manifest *Manifest, ref SegmentRef, lookupPrefix []byte, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return iterateStateDomainChangeHistoryByPrefixContext(context.Background(), dir, nil, manifest, ref, lookupPrefix, nil, fromTxNum, toTxNum, false, nil, fn)
}

func iterateStateDomainChangeHistoryByPrefixContext(
	ctx context.Context,
	dir string,
	cache *ImmutableReadCache,
	manifest *Manifest,
	ref SegmentRef,
	lookupPrefix []byte,
	legacyDomainPrefixes func() [][]byte,
	fromTxNum, toTxNum uint64,
	firstOnlyPerKey bool,
	skipAccessorKey func([]byte) bool,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	cfg, ok := DefaultDomainRegistry().ConfigForRef(ref)
	if !ok {
		return fmt.Errorf("snapshots: no history config registered for %s", ref.normalizedDataset())
	}
	if isStateDomainChangeBinarySegmentPath(ref.Path) {
		if accessorRef, ok := cfg.HistoryAccessorRef(manifest, ref); ok {
			return iterateStateDomainChangeBinarySegmentByAccessorPrefixFileContext(
				ctx, dir, cache, ref, accessorRef, lookupPrefix, legacyDomainPrefixes, fromTxNum, toTxNum, firstOnlyPerKey, skipAccessorKey, fn,
			)
		}
		return fmt.Errorf("snapshots: binary state-domain-change history %q missing required accessor %q", ref.Path, cfg.HistoryAccessorPathFor(ref.Path))
	}
	emit := fn
	if firstOnlyPerKey {
		emit = func(change *rawdb.StateDomainChange) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			_, err := fn(change)
			return err == nil, err
		}
	}
	return iterateStateDomainChangeHistoryRange(dir, manifest, ref, fromTxNum, toTxNum, emit)
}

func stateDomainChangeMatchesAccessorLookup(change *rawdb.StateDomainChange, flatDomain rawdb.StateFlatDomain, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalKey []byte) bool {
	if change == nil || change.FlatDomain != flatDomain || change.Owner != owner {
		return false
	}
	if flatDomain != rawdb.StateFlatDomainKVLatest {
		return true
	}
	return change.Generation == generation && change.Domain == domain && bytes.Equal(change.Key, logicalKey)
}

func stateDomainChangeMatchesAccessorPrefix(change *rawdb.StateDomainChange, owner common.Address, generation uint64, domain kvdomains.KVDomain, logicalPrefix []byte) bool {
	return change != nil &&
		change.FlatDomain == rawdb.StateFlatDomainKVLatest &&
		change.Owner == owner &&
		change.Generation == generation &&
		change.Domain == domain &&
		bytes.HasPrefix(change.Key, logicalPrefix)
}

func (s *StateDomainChangeSegment) Validate() error {
	if s == nil {
		return errors.New("snapshots: nil state-domain-change segment")
	}
	if s.Version != StateDomainChangeSegmentVersion {
		return fmt.Errorf("snapshots: unsupported state-domain-change segment version %d", s.Version)
	}
	if s.Dataset != SegmentDatasetStateDomainChange || s.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change segment has dataset/kind %s/%s", s.Dataset, s.Kind)
	}
	if s.ToTxNum < s.FromTxNum {
		return fmt.Errorf("snapshots: state-domain-change segment range [%d,%d] is inverted", s.FromTxNum, s.ToTxNum)
	}
	for i, change := range s.Changes {
		if change == nil {
			return fmt.Errorf("snapshots: nil state-domain-change entry %d", i)
		}
		if change.TxNum < s.FromTxNum || change.TxNum > s.ToTxNum {
			return fmt.Errorf("snapshots: state-domain-change tx %d outside segment range [%d,%d]", change.TxNum, s.FromTxNum, s.ToTxNum)
		}
		if i > 0 {
			prev := s.Changes[i-1]
			if change.TxNum < prev.TxNum || (change.TxNum == prev.TxNum && change.Seq < prev.Seq) {
				return errors.New("snapshots: state-domain-change entries are not sorted")
			}
		}
	}
	for i, row := range s.TxRanges {
		if row == nil {
			return fmt.Errorf("snapshots: nil state tx range entry %d", i)
		}
		if row.EndTxNum < row.BeginTxNum {
			return fmt.Errorf("snapshots: state tx range for block %d is inverted", row.BlockNum)
		}
		if row.EndTxNum < s.FromTxNum || row.BeginTxNum > s.ToTxNum {
			return fmt.Errorf("snapshots: state tx range for block %d outside segment range [%d,%d]", row.BlockNum, s.FromTxNum, s.ToTxNum)
		}
		if i > 0 && (row.BlockNum <= s.TxRanges[i-1].BlockNum || row.BeginTxNum <= s.TxRanges[i-1].EndTxNum) {
			return errors.New("snapshots: state tx ranges are not sorted")
		}
	}
	return nil
}

func normalizeStateDomainChanges(changes []*rawdb.StateDomainChange) []*rawdb.StateDomainChange {
	out := make([]*rawdb.StateDomainChange, 0, len(changes))
	for _, change := range changes {
		if change != nil {
			out = append(out, cloneStateDomainChangeForSegment(change))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TxNum != out[j].TxNum {
			return out[i].TxNum < out[j].TxNum
		}
		return out[i].Seq < out[j].Seq
	})
	return out
}

func cloneStateDomainChangeForSegment(in *rawdb.StateDomainChange) *rawdb.StateDomainChange {
	if in == nil {
		return nil
	}
	out := *in
	out.Key = append([]byte(nil), in.Key...)
	out.Prev = append([]byte(nil), in.Prev...)
	out.Next = append([]byte(nil), in.Next...)
	return &out
}

func firstStateTxRangeSet(sets [][]*rawdb.StateTxRange) []*rawdb.StateTxRange {
	if len(sets) == 0 {
		return nil
	}
	return sets[0]
}

func normalizeStateTxRangesForSegment(ranges []*rawdb.StateTxRange) []*rawdb.StateTxRange {
	out := make([]*rawdb.StateTxRange, 0, len(ranges))
	for _, row := range ranges {
		if row != nil {
			out = append(out, cloneStateTxRangeForSegment(row))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].BlockNum < out[j].BlockNum })
	dedup := out[:0]
	var last uint64
	for i, row := range out {
		if i > 0 && row.BlockNum == last {
			dedup[len(dedup)-1] = row
			continue
		}
		dedup = append(dedup, row)
		last = row.BlockNum
	}
	return dedup
}

func cloneStateTxRangeForSegment(in *rawdb.StateTxRange) *rawdb.StateTxRange {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}

func stateTxRangeForBlockFromChanges(blockNum uint64, ref SegmentRef, changes []*rawdb.StateDomainChange) *rawdb.StateTxRange {
	var out *rawdb.StateTxRange
	for _, change := range changes {
		if change == nil || change.BlockNum != blockNum {
			continue
		}
		if change.TxNum < ref.FromTxNum || change.TxNum > ref.ToTxNum {
			continue
		}
		if out == nil {
			out = &rawdb.StateTxRange{
				BlockNum:   change.BlockNum,
				BlockHash:  change.BlockHash,
				BeginTxNum: change.TxNum,
				EndTxNum:   change.TxNum,
			}
			continue
		}
		if change.TxNum < out.BeginTxNum {
			out.BeginTxNum = change.TxNum
		}
		if change.TxNum > out.EndTxNum {
			out.EndTxNum = change.TxNum
		}
	}
	return out
}

func isStateDomainChangeBinarySegmentPath(path string) bool {
	return strings.EqualFold(filepath.Ext(path), ".seg") && strings.HasPrefix(filepath.Base(path), "state-domain-change-")
}

func isStateDomainChangeBinaryCompanionPath(path string) bool {
	base := filepath.Base(path)
	ext := filepath.Ext(path)
	return strings.HasPrefix(base, "state-domain-change-") && (strings.EqualFold(ext, ".idx") || strings.EqualFold(ext, ".kv"))
}
