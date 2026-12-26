package rawdb

import (
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
)

const (
	// CodeSizeSidecarFilename is the atomic CRC32C-checked .cidx sidecar file
	// persisted alongside a Pebble chaindata directory on clean shutdown.
	CodeSizeSidecarFilename = "code-size.cidx"

	// StorageFilterSidecarFilename is the atomic CRC32C-checked .sflt sidecar
	// file persisted alongside a Pebble chaindata directory on clean shutdown.
	StorageFilterSidecarFilename = "solidified-storage.sflt"

	// DefaultPersistentStorageFilterKeys sizes the default noscan split-block
	// Bloom filter for direct Pebble stores (65,536 * 16 bits = 128 KiB).
	DefaultPersistentStorageFilterKeys = 65536

	// ProductionPersistentStorageFilterKeys sizes the live-node noscan
	// split-block Bloom filter (1,048,576 * 16 bits = 2 MiB, zero Go pointers).
	ProductionPersistentStorageFilterKeys = 1 << 20

	// DefaultStorageFilterAutoEnrollProbes enrolls a contract's solidified
	// ContractStorage prefix on demand after 8 cold durable probes (zero
	// background goroutines, zero startup scan I/O, capped at 4,096 slots).
	DefaultStorageFilterAutoEnrollProbes = uint64(8)

	// EnableStorageFilterEnvVar is the explicit opt-in environment variable
	// gating the experimental .sflt solidified negative-SLOAD filter in
	// production and default BlockChain startups (.cidx remains on by default).
	EnableStorageFilterEnvVar = "GTRON_ENABLE_STORAGE_FILTER"
)

func storageFilterEnabledFromEnv() bool {
	v := strings.TrimSpace(os.Getenv(EnableStorageFilterEnvVar))
	return v == "1" || strings.EqualFold(v, "true")
}

// PersistentSidecarOptions configures automatic .cidx and optional .sflt
// sidecars for a persistent Pebble store.
type PersistentSidecarOptions struct {
	ExpectedCodeEntries     int
	EnableStorageFilter     bool
	ExpectedStorageKeys     int
	StorageFilterBitsPerKey int
	AutoEnrollThreshold     uint64
}

// DefaultPersistentSidecarOptions returns lightweight defaults suitable for
// both embedded Pebble chains and tests (.cidx on by default, .sflt off by
// default unless GTRON_ENABLE_STORAGE_FILTER=1, zero background goroutines).
func DefaultPersistentSidecarOptions() PersistentSidecarOptions {
	return PersistentSidecarOptions{
		ExpectedCodeEntries:     DefaultCodeSizeIndexCap,
		EnableStorageFilter:     storageFilterEnabledFromEnv(),
		ExpectedStorageKeys:     DefaultPersistentStorageFilterKeys,
		StorageFilterBitsPerKey: DefaultStorageFilterBitsKey,
		AutoEnrollThreshold:     DefaultStorageFilterAutoEnrollProbes,
	}
}

// ProductionPersistentSidecarOptions returns live-node defaults for gtron
// (.cidx on by default; .sflt off by default unless GTRON_ENABLE_STORAGE_FILTER=1).
func ProductionPersistentSidecarOptions() PersistentSidecarOptions {
	return PersistentSidecarOptions{
		ExpectedCodeEntries:     32768,
		EnableStorageFilter:     storageFilterEnabledFromEnv(),
		ExpectedStorageKeys:     ProductionPersistentStorageFilterKeys,
		StorageFilterBitsPerKey: DefaultStorageFilterBitsKey,
		AutoEnrollThreshold:     DefaultStorageFilterAutoEnrollProbes,
	}
}

// PersistentSidecars manages the lifecycle of a store's attached CodeSizeIndex
// (.cidx) and EmptySloadTracker (.sflt).
type PersistentSidecars struct {
	dir        string
	codeIndex  *CodeSizeIndex
	sloadTrack *EmptySloadTracker
	target     any
	closeOnce  sync.Once
}

// Dir returns the backing Pebble directory path, if on disk.
func (p *PersistentSidecars) Dir() string {
	if p == nil {
		return ""
	}
	return p.dir
}

// CodeSizeIndex returns the attached GC-invisible code-length index.
func (p *PersistentSidecars) CodeSizeIndex() *CodeSizeIndex {
	if p == nil {
		return nil
	}
	return p.codeIndex
}

// StorageFilterTracker returns the attached GC-invisible negative-SLOAD tracker.
func (p *PersistentSidecars) StorageFilterTracker() *EmptySloadTracker {
	if p == nil {
		return nil
	}
	return p.sloadTrack
}

// Reset clears in-memory .cidx and .sflt state and removes any persisted
// sidecar files on disk (used before offline rewinds or direct SST ingest).
func (p *PersistentSidecars) Reset() {
	if p == nil {
		return
	}
	if p.codeIndex != nil {
		p.codeIndex.Reset()
	}
	if p.sloadTrack != nil {
		p.sloadTrack.Reset()
	}
	removeSidecarFilesBestEffort(p.dir)
}

// Save persists .cidx and (when db carries a valid durable StateCommitmentHead)
// .sflt atomically into Dir() if Dir() is an existing OS directory.
func (p *PersistentSidecars) Save(db ethdb.KeyValueReader) {
	if p == nil || !isRealDirectory(p.dir) {
		return
	}
	if p.codeIndex != nil && p.codeIndex.Len() > 0 {
		_ = p.codeIndex.SaveFile(filepath.Join(p.dir, CodeSizeSidecarFilename))
	}
	if p.sloadTrack != nil && db != nil {
		if head, ok, err := ReadStateCommitmentHead(db); err == nil && ok && head.BlockHash != (common.Hash{}) {
			_ = p.sloadTrack.SaveFile(filepath.Join(p.dir, StorageFilterSidecarFilename), StorageFilterMeta{
				SolidifiedBlock: head.BlockNum,
				SolidifiedHash:  head.BlockHash,
			})
		}
	}
}

// Detach removes per-store registry references on teardown.
func (p *PersistentSidecars) Detach() {
	if p == nil || p.target == nil {
		return
	}
	DetachCodeSizeIndex(p.target)
	DetachStorageFilterTracker(p.target)
}

// SaveAndClose atomically saves .cidx and .sflt sidecars (when backed by an
// existing OS directory) and detaches per-store registry references.
func (p *PersistentSidecars) SaveAndClose(db ethdb.KeyValueReader) {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		p.Save(db)
		p.Detach()
	})
}

func isRealDirectory(dir string) bool {
	if dir == "" {
		return false
	}
	st, err := os.Stat(dir)
	return err == nil && st.IsDir()
}

func removeSidecarFilesBestEffort(dir string) {
	if !isRealDirectory(dir) {
		return
	}
	_ = os.Remove(filepath.Join(dir, CodeSizeSidecarFilename))
	_ = os.Remove(filepath.Join(dir, StorageFilterSidecarFilename))
}

func resolveUnderlyingPebbleDatabase(store any) *pebbledb.Database {
	cur := store
	for depth := 0; depth < 16 && cur != nil; depth++ {
		switch v := cur.(type) {
		case *pebbledb.Database:
			return v
		case *DirectHistoryStore:
			if v == nil {
				return nil
			}
			v.mu.RLock()
			hot := v.hot
			v.mu.RUnlock()
			cur = hot
		case *ChainDB:
			if v == nil {
				return nil
			}
			cur = v.KeyValueStore
		case *stateHistorySnapshotDatabase:
			if v == nil {
				return nil
			}
			cur = v.source
		case *codeSizeIndexStore:
			if v == nil {
				return nil
			}
			cur = v.KeyValueStore
		case *codeSizeIndexSnapshotStore:
			if v == nil {
				return nil
			}
			cur = v.KeyValueStore
		case *storageFilterStore:
			if v == nil {
				return nil
			}
			cur = v.KeyValueStore
		case *storageFilterSnapshotStore:
			if v == nil {
				return nil
			}
			cur = v.KeyValueStore
		default:
			if u, ok := cur.(interface{ Unwrap() ethdb.KeyValueStore }); ok {
				next := u.Unwrap()
				if !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
					cur = next
					continue
				}
			}
			if u, ok := cur.(durableBaseUnwrapper); ok {
				next := u.DurableBaseReader()
				if !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
					cur = next
					continue
				}
			}
			return nil
		}
	}
	return nil
}

func hasStorageFilterWrapper(kv ethdb.KeyValueStore) bool {
	cur := kv
	for depth := 0; depth < 16 && cur != nil; depth++ {
		switch v := cur.(type) {
		case *storageFilterStore, *storageFilterSnapshotStore:
			return true
		case *codeSizeIndexStore:
			cur = v.KeyValueStore
		case *codeSizeIndexSnapshotStore:
			cur = v.KeyValueStore
		default:
			return false
		}
	}
	return false
}

func hasCodeSizeIndexWrapper(kv ethdb.KeyValueStore) bool {
	cur := kv
	for depth := 0; depth < 16 && cur != nil; depth++ {
		switch v := cur.(type) {
		case *codeSizeIndexStore, *codeSizeIndexSnapshotStore:
			return true
		case *storageFilterStore:
			cur = v.KeyValueStore
		case *storageFilterSnapshotStore:
			cur = v.KeyValueStore
		default:
			return false
		}
	}
	return false
}

func buildOrLoadPersistentSidecars(hot ethdb.KeyValueStore, dir string, opts PersistentSidecarOptions) (*CodeSizeIndex, *EmptySloadTracker) {
	if opts.ExpectedCodeEntries <= 0 {
		opts.ExpectedCodeEntries = DefaultCodeSizeIndexCap
	}
	if opts.ExpectedStorageKeys <= 0 {
		opts.ExpectedStorageKeys = DefaultPersistentStorageFilterKeys
	}
	if opts.StorageFilterBitsPerKey < 8 {
		opts.StorageFilterBitsPerKey = DefaultStorageFilterBitsKey
	}

	var cidx *CodeSizeIndex
	var tracker *EmptySloadTracker
	if isRealDirectory(dir) {
		if loadedIdx, err := LoadCodeSizeIndexFile(filepath.Join(dir, CodeSizeSidecarFilename)); err == nil && loadedIdx != nil {
			cidx = loadedIdx
		}
		sfltPath := filepath.Join(dir, StorageFilterSidecarFilename)
		if opts.EnableStorageFilter {
			if loadedTracker, meta, err := LoadEmptySloadTrackerFile(sfltPath, opts.AutoEnrollThreshold); err == nil && loadedTracker != nil {
				if head, ok, headErr := ReadStateCommitmentHead(hot); headErr == nil && ok &&
					head.BlockHash != (common.Hash{}) &&
					meta.SolidifiedBlock == head.BlockNum &&
					meta.SolidifiedHash == head.BlockHash {
					tracker = loadedTracker
				} else {
					// Stale or mismatched frontier (crash, rewind, or offline restore): fail closed.
					_ = os.Remove(sfltPath)
				}
			}
		} else {
			_ = os.Remove(sfltPath)
		}
	}
	if cidx == nil {
		cidx = NewCodeSizeIndex(opts.ExpectedCodeEntries)
	}
	if opts.EnableStorageFilter && tracker == nil {
		tracker = NewEmptySloadTracker(
			NewSolidifiedStorageFilter(opts.ExpectedStorageKeys, opts.StorageFilterBitsPerKey),
			opts.AutoEnrollThreshold,
		)
	}
	return cidx, tracker
}

// EnablePersistentSidecars attaches GC-invisible .cidx (and, when explicitly
// enabled via opts.EnableStorageFilter or GTRON_ENABLE_STORAGE_FILTER=1, .sflt)
// write-through sidecars onto persistent Pebble-backed stores while leaving
// in-memory and custom test wrappers untouched. Idempotent if already wrapped.
func EnablePersistentSidecars(store ethdb.KeyValueStore, opts PersistentSidecarOptions) (ethdb.KeyValueStore, *PersistentSidecars) {
	if store == nil {
		return nil, nil
	}
	pdb := resolveUnderlyingPebbleDatabase(store)
	if pdb == nil {
		return store, nil
	}
	dir := pdb.Path()

	if dhs, ok := store.(*DirectHistoryStore); ok && dhs != nil {
		dhs.mu.Lock()
		defer dhs.mu.Unlock()
		cidx := CodeSizeIndexFor(dhs.hot)
		tracker := StorageFilterTrackerFor(dhs.hot)
		wantSflt := opts.EnableStorageFilter || hasStorageFilterWrapper(dhs.hot)
		if hasCodeSizeIndexWrapper(dhs.hot) && cidx != nil && (!wantSflt || (hasStorageFilterWrapper(dhs.hot) && tracker != nil)) {
			return dhs, &PersistentSidecars{
				dir:        dir,
				codeIndex:  cidx,
				sloadTrack: tracker,
				target:     pdb,
			}
		}
		newIdx, newTracker := buildOrLoadPersistentSidecars(dhs.hot, dir, opts)
		if opts.EnableStorageFilter && !hasStorageFilterWrapper(dhs.hot) {
			if tracker != nil {
				newTracker = tracker
			}
			if newTracker != nil {
				dhs.hot = WrapStoreWithStorageFilter(dhs.hot, newTracker)
			}
		} else {
			newTracker = tracker
		}
		if !hasCodeSizeIndexWrapper(dhs.hot) {
			if cidx != nil {
				newIdx = cidx
			}
			dhs.hot = WrapStoreWithCodeSizeIndex(dhs.hot, newIdx)
		} else {
			newIdx = cidx
		}
		return dhs, &PersistentSidecars{
			dir:        dir,
			codeIndex:  newIdx,
			sloadTrack: newTracker,
			target:     pdb,
		}
	}

	// Only wrap direct Pebble chains (or Pebble already wrapped by sidecar stores);
	// leave custom outer test decorators untouched unless explicitly wrapped.
	switch store.(type) {
	case *pebbledb.Database, *codeSizeIndexStore, *codeSizeIndexSnapshotStore, *storageFilterStore, *storageFilterSnapshotStore:
	default:
		return store, nil
	}

	cidx := CodeSizeIndexFor(store)
	tracker := StorageFilterTrackerFor(store)
	wantSflt := opts.EnableStorageFilter || hasStorageFilterWrapper(store)
	if hasCodeSizeIndexWrapper(store) && cidx != nil && (!wantSflt || (hasStorageFilterWrapper(store) && tracker != nil)) {
		return store, &PersistentSidecars{
			dir:        dir,
			codeIndex:  cidx,
			sloadTrack: tracker,
			target:     pdb,
		}
	}

	newIdx, newTracker := buildOrLoadPersistentSidecars(store, dir, opts)
	wrapped := store
	if opts.EnableStorageFilter && !hasStorageFilterWrapper(wrapped) {
		if tracker != nil {
			newTracker = tracker
		}
		if newTracker != nil {
			wrapped = WrapStoreWithStorageFilter(wrapped, newTracker)
		}
	} else {
		newTracker = tracker
	}
	if !hasCodeSizeIndexWrapper(wrapped) {
		if cidx != nil {
			newIdx = cidx
		}
		wrapped = WrapStoreWithCodeSizeIndex(wrapped, newIdx)
	} else {
		newIdx = cidx
	}
	return wrapped, &PersistentSidecars{
		dir:        dir,
		codeIndex:  newIdx,
		sloadTrack: newTracker,
		target:     pdb,
	}
}

// InvalidateSidecarsOnDirectMutation resets any in-memory .cidx / .sflt sidecar
// state and deletes stale on-disk sidecar files when an offline path (such as
// direct SST ingest) mutates Pebble outside normal Put/Batch wrappers.
func InvalidateSidecarsOnDirectMutation(store any) {
	if store == nil {
		return
	}
	var (
		resetIdx     *CodeSizeIndex
		resetTracker *EmptySloadTracker
		foundPDB     *pebbledb.Database
	)
	cur := store
	for depth := 0; depth < 16 && cur != nil; depth++ {
		if resetIdx == nil {
			resetIdx = CodeSizeIndexFor(cur)
		}
		if resetTracker == nil {
			resetTracker = StorageFilterTrackerFor(cur)
		}
		if foundPDB == nil {
			foundPDB = resolveUnderlyingPebbleDatabase(cur)
		}
		if u, ok := cur.(interface{ Unwrap() ethdb.KeyValueStore }); ok {
			if next := u.Unwrap(); !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
				cur = next
				continue
			}
		}
		if p, ok := cur.(pebbledb.SSTIngestTargetProvider); ok {
			if next := p.SSTIngestTarget(); !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
				cur = next
				continue
			}
		}
		if d, ok := cur.(durableBaseUnwrapper); ok {
			if next := d.DurableBaseReader(); !isTypedNil(next) && !sameInterfaceIdentity(next, cur) {
				cur = next
				continue
			}
		}
		break
	}
	if foundPDB != nil {
		if resetIdx == nil {
			resetIdx = CodeSizeIndexFor(foundPDB)
		}
		if resetTracker == nil {
			resetTracker = StorageFilterTrackerFor(foundPDB)
		}
	}
	if resetIdx != nil {
		resetIdx.Reset()
	}
	if resetTracker != nil {
		resetTracker.Reset()
	}
	if foundPDB != nil {
		removeSidecarFilesBestEffort(foundPDB.Path())
	}
}

var _ pebbledb.SSTIngestTargetProvider = (*DirectHistoryStore)(nil)

// SSTIngestTarget lets pebbledb.ResolveSSTIngestStore unwrap DirectHistoryStore's
// hot Pebble engine for direct latest-state SST ingestion while preserving
// DirectHistoryStore routing for metadata writes.
func (d *DirectHistoryStore) SSTIngestTarget() any {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	hot := d.hot
	d.mu.RUnlock()
	if hot == nil {
		return nil
	}
	return hot
}
