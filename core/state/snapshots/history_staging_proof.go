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
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"

	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

// HistoryStagingColdProver amortizes full immutable state-history-trio
// authentication across adjacent buckets in one pinned manifest. It does not
// grant a legacy manifest chain identity: callers must separately establish
// canonical block hashes and tx ranges for each bucket before admitting its
// semantic proof. Construct a fresh prover after a manifest change; a
// successful cached audit is never reused across epochs.
type HistoryStagingColdProver struct {
	dir       string
	manifest  *Manifest
	refs      []SegmentRef
	trios     map[string]historyStagingTrio
	triosByID map[[32]byte]historyStagingTrio
	verified  map[[32]byte][3]historyStagingFileState
	open      *historyStagingOpenTrio
	reuse     bool
	v7Cache   *historyStagingV7PrecomputedCache
	stats     HistoryStagingProverStats
	// testAuth intercepts only the expensive full-file audit in focused
	// concurrency tests; production provers always use the real verifier.
	testAuth func(context.Context, [3]SegmentRef) error
	testWait func()
}

// HistoryStagingProverStats counts real opens and full trio audits in this
// worker. Counts describe work, not cache correctness or user-visible hits.
type HistoryStagingProverStats struct {
	HistoryOpens            uint64
	IndexOpens              uint64
	ReaderReuses            uint64
	FullTrioAuthenticates   uint64
	SemanticBindingVerifies uint64
	SpanRecordWalks         uint64
	V7BatchScans            uint64
}

// EnableReaderReuse opts into retaining at most one history/index pair across
// adjacent Build calls. The caller must Close the prover when its job ends.
func (p *HistoryStagingColdProver) EnableReaderReuse() {
	if p != nil {
		p.reuse = true
	}
}

func (p *HistoryStagingColdProver) Stats() HistoryStagingProverStats {
	if p == nil {
		return HistoryStagingProverStats{}
	}
	return p.stats
}

// CommitPhysicalCertificates remembers trios that this prover already fully
// authenticated while constructing canonical cold spans. Call it after the
// corresponding durable route/binding publication; a certificate on its own
// never authorizes adoption, retirement, or an RPC semantic cache hit.
func (p *HistoryStagingColdProver) CommitPhysicalCertificates(ctx context.Context) error {
	if p == nil || ctx == nil {
		return errors.New("snapshots: missing cold prover certificate context")
	}
	additions := make(map[[32]byte]historyStagingReceiptCertificate, len(p.verified))
	for _, trio := range p.trios {
		states, ok := p.verified[trio.id]
		if !ok {
			continue
		}
		if err := historyStagingCheckFileStates(p.dir, trio.refs, states); err != nil {
			return err
		}
		cert, ok := historyStagingMakeCertificate(trio.id, trio.refs, states)
		if !ok {
			return errors.New("snapshots: cold prover certificate lacks strong file identity")
		}
		additions[trio.id] = cert
	}
	writeErr := historyStagingWriteCertificates(ctx, p.dir, additions, nil, nil)
	for _, trio := range p.trios {
		if states, ok := p.verified[trio.id]; ok {
			if err := historyStagingCheckFileStates(p.dir, trio.refs, states); err != nil {
				return err
			}
		}
	}
	return historyStagingAdvisoryWriteError(ctx, writeErr)
}

// A prover is worker-local. Keep only one history/index pair open so adjacent
// buckets share reference metadata and decoded chunks without multiplying the
// cache by the number of cold trios in a large manifest.
type historyStagingOpenTrio struct {
	id           [32]byte
	refs         [3]SegmentRef
	states       [3]historyStagingFileState
	history      historySegmentReader
	historySize  uint64
	header       stateDomainChangeBinaryHeader
	index        historySegmentReader
	indexHeader  stateDomainChangeBinaryHeader
	accessor     historySegmentReader
	accessorSize uint64
	txRuns       *historyTxTable
	locator      *historyAccessorOffsetResolver
}

func (p *HistoryStagingColdProver) Close() error {
	if p == nil || p.open == nil {
		return nil
	}
	open := p.open
	p.open = nil
	var errs []error
	if open.index != nil {
		if err := open.index.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if open.accessor != nil {
		if err := open.accessor.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if open.history != nil {
		if err := open.history.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// HistoryStagingDir exposes the canonical cold directory of a pinned read
// manager. The caller must retain its history read lease while proving rows.
func (m *Manager) HistoryStagingDir() string {
	if m == nil {
		return ""
	}
	return m.dir
}

type historyStagingTrio struct {
	refs [3]SegmentRef
	id   [32]byte
}

type historyStagingFileState struct {
	info          os.FileInfo
	changeTime    [2]int64
	hasChangeTime bool
	omitted       bool
}

const historyStagingPinnedProofCacheEntries = 4096

// ErrHistoryStagingColdSemanticMismatch means a newly published cold trio is
// readable but its decoded history differs from an already certified receipt.
// Missing files, I/O failures, and cancellation remain ordinary retry errors.
var ErrHistoryStagingColdSemanticMismatch = errors.New("snapshots: cold history semantic mismatch")

type historyStagingPinnedProofCacheEntry struct {
	files map[[32]byte][3]historyStagingFileState
	used  uint64
}

var historyStagingPinnedProofCache = struct {
	sync.Mutex
	entries map[[32]byte]historyStagingPinnedProofCacheEntry
	trios   map[[32]byte][3]historyStagingFileState
	indexes map[historyStagingManifestIndexKey]map[[32]byte][3]SegmentRef
	flights map[[32]byte]chan struct{}
	clock   uint64
}{entries: make(map[[32]byte]historyStagingPinnedProofCacheEntry),
	trios:   make(map[[32]byte][3]historyStagingFileState),
	indexes: make(map[historyStagingManifestIndexKey]map[[32]byte][3]SegmentRef),
	flights: make(map[[32]byte]chan struct{})}

type historyStagingManifestIndexKey struct {
	dir        string
	generation uint64
	published  int64
	segments   int
	digest     [32]byte
}

func historyStagingManifestActiveDigest(manifest *Manifest) [32]byte {
	h := sha256.New()
	var buf [8]byte
	writeU64 := func(v uint64) {
		binary.BigEndian.PutUint64(buf[:], v)
		h.Write(buf[:])
	}
	writeStr := func(s string) {
		writeU64(uint64(len(s)))
		h.Write([]byte(s))
	}
	writeU64(manifest.HistoryStagingResetEpoch)
	writeU64(uint64(len(manifest.Segments)))
	for _, ref := range manifest.Segments {
		writeStr(string(ref.normalizedDataset()))
		writeU64(uint64(ref.Domain))
		writeStr(string(ref.Kind))
		writeU64(ref.FromTxNum)
		writeU64(ref.ToTxNum)
		writeU64(ref.effectiveAggregationSteps())
		writeStr(ref.Path)
		writeU64(ref.Size)
		writeStr(ref.Checksum)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func historyStagingManifestTrioIndex(dir string, manifest *Manifest) (map[[32]byte][3]SegmentRef, error) {
	if manifest == nil {
		return nil, errors.New("snapshots: missing staging manifest")
	}
	key := historyStagingManifestIndexKey{
		dir:        dir,
		generation: manifest.Generation,
		published:  manifest.PublishedUnix,
		segments:   len(manifest.Segments),
		digest:     historyStagingManifestActiveDigest(manifest),
	}
	historyStagingPinnedProofCache.Lock()
	index := historyStagingPinnedProofCache.indexes[key]
	historyStagingPinnedProofCache.Unlock()
	if index != nil {
		return index, nil
	}
	prover, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		return nil, err
	}
	index = make(map[[32]byte][3]SegmentRef, len(prover.refs))
	for _, ref := range prover.refs {
		trio, id, err := prover.trio(ref)
		if err != nil {
			return nil, err
		}
		index[id] = trio
	}
	historyStagingPinnedProofCache.Lock()
	if len(historyStagingPinnedProofCache.indexes) >= 8 {
		for old := range historyStagingPinnedProofCache.indexes {
			delete(historyStagingPinnedProofCache.indexes, old)
			break
		}
	}
	historyStagingPinnedProofCache.indexes[key] = index
	historyStagingPinnedProofCache.Unlock()
	return index, nil
}

// VerifyHistoryStagingPinnedBinding authenticates a route's current cold
// binding. A pinned manifest plus immutable trio fingerprint permits cache
// hits without repeating 1024 hot tx-range Gets or large checksum scans.
// The caller supplies canonical blocks only on a cache miss. Cache entries
// cannot outlive a new route/manifest epoch or a replaced immutable file.
func (m *Manager) VerifyHistoryStagingPinnedBinding(ctx context.Context, binding rawdb.HistoryStagingColdBinding, loadBlocks func() ([]rawdb.HistoryStagingBlockProof, error)) error {
	if m == nil || !m.pinned || ctx == nil || loadBlocks == nil || len(binding.Spans) == 0 {
		return errors.New("snapshots: pinned cold binding proof requires a pinned manager and block loader")
	}
	if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
		return err
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil || binding.ManifestEpoch == 0 || manifest.Generation < binding.ManifestEpoch {
		return errors.New("snapshots: cold binding manifest epoch differs from pinned view")
	}
	prover := &HistoryStagingColdProver{dir: m.dir, manifest: manifest}
	files, err := prover.bindingFileStates(binding)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(binding)
	if err != nil {
		return err
	}
	key := sha256.Sum256(append(append([]byte("gtron-history-staging-pinned-binding-v1\x00"), m.dir...), encoded...))
	historyStagingPinnedProofCache.Lock()
	entry, hit := historyStagingPinnedProofCache.entries[key]
	if hit && historyStagingReusablePinnedFiles(entry.files) && historyStagingSamePinnedFiles(entry.files, files) {
		historyStagingPinnedProofCache.clock++
		entry.used = historyStagingPinnedProofCache.clock
		historyStagingPinnedProofCache.entries[key] = entry
		historyStagingPinnedProofCache.Unlock()
		return nil
	}
	historyStagingPinnedProofCache.Unlock()
	blocks, err := loadBlocks()
	if err != nil {
		return err
	}
	if err := VerifyHistoryStagingColdBinding(ctx, m.dir, manifest, binding, blocks); err != nil {
		return err
	}
	after, err := prover.bindingFileStates(binding)
	if err != nil || !historyStagingSamePinnedFiles(files, after) {
		return errors.New("snapshots: cold trio changed during pinned binding proof")
	}
	historyStagingPinnedProofCache.Lock()
	if len(historyStagingPinnedProofCache.entries) >= historyStagingPinnedProofCacheEntries {
		var oldest [32]byte
		oldestUsed := ^uint64(0)
		for candidate, value := range historyStagingPinnedProofCache.entries {
			if value.used < oldestUsed {
				oldest, oldestUsed = candidate, value.used
			}
		}
		delete(historyStagingPinnedProofCache.entries, oldest)
	}
	historyStagingPinnedProofCache.clock++
	historyStagingPinnedProofCache.entries[key] = historyStagingPinnedProofCacheEntry{files: after, used: historyStagingPinnedProofCache.clock}
	historyStagingPinnedProofCache.Unlock()
	return nil
}

// VerifyHistoryStagingPinnedBindingReceipt is the bounded startup audit for a
// previously durable cold certification. It validates route-bound metadata
// and authenticates each immutable trio's real checksums once across buckets;
// the persisted semantic receipt was already proven during offline adoption
// or rebind. RPC reads can still perform the full per-range semantic proof on
// their first cache miss using VerifyHistoryStagingPinnedBinding.
// The caller must load the binding through a validated durable route; this
// method cannot certify newly supplied semantic commitments for publication.
func (m *Manager) VerifyHistoryStagingPinnedBindingReceipt(ctx context.Context, binding rawdb.HistoryStagingColdBinding) error {
	return m.verifyHistoryStagingPinnedBindingReceipt(ctx, binding, nil)
}

func (m *Manager) verifyHistoryStagingPinnedBindingReceipt(ctx context.Context, binding rawdb.HistoryStagingColdBinding, authenticator *historyStagingReceiptAuthenticator) error {
	if m == nil || !m.pinned || ctx == nil || binding.Version != rawdb.HistoryStagingFormatVersion ||
		binding.Epoch == 0 || binding.BindingEpoch == 0 || len(binding.Spans) == 0 {
		return errors.New("snapshots: invalid pinned cold binding receipt")
	}
	if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
		return err
	}
	first, last, err := rawdb.StateHistoryChunkBucketBounds(binding.Bucket)
	if err != nil {
		return err
	}
	previous := uint64(0)
	for i, span := range binding.Spans {
		if span.From < first || span.To > last || span.To < span.From ||
			(i > 0 && span.From <= previous) || span.ContentID == ([32]byte{}) ||
			span.SemanticHash == ([32]byte{}) || span.TxRangeDigest == ([32]byte{}) {
			return errors.New("snapshots: cold binding receipt has invalid coverage")
		}
		previous = span.To
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil || binding.ManifestEpoch == 0 || manifest.Generation < binding.ManifestEpoch {
		return errors.New("snapshots: pinned cold manifest differs from receipt")
	}
	prover := &HistoryStagingColdProver{dir: m.dir, manifest: manifest}
	if authenticator == nil {
		authenticator = &historyStagingReceiptAuthenticator{dir: m.dir, manifest: manifest}
	} else if authenticator.dir != m.dir || authenticator.manifest != manifest {
		return errors.New("snapshots: receipt audit manifest differs from pinned view")
	}
	return prover.verifyBindingReceiptFiles(ctx, binding, authenticator)
}

// The caller has validated the durable binding's metadata and manifest epoch.
func (prover *HistoryStagingColdProver) verifyBindingReceiptFiles(ctx context.Context, binding rawdb.HistoryStagingColdBinding, authenticator *historyStagingReceiptAuthenticator) error {
	before, err := prover.bindingFileStates(binding)
	if err != nil {
		return err
	}
	index, err := historyStagingManifestTrioIndex(prover.dir, prover.manifest)
	if err != nil {
		return err
	}
	seen := make(map[[32]byte]struct{})
	for _, span := range binding.Spans {
		id := span.ContentID
		if _, present := seen[id]; present {
			continue
		}
		seen[id] = struct{}{}
		trio := index[id]
		if err := authenticator.authenticate(ctx, trio, id); err != nil {
			return err
		}
	}
	// A binding can depend on several trios. Recheck the entire set so a file
	// verified early cannot change while a later trio is being authenticated.
	after, err := prover.bindingFileStates(binding)
	if err != nil || !historyStagingSamePinnedFiles(before, after) {
		return errors.New("snapshots: cold trio changed during pinned binding receipt proof")
	}
	return ctx.Err()
}

func historyStagingSamePinnedFiles(before, after map[[32]byte][3]historyStagingFileState) bool {
	if len(before) != len(after) {
		return false
	}
	for id, first := range before {
		second, ok := after[id]
		if !ok {
			return false
		}
		for i := range first {
			if !first[i].unchanged(second[i]) {
				return false
			}
		}
	}
	return true
}

func (p *HistoryStagingColdProver) bindingFileStates(binding rawdb.HistoryStagingColdBinding) (map[[32]byte][3]historyStagingFileState, error) {
	if p == nil || len(binding.Spans) == 0 {
		return nil, errors.New("snapshots: missing cold binding spans")
	}
	refsByID, err := historyStagingManifestTrioIndex(p.dir, p.manifest)
	if err != nil {
		return nil, err
	}
	files := make(map[[32]byte][3]historyStagingFileState)
	for _, span := range binding.Spans {
		if span.ContentID == ([32]byte{}) || span.SemanticHash == ([32]byte{}) || span.TxRangeDigest == ([32]byte{}) || span.To < span.From {
			return nil, errors.New("snapshots: malformed cold binding span")
		}
		if _, seen := files[span.ContentID]; seen {
			continue
		}
		trio, present := refsByID[span.ContentID]
		if !present {
			return nil, errors.New("snapshots: cold binding trio is absent from pinned manifest")
		}
		var states [3]historyStagingFileState
		for i := range trio {
			state, err := historyStagingFileFingerprintSlot(p.dir, trio, i)
			if err != nil {
				return nil, err
			}
			states[i] = state
		}
		files[span.ContentID] = states
	}
	return files, nil
}

// Cache reuse requires an OS change timestamp: size and a restored mtime alone
// cannot detect in-place corruption. Linux Ctim and Darwin/BSD Ctimespec carry
// this information. Other platforms still verify, but do not reuse auth caches.
func historyStagingChangeTime(info os.FileInfo) ([2]int64, bool) {
	value := reflect.ValueOf(info.Sys())
	if value.Kind() == reflect.Pointer && !value.IsNil() {
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return [2]int64{}, false
	}
	for _, name := range []string{"Ctim", "Ctimespec"} {
		stamp := value.FieldByName(name)
		if !stamp.IsValid() || stamp.Kind() != reflect.Struct {
			continue
		}
		sec, nsec := stamp.FieldByName("Sec"), stamp.FieldByName("Nsec")
		if sec.IsValid() && nsec.IsValid() && sec.CanInt() && nsec.CanInt() {
			return [2]int64{sec.Int(), nsec.Int()}, true
		}
	}
	return [2]int64{}, false
}

func historyStagingReusablePinnedFiles(files map[[32]byte][3]historyStagingFileState) bool {
	for _, trio := range files {
		for _, file := range trio {
			if !file.omitted && !file.hasChangeTime {
				return false
			}
		}
	}
	return true
}

func (s historyStagingFileState) same(other historyStagingFileState) bool {
	if s.omitted || other.omitted {
		return s.omitted && other.omitted
	}
	return s.hasChangeTime && other.hasChangeTime && s.unchanged(other)
}

func (s historyStagingFileState) unchanged(other historyStagingFileState) bool {
	if s.omitted || other.omitted {
		return s.omitted && other.omitted
	}
	return s.info != nil && other.info != nil && os.SameFile(s.info, other.info) &&
		s.info.Size() == other.info.Size() && s.info.ModTime() == other.info.ModTime() &&
		s.info.Mode() == other.info.Mode() && s.hasChangeTime == other.hasChangeTime &&
		s.changeTime == other.changeTime
}

const historyStagingProofMaxRecords = 4_000_000

func NewHistoryStagingColdProver(dir string, manifest *Manifest) (*HistoryStagingColdProver, error) {
	if dir == "" || manifest == nil {
		return nil, errors.New("snapshots: history staging requires a production manifest")
	}
	if err := manifest.ValidateProduction(); err != nil {
		return nil, err
	}
	refs := make([]SegmentRef, 0)
	for _, ref := range manifest.Segments {
		if ref.NormalizedDataset() == SegmentDatasetStateDomainChange && ref.Kind == SegmentHistory {
			refs = append(refs, ref)
		}
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].FromTxNum != refs[j].FromTxNum {
			return refs[i].FromTxNum < refs[j].FromTxNum
		}
		return refs[i].ToTxNum < refs[j].ToTxNum
	})
	for i := 1; i < len(refs); i++ {
		if refs[i-1].ToTxNum >= refs[i].FromTxNum {
			return nil, fmt.Errorf("snapshots: overlapping active history trios %s and %s",
				refs[i-1].Path, refs[i].Path)
		}
	}
	return &HistoryStagingColdProver{dir: dir, manifest: manifest, refs: refs,
		trios:     make(map[string]historyStagingTrio),
		triosByID: make(map[[32]byte]historyStagingTrio),
		verified:  make(map[[32]byte][3]historyStagingFileState)}, nil
}

// BuildHistoryStagingColdSpans authenticates exactly the missing hot blocks.
// Reusing a prover for consecutive buckets avoids rescanning the same large
// immutable trio's checksums/semantic companion coverage on every bucket.
func BuildHistoryStagingColdSpans(ctx context.Context, dir string, manifest *Manifest, blocks []rawdb.HistoryStagingBlockProof, needed []bool) ([]rawdb.HistoryStagingColdSpan, error) {
	prover, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		return nil, err
	}
	defer prover.Close()
	return prover.Build(ctx, blocks, needed)
}

func historyStagingChecksumBytes(checksum string) ([32]byte, error) {
	var result [32]byte
	if !strings.HasPrefix(checksum, "sha256:") || len(checksum) != 71 {
		return result, fmt.Errorf("snapshots: history staging requires SHA256 checksum %q", checksum)
	}
	decoded, err := hex.DecodeString(checksum[7:])
	if err != nil {
		return result, err
	}
	copy(result[:], decoded)
	return result, nil
}

// historyStagingOmittedIndex reports whether slot 1 of refs represents an
// intentionally omitted .idx companion for a self-indexed V11/V12 history pair.
func historyStagingOmittedIndex(refs [3]SegmentRef) bool {
	return refs[1].Path == "" && refs[2].SelfIndexed
}

func historyStagingSlotOmitted(refs [3]SegmentRef, slot int) bool {
	return slot == 1 && historyStagingOmittedIndex(refs)
}

func historyStagingTrioID(refs [3]SegmentRef) ([32]byte, error) {
	h := sha256.New()
	omittedIdx := historyStagingOmittedIndex(refs)
	if omittedIdx {
		h.Write([]byte("gtron-history-staging-pair-v1\x00"))
	} else {
		h.Write([]byte("gtron-history-staging-trio-v1\x00"))
	}
	var number [8]byte
	for i, ref := range refs {
		if historyStagingSlotOmitted(refs, i) {
			continue
		}
		checksum, err := historyStagingChecksumBytes(ref.Checksum)
		if err != nil {
			return [32]byte{}, err
		}
		binary.BigEndian.PutUint64(number[:], ref.FromTxNum)
		h.Write(number[:])
		binary.BigEndian.PutUint64(number[:], ref.ToTxNum)
		h.Write(number[:])
		h.Write([]byte(ref.Kind))
		h.Write([]byte{0})
		h.Write(checksum[:])
	}
	var id [32]byte
	copy(id[:], h.Sum(nil))
	return id, nil
}

func (p *HistoryStagingColdProver) trio(ref SegmentRef) ([3]SegmentRef, [32]byte, error) {
	var refs [3]SegmentRef
	if cached, ok := p.trios[ref.Path]; ok {
		return cached.refs, cached.id, nil
	}
	if ref.NormalizedDataset() != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return refs, [32]byte{}, errors.New("snapshots: non-history segment in staging proof")
	}
	cfg, ok := DefaultDomainRegistry().ConfigForRef(ref)
	if !ok || !cfg.IsHistoryBinarySegmentPath(ref.Path) {
		return refs, [32]byte{}, errors.New("snapshots: history staging requires registered binary cold trio")
	}
	accessor, ok := cfg.HistoryAccessorRef(p.manifest, ref)
	if !ok {
		return refs, [32]byte{}, fmt.Errorf("snapshots: history staging missing accessor for %s", ref.Path)
	}
	idx, hasIdx := cfg.HistoryIndexRef(p.manifest, ref)
	if !hasIdx && !accessor.SelfIndexed {
		return refs, [32]byte{}, fmt.Errorf("snapshots: history staging missing index for %s", ref.Path)
	}
	refs = [3]SegmentRef{ref, idx, accessor}
	id, err := historyStagingTrioID(refs)
	if err == nil {
		entry := historyStagingTrio{refs: refs, id: id}
		p.trios[ref.Path] = entry
		if p.triosByID == nil {
			p.triosByID = make(map[[32]byte]historyStagingTrio)
		}
		p.triosByID[id] = entry
	}
	return refs, id, err
}

func historyStagingFileFingerprintSlot(dir string, refs [3]SegmentRef, slot int) (historyStagingFileState, error) {
	if historyStagingSlotOmitted(refs, slot) {
		return historyStagingFileState{omitted: true}, nil
	}
	return historyStagingFileFingerprint(dir, refs[slot])
}

func historyStagingFileFingerprint(dir string, ref SegmentRef) (historyStagingFileState, error) {
	if ref.Path == "" {
		return historyStagingFileState{}, errors.New("snapshots: cold trio file path is empty")
	}
	path := filepath.Join(dir, ref.Path)
	info, err := os.Lstat(path)
	if err != nil {
		return historyStagingFileState{}, err
	}
	if !info.Mode().IsRegular() || info.Size() < 0 || uint64(info.Size()) != ref.Size {
		return historyStagingFileState{}, fmt.Errorf("snapshots: cold trio file identity changed: %s", path)
	}
	changeTime, known := historyStagingChangeTime(info)
	return historyStagingFileState{info: info, changeTime: changeTime, hasChangeTime: known}, nil
}

func historyStagingCheckFileStates(dir string, refs [3]SegmentRef, states [3]historyStagingFileState) error {
	for i, ref := range refs {
		after, err := historyStagingFileFingerprintSlot(dir, refs, i)
		if err != nil || !after.unchanged(states[i]) {
			return fmt.Errorf("snapshots: cold trio changed during proof: %s", ref.Path)
		}
	}
	return nil
}

func (p *HistoryStagingColdProver) authenticate(ctx context.Context, refs [3]SegmentRef, id [32]byte) (retErr error) {
	if ctx != nil {
		if collector, ok := ctx.Value(historyStagingPhysicalFactKey{}).(*HistoryStagingPhysicalFactCollector); ok {
			defer func() {
				if retErr == nil {
					if states, present := p.verified[id]; present {
						collector.record(p.dir, id, refs, states)
					}
				}
			}()
		}
	}
	var states [3]historyStagingFileState
	for i := range refs {
		state, err := historyStagingFileFingerprintSlot(p.dir, refs, i)
		if err != nil {
			return err
		}
		states[i] = state
	}
	if cached, ok := p.verified[id]; ok {
		match := true
		for i := range states {
			match = match && cached[i].same(states[i])
		}
		if match {
			return nil
		}
	}
	globalKey := sha256.Sum256(append(append([]byte("gtron-history-staging-trio-auth-v1\x00"), p.dir...), id[:]...))
	// A cooperative owner may release the shared maintenance token. Never
	// own or wait on a global flight here: a flight waiter may hold that token
	// while the owner tries to reacquire it. Cache hits remain safe; misses run
	// the identical full proof independently, publishing only authenticated bytes.
	if maintenance.HasWorkCheckpoint(ctx) {
		historyStagingPinnedProofCache.Lock()
		cached, hit := historyStagingPinnedProofCache.trios[globalKey]
		historyStagingPinnedProofCache.Unlock()
		if hit && cached[0].same(states[0]) && cached[1].same(states[1]) && cached[2].same(states[2]) {
			p.verified[id] = states
			return nil
		}
		p.stats.FullTrioAuthenticates++
		var err error
		if p.testAuth != nil {
			err = p.testAuth(ctx, refs)
		} else {
			err = VerifyHistorySegmentWithCompanionsContext(ctx, p.dir, p.manifest, refs[0])
		}
		if err == nil {
			err = historyStagingCheckFileStates(p.dir, refs, states)
		}
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return err
		}
		historyStagingPinnedProofCache.Lock()
		if len(historyStagingPinnedProofCache.trios) >= historyStagingPinnedProofCacheEntries {
			for old := range historyStagingPinnedProofCache.trios {
				delete(historyStagingPinnedProofCache.trios, old)
				break
			}
		}
		historyStagingPinnedProofCache.trios[globalKey] = states
		historyStagingPinnedProofCache.Unlock()
		p.verified[id] = states
		return nil
	}
	for {
		if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
			return err
		}
		historyStagingPinnedProofCache.Lock()
		shared, hit := historyStagingPinnedProofCache.trios[globalKey]
		if hit {
			match := true
			for i := range states {
				match = match && shared[i].same(states[i])
			}
			if match {
				historyStagingPinnedProofCache.Unlock()
				p.verified[id] = states
				return nil
			}
		}
		if flight := historyStagingPinnedProofCache.flights[globalKey]; flight != nil {
			historyStagingPinnedProofCache.Unlock()
			if p.testWait != nil {
				p.testWait()
			}
			select {
			case <-flight:
				// A cancelled or failed owner never installs a success; retry with
				// this waiter's own context and file fingerprint.
				if err := historyStagingCheckFileStates(p.dir, refs, states); err != nil {
					return err
				}
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if len(historyStagingPinnedProofCache.flights) >= 8 {
			var flight chan struct{}
			for _, pending := range historyStagingPinnedProofCache.flights {
				flight = pending
				break
			}
			historyStagingPinnedProofCache.Unlock()
			select {
			case <-flight:
				if err := historyStagingCheckFileStates(p.dir, refs, states); err != nil {
					return err
				}
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		flight := make(chan struct{})
		historyStagingPinnedProofCache.flights[globalKey] = flight
		historyStagingPinnedProofCache.Unlock()

		p.stats.FullTrioAuthenticates++
		var err error
		if p.testAuth != nil {
			err = p.testAuth(ctx, refs)
		} else {
			err = VerifyHistorySegmentWithCompanionsContext(ctx, p.dir, p.manifest, refs[0])
		}
		if err == nil {
			for i, ref := range refs {
				after, fingerprintErr := historyStagingFileFingerprintSlot(p.dir, refs, i)
				if fingerprintErr != nil || !after.unchanged(states[i]) {
					err = fmt.Errorf("snapshots: cold trio changed during authentication: %s", ref.Path)
					break
				}
			}
		}
		historyStagingPinnedProofCache.Lock()
		if err == nil {
			if len(historyStagingPinnedProofCache.trios) >= historyStagingPinnedProofCacheEntries {
				for key := range historyStagingPinnedProofCache.trios {
					delete(historyStagingPinnedProofCache.trios, key)
					break
				}
			}
			historyStagingPinnedProofCache.trios[globalKey] = states
			p.verified[id] = states
		}
		delete(historyStagingPinnedProofCache.flights, globalKey)
		close(flight)
		historyStagingPinnedProofCache.Unlock()
		return err
	}
}

func historyStagingRangeDigest(blocks []rawdb.HistoryStagingBlockProof) [32]byte {
	h := sha256.New()
	h.Write([]byte("gtron-history-staging-txrange-v1\x00"))
	var number [8]byte
	for _, block := range blocks {
		for _, value := range []uint64{block.Number, block.BeginTxNum, block.EndTxNum} {
			binary.BigEndian.PutUint64(number[:], value)
			h.Write(number[:])
		}
		h.Write(block.Hash[:])
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func historyStagingRecordDigest(change *rawdb.StateDomainChange, ordinal uint64) [32]byte {
	digest, _ := historyStagingRecordDigestStream(change, ordinal, uint64(len(change.Prev)), func(dst io.Writer) error {
		_, err := dst.Write(change.Prev)
		return err
	})
	return digest
}

func historyStagingRecordDigestStream(change *rawdb.StateDomainChange, ordinal, prevLength uint64, writePrev func(io.Writer) error) ([32]byte, error) {
	h := sha256.New()
	h.Write([]byte("gtron-history-staging-change-v2\x00"))
	var number [8]byte
	// Seq is stored in hot packs but may be reconstructed with a different
	// numeric value by cold v5/merge. Its order within one TxNum is observable
	// by rollback readers, so bind the stable ordinal rather than raw Seq.
	for _, value := range []uint64{change.BlockNum, change.TxNum, ordinal, uint64(change.FlatDomain), change.Generation, uint64(change.Domain)} {
		binary.BigEndian.PutUint64(number[:], value)
		h.Write(number[:])
	}
	h.Write(change.BlockHash[:])
	h.Write(change.Owner[:])
	binary.BigEndian.PutUint64(number[:], uint64(len(change.Key)))
	h.Write(number[:])
	h.Write(change.Key)
	binary.BigEndian.PutUint64(number[:], prevLength)
	h.Write(number[:])
	if err := writePrev(h); err != nil {
		return [32]byte{}, err
	}
	if change.PrevExists {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func (p *HistoryStagingColdProver) Build(ctx context.Context, blocks []rawdb.HistoryStagingBlockProof, needed []bool) ([]rawdb.HistoryStagingColdSpan, error) {
	return p.buildWithRecords(ctx, blocks, needed, nil)
}

// consume synchronously receives the same complete record digests used for
// each new span. Rebinding can compare the old logical range without decoding
// and hashing that cold range a second time.
func (p *HistoryStagingColdProver) buildWithRecords(ctx context.Context, blocks []rawdb.HistoryStagingBlockProof, needed []bool, consume func([][32]byte) error) ([]rawdb.HistoryStagingColdSpan, error) {
	if p == nil || ctx == nil || len(blocks) != int(rawdb.StateHistoryChunkBucketBlocks) || len(needed) != len(blocks) {
		return nil, errors.New("snapshots: staging proof needs one full bucket and matching cold mask")
	}
	if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
		return nil, err
	}
	first, last, err := rawdb.StateHistoryChunkBucketBounds(blocks[0].Number / rawdb.StateHistoryChunkBucketBlocks)
	if err != nil || first < rawdb.StateHistoryChunkBucketBlocks ||
		first != blocks[0].Number || last != blocks[len(blocks)-1].Number {
		return nil, errors.New("snapshots: cold proof must cover one complete non-genesis bucket")
	}
	for i, block := range blocks {
		if block.Hash == ([32]byte{}) || block.EndTxNum < block.BeginTxNum ||
			(i > 0 && (block.Number != blocks[i-1].Number+1 || block.BeginTxNum != blocks[i-1].EndTxNum+1)) {
			return nil, fmt.Errorf("snapshots: invalid staging canonical range at offset %d", i)
		}
	}
	refs := p.refs
	owners := make([]int, len(blocks))
	for i := range owners {
		owners[i] = -1
		if !needed[i] {
			continue
		}
		block := blocks[i]
		if block.BeginTxNum < p.manifest.VisibleTxStart || block.EndTxNum > p.manifest.VisibleTxEnd {
			return nil, fmt.Errorf("snapshots: block %d outside visible cold range", block.Number)
		}
		// The manifest can contain tens of thousands of segments. One binary
		// search per missing block avoids scanning the full catalog per bucket.
		pastCandidate := sort.Search(len(refs), func(j int) bool {
			return refs[j].FromTxNum > block.BeginTxNum
		})
		if pastCandidate > 0 {
			ref := refs[pastCandidate-1]
			if block.BeginTxNum >= ref.FromTxNum && block.EndTxNum <= ref.ToTxNum {
				owners[i] = pastCandidate - 1
			}
		}
		if owners[i] == -1 {
			return nil, fmt.Errorf("snapshots: no complete cold trio for block %d", blocks[i].Number)
		}
	}
	var spans []rawdb.HistoryStagingColdSpan
	for start := 0; start < len(blocks); {
		if owners[start] == -1 {
			start++
			continue
		}
		end := start + 1
		for end < len(blocks) && owners[end] == owners[start] && needed[end] {
			end++
		}
		ref := refs[owners[start]]
		trio, id, err := p.trio(ref)
		if err != nil {
			return nil, err
		}
		if err := p.authenticate(ctx, trio, id); err != nil {
			return nil, err
		}
		span, err := p.buildSpanWithRecords(ctx, ref, id, blocks[start:end], consume)
		if err != nil {
			return nil, err
		}
		spans = append(spans, span)
		start = end
	}
	return spans, nil
}

func (p *HistoryStagingColdProver) openSpanTrio(ctx context.Context, ref SegmentRef, id [32]byte) (*historyStagingOpenTrio, error) {
	if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
		return nil, err
	}
	refs, actualID, err := p.trio(ref)
	if err != nil || actualID != id {
		return nil, errors.New("snapshots: cold proof trio identity changed")
	}
	if p.open != nil {
		if p.open.id == id {
			if err := historyStagingCheckFileStates(p.dir, refs, p.open.states); err != nil {
				_ = p.Close()
				return nil, err
			}
			p.stats.ReaderReuses++
			return p.open, nil
		}
		if err := p.Close(); err != nil {
			return nil, err
		}
	}
	var states [3]historyStagingFileState
	for i := range refs {
		states[i], err = historyStagingFileFingerprintSlot(p.dir, refs, i)
		if err != nil {
			return nil, err
		}
	}
	verified, ok := p.verified[id]
	if !ok {
		return nil, errors.New("snapshots: cold proof trio was not authenticated")
	}
	for i := range states {
		if !states[i].unchanged(verified[i]) {
			return nil, errors.New("snapshots: cold proof trio changed after authentication")
		}
	}
	history, size, header, err := openHistorySegmentForReadWithCacheLimitContext(ctx, p.dir, ref, 4)
	if err != nil {
		return nil, err
	}
	p.stats.HistoryOpens++
	var (
		index        historySegmentReader
		indexHeader  stateDomainChangeBinaryHeader
		accessor     historySegmentReader
		accessorSize uint64
		txRuns       *historyTxTable
		locator      *historyAccessorOffsetResolver
	)
	if refs[1].Path != "" {
		index, indexHeader, err = openStateDomainChangeBinaryIndexReaderContext(ctx, p.dir, refs[1])
		if err != nil {
			_ = history.Close()
			return nil, err
		}
		p.stats.IndexOpens++
		if indexHeader.fromTxNum != ref.FromTxNum || indexHeader.toTxNum != ref.ToTxNum {
			_ = index.Close()
			_ = history.Close()
			return nil, errors.New("snapshots: cold proof history/index range mismatch")
		}
	} else {
		if !refs[2].SelfIndexed {
			_ = history.Close()
			return nil, errors.New("snapshots: cold proof missing index companion")
		}
		var accHeader stateDomainChangeBinaryHeader
		accessor, accHeader, accessorSize, err = openStateDomainChangeBinaryAccessorReaderContext(ctx, p.dir, refs[2])
		if err != nil {
			_ = history.Close()
			return nil, err
		}
		if !isHistorySelfIndexedFormat(header.version, accHeader.version) {
			_ = accessor.Close()
			_ = history.Close()
			return nil, fmt.Errorf("snapshots: cold proof self-indexed accessor %q has unsupported pair history v%d / accessor v%d", refs[2].Path, header.version, accHeader.version)
		}
		if header.version == stateDomainChangeBinaryVersionV6 {
			v7Header, err := decodeStateDomainChangeBinaryAccessorV7Header(contextReaderAt{ctx: ctx, r: accessor}, accessorSize)
			if err != nil || v7Header.txRuns == nil {
				_ = accessor.Close()
				_ = history.Close()
				if err == nil {
					err = errors.New("snapshots: cold proof self-indexed accessor missing GTTRUN11")
				}
				return nil, err
			}
			txRuns = v7Header.txRuns
			locator = newHistoryAccessorOffsetResolver(contextReaderAt{ctx: ctx, r: accessor}, v7Header)
		}
	}
	if err := historyStagingCheckFileStates(p.dir, refs, states); err != nil {
		if index != nil {
			_ = index.Close()
		}
		if accessor != nil {
			_ = accessor.Close()
		}
		_ = history.Close()
		return nil, err
	}
	p.open = &historyStagingOpenTrio{id: id, refs: refs, states: states,
		history: history, historySize: size, header: header,
		index: index, indexHeader: indexHeader,
		accessor: accessor, accessorSize: accessorSize, txRuns: txRuns, locator: locator}
	return p.open, nil
}

func (p *HistoryStagingColdProver) collectSpanRecords(ctx context.Context, ref SegmentRef, id [32]byte, blocks []rawdb.HistoryStagingBlockProof) ([][32]byte, error) {
	p.stats.SpanRecordWalks++
	open, err := p.openSpanTrio(ctx, ref, id)
	if err != nil {
		return nil, err
	}
	if !p.reuse {
		defer p.Close()
	}
	history := contextReaderAt{ctx: ctx, r: open.history}
	// Authenticate the whole bucket's contiguous fixed-width range table once.
	// Reusing these exact rows for hydration avoids O(blocks*log(segment))
	// point reads and still binds every zero-change block to its canonical hash.
	certifiedRanges, err := historyStagingCertifiedRanges(ctx, history, open.historySize, ref, open.header, blocks)
	if err != nil {
		return nil, err
	}
	rangeIndex := 0

	var records [][32]byte
	var previousTx, ordinal uint64
	var havePrevious bool
	first, last := blocks[0], blocks[len(blocks)-1]
	visitEntry := func(txNum, startOffset, startRecIdx, count uint64) error {
		offset := startOffset
		for j := uint64(0); j < count; j++ {
			recordIndex := startRecIdx + j
			change, next, err := readStateDomainChangeBinaryRecordFrame(history,
				offset, open.historySize, open.header.version, recordIndex, false)
			if err != nil {
				return err
			}
			if change == nil {
				return errors.New("snapshots: nil cold proof record")
			}
			if open.header.version == stateDomainChangeBinaryVersionV5 || open.header.version == stateDomainChangeBinaryVersionV6 {
				for rangeIndex < len(certifiedRanges) && change.TxNum > certifiedRanges[rangeIndex].EndTxNum {
					rangeIndex++
				}
				if rangeIndex == len(certifiedRanges) || change.TxNum < certifiedRanges[rangeIndex].BeginTxNum {
					return errors.New("snapshots: cold record outside certified transaction ranges")
				}
				if err := hydrateStateDomainChangeBinaryRecordV5FromRange(&certifiedRanges[rangeIndex], recordIndex, change); err != nil {
					return err
				}
			}
			if change.TxNum != txNum {
				return errors.New("snapshots: cold proof index/record tx mismatch")
			}
			if change.TxNum >= first.BeginTxNum {
				if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
					return err
				}
				if change == nil || change.BlockNum < first.Number || change.BlockNum > last.Number {
					return errors.New("snapshots: cold record outside certified block span")
				}
				block := blocks[change.BlockNum-first.Number]
				if change.BlockHash != block.Hash || change.TxNum < block.BeginTxNum || change.TxNum > block.EndTxNum ||
					len(records) >= historyStagingProofMaxRecords {
					return errors.New("snapshots: cold record mismatch or staging proof row limit exceeded")
				}
				if havePrevious && change.TxNum < previousTx {
					return errors.New("snapshots: cold record transaction order regressed")
				}
				if !havePrevious || change.TxNum != previousTx {
					ordinal = 0
				} else if ordinal == ^uint64(0) {
					return errors.New("snapshots: cold record ordinal overflow")
				} else {
					ordinal++
				}
				previousTx, havePrevious = change.TxNum, true
				digest, err := historyStagingRecordDigestStream(change, ordinal, uint64(len(change.Prev)), func(dst io.Writer) error {
					_, err := (contextWriter{ctx: ctx, w: dst}).Write(change.Prev)
					return err
				})
				if err != nil {
					return err
				}
				records = append(records, digest)
			}
			offset = next
		}
		return nil
	}
	if open.header.version == stateDomainChangeBinaryVersionV7 {
		kc := unwrapHistoryKeyClusteredSegmentReader(open.history)
		if kc == nil || open.accessor == nil {
			return nil, errors.New("snapshots: cold proof V7 missing key-clustered reader or V13 accessor")
		}
		histReader, _ := open.history.(*stateDomainChangeHistoryReader)
		if err := kc.IterateChronological(ctx, p.dir, contextReaderAt{ctx: ctx, r: open.accessor}, open.accessorSize, first.BeginTxNum, last.EndTxNum, false, histReader, func(change *rawdb.StateDomainChange, txSubSeq uint32) (bool, error) {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return false, err
			}
			for rangeIndex < len(certifiedRanges) && change.TxNum > certifiedRanges[rangeIndex].EndTxNum {
				rangeIndex++
			}
			if rangeIndex == len(certifiedRanges) || change.TxNum < certifiedRanges[rangeIndex].BeginTxNum {
				return false, errors.New("snapshots: cold record outside certified transaction ranges")
			}
			if err := hydrateStateDomainChangeBinaryRecordV5FromRange(&certifiedRanges[rangeIndex], uint64(txSubSeq), change); err != nil {
				return false, err
			}
			if change.BlockNum < first.Number || change.BlockNum > last.Number {
				return false, errors.New("snapshots: cold record outside certified block span")
			}
			block := blocks[change.BlockNum-first.Number]
			if change.BlockHash != block.Hash || change.TxNum < block.BeginTxNum || change.TxNum > block.EndTxNum ||
				len(records) >= historyStagingProofMaxRecords {
				return false, errors.New("snapshots: cold record mismatch or staging proof row limit exceeded")
			}
			if havePrevious && change.TxNum < previousTx {
				return false, errors.New("snapshots: cold record transaction order regressed")
			}
			if !havePrevious || change.TxNum != previousTx {
				ordinal = 0
			} else if ordinal == ^uint64(0) {
				return false, errors.New("snapshots: cold record ordinal overflow")
			} else {
				ordinal++
			}
			if uint64(txSubSeq) != ordinal {
				return false, errors.New("snapshots: cold V7 record txSubSeq mismatch with chronological ordinal")
			}
			previousTx, havePrevious = change.TxNum, true
			digest, err := historyStagingRecordDigestStream(change, ordinal, uint64(len(change.Prev)), func(dst io.Writer) error {
				_, err := (contextWriter{ctx: ctx, w: dst}).Write(change.Prev)
				return err
			})
			if err != nil {
				return false, err
			}
			records = append(records, digest)
			return true, nil
		}); err != nil {
			return nil, err
		}
	} else if open.index != nil {
		index := contextReaderAt{ctx: ctx, r: open.index}
		start, found, err := stateDomainChangeBinaryIndexLowerBound(index, open.indexHeader.count, first.BeginTxNum)
		if err != nil {
			return nil, err
		}
		if found {
			for i := start; i < open.indexHeader.count; i++ {
				if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
					return nil, err
				}
				entry, err := readStateDomainChangeBinaryIndexEntryAt(index, i)
				if err != nil {
					return nil, err
				}
				if entry.txNum > last.EndTxNum {
					break
				}
				if err := visitEntry(entry.txNum, entry.offset, entry.recordIndex, entry.count); err != nil {
					return nil, err
				}
			}
		}
	} else {
		if err := open.txRuns.IterateRange(first.BeginTxNum, last.EndTxNum, func(run historyTxRun) (bool, error) {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return false, err
			}
			off, err := open.locator.Offset(run.first)
			if err != nil {
				return false, err
			}
			if err := visitEntry(run.tx, off, uint64(run.first), uint64(run.count)); err != nil {
				return false, err
			}
			return true, nil
		}); err != nil {
			return nil, err
		}
	}
	if err := historyStagingCheckFileStates(p.dir, open.refs, open.states); err != nil {
		_ = p.Close()
		return nil, err
	}
	return records, nil
}

func historyStagingSemanticDigest(blocks []rawdb.HistoryStagingBlockProof, records [][32]byte) ([32]byte, [32]byte) {
	sort.Slice(records, func(i, j int) bool { return bytes.Compare(records[i][:], records[j][:]) < 0 })
	h := sha256.New()
	h.Write([]byte("gtron-history-staging-semantic-v1\x00"))
	rangeDigest := historyStagingRangeDigest(blocks)
	h.Write(rangeDigest[:])
	var count [8]byte
	binary.BigEndian.PutUint64(count[:], uint64(len(records)))
	h.Write(count[:])
	for _, record := range records {
		h.Write(record[:])
	}
	var semantic [32]byte
	copy(semantic[:], h.Sum(nil))
	return rangeDigest, semantic
}

// sortHistoryStagingRecordsContext uses in-place heap sorting for cooperative
// proofs, avoiding a second allocation of up to 128 MiB at the row cap. It has
// the same bytewise order as the ordinary digest, with cancellation outside
// comparisons and no comparator-contract changes on errors.
func sortHistoryStagingRecordsContext(ctx context.Context, records [][32]byte) error {
	if !maintenance.HasWorkCheckpoint(ctx) {
		if err := contextError(ctx); err != nil {
			return err
		}
		sort.Slice(records, func(i, j int) bool { return bytes.Compare(records[i][:], records[j][:]) < 0 })
		return contextError(ctx)
	}
	steps := uint64(0)
	down := func(root, end int) error {
		for root < end/2 {
			child := 2*root + 1
			if child+1 < end && bytes.Compare(records[child][:], records[child+1][:]) < 0 {
				child++
			}
			if bytes.Compare(records[root][:], records[child][:]) >= 0 {
				break
			}
			records[root], records[child] = records[child], records[root]
			root = child
			steps++
			if steps%1024 == 0 {
				if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for i := len(records) / 2; i > 0; i-- {
		if i%1024 == 0 {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return err
			}
		}
		if err := down(i-1, len(records)); err != nil {
			return err
		}
	}
	for end := len(records) - 1; end > 0; end-- {
		records[0], records[end] = records[end], records[0]
		if err := down(0, end); err != nil {
			return err
		}
		if end%1024 == 0 {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return err
			}
		}
	}
	return maintenance.WorkCheckpoint(ctx, 0)
}

func historyStagingSemanticDigestContext(ctx context.Context, blocks []rawdb.HistoryStagingBlockProof, records [][32]byte) ([32]byte, [32]byte, error) {
	rangeDigest := historyStagingRangeDigest(blocks)
	semantic, err := historyStagingSemanticDigestFromRangeDigestContext(ctx, rangeDigest, records)
	if err != nil {
		return [32]byte{}, [32]byte{}, err
	}
	return rangeDigest, semantic, nil
}

func historyStagingSemanticDigestFromRangeDigestContext(ctx context.Context, rangeDigest [32]byte, records [][32]byte) ([32]byte, error) {
	if err := sortHistoryStagingRecordsContext(ctx, records); err != nil {
		return [32]byte{}, err
	}
	h := sha256.New()
	h.Write([]byte("gtron-history-staging-semantic-v1\x00"))
	h.Write(rangeDigest[:])
	var count [8]byte
	binary.BigEndian.PutUint64(count[:], uint64(len(records)))
	h.Write(count[:])
	for i, record := range records {
		if i%1024 == 0 {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return [32]byte{}, err
			}
		}
		h.Write(record[:])
	}
	var semantic [32]byte
	copy(semantic[:], h.Sum(nil))
	return semantic, contextError(ctx)
}

func (p *HistoryStagingColdProver) buildSpan(ctx context.Context, ref SegmentRef, id [32]byte, blocks []rawdb.HistoryStagingBlockProof) (rawdb.HistoryStagingColdSpan, error) {
	return p.buildSpanWithRecords(ctx, ref, id, blocks, nil)
}

func (p *HistoryStagingColdProver) buildSpanWithRecords(ctx context.Context, ref SegmentRef, id [32]byte, blocks []rawdb.HistoryStagingBlockProof, consume func([][32]byte) error) (rawdb.HistoryStagingColdSpan, error) {
	if consume == nil && len(blocks) > 0 {
		rangeDigest := historyStagingRangeDigest(blocks)
		if span, ok, err := p.tryGetPrecomputedV7Span(ctx, ref, id, blocks[0].Number, blocks[len(blocks)-1].Number, rangeDigest); err != nil {
			return rawdb.HistoryStagingColdSpan{}, err
		} else if ok {
			return span, nil
		}
	}
	records, err := p.collectSpanRecords(ctx, ref, id, blocks)
	if err != nil {
		return rawdb.HistoryStagingColdSpan{}, err
	}
	rangeDigest, semantic, err := historyStagingSemanticDigestContext(ctx, blocks, records)
	if err != nil {
		return rawdb.HistoryStagingColdSpan{}, err
	}
	if consume != nil {
		if err := consume(records); err != nil {
			return rawdb.HistoryStagingColdSpan{}, err
		}
	}
	first, last := blocks[0], blocks[len(blocks)-1]
	span := rawdb.HistoryStagingColdSpan{From: first.Number, To: last.Number,
		ContentID: id, TxRangeDigest: rangeDigest, RowCount: uint64(len(records))}
	span.SemanticHash = semantic
	return span, nil
}

// VerifyHistoryStagingTargetColdEquivalence proves that every logical record
// in one pinned source bucket (TARGET or reset-replayed SOURCE) is identical to
// authenticated cold history. The cold proof supplies exact canonical ranges,
// including blocks with zero changes. This is required before retiring a
// target's physical payload after cold publication; a matching height alone
// cannot authorize deletion.
func VerifyHistoryStagingTargetColdEquivalence(ctx context.Context, source rawdb.StateHistoryReadView, dir string, manifest *Manifest, blocks []rawdb.HistoryStagingBlockProof) ([]rawdb.HistoryStagingColdSpan, error) {
	needed := make([]bool, len(blocks))
	for i := range needed {
		needed[i] = true
	}
	return verifyHistoryStagingSourceColdMask(ctx, source, dir, manifest, blocks, needed)
}

// VerifyHistoryStagingMixedTargetColdEquivalence extends a certified partial
// cold binding to a complete bucket. Old cold subranges are compared against
// their durable semantic receipts, while only the remaining target-owned
// blocks are compared to the pinned target's actual logical rows. Treating an
// already-pruned target prefix as a zero-change block would be unsafe.
func VerifyHistoryStagingMixedTargetColdEquivalence(ctx context.Context, target rawdb.StateHistoryReadView, dir string, manifest *Manifest, blocks []rawdb.HistoryStagingBlockProof, old rawdb.HistoryStagingColdBinding) ([]rawdb.HistoryStagingColdSpan, error) {
	if len(blocks) != int(rawdb.StateHistoryChunkBucketBlocks) || len(old.Spans) == 0 || old.Bucket != blocks[0].Number/rawdb.StateHistoryChunkBucketBlocks {
		return nil, errors.New("snapshots: invalid mixed target cold binding")
	}
	if _, err := RebindHistoryStagingColdBinding(ctx, dir, manifest, old, blocks); err != nil {
		return nil, err
	}
	remaining := make([]bool, len(blocks))
	for i := range remaining {
		remaining[i] = true
	}
	for _, span := range old.Spans {
		for i := int(span.From - blocks[0].Number); i <= int(span.To-blocks[0].Number); i++ {
			remaining[i] = false
		}
	}
	if _, err := verifyHistoryStagingSourceColdMask(ctx, target, dir, manifest, blocks, remaining); err != nil {
		return nil, err
	}
	full := make([]bool, len(blocks))
	for i := range full {
		full[i] = true
	}
	return BuildHistoryStagingColdSpans(ctx, dir, manifest, blocks, full)
}

func verifyHistoryStagingSourceColdMask(ctx context.Context, source rawdb.StateHistoryReadView, dir string, manifest *Manifest, blocks []rawdb.HistoryStagingBlockProof, needed []bool) ([]rawdb.HistoryStagingColdSpan, error) {
	if source == nil || !source.IsPinnedKeyValueView() || ctx == nil {
		return nil, errors.New("snapshots: target/cold equivalence requires a pinned source")
	}
	spans, err := BuildHistoryStagingColdSpans(ctx, dir, manifest, blocks, needed)
	if err != nil {
		return nil, err
	}
	if len(spans) == 0 {
		return spans, nil
	}
	records := make([][][32]byte, len(spans))
	previousTx := make([]uint64, len(spans))
	ordinals := make([]uint64, len(spans))
	havePrevious := make([]bool, len(spans))
	var rowCount int
	spanIndex := 0
	err = rawdb.IterateStateHistorySpanBlocks(ctx, source, blocks[0].Number, blocks[len(blocks)-1].Number,
		blocks[0].BeginTxNum, blocks[len(blocks)-1].EndTxNum, func(block *rawdb.StateHistorySpanBlock) (bool, error) {
			info := block.Info()
			if info.BlockNum < blocks[0].Number || info.BlockNum > blocks[len(blocks)-1].Number {
				return false, errors.New("snapshots: target span escaped certified bucket")
			}
			want := blocks[info.BlockNum-blocks[0].Number]
			if info.BlockHash != want.Hash || info.BeginTxNum != want.BeginTxNum || info.EndTxNum != want.EndTxNum {
				return false, fmt.Errorf("%w at block %d txrange", ErrHistoryStagingColdSemanticMismatch, info.BlockNum)
			}
			for spanIndex < len(spans) && info.BlockNum > spans[spanIndex].To {
				spanIndex++
			}
			if spanIndex >= len(spans) || info.BlockNum < spans[spanIndex].From {
				return true, nil // Already certified by an old cold binding.
			}
			_, err := block.IterateRows(func(row *rawdb.StateHistorySpanRow) (bool, error) {
				if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
					return false, err
				}
				if row == nil || row.Change.BlockNum != info.BlockNum || row.Change.BlockHash != info.BlockHash ||
					row.Change.TxNum < info.BeginTxNum || row.Change.TxNum > info.EndTxNum {
					return false, fmt.Errorf("%w at block %d row", ErrHistoryStagingColdSemanticMismatch, info.BlockNum)
				}
				if rowCount >= historyStagingProofMaxRecords {
					return false, errors.New("snapshots: target/cold equivalence row budget exceeded")
				}
				if havePrevious[spanIndex] && row.Change.TxNum < previousTx[spanIndex] {
					return false, fmt.Errorf("%w at block %d transaction order", ErrHistoryStagingColdSemanticMismatch, info.BlockNum)
				}
				if !havePrevious[spanIndex] || row.Change.TxNum != previousTx[spanIndex] {
					ordinals[spanIndex] = 0
				} else if ordinals[spanIndex] == ^uint64(0) {
					return false, errors.New("snapshots: target/cold ordinal overflow")
				} else {
					ordinals[spanIndex]++
				}
				previousTx[spanIndex], havePrevious[spanIndex] = row.Change.TxNum, true
				digest, err := historyStagingRecordDigestStream(&row.Change, ordinals[spanIndex], row.PrevLength, func(dst io.Writer) error {
					return block.WritePrevTo(row, contextWriter{ctx: ctx, w: dst})
				})
				if err != nil {
					return false, err
				}
				records[spanIndex] = append(records[spanIndex], digest)
				rowCount++
				return true, nil
			})
			return true, err
		})
	if err != nil {
		return nil, err
	}
	for i, span := range spans {
		start, end := int(span.From-blocks[0].Number), int(span.To-blocks[0].Number)+1
		rangeDigest, semantic, err := historyStagingSemanticDigestContext(ctx, blocks[start:end], records[i])
		if err != nil {
			return nil, err
		}
		if rangeDigest != span.TxRangeDigest || semantic != span.SemanticHash || uint64(len(records[i])) != span.RowCount {
			return nil, fmt.Errorf("%w in bucket span [%d,%d]", ErrHistoryStagingColdSemanticMismatch, span.From, span.To)
		}
	}
	return spans, nil
}

// VerifyHistoryStagingColdBinding reauthenticates the current manifest's
// physical trio and semantic content without trusting its generation number.
func VerifyHistoryStagingColdBinding(ctx context.Context, dir string, manifest *Manifest, binding rawdb.HistoryStagingColdBinding, blocks []rawdb.HistoryStagingBlockProof) error {
	prover, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		return err
	}
	defer prover.Close()
	return prover.VerifyBinding(ctx, binding, blocks)
}

// VerifyBinding keeps the complete per-span semantic check while allowing an
// offline worker to reuse its authenticated reader between adjacent buckets.
func (p *HistoryStagingColdProver) VerifyBinding(ctx context.Context, binding rawdb.HistoryStagingColdBinding, blocks []rawdb.HistoryStagingBlockProof) error {
	p.stats.SemanticBindingVerifies++
	if len(blocks) != int(rawdb.StateHistoryChunkBucketBlocks) || len(binding.Spans) == 0 ||
		binding.Bucket != blocks[0].Number/rawdb.StateHistoryChunkBucketBlocks {
		return errors.New("snapshots: invalid cold binding proof coverage")
	}
	var previous uint64
	for i, span := range binding.Spans {
		if span.From < blocks[0].Number || span.To > blocks[len(blocks)-1].Number || span.To < span.From ||
			(i > 0 && span.From <= previous) {
			return fmt.Errorf("snapshots: cold binding span %d is outside its bucket or overlaps", i)
		}
		previous = span.To
		needed := make([]bool, len(blocks))
		for j := int(span.From - blocks[0].Number); j <= int(span.To-blocks[0].Number); j++ {
			needed[j] = true
		}
		got, err := p.Build(ctx, blocks, needed)
		if err != nil {
			return err
		}
		if len(got) != 1 || got[0] != span {
			return fmt.Errorf("snapshots: cold binding span %d semantic identity differs", i)
		}
	}
	return nil
}

// RebindHistoryStagingColdBinding verifies every old logical subrange against
// the current manifest and returns a candidate binding with current trio IDs.
// A replacement merge may turn two trios into one (or vice versa); identity
// and span count may change, but the old per-subrange semantic commitment may
// not. The caller still owns durable publication and old-file lease handling.
func RebindHistoryStagingColdBinding(ctx context.Context, dir string, manifest *Manifest, binding rawdb.HistoryStagingColdBinding, blocks []rawdb.HistoryStagingBlockProof) (rawdb.HistoryStagingColdBinding, error) {
	var zero rawdb.HistoryStagingColdBinding
	prover, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		return zero, err
	}
	defer prover.Close()
	prover.EnableReaderReuse()
	return rebindHistoryStagingColdBinding(ctx, prover, binding, blocks)
}

func rebindHistoryStagingColdBinding(ctx context.Context, prover *HistoryStagingColdProver, binding rawdb.HistoryStagingColdBinding, blocks []rawdb.HistoryStagingBlockProof) (rawdb.HistoryStagingColdBinding, error) {
	var zero rawdb.HistoryStagingColdBinding
	if len(blocks) != int(rawdb.StateHistoryChunkBucketBlocks) ||
		binding.BindingEpoch == ^uint64(0) || len(binding.Spans) == 0 {
		return zero, errors.New("snapshots: invalid old cold binding for rebind")
	}
	result := binding
	result.BindingEpoch++
	result.ManifestEpoch = prover.manifest.Generation
	result.Spans = nil
	usedIDs := make(map[[32]byte]struct{}, len(binding.Spans))
	var previous uint64
	for i, old := range binding.Spans {
		if old.From > old.To || old.From < blocks[0].Number ||
			old.To > blocks[len(blocks)-1].Number ||
			(i > 0 && old.From <= previous) ||
			old.ContentID == ([32]byte{}) || old.SemanticHash == ([32]byte{}) ||
			old.TxRangeDigest == ([32]byte{}) {
			return zero, fmt.Errorf("snapshots: invalid old cold binding span %d", i)
		}
		previous = old.To
		start := int(old.From - blocks[0].Number)
		end := int(old.To-blocks[0].Number) + 1
		// KC-13 fast path: when the entire old span maps onto a single active
		// V7 segment covered by the single-pass precomputed span table, verify
		// the 72-byte span receipt directly without re-scanning or retaining
		// per-record digest slices.
		if preSpan, ok, err := prover.tryRebindSinglePrecomputedV7Span(ctx, blocks, start, end); err != nil {
			return zero, err
		} else if ok {
			if preSpan.TxRangeDigest != old.TxRangeDigest ||
				preSpan.SemanticHash != old.SemanticHash ||
				preSpan.RowCount != old.RowCount {
				return zero, fmt.Errorf("%w in [%d,%d]", ErrHistoryStagingColdSemanticMismatch, old.From, old.To)
			}
			usedIDs[preSpan.ContentID] = struct{}{}
			result.Spans = append(result.Spans, preSpan)
			continue
		}
		mask := make([]bool, len(blocks))
		for j := start; j < end; j++ {
			mask[j] = true
		}
		var records [][32]byte
		current, err := prover.buildWithRecords(ctx, blocks, mask, func(part [][32]byte) error {
			if len(part) > historyStagingProofMaxRecords-len(records) {
				return errors.New("snapshots: rebind semantic record budget exceeded")
			}
			records = append(records, part...)
			return maintenance.WorkCheckpoint(ctx, 0)
		})
		if err != nil {
			return zero, err
		}
		txDigest, semantic, err := historyStagingSemanticDigestContext(ctx, blocks[start:end], records)
		if err != nil {
			return zero, err
		}
		if txDigest != old.TxRangeDigest || semantic != old.SemanticHash ||
			uint64(len(records)) != old.RowCount {
			return zero, fmt.Errorf("%w in [%d,%d]", ErrHistoryStagingColdSemanticMismatch, old.From, old.To)
		}
		for _, sp := range current {
			usedIDs[sp.ContentID] = struct{}{}
		}
		result.Spans = append(result.Spans, current...)
	}
	// NEW-03: Recheck file stability ONLY for trios actually used by THIS
	// binding (O(1) per binding) rather than every trio accumulated in a
	// shared prover across reconciliation (O(K^2)).
	for id := range usedIDs {
		trio, okTrio := prover.triosByID[id]
		if !okTrio {
			continue
		}
		if states, ok := prover.verified[id]; ok {
			if err := historyStagingCheckFileStates(prover.dir, trio.refs, states); err != nil {
				return zero, err
			}
		}
	}
	if err := contextError(ctx); err != nil {
		return zero, err
	}
	return result, nil
}

// PrepareOfflineBinding authenticates semantics once and returns an immutable
// file-identity check for ordered offline publication. The caller must hold the
// exclusive cold-directory and store locks and keep this manifest fixed until
// consumption. This is not authorization for an online publication or GC.
// The returned check shares no mutable readers or prover state with a worker.
func (p *HistoryStagingColdProver) PrepareOfflineBinding(ctx context.Context, binding rawdb.HistoryStagingColdBinding, blocks []rawdb.HistoryStagingBlockProof) (func(context.Context) error, error) {
	if err := p.VerifyBinding(ctx, binding, blocks); err != nil {
		return nil, err
	}
	type files struct {
		refs   [3]SegmentRef
		states [3]historyStagingFileState
	}
	captured := make([]files, 0, len(binding.Spans))
	seen := make(map[[32]byte]bool)
	for _, span := range binding.Spans {
		if seen[span.ContentID] {
			continue
		}
		seen[span.ContentID] = true
		refIndex := sort.Search(len(p.refs), func(i int) bool { return p.refs[i].ToTxNum >= blocks[span.From-blocks[0].Number].BeginTxNum })
		if refIndex == len(p.refs) {
			return nil, errors.New("snapshots: offline certified trio missing")
		}
		refs, id, err := p.trio(p.refs[refIndex])
		if err != nil || id != span.ContentID {
			return nil, errors.New("snapshots: offline certified trio differs")
		}
		states, ok := p.verified[id]
		if !ok {
			return nil, errors.New("snapshots: offline certified trio unauthenticated")
		}
		if err := historyStagingCheckFileStates(p.dir, refs, states); err != nil {
			return nil, err
		}
		captured = append(captured, files{refs, states})
	}
	dir := p.dir
	return func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, item := range captured {
			if err := historyStagingCheckFileStates(dir, item.refs, item.states); err != nil {
				return err
			}
		}
		return ctx.Err()
	}, nil
}

// historyStagingCertifiedRanges reads at most one bucket (64 KiB) after a
// logarithmic lower-bound lookup. Complete trio authentication has already
// checked ordering; this pass additionally checks every expected block row.
func historyStagingCertifiedRanges(ctx context.Context, reader io.ReaderAt, size uint64, ref SegmentRef,
	header stateDomainChangeBinaryHeader, blocks []rawdb.HistoryStagingBlockProof) ([]rawdb.StateTxRange, error) {
	if len(blocks) == 0 || len(blocks) > int(rawdb.StateHistoryChunkBucketBlocks) {
		return nil, errors.New("snapshots: invalid certified range size")
	}
	count, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, size, ref, header)
	if err != nil {
		return nil, err
	}
	low, high := uint64(0), count
	var scratch rawdb.StateTxRange
	for low < high {
		if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
			return nil, err
		}
		mid := low + (high-low)/2
		if err := readStateDomainChangeBinaryTxRangeAtInto(reader, ref, header.version, mid, &scratch); err != nil {
			return nil, err
		}
		if scratch.BlockNum < blocks[0].Number {
			low = mid + 1
		} else {
			high = mid
		}
	}
	if uint64(len(blocks)) > count-low {
		return nil, errors.New("snapshots: cold block range table incomplete")
	}
	offset := stateDomainChangeBinaryTxRangeTableStart(header.version) + 8 + low*stateDomainChangeBinaryTxRangeSize
	length := uint64(len(blocks)) * stateDomainChangeBinaryTxRangeSize
	if payloadOffset > uint64(1<<63-1) || offset > payloadOffset || length > payloadOffset-offset {
		return nil, errors.New("snapshots: cold block range table overflow")
	}
	data := make([]byte, int(length))
	if _, err := reader.ReadAt(data, int64(offset)); err != nil {
		return nil, err
	}
	rows := make([]rawdb.StateTxRange, len(blocks))
	for i, block := range blocks {
		if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
			return nil, err
		}
		decodeStateDomainChangeBinaryTxRangeInto(&rows[i], data[i*stateDomainChangeBinaryTxRangeSize:(i+1)*stateDomainChangeBinaryTxRangeSize])
		if err := validateStateDomainChangeBinaryTxRange(ref, &rows[i], low+uint64(i), nil); err != nil {
			return nil, err
		}
		want := rawdb.StateTxRange{BlockNum: block.Number, BlockHash: block.Hash, BeginTxNum: block.BeginTxNum, EndTxNum: block.EndTxNum}
		if rows[i] != want || block.BeginTxNum < ref.FromTxNum || block.EndTxNum > ref.ToTxNum {
			return nil, fmt.Errorf("snapshots: offline cold block range mismatch at block %d", block.Number)
		}
	}
	return rows, nil
}

const (
	// historyStagingV7PrecomputeInlineLimit bounds in-memory precompute records
	// before spilling lazily to a bounded 32 MiB external sort collector. Above
	// this threshold, precomputation STILL completes in ONE single pass over V7
	// pages regardless of whether the segment covers 2M, 4M, or 125M records.
	historyStagingV7PrecomputeInlineLimit    = 524_288
	historyStagingV7PrecomputeETLBuffer      = 32 << 20
	historyStagingV7PrecomputedMaxTrios      = 16
	// Each cached span entry stores a 48B map key + 120B HistoryStagingColdSpan
	// (~220B with Go map overhead); capping total spans at 65,536 keeps aggregate
	// cache memory strictly <= ~14 MiB across all cached trios.
	historyStagingV7PrecomputedMaxTotalSpans = 65_536
	// In-memory StateTxRange table load limit (~14 MiB at 56B/row) to eliminate
	// per-record on-disk binary searches during single-pass V7 page scans.
	historyStagingV7PrecomputeInMemTxRanges  = 262_144
)

var (
	testHistoryStagingV7PrecomputeInlineLimit      int
	testHistoryStagingV7PrecomputeMaxBatchSpans    int
	testHistoryStagingV7PrecomputeMaxBatchTxRanges uint64
)

type historyStagingV7PrecomputedCacheKey struct{}

type historyStagingV7SpanKey struct {
	from        uint64
	to          uint64
	rangeDigest [32]byte
}

type historyStagingV7SpanTarget struct {
	fromBlock   uint64
	toBlock     uint64
	beginTx     uint64
	endTx       uint64
	rangeDigest [32]byte
}

type historyStagingV7PrecomputedTrio struct {
	id     [32]byte
	refs   [3]SegmentRef
	states [3]historyStagingFileState
	spans  map[historyStagingV7SpanKey]rawdb.HistoryStagingColdSpan
}

type historyStagingV7PrecomputedCache struct {
	dir        string
	trios      map[[32]byte]*historyStagingV7PrecomputedTrio
	order      [][32]byte
	totalSpans int
	scans      uint64
}

func newHistoryStagingV7PrecomputedCache(dir string) *historyStagingV7PrecomputedCache {
	return &historyStagingV7PrecomputedCache{
		dir:   dir,
		trios: make(map[[32]byte]*historyStagingV7PrecomputedTrio),
	}
}

func (c *historyStagingV7PrecomputedCache) put(entry *historyStagingV7PrecomputedTrio) {
	if c == nil || entry == nil {
		return
	}
	if len(entry.spans) > historyStagingV7PrecomputedMaxTotalSpans {
		// Single trio exceeds aggregate span ceiling: skip caching to preserve
		// strict global memory bound.
		return
	}
	if existing, exists := c.trios[entry.id]; exists && existing.refs == entry.refs && existing.states == entry.states {
		newCount := 0
		for k := range entry.spans {
			if _, ok := existing.spans[k]; !ok {
				newCount++
			}
		}
		if len(existing.spans)+newCount <= historyStagingV7PrecomputedMaxTotalSpans {
			for k, v := range entry.spans {
				existing.spans[k] = v
			}
			c.totalSpans += newCount
			for c.totalSpans > historyStagingV7PrecomputedMaxTotalSpans && len(c.order) > 1 {
				evictID := c.order[0]
				c.order = c.order[1:]
				if evictID == entry.id {
					c.order = append(c.order, evictID)
					continue
				}
				if old, ok := c.trios[evictID]; ok {
					c.totalSpans -= len(old.spans)
					delete(c.trios, evictID)
				}
			}
			return
		}
	}
	if old, exists := c.trios[entry.id]; exists {
		c.totalSpans -= len(old.spans)
		delete(c.trios, entry.id)
		for i, oid := range c.order {
			if oid == entry.id {
				c.order = append(c.order[:i], c.order[i+1:]...)
				break
			}
		}
	}
	for (len(c.trios) >= historyStagingV7PrecomputedMaxTrios || c.totalSpans+len(entry.spans) > historyStagingV7PrecomputedMaxTotalSpans) && len(c.order) > 0 {
		evictID := c.order[0]
		c.order = c.order[1:]
		if old, ok := c.trios[evictID]; ok {
			c.totalSpans -= len(old.spans)
			delete(c.trios, evictID)
		}
	}
	c.trios[entry.id] = entry
	c.order = append(c.order, entry.id)
	c.totalSpans += len(entry.spans)
}

func withHistoryStagingV7PrecomputedCache(ctx context.Context, cache *historyStagingV7PrecomputedCache) context.Context {
	if ctx == nil || cache == nil {
		return ctx
	}
	return context.WithValue(ctx, historyStagingV7PrecomputedCacheKey{}, cache)
}

func historyStagingV7PrecomputedCacheFromContext(ctx context.Context) *historyStagingV7PrecomputedCache {
	if ctx == nil {
		return nil
	}
	cache, _ := ctx.Value(historyStagingV7PrecomputedCacheKey{}).(*historyStagingV7PrecomputedCache)
	return cache
}

func (p *HistoryStagingColdProver) tryGetPrecomputedV7Span(
	ctx context.Context,
	ref SegmentRef,
	id [32]byte,
	fromBlock, toBlock uint64,
	rangeDigest [32]byte,
) (rawdb.HistoryStagingColdSpan, bool, error) {
	if p == nil || p.v7Cache == nil {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	entry := p.v7Cache.trios[id]
	if entry == nil {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	refs, actualID, err := p.trio(ref)
	if err != nil || actualID != id || refs != entry.refs {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	verified, ok := p.verified[id]
	if !ok {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	// Require strong change-timestamp match (same()) before reusing cached
	// precomputed receipts, matching authenticate() and pinned-proof reuse.
	for i := range verified {
		if !verified[i].same(entry.states[i]) {
			return rawdb.HistoryStagingColdSpan{}, false, nil
		}
	}
	span, present := entry.spans[historyStagingV7SpanKey{from: fromBlock, to: toBlock, rangeDigest: rangeDigest}]
	if !present {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	if err := historyStagingCheckFileStates(p.dir, refs, entry.states); err != nil {
		return rawdb.HistoryStagingColdSpan{}, false, err
	}
	if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
		return rawdb.HistoryStagingColdSpan{}, false, err
	}
	return span, true, nil
}

// tryRebindSinglePrecomputedV7Span serves the common 1-to-1 / N-to-1 V7 rebind
// case where an entire old span [blocks[start], blocks[end-1]] maps onto a
// single active V7 segment covered by p.v7Cache.
func (p *HistoryStagingColdProver) tryRebindSinglePrecomputedV7Span(
	ctx context.Context,
	blocks []rawdb.HistoryStagingBlockProof,
	start, end int,
) (rawdb.HistoryStagingColdSpan, bool, error) {
	if p == nil || p.v7Cache == nil || len(p.v7Cache.trios) == 0 || start < 0 || end <= start || end > len(blocks) {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	firstBlock := blocks[start]
	lastBlock := blocks[end-1]
	if firstBlock.BeginTxNum < p.manifest.VisibleTxStart || lastBlock.EndTxNum > p.manifest.VisibleTxEnd {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	pos := sort.Search(len(p.refs), func(j int) bool {
		return p.refs[j].FromTxNum > firstBlock.BeginTxNum
	})
	if pos == 0 {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	ref := p.refs[pos-1]
	if firstBlock.BeginTxNum < ref.FromTxNum || lastBlock.EndTxNum > ref.ToTxNum {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	trio, id, err := p.trio(ref)
	if err != nil || p.v7Cache.trios[id] == nil {
		return rawdb.HistoryStagingColdSpan{}, false, nil
	}
	// Validate canonical block monotonicity inside [start, end) just like Build.
	for i := start; i < end; i++ {
		b := blocks[i]
		if b.Hash == ([32]byte{}) || b.EndTxNum < b.BeginTxNum ||
			(i > start && (b.Number != blocks[i-1].Number+1 || b.BeginTxNum != blocks[i-1].EndTxNum+1)) {
			return rawdb.HistoryStagingColdSpan{}, false, fmt.Errorf("snapshots: invalid staging canonical range at offset %d", i)
		}
	}
	if err := p.authenticate(ctx, trio, id); err != nil {
		return rawdb.HistoryStagingColdSpan{}, false, err
	}
	rangeDigest := historyStagingRangeDigest(blocks[start:end])
	return p.tryGetPrecomputedV7Span(ctx, ref, id, firstBlock.Number, lastBlock.Number, rangeDigest)
}

func isTransientStagingPrecomputeError(err error) bool {
	if err == nil {
		return false
	}
	// NEW-04: Do NOT classify ErrHistoryStagingConflict as transient — it also
	// signals persistent noncontiguous canonical tx ranges from
	// ReadBucketBlockProofs, which must fail closed before manifest publication.
	return errors.Is(err, rawdb.ErrHistoryStagingResetting) ||
		errors.Is(err, os.ErrNotExist)
}

// precomputeV7SpansForManager authenticates all staging spans referencing any
// ID in retiredIDs that fall within a single V7+V13 segment in ONE streaming
// pass over overlapping V7 pages and sequential V13 dictionary blocks,
// returning compact ~168-byte (key+value) HistoryStagingColdSpan receipts per
// span.
//
// Both source descriptors are opened via authenticated root bindings and
// matched directly against states before and after scanning (aligning with
// KC-01). When total records across all affected buckets exceed the inline
// threshold, records spill lazily into a bounded external-sort collector so
// even a 125M-record segment across thousands of buckets and multiple retired
// IDs completes in ONE pass with bounded RAM and zero retained per-record
// digest slices.
func precomputeV7SpansForManager(
	ctx context.Context,
	dir string,
	manager *rawdb.HistoryStagingManager,
	retiredIDs [][32]byte,
	ref SegmentRef,
	trio [3]SegmentRef,
	id [32]byte,
	states [3]historyStagingFileState,
	currentBinding *rawdb.HistoryStagingColdBinding,
	currentBucketBlocks []rawdb.HistoryStagingBlockProof,
	tolerateTransientListErr bool,
) (*historyStagingV7PrecomputedTrio, bool, error) {
	if err := contextError(ctx); err != nil {
		return nil, false, err
	}
	if manager == nil || len(retiredIDs) == 0 || trio[1].Path != "" || !trio[2].SelfIndexed {
		return nil, false, nil
	}

	// Open both V7 .seg and V13 .kv through strict root bindings and match the
	// already-authenticated file descriptors directly to states.
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, false, err
	}
	segRaw, segNormRel, segPhys, segStat, err := openSnapshotRegularFileStrictBound(rootBinding, ref.Path)
	if err != nil {
		return nil, false, err
	}
	segCTim, segHasCTim := historyStagingChangeTime(segStat)
	if !(historyStagingFileState{info: segStat, changeTime: segCTim, hasChangeTime: segHasCTim}).unchanged(states[0]) {
		_ = segRaw.Close()
		return nil, false, fmt.Errorf("snapshots: V7 precompute history %q changed after authentication", ref.Path)
	}
	segFP := snapshotFileFingerprint(segStat)
	segReader, segSize, segHeader, err := openHistorySegmentFromFileContext(ctx, dir, ref, segRaw, segStat, 1, false)
	if err != nil {
		return nil, false, err
	}
	defer segReader.Close()
	if segHeader.version != stateDomainChangeBinaryVersionV7 {
		return nil, false, nil
	}
	kc := unwrapHistoryKeyClusteredSegmentReader(segReader)
	histReader, okHist := segReader.(*stateDomainChangeHistoryReader)
	if kc == nil || !okHist {
		return nil, false, errors.New("snapshots: V7 precompute missing key-clustered history reader")
	}

	accRaw, accNormRel, accPhys, accStat, err := openSnapshotRegularFileStrictBound(rootBinding, trio[2].Path)
	if err != nil {
		return nil, false, err
	}
	accCTim, accHasCTim := historyStagingChangeTime(accStat)
	if !(historyStagingFileState{info: accStat, changeTime: accCTim, hasChangeTime: accHasCTim}).unchanged(states[2]) {
		_ = accRaw.Close()
		return nil, false, fmt.Errorf("snapshots: V7 precompute accessor %q changed after authentication", trio[2].Path)
	}
	accFP := snapshotFileFingerprint(accStat)
	accReader, accHeader, accSize, err := openStateDomainChangeBinaryAccessorFromFileContext(ctx, trio[2], accRaw, accStat, 1)
	if err != nil {
		return nil, false, err
	}
	defer accReader.Close()
	if !isHistoryKeyClusteredAccessor(accHeader.version) {
		return nil, false, errors.New("snapshots: V7 precompute requires V13 accessor")
	}
	accReaderAt := contextReaderAt{ctx: ctx, r: accReader}
	v13Header, err := decodeStateDomainChangeBinaryAccessorV13Header(accReaderAt, accSize)
	if err != nil {
		return nil, false, err
	}
	if v13Header.dictionaryDigest != kc.dictDigest ||
		v13Header.keyCount != kc.keyCount ||
		v13Header.recordCount != kc.header.count ||
		v13Header.fromTxNum != kc.header.fromTxNum ||
		v13Header.toTxNum != kc.header.toTxNum {
		return nil, false, errors.New("snapshots: V7/V13 header mismatch during staging precompute")
	}

	// Step 1: Collect a bounded batch of staging span targets overlapping ref
	// (capped at both <= historyStagingV7PrecomputedMaxTotalSpans receipts AND
	// <= historyStagingV7PrecomputeInMemTxRanges StateTxRange rows so the
	// completed span table NEVER exceeds cache limits and StateTxRange lookup
	// is ALWAYS 100% pure in-memory with zero per-record disk binary searches).
	histReaderAt := contextReaderAt{ctx: ctx, r: segReader}
	maxBatchSpans := historyStagingV7PrecomputedMaxTotalSpans
	if testHistoryStagingV7PrecomputeMaxBatchSpans > 0 {
		maxBatchSpans = testHistoryStagingV7PrecomputeMaxBatchSpans
	}
	maxBatchTxRanges := uint64(historyStagingV7PrecomputeInMemTxRanges)
	if testHistoryStagingV7PrecomputeMaxBatchTxRanges > 0 {
		maxBatchTxRanges = testHistoryStagingV7PrecomputeMaxBatchTxRanges
	}
	retiredSet := make(map[[32]byte]struct{}, len(retiredIDs))
	for _, rid := range retiredIDs {
		retiredSet[rid] = struct{}{}
	}
	seenTargets := make(map[historyStagingV7SpanKey]struct{})
	var targets []historyStagingV7SpanTarget
	var batchMinBlk, batchMaxBlk uint64
	batchFull := false
	// When called pre-publication (tolerateTransientListErr == true), continue
	// authenticating ALL remaining buckets beyond Batch 1's memory cap via
	// ReadBucketBlockProofs + historyStagingCertifiedRanges (with zero extra
	// target/cache retention) so any corrupt or missing canonical proof row in
	// bucket 258+ fails closed BEFORE manifest publication.
	validateAllRemaining := tolerateTransientListErr
	addBindingSpans := func(b rawdb.HistoryStagingColdBinding, proofs []rawdb.HistoryStagingBlockProof, matchID *[32]byte) error {
		if len(proofs) != int(rawdb.StateHistoryChunkBucketBlocks) {
			return nil
		}
		bFirst := proofs[0].Number
		for _, sp := range b.Spans {
			if matchID != nil {
				if sp.ContentID != *matchID {
					continue
				}
			} else if _, ok := retiredSet[sp.ContentID]; !ok {
				continue
			}
			if sp.From < bFirst || sp.To < sp.From {
				continue
			}
			start := int(sp.From - bFirst)
			end := int(sp.To-bFirst) + 1
			if start < 0 || end > len(proofs) {
				continue
			}
			sub := proofs[start:end]
			if sub[0].BeginTxNum < ref.FromTxNum || sub[len(sub)-1].EndTxNum > ref.ToTxNum {
				// Span crosses a segment boundary; ordinary rebind handles split spans.
				continue
			}
			if batchFull {
				if !validateAllRemaining {
					return nil
				}
				if _, certErr := historyStagingCertifiedRanges(ctx, histReaderAt, segSize, ref, segHeader, sub); certErr != nil {
					return certErr
				}
				continue
			}
			rd := historyStagingRangeDigest(sub)
			key := historyStagingV7SpanKey{from: sp.From, to: sp.To, rangeDigest: rd}
			if _, dup := seenTargets[key]; dup {
				continue
			}
			if len(targets) > 0 {
				if len(targets) >= maxBatchSpans {
					batchFull = true
					if !validateAllRemaining {
						return nil
					}
					if _, certErr := historyStagingCertifiedRanges(ctx, histReaderAt, segSize, ref, segHeader, sub); certErr != nil {
						return certErr
					}
					continue
				}
				candMinBlk := min(batchMinBlk, sp.From)
				candMaxBlk := max(batchMaxBlk, sp.To)
				if candMaxBlk-candMinBlk+1 > maxBatchTxRanges {
					batchFull = true
					if !validateAllRemaining {
						return nil
					}
					if _, certErr := historyStagingCertifiedRanges(ctx, histReaderAt, segSize, ref, segHeader, sub); certErr != nil {
						return certErr
					}
					continue
				}
			}
			// Authenticate EVERY canonical block in sub (including zero-change
			// blocks) against V7's StateTxRange table, then discard sub!
			if _, certErr := historyStagingCertifiedRanges(ctx, histReaderAt, segSize, ref, segHeader, sub); certErr != nil {
				return certErr
			}
			seenTargets[key] = struct{}{}
			if len(targets) == 0 {
				batchMinBlk, batchMaxBlk = sp.From, sp.To
			} else {
				batchMinBlk = min(batchMinBlk, sp.From)
				batchMaxBlk = max(batchMaxBlk, sp.To)
			}
			targets = append(targets, historyStagingV7SpanTarget{
				fromBlock:   sp.From,
				toBlock:     sp.To,
				beginTx:     sub[0].BeginTxNum,
				endTx:       sub[len(sub)-1].EndTxNum,
				rangeDigest: rd,
			})
		}
		return nil
	}
	// Always include currentBinding first when present so forward progress is
	// guaranteed even when a segment spans multiple bounded batches.
	if currentBinding != nil && len(currentBucketBlocks) == int(rawdb.StateHistoryChunkBucketBlocks) {
		if err := addBindingSpans(*currentBinding, currentBucketBlocks, nil); err != nil {
			return nil, false, err
		}
	}
	for _, retiredID := range retiredIDs {
		if batchFull && !validateAllRemaining {
			break
		}
		var afterBucket *uint64
		if currentBinding != nil && currentBinding.Bucket > 0 {
			startAfter := currentBinding.Bucket - 1
			afterBucket = &startAfter
		}
		for !batchFull || validateAllRemaining {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return nil, false, err
			}
			bindings, done, listErr := manager.ListColdBindingBucketsForContentID(ctx, retiredID, afterBucket, 128)
			if listErr != nil {
				if tolerateTransientListErr && ctx.Err() == nil && isTransientStagingPrecomputeError(listErr) {
					return nil, false, nil
				}
				return nil, false, listErr
			}
			for _, b := range bindings {
				if batchFull && !validateAllRemaining {
					break
				}
				last := b.Bucket
				afterBucket = &last

				var proofs []rawdb.HistoryStagingBlockProof
				if currentBinding != nil && len(currentBucketBlocks) > 0 && b.Bucket == currentBinding.Bucket {
					proofs = currentBucketBlocks
				} else {
					var readErr error
					proofs, readErr = manager.ReadBucketBlockProofs(ctx, b.Bucket)
					if readErr != nil {
						if tolerateTransientListErr && ctx.Err() == nil && isTransientStagingPrecomputeError(readErr) {
							return nil, false, nil
						}
						return nil, false, readErr
					}
				}
				rid := retiredID
				if err := addBindingSpans(b, proofs, &rid); err != nil {
					return nil, false, err
				}
			}
			if done || len(bindings) == 0 {
				break
			}
		}
	}
	if len(targets) == 0 {
		return nil, true, nil
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].beginTx != targets[j].beginTx {
			return targets[i].beginTx < targets[j].beginTx
		}
		return targets[i].fromBlock < targets[j].fromBlock
	})
	for i := 1; i < len(targets); i++ {
		if targets[i].beginTx <= targets[i-1].endTx {
			return nil, false, errors.New("snapshots: overlapping staging span targets in V7 precompute")
		}
	}

	minTx := targets[0].beginTx
	maxTx := targets[len(targets)-1].endTx
	inlineLimit := historyStagingV7PrecomputeInlineLimit
	if testHistoryStagingV7PrecomputeInlineLimit > 0 {
		inlineLimit = testHistoryStagingV7PrecomputeInlineLimit
	}

	type inlineSpanDigest struct {
		spanSlot uint32
		txNum    uint64
		txSubSeq uint32
		keyID    uint32
		digest   [32]byte
	}
	var (
		inlineItems []inlineSpanDigest
		collector   *etl.Collector
		etlKey      [20]byte
	)
	defer func() {
		if collector != nil {
			collector.Close()
		}
	}()
	emitSpanDigest := func(spanSlot uint32, txNum uint64, txSubSeq, keyID uint32, digest [32]byte) error {
		if collector == nil && len(inlineItems) < inlineLimit {
			inlineItems = append(inlineItems, inlineSpanDigest{
				spanSlot: spanSlot,
				txNum:    txNum,
				txSubSeq: txSubSeq,
				keyID:    keyID,
				digest:   digest,
			})
			return nil
		}
		if collector == nil {
			opts := historyChronoETLOptions(ctx).collectorOptions()
			if opts.BufferLimit <= 0 {
				opts.BufferLimit = historyStagingV7PrecomputeETLBuffer
			}
			var cErr error
			collector, cErr = etl.NewCollector(opts)
			if cErr != nil {
				return cErr
			}
			for _, it := range inlineItems {
				binary.BigEndian.PutUint32(etlKey[0:4], it.spanSlot)
				binary.BigEndian.PutUint64(etlKey[4:12], it.txNum)
				binary.BigEndian.PutUint32(etlKey[12:16], it.txSubSeq)
				binary.BigEndian.PutUint32(etlKey[16:20], it.keyID)
				if err := collector.Put(etlKey[:], it.digest[:]); err != nil {
					return err
				}
			}
			inlineItems = nil
		}
		binary.BigEndian.PutUint32(etlKey[0:4], spanSlot)
		binary.BigEndian.PutUint64(etlKey[4:12], txNum)
		binary.BigEndian.PutUint32(etlKey[12:16], txSubSeq)
		binary.BigEndian.PutUint32(etlKey[16:20], keyID)
		return collector.Put(etlKey[:], digest[:])
	}

	// Step 2: ONE single streaming pass over overlapping V7 pages + sequential
	// V13 dictionary blocks.
	blockKeys := uint64(v13Header.effectiveBlockKeys())
	cachedKVBlockIdx := ^uint64(0)
	var cachedKVRecs []stateDomainChangeBinaryAccessorV6Record
	keyByID := func(keyID uint32) ([]byte, error) {
		if uint64(keyID) >= v13Header.keyCount {
			return nil, errors.New("snapshots: V7 keyID outside V13 dictionary")
		}
		bi := uint64(keyID) / blockKeys
		if bi != cachedKVBlockIdx {
			blk, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(accReaderAt, v13Header, bi)
			if err != nil {
				return nil, err
			}
			recs, err := stateDomainChangeBinaryAccessorV6ReadBlock(accReaderAt, accSize, v13Header, blk, uint32(bi*blockKeys))
			if err != nil {
				return nil, err
			}
			cachedKVBlockIdx = bi
			cachedKVRecs = recs
		}
		within := int(uint64(keyID) % blockKeys)
		if within >= len(cachedKVRecs) {
			return nil, errors.New("snapshots: V7 keyID outside V13 block")
		}
		return cachedKVRecs[within].key, nil
	}

	var (
		lastTargetIdx int
		lastKeyID     uint32 = ^uint32(0)
		decodedKey    rawdb.StateDomainChange
		emittedTotal  uint64
	)
	findTargetSlot := func(txNum uint64) int {
		if lastTargetIdx >= 0 && lastTargetIdx < len(targets) {
			t := targets[lastTargetIdx]
			if txNum >= t.beginTx && txNum <= t.endTx {
				return lastTargetIdx
			}
			if lastTargetIdx+1 < len(targets) {
				next := targets[lastTargetIdx+1]
				if txNum >= next.beginTx && txNum <= next.endTx {
					lastTargetIdx++
					return lastTargetIdx
				}
			}
		}
		idx := sort.Search(len(targets), func(i int) bool {
			return targets[i].endTx >= txNum
		})
		if idx < len(targets) && txNum >= targets[idx].beginTx && txNum <= targets[idx].endTx {
			lastTargetIdx = idx
			return idx
		}
		return -1
	}

	// Locate the exact [firstRowIdx..lastRowIdx] slice of V7's StateTxRange
	// table covering [minTx, maxTx] via two O(log R) binary searches, then
	// load ONLY that bounded window (<= maxBatchTxRanges rows, <= ~14 MiB)
	// in ONE sequential ReadAt so per-record hydration is ALWAYS 100% in-memory
	// with ZERO on-disk binary searches regardless of total segment table size.
	_ = histReader
	findTxRangeRowAtOrAfter := func(targetTx uint64) (uint64, error) {
		var rowBuf [stateDomainChangeBinaryTxRangeSize]byte
		var row rawdb.StateTxRange
		lo, hi := uint64(0), kc.txRangeCount
		for lo < hi {
			mid := lo + (hi-lo)/2
			off := int64(historyKeyClusteredHeaderSize + 8 + mid*stateDomainChangeBinaryTxRangeSize)
			if _, err := histReaderAt.ReadAt(rowBuf[:], off); err != nil {
				return 0, err
			}
			decodeStateDomainChangeBinaryTxRangeInto(&row, rowBuf[:])
			if row.EndTxNum < targetTx {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo, nil
	}
	if kc.txRangeCount == 0 {
		return nil, false, errors.New("snapshots: V7 precompute missing StateTxRange table")
	}
	firstRowIdx, err := findTxRangeRowAtOrAfter(minTx)
	if err != nil {
		return nil, false, err
	}
	lastRowIdx, err := findTxRangeRowAtOrAfter(maxTx)
	if err != nil {
		return nil, false, err
	}
	if firstRowIdx >= kc.txRangeCount || lastRowIdx >= kc.txRangeCount || lastRowIdx < firstRowIdx {
		return nil, false, fmt.Errorf("snapshots: V7 precompute tx range [%d,%d] not covered by StateTxRange table", minTx, maxTx)
	}
	windowCount := lastRowIdx - firstRowIdx + 1
	rawTable := make([]byte, windowCount*stateDomainChangeBinaryTxRangeSize)
	if _, err := histReaderAt.ReadAt(rawTable, int64(historyKeyClusteredHeaderSize+8+firstRowIdx*stateDomainChangeBinaryTxRangeSize)); err != nil {
		return nil, false, err
	}
	inMemRanges := make([]rawdb.StateTxRange, windowCount)
	for i := uint64(0); i < windowCount; i++ {
		off := i * stateDomainChangeBinaryTxRangeSize
		decodeStateDomainChangeBinaryTxRangeInto(&inMemRanges[i], rawTable[off:off+stateDomainChangeBinaryTxRangeSize])
	}
	lastRangePos := 0
	lookupTxRange := func(txNum uint64) (rawdb.StateTxRange, error) {
		if lastRangePos >= 0 && lastRangePos < len(inMemRanges) {
			r := inMemRanges[lastRangePos]
			if txNum >= r.BeginTxNum && txNum <= r.EndTxNum {
				return r, nil
			}
			if lastRangePos+1 < len(inMemRanges) {
				next := inMemRanges[lastRangePos+1]
				if txNum >= next.BeginTxNum && txNum <= next.EndTxNum {
					lastRangePos++
					return next, nil
				}
			}
		}
		idx := sort.Search(len(inMemRanges), func(i int) bool {
			return inMemRanges[i].EndTxNum >= txNum
		})
		if idx < len(inMemRanges) && txNum >= inMemRanges[idx].BeginTxNum && txNum <= inMemRanges[idx].EndTxNum {
			lastRangePos = idx
			return inMemRanges[idx], nil
		}
		return rawdb.StateTxRange{}, fmt.Errorf("snapshots: V7 precompute tx %d not covered by StateTxRange", txNum)
	}

	for pageIdx, entry := range kc.pages {
		if entry.maxTx < minTx || entry.minTx > maxTx {
			continue
		}
		if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
			return nil, false, err
		}
		raw, err := kc.readPageRaw(ctx, pageIdx)
		if err != nil {
			return nil, false, err
		}
		if err := iterateClusteredPageRecords(raw, entry, func(keyID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) error {
			if txNum < minTx || txNum > maxTx {
				return nil
			}
			slot := findTargetSlot(txNum)
			if slot < 0 {
				return nil
			}
			if keyID != lastKeyID {
				keyBytes, err := keyByID(keyID)
				if err != nil {
					return err
				}
				decodedKey = rawdb.StateDomainChange{}
				if err := decodeStateDomainChangeBinaryAccessorKey(keyBytes, &decodedKey); err != nil {
					return err
				}
				lastKeyID = keyID
			}
			txRange, err := lookupTxRange(txNum)
			if err != nil {
				return err
			}
			target := targets[slot]
			if txRange.BlockNum < target.fromBlock || txRange.BlockNum > target.toBlock {
				return errors.New("snapshots: V7 precompute record escaped certified span block bounds")
			}
			change := decodedKey
			change.BlockNum = txRange.BlockNum
			change.BlockHash = txRange.BlockHash
			change.TxNum = txNum
			change.PrevExists = prevExists
			change.Prev = prev
			digest, err := historyStagingRecordDigestStream(&change, uint64(txSubSeq), uint64(len(prev)), func(dst io.Writer) error {
				_, err := (contextWriter{ctx: ctx, w: dst}).Write(prev)
				return err
			})
			if err != nil {
				return err
			}
			emittedTotal++
			return emitSpanDigest(uint32(slot), txNum, txSubSeq, keyID, digest)
		}); err != nil {
			return nil, false, err
		}
	}

	// Verify open descriptors and path bindings remained unchanged across the
	// entire scan BEFORE finalizing spans.
	if err := rootBinding.verify(ref.Path); err != nil {
		return nil, false, err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segRaw, segStat, segFP, ref.Path); err != nil {
		return nil, false, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, segPhys, segStat, ref.Path); err != nil {
		return nil, false, err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, trio[2].Path); err != nil {
		return nil, false, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, trio[2].Path); err != nil {
		return nil, false, err
	}

	// Step 3: Finalize each span sequentially, enforcing deterministic per-tx
	// 0..k-1 ordinal density and retaining ONLY the 72-byte span receipt.
	outSpans := make(map[historyStagingV7SpanKey]rawdb.HistoryStagingColdSpan, len(targets))
	var (
		curSlot      uint32
		haveSlot     bool
		prevTx       uint64
		wantSub      uint32
		havePrevTx   bool
		curDigests   [][32]byte
		verifiedRows uint64
	)
	flushSpan := func() error {
		if !haveSlot {
			return nil
		}
		target := targets[curSlot]
		semantic, err := historyStagingSemanticDigestFromRangeDigestContext(ctx, target.rangeDigest, curDigests)
		if err != nil {
			return err
		}
		key := historyStagingV7SpanKey{from: target.fromBlock, to: target.toBlock, rangeDigest: target.rangeDigest}
		outSpans[key] = rawdb.HistoryStagingColdSpan{
			From:          target.fromBlock,
			To:            target.toBlock,
			ContentID:     id,
			SemanticHash:  semantic,
			TxRangeDigest: target.rangeDigest,
			RowCount:      uint64(len(curDigests)),
		}
		curDigests = curDigests[:0]
		havePrevTx = false
		return nil
	}
	consumeSorted := func(spanSlot uint32, txNum uint64, txSubSeq uint32, digest [32]byte) error {
		if int(spanSlot) >= len(targets) {
			return errors.New("snapshots: corrupt V7 precompute span slot")
		}
		if !haveSlot || spanSlot != curSlot {
			if haveSlot {
				if spanSlot < curSlot {
					return errors.New("snapshots: V7 precompute span slot regressed")
				}
				if err := flushSpan(); err != nil {
					return err
				}
			}
			curSlot = spanSlot
			haveSlot = true
		}
		if !havePrevTx || txNum != prevTx {
			if havePrevTx && txNum < prevTx {
				return errors.New("snapshots: V7 precompute txNum regressed")
			}
			if txSubSeq != 0 {
				return fmt.Errorf("snapshots: cold V7 precompute tx %d starts at txSubSeq %d, want 0", txNum, txSubSeq)
			}
			prevTx = txNum
			wantSub = 1
			havePrevTx = true
		} else {
			if txSubSeq != wantSub {
				return fmt.Errorf("snapshots: cold V7 precompute tx %d has duplicate or gap txSubSeq %d, want %d", txNum, txSubSeq, wantSub)
			}
			wantSub++
		}
		if len(curDigests) >= historyStagingProofMaxRecords {
			return errors.New("snapshots: cold record staging proof row limit exceeded")
		}
		curDigests = append(curDigests, digest)
		verifiedRows++
		return nil
	}

	if collector == nil {
		sort.Slice(inlineItems, func(i, j int) bool {
			if inlineItems[i].spanSlot != inlineItems[j].spanSlot {
				return inlineItems[i].spanSlot < inlineItems[j].spanSlot
			}
			if inlineItems[i].txNum != inlineItems[j].txNum {
				return inlineItems[i].txNum < inlineItems[j].txNum
			}
			if inlineItems[i].txSubSeq != inlineItems[j].txSubSeq {
				return inlineItems[i].txSubSeq < inlineItems[j].txSubSeq
			}
			return inlineItems[i].keyID < inlineItems[j].keyID
		})
		for i, it := range inlineItems {
			if i&1023 == 0 {
				if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
					return nil, false, err
				}
			}
			if err := consumeSorted(it.spanSlot, it.txNum, it.txSubSeq, it.digest); err != nil {
				return nil, false, err
			}
		}
		inlineItems = nil
	} else {
		loadOut := &funcETLWriter{
			put: func(k, v []byte) error {
				if len(k) != 20 || len(v) != 32 {
					return errors.New("snapshots: corrupt V7 precompute ETL entry")
				}
				var dig [32]byte
				copy(dig[:], v)
				return consumeSorted(
					binary.BigEndian.Uint32(k[0:4]),
					binary.BigEndian.Uint64(k[4:12]),
					binary.BigEndian.Uint32(k[12:16]),
					dig,
				)
			},
		}
		if _, err := loadHistoryETLContext(ctx, collector, loadOut); err != nil {
			return nil, false, err
		}
	}
	if err := flushSpan(); err != nil {
		return nil, false, err
	}
	if verifiedRows != emittedTotal {
		return nil, false, fmt.Errorf("snapshots: V7 precompute verified %d records, want %d", verifiedRows, emittedTotal)
	}
	// Populate zero-record spans (all zero-change blocks).
	for _, target := range targets {
		key := historyStagingV7SpanKey{from: target.fromBlock, to: target.toBlock, rangeDigest: target.rangeDigest}
		if _, exists := outSpans[key]; exists {
			continue
		}
		semantic, err := historyStagingSemanticDigestFromRangeDigestContext(ctx, target.rangeDigest, nil)
		if err != nil {
			return nil, false, err
		}
		outSpans[key] = rawdb.HistoryStagingColdSpan{
			From:          target.fromBlock,
			To:            target.toBlock,
			ContentID:     id,
			SemanticHash:  semantic,
			TxRangeDigest: target.rangeDigest,
			RowCount:      0,
		}
	}
	if err := historyStagingCheckFileStates(dir, trio, states); err != nil {
		return nil, false, err
	}
	return &historyStagingV7PrecomputedTrio{
		id:     id,
		refs:   trio,
		states: states,
		spans:  outSpans,
	}, true, nil
}

// ensureV7PrecomputedForBucket guarantees that every active V7 segment
// covering a whole oldBinding span has a precomputed single-pass span table
// covering ALL remaining affected buckets of retiredID (with zero per-record
// digest retention), so both rebind build and verify avoid repeated scans.
func (p *HistoryStagingColdProver) ensureV7PrecomputedForBucket(
	ctx context.Context,
	manager *rawdb.HistoryStagingManager,
	retiredIndex *historyStagingRetiredIndex,
	oldBinding rawdb.HistoryStagingColdBinding,
	currentBucketBlocks []rawdb.HistoryStagingBlockProof,
) error {
	if p == nil || manager == nil || retiredIndex == nil || len(retiredIndex.entries) == 0 || len(currentBucketBlocks) != int(rawdb.StateHistoryChunkBucketBlocks) || len(oldBinding.Spans) == 0 {
		return nil
	}
	missingRefs := make(map[string]SegmentRef)
	bucketFirst := currentBucketBlocks[0].Number
	for _, span := range oldBinding.Spans {
		if span.From < bucketFirst || span.To < span.From {
			continue
		}
		start := int(span.From - bucketFirst)
		end := int(span.To-bucketFirst) + 1
		if start < 0 || end > len(currentBucketBlocks) {
			continue
		}
		sub := currentBucketBlocks[start:end]
		pos := sort.Search(len(p.refs), func(j int) bool {
			return p.refs[j].FromTxNum > sub[0].BeginTxNum
		})
		if pos == 0 {
			continue
		}
		ref := p.refs[pos-1]
		if sub[0].BeginTxNum < ref.FromTxNum || sub[len(sub)-1].EndTxNum > ref.ToTxNum {
			continue
		}
		trio, id, err := p.trio(ref)
		if err != nil || trio[1].Path != "" || !trio[2].SelfIndexed {
			continue
		}
		if p.v7Cache != nil {
			if entry := p.v7Cache.trios[id]; entry != nil {
				key := historyStagingV7SpanKey{from: span.From, to: span.To, rangeDigest: historyStagingRangeDigest(sub)}
				if _, ok := entry.spans[key]; ok {
					continue
				}
			}
		}
		missingRefs[ref.Path] = ref
	}
	if len(missingRefs) == 0 {
		return nil
	}

	v7Refs := make([]SegmentRef, 0, len(missingRefs))
	for _, ref := range missingRefs {
		magic, okMagic, err := probeHistorySegmentMagic(p.dir, ref)
		if err != nil {
			return err
		}
		if okMagic && magic == historyKeyClusteredSegmentMagic {
			v7Refs = append(v7Refs, ref)
		}
	}
	if len(v7Refs) == 0 {
		return nil
	}
	if p.v7Cache == nil {
		p.v7Cache = newHistoryStagingV7PrecomputedCache(p.dir)
	}
	for _, ref := range v7Refs {
		trio, id, err := p.trio(ref)
		if err != nil {
			return err
		}
		if err := p.authenticate(ctx, trio, id); err != nil {
			return err
		}
		states, ok := p.verified[id]
		if !ok {
			continue
		}
		// Query retiredIndex in O(log N + K) to fetch ONLY retired ContentIDs
		// overlapping [minCurTx, ref.ToTxNum], already sorted in ascending
		// fromTx order, eliminating O(N^2) CPU scans under publication lock.
		minCurTx := ref.FromTxNum
		if len(currentBucketBlocks) > 0 && currentBucketBlocks[0].BeginTxNum > minCurTx {
			minCurTx = currentBucketBlocks[0].BeginTxNum
		}
		matchingIDs := retiredIndex.overlapping(minCurTx, ref.ToTxNum)
		if len(matchingIDs) == 0 {
			continue
		}
		pre, isV7, err := precomputeV7SpansForManager(ctx, p.dir, manager, matchingIDs, ref, trio, id, states, &oldBinding, currentBucketBlocks, false)
		if err != nil {
			return err
		}
		if isV7 && pre != nil {
			p.v7Cache.put(pre)
			p.v7Cache.scans++
			p.stats.V7BatchScans++
		}
	}
	return nil
}

// precomputeHistoryV7StagingRebindCache authenticates a newly installed V7+V13
// pair and precomputes compact span receipts for ALL affected staging buckets
// referencing oldRefs in ONE single pass OUTSIDE bound.publication and bound.mu
// (KC-13). Substantive authentication, conflict, and verification errors are
// propagated fail-closed before manifest publication (NEW-04).
func precomputeHistoryV7StagingRebindCache(
	ctx context.Context,
	dir string,
	manager *rawdb.HistoryStagingManager,
	oldH, oldIdx, oldA SegmentRef,
	newH, newA SegmentRef,
) (*historyStagingV7PrecomputedCache, error) {
	if manager == nil {
		return nil, nil
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	oldTrio := [3]SegmentRef{oldH, oldIdx, oldA}
	oldID, err := historyStagingTrioID(oldTrio)
	if err != nil {
		return nil, nil
	}
	// Quick read-only probe: skip authentication/scan outside lock when no
	// staging bucket references oldID at all (common case).
	probe, _, probeErr := manager.ListColdBindingBucketsForContentID(ctx, oldID, nil, 1)
	if probeErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if isTransientStagingPrecomputeError(probeErr) {
			return nil, nil
		}
		return nil, probeErr
	}
	if len(probe) == 0 {
		return nil, nil
	}

	synthetic := NewManifest(newH.FromTxNum, newH.ToTxNum, []SegmentRef{newH, newA})
	prover, err := NewHistoryStagingColdProver(dir, synthetic)
	if err != nil {
		return nil, err
	}
	defer prover.Close()
	newTrio, newID, err := prover.trio(newH)
	if err != nil {
		return nil, err
	}
	if err := prover.authenticate(ctx, newTrio, newID); err != nil {
		return nil, err
	}
	states, ok := prover.verified[newID]
	if !ok {
		return nil, errors.New("snapshots: V7 precompute missing verified file states")
	}
	pre, isV7, err := precomputeV7SpansForManager(ctx, dir, manager, [][32]byte{oldID}, newH, newTrio, newID, states, nil, nil, true)
	if err != nil {
		return nil, err
	}
	if !isV7 || pre == nil {
		return nil, nil
	}
	cache := newHistoryStagingV7PrecomputedCache(dir)
	cache.put(pre)
	cache.scans = 1
	return cache, nil
}
