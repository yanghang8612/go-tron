package freezer

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gofrs/flock"
	"github.com/klauspost/compress/zstd"
)

const (
	v2Magic                        = "gtanv201"
	v2Version                      = uint32(1)
	v2TailVersion                  = uint32(1)
	v2TailFilename                 = "tail.json"
	v2HeaderSize                   = 64
	v2FrameEntrySize               = 48
	v2DefaultFrames                = uint32(64)
	v2DefaultSegments              = uint64(65_536)
	v2DefaultCacheBytes            = uint64(64 << 20)
	v2MaxFrameBytes                = uint64(512 << 20)
	v2MaxCompressedBytes           = v2MaxFrameBytes + uint64(1<<20)
	v2DecoderConcurrency           = 4
	v2MaxPooledCompressed          = 8 << 20
	v2DefaultDictDecoderCacheLimit = 32
	// Reserved V2 header bytes [52:56] identify the table codec. Bodies codecs
	// place a checksummed dictionary between the frame table and the first
	// compressed frame; [60:64] stores its Castagnoli checksum. Codec 1 is the
	// original raw-history dictionary. Codec 2 is a proper Zstd dictionary with
	// trained entropy tables, sampled across the complete immutable segment.
	v2CodecDefault           = uint32(0)
	v2CodecBodiesRawDict     = uint32(1)
	v2CodecBodiesTrainedDict = uint32(2)
	v2BodiesDictBytes        = 64 << 10
	v2BodiesDictMaxBytes     = 96 << 10
	v2BodiesTrainSamples     = 256
	v2BodiesTrainSampleBytes = 256 << 10
	v2BodiesTrainTotalBytes  = 16 << 20
)

var v2CRC = crc32.MakeTable(crc32.Castagnoli)

var (
	errV2BodiesDictionaryUnavailable = errors.New("ancient V2: trained bodies dictionary unavailable")
	errV2FrameLoadPanicked           = errors.New("ancient V2: frame decode panicked")
	errV2DictDecoderPanicked         = errors.New("ancient V2: dictionary decoder init panicked")
)

type v2FrameEntry struct {
	firstRecord     uint64
	records         uint32
	compressedStart uint64
	compressedLen   uint64
	uncompressedLen uint64
	checksum        uint32
}

type v2SegmentReader struct {
	kind          string
	path          string
	file          *os.File
	openInfo      os.FileInfo
	size          uint64
	start         uint64
	count         uint64
	frameBlocks   uint32
	codec         uint32
	dictionary    []byte
	dictionaryID  uint32
	frames        []v2FrameEntry
	refs          atomic.Int32
	ownerReleased atomic.Bool
	expired       atomic.Bool
}

func (r *v2SegmentReader) pin() {
	if r != nil {
		r.refs.Add(1)
	}
}

func (r *v2SegmentReader) unpin() {
	if r != nil {
		_ = r.release()
	}
}

func (r *v2SegmentReader) release() error {
	if r == nil {
		return nil
	}
	if r.refs.Add(-1) <= 0 {
		return r.closeFile()
	}
	return nil
}

func (r *v2SegmentReader) closeFile() error {
	if r == nil || r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

type v2RegisteredDictionary struct {
	codec uint32
	data  []byte
	refs  int
}

// v2DictDecoder ref-counts a single-segment dictionary Zstd decoder so LRU
// eviction, segment expiry, and store Close never close a decoder while an
// off-lock reader is still executing DecodeAll.
type v2DictDecoder struct {
	refs    atomic.Int32
	decoder *zstd.Decoder
}

func (d *v2DictDecoder) ref() {
	if d != nil {
		d.refs.Add(1)
	}
}

func (d *v2DictDecoder) unref() {
	if d == nil {
		return
	}
	if d.refs.Add(-1) == 0 && d.decoder != nil {
		d.decoder.Close()
	}
}

type v2DictCacheValue struct {
	segment *v2SegmentReader
	entry   *v2DictDecoder
}

type v2DictDecoderLoad struct {
	done    chan struct{}
	waiters int32
	entry   *v2DictDecoder
	err     error
}

type v2Manifest struct {
	Version            uint32            `json:"version"`
	Start              uint64            `json:"start"`
	Count              uint64            `json:"count"`
	FrameBlocks        uint32            `json:"frame_blocks"`
	Tables             map[string]string `json:"tables"`
	TxInfoIDsCompacted bool              `json:"tx_info_ids_compacted,omitempty"`
}

// v2TailState records the durable logical floor after block-expiry prunes or
// skips expired leading V2 segments. Absent on non-expiring databases (tail=0).
type v2TailState struct {
	Version uint32 `json:"version"`
	Tail    uint64 `json:"tail"`
	Head    uint64 `json:"head"`
}

type v2FrameKey struct {
	segment *v2SegmentReader
	frame   int
}

type v2CacheValue struct {
	key   v2FrameKey
	frame *v2DecodedFrame
	size  uint64
}

type v2RecordBounds struct {
	start uint32
	end   uint32
}

type v2DecodedFrame struct {
	data    []byte
	records []v2RecordBounds
}

type v2FrameLoad struct {
	done  chan struct{}
	frame *v2DecodedFrame
	err   error
}

type v2CompressedBuffer struct {
	data []byte
}

// v2Store is the immutable segment tier below the still-appendable V1 freezer
// tail. A manifest is the commit marker: unreferenced segment files are ignored
// after a crash, while every loaded manifest must describe a contiguous prefix.
//
// Dictionary-free tables share store.decoder without rebuilding on install or
// expiry; dictionary-compressed bodies segments lazily instantiate bounded
// ref-counted per-segment decoders in dictItems/dictList outside Freezer.v2Mu.
type v2Store struct {
	base              string
	segments          map[string][]*v2SegmentReader
	kindBytes         map[string]uint64
	dictRegistry      map[uint32]v2RegisteredDictionary
	tail              uint64
	coverage          uint64
	decoder           *zstd.Decoder
	refs              atomic.Int32
	ownerClosed       atomic.Bool
	closeOnce         sync.Once
	closeErr          error
	dictMu            sync.Mutex
	dictClosed        bool
	dictEvictGen      uint64
	dictLimit         int
	dictList          *list.List
	dictItems         map[*v2SegmentReader]*list.Element
	dictLoads         map[*v2SegmentReader]*v2DictDecoderLoad
	dictBuilds        atomic.Uint64
	cacheMu           sync.Mutex
	cacheEvictGen     uint64
	cacheList         *list.List
	cacheItems        map[v2FrameKey]*list.Element
	cacheLoads        map[v2FrameKey]*v2FrameLoad
	cacheBytes        uint64
	cacheLimit        uint64
	compressedBuffers chan *v2CompressedBuffer
}

func newV2Store(base string) *v2Store {
	s := &v2Store{
		base:              base,
		segments:          make(map[string][]*v2SegmentReader),
		kindBytes:         make(map[string]uint64),
		dictRegistry:      make(map[uint32]v2RegisteredDictionary),
		dictLimit:         v2DefaultDictDecoderCacheLimit,
		dictList:          list.New(),
		dictItems:         make(map[*v2SegmentReader]*list.Element),
		dictLoads:         make(map[*v2SegmentReader]*v2DictDecoderLoad),
		cacheList:         list.New(),
		cacheItems:        make(map[v2FrameKey]*list.Element),
		cacheLoads:        make(map[v2FrameKey]*v2FrameLoad),
		cacheLimit:        v2DefaultCacheBytes,
		compressedBuffers: make(chan *v2CompressedBuffer, v2DecoderConcurrency),
	}
	s.refs.Store(1)
	return s
}

func (s *v2Store) pin() {
	if s != nil {
		s.refs.Add(1)
	}
}

func (s *v2Store) unpin() {
	if s == nil {
		return
	}
	if s.refs.Add(-1) <= 0 {
		_ = s.closeResources()
	}
}

func readV2TailState(base string) (v2TailState, bool, error) {
	var state v2TailState
	data, err := os.ReadFile(filepath.Join(base, v2TailFilename))
	if errors.Is(err, os.ErrNotExist) {
		return state, false, nil
	}
	if err != nil {
		return state, false, fmt.Errorf("read ancient V2 tail state: %w", err)
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return state, false, fmt.Errorf("decode ancient V2 tail state: %w", err)
	}
	if state.Version != v2TailVersion {
		return state, false, fmt.Errorf("unsupported ancient V2 tail state version %d", state.Version)
	}
	if state.Head < state.Tail {
		return state, false, fmt.Errorf("invalid ancient V2 tail state: head %d < tail %d", state.Head, state.Tail)
	}
	return state, true, nil
}

const (
	v2MaxFrameCount          uint64 = 1 << 24
	v2MaxFrameRecords        uint32 = 1 << 20
	v2MaxDirectSegmentBlocks uint64 = 1 << 20
)

var v2SegmentTempCreateCount atomic.Uint64

// ValidateV2SegmentDimensions validates V2 segment dimensions before any caller
// allocates per-block buffers or temporary segment files.
func ValidateV2SegmentDimensions(start, count uint64, frameBlocks uint32) error {
	_, err := v2ValidatedFrameCount(start, count, frameBlocks)
	return err
}

// ValidateV2DirectSegmentDimensions validates direct-V2 segment dimensions
// (frame bounds, exact divisibility by frameBlocks, and per-segment memory
// budget) before the runner allocates per-segment block-hash slices (R24-P2-8).
func ValidateV2DirectSegmentDimensions(start, count uint64, frameBlocks uint32) error {
	if err := ValidateV2SegmentDimensions(start, count, frameBlocks); err != nil {
		return err
	}
	if count%uint64(frameBlocks) != 0 {
		return fmt.Errorf("ancient V2: segment blocks %d must be divisible by frame blocks %d", count, frameBlocks)
	}
	if count > v2MaxDirectSegmentBlocks {
		return fmt.Errorf("ancient V2: direct segment blocks %d exceeds maximum %d", count, v2MaxDirectSegmentBlocks)
	}
	return nil
}

// v2ValidatedFrameCount computes ceil(count / frameBlocks) using overflow-safe
// uint64 arithmetic and enforces the shared reader/writer segment dimensional
// limits (non-empty, start+count <= MaxUint64, frameBlocks <= 1<<20,
// frameCount <= 1<<24).
func v2ValidatedFrameCount(start, count uint64, frameBlocks uint32) (uint64, error) {
	if count == 0 || frameBlocks == 0 {
		return 0, errors.New("ancient V2: empty segment dimensions")
	}
	if frameBlocks > v2MaxFrameRecords {
		return 0, fmt.Errorf("ancient V2: frame blocks %d exceeds maximum %d", frameBlocks, v2MaxFrameRecords)
	}
	if count > math.MaxUint64-start {
		return 0, fmt.Errorf("ancient V2: segment range overflow start=%d count=%d", start, count)
	}
	fb := uint64(frameBlocks)
	frameCount := 1 + (count-1)/fb
	if frameCount == 0 || frameCount > v2MaxFrameCount {
		return 0, fmt.Errorf("ancient V2: frame count %d exceeds maximum %d (count=%d frameBlocks=%d)", frameCount, v2MaxFrameCount, count, frameBlocks)
	}
	return frameCount, nil
}

// v2CheckCompressedSpan verifies [compressedStart, compressedStart+compressedLen)
// fits within fileSize using subtraction-based arithmetic that cannot wrap uint64.
func v2CheckCompressedSpan(compressedStart, compressedLen, fileSize uint64) error {
	if compressedStart > fileSize || compressedLen > fileSize-compressedStart {
		return fmt.Errorf("ancient V2 compressed span [%d,+%d) exceeds file size %d", compressedStart, compressedLen, fileSize)
	}
	return nil
}

// validateV2FrameLimits enforces identical compressed, uncompressed, and
// per-frame record-count limits across segment opening, reclamation
// verification, and live reads. Because every V2 record carries at least a
// 1-byte uvarint length prefix, frame.records can never exceed uncompressedLen.
func validateV2FrameLimits(path string, frame v2FrameEntry) error {
	if frame.records == 0 || frame.records > v2MaxFrameRecords {
		return fmt.Errorf("ancient V2 invalid record count %d in %s", frame.records, path)
	}
	if frame.compressedLen > v2MaxCompressedBytes ||
		frame.uncompressedLen > v2MaxFrameBytes ||
		frame.compressedLen > uint64(^uint(0)>>1) ||
		frame.uncompressedLen > uint64(^uint(0)>>1) {
		return fmt.Errorf("ancient V2 frame too large in %s", path)
	}
	if uint64(frame.records) > frame.uncompressedLen {
		return fmt.Errorf("ancient V2 frame record count %d exceeds uncompressed length %d in %s", frame.records, frame.uncompressedLen, path)
	}
	return nil
}

// v2ManifestEnd validates manifest version, non-empty count/tables, and
// checked uint64 Start+Count range-end arithmetic so an overflowing manifest
// count can never wrap around and be misclassified as expired.
func v2ManifestEnd(m v2Manifest) (uint64, error) {
	if m.Version != v2Version || m.Count == 0 || len(m.Tables) == 0 {
		return 0, fmt.Errorf("invalid ancient V2 manifest at %d", m.Start)
	}
	if m.Count > math.MaxUint64-m.Start {
		return 0, fmt.Errorf("ancient V2 manifest range overflow: start %d count %d", m.Start, m.Count)
	}
	return m.Start + m.Count, nil
}

func v2RewrittenTxInfoSegmentName(start, count uint64) string {
	return strings.TrimSuffix(v2SegmentName(start, count), ".gtv2") + "-txidless.gtv2"
}

// validateV2ManifestIdentity validates manifest version, range arithmetic,
// frame dimensions, canonical manifest filename (when fileName != ""), valid
// table ownership, and range-derived segment filenames (including rewritten
// tx_infos "-txidless.gtv2") BEFORE any open, classification, or unlink.
func validateV2ManifestIdentity(fileName string, m v2Manifest) (uint64, error) {
	end, err := v2ManifestEnd(m)
	if err != nil {
		return 0, err
	}
	if _, err := v2ValidatedFrameCount(m.Start, m.Count, m.FrameBlocks); err != nil {
		return 0, fmt.Errorf("invalid ancient V2 manifest at %d: %w", m.Start, err)
	}
	if fileName != "" {
		wantManifest := v2ManifestName(m.Start, m.Count)
		if fileName != wantManifest {
			return 0, fmt.Errorf("ancient V2 manifest filename %q does not match declared range [%d,%d) (want %q)", fileName, m.Start, end, wantManifest)
		}
	}
	wantSeg := v2SegmentName(m.Start, m.Count)
	wantRewrittenTx := v2RewrittenTxInfoSegmentName(m.Start, m.Count)
	for kind, segName := range m.Tables {
		if kind == "" || filepath.Base(kind) != kind || kind == "." || kind == ".." {
			return 0, fmt.Errorf("ancient V2 manifest [%d,%d) has invalid table name %q", m.Start, end, kind)
		}
		if segName == wantSeg {
			continue
		}
		if kind == "tx_infos" && segName == wantRewrittenTx {
			if !m.TxInfoIDsCompacted {
				return 0, fmt.Errorf("ancient V2 manifest [%d,%d) references rewritten tx_infos segment %q with tx_info_ids_compacted=false", m.Start, end, segName)
			}
			continue
		}
		return 0, fmt.Errorf("ancient V2 manifest [%d,%d) table %s references non-canonical segment %q (want %q)", m.Start, end, kind, segName, wantSeg)
	}
	return end, nil
}

func writeV2TailState(base string, state v2TailState) error {
	_, err := writeV2TailStateWithRenamed(base, state)
	return err
}

func writeV2TailStateWithRenamed(base string, state v2TailState) (bool, error) {
	if state.Version == 0 {
		state.Version = v2TailVersion
	}
	if state.Version != v2TailVersion {
		return false, fmt.Errorf("unsupported ancient V2 tail state version %d", state.Version)
	}
	if state.Head < state.Tail {
		return false, fmt.Errorf("invalid ancient V2 tail state: head %d < tail %d", state.Head, state.Tail)
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return false, err
	}
	data = append(bytes.TrimSpace(data), '\n')
	if err := os.MkdirAll(base, 0755); err != nil {
		return false, err
	}
	if err := v2ReconcileSyncDir(filepath.Dir(base)); err != nil {
		return false, fmt.Errorf("sync ancient root directory for V2 tail state: %w", err)
	}
	return resetWithRenamed(filepath.Join(base, v2TailFilename), data)
}

func openV2Store(ancientDir string) (*v2Store, error) {
	base := filepath.Join(ancientDir, "v2")
	store := newV2Store(base)
	tailState, hasTail, err := readV2TailState(base)
	if err != nil {
		store.Close()
		return nil, err
	}
	if hasTail {
		store.tail = tailState.Tail
		store.coverage = tailState.Tail
	}
	manifestDir := filepath.Join(base, "manifests")
	durableV2CoverageScanCount.Add(1)
	entries, err := os.ReadDir(manifestDir)
	if os.IsNotExist(err) {
		if hasTail && store.coverage < tailState.Head {
			store.Close()
			return nil, fmt.Errorf("ancient V2 manifests missing: tail %d head %d", tailState.Tail, tailState.Head)
		}
		store.decoder, err = newV2Decoder()
		if err != nil {
			store.Close()
			return nil, err
		}
		return store, nil
	}
	if err != nil {
		store.Close()
		return nil, err
	}
	var manifests []v2Manifest
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(manifestDir, entry.Name()))
		if err != nil {
			store.Close()
			return nil, err
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			store.Close()
			return nil, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		end, err := validateV2ManifestIdentity(entry.Name(), manifest)
		if err != nil {
			store.Close()
			return nil, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if hasTail && end <= tailState.Tail {
			// Superseded by durable tail.json before an interrupted unlink pass.
			continue
		}
		manifests = append(manifests, manifest)
	}
	sort.Slice(manifests, func(i, j int) bool { return manifests[i].Start < manifests[j].Start })
	expected := store.tail
	for _, manifest := range manifests {
		if manifest.Start != expected {
			store.Close()
			return nil, fmt.Errorf("ancient V2 manifest gap: start %d, want %d", manifest.Start, expected)
		}
		readers, err := openV2ManifestReaders(base, manifest)
		if err != nil {
			store.Close()
			return nil, err
		}
		if err := store.appendManifestReaders(manifest, readers); err != nil {
			closeV2SegmentReaders(readers)
			store.Close()
			return nil, err
		}
		expected = store.coverage
	}
	if hasTail && store.coverage < tailState.Head {
		store.Close()
		return nil, fmt.Errorf("ancient V2 manifests incomplete: coverage %d < persisted head %d", store.coverage, tailState.Head)
	}
	store.decoder, err = newV2Decoder()
	if err != nil {
		store.Close()
		return nil, err
	}
	return store, nil
}

// openV2ManifestReaders opens and validates only the files referenced by one
// already-published manifest. Keeping this separate from openV2Store lets an
// online migration install the newly committed segment without rescanning and
// reopening every historical manifest and segment file.
func openV2ManifestReaders(base string, manifest v2Manifest) (map[string]*v2SegmentReader, error) {
	if _, err := validateV2ManifestIdentity("", manifest); err != nil {
		return nil, err
	}
	readers := make(map[string]*v2SegmentReader, len(manifest.Tables))
	for kind, name := range manifest.Tables {
		reader, err := openV2Segment(filepath.Join(base, kind, name), kind)
		if err != nil {
			closeV2SegmentReaders(readers)
			return nil, err
		}
		if reader.start != manifest.Start || reader.count != manifest.Count || reader.frameBlocks != manifest.FrameBlocks {
			_ = reader.Close()
			closeV2SegmentReaders(readers)
			return nil, fmt.Errorf("ancient V2 segment %s does not match manifest", reader.path)
		}
		readers[kind] = reader
	}
	return readers, nil
}

func closeV2SegmentReaders(readers map[string]*v2SegmentReader) {
	for _, reader := range readers {
		_ = reader.Close()
	}
}

// installManifestReaders appends one fully opened segment family to the
// in-memory immutable prefix. The caller must exclude concurrent access to the
// store. Ownership of readers transfers to the store only on success.
func (s *v2Store) validateManifestReaders(manifest v2Manifest, readers map[string]*v2SegmentReader) error {
	if s == nil {
		return errors.New("ancient V2 store is closed")
	}
	if manifest.Start != s.coverage {
		return fmt.Errorf("ancient V2 manifest gap: start %d, want %d", manifest.Start, s.coverage)
	}
	if len(readers) != len(manifest.Tables) {
		return fmt.Errorf("ancient V2 manifest at %d opened %d tables, want %d", manifest.Start, len(readers), len(manifest.Tables))
	}
	if len(s.segments) != 0 {
		if len(manifest.Tables) != len(s.segments) {
			return fmt.Errorf("ancient V2 manifest at %d changes table set", manifest.Start)
		}
		for kind := range s.segments {
			if _, ok := manifest.Tables[kind]; !ok {
				return fmt.Errorf("ancient V2 manifest at %d misses table %s", manifest.Start, kind)
			}
		}
	}
	for kind := range manifest.Tables {
		if readers[kind] == nil {
			return fmt.Errorf("ancient V2 manifest at %d has no open reader for table %s", manifest.Start, kind)
		}
	}
	return nil
}

func (s *v2Store) validateAndRegisterDictionariesLocked(readers map[string]*v2SegmentReader) error {
	if s.dictRegistry == nil {
		s.dictRegistry = make(map[uint32]v2RegisteredDictionary)
	}
	var batch map[uint32]v2RegisteredDictionary
	for _, reader := range readers {
		if reader == nil || len(reader.dictionary) == 0 {
			continue
		}
		switch reader.codec {
		case v2CodecBodiesRawDict, v2CodecBodiesTrainedDict:
		default:
			return fmt.Errorf("ancient V2 dictionary on unsupported codec %d", reader.codec)
		}
		if previous, ok := s.dictRegistry[reader.dictionaryID]; ok {
			if previous.codec != reader.codec || !bytes.Equal(previous.data, reader.dictionary) {
				return fmt.Errorf("ancient V2 dictionary id collision %08x", reader.dictionaryID)
			}
		}
		if batch != nil {
			if previous, ok := batch[reader.dictionaryID]; ok {
				if previous.codec != reader.codec || !bytes.Equal(previous.data, reader.dictionary) {
					return fmt.Errorf("ancient V2 dictionary id collision %08x", reader.dictionaryID)
				}
			}
		} else {
			batch = make(map[uint32]v2RegisteredDictionary, 1)
		}
		batch[reader.dictionaryID] = v2RegisteredDictionary{codec: reader.codec, data: reader.dictionary}
	}
	for _, reader := range readers {
		if reader == nil || len(reader.dictionary) == 0 {
			continue
		}
		entry := s.dictRegistry[reader.dictionaryID]
		if entry.refs == 0 {
			entry.codec = reader.codec
			entry.data = reader.dictionary
		}
		entry.refs++
		s.dictRegistry[reader.dictionaryID] = entry
	}
	return nil
}

func (s *v2Store) unregisterDictionariesLocked(removed []*v2SegmentReader) {
	if s == nil || len(s.dictRegistry) == 0 {
		return
	}
	for _, reader := range removed {
		if reader == nil || len(reader.dictionary) == 0 {
			continue
		}
		entry, ok := s.dictRegistry[reader.dictionaryID]
		if !ok {
			continue
		}
		entry.refs--
		if entry.refs <= 0 {
			delete(s.dictRegistry, reader.dictionaryID)
		} else {
			s.dictRegistry[reader.dictionaryID] = entry
		}
	}
}

func (s *v2Store) appendManifestReaders(manifest v2Manifest, readers map[string]*v2SegmentReader) error {
	if err := s.validateManifestReaders(manifest, readers); err != nil {
		return err
	}
	if err := s.validateAndRegisterDictionariesLocked(readers); err != nil {
		return err
	}
	if s.kindBytes == nil {
		s.kindBytes = make(map[string]uint64, len(readers))
	}
	for kind, reader := range readers {
		s.segments[kind] = append(s.segments[kind], reader)
		s.kindBytes[kind] += reader.size
	}
	s.coverage += manifest.Count
	return nil
}

func (s *v2Store) installManifestReaders(manifest v2Manifest, readers map[string]*v2SegmentReader) error {
	if err := s.validateManifestReaders(manifest, readers); err != nil {
		return err
	}
	if err := s.validateAndRegisterDictionariesLocked(readers); err != nil {
		return err
	}
	if s.kindBytes == nil {
		s.kindBytes = make(map[string]uint64, len(readers))
	}
	for kind, reader := range readers {
		s.segments[kind] = append(s.segments[kind], reader)
		s.kindBytes[kind] += reader.size
	}
	s.coverage += manifest.Count
	return nil
}

func newV2SegmentDictDecoder(segment *v2SegmentReader) (*zstd.Decoder, error) {
	if segment == nil || len(segment.dictionary) == 0 {
		return newV2Decoder()
	}
	concurrency := runtime.GOMAXPROCS(0)
	if concurrency > v2DecoderConcurrency {
		concurrency = v2DecoderConcurrency
	}
	options := []zstd.DOption{
		zstd.WithDecoderConcurrency(concurrency),
		zstd.WithDecoderMaxMemory(v2MaxFrameBytes),
	}
	switch segment.codec {
	case v2CodecBodiesRawDict:
		options = append(options, zstd.WithDecoderDictRaw(segment.dictionaryID, segment.dictionary))
	case v2CodecBodiesTrainedDict:
		options = append(options, zstd.WithDecoderDicts(segment.dictionary))
	default:
		return nil, fmt.Errorf("ancient V2 dictionary on unsupported codec %d", segment.codec)
	}
	return zstd.NewReader(nil, options...)
}

func (s *v2Store) acquireDictDecoder(segment *v2SegmentReader) (*v2DictDecoder, error) {
	if segment == nil {
		return nil, errOutOfBounds
	}
	s.dictMu.Lock()
	if s.dictList == nil {
		s.dictList = list.New()
	}
	if s.dictItems == nil {
		s.dictItems = make(map[*v2SegmentReader]*list.Element)
	}
	if s.dictLoads == nil {
		s.dictLoads = make(map[*v2SegmentReader]*v2DictDecoderLoad)
	}
	limit := s.dictLimit
	if limit <= 0 {
		limit = v2DefaultDictDecoderCacheLimit
	}
	if !s.dictClosed {
		if el := s.dictItems[segment]; el != nil {
			s.dictList.MoveToFront(el)
			entry := el.Value.(v2DictCacheValue).entry
			entry.ref()
			s.dictMu.Unlock()
			return entry, nil
		}
		if load := s.dictLoads[segment]; load != nil {
			load.waiters++
			s.dictMu.Unlock()
			<-load.done
			if load.err != nil {
				return nil, load.err
			}
			return load.entry, nil
		}
		load := &v2DictDecoderLoad{done: make(chan struct{})}
		s.dictLoads[segment] = load
		evictGen := s.dictEvictGen
		s.dictMu.Unlock()

		completed := false
		defer func() {
			if completed {
				return
			}
			s.dictMu.Lock()
			load.err = errV2DictDecoderPanicked
			delete(s.dictLoads, segment)
			close(load.done)
			s.dictMu.Unlock()
		}()

		dec, err := newV2SegmentDictDecoder(segment)
		if err == nil {
			s.dictBuilds.Add(1)
		}

		var evicted []*v2DictDecoder
		s.dictMu.Lock()
		if err != nil {
			load.err = err
		} else {
			entry := &v2DictDecoder{decoder: dec}
			// Grant 1 ref to the leader, 1 ref to each waiting goroutine, and
			// 1 cache-resident ref only if neither store Close nor segment
			// expiry/eviction raced with off-lock decoder construction.
			shouldCache := !s.dictClosed && !segment.expired.Load() && s.dictEvictGen == evictGen
			totalRefs := int32(1) + load.waiters
			if shouldCache {
				totalRefs++
			}
			entry.refs.Store(totalRefs)
			if shouldCache {
				el := s.dictList.PushFront(v2DictCacheValue{segment: segment, entry: entry})
				s.dictItems[segment] = el
				for s.dictList.Len() > limit {
					oldest := s.dictList.Back()
					oldVal := oldest.Value.(v2DictCacheValue)
					delete(s.dictItems, oldVal.segment)
					s.dictList.Remove(oldest)
					evicted = append(evicted, oldVal.entry)
				}
			}
			load.entry = entry
		}
		delete(s.dictLoads, segment)
		close(load.done)
		completed = true
		s.dictMu.Unlock()

		for _, old := range evicted {
			old.unref()
		}
		if err != nil {
			return nil, err
		}
		return load.entry, nil
	}
	s.dictMu.Unlock()

	// Store is draining/closed while a pinned reader finishes an in-flight read:
	// build a one-shot decoder owned exclusively by this reader.
	dec, err := newV2SegmentDictDecoder(segment)
	if err != nil {
		return nil, err
	}
	s.dictBuilds.Add(1)
	entry := &v2DictDecoder{decoder: dec}
	entry.refs.Store(1)
	return entry, nil
}

func (s *v2Store) evictDictDecoders(removed map[*v2SegmentReader]struct{}) {
	if s == nil || len(removed) == 0 {
		return
	}
	var toUnref []*v2DictDecoder
	s.dictMu.Lock()
	s.dictEvictGen++
	for seg := range removed {
		if el, ok := s.dictItems[seg]; ok {
			val := el.Value.(v2DictCacheValue)
			delete(s.dictItems, seg)
			s.dictList.Remove(el)
			toUnref = append(toUnref, val.entry)
		}
	}
	s.dictMu.Unlock()
	for _, entry := range toUnref {
		entry.unref()
	}
}

func (s *v2Store) drainDictDecoders(markClosed bool) {
	if s == nil {
		return
	}
	var toUnref []*v2DictDecoder
	s.dictMu.Lock()
	if markClosed {
		s.dictClosed = true
	}
	if s.dictList != nil {
		for el := s.dictList.Front(); el != nil; {
			next := el.Next()
			val := el.Value.(v2DictCacheValue)
			delete(s.dictItems, val.segment)
			s.dictList.Remove(el)
			toUnref = append(toUnref, val.entry)
			el = next
		}
	}
	s.dictMu.Unlock()
	for _, entry := range toUnref {
		entry.unref()
	}
}

func (s *v2Store) dictDecoderCacheLen() int {
	if s == nil {
		return 0
	}
	s.dictMu.Lock()
	defer s.dictMu.Unlock()
	if s.dictList == nil {
		return 0
	}
	return s.dictList.Len()
}

func newV2Decoder() (*zstd.Decoder, error) {
	return newV2DecoderForSegmentSets(nil, nil)
}

func newV2DecoderForSegments(segments map[string][]*v2SegmentReader) (*zstd.Decoder, error) {
	return newV2DecoderForSegmentSets(segments, nil)
}

func newV2DecoderForReaders(readers map[string]*v2SegmentReader) (*zstd.Decoder, error) {
	return newV2DecoderForSegmentSets(nil, readers)
}

func newV2DecoderForSegmentSets(segments map[string][]*v2SegmentReader, readers map[string]*v2SegmentReader) (*zstd.Decoder, error) {
	concurrency := runtime.GOMAXPROCS(0)
	if concurrency > v2DecoderConcurrency {
		concurrency = v2DecoderConcurrency
	}
	options := []zstd.DOption{
		zstd.WithDecoderConcurrency(concurrency),
		zstd.WithDecoderMaxMemory(v2MaxFrameBytes),
	}
	type registeredDictionary struct {
		codec uint32
		data  []byte
	}
	dictionaries := make(map[uint32]registeredDictionary)
	add := func(reader *v2SegmentReader) error {
		if reader == nil || len(reader.dictionary) == 0 {
			return nil
		}
		if previous, ok := dictionaries[reader.dictionaryID]; ok {
			if previous.codec != reader.codec || !bytes.Equal(previous.data, reader.dictionary) {
				return fmt.Errorf("ancient V2 dictionary id collision %08x", reader.dictionaryID)
			}
			return nil
		}
		dictionaries[reader.dictionaryID] = registeredDictionary{codec: reader.codec, data: reader.dictionary}
		switch reader.codec {
		case v2CodecBodiesRawDict:
			options = append(options, zstd.WithDecoderDictRaw(reader.dictionaryID, reader.dictionary))
		case v2CodecBodiesTrainedDict:
			options = append(options, zstd.WithDecoderDicts(reader.dictionary))
		default:
			return fmt.Errorf("ancient V2 dictionary on unsupported codec %d", reader.codec)
		}
		return nil
	}
	for _, table := range segments {
		for _, reader := range table {
			if err := add(reader); err != nil {
				return nil, err
			}
		}
	}
	for _, reader := range readers {
		if err := add(reader); err != nil {
			return nil, err
		}
	}
	return zstd.NewReader(nil, options...)
}

func (s *v2Store) Close() error {
	if s == nil {
		return nil
	}
	if !s.ownerClosed.CompareAndSwap(false, true) {
		return nil
	}
	s.drainDictDecoders(true)
	if s.refs.Add(-1) <= 0 {
		return s.closeResources()
	}
	return nil
}

func (s *v2Store) closeResources() error {
	s.closeOnce.Do(func() {
		s.drainDictDecoders(true)
		var errs []error
		for _, segments := range s.segments {
			for _, segment := range segments {
				if err := segment.Close(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		if s.decoder != nil {
			s.decoder.Close()
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

func (s *v2Store) has(kind string, number uint64) bool {
	_, ok := s.find(kind, number)
	return ok
}

func (s *v2Store) find(kind string, number uint64) (*v2SegmentReader, bool) {
	if s == nil {
		return nil, false
	}
	segments := s.segments[kind]
	i := sort.Search(len(segments), func(i int) bool { return segments[i].start+segments[i].count > number })
	if i == len(segments) || number < segments[i].start {
		return nil, false
	}
	return segments[i], true
}

func (s *v2Store) readSegmentRecord(segment *v2SegmentReader, number uint64, noCopy bool) ([]byte, error) {
	if segment == nil || number < segment.start || number-segment.start >= segment.count {
		return nil, errOutOfBounds
	}
	relative := number - segment.start
	frameIndex := int(relative / uint64(segment.frameBlocks))
	frame, err := s.readFrame(segment, frameIndex)
	if err != nil {
		return nil, err
	}
	ordinal := relative - segment.frames[frameIndex].firstRecord
	if ordinal >= uint64(len(frame.records)) {
		return nil, errOutOfBounds
	}
	bounds := frame.records[ordinal]
	view := frame.data[bounds.start:bounds.end:bounds.end]
	if noCopy {
		return view, nil
	}
	return append([]byte(nil), view...), nil
}

func (s *v2Store) read(kind string, number uint64) ([]byte, error) {
	data, err := s.readNoCopy(kind, number)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// readNoCopy returns an immutable view into the decoded-frame cache. The
// returned slice keeps its backing frame alive even if the LRU subsequently
// evicts the frame object. Callers must not mutate it; ordinary Ancient calls
// retain read's defensive copy, while stored-block replay uses this narrower
// lifetime to decode an already-archived block without allocating a second
// full-block wire buffer.
func (s *v2Store) readNoCopy(kind string, number uint64) ([]byte, error) {
	segment, ok := s.find(kind, number)
	if !ok {
		return nil, errOutOfBounds
	}
	return s.readSegmentRecord(segment, number, true)
}

func (s *v2Store) pinRangeSegmentsLocked(kind string, start, count uint64, dst []*v2SegmentReader) []*v2SegmentReader {
	if s == nil || count == 0 {
		return dst
	}
	segments := s.segments[kind]
	i := sort.Search(len(segments), func(i int) bool { return segments[i].start+segments[i].count > start })
	if i == len(segments) || start < segments[i].start {
		return dst
	}
	endExclusive := s.coverage
	if start <= ^uint64(0)-count && start+count < endExclusive {
		endExclusive = start + count
	}
	for ; i < len(segments); i++ {
		seg := segments[i]
		if seg.start >= endExclusive {
			break
		}
		if len(dst) > 0 {
			prev := dst[len(dst)-1]
			if seg.start != prev.start+prev.count {
				break
			}
		}
		seg.pin()
		dst = append(dst, seg)
		if seg.start+seg.count >= endExclusive {
			break
		}
	}
	return dst
}

func (s *v2Store) readPinnedRange(pinned []*v2SegmentReader, start, count, maxBytes, coverage uint64) ([][]byte, error) {
	if count == 0 {
		return nil, nil
	}
	if len(pinned) == 0 || start >= coverage {
		return nil, errOutOfBounds
	}
	capacity := count
	if available := coverage - start; capacity > available {
		capacity = available
	}
	items := make([][]byte, 0, int(capacity))
	var total uint64
	segIdx := 0
	for number := start; uint64(len(items)) < count && number < coverage; {
		for segIdx < len(pinned) && number >= pinned[segIdx].start+pinned[segIdx].count {
			segIdx++
		}
		if segIdx >= len(pinned) || number < pinned[segIdx].start {
			break
		}
		segment := pinned[segIdx]
		relative := number - segment.start
		frameIndex := int(relative / uint64(segment.frameBlocks))
		frame, err := s.readFrame(segment, frameIndex)
		if err != nil {
			return nil, err
		}
		ordinal := relative - segment.frames[frameIndex].firstRecord
		for ordinal < uint64(len(frame.records)) && uint64(len(items)) < count {
			bounds := frame.records[ordinal]
			length := uint64(bounds.end - bounds.start)
			if len(items) > 0 && maxBytes != 0 && total+length > maxBytes {
				return items, nil
			}
			items = append(items, append([]byte(nil), frame.data[bounds.start:bounds.end]...))
			total += length
			number++
			ordinal++
		}
	}
	return items, nil
}

func (s *v2Store) readRange(kind string, start, count, maxBytes uint64) ([][]byte, error) {
	if count == 0 {
		return nil, nil
	}
	var segBuf [4]*v2SegmentReader
	pinned := s.pinRangeSegmentsLocked(kind, start, count, segBuf[:0])
	if len(pinned) == 0 {
		return nil, errOutOfBounds
	}
	defer func() {
		for _, seg := range pinned {
			seg.unpin()
		}
	}()
	return s.readPinnedRange(pinned, start, count, maxBytes, s.coverage)
}

func (s *v2Store) readFrame(segment *v2SegmentReader, frameIndex int) (*v2DecodedFrame, error) {
	key := v2FrameKey{segment: segment, frame: frameIndex}
	s.cacheMu.Lock()
	if element := s.cacheItems[key]; element != nil {
		s.cacheList.MoveToFront(element)
		frame := element.Value.(v2CacheValue).frame
		s.cacheMu.Unlock()
		return frame, nil
	}
	if load := s.cacheLoads[key]; load != nil {
		s.cacheMu.Unlock()
		<-load.done
		return load.frame, load.err
	}
	load := &v2FrameLoad{done: make(chan struct{})}
	s.cacheLoads[key] = load
	evictGen := s.cacheEvictGen
	s.cacheMu.Unlock()

	completed := false
	defer func() {
		if completed {
			return
		}
		s.cacheMu.Lock()
		load.err = errV2FrameLoadPanicked
		delete(s.cacheLoads, key)
		close(load.done)
		s.cacheMu.Unlock()
	}()

	frame, err := s.loadFrame(segment, frameIndex)

	s.cacheMu.Lock()
	load.frame, load.err = frame, err
	delete(s.cacheLoads, key)
	if err == nil && !segment.expired.Load() && s.cacheEvictGen == evictGen && uint64(len(frame.data)) <= s.cacheLimit {
		value := v2CacheValue{key: key, frame: frame, size: uint64(len(frame.data))}
		element := s.cacheList.PushFront(value)
		s.cacheItems[key] = element
		s.cacheBytes += value.size
		for s.cacheBytes > s.cacheLimit && s.cacheList.Len() > 0 {
			oldest := s.cacheList.Back()
			oldValue := oldest.Value.(v2CacheValue)
			delete(s.cacheItems, oldValue.key)
			s.cacheList.Remove(oldest)
			s.cacheBytes -= oldValue.size
		}
	}
	close(load.done)
	completed = true
	s.cacheMu.Unlock()
	return frame, err
}

func (s *v2Store) loadFrame(segment *v2SegmentReader, frameIndex int) (*v2DecodedFrame, error) {
	if frameIndex < 0 || frameIndex >= len(segment.frames) {
		return nil, errOutOfBounds
	}
	frame := segment.frames[frameIndex]
	if err := validateV2FrameLimits(segment.path, frame); err != nil {
		return nil, err
	}
	compressedBuffer := s.acquireCompressedBuffer(int(frame.compressedLen))
	defer s.releaseCompressedBuffer(compressedBuffer)
	if len(segment.dictionary) != 0 {
		dictDec, err := s.acquireDictDecoder(segment)
		if err != nil {
			return nil, err
		}
		defer dictDec.unref()
		return decodeV2Frame(segment, frameIndex, dictDec.decoder, compressedBuffer.data)
	}
	return decodeV2Frame(segment, frameIndex, s.decoder, compressedBuffer.data)
}

// decodeV2Frame decodes one checksummed frame with the store decoder that owns
// every dictionary referenced by its immutable segment prefix. The caller owns
// compressed and must size it to the frame's compressed length.
func decodeV2Frame(segment *v2SegmentReader, frameIndex int, decoder *zstd.Decoder, compressed []byte) (*v2DecodedFrame, error) {
	return decodeV2FrameInto(segment, frameIndex, decoder, compressed, nil, nil)
}

// decodeV2FrameInto decodes one checksummed frame, optionally reusing
// caller-owned decodedBuf and recordsBuf backing storage when the caller does
// not retain slices across frames (e.g. sequential integrity verification).
func decodeV2FrameInto(segment *v2SegmentReader, frameIndex int, decoder *zstd.Decoder, compressed, decodedBuf []byte, recordsBuf []v2RecordBounds) (*v2DecodedFrame, error) {
	if segment == nil || decoder == nil || frameIndex < 0 || frameIndex >= len(segment.frames) {
		return nil, errOutOfBounds
	}
	frame := segment.frames[frameIndex]
	if len(compressed) != int(frame.compressedLen) {
		return nil, fmt.Errorf("ancient V2 compressed buffer length %d, want %d", len(compressed), frame.compressedLen)
	}
	if _, err := segment.file.ReadAt(compressed, int64(frame.compressedStart)); err != nil {
		return nil, err
	}
	if crc32.Checksum(compressed, v2CRC) != frame.checksum {
		return nil, fmt.Errorf("ancient V2 checksum mismatch in %s frame %d", segment.path, frameIndex)
	}
	if cap(decodedBuf) < int(frame.uncompressedLen) {
		decodedBuf = make([]byte, 0, int(frame.uncompressedLen))
	} else {
		decodedBuf = decodedBuf[:0]
	}
	decoded, err := decoder.DecodeAll(compressed, decodedBuf)
	if err != nil {
		return nil, err
	}
	if uint64(len(decoded)) != frame.uncompressedLen {
		return nil, fmt.Errorf("ancient V2 decoded length %d, want %d", len(decoded), frame.uncompressedLen)
	}
	if frame.records == 0 || frame.records > v2MaxFrameRecords || uint64(frame.records) > uint64(len(decoded)) {
		return nil, fmt.Errorf("ancient V2 frame record count %d invalid for decoded length %d in %s frame %d", frame.records, len(decoded), segment.path, frameIndex)
	}
	if cap(recordsBuf) < int(frame.records) {
		recordsBuf = make([]v2RecordBounds, 0, frame.records)
	} else {
		recordsBuf = recordsBuf[:0]
	}
	records := recordsBuf
	remaining := decoded
	consumedBytes := 0
	for record := uint32(0); record < frame.records; record++ {
		length, consumed := binary.Uvarint(remaining)
		if consumed <= 0 {
			return nil, fmt.Errorf("ancient V2 malformed record length in %s frame %d", segment.path, frameIndex)
		}
		remaining = remaining[consumed:]
		consumedBytes += consumed
		if length > uint64(len(remaining)) {
			return nil, fmt.Errorf("ancient V2 record exceeds frame in %s frame %d", segment.path, frameIndex)
		}
		start := consumedBytes
		consumedBytes += int(length)
		records = append(records, v2RecordBounds{start: uint32(start), end: uint32(consumedBytes)})
		remaining = remaining[length:]
	}
	if len(remaining) != 0 {
		return nil, fmt.Errorf("ancient V2 trailing frame bytes in %s frame %d", segment.path, frameIndex)
	}
	return &v2DecodedFrame{data: decoded, records: records}, nil
}

func (s *v2Store) acquireCompressedBuffer(size int) *v2CompressedBuffer {
	var buffer *v2CompressedBuffer
	if s != nil && s.compressedBuffers != nil {
		select {
		case buffer = <-s.compressedBuffers:
		default:
		}
	}
	if buffer == nil {
		buffer = new(v2CompressedBuffer)
	}
	if cap(buffer.data) < size {
		buffer.data = make([]byte, size)
	} else {
		buffer.data = buffer.data[:size]
	}
	return buffer
}

func (s *v2Store) releaseCompressedBuffer(buffer *v2CompressedBuffer) {
	if s == nil || buffer == nil || s.compressedBuffers == nil || cap(buffer.data) > v2MaxPooledCompressed {
		return
	}
	buffer.data = buffer.data[:0]
	select {
	case s.compressedBuffers <- buffer:
	default:
	}
}

var (
	v2OpenSegmentCount atomic.Uint64
	v2SizeStatCount    atomic.Uint64
)

func (s *v2Store) size(kind string) uint64 {
	if s == nil {
		return 0
	}
	if s.kindBytes != nil {
		return s.kindBytes[kind]
	}
	var total uint64
	for _, segment := range s.segments[kind] {
		if segment.size > 0 {
			total += segment.size
			continue
		}
		v2SizeStatCount.Add(1)
		if info, err := segment.file.Stat(); err == nil {
			total += uint64(info.Size())
		}
	}
	return total
}

func openV2Segment(path, kind string) (*v2SegmentReader, error) {
	v2OpenSegmentCount.Add(1)
	lstatInfo, exists, err := lstatRegularFile(path)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, &os.PathError{Op: "open", Path: path, Err: os.ErrNotExist}
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*v2SegmentReader, error) {
		file.Close()
		return nil, err
	}
	openInfo, err := file.Stat()
	if err != nil {
		return fail(err)
	}
	if !os.SameFile(lstatInfo, openInfo) {
		return fail(fmt.Errorf("ancient V2 segment %s changed identity during open", path))
	}
	header := make([]byte, v2HeaderSize)
	if _, err := io.ReadFull(file, header); err != nil {
		return fail(err)
	}
	if string(header[:8]) != v2Magic || binary.BigEndian.Uint32(header[8:12]) != v2Version {
		return fail(fmt.Errorf("invalid ancient V2 header %s", path))
	}
	if crc32.Checksum(header[:56], v2CRC) != binary.BigEndian.Uint32(header[56:60]) {
		return fail(fmt.Errorf("ancient V2 header checksum mismatch %s", path))
	}
	frameBlocks := binary.BigEndian.Uint32(header[12:16])
	start := binary.BigEndian.Uint64(header[16:24])
	count := binary.BigEndian.Uint64(header[24:32])
	frameCount := binary.BigEndian.Uint64(header[32:40])
	dataOffset := binary.BigEndian.Uint64(header[40:48])
	codec := binary.BigEndian.Uint32(header[52:56])
	dictionaryChecksum := binary.BigEndian.Uint32(header[60:64])
	expectedFrameCount, dimErr := v2ValidatedFrameCount(start, count, frameBlocks)
	if dimErr != nil {
		return fail(fmt.Errorf("invalid ancient V2 dimensions %s: %w", path, dimErr))
	}
	if frameCount != expectedFrameCount {
		return fail(fmt.Errorf("invalid ancient V2 frame count %s", path))
	}
	tableLen := frameCount * v2FrameEntrySize
	tableEnd := uint64(v2HeaderSize) + tableLen
	if tableLen > 1<<32 || dataOffset < tableEnd {
		return fail(fmt.Errorf("invalid ancient V2 frame table %s", path))
	}
	if openInfo.Size() < v2HeaderSize || dataOffset > uint64(openInfo.Size()) {
		return fail(fmt.Errorf("ancient V2 segment %s truncated before data offset %d (file size %d)", path, dataOffset, openInfo.Size()))
	}
	dictionaryLen := dataOffset - tableEnd
	switch codec {
	case v2CodecDefault:
		if dictionaryLen != 0 || dictionaryChecksum != 0 {
			return fail(fmt.Errorf("invalid ancient V2 default codec metadata %s", path))
		}
	case v2CodecBodiesRawDict:
		if kind != "bodies" || dictionaryLen < 8 || dictionaryLen > v2BodiesDictBytes {
			return fail(fmt.Errorf("invalid ancient V2 bodies dictionary metadata %s", path))
		}
	case v2CodecBodiesTrainedDict:
		if kind != "bodies" || dictionaryLen < 8 || dictionaryLen > v2BodiesDictMaxBytes {
			return fail(fmt.Errorf("invalid ancient V2 trained bodies dictionary metadata %s", path))
		}
	default:
		return fail(fmt.Errorf("unsupported ancient V2 codec %d in %s", codec, path))
	}
	table := make([]byte, int(tableLen))
	if _, err := io.ReadFull(file, table); err != nil {
		return fail(err)
	}
	if crc32.Checksum(table, v2CRC) != binary.BigEndian.Uint32(header[48:52]) {
		return fail(fmt.Errorf("ancient V2 table checksum mismatch %s", path))
	}
	var dictionary []byte
	if dictionaryLen != 0 {
		dictionary = make([]byte, int(dictionaryLen))
		if _, err := io.ReadFull(file, dictionary); err != nil {
			return fail(err)
		}
		if crc32.Checksum(dictionary, v2CRC) != dictionaryChecksum {
			return fail(fmt.Errorf("ancient V2 dictionary checksum mismatch %s", path))
		}
		if codec == v2CodecBodiesTrainedDict {
			inspected, err := zstd.InspectDictionary(dictionary)
			if err != nil {
				return fail(fmt.Errorf("invalid ancient V2 trained bodies dictionary %s: %w", path, err))
			}
			if inspected.ID() != v2DictionaryID(start) {
				return fail(fmt.Errorf("ancient V2 trained bodies dictionary id %08x, want %08x in %s", inspected.ID(), v2DictionaryID(start), path))
			}
		}
	}
	info, err := file.Stat()
	if err != nil {
		return fail(err)
	}
	reader := &v2SegmentReader{
		kind: kind, path: path, file: file, openInfo: info, size: uint64(info.Size()),
		start: start, count: count, frameBlocks: frameBlocks,
		codec: codec, dictionary: dictionary, dictionaryID: v2DictionaryID(start),
		frames: make([]v2FrameEntry, frameCount),
	}
	reader.refs.Store(1)
	var (
		expectedRecord uint64
		expectedData   = dataOffset
	)
	fileSize := uint64(info.Size())
	for i := range reader.frames {
		offset := i * v2FrameEntrySize
		entry := table[offset : offset+v2FrameEntrySize]
		frame := v2FrameEntry{
			firstRecord:     binary.BigEndian.Uint64(entry[0:8]),
			records:         binary.BigEndian.Uint32(entry[8:12]),
			compressedStart: binary.BigEndian.Uint64(entry[16:24]),
			compressedLen:   binary.BigEndian.Uint64(entry[24:32]),
			uncompressedLen: binary.BigEndian.Uint64(entry[32:40]),
			checksum:        binary.BigEndian.Uint32(entry[40:44]),
		}
		if err := validateV2FrameLimits(path, frame); err != nil {
			return fail(err)
		}
		if frame.firstRecord != expectedRecord || frame.records > frameBlocks || (i < len(reader.frames)-1 && frame.records != frameBlocks) || frame.compressedStart != expectedData {
			return fail(fmt.Errorf("invalid ancient V2 frame %d in %s", i, path))
		}
		if err := v2CheckCompressedSpan(frame.compressedStart, frame.compressedLen, fileSize); err != nil {
			return fail(fmt.Errorf("invalid ancient V2 frame %d in %s: %w", i, path, err))
		}
		expectedRecord += uint64(frame.records)
		expectedData += frame.compressedLen
		reader.frames[i] = frame
	}
	if expectedRecord != count || expectedData != fileSize {
		return fail(fmt.Errorf("ancient V2 record count %d, want %d in %s", expectedRecord, count, path))
	}
	return reader, nil
}

func (r *v2SegmentReader) Close() error {
	if r == nil {
		return nil
	}
	if !r.ownerReleased.CompareAndSwap(false, true) {
		return nil
	}
	return r.release()
}

func writeV2Segment(path string, start, count uint64, frameBlocks uint32, read func(uint64) ([]byte, error)) error {
	return writeV2SegmentProfile(path, start, count, frameBlocks, v2CodecDefault, zstd.SpeedDefault, read, nil)
}

func writeV2TableSegment(path, kind string, start, count uint64, frameBlocks uint32, read, dictionaryRead func(uint64) ([]byte, error)) error {
	return writeV2TableSegmentWithWorkers(path, kind, start, count, frameBlocks, read, dictionaryRead, 0)
}

func writeV2TableSegmentWithWorkers(path, kind string, start, count uint64, frameBlocks uint32, read, dictionaryRead func(uint64) ([]byte, error), workers int) error {
	return writeV2TableSegmentWithCheckpoint(path, kind, start, count, frameBlocks, read, dictionaryRead, workers, 0, nil)
}

func writeV2TableSegmentWithCheckpoint(path, kind string, start, count uint64, frameBlocks uint32, read, dictionaryRead func(uint64) ([]byte, error), workers int, windowRecords uint64, checkpoint func() error) error {
	if workers <= 0 {
		workers = v2CompressionWorkers()
	}
	workers = min(workers, 8)
	if kind == "bodies" {
		if dictionaryRead == nil {
			return errors.New("ancient V2: bodies writer requires a side-effect-free dictionary reader")
		}
		return writeV2SegmentProfileWithCheckpoint(path, start, count, frameBlocks, v2CodecBodiesTrainedDict, zstd.SpeedBetterCompression, read, dictionaryRead, workers, windowRecords, checkpoint)
	}
	if kind == "state_roots" {
		// These rows are normally empty or one hash. Multiple encoder
		// workspaces cost more than compressing the tiny table serially.
		workers = 1
	}
	return writeV2SegmentProfileWithCheckpoint(path, start, count, frameBlocks, v2CodecDefault, zstd.SpeedDefault, read, nil, workers, windowRecords, checkpoint)
}

func writeV2SegmentProfile(path string, start, count uint64, frameBlocks, codec uint32, level zstd.EncoderLevel, read, dictionaryRead func(uint64) ([]byte, error)) error {
	return writeV2SegmentProfileWithWorkers(path, start, count, frameBlocks, codec, level, read, dictionaryRead, v2CompressionWorkers())
}

func writeV2SegmentProfileWithWorkers(path string, start, count uint64, frameBlocks, codec uint32, level zstd.EncoderLevel, read, dictionaryRead func(uint64) ([]byte, error), workers int) error {
	return writeV2SegmentProfileWithCheckpoint(path, start, count, frameBlocks, codec, level, read, dictionaryRead, workers, 0, nil)
}

func writeV2SegmentProfileWithCheckpoint(path string, start, count uint64, frameBlocks, codec uint32, level zstd.EncoderLevel, read, dictionaryRead func(uint64) ([]byte, error), workers int, windowRecords uint64, checkpoint func() error) (resultErr error) {
	v2Work.add(v2SegmentsStarted, 1)
	segmentSucceeded := false
	defer func() {
		if segmentSucceeded {
			v2Work.add(v2SegmentsCompleted, 1)
		} else {
			v2Work.add(v2SegmentsFailed, 1)
		}
	}()
	frameCount, err := v2ValidatedFrameCount(start, count, frameBlocks)
	if err != nil {
		return err
	}
	if codec != v2CodecDefault && codec != v2CodecBodiesRawDict && codec != v2CodecBodiesTrainedDict {
		return fmt.Errorf("ancient V2: unsupported write codec %d", codec)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	v2SegmentTempCreateCount.Add(1)
	file, err := os.CreateTemp(filepath.Dir(path), ".v2-segment-*.tmp")
	if err != nil {
		return err
	}
	tempName := file.Name()
	defer func() {
		file.Close()
		os.Remove(tempName)
	}()
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return err
	}
	defer func() {
		if encoder != nil {
			encoder.Close()
		}
	}()
	frames := make([]v2FrameEntry, 0, frameCount)
	buffer := make([]byte, 0, 4<<20)
	var written uint64
	readFrame := func() (uint64, uint32, error) {
		span := v2Work.begin(v2StageRead)
		defer span.end()
		first := written
		records := uint32(0)
		buffer = buffer[:0]
		for records < frameBlocks && written < count {
			record, err := read(start + written)
			if err != nil {
				return 0, 0, err
			}
			buffer = binary.AppendUvarint(buffer, uint64(len(record)))
			buffer = append(buffer, record...)
			if uint64(len(buffer)) > v2MaxFrameBytes {
				return 0, 0, fmt.Errorf("ancient V2 frame exceeds %d bytes at record %d", v2MaxFrameBytes, start+written)
			}
			records++
			written++
		}
		v2Work.add(v2ReadFrames, 1)
		v2Work.add(v2ReadRaw, int64(len(buffer)))
		return first, records, nil
	}
	var (
		dictionary         []byte
		dictionaryChecksum uint32
		dictionaryEncoder  *zstd.Encoder
	)
	if codec == v2CodecBodiesTrainedDict {
		span := v2Work.begin(v2StageTrain)
		dictionary, err = trainV2BodiesDictionary(start, count, level, dictionaryRead)
		span.end()
		if err != nil {
			if !errors.Is(err, errV2BodiesDictionaryUnavailable) {
				return err
			}
			// Early genesis segments and synthetic/private networks may not have
			// enough repeated sequences to train entropy tables. Keep freezing
			// deterministic and fail-safe by retaining the previous raw-history
			// codec for only those segments.
			v2Work.add(v2DictionaryFallbacks, 1)
			codec = v2CodecBodiesRawDict
		}
	}
	// Training invokes the serial source/transform independently. Finish it
	// before readFrame can start the prepared reader's background producer.
	// The raw-dictionary fallback still uses the unchanged first frame below.
	first, records, err := readFrame()
	if err != nil {
		return err
	}
	if codec == v2CodecBodiesRawDict {
		dictionaryLen := len(buffer)
		if dictionaryLen > v2BodiesDictBytes {
			dictionaryLen = v2BodiesDictBytes
		}
		if dictionaryLen >= 8 {
			dictionary = append([]byte(nil), buffer[len(buffer)-dictionaryLen:]...)
			dictionaryChecksum = crc32.Checksum(dictionary, v2CRC)
			dictionaryEncoder, err = zstd.NewWriter(nil,
				zstd.WithEncoderLevel(level),
				zstd.WithEncoderConcurrency(1),
				zstd.WithEncoderDictRaw(v2DictionaryID(start), dictionary),
			)
			if err != nil {
				return err
			}
			defer dictionaryEncoder.Close()
		} else {
			codec = v2CodecDefault
		}
	} else if codec == v2CodecBodiesTrainedDict {
		dictionaryChecksum = crc32.Checksum(dictionary, v2CRC)
		dictionaryEncoder, err = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(level),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderDict(dictionary),
		)
		if err != nil {
			return err
		}
		defer dictionaryEncoder.Close()
	}
	dataOffset := uint64(v2HeaderSize) + frameCount*v2FrameEntrySize + uint64(len(dictionary))
	if _, err := file.Seek(int64(dataOffset), io.SeekStart); err != nil {
		return err
	}
	writeEncodedFrame := func(frame v2EncodedFrame) error {
		span := v2Work.begin(v2StageWrite)
		defer span.end()
		position, err := file.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		n, err := file.Write(frame.compressed)
		v2Work.add(v2WriteReturned, int64(n))
		if err != nil {
			return err
		}
		v2Work.add(v2WriteFrames, 1)
		v2Work.add(v2WriteRaw, int64(frame.rawBytes))
		v2Work.add(v2WriteCompressed, int64(len(frame.compressed)))
		frames = append(frames, v2FrameEntry{
			firstRecord:     frame.first,
			records:         frame.records,
			compressedStart: uint64(position),
			compressedLen:   uint64(len(frame.compressed)),
			uncompressedLen: frame.rawBytes,
			checksum:        frame.checksum,
		})
		return nil
	}
	writeFrame := func(first uint64, records uint32, useDictionary bool) error {
		activeEncoder := encoder
		if useDictionary {
			activeEncoder = dictionaryEncoder
		}
		return writeEncodedFrame(encodeV2Frame(activeEncoder, v2RawFrame{first: first, records: records, data: buffer}))
	}
	if err := writeFrame(first, records, codec == v2CodecBodiesTrainedDict); err != nil {
		return err
	}
	if len(dictionary) != 0 {
		// The bootstrap encoder is no longer needed once the independent first
		// frame is written to the temporary file. Release its workspace before
		// starting the dictionary encoders used by the bounded frame pipeline.
		encoder.Close()
		encoder = nil
	}
	remainingFrames := frameCount - 1
	workers = min(workers, int(remainingFrames))
	if workers > 1 {
		activeEncoder := encoder
		if len(dictionary) != 0 {
			activeEncoder = dictionaryEncoder
		}
		newEncoder := func() (*zstd.Encoder, error) {
			opts := []zstd.EOption{zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1)}
			if codec == v2CodecBodiesRawDict {
				opts = append(opts, zstd.WithEncoderDictRaw(v2DictionaryID(start), dictionary))
			} else if codec == v2CodecBodiesTrainedDict {
				opts = append(opts, zstd.WithEncoderDict(dictionary))
			}
			return zstd.NewWriter(nil, opts...)
		}
		readNextFrame := func(reusable []byte) (v2RawFrame, error) {
			// Prepared-record delivery and ETL remain ordered. Ownership of this
			// frame's buffer passes to its encoder until the ordered write completes.
			buffer = reusable[:0]
			first, records, err := readFrame()
			return v2RawFrame{first: first, records: records, data: buffer}, err
		}
		if err := writeV2FramePipelineWithCheckpoint(workers, remainingFrames, activeEncoder, newEncoder, readNextFrame, writeEncodedFrame, windowRecords/uint64(frameBlocks), checkpoint); err != nil {
			return err
		}
	} else {
		for written < count {
			if checkpoint != nil && windowRecords > 0 && written%windowRecords == 0 {
				span := v2Work.begin(v2StageCheckpoint)
				err := checkpoint()
				span.end()
				if err != nil {
					return err
				}
			}
			first, records, err = readFrame()
			if err != nil {
				return err
			}
			if err := writeFrame(first, records, len(dictionary) != 0); err != nil {
				return err
			}
		}
	}
	span := v2Work.begin(v2StageFinalize)
	defer span.end()
	table := make([]byte, len(frames)*v2FrameEntrySize)
	for i, frame := range frames {
		entry := table[i*v2FrameEntrySize : (i+1)*v2FrameEntrySize]
		binary.BigEndian.PutUint64(entry[0:8], frame.firstRecord)
		binary.BigEndian.PutUint32(entry[8:12], frame.records)
		binary.BigEndian.PutUint64(entry[16:24], frame.compressedStart)
		binary.BigEndian.PutUint64(entry[24:32], frame.compressedLen)
		binary.BigEndian.PutUint64(entry[32:40], frame.uncompressedLen)
		binary.BigEndian.PutUint32(entry[40:44], frame.checksum)
	}
	header := make([]byte, v2HeaderSize)
	copy(header[:8], v2Magic)
	binary.BigEndian.PutUint32(header[8:12], v2Version)
	binary.BigEndian.PutUint32(header[12:16], frameBlocks)
	binary.BigEndian.PutUint64(header[16:24], start)
	binary.BigEndian.PutUint64(header[24:32], count)
	binary.BigEndian.PutUint64(header[32:40], uint64(len(frames)))
	binary.BigEndian.PutUint64(header[40:48], dataOffset)
	binary.BigEndian.PutUint32(header[48:52], crc32.Checksum(table, v2CRC))
	binary.BigEndian.PutUint32(header[52:56], codec)
	binary.BigEndian.PutUint32(header[56:60], crc32.Checksum(header[:56], v2CRC))
	binary.BigEndian.PutUint32(header[60:64], dictionaryChecksum)
	if _, err := file.WriteAt(header, 0); err != nil {
		return err
	}
	if _, err := file.WriteAt(table, v2HeaderSize); err != nil {
		return err
	}
	if len(dictionary) != 0 {
		if _, err := file.WriteAt(dictionary, int64(v2HeaderSize)+int64(len(table))); err != nil {
			return err
		}
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempName, path); err != nil {
		return err
	}
	if err := v2SegmentSyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	segmentSucceeded = true
	return nil
}

var v2SegmentSyncDir = syncDir

// trainV2BodiesDictionary samples immutable block bodies from evenly spaced
// positions across a segment. The sample and history budgets are fixed, so
// training does not grow with chain height or transaction density. Each sampled
// body is copied because freezer read implementations may return borrowed data.
func trainV2BodiesDictionary(start, count uint64, level zstd.EncoderLevel, read func(uint64) ([]byte, error)) ([]byte, error) {
	if count == 0 || read == nil {
		return nil, errors.New("ancient V2: empty bodies dictionary sample")
	}
	sampleCount := uint64(v2BodiesTrainSamples)
	if sampleCount > count {
		sampleCount = count
	}
	contents := make([][]byte, 0, sampleCount)
	total := 0
	for i := uint64(0); i < sampleCount && total < v2BodiesTrainTotalBytes; i++ {
		var relative uint64
		if sampleCount > 1 {
			relative = i * (count - 1) / (sampleCount - 1)
		}
		record, err := read(start + relative)
		if err != nil {
			return nil, err
		}
		remaining := v2BodiesTrainTotalBytes - total
		limit := min(v2BodiesTrainSampleBytes, remaining)
		if len(record) > limit {
			// Rotate the retained window so large bodies contribute prefixes,
			// middles and suffixes instead of biasing every sample to protobuf
			// headers.
			span := len(record) - limit
			offset := 0
			if span > 0 {
				offset = int((i * uint64(span)) / max(uint64(1), sampleCount-1))
			}
			record = record[offset : offset+limit]
		}
		if len(record) < 8 {
			continue
		}
		contents = append(contents, append([]byte(nil), record...))
		total += len(record)
	}
	if len(contents) == 0 {
		return nil, fmt.Errorf("%w: no usable samples", errV2BodiesDictionaryUnavailable)
	}
	history := make([]byte, 0, v2BodiesDictBytes)
	for i, sample := range contents {
		remainingSamples := len(contents) - i
		quota := (v2BodiesDictBytes - len(history) + remainingSamples - 1) / remainingSamples
		if quota > len(sample) {
			quota = len(sample)
		}
		startAt := 0
		if len(sample) > quota {
			startAt = i * (len(sample) - quota) / max(1, len(contents)-1)
		}
		history = append(history, sample[startAt:startAt+quota]...)
	}
	if len(history) < 8 {
		return nil, fmt.Errorf("%w: history is too small", errV2BodiesDictionaryUnavailable)
	}
	dictionary, err := buildV2BodiesDictionary(zstd.BuildDictOptions{
		ID:       v2DictionaryID(start),
		Contents: contents,
		History:  history,
		Offsets:  [3]int{1, 4, 8},
		Level:    level,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errV2BodiesDictionaryUnavailable, err)
	}
	if len(dictionary) > v2BodiesDictMaxBytes {
		return nil, fmt.Errorf("%w: dictionary exceeds %d bytes", errV2BodiesDictionaryUnavailable, v2BodiesDictMaxBytes)
	}
	return dictionary, nil
}

func buildV2BodiesDictionary(options zstd.BuildDictOptions) (dictionary []byte, err error) {
	// Dictionary construction is an offline heuristic inside an otherwise
	// crash-safe freezer pass. A malformed/degenerate training corpus must never
	// take down the node, including if the codec dependency rejects it by panic.
	defer func() {
		if recovered := recover(); recovered != nil {
			dictionary = nil
			err = fmt.Errorf("zstd dictionary builder panic: %v", recovered)
		}
	}()
	return zstd.BuildDict(options)
}

func v2DictionaryID(segmentStart uint64) uint32 {
	id := uint32(segmentStart) + 1
	if id == 0 {
		return 1
	}
	return id
}

func v2SegmentName(start, count uint64) string {
	return fmt.Sprintf("%020d-%020d.gtv2", start, start+count)
}

func v2ManifestName(start, count uint64) string {
	return fmt.Sprintf("%020d-%020d.json", start, start+count)
}

func publishV2Manifest(base string, manifest v2Manifest) error {
	_, err := publishV2ManifestWithRenamed(base, manifest)
	return err
}

func publishV2ManifestWithRenamed(base string, manifest v2Manifest) (renamed bool, resultErr error) {
	span := v2Work.begin(v2StageManifest)
	defer span.end()
	defer func() {
		if resultErr != nil {
			v2Work.add(v2ManifestFailures, 1)
		}
	}()
	if _, err := validateV2ManifestIdentity("", manifest); err != nil {
		return false, err
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return false, err
	}
	data = append(bytes.TrimSpace(data), '\n')
	dir := filepath.Join(base, "manifests")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return false, err
	}
	// Ensure newly created V2 subdirectories (v2/<table>, v2/manifests) and
	// the v2/ entry in ancientDir are durable before committing the manifest.
	if err := v2ReconcileSyncDir(base); err != nil {
		return false, fmt.Errorf("sync ancient V2 directory before manifest publish: %w", err)
	}
	if err := v2ReconcileSyncDir(filepath.Dir(base)); err != nil {
		return false, fmt.Errorf("sync ancient root directory before V2 manifest publish: %w", err)
	}
	return resetWithRenamed(filepath.Join(dir, v2ManifestName(manifest.Start, manifest.Count)), data)
}

// verifyV2SegmentFileIntegrity opens path using the exact reopening invariants
// of openV2Segment (magic, version, header/table/dictionary CRCs, dimensions,
// and frame limits), verifies exact manifest geometry (start, count,
// frameBlocks), and decodes EVERY frame via decodeV2Frame (compressed CRC32C,
// Zstd decompression with segment dictionary, exact uncompressed length match,
// and exact record-boundary framing) so no unreadable or corrupt segment can
// ever pass V1 reclamation or restart cleanup.
var (
	v2PersistentVerifyFrameCount       atomic.Uint64
	v2PersistentVerifyHeaderTableBytes atomic.Uint64
	v2PersistentVerifyAfterFrameHook   func(frameIdx int)
)

func verifyV2SegmentFileIntegrity(path, kind string, wantStart, wantCount uint64, wantFrameBlocks uint32) error {
	return verifyV2SegmentFileIntegrityChecked(path, kind, wantStart, wantCount, wantFrameBlocks, false)
}

func verifyV2SegmentFileIntegrityChecked(path, kind string, wantStart, wantCount uint64, wantFrameBlocks uint32, requireNonEmptyRecordZero bool) error {
	return verifyV2SegmentFileRangeIntegrity(context.Background(), path, kind, wantStart, wantCount, wantFrameBlocks, wantStart, wantStart+wantCount, requireNonEmptyRecordZero, false, nil)
}

// verifyV2ReaderRangeIntegrity performs strictly uncached frame reads (via
// reader.file.ReadAt, bypassing v2Store frame cache), CRC32C checks, Zstd
// decompression, and optional per-row inspection ONLY for frames intersecting
// [checkFrom, checkTo), reusing the already-authenticated structural metadata
// (frame table + dictionary) held by reader (R25-P2-6).
func verifyV2ReaderRangeIntegrity(
	ctx context.Context,
	reader *v2SegmentReader,
	store *v2Store,
	checkFrom, checkTo uint64,
	requireNonEmptyRecordZero bool,
	requireStateRootLen bool,
	inspectRow func(blockNum uint64, data []byte) error,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if reader == nil || reader.file == nil {
		return errClosed
	}
	wantStart := reader.start
	wantCount := reader.count
	wantFrameBlocks := reader.frameBlocks
	segEnd := wantStart + wantCount
	effFrom := checkFrom
	if effFrom < wantStart {
		effFrom = wantStart
	}
	effTo := checkTo
	if effTo > segEnd {
		effTo = segEnd
	}
	if effTo <= effFrom || len(reader.frames) == 0 {
		return nil
	}
	firstFrame := int((effFrom - wantStart) / uint64(wantFrameBlocks))
	lastFrame := int((effTo - 1 - wantStart) / uint64(wantFrameBlocks))
	if firstFrame < 0 {
		firstFrame = 0
	}
	if lastFrame >= len(reader.frames) {
		lastFrame = len(reader.frames) - 1
	}
	var (
		decoder      *zstd.Decoder
		closeDecoder bool
		dictEntry    *v2DictDecoder
		err          error
	)
	if len(reader.dictionary) != 0 {
		if store != nil {
			dictEntry, err = store.acquireDictDecoder(reader)
			if err != nil {
				return fmt.Errorf("acquire ancient V2 dict decoder for %s: %w", reader.path, err)
			}
			defer dictEntry.unref()
			decoder = dictEntry.decoder
		} else {
			decoder, err = newV2SegmentDictDecoder(reader)
			if err != nil {
				return fmt.Errorf("create ancient V2 decoder for %s: %w", reader.path, err)
			}
			closeDecoder = true
		}
	} else {
		if store != nil && store.decoder != nil {
			decoder = store.decoder
		} else {
			decoder, err = newV2Decoder()
			if err != nil {
				return fmt.Errorf("create ancient V2 decoder for %s: %w", reader.path, err)
			}
			closeDecoder = true
		}
	}
	if closeDecoder {
		defer decoder.Close()
	}
	var (
		buf        []byte
		decodedBuf []byte
		recordsBuf []v2RecordBounds
	)
	for i := firstFrame; i <= lastFrame; i++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		frame := reader.frames[i]
		if err := validateV2FrameLimits(reader.path, frame); err != nil {
			return err
		}
		need := int(frame.compressedLen)
		if cap(buf) < need {
			buf = make([]byte, need)
		} else {
			buf = buf[:need]
		}
		v2PersistentVerifyFrameCount.Add(1)
		var (
			decoded *v2DecodedFrame
			err     error
		)
		if inspectRow == nil {
			decoded, err = decodeV2FrameInto(reader, i, decoder, buf, decodedBuf, recordsBuf)
			if err == nil {
				decodedBuf = decoded.data
				recordsBuf = decoded.records
			}
		} else {
			decoded, err = decodeV2Frame(reader, i, decoder, buf)
		}
		if err != nil {
			return err
		}
		if uint32(len(decoded.records)) != frame.records {
			return fmt.Errorf("ancient V2 segment %s frame %d decoded %d records, want %d", reader.path, i, len(decoded.records), frame.records)
		}
		if requireNonEmptyRecordZero && i == 0 && (len(decoded.records) == 0 || decoded.records[0].end == decoded.records[0].start) {
			return fmt.Errorf("ancient V2 segment %s record 0 payload is empty", reader.path)
		}
		if requireStateRootLen || inspectRow != nil {
			frameStartBlock := wantStart + uint64(i)*uint64(wantFrameBlocks)
			for rIdx, rec := range decoded.records {
				blockNum := frameStartBlock + uint64(rIdx)
				if blockNum < effFrom || blockNum >= effTo {
					continue
				}
				rowBytes := decoded.data[rec.start:rec.end]
				if requireStateRootLen && len(rowBytes) != 0 && len(rowBytes) != 32 {
					return fmt.Errorf("ancient V2 segment %s state_roots[%d] has invalid length %d, want 0 or 32", reader.path, blockNum, len(rowBytes))
				}
				if inspectRow != nil {
					if err := inspectRow(blockNum, rowBytes); err != nil {
						return err
					}
				}
			}
		}
		if v2PersistentVerifyAfterFrameHook != nil {
			v2PersistentVerifyAfterFrameHook(i)
		}
	}
	return nil
}

// verifyV2SegmentStructure reauthenticates a V2 segment's on-disk header,
// frame table, dictionary checksums, and manifest geometry without decoding
// payload frames. Used when an active non-intersecting segment or non-requested
// sibling table changes mtime so corrupted descriptors cannot escape
// verification and break writable restart (R26-P2-4).
func verifyV2SegmentStructure(
	ctx context.Context,
	path, kind string,
	wantStart, wantCount uint64,
	wantFrameBlocks uint32,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	reader, err := openV2Segment(path, kind)
	if err != nil {
		return err
	}
	defer reader.Close()
	v2PersistentVerifyHeaderTableBytes.Add(uint64(v2HeaderSize) + uint64(len(reader.frames))*uint64(v2FrameEntrySize) + uint64(len(reader.dictionary)))
	if reader.start != wantStart || reader.count != wantCount || reader.frameBlocks != wantFrameBlocks {
		return fmt.Errorf("ancient V2 segment %s geometry (%d,%d,%d) does not match manifest (%d,%d,%d)",
			path, reader.start, reader.count, reader.frameBlocks, wantStart, wantCount, wantFrameBlocks)
	}
	return nil
}

// verifyV2SegmentFileRangeIntegrity verifies structural metadata and performs
// uncached frame decompression + CRC32C verification ONLY for frames
// intersecting [checkFrom, checkTo) clamped to [wantStart, wantStart+wantCount),
// checking ctx cancellation between frames (R24-P1-1, R24-P1-3, R24-P2-9,
// R25-P2-6).
func verifyV2SegmentFileRangeIntegrity(
	ctx context.Context,
	path, kind string,
	wantStart, wantCount uint64,
	wantFrameBlocks uint32,
	checkFrom, checkTo uint64,
	requireNonEmptyRecordZero bool,
	requireStateRootLen bool,
	inspectRow func(blockNum uint64, data []byte) error,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	reader, err := openV2Segment(path, kind)
	if err != nil {
		return err
	}
	defer reader.Close()
	v2PersistentVerifyHeaderTableBytes.Add(uint64(v2HeaderSize) + uint64(len(reader.frames))*uint64(v2FrameEntrySize) + uint64(len(reader.dictionary)))
	if reader.start != wantStart || reader.count != wantCount || reader.frameBlocks != wantFrameBlocks {
		return fmt.Errorf("ancient V2 segment %s geometry (%d,%d,%d) does not match manifest (%d,%d,%d)",
			path, reader.start, reader.count, reader.frameBlocks, wantStart, wantCount, wantFrameBlocks)
	}
	return verifyV2ReaderRangeIntegrity(ctx, reader, nil, checkFrom, checkTo, requireNonEmptyRecordZero, requireStateRootLen, inspectRow)
}

func (s *v2Store) evictSegmentCache(removed map[*v2SegmentReader]struct{}) {
	if s == nil || len(removed) == 0 {
		return
	}
	s.cacheMu.Lock()
	s.cacheEvictGen++
	for el := s.cacheList.Front(); el != nil; {
		next := el.Next()
		val := el.Value.(v2CacheValue)
		if _, ok := removed[val.key.segment]; ok {
			delete(s.cacheItems, val.key)
			s.cacheList.Remove(el)
			if s.cacheBytes >= val.size {
				s.cacheBytes -= val.size
			} else {
				s.cacheBytes = 0
			}
		}
		el = next
	}
	s.cacheMu.Unlock()
	s.evictDictDecoders(removed)
}

// expiredV2BoundaryLocked computes the largest complete-segment boundary
// <= targetTail currently held by s.segments. The caller must exclude concurrent
// mutations to s.
func (s *v2Store) expiredV2BoundaryLocked(targetTail uint64) (newTail uint64, count int) {
	if s == nil || targetTail <= s.tail {
		return s.tail, 0
	}
	var sample []*v2SegmentReader
	for _, segs := range s.segments {
		sample = segs
		break
	}
	if len(sample) == 0 {
		return s.tail, 0
	}
	newTail = s.tail
	for _, seg := range sample {
		if seg.count > math.MaxUint64-seg.start {
			break
		}
		end := seg.start + seg.count
		if end > targetTail {
			break
		}
		newTail = end
		count++
	}
	return newTail, count
}

// dropExpiredSegmentsLocked removes the leading segments whose end <= newTail
// from s, updates s.tail and rebuilds the Zstd decoder if needed, and returns
// the detached readers to close plus the expired manifest ranges to unlink.
func (s *v2Store) dropExpiredSegmentsLocked(newTail uint64) ([]*v2SegmentReader, []v2ExpiredRange, error) {
	if s == nil || newTail <= s.tail {
		return nil, nil, nil
	}
	nextSegments := make(map[string][]*v2SegmentReader, len(s.segments))
	var removedReaders []*v2SegmentReader
	removedSet := make(map[*v2SegmentReader]struct{})
	var ranges []v2ExpiredRange
	recordedRanges := false

	for kind, segs := range s.segments {
		drop := 0
		var droppedBytes uint64
		for drop < len(segs) && segs[drop].start+segs[drop].count <= newTail {
			seg := segs[drop]
			droppedBytes += seg.size
			removedReaders = append(removedReaders, seg)
			removedSet[seg] = struct{}{}
			if !recordedRanges {
				ranges = append(ranges, v2ExpiredRange{start: seg.start, count: seg.count})
			}
			drop++
		}
		recordedRanges = true
		if drop < len(segs) {
			nextSegments[kind] = append([]*v2SegmentReader(nil), segs[drop:]...)
			if s.kindBytes != nil {
				if s.kindBytes[kind] >= droppedBytes {
					s.kindBytes[kind] -= droppedBytes
				} else {
					s.kindBytes[kind] = 0
				}
			}
		} else if s.kindBytes != nil {
			delete(s.kindBytes, kind)
		}
	}
	s.segments = nextSegments
	s.tail = newTail
	if s.coverage < newTail {
		s.coverage = newTail
	}
	for _, seg := range removedReaders {
		seg.expired.Store(true)
	}
	s.unregisterDictionariesLocked(removedReaders)
	s.evictSegmentCache(removedSet)
	return removedReaders, ranges, nil
}

var durableV2CoverageScanCount atomic.Uint64

// DurableV2CoverageScanCount returns the cumulative number of on-disk V2
// manifest directory enumerations across both durableV2StateOnDisk and
// maxV2ManifestCoverageOnDisk (used by tests to assert O(1) fast paths and
// absence of redundant manifest scans).
func DurableV2CoverageScanCount() uint64 {
	return durableV2CoverageScanCount.Load()
}

// durableV2CoverageOnDisk inspects durable V2 metadata (v2/tail.json and
// v2/manifests/*.json) to determine the highest published V2 block coverage on
// disk. TruncateHead checks this alongside live V2Coverage so a migration that
// durably published a V2 manifest before failing a subsequent step (such as
// tx-index publication) can never leave V1 truncated below durable V2 coverage.
func durableV2CoverageOnDisk(ancientDir string) (uint64, error) {
	_, cov, err := durableV2StateOnDisk(ancientDir)
	return cov, err
}

func durableV2StateOnDisk(ancientDir string) (tail uint64, maxCoverage uint64, err error) {
	durableV2CoverageScanCount.Add(1)
	base := filepath.Join(ancientDir, "v2")
	tailState, hasTail, err := readV2TailState(base)
	if err != nil {
		return 0, 0, err
	}
	if hasTail {
		tail = tailState.Tail
		maxCoverage = tailState.Head
	}
	manifestDir := filepath.Join(base, "manifests")
	entries, err := os.ReadDir(manifestDir)
	if errors.Is(err, os.ErrNotExist) {
		return tail, maxCoverage, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("read ancient V2 manifests: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(manifestDir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, 0, fmt.Errorf("read ancient V2 manifest %s: %w", entry.Name(), err)
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return 0, 0, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		end, err := validateV2ManifestIdentity(entry.Name(), manifest)
		if err != nil {
			return 0, 0, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if end > maxCoverage {
			maxCoverage = end
		}
	}
	return tail, maxCoverage, nil
}

// maxV2ManifestCoverageOnDisk inspects only v2/manifests/*.json (excluding
// v2/tail.json) so pending tail-advance retries can verify that no unpublished
// or un-installed segment manifest exists above installed coverage.
func maxV2ManifestCoverageOnDisk(ancientDir string) (uint64, error) {
	durableV2CoverageScanCount.Add(1)
	manifestDir := filepath.Join(ancientDir, "v2", "manifests")
	entries, err := os.ReadDir(manifestDir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read ancient V2 manifests: %w", err)
	}
	var maxCoverage uint64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(manifestDir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("read ancient V2 manifest %s: %w", entry.Name(), err)
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return 0, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		end, err := validateV2ManifestIdentity(entry.Name(), manifest)
		if err != nil {
			return 0, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if end > maxCoverage {
			maxCoverage = end
		}
	}
	return maxCoverage, nil
}

// verifyRewrittenTxInfoReplacement validates regular-file identity, non-aliasing
// against any distinct legacy file oldName (rejecting hardlinks/symlinks to the
// superseded copy), and full compressed-payload integrity of newName BEFORE
// live store replacement, pending-state clearance, or legacy unlink (R24-P2-1).
func verifyRewrittenTxInfoReplacement(base string, start, count uint64, frameBlocks uint32, oldName, newName string) (os.FileInfo, error) {
	txDir := filepath.Join(base, "tx_infos")
	newPath := filepath.Join(txDir, newName)
	newInfo, exists, err := lstatRegularFile(newPath)
	if err != nil {
		return nil, fmt.Errorf("verify replacement ancient V2 tx_infos segment %s: %w", newPath, err)
	}
	if !exists {
		return nil, fmt.Errorf("replacement ancient V2 tx_infos segment %s missing: %w", newPath, os.ErrNotExist)
	}
	if oldName != "" && oldName != newName {
		oldPath := filepath.Join(txDir, oldName)
		oldInfo, stErr := os.Lstat(oldPath)
		if stErr == nil {
			if os.SameFile(newInfo, oldInfo) {
				return nil, fmt.Errorf("replacement ancient V2 tx_infos segment %s aliases legacy file %s", newPath, oldPath)
			}
		} else if !errors.Is(stErr, os.ErrNotExist) {
			return nil, fmt.Errorf("stat superseded ancient V2 tx_infos segment %s: %w", oldPath, stErr)
		}
	}
	if err := verifyV2SegmentFileIntegrity(newPath, "tx_infos", start, count, frameBlocks); err != nil {
		return nil, fmt.Errorf("verify replacement ancient V2 tx_infos segment %s: %w", newPath, err)
	}
	return newInfo, nil
}

// verifyV2PublishedManifestAndPayloads re-verifies persisted durable tail
// selection (v2/tail.json), manifest presence, regular-file identity, geometry,
// and exact table filenames (and optionally full compressed-payload integrity
// across every table) after external prerequisites such as
// BeforeTransactionIndexPublish before exposing live installation or head
// advancement (R24-P1-5, R25-P1-7).
func verifyV2PublishedManifestAndPayloads(base string, manifest v2Manifest, expectedTail, expectedCovBefore uint64, verifyPayloads bool) error {
	tailState, hasTail, err := readV2TailState(base)
	if err != nil {
		return fmt.Errorf("verify published ancient V2 tail state: %w", err)
	}
	if expectedTail > 0 && !hasTail {
		return fmt.Errorf("verify published ancient V2 tail state: missing persisted tail record for installed tail %d", expectedTail)
	}
	if hasTail && (tailState.Tail != expectedTail || tailState.Head > expectedCovBefore) {
		return fmt.Errorf("verify published ancient V2 tail state: %w persisted tail [%d,%d) conflicts with live [%d,%d) for segment [%d,%d)",
			ErrUnresolvedV2Publication, tailState.Tail, tailState.Head, expectedTail, expectedCovBefore, manifest.Start, manifest.Start+manifest.Count)
	}
	manifestName := v2ManifestName(manifest.Start, manifest.Count)
	manifestPath := filepath.Join(base, "manifests", manifestName)
	if err := rejectNonRegularPath(manifestPath); err != nil {
		return fmt.Errorf("verify published ancient V2 manifest %s: %w", manifestPath, err)
	}
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return fmt.Errorf("verify published ancient V2 manifest %s: %w", manifestPath, err)
	}
	var disk v2Manifest
	if err := json.Unmarshal(data, &disk); err != nil {
		return fmt.Errorf("verify published ancient V2 manifest %s: %w", manifestPath, err)
	}
	if _, err := validateV2ManifestIdentity(manifestName, disk); err != nil {
		return fmt.Errorf("verify published ancient V2 manifest %s: %w", manifestPath, err)
	}
	if disk.Start != manifest.Start || disk.Count != manifest.Count || disk.FrameBlocks != manifest.FrameBlocks {
		return fmt.Errorf("verify published ancient V2 manifest %s: geometry (%d,%d,%d) != expected (%d,%d,%d)",
			manifestPath, disk.Start, disk.Count, disk.FrameBlocks, manifest.Start, manifest.Count, manifest.FrameBlocks)
	}
	if len(disk.Tables) != len(manifest.Tables) {
		return fmt.Errorf("verify published ancient V2 manifest %s: table count %d != expected %d", manifestPath, len(disk.Tables), len(manifest.Tables))
	}
	for kind, wantFile := range manifest.Tables {
		gotFile, ok := disk.Tables[kind]
		if !ok || gotFile != wantFile {
			return fmt.Errorf("verify published ancient V2 manifest %s: table %s file %q != expected %q", manifestPath, kind, gotFile, wantFile)
		}
		if verifyPayloads {
			segPath := filepath.Join(base, kind, wantFile)
			if err := verifyV2SegmentFileIntegrity(segPath, kind, manifest.Start, manifest.Count, manifest.FrameBlocks); err != nil {
				return fmt.Errorf("verify published ancient V2 %s segment [%d,%d): %w", kind, manifest.Start, manifest.Start+manifest.Count, err)
			}
		}
	}
	return nil
}

// verifyAndRemoveSupersededTxInfoFile verifies regular-file identity (no
// symlink or hardlink aliasing to oldName), full compressed-payload integrity
// of the replacement newName, and directory durability barriers BEFORE
// unlinking the superseded legacy tx_infos file oldName (R23-P1-1).
func verifyAndRemoveSupersededTxInfoFile(base string, start, count uint64, frameBlocks uint32, oldName, newName string) (bool, error) {
	if oldName == "" || oldName == newName {
		return false, nil
	}
	expectedLegacy := v2SegmentName(start, count)
	if oldName != expectedLegacy {
		return false, fmt.Errorf("refuse to unlink non-legacy tx_infos file %q (want %q)", oldName, expectedLegacy)
	}
	txDir := filepath.Join(base, "tx_infos")
	oldPath := filepath.Join(txDir, oldName)
	if _, err := os.Lstat(oldPath); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("stat superseded ancient V2 tx_infos segment %s: %w", oldPath, err)
	}
	if _, err := verifyRewrittenTxInfoReplacement(base, start, count, frameBlocks, oldName, newName); err != nil {
		return false, err
	}
	if err := syncRewrittenTxInfoDirs(base); err != nil {
		return false, err
	}
	if err := os.Remove(oldPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("remove superseded ancient V2 tx_infos segment %s: %w", oldPath, err)
	}
	return true, nil
}

// cleanupSupersededTxInfoFiles removes any unreferenced legacy tx_infos
// segment file left behind by a crash between manifest replacement and legacy
// unlink ONLY after verifying regular-file identity, non-aliasing, and full
// compressed-payload integrity of the active replacement segment (R23-P1-1).
func cleanupSupersededTxInfoFiles(base string, store *v2Store) (int, error) {
	if store == nil {
		return 0, nil
	}
	segs := store.segments["tx_infos"]
	if len(segs) == 0 {
		return 0, nil
	}
	txDir := filepath.Join(base, "tx_infos")
	removed := 0
	for _, seg := range segs {
		activeName := filepath.Base(seg.path)
		legacyName := v2SegmentName(seg.start, seg.count)
		if activeName == legacyName {
			continue
		}
		ok, err := verifyAndRemoveSupersededTxInfoFile(base, seg.start, seg.count, seg.frameBlocks, legacyName, activeName)
		if err != nil {
			return removed, err
		}
		if ok {
			removed++
		}
	}
	if removed > 0 {
		if err := v2ReconcileSyncDir(txDir); err != nil {
			return removed, fmt.Errorf("sync ancient V2 tx_infos directory after superseded cleanup: %w", err)
		}
	}
	return removed, nil
}

// AcquireV2ExpiryLeaseOnDisk acquires an expiry-transaction publication fence
// on the live writable *Freezer owning ancientDir so concurrent rewrites or
// migrations cannot publish between eligibility verification and raw expiry
// (R23-P2-3).
func AcquireV2ExpiryLeaseOnDisk(ancientDir string) (func(), error) {
	if err := CheckAncientDatadirWritableLock(ancientDir); err != nil {
		return nil, err
	}
	live := lookupOpenWritableFreezer(ancientDir)
	if live == nil {
		return nil, fmt.Errorf("ancient datadir %q has no active writable freezer instance: %w", filepath.Clean(ancientDir), errReadOnly)
	}
	return live.AcquireV2ExpiryLease()
}

// CanTruncateTailOnDisk verifies exclusive writer FLOCK on ancientDir,
// resolves the registered live writable *Freezer instance, and runs its
// non-mutating CanTruncateTail(targetTail) eligibility check. Callers wrapping
// *Freezer behind adapters that expose AncientDatadir (such as cmd/gtron) can
// call this under an acquired expiry lease without widening the adapter (R25-P2-4).
func CanTruncateTailOnDisk(ancientDir string, targetTail uint64) error {
	if err := CheckAncientDatadirWritableLock(ancientDir); err != nil {
		return err
	}
	live := lookupOpenWritableFreezer(ancientDir)
	if live == nil {
		return fmt.Errorf("ancient datadir %q has no active writable freezer instance: %w", filepath.Clean(ancientDir), errReadOnly)
	}
	return live.CanTruncateTail(targetTail)
}

// VerifyPersistentRangeOnDisk verifies uncached persistent readability for
// every retained block in [from, to) across tables on ancientDir. Returns
// (true, nil) ONLY when the entire requested retained range [from, to) was
// persistently verified without cache; returns (false, nil) when no registered
// writable *Freezer is available and a V1 suffix (to > V2 coverage) cannot be
// verified on disk (R24-P1-2).
func VerifyPersistentRangeOnDisk(ancientDir string, from, to uint64, tables ...string) (bool, error) {
	return VerifyPersistentRangeOnDiskContext(context.Background(), ancientDir, from, to, tables...)
}

// VerifyPersistentRangeOnDiskContext is the cancellable form of
// VerifyPersistentRangeOnDisk.
func VerifyPersistentRangeOnDiskContext(ctx context.Context, ancientDir string, from, to uint64, tables ...string) (bool, error) {
	return verifyPersistentRangeOnDiskContext(ctx, ancientDir, from, to, tables, nil)
}

// VerifyPersistentStateRootsOnDiskContext verifies uncached persistent
// readability for state_roots in [from, to) on ancientDir and invokes inspect
// for every verified row with its uncached on-disk bytes (R25-P1-8).
func VerifyPersistentStateRootsOnDiskContext(ctx context.Context, ancientDir string, from, to uint64, inspect func(blockNum uint64, ancientRoot []byte) error) (bool, error) {
	return verifyPersistentRangeOnDiskContext(ctx, ancientDir, from, to, []string{"state_roots"}, inspect)
}

func loadV2ManifestIndexOnDisk(ctx context.Context, ancientDir string) (tail uint64, cov uint64, manifests []v2Manifest, present bool, err error) {
	base := filepath.Join(ancientDir, "v2")
	if _, statErr := os.Stat(base); errors.Is(statErr, os.ErrNotExist) {
		return 0, 0, nil, false, nil
	} else if statErr != nil {
		return 0, 0, nil, false, statErr
	}
	tailState, hasTail, err := readV2TailState(base)
	if err != nil {
		return 0, 0, nil, false, err
	}
	if hasTail {
		tail = tailState.Tail
		cov = tailState.Tail
	}
	manifestDir := filepath.Join(base, "manifests")
	durableV2CoverageScanCount.Add(1)
	entries, err := os.ReadDir(manifestDir)
	if errors.Is(err, os.ErrNotExist) {
		if hasTail && cov < tailState.Head {
			return 0, 0, nil, false, fmt.Errorf("ancient V2 manifests missing: tail %d head %d", tailState.Tail, tailState.Head)
		}
		return tail, cov, nil, hasTail, nil
	}
	if err != nil {
		return 0, 0, nil, false, err
	}
	for _, entry := range entries {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, 0, nil, false, err
			}
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		manifestPath := filepath.Join(manifestDir, entry.Name())
		if err := rejectNonRegularPath(manifestPath); err != nil {
			return 0, 0, nil, false, fmt.Errorf("ancient V2 manifest %s: %w", manifestPath, err)
		}
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			return 0, 0, nil, false, err
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return 0, 0, nil, false, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		end, err := validateV2ManifestIdentity(entry.Name(), manifest)
		if err != nil {
			return 0, 0, nil, false, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if hasTail && end <= tailState.Tail {
			continue
		}
		manifests = append(manifests, manifest)
	}
	sort.Slice(manifests, func(i, j int) bool { return manifests[i].Start < manifests[j].Start })
	expected := tail
	var tableSet map[string]struct{}
	for _, m := range manifests {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, 0, nil, false, err
			}
		}
		if m.Start != expected {
			return 0, 0, nil, false, fmt.Errorf("ancient V2 manifest gap: start %d, want %d", m.Start, expected)
		}
		if tableSet == nil {
			tableSet = make(map[string]struct{}, len(m.Tables))
			for k := range m.Tables {
				tableSet[k] = struct{}{}
			}
		} else {
			if len(m.Tables) != len(tableSet) {
				return 0, 0, nil, false, fmt.Errorf("ancient V2 manifest at %d changes table set", m.Start)
			}
			for k := range tableSet {
				if _, ok := m.Tables[k]; !ok {
					return 0, 0, nil, false, fmt.Errorf("ancient V2 manifest at %d misses table %s", m.Start, k)
				}
			}
		}
		// Verify every referenced segment file in every active manifest exists
		// as a regular file so restart-selectability is established without
		// opening unrelated frame tables (R25-P1-2, R25-P2-6).
		for kind, name := range m.Tables {
			segPath := filepath.Join(base, kind, name)
			st, exists, stErr := lstatRegularFile(segPath)
			if stErr != nil {
				return 0, 0, nil, false, fmt.Errorf("ancient V2 segment %s: %w", segPath, stErr)
			}
			if !exists {
				return 0, 0, nil, false, fmt.Errorf("ancient V2 segment %s missing: %w", segPath, os.ErrNotExist)
			}
			if st.Size() < v2HeaderSize {
				return 0, 0, nil, false, fmt.Errorf("ancient V2 segment %s truncated: size %d", segPath, st.Size())
			}
		}
		expected = m.Start + m.Count
	}
	cov = expected
	if hasTail && cov < tailState.Head {
		return 0, 0, nil, false, fmt.Errorf("ancient V2 manifests incomplete: coverage %d < persisted head %d", cov, tailState.Head)
	}
	return tail, cov, manifests, hasTail || len(manifests) > 0, nil
}

func verifyPersistentRangeOnDiskContext(ctx context.Context, ancientDir string, from, to uint64, tables []string, inspectStateRoot func(blockNum uint64, ancientRoot []byte) error) (bool, error) {
	if to <= from || len(tables) == 0 {
		return true, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if live := lookupOpenWritableFreezer(ancientDir); live != nil && !live.closed.Load() {
		if err := live.verifyPersistentRangeContext(ctx, from, to, tables, inspectStateRoot); err != nil {
			return false, err
		}
		return true, nil
	}
	// Directory-only fallback without a live registered *Freezer: validate
	// manifest continuity and active table presence without opening unrelated
	// segment frame tables, then verify ONLY intersecting frames of requested
	// tables (R25-P1-2, R25-P2-6).
	v2Tail, v2Cov, manifests, present, err := loadV2ManifestIndexOnDisk(ctx, ancientDir)
	if err != nil {
		return false, fmt.Errorf("open ancient V2 manifests for persistent verification: %w", err)
	}
	if !present || v2Cov == 0 {
		// No V2 coverage and no live writable *Freezer to verify V1 descriptors.
		return false, nil
	}
	base := filepath.Join(ancientDir, "v2")
	effFrom := from
	if effFrom < v2Tail {
		effFrom = v2Tail
	}
	effTo := to
	if effTo > v2Cov {
		effTo = v2Cov
	}
	if effTo > effFrom {
		idx := sort.Search(len(manifests), func(i int) bool {
			m := manifests[i]
			if m.Count > math.MaxUint64-m.Start {
				return true
			}
			return m.Start+m.Count > effFrom
		})
		for _, kind := range tables {
			covered := effFrom
			for i := idx; i < len(manifests); i++ {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return false, err
					}
				}
				m := manifests[i]
				if m.Start >= effTo {
					break
				}
				if m.Start > covered {
					return false, fmt.Errorf("ancient V2 table %s missing segment covering [%d,%d)", kind, covered, m.Start)
				}
				name, ok := m.Tables[kind]
				if !ok || name == "" {
					return false, fmt.Errorf("ancient V2 manifest [%d,%d) missing table %s", m.Start, m.Start+m.Count, kind)
				}
				segPath := filepath.Join(base, kind, name)
				reqNonEmptyZero := kind == "bodies" && from == 0 && m.Start == 0
				reqStateRoot := kind == "state_roots"
				var rowInspector func(blockNum uint64, data []byte) error
				if reqStateRoot {
					rowInspector = inspectStateRoot
				}
				if err := verifyV2SegmentFileRangeIntegrity(ctx, segPath, kind, m.Start, m.Count, m.FrameBlocks, effFrom, effTo, reqNonEmptyZero, reqStateRoot, rowInspector); err != nil {
					return false, err
				}
				if m.Start+m.Count > covered {
					covered = m.Start + m.Count
				}
			}
			if covered < effTo {
				return false, fmt.Errorf("ancient V2 table %s coverage %d falls short of verification target %d", kind, covered, effTo)
			}
		}
	}
	if v2Cov < to {
		// V2 portion verified clean, but V1 suffix [max(from, v2Cov), to)
		// cannot be verified uncached without an open writable *Freezer.
		return false, nil
	}
	return true, nil
}

// CheckAncientDatadirWritableLock verifies that ancientDir holds a live
// exclusive writer FLOCK (acquired by writable NewFreezer), rejecting unopened,
// closed, or read-only (shared-locked) directories non-destructively.
func CheckAncientDatadirWritableLock(ancientDir string) error {
	cleanDir := filepath.Clean(ancientDir)
	flockPath := filepath.Join(cleanDir, "FLOCK")
	st, err := os.Stat(flockPath)
	if err != nil {
		return fmt.Errorf("ancient datadir %q lacks active writer lock: %w", cleanDir, err)
	}
	if st.IsDir() {
		return fmt.Errorf("ancient datadir %q FLOCK is a directory", cleanDir)
	}
	probe := flock.New(flockPath)
	defer probe.Close()
	locked, err := probe.TryRLock()
	if err != nil {
		return fmt.Errorf("probe ancient datadir %q writer lock: %w", cleanDir, err)
	}
	if locked {
		_ = probe.Unlock()
		return fmt.Errorf("ancient datadir %q is not exclusively locked for writing: %w", cleanDir, errReadOnly)
	}
	return nil
}

// DurableV2CoverageOnDisk inspects durable V2 metadata on disk without mutating
// any freezer state. Callers wrapping *Freezer behind adapters that do not
// forward CanExpireV2Tail can use this read-only check before mutating hot KV.
func DurableV2CoverageOnDisk(ancientDir string) (uint64, error) {
	return durableV2CoverageOnDisk(ancientDir)
}

// DurableV2StateOnDisk inspects durable V2 tail and coverage on disk without
// mutating any freezer state.
func DurableV2StateOnDisk(ancientDir string) (tail, coverage uint64, err error) {
	return durableV2StateOnDisk(ancientDir)
}

// CheckRetainedV2ExpiryOnDisk performs a single-scan, non-mutating eligibility
// check for retained V2 tail expiry (or V1 tail truncation) behind
// directory-capable adapters: verifies exclusive writer FLOCK, resolves the
// authoritative live writable *Freezer for ancientDir, validates canonical
// manifest identity and exact live installed segment-filename parity (zero
// legacy-filename heuristics), required v2/tail.json, and tail bounds.
// Reports diskTailAhead=true when disk tail exceeds installedTail and is
// satisfied by candidateTail (an exact retained-tail retry).
func CheckRetainedV2ExpiryOnDisk(ancientDir string, installedCov, installedTail, candidateTail uint64) (diskTailAhead bool, err error) {
	if err := CheckAncientDatadirWritableLock(ancientDir); err != nil {
		return false, err
	}
	live := lookupOpenWritableFreezer(ancientDir)
	if live == nil {
		return false, fmt.Errorf("ancient datadir %q has no active writable freezer instance: %w", filepath.Clean(ancientDir), errReadOnly)
	}
	if live.closed.Load() {
		return false, errClosed
	}
	if recErr := live.checkRecoveryErr(); recErr != nil {
		return false, recErr
	}
	if live.readonly {
		return false, errReadOnly
	}
	durableV2CoverageScanCount.Add(1)
	base := filepath.Join(ancientDir, "v2")
	tailState, hasTail, err := readV2TailState(base)
	if err != nil {
		return false, err
	}
	if installedTail > 0 && !hasTail {
		return false, fmt.Errorf("ancient V2: missing persisted tail state for installed tail %d: %w", installedTail, ErrUnresolvedV2Publication)
	}
	var diskTail, diskCov uint64
	if hasTail {
		diskTail = tailState.Tail
		diskCov = tailState.Head
	}
	manifestDir := filepath.Join(base, "manifests")
	entries, err := os.ReadDir(manifestDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("read ancient V2 manifests: %w", err)
	}
	var activeManifests []v2Manifest
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(manifestDir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("read ancient V2 manifest %s: %w", entry.Name(), err)
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return false, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		end, err := validateV2ManifestIdentity(entry.Name(), manifest)
		if err != nil {
			return false, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if end > installedTail {
			activeManifests = append(activeManifests, manifest)
		}
		if end > diskCov {
			diskCov = end
		}
	}
	if diskCov > installedCov {
		return false, fmt.Errorf("cannot expire V2 tail while %w exists through %d (installed %d)", ErrUnresolvedV2Publication, diskCov, installedCov)
	}
	if diskCov < installedCov {
		return false, fmt.Errorf("cannot expire V2 tail while persisted V2 coverage %d is below installed %d: %w", diskCov, installedCov, ErrUnresolvedV2Publication)
	}
	if err := live.verifyLiveManifestStateAgainstDisk(activeManifests, installedTail, installedCov, v2DirectRetryContext{}); err != nil {
		return false, err
	}
	if diskTail > installedTail {
		if installedCov == 0 || candidateTail < diskTail {
			return false, fmt.Errorf("cannot expire V2 tail to %d below %w tail %d", candidateTail, ErrUnresolvedV2Publication, diskTail)
		}
		return true, nil
	}
	return false, nil
}

// CheckDirectV2ExpiryOnDisk verifies on-disk V2 manifests and tail state do not
// hold a conflicting unresolved publication ahead of installedCov/installedTail
// for direct expiry [from, to). An exact pending tail-only advance
// {Tail: to, Head: to} with no manifests exceeding installedCov is permitted
// for retry.
func CheckDirectV2ExpiryOnDisk(ancientDir string, installedCov, installedTail, from, to uint64) error {
	_, err := CheckDirectV2ExpiryOnDiskState(ancientDir, installedCov, installedTail, from, to)
	return err
}

// CheckDirectV2ExpiryOnDiskState performs a single-scan, non-mutating direct
// expiry validation: verifies exclusive writer FLOCK, resolves the
// authoritative live writable *Freezer for ancientDir, validates canonical
// manifest identity and exact live installed segment-filename parity, complete
// installed coverage on disk, and tail state compatibility. Reports whether
// disk holds a matching ahead-of-live tail retry.
func CheckDirectV2ExpiryOnDiskState(ancientDir string, installedCov, installedTail, from, to uint64) (matchingRetryAhead bool, err error) {
	if err := CheckAncientDatadirWritableLock(ancientDir); err != nil {
		return false, err
	}
	live := lookupOpenWritableFreezer(ancientDir)
	if live == nil {
		return false, fmt.Errorf("ancient datadir %q has no active writable freezer instance: %w", filepath.Clean(ancientDir), errReadOnly)
	}
	if live.closed.Load() {
		return false, errClosed
	}
	if recErr := live.checkRecoveryErr(); recErr != nil {
		return false, recErr
	}
	if live.readonly {
		return false, errReadOnly
	}
	durableV2CoverageScanCount.Add(1)
	base := filepath.Join(ancientDir, "v2")
	manifestDir := filepath.Join(base, "manifests")
	entries, err := os.ReadDir(manifestDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("read ancient V2 manifests: %w", err)
	}
	var maxManifestCov uint64
	var activeManifests []v2Manifest
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(manifestDir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("read ancient V2 manifest %s: %w", entry.Name(), err)
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return false, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		end, err := validateV2ManifestIdentity(entry.Name(), manifest)
		if err != nil {
			return false, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if end > installedTail {
			activeManifests = append(activeManifests, manifest)
		}
		if end > maxManifestCov {
			maxManifestCov = end
		}
	}
	if maxManifestCov > installedCov {
		return false, fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w exists through %d (installed %d)", from, to, ErrUnresolvedV2Publication, maxManifestCov, installedCov)
	}
	tailState, hasTail, err := readV2TailState(base)
	if err != nil {
		return false, err
	}
	if installedTail > 0 && !hasTail {
		return false, fmt.Errorf("ancient V2: missing persisted tail state for installed tail %d: %w", installedTail, ErrUnresolvedV2Publication)
	}
	if err := live.verifyLiveManifestStateAgainstDisk(activeManifests, installedTail, installedCov, v2DirectRetryContext{
		allowExactDirectRetry: true,
		retryFrom:             from,
		retryTo:               to,
		hasDiskTail:           hasTail,
		diskTail:              tailState.Tail,
		diskHead:              tailState.Head,
	}); err != nil {
		return false, err
	}
	diskCov := maxManifestCov
	if hasTail && tailState.Head > diskCov {
		diskCov = tailState.Head
	}
	if diskCov < installedCov {
		return false, fmt.Errorf("ancient V2: persisted V2 coverage %d is below installed %d: %w", diskCov, installedCov, ErrUnresolvedV2Publication)
	}
	if hasTail {
		exactRetry := from == installedCov && tailState.Tail == to && tailState.Head == to
		matchingRetainedPrefix := from == installedCov && tailState.Head <= installedCov && tailState.Tail <= from
		if !exactRetry {
			if tailState.Head > installedCov || tailState.Tail > installedCov {
				return false, fmt.Errorf("ancient V2: %w tail state [%d,%d) conflicts with direct expiry [%d,%d)", ErrUnresolvedV2Publication, tailState.Tail, tailState.Head, from, to)
			}
			if tailState.Tail > installedTail && !matchingRetainedPrefix {
				return false, fmt.Errorf("ancient V2: cannot advance expired range [%d,%d) while %w tail %d exceeds installed tail %d", from, to, ErrUnresolvedV2Publication, tailState.Tail, installedTail)
			}
		}
		if tailState.Tail > installedTail || tailState.Head > installedCov {
			matchingRetryAhead = true
		}
	}
	return matchingRetryAhead, nil
}

// durableV2ManifestSegmentPaths returns the cleaned paths of all segment files
// referenced by committed V2 manifests under base/manifests.
func durableV2ManifestSegmentPaths(base string) (map[string]struct{}, error) {
	durableV2CoverageScanCount.Add(1)
	manifestDir := filepath.Join(base, "manifests")
	entries, err := os.ReadDir(manifestDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read ancient V2 manifests: %w", err)
	}
	referenced := make(map[string]struct{}, len(entries)*3)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(manifestDir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read ancient V2 manifest %s: %w", entry.Name(), err)
		}
		var manifest v2Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return nil, fmt.Errorf("decode ancient V2 manifest %s: %w", entry.Name(), err)
		}
		if _, err := validateV2ManifestIdentity(entry.Name(), manifest); err != nil {
			return nil, fmt.Errorf("invalid ancient V2 manifest %s: %w", entry.Name(), err)
		}
		for kind, name := range manifest.Tables {
			referenced[filepath.Clean(filepath.Join(base, kind, name))] = struct{}{}
		}
	}
	return referenced, nil
}

type v2ExpiredRange struct {
	start uint64
	count uint64
}

// cleanupExpiredV2Files unlinks every manifest (and its referenced table files)
// whose range ends at or below tail. Safe to re-run after an interrupted unlink.
func cleanupExpiredV2Files(base string, tail uint64) (int, error) {
	return cleanupExpiredV2FilesWithPendingForTables(base, tail, nil, nil)
}

func cleanupExpiredV2FilesWithPending(base string, tail uint64, pendingDirs map[string]struct{}) (int, error) {
	return cleanupExpiredV2FilesWithPendingForTables(base, tail, pendingDirs, nil)
}

func cleanupExpiredV2FilesWithPendingForTables(base string, tail uint64, pendingDirs map[string]struct{}, allowedTables map[string]struct{}) (int, error) {
	if tail == 0 && len(pendingDirs) == 0 {
		return 0, nil
	}
	manifestDir := filepath.Clean(filepath.Join(base, "manifests"))
	var expiredManifestPaths []string
	touchedSegDirs := make(map[string]struct{}, len(pendingDirs)+4)
	pendingManifestDir := false
	for dir := range pendingDirs {
		clean := filepath.Clean(dir)
		if clean == manifestDir {
			pendingManifestDir = true
		} else {
			touchedSegDirs[clean] = struct{}{}
		}
	}
	recordSegDir := func(dir string) {
		clean := filepath.Clean(dir)
		touchedSegDirs[clean] = struct{}{}
		if pendingDirs != nil {
			pendingDirs[clean] = struct{}{}
		}
	}
	recordManifestDir := func() {
		pendingManifestDir = true
		if pendingDirs != nil {
			pendingDirs[manifestDir] = struct{}{}
		}
	}

	// Phase 0: read and validate EVERY manifest's canonical filename, range
	// arithmetic, table ownership, and range-derived segment filenames BEFORE
	// unlinking any expired segment or manifest, and ensure no unlink candidate
	// overlaps any retained manifest's referenced files.
	type expiredManifestRecord struct {
		path     string
		manifest v2Manifest
	}
	var toExpire []expiredManifestRecord
	retainedPaths := make(map[string]struct{})
	if tail > 0 {
		durableV2CoverageScanCount.Add(1)
		entries, err := os.ReadDir(manifestDir)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return 0, fmt.Errorf("read ancient V2 manifests for cleanup: %w", err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
				continue
			}
			manifestPath := filepath.Join(manifestDir, entry.Name())
			data, err := os.ReadFile(manifestPath)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return 0, fmt.Errorf("read expired ancient V2 manifest %s: %w", entry.Name(), err)
			}
			var manifest v2Manifest
			if err := json.Unmarshal(data, &manifest); err != nil {
				return 0, fmt.Errorf("decode ancient V2 manifest %s during expired cleanup: %w", entry.Name(), err)
			}
			end, err := validateV2ManifestIdentity(entry.Name(), manifest)
			if err != nil {
				return 0, fmt.Errorf("validate ancient V2 manifest %s during expired cleanup: %w", entry.Name(), err)
			}
			if allowedTables != nil {
				for kind := range manifest.Tables {
					if _, ok := allowedTables[kind]; !ok {
						return 0, fmt.Errorf("validate ancient V2 manifest %s during expired cleanup: unconfigured table %q", entry.Name(), kind)
					}
				}
			}
			if end > tail {
				for kind, name := range manifest.Tables {
					retainedPaths[filepath.Clean(filepath.Join(base, kind, name))] = struct{}{}
				}
				continue
			}
			toExpire = append(toExpire, expiredManifestRecord{path: manifestPath, manifest: manifest})
		}
		for _, item := range toExpire {
			for kind, name := range item.manifest.Tables {
				segPath := filepath.Clean(filepath.Join(base, kind, name))
				if _, kept := retainedPaths[segPath]; kept {
					return 0, fmt.Errorf("expired ancient V2 manifest %s references retained segment %s", filepath.Base(item.path), segPath)
				}
				if kind == "tx_infos" {
					origPath := filepath.Clean(filepath.Join(base, kind, v2SegmentName(item.manifest.Start, item.manifest.Count)))
					compactedPath := filepath.Clean(filepath.Join(base, kind, v2RewrittenTxInfoSegmentName(item.manifest.Start, item.manifest.Count)))
					if _, kept := retainedPaths[origPath]; kept {
						return 0, fmt.Errorf("expired ancient V2 manifest %s conflicts with retained tx_infos segment %s", filepath.Base(item.path), origPath)
					}
					if _, kept := retainedPaths[compactedPath]; kept {
						return 0, fmt.Errorf("expired ancient V2 manifest %s conflicts with retained tx_infos segment %s", filepath.Base(item.path), compactedPath)
					}
				}
			}
		}
	}

	// Phase 1: sync v2 base (tail.json durability), unlink expired segment
	// files, and sync EVERY touched segment directory BEFORE unlinking any
	// expired manifest. That way a crash before segment deletions are durable
	// leaves the manifest on disk for restart discovery.
	if len(toExpire) > 0 {
		// Ensure v2/tail.json's parent directory is durably synced before
		// unlinking any expired segment or manifest it superseded.
		if err := v2ReconcileSyncDir(base); err != nil {
			return 0, fmt.Errorf("sync ancient V2 directory before expired cleanup: %w", err)
		}
		for _, item := range toExpire {
			manifest := item.manifest
			for kind, name := range manifest.Tables {
				if filepath.Base(name) != name {
					continue
				}
				segDir := filepath.Join(base, kind)
				segPath := filepath.Join(segDir, name)
				if err := os.Remove(segPath); err != nil && !errors.Is(err, os.ErrNotExist) {
					return 0, fmt.Errorf("remove expired ancient V2 segment %s: %w", segPath, err)
				}
				// An interrupted tx_infos compaction rewrite can leave the
				// superseded original .gtv2 (or unreferenced -txidless.gtv2)
				// sibling on disk alongside the manifest's active filename.
				// Clean both before unlinking the manifest so expiry never
				// permanently orphans superseded rewrite files.
				if kind == "tx_infos" {
					origName := v2SegmentName(manifest.Start, manifest.Count)
					compactedName := strings.TrimSuffix(origName, ".gtv2") + "-txidless.gtv2"
					for _, alt := range []string{origName, compactedName} {
						if alt == name {
							continue
						}
						altPath := filepath.Join(segDir, alt)
						if err := os.Remove(altPath); err != nil && !errors.Is(err, os.ErrNotExist) {
							return 0, fmt.Errorf("remove superseded expired ancient V2 segment %s: %w", altPath, err)
						}
					}
				}
				recordSegDir(segDir)
			}
			expiredManifestPaths = append(expiredManifestPaths, item.path)
		}
	}
	segDirs := make([]string, 0, len(touchedSegDirs))
	for dir := range touchedSegDirs {
		segDirs = append(segDirs, dir)
	}
	sort.Strings(segDirs)
	for _, dir := range segDirs {
		if err := v2ReconcileSyncDir(dir); err != nil {
			return 0, fmt.Errorf("sync ancient V2 dir %s: %w", dir, err)
		}
		if pendingDirs != nil {
			delete(pendingDirs, dir)
		}
	}

	// Phase 2: all expired segment unlinks are now durable on disk; unlink the
	// expired manifests and sync v2/manifests last.
	removed := 0
	for _, manifestPath := range expiredManifestPaths {
		if err := os.Remove(manifestPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, fmt.Errorf("remove expired ancient V2 manifest %s: %w", manifestPath, err)
		}
		recordManifestDir()
		removed++
	}
	if pendingManifestDir {
		if err := v2ReconcileSyncDir(manifestDir); err != nil {
			return removed, fmt.Errorf("sync ancient V2 dir %s: %w", manifestDir, err)
		}
		if pendingDirs != nil {
			delete(pendingDirs, manifestDir)
		}
	}
	return removed, nil
}
