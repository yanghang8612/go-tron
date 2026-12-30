package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	v2EpochTableBodies     = "bodies"
	v2EpochTableTxInfos    = "tx_infos"
	v2EpochTableStateRoots = "state_roots"
)

// V2EpochWriterOptions configures an off-lock, single-pass direct Ancient V2 +
// ALWAYS-fused tx-index V4 epoch build.
type V2EpochWriterOptions struct {
	StartBlock                    uint64
	Count                         uint64 // typically 65,536 (or restore alignment bridge)
	FrameBlocks                   uint32 // typically 64
	BodiesDict                    []byte // optional trained 64 KiB Zstd dict (nil -> codec 0)
	CompressionWorkers            int
	TxInfoCompressionWorkers      int // optional override; 0 partitions CompressionWorkers cleanly across bodies + tx_infos
	TransactionIndexPrefixBits    uint32
	TransactionIndexETLTempDir    string
	TransactionIndexETLBuffer     int
	TxInfoIDsCompacted            bool
	AllowRestoreBridge            bool
	BeforeTransactionIndexPublish func() error
}

func resolveV2EpochCompressionWorkers(bodiesBudget, txInfoExplicit int) (bodiesW, txInfoW int) {
	if txInfoExplicit > 0 {
		bodiesW = bodiesBudget
		if bodiesW <= 0 {
			bodiesW = v2CompressionWorkers()
		}
		return bodiesW, txInfoExplicit
	}
	total := bodiesBudget
	if total <= 0 {
		total = v2CompressionWorkers()
	}
	if total <= 3 {
		// Keep txInfos inline (0 extra goroutines) when total <= 3 so bodies
		// Zstd-Better uses the full parallel budget without doubling workers.
		return total, 1
	}
	txInfoW = max(1, total/3)
	if txInfoW == 1 {
		return total, 1
	}
	bodiesW = max(2, total-txInfoW)
	return bodiesW, txInfoW
}

// TrainV2BodiesDictionary trains a per-segment Zstd dictionary (codec 2) from
// up to 256 evenly spaced bodies in [start, start+count). Returns (nil, nil)
// when the corpus cannot train entropy tables (e.g. tiny genesis/synthetic
// segments), allowing the caller to fall back cleanly to codec 0.
func TrainV2BodiesDictionary(start, count uint64, read func(uint64) ([]byte, error)) ([]byte, error) {
	dict, err := trainV2BodiesDictionary(start, count, zstd.SpeedBetterCompression, read)
	if errors.Is(err, errV2BodiesDictionaryUnavailable) {
		return nil, nil
	}
	return dict, err
}

// v2StreamingTableWriter writes one Ancient V2 table segment (.gtv2) in
// streaming push mode with bounded parallel frame compression, producing
// byte-exact V2 wire headers, frame tables, CRCs, and optional bodies
// dictionaries identical to writeV2SegmentProfileWithCheckpoint.
type v2StreamingTableWriter struct {
	kind               string
	destPath           string
	start              uint64
	count              uint64
	frameBlocks        uint32
	frameCount         uint64
	codec              uint32
	level              zstd.EncoderLevel
	dictionary         []byte
	dictionaryChecksum uint32
	dataOffset         uint64

	file     *os.File
	tempName string

	// Serial encoder (used when workers == 1 or for oversized frames).
	primaryEncoder *zstd.Encoder

	// Parallel frame compression pipeline (used when workers > 1).
	workers        int
	encoders       []*zstd.Encoder
	jobs           chan *v2FrameEncodeJob
	stop           chan struct{}
	wg             sync.WaitGroup
	pending        []*v2FrameEncodeJob
	inputBytes     uint64
	reusableInput  [][]byte
	reusableBytes  uint64
	reusableOutput v2FrameOutputPool
	pipelineClosed bool

	frames     []v2FrameEntry
	curBuf     []byte
	curFirst   uint64
	curRecords uint32
	written    uint64

	finalized bool
	aborted   bool
}

func newV2StreamingTableWriter(destPath, kind string, start, count uint64, frameBlocks uint32, level zstd.EncoderLevel, dict []byte, workers int) (*v2StreamingTableWriter, error) {
	frameCount, err := v2ValidatedFrameCount(start, count, frameBlocks)
	if err != nil {
		return nil, err
	}
	codec := v2CodecDefault
	var dictCopy []byte
	var dictCRC uint32
	if len(dict) > 0 {
		if kind != v2EpochTableBodies {
			return nil, fmt.Errorf("ancient V2 epoch writer: dictionary only supported for bodies, not %s", kind)
		}
		if len(dict) > v2BodiesDictMaxBytes {
			return nil, fmt.Errorf("ancient V2 epoch writer: bodies dictionary %d exceeds max %d", len(dict), v2BodiesDictMaxBytes)
		}
		inspected, err := zstd.InspectDictionary(dict)
		if err != nil {
			return nil, fmt.Errorf("ancient V2: invalid bodies dictionary: %w", err)
		}
		if inspected.ID() != v2DictionaryID(start) {
			return nil, fmt.Errorf("ancient V2: dictionary id %08x, want %08x", inspected.ID(), v2DictionaryID(start))
		}
		codec = v2CodecBodiesTrainedDict
		dictCopy = bytes.Clone(dict)
		dictCRC = crc32.Checksum(dictCopy, v2CRC)
	}
	if workers <= 0 {
		workers = v2CompressionWorkers()
	}
	workers = min(workers, 8)
	if kind == v2EpochTableStateRoots || frameCount <= 1 {
		workers = 1
	} else {
		workers = min(workers, int(frameCount))
	}

	if err := os.MkdirAll(filepath.Dir(destPath), 0755); err != nil {
		return nil, err
	}
	v2SegmentTempCreateCount.Add(1)
	file, err := os.CreateTemp(filepath.Dir(destPath), ".v2-segment-*.tmp")
	if err != nil {
		return nil, err
	}
	tempName := file.Name()

	cleanupFile := func() {
		_ = file.Close()
		_ = os.Remove(tempName)
	}

	dataOffset := uint64(v2HeaderSize) + frameCount*v2FrameEntrySize + uint64(len(dictCopy))
	if _, err := file.Seek(int64(dataOffset), io.SeekStart); err != nil {
		cleanupFile()
		return nil, err
	}

	primary, err := zstd.NewWriter(nil, v2ZstdEncoderOptions(level, dictCopy)...)
	if err != nil {
		cleanupFile()
		return nil, err
	}

	w := &v2StreamingTableWriter{
		kind:               kind,
		destPath:           destPath,
		start:              start,
		count:              count,
		frameBlocks:        frameBlocks,
		frameCount:         frameCount,
		codec:              codec,
		level:              level,
		dictionary:         dictCopy,
		dictionaryChecksum: dictCRC,
		dataOffset:         dataOffset,
		file:               file,
		tempName:           tempName,
		primaryEncoder:     primary,
		workers:            workers,
		frames:             make([]v2FrameEntry, 0, frameCount),
		curBuf:             make([]byte, 0, 64<<10),
	}

	if workers > 1 {
		w.encoders = make([]*zstd.Encoder, 0, workers)
		w.encoders = append(w.encoders, primary)
		for i := 1; i < workers; i++ {
			enc, encErr := zstd.NewWriter(nil, v2ZstdEncoderOptions(level, dictCopy)...)
			if encErr != nil {
				for _, e := range w.encoders {
					e.Close()
				}
				cleanupFile()
				return nil, encErr
			}
			w.encoders = append(w.encoders, enc)
		}
		w.jobs = make(chan *v2FrameEncodeJob, workers)
		w.stop = make(chan struct{})
		for i := 0; i < workers; i++ {
			w.wg.Add(1)
			go func(enc *zstd.Encoder) {
				defer w.wg.Done()
				for job := range w.jobs {
					select {
					case <-w.stop:
						return
					default:
					}
					v2Work.startJob(job)
					encoded := encodeV2FrameInto(enc, job.raw, job.dst)
					v2Work.ready(job, encoded)
					job.done <- encoded
				}
			}(w.encoders[i])
		}
	}

	v2Work.add(v2SegmentsStarted, 1)
	return w, nil
}

func (w *v2StreamingTableWriter) appendRecord(record []byte) error {
	if w.finalized || w.aborted {
		return errors.New("ancient V2 epoch writer: table writer closed")
	}
	if w.written >= w.count {
		return fmt.Errorf("ancient V2 epoch writer: %s exceeded count %d", w.kind, w.count)
	}
	if w.curRecords == 0 {
		w.curFirst = w.written
	}
	span := v2Work.begin(v2StageRead)
	w.curBuf = binary.AppendUvarint(w.curBuf, uint64(len(record)))
	w.curBuf = append(w.curBuf, record...)
	span.end()
	if uint64(len(w.curBuf)) > v2MaxFrameBytes {
		return fmt.Errorf("ancient V2 frame exceeds %d bytes at record %d", v2MaxFrameBytes, w.start+w.written)
	}
	w.curRecords++
	w.written++
	if w.curRecords == w.frameBlocks || w.written == w.count {
		return w.flushCurrentFrame()
	}
	return nil
}

func (w *v2StreamingTableWriter) writeEncodedFrame(frame v2EncodedFrame) error {
	span := v2Work.begin(v2StageWrite)
	defer span.end()
	pos, err := w.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	n, err := w.file.Write(frame.compressed)
	v2Work.add(v2WriteReturned, int64(n))
	if err != nil {
		return err
	}
	v2Work.add(v2WriteFrames, 1)
	v2Work.add(v2WriteRaw, int64(frame.rawBytes))
	v2Work.add(v2WriteCompressed, int64(len(frame.compressed)))
	w.frames = append(w.frames, v2FrameEntry{
		firstRecord:     frame.first,
		records:         frame.records,
		compressedStart: uint64(pos),
		compressedLen:   uint64(len(frame.compressed)),
		uncompressedLen: frame.rawBytes,
		checksum:        frame.checksum,
	})
	return nil
}

func (w *v2StreamingTableWriter) drainOne() error {
	job := w.pending[0]
	encoded := <-job.done
	w.pending[0] = nil
	w.pending = w.pending[1:]
	w.inputBytes -= job.footprint
	v2Work.writing(job)
	err := w.writeEncodedFrame(encoded)
	v2Work.release(job, err != nil)
	if err != nil {
		return err
	}
	job.dst = nil
	before := w.reusableOutput.bytes
	w.reusableOutput.put(encoded.compressed)
	v2Work.add(v2IdleOutputCap, int64(w.reusableOutput.bytes-before))
	encoded.compressed = nil
	if job.footprint <= v2CompressionInputBytes-w.reusableBytes {
		w.reusableInput = append(w.reusableInput, job.raw.data[:0])
		w.reusableBytes += job.footprint
		v2Work.add(v2IdleInputCap, int64(job.footprint))
	}
	job.raw.data = nil
	return nil
}

func (w *v2StreamingTableWriter) drainAll() error {
	for len(w.pending) > 0 {
		if err := w.drainOne(); err != nil {
			return err
		}
	}
	return nil
}

func (w *v2StreamingTableWriter) flushCurrentFrame() error {
	raw := v2RawFrame{
		first:   w.curFirst,
		records: w.curRecords,
		data:    w.curBuf,
	}
	w.curRecords = 0
	v2Work.add(v2ReadFrames, 1)
	v2Work.add(v2ReadRaw, int64(len(raw.data)))

	if w.workers <= 1 {
		encoded := encodeV2Frame(w.primaryEncoder, raw)
		w.curBuf = w.curBuf[:0]
		return w.writeEncodedFrame(encoded)
	}

	footprint := uint64(cap(raw.data))
	for len(w.pending) >= w.workers*2 || (len(w.pending) > 0 && footprint > v2CompressionInputBytes-w.inputBytes) {
		if err := w.drainOne(); err != nil {
			return err
		}
	}
	if footprint > v2CompressionInputBytes {
		// Wait for all workers to finish before using primaryEncoder directly.
		if err := w.drainAll(); err != nil {
			return err
		}
		if err := w.writeEncodedFrame(encodeV2Frame(w.primaryEncoder, raw)); err != nil {
			return err
		}
		w.curBuf = make([]byte, 0, 64<<10)
		return nil
	}

	dst := w.reusableOutput.take()
	v2Work.add(v2IdleOutputCap, -int64(cap(dst)))
	job := &v2FrameEncodeJob{
		raw:       raw,
		dst:       dst,
		footprint: footprint,
		done:      make(chan v2EncodedFrame, 1),
	}
	v2Work.admit(job)
	w.pending = append(w.pending, job)
	w.inputBytes += footprint
	w.jobs <- job

	// Acquire next frame buffer for upcoming appends.
	if n := len(w.reusableInput); n > 0 {
		w.curBuf = w.reusableInput[n-1][:0]
		w.reusableInput[n-1] = nil
		w.reusableInput = w.reusableInput[:n-1]
		w.reusableBytes -= uint64(cap(w.curBuf))
		v2Work.add(v2IdleInputCap, -int64(cap(w.curBuf)))
	} else {
		w.curBuf = make([]byte, 0, 64<<10)
	}
	return nil
}

func (w *v2StreamingTableWriter) stopPipeline() {
	if w.pipelineClosed {
		return
	}
	w.pipelineClosed = true
	if w.workers > 1 {
		close(w.stop)
		close(w.jobs)
		w.wg.Wait()
		for _, enc := range w.encoders {
			enc.Close()
		}
		w.encoders = nil
		w.primaryEncoder = nil
	} else if w.primaryEncoder != nil {
		w.primaryEncoder.Close()
		w.primaryEncoder = nil
	}
	for _, job := range w.pending {
		v2Work.release(job, true)
	}
	v2Work.add(v2IdleInputCap, -int64(w.reusableBytes))
	v2Work.add(v2IdleOutputCap, -int64(w.reusableOutput.bytes))
	w.reusableOutput = v2FrameOutputPool{}
	w.pending = nil
	w.reusableInput = nil
}

func (w *v2StreamingTableWriter) finish() error {
	if w.finalized || w.aborted {
		return errors.New("ancient V2 epoch writer: table writer already closed")
	}
	if w.written != w.count {
		return fmt.Errorf("ancient V2 epoch writer: %s wrote %d records, want %d", w.kind, w.written, w.count)
	}
	if err := w.drainAll(); err != nil {
		return err
	}
	w.stopPipeline()
	span := v2Work.begin(v2StageFinalize)
	defer span.end()
	if uint64(len(w.frames)) != w.frameCount {
		return fmt.Errorf("ancient V2 epoch writer: %s frame count %d, want %d", w.kind, len(w.frames), w.frameCount)
	}
	table := make([]byte, len(w.frames)*v2FrameEntrySize)
	for i, frame := range w.frames {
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
	binary.BigEndian.PutUint32(header[12:16], w.frameBlocks)
	binary.BigEndian.PutUint64(header[16:24], w.start)
	binary.BigEndian.PutUint64(header[24:32], w.count)
	binary.BigEndian.PutUint64(header[32:40], uint64(len(w.frames)))
	binary.BigEndian.PutUint64(header[40:48], w.dataOffset)
	binary.BigEndian.PutUint32(header[48:52], crc32.Checksum(table, v2CRC))
	binary.BigEndian.PutUint32(header[52:56], w.codec)
	binary.BigEndian.PutUint32(header[56:60], crc32.Checksum(header[:56], v2CRC))
	binary.BigEndian.PutUint32(header[60:64], w.dictionaryChecksum)

	if _, err := w.file.WriteAt(header, 0); err != nil {
		return err
	}
	if _, err := w.file.WriteAt(table, v2HeaderSize); err != nil {
		return err
	}
	if len(w.dictionary) != 0 {
		if _, err := w.file.WriteAt(w.dictionary, int64(v2HeaderSize)+int64(len(table))); err != nil {
			return err
		}
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		w.file = nil
		return err
	}
	w.file = nil
	// Leave the verified file private until the generation check under
	// the freezer writer lock. abort owns the temporary name until then.
	v2Work.add(v2SegmentsCompleted, 1)
	w.finalized = true
	return nil
}

func (w *v2StreamingTableWriter) abort() {
	if w == nil || w.aborted {
		return
	}
	w.aborted = true
	if !w.finalized {
		v2Work.add(v2SegmentsFailed, 1)
	}
	w.stopPipeline()
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	if w.tempName != "" {
		_ = os.Remove(w.tempName)
		w.tempName = ""
	}
}

// V2EpochWriter drives an off-lock, single-pass direct Ancient V2 segment +
// ALWAYS-fused tx-index V4 build.
//
// Concurrency: BeginDirectV2Epoch acquires only v2BuildMu (released on
// CommitAndInstall or Abort). It does NOT hold tailMutation, v2Migrate, or
// writeLock during block streaming, compression, verification, or tx-index
// construction, allowing concurrent readers, TryDirectV2AppendStatus, and
// off-lock tx-index geometric compaction to proceed without contention.
type V2EpochWriter struct {
	f          *Freezer
	opts       V2EpochWriterOptions
	started    time.Time
	base       string
	tableSet   map[string]struct{}
	generation uint64

	bodies     *v2StreamingTableWriter
	txInfos    *v2StreamingTableWriter
	stateRoots *v2StreamingTableWriter
	txCollect  *etl.Collector

	nextBlock uint64
	written   uint64

	// Boundary raw snapshots (start, mid, end) retained for fast read-back
	// verification without re-reading Pebble.
	checkIdx    [3]uint64
	checkBodies [3][]byte
	checkTxInfo [3][]byte
	checkRoot   [3][]byte

	unpublished []string
	stickyErr   error
	releaseOnce sync.Once
	closed      bool
}

// BeginDirectV2Epoch prepares an off-lock streaming writer for the contiguous
// direct V2 segment [opts.StartBlock, opts.StartBlock+opts.Count) together
// with its fused tx-index V4 run. Callers must call CommitAndInstall or Abort
// (defer w.Abort() is idempotent and safe after CommitAndInstall).
func (f *Freezer) BeginDirectV2Epoch(ctx context.Context, opts V2EpochWriterOptions) (*V2EpochWriter, error) {
	if f == nil {
		return nil, errClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Count == 0 {
		opts.Count = v2DefaultSegments
	}
	if opts.FrameBlocks == 0 {
		opts.FrameBlocks = v2DefaultFrames
	}
	if err := ValidateV2DirectSegmentDimensions(opts.StartBlock, opts.Count, opts.FrameBlocks); err != nil {
		return nil, err
	}
	if !opts.AllowRestoreBridge && opts.StartBlock%opts.Count != 0 {
		return nil, fmt.Errorf("ancient V2 epoch: start block %d is not aligned to segment count %d", opts.StartBlock, opts.Count)
	}

	f.v2BuildMu.Lock()
	releaseBuildMu := true
	defer func() {
		if releaseBuildMu {
			f.v2BuildMu.Unlock()
		}
	}()

	var (
		tableSet   map[string]struct{}
		generation uint64
		base       = filepath.Join(f.datadir, "v2")
	)

	// Brief lock check (~50µs): validate layout, capture generation, release immediately.
	if err := func() error {
		f.tailMutation.Lock()
		defer f.tailMutation.Unlock()
		f.v2Migrate.Lock()
		defer f.v2Migrate.Unlock()
		f.writeLock.Lock()
		defer f.writeLock.Unlock()

		if err := f.withRecoveryCheckReadLock(true, nil); err != nil {
			return err
		}
		if f.readonly {
			return errReadOnly
		}
		tableSet = f.configuredTableSet()
		for _, req := range []string{v2EpochTableBodies, v2EpochTableTxInfos, v2EpochTableStateRoots} {
			if _, ok := tableSet[req]; !ok {
				return fmt.Errorf("ancient V2 epoch: required table %s is not configured", req)
			}
		}
		if len(tableSet) != 3 {
			return fmt.Errorf("ancient V2 epoch: expected 3 freezer tables, got %d", len(tableSet))
		}
		f.v2Mu.RLock()
		v2TableErr := validateV2StoreTableSet(f.v2, tableSet)
		f.v2Mu.RUnlock()
		if v2TableErr != nil {
			return v2TableErr
		}
		if f.hasUnresolvedV2Publication() {
			return ErrUnresolvedV2Publication
		}
		v2Cov := f.V2Coverage()
		if opts.StartBlock != v2Cov {
			return fmt.Errorf("ancient V2 epoch: start block %d does not match V2 coverage %d", opts.StartBlock, v2Cov)
		}
		if !f.canAppendV2DirectLocked(opts.StartBlock) {
			return fmt.Errorf("ancient V2 epoch: direct append at %d requires matching head and coverage", opts.StartBlock)
		}
		txCov := f.TransactionIndexCoverage()
		if txCov != opts.StartBlock {
			return fmt.Errorf("ancient V2 epoch: transaction index coverage %d does not match start block %d (reconcile before opening epoch)", txCov, opts.StartBlock)
		}
		if f.v2OrphanTempsDirty.Load() {
			if removeOrphanV2Temps(base) {
				f.v2OrphanTempsDirty.Store(false)
			}
		}
		generation = f.mutationGeneration.Load()
		return nil
	}(); err != nil {
		return nil, err
	}

	segName := v2SegmentName(opts.StartBlock, opts.Count)
	bodiesWorkers, txInfoWorkers := resolveV2EpochCompressionWorkers(opts.CompressionWorkers, opts.TxInfoCompressionWorkers)
	bodiesW, err := newV2StreamingTableWriter(
		filepath.Join(base, v2EpochTableBodies, segName),
		v2EpochTableBodies, opts.StartBlock, opts.Count, opts.FrameBlocks,
		zstd.SpeedBetterCompression, opts.BodiesDict, bodiesWorkers,
	)
	if err != nil {
		return nil, err
	}
	txInfosW, err := newV2StreamingTableWriter(
		filepath.Join(base, v2EpochTableTxInfos, segName),
		v2EpochTableTxInfos, opts.StartBlock, opts.Count, opts.FrameBlocks,
		zstd.SpeedDefault, nil, txInfoWorkers,
	)
	if err != nil {
		bodiesW.abort()
		return nil, err
	}
	stateRootsW, err := newV2StreamingTableWriter(
		filepath.Join(base, v2EpochTableStateRoots, segName),
		v2EpochTableStateRoots, opts.StartBlock, opts.Count, opts.FrameBlocks,
		zstd.SpeedDefault, nil, 1,
	)
	if err != nil {
		txInfosW.abort()
		bodiesW.abort()
		return nil, err
	}

	tempDir := opts.TransactionIndexETLTempDir
	if tempDir == "" {
		tempDir = filepath.Join(f.datadir, transactionIndexDirectoryName, "etl")
	}
	if _, err := etl.CleanupStaleCollectors(tempDir); err != nil {
		stateRootsW.abort()
		txInfosW.abort()
		bodiesW.abort()
		return nil, fmt.Errorf("clean fused transaction-index ETL scratch: %w", err)
	}
	bufBytes := opts.TransactionIndexETLBuffer
	if bufBytes <= 0 {
		bufBytes = fusedTransactionIndexETLBufferBytes
	}
	txCollect, err := etl.NewCollector(etl.Options{TempDir: tempDir, BufferLimit: bufBytes})
	if err != nil {
		stateRootsW.abort()
		txInfosW.abort()
		bodiesW.abort()
		return nil, fmt.Errorf("create fused transaction-index ETL collector: %w", err)
	}

	releaseBuildMu = false
	w := &V2EpochWriter{
		f:          f,
		opts:       opts,
		started:    time.Now(),
		base:       base,
		tableSet:   tableSet,
		generation: generation,
		bodies:     bodiesW,
		txInfos:    txInfosW,
		stateRoots: stateRootsW,
		txCollect:  txCollect,
		nextBlock:  opts.StartBlock,
		checkIdx: [3]uint64{
			opts.StartBlock,
			opts.StartBlock + opts.Count/2,
			opts.StartBlock + opts.Count - 1,
		},
	}
	return w, nil
}

// AppendBlock appends one contiguous canonical block's body, prepared receipt
// payload, state root, and canonical transaction hashes into the streaming
// V2 segment encoders and fused tx-index V4 ETL collector.
func (w *V2EpochWriter) AppendBlock(num uint64, bodyRaw, txInfoPrepared, stateRootRaw []byte, txHashes [][32]byte) error {
	if w == nil || w.closed {
		return errors.New("ancient V2 epoch writer: writer is closed")
	}
	if w.stickyErr != nil {
		return w.stickyErr
	}
	if num != w.nextBlock || w.written >= w.opts.Count {
		return fmt.Errorf("ancient V2 epoch writer: out-of-order block %d, want %d (written=%d/%d)", num, w.nextBlock, w.written, w.opts.Count)
	}
	if len(bodyRaw) == 0 {
		return fmt.Errorf("ancient V2 epoch writer: empty block body at %d", num)
	}
	if len(stateRootRaw) != 0 && len(stateRootRaw) != 32 {
		return fmt.Errorf("ancient V2 epoch writer: invalid state root length %d at block %d", len(stateRootRaw), num)
	}
	if num > (uint64(1)<<transactionIndexV3MaxPackedBlockBits)-1 {
		return fmt.Errorf("ancient V2 epoch writer: block %d exceeds packed tx location range", num)
	}
	if len(txHashes) > int(^uint16(0))+1 {
		return fmt.Errorf("ancient V2 epoch writer: block %d has %d transactions exceeding uint16 ordinal", num, len(txHashes))
	}

	failWrite := func(stage string, err error) error {
		w.stickyErr = fmt.Errorf("ancient V2 epoch writer: %s write failed at block %d: %w", stage, num, err)
		return w.stickyErr
	}

	// Capture boundary spot-check snapshots before handing slices to encoders.
	for i, checkNum := range w.checkIdx {
		if num == checkNum {
			w.checkBodies[i] = bytes.Clone(bodyRaw)
			w.checkTxInfo[i] = bytes.Clone(txInfoPrepared)
			w.checkRoot[i] = bytes.Clone(stateRootRaw)
		}
	}

	if err := w.bodies.appendRecord(bodyRaw); err != nil {
		return failWrite(v2EpochTableBodies, err)
	}
	if err := w.txInfos.appendRecord(txInfoPrepared); err != nil {
		return failWrite(v2EpochTableTxInfos, err)
	}
	if err := w.stateRoots.appendRecord(stateRootRaw); err != nil {
		return failWrite(v2EpochTableStateRoots, err)
	}
	for ordinal, h := range txHashes {
		loc := transactionLocationMarker | (num << transactionLocationOrdinalBits) | uint64(ordinal)
		hashCopy := h
		if err := w.txCollect.PutEncoded(40, 0, func(key, _ []byte) {
			copy(key[:32], hashCopy[:])
			binary.BigEndian.PutUint64(key[32:], loc)
		}); err != nil {
			return failWrite("tx_index", err)
		}
	}
	w.nextBlock++
	w.written++
	return nil
}

// CommitAndInstall finalizes and verifies all 3 V2 segment files and the fused
// V4 transaction index completely off-lock, then acquires the freezer publish
// locks briefly (~2ms) to atomically publish both manifests and install live
// store state.
func (w *V2EpochWriter) CommitAndInstall(ctx context.Context) (result V2MigrationResult, retErr error) {
	if w == nil || w.closed {
		return result, errors.New("ancient V2 epoch writer: writer is closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if retErr != nil {
			w.f.v2OrphanTempsDirty.Store(true)
		}
		w.closeResources()
	}()

	if w.stickyErr != nil {
		return result, w.stickyErr
	}

	if err := ctx.Err(); err != nil {
		return result, err
	}
	if w.written != w.opts.Count {
		return result, fmt.Errorf("ancient V2 epoch writer: incomplete epoch (%d/%d blocks appended)", w.written, w.opts.Count)
	}

	start := w.opts.StartBlock
	count := w.opts.Count
	end := start + count

	// 1. Finalize all 3 V2 segment files OFF-LOCK.
	tableWriters := [3]*v2StreamingTableWriter{w.bodies, w.txInfos, w.stateRoots}
	checkSnapshots := [3][3][]byte{w.checkBodies, w.checkTxInfo, w.checkRoot}
	for idx, tw := range tableWriters {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if err := tw.finish(); err != nil {
			return result, fmt.Errorf("finalize ancient V2 %s segment %d: %w", tw.kind, start, err)
		}

		// Verify header, frame table, dictionary, every compressed frame CRC &
		// Zstd decode, plus 3 boundary payload equality checks — OFF-LOCK.
		if err := verifyV2SegmentWithBoundarySpotChecks(ctx, tw.tempName, tw.kind, start, count, w.opts.FrameBlocks, w.checkIdx, checkSnapshots[idx]); err != nil {
			return result, err
		}
	}

	// 2. Build & verify fused tx-index V4 run OFF-LOCK.
	txPath := TransactionIndexRunPath(w.f.datadir, start, end)
	txResult, _, err := BuildOrRecoverTransactionIndexRun(ctx, txPath, start, end, w.opts.TransactionIndexPrefixBits, w.txCollect, nil, nil)
	if err != nil {
		return result, fmt.Errorf("build fused transaction index [%d,%d): %w", start, end, err)
	}
	txPublished := false
	defer func() {
		if retErr != nil && !txPublished {
			w.f.v2Migrate.Lock()
			defer w.f.v2Migrate.Unlock()
			if !transactionIndexManifestReferencesPath(w.f.datadir, txPath) {
				_ = removeUnpublishedTransactionIndexRun(txPath)
			}
		}
	}()
	if txResult.Rows != w.txCollect.Stats().Collected {
		return result, fmt.Errorf("build fused transaction index [%d,%d): wrote %d rows from %d collected entries", start, end, txResult.Rows, w.txCollect.Stats().Collected)
	}
	spilledRuns := uint64(w.txCollect.Stats().SpilledRuns)
	if err := w.txCollect.Close(); err != nil {
		return result, fmt.Errorf("close fused transaction-index ETL collector: %w", err)
	}
	w.txCollect = nil

	// Verify bucket CRCs + header/metadata and fsync runs/ strictly OFF-LOCK
	// before acquiring tailMutation/v2Migrate/writeLock or publishing the V2 manifest.
	if err := verifyTransactionIndexBuildResultContext(ctx, w.f.datadir, txResult); err != nil {
		return result, fmt.Errorf("verify fused transaction index [%d,%d): %w", start, end, err)
	}
	if err := v2ReconcileSyncDir(filepath.Dir(txResult.Path)); err != nil {
		return result, fmt.Errorf("sync fused transaction index runs dir [%d,%d): %w", start, end, err)
	}

	if err := ctx.Err(); err != nil {
		return result, err
	}

	segName := v2SegmentName(start, count)
	manifest := v2Manifest{
		Version:            v2Version,
		Start:              start,
		Count:              count,
		FrameBlocks:        w.opts.FrameBlocks,
		TxInfoIDsCompacted: w.opts.TxInfoIDsCompacted,
		Tables: map[string]string{
			v2EpochTableBodies:     segName,
			v2EpochTableTxInfos:    segName,
			v2EpochTableStateRoots: segName,
		},
	}

	// 3. Brief critical section (~2ms): atomic V2 + tx-index manifest publish & live install.
	var (
		tables      = []string{v2EpochTableBodies, v2EpochTableTxInfos, v2EpochTableStateRoots}
		bytesBefore uint64
		bytesAfter  uint64
	)
	if err := func() error {
		w.f.tailMutation.Lock()
		defer w.f.tailMutation.Unlock()
		w.f.v2Migrate.Lock()
		defer w.f.v2Migrate.Unlock()
		w.f.writeLock.Lock()
		defer w.f.writeLock.Unlock()

		defer w.cleanupUnpublished()
		bytesBefore = w.f.selectedPhysicalBytes(tables, true)
		endMigratePub, pubGateErr := w.f.beginV2MigratePublication()
		if pubGateErr != nil {
			return pubGateErr
		}
		defer endMigratePub()

		if err := w.f.withRecoveryCheckReadLock(true, func() error {
			if w.f.hasUnresolvedV2Publication() {
				return errV2LayoutChanged
			}
			if w.f.mutationGeneration.Load() != w.generation || !w.f.canAppendV2DirectLocked(start) {
				return errV2LayoutChanged
			}
			if w.f.TransactionIndexCoverage() != start {
				return errV2LayoutChanged
			}
			w.f.v2Mu.RLock()
			err := validateV2StoreTableSet(w.f.v2, w.tableSet)
			w.f.v2Mu.RUnlock()
			if err != nil {
				return err
			}
			for _, tw := range tableWriters {
				if err := os.Rename(tw.tempName, tw.destPath); err != nil {
					return err
				}
				tw.tempName = ""
				w.unpublished = append(w.unpublished, tw.destPath)
				if err := v2SegmentSyncDir(filepath.Dir(tw.destPath)); err != nil {
					return err
				}
			}
			wasPending := w.f.hasUnresolvedV2Publication()
			w.f.v2PublishPending.Store(true)
			renamed, pubErr := publishV2ManifestWithRenamed(w.base, manifest)
			if renamed {
				w.unpublished = nil
				w.f.recordDurableV2Coverage(end)
			}
			if pubErr != nil {
				w.f.v2OrphanTempsDirty.Store(true)
				if !renamed && !wasPending && w.f.v2DurableCoverage.Load() <= w.f.V2Coverage() {
					if active, _, _ := w.f.getPendingTailAdvance(); !active {
						w.f.clearPendingV2Publication()
					}
				}
				return pubErr
			}
			return nil
		}); err != nil {

			if errors.Is(err, errV2LayoutChanged) {
				return err
			}
			return fmt.Errorf("publish ancient V2 epoch %d: %w", start, err)
		}
		// Manifest is now durable on disk; never unlink its segment files on a later error.

		installedTailBefore := w.f.V2Tail()

		txBase := filepath.Join(w.f.datadir, transactionIndexDirectoryName)
		var (
			liveTxStore         *TransactionIndexStore
			liveTxTail          uint64
			liveTxCov           uint64
			expectedTxTail      uint64
			expectedTxRuns      []transactionIndexManifestRun
			canAppendTxIndex    bool
			appendTxIndexTarget *TransactionIndexStore
		)
		w.f.v2Mu.RLock()
		liveTxStore = w.f.txIndex
		if liveTxStore != nil {
			liveTxTail = liveTxStore.Tail()
			liveTxCov = liveTxStore.Coverage()
			expectedTxTail = liveTxTail
			expectedTxRuns = append([]transactionIndexManifestRun(nil), liveTxStore.manifestRuns...)
		}
		w.f.v2Mu.RUnlock()
		if w.opts.BeforeTransactionIndexPublish != nil {
			if err := w.opts.BeforeTransactionIndexPublish(); err != nil {
				return fmt.Errorf("publish fused transaction index [%d,%d): prerequisite: %w", start, end, err)
			}
		}
		if liveTxStore != nil && (liveTxCov > 0 || liveTxTail > 0) {
			if err := validateSelectedTransactionIndexStore(w.f.datadir, liveTxStore); err != nil {
				return fmt.Errorf("publish fused transaction index [%d,%d): persisted manifest diverged from live store: %w", start, end, err)
			}
		} else {
			diskManifest, mErr := readTransactionIndexManifest(txBase)
			if mErr == nil {
				if vErr := validateTransactionIndexManifest(diskManifest); vErr != nil {
					return fmt.Errorf("publish fused transaction index [%d,%d): invalid persisted manifest: %w", start, end, vErr)
				}
				if diskManifest.TailBlock != 0 || len(diskManifest.Runs) != 0 {
					return fmt.Errorf("publish fused transaction index [%d,%d): persisted manifest [%d, runs=%d) conflicts with empty live store", start, end, diskManifest.TailBlock, len(diskManifest.Runs))
				}
			} else if !errors.Is(mErr, os.ErrNotExist) {
				return fmt.Errorf("publish fused transaction index [%d,%d): inspect persisted manifest: %w", start, end, mErr)
			}
		}
		if liveTxStore != nil && liveTxCov == start {
			canAppendTxIndex = true
			appendTxIndexTarget = liveTxStore
		}
		if err := w.f.withRecoveryCheckReadLock(true, func() error {
			return publishVerifiedTransactionIndexRun(w.f.datadir, txResult)
		}); err != nil {
			return fmt.Errorf("publish fused transaction index [%d,%d): %w", start, end, err)
		}
		txPublished = true
		postManifest, postErr := readTransactionIndexManifest(txBase)
		if postErr != nil {
			return fmt.Errorf("verify published fused transaction index [%d,%d): %w", start, end, postErr)
		}
		if vErr := validateTransactionIndexManifest(postManifest); vErr != nil {
			return fmt.Errorf("verify published fused transaction index [%d,%d): %w", start, end, vErr)
		}
		wantRun := transactionIndexManifestRunForResult(txResult)
		if postManifest.TailBlock != expectedTxTail || len(postManifest.Runs) != len(expectedTxRuns)+1 {
			return fmt.Errorf("verify published fused transaction index [%d,%d): manifest tail=%d runs=%d != expected tail=%d runs=%d",
				start, end, postManifest.TailBlock, len(postManifest.Runs), expectedTxTail, len(expectedTxRuns)+1)
		}
		for i := range expectedTxRuns {
			if postManifest.Runs[i] != expectedTxRuns[i] {
				return fmt.Errorf("verify published fused transaction index [%d,%d): retained run %d diverged after publish", start, end, i)
			}
		}
		if postManifest.Runs[len(expectedTxRuns)] != wantRun {
			return fmt.Errorf("verify published fused transaction index [%d,%d): published run %+v != expected %+v", start, end, postManifest.Runs[len(expectedTxRuns)], wantRun)
		}
		w.f.recordDurableTxIndexCoverage(end)

		// Step 1 verified private files. Recheck the compressed payloads at
		// their published paths before installing readers and allowing hot prune.
		if err := verifyV2PublishedManifestAndPayloads(w.base, manifest, installedTailBefore, start, true); err != nil {
			return fmt.Errorf("verify published ancient V2 after epoch %d: %w", start, err)
		}

		var (
			newIndex   *TransactionIndexStore
			appendRun  *TransactionIndexRun
			appendDecl transactionIndexManifestRun
		)
		if canAppendTxIndex {
			openedRun, openErr := OpenTransactionIndexRun(txResult.Path)
			if openErr != nil {
				return fmt.Errorf("prepare transaction index run after epoch %d: %w", start, openErr)
			}
			appendRun = openedRun
			appendDecl = wantRun
		} else {
			openedIndex, openErr := openTransactionIndexStoreForReload(w.f.datadir)
			if openErr != nil {
				return fmt.Errorf("prepare transaction index after epoch %d: %w", start, openErr)
			}
			if err := validateReplacementTxIndex("prepare fused epoch transaction index", openedIndex, w.f.TransactionIndexTail(), end, end); err != nil {
				_ = openedIndex.Close()
				return err
			}
			newIndex = openedIndex
		}

		if err := w.f.withRecoveryCheckReadLock(true, func() error {
			return w.f.installV2ManifestStateIncremental(manifest, newIndex, appendTxIndexTarget, appendRun, appendDecl, end, true)
		}); err != nil {
			if appendRun != nil {
				_ = appendRun.Close()
			}
			if newIndex != nil {
				_ = newIndex.Close()
			}
			return fmt.Errorf("install ancient V2 after epoch %d: %w", start, err)
		}
		w.f.clearPendingV2Publication()
		w.f.mutationGeneration.Add(1)
		bytesAfter = w.f.selectedPhysicalBytes(tables, true)
		return nil
	}(); err != nil {
		return result, err
	}

	return V2MigrationResult{
		Start:                       start,
		End:                         end,
		Head:                        end,
		Segments:                    1,
		FrameBlocks:                 w.opts.FrameBlocks,
		SegmentBlocks:               count,
		PhysicalBytesBefore:         bytesBefore,
		PhysicalBytesAfter:          bytesAfter,
		TransactionIndexRuns:        1,
		TransactionIndexRows:        txResult.Rows,
		TransactionIndexSpilledRuns: spilledRuns,
		Elapsed:                     time.Since(w.started),
	}, nil
}

// Abort stops all streaming compression workers, removes uncommitted scratch
// files, and releases v2BuildMu. Idempotent and safe after CommitAndInstall.
func (w *V2EpochWriter) Abort() {
	if w == nil {
		return
	}
	w.closeResources()
}

func (w *V2EpochWriter) cleanupUnpublished() {
	if len(w.unpublished) == 0 {
		return
	}
	referenced, err := durableV2ManifestSegmentPaths(w.base)
	if err != nil {
		return
	}
	for _, p := range w.unpublished {
		if _, ok := referenced[filepath.Clean(p)]; ok {
			continue
		}
		_ = os.Remove(p)
	}
	w.unpublished = nil
}

func (w *V2EpochWriter) closeResources() {
	w.releaseOnce.Do(func() {
		w.closed = true
		if w.bodies != nil {
			w.bodies.abort()
		}
		if w.txInfos != nil {
			w.txInfos.abort()
		}
		if w.stateRoots != nil {
			w.stateRoots.abort()
		}
		if w.txCollect != nil {
			_ = w.txCollect.Close()
			w.txCollect = nil
		}
		w.f.v2BuildMu.Unlock()
	})
}

func publishVerifiedTransactionIndexRun(ancientDir string, result TransactionIndexBuildResult) error {
	expectedPath := TransactionIndexRunPath(ancientDir, result.StartBlock, result.EndBlock)
	if filepath.Clean(result.Path) != filepath.Clean(expectedPath) {
		return fmt.Errorf("transaction index publish: unexpected run path %s (want %s)", result.Path, expectedPath)
	}
	info, err := os.Stat(result.Path)
	if err != nil {
		return fmt.Errorf("transaction index publish: stat verified run: %w", err)
	}
	if uint64(info.Size()) != result.FileBytes {
		return fmt.Errorf("transaction index publish: verified run size %d != expected %d", info.Size(), result.FileBytes)
	}
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if errors.Is(err, os.ErrNotExist) {
		manifest = transactionIndexManifest{Version: transactionIndexManifestVersion}
	} else if err != nil {
		return err
	}
	if err := validateTransactionIndexManifest(manifest); err != nil {
		return err
	}
	expectedStart := manifest.TailBlock
	if len(manifest.Runs) > 0 {
		expectedStart = manifest.Runs[len(manifest.Runs)-1].EndBlock
	}
	if result.StartBlock != expectedStart || result.EndBlock <= result.StartBlock {
		return fmt.Errorf("transaction index publish: run range [%d,%d) does not continue at %d", result.StartBlock, result.EndBlock, expectedStart)
	}
	manifest.Runs = append(manifest.Runs, transactionIndexManifestRunForResult(result))
	return writeTransactionIndexManifest(base, manifest)
}

func transactionIndexManifestReferencesPath(ancientDir, path string) bool {
	base := filepath.Join(ancientDir, transactionIndexDirectoryName)
	manifest, err := readTransactionIndexManifest(base)
	if err != nil {
		return false
	}
	want := filepath.Base(path)
	for _, run := range manifest.Runs {
		if run.File == want {
			return true
		}
	}
	return false
}

func verifyV2SegmentWithBoundarySpotChecks(ctx context.Context, path, kind string, start, count uint64, frameBlocks uint32, checkIdx [3]uint64, wantRecords [3][]byte) error {
	if err := verifyV2SegmentFileRangeIntegrity(ctx, path, kind, start, count, frameBlocks, start, start+count, false, false, nil); err != nil {
		return fmt.Errorf("verify ancient V2 %s segment %d integrity: %w", kind, start, err)
	}
	reader, err := openV2Segment(path, kind)
	if err != nil {
		return fmt.Errorf("reopen ancient V2 %s segment %d for spot check: %w", kind, start, err)
	}
	store := newV2Store("")
	store.segments[kind] = []*v2SegmentReader{reader}
	decoder, err := newV2DecoderForSegments(store.segments)
	if err != nil {
		_ = store.Close()
		return err
	}
	store.decoder = decoder
	defer store.Close()

	for i, number := range checkIdx {
		got, err := store.read(kind, number)
		if err != nil {
			return fmt.Errorf("spot-check ancient V2 %s[%d]: %w", kind, number, err)
		}
		if !bytes.Equal(got, wantRecords[i]) {
			return fmt.Errorf("spot-check ancient V2 %s[%d] payload mismatch (got %d bytes, want %d bytes)", kind, number, len(got), len(wantRecords[i]))
		}
	}
	return nil
}

// ReconcileUnresolvedV2Publication recovers an in-process durable V2 manifest
// or tail publication that failed before live freezer store installation (for
// example, when V2 manifest publication succeeded and fused tx-index publish
// failed, leaving v2PublishPending == true while live V2Coverage == live
// TransactionIndexCoverage). Returns (true, nil) if live freezer state was
// reconciled forward, (false, nil) if no unresolved publication remained, or a
// non-nil error if the on-disk state is unrecoverable.
func (f *Freezer) ReconcileUnresolvedV2Publication(ctx context.Context) (bool, error) {
	if f == nil {
		return false, errClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if !f.hasUnresolvedV2Publication() {
		return false, nil
	}

	f.v2BuildMu.Lock()
	defer f.v2BuildMu.Unlock()

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if !f.hasUnresolvedV2Publication() {
		return false, nil
	}

	if pendActive, pendFrom, pendTo := f.getPendingTailAdvance(); pendActive {
		if err := f.AdvanceExpiredV2Range(pendFrom, pendTo); err != nil {
			return false, fmt.Errorf("ancient V2: reconcile pending tail advance [%d,%d): %w", pendFrom, pendTo, err)
		}
		return true, nil
	}

	f.tailMutation.Lock()
	defer f.tailMutation.Unlock()
	f.v2Migrate.Lock()
	defer f.v2Migrate.Unlock()
	f.writeLock.Lock()
	defer f.writeLock.Unlock()

	if err := f.withRecoveryCheckReadLock(true, nil); err != nil {
		return false, err
	}
	if f.readonly {
		return false, errReadOnly
	}
	if !f.hasUnresolvedV2Publication() {
		return false, nil
	}

	start := f.V2Coverage()
	installedTail := f.V2Tail()
	diskTail, durableCoverage, err := durableV2StateOnDisk(f.datadir)
	if err != nil {
		return false, fmt.Errorf("ancient V2: inspect unresolved publication on disk: %w", err)
	}
	if recorded := f.v2DurableCoverage.Load(); recorded > durableCoverage {
		durableCoverage = recorded
	}

	if durableCoverage <= start {
		if diskTail > installedTail {
			if diskTail > start {
				return false, fmt.Errorf("ancient V2: %w tail %d exceeds installed coverage %d", ErrUnresolvedV2Publication, diskTail, start)
			}
			_, newTail, _, expErr := f.expireV2TailLocked(diskTail)
			if expErr != nil {
				return false, fmt.Errorf("ancient V2: reconcile pending tail expiry to %d: %w", diskTail, expErr)
			}
			return newTail > installedTail, nil
		}
		f.clearPendingV2Publication()
		return false, nil
	}

	end, recovered, err := f.recoverPublishedDirectV2(V2MigrationOptions{
		SegmentBlocks: durableCoverage - start,
		SourceHead:    durableCoverage,
		Tables:        f.sortedTableNames(),
	}, start)
	if err != nil {
		return false, fmt.Errorf("ancient V2: reconcile unresolved publication [%d,%d): %w", start, durableCoverage, err)
	}
	if recovered {
		f.mutationGeneration.Add(1)
	}
	return recovered && end > start, nil
}
