// Package archivejournal implements a durable, CRC32C-framed, dual-stream
// append-only journal for StateDomainChange+StateTxRange (state/) and
// CallTraceBlockRecord (calltrace/) that completely retires history/ Pebble.
//
// Durability invariant (hooked at blockbuffer.FlushUpTo):
//
//  1. AppendBlockFrames appends encoded block frames to active extent(s).
//  2. Sync() durably fdatasyncs active extent FDs (plus fsyncs the journal
//     directory whenever a new extent file was created) STRICTLY BEFORE the
//     chaindata/ Pebble batch commits.
//  3. PublishAppended() exposes appended frames atomically under flushMu.
//  4. On crash, Recover(durableHeadNum, coldStateCovered, coldCallTraceCovered)
//     validates CRCs, O(1)-ftruncates any torn/uncommitted tail > durableHeadNum,
//     unlinks already-coldified extents <= coldCovered, and fails closed on any
//     committed corruption or missing gap.
//  5. After manifest.json v4 publishes cold V7+V13 / .cti outputs, Reclaim*UpTo
//     unlinks covered extents in O(1) via refcount-deferred os.Remove.
package archivejournal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// StateSealLimits bounds a single sealed StateJournal extent across five
// orthogonal dimensions so peak V7+V13 builder RAM stays <=1.0 GiB even on
// multi-MB mainnet #25M-#35M drax-0 blocks.
type StateSealLimits struct {
	MaxBlocks           uint64
	MaxTxNums           uint64
	MaxLogicalPrevBytes uint64
	MaxRecords          uint64
	MaxFileBytes        int64
}

func DefaultBulkStateSealLimits() StateSealLimits {
	return StateSealLimits{
		MaxBlocks:           16_384,
		MaxTxNums:           390_625,
		MaxLogicalPrevBytes: 256 << 20,
		MaxRecords:          4_000_000,
		MaxFileBytes:        256 << 20,
	}
}

func DefaultLiveTipStateSealLimits() StateSealLimits {
	return StateSealLimits{
		MaxBlocks:           512,
		MaxTxNums:           390_625,
		MaxLogicalPrevBytes: 64 << 20,
		MaxRecords:          250_000,
		MaxFileBytes:        64 << 20,
	}
}

// Config configures a dual-stream Archive Journal.
type Config struct {
	Dir                      string
	StateEnabled             bool
	CallTracesEnabled        bool
	BulkStateLimits          StateSealLimits
	LiveTipStateLimits       StateSealLimits
	LiveTipActiveIndexMax    int64
	MaxSealedIndexBytes      int64
	MaxTotalSealedIndexBytes int64
	MaxOpenSealedFDs         int
	CallTraceEpochBlocks     uint64
	CallTraceTipChunkBlocks  uint64
	CallTraceTipIndexMax     int64
	CallTraceMaxExtentBytes  int64
	SyncActive               func() bool
}

func (c Config) withDefaults() Config {
	if c.BulkStateLimits == (StateSealLimits{}) {
		c.BulkStateLimits = DefaultBulkStateSealLimits()
	}
	if c.LiveTipStateLimits == (StateSealLimits{}) {
		c.LiveTipStateLimits = DefaultLiveTipStateSealLimits()
	}
	if c.LiveTipActiveIndexMax == 0 {
		c.LiveTipActiveIndexMax = 32 << 20
	}
	if c.MaxSealedIndexBytes == 0 {
		c.MaxSealedIndexBytes = DefaultMaxSealedIndexBytes
	}
	if c.MaxSealedIndexBytes > 0 && c.MaxTotalSealedIndexBytes == 0 {
		c.MaxTotalSealedIndexBytes = max(2*c.MaxSealedIndexBytes, DefaultMaxTotalSealedIndexBytes)
	}
	if c.MaxOpenSealedFDs <= 0 {
		c.MaxOpenSealedFDs = DefaultMaxOpenSealedFDs
	}
	if c.CallTraceEpochBlocks == 0 {
		c.CallTraceEpochBlocks = rawdb.CallTracePostingEpochBlocks
	}
	if c.CallTraceTipChunkBlocks == 0 {
		c.CallTraceTipChunkBlocks = 1024
	}
	if c.CallTraceTipIndexMax == 0 {
		c.CallTraceTipIndexMax = 32 << 20
	}
	if c.CallTraceMaxExtentBytes == 0 {
		c.CallTraceMaxExtentBytes = 256 << 20
	}
	return c
}

// ExtentMeta summarizes an immutable or published journal extent.
type ExtentMeta struct {
	Seq              uint64
	Kind             StreamKind
	EpochID          uint64
	FromBlock        uint64
	ToBlock          uint64
	FromTxNum        uint64
	ToTxNum          uint64
	RecordCount      uint64
	LogicalPrevBytes uint64
	FileBytes        int64
	DataEndOff       uint64
	Sealed           bool
	EpochComplete    bool
	Path             string
}

// ExtentHandle is a refcount-pinned, race-free handle to one journal extent.
// The underlying file cannot be closed or unlinked until Release() is called.
type ExtentHandle struct {
	meta     ExtentMeta
	file     extentFile
	blockDir []BlockMeta
	release  func() error
	released atomic.Bool
	pinMu    sync.Mutex
	pinnedFD bool
	pinnedRF *os.File
}

func (h *ExtentHandle) Meta() ExtentMeta {
	if h == nil {
		return ExtentMeta{}
	}
	return h.meta
}

// File returns the read-only *os.File backing a disk extent (nil for OpenMemory).
// Calling File lazily reopens and pins a sealed extent's read FD against LRU
// eviction until Release() is called.
func (h *ExtentHandle) File() *os.File {
	if h == nil || h.file == nil {
		return nil
	}
	h.pinMu.Lock()
	defer h.pinMu.Unlock()
	if h.released.Load() {
		return nil
	}
	if h.pinnedFD {
		return h.pinnedRF
	}
	rf, err := h.file.PinReadFD()
	if err != nil || rf == nil {
		return nil
	}
	h.pinnedFD = true
	h.pinnedRF = rf
	return rf
}

// ReaderAt returns an io.ReaderAt covering the entire extent (disk or memory).
func (h *ExtentHandle) ReaderAt() io.ReaderAt {
	if h == nil {
		return nil
	}
	return h.file
}

// NewDataSectionReader returns an *io.SectionReader spanning the exact frame
// payload region [ExtentHeaderSize, DataEndOff) for sequential coldification.
func (h *ExtentHandle) NewDataSectionReader() *io.SectionReader {
	if h == nil || h.file == nil || h.meta.DataEndOff <= ExtentHeaderSize {
		return io.NewSectionReader(emptyReaderAt{}, 0, 0)
	}
	return io.NewSectionReader(h.file, ExtentHeaderSize, int64(h.meta.DataEndOff-ExtentHeaderSize))
}

func (h *ExtentHandle) BlockDir() []BlockMeta {
	if h == nil {
		return nil
	}
	return h.blockDir
}

// Release decrements the extent refcount; idempotent so double-release is safe.
func (h *ExtentHandle) Release() {
	if h == nil || !h.released.CompareAndSwap(false, true) {
		return
	}
	h.pinMu.Lock()
	if h.pinnedFD && h.file != nil {
		h.file.UnpinReadFD()
		h.pinnedFD = false
		h.pinnedRF = nil
	}
	h.pinMu.Unlock()
	if h.release != nil {
		_ = h.release()
	}
}

type emptyReaderAt struct{}

func (emptyReaderAt) ReadAt([]byte, int64) (int, error) { return 0, io.EOF }

// FlushedBlockFrames carries one block's pre-encoded State and/or CallTrace
// frames handed off by blockbuffer.FlushUpTo.
type FlushedBlockFrames struct {
	BlockNum       uint64
	StateFrame     []byte
	CallTraceFrame []byte
}

// Journal coordinates the StateHistory and CallTraces append-only journal streams.
type Journal struct {
	recoveryErr   atomic.Pointer[error]
	cfg           Config
	fs            journalFS
	state         *stateStream
	callTrace     *callTraceStream
	bulkSyncDepth atomic.Int32
}

// PushBulkSyncMode forces bulk-sync limits (BulkStateLimits, no live-tip active
// index / .ctip chunk building) until the returned restore callback is called.
// Safe for concurrent and nested calls; used by offline full replay paths.
func (j *Journal) PushBulkSyncMode() func() {
	if j == nil {
		return func() {}
	}
	j.bulkSyncDepth.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			j.bulkSyncDepth.Add(-1)
		})
	}
}

// HasCallTraceData reports whether any CallTrace extent files (.cjrn) currently
// exist in the journal's calltrace directory without mutating on-disk state.
func (j *Journal) HasCallTraceData() (bool, error) {
	if j == nil || j.callTrace == nil {
		return false, nil
	}
	names, err := j.fs.listFiles(j.callTrace.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	for _, name := range names {
		if isCallTraceExtentFileName(name) {
			return true, nil
		}
	}
	return false, nil
}

// Open opens or initializes an on-disk dual-stream Archive Journal at cfg.Dir.
func Open(cfg Config) (*Journal, error) {
	if cfg.Dir == "" {
		return nil, errors.New("archivejournal: Dir is required")
	}
	cfg = cfg.withDefaults()
	j, err := openWithFS(cfg, newDiskFS(cfg.MaxOpenSealedFDs))
	if err != nil {
		return nil, err
	}
	for _, dir := range []string{cfg.Dir, filepath.Dir(filepath.Clean(cfg.Dir))} {
		if err := j.fs.syncDir(dir); err != nil {
			_ = j.Close()
			return nil, err
		}
	}
	return j, nil
}

// OpenSealedFDCount returns the number of currently open read-only FDs held by
// the sealed extent LRU cache (0 for OpenMemory).
func (j *Journal) OpenSealedFDCount() int {
	if j == nil || j.fs == nil {
		return 0
	}
	return j.fs.openSealedFDCount()
}

// TipIndexWriteErrors returns the count of non-fatal live-tip .ctip index
// flush errors degraded cleanly to raw .cjrn scans during PublishAppended.
func (j *Journal) TipIndexWriteErrors() uint64 {
	if j == nil || j.callTrace == nil || j.callTrace.tipIdx == nil {
		return 0
	}
	return j.callTrace.tipIdx.WriteErrors()
}

// OpenMemory creates a hermetic in-memory Archive Journal running the exact
// same framing, CRC, sealing, recovery, indexing, and reclamation logic.
func OpenMemory(cfg Config) (*Journal, error) {
	if cfg.Dir == "" {
		cfg.Dir = "/memjournal"
	}
	return openWithFS(cfg, newMemFS())
}

func openWithFS(cfg Config, fs journalFS) (*Journal, error) {
	cfg = cfg.withDefaults()
	if err := fs.ensureDir(cfg.Dir); err != nil {
		return nil, err
	}
	j := &Journal{cfg: cfg, fs: fs}
	userSyncActive := cfg.SyncActive
	streamCfg := cfg
	streamCfg.SyncActive = func() bool {
		return j.bulkSyncDepth.Load() > 0 || (userSyncActive != nil && userSyncActive())
	}
	if cfg.StateEnabled {
		st, err := newStateStream(fs, filepath.Join(cfg.Dir, "state"), streamCfg)
		if err != nil {
			return nil, err
		}
		j.state = st
	}
	if cfg.CallTracesEnabled {
		ct, err := newCallTraceStream(fs, filepath.Join(cfg.Dir, "calltrace"), streamCfg)
		if err != nil {
			if j.state != nil {
				_ = j.state.Close()
			}
			return nil, err
		}
		j.callTrace = ct
	}
	return j, nil
}

// Recover reconciles on-disk journal extents with durable chaindata/ StageFinish
// and cold manifest coverage on startup.
func (j *Journal) Recover(durableHeadNum, coldStateCovered, coldCallTraceCovered uint64) (err error) {
	if j == nil {
		return nil
	}
	defer func() {
		if err != nil {
			j.latchRecovery(err)
		}
	}()
	if j.state != nil {
		if err := j.state.Recover(durableHeadNum, coldStateCovered); err != nil {
			return err
		}
	}
	if j.callTrace != nil {
		if err := j.callTrace.Recover(durableHeadNum, coldCallTraceCovered); err != nil {
			return err
		}
		if j.state != nil && durableHeadNum > max(coldStateCovered, coldCallTraceCovered) {
			hash, ok, err := j.CallTraceTerminalBlockHash(durableHeadNum)
			if err != nil {
				return err
			}
			v, release := j.PinStateView(durableHeadNum)
			defer release()
			tr, found, err := v.ReadStateTxRange(durableHeadNum)
			if err != nil {
				return err
			}
			if !ok || !found || hash != tr.BlockHash {
				return fmt.Errorf("%w: terminal block hash disagreement at %d", ErrCorruptFrame, durableHeadNum)
			}
		}
	}
	j.recoveryErr.Store(nil)
	return nil
}

// AppendBlockFrames validates and appends a contiguous batch of pre-encoded
// block frames across all enabled streams atomically (validation runs across
// both streams before mutating either stream).
// Callers MUST follow with Sync() (before chaindata commit) and PublishAppended().
func (j *Journal) AppendBlockFrames(blocks []FlushedBlockFrames) error {
	if j == nil || len(blocks) == 0 {
		return nil
	}
	var (
		stateFrames   [][]byte
		stateBlockNum []uint64
		ctFrames      [][]byte
		ctBlockNum    []uint64
	)
	if j.state != nil {
		stateFrames = make([][]byte, 0, len(blocks))
		stateBlockNum = make([]uint64, 0, len(blocks))
		for _, b := range blocks {
			if len(b.StateFrame) > 0 {
				stateFrames = append(stateFrames, b.StateFrame)
				stateBlockNum = append(stateBlockNum, b.BlockNum)
			}
		}
	}
	if j.callTrace != nil {
		ctFrames = make([][]byte, 0, len(blocks))
		ctBlockNum = make([]uint64, 0, len(blocks))
		for _, b := range blocks {
			if len(b.CallTraceFrame) > 0 {
				ctFrames = append(ctFrames, b.CallTraceFrame)
				ctBlockNum = append(ctBlockNum, b.BlockNum)
			}
		}
	}

	// Acquire stream write locks in canonical order (state -> callTrace) so both
	// streams are validated before either file is mutated.
	if j.state != nil && len(stateFrames) > 0 {
		j.state.writeMu.Lock()
		defer j.state.writeMu.Unlock()
	}
	if j.callTrace != nil && len(ctFrames) > 0 {
		j.callTrace.writeMu.Lock()
		defer j.callTrace.writeMu.Unlock()
	}

	if err := j.recoveryErr.Load(); err != nil {
		return *err
	}
	var (
		parsedState []parsedStateFrame
		parsedCT    []parsedCallTraceFrame
		stateReplay bool
		ctReplay    bool
		err         error
	)
	if j.state != nil && len(stateFrames) > 0 {
		parsedState, stateReplay, err = j.state.validateFramesOrIdempotentReplayLocked(stateFrames)
		if err != nil {
			return err
		}
		for i, pf := range parsedState {
			if pf.hdr.BlockNum != stateBlockNum[i] {
				return fmt.Errorf("%w: FlushedBlockFrames.BlockNum %d != state frame block %d", ErrCorruptFrame, stateBlockNum[i], pf.hdr.BlockNum)
			}
		}
	}
	if j.callTrace != nil && len(ctFrames) > 0 {
		parsedCT, ctReplay, err = j.callTrace.validateFramesOrIdempotentReplayLocked(ctFrames)
		if err != nil {
			return err
		}
		for i, pf := range parsedCT {
			if pf.hdr.BlockNum != ctBlockNum[i] {
				return fmt.Errorf("%w: FlushedBlockFrames.BlockNum %d != calltrace frame block %d", ErrCorruptFrame, ctBlockNum[i], pf.hdr.BlockNum)
			}
		}
	}
	// Both parsed lists are ordered, but either stream can omit blocks.
	for i, k := 0, 0; i < len(parsedState) && k < len(parsedCT); {
		a, b := parsedState[i].hdr, parsedCT[k].hdr
		switch {
		case a.BlockNum < b.BlockNum:
			i++
		case b.BlockNum < a.BlockNum:
			k++
		case a.BlockHash != b.BlockHash:
			return fmt.Errorf("%w: state/calltrace block hash mismatch at %d", ErrCorruptFrame, a.BlockNum)
		default:
			i++
			k++
		}
	}
	// If one stream is disabled its frames bypass the normal parser.
	if j.state == nil || j.callTrace == nil {
		for _, b := range blocks {
			if len(b.StateFrame) == 0 || len(b.CallTraceFrame) == 0 {
				continue
			}
			sh, err := DecodeStateFrameHeader(b.StateFrame)
			if err != nil {
				return err
			}
			ch, err := DecodeCallTraceFrameHeader(b.CallTraceFrame)
			if err != nil {
				return err
			}
			if sh.BlockHash != ch.BlockHash {
				return fmt.Errorf("%w: state/calltrace block hash mismatch at %d", ErrCorruptFrame, b.BlockNum)
			}
		}
	}
	if len(stateFrames) > 0 && len(ctFrames) > 0 && stateReplay != ctReplay {
		return fmt.Errorf("%w: asymmetric tail replay across state (%v) and calltrace (%v) streams", ErrNonMonotonicBlock, stateReplay, ctReplay)
	}
	if (len(stateFrames) == 0 || stateReplay) && (len(ctFrames) == 0 || ctReplay) {
		return nil
	}

	var (
		stateCP    stateWriteCheckpoint
		hasStateCP bool
		ctCP       callTraceWriteCheckpoint
		hasCTCP    bool
	)
	if j.state != nil && len(parsedState) > 0 {
		stateCP = j.state.snapshotWriteCheckpointLocked()
		hasStateCP = true
	}
	if j.callTrace != nil && len(parsedCT) > 0 {
		ctCP = j.callTrace.snapshotWriteCheckpointLocked()
		hasCTCP = true
	}

	if hasStateCP {
		if err := j.state.writeValidatedFramesLocked(parsedState); err != nil {
			return errors.Join(err, j.latchRecovery(j.state.rollbackToCheckpointLocked(stateCP)))
		}
	}
	if hasCTCP {
		if err := j.callTrace.writeValidatedFramesLocked(parsedCT); err != nil {
			rb := j.callTrace.rollbackToCheckpointLocked(ctCP)
			if hasStateCP {
				rb = errors.Join(rb, j.state.rollbackToCheckpointLocked(stateCP))
			}
			return errors.Join(err, j.latchRecovery(rb))
		}
	}
	return nil
}

// RollbackUnpublished atomically rewinds all unpublished writes across both
// streams back to the last PublishAppended boundary (truncating modified active
// extents and unlinking any newly created unpublished extents). Intended for
// blockbuffer.FlushUpTo to call if chaindata batch.Write() fails after Sync().
func (j *Journal) RollbackUnpublished() error {
	if j == nil {
		return nil
	}
	if err := j.recoveryErr.Load(); err != nil {
		return *err
	}
	if j.state != nil {
		j.state.writeMu.Lock()
		defer j.state.writeMu.Unlock()
	}
	if j.callTrace != nil {
		j.callTrace.writeMu.Lock()
		defer j.callTrace.writeMu.Unlock()
	}
	var err error
	if j.state != nil {
		err = errors.Join(err, j.state.rollbackUnpublishedLocked())
	}
	if j.callTrace != nil {
		err = errors.Join(err, j.callTrace.rollbackUnpublishedLocked())
	}
	return j.latchRecovery(err)
}

// Sync durably fdatasyncs all dirty extents and fsyncs journal directories on
// extent creation. Must complete strictly before chaindata/ Pebble batch commit.
func (j *Journal) Sync() error {
	if j == nil {
		return nil
	}
	if err := j.recoveryErr.Load(); err != nil {
		return *err
	}
	if j.state != nil {
		if err := j.state.Sync(); err != nil {
			return err
		}
	}
	if j.callTrace != nil {
		if err := j.callTrace.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// PublishAppended makes synced frames visible to concurrent readers and
// cold-builder lanes. Must be called after Sync().
func (j *Journal) PublishAppended() error {
	if j == nil {
		return nil
	}
	if err := j.recoveryErr.Load(); err != nil {
		return *err
	}
	if j.state != nil {
		if err := j.state.PublishAppended(); err != nil {
			return err
		}
	}
	if j.callTrace != nil {
		if err := j.callTrace.PublishAppended(); err != nil {
			return err
		}
	}
	return nil
}

// SealActiveStateIfNonEmpty seals the active state extent for live-tip micro-V7
// coldification and returns a pinned ExtentHandle.
func (j *Journal) SealActiveStateIfNonEmpty() (*ExtentHandle, bool, error) {
	if j == nil || j.state == nil {
		return nil, false, nil
	}
	return j.state.SealActiveIfNonEmpty()
}

// TruncateTo rewinds both streams to height (inclusive) for incremental RestartSyncFromHeight.
func (j *Journal) TruncateTo(height uint64) error {
	if j == nil {
		return nil
	}
	return j.truncateStreams(height)
}

// Reset removes all journal extents and tip chunks for full genesis replay.
func (j *Journal) Reset() error {
	if j == nil {
		return nil
	}
	var err error
	if j.state != nil {
		err = errors.Join(err, j.state.Reset())
	}
	if j.callTrace != nil {
		err = errors.Join(err, j.callTrace.Reset())
	} else {
		err = errors.Join(err, trimDormantCallTraces(j.fs, j.cfg.Dir, 0, true))
	}
	if err == nil {
		j.recoveryErr.Store(nil)
	}
	return j.latchRecovery(err)
}

func (j *Journal) Close() error {
	if j == nil {
		return nil
	}
	var err error
	if j.state != nil {
		err = errors.Join(err, j.state.Close())
	}
	if j.callTrace != nil {
		err = errors.Join(err, j.callTrace.Close())
	}
	return err
}

// StateJournalBacklog returns O(1) lock-free (drainableBytes, readySteps)
// counting ONLY published sealed uncoldified state extents.
func (j *Journal) StateJournalBacklog() (drainableBytes, readySteps uint64) {
	if j == nil || j.state == nil {
		return 0, 0
	}
	return j.state.Backlog()
}

// CallTraceJournalBacklog returns O(1) lock-free (drainableBytes, readyEpochs)
// counting ONLY complete sealed 65,536-block epochs.
func (j *Journal) CallTraceJournalBacklog() (drainableBytes, readyEpochs uint64) {
	if j == nil || j.callTrace == nil {
		return 0, 0
	}
	return j.callTrace.Backlog()
}

// NextSealedStateExtent returns a refcount-pinned handle to the oldest sealed
// uncoldified state extent.
func (j *Journal) NextSealedStateExtent() (*ExtentHandle, bool) {
	if j == nil || j.state == nil {
		return nil, false
	}
	return j.state.NextSealedExtent()
}

// SealedStateExtents returns pinned handles for all sealed uncoldified state extents.
func (j *Journal) SealedStateExtents() []*ExtentHandle {
	if j == nil || j.state == nil {
		return nil
	}
	return j.state.SealedExtents()
}

// ReclaimStateUpTo unlinks all published sealed state extents with ToBlock <= toBlock
// (deferring os.Remove until refcount hits 0).
func (j *Journal) ReclaimStateUpTo(toBlock uint64) (removed int, bytesFreed uint64, err error) {
	if j == nil || j.state == nil {
		return 0, 0, nil
	}
	return j.state.ReclaimUpTo(toBlock)
}

// NextSealedCallTraceEpoch returns pinned handles for all extents of the oldest
// complete sealed 65,536-block CallTrace epoch.
func (j *Journal) NextSealedCallTraceEpoch() (epoch uint64, extents []*ExtentHandle, ok bool) {
	if j == nil || j.callTrace == nil {
		return 0, nil, false
	}
	return j.callTrace.NextSealedEpoch()
}

// ReclaimCallTraceUpTo unlinks all sealed CallTrace extents and tip chunks <= toBlock.
func (j *Journal) ReclaimCallTraceUpTo(toBlock uint64) (removed int, bytesFreed uint64, err error) {
	if j == nil || j.callTrace == nil {
		return 0, 0, nil
	}
	return j.callTrace.ReclaimUpTo(toBlock)
}

// PinStateView captures a refcount-pinned read view over StateJournal <= maxBlock.
func (j *Journal) PinStateView(maxBlock uint64) (*StateView, func()) {
	if j == nil || j.state == nil {
		return &StateView{}, func() {}
	}
	return j.state.PinView(maxBlock)
}

// PinCallTraceView captures a refcount-pinned read view over CallTraceJournal <= maxBlock.
func (j *Journal) PinCallTraceView(maxBlock uint64) (*CallTraceView, func()) {
	if j == nil || j.callTrace == nil {
		return &CallTraceView{}, func() {}
	}
	return j.callTrace.PinView(maxBlock)
}

func (j *Journal) latchRecovery(err error) error {
	if err != nil {
		err = fmt.Errorf("archivejournal: recovery required: %w", err)
		j.recoveryErr.CompareAndSwap(nil, &err)
	}
	return err
}

// CallTraceTerminalBlockHash reads and verifies the published frame at
// blockNum so callers can authenticate the journal against canonical HEAD.
func (j *Journal) CallTraceTerminalBlockHash(blockNum uint64) (common.Hash, bool, error) {
	if j == nil || j.callTrace == nil {
		return common.Hash{}, false, nil
	}
	view, release := j.PinCallTraceView(blockNum)
	defer release()
	hdr, _, ok, err := view.ReadBlock(blockNum)
	return hdr.BlockHash, ok, err
}
