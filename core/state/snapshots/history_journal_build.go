package snapshots

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
)

const (
	// DefaultV7JournalInlinePrevMaxBytes places small Prev values (32B storage
	// slots, ~120B account payloads) into a bounded pointer-free arena during the
	// single sequential extent scan, eliminating millions of small pread syscalls
	// while keeping multi-MB drax-0 blobs strictly in-place in the .sjrn file.
	DefaultV7JournalInlinePrevMaxBytes = 256

	// DefaultV7JournalSmallPrevArenaCap hard-caps the inline Prev arena at
	// 256 MiB so worst-case descriptor-sort peak RAM stays <= 1.0 GiB inside the
	// 1.5 GiB LaneStateHistory budget.
	DefaultV7JournalSmallPrevArenaCap = 256 << 20

	// DefaultV7JournalKeyArenaCap hard-caps the unique logical-key interner
	// arena at 256 MiB using fixed 4 MiB slabs (zero full-arena reallocation
	// copies) so worst-case peak RAM stays strictly bounded inside LaneStateHistory.
	DefaultV7JournalKeyArenaCap = 256 << 20

	v7ArenaSlabBytes                = 4 << 20
	v7JournalScanScratchBytes       = 64 << 10
	v7JournalMaxRetainedReadBufSize = 8 << 20
	v7PagePipePoolMaxCap            = 1 << 20

	v7DescFlagPrevExists uint32 = 1 << 0
	v7DescFlagInlinePrev uint32 = 1 << 1
)

// V7JournalBuildStats captures memory-placement and output metrics from a
// single-pass descriptor-sort V7+V13 build over a sealed Archive Journal extent.
type V7JournalBuildStats struct {
	FromBlock        uint64
	ToBlock          uint64
	FromTxNum        uint64
	ToTxNum          uint64
	TxRangeCount     uint64
	RecordCount      uint64
	KeyCount         uint64
	InlinePrevCount  uint64
	InlinePrevBytes  uint64
	InPlacePrevCount uint64
	InPlacePrevBytes uint64
	SegSize          uint64
	AccSize          uint64
}

type v7JournalBuildConfig struct {
	relPath            string
	aggregationSteps   uint64
	useBetterSet       bool
	useBetter          bool
	inlinePrevMaxBytes int
	inlinePrevMaxSet   bool
	smallPrevArenaCap  int
	smallPrevCapSet    bool
	keyArenaCap        int
	keyArenaCapSet     bool
	stats              *V7JournalBuildStats
}

// V7JournalBuildOption customizes BuildV7HistoryFromJournalExtent.
type V7JournalBuildOption func(*v7JournalBuildConfig)

// WithV7JournalRelPath overrides the default history/<dataset>-<from>-<to>.seg
// base path (before content-addressed SHA-256 suffixing).
func WithV7JournalRelPath(relPath string) V7JournalBuildOption {
	return func(c *v7JournalBuildConfig) {
		c.relPath = relPath
	}
}

// WithV7JournalAggregationSteps sets SegmentRef.AggregationSteps (defaults to 1).
func WithV7JournalAggregationSteps(steps uint64) V7JournalBuildOption {
	return func(c *v7JournalBuildConfig) {
		c.aggregationSteps = steps
	}
}

// WithV7JournalUseBetterCompression explicitly selects Zstd SpeedBetterCompression
// (true) or SpeedDefault (false). By default, steps >= 16 uses better compression.
func WithV7JournalUseBetterCompression(useBetter bool) V7JournalBuildOption {
	return func(c *v7JournalBuildConfig) {
		c.useBetterSet = true
		c.useBetter = useBetter
	}
}

// WithV7JournalInlinePrevMaxBytes overrides the small-Prev inline threshold.
// Setting 0 keeps every non-empty Prev strictly in-place in the journal extent.
func WithV7JournalInlinePrevMaxBytes(maxBytes int) V7JournalBuildOption {
	return func(c *v7JournalBuildConfig) {
		c.inlinePrevMaxSet = true
		c.inlinePrevMaxBytes = max(0, maxBytes)
	}
}

// WithV7JournalSmallPrevArenaCap overrides the total inline Prev arena cap.
func WithV7JournalSmallPrevArenaCap(capBytes int) V7JournalBuildOption {
	return func(c *v7JournalBuildConfig) {
		c.smallPrevCapSet = true
		c.smallPrevArenaCap = max(0, capBytes)
	}
}

// WithV7JournalKeyArenaCap overrides the total logical-key interner arena cap.
func WithV7JournalKeyArenaCap(capBytes int) V7JournalBuildOption {
	return func(c *v7JournalBuildConfig) {
		c.keyArenaCapSet = true
		c.keyArenaCap = max(0, capBytes)
	}
}

// WithV7JournalStats populates out with placement and size diagnostics on success.
func WithV7JournalStats(out *V7JournalBuildStats) V7JournalBuildOption {
	return func(c *v7JournalBuildConfig) {
		c.stats = out
	}
}

// v7KeyEntry is a 16-byte pointer-free interned key descriptor referencing
// contiguous unique logical keys inside fixed-size slabs of v7KeyArenaInterner.
type v7KeyEntry struct {
	off    uint32
	length uint16
	slab   uint16
	count  uint32
	hash   uint32
}

// v7RecordDesc is a 32-byte pointer-free record descriptor referencing either
// smallPrevArena (when v7DescFlagInlinePrev is set) or the raw uncompressed Prev
// bytes in-place inside the sealed .sjrn extent file.
type v7RecordDesc struct {
	keyID    uint32 // internID
	txSubSeq uint32 // dense 0-based per-tx ordinal
	txNum    uint64
	dataOff  uint64 // packed (slabIdx<<32 | slabOff) for inline, or .sjrn file offset in-place
	prevLen  uint32
	flags    uint32 // bit 0 = prevExists, bit 1 = inlinePrev
}

type v7KeyArenaInterner struct {
	slabs         [][]byte
	slabSize      int
	maxArenaBytes int
	totalBytes    int
	entries       []v7KeyEntry
	table         []uint32 // open-addressing slots storing internID + 1 (0 = empty)
	mask          uint32
}

func newV7KeyArenaInterner(estKeys int, maxArenaBytes int) *v7KeyArenaInterner {
	if maxArenaBytes <= 0 {
		maxArenaBytes = DefaultV7JournalKeyArenaCap
	}
	slots := 1024
	for slots*6 < estKeys*10 {
		slots <<= 1
	}
	slabSize := min(v7ArenaSlabBytes, max(4096, maxArenaBytes))
	initSlabCap := min(slabSize, max(4096, estKeys*48))
	return &v7KeyArenaInterner{
		slabs:         [][]byte{make([]byte, 0, initSlabCap)},
		slabSize:      slabSize,
		maxArenaBytes: maxArenaBytes,
		entries:       make([]v7KeyEntry, 0, max(256, estKeys)),
		table:         make([]uint32, slots),
		mask:          uint32(slots - 1),
	}
}

func (in *v7KeyArenaInterner) grow() error {
	newCap := len(in.table) * 2
	if newCap <= len(in.table) || uint64(newCap) > math.MaxUint32 {
		return errors.New("snapshots: V7 key intern table overflow")
	}
	newTable := make([]uint32, newCap)
	newMask := uint32(newCap - 1)
	for i := range in.entries {
		slot := in.entries[i].hash & newMask
		for newTable[slot] != 0 {
			slot = (slot + 1) & newMask
		}
		newTable[slot] = uint32(i) + 1
	}
	in.table = newTable
	in.mask = newMask
	return nil
}

func (in *v7KeyArenaInterner) appendKeyBytes(key []byte) (slab uint16, off uint32, err error) {
	if in.totalBytes+len(key) > in.maxArenaBytes {
		return 0, 0, fmt.Errorf("snapshots: V7 key arena exceeded cap (%d bytes)", in.maxArenaBytes)
	}
	curIdx := len(in.slabs) - 1
	cur := in.slabs[curIdx]
	if len(cur)+len(key) > cap(cur) {
		// Grow initial undersized slab up to slabSize once, or allocate a fresh slab
		// so we never copy hundreds of MiB across the full arena.
		if len(in.slabs) == 1 && cap(cur) < in.slabSize && len(cur)+len(key) <= in.slabSize {
			nextCap := min(in.slabSize, max(cap(cur)*2, len(cur)+len(key)))
			grown := make([]byte, len(cur), nextCap)
			copy(grown, cur)
			in.slabs[0] = grown
			cur = grown
		} else {
			if len(in.slabs) >= math.MaxUint16 {
				return 0, 0, errors.New("snapshots: V7 key arena slab count exceeds uint16")
			}
			remCap := in.maxArenaBytes - in.totalBytes
			allocCap := min(max(in.slabSize, len(key)), remCap)
			cur = make([]byte, 0, allocCap)
			in.slabs = append(in.slabs, cur)
			curIdx = len(in.slabs) - 1
		}
	}
	off = uint32(len(cur))
	in.slabs[curIdx] = append(cur, key...)
	in.totalBytes += len(key)
	return uint16(curIdx), off, nil
}

func (in *v7KeyArenaInterner) intern(key []byte) (uint32, error) {
	if len(key) == 0 || len(key) > math.MaxUint16 {
		return 0, fmt.Errorf("snapshots: invalid V7 logical key length %d", len(key))
	}
	if len(in.entries)*10 >= len(in.table)*6 {
		if err := in.grow(); err != nil {
			return 0, err
		}
	}
	h := uint32(archivejournal.HashLogicalKey(key))
	slot := h & in.mask
	for {
		rawID := in.table[slot]
		if rawID == 0 {
			if _, _, _, _, _, err := archivejournal.DecodeLogicalKey(key); err != nil {
				return 0, fmt.Errorf("snapshots: invalid V7 logical key: %w", err)
			}
			if uint64(len(in.entries)) >= math.MaxUint32 {
				return 0, errors.New("snapshots: V7 unique key count exceeds uint32")
			}
			slab, off, err := in.appendKeyBytes(key)
			if err != nil {
				return 0, err
			}
			id := uint32(len(in.entries))
			in.entries = append(in.entries, v7KeyEntry{
				off:    off,
				length: uint16(len(key)),
				slab:   slab,
				count:  1,
				hash:   h,
			})
			in.table[slot] = id + 1
			return id, nil
		}
		id := rawID - 1
		e := &in.entries[id]
		if e.hash == h && int(e.length) == len(key) &&
			bytes.Equal(in.slabs[e.slab][e.off:e.off+uint32(e.length)], key) {
			if e.count == math.MaxUint32 {
				return 0, errors.New("snapshots: V7 per-key record count exceeds uint32")
			}
			e.count++
			return id, nil
		}
		slot = (slot + 1) & in.mask
	}
}

func (in *v7KeyArenaInterner) keySlice(internID uint32) []byte {
	e := in.entries[internID]
	return in.slabs[e.slab][e.off : e.off+uint32(e.length)]
}

// v7SlabArena stores small inline Prev payloads in fixed-size 4 MiB slabs
// strictly capped at maxBytes with zero slice-doubling full-arena copies.
type v7SlabArena struct {
	slabs      [][]byte
	slabSize   int
	maxBytes   int
	totalBytes int
}

func newV7SlabArena(maxBytes int) v7SlabArena {
	slabSize := min(v7ArenaSlabBytes, max(4096, maxBytes))
	return v7SlabArena{
		slabSize: slabSize,
		maxBytes: maxBytes,
	}
}

func (a *v7SlabArena) canFit(n int) bool {
	if n < 0 || a.maxBytes <= 0 {
		return false
	}
	if len(a.slabs) > 0 {
		cur := a.slabs[len(a.slabs)-1]
		if n <= cap(cur)-len(cur) {
			return true
		}
	}
	return n <= a.maxBytes-a.totalBytes
}

func (a *v7SlabArena) alloc(n int) (packedOff uint64, dst []byte) {
	var curIdx int
	if len(a.slabs) == 0 || len(a.slabs[len(a.slabs)-1])+n > cap(a.slabs[len(a.slabs)-1]) {
		rem := a.maxBytes - a.totalBytes
		allocCap := min(max(a.slabSize, n), rem)
		a.slabs = append(a.slabs, make([]byte, 0, allocCap))
		a.totalBytes += allocCap
	}
	curIdx = len(a.slabs) - 1
	cur := a.slabs[curIdx]
	start := len(cur)
	end := start + n
	a.slabs[curIdx] = cur[:end]

	return (uint64(curIdx) << 32) | uint64(start), a.slabs[curIdx][start:end]
}

func (a *v7SlabArena) slice(packedOff uint64, length uint32) []byte {
	slabIdx := packedOff >> 32
	start := uint32(packedOff)
	return a.slabs[slabIdx][start : start+length]
}

// mixHistoryV7RecordHashReader computes the exact same 128-bit SplitMix64
// digest as mixHistoryV7RecordHash while streaming prevLen bytes from r using
// scratch (whose length must be a non-zero multiple of 8 bytes) with zero heap
// allocations even for multi-MB drax-0 Prev values.
func mixHistoryV7RecordHashReader(
	keyID uint32,
	txNum uint64,
	txSubSeq uint32,
	prevExists bool,
	prevLen uint32,
	r io.Reader,
	scratch []byte,
) (uint64, uint64, error) {
	var flag uint64
	if prevExists {
		flag = 1
	}
	a := txNum ^ (uint64(keyID) * 0x9e3779b97f4a7c15) ^ (uint64(txSubSeq) * 0xbf58476d1ce4e5b9) ^ (flag << 63) ^ uint64(prevLen)
	b := (uint64(keyID) + 0x9e3779b97f4a7c15) ^ (txNum * 0x94d049bb133111eb) ^ (uint64(txSubSeq) * 0x517cc1b727220a95) ^ (flag * 0xd6e8feb86659fd93) ^ (uint64(prevLen) << 17)

	chunkMax := len(scratch) &^ 7
	if chunkMax == 0 {
		return 0, 0, errors.New("snapshots: V7 streaming hash scratch must be >= 8 bytes")
	}

	rem := int(prevLen)
	for rem > 0 {
		want := min(rem, chunkMax)
		if _, err := io.ReadFull(r, scratch[:want]); err != nil {
			return 0, 0, err
		}
		rem -= want
		i := 0
		for ; i+8 <= want; i += 8 {
			w := binary.LittleEndian.Uint64(scratch[i : i+8])
			a = (a ^ w) * 0xbf58476d1ce4e5b9
			a ^= a >> 27
			b = (b ^ (w + 0x9e3779b97f4a7c15)) * 0x94d049bb133111eb
			b ^= b >> 31
		}
		if i < want {
			// Because chunkMax is a multiple of 8, a partial 8-byte tail can
			// only happen on the final chunk when rem == 0.
			var tail uint64
			for shift := uint(0); i < want; i, shift = i+1, shift+8 {
				tail |= uint64(scratch[i]) << shift
			}
			a = (a ^ tail) * 0xbf58476d1ce4e5b9
			b = (b ^ (tail + 0x517cc1b727220a95)) * 0x94d049bb133111eb
		}
	}

	a = (a ^ (a >> 30)) * 0xbf58476d1ce4e5b9
	a = (a ^ (a >> 27)) * 0x94d049bb133111eb
	a ^= a >> 31

	b = (b ^ (b >> 30)) * 0x94d049bb133111eb
	b = (b ^ (b >> 27)) * 0xbf58476d1ce4e5b9
	b ^= b >> 31
	return a, b, nil
}

// BuildV7HistoryFromJournalExtent builds an immutable self-indexed V7 (.seg
// gtkcseg1) + V13 (.kv gtsdckv1) cold state-history pair directly from a sealed
// Archive Journal state extent using the single-pass descriptor-sort algorithm:
//
//  1. Single sequential extent scan via archivejournal.ScanStateExtentFrames
//     verifying every frame header & payload CRC32C while interning exact V7
//     logical keys into a pointer-free byte arena and keeping large Prev values
//     (e.g. #25M-#35M drax-0 up to 4.36 MiB) strictly in-place in the .sjrn file.
//  2. O(K log K) unique-key lexicographic sort + O(N) stable counting-scatter
//     (zero ETL scratch files, zero 7.72x value write expansion).
//  3. Zero-seek streaming V7+V13 emission with parallel cpuWorkers 256 KiB V7
//     Zstd page compression, producing byte-for-byte identical output to the
//     legacy DB V7+V13 builder.
func BuildV7HistoryFromJournalExtent(
	ctx context.Context,
	handle *archivejournal.ExtentHandle,
	dir string,
	cpuWorkers int,
	opts ...V7JournalBuildOption,
) ([]SegmentRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if handle == nil {
		return nil, errors.New("snapshots: nil archivejournal state extent handle")
	}
	if dir == "" {
		return nil, errors.New("snapshots: empty snapshot directory for V7 journal build")
	}
	meta := handle.Meta()
	if meta.Kind != archivejournal.StreamState {
		return nil, fmt.Errorf("snapshots: V7 history build requires state extent, got %s", meta.Kind)
	}
	if !meta.Sealed {
		return nil, fmt.Errorf("snapshots: V7 history build requires sealed state extent (seq=%d)", meta.Seq)
	}
	if meta.ToBlock < meta.FromBlock || meta.ToTxNum < meta.FromTxNum {
		return nil, fmt.Errorf("snapshots: invalid sealed state extent bounds blk=[%d,%d] tx=[%d,%d]",
			meta.FromBlock, meta.ToBlock, meta.FromTxNum, meta.ToTxNum)
	}
	if meta.DataEndOff <= archivejournal.ExtentHeaderSize {
		return nil, fmt.Errorf("snapshots: sealed state extent seq=%d has no block frames", meta.Seq)
	}
	readerAt := handle.ReaderAt()
	if readerAt == nil {
		return nil, fmt.Errorf("snapshots: sealed state extent seq=%d has nil ReaderAt", meta.Seq)
	}
	if meta.RecordCount > math.MaxUint32 {
		return nil, fmt.Errorf("snapshots: sealed state extent seq=%d record count %d exceeds uint32", meta.Seq, meta.RecordCount)
	}

	cfg := v7JournalBuildConfig{
		aggregationSteps:   1,
		inlinePrevMaxBytes: DefaultV7JournalInlinePrevMaxBytes,
		smallPrevArenaCap:  DefaultV7JournalSmallPrevArenaCap,
		keyArenaCap:        DefaultV7JournalKeyArenaCap,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.aggregationSteps == 0 {
		cfg.aggregationSteps = 1
	}
	useBetter := cfg.aggregationSteps >= 16
	if cfg.useBetterSet {
		useBetter = cfg.useBetter
	}
	if cpuWorkers <= 0 {
		cpuWorkers = 1
	}
	if cpuWorkers > maxIdleHistoryCompressionWorkers {
		cpuWorkers = maxIdleHistoryCompressionWorkers
	}

	relPath := cfg.relPath
	if relPath == "" {
		relPath = stateDomainChangeHistorySegmentPath(meta.FromTxNum, meta.ToTxNum)
	}
	if !isStateDomainChangeBinarySegmentPath(relPath) {
		return nil, fmt.Errorf("snapshots: V7 journal build requires binary .seg path, got %q", relPath)
	}

	// Pass 1: Single sequential scan over [ExtentHeaderSize, DataEndOff).
	estBlocks := len(handle.BlockDir())
	if estBlocks == 0 {
		estBlocks = int(min(meta.ToBlock-meta.FromBlock+1, 16384))
	}
	txRanges := make([]rawdb.StateTxRange, 0, estBlocks)
	estRecs := int(min(meta.RecordCount, 4_000_000))
	descs := make([]v7RecordDesc, 0, estRecs)
	estKeys := max(256, min(estRecs/2, 1_500_000))
	interner := newV7KeyArenaInterner(estKeys, cfg.keyArenaCap)
	smallPrevArena := newV7SlabArena(cfg.smallPrevArenaCap)

	var (
		scanScratch      = make([]byte, v7JournalScanScratchBytes)
		havePrevBlock    bool
		prevBlockNum     uint64
		havePrevTx       bool
		prevTx           uint64
		txSubSeq         uint32
		scanHashLo       uint64
		scanHashHi       uint64
		inlinePrevCount  uint64
		inlinePrevBytes  uint64
		inPlacePrevCount uint64
		inPlacePrevBytes uint64
	)

	sr := handle.NewDataSectionReader()
	br := bufio.NewReaderSize(sr, 1<<20)

	scanErr := archivejournal.ScanStateExtentFrames(
		br,
		archivejournal.ExtentHeaderSize,
		meta.DataEndOff,
		func(hdr archivejournal.StateFrameHeader, _ uint64) error {
			if len(txRanges)&1023 == 0 {
				if err := contextError(ctx); err != nil {
					return err
				}
			}
			if havePrevBlock {
				if hdr.BeginTxNum <= txRanges[len(txRanges)-1].EndTxNum {
					return fmt.Errorf("snapshots: overlapping state journal tx ranges at block %d", hdr.BlockNum)
				}
				if hdr.BlockNum != prevBlockNum+1 {
					return fmt.Errorf("snapshots: non-contiguous state journal block %d after %d", hdr.BlockNum, prevBlockNum)
				}
			} else if hdr.BlockNum != meta.FromBlock {
				return fmt.Errorf("snapshots: state journal first block %d != meta.FromBlock %d", hdr.BlockNum, meta.FromBlock)
			}
			if hdr.BeginTxNum < meta.FromTxNum || hdr.EndTxNum > meta.ToTxNum {
				return fmt.Errorf("snapshots: state journal block %d tx range [%d,%d] outside extent [%d,%d]",
					hdr.BlockNum, hdr.BeginTxNum, hdr.EndTxNum, meta.FromTxNum, meta.ToTxNum)
			}
			txRanges = append(txRanges, rawdb.StateTxRange{
				BlockNum:   hdr.BlockNum,
				BlockHash:  hdr.BlockHash,
				BeginTxNum: hdr.BeginTxNum,
				EndTxNum:   hdr.EndTxNum,
			})
			prevBlockNum = hdr.BlockNum
			havePrevBlock = true
			return nil
		},
		func(hdr archivejournal.StateFrameHeader, txNum, _ uint64, logicalKey []byte, prevExists bool, prevFileOff uint64, prevLen uint32, prevReader io.Reader) error {
			if len(descs)&4095 == 0 {
				if err := contextError(ctx); err != nil {
					return err
				}
			}
			if txNum < meta.FromTxNum || txNum > meta.ToTxNum {
				return fmt.Errorf("snapshots: state journal tx %d outside extent range [%d,%d]", txNum, meta.FromTxNum, meta.ToTxNum)
			}
			if !prevExists && prevLen != 0 {
				return fmt.Errorf("snapshots: state journal block %d tx %d has non-empty Prev with PrevExists=false", hdr.BlockNum, txNum)
			}
			if uint64(len(descs)) >= math.MaxUint32 {
				return errors.New("snapshots: V7 journal build exceeds uint32 record count")
			}

			if !havePrevTx || txNum != prevTx {
				if havePrevTx && txNum < prevTx {
					return fmt.Errorf("%w: block %d tx %d < previous %d", errStateDomainChangeHistoryRecordsNotOrdered, hdr.BlockNum, txNum, prevTx)
				}
				txSubSeq = 0
				prevTx = txNum
				havePrevTx = true
			} else {
				if txSubSeq == math.MaxUint32 {
					return fmt.Errorf("snapshots: V7 journal build tx %d exceeds uint32 txSubSeq", txNum)
				}
				txSubSeq++
			}

			internID, err := interner.intern(logicalKey)
			if err != nil {
				return err
			}

			var flags uint32
			if prevExists {
				flags |= v7DescFlagPrevExists
			}
			var dataOff uint64

			switch {
			case prevLen == 0:
				lo, hi := mixHistoryV7RecordHash(internID, txNum, txSubSeq, prevExists, nil)
				scanHashLo += lo
				scanHashHi += hi
			case int(prevLen) <= cfg.inlinePrevMaxBytes && smallPrevArena.canFit(int(prevLen)):
				packedOff, dst := smallPrevArena.alloc(int(prevLen))
				if _, err := io.ReadFull(prevReader, dst); err != nil {
					return fmt.Errorf("snapshots: read inline prev at block %d tx %d: %w", hdr.BlockNum, txNum, err)
				}
				lo, hi := mixHistoryV7RecordHash(internID, txNum, txSubSeq, prevExists, dst)
				scanHashLo += lo
				scanHashHi += hi
				flags |= v7DescFlagInlinePrev
				dataOff = packedOff
				inlinePrevCount++
				inlinePrevBytes += uint64(prevLen)
			default:
				// Leave Prev strictly in-place inside the .sjrn file and stream
				// directly through scanScratch to verify both CRC32C and scan hash
				// with zero heap allocation for multi-MB drax-0 values.
				lo, hi, err := mixHistoryV7RecordHashReader(internID, txNum, txSubSeq, prevExists, prevLen, prevReader, scanScratch)
				if err != nil {
					return fmt.Errorf("snapshots: scan in-place prev at block %d tx %d: %w", hdr.BlockNum, txNum, err)
				}
				scanHashLo += lo
				scanHashHi += hi
				dataOff = prevFileOff
				inPlacePrevCount++
				inPlacePrevBytes += uint64(prevLen)
			}

			descs = append(descs, v7RecordDesc{
				keyID:    internID,
				txSubSeq: txSubSeq,
				txNum:    txNum,
				dataOff:  dataOff,
				prevLen:  prevLen,
				flags:    flags,
			})
			return nil
		},
	)
	if scanErr != nil {
		return nil, fmt.Errorf("snapshots: scan state journal extent seq=%d: %w", meta.Seq, scanErr)
	}
	if len(txRanges) == 0 {
		return nil, fmt.Errorf("snapshots: state journal extent seq=%d yielded zero blocks", meta.Seq)
	}
	if txRanges[len(txRanges)-1].BlockNum != meta.ToBlock {
		return nil, fmt.Errorf("snapshots: state journal last block %d != meta.ToBlock %d",
			txRanges[len(txRanges)-1].BlockNum, meta.ToBlock)
	}
	recordCount := uint64(len(descs))
	if recordCount != meta.RecordCount {
		return nil, fmt.Errorf("snapshots: state journal extent seq=%d record count %d != meta %d",
			meta.Seq, recordCount, meta.RecordCount)
	}

	// Free intern hash table immediately before allocating scatter arrays.
	interner.table = nil

	// Pass 2: O(K log K) lexicographic sort of unique keys + O(N) stable counting-scatter.
	keyCount := len(interner.entries)
	sortedInternIDs := make([]uint32, keyCount)
	for i := range sortedInternIDs {
		sortedInternIDs[i] = uint32(i)
	}
	if keyCount > 1 {
		slices.SortFunc(sortedInternIDs, func(a, b uint32) int {
			return bytes.Compare(interner.keySlice(a), interner.keySlice(b))
		})
	}

	dictHash := sha256.New()
	var lenBuf [4]byte
	keyOffsets := make([]uint32, keyCount+1)
	var cursor uint32
	for kID, internID := range sortedInternIDs {
		if kID&8191 == 0 {
			if err := contextError(ctx); err != nil {
				return nil, err
			}
		}
		keyBytes := interner.keySlice(internID)
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(keyBytes)))
		_, _ = dictHash.Write(lenBuf[:])
		_, _ = dictHash.Write(keyBytes)

		count := interner.entries[internID].count
		keyOffsets[kID] = cursor
		// Reuse entry.count as the scatter write cursor after accumulating cursor:
		// every internID is visited once and entry.count is never read again.
		interner.entries[internID].count = cursor
		cursor += count
	}
	keyOffsets[keyCount] = cursor
	if uint64(cursor) != recordCount {
		return nil, fmt.Errorf("snapshots: V7 scatter cursor %d != record count %d", cursor, recordCount)
	}
	var dictDigest [sha256.Size]byte
	copy(dictDigest[:], dictHash.Sum(nil))

	// Build a compact 4-byte-per-record stable counting-scatter index instead
	// of copying the full 32-byte v7RecordDesc slice (87.5% less peak scatter RAM).
	var descOrder []uint32
	if len(descs) > 0 {
		descOrder = make([]uint32, len(descs))
		for i := range descs {
			pos := interner.entries[descs[i].keyID].count
			descOrder[pos] = uint32(i)
			interner.entries[descs[i].keyID].count = pos + 1
		}
	}

	// Pass 3: Zero-seek streaming V7+V13 emission with parallel page compression.
	baseAbs := filepath.Join(dir, relPath)
	if err := os.MkdirAll(filepath.Dir(baseAbs), 0o755); err != nil {
		return nil, err
	}
	writeTxRanges := func(dst io.Writer) (uint64, error) {
		var entryRaw [stateDomainChangeBinaryTxRangeSize]byte
		for i := range txRanges {
			if i&1023 == 0 {
				if err := contextError(ctx); err != nil {
					return 0, err
				}
			}
			if err := putStateDomainChangeBinaryTxRangeEntry(&entryRaw, &txRanges[i]); err != nil {
				return 0, err
			}
			if _, err := dst.Write(entryRaw[:]); err != nil {
				return 0, err
			}
		}
		return uint64(len(txRanges)), nil
	}

	writer, err := newHistoryKeyClusteredWriter(ctx, historyKeyClusteredWriterOptions{
		Dir:                  filepath.Dir(baseAbs),
		BaseName:             ".v7-journal-" + filepath.Base(baseAbs),
		FromTxNum:            meta.FromTxNum,
		ToTxNum:              meta.ToTxNum,
		KnownRecordCount:     recordCount,
		KnownKeyCount:        uint64(keyCount),
		KnownDictDigest:      &dictDigest,
		UseBetterCompression: useBetter,
		CompressionWorkers:   cpuWorkers,
	}, writeTxRanges)
	if err != nil {
		return nil, err
	}
	writerFinished := false
	defer func() {
		if !writerFinished {
			writer.Abort()
		}
	}()

	var (
		readBuf     []byte
		emittedRecs uint64
		emitHashLo  uint64
		emitHashHi  uint64
	)
	for kID := 0; kID < keyCount; kID++ {
		if err := contextError(ctx); err != nil {
			return nil, err
		}
		internID := sortedInternIDs[kID]
		if err := writer.BeginKey(interner.keySlice(internID)); err != nil {
			return nil, err
		}
		start := keyOffsets[kID]
		end := keyOffsets[kID+1]
		for pos := start; pos < end; pos++ {
			if emittedRecs&4095 == 0 {
				if err := contextError(ctx); err != nil {
					return nil, err
				}
			}
			d := descs[descOrder[pos]]
			prevExists := d.flags&v7DescFlagPrevExists != 0
			var prev []byte
			if d.prevLen > 0 {
				if d.flags&v7DescFlagInlinePrev != 0 {
					prev = smallPrevArena.slice(d.dataOff, d.prevLen)
				} else {
					if cap(readBuf) < int(d.prevLen) {
						readBuf = make([]byte, int(d.prevLen))
					} else {
						readBuf = readBuf[:int(d.prevLen)]
					}
					n, rerr := readerAt.ReadAt(readBuf, int64(d.dataOff))
					if rerr != nil && !(rerr == io.EOF && n == int(d.prevLen)) {
						return nil, fmt.Errorf("snapshots: pread in-place prev off=%d len=%d: %w", d.dataOff, d.prevLen, rerr)
					}
					if n != int(d.prevLen) {
						return nil, fmt.Errorf("snapshots: short pread in-place prev off=%d got=%d want=%d", d.dataOff, n, d.prevLen)
					}
					prev = readBuf
				}
			}

			lo, hi := mixHistoryV7RecordHash(internID, d.txNum, d.txSubSeq, prevExists, prev)
			emitHashLo += lo
			emitHashHi += hi
			emittedRecs++

			if err := writer.AddRecord(d.txNum, d.txSubSeq, prevExists, prev); err != nil {
				return nil, err
			}
			if cap(readBuf) > v7JournalMaxRetainedReadBufSize {
				readBuf = nil
			}
		}
		if err := writer.EndKey(); err != nil {
			return nil, err
		}
	}

	if emittedRecs != recordCount || emitHashLo != scanHashLo || emitHashHi != scanHashHi {
		return nil, fmt.Errorf("snapshots: V7 journal build parity mismatch (recs=%d/%d hash=%016x:%016x/%016x:%016x)",
			emittedRecs, recordCount, emitHashLo, emitHashHi, scanHashLo, scanHashHi)
	}

	built, err := writer.Finish()
	if err != nil {
		return nil, err
	}
	writerFinished = true
	defer func() {
		if built.SegTmpPath != "" {
			_ = os.Remove(built.SegTmpPath)
		}
		if built.AccTmpPath != "" {
			_ = os.Remove(built.AccTmpPath)
		}
	}()

	segRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentHistory,
		FromTxNum:        meta.FromTxNum,
		ToTxNum:          meta.ToTxNum,
		AggregationSteps: cfg.aggregationSteps,
		Size:             built.SegSize,
		Checksum:         built.SegChecksum,
		Rows:             built.RecordCount,
		Path:             contentAddressedSnapshotPath(relPath, built.SegChecksum),
	}
	if err := validateSegment(segRef, segRef.FromTxNum, segRef.ToTxNum); err != nil {
		return nil, err
	}
	accessorRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentAccessor,
		FromTxNum:        meta.FromTxNum,
		ToTxNum:          meta.ToTxNum,
		AggregationSteps: cfg.aggregationSteps,
		Path:             stateDomainChangeBinaryAccessorPath(segRef.Path),
		Size:             built.AccSize,
		Checksum:         built.AccChecksum,
		Rows:             built.RecordCount,
		SelfIndexed:      true,
	}
	if err := validateSegment(accessorRef, accessorRef.FromTxNum, accessorRef.ToTxNum); err != nil {
		return nil, err
	}

	localPending := newPendingOutputScope(dir)
	endBuild := beginPendingSnapshotBuild(dir)
	published := false
	defer func() {
		endBuild()
		if published {
			localPending.Release()
			return
		}
		created := localPending.ReleaseForCleanup()
		queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, nil, created...)
	}()

	segOutcome, segErr := installImmutableSnapshotFile(dir, segRef.Path, built.SegTmpPath, segRef.Size, segRef.Checksum, localPending)
	if segOutcome.SrcConsumed {
		built.SegTmpPath = ""
	}
	if segErr != nil {
		return nil, segErr
	}
	localPending.PinRefs(segRef)

	accOutcome, accErr := installImmutableSnapshotFile(dir, accessorRef.Path, built.AccTmpPath, accessorRef.Size, accessorRef.Checksum, localPending)
	if accOutcome.SrcConsumed {
		built.AccTmpPath = ""
	}
	if accErr != nil {
		return nil, accErr
	}
	localPending.PinRefs(accessorRef)
	endBuild()

	if err := validateTrustedBuiltHistorySegment(dir, segRef, built.SegLogical, built.RecordCount, built.TxRangeCount); err != nil {
		return nil, fmt.Errorf("snapshots: V7 journal history segment self-check: %w", err)
	}
	if err := checkStateDomainChangeBinaryAccessorLayoutContext(ctx, dir, accessorRef); err != nil {
		return nil, fmt.Errorf("snapshots: V13 journal history accessor self-check: %w", err)
	}

	handoffPendingOutputsToContext(ctx, dir, localPending, segRef, accessorRef)
	published = true

	if cfg.stats != nil {
		*cfg.stats = V7JournalBuildStats{
			FromBlock:        meta.FromBlock,
			ToBlock:          meta.ToBlock,
			FromTxNum:        meta.FromTxNum,
			ToTxNum:          meta.ToTxNum,
			TxRangeCount:     built.TxRangeCount,
			RecordCount:      built.RecordCount,
			KeyCount:         built.KeyCount,
			InlinePrevCount:  inlinePrevCount,
			InlinePrevBytes:  inlinePrevBytes,
			InPlacePrevCount: inPlacePrevCount,
			InPlacePrevBytes: inPlacePrevBytes,
			SegSize:          built.SegSize,
			AccSize:          built.AccSize,
		}
	}
	return []SegmentRef{segRef, accessorRef}, nil
}

// --- Ordered Parallel 256 KiB V7 Zstd Page Compression Pipeline ---

type v7PageCompressJob struct {
	raw        []byte
	firstKeyID uint32
	lastKeyID  uint32
	minTx      uint64
	maxTx      uint64
	recCount   uint32
	resCh      chan v7PageCompressResult
}

type v7PageCompressResult struct {
	stored     []byte
	firstKeyID uint32
	lastKeyID  uint32
	minTx      uint64
	maxTx      uint64
	storedLen  uint32
	rawLen     uint32
	crc32c     uint32
	recCount   uint32
	err        error
}

type v7PageCompressPipeline struct {
	w         *historyKeyClusteredWriter
	enc       *zstd.Encoder
	ctx       context.Context
	cancel    context.CancelFunc
	jobs      chan v7PageCompressJob
	order     chan chan v7PageCompressResult
	workerWG  sync.WaitGroup
	sinkWG    sync.WaitGroup
	closeOnce sync.Once
	errMu     sync.Mutex
	firstErr  error
	bufPool   sync.Pool
}

func newV7PageCompressPipeline(w *historyKeyClusteredWriter, workers int) (*v7PageCompressPipeline, error) {
	var (
		enc *zstd.Encoder
		err error
	)
	if w.opts.UseBetterCompression {
		enc, _, err = cbBetterCodec()
	} else {
		enc, _, err = cbCodec()
	}
	if err != nil {
		return nil, err
	}
	if workers > maxIdleHistoryCompressionWorkers {
		workers = maxIdleHistoryCompressionWorkers
	}
	if workers < 2 {
		workers = 2
	}
	parentCtx := w.ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	pipeCtx, cancel := context.WithCancel(parentCtx)
	queueDepth := workers * 2
	p := &v7PageCompressPipeline{
		w:      w,
		enc:    enc,
		ctx:    pipeCtx,
		cancel: cancel,
		jobs:   make(chan v7PageCompressJob, queueDepth),
		order:  make(chan chan v7PageCompressResult, queueDepth),
	}

	p.workerWG.Add(workers)
	for range workers {
		go p.runWorker()
	}
	p.sinkWG.Add(1)
	go p.runSink()
	return p, nil
}

func (p *v7PageCompressPipeline) getBuf(minCap int) []byte {
	if v := p.bufPool.Get(); v != nil {
		b := v.(*[]byte)
		if cap(*b) >= minCap {
			return (*b)[:0]
		}
	}
	if minCap < historyKeyClusteredPageTargetBytes {
		minCap = historyKeyClusteredPageTargetBytes
	}
	return make([]byte, 0, minCap)
}

func (p *v7PageCompressPipeline) putBuf(b []byte) {
	if b == nil || cap(b) == 0 || cap(b) > v7PagePipePoolMaxCap {
		return
	}
	s := b[:0]
	p.bufPool.Put(&s)
}

func (p *v7PageCompressPipeline) recordErr(err error) {
	if err == nil {
		return
	}
	p.errMu.Lock()
	if p.firstErr == nil {
		p.firstErr = err
	}
	p.errMu.Unlock()
	p.cancel()
}

func (p *v7PageCompressPipeline) getErr() error {
	p.errMu.Lock()
	err := p.firstErr
	p.errMu.Unlock()
	return err
}

func (p *v7PageCompressPipeline) runWorker() {
	defer p.workerWG.Done()
	for job := range p.jobs {
		if err := p.ctx.Err(); err != nil {
			p.putBuf(job.raw)
			job.resCh <- v7PageCompressResult{err: err}
			continue
		}
		pageCRC := crc32.Checksum(job.raw, historyKeyClusteredCastagnoli)
		cmpDst := p.getBuf(len(job.raw) / 2)
		cmp := p.enc.EncodeAll(job.raw, cmpDst[:0])

		var (
			stored    []byte
			storedLen uint32
		)
		if len(cmp) < len(job.raw) && uint32(len(cmp)) < historyKeyClusteredStoredRaw {
			p.putBuf(job.raw)
			stored = cmp
			storedLen = uint32(len(cmp))
		} else {
			p.putBuf(cmp)
			stored = job.raw
			storedLen = uint32(len(job.raw)) | historyKeyClusteredStoredRaw
		}

		job.resCh <- v7PageCompressResult{
			stored:     stored,
			firstKeyID: job.firstKeyID,
			lastKeyID:  job.lastKeyID,
			minTx:      job.minTx,
			maxTx:      job.maxTx,
			storedLen:  storedLen,
			rawLen:     uint32(len(job.raw)),
			crc32c:     pageCRC,
			recCount:   job.recCount,
		}
	}
}

func (p *v7PageCompressPipeline) runSink() {
	defer p.sinkWG.Done()
	for resCh := range p.order {
		res := <-resCh
		if res.err != nil {
			p.putBuf(res.stored)
			p.recordErr(res.err)
			continue
		}
		if p.getErr() != nil {
			p.putBuf(res.stored)
			continue
		}
		physOff := p.w.segPhysOff
		if err := p.w.writeSeg(res.stored); err != nil {
			p.putBuf(res.stored)
			p.recordErr(err)
			continue
		}
		p.putBuf(res.stored)
		p.w.pageDir = append(p.w.pageDir, historyKeyClusteredPageDirEntry{
			firstKeyID: res.firstKeyID,
			lastKeyID:  res.lastKeyID,
			minTx:      res.minTx,
			maxTx:      res.maxTx,
			physOff:    physOff,
			storedLen:  res.storedLen,
			rawLen:     res.rawLen,
			crc32c:     res.crc32c,
			recCount:   res.recCount,
		})
		p.w.sumPageRaw += uint64(res.rawLen)
	}
}

func (p *v7PageCompressPipeline) submit(raw []byte, firstKeyID, lastKeyID uint32, minTx, maxTx uint64, recCount uint32) error {
	if err := p.getErr(); err != nil {
		p.putBuf(raw)
		return err
	}
	resCh := make(chan v7PageCompressResult, 1)
	job := v7PageCompressJob{
		raw:        raw,
		firstKeyID: firstKeyID,
		lastKeyID:  lastKeyID,
		minTx:      minTx,
		maxTx:      maxTx,
		recCount:   recCount,
		resCh:      resCh,
	}
	select {
	case p.order <- resCh:
	case <-p.ctx.Done():
		p.putBuf(raw)
		if err := p.getErr(); err != nil {
			return err
		}
		return p.ctx.Err()
	}
	select {
	case p.jobs <- job:
		return nil
	case <-p.ctx.Done():
		p.putBuf(raw)
		resCh <- v7PageCompressResult{err: p.ctx.Err()}
		if err := p.getErr(); err != nil {
			return err
		}
		return p.ctx.Err()
	}
}

func (p *v7PageCompressPipeline) finish() error {
	p.closeOnce.Do(func() {
		close(p.jobs)
		p.workerWG.Wait()
		close(p.order)
		p.sinkWG.Wait()
		p.cancel()
	})
	return p.getErr()
}

func (p *v7PageCompressPipeline) abort() {
	p.closeOnce.Do(func() {
		p.cancel()
		close(p.jobs)
		p.workerWG.Wait()
		close(p.order)
		p.sinkWG.Wait()
	})
}
