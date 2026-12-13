// Copyright 2019 The go-ethereum Authors
// Copyright 2026 The go-tron Authors
//
// Vendored from go-ethereum/core/rawdb/freezer_table.go and adapted for
// gtron's package layout. The only material changes from upstream are:
//   - package rename (rawdb -> freezer)
//   - logger swap (geth log -> gtron's common/log facade)
//
// The `freezerTableConfig` type (originally declared in
// go-ethereum/core/rawdb/ancient_scheme.go) is moved here since gtron
// does not vendor that file.
//
// SPDX-License-Identifier: LGPL-3.0-or-later

package freezer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/golang/snappy"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

// freezerTableConfig contains the settings for a freezer table.
//
// Originally declared in go-ethereum/core/rawdb/ancient_scheme.go alongside
// chain-specific table maps. In gtron the type lives next to the table
// implementation since callers configure tables explicitly.
type freezerTableConfig struct {
	noSnappy bool // disables item compression
	prunable bool // true for tables that can be pruned by TruncateTail
}

var (
	// errClosed is returned if an operation attempts to read from or write to the
	// freezer table after it has already been closed.
	errClosed = errors.New("closed")

	// ErrOutOfBounds is returned if the item requested is not contained within the
	// freezer table (number is below the tail or at/above the head).
	//
	// Exported so the parent rawdb package can translate this into the
	// public `ErrNotInAncient` sentinel without poking at package internals.
	ErrOutOfBounds = errors.New("out of bounds")

	// errOutOfBounds is the package-private alias kept so vendored code in
	// this file reads identically to upstream go-ethereum.
	errOutOfBounds = ErrOutOfBounds
)

// indexEntry contains the number/id of the file that the data resides in, as well as the
// offset within the file to the end of the data.
// In serialized form, the filenum is stored as uint16.
type indexEntry struct {
	filenum uint32 // stored as uint16 ( 2 bytes )
	offset  uint32 // stored as uint32 ( 4 bytes )
}

const indexEntrySize = 6

// unmarshalBinary deserializes binary b into the rawIndex entry.
func (i *indexEntry) unmarshalBinary(b []byte) {
	i.filenum = uint32(binary.BigEndian.Uint16(b[:2]))
	i.offset = binary.BigEndian.Uint32(b[2:6])
}

// append adds the encoded entry to the end of b.
func (i *indexEntry) append(b []byte) []byte {
	offset := len(b)
	out := append(b, make([]byte, indexEntrySize)...)
	binary.BigEndian.PutUint16(out[offset:], uint16(i.filenum))
	binary.BigEndian.PutUint32(out[offset+2:], i.offset)
	return out
}

// bounds returns the start- and end- offsets, and the file number of where to
// read there data item marked by the two index entries. The two entries are
// assumed to be sequential.
func (i *indexEntry) bounds(end *indexEntry) (startOffset, endOffset, fileId uint32) {
	if i.filenum != end.filenum {
		// If a piece of data 'crosses' a data-file,
		// it's actually in one piece on the second data-file.
		// We return a zero-indexEntry for the second file as start
		return 0, end.offset, end.filenum
	}
	return i.offset, end.offset, end.filenum
}

// freezerTable represents a single chained data table within the freezer (e.g. blocks).
// It consists of a data file (snappy encoded arbitrary data blobs) and an indexEntry
// file (uncompressed 64 bit indices into the data file).
type freezerTable struct {
	items      atomic.Uint64 // Number of items stored in the table (including items removed from tail)
	itemOffset atomic.Uint64 // Number of items removed from the table

	// itemHidden is the number of items marked as deleted. Tail deletion is
	// only supported at file level which means the actual deletion will be
	// delayed until the entire data file is marked as deleted. Before that
	// these items will be hidden to prevent being visited again. The value
	// should never be lower than itemOffset.
	itemHidden atomic.Uint64

	config      freezerTableConfig // table configuration (compression, prunability). Note: compression flag does not apply retroactively to existing files
	readonly    bool
	maxFileSize uint32 // Max file size for data-files
	name        string
	path        string

	head                *os.File            // File descriptor for the data head of the table
	index               *os.File            // File descriptor for the indexEntry file of the table
	files               map[uint32]*os.File // open files
	headId              uint32              // number of the currently active head file
	tailId              uint32              // number of the earliest file
	tailDirSyncPending  bool                // retry dir sync before persisting flushOffset or mutating shards
	tailCleanupPending  bool                // retry dir sync + shard cleanup after post-rename index sync failure
	tailCleanupFromID   uint32              // lowest superseded shard ID still needing unlink on pending cleanup retry
	shardDirSyncPending bool                // retry dir sync after creating a new shard before advancing flushOffset

	metadata    *freezerTableMeta // metadata of the table
	uncommitted uint64            // Count of items written without flushing to file
	lastSync    time.Time         // Timestamp when the last sync was performed

	headBytes          int64             // Number of bytes written to the head file
	frozenShardSizes   map[uint32]uint64 // Cached byte lengths of immutable shards in [tailId, headId)
	frozenShardBytes   uint64            // Exact running sum of frozenShardSizes
	hiddenPrefixValid  bool              // True when hiddenPrefixBytes equals sum of frozen shards [hiddenPrefixTailId, hiddenPrefixEndId) (mutated ONLY under t.lock.Lock())
	hiddenPrefixTailId uint32
	hiddenPrefixEndId  uint32
	hiddenPrefixBytes  uint64
	readMeter          *metrics.Meter // Meter for measuring the effective amount of data read
	writeMeter         *metrics.Meter // Meter for measuring the effective amount of data written
	sizeGauge          *metrics.Gauge // Gauge for tracking the combined size of all freezer tables

	logger gtronlog.Module // Contextual module logger with table name embedded
	lock   sync.RWMutex    // Mutex protecting the data file descriptors
}

func lstatRegularFile(path string) (os.FileInfo, bool, error) {
	st, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return nil, false, fmt.Errorf("freezer file %s must be a regular file (mode %v)", filepath.Base(path), st.Mode())
	}
	return st, true, nil
}

func rejectNonRegularPath(path string) error {
	_, _, err := lstatRegularFile(path)
	return err
}

// newTable opens a freezer table, creating the data and index files if they are
// non-existent. Both files are truncated to the shortest common length to ensure
// they don't go out of sync.
func newTable(path string, name string, readMeter, writeMeter *metrics.Meter, sizeGauge *metrics.Gauge, maxFilesize uint32, config freezerTableConfig, readonly bool) (*freezerTable, error) {
	// Ensure the containing directory exists and open the indexEntry file
	if err := os.MkdirAll(path, 0755); err != nil {
		return nil, err
	}
	var idxName string
	if config.noSnappy {
		idxName = fmt.Sprintf("%s.ridx", name) // raw index file
	} else {
		idxName = fmt.Sprintf("%s.cidx", name) // compressed index file
	}
	idxPath := filepath.Join(path, idxName)
	metaPath := filepath.Join(path, fmt.Sprintf("%s.meta", name))
	if err := rejectNonRegularPath(idxPath); err != nil {
		return nil, err
	}
	if err := rejectNonRegularPath(metaPath); err != nil {
		return nil, err
	}
	var (
		err   error
		index *os.File
		meta  *os.File
	)
	if readonly {
		// Will fail if table index file or meta file is not existent
		index, err = openFreezerFileForReadOnly(idxPath)
		if err != nil {
			return nil, err
		}
		meta, err = openFreezerFileForReadOnly(metaPath)
		if err != nil {
			index.Close()
			return nil, err
		}
	} else {
		index, err = openFreezerFileForAppend(idxPath)
		if err != nil {
			return nil, err
		}
		meta, err = openFreezerFileForAppend(metaPath)
		if err != nil {
			index.Close()
			return nil, err
		}
	}
	indexStat, err := index.Stat()
	if err != nil {
		meta.Close()
		index.Close()
		return nil, err
	}
	metaStat, err := meta.Stat()
	if err != nil {
		meta.Close()
		index.Close()
		return nil, err
	}
	if indexStat.Size() > 0 && indexStat.Size() < indexEntrySize {
		meta.Close()
		index.Close()
		return nil, fmt.Errorf("freezer table %s has truncated index (%d bytes < %d-byte header)", name, indexStat.Size(), indexEntrySize)
	}
	if indexStat.Size() > indexEntrySize && metaStat.Size() == 0 {
		meta.Close()
		index.Close()
		return nil, fmt.Errorf("freezer table %s has empty metadata for non-empty index (%d bytes)", name, indexStat.Size())
	}
	// Load metadata from the file. In readonly mode, never create temp files
	// or replace <name>.meta on disk.
	metadata, err := newMetadata(meta, readonly)
	if err != nil {
		meta.Close()
		index.Close()
		return nil, err
	}
	meta = metadata.file
	if metadata.version == freezerTableV2 {
		if metadata.flushOffset < 0 || (metadata.flushOffset > 0 && (metadata.flushOffset < indexEntrySize || metadata.flushOffset%indexEntrySize != 0)) {
			meta.Close()
			index.Close()
			return nil, fmt.Errorf("freezer table %s has invalid flushOffset %d", name, metadata.flushOffset)
		}
		if indexStat.Size() > indexEntrySize && metadata.flushOffset < indexEntrySize {
			meta.Close()
			index.Close()
			return nil, fmt.Errorf("freezer table %s has invalid flushOffset %d for index size %d", name, metadata.flushOffset, indexStat.Size())
		}
	}
	if indexStat.Size() >= indexEntrySize {
		var hdr [indexEntrySize]byte
		if _, readErr := index.ReadAt(hdr[:], 0); readErr != nil {
			meta.Close()
			index.Close()
			return nil, fmt.Errorf("read freezer table %s index header: %w", name, readErr)
		}
		var first indexEntry
		first.unmarshalBinary(hdr[:])
		itemOffset := uint64(first.offset)
		alignedIdxSize := indexStat.Size() - (indexStat.Size() % indexEntrySize)
		if metadata.version == freezerTableV2 && alignedIdxSize == indexEntrySize && metadata.flushOffset > indexEntrySize && itemOffset == 0 {
			meta.Close()
			index.Close()
			return nil, fmt.Errorf("freezer table %s has sentinel-only index while metadata flushOffset is %d", name, metadata.flushOffset)
		}
		effectiveSize := alignedIdxSize
		if metadata.version == freezerTableV2 && metadata.flushOffset >= indexEntrySize && metadata.flushOffset < effectiveSize {
			effectiveSize = metadata.flushOffset
		}
		durableItems := itemOffset + uint64(effectiveSize/indexEntrySize) - 1
		if durableItems < metadata.virtualTail {
			meta.Close()
			index.Close()
			return nil, fmt.Errorf("freezer table %s recoverable head %d is below persisted virtualTail %d", name, durableItems, metadata.virtualTail)
		}
	}
	if indexStat.Size() == 0 && metaStat.Size() > 0 && (metadata.flushOffset > indexEntrySize || metadata.virtualTail > 0) {
		oppIdxName := fmt.Sprintf("%s.ridx", name)
		if config.noSnappy {
			oppIdxName = fmt.Sprintf("%s.cidx", name)
		}
		if _, oppErr := os.Stat(filepath.Join(path, oppIdxName)); errors.Is(oppErr, os.ErrNotExist) {
			meta.Close()
			index.Close()
			return nil, fmt.Errorf("freezer table %s has empty index with surviving metadata (flushOffset=%d, virtualTail=%d)", name, metadata.flushOffset, metadata.virtualTail)
		}
	}
	// Create the table and repair any past inconsistency
	tab := &freezerTable{
		index:       index,
		metadata:    metadata,
		lastSync:    time.Now(),
		files:       make(map[uint32]*os.File),
		readMeter:   readMeter,
		writeMeter:  writeMeter,
		sizeGauge:   sizeGauge,
		name:        name,
		path:        path,
		logger:      freezerLog.With("db", path, "table", name),
		config:      config,
		readonly:    readonly,
		maxFileSize: maxFilesize,
	}
	if err := tab.repair(); err != nil {
		_ = tab.closeWithoutSync()
		return nil, err
	}
	// Initialize the starting size counter
	size, err := tab.sizeNolock()
	if err != nil {
		_ = tab.closeWithoutSync()
		return nil, err
	}
	tab.sizeGauge.Inc(int64(size))

	return tab, nil
}

type tableMetaSnapshot struct {
	present     bool
	size        int64
	version     uint16
	virtualTail uint64
	flushOffset int64
}

type tableRecoveryPlan struct {
	alignedSize    int64
	checkedSize    int64
	effectiveSize  int64
	simOffsetsSize int64
	tailId         uint32
	itemOffset     uint64
	simItems       uint64
	simHidden      uint64
	simLastIndex   indexEntry
	shardMaxOffset map[uint32]uint32
}

func checkIndexEntryOrder(a, b indexEntry) error {
	if b.filenum != a.filenum && b.filenum != a.filenum+1 {
		return fmt.Errorf("index items with inconsistent file number, prev: %d, next: %d", a.filenum, b.filenum)
	}
	if b.filenum == a.filenum && b.offset < a.offset {
		return fmt.Errorf("index items with unordered offset, prev: %d, next: %d", a.offset, b.offset)
	}
	if b.filenum == a.filenum+1 && b.offset == 0 {
		return fmt.Errorf("index items with zero offset, file number: %d", b.filenum)
	}
	return nil
}

// inspectTableRecoveryPlan performs a strictly read-only simulation of index
// alignment, monotonicity validation (checkIndex), flushOffset reconciliation
// (repairIndex), dangling payload rollback, virtualTail enforcement, and
// all-shard payload length verification BEFORE any file is created, truncated,
// or overwritten.
func inspectTableRecoveryPlan(
	dir, name string,
	indexFile *os.File,
	idxSize int64,
	noSnappy bool,
	meta tableMetaSnapshot,
	readonly bool,
	shardSizeLookup func(filenum uint32) (size int64, exists bool, err error),
) (tableRecoveryPlan, error) {
	var plan tableRecoveryPlan
	if idxSize == 0 {
		if readonly {
			return plan, fmt.Errorf("index file(path: %s, name: %s) is empty: %w", dir, name, errReadOnly)
		}
		if meta.present && meta.size > 0 && (meta.flushOffset > indexEntrySize || meta.virtualTail > 0) {
			oppIdxName := fmt.Sprintf("%s.ridx", name)
			if noSnappy {
				oppIdxName = fmt.Sprintf("%s.cidx", name)
			}
			if _, oppErr := os.Stat(filepath.Join(dir, oppIdxName)); errors.Is(oppErr, os.ErrNotExist) {
				return plan, fmt.Errorf("freezer table %s has empty index with surviving metadata (flushOffset=%d, virtualTail=%d)", name, meta.flushOffset, meta.virtualTail)
			}
		}
		return plan, nil
	}
	if idxSize < indexEntrySize {
		return plan, fmt.Errorf("index file(path: %s, name: %s) size %d is shorter than %d-byte header", dir, name, idxSize, indexEntrySize)
	}
	if readonly && idxSize%indexEntrySize != 0 {
		return plan, fmt.Errorf("index file(path: %s, name: %s) size is not a multiple of %d", dir, name, indexEntrySize)
	}
	if idxSize > indexEntrySize && (!meta.present || meta.size == 0) {
		return plan, fmt.Errorf("freezer table %s has empty metadata for non-empty index (%d bytes)", name, idxSize)
	}
	if readonly && (!meta.present || meta.size == 0) {
		return plan, fmt.Errorf("freezer table %s has uninitialized metadata: %w", name, errReadOnly)
	}
	if meta.present && meta.size > 0 && meta.version == freezerTableV2 {
		if meta.flushOffset < 0 || (meta.flushOffset > 0 && (meta.flushOffset < indexEntrySize || meta.flushOffset%indexEntrySize != 0)) {
			return plan, fmt.Errorf("index file(path: %s, name: %s) has invalid flushOffset %d", dir, name, meta.flushOffset)
		}
		if idxSize > indexEntrySize && meta.flushOffset < indexEntrySize {
			return plan, fmt.Errorf("index file(path: %s, name: %s) has invalid flushOffset %d for size %d", dir, name, meta.flushOffset, idxSize)
		}
	}

	alignedSize := idxSize - (idxSize % indexEntrySize)
	plan.alignedSize = alignedSize

	if _, err := indexFile.Seek(0, io.SeekStart); err != nil {
		return plan, err
	}
	fr := bufio.NewReader(indexFile)
	var (
		buff           [indexEntrySize]byte
		head           indexEntry
		prev           indexEntry
		checkedSize    = alignedSize
		shardMaxOffset = make(map[uint32]uint32)
	)
	for offset := int64(0); offset < alignedSize; offset += indexEntrySize {
		n, err := io.ReadFull(fr, buff[:])
		if err != nil {
			return plan, err
		}
		if n != indexEntrySize {
			return plan, fmt.Errorf("failed to read from index, n: %d", n)
		}
		var entry indexEntry
		entry.unmarshalBinary(buff[:])
		if offset == 0 {
			head = entry
			if meta.present && meta.size > 0 && meta.version == freezerTableV2 && alignedSize == indexEntrySize && meta.flushOffset > indexEntrySize && head.offset == 0 {
				return plan, fmt.Errorf("freezer table %s has sentinel-only index while metadata flushOffset is %d", name, meta.flushOffset)
			}
			continue
		}
		corrupt := false
		if offset == indexEntrySize {
			if entry.filenum != head.filenum && entry.filenum != head.filenum+1 {
				corrupt = true
			}
		} else if err := checkIndexEntryOrder(prev, entry); err != nil {
			corrupt = true
		}
		if corrupt {
			if readonly {
				return plan, fmt.Errorf("index file is corrupted at %d, size: %d", offset, alignedSize)
			}
			if offset >= indexEntrySize && uint64(head.offset)+uint64(offset/indexEntrySize)-1 < meta.virtualTail {
				return plan, fmt.Errorf("index file(path: %s, name: %s) corruption at offset %d falls below virtualTail %d", dir, name, offset, meta.virtualTail)
			}
			if offset == indexEntrySize && meta.present && meta.size > 0 && meta.version == freezerTableV2 && meta.flushOffset > indexEntrySize && head.offset == 0 {
				return plan, fmt.Errorf("index file(path: %s, name: %s) is corrupted at synchronized boundary offset %d (flushOffset %d)", dir, name, offset, meta.flushOffset)
			}
			checkedSize = offset
			break
		}
		shardMaxOffset[entry.filenum] = entry.offset
		prev = entry
	}
	if _, err := indexFile.Seek(0, io.SeekEnd); err != nil {
		return plan, err
	}

	plan.tailId = head.filenum
	plan.itemOffset = uint64(head.offset)
	plan.checkedSize = checkedSize
	plan.shardMaxOffset = shardMaxOffset

	// Simulate repairIndex flushOffset boundary without mutating index or metadata.
	effectiveSize := checkedSize
	if meta.present && meta.size > 0 && meta.version == freezerTableV2 {
		if checkedSize >= indexEntrySize && meta.virtualTail > 0 {
			durEff := checkedSize
			if meta.flushOffset >= indexEntrySize && meta.flushOffset < durEff {
				durEff = meta.flushOffset
			}
			durableItems := plan.itemOffset + uint64(durEff/indexEntrySize) - 1
			if durableItems < meta.virtualTail {
				oppIdxName := fmt.Sprintf("%s.ridx", name)
				if noSnappy {
					oppIdxName = fmt.Sprintf("%s.cidx", name)
				}
				if _, oppErr := os.Stat(filepath.Join(dir, oppIdxName)); errors.Is(oppErr, os.ErrNotExist) {
					return plan, fmt.Errorf("index file(path: %s, name: %s) recoverable head %d is below persisted virtualTail %d", dir, name, durableItems, meta.virtualTail)
				}
			}
		}
		switch {
		case checkedSize == indexEntrySize && meta.flushOffset == 0:
			effectiveSize = indexEntrySize
		case checkedSize == meta.flushOffset:
			effectiveSize = checkedSize
		case checkedSize > meta.flushOffset:
			if meta.flushOffset < indexEntrySize {
				return plan, fmt.Errorf("index file(path: %s, name: %s) has invalid flushOffset %d for size %d", dir, name, meta.flushOffset, checkedSize)
			}
			if readonly {
				return plan, fmt.Errorf("index file(path: %s, name: %s) contains %d garbage data bytes", dir, name, checkedSize-meta.flushOffset)
			}
			effectiveSize = meta.flushOffset
		default: // checkedSize < meta.flushOffset
			if checkedSize == indexEntrySize && meta.flushOffset > indexEntrySize && head.offset == 0 {
				oppIdxName := fmt.Sprintf("%s.ridx", name)
				if noSnappy {
					oppIdxName = fmt.Sprintf("%s.cidx", name)
				}
				if _, oppErr := os.Stat(filepath.Join(dir, oppIdxName)); errors.Is(oppErr, os.ErrNotExist) {
					return plan, fmt.Errorf("index file(path: %s, name: %s) is sentinel-only while flushOffset is %d", dir, name, meta.flushOffset)
				}
			}
			effectiveSize = checkedSize
		}
	}
	plan.effectiveSize = effectiveSize

	// Simulate dangling payload reconciliation strictly in memory.
	var simLastIndex indexEntry
	if effectiveSize == indexEntrySize {
		simLastIndex = indexEntry{filenum: plan.tailId, offset: 0}
	} else {
		var lastBuf [indexEntrySize]byte
		if _, err := indexFile.ReadAt(lastBuf[:], effectiveSize-indexEntrySize); err != nil {
			return plan, fmt.Errorf("read freezer table %s last index entry: %w", name, err)
		}
		simLastIndex.unmarshalBinary(lastBuf[:])
	}
	headSize, headExists, err := shardSizeLookup(simLastIndex.filenum)
	if err != nil {
		return plan, err
	}
	simOffsetsSize := effectiveSize
	if readonly {
		if !headExists {
			return plan, fmt.Errorf("freezer table %s data file %04d missing: %w", name, simLastIndex.filenum, os.ErrNotExist)
		}
		if int64(simLastIndex.offset) != headSize {
			return plan, fmt.Errorf("freezer table(path: %s, name: %s, num: %d) is corrupted", dir, name, simLastIndex.filenum)
		}
	} else {
		simContentSize := int64(0)
		if headExists {
			simContentSize = headSize
		}
		for int64(simLastIndex.offset) != simContentSize {
			if int64(simLastIndex.offset) < simContentSize {
				break
			}
			newOffset := simOffsetsSize - indexEntrySize
			if newOffset < indexEntrySize {
				return plan, fmt.Errorf("freezer table %s dangling index truncation would drop header sentinel", name)
			}
			simOffsetsSize = newOffset
			var nextLast indexEntry
			if simOffsetsSize == indexEntrySize {
				nextLast = indexEntry{filenum: plan.tailId, offset: 0}
			} else {
				var entryBuf [indexEntrySize]byte
				if _, err := indexFile.ReadAt(entryBuf[:], simOffsetsSize-indexEntrySize); err != nil {
					return plan, fmt.Errorf("read freezer table %s rewound index entry: %w", name, err)
				}
				nextLast.unmarshalBinary(entryBuf[:])
			}
			if nextLast.filenum != simLastIndex.filenum {
				sz, ok, lErr := shardSizeLookup(nextLast.filenum)
				if lErr != nil {
					return plan, lErr
				}
				if !ok {
					return plan, fmt.Errorf("freezer table %s data file %04d missing: %w", name, nextLast.filenum, os.ErrNotExist)
				}
				simContentSize = sz
			}
			simLastIndex = nextLast
		}
	}
	plan.simOffsetsSize = simOffsetsSize
	plan.simLastIndex = simLastIndex
	plan.simItems = plan.itemOffset + uint64(simOffsetsSize/indexEntrySize-1)
	plan.simHidden = plan.itemOffset
	if meta.present && meta.virtualTail > plan.simHidden {
		plan.simHidden = meta.virtualTail
	}
	if plan.simItems < plan.simHidden {
		return plan, fmt.Errorf("freezer table %s payload reconciliation head %d falls below persisted virtualTail %d", name, plan.simItems, meta.virtualTail)
	}

	// Validate every earlier referenced data shard [tailId, simLastIndex.filenum)
	// exists and holds at least its highest indexed end offset so neither reads
	// nor common-head recovery truncation can ever encounter or zero-extend a
	// shortened historical shard.
	for s := plan.tailId; s < simLastIndex.filenum; s++ {
		sz, exists, lErr := shardSizeLookup(s)
		if lErr != nil {
			return plan, lErr
		}
		if !exists {
			return plan, fmt.Errorf("freezer table %s data file %04d missing: %w", name, s, os.ErrNotExist)
		}
		if reqEnd := shardMaxOffset[s]; sz < int64(reqEnd) {
			return plan, fmt.Errorf("freezer table %s data file %04d is truncated (%d bytes < required indexed offset %d)", name, s, sz, reqEnd)
		}
	}
	return plan, nil
}

func (t *freezerTable) planRepair() (tableRecoveryPlan, error) {
	stat, err := t.index.Stat()
	if err != nil {
		return tableRecoveryPlan{}, err
	}
	metaSnap := tableMetaSnapshot{present: t.metadata != nil}
	if t.metadata != nil {
		metaSnap.version = t.metadata.version
		metaSnap.virtualTail = t.metadata.virtualTail
		metaSnap.flushOffset = t.metadata.flushOffset
		if t.metadata.file != nil {
			if mst, stErr := t.metadata.file.Stat(); stErr == nil {
				metaSnap.size = mst.Size()
			}
		}
	}
	shardCache := make(map[uint32]struct {
		size   int64
		exists bool
	})
	lookup := func(filenum uint32) (int64, bool, error) {
		if cached, ok := shardCache[filenum]; ok {
			return cached.size, cached.exists, nil
		}
		st, exists, stErr := lstatRegularFile(t.dataFilePath(filenum))
		if stErr != nil {
			return 0, false, stErr
		}
		if !exists {
			shardCache[filenum] = struct {
				size   int64
				exists bool
			}{0, false}
			return 0, false, nil
		}
		shardCache[filenum] = struct {
			size   int64
			exists bool
		}{st.Size(), true}
		return st.Size(), true, nil
	}
	return inspectTableRecoveryPlan(t.path, t.name, t.index, stat.Size(), t.config.noSnappy, metaSnap, t.readonly, lookup)
}

// repair cross-checks the head and the index file and truncates them to
// be in sync with each other after a potential crash / data loss.
func (t *freezerTable) repair() error {
	// Validate the complete index, metadata, dangling-payload rewind,
	// virtualTail, and every referenced earlier shard strictly read-only BEFORE
	// modifying any index, metadata, or payload file on disk.
	if _, err := t.planRepair(); err != nil {
		return err
	}
	if !t.readonly {
		cleanupOrphanMetaTemps(t.path, t.name)
	}
	// Create a temporary offset buffer to init files with and read indexEntry into
	buffer := make([]byte, indexEntrySize)

	// If we've just created the files, initialize the index with the 0 indexEntry
	stat, err := t.index.Stat()
	if err != nil {
		return err
	}
	if stat.Size() == 0 {
		if t.readonly {
			return fmt.Errorf("index file(path: %s, name: %s) is empty: %w", t.path, t.name, errReadOnly)
		}
		if _, err := t.index.Write(buffer); err != nil {
			return err
		}
	} else if stat.Size() < indexEntrySize {
		return fmt.Errorf("index file(path: %s, name: %s) size %d is shorter than %d-byte header", t.path, t.name, stat.Size(), indexEntrySize)
	}
	// Ensure the index is a multiple of indexEntrySize bytes
	if overflow := stat.Size() % indexEntrySize; overflow != 0 {
		if t.readonly {
			return fmt.Errorf("index file(path: %s, name: %s) size is not a multiple of %d", t.path, t.name, indexEntrySize)
		}
		if err := truncateFreezerFile(t.index, stat.Size()-overflow); err != nil {
			return err
		} // New file can't trigger this path
	}
	if !t.readonly {
		if err := atomicRenameSyncDir(t.path); err != nil {
			return err
		}
	}
	if err := t.repairIndex(); err != nil {
		return err
	}
	// Retrieve the file sizes and prepare for truncation. Note the file size
	// might be changed after index repair.
	if stat, err = t.index.Stat(); err != nil {
		return err
	}
	offsetsSize := stat.Size()
	if offsetsSize < indexEntrySize || offsetsSize%indexEntrySize != 0 {
		return fmt.Errorf("index file(path: %s, name: %s) has invalid repaired size %d", t.path, t.name, offsetsSize)
	}

	// Open the head file
	var (
		firstIndex  indexEntry
		lastIndex   indexEntry
		contentSize int64
		contentExp  int64
		verbose     bool
	)
	// Read index zero, determine what file is the earliest
	// and what item offset to use
	if _, err := t.index.ReadAt(buffer, 0); err != nil {
		return fmt.Errorf("read freezer table %s index header: %w", t.name, err)
	}
	firstIndex.unmarshalBinary(buffer)

	// Assign the tail fields with the first stored index.
	// The total removed items is represented with an uint32,
	// which is not enough in theory but enough in practice.
	// TODO: use uint64 to represent total removed items.
	t.tailId = firstIndex.filenum
	t.itemOffset.Store(uint64(firstIndex.offset))

	// Adjust the number of hidden items if it is less than the number of items
	// being removed. In read-only mode, represent the effective floor in memory
	// without replacing metadata on disk.
	hidden := t.metadata.virtualTail
	if t.itemOffset.Load() > hidden {
		if !t.readonly {
			if err := t.metadata.setVirtualTail(t.itemOffset.Load(), true); err != nil {
				return err
			}
		}
		hidden = t.itemOffset.Load()
	}
	t.itemHidden.Store(hidden)

	// Read the last index, use the default value in case the freezer is empty
	if offsetsSize == indexEntrySize {
		lastIndex = indexEntry{filenum: t.tailId, offset: 0}
	} else {
		if _, err := t.index.ReadAt(buffer, offsetsSize-indexEntrySize); err != nil {
			return fmt.Errorf("read freezer table %s last index entry: %w", t.name, err)
		}
		lastIndex.unmarshalBinary(buffer)
	}
	createdHeadFile := false
	if t.readonly {
		t.head, err = t.openFile(lastIndex.filenum, openFreezerFileForReadOnly)
	} else {
		_, exists, statErr := lstatRegularFile(t.dataFilePath(lastIndex.filenum))
		if statErr != nil {
			return statErr
		}
		if !exists {
			createdHeadFile = true
		}
		t.head, err = t.openFile(lastIndex.filenum, openFreezerFileForAppend)
	}
	if err != nil {
		return err
	}
	if stat, err = t.head.Stat(); err != nil {
		return err
	}
	contentSize = stat.Size()

	// Precompute the final payload-consistent (targetOffsetsSize, targetLastIndex)
	// strictly in memory BEFORE modifying index, metadata, or data files so any
	// reconciliation that would violate virtualTail, drop the sentinel, or fail on
	// missing shards fails closed non-destructively!
	contentExp = int64(lastIndex.offset)
	if contentExp != contentSize {
		if t.readonly {
			return fmt.Errorf("freezer table(path: %s, name: %s, num: %d) is corrupted", t.path, t.name, lastIndex.filenum)
		}
		simOffsetsSize := offsetsSize
		simLastIndex := lastIndex
		simContentSize := contentSize
		shardSizeCache := map[uint32]int64{lastIndex.filenum: contentSize}
		for int64(simLastIndex.offset) != simContentSize {
			if int64(simLastIndex.offset) < simContentSize {
				simContentSize = int64(simLastIndex.offset)
				break
			}
			newOffset := simOffsetsSize - indexEntrySize
			if newOffset < indexEntrySize {
				return fmt.Errorf("freezer table %s dangling index truncation would drop header sentinel", t.name)
			}
			simOffsetsSize = newOffset
			var nextLast indexEntry
			if simOffsetsSize == indexEntrySize {
				nextLast = indexEntry{filenum: t.tailId, offset: 0}
			} else {
				var entryBuf [indexEntrySize]byte
				if _, err := t.index.ReadAt(entryBuf[:], simOffsetsSize-indexEntrySize); err != nil {
					return fmt.Errorf("read freezer table %s rewound index entry: %w", t.name, err)
				}
				nextLast.unmarshalBinary(entryBuf[:])
			}
			if nextLast.filenum != simLastIndex.filenum {
				sz, ok := shardSizeCache[nextLast.filenum]
				if !ok {
					st, exists, stErr := lstatRegularFile(t.dataFilePath(nextLast.filenum))
					if stErr != nil {
						return stErr
					}
					if !exists {
						return fmt.Errorf("freezer table %s data file %04d missing: %w", t.name, nextLast.filenum, os.ErrNotExist)
					}
					sz = st.Size()
					shardSizeCache[nextLast.filenum] = sz
				}
				simContentSize = sz
			}
			simLastIndex = nextLast
		}
		simItems := t.itemOffset.Load() + uint64(simOffsetsSize/indexEntrySize-1)
		if simItems < t.metadata.virtualTail {
			return fmt.Errorf("freezer table %s payload reconciliation head %d falls below persisted virtualTail %d", t.name, simItems, t.metadata.virtualTail)
		}

		verbose = true
		if simOffsetsSize < offsetsSize {
			t.logger.Warn("Truncating dangling indexes", "indexes", offsetsSize/indexEntrySize, "indexed", contentExp, "stored", contentSize)
			if simOffsetsSize == indexEntrySize && (t.metadata.flushOffset > simOffsetsSize || t.metadata.flushOffsetRenamedDirty) {
				if err := t.metadata.setFlushOffset(simOffsetsSize, true); err != nil {
					return err
				}
			}
			if err := truncateFreezerFile(t.index, simOffsetsSize); err != nil {
				return err
			}
			offsetsSize = simOffsetsSize
			if t.metadata.flushOffset > offsetsSize || t.metadata.flushOffsetRenamedDirty {
				if err := t.metadata.setFlushOffset(offsetsSize, true); err != nil {
					return err
				}
			}
		}
		if simLastIndex.filenum != lastIndex.filenum {
			t.releaseFile(lastIndex.filenum)
			if t.head, err = t.openFile(simLastIndex.filenum, openFreezerFileForAppend); err != nil {
				return err
			}
			if stat, err = t.head.Stat(); err != nil {
				return err
			}
			contentSize = stat.Size()
		}
		lastIndex = simLastIndex
		contentExp = int64(lastIndex.offset)
		if contentExp < contentSize {
			t.logger.Warn("Truncating dangling head", "indexed", contentExp, "stored", contentSize)
			if err := truncateFreezerFile(t.head, contentExp); err != nil {
				return err
			}
			contentSize = contentExp
		}
	}
	// Sync() fails for read-only files on windows.
	if !t.readonly {
		// Ensure all reparation changes have been written to disk
		if err := t.index.Sync(); err != nil {
			return err
		}
		if err := t.head.Sync(); err != nil {
			return err
		}
		if err := t.metadata.file.Sync(); err != nil {
			return err
		}
		if createdHeadFile {
			if err := atomicRenameSyncDir(t.path); err != nil {
				return err
			}
		}
	}
	// Update the item and byte counters and return
	t.items.Store(t.itemOffset.Load() + uint64(offsetsSize/indexEntrySize-1)) // last indexEntry points to the end of the data file
	t.headBytes = contentSize
	t.headId = lastIndex.filenum

	// Delete the leftover files because of head/tail deletion in writable mode.
	if !t.readonly {
		t.releaseFilesAfter(t.headId, true)
		if _, err := t.releaseFilesBeforeWithError(t.tailId, true); err != nil {
			t.tailCleanupFromID = 0
			t.tailCleanupPending = true
			return err
		}
		t.tailCleanupFromID = t.tailId
	}

	// Close opened files and preopen all files
	if err := t.preopen(); err != nil {
		return err
	}
	if verbose {
		t.logger.Info("Freezer table opened", "items", t.items.Load(), "deleted", t.itemOffset.Load(), "hidden", t.itemHidden.Load(), "tailId", t.tailId, "headId", t.headId, "size", gtronlog.Bytes(uint64(t.headBytes)))
	} else {
		t.logger.Debug("Freezer table opened", "items", t.items.Load(), "size", gtronlog.Bytes(uint64(t.headBytes)))
	}
	return nil
}

func (t *freezerTable) repairIndex() error {
	stat, err := t.index.Stat()
	if err != nil {
		return err
	}
	size := stat.Size()

	// Validate the items in the index file to ensure the data integrity.
	// It's possible some garbage data is retained in the index file after
	// the power failures and should be truncated first.
	size, err = t.checkIndex(size)
	if err != nil {
		return err
	}
	// If legacy metadata is detected, attempt to recover the offset from the
	// index file to avoid clearing the entire table.
	if t.metadata.version == freezerTableV1 {
		// Skip truncation if the legacy metadata is opened in read-only mode.
		// Since all items in the legacy index file were forcibly synchronized,
		// data integrity is guaranteed. Therefore, it's safe to leave any extra
		// items untruncated in this special scenario.
		if t.readonly {
			return nil
		}
		t.logger.Info("Recovering freezer flushOffset for legacy table", "offset", size)
		return t.metadata.setFlushOffset(size, true)
	}

	if t.metadata.flushOffset < 0 || (t.metadata.flushOffset > 0 && (t.metadata.flushOffset < indexEntrySize || t.metadata.flushOffset%indexEntrySize != 0)) {
		return fmt.Errorf("index file(path: %s, name: %s) has invalid flushOffset %d", t.path, t.name, t.metadata.flushOffset)
	}
	if size >= indexEntrySize && t.metadata.virtualTail > 0 {
		var hdr [indexEntrySize]byte
		if _, readErr := t.index.ReadAt(hdr[:], 0); readErr != nil {
			return fmt.Errorf("read freezer table %s index header: %w", t.name, readErr)
		}
		var first indexEntry
		first.unmarshalBinary(hdr[:])
		effectiveSize := size
		if t.metadata.flushOffset >= indexEntrySize && t.metadata.flushOffset < effectiveSize {
			effectiveSize = t.metadata.flushOffset
		}
		durableItems := uint64(first.offset) + uint64(effectiveSize/indexEntrySize) - 1
		if durableItems < t.metadata.virtualTail {
			oppIdxName := fmt.Sprintf("%s.ridx", t.name)
			if t.config.noSnappy {
				oppIdxName = fmt.Sprintf("%s.cidx", t.name)
			}
			if _, oppErr := os.Stat(filepath.Join(t.path, oppIdxName)); errors.Is(oppErr, os.ErrNotExist) {
				return fmt.Errorf("index file(path: %s, name: %s) recoverable head %d is below persisted virtualTail %d", t.path, t.name, durableItems, t.metadata.virtualTail)
			}
		}
	}

	switch {
	case size == indexEntrySize && t.metadata.flushOffset == 0:
		// It's a new freezer table with no content.
		// In read-only mode, leave metadata untouched on disk.
		if t.readonly {
			return nil
		}
		// Move the flush offset to the end of the file.
		return t.metadata.setFlushOffset(size, true)

	case size == t.metadata.flushOffset:
		// flushOffset is aligned with the index file, all is well.
		return nil

	case size > t.metadata.flushOffset:
		// Never truncate an index below its mandatory 6-byte header sentinel
		// (e.g. from a corrupt/empty metadata file with flushOffset=0).
		if t.metadata.flushOffset < indexEntrySize {
			return fmt.Errorf("index file(path: %s, name: %s) has invalid flushOffset %d for size %d", t.path, t.name, t.metadata.flushOffset, size)
		}
		// Extra index items have been detected beyond the flush offset. Since these
		// entries correspond to data that has not been fully flushed to disk in the
		// last run (because of unclean shutdown), their integrity cannot be guaranteed.
		// To ensure consistency, these index items will be truncated, as there is no
		// reliable way to validate or recover their associated data.
		extraSize := size - t.metadata.flushOffset
		if t.readonly {
			return fmt.Errorf("index file(path: %s, name: %s) contains %d garbage data bytes", t.path, t.name, extraSize)
		}
		t.logger.Warn("Truncating freezer items after flushOffset", "size", extraSize)
		return truncateFreezerFile(t.index, t.metadata.flushOffset)

	default: // size < flushOffset
		// Reject a sentinel-only 6-byte index when metadata records a larger
		// synchronized flush boundary and no physical tail compaction occurred
		// (itemOffset == 0). Legitimate truncateHead(0) lowers flushOffset before
		// shortening the index to 6 bytes.
		if size == indexEntrySize && t.metadata.flushOffset > indexEntrySize {
			var hdr [indexEntrySize]byte
			if _, readErr := t.index.ReadAt(hdr[:], 0); readErr != nil {
				return fmt.Errorf("read freezer table %s index header: %w", t.name, readErr)
			}
			var first indexEntry
			first.unmarshalBinary(hdr[:])
			if first.offset == 0 {
				oppIdxName := fmt.Sprintf("%s.ridx", t.name)
				if t.config.noSnappy {
					oppIdxName = fmt.Sprintf("%s.cidx", t.name)
				}
				if _, oppErr := os.Stat(filepath.Join(t.path, oppIdxName)); errors.Is(oppErr, os.ErrNotExist) {
					return fmt.Errorf("index file(path: %s, name: %s) is sentinel-only while flushOffset is %d", t.path, t.name, t.metadata.flushOffset)
				}
			}
		}
		// Flush offset refers to a position larger than index file. The only
		// possible scenario for this is: a power failure or system crash has occurred after
		// truncating the segment in index file from head or tail, but without updating
		// the flush offset. In this case, automatically reset the flush offset with
		// the file size which implies the entire index file is complete.
		if t.readonly {
			return nil // do nothing in read only mode
		}
		t.logger.Warn("Rewinding freezer flushOffset", "old", t.metadata.flushOffset, "new", size)
		return t.metadata.setFlushOffset(size, true)
	}
}

// checkIndex validates the integrity of the index file. According to the design,
// the initial entry in the file denotes the earliest data file along with the
// count of deleted items. Following this, all subsequent entries in the file must
// be in order. This function identifies any corrupted entries and truncates items
// occurring after the corruption point.
//
// corruption can occur because of the power failure. In the Linux kernel, the
// file metadata update and data update are not necessarily performed at the
// same time. Typically, the metadata will be flushed/journalled ahead of the file
// data. Therefore, we make the pessimistic assumption that the file is first
// extended with invalid "garbage" data (normally zero bytes) and that afterwards
// the correct data replaces the garbage. As all the items in index file are
// supposed to be in-order, the leftover garbage must be truncated before the
// index data is utilized.
//
// It's important to note an exception that's unfortunately undetectable: when
// all index entries in the file are zero. Distinguishing whether they represent
// leftover garbage or if all items in the table have zero size is impossible.
// In such instances, the file will remain unchanged to prevent potential data
// loss or misinterpretation.
func (t *freezerTable) checkIndex(size int64) (int64, error) {
	if t.metadata != nil && t.metadata.version == freezerTableV2 && t.metadata.flushOffset < 0 {
		return 0, fmt.Errorf("index file(path: %s, name: %s) has negative metadata flushOffset %d", t.path, t.name, t.metadata.flushOffset)
	}
	// Move the read cursor to the beginning of the file
	_, err := t.index.Seek(0, io.SeekStart)
	if err != nil {
		return 0, err
	}
	fr := bufio.NewReader(t.index)

	var (
		start = time.Now()
		buff  = make([]byte, indexEntrySize)
		prev  indexEntry
		head  indexEntry

		read = func() (indexEntry, error) {
			n, err := io.ReadFull(fr, buff)
			if err != nil {
				return indexEntry{}, err
			}
			if n != indexEntrySize {
				return indexEntry{}, fmt.Errorf("failed to read from index, n: %d", n)
			}
			var entry indexEntry
			entry.unmarshalBinary(buff)
			return entry, nil
		}
		truncate = func(offset int64) (int64, error) {
			if t.readonly {
				return 0, fmt.Errorf("index file is corrupted at %d, size: %d", offset, size)
			}
			if offset >= indexEntrySize && uint64(head.offset)+uint64(offset/indexEntrySize)-1 < t.metadata.virtualTail {
				return 0, fmt.Errorf("index file(path: %s, name: %s) corruption at offset %d falls below virtualTail %d", t.path, t.name, offset, t.metadata.virtualTail)
			}
			if offset == indexEntrySize && t.metadata.version == freezerTableV2 && t.metadata.flushOffset > indexEntrySize && head.offset == 0 {
				return 0, fmt.Errorf("index file(path: %s, name: %s) is corrupted at synchronized boundary offset %d (flushOffset %d)", t.path, t.name, offset, t.metadata.flushOffset)
			}
			if err := truncateFreezerFile(t.index, offset); err != nil {
				return 0, err
			}
			t.logger.Warn("Truncated index file", "offset", offset, "truncated", gtronlog.Bytes(uint64(size-offset)))
			return offset, nil
		}
	)
	for offset := int64(0); offset < size; offset += indexEntrySize {
		entry, err := read()
		if err != nil {
			return 0, err
		}
		if offset == 0 {
			head = entry
			continue
		}
		// Ensure that the first non-head index refers to the earliest file,
		// or the next file if the earliest file has no space to place the
		// first item.
		if offset == indexEntrySize {
			if entry.filenum != head.filenum && entry.filenum != head.filenum+1 {
				t.logger.Error("Corrupted index item detected", "earliest", head.filenum, "filenumber", entry.filenum)
				return truncate(offset)
			}
			prev = entry
			continue
		}
		// ensure two consecutive index items are in order
		if err := t.checkIndexItems(prev, entry); err != nil {
			t.logger.Error("Corrupted index item detected", "err", err)
			return truncate(offset)
		}
		prev = entry
	}
	// Move the read cursor to the end of the file. While theoretically, the
	// cursor should reach the end by reading all the items in the file, perform
	// the seek operation anyway as a precaution.
	_, err = t.index.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}
	t.logger.Debug("Verified index file", "items", size/indexEntrySize, "elapsed", gtronlog.Duration(time.Since(start)))
	return size, nil
}

// checkIndexItems validates the correctness of two consecutive index items based
// on the following rules:
//
//   - The file number of two consecutive index items must either be the same or
//     increase monotonically. If the file number decreases or skips in a
//     non-sequential manner, the index item is considered invalid.
//
//   - For index items with the same file number, the data offset must be in
//     non-decreasing order. Note: Two index items with the same file number
//     and the same data offset are permitted if the entry size is zero.
//
//   - The first index item in a new data file must not have a zero data offset.
func (t *freezerTable) checkIndexItems(a, b indexEntry) error {
	if b.filenum != a.filenum && b.filenum != a.filenum+1 {
		return fmt.Errorf("index items with inconsistent file number, prev: %d, next: %d", a.filenum, b.filenum)
	}
	if b.filenum == a.filenum && b.offset < a.offset {
		return fmt.Errorf("index items with unordered offset, prev: %d, next: %d", a.offset, b.offset)
	}
	if b.filenum == a.filenum+1 && b.offset == 0 {
		return fmt.Errorf("index items with zero offset, file number: %d", b.filenum)
	}
	return nil
}

// preopen opens all files that the freezer will need. This method should be called from an init-context,
// since it assumes that it doesn't have to bother with locking
// The rationale for doing preopen is to not have to do it from within Retrieve, thus not needing to ever
// obtain a write-lock within Retrieve.
func (t *freezerTable) recordFrozenShardSize(id uint32, sz uint64) {
	if t.frozenShardSizes == nil {
		t.frozenShardSizes = make(map[uint32]uint64)
	}
	if prev, ok := t.frozenShardSizes[id]; ok {
		if t.frozenShardBytes >= prev {
			t.frozenShardBytes -= prev
		} else {
			t.frozenShardBytes = 0
		}
	}
	t.frozenShardSizes[id] = sz
	t.frozenShardBytes += sz
}

func (t *freezerTable) dropFrozenShardSize(id uint32) {
	if t.frozenShardSizes == nil {
		return
	}
	if prev, ok := t.frozenShardSizes[id]; ok {
		if t.frozenShardBytes >= prev {
			t.frozenShardBytes -= prev
		} else {
			t.frozenShardBytes = 0
		}
		delete(t.frozenShardSizes, id)
		if t.hiddenPrefixValid {
			if id == t.hiddenPrefixTailId && t.hiddenPrefixTailId < t.hiddenPrefixEndId {
				if t.hiddenPrefixBytes >= prev {
					t.hiddenPrefixBytes -= prev
				} else {
					t.hiddenPrefixBytes = 0
				}
				t.hiddenPrefixTailId++
			} else if id >= t.hiddenPrefixTailId && id < t.hiddenPrefixEndId {
				t.hiddenPrefixValid = false
			}
		}
	}
}

func (t *freezerTable) resetHiddenPrefixCacheLocked() {
	t.hiddenPrefixValid = false
	t.hiddenPrefixTailId = 0
	t.hiddenPrefixEndId = 0
	t.hiddenPrefixBytes = 0
}

// updateHiddenPrefixCacheLocked incrementally maintains the cumulative byte sum
// of frozen shards [t.tailId, endFilenum) strictly under t.lock.Lock() so
// sequential virtual tail advancement performs O(delta) shard lookups instead
// of O(shards^2), with zero mutation under RLock() (R24-P2-7).
func (t *freezerTable) updateHiddenPrefixCacheLocked(endFilenum uint32) error {
	if endFilenum <= t.tailId {
		t.hiddenPrefixValid = true
		t.hiddenPrefixTailId = t.tailId
		t.hiddenPrefixEndId = t.tailId
		t.hiddenPrefixBytes = 0
		return nil
	}
	var (
		total uint64
		start uint32 = t.tailId
	)
	if t.hiddenPrefixValid && t.hiddenPrefixTailId == t.tailId && t.hiddenPrefixEndId <= endFilenum {
		total = t.hiddenPrefixBytes
		start = t.hiddenPrefixEndId
	}
	for id := start; id < endFilenum; id++ {
		v1HiddenShardLookupCount.Add(1)
		sz, err := t.shardSizeNolock(id)
		if err != nil {
			t.resetHiddenPrefixCacheLocked()
			return err
		}
		total += sz
	}
	t.hiddenPrefixValid = true
	t.hiddenPrefixTailId = t.tailId
	t.hiddenPrefixEndId = endFilenum
	t.hiddenPrefixBytes = total
	return nil
}

func (t *freezerTable) preopen() (err error) {
	// The repair might have already opened (some) files
	t.releaseFilesAfter(0, false)
	t.frozenShardSizes = make(map[uint32]uint64)
	t.frozenShardBytes = 0
	t.resetHiddenPrefixCacheLocked()

	// Open all except head in RDONLY and seed incremental shard-size accounting
	// once so ordinary sizeNolock() and pruneTailFiles() remain O(1).
	for i := t.tailId; i < t.headId; i++ {
		f, openErr := t.openFile(i, openFreezerFileForReadOnly)
		if openErr != nil {
			return openErr
		}
		st, statErr := f.Stat()
		if statErr != nil {
			return statErr
		}
		if st.Size() > 0 {
			t.recordFrozenShardSize(i, uint64(st.Size()))
		} else {
			t.recordFrozenShardSize(i, 0)
		}
	}
	if t.readonly {
		t.head, err = t.openFile(t.headId, openFreezerFileForReadOnly)
	} else {
		// Open head in read/write
		t.head, err = t.openFile(t.headId, openFreezerFileForAppend)
	}
	return err
}

// prepareTruncateHead validates strictly without mutating index, metadata, or
// data files that truncating this table back to items can reach a regular,
// non-shortened, writable target data shard whose pathname still matches the
// open descriptor (and settles any pending tail dir sync).
// Called across every table before TruncateHead mutates any sibling (R23-P2-4).
func (t *freezerTable) prepareTruncateHead(items uint64) error {
	t.lock.Lock()
	defer t.lock.Unlock()

	existing := t.items.Load()
	if existing <= items {
		return nil
	}
	if items < t.itemHidden.Load() {
		return errors.New("truncation below tail")
	}
	if err := t.ensureTailDirSynced(); err != nil {
		return err
	}
	length := items - t.itemOffset.Load()
	var expected indexEntry
	if length == 0 {
		expected = indexEntry{filenum: t.tailId, offset: 0}
	} else {
		buffer := make([]byte, indexEntrySize)
		if _, err := t.index.ReadAt(buffer, int64(length*indexEntrySize)); err != nil {
			return err
		}
		expected.unmarshalBinary(buffer)
	}
	targetPath := t.dataFilePath(expected.filenum)
	pathInfo, exists, statErr := lstatRegularFile(targetPath)
	if statErr != nil {
		return statErr
	}
	if !exists {
		return fmt.Errorf("freezer table %s data file %04d missing: %w", t.name, expected.filenum, os.ErrNotExist)
	}
	if expected.filenum != t.headId {
		if pathInfo.Size() < int64(expected.offset) {
			return fmt.Errorf("freezer table %s data file %04d is truncated (%d bytes < target offset %d)", t.name, expected.filenum, pathInfo.Size(), expected.offset)
		}
		// Verify the pathname still matches any retained open descriptor for
		// expected.filenum BEFORE mutating any sibling (R24-P2-5).
		if openFile := t.files[expected.filenum]; openFile != nil {
			openInfo, openStatErr := openFile.Stat()
			if openStatErr != nil {
				return openStatErr
			}
			if !os.SameFile(pathInfo, openInfo) {
				return fmt.Errorf("freezer table %s data file %04d no longer matches open descriptor", t.name, expected.filenum)
			}
		}
		// Verify writable access and regular-file identity BEFORE truncating
		// any sibling's index or metadata (R23-P2-4).
		probe, openErr := os.OpenFile(targetPath, os.O_RDWR, 0644)
		if openErr != nil {
			return fmt.Errorf("freezer table %s data file %04d is not writable: %w", t.name, expected.filenum, openErr)
		}
		probeInfo, probeStatErr := probe.Stat()
		_ = probe.Close()
		if probeStatErr != nil {
			return probeStatErr
		}
		if !os.SameFile(pathInfo, probeInfo) {
			return fmt.Errorf("freezer table %s data file %04d changed identity during preflight", t.name, expected.filenum)
		}
		if probeInfo.Size() < int64(expected.offset) {
			return fmt.Errorf("freezer table %s data file %04d is truncated (%d bytes < target offset %d)", t.name, expected.filenum, probeInfo.Size(), expected.offset)
		}
	} else {
		headStat, headStatErr := t.head.Stat()
		if headStatErr != nil {
			return headStatErr
		}
		if !os.SameFile(pathInfo, headStat) {
			return fmt.Errorf("freezer table %s head data file %04d no longer matches open descriptor", t.name, expected.filenum)
		}
		if headStat.Size() < int64(expected.offset) {
			return fmt.Errorf("freezer table %s data file %04d is truncated (%d bytes < target offset %d)", t.name, expected.filenum, headStat.Size(), expected.offset)
		}
	}
	return nil
}

// truncateHead discards any recent data above the provided threshold number.
func (t *freezerTable) truncateHead(items uint64) error {
	t.lock.Lock()
	defer t.lock.Unlock()

	// Ensure the given truncate target falls in the correct range
	existing := t.items.Load()
	if existing <= items {
		return nil
	}
	if items < t.itemHidden.Load() {
		return errors.New("truncation below tail")
	}
	// We need to truncate, save the old size for metrics tracking
	oldSize, err := t.sizeNolock()
	if err != nil {
		return err
	}
	// Something's out of sync, truncate the table's offset index
	logFn := t.logger.Debug
	if existing > items+1 {
		logFn = t.logger.Warn // Only loud warn if we delete multiple items
	}
	logFn("Truncating freezer table", "items", existing, "limit", items)

	// Truncate the index file first, the tail position is also considered
	// when calculating the new freezer table length.
	if err := t.ensureTailDirSynced(); err != nil {
		return err
	}
	length := items - t.itemOffset.Load()
	newOffset := (length + 1) * indexEntrySize
	// Read and validate the target data shard BEFORE mutating index or metadata
	// so truncating back to a missing or shortened earlier shard fails closed
	// without destroying index/metadata or zero-extending the short shard.
	var expected indexEntry
	if length == 0 {
		expected = indexEntry{filenum: t.tailId, offset: 0}
	} else {
		buffer := make([]byte, indexEntrySize)
		if _, err := t.index.ReadAt(buffer, int64(length*indexEntrySize)); err != nil {
			return err
		}
		expected.unmarshalBinary(buffer)
	}
	if expected.filenum != t.headId {
		st, exists, statErr := lstatRegularFile(t.dataFilePath(expected.filenum))
		if statErr != nil {
			return statErr
		}
		if !exists {
			return fmt.Errorf("freezer table %s data file %04d missing: %w", t.name, expected.filenum, os.ErrNotExist)
		}
		if st.Size() < int64(expected.offset) {
			return fmt.Errorf("freezer table %s data file %04d is truncated (%d bytes < target offset %d)", t.name, expected.filenum, st.Size(), expected.offset)
		}
		if openFile := t.files[expected.filenum]; openFile != nil {
			openInfo, openErr := openFile.Stat()
			if openErr != nil {
				return openErr
			}
			if !os.SameFile(st, openInfo) {
				return fmt.Errorf("freezer table %s data file %04d no longer matches open descriptor", t.name, expected.filenum)
			}
			if openInfo.Size() < int64(expected.offset) {
				return fmt.Errorf("freezer table %s data file %04d is truncated (%d bytes < target offset %d)", t.name, expected.filenum, openInfo.Size(), expected.offset)
			}
		}
	} else {
		pathInfo, exists, pathErr := lstatRegularFile(t.dataFilePath(expected.filenum))
		if pathErr != nil {
			return pathErr
		}
		if !exists {
			return fmt.Errorf("freezer table %s data file %04d missing: %w", t.name, expected.filenum, os.ErrNotExist)
		}
		st, statErr := t.head.Stat()
		if statErr != nil {
			return statErr
		}
		if !os.SameFile(pathInfo, st) {
			return fmt.Errorf("freezer table %s data file %04d no longer matches open descriptor", t.name, expected.filenum)
		}
		if st.Size() < int64(expected.offset) {
			return fmt.Errorf("freezer table %s data file %04d is truncated (%d bytes < target offset %d)", t.name, expected.filenum, st.Size(), expected.offset)
		}
	}
	if newOffset == indexEntrySize && (t.metadata.flushOffset > int64(newOffset) || t.metadata.flushOffsetRenamedDirty) {
		// Lower flushOffset to the 6-byte sentinel BEFORE truncating the index
		// to 6 bytes whenever the persisted metadata offset may exceed 6 bytes
		// (including flushOffsetRenamedDirty after a post-rename metadata fsync
		// error), so a legitimate interrupted truncateHead(0) can never look
		// like historical corruption (6-byte sentinel with larger flushOffset).
		if err := t.metadata.setFlushOffset(int64(newOffset), true); err != nil {
			return err
		}
	}
	if err := truncateFreezerFile(t.index, int64(newOffset)); err != nil {
		return err
	}
	if err := t.index.Sync(); err != nil {
		return err
	}
	// If the index file is truncated beyond the flush offset (or a prior
	// post-rename metadata sync failed leaving flushOffsetRenamedDirty), move
	// the flush offset back to the new end of the file. A crash may occur
	// before the offset is updated, leaving a dangling reference that points
	// to a position outside the file. If so, the offset will be reset to the
	// new end of the file during the next run.
	if t.metadata.flushOffset > int64(newOffset) || t.metadata.flushOffsetRenamedDirty {
		if err := t.metadata.setFlushOffset(int64(newOffset), true); err != nil {
			return err
		}
	}
	// We might need to truncate back to older files
	if expected.filenum != t.headId {
		// If already open for reading, force-reopen for writing
		t.releaseFile(expected.filenum)
		newHead, err := t.openFile(expected.filenum, openFreezerFileForAppend)
		if err != nil {
			return err
		}
		// Release any files _after the current head -- both the previous head
		// and any files which may have been opened for reading
		t.releaseFilesAfter(expected.filenum, true)
		t.dropFrozenShardSize(expected.filenum)

		// Set back the historic head
		t.head = newHead
		t.headId = expected.filenum
	}
	if err := truncateFreezerFile(t.head, int64(expected.offset)); err != nil {
		return err
	}
	if err := t.head.Sync(); err != nil {
		return err
	}
	// All data files truncated, set internal counters and return
	t.headBytes = int64(expected.offset)
	t.items.Store(items)

	// Retrieve the new size and update the total size counter
	newSize, err := t.sizeNolock()
	if err != nil {
		return err
	}
	switch {
	case oldSize > newSize:
		t.sizeGauge.Dec(int64(oldSize - newSize))
	case newSize > oldSize:
		t.sizeGauge.Inc(int64(newSize - oldSize))
	}
	return nil
}

// truncateTail marks old data below items as hidden. It updates the virtual
// tail only; physical file deletion is a later compaction step once an entire
// data file falls below the hidden range.
func (t *freezerTable) truncateTail(items uint64) error {
	t.lock.Lock()
	defer t.lock.Unlock()

	if !t.config.prunable {
		return errors.New("tail truncation disabled")
	}
	existing := t.items.Load()
	if items > existing {
		return errors.New("tail truncation above head")
	}
	hidden := t.itemHidden.Load()
	if items <= hidden {
		return nil
	}
	if err := t.ensureFlushCoversLocked(items); err != nil {
		return err
	}
	oldSize, err := t.sizeNolock()
	if err != nil {
		return err
	}
	t.logger.Debug("Truncating freezer table tail", "hidden", hidden, "limit", items)
	if err := t.metadata.setVirtualTail(items, true); err != nil {
		return err
	}
	t.itemHidden.Store(items)
	if items > t.itemOffset.Load() {
		if indices, idxErr := t.getIndices(items-1, 1); idxErr == nil {
			_ = t.updateHiddenPrefixCacheLocked(indices[1].filenum)
		} else {
			t.resetHiddenPrefixCacheLocked()
		}
	} else {
		_ = t.updateHiddenPrefixCacheLocked(t.tailId)
	}
	newSize, err := t.sizeNolock()
	if err != nil {
		return err
	}
	switch {
	case oldSize > newSize:
		t.sizeGauge.Dec(int64(oldSize - newSize))
	case newSize > oldSize:
		t.sizeGauge.Inc(int64(newSize - oldSize))
	}
	return nil
}

// plannedPhysicalPruneRange inspects strictly read-only whether pruneTailFiles
// would physically delete any shard or truncate payload data and returns the
// half-open logical row range [from, to) whose V1 payload would be reclaimed.
func (t *freezerTable) plannedPhysicalPruneRange() (from, to uint64, needsPrune bool, err error) {
	t.lock.RLock()
	defer t.lock.RUnlock()

	if t.readonly {
		return 0, 0, false, errReadOnly
	}
	if !t.config.prunable {
		return 0, 0, false, errors.New("tail truncation disabled")
	}
	if t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return 0, 0, false, errClosed
	}
	items := t.items.Load()
	hidden := t.itemHidden.Load()
	physicalTail := t.itemOffset.Load()
	if hidden <= physicalTail && !t.tailCleanupPending && !t.tailDirSyncPending {
		return 0, 0, false, nil
	}
	if hidden > items {
		return 0, 0, false, errors.New("hidden tail above head")
	}
	hasRange := false
	if t.tailCleanupPending || t.tailDirSyncPending {
		from = 0
		to = physicalTail
		hasRange = true
	}
	if hidden > physicalTail {
		if hidden == items {
			if !hasRange {
				from = physicalTail
			}
			if items > to {
				to = items
			}
			hasRange = true
		} else {
			indices, gErr := t.getIndices(hidden, 1)
			if gErr != nil {
				return 0, 0, false, gErr
			}
			_, _, retainedFile := indices[0].bounds(indices[1])
			if retainedFile > t.tailId {
				firstEndIndex, fErr := t.firstIndexEntryInFile(retainedFile, hidden)
				if fErr != nil {
					return 0, 0, false, fErr
				}
				newPhysicalTail := physicalTail + firstEndIndex - 1
				if newPhysicalTail > physicalTail {
					if !hasRange {
						from = physicalTail
					}
					if newPhysicalTail > to {
						to = newPhysicalTail
					}
					hasRange = true
				}
			}
		}
	}
	return from, to, hasRange, nil
}

// pruneTailFiles physically removes data shards that are completely below the
// virtual tail. If the virtual tail falls inside a shard, the shard is kept and
// the physical item offset advances only to that shard's first item.
func (t *freezerTable) pruneTailFiles() (uint64, error) {
	t.lock.Lock()
	defer t.lock.Unlock()

	if t.readonly {
		return 0, errReadOnly
	}
	if !t.config.prunable {
		return 0, errors.New("tail truncation disabled")
	}
	if t.index == nil || t.head == nil || t.metadata.file == nil {
		return 0, errClosed
	}
	items := t.items.Load()
	hidden := t.itemHidden.Load()
	physicalTail := t.itemOffset.Load()
	if hidden <= physicalTail && !t.tailCleanupPending && !t.tailDirSyncPending {
		return 0, nil
	}
	if hidden > items {
		return 0, errors.New("hidden tail above head")
	}

	oldSize, err := t.sizeNolock()
	if err != nil {
		return 0, err
	}
	applySizeDelta := func() error {
		newSize, sizeErr := t.sizeNolock()
		if sizeErr != nil {
			return sizeErr
		}
		switch {
		case oldSize > newSize:
			t.sizeGauge.Dec(int64(oldSize - newSize))
		case newSize > oldSize:
			t.sizeGauge.Inc(int64(newSize - oldSize))
		}
		oldSize = newSize
		return nil
	}
	var pendingRemoved uint64
	if t.tailCleanupPending || t.tailDirSyncPending {
		if err := t.ensureTailDirSynced(); err != nil {
			return 0, err
		}
		fromID := t.tailCleanupFromID
		if !t.tailCleanupPending {
			fromID = t.tailId
		}
		removed, err := t.releaseFilesInRangeWithError(fromID, t.tailId, true, true)
		pendingRemoved += removed
		if err != nil {
			_ = applySizeDelta()
			return pendingRemoved, err
		}
		if t.itemOffset.Load() == items && t.headBytes != 0 {
			if err := truncateFreezerFile(t.head, 0); err != nil {
				_ = applySizeDelta()
				return pendingRemoved, err
			}
			t.headBytes = 0
		}
		if err := t.doSync(); err != nil {
			_ = applySizeDelta()
			return pendingRemoved, err
		}
		t.tailCleanupPending = false
		t.tailCleanupFromID = t.tailId
		if err := applySizeDelta(); err != nil {
			return pendingRemoved, err
		}
		physicalTail = t.itemOffset.Load()
		if hidden <= physicalTail {
			return pendingRemoved, nil
		}
	}
	oldTailID := t.tailId
	retainedFile := t.headId
	newPhysicalTail := items
	copyOffset := int64(0)
	if hidden == items {
		stat, err := t.index.Stat()
		if err != nil {
			return pendingRemoved, err
		}
		copyOffset = stat.Size()
	} else {
		indices, err := t.getIndices(hidden, 1)
		if err != nil {
			return pendingRemoved, err
		}
		_, _, retainedFile = indices[0].bounds(indices[1])
		if retainedFile <= oldTailID {
			return pendingRemoved, nil
		}
		firstEndIndex, err := t.firstIndexEntryInFile(retainedFile, hidden)
		if err != nil {
			return pendingRemoved, err
		}
		newPhysicalTail = physicalTail + firstEndIndex - 1
		copyOffset = int64(firstEndIndex * indexEntrySize)
	}
	if newPhysicalTail <= physicalTail && hidden != items {
		return pendingRemoved, nil
	}
	if newPhysicalTail > uint64(^uint32(0)) {
		return pendingRemoved, errors.New("physical tail exceeds freezer index encoding")
	}

	if err := t.doSync(); err != nil {
		return pendingRemoved, err
	}
	indexPath := t.index.Name()
	if err := t.index.Close(); err != nil {
		return pendingRemoved, err
	}
	t.index = nil
	header := indexEntry{filenum: retainedFile, offset: uint32(newPhysicalTail)}
	if err := copyFrom(indexPath, indexPath, uint64(copyOffset), func(f *os.File) error {
		_, err := f.Write(header.append(nil))
		return err
	}); err != nil {
		if reopenErr := t.reopenIndex(indexPath); reopenErr != nil {
			return pendingRemoved, errors.Join(err, reopenErr)
		}
		var hdr [indexEntrySize]byte
		if _, readErr := t.index.ReadAt(hdr[:], 0); readErr != nil {
			_ = t.index.Close()
			t.index = nil
			return pendingRemoved, errors.Join(err, readErr)
		}
		var reopenedHeader indexEntry
		reopenedHeader.unmarshalBinary(hdr[:])
		t.tailId = reopenedHeader.filenum
		for fnum := oldTailID; fnum < t.tailId; fnum++ {
			t.dropFrozenShardSize(fnum)
		}
		t.itemOffset.Store(uint64(reopenedHeader.offset))
		if reopenedHeader.filenum == retainedFile && uint64(reopenedHeader.offset) == newPhysicalTail {
			t.tailDirSyncPending = true
			t.recordPendingTailCleanupFrom(oldTailID)
		}
		if newSize, sizeErr := t.sizeNolock(); sizeErr == nil {
			switch {
			case oldSize > newSize:
				t.sizeGauge.Dec(int64(oldSize - newSize))
			case newSize > oldSize:
				t.sizeGauge.Inc(int64(newSize - oldSize))
			}
		}
		return pendingRemoved, err
	}
	if err := t.reopenIndex(indexPath); err != nil {
		return pendingRemoved, err
	}

	t.tailId = retainedFile
	t.itemOffset.Store(newPhysicalTail)
	removedFiles, err := t.releaseFilesInRangeWithError(oldTailID, retainedFile, true, false)
	removedFiles += pendingRemoved
	if err != nil {
		t.recordPendingTailCleanupFrom(oldTailID)
		_ = applySizeDelta()
		return removedFiles, err
	}
	if hidden == items {
		if err := truncateFreezerFile(t.head, 0); err != nil {
			t.recordPendingTailCleanupFrom(retainedFile)
			_ = applySizeDelta()
			return removedFiles, err
		}
		t.headBytes = 0
	}
	if err := t.doSync(); err != nil {
		t.recordPendingTailCleanupFrom(retainedFile)
		_ = applySizeDelta()
		return removedFiles, err
	}
	t.tailCleanupPending = false
	t.tailCleanupFromID = retainedFile

	if err := applySizeDelta(); err != nil {
		return removedFiles, err
	}
	return removedFiles, nil
}

func (t *freezerTable) firstIndexEntryInFile(fileID uint32, maxItem uint64) (uint64, error) {
	physicalTail := t.itemOffset.Load()
	if maxItem < physicalTail {
		return 0, errors.New("max item below physical tail")
	}
	low, high := uint64(1), maxItem-physicalTail+1
	buffer := make([]byte, indexEntrySize)
	for low < high {
		mid := low + (high-low)/2
		entry, err := t.readIndexEntry(mid, buffer)
		if err != nil {
			return 0, err
		}
		if entry.filenum >= fileID {
			high = mid
		} else {
			low = mid + 1
		}
	}
	entry, err := t.readIndexEntry(low, buffer)
	if err != nil {
		return 0, err
	}
	if entry.filenum != fileID {
		return 0, fmt.Errorf("missing first index entry for data file %d", fileID)
	}
	return low, nil
}

func (t *freezerTable) readIndexEntry(index uint64, buffer []byte) (indexEntry, error) {
	var entry indexEntry
	if len(buffer) < indexEntrySize {
		buffer = make([]byte, indexEntrySize)
	}
	if _, err := t.index.ReadAt(buffer[:indexEntrySize], int64(index*indexEntrySize)); err != nil {
		return entry, err
	}
	entry.unmarshalBinary(buffer[:indexEntrySize])
	return entry, nil
}

func (t *freezerTable) shardSizeNolock(id uint32) (uint64, error) {
	if id == t.headId {
		if t.headBytes <= 0 {
			return 0, nil
		}
		return uint64(t.headBytes), nil
	}
	if sz, ok := t.frozenShardSizes[id]; ok {
		return sz, nil
	}
	v1ShardStatCallCount.Add(1)
	if file := t.files[id]; file != nil {
		st, err := file.Stat()
		if err != nil {
			return 0, err
		}
		var sz uint64
		if st.Size() > 0 {
			sz = uint64(st.Size())
		}
		return sz, nil
	}
	st, err := os.Stat(t.dataFilePath(id))
	if err != nil {
		return 0, err
	}
	var sz uint64
	if st.Size() > 0 {
		sz = uint64(st.Size())
	}
	return sz, nil
}

// sizeHidden returns the total data size of hidden items in the freezer table.
// This function assumes the lock is already held.
func (t *freezerTable) sizeHidden() (uint64, error) {
	hidden, offset := t.itemHidden.Load(), t.itemOffset.Load()
	if hidden <= offset {
		return 0, nil
	}
	indices, err := t.getIndices(hidden-1, 1)
	if err != nil {
		return 0, err
	}
	end := indices[1]
	var total uint64
	if t.hiddenPrefixValid && t.hiddenPrefixTailId == t.tailId && t.hiddenPrefixEndId == end.filenum {
		total = t.hiddenPrefixBytes
	} else {
		for id := t.tailId; id < end.filenum; id++ {
			v1HiddenShardLookupCount.Add(1)
			sz, err := t.shardSizeNolock(id)
			if err != nil {
				return 0, err
			}
			total += sz
		}
	}
	total += uint64(end.offset)
	return total, nil
}

// Close closes all opened files and finalizes the freezer table for use.
// This operation must be completed before shutdown to prevent the loss of
// recent writes. All open descriptors are closed even if doSync fails.
func (t *freezerTable) Close() error {
	return t.closeWithSync(true)
}

// closeWithoutSync releases open descriptors without synchronizing or advancing
// flushOffset. Used when closing a poisoned freezer or failed table open so
// unresolved physical writes can never be promoted into committed metadata.
func (t *freezerTable) closeWithoutSync() error {
	return t.closeWithSync(false)
}

func (t *freezerTable) closeWithSync(sync bool) error {
	t.lock.Lock()
	defer t.lock.Unlock()

	var errs []error
	if sync {
		if err := t.doSync(); err != nil {
			errs = append(errs, err)
		}
	}
	doClose := func(f *os.File) {
		if f == nil {
			return
		}
		if err := f.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	doClose(t.index)
	if t.metadata != nil {
		doClose(t.metadata.file)
		t.metadata.file = nil
	}
	closedHead := false
	for id, f := range t.files {
		if f == t.head {
			closedHead = true
		}
		doClose(f)
		delete(t.files, id)
	}
	if t.head != nil && !closedHead {
		doClose(t.head)
	}
	t.index = nil
	t.head = nil
	t.frozenShardSizes = nil
	t.frozenShardBytes = 0
	t.resetHiddenPrefixCacheLocked()

	return errors.Join(errs...)
}

// openFile assumes that the write-lock is held by the caller
func (t *freezerTable) openFile(num uint32, opener func(string) (*os.File, error)) (f *os.File, err error) {
	var exist bool
	if f, exist = t.files[num]; !exist {
		path := t.dataFilePath(num)
		if err := rejectNonRegularPath(path); err != nil {
			return nil, err
		}
		f, err = opener(path)
		if err != nil {
			return nil, err
		}
		t.files[num] = f
	}
	return f, err
}

func (t *freezerTable) dataFilePath(num uint32) string {
	var name string
	if t.config.noSnappy {
		name = fmt.Sprintf("%s.%04d.rdat", t.name, num)
	} else {
		name = fmt.Sprintf("%s.%04d.cdat", t.name, num)
	}
	return filepath.Join(t.path, name)
}

func (t *freezerTable) reopenIndex(path string) error {
	index, err := openFreezerFileForAppend(path)
	if err != nil {
		return err
	}
	t.index = index
	return nil
}

// releaseFile closes a file, and removes it from the open file cache.
// Assumes that the caller holds the write lock
func (t *freezerTable) releaseFile(num uint32) {
	if f, exist := t.files[num]; exist {
		delete(t.files, num)
		f.Close()
	}
}

// releaseFilesAfter closes all open files with a higher number, and optionally also deletes the files
func (t *freezerTable) releaseFilesAfter(num uint32, remove bool) {
	for fnum, f := range t.files {
		if fnum > num {
			delete(t.files, fnum)
			t.dropFrozenShardSize(fnum)
			f.Close()
			if remove {
				os.Remove(f.Name())
			}
		}
	}
}

// releaseFilesBefore closes all open files with a lower number, and optionally also deletes the files
func (t *freezerTable) releaseFilesBefore(num uint32, remove bool) {
	_, _ = t.releaseFilesBeforeWithError(num, remove)
}

var (
	v1ShardRemoveCallCount   atomic.Uint64
	v1ShardMapVisitCount     atomic.Uint64
	v1ShardStatCallCount     atomic.Uint64
	v1HiddenShardLookupCount atomic.Uint64
	v1IndexCopyBytesTotal    atomic.Uint64
)

func (t *freezerTable) recordPendingTailCleanupFrom(fromID uint32) {
	if !t.tailCleanupPending || fromID < t.tailCleanupFromID {
		t.tailCleanupFromID = fromID
	}
	t.tailCleanupPending = true
}

func (t *freezerTable) releaseFilesBeforeWithError(num uint32, remove bool) (uint64, error) {
	return t.releaseFilesInRangeWithError(0, num, remove, true)
}

func (t *freezerTable) releaseFilesInRangeWithError(fromID, toID uint32, remove bool, scanDir bool) (uint64, error) {
	var (
		removed uint64
		errs    []error
	)
	if !scanDir {
		// Bounded O(toID - fromID) ordinary pruning: look up ONLY newly
		// superseded shard IDs in t.files instead of scanning the entire open
		// descriptor map (R23-P2-5).
		for fnum := fromID; fnum < toID; fnum++ {
			v1ShardMapVisitCount.Add(1)
			t.dropFrozenShardSize(fnum)
			var path string
			if f, exist := t.files[fnum]; exist {
				delete(t.files, fnum)
				path = f.Name()
				if err := f.Close(); err != nil {
					errs = append(errs, err)
				}
			}
			if remove {
				if path == "" {
					path = t.dataFilePath(fnum)
				}
				v1ShardRemoveCallCount.Add(1)
				if err := os.Remove(path); err != nil {
					if !os.IsNotExist(err) {
						errs = append(errs, err)
					}
				} else {
					removed++
				}
			}
		}
		if remove && toID > fromID {
			if err := syncDir(t.path); err != nil {
				errs = append(errs, err)
			}
		}
		return removed, errors.Join(errs...)
	}

	removedSet := make(map[uint32]struct{})
	for fnum, f := range t.files {
		v1ShardMapVisitCount.Add(1)
		if fnum < toID {
			delete(t.files, fnum)
			t.dropFrozenShardSize(fnum)
			if err := f.Close(); err != nil {
				errs = append(errs, err)
			}
			if remove {
				v1ShardRemoveCallCount.Add(1)
				removedSet[fnum] = struct{}{}
				if err := os.Remove(f.Name()); err != nil {
					if !os.IsNotExist(err) {
						errs = append(errs, err)
					}
				} else {
					removed++
				}
			}
		}
	}
	if remove && toID > fromID {
		if toID-fromID > 16 {
			entries, err := os.ReadDir(t.path)
			if err != nil {
				errs = append(errs, err)
			} else {
				for _, entry := range entries {
					if entry.IsDir() {
						continue
					}
					tbl, fnum, compressed, ok := parseV1TableShardNameWithNum(entry.Name())
					if !ok || tbl != t.name || compressed == t.config.noSnappy {
						continue
					}
					if fnum < fromID || fnum >= toID {
						continue
					}
					t.dropFrozenShardSize(fnum)
					if _, done := removedSet[fnum]; done {
						continue
					}
					v1ShardRemoveCallCount.Add(1)
					if rmErr := os.Remove(filepath.Join(t.path, entry.Name())); rmErr != nil {
						if !os.IsNotExist(rmErr) {
							errs = append(errs, rmErr)
						}
					} else {
						removed++
					}
				}
			}
		} else {
			for fnum := fromID; fnum < toID; fnum++ {
				t.dropFrozenShardSize(fnum)
				if _, done := removedSet[fnum]; done {
					continue
				}
				v1ShardRemoveCallCount.Add(1)
				if err := os.Remove(t.dataFilePath(fnum)); err != nil {
					if !os.IsNotExist(err) {
						errs = append(errs, err)
					}
				} else {
					removed++
				}
			}
		}
	}
	if remove && (toID > fromID || len(removedSet) > 0) {
		if err := syncDir(t.path); err != nil {
			errs = append(errs, err)
		}
	}
	return removed, errors.Join(errs...)
}

const (
	v1VerifyIndexWindow  uint64 = 4096
	v1MaxDecodedRowBytes uint64 = 128 << 20
	v1MaxRawRowBytes     uint64 = 160 << 20
)

var (
	v1PersistentVerifyWindowCount     atomic.Uint64
	v1PersistentVerifyRowCount        atomic.Uint64
	v1PersistentVerifyAfterWindowHook func(windowIdx int)
)

func (t *freezerTable) indexFilePath() string {
	if t.config.noSnappy {
		return filepath.Join(t.path, fmt.Sprintf("%s.ridx", t.name))
	}
	return filepath.Join(t.path, fmt.Sprintf("%s.cidx", t.name))
}

func (t *freezerTable) metaFilePath() string {
	return filepath.Join(t.path, fmt.Sprintf("%s.meta", t.name))
}

func checkFirstIndexEntry(tableName string, blockNum uint64, sentinel, cur indexEntry, tailId, headId uint32) error {
	if cur.filenum != sentinel.filenum && cur.filenum != sentinel.filenum+1 {
		return fmt.Errorf("freezer table %s corrupt first index filenum at %d: sentinel=%d cur=%d", tableName, blockNum, sentinel.filenum, cur.filenum)
	}
	if cur.filenum < tailId || cur.filenum > headId {
		return fmt.Errorf("freezer table %s corrupt index filenum at %d: cur=%d outside bounds [%d,%d]", tableName, blockNum, cur.filenum, tailId, headId)
	}
	return nil
}

func checkConsecutiveIndexEntries(tableName string, blockNum uint64, prev, cur indexEntry, tailId, headId uint32) error {
	if cur.filenum != prev.filenum && cur.filenum != prev.filenum+1 {
		return fmt.Errorf("freezer table %s corrupt index filenum at %d: prev=%d cur=%d (non-sequential)", tableName, blockNum, prev.filenum, cur.filenum)
	}
	if cur.filenum < tailId || cur.filenum > headId {
		return fmt.Errorf("freezer table %s corrupt index filenum at %d: cur=%d outside bounds [%d,%d]", tableName, blockNum, cur.filenum, tailId, headId)
	}
	if cur.filenum == prev.filenum && cur.offset < prev.offset {
		return fmt.Errorf("freezer table %s corrupt decreasing index offset at %d: prev=%d cur=%d in file %04d",
			tableName, blockNum, prev.offset, cur.offset, cur.filenum)
	}
	if cur.filenum == prev.filenum+1 && cur.offset == 0 {
		return fmt.Errorf("freezer table %s corrupt zero-offset rollover at %d in file %04d", tableName, blockNum, cur.filenum)
	}
	return nil
}

func (t *freezerTable) verifyIndexMetaAndSentinelLocked(minHead uint64) (itemOffset, items uint64, idxSize int64, sentinel indexEntry, err error) {
	if t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return 0, 0, 0, indexEntry{}, errClosed
	}
	itemOffset = t.itemOffset.Load()
	items = t.items.Load()
	if minHead < itemOffset || minHead > items {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s recoverable head check target %d out of bounds [offset=%d,items=%d)",
			t.name, minHead, itemOffset, items)
	}
	idxPath := t.indexFilePath()
	idxPathInfo, idxExists, idxStErr := lstatRegularFile(idxPath)
	if idxStErr != nil {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s index %s: %w", t.name, idxPath, idxStErr)
	}
	if !idxExists {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s index %s missing: %w", t.name, idxPath, os.ErrNotExist)
	}
	idxOpenInfo, idxOpenErr := t.index.Stat()
	if idxOpenErr != nil {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s stat open index: %w", t.name, idxOpenErr)
	}
	if !os.SameFile(idxPathInfo, idxOpenInfo) {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s index %s no longer matches open descriptor", t.name, idxPath)
	}
	idxSize = idxOpenInfo.Size()
	if idxSize < indexEntrySize || idxSize%indexEntrySize != 0 {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s index %s has invalid size %d", t.name, idxPath, idxSize)
	}
	needIdxEnd := (minHead - itemOffset + 1) * indexEntrySize
	liveIdxEnd := (items - itemOffset + 1) * indexEntrySize
	if uint64(idxSize) < needIdxEnd || uint64(idxSize) < liveIdxEnd {
		want := needIdxEnd
		if liveIdxEnd > want {
			want = liveIdxEnd
		}
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s index %s truncated: size %d < need %d", t.name, idxPath, idxSize, want)
	}

	metaPath := t.metaFilePath()
	metaPathInfo, metaExists, metaStErr := lstatRegularFile(metaPath)
	if metaStErr != nil {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s metadata %s: %w", t.name, metaPath, metaStErr)
	}
	if !metaExists {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s metadata %s missing: %w", t.name, metaPath, os.ErrNotExist)
	}
	metaOpenInfo, metaOpenErr := t.metadata.file.Stat()
	if metaOpenErr != nil {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s stat open metadata: %w", t.name, metaOpenErr)
	}
	if !os.SameFile(metaPathInfo, metaOpenInfo) {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s metadata %s no longer matches open descriptor", t.name, metaPath)
	}
	metaBytes, metaReadErr := os.ReadFile(metaPath)
	if metaReadErr != nil {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s read metadata %s: %w", t.name, metaPath, metaReadErr)
	}
	diskVer, diskTail, diskFlush, ok := decodeMetaBytes(metaBytes)
	if !ok {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s metadata %s corrupt", t.name, metaPath)
	}
	if diskVer != t.metadata.version || diskTail != t.metadata.virtualTail || diskFlush != t.metadata.flushOffset {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s metadata %s on-disk state (v=%d,tail=%d,flush=%d) conflicts with live (v=%d,tail=%d,flush=%d)",
			t.name, metaPath, diskVer, diskTail, diskFlush, t.metadata.version, t.metadata.virtualTail, t.metadata.flushOffset)
	}

	var sentBuf [indexEntrySize]byte
	if _, rErr := t.index.ReadAt(sentBuf[:], 0); rErr != nil {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s read index sentinel: %w", t.name, rErr)
	}
	sentinel.unmarshalBinary(sentBuf[:])
	if sentinel.filenum != t.tailId || uint64(sentinel.offset) != itemOffset {
		return 0, 0, 0, indexEntry{}, fmt.Errorf("freezer table %s corrupt index sentinel: got (filenum=%d,offset=%d) want (filenum=%d,offset=%d)",
			t.name, sentinel.filenum, sentinel.offset, t.tailId, itemOffset)
	}
	return itemOffset, items, idxSize, sentinel, nil
}

func (t *freezerTable) verifyShardIdentityAndSizeLocked(filenum uint32, checked map[uint32]int64) (int64, error) {
	if sz, ok := checked[filenum]; ok {
		return sz, nil
	}
	f := t.files[filenum]
	if f == nil {
		return 0, fmt.Errorf("freezer table %s data file %04d is not open", t.name, filenum)
	}
	pathInfo, exists, stErr := lstatRegularFile(t.dataFilePath(filenum))
	if stErr != nil {
		return 0, stErr
	}
	if !exists {
		return 0, fmt.Errorf("freezer table %s data file %04d missing: %w", t.name, filenum, os.ErrNotExist)
	}
	openInfo, openErr := f.Stat()
	if openErr != nil {
		return 0, openErr
	}
	if !os.SameFile(pathInfo, openInfo) {
		return 0, fmt.Errorf("freezer table %s data file %04d no longer matches open descriptor", t.name, filenum)
	}
	sz := openInfo.Size()
	checked[filenum] = sz
	return sz, nil
}

func (t *freezerTable) verifyIndexGeometryWindowLocked(itemOffset uint64, sentinel indexEntry, winStart, winCount uint64, idxBuf []byte, checkedShardSize map[uint32]int64) error {
	if winCount == 0 {
		return nil
	}
	relStart := winStart - itemOffset
	bufLen := int((winCount + 1) * indexEntrySize)
	if _, readErr := t.index.ReadAt(idxBuf[:bufLen], int64(relStart*indexEntrySize)); readErr != nil {
		return fmt.Errorf("freezer table %s read index window [%d,%d): %w", t.name, winStart, winStart+winCount, readErr)
	}
	var prev, cur indexEntry
	prev.unmarshalBinary(idxBuf[0:indexEntrySize])
	for j := uint64(0); j < winCount; j++ {
		cur.unmarshalBinary(idxBuf[int((j+1)*indexEntrySize):int((j+2)*indexEntrySize)])
		blockNum := winStart + j
		if relStart == 0 && j == 0 {
			if err := checkFirstIndexEntry(t.name, blockNum, sentinel, cur, t.tailId, t.headId); err != nil {
				return err
			}
		} else {
			if err := checkConsecutiveIndexEntries(t.name, blockNum, prev, cur, t.tailId, t.headId); err != nil {
				return err
			}
		}
		shardSize, err := t.verifyShardIdentityAndSizeLocked(cur.filenum, checkedShardSize)
		if err != nil {
			return err
		}
		if int64(cur.offset) > shardSize {
			return fmt.Errorf("freezer table %s corrupt index offset at %d: end=%d exceeds file %04d size %d",
				t.name, blockNum, cur.offset, cur.filenum, shardSize)
		}
		prev = cur
	}
	return nil
}

func (t *freezerTable) hasPendingMetaSettle() bool {
	t.lock.RLock()
	defer t.lock.RUnlock()
	if t.readonly || t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return false
	}
	return t.metadata.flushOffsetDirty || t.metadata.flushOffsetRenamedDirty || t.tailDirSyncPending || t.shardDirSyncPending
}

// settlePendingMetaForVerify reconciles known internally generated dirty
// metadata or pending directory syncs on a writable table under t.lock.Lock()
// (invoked by Freezer under writeLock.Lock() before verification) so transient
// post-rename metadata sync failures recover automatically once the I/O fault
// clears while unexplained external metadata tampering remains strictly
// rejected (R26-P2-2).
func (t *freezerTable) settlePendingMetaForVerify() error {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.readonly || t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return nil
	}
	if t.metadata.flushOffsetDirty || t.metadata.flushOffsetRenamedDirty || t.tailDirSyncPending || t.shardDirSyncPending {
		return t.doSync()
	}
	return nil
}

// verifyRecoverableHead verifies that this V1 table has intact index/metadata
// descriptors, consistent sentinel and startup-equivalent index geometry from
// itemOffset through minHead in bounded streaming windows, and sufficiently
// sized shards so writable startup recovery will retain at least minHead items
// without truncating sibling tables below minHead (R25-P1-1, R26-P1-1).
func (t *freezerTable) verifyRecoverableHead(ctx context.Context, minHead uint64) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	var (
		scanStart uint64
		scanEnd   = minHead
	)
	if err := func() error {
		t.lock.RLock()
		defer t.lock.RUnlock()

		itemOffset, _, _, _, err := t.verifyIndexMetaAndSentinelLocked(minHead)
		if err != nil {
			return err
		}
		scanStart = itemOffset
		return nil
	}(); err != nil {
		return err
	}
	if scanEnd <= scanStart {
		return nil
	}
	idxBuf := make([]byte, (v1VerifyIndexWindow+1)*indexEntrySize)
	for winStart := scanStart; winStart < scanEnd; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		winCount := scanEnd - winStart
		if winCount > v1VerifyIndexWindow {
			winCount = v1VerifyIndexWindow
		}
		err := func() error {
			t.lock.RLock()
			defer t.lock.RUnlock()

			itemOffset, _, _, sentinel, err := t.verifyIndexMetaAndSentinelLocked(minHead)
			if err != nil {
				return err
			}
			if winStart < itemOffset {
				return fmt.Errorf("freezer table %s index window start %d < offset %d", t.name, winStart, itemOffset)
			}
			checkedShardSize := make(map[uint32]int64)
			return t.verifyIndexGeometryWindowLocked(itemOffset, sentinel, winStart, winCount, idxBuf, checkedShardSize)
		}()
		if err != nil {
			return err
		}
		winStart += winCount
	}
	return nil
}

// verifyPersistentRows verifies that t.index, t.metadata, and every V1 shard
// covering [itemOffset, to) still exist as regular files matching the open
// descriptors (catching unlinked or replaced index/meta/data files), validates
// startup-equivalent index geometry across the complete recoverable prefix
// [itemOffset, to) in bounded streaming windows, enforces shard bounds and
// snappy decoded-length budgets before allocating, and decodes ONLY items in
// [from, to) with cancellation checkpoints (R24-P1-3, R24-P2-6, R25-P1-1,
// R25-P1-8, R25-P2-2, R26-P1-1, R26-P2-2).
func (t *freezerTable) verifyPersistentRows(ctx context.Context, from, to uint64, requireNonEmptyZero bool, requireStateRootLen bool, inspectRow func(blockNum uint64, payload []byte) error) error {
	if to <= from {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	var (
		idxBuf  = make([]byte, (v1VerifyIndexWindow+1)*indexEntrySize)
		readBuf []byte
		decBuf  []byte
		winIdx  int
	)
	// Stream startup-equivalent index geometry over the complete prefix
	// [itemOffset, from) in bounded 4,096-entry windows (zero payload decoding
	// outside [from, to)) so earlier index corruption cannot escape narrowed
	// sweeps and trigger truncation on writable restart (R26-P1-1).
	var prefixStart uint64
	if err := func() error {
		t.lock.RLock()
		defer t.lock.RUnlock()

		itemOffset, _, _, _, err := t.verifyIndexMetaAndSentinelLocked(to)
		if err != nil {
			return err
		}
		prefixStart = itemOffset
		return nil
	}(); err != nil {
		return err
	}
	for pStart := prefixStart; pStart < from; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		pCount := from - pStart
		if pCount > v1VerifyIndexWindow {
			pCount = v1VerifyIndexWindow
		}
		err := func() error {
			t.lock.RLock()
			defer t.lock.RUnlock()

			itemOffset, _, _, sentinel, err := t.verifyIndexMetaAndSentinelLocked(to)
			if err != nil {
				return err
			}
			if pStart < itemOffset {
				return fmt.Errorf("freezer table %s prefix index window start %d < offset %d", t.name, pStart, itemOffset)
			}
			checkedShardSize := make(map[uint32]int64)
			return t.verifyIndexGeometryWindowLocked(itemOffset, sentinel, pStart, pCount, idxBuf, checkedShardSize)
		}()
		if err != nil {
			return err
		}
		pStart += pCount
	}

	for winStart := from; winStart < to; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		winCount := to - winStart
		if winCount > v1VerifyIndexWindow {
			winCount = v1VerifyIndexWindow
		}
		v1PersistentVerifyWindowCount.Add(1)

		err := func() error {
			t.lock.RLock()
			defer t.lock.RUnlock()

			itemOffset, items, _, sentinel, err := t.verifyIndexMetaAndSentinelLocked(to)
			if err != nil {
				return err
			}
			hidden := t.itemHidden.Load()
			if winStart < hidden || winStart < itemOffset || winStart+winCount > items {
				return fmt.Errorf("freezer table %s persistent verify [%d,%d) out of bounds [hidden=%d,offset=%d,items=%d)",
					t.name, winStart, winStart+winCount, hidden, itemOffset, items)
			}

			checkedShardSize := make(map[uint32]int64)
			relStart := winStart - itemOffset
			bufLen := int((winCount + 1) * indexEntrySize)
			if _, readErr := t.index.ReadAt(idxBuf[:bufLen], int64(relStart*indexEntrySize)); readErr != nil {
				return fmt.Errorf("freezer table %s read index window [%d,%d): %w", t.name, winStart, winStart+winCount, readErr)
			}

			var prev, cur indexEntry
			prev.unmarshalBinary(idxBuf[0:indexEntrySize])
			for j := uint64(0); j < winCount; j++ {
				cur.unmarshalBinary(idxBuf[int((j+1)*indexEntrySize):int((j+2)*indexEntrySize)])
				blockNum := winStart + j
				var startOff, endOff uint32
				if relStart == 0 && j == 0 {
					if err := checkFirstIndexEntry(t.name, blockNum, sentinel, cur, t.tailId, t.headId); err != nil {
						return err
					}
					startOff = 0
					endOff = cur.offset
				} else {
					if err := checkConsecutiveIndexEntries(t.name, blockNum, prev, cur, t.tailId, t.headId); err != nil {
						return err
					}
					if cur.filenum == prev.filenum {
						startOff = prev.offset
						endOff = cur.offset
					} else {
						startOff = 0
						endOff = cur.offset
					}
				}
				shardSize, sErr := t.verifyShardIdentityAndSizeLocked(cur.filenum, checkedShardSize)
				if sErr != nil {
					return sErr
				}
				if int64(endOff) > shardSize {
					return fmt.Errorf("freezer table %s corrupt index offset at %d: end=%d exceeds file %04d size %d",
						t.name, blockNum, endOff, cur.filenum, shardSize)
				}
				rawLen := int(endOff - startOff)
				if uint64(rawLen) > v1MaxRawRowBytes {
					return fmt.Errorf("verify persistent ancient V1 %s[%d]: raw row length %d exceeds max %d", t.name, blockNum, rawLen, v1MaxRawRowBytes)
				}
				if cap(readBuf) < rawLen {
					readBuf = make([]byte, rawLen)
				} else {
					readBuf = readBuf[:rawLen]
				}
				if rawLen > 0 {
					if _, rErr := t.files[cur.filenum].ReadAt(readBuf, int64(startOff)); rErr != nil {
						return fmt.Errorf("verify persistent ancient V1 %s[%d]: %w", t.name, blockNum, rErr)
					}
				}
				payload := readBuf
				if !t.config.noSnappy {
					decLen, dlErr := snappy.DecodedLen(readBuf)
					if dlErr != nil {
						return fmt.Errorf("verify persistent ancient V1 %s[%d] snappy decoded length: %w", t.name, blockNum, dlErr)
					}
					if decLen < 0 || uint64(decLen) > v1MaxDecodedRowBytes {
						return fmt.Errorf("verify persistent ancient V1 %s[%d]: snappy decoded length %d exceeds max %d", t.name, blockNum, decLen, v1MaxDecodedRowBytes)
					}
					if cap(decBuf) < decLen {
						decBuf = make([]byte, decLen)
					} else {
						decBuf = decBuf[:decLen]
					}
					decoded, decErr := snappy.Decode(decBuf, readBuf)
					if decErr != nil {
						return fmt.Errorf("verify persistent ancient V1 %s[%d] snappy decode: %w", t.name, blockNum, decErr)
					}
					decBuf = decoded
					payload = decoded
				}
				v1PersistentVerifyRowCount.Add(1)
				if requireNonEmptyZero && blockNum == 0 && len(payload) == 0 {
					return fmt.Errorf("verify persistent ancient V1 %s[0]: payload is empty", t.name)
				}
				if requireStateRootLen && len(payload) != 0 && len(payload) != 32 {
					return fmt.Errorf("verify persistent ancient V1 %s[%d]: state root has invalid length %d, want 0 or 32", t.name, blockNum, len(payload))
				}
				if inspectRow != nil {
					if err := inspectRow(blockNum, payload); err != nil {
						return err
					}
				}
				prev = cur
			}
			return nil
		}()
		if err != nil {
			return err
		}
		if v1PersistentVerifyAfterWindowHook != nil {
			v1PersistentVerifyAfterWindowHook(winIdx)
		}
		winIdx++
		winStart += winCount
	}
	return nil
}

// getIndices returns the index entries for the given from-item, covering 'count' items.
// N.B: The actual number of returned indices for N items will always be N+1 (unless an
// error is returned).
// OBS: This method assumes that the caller has already verified (and/or trimmed) the range
// so that the items are within bounds. If this method is used to read out of bounds,
// it will return error.
func (t *freezerTable) getIndices(from, count uint64) ([]*indexEntry, error) {
	// Apply the table-offset
	from = from - t.itemOffset.Load()

	// For reading N items, we need N+1 indices.
	buffer := make([]byte, (count+1)*indexEntrySize)
	if _, err := t.index.ReadAt(buffer, int64(from*indexEntrySize)); err != nil {
		return nil, err
	}
	var (
		indices []*indexEntry
		offset  int
	)
	for i := from; i <= from+count; i++ {
		index := new(indexEntry)
		index.unmarshalBinary(buffer[offset:])
		offset += indexEntrySize
		indices = append(indices, index)
	}
	if from == 0 {
		// Special case if we're reading the first item in the freezer. We assume that
		// the first item always start from zero(regarding the deletion, we
		// only support deletion by files, so that the assumption is held).
		// This means we can use the first item metadata to carry information about
		// the 'global' offset, for the deletion-case
		indices[0].offset = 0
		indices[0].filenum = indices[1].filenum
	}
	return indices, nil
}

// Retrieve looks up the data offset of an item with the given number and retrieves
// the raw binary blob from the data file.
func (t *freezerTable) Retrieve(item uint64) ([]byte, error) {
	items, err := t.RetrieveItems(item, 1, 0)
	if err != nil {
		return nil, err
	}
	return items[0], nil
}

// RetrieveItems returns multiple items in sequence, starting from the index 'start'.
// It will return at most 'max' items, but will abort earlier to respect the
// 'maxBytes' argument. However, if the 'maxBytes' is smaller than the size of one
// item, it _will_ return one element and possibly overflow the maxBytes.
func (t *freezerTable) RetrieveItems(start, count, maxBytes uint64) ([][]byte, error) {
	// First we read the 'raw' data, which might be compressed.
	diskData, sizes, err := t.retrieveItems(start, count, maxBytes)
	if err != nil {
		return nil, err
	}
	var (
		output     = make([][]byte, 0, count)
		offset     int // offset for reading
		outputSize int // size of uncompressed data
	)
	// Now slice up the data and decompress.
	for i, diskSize := range sizes {
		item := diskData[offset : offset+diskSize]
		offset += diskSize
		decompressedSize := diskSize
		if !t.config.noSnappy {
			var decErr error
			decompressedSize, decErr = snappy.DecodedLen(item)
			if decErr != nil {
				return nil, fmt.Errorf("freezer table %s snappy decoded length: %w", t.name, decErr)
			}
			if decompressedSize < 0 || uint64(decompressedSize) > v1MaxDecodedRowBytes {
				return nil, fmt.Errorf("freezer table %s snappy decoded length %d exceeds max %d", t.name, decompressedSize, v1MaxDecodedRowBytes)
			}
		}
		if i > 0 && maxBytes != 0 && uint64(outputSize+decompressedSize) > maxBytes {
			break
		}
		if !t.config.noSnappy {
			data, err := snappy.Decode(nil, item)
			if err != nil {
				return nil, err
			}
			output = append(output, data)
		} else {
			output = append(output, item)
		}
		outputSize += decompressedSize
	}
	return output, nil
}

// retrieveItems reads up to 'count' items from the table. It reads at least
// one item, but otherwise avoids reading more than maxBytes bytes. Freezer
// will ignore the size limitation and continuously allocate memory to store
// data if maxBytes is 0. It returns the (potentially compressed) data, and
// the sizes.
func (t *freezerTable) retrieveItems(start, count, maxBytes uint64) ([]byte, []int, error) {
	t.lock.RLock()
	defer t.lock.RUnlock()

	// Ensure the table and the item are accessible
	if t.index == nil || t.head == nil || t.metadata.file == nil {
		return nil, nil, errClosed
	}
	var (
		items  = t.items.Load()      // the total items(head + 1)
		hidden = t.itemHidden.Load() // the number of hidden items
	)
	// Ensure the start is written, not deleted from the tail, and that the
	// caller actually wants something
	if items <= start || hidden > start || count == 0 {
		return nil, nil, errOutOfBounds
	}
	if start+count > items {
		count = items - start
	}
	const maxInitialRetrieveCap uint64 = 256 * 1024
	initCap := uint64(1024)
	if maxBytes != 0 {
		initCap = min(maxBytes, maxInitialRetrieveCap)
	}
	output := make([]byte, 0, int(initCap)) // grow() expands on demand without panicking on huge maxBytes
	shardSizes := make(map[uint32]int64, 2)
	shardSizeFor := func(fileId uint32) (*os.File, int64, error) {
		dataFile, exist := t.files[fileId]
		if !exist || dataFile == nil {
			return nil, 0, fmt.Errorf("missing data file %d", fileId)
		}
		if sz, ok := shardSizes[fileId]; ok {
			return dataFile, sz, nil
		}
		st, err := dataFile.Stat()
		if err != nil {
			return nil, 0, err
		}
		sz := st.Size()
		shardSizes[fileId] = sz
		return dataFile, sz, nil
	}
	// readData is a helper method to read a single data item from disk.
	// Validate shard bounds BEFORE growing output so corrupt huge index
	// offsets in a small shard can never trigger an OOM allocation (R25-P2-2).
	readData := func(fileId, start uint32, length int) error {
		if length < 0 {
			return fmt.Errorf("freezer table %s negative read length %d in file %04d", t.name, length, fileId)
		}
		dataFile, shardSize, err := shardSizeFor(fileId)
		if err != nil {
			return err
		}
		if int64(start) > shardSize || int64(length) > shardSize-int64(start) {
			return fmt.Errorf("freezer table %s corrupt index span in file %04d: start=%d length=%d exceeds shard size %d",
				t.name, fileId, start, length, shardSize)
		}
		output = grow(output, length)
		if _, err := dataFile.ReadAt(output[len(output)-length:], int64(start)); err != nil {
			return fmt.Errorf("%w, fileid: %d, start: %d, length: %d", err, fileId, start, length)
		}
		return nil
	}
	// Read all the indexes in one go
	indices, err := t.getIndices(start, count)
	if err != nil {
		return nil, nil, err
	}
	var (
		sizes      []int               // The sizes for each element
		totalSize  = 0                 // The total size of all data read so far
		readStart  = indices[0].offset // Where, in the file, to start reading
		unreadSize = 0                 // The size of the as-yet-unread data
	)

	for i, firstIndex := range indices[:len(indices)-1] {
		secondIndex := indices[i+1]
		if secondIndex.filenum != firstIndex.filenum && secondIndex.filenum != firstIndex.filenum+1 {
			return nil, nil, fmt.Errorf("freezer table %s corrupt index filenum at %d: prev=%d cur=%d", t.name, start+uint64(i), firstIndex.filenum, secondIndex.filenum)
		}
		if secondIndex.filenum == firstIndex.filenum+1 && secondIndex.offset == 0 {
			return nil, nil, fmt.Errorf("freezer table %s corrupt zero-offset rollover at %d in file %04d", t.name, start+uint64(i), secondIndex.filenum)
		}
		// Determine the size of the item.
		offset1, offset2, filenum := firstIndex.bounds(secondIndex)
		if offset2 < offset1 {
			return nil, nil, fmt.Errorf("freezer table %s corrupt decreasing index offset at %d: prev=%d cur=%d in file %04d", t.name, start+uint64(i), offset1, offset2, filenum)
		}
		_, shardSize, err := shardSizeFor(filenum)
		if err != nil {
			return nil, nil, err
		}
		if int64(offset2) > shardSize {
			return nil, nil, fmt.Errorf("freezer table %s corrupt index offset at %d: end=%d exceeds file %04d size %d", t.name, start+uint64(i), offset2, filenum, shardSize)
		}
		size := int(offset2 - offset1)
		if uint64(size) > v1MaxRawRowBytes {
			return nil, nil, fmt.Errorf("freezer table %s row %d raw length %d exceeds max %d", t.name, start+uint64(i), size, v1MaxRawRowBytes)
		}
		// Crossing a file boundary?
		if secondIndex.filenum != firstIndex.filenum {
			// If we have unread data in the first file, we need to do that read now.
			if unreadSize > 0 {
				if err := readData(firstIndex.filenum, readStart, unreadSize); err != nil {
					return nil, nil, err
				}
				unreadSize = 0
			}
			readStart = 0
		}
		if i > 0 && uint64(totalSize+size) > maxBytes && maxBytes != 0 {
			// About to break out due to byte limit being exceeded. We don't
			// read this last item, but we need to do the deferred reads now.
			if unreadSize > 0 {
				if err := readData(secondIndex.filenum, readStart, unreadSize); err != nil {
					return nil, nil, err
				}
			}
			break
		}
		// Defer the read for later
		unreadSize += size
		totalSize += size
		sizes = append(sizes, size)
		if i == len(indices)-2 || (uint64(totalSize) > maxBytes && maxBytes != 0) {
			// Last item, need to do the read now
			if err := readData(secondIndex.filenum, readStart, unreadSize); err != nil {
				return nil, nil, err
			}
			break
		}
	}

	// Update metrics.
	t.readMeter.Mark(int64(totalSize))
	return output, sizes, nil
}

// has returns true if the given item is stored within the table (i.e. not
// hidden and not above the head).
func (t *freezerTable) has(item uint64) bool {
	items := t.items.Load()
	hidden := t.itemHidden.Load()
	return item < items && item >= hidden
}

// size returns the total data size in the freezer table.
func (t *freezerTable) size() (uint64, error) {
	t.lock.RLock()
	defer t.lock.RUnlock()

	return t.sizeNolock()
}

// stats returns a diagnostic table status snapshot.
func (t *freezerTable) stats() (TableStats, error) {
	t.lock.RLock()
	defer t.lock.RUnlock()

	hidden, err := t.sizeHidden()
	if err != nil {
		return TableStats{}, err
	}
	visible, err := t.sizeNolock()
	if err != nil {
		return TableStats{}, err
	}
	return TableStats{
		Head:         t.items.Load(),
		PhysicalTail: t.itemOffset.Load(),
		HiddenTail:   t.itemHidden.Load(),
		Prunable:     t.config.prunable,
		NoSnappy:     t.config.noSnappy,
		TailFile:     t.tailId,
		HeadFile:     t.headId,
		HeadBytes:    t.headBytes,
		VisibleSize:  visible,
		HiddenSize:   hidden,
	}, nil
}

// sizeNolock returns the total visible data and index size in the freezer table
// in O(1) using incremental frozen-shard byte accounting (with checked
// subtraction so oversized hidden shards can never underflow uint64, R23-P2-5).
// This function assumes the lock is already held.
func (t *freezerTable) sizeNolock() (uint64, error) {
	stat, err := t.index.Stat()
	if err != nil {
		return 0, err
	}
	hidden, err := t.sizeHidden()
	if err != nil {
		return 0, err
	}
	var totalData uint64
	if t.headId > t.tailId && uint64(len(t.frozenShardSizes)) == uint64(t.headId-t.tailId) {
		totalData = t.frozenShardBytes
	} else {
		for id := t.tailId; id < t.headId; id++ {
			sz, err := t.shardSizeNolock(id)
			if err != nil {
				return 0, err
			}
			totalData += sz
		}
	}
	if t.headBytes > 0 {
		totalData += uint64(t.headBytes)
	}
	var total uint64
	if totalData > hidden {
		total = totalData - hidden
	}
	if stat.Size() > 0 {
		total += uint64(stat.Size())
	}
	return total, nil
}

// advanceHead should be called when the current head file would outgrow the file limits,
// and a new file must be opened. This method acquires the write-lock internally.
func (t *freezerTable) advanceHead() error {
	t.lock.Lock()
	defer t.lock.Unlock()

	if t.headId >= math.MaxUint16 {
		return fmt.Errorf("freezer table %s shard file number %d exceeds 16-bit index encoding", t.name, uint64(t.headId)+1)
	}
	if err := t.doSync(); err != nil {
		return err
	}
	// We open the next file in truncated mode -- if this file already
	// exists, we need to start over from scratch on it.
	nextID := t.headId + 1
	newHead, err := t.openFile(nextID, openFreezerFileTruncated)
	if err != nil {
		return err
	}
	t.shardDirSyncPending = true
	// Commit the contents of the old file to stable storage and
	// tear it down. It will be re-opened in read-only mode.
	if err := t.head.Sync(); err != nil {
		return err
	}
	t.releaseFile(t.headId)
	if _, err := t.openFile(t.headId, openFreezerFileForReadOnly); err != nil {
		return err
	}

	// Swap out the current head and record the frozen shard's immutable size.
	var frozenSz uint64
	if t.headBytes > 0 {
		frozenSz = uint64(t.headBytes)
	}
	t.recordFrozenShardSize(t.headId, frozenSz)
	t.head = newHead
	t.headBytes = 0
	t.headId = nextID
	return nil
}

// Sync pushes any pending data from memory out to disk. This is an expensive
// operation, so use it with care.
func (t *freezerTable) Sync() error {
	t.lock.Lock()
	defer t.lock.Unlock()

	return t.doSync()
}

// doSync is the internal version of Sync which assumes the lock is already held.
func (t *freezerTable) ensureTailDirSynced() error {
	if !t.tailDirSyncPending {
		return nil
	}
	if err := atomicRenameSyncDir(t.path); err != nil {
		return err
	}
	t.tailDirSyncPending = false
	return nil
}

// prepareForAppend enforces any pending post-compaction directory sync and
// settles a stale flushOffset pointing beyond the compacted index size before
// ModifyAncients mutates any table.
func (t *freezerTable) prepareForAppend() error {
	t.lock.Lock()
	defer t.lock.Unlock()

	if t.readonly {
		return errReadOnly
	}
	if t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return errClosed
	}
	items := t.items.Load()
	offset := t.itemOffset.Load()
	expectedIndexSize := int64(indexEntrySize)
	if items > offset {
		expectedIndexSize = int64((items - offset + 1) * indexEntrySize)
	}
	if !t.tailDirSyncPending && !t.metadata.flushOffsetDirty && t.metadata.flushOffset <= expectedIndexSize {
		return nil
	}
	if err := t.ensureTailDirSynced(); err != nil {
		return err
	}
	return t.doSync()
}

// ensureFlushCoversLocked guarantees that the durable index/data flush boundary
// (metadata.flushOffset) covers at least items before persisting virtualTail.
// Caller must hold t.lock.
func (t *freezerTable) ensureFlushCoversLocked(items uint64) error {
	if t.readonly {
		return errReadOnly
	}
	if t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return errClosed
	}
	offset := t.itemOffset.Load()
	if items <= offset {
		return nil
	}
	requiredOffset := int64((items - offset + 1) * indexEntrySize)
	if t.metadata.flushOffset >= requiredOffset && !t.metadata.flushOffsetDirty && !t.tailDirSyncPending && !t.shardDirSyncPending {
		return nil
	}
	if err := t.doSync(); err != nil {
		return err
	}
	if t.metadata.flushOffset < requiredOffset {
		return fmt.Errorf("freezer table %s durable flush offset %d does not cover virtual tail %d (need %d)", t.name, t.metadata.flushOffset, items, requiredOffset)
	}
	return nil
}

// prepareForTailTruncation validates that the table can advance its virtual
// tail to items and ensures its durable flush boundary covers items before
// cross-table virtual-tail mutation begins.
func (t *freezerTable) prepareForTailTruncation(items uint64) error {
	t.lock.Lock()
	defer t.lock.Unlock()

	if t.readonly {
		return errReadOnly
	}
	if !t.config.prunable {
		return errors.New("tail truncation disabled")
	}
	if items > t.items.Load() {
		return errors.New("tail truncation above head")
	}
	if items <= t.itemHidden.Load() {
		return nil
	}
	return t.ensureFlushCoversLocked(items)
}

// restoreWritePositions rolls back any uncommitted physical writes to t.head
// or t.index (and rewinds t.headId if a shard rollover occurred without
// committing new items) so subsequent appends resume at the exact committed
// boundary for t.items.
func (t *freezerTable) restoreWritePositions() error {
	t.lock.Lock()
	defer t.lock.Unlock()

	if t.readonly {
		return errReadOnly
	}
	if t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return errClosed
	}
	if err := t.ensureTailDirSynced(); err != nil {
		return err
	}
	items := t.items.Load()
	offset := t.itemOffset.Load()
	if items < offset {
		return fmt.Errorf("freezer table %s items %d below physical offset %d", t.name, items, offset)
	}
	length := items - offset
	expectedIndexSize := int64((length + 1) * indexEntrySize)
	if expectedIndexSize == indexEntrySize && (t.metadata.flushOffset > expectedIndexSize || t.metadata.flushOffsetRenamedDirty) {
		if err := t.metadata.setFlushOffset(expectedIndexSize, true); err != nil {
			return err
		}
	}
	if err := truncateFreezerFile(t.index, expectedIndexSize); err != nil {
		return err
	}
	var expected indexEntry
	if length == 0 {
		expected = indexEntry{filenum: t.tailId, offset: 0}
	} else {
		var buf [indexEntrySize]byte
		if _, err := t.index.ReadAt(buf[:], int64(length*indexEntrySize)); err != nil {
			return err
		}
		expected.unmarshalBinary(buf[:])
	}
	targetHeadBytes := int64(expected.offset)
	if expected.filenum != t.headId {
		t.releaseFile(expected.filenum)
		newHead, err := t.openFile(expected.filenum, openFreezerFileForAppend)
		if err != nil {
			return err
		}
		t.releaseFilesAfter(expected.filenum, true)
		t.dropFrozenShardSize(expected.filenum)
		t.head = newHead
		t.headId = expected.filenum
	} else if length == 0 {
		// Preserve any un-reset pre-prune bytes on an untouched empty shard;
		// for a reset empty shard t.headBytes is already 0 so partial writes
		// are truncated back to 0.
		targetHeadBytes = t.headBytes
	}
	if err := truncateFreezerFile(t.head, targetHeadBytes); err != nil {
		return err
	}
	t.headBytes = targetHeadBytes
	return nil
}

// resetEmptyHeadForAppend enforces any pending post-compaction directory sync
// and resets an empty compacted table's head shard to offset 0 before the next
// append so no dead pre-prune shard is stranded on rollover.
func (t *freezerTable) resetEmptyHeadForAppend() error {
	t.lock.Lock()
	defer t.lock.Unlock()

	if t.readonly {
		return errReadOnly
	}
	if t.index == nil || t.head == nil || t.metadata == nil || t.metadata.file == nil {
		return errClosed
	}
	if err := t.ensureTailDirSynced(); err != nil {
		return err
	}
	if t.itemOffset.Load() != t.items.Load() || t.headBytes == 0 {
		return nil
	}
	oldSize, err := t.sizeNolock()
	if err != nil {
		return err
	}
	applySizeDelta := func() {
		if newSize, sizeErr := t.sizeNolock(); sizeErr == nil {
			switch {
			case oldSize > newSize:
				t.sizeGauge.Dec(int64(oldSize - newSize))
			case newSize > oldSize:
				t.sizeGauge.Inc(int64(newSize - oldSize))
			}
			oldSize = newSize
		}
	}
	fromID := t.tailCleanupFromID
	if !t.tailCleanupPending {
		fromID = t.tailId
	}
	if _, err := t.releaseFilesInRangeWithError(fromID, t.tailId, true, true); err != nil {
		t.recordPendingTailCleanupFrom(fromID)
		applySizeDelta()
		return err
	}
	if err := truncateFreezerFile(t.head, 0); err != nil {
		t.recordPendingTailCleanupFrom(t.tailId)
		applySizeDelta()
		return err
	}
	t.headBytes = 0
	if err := t.doSync(); err != nil {
		t.recordPendingTailCleanupFrom(t.tailId)
		applySizeDelta()
		return err
	}
	t.tailCleanupPending = false
	t.tailCleanupFromID = t.tailId
	applySizeDelta()
	return nil
}

func (t *freezerTable) doSync() error {
	// Trying to fsync a file opened in rdonly causes "Access denied"
	// error on Windows.
	if t.readonly {
		return nil
	}
	if t.index == nil || t.head == nil || t.metadata.file == nil {
		return errClosed
	}
	if err := t.ensureTailDirSynced(); err != nil {
		return err
	}
	if err := t.index.Sync(); err != nil {
		return err
	}
	if err := t.head.Sync(); err != nil {
		return err
	}
	if t.shardDirSyncPending {
		if err := atomicRenameSyncDir(t.path); err != nil {
			return err
		}
		t.shardDirSyncPending = false
	}
	// A crash may occur before the offset is updated, leaving the offset
	// points to an old position. If so, the extra items above the offset
	// will be truncated during the next run.
	stat, err := t.index.Stat()
	if err != nil {
		return err
	}
	expectedIdxSize := int64((t.items.Load() - t.itemOffset.Load() + 1) * indexEntrySize)
	if stat.Size() < expectedIdxSize || stat.Size()%indexEntrySize != 0 {
		return fmt.Errorf("freezer table %s index size %d invalid for %d live items (offset %d, want >= %d)",
			t.name, stat.Size(), t.items.Load(), t.itemOffset.Load(), expectedIdxSize)
	}
	return t.metadata.setFlushOffset(stat.Size(), true)
}

func (t *freezerTable) dumpIndexString(start, stop int64) string {
	var out bytes.Buffer
	out.WriteString("\n")
	t.dumpIndex(&out, start, stop)
	return out.String()
}

func (t *freezerTable) dumpIndex(w io.Writer, start, stop int64) {
	fmt.Fprintf(w, "Version %d count %d, deleted %d, hidden %d\n",
		t.metadata.version, t.items.Load(), t.itemOffset.Load(), t.itemHidden.Load())

	buf := make([]byte, indexEntrySize)

	fmt.Fprintf(w, "| number | fileno | offset |\n")
	fmt.Fprintf(w, "|--------|--------|--------|\n")

	for i := uint64(start); ; i++ {
		if _, err := t.index.ReadAt(buf, int64((i+1)*indexEntrySize)); err != nil {
			break
		}
		var entry indexEntry
		entry.unmarshalBinary(buf)
		fmt.Fprintf(w, "|  %03d   |  %03d   |  %03d   | \n", i, entry.filenum, entry.offset)
		if stop > 0 && i >= uint64(stop) {
			break
		}
	}
	fmt.Fprintf(w, "|--------------------------|\n")
}
