package archivejournal

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

var callTraceTipWriteErrorsMeter = metrics.NewRegisteredCounter("archivejournal/calltrace/tip_write_errors", nil)

const (
	callTraceTipChunkMagic      = "gtctip01"
	callTraceTipChunkVersion    = uint32(1)
	callTraceTipChunkHeaderSize = 64
	callTraceTipDirEntrySize    = 32 // addr(20) + dataOff(4) + dataLen(4) + count(3) + aggRole(1)
	callTraceTipHitChargeBytes  = 40
	maxCallTraceTipChunkBytes   = 512 << 20
)

type callTraceTipDirEntry struct {
	addr    common.AccountID
	dataOff uint32
	dataLen uint32
	count   uint32
	aggRole rawdb.CallTraceRole
}

// callTraceTipChunk is an immutable, refcounted ephemeral sub-epoch inverted
// index file (tip-e<epoch>-<from>-<to>.ctip) stored alongside .cjrn files at
// live tip so address CallTrace queries stay sub-millisecond with <=32 MiB RAM
// and zero Pebble writes.
type callTraceTipChunk struct {
	fs           journalFS
	path         string
	file         extentFile
	epoch        uint64
	fromBlock    uint64
	toBlock      uint64
	seq          uint64
	chainBindCRC uint32
	dataBase     uint64
	dir          []callTraceTipDirEntry

	refCount        atomic.Int64
	unlinkOnRelease atomic.Bool
}

func (c *callTraceTipChunk) retain() { c.refCount.Add(1) }

func (c *callTraceTipChunk) release() error {
	if c.refCount.Add(-1) != 0 {
		return nil
	}
	var closeErr, rmErr error
	if c.file != nil {
		closeErr = c.file.Close()
		c.file = nil
	}
	if c.unlinkOnRelease.Load() && c.fs != nil && c.path != "" {
		rmErr = c.fs.removeFile(c.path)
	}
	return errors.Join(closeErr, rmErr)
}

func (c *callTraceTipChunk) lookupEntry(addr common.AccountID) (callTraceTipDirEntry, bool) {
	i := sort.Search(len(c.dir), func(i int) bool {
		return bytes.Compare(c.dir[i].addr[:], addr[:]) >= 0
	})
	if i >= len(c.dir) || c.dir[i].addr != addr {
		return callTraceTipDirEntry{}, false
	}
	return c.dir[i], true
}

func (c *callTraceTipChunk) readHits(entry callTraceTipDirEntry) ([]rawdb.CallTraceHit, error) {
	buf := make([]byte, entry.dataLen)
	if _, err := c.file.ReadAt(buf, int64(c.dataBase)+int64(entry.dataOff)); err != nil {
		return nil, err
	}
	return decodeTipChunkPostings(buf, int(entry.count))
}

func encodeTipChunkPostings(hits []rawdb.CallTraceHit) []byte {
	buf := make([]byte, 0, len(hits)*6)
	var prevBlk, prevTxNum uint64
	for i, h := range hits {
		if i == 0 {
			buf = binary.AppendUvarint(buf, h.BlockNum)
			buf = binary.AppendUvarint(buf, h.TxNum)
		} else {
			buf = binary.AppendUvarint(buf, h.BlockNum-prevBlk)
			buf = binary.AppendUvarint(buf, h.TxNum-prevTxNum)
		}
		buf = binary.AppendUvarint(buf, uint64(h.TxIndex))
		buf = append(buf, byte(h.Role))
		prevBlk = h.BlockNum
		prevTxNum = h.TxNum
	}
	return buf
}

func decodeTipChunkPostings(buf []byte, count int) ([]rawdb.CallTraceHit, error) {
	hits := make([]rawdb.CallTraceHit, count)
	pos := 0
	var prevBlk, prevTxNum uint64
	for i := 0; i < count; i++ {
		blkD, n := binary.Uvarint(buf[pos:])
		if n <= 0 {
			return nil, errors.New("archivejournal: corrupt ctip block delta")
		}
		pos += n
		txD, n := binary.Uvarint(buf[pos:])
		if n <= 0 {
			return nil, errors.New("archivejournal: corrupt ctip txNum delta")
		}
		pos += n
		txIdx, n := binary.Uvarint(buf[pos:])
		if n <= 0 {
			return nil, errors.New("archivejournal: corrupt ctip txIndex")
		}
		pos += n
		if pos >= len(buf) {
			return nil, errors.New("archivejournal: truncated ctip role byte")
		}
		role := rawdb.CallTraceRole(buf[pos])
		pos++
		if i == 0 {
			prevBlk = blkD
			prevTxNum = txD
		} else {
			prevBlk += blkD
			prevTxNum += txD
		}
		hits[i] = rawdb.CallTraceHit{
			BlockNum: prevBlk,
			TxIndex:  uint32(txIdx),
			TxNum:    prevTxNum,
			Role:     role,
		}
	}
	if pos != len(buf) {
		return nil, errors.New("archivejournal: trailing bytes in ctip posting run")
	}
	return hits, nil
}

func tipChunkFileName(epoch, fromBlock, toBlock, seq uint64) string {
	return fmt.Sprintf("tip-e%08d-%010d-%010d-s%012d.ctip", epoch, fromBlock, toBlock, seq)
}

func isTipChunkFileName(name string) bool {
	return strings.HasPrefix(name, "tip-e") && strings.HasSuffix(name, ".ctip")
}

func parseTipChunkFileSeq(name string) uint64 {
	if !isTipChunkFileName(name) {
		return 0
	}
	stem := strings.TrimSuffix(strings.TrimPrefix(name, "tip-e"), ".ctip")
	idx := strings.LastIndex(stem, "-s")
	if idx < 0 {
		return 0
	}
	seq, err := strconv.ParseUint(stem[idx+2:], 10, 64)
	if err != nil {
		return 0
	}
	return seq
}

func tipChainBindCRC(firstHash, lastHash common.Hash) uint32 {
	var buf [64]byte
	copy(buf[0:32], firstHash[:])
	copy(buf[32:64], lastHash[:])
	crc := crc32.Checksum(buf[:], castagnoliTable)
	if crc == 0 {
		crc = 1
	}
	return crc
}

func writeTipChunkFile(fs journalFS, dir string, epoch, fromBlock, toBlock, seq uint64, firstHash, lastHash common.Hash, byAddr map[common.AccountID][]rawdb.CallTraceHit) (*callTraceTipChunk, error) {
	addrs := make([]common.AccountID, 0, len(byAddr))
	for a, h := range byAddr {
		if len(h) > 0 {
			addrs = append(addrs, a)
		}
	}
	slices.SortFunc(addrs, func(a, b common.AccountID) int {
		return bytes.Compare(a[:], b[:])
	})

	dirEntries := make([]callTraceTipDirEntry, len(addrs))
	var payload []byte
	for i, a := range addrs {
		hits := byAddr[a]
		// Ensure sorted and deduplicated by TxNum.
		slices.SortFunc(hits, func(x, y rawdb.CallTraceHit) int {
			return cmp.Compare(x.TxNum, y.TxNum)
		})
		dedup := hits[:0]
		var agg rawdb.CallTraceRole
		for _, h := range hits {
			agg |= h.Role
			if len(dedup) > 0 && dedup[len(dedup)-1].TxNum == h.TxNum {
				dedup[len(dedup)-1].Role |= h.Role
			} else {
				dedup = append(dedup, h)
			}
		}
		enc := encodeTipChunkPostings(dedup)
		off := uint32(len(payload))
		payload = append(payload, enc...)
		dirEntries[i] = callTraceTipDirEntry{
			addr:    a,
			dataOff: off,
			dataLen: uint32(len(enc)),
			count:   uint32(len(dedup)),
			aggRole: agg,
		}
	}

	dirRaw := make([]byte, len(dirEntries)*callTraceTipDirEntrySize)
	for i, e := range dirEntries {
		off := i * callTraceTipDirEntrySize
		copy(dirRaw[off:off+20], e.addr[:])
		binary.BigEndian.PutUint32(dirRaw[off+20:off+24], e.dataOff)
		binary.BigEndian.PutUint32(dirRaw[off+24:off+28], e.dataLen)
		// Pack 24-bit count (max 16M hits/addr in a 1024-block chunk) + 8-bit aggRole.
		binary.BigEndian.PutUint32(dirRaw[off+28:off+32], (e.count<<8)|uint32(e.aggRole))
	}

	bindCRC := tipChainBindCRC(firstHash, lastHash)
	var hdr [callTraceTipChunkHeaderSize]byte
	copy(hdr[0:8], callTraceTipChunkMagic)
	binary.BigEndian.PutUint32(hdr[8:12], callTraceTipChunkVersion)
	binary.BigEndian.PutUint32(hdr[12:16], uint32(len(dirEntries)))
	binary.BigEndian.PutUint64(hdr[16:24], epoch)
	binary.BigEndian.PutUint64(hdr[24:32], fromBlock)
	binary.BigEndian.PutUint64(hdr[32:40], toBlock)
	binary.BigEndian.PutUint64(hdr[40:48], uint64(len(payload)))
	binary.BigEndian.PutUint32(hdr[48:52], crc32.Checksum(dirRaw, castagnoliTable))
	binary.BigEndian.PutUint32(hdr[52:56], crc32.Checksum(payload, castagnoliTable))
	binary.BigEndian.PutUint32(hdr[56:60], bindCRC)
	binary.BigEndian.PutUint32(hdr[60:64], crc32.Checksum(hdr[:60], castagnoliTable))

	path := filepath.Join(dir, tipChunkFileName(epoch, fromBlock, toBlock, seq))
	_ = fs.removeFile(path)
	f, err := fs.createFile(path)
	if err != nil {
		return nil, err
	}
	var off int64
	if _, err := f.WriteAt(hdr[:], off); err != nil {
		_ = f.Close()
		_ = fs.removeFile(path)
		return nil, err
	}
	off += int64(len(hdr))
	if len(dirRaw) > 0 {
		if _, err := f.WriteAt(dirRaw, off); err != nil {
			_ = f.Close()
			_ = fs.removeFile(path)
			return nil, err
		}
		off += int64(len(dirRaw))
	}
	if len(payload) > 0 {
		if _, err := f.WriteAt(payload, off); err != nil {
			_ = f.Close()
			_ = fs.removeFile(path)
			return nil, err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = fs.removeFile(path)
		return nil, err
	}
	if err := f.CloseWrite(); err != nil {
		_ = f.Close()
		_ = fs.removeFile(path)
		return nil, err
	}
	_ = f.MarkSealed()
	_ = fs.syncDir(dir)

	chunk := &callTraceTipChunk{
		fs:           fs,
		path:         path,
		file:         f,
		epoch:        epoch,
		fromBlock:    fromBlock,
		toBlock:      toBlock,
		seq:          seq,
		chainBindCRC: bindCRC,
		dataBase:     uint64(callTraceTipChunkHeaderSize) + uint64(len(dirRaw)),
		dir:          dirEntries,
	}
	chunk.refCount.Store(1)
	return chunk, nil
}

func openTipChunkFile(fs journalFS, path string) (*callTraceTipChunk, error) {
	f, err := fs.openFile(path, false)
	if err != nil {
		return nil, err
	}
	size, err := f.StatSize()
	if err != nil || size < callTraceTipChunkHeaderSize || size > maxCallTraceTipChunkBytes {
		_ = f.Close()
		return nil, errors.New("archivejournal: invalid ctip size")
	}
	var hdr [callTraceTipChunkHeaderSize]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		_ = f.Close()
		return nil, err
	}
	if string(hdr[0:8]) != callTraceTipChunkMagic ||
		binary.BigEndian.Uint32(hdr[8:12]) != callTraceTipChunkVersion ||
		crc32.Checksum(hdr[:60], castagnoliTable) != binary.BigEndian.Uint32(hdr[60:64]) {
		_ = f.Close()
		return nil, errors.New("archivejournal: invalid ctip header")
	}
	dirCount := binary.BigEndian.Uint32(hdr[12:16])
	epoch := binary.BigEndian.Uint64(hdr[16:24])
	fromBlock := binary.BigEndian.Uint64(hdr[24:32])
	toBlock := binary.BigEndian.Uint64(hdr[32:40])
	payloadLen := binary.BigEndian.Uint64(hdr[40:48])
	wantDirCRC := binary.BigEndian.Uint32(hdr[48:52])
	wantPayloadCRC := binary.BigEndian.Uint32(hdr[52:56])
	bindCRC := binary.BigEndian.Uint32(hdr[56:60])

	uSize := uint64(size)
	dirLen := uint64(dirCount) * callTraceTipDirEntrySize
	if toBlock < fromBlock || uSize < uint64(callTraceTipChunkHeaderSize)+dirLen ||
		payloadLen != uSize-uint64(callTraceTipChunkHeaderSize)-dirLen {
		_ = f.Close()
		return nil, errors.New("archivejournal: ctip size mismatch")
	}
	dirRaw := make([]byte, dirLen)
	if dirLen > 0 {
		if _, err := f.ReadAt(dirRaw, callTraceTipChunkHeaderSize); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	if crc32.Checksum(dirRaw, castagnoliTable) != wantDirCRC {
		_ = f.Close()
		return nil, errors.New("archivejournal: ctip dir crc mismatch")
	}
	payloadRaw := make([]byte, payloadLen)
	if payloadLen > 0 {
		if _, err := f.ReadAt(payloadRaw, int64(callTraceTipChunkHeaderSize+dirLen)); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	if crc32.Checksum(payloadRaw, castagnoliTable) != wantPayloadCRC {
		_ = f.Close()
		return nil, errors.New("archivejournal: ctip payload crc mismatch")
	}
	dirEntries := make([]callTraceTipDirEntry, dirCount)
	for i := uint32(0); i < dirCount; i++ {
		off := int(i) * callTraceTipDirEntrySize
		var a common.AccountID
		copy(a[:], dirRaw[off:off+20])
		dataOff := binary.BigEndian.Uint32(dirRaw[off+20 : off+24])
		dataLen := binary.BigEndian.Uint32(dirRaw[off+24 : off+28])
		if uint64(dataOff)+uint64(dataLen) > payloadLen {
			_ = f.Close()
			return nil, errors.New("archivejournal: ctip posting range out of bounds")
		}
		if i > 0 && bytes.Compare(dirEntries[i-1].addr[:], a[:]) >= 0 {
			_ = f.Close()
			return nil, errors.New("archivejournal: ctip dir not strictly sorted")
		}
		packed := binary.BigEndian.Uint32(dirRaw[off+28 : off+32])
		dirEntries[i] = callTraceTipDirEntry{
			addr:    a,
			dataOff: dataOff,
			dataLen: dataLen,
			count:   packed >> 8,
			aggRole: rawdb.CallTraceRole(packed & 0xff),
		}
	}
	_ = f.MarkSealed()
	chunk := &callTraceTipChunk{
		fs:           fs,
		path:         path,
		file:         f,
		epoch:        epoch,
		fromBlock:    fromBlock,
		toBlock:      toBlock,
		seq:          parseTipChunkFileSeq(filepath.Base(path)),
		chainBindCRC: bindCRC,
		dataBase:     uint64(callTraceTipChunkHeaderSize) + dirLen,
		dir:          dirEntries,
	}
	chunk.refCount.Store(1)
	return chunk, nil
}

// callTraceTipIndex indexes live-tip CallTraces into ephemeral 1,024-block
// .ctip files plus a bounded <=32 MiB in-memory active map.
type callTraceTipIndex struct {
	mu          sync.RWMutex
	fs          journalFS
	dir         string
	epochBlocks uint64
	chunkBlocks uint64
	maxBytes    int64
	nextSeq     atomic.Uint64
	writeErrors atomic.Uint64

	chunks          []*callTraceTipChunk // ascending by fromBlock, non-overlapping
	hasActive       bool
	activeGen       uint64
	activeEpoch     uint64
	activeFrom      uint64
	activeTo        uint64
	activeFirstHash common.Hash
	activeLastHash  common.Hash
	activeBytes     int64
	activeHits      map[common.AccountID][]rawdb.CallTraceHit
}

func newCallTraceTipIndex(fs journalFS, dir string, epochBlocks, chunkBlocks uint64, maxBytes int64) *callTraceTipIndex {
	if chunkBlocks == 0 {
		chunkBlocks = 1024
	}
	if maxBytes <= 0 {
		maxBytes = 32 << 20
	}
	idx := &callTraceTipIndex{
		fs:          fs,
		dir:         dir,
		epochBlocks: epochBlocks,
		chunkBlocks: chunkBlocks,
		maxBytes:    maxBytes,
		activeHits:  make(map[common.AccountID][]rawdb.CallTraceHit),
	}
	idx.nextSeq.Store(1)
	return idx
}

func (idx *callTraceTipIndex) WriteErrors() uint64 {
	if idx == nil {
		return 0
	}
	return idx.writeErrors.Load()
}

func (idx *callTraceTipIndex) RecordWriteError() {
	if idx != nil {
		idx.writeErrors.Add(1)
		callTraceTipWriteErrorsMeter.Inc(1)
	}
}

func (idx *callTraceTipIndex) dropActiveLocked() {
	idx.hasActive = false
	idx.activeGen++
	idx.activeFrom = 0
	idx.activeTo = 0
	idx.activeFirstHash = common.Hash{}
	idx.activeLastHash = common.Hash{}
	idx.activeBytes = 0
	idx.activeHits = make(map[common.AccountID][]rawdb.CallTraceHit)
}

func (idx *callTraceTipIndex) DropActive() {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	idx.dropActiveLocked()
	idx.mu.Unlock()
}

func (idx *callTraceTipIndex) IndexBlock(hdr CallTraceFrameHeader, rec *rawdb.CallTraceBlockRecord) error {
	if idx == nil || rec == nil {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	epoch := hdr.BlockNum / idx.epochBlocks
	// Never let a single tip chunk straddle an epoch boundary or exceed contiguity.
	if idx.hasActive && (epoch != idx.activeEpoch || hdr.BlockNum != idx.activeTo+1) {
		if err := idx.flushActiveLocked(); err != nil {
			return err
		}
	}
	if !idx.hasActive {
		idx.hasActive = true
		idx.activeGen++
		idx.activeEpoch = epoch
		idx.activeFrom = hdr.BlockNum
		idx.activeFirstHash = hdr.BlockHash
	}
	idx.activeTo = hdr.BlockNum
	idx.activeLastHash = hdr.BlockHash
	for _, e := range rec.Entries {
		idx.activeHits[e.Addr] = append(idx.activeHits[e.Addr], rawdb.CallTraceHit{
			BlockNum: hdr.BlockNum,
			TxIndex:  e.TxIndex,
			TxNum:    hdr.BeginTxNum + uint64(e.TxIndex),
			Role:     e.Role,
		})
		idx.activeBytes += callTraceTipHitChargeBytes
	}

	epochEnd := (epoch+1)*idx.epochBlocks - 1
	if idx.activeTo-idx.activeFrom+1 >= idx.chunkBlocks || idx.activeBytes >= idx.maxBytes || hdr.BlockNum == epochEnd {
		return idx.flushActiveLocked()
	}
	return nil
}

func (idx *callTraceTipIndex) flushActiveLocked() error {
	if !idx.hasActive {
		return nil
	}
	seq := idx.nextSeq.Add(1) - 1
	chunk, err := writeTipChunkFile(idx.fs, idx.dir, idx.activeEpoch, idx.activeFrom, idx.activeTo, seq, idx.activeFirstHash, idx.activeLastHash, idx.activeHits)
	// Always reset active memory even on transient .ctip write failure so
	// activeHits never grows past maxBytes; CallTraceView falls back to raw .cjrn.
	idx.dropActiveLocked()
	if err != nil {
		return err
	}
	idx.chunks = append(idx.chunks, chunk)
	return nil
}

// ReclaimUpTo detaches and refcount-unlinks all .ctip chunks with toBlock <= toBlock.
func (idx *callTraceTipIndex) ReclaimUpTo(toBlock uint64) error {
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	var detached []*callTraceTipChunk
	kept := idx.chunks[:0]
	for _, c := range idx.chunks {
		if c.toBlock <= toBlock {
			if c.refCount.Load() > 1 {
				protectDetached(c.file)
			}
			c.unlinkOnRelease.Store(true)
			detached = append(detached, c)
		} else {
			kept = append(kept, c)
		}
	}
	clear(idx.chunks[len(kept):])
	idx.chunks = kept
	if idx.hasActive && idx.activeTo <= toBlock {
		idx.dropActiveLocked()
	}
	idx.mu.Unlock()

	var err error
	for _, c := range detached {
		err = errors.Join(err, c.release())
	}
	return err
}

// TruncateAbove removes any .ctip chunks with toBlock > height and clears active hits.
func (idx *callTraceTipIndex) TruncateAbove(height uint64) (bool, error) {
	if idx == nil {
		return false, nil
	}
	idx.mu.Lock()
	var detached []*callTraceTipChunk
	kept := idx.chunks[:0]
	for _, c := range idx.chunks {
		if c.toBlock > height {
			if c.refCount.Load() > 1 {
				protectDetached(c.file)
			}
			c.unlinkOnRelease.Store(true)
			detached = append(detached, c)
		} else {
			kept = append(kept, c)
		}
	}
	clear(idx.chunks[len(kept):])
	idx.chunks = kept
	idx.dropActiveLocked()
	idx.mu.Unlock()

	var err error
	for _, c := range detached {
		err = errors.Join(err, c.release())
	}
	return len(detached) > 0, err
}

// Reset removes all .ctip chunks and clears active hits, returning the basenames
// of any detached .ctip files still held open by pinned CallTraceViews so caller
// directory sweeps do not prematurely unlink them before their final release.
func (idx *callTraceTipIndex) Reset() (map[string]struct{}, error) {
	if idx == nil {
		return nil, nil
	}
	idx.mu.Lock()
	detached := idx.chunks
	idx.chunks = nil
	idx.dropActiveLocked()
	var maxSeq uint64
	for _, c := range detached {
		if c.refCount.Load() > 1 {
			protectDetached(c.file)
		}
		c.unlinkOnRelease.Store(true)
		if c.seq > maxSeq {
			maxSeq = c.seq
		}
	}
	if cur := idx.nextSeq.Load(); maxSeq+1 > cur {
		idx.nextSeq.Store(maxSeq + 1)
	}
	idx.mu.Unlock()

	var (
		pinned map[string]struct{}
		err    error
	)
	for _, c := range detached {
		err = errors.Join(err, c.release())
		if c.refCount.Load() > 0 && c.path != "" {
			if pinned == nil {
				pinned = make(map[string]struct{}, len(detached))
			}
			pinned[filepath.Base(c.path)] = struct{}{}
		}
	}
	return pinned, err
}

func (idx *callTraceTipIndex) bumpNextSeqAtLeast(minNext uint64) {
	if idx == nil {
		return
	}
	for {
		cur := idx.nextSeq.Load()
		if cur >= minNext || idx.nextSeq.CompareAndSwap(cur, minNext) {
			return
		}
	}
}

func (idx *callTraceTipIndex) Close() error {
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	detached := idx.chunks
	idx.chunks = nil
	idx.hasActive = false
	idx.activeGen++
	idx.activeHits = nil
	idx.mu.Unlock()

	var err error
	for _, c := range detached {
		err = errors.Join(err, c.release())
	}
	return err
}

func (idx *callTraceTipIndex) HighestChunkToBlock() (uint64, bool) {
	if idx == nil {
		return 0, false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(idx.chunks) == 0 {
		return 0, false
	}
	return idx.chunks[len(idx.chunks)-1].toBlock, true
}

// RecoverTipChunks loads valid existing .ctip files <= durableHeadNum & > coldCovered,
// deleting any stale/corrupt/out-of-range/fork-mismatched .ctip files.
func (idx *callTraceTipIndex) RecoverTipChunks(durableHeadNum, coldCovered uint64, lookupBlockHash func(uint64) (common.Hash, bool)) error {
	if idx == nil {
		return nil
	}
	_ = idx.Close()
	names, err := idx.fs.listFiles(idx.dir)
	if err != nil {
		return err
	}
	var (
		loaded  []*callTraceTipChunk
		maxSeq  uint64
		removed bool
	)
	for _, name := range names {
		if !isTipChunkFileName(name) {
			continue
		}
		if seq := parseTipChunkFileSeq(name); seq > maxSeq {
			maxSeq = seq
		}
		path := filepath.Join(idx.dir, name)
		c, err := openTipChunkFile(idx.fs, path)
		validBind := err == nil && !(coldCovered > 0 && c.toBlock <= coldCovered) && c.toBlock <= durableHeadNum
		if validBind && lookupBlockHash != nil {
			hFirst, ok1 := lookupBlockHash(c.fromBlock)
			hLast, ok2 := lookupBlockHash(c.toBlock)
			if !ok1 || !ok2 || c.chainBindCRC == 0 || c.chainBindCRC != tipChainBindCRC(hFirst, hLast) {
				validBind = false
			}
		}
		if !validBind {
			if c != nil {
				c.unlinkOnRelease.Store(true)
				_ = c.release()
			} else {
				_ = idx.fs.removeFile(path)
			}
			removed = true
			continue
		}
		loaded = append(loaded, c)
	}
	// Sort by fromBlock ascending, preferring newer seq on identical fromBlock.
	slices.SortFunc(loaded, func(a, b *callTraceTipChunk) int {
		if c := cmp.Compare(a.fromBlock, b.fromBlock); c != 0 {
			return c
		}
		return cmp.Compare(b.seq, a.seq)
	})
	// Discard overlapping chunks conservatively (they will be rebuilt from .cjrn).
	var clean []*callTraceTipChunk
	for _, c := range loaded {
		if len(clean) > 0 && c.fromBlock <= clean[len(clean)-1].toBlock {
			c.unlinkOnRelease.Store(true)
			_ = c.release()
			removed = true
			continue
		}
		clean = append(clean, c)
	}
	if removed {
		_ = idx.fs.syncDir(idx.dir)
	}
	idx.mu.Lock()
	idx.chunks = clean
	idx.dropActiveLocked()
	if cur := idx.nextSeq.Load(); maxSeq+1 > cur {
		idx.nextSeq.Store(maxSeq + 1)
	}
	idx.mu.Unlock()
	return nil
}

type pinnedTipSnapshot struct {
	idx        *callTraceTipIndex
	chunks     []*callTraceTipChunk
	hasActive  bool
	activeGen  uint64
	activeFrom uint64
	activeTo   uint64
	maxBlock   uint64
}

func (idx *callTraceTipIndex) pin(maxBlock uint64) *pinnedTipSnapshot {
	if idx == nil {
		return nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	snap := &pinnedTipSnapshot{
		idx:      idx,
		maxBlock: maxBlock,
	}
	for _, c := range idx.chunks {
		if c.fromBlock > maxBlock {
			break
		}
		c.retain()
		snap.chunks = append(snap.chunks, c)
	}
	if idx.hasActive && idx.activeFrom <= maxBlock {
		snap.hasActive = true
		snap.activeGen = idx.activeGen
		snap.activeFrom = idx.activeFrom
		snap.activeTo = min(idx.activeTo, maxBlock)
	}
	return snap
}

func (s *pinnedTipSnapshot) release() {
	if s == nil {
		return
	}
	for _, c := range s.chunks {
		_ = c.release()
	}
	s.chunks = nil
}

// activeHitsForAddr returns matching hits from the in-memory active map if it
// still covers [s.activeFrom, s.activeTo] without performing disk I/O under
// lock. Returns (hits, true) on hit, or (nil, false) if the active window has
// since flushed/reclaimed so the caller falls back to its pinned .cjrn extents.
func (s *pinnedTipSnapshot) activeHitsForAddr(addr common.AccountID, fromBlock, toBlock uint64) ([]rawdb.CallTraceHit, bool) {
	if s == nil || !s.hasActive || toBlock < s.activeFrom || fromBlock > s.activeTo {
		return nil, true
	}
	s.idx.mu.RLock()
	defer s.idx.mu.RUnlock()
	if !s.idx.hasActive || s.idx.activeGen != s.activeGen || s.idx.activeFrom > s.activeFrom || s.idx.activeTo < s.activeTo {
		return nil, false
	}
	list := s.idx.activeHits[addr]
	if len(list) == 0 {
		return nil, true
	}
	var out []rawdb.CallTraceHit
	for _, h := range list {
		if h.BlockNum < fromBlock || h.BlockNum > toBlock || h.BlockNum > s.activeTo {
			continue
		}
		out = append(out, h)
	}
	return out, true
}
