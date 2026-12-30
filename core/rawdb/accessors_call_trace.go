package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
)

const (
	// CallTracePostingEpochBlocks aligns hot CallTraces posting epochs strictly
	// with Ancient V2 / StateChangePostingV4 (65,536 blocks per epoch) so
	// verified cold-covered epochs are reclaimed in O(1) via DeleteRange.
	CallTracePostingEpochBlocks uint64 = StateChangePostingEpochBlocks

	// CallTracePostingFrameRows bounds each hot epoch-posting frame to 256 rows.
	CallTracePostingFrameRows = 256

	callTracePostingValueVersion byte = 1
)

// CallTracePostingEpoch returns the epoch index containing blockNum.
func CallTracePostingEpoch(blockNum uint64) uint64 {
	return blockNum / CallTracePostingEpochBlocks
}

// CallTraceHotCoverageMeta persists the first canonical block captured online
// into hot CallTraces storage so fail-closed RPC queries never silently span an
// unindexed gap when an archive node turns on --index.call-traces mid-history.
type CallTraceHotCoverageMeta struct {
	FromBlock uint64
	FromHash  common.Hash
}

func callTraceBlockKey(blockNum uint64) []byte {
	k := make([]byte, len(callTraceBlockPrefix)+8)
	copy(k, callTraceBlockPrefix)
	binary.BigEndian.PutUint64(k[len(callTraceBlockPrefix):], blockNum)
	return k
}

func callTracePostingKey(epoch uint64, addr common.AccountID, firstTxNum uint64) []byte {
	k := make([]byte, len(callTracePostingPrefix)+8+common.AccountIDLength+8)
	off := copy(k, callTracePostingPrefix)
	binary.BigEndian.PutUint64(k[off:off+8], epoch)
	off += 8
	copy(k[off:off+common.AccountIDLength], addr[:])
	off += common.AccountIDLength
	binary.BigEndian.PutUint64(k[off:off+8], firstTxNum)
	return k
}

func callTracePostingEpochPrefix(epoch uint64) []byte {
	k := make([]byte, len(callTracePostingPrefix)+8)
	copy(k, callTracePostingPrefix)
	binary.BigEndian.PutUint64(k[len(callTracePostingPrefix):], epoch)
	return k
}

func callTracePostingEpochAddrPrefix(epoch uint64, addr common.AccountID) []byte {
	k := make([]byte, len(callTracePostingPrefix)+8+common.AccountIDLength)
	off := copy(k, callTracePostingPrefix)
	binary.BigEndian.PutUint64(k[off:off+8], epoch)
	copy(k[off+8:], addr[:])
	return k
}

// WriteCallTraceBlock encodes and persists one block's deduplicated CallTraces.
func WriteCallTraceBlock(db ethdb.KeyValueWriter, rec *CallTraceBlockRecord) error {
	if db == nil {
		return errors.New("rawdb: nil writer for call-trace block")
	}
	encoded, err := EncodeCallTraceBlock(rec)
	if err != nil {
		return err
	}
	return WriteCallTraceBlockEncoded(db, rec.BlockNum, encoded)
}

// WriteNormalizedCallTraceBlock encodes an already-normalized CallTraceBlockRecord
// and transfers ownership of the freshly encoded slice when db supports
// ownedValueWriter (e.g. blockbuffer.Buffer or blockbuffer.LayerView).
func WriteNormalizedCallTraceBlock(db ethdb.KeyValueWriter, rec *CallTraceBlockRecord) error {
	if db == nil {
		return errors.New("rawdb: nil writer for call-trace block")
	}
	encoded, err := EncodeNormalizedCallTraceBlock(rec)
	if err != nil {
		return err
	}
	if owned, ok := db.(ownedValueWriter); ok {
		return owned.PutOwnedValue(callTraceBlockKey(rec.BlockNum), encoded)
	}
	return WriteCallTraceBlockEncoded(db, rec.BlockNum, encoded)
}

// WriteCallTraceBlockEncoded persists a pre-encoded call-trace block value.
func WriteCallTraceBlockEncoded(db ethdb.KeyValueWriter, blockNum uint64, encoded []byte) error {
	if db == nil {
		return errors.New("rawdb: nil writer for call-trace block")
	}
	return db.Put(callTraceBlockKey(blockNum), encoded)
}

// ReadCallTraceBlock loads and decodes one block's hot CallTraceBlockRecord.
func ReadCallTraceBlock(db ethdb.KeyValueReader, blockNum uint64) (*CallTraceBlockRecord, bool, error) {
	if db == nil {
		return nil, false, errors.New("rawdb: nil reader for call-trace block")
	}
	val, present, err := readPresentValue(db, callTraceBlockKey(blockNum), "call-trace block")
	if err != nil || !present {
		return nil, false, err
	}
	rec, err := DecodeCallTraceBlock(blockNum, val)
	if err != nil {
		return nil, false, err
	}
	return rec, true, nil
}

// WriteCallTraceHotCoverage writes the earliest online-captured hot block anchor.
func WriteCallTraceHotCoverage(db ethdb.KeyValueWriter, meta CallTraceHotCoverageMeta) error {
	if db == nil {
		return errors.New("rawdb: nil writer for call-trace hot coverage")
	}
	var val [8 + common.HashLength]byte
	binary.BigEndian.PutUint64(val[:8], meta.FromBlock)
	copy(val[8:], meta.FromHash[:])
	return db.Put(callTraceHotCoverageKey, val[:])
}

// ReadCallTraceHotCoverage reads the earliest online-captured hot block anchor.
func ReadCallTraceHotCoverage(db ethdb.KeyValueReader) (CallTraceHotCoverageMeta, bool, error) {
	if db == nil {
		return CallTraceHotCoverageMeta{}, false, errors.New("rawdb: nil reader for call-trace hot coverage")
	}
	val, present, err := readPresentValue(db, callTraceHotCoverageKey, "call-trace hot coverage")
	if err != nil || !present {
		return CallTraceHotCoverageMeta{}, false, err
	}
	if len(val) != 8+common.HashLength {
		return CallTraceHotCoverageMeta{}, false, fmt.Errorf("rawdb: invalid call-trace hot coverage length %d", len(val))
	}
	var meta CallTraceHotCoverageMeta
	meta.FromBlock = binary.BigEndian.Uint64(val[:8])
	copy(meta.FromHash[:], val[8:])
	return meta, true, nil
}

// DeleteCallTraceHotCoverage removes the hot coverage marker (e.g. during full rewind).
func DeleteCallTraceHotCoverage(db ethdb.KeyValueWriter) error {
	if db == nil {
		return errors.New("rawdb: nil writer for delete call-trace hot coverage")
	}
	return db.Delete(callTraceHotCoverageKey)
}

type callTracePostingFrame struct {
	hits []CallTraceHit
}

func encodeCallTracePostingFrame(hits []CallTraceHit) ([]byte, error) {
	if len(hits) == 0 || len(hits) > CallTracePostingFrameRows {
		return nil, fmt.Errorf("rawdb: invalid call-trace posting frame size %d", len(hits))
	}
	buf := make([]byte, 0, 16+len(hits)*6)
	buf = append(buf, callTracePostingValueVersion)
	buf = binary.AppendUvarint(buf, uint64(len(hits)))

	// Block numbers (non-decreasing delta-uvarint).
	var prevBlk uint64
	for i, h := range hits {
		if i == 0 {
			buf = binary.AppendUvarint(buf, h.BlockNum)
		} else {
			if h.BlockNum < prevBlk {
				return nil, errors.New("rawdb: call-trace posting frame block numbers out of order")
			}
			buf = binary.AppendUvarint(buf, h.BlockNum-prevBlk)
		}
		prevBlk = h.BlockNum
	}
	// Tx indices (uvarint).
	for _, h := range hits {
		buf = binary.AppendUvarint(buf, uint64(h.TxIndex))
	}
	// Global txNums (strictly ascending delta-uvarint).
	var prevTxNum uint64
	for i, h := range hits {
		if i == 0 {
			buf = binary.AppendUvarint(buf, h.TxNum)
		} else {
			if h.TxNum <= prevTxNum {
				return nil, errors.New("rawdb: call-trace posting frame txNums not strictly ascending")
			}
			buf = binary.AppendUvarint(buf, h.TxNum-prevTxNum)
		}
		prevTxNum = h.TxNum
	}
	// Parallel 1-byte roles.
	for _, h := range hits {
		buf = append(buf, byte(h.Role))
	}
	return buf, nil
}

func decodeCallTracePostingFrame(data []byte) ([]CallTraceHit, error) {
	if len(data) < 2 {
		return nil, errors.New("rawdb: truncated call-trace posting frame")
	}
	if data[0] != callTracePostingValueVersion {
		return nil, fmt.Errorf("rawdb: unsupported call-trace posting version %d", data[0])
	}
	countU64, n := binary.Uvarint(data[1:])
	if n <= 0 || countU64 == 0 || countU64 > CallTracePostingFrameRows {
		return nil, fmt.Errorf("rawdb: invalid call-trace posting frame count %d", countU64)
	}
	pos := 1 + n
	count := int(countU64)
	hits := make([]CallTraceHit, count)

	var prevBlk uint64
	for i := 0; i < count; i++ {
		v, m := binary.Uvarint(data[pos:])
		if m <= 0 {
			return nil, errors.New("rawdb: truncated call-trace posting block delta")
		}
		pos += m
		if i == 0 {
			prevBlk = v
		} else {
			prevBlk += v
		}
		hits[i].BlockNum = prevBlk
	}
	for i := 0; i < count; i++ {
		v, m := binary.Uvarint(data[pos:])
		if m <= 0 || v > math.MaxUint32 {
			return nil, errors.New("rawdb: invalid call-trace posting txIndex")
		}
		pos += m
		hits[i].TxIndex = uint32(v)
	}
	var prevTxNum uint64
	for i := 0; i < count; i++ {
		v, m := binary.Uvarint(data[pos:])
		if m <= 0 {
			return nil, errors.New("rawdb: truncated call-trace posting txNum delta")
		}
		pos += m
		if i == 0 {
			prevTxNum = v
		} else {
			if v == 0 {
				return nil, errors.New("rawdb: non-monotonic call-trace posting txNum")
			}
			prevTxNum += v
		}
		hits[i].TxNum = prevTxNum
	}
	if len(data)-pos != count {
		return nil, fmt.Errorf("rawdb: call-trace posting role payload length %d, want %d", len(data)-pos, count)
	}
	for i := 0; i < count; i++ {
		hits[i].Role = CallTraceRole(data[pos+i])
	}
	return hits, nil
}

// BuildHotCallTracePostings materializes epoch-prefixed call-trace-posting-v1
// frames for canonical blocks [fromBlock, toBlock] into db and advances
// StageCallTraceIndex. Frames never cross a 65,536-block epoch boundary.
// Missing blocks are skipped so sparse synthetic fixtures continue to work;
// production callers must use BuildHotCallTracePostingsStrict.
//
// txBeginFn returns the first global txNum of blockNum (typically from
// StateTxRange.BeginTxNum). blockHashFn returns the canonical block hash of
// blockNum for hash-bound stage progress.
func BuildHotCallTracePostings(
	ctx context.Context,
	db ethdb.KeyValueStore,
	fromBlock, toBlock uint64,
	txBeginFn func(blockNum uint64) (uint64, error),
	blockHashFn func(blockNum uint64) (common.Hash, error),
) (uint64, error) {
	return buildHotCallTracePostings(ctx, db, fromBlock, toBlock, txBeginFn, blockHashFn, false)
}

// BuildHotCallTracePostingsStrict is the fail-closed variant of
// BuildHotCallTracePostings: every block in [fromBlock, toBlock] must have a
// durable call-trace-block-v1 row on disk, preventing unflushed hot blocks from
// being silently skipped while StageCallTraceIndex advances past them.
func BuildHotCallTracePostingsStrict(
	ctx context.Context,
	db ethdb.KeyValueStore,
	fromBlock, toBlock uint64,
	txBeginFn func(blockNum uint64) (uint64, error),
	blockHashFn func(blockNum uint64) (common.Hash, error),
) (uint64, error) {
	return buildHotCallTracePostings(ctx, db, fromBlock, toBlock, txBeginFn, blockHashFn, true)
}

func buildHotCallTracePostings(
	ctx context.Context,
	db ethdb.KeyValueStore,
	fromBlock, toBlock uint64,
	txBeginFn func(blockNum uint64) (uint64, error),
	blockHashFn func(blockNum uint64) (common.Hash, error),
	strictMissing bool,
) (uint64, error) {
	if db == nil {
		return 0, errors.New("rawdb: nil db for BuildHotCallTracePostings")
	}
	if toBlock < fromBlock {
		return 0, nil
	}
	if txBeginFn == nil {
		return 0, errors.New("rawdb: nil txBeginFn for BuildHotCallTracePostings")
	}

	const maxChunkBlocks = 4096
	var indexed uint64
	cur := fromBlock
	for cur <= toBlock {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return indexed, err
			}
		}
		epoch := CallTracePostingEpoch(cur)
		epochEnd := (epoch+1)*CallTracePostingEpochBlocks - 1
		chunkEnd := cur + maxChunkBlocks - 1
		if chunkEnd > toBlock {
			chunkEnd = toBlock
		}
		if chunkEnd > epochEnd {
			chunkEnd = epochEnd
		}

		byAddr := make(map[common.AccountID][]CallTraceHit)
		for blk := cur; blk <= chunkEnd; blk++ {
			rec, ok, err := ReadCallTraceBlock(db, blk)
			if err != nil {
				return indexed, fmt.Errorf("rawdb: read call-trace block %d: %w", blk, err)
			}
			if !ok || rec == nil {
				if strictMissing {
					return indexed, fmt.Errorf("rawdb: missing hot call-trace block %d in [%d,%d]", blk, fromBlock, toBlock)
				}
				continue
			}
			if len(rec.Entries) == 0 {
				continue
			}
			beginTxNum, err := txBeginFn(blk)
			if err != nil {
				return indexed, fmt.Errorf("rawdb: resolve txBegin for block %d: %w", blk, err)
			}
			for _, e := range rec.Entries {
				byAddr[e.Addr] = append(byAddr[e.Addr], CallTraceHit{
					BlockNum: blk,
					TxIndex:  e.TxIndex,
					TxNum:    beginTxNum + uint64(e.TxIndex),
					Role:     e.Role,
				})
			}
		}

		batch := db.NewBatch()
		if len(byAddr) > 0 {
			addrs := make([]common.AccountID, 0, len(byAddr))
			for addr := range byAddr {
				addrs = append(addrs, addr)
			}
			sort.Slice(addrs, func(i, j int) bool {
				return bytes.Compare(addrs[i][:], addrs[j][:]) < 0
			})
			for _, addr := range addrs {
				hits := byAddr[addr]
				// Seek backward from the end of (epoch, addr) via SeekBefore so:
				// 1) Normal monotonic live-tip ticks touch only the single trailing
				//    frame in O(1) instead of rescanning the full 65,536-block epoch;
				// 2) Any orphaned/unsynced post-cur frames or straddling rows (from
				//    a crash between history/ Sync and chaindata/ StageCallTraceIndex
				//    flush) are deleted/trimmed idempotently without duplicating hits;
				// 3) Live 15s ticks coalesce onto the trailing frame when it has
				//    fewer than CallTracePostingFrameRows entries.
				prefix := callTracePostingEpochAddrPrefix(epoch, addr)
				var (
					upper            []byte
					lastKey          []byte
					lastHits         []CallTraceHit
					forceRewriteLast bool
				)
				for {
					frameKey, frameVal, found, seekErr := pointread.SeekBefore(db, prefix, upper)
					if seekErr != nil {
						batch.Close()
						return indexed, seekErr
					}
					if !found {
						break
					}
					if upper != nil && bytes.Compare(frameKey, upper) >= 0 {
						batch.Close()
						return indexed, fmt.Errorf("rawdb: non-progressing call-trace posting seek for epoch %d", epoch)
					}
					frameHits, decErr := decodeCallTracePostingFrame(frameVal)
					if decErr != nil {
						batch.Close()
						return indexed, decErr
					}
					if len(frameHits) == 0 || frameHits[0].BlockNum >= cur {
						if delErr := batch.Delete(frameKey); delErr != nil {
							batch.Close()
							return indexed, delErr
						}
						upper = frameKey
						continue
					}
					expectedKey := callTracePostingKey(epoch, addr, frameHits[0].TxNum)
					if !bytes.Equal(frameKey, expectedKey) {
						batch.Close()
						return indexed, fmt.Errorf("rawdb: call-trace posting key mismatch in epoch %d: key=%x want=%x", epoch, frameKey, expectedKey)
					}
					if frameHits[len(frameHits)-1].BlockNum >= cur {
						keep := 0
						for keep < len(frameHits) && frameHits[keep].BlockNum < cur {
							keep++
						}
						lastKey = frameKey
						lastHits = frameHits[:keep]
						forceRewriteLast = true
						break
					}
					lastKey = frameKey
					lastHits = frameHits
					break
				}
				if lastKey != nil && (forceRewriteLast || len(lastHits) < CallTracePostingFrameRows) {
					merged := make([]CallTraceHit, 0, len(lastHits)+len(hits))
					merged = append(merged, lastHits...)
					merged = append(merged, hits...)
					hits = merged
				}
				for start := 0; start < len(hits); {
					end := start + CallTracePostingFrameRows
					if end > len(hits) {
						end = len(hits)
					}
					slice := hits[start:end]
					val, err := encodeCallTracePostingFrame(slice)
					if err != nil {
						batch.Close()
						return indexed, err
					}
					// Key suffix uses slice[0].TxNum (strictly unique per address)
					// so >256 hits inside one block never collide on key.
					key := callTracePostingKey(epoch, addr, slice[0].TxNum)
					if err := batch.Put(key, val); err != nil {
						batch.Close()
						return indexed, err
					}
					start = end
				}
			}
		}

		if blockHashFn != nil {
			h, err := blockHashFn(chunkEnd)
			if err != nil {
				batch.Close()
				return indexed, fmt.Errorf("rawdb: resolve hash for block %d: %w", chunkEnd, err)
			}
			if err := WriteStageProgressWithHash(batch, StageCallTraceIndex, chunkEnd, h); err != nil {
				batch.Close()
				return indexed, err
			}
		} else {
			if err := WriteStageProgress(batch, StageCallTraceIndex, chunkEnd); err != nil {
				batch.Close()
				return indexed, err
			}
		}
		if err := batch.Write(); err != nil {
			batch.Close()
			return indexed, err
		}
		batch.Close()

		indexed += chunkEnd - cur + 1
		cur = chunkEnd + 1
	}
	return indexed, nil
}

// IterateHotCallTracePostings streams matching hot epoch-posting hits for addr
// across blocks [fromBlock, toBlock] in ascending (!desc) or descending (desc)
// global txNum order.
func IterateHotCallTracePostings(
	ctx context.Context,
	db interface {
		ethdb.KeyValueReader
		ethdb.Iteratee
	},
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(CallTraceHit) (bool, error),
) error {
	if db == nil || toBlock < fromBlock {
		return nil
	}
	startEpoch := CallTracePostingEpoch(fromBlock)
	endEpoch := CallTracePostingEpoch(toBlock)

	emitFrame := func(hits []CallTraceHit) (bool, error) {
		if !desc {
			for _, h := range hits {
				if h.BlockNum < fromBlock {
					continue
				}
				if h.BlockNum > toBlock {
					return false, nil
				}
				if useCursor && h.TxNum <= cursorTxNum {
					continue
				}
				if roleFilter != 0 && h.Role&roleFilter == 0 {
					continue
				}
				cont, err := fn(h)
				if err != nil || !cont {
					return false, err
				}
			}
			return true, nil
		}
		for i := len(hits) - 1; i >= 0; i-- {
			h := hits[i]
			if h.BlockNum > toBlock {
				continue
			}
			if h.BlockNum < fromBlock {
				return false, nil
			}
			if useCursor && h.TxNum >= cursorTxNum {
				continue
			}
			if roleFilter != 0 && h.Role&roleFilter == 0 {
				continue
			}
			cont, err := fn(h)
			if err != nil || !cont {
				return false, err
			}
		}
		return true, nil
	}

	if !desc {
		for epoch := startEpoch; epoch <= endEpoch; epoch++ {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			prefix := callTracePostingEpochAddrPrefix(epoch, addr)
			it := db.NewIterator(prefix, nil)
			var stop bool
			var cbErr error
			for it.Next() {
				hits, err := decodeCallTracePostingFrame(it.Value())
				if err != nil {
					cbErr = err
					break
				}
				if hits[len(hits)-1].BlockNum < fromBlock {
					continue
				}
				if hits[0].BlockNum > toBlock {
					stop = true
					break
				}
				cont, err := emitFrame(hits)
				if err != nil {
					cbErr = err
					break
				}
				if !cont {
					stop = true
					break
				}
			}
			iterErr := it.Error()
			it.Release()
			if cbErr != nil {
				return cbErr
			}
			if iterErr != nil {
				return iterErr
			}
			if stop {
				return nil
			}
		}
		return nil
	}

	// Descending scan across epochs: collect raw frames inside one epoch for addr
	// (bounded by <= ~65k blocks / 256 rows) and walk frames in reverse.
	for e := endEpoch; ; e-- {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		prefix := callTracePostingEpochAddrPrefix(e, addr)
		it := db.NewIterator(prefix, nil)
		var frames [][]byte
		for it.Next() {
			frames = append(frames, bytes.Clone(it.Value()))
		}
		iterErr := it.Error()
		it.Release()
		if iterErr != nil {
			return iterErr
		}
		for i := len(frames) - 1; i >= 0; i-- {
			hits, err := decodeCallTracePostingFrame(frames[i])
			if err != nil {
				return err
			}
			if hits[0].BlockNum > toBlock {
				continue
			}
			if hits[len(hits)-1].BlockNum < fromBlock {
				return nil
			}
			cont, err := emitFrame(hits)
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
		if e == startEpoch {
			break
		}
	}
	return nil
}

// IterateUnindexedCallTraceBlocks scans per-block packed call-trace-block-v1
// rows directly for the small tail (StageCallTraceIndex, HEAD] (including
// uncommitted blockbuffer layers) so queries are instantaneously live up to HEAD.
func IterateUnindexedCallTraceBlocks(
	ctx context.Context,
	reader ethdb.KeyValueReader,
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	txBeginFn func(blockNum uint64) (uint64, error),
	fn func(CallTraceHit) (bool, error),
) error {
	if reader == nil || toBlock < fromBlock || txBeginFn == nil {
		return nil
	}
	processBlock := func(blk uint64) (bool, error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		rec, ok, err := ReadCallTraceBlock(reader, blk)
		if err != nil || !ok || len(rec.Entries) == 0 {
			return true, err
		}
		// Binary search sorted entries for addr.
		idx := sort.Search(len(rec.Entries), func(i int) bool {
			return bytes.Compare(rec.Entries[i].Addr[:], addr[:]) >= 0
		})
		if idx >= len(rec.Entries) || rec.Entries[idx].Addr != addr {
			return true, nil
		}
		end := idx + 1
		for end < len(rec.Entries) && rec.Entries[end].Addr == addr {
			end++
		}
		beginTxNum, err := txBeginFn(blk)
		if err != nil {
			return false, err
		}
		if !desc {
			for i := idx; i < end; i++ {
				e := rec.Entries[i]
				txNum := beginTxNum + uint64(e.TxIndex)
				if useCursor && txNum <= cursorTxNum {
					continue
				}
				if roleFilter != 0 && e.Role&roleFilter == 0 {
					continue
				}
				cont, err := fn(CallTraceHit{BlockNum: blk, TxIndex: e.TxIndex, TxNum: txNum, Role: e.Role})
				if err != nil || !cont {
					return false, err
				}
			}
			return true, nil
		}
		for i := end - 1; i >= idx; i-- {
			e := rec.Entries[i]
			txNum := beginTxNum + uint64(e.TxIndex)
			if useCursor && txNum >= cursorTxNum {
				continue
			}
			if roleFilter != 0 && e.Role&roleFilter == 0 {
				continue
			}
			cont, err := fn(CallTraceHit{BlockNum: blk, TxIndex: e.TxIndex, TxNum: txNum, Role: e.Role})
			if err != nil || !cont {
				return false, err
			}
		}
		return true, nil
	}

	if !desc {
		for blk := fromBlock; blk <= toBlock; blk++ {
			cont, err := processBlock(blk)
			if err != nil || !cont {
				return err
			}
		}
		return nil
	}
	for blk := toBlock; ; blk-- {
		cont, err := processBlock(blk)
		if err != nil || !cont {
			return err
		}
		if blk == fromBlock {
			break
		}
	}
	return nil
}

// PruneHotCallTraceEpochs drops all hot call-trace-posting-v1 epochs and
// call-trace-block-v1 blocks wholly covered by [0, prunedThrough] in O(1) via
// DeleteRange (falling back to batched deletes on stores without DeleteRange).
// Zero scattered point tombstones are left behind in Pebble.
func PruneHotCallTraceEpochs(db ethdb.KeyValueStore, prunedThrough uint64) (int, error) {
	return PruneHotCallTraceEpochsFrom(db, 0, prunedThrough)
}

func PruneHotCallTraceEpochsFrom(db ethdb.KeyValueStore, coldFrom, prunedThrough uint64) (int, error) {
	if db == nil {
		return 0, errors.New("rawdb: nil db for PruneHotCallTraceEpochs")
	}
	endEpoch := StateChangePostingExpiredEndEpoch(prunedThrough)
	if endEpoch == 0 {
		return 0, nil
	}
	var minCoveredEpoch uint64
	if coldFrom > 1 {
		minCoveredEpoch = (coldFrom + CallTracePostingEpochBlocks - 1) / CallTracePostingEpochBlocks
	}
	if minCoveredEpoch >= endEpoch {
		return 0, nil
	}

	// Determine the earliest still-present epoch so we don't issue redundant
	// DeleteRange calls over already-reclaimed historical epochs.
	var firstEpoch uint64
	hasPosting := false
	var startEpochBytes [8]byte
	binary.BigEndian.PutUint64(startEpochBytes[:], minCoveredEpoch)
	it := db.NewIterator(callTracePostingPrefix, startEpochBytes[:])
	if it.Next() {
		key := it.Key()
		if len(key) >= len(callTracePostingPrefix)+8 {
			firstEpoch = binary.BigEndian.Uint64(key[len(callTracePostingPrefix) : len(callTracePostingPrefix)+8])
			hasPosting = true
		}
	}
	iterErr := it.Error()
	it.Release()
	if iterErr != nil {
		return 0, iterErr
	}

	dropped := 0
	if hasPosting && firstEpoch < endEpoch {
		if firstEpoch < minCoveredEpoch {
			firstEpoch = minCoveredEpoch
		}
		startKey := callTracePostingEpochPrefix(firstEpoch)
		endKey := callTracePostingEpochPrefix(endEpoch)
		if err := deleteKeyRange(db, startKey, endKey); err != nil {
			return 0, fmt.Errorf("rawdb: prune call-trace postings epochs [%d,%d): %w", firstEpoch, endEpoch, err)
		}
		dropped = int(endEpoch - firstEpoch)
	}

	// Reclaim hot call-trace-block-v1 rows in [0, endEpoch*65536), checking
	// the earliest still-present block first so repeated passes don't emit
	// redundant range-deletion tombstones over already-reclaimed ranges.
	minCoveredBlock := minCoveredEpoch * CallTracePostingEpochBlocks
	blockEnd := endEpoch * CallTracePostingEpochBlocks
	var firstBlock uint64
	hasBlock := false
	var startBlkBytes [8]byte
	binary.BigEndian.PutUint64(startBlkBytes[:], minCoveredBlock)
	bit := db.NewIterator(callTraceBlockPrefix, startBlkBytes[:])
	if bit.Next() {
		key := bit.Key()
		if len(key) == len(callTraceBlockPrefix)+8 {
			firstBlock = binary.BigEndian.Uint64(key[len(callTraceBlockPrefix):])
			hasBlock = true
		}
	}
	bIterErr := bit.Error()
	bit.Release()
	if bIterErr != nil {
		return dropped, bIterErr
	}
	if hasBlock && firstBlock < blockEnd {
		if firstBlock < minCoveredBlock {
			firstBlock = minCoveredBlock
		}
		if err := DeleteCallTraceBlocksRange(db, firstBlock, blockEnd); err != nil {
			return dropped, fmt.Errorf("rawdb: prune call-trace blocks [%d,%d): %w", firstBlock, blockEnd, err)
		}
		blockEpochs := int(endEpoch - CallTracePostingEpoch(firstBlock))
		if blockEpochs > dropped {
			dropped = blockEpochs
		}
	}
	return dropped, nil
}

// DeleteCallTraceBlocksRange deletes call-trace-block-v1 keys in [fromBlock, toBlockExclusive).
func DeleteCallTraceBlocksRange(db ethdb.KeyValueStore, fromBlock, toBlockExclusive uint64) error {
	if db == nil || toBlockExclusive <= fromBlock {
		return nil
	}
	return deleteKeyRange(db, callTraceBlockKey(fromBlock), callTraceBlockKey(toBlockExclusive))
}

// DeleteCallTraceBlocksRangeIfPresent deletes call-trace-block-v1 keys in
// [fromBlock, toBlockExclusive) only when at least one key exists in that
// range, avoiding redundant range tombstones on nodes without CallTraces.
func DeleteCallTraceBlocksRangeIfPresent(db ethdb.KeyValueStore, fromBlock, toBlockExclusive uint64) error {
	if db == nil || toBlockExclusive <= fromBlock {
		return nil
	}
	var startSuffix [8]byte
	binary.BigEndian.PutUint64(startSuffix[:], fromBlock)
	end := callTraceBlockKey(toBlockExclusive)
	it := db.NewIterator(callTraceBlockPrefix, startSuffix[:])
	hasAny := it.Next() && bytes.Compare(it.Key(), end) < 0
	iterErr := it.Error()
	it.Release()
	if iterErr != nil {
		return iterErr
	}
	if !hasAny {
		return nil
	}
	return deleteKeyRange(db, callTraceBlockKey(fromBlock), end)
}

// DeleteCallTracePostingsFromEpoch deletes all hot call-trace-posting-v1 keys
// belonging to epochs >= fromEpoch when any such key is present.
func DeleteCallTracePostingsFromEpoch(db ethdb.KeyValueStore, fromEpoch uint64) error {
	_, err := deleteCallTracePostingsFromEpoch(db, fromEpoch)
	return err
}

func deleteCallTracePostingsFromEpoch(db ethdb.KeyValueStore, fromEpoch uint64) (bool, error) {
	if db == nil {
		return false, errors.New("rawdb: nil db for DeleteCallTracePostingsFromEpoch")
	}
	var startSuffix [8]byte
	binary.BigEndian.PutUint64(startSuffix[:], fromEpoch)
	it := db.NewIterator(callTracePostingPrefix, startSuffix[:])
	hasAny := it.Next()
	it.Release()
	if err := it.Error(); err != nil || !hasAny {
		return false, err
	}
	return true, deleteKeyRange(db, callTracePostingEpochPrefix(fromEpoch), prefixUpperBound(callTracePostingPrefix))
}

// CleanupOrphanedCallTracesAbove deletes any hot call-trace-block-v1-* rows
// strictly above headNum and trims/deletes any call-trace-posting-v1-* frames
// containing hits strictly above headNum after an unclean split-store crash.
func CleanupOrphanedCallTracesAbove(db ethdb.KeyValueStore, headNum uint64) (bool, error) {
	if db == nil || headNum == ^uint64(0) {
		return false, nil
	}
	var startSuffix [8]byte
	binary.BigEndian.PutUint64(startSuffix[:], headNum+1)
	it := db.NewIterator(callTraceBlockPrefix, startSuffix[:])
	hasFutureBlocks := it.Next()
	it.Release()
	iterErr := it.Error()
	if iterErr != nil {
		return false, iterErr
	}
	ctRow, hasStage, err := ReadStageProgressRow(db, StageCallTraceIndex)
	if err != nil {
		return false, err
	}
	// Older interrupted cleanups may have removed the block rows already.
	// Repair postings independently and keep the block rows until the last step.
	headEpoch := CallTracePostingEpoch(headNum)
	futurePostings, err := deleteCallTracePostingsFromEpoch(db, headEpoch+1)
	if err != nil {
		return false, err
	}
	// Trim or delete any posting frames in headEpoch that already recorded hits > headNum.
	epPrefix := callTracePostingEpochPrefix(headEpoch)
	pit := db.NewIterator(epPrefix, nil)
	pbatch := db.NewBatch()
	defer pbatch.Close()
	pending := 0
	for pit.Next() {
		k := bytes.Clone(pit.Key())
		hits, decErr := decodeCallTracePostingFrame(pit.Value())
		if decErr != nil {
			pit.Release()
			return false, decErr
		}
		if len(hits) == 0 || hits[0].BlockNum > headNum {
			if err := pbatch.Delete(k); err != nil {
				pit.Release()
				return false, err
			}
			pending++
			continue
		}
		if hits[len(hits)-1].BlockNum > headNum {
			keep := 0
			for keep < len(hits) && hits[keep].BlockNum <= headNum {
				keep++
			}
			val, encErr := encodeCallTracePostingFrame(hits[:keep])
			if encErr != nil {
				pit.Release()
				return false, encErr
			}
			if err := pbatch.Put(k, val); err != nil {
				pit.Release()
				return false, err
			}
			pending++
		}
	}
	pit.Release()
	pErr := pit.Error()
	if pErr != nil {
		return false, pErr
	}
	if pending > 0 {
		if err := pbatch.Write(); err != nil {
			return false, err
		}
	}
	if hasFutureBlocks {
		if err := deleteKeyRange(db, callTraceBlockKey(headNum+1), prefixUpperBound(callTraceBlockPrefix)); err != nil {
			return false, err
		}
	}
	return hasFutureBlocks || futurePostings || pending > 0 || (hasStage && ctRow.BlockNum > headNum), nil
}

func deleteKeyRange(db ethdb.KeyValueStore, start, end []byte) error {
	if bytes.Compare(start, end) >= 0 {
		return nil
	}
	if dr, ok := db.(interface{ DeleteRange(start, end []byte) error }); ok {
		return dr.DeleteRange(start, end)
	}
	// Fallback for in-memory test DBs that don't expose DeleteRange.
	it := db.NewIterator(nil, start)
	batch := db.NewBatch()
	defer batch.Close()
	pending := 0
	for it.Next() {
		k := it.Key()
		if bytes.Compare(k, end) >= 0 {
			break
		}
		if err := batch.Delete(bytes.Clone(k)); err != nil {
			it.Release()
			return err
		}
		pending++
		if pending >= 4096 {
			if err := batch.Write(); err != nil {
				it.Release()
				return err
			}
			batch.Reset()
			pending = 0
		}
	}
	iterErr := it.Error()
	it.Release()
	if iterErr != nil {
		return iterErr
	}
	if pending > 0 {
		return batch.Write()
	}
	return nil
}
