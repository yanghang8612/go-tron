package snapshots

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	// defaultCallTraceJournalInMemLimitBytes keeps early/mid 65,536-block
	// epochs entirely in RAM (~4M postings -> ~128 MiB) with zero disk spill,
	// automatically spilling to a 64 MiB-bounded ETL collector on dense epochs
	// so peak RAM stays strictly <= 250 MiB within the 512 MiB LaneCallTraces budget.
	defaultCallTraceJournalInMemLimitBytes = 128 << 20

	callTracePostingMemBytes      = 16
	callTraceMapEntryOverheadByte = 64
	callTraceMaxRetainedFrameBuf  = 1 << 20 // 1 MiB drax-0 / oversized frame retention cap
)

// BuildCallTraceSegmentFromJournalEpoch builds an immutable cold .cti segment
// for one complete sealed 65,536-block CallTrace epoch directly from its
// self-contained .cjrn journal extents with ZERO Pebble or StateTxRange lookups.
//
// The output .cti file is byte-for-byte identical to BuildCallTraceSegmentFromRawDB
// and BuildCallTraceSegmentFromRecords for the same block records and tx ranges.
func BuildCallTraceSegmentFromJournalEpoch(
	ctx context.Context,
	epoch uint64,
	handles []*archivejournal.ExtentHandle,
	dir string,
	cpuWorkers int,
) (SegmentRef, error) {
	return buildCallTraceSegmentFromJournalEpochWithLimit(ctx, epoch, handles, dir, cpuWorkers, defaultCallTraceJournalInMemLimitBytes)
}

func buildCallTraceSegmentFromJournalEpochWithLimit(
	ctx context.Context,
	epoch uint64,
	handles []*archivejournal.ExtentHandle,
	dir string,
	cpuWorkers int,
	inMemLimitBytes int,
) (SegmentRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SegmentRef{}, err
	}
	if cpuWorkers <= 0 {
		cpuWorkers = 1
	}
	if cpuWorkers > maxIdleHistoryCompressionWorkers {
		cpuWorkers = maxIdleHistoryCompressionWorkers
	}
	if dir == "" {
		return SegmentRef{}, errors.New("snapshots: empty snapshot directory for calltrace journal build")
	}
	if len(handles) == 0 {
		return SegmentRef{}, fmt.Errorf("snapshots: empty calltrace extent handles for epoch %d", epoch)
	}
	if inMemLimitBytes < 0 {
		inMemLimitBytes = 0
	}

	// Validate contiguous sealed epoch coverage across all handles before scanning.
	var (
		fromBlock uint64
		toBlock   uint64
	)
	for i, h := range handles {
		if h == nil {
			return SegmentRef{}, fmt.Errorf("snapshots: nil calltrace extent handle at index %d for epoch %d", i, epoch)
		}
		meta := h.Meta()
		if meta.Kind != archivejournal.StreamCallTrace {
			return SegmentRef{}, fmt.Errorf("snapshots: expected calltrace extent, got %s (seq=%d)", meta.Kind, meta.Seq)
		}
		if !meta.Sealed {
			return SegmentRef{}, fmt.Errorf("snapshots: calltrace extent seq=%d is not sealed", meta.Seq)
		}
		if meta.EpochID != epoch {
			return SegmentRef{}, fmt.Errorf("snapshots: calltrace extent seq=%d epoch %d != expected %d", meta.Seq, meta.EpochID, epoch)
		}
		if meta.ToBlock < meta.FromBlock {
			return SegmentRef{}, fmt.Errorf("snapshots: calltrace extent seq=%d inverted block range [%d,%d]", meta.Seq, meta.FromBlock, meta.ToBlock)
		}
		if meta.DataEndOff <= archivejournal.ExtentHeaderSize {
			return SegmentRef{}, fmt.Errorf("snapshots: calltrace extent seq=%d has no frames", meta.Seq)
		}
		if i == 0 {
			fromBlock = meta.FromBlock
		} else if meta.FromBlock != toBlock+1 {
			return SegmentRef{}, fmt.Errorf("snapshots: non-contiguous calltrace extent seq=%d starts at block %d (want %d)",
				meta.Seq, meta.FromBlock, toBlock+1)
		}
		toBlock = meta.ToBlock
		if i < len(handles)-1 && meta.EpochComplete {
			return SegmentRef{}, fmt.Errorf("snapshots: non-terminal calltrace extent seq=%d for epoch %d unexpectedly sets EpochComplete", meta.Seq, epoch)
		}
		if i == len(handles)-1 && !meta.EpochComplete {
			return SegmentRef{}, fmt.Errorf("snapshots: terminal calltrace extent seq=%d for epoch %d is not EpochComplete", meta.Seq, epoch)
		}
	}

	blockCount := toBlock - fromBlock + 1
	if blockCount > math.MaxInt {
		return SegmentRef{}, fmt.Errorf("snapshots: calltrace epoch %d block count %d overflows int", epoch, blockCount)
	}
	blockTable := make([]callTraceBlockTxEntry, int(blockCount))

	var (
		precompileMask  uint64
		fromTxNum       uint64
		toTxNum         uint64
		haveFirst       bool
		sourceBlockHash common.Hash
		expectedBlock   = fromBlock
		blkIdx          uint64
		frameBuf        []byte

		byAddr    map[common.AccountID][]callTracePosting
		estMem    int
		spilled   bool
		collector *etl.Collector
	)
	if inMemLimitBytes > 0 {
		byAddr = make(map[common.AccountID][]callTracePosting)
	}
	defer func() {
		if collector != nil {
			_ = collector.Close()
		}
	}()

	ensureCollector := func() error {
		if collector != nil {
			return nil
		}
		var err error
		collector, err = etl.NewCollector(etl.Options{
			TempDir:     filepath.Join(dir, "etl"),
			BufferLimit: callTraceSegETLBufferLimit,
		})
		return err
	}

	spillToETL := func() error {
		if spilled {
			return nil
		}
		if err := ensureCollector(); err != nil {
			return err
		}
		var spilledAddrs uint64
		for addr, list := range byAddr {
			if spilledAddrs&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			spilledAddrs++
			a := addr
			for _, p := range list {
				rel := p.relTxNum
				role := p.role
				if err := collector.PutEncoded(callTraceSegETLKeyBytes, 0, func(k, _ []byte) {
					copy(k[0:common.AccountIDLength], a[:])
					binary.BigEndian.PutUint64(k[common.AccountIDLength:common.AccountIDLength+8], rel)
					k[common.AccountIDLength+8] = byte(role)
				}); err != nil {
					return err
				}
			}
		}
		byAddr = nil
		estMem = 0
		spilled = true
		return nil
	}

	addPosting := func(addr common.AccountID, rel uint64, role rawdb.CallTraceRole) error {
		if spilled || inMemLimitBytes == 0 {
			if !spilled {
				if err := ensureCollector(); err != nil {
					return err
				}
				spilled = true
			}
			a := addr
			return collector.PutEncoded(callTraceSegETLKeyBytes, 0, func(k, _ []byte) {
				copy(k[0:common.AccountIDLength], a[:])
				binary.BigEndian.PutUint64(k[common.AccountIDLength:common.AccountIDLength+8], rel)
				k[common.AccountIDLength+8] = byte(role)
			})
		}

		list, exists := byAddr[addr]
		if n := len(list); n > 0 {
			if rel < list[n-1].relTxNum {
				return fmt.Errorf("snapshots: calltrace postings regressed for addr %x (%d < %d)", addr, rel, list[n-1].relTxNum)
			}
			if list[n-1].relTxNum == rel {
				list[n-1].role |= role
				return nil
			}
		}
		if !exists {
			estMem += callTraceMapEntryOverheadByte
		}
		oldCap := cap(list)
		list = append(list, callTracePosting{relTxNum: rel, role: role})
		byAddr[addr] = list
		if newCap := cap(list); newCap > oldCap {
			estMem += (newCap - oldCap) * callTracePostingMemBytes
		}
		if estMem > inMemLimitBytes {
			return spillToETL()
		}
		return nil
	}

	// Single sequential scan over each extent's frame region [ExtentHeaderSize, DataEndOff).
	var (
		hdrRaw    [archivejournal.CallTraceFrameHeaderSize]byte
		ctScratch rawdb.CallTraceDecodeScratch
	)
	defer ctScratch.Reset()
	for _, h := range handles {
		meta := h.Meta()
		sr := h.NewDataSectionReader()
		br := bufio.NewReaderSize(sr, 1<<20)
		off := uint64(archivejournal.ExtentHeaderSize)
		for off < meta.DataEndOff {
			if blkIdx&255 == 0 {
				if err := ctx.Err(); err != nil {
					return SegmentRef{}, err
				}
			}
			if meta.DataEndOff-off < archivejournal.CallTraceFrameHeaderSize {
				return SegmentRef{}, fmt.Errorf("snapshots: truncated calltrace frame header in extent seq=%d at off=%d", meta.Seq, off)
			}
			if _, err := io.ReadFull(br, hdrRaw[:]); err != nil {
				return SegmentRef{}, fmt.Errorf("snapshots: read calltrace frame header in extent seq=%d: %w", meta.Seq, err)
			}
			hdr, err := archivejournal.DecodeCallTraceFrameHeader(hdrRaw[:])
			if err != nil {
				return SegmentRef{}, fmt.Errorf("snapshots: decode calltrace frame header in extent seq=%d: %w", meta.Seq, err)
			}
			frameLen := archivejournal.CallTraceFrameHeaderSize + int(hdr.PayloadLen)
			if uint64(frameLen) > meta.DataEndOff-off {
				return SegmentRef{}, fmt.Errorf("snapshots: calltrace frame block %d exceeds extent DataEndOff", hdr.BlockNum)
			}
			if cap(frameBuf) < frameLen {
				frameBuf = make([]byte, frameLen)
			} else {
				frameBuf = frameBuf[:frameLen]
			}
			copy(frameBuf[:archivejournal.CallTraceFrameHeaderSize], hdrRaw[:])
			if hdr.PayloadLen > 0 {
				if _, err := io.ReadFull(br, frameBuf[archivejournal.CallTraceFrameHeaderSize:]); err != nil {
					return SegmentRef{}, fmt.Errorf("snapshots: read calltrace frame payload block %d: %w", hdr.BlockNum, err)
				}
			}
			var curBeginTxNum uint64
			if _, err := archivejournal.VisitCallTraceBlockFrame(
				frameBuf,
				true,
				&ctScratch,
				func(decHdr archivejournal.CallTraceFrameHeader) error {
					if decHdr.BlockNum != expectedBlock {
						return fmt.Errorf("snapshots: calltrace block %d out of order (expected %d)", decHdr.BlockNum, expectedBlock)
					}
					if blkIdx >= blockCount {
						return fmt.Errorf("snapshots: calltrace epoch %d frame count exceeds expected %d blocks", epoch, blockCount)
					}
					if !haveFirst {
						fromTxNum = decHdr.BeginTxNum
						toTxNum = decHdr.BeginTxNum
						haveFirst = true
					}
					blockTable[blkIdx] = callTraceBlockTxEntry{
						beginTxNum: decHdr.BeginTxNum,
						txCount:    decHdr.TxCount,
					}
					precompileMask |= decHdr.PrecompilePresenceMask
					endTx := decHdr.BeginTxNum
					if decHdr.TxCount > 0 {
						endTx = decHdr.BeginTxNum + uint64(decHdr.TxCount) - 1
					}
					if endTx > toTxNum {
						toTxNum = endTx
					}
					if decHdr.BlockNum == toBlock {
						sourceBlockHash = decHdr.BlockHash
					}
					curBeginTxNum = decHdr.BeginTxNum
					return nil
				},
				func(addr common.AccountID, txIndex uint32, role rawdb.CallTraceRole) error {
					absTx := curBeginTxNum + uint64(txIndex)
					if absTx < fromTxNum {
						return fmt.Errorf("snapshots: calltrace txNum %d < segment fromTxNum %d", absTx, fromTxNum)
					}
					rel := absTx - fromTxNum
					if absTx > toTxNum {
						toTxNum = absTx
					}
					return addPosting(addr, rel, role)
				},
			); err != nil {
				if errors.Is(err, archivejournal.ErrCorruptFrame) {
					return SegmentRef{}, fmt.Errorf("snapshots: decode calltrace block frame %d: %w", hdr.BlockNum, err)
				}
				return SegmentRef{}, err
			}

			off += uint64(frameLen)
			expectedBlock++
			blkIdx++
			if cap(frameBuf) > callTraceMaxRetainedFrameBuf {
				frameBuf = nil
			}
		}
	}
	if blkIdx != blockCount {
		return SegmentRef{}, fmt.Errorf("snapshots: calltrace epoch %d decoded %d blocks, want %d", epoch, blkIdx, blockCount)
	}

	if !spilled {
		keys := make([]common.AccountID, 0, len(byAddr))
		for addr := range byAddr {
			keys = append(keys, addr)
		}
		sort.Slice(keys, func(i, j int) bool {
			return bytes.Compare(keys[i][:], keys[j][:]) < 0
		})
		idx := 0
		return buildCallTraceSegmentStreamWithWorkers(
			ctx,
			dir,
			fromBlock,
			toBlock,
			fromTxNum,
			toTxNum,
			precompileMask,
			sourceBlockHash,
			1,
			blockTable,
			nil,
			cpuWorkers,
			func() (common.AccountID, []callTracePosting, bool, error) {
				if idx&255 == 0 {
					if err := ctx.Err(); err != nil {
						return common.AccountID{}, nil, false, err
					}
				}
				if idx >= len(keys) {
					return common.AccountID{}, nil, false, nil
				}
				k := keys[idx]
				idx++
				return k, byAddr[k], true, nil
			},
		)
	}

	// Spilled ETL path: stream sorted (addr, relTxNum, role) into
	// callTraceSegmentBuilder in bounded callTraceBigChunkRows chunks (64 KiB)
	// honoring cpuWorkers and ctx cancellation even on multi-million-posting addresses.
	builder, err := newCallTraceSegmentBuilderWithWorkers(ctx, dir, fromBlock, toBlock, fromTxNum, toTxNum, precompileMask, sourceBlockHash, 1, blockTable, cpuWorkers)
	if err != nil {
		return SegmentRef{}, err
	}
	defer builder.close()

	var (
		hasCur      bool
		curAddr     common.AccountID
		curPostings = make([]callTracePosting, 0, callTraceBigChunkRows+1)
		emittedRows uint64
	)
	if _, err := collector.Iterate(func(k, _ []byte) error {
		if emittedRows&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		emittedRows++
		if len(k) != callTraceSegETLKeyBytes {
			return fmt.Errorf("snapshots: corrupt calltrace ETL record length %d", len(k))
		}
		var addr common.AccountID
		copy(addr[:], k[0:common.AccountIDLength])
		rel := binary.BigEndian.Uint64(k[common.AccountIDLength : common.AccountIDLength+8])
		role := rawdb.CallTraceRole(k[common.AccountIDLength+8])

		if hasCur && addr != curAddr {
			if len(curPostings) > 0 {
				if err := builder.appendKeyPostings(ctx, curPostings); err != nil {
					return err
				}
				curPostings = curPostings[:0]
			}
			if err := builder.endKey(ctx); err != nil {
				return err
			}
			hasCur = false
		}
		if !hasCur {
			if err := builder.beginKey(addr); err != nil {
				return err
			}
			curAddr = addr
			hasCur = true
		}
		if n := len(curPostings); n > 0 && curPostings[n-1].relTxNum == rel {
			curPostings[n-1].role |= role
			return nil
		}
		curPostings = append(curPostings, callTracePosting{relTxNum: rel, role: role})
		// Once we hold callTraceBigChunkRows+1 strictly ascending postings, the
		// leading callTraceBigChunkRows cannot receive any further same-tx role
		// merges and can be flushed immediately while keeping the tail posting.
		if len(curPostings) > callTraceBigChunkRows {
			if err := builder.appendKeyPostings(ctx, curPostings[:callTraceBigChunkRows]); err != nil {
				return err
			}
			curPostings[0] = curPostings[callTraceBigChunkRows]
			curPostings = curPostings[:1]
		}
		return nil
	}); err != nil {
		return SegmentRef{}, err
	}
	if hasCur {
		if len(curPostings) > 0 {
			if err := builder.appendKeyPostings(ctx, curPostings); err != nil {
				return SegmentRef{}, err
			}
		}
		if err := builder.endKey(ctx); err != nil {
			return SegmentRef{}, err
		}
	}
	return builder.finish(ctx)
}
