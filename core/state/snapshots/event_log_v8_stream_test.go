package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
)

type streamTestBlock struct {
	num   uint64
	hash  common.Hash
	infos []*corepb.TransactionInfo
}

func buildStreamV8ParityCorpus(fromBlock, toBlock uint64) ([]streamTestBlock, []EventLog) {
	addrs := make([]common.Address, 16)
	for i := range addrs {
		addrs[i][0] = 0x41
		addrs[i][19] = byte(i + 1)
		addrs[i][20] = byte(0xA0 + i)
	}
	topics := make([]common.Hash, 24)
	for i := range topics {
		binary.BigEndian.PutUint64(topics[i][0:8], 0xDEAD0000+uint64(i))
		binary.BigEndian.PutUint64(topics[i][24:32], uint64(i*17+3))
	}

	var blocks []streamTestBlock
	var flatRows []EventLog
	for blk := fromBlock; blk <= toBlock; blk++ {
		var blockHash common.Hash
		binary.BigEndian.PutUint64(blockHash[:8], blk)
		binary.BigEndian.PutUint64(blockHash[24:32], blk*31+7)

		// Leave every 7th block completely empty (0 txs) and every 11th block
		// with txs that emit 0 logs (or only nil logs) to verify empty-block omission.
		if blk%7 == 0 {
			blocks = append(blocks, streamTestBlock{num: blk, hash: blockHash})
			continue
		}
		if blk%11 == 0 {
			blocks = append(blocks, streamTestBlock{
				num:  blk,
				hash: blockHash,
				infos: []*corepb.TransactionInfo{
					{Id: blockHash[:], Log: []*corepb.TransactionInfo_Log{nil}},
				},
			})
			continue
		}

		// Emit ~12 logs per active block -> >2,600 logs over 301 blocks (>1 row frame
		// of 2,048 rows) and >200 KiB payload (>1 128 KiB Zstd payload frame).
		txCount := 3
		infos := make([]*corepb.TransactionInfo, txCount)
		logIndex := uint64(0)
		for txIdx := 0; txIdx < txCount; txIdx++ {
			var txHash common.Hash
			binary.BigEndian.PutUint64(txHash[:8], blk)
			binary.BigEndian.PutUint64(txHash[8:16], uint64(txIdx))
			txHash[31] = 0xEE

			nLogs := 4
			logs := make([]*corepb.TransactionInfo_Log, 0, nLogs+1)
			if txIdx == 1 && blk%5 == 0 {
				// Interleave a nil log to prove nil-skip & logIndex parity.
				logs = append(logs, nil)
			}
			for l := 0; l < nLogs; l++ {
				addr := addrs[(int(blk)+txIdx*3+l)%len(addrs)]
				numTopics := (int(blk) + txIdx + l) % 6 // 0..5 topics
				rawTopics := make([][]byte, numTopics)
				for pos := 0; pos < numTopics; pos++ {
					tHash := topics[(int(blk)+pos*5+l)%len(topics)]
					rawTopics[pos] = append([]byte(nil), tHash[:]...)
				}
				var data []byte
				switch (int(blk) + l) % 4 {
				case 0:
					data = nil // empty payload
				case 1:
					data = bytes.Repeat([]byte{byte(blk), byte(txIdx), byte(l), 0x42}, 24)
				case 2:
					data = make([]byte, 32)
					binary.BigEndian.PutUint64(data[24:32], blk*100+uint64(l))
				default:
					data = bytes.Repeat([]byte("tron-event-v8-stream-payload-"), 12)
				}
				logMsg := &corepb.TransactionInfo_Log{
					Address: append([]byte(nil), addr[:]...),
					Topics:  rawTopics,
					Data:    data,
				}
				// Inject unknown protobuf field on selected logs to exercise 'P' protobuf payload tag.
				if (blk+uint64(txIdx)+uint64(l))%19 == 0 {
					var unk []byte
					unk = protowire.AppendTag(unk, 77, protowire.VarintType)
					unk = protowire.AppendVarint(unk, blk+uint64(l))
					logMsg.ProtoReflect().SetUnknown(unk)
				}
				logs = append(logs, logMsg)
				flatRows = append(flatRows, EventLog{
					BlockNum:  blk,
					BlockHash: blockHash,
					TxIndex:   uint64(txIdx),
					TxHash:    txHash,
					LogIndex:  logIndex,
					Address:   eventLogAddress(logMsg.GetAddress()),
					Log:       logMsg,
				})
				logIndex++
			}
			infos[txIdx] = &corepb.TransactionInfo{
				Id:  txHash[:],
				Log: logs,
			}
		}
		blocks = append(blocks, streamTestBlock{num: blk, hash: blockHash, infos: infos})
	}
	return blocks, flatRows
}

func assertNoEventLogTempFiles(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.Contains(d.Name(), ".tmp") {
			t.Errorf("leftover temp file in %s: %s", root, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", root, err)
	}
}

func TestEventLogV8Stream_ByteForByteGoldenParity(t *testing.T) {
	t.Run("empty_range", func(t *testing.T) {
		goldenDir := t.TempDir()
		streamDir := t.TempDir()
		const fromBlock, toBlock uint64 = 100, 125

		wantEv, wantIdx, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{}, goldenDir, fromBlock, toBlock, 1)
		if err != nil {
			t.Fatalf("golden build empty: %v", err)
		}

		w, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{
			Dir:       streamDir,
			FromBlock: fromBlock,
			ToBlock:   toBlock,
			Workers:   2,
		})
		if err != nil {
			t.Fatalf("NewEventLogV8StreamWriter: %v", err)
		}
		defer w.Abort()

		for blk := fromBlock; blk <= toBlock; blk++ {
			var bh common.Hash
			binary.BigEndian.PutUint64(bh[:8], blk)
			if err := w.AddBlock(blk, bh, nil); err != nil {
				t.Fatalf("AddBlock(%d): %v", blk, err)
			}
		}
		gotEv, gotIdx, err := w.Finish(context.Background())
		if err != nil {
			t.Fatalf("Finish empty: %v", err)
		}
		assertNoEventLogTempFiles(t, streamDir)

		if gotEv.Path != wantEv.Path || gotEv.Size != wantEv.Size || gotEv.Checksum != wantEv.Checksum {
			t.Fatalf("empty evRef mismatch:\ngot  %+v\nwant %+v", gotEv, wantEv)
		}
		if gotIdx.Path != wantIdx.Path || gotIdx.Size != wantIdx.Size || gotIdx.Checksum != wantIdx.Checksum {
			t.Fatalf("empty idxRef mismatch:\ngot  %+v\nwant %+v", gotIdx, wantIdx)
		}
		wantSegBytes, err := os.ReadFile(filepath.Join(goldenDir, filepath.FromSlash(wantEv.Path)))
		if err != nil {
			t.Fatal(err)
		}
		gotSegBytes, err := os.ReadFile(filepath.Join(streamDir, filepath.FromSlash(gotEv.Path)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotSegBytes, wantSegBytes) {
			t.Fatalf("empty .seg bytes differ: got %d bytes, want %d bytes", len(gotSegBytes), len(wantSegBytes))
		}
		wantIdxBytes, err := os.ReadFile(filepath.Join(goldenDir, filepath.FromSlash(wantIdx.Path)))
		if err != nil {
			t.Fatal(err)
		}
		gotIdxBytes, err := os.ReadFile(filepath.Join(streamDir, filepath.FromSlash(gotIdx.Path)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotIdxBytes, wantIdxBytes) {
			t.Fatalf("empty .idx bytes differ: got %d bytes, want %d bytes", len(gotIdxBytes), len(wantIdxBytes))
		}
	})

	const fromBlock, toBlock uint64 = 1000, 1300
	blocks, flatRows := buildStreamV8ParityCorpus(fromBlock, toBlock)
	if len(flatRows) <= int(eventLogV8RowFrameRows) {
		t.Fatalf("fixture row count = %d, must exceed single row frame %d", len(flatRows), eventLogV8RowFrameRows)
	}

	goldenDir := t.TempDir()
	wantEv, wantIdx, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: flatRows}, goldenDir, fromBlock, toBlock, 1)
	if err != nil {
		t.Fatalf("golden V8 build: %v", err)
	}
	wantSegBytes, err := os.ReadFile(filepath.Join(goldenDir, filepath.FromSlash(wantEv.Path)))
	if err != nil {
		t.Fatal(err)
	}
	wantIdxBytes, err := os.ReadFile(filepath.Join(goldenDir, filepath.FromSlash(wantIdx.Path)))
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name          string
		workers       int
		spoolMemBytes int
	}{
		{name: "in_memory_spool_serial", workers: 1, spoolMemBytes: 64 << 20},
		{name: "disk_spill_256B_serial", workers: 1, spoolMemBytes: 256},
		{name: "disk_spill_512B_parallel_4w", workers: 4, spoolMemBytes: 512},
	}

	srcHash := blocks[len(blocks)-1].hash

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			streamDir := t.TempDir()
			w, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{
				Dir:             streamDir,
				FromBlock:       fromBlock,
				ToBlock:         toBlock,
				Workers:         tc.workers,
				SpoolMemBytes:   tc.spoolMemBytes,
				SourceBlockHash: srcHash,
			})
			if err != nil {
				t.Fatalf("NewEventLogV8StreamWriter: %v", err)
			}
			defer w.Abort()

			for _, blk := range blocks {
				if err := w.AddBlock(blk.num, blk.hash, blk.infos); err != nil {
					t.Fatalf("AddBlock(%d): %v", blk.num, err)
				}
			}
			if tc.spoolMemBytes < 1024 && !w.spool.spilled {
				t.Fatalf("expected row spool to spill to disk with SpoolMemBytes=%d", tc.spoolMemBytes)
			}

			gotEv, gotIdx, err := w.Finish(context.Background())
			if err != nil {
				t.Fatalf("Finish: %v", err)
			}
			assertNoEventLogTempFiles(t, streamDir)

			if gotEv.SourceBlockHash != srcHash.Hex() {
				t.Fatalf("SourceBlockHash = %q, want %q", gotEv.SourceBlockHash, srcHash.Hex())
			}
			if gotEv.Path != wantEv.Path || gotEv.Size != wantEv.Size || gotEv.Checksum != wantEv.Checksum {
				t.Fatalf("evRef mismatch:\ngot  %+v\nwant %+v", gotEv, wantEv)
			}
			if gotIdx.Path != wantIdx.Path || gotIdx.Size != wantIdx.Size || gotIdx.Checksum != wantIdx.Checksum {
				t.Fatalf("idxRef mismatch:\ngot  %+v\nwant %+v", gotIdx, wantIdx)
			}

			gotSegBytes, err := os.ReadFile(filepath.Join(streamDir, filepath.FromSlash(gotEv.Path)))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotSegBytes, wantSegBytes) {
				t.Fatalf("EventLog V8 .seg NOT byte-for-byte identical (got %d bytes, want %d bytes)", len(gotSegBytes), len(wantSegBytes))
			}

			gotIdxBytes, err := os.ReadFile(filepath.Join(streamDir, filepath.FromSlash(gotIdx.Path)))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotIdxBytes, wantIdxBytes) {
				t.Fatalf("EventLog Index V3 .idx NOT byte-for-byte identical (got %d bytes, want %d bytes)", len(gotIdxBytes), len(wantIdxBytes))
			}

			// Verify full segment check, companion index check, and decoded row equality.
			if err := CheckEventLogSegment(streamDir, gotEv); err != nil {
				t.Fatalf("CheckEventLogSegment: %v", err)
			}
			if err := verifyEventLogIndexSegmentAgainstEventLogs(streamDir, gotIdx, []SegmentRef{gotEv}); err != nil {
				t.Fatalf("verifyEventLogIndexSegmentAgainstEventLogs: %v", err)
			}
			seg, err := OpenEventLogSegment(streamDir, gotEv)
			if err != nil {
				t.Fatalf("OpenEventLogSegment: %v", err)
			}
			defer seg.Close()
			if seg.v3 == nil || seg.v3.header.rowCount != uint64(len(flatRows)) || seg.v3.rowFrameCount < 2 || seg.v3.payloadFrames < 2 {
				t.Fatalf("unexpected frame structure: v3=%v rows=%d rowFrames=%d payloadFrames=%d",
					seg.v3 != nil, seg.v3.header.rowCount, seg.v3.rowFrameCount, seg.v3.payloadFrames)
			}
			resolver := newTestEventLogTxHashResolver(flatRows)
			var decoded []EventLog
			if err := seg.IterateLogsWithResolver(context.Background(), fromBlock, toBlock, EventLogFilter{}, resolver, func(row EventLog) (bool, error) {
				decoded = append(decoded, row)
				return true, nil
			}); err != nil {
				t.Fatalf("IterateLogsWithResolver: %v", err)
			}
			assertEventLogsEqual(t, decoded, flatRows)
		})
	}
}

func TestEventLogV8Stream_ErrorAndAbortCleanup(t *testing.T) {
	if _, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{Dir: "", FromBlock: 0, ToBlock: 10}); err == nil {
		t.Fatal("expected error for empty Dir")
	}
	if _, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{Dir: t.TempDir(), FromBlock: 20, ToBlock: 10}); err == nil {
		t.Fatal("expected error for inverted range")
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewEventLogV8StreamWriter(cancelCtx, EventLogV8StreamConfig{Dir: t.TempDir(), FromBlock: 0, ToBlock: 10}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled NewEventLogV8StreamWriter err = %v, want context.Canceled", err)
	}

	// Test input validation errors + spilled Abort cleanup (idempotent).
	dir := t.TempDir()
	w, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{
		Dir:           dir,
		FromBlock:     10,
		ToBlock:       30,
		Workers:       2,
		SpoolMemBytes: 64,
	})
	if err != nil {
		t.Fatalf("NewEventLogV8StreamWriter: %v", err)
	}
	if err := w.AddBlock(9, common.Hash{1}, nil); err == nil {
		t.Fatal("expected out-of-range low block error")
	}
	if err := w.AddBlock(31, common.Hash{1}, nil); err == nil {
		t.Fatal("expected out-of-range high block error")
	}
	validLog := &corepb.TransactionInfo_Log{
		Address: make([]byte, 21),
		Topics:  [][]byte{make([]byte, 32)},
		Data:    bytes.Repeat([]byte{0xab}, 64),
	}
	if err := w.AddBlock(10, common.Hash{}, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{validLog}}}); err == nil {
		t.Fatal("expected zero block hash error when logs present")
	}
	// Reset with fresh writer to verify strict ordering + invalid topic length + spilled Abort cleanup.
	w.Abort()
	w.Abort() // idempotent
	assertNoEventLogTempFiles(t, dir)

	dir2 := t.TempDir()
	w2, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{
		Dir:           dir2,
		FromBlock:     10,
		ToBlock:       30,
		Workers:       2,
		SpoolMemBytes: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	for blk := uint64(10); blk <= 20; blk++ {
		var bh common.Hash
		binary.BigEndian.PutUint64(bh[:8], blk)
		if err := w2.AddBlock(blk, bh, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{validLog, validLog}}}); err != nil {
			t.Fatalf("AddBlock(%d): %v", blk, err)
		}
	}
	if !w2.spool.spilled {
		t.Fatal("expected spool to have spilled before Abort")
	}
	if err := w2.AddBlock(20, common.Hash{1}, nil); err == nil {
		t.Fatal("expected non-increasing block number error")
	}
	badTopicLog := &corepb.TransactionInfo_Log{
		Address: make([]byte, 21),
		Topics:  [][]byte{{0x01, 0x02}},
	}
	if err := w2.AddBlock(21, common.Hash{1}, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{badTopicLog}}}); err == nil {
		t.Fatal("expected invalid topic length error")
	}
	w2.Abort()
	if _, _, err := w2.Finish(context.Background()); err == nil {
		t.Fatal("expected error calling Finish after Abort")
	}
	assertNoEventLogTempFiles(t, dir2)
}

func TestEventLogV8Stream_PreValidationSourceHashAndStickyError(t *testing.T) {
	validLog := &corepb.TransactionInfo_Log{
		Address: make([]byte, 21),
		Topics:  [][]byte{make([]byte, 32)},
		Data:    []byte("payload"),
	}
	badTopicLog := &corepb.TransactionInfo_Log{
		Address: make([]byte, 21),
		Topics:  [][]byte{{0x01, 0x02}},
	}
	var wantToHash, wrongToHash common.Hash
	binary.BigEndian.PutUint64(wantToHash[:8], 12)
	wantToHash[31] = 0xAA
	binary.BigEndian.PutUint64(wrongToHash[:8], 12)
	wrongToHash[31] = 0xBB

	// 1) Pre-mutation validation failures MUST NOT mutate hasLastBlock/lastBlockNum,
	//    and SourceBlockHash mismatch at ToBlock MUST fail closed.
	dir := t.TempDir()
	w, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{
		Dir:             dir,
		FromBlock:       10,
		ToBlock:         12,
		Workers:         1,
		SourceBlockHash: wantToHash,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()

	var hash10 common.Hash
	binary.BigEndian.PutUint64(hash10[:8], 10)
	if err := w.AddBlock(10, common.Hash{}, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{validLog}}}); err == nil {
		t.Fatal("expected zero blockHash error")
	}
	if err := w.AddBlock(10, hash10, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{validLog, badTopicLog}}}); err == nil {
		t.Fatal("expected invalid topic length error")
	}
	if w.hasLastBlock || w.rowCount != 0 {
		t.Fatalf("pre-mutation rejection mutated state: hasLastBlock=%v rowCount=%d", w.hasLastBlock, w.rowCount)
	}
	// Corrected block 10 must now succeed cleanly.
	if err := w.AddBlock(10, hash10, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{validLog}}}); err != nil {
		t.Fatalf("corrected AddBlock(10): %v", err)
	}
	// Mismatched SourceBlockHash at ToBlock=12 must be rejected without advancing lastBlockNum.
	if err := w.AddBlock(12, wrongToHash, nil); err == nil {
		t.Fatal("expected SourceBlockHash mismatch error at ToBlock")
	}
	if w.lastBlockNum != 10 {
		t.Fatalf("SourceBlockHash rejection advanced lastBlockNum to %d, want 10", w.lastBlockNum)
	}
	if err := w.AddBlock(12, wantToHash, nil); err != nil {
		t.Fatalf("matching SourceBlockHash AddBlock(12): %v", err)
	}
	evRef, idxRef, err := w.Finish(context.Background())
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if evRef.SourceBlockHash != wantToHash.Hex() || idxRef.Path == "" {
		t.Fatalf("unexpected refs: ev=%+v idx=%+v", evRef, idxRef)
	}
	assertNoEventLogTempFiles(t, dir)

	// 2) Mid-write spool error MUST latch stickyErr so subsequent AddBlock AND Finish fail closed.
	dirSticky := t.TempDir()
	ws, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{
		Dir:       dirSticky,
		FromBlock: 20,
		ToBlock:   25,
		Workers:   1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Abort()

	// Force spool failure mid-write during AddBlock(20).
	ws.spool.sealed = true
	var hash20, hash21 common.Hash
	binary.BigEndian.PutUint64(hash20[:8], 20)
	binary.BigEndian.PutUint64(hash21[:8], 21)
	firstErr := ws.AddBlock(20, hash20, []*corepb.TransactionInfo{{Log: []*corepb.TransactionInfo_Log{validLog}}})
	if firstErr == nil {
		t.Fatal("expected mid-write spool error")
	}
	if retryErr := ws.AddBlock(21, hash21, nil); !errors.Is(retryErr, firstErr) {
		t.Fatalf("subsequent AddBlock err = %v, want sticky err %v", retryErr, firstErr)
	}
	if _, _, finErr := ws.Finish(context.Background()); !errors.Is(finErr, firstErr) {
		t.Fatalf("Finish after sticky error = %v, want %v", finErr, firstErr)
	}
	assertNoEventLogTempFiles(t, dirSticky)
}

func TestEventLogV8Stream_MultiChunkInitialSpillByteForByteParity(t *testing.T) {
	// P0-02 regression: use SpoolMemBytes = 512 KiB (> 256 KiB chunk size) and
	// enough logs (> 600 KiB serialized provisional descriptors) so the FIRST
	// spill flushes multiple 256 KiB chunks at once. Previously flushChunks()
	// sliced s.buf at raw 256 KiB byte offsets, splitting variable-length rows
	// across chunks and failing decode.
	const (
		fromBlock     uint64 = 10_000
		toBlock       uint64 = 16_999 // 7,000 blocks -> ~65,000 logs (>850 KiB spool rows, >=3 disk chunks before seal)
		spoolMemBytes int    = 512 << 10
	)
	blocks, flatRows := buildStreamV8ParityCorpus(fromBlock, toBlock)
	if len(flatRows) < 60_000 {
		t.Fatalf("expected >= 60,000 rows to exceed 768 KiB spilled spool data, got %d", len(flatRows))
	}

	goldenDir := t.TempDir()
	wantEv, wantIdx, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: flatRows}, goldenDir, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("golden V8 build: %v", err)
	}
	wantSegBytes, err := os.ReadFile(filepath.Join(goldenDir, filepath.FromSlash(wantEv.Path)))
	if err != nil {
		t.Fatal(err)
	}
	wantIdxBytes, err := os.ReadFile(filepath.Join(goldenDir, filepath.FromSlash(wantIdx.Path)))
	if err != nil {
		t.Fatal(err)
	}

	streamDir := t.TempDir()
	srcHash := blocks[len(blocks)-1].hash
	w, err := NewEventLogV8StreamWriter(context.Background(), EventLogV8StreamConfig{
		Dir:             streamDir,
		FromBlock:       fromBlock,
		ToBlock:         toBlock,
		Workers:         2,
		SpoolMemBytes:   spoolMemBytes,
		SourceBlockHash: srcHash,
	})
	if err != nil {
		t.Fatalf("NewEventLogV8StreamWriter: %v", err)
	}
	defer w.Abort()

	maxInMemChunks := 0
	maxInMemBytes := 0
	for _, blk := range blocks {
		if err := w.AddBlock(blk.num, blk.hash, blk.infos); err != nil {
			t.Fatalf("AddBlock(%d): %v", blk.num, err)
		}
		if !w.spool.spilled {
			if n := len(w.spool.chunks); n > maxInMemChunks {
				maxInMemChunks = n
			}
			if w.spool.memBytes > maxInMemBytes {
				maxInMemBytes = w.spool.memBytes
			}
		}
	}
	// With SpoolMemBytes=512 KiB (> 256 KiB chunk size), the in-memory spool must
	// hold >= 1 full 256 KiB chunk plus a second partial chunk (> 256 KiB total)
	// before triggering a multi-chunk initial spill!
	if maxInMemChunks < 1 || maxInMemBytes <= eventLogV8SpoolChunkBytes {
		t.Fatalf("expected multi-chunk in-memory buffer (>256 KiB) before initial 512 KiB spill, got chunks=%d bytes=%d",
			maxInMemChunks, maxInMemBytes)
	}
	if !w.spool.spilled {
		t.Fatalf("expected spool to spill to disk with SpoolMemBytes=%d (%d rows)", spoolMemBytes, len(flatRows))
	}

	// Verify the spilled temp file actually exceeds 600 KiB (>2x chunk size).
	if st, err := w.spool.file.Stat(); err != nil || st.Size() < 600<<10 {
		var sz int64
		if st != nil {
			sz = st.Size()
		}
		t.Fatalf("spilled spool file size = %d (err=%v), want >= %d", sz, err, 600<<10)
	}

	gotEv, gotIdx, err := w.Finish(context.Background())
	if err != nil {
		t.Fatalf("Finish after multi-chunk initial spill: %v", err)
	}
	assertNoEventLogTempFiles(t, streamDir)

	if gotEv.Path != wantEv.Path || gotEv.Size != wantEv.Size || gotEv.Checksum != wantEv.Checksum {
		t.Fatalf("evRef mismatch:\ngot  %+v\nwant %+v", gotEv, wantEv)
	}
	if gotIdx.Path != wantIdx.Path || gotIdx.Size != wantIdx.Size || gotIdx.Checksum != wantIdx.Checksum {
		t.Fatalf("idxRef mismatch:\ngot  %+v\nwant %+v", gotIdx, wantIdx)
	}
	gotSegBytes, err := os.ReadFile(filepath.Join(streamDir, filepath.FromSlash(gotEv.Path)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotSegBytes, wantSegBytes) {
		t.Fatalf(".seg mismatch after multi-chunk initial spill: got %d bytes, want %d bytes", len(gotSegBytes), len(wantSegBytes))
	}
	gotIdxBytes, err := os.ReadFile(filepath.Join(streamDir, filepath.FromSlash(gotIdx.Path)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotIdxBytes, wantIdxBytes) {
		t.Fatalf(".idx mismatch after multi-chunk initial spill: got %d bytes, want %d bytes", len(gotIdxBytes), len(wantIdxBytes))
	}

	// Also exercise oversized single record (> 256 KiB) both before and after spill.
	t.Run("oversized_record_before_and_after_spill", func(t *testing.T) {
		spool := newEventLogV8RowSpool(t.TempDir(), 512<<10)
		defer spool.close()

		// Build a single row with 140,000 topics (> 280 KiB serialized uvarints).
		bigTopics := make([]uint64, 140_000)
		for i := range bigTopics {
			bigTopics[i] = uint64(i + 128) // >=2 bytes per uvarint -> >=280 KiB
		}
		bigRow := provisionalEventLogRow{blockID: 1, txIndex: 2, logIndex: 3, provTopicIDs: bigTopics}
		bigRec := appendProvisionalEventLogRow(nil, bigRow)
		if len(bigRec) <= eventLogV8SpoolChunkBytes {
			t.Fatalf("expected oversized record > %d bytes, got %d", eventLogV8SpoolChunkBytes, len(bigRec))
		}
		smallRow := provisionalEventLogRow{blockID: 2, txIndex: 1, logIndex: 0, provTopicIDs: []uint64{7, 9}}
		smallRec := appendProvisionalEventLogRow(nil, smallRow)

		// Append small, then oversized (in-memory), then oversized again (triggers spill > 512 KiB), then small.
		for _, rec := range [][]byte{smallRec, bigRec, bigRec, smallRec} {
			if err := spool.appendRecord(rec); err != nil {
				t.Fatalf("appendRecord(len=%d): %v", len(rec), err)
			}
		}
		if !spool.spilled {
			t.Fatal("expected oversized records to trigger disk spill")
		}
		if err := spool.seal(); err != nil {
			t.Fatalf("seal: %v", err)
		}
		var gotTopicLens []int
		if err := spool.iterate(context.Background(), func(r provisionalEventLogRow) error {
			gotTopicLens = append(gotTopicLens, len(r.provTopicIDs))
			return nil
		}); err != nil {
			t.Fatalf("iterate oversized spill: %v", err)
		}
		wantLens := []int{2, 140_000, 140_000, 2}
		if len(gotTopicLens) != len(wantLens) {
			t.Fatalf("decoded %d rows, want %d", len(gotTopicLens), len(wantLens))
		}
		for i := range wantLens {
			if gotTopicLens[i] != wantLens[i] {
				t.Fatalf("row[%d] topic len = %d, want %d", i, gotTopicLens[i], wantLens[i])
			}
		}
	})
}

func TestEventLogStreamAuthenticatedEndAndScopedIndexFailure(t *testing.T) {
	blocks, _ := buildStreamV8ParityCorpus(1, 4)
	makeWriter := func(dir string, n int) *EventLogV8StreamWriter {
		w, err := NewEventLogV8StreamWriter(t.Context(), EventLogV8StreamConfig{Dir: dir, FromBlock: 1, ToBlock: 4, SourceBlockHash: blocks[3].hash})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Abort)
		for _, b := range blocks[:n] {
			if err := w.AddBlock(b.num, b.hash, b.infos); err != nil {
				t.Fatal(err)
			}
		}
		return w
	}
	if _, _, err := makeWriter(t.TempDir(), 3).Finish(t.Context()); err == nil {
		t.Fatal("missing terminal block accepted")
	}
	ev, idx, err := makeWriter(t.TempDir(), 4).Finish(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	w := makeWriter(dir, 4)
	if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, idx.Path)), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, idx.Path), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, release := WithPendingOutputScope(t.Context(), dir)
	defer release()
	if _, _, err := w.Finish(ctx); err == nil {
		t.Fatal("index collision accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, ev.Path)); !os.IsNotExist(err) {
		t.Fatalf("failed index left segment: %v", err)
	}
	if got, err := os.Stat(filepath.Join(dir, idx.Path)); err != nil || !got.IsDir() {
		t.Fatal("existing index replaced")
	}
}
