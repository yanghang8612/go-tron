package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestEventLogV5ConcurrentScanMultiSlotCacheAndSingleflight(t *testing.T) {
	dir := t.TempDir()
	// Create enough rows to span multiple V5 row frames (>512 rows/frame),
	// multiple 32 KiB payload frames, and >20 topic dictionary blocks (>16)
	// so parallel topic prefetch + multi-slot frame caches are exercised.
	const numRows = 3000
	rows := make([]EventLog, 0, numRows)
	payloadData := bytes.Repeat([]byte{0xab, 0xcd}, 48) // 96 bytes/log -> >230 KiB payload (>7 frames)
	for i := uint64(0); i < numRows; i++ {
		blockNum := 100 + i/12
		var txHash, blockHash, topic0, topic1 common.Hash
		binary.BigEndian.PutUint64(blockHash[24:], blockNum)
		binary.BigEndian.PutUint64(txHash[24:], i/2+1)
		binary.BigEndian.PutUint64(topic0[24:], (i%5)+1)
		binary.BigEndian.PutUint64(topic1[24:], i+1000)
		addr := common.BytesToAddress(eventLogTestAddress(byte(0x20 + (i % 16))))
		rows = append(rows, EventLog{
			BlockNum:  blockNum,
			TxIndex:   i / 2,
			LogIndex:  i,
			TxHash:    txHash,
			BlockHash: blockHash,
			Address:   addr,
			Log: &corepb.TransactionInfo_Log{
				Address: eventLogV3PayloadAddress(addr),
				Topics:  [][]byte{topic0[:], topic1[:]},
				Data:    append([]byte(nil), payloadData...),
			},
		})
	}

	ref, err := BuildEventLogSegmentFromReader(eventLogRowsReader{rows: rows}, dir, "log/concurrent-v8.seg", 100, 100+(numRows-1)/12)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromReader: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	defer seg.Close()

	resolver := newTestEventLogTxHashResolver(rows)
	// Reference serial full scan.
	var wantAll []EventLog
	if err := seg.IterateLogsWithResolver(context.Background(), 100, 100+(numRows-1)/12, EventLogFilter{}, resolver, func(ev EventLog) (bool, error) {
		wantAll = append(wantAll, ev)
		return true, nil
	}); err != nil {
		t.Fatalf("serial scan: %v", err)
	}
	if len(wantAll) != numRows {
		t.Fatalf("serial scan count = %d, want %d", len(wantAll), numRows)
	}

	// Run 16 concurrent readers scanning overlapping and disjoint block ranges
	// through the SAME shared EventLogSegment instance.
	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			from := uint64(100 + (w%4)*40)
			to := from + 79
			var got []EventLog
			err := seg.IterateLogsWithResolver(context.Background(), from, to, EventLogFilter{}, resolver, func(ev EventLog) (bool, error) {
				got = append(got, ev)
				return true, nil
			})
			if err != nil {
				errs <- fmt.Errorf("worker %d iterate [%d,%d]: %w", w, from, to, err)
				return
			}
			// Compare exact count and every row against wantAll.
			var expected []EventLog
			for _, ev := range wantAll {
				if ev.BlockNum >= from && ev.BlockNum <= to {
					expected = append(expected, ev)
				}
			}
			if len(got) != len(expected) {
				errs <- fmt.Errorf("worker %d count=%d, want %d", w, len(got), len(expected))
				return
			}
			for i := range expected {
				if got[i].BlockNum != expected[i].BlockNum ||
					got[i].TxIndex != expected[i].TxIndex ||
					got[i].LogIndex != expected[i].LogIndex ||
					got[i].TxHash != expected[i].TxHash ||
					got[i].BlockHash != expected[i].BlockHash ||
					got[i].Address != expected[i].Address ||
					!bytes.Equal(got[i].Log.GetData(), expected[i].Log.GetData()) ||
					len(got[i].Log.GetTopics()) != len(expected[i].Log.GetTopics()) {
					errs <- fmt.Errorf("worker %d row %d mismatch", w, i)
					return
				}
				for j := range expected[i].Log.GetTopics() {
					if !bytes.Equal(got[i].Log.GetTopics()[j], expected[i].Log.GetTopics()[j]) {
						errs <- fmt.Errorf("worker %d row %d topic %d mismatch", w, i, j)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	// Verify multi-slot row and payload caches actually retain >1 frame.
	seg.cacheMu.Lock()
	rowCached := len(seg.v3.cacheRowSlots)
	payloadCached := len(seg.v3.cachePayloadSlots)
	seg.cacheMu.Unlock()
	if rowCached < 2 {
		t.Fatalf("expected multi-slot row cache to hold >=2 frames, got %d", rowCached)
	}
	if payloadCached < 2 {
		t.Fatalf("expected multi-slot payload cache to hold >=2 frames, got %d", payloadCached)
	}
}
