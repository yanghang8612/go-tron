package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestEventLogComparisonFixture(t *testing.T) {
	const rowCount = 4096
	dir := t.TempDir()
	address := common.BytesToAddress(eventLogTestAddress(0x84))
	rows := make([]EventLog, 0, rowCount)
	for i := 0; i < rowCount; i++ {
		topics := make([][]byte, 4)
		for position := range topics {
			var topic common.Hash
			binary.BigEndian.PutUint64(topic[24:], uint64(position*rowCount+i))
			topics[position] = append([]byte(nil), topic[:]...)
		}
		var txHash common.Hash
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		rows = append(rows, EventLog{BlockNum: 1, TxIndex: uint64(i), LogIndex: uint64(i), TxHash: txHash, BlockHash: common.Hash{2}, Address: address, Log: &corepb.TransactionInfo_Log{
			Address: eventLogV3PayloadAddress(address), Topics: topics, Data: bytes.Repeat([]byte{byte(i)}, 128),
		}})
	}
	started := time.Now()
	mainRef, err := BuildEventLogSegmentFromReader(eventLogRowsReader{rows: rows}, dir, "", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{mainRef}, "")
	if err != nil {
		t.Fatal(err)
	}
	build := time.Since(started)
	seg, err := OpenEventLogSegment(dir, mainRef)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()
	resolver := newTestEventLogTxHashResolver(rows)
	var wanted common.Hash
	binary.BigEndian.PutUint64(wanted[24:], 3073)
	filtered := EventLogFilter{Topics: [][]common.Hash{{wanted}}}
	bench := func(filter EventLogFilter) testing.BenchmarkResult {
		return testing.Benchmark(func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if err := seg.IterateLogsWithResolver(context.Background(), 1, 1, filter, resolver, func(EventLog) (bool, error) { return true, nil }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	full, filteredResult := bench(EventLogFilter{}), bench(filtered)
	t.Logf("FORMAT=V8/V3 main=%d sidecar=%d total=%d build_ns=%d full_ns=%d full_B=%d full_allocs=%d filtered_ns=%d filtered_B=%d filtered_allocs=%d",
		mainRef.Size, indexRef.Size, mainRef.Size+indexRef.Size, build.Nanoseconds(),
		full.NsPerOp(), full.AllocedBytesPerOp(), full.AllocsPerOp(), filteredResult.NsPerOp(), filteredResult.AllocedBytesPerOp(), filteredResult.AllocsPerOp())
}

func BenchmarkCheckEventLogV4Segment(b *testing.B) {
	const rowCount = 4096
	dir := b.TempDir()
	address := common.BytesToAddress(eventLogTestAddress(0x85))
	rows := make([]EventLog, 0, rowCount)
	for i := 0; i < rowCount; i++ {
		topics := make([][]byte, 4)
		for position := range topics {
			var topic common.Hash
			binary.BigEndian.PutUint64(topic[24:], uint64(position*rowCount+i))
			topics[position] = append([]byte(nil), topic[:]...)
		}
		var txHash common.Hash
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		rows = append(rows, EventLog{BlockNum: 1, TxIndex: uint64(i), LogIndex: uint64(i), TxHash: txHash, BlockHash: common.Hash{2}, Address: address, Log: &corepb.TransactionInfo_Log{
			Address: eventLogV3PayloadAddress(address), Topics: topics, Data: bytes.Repeat([]byte{byte(i)}, 128),
		}})
	}
	ref, err := BuildEventLogSegmentFromReader(eventLogRowsReader{rows: rows}, dir, "", 1, 1)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(ref.Size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := CheckEventLogSegment(dir, ref); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCheckEventLogV8LargeFrames(b *testing.B) {
	// 36 frames (36 * 2048 = 73,728 rows > eventLogV3RowCacheSlots=32) exercises
	// the B1 sequential frame verifier without falling back to the 32-slot cache.
	const rowCount = 36 * eventLogV8RowFrameRows
	dir := b.TempDir()
	address := common.BytesToAddress(eventLogTestAddress(0x86))
	payloadAddr := eventLogV3PayloadAddress(address)
	dataTemplate := bytes.Repeat([]byte{0x42}, 32)
	rows := make([]EventLog, 0, rowCount)
	for i := 0; i < rowCount; i++ {
		var topic, txHash common.Hash
		binary.BigEndian.PutUint64(topic[24:], uint64(i%256))
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		blockNum := uint64(i/8 + 1)
		rows = append(rows, EventLog{
			BlockNum:  blockNum,
			TxIndex:   uint64(i % 8),
			LogIndex:  uint64(i % 8),
			TxHash:    txHash,
			BlockHash: common.Hash{3},
			Address:   address,
			Log: &corepb.TransactionInfo_Log{
				Address: payloadAddr,
				Topics:  [][]byte{topic[:]},
				Data:    dataTemplate,
			},
		})
	}
	ref, err := BuildEventLogSegmentFromReader(eventLogRowsReader{rows: rows}, dir, "", 1, rows[len(rows)-1].BlockNum)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(ref.Size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := CheckEventLogSegment(dir, ref); err != nil {
			b.Fatal(err)
		}
	}
}
