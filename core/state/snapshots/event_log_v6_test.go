package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func buildRealisticEventLogV6FixtureRows(t *testing.T, totalRows int) ([]EventLog, common.Address, common.Hash, common.Hash, common.Hash) {
	t.Helper()
	var usdtAddr common.Address
	usdtAddr[0] = 0x41
	usdtAddr[20] = 0x01

	var transferSig common.Hash
	copy(transferSig[:], []byte("Transfer(address,address,uint256"))

	var approvalSig common.Hash
	copy(approvalSig[:], []byte("Approval(address,address,uint256"))

	var extraPos4Hash common.Hash
	copy(extraPos4Hash[:], []byte("ExtraPosition4TopicHashValue0001"))

	// Create 400 user wallet addresses padded to 32B (12 zero bytes + 20B addr)
	// that appear heavily in BOTH pos=1 (from) and pos=2 (to).
	wallets := make([]common.Hash, 400)
	for i := range wallets {
		wallets[i][12] = 0xaa
		binary.BigEndian.PutUint32(wallets[i][28:32], uint32(i+1))
	}

	rows := make([]EventLog, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		blockNum := uint64(1 + i/20)
		txIdx := uint64((i % 20) / 2)
		logIdx := uint64(i % 2)

		var blockHash, txHash common.Hash
		binary.BigEndian.PutUint64(blockHash[:8], blockNum)
		blockHash[31] = byte(blockNum)
		binary.BigEndian.PutUint64(txHash[:8], blockNum)
		binary.BigEndian.PutUint64(txHash[8:16], txIdx)
		txHash[31] = 0x55

		addr := usdtAddr
		if i%5 == 0 {
			addr = common.Address{}
			addr[0] = 0x41
			binary.BigEndian.PutUint32(addr[17:21], uint32(10+(i%120)))
		}
		if i == totalRows-1 {
			// Singleton address & singleton topic
			addr = common.Address{}
			addr[0] = 0x41
			addr[20] = 0xfe
		}

		var topics [][]byte
		switch {
		case i == 7:
			// Rare 5-topic log exercising posMask bit 4 (extra positions >= 4).
			topics = [][]byte{
				append([]byte(nil), transferSig[:]...),
				append([]byte(nil), wallets[0][:]...),
				append([]byte(nil), wallets[1][:]...),
				append([]byte(nil), approvalSig[:]...),
				append([]byte(nil), extraPos4Hash[:]...),
			}
		case i == totalRows-1:
			var uniq common.Hash
			uniq[0] = 0x99
			uniq[31] = 0x77
			topics = [][]byte{append([]byte(nil), uniq[:]...)}
		default:
			t0 := transferSig
			if i%7 == 0 {
				t0 = approvalSig
			}
			// Heavy cross-position reuse of wallets across pos=1 and pos=2.
			fromWallet := wallets[(i*3)%len(wallets)]
			toWallet := wallets[(i*5+1)%len(wallets)]
			topics = [][]byte{
				append([]byte(nil), t0[:]...),
				append([]byte(nil), fromWallet[:]...),
				append([]byte(nil), toWallet[:]...),
			}
		}

		var data [32]byte
		binary.BigEndian.PutUint64(data[24:32], uint64(1000+i))
		rawAddr := append([]byte(nil), addr[:]...)
		rows = append(rows, EventLog{
			BlockNum:  blockNum,
			TxIndex:   txIdx,
			LogIndex:  logIdx,
			BlockHash: blockHash,
			TxHash:    txHash,
			Address:   addr,
			Log: &corepb.TransactionInfo_Log{
				Address: rawAddr,
				Topics:  topics,
				Data:    data[:],
			},
		})
	}
	return rows, usdtAddr, transferSig, wallets[0], extraPos4Hash
}

func TestEventLogV6RoundTripSavingsBigChunksAndQueries(t *testing.T) {
	dirV5 := t.TempDir()
	dirV6 := t.TempDir()

	const totalRows = 12000
	rows, usdtAddr, transferSig, wallet0, extraPos4Hash := buildRealisticEventLogV6FixtureRows(t, totalRows)
	fromBlock := rows[0].BlockNum
	toBlock := rows[len(rows)-1].BlockNum
	reader := eventLogRowsReader{rows: rows}

	v5Ref, v5IdxRef, err := buildEventLogV5PairFromReaderWorkers(reader, dirV5, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build V5 pair: %v", err)
	}
	v6Ref, v6IdxRef, err := buildEventLogV6PairFromReaderWorkers(reader, dirV6, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build V6 pair: %v", err)
	}

	// Verify magic & version fast probe.
	ver, err := eventLogSegmentVersionFast(dirV6, v6Ref)
	if err != nil || ver != EventLogSegmentV6Version {
		t.Fatalf("eventLogSegmentVersionFast = %d/%v, want %d", ver, err, EventLogSegmentV6Version)
	}

	// Verify V3 Bloom index sidecar against V6 segment.
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dirV6, v6IdxRef, []SegmentRef{v6Ref}); err != nil {
		t.Fatalf("verify V3 index against V6: %v", err)
	}

	// Verify V6 lookup keys enumeration matches V5 byte-for-byte.
	seg5, err := OpenEventLogSegment(dirV5, v5Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg5.Close()
	seg6, err := OpenEventLogSegment(dirV6, v6Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg6.Close()

	v5TopKeys, err := readEventLogV3LookupKeys(seg5.file, seg5.v3.header.topicIndexOffset, seg5.v3.header.topicIndexLength, seg5.size, eventLogTopicLookupKeySize)
	if err != nil {
		t.Fatal(err)
	}
	v6TopKeys, err := readEventLogV3LookupKeys(seg6.file, seg6.v3.header.topicIndexOffset, seg6.v3.header.topicIndexLength, seg6.size, eventLogTopicLookupKeySize)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(v5TopKeys, v6TopKeys) {
		t.Fatalf("V6 topic keys (%d) differ from V5 topic keys (%d)", len(v6TopKeys), len(v5TopKeys))
	}

	// Compare physical sizes: V6 must substantially shrink topicIdx and total size.
	p5, err := InspectEventLogV4Physical(dirV5, v5Ref)
	if err != nil {
		t.Fatal(err)
	}
	p6, err := InspectEventLogV4Physical(dirV6, v6Ref)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Event-Log V5 vs V6 (%d rows): topicIdx %d -> %d B (%.2f%% smaller), addrIdx %d -> %d B (%.2f%% smaller), total %d -> %d B (%.2f%% smaller)",
		totalRows,
		p5.TopicLookupBytes, p6.TopicLookupBytes, 100*float64(p5.TopicLookupBytes-p6.TopicLookupBytes)/float64(p5.TopicLookupBytes),
		p5.AddressLookupBytes, p6.AddressLookupBytes, 100*float64(p5.AddressLookupBytes-p6.AddressLookupBytes)/float64(p5.AddressLookupBytes),
		p5.TotalBytes, p6.TotalBytes, 100*float64(p5.TotalBytes-p6.TotalBytes)/float64(p5.TotalBytes))
	if p6.TopicLookupBytes >= p5.TopicLookupBytes {
		t.Fatalf("expected V6 topicIdx (%d B) < V5 (%d B)", p6.TopicLookupBytes, p5.TopicLookupBytes)
	}
	if p6.AddressLookupBytes >= p5.AddressLookupBytes {
		t.Fatalf("expected V6 addressIdx (%d B) < V5 (%d B)", p6.AddressLookupBytes, p5.AddressLookupBytes)
	}
	if p6.TotalBytes >= p5.TotalBytes {
		t.Fatalf("expected V6 total (%d B) < V5 (%d B)", p6.TotalBytes, p5.TotalBytes)
	}
	if seg6.v3.topicLookupV5.bigChunkCount == 0 || seg6.v3.addressLookupV5.bigChunkCount == 0 {
		t.Fatalf("expected Tier 2 big chunks in both topic (%d) and address (%d) lookups", seg6.v3.topicLookupV5.bigChunkCount, seg6.v3.addressLookupV5.bigChunkCount)
	}
	if seg6.v3.topicLookupV5.packedFrameCount < 2 {
		t.Fatalf("expected multi-frame packed postings in topic lookup, got %d frames", seg6.v3.topicLookupV5.packedFrameCount)
	}

	// Verify V5 and V6 return bit-exact identical results across full scan + filtered queries!
	queries := []struct {
		name   string
		from   uint64
		to     uint64
		filter EventLogFilter
	}{
		{
			name:   "full-scan",
			from:   fromBlock,
			to:     toBlock,
			filter: EventLogFilter{},
		},
		{
			name:   "hot-transfer-narrow-window-big-chunk",
			from:   250,
			to:     265,
			filter: EventLogFilter{Topics: [][]common.Hash{{transferSig}}},
		},
		{
			name:   "hot-usdt-addr-and-transfer",
			from:   100,
			to:     400,
			filter: EventLogFilter{Addresses: []common.Address{usdtAddr}, Topics: [][]common.Hash{{transferSig}}},
		},
		{
			name:   "unified-wallet0-pos1-only",
			from:   fromBlock,
			to:     toBlock,
			filter: EventLogFilter{Topics: [][]common.Hash{nil, {wallet0}}},
		},
		{
			name:   "unified-wallet0-pos2-only",
			from:   fromBlock,
			to:     toBlock,
			filter: EventLogFilter{Topics: [][]common.Hash{nil, nil, {wallet0}}},
		},
		{
			name:   "extra-pos4-topic",
			from:   fromBlock,
			to:     toBlock,
			filter: EventLogFilter{Topics: [][]common.Hash{nil, nil, nil, nil, {extraPos4Hash}}},
		},
		{
			name:   "singleton-last-row",
			from:   fromBlock,
			to:     toBlock,
			filter: EventLogFilter{Addresses: []common.Address{rows[len(rows)-1].Address}},
		},
		{
			name:   "missing-topic-zero-matches",
			from:   fromBlock,
			to:     toBlock,
			filter: EventLogFilter{Topics: [][]common.Hash{{common.Hash{0xde, 0xad}}}},
		},
	}

	collect := func(seg *EventLogSegment, from, to uint64, f EventLogFilter) []EventLog {
		var out []EventLog
		if err := seg.IterateLogs(from, to, f, func(row EventLog) (bool, error) {
			out = append(out, row)
			return true, nil
		}); err != nil {
			t.Fatalf("IterateLogs: %v", err)
		}
		return out
	}

	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			got5 := collect(seg5, q.from, q.to, q.filter)
			got6 := collect(seg6, q.from, q.to, q.filter)
			if len(got5) != len(got6) {
				t.Fatalf("count mismatch: V5=%d V6=%d", len(got5), len(got6))
			}
			for i := range got5 {
				if got5[i].BlockNum != got6[i].BlockNum ||
					got5[i].TxIndex != got6[i].TxIndex ||
					got5[i].LogIndex != got6[i].LogIndex ||
					got5[i].BlockHash != got6[i].BlockHash ||
					got5[i].TxHash != got6[i].TxHash ||
					got5[i].Address != got6[i].Address ||
					!bytes.Equal(got5[i].Log.Address, got6[i].Log.Address) ||
					!bytes.Equal(got5[i].Log.Data, got6[i].Log.Data) ||
					!reflect.DeepEqual(got5[i].Log.Topics, got6[i].Log.Topics) {
					t.Fatalf("row %d mismatch:\nV5=%+v\nV6=%+v", i, got5[i], got6[i])
				}
			}
		})
	}
	_ = v5IdxRef
}

func TestEventLogV6EmptyAndCorruptionFailClosed(t *testing.T) {
	dir := t.TempDir()

	// 1) Empty 0-row V6 segment builds, verifies, opens, and scans cleanly.
	emptyRef, emptyIdxRef, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{}, dir, 10, 20, 1)
	if err != nil {
		t.Fatalf("empty V6 build: %v", err)
	}
	if err := CheckEventLogSegment(dir, emptyRef); err != nil {
		t.Fatalf("empty V6 CheckEventLogSegment: %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, emptyIdxRef, []SegmentRef{emptyRef}); err != nil {
		t.Fatalf("empty V6 index verify: %v", err)
	}

	// 2) Corrupting 1 byte in packedPostingData or bigChunkData must fail CheckEventLogSegment.
	rows, _, _, _, _ := buildRealisticEventLogV6FixtureRows(t, 5000)
	v6Ref, _, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, rows[0].BlockNum, rows[len(rows)-1].BlockNum, 2)
	if err != nil {
		t.Fatal(err)
	}
	seg, err := OpenEventLogSegment(dir, v6Ref)
	if err != nil {
		t.Fatal(err)
	}
	topHdr := seg.v3.topicLookupV5
	topOff := seg.v3.header.topicIndexOffset
	_ = seg.Close()

	origBytes, err := os.ReadFile(filepath.Join(dir, v6Ref.Path))
	if err != nil {
		t.Fatal(err)
	}

	corruptOffsets := []struct {
		name string
		off  uint64
	}{
		{"topic-header", topOff + 20},
		{"packed-posting-data", topHdr.packedPostingDataOffset(topOff) + topHdr.packedPostingDataLen/2},
		{"big-chunk-data", topHdr.bigChunkDataOffset(topOff) + topHdr.bigChunkDataLen/2},
	}
	for _, tc := range corruptOffsets {
		t.Run(tc.name, func(t *testing.T) {
			badDir := t.TempDir()
			bad := append([]byte(nil), origBytes...)
			bad[tc.off] ^= 0x01
			badPath := filepath.Join(badDir, v6Ref.Path)
			if err := os.MkdirAll(filepath.Dir(badPath), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(badPath, bad, 0o600); err != nil {
				t.Fatal(err)
			}
			badRef := v6Ref
			badRef.Size, badRef.Checksum, err = stateDomainChangeBinaryFileMetadata(badPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := CheckEventLogSegment(badDir, badRef); err == nil {
				t.Fatalf("expected CheckEventLogSegment to reject %s corruption", tc.name)
			}
		})
	}
}

func TestEventLogCompactorProducesV6PairFromV4Sources(t *testing.T) {
	dir := t.TempDir()
	rows, _, transferSig, wallet0, _ := buildRealisticEventLogV6FixtureRows(t, 400)
	// Split rows into 2 contiguous V4 segments: [1..10] and [11..20].
	var seg1Rows, seg2Rows []EventLog
	for _, r := range rows {
		if r.BlockNum <= 10 {
			seg1Rows = append(seg1Rows, r)
		} else {
			seg2Rows = append(seg2Rows, r)
		}
	}
	r1, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: seg1Rows}, dir, EventLogSegmentPath(1, 10), 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	i1, err := writeFreshEventLogV4Index(dir, r1, EventLogIndexSegmentPath(1, 10))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: seg2Rows}, dir, EventLogSegmentPath(11, 20), 11, 20)
	if err != nil {
		t.Fatal(err)
	}
	i2, err := writeFreshEventLogV4Index(dir, r2, EventLogIndexSegmentPath(11, 20))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishManifest(dir, NewManifest(1, 20, []SegmentRef{r1, i1, r2, i2})); err != nil {
		t.Fatal(err)
	}

	res, err := CompactEventLogsContext(context.Background(), dir, EventLogCompactionConfig{
		TargetBlocks:       65536,
		MaxSourceSegments:  64,
		MaxSourceMainBytes: 128 << 20,
	})
	if err != nil || !res.Compacted {
		t.Fatalf("CompactEventLogsContext = %+v err=%v", res, err)
	}
	m, err := LoadManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	evRefs := eventLogRefs(m)
	if len(evRefs) != 1 {
		t.Fatalf("expected 1 compacted event-log segment, got %d", len(evRefs))
	}
	ver, err := eventLogSegmentVersionFast(dir, evRefs[0])
	if err != nil || ver != EventLogSegmentV6Version {
		t.Fatalf("compacted event-log version = %d/%v, want V6 (%d)", ver, err, EventLogSegmentV6Version)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	var got []rawdb.EventLog
	covered, err := mgr.IterateCoveredEventLogs(1, 20, EventLogFilter{
		Topics: [][]common.Hash{{transferSig}, {wallet0}},
	}, func(row EventLog) (bool, error) {
		got = append(got, row)
		return true, nil
	})
	if err != nil || !covered || len(got) == 0 {
		t.Fatalf("IterateCoveredEventLogs on compacted V6 = covered=%v rows=%d err=%v", covered, len(got), err)
	}
}
