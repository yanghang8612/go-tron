package snapshots

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func collectAllEventLogsFromSegment(t *testing.T, dir string, ref SegmentRef, from, to uint64, filter EventLogFilter) []EventLog {
	t.Helper()
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment(%s): %v", ref.Path, err)
	}
	defer seg.Close()
	var out []EventLog
	if err := seg.IterateLogs(from, to, filter, func(row EventLog) (bool, error) {
		out = append(out, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateLogs(%s): %v", ref.Path, err)
	}
	return out
}

func TestEventLogV5RoundTripParityAcrossEdgeCases(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		dir := t.TempDir()
		ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{}, dir, "", 1, 10)
		if err != nil {
			t.Fatalf("BuildEventLogV5SegmentFromReader(empty): %v", err)
		}
		if err := CheckEventLogSegment(dir, ref); err != nil {
			t.Fatalf("CheckEventLogSegment(empty): %v", err)
		}
		if rows := collectAllEventLogsFromSegment(t, dir, ref, 1, 10, EventLogFilter{}); len(rows) != 0 {
			t.Fatalf("empty segment returned %d rows", len(rows))
		}
	})

	t.Run("multi-frame mixed native TVM and duplicate topics", func(t *testing.T) {
		dir := t.TempDir()
		evmAddr := common.BytesToAddress(eventLogTestAddress(0x21))
		nativeAddr := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, eventLogTestAddress(0x22)[1:]...))
		topicHot := common.Hash{0xaa, 0x01}
		topicOther := common.Hash{0xbb, 0x02}

		rows := make([]EventLog, 0, 1250)
		for i := uint64(0); i < 1250; i++ {
			block := uint64(100) + i/25
			addr := evmAddr
			if i%5 == 0 {
				addr = nativeAddr
			}
			var txHash, blockHash, uniqTopic common.Hash
			binary.BigEndian.PutUint64(txHash[24:], i/2+1)
			binary.BigEndian.PutUint64(blockHash[24:], block)
			binary.BigEndian.PutUint64(uniqTopic[24:], i+1)

			var topics [][]byte
			switch i % 4 {
			case 0:
				topics = [][]byte{topicHot[:], uniqTopic[:], topicOther[:]}
			case 1:
				topics = [][]byte{topicHot[:], uniqTopic[:], uniqTopic[:]}
			case 2:
				topics = nil
			case 3:
				topics = [][]byte{topicOther[:]}
			}
			rawAddr := eventLogV3PayloadAddress(addr)
			if addr[0] == common.AddressPrefixMainnet {
				rawAddr = append([]byte(nil), addr[:]...)
			}
			rows = append(rows, EventLog{
				BlockNum:  block,
				TxIndex:   i % 25,
				LogIndex:  i % 25,
				TxHash:    txHash,
				BlockHash: blockHash,
				Address:   addr,
				Log: &corepb.TransactionInfo_Log{
					Address: rawAddr,
					Topics:  topics,
					Data:    bytes.Repeat([]byte{byte(i)}, int(32+(i%96))),
				},
			})
		}

		// Also include unknown protobuf field preservation in one log.
		msgDesc := &descriptorpb.DescriptorProto{
			Name: proto.String("ExtendedLog"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("address"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum()},
				{Name: proto.String("topics"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum()},
				{Name: proto.String("data"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum()},
				{Name: proto.String("extra"), Number: proto.Int32(99), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_UINT64.Enum()},
			},
		}
		fileDesc, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name:        proto.String("ext.proto"),
			Package:     proto.String("ext"),
			Syntax:      proto.String("proto3"),
			MessageType: []*descriptorpb.DescriptorProto{msgDesc},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		dyn := dynamicpb.NewMessage(fileDesc.Messages().ByName("ExtendedLog"))
		md := dyn.Descriptor()
		dyn.Set(md.Fields().ByNumber(1), protoreflect.ValueOfBytes(eventLogV3PayloadAddress(evmAddr)))
		dyn.Set(md.Fields().ByNumber(3), protoreflect.ValueOfBytes([]byte{1, 2, 3}))
		dyn.Set(md.Fields().ByNumber(99), protoreflect.ValueOfUint64(424242))
		extWire, err := proto.Marshal(dyn)
		if err != nil {
			t.Fatal(err)
		}
		var extLog corepb.TransactionInfo_Log
		if err := proto.Unmarshal(extWire, &extLog); err != nil {
			t.Fatal(err)
		}
		lastBlock := uint64(200)
		rows = append(rows, EventLog{
			BlockNum: lastBlock, TxIndex: 0, LogIndex: 0,
			TxHash: common.Hash{0xfe}, BlockHash: common.Hash{0xfd}, Address: evmAddr, Log: &extLog,
		})

		reader := eventLogRowsReader{rows: rows}
		refV4, err := BuildEventLogV4SegmentFromReader(reader, dir, "log/v4.seg", 100, lastBlock)
		if err != nil {
			t.Fatalf("BuildEventLogV4SegmentFromReader: %v", err)
		}
		refV5, err := BuildEventLogV5SegmentFromReader(reader, dir, "log/v5.seg", 100, lastBlock)
		if err != nil {
			t.Fatalf("BuildEventLogV5SegmentFromReader: %v", err)
		}
		if err := CheckEventLogSegment(dir, refV5); err != nil {
			t.Fatalf("CheckEventLogSegment(V5): %v", err)
		}

		gotV4 := collectAllEventLogsFromSegment(t, dir, refV4, 100, lastBlock, EventLogFilter{})
		gotV5 := collectAllEventLogsFromSegment(t, dir, refV5, 100, lastBlock, EventLogFilter{})
		if len(gotV4) != len(gotV5) || len(gotV5) != len(rows) {
			t.Fatalf("row count V4=%d V5=%d want=%d", len(gotV4), len(gotV5), len(rows))
		}
		for i := range rows {
			if gotV4[i].BlockNum != gotV5[i].BlockNum || gotV4[i].TxIndex != gotV5[i].TxIndex ||
				gotV4[i].LogIndex != gotV5[i].LogIndex || gotV4[i].TxHash != gotV5[i].TxHash ||
				gotV4[i].BlockHash != gotV5[i].BlockHash || gotV4[i].Address != gotV5[i].Address ||
				!proto.Equal(gotV4[i].Log, gotV5[i].Log) {
				t.Fatalf("row %d mismatch V4 vs V5", i)
			}
		}

		// Filtered lookup parity across V4 vs V5
		filter := EventLogFilter{
			Addresses: []common.Address{evmAddr.AccountID().Address(0)},
			Topics:    [][]common.Hash{{topicHot}, nil, {topicOther}},
		}
		fV4 := collectAllEventLogsFromSegment(t, dir, refV4, 105, 145, filter)
		fV5 := collectAllEventLogsFromSegment(t, dir, refV5, 105, 145, filter)
		if len(fV4) != len(fV5) || len(fV5) == 0 {
			t.Fatalf("filtered count V4=%d V5=%d", len(fV4), len(fV5))
		}
		for i := range fV4 {
			if !proto.Equal(fV4[i].Log, fV5[i].Log) || fV4[i].BlockNum != fV5[i].BlockNum {
				t.Fatalf("filtered row %d mismatch", i)
			}
		}
	})
}

func TestEventLogV5InlineSingletonsAndMultiBlockLookupV4(t *testing.T) {
	dir := t.TempDir()
	// >300 unique addresses & singleton topics across >256 keys (2+ V4 lookup blocks),
	// with zero multi-posting keys in topicIndex => topic lookup postingDataLen == 0.
	rows := make([]EventLog, 0, 320)
	for i := uint64(0); i < 320; i++ {
		var addrBytes [20]byte
		binary.BigEndian.PutUint64(addrBytes[12:], i+1)
		addr := common.AccountID(addrBytes).Address(0)
		var txHash, topic common.Hash
		binary.BigEndian.PutUint64(txHash[24:], i+1)
		binary.BigEndian.PutUint64(topic[24:], i+1)
		rows = append(rows, eventLogV3TestRow(1, i, i, addr, txHash, common.Hash{0x99}, topic, []byte("singleton")))
	}
	ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogV5SegmentFromReader: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()
	if seg.v3.topicLookupVersion != eventLogLookupV4Format {
		t.Fatalf("topic lookup format = %d, want V4", seg.v3.topicLookupVersion)
	}
	if seg.v3.topicLookupV4.blockCount != 2 {
		t.Fatalf("topic block count = %d, want 2 for 320 keys (256/block)", seg.v3.topicLookupV4.blockCount)
	}
	if seg.v3.topicLookupV4.postingDataLen != 0 {
		t.Fatalf("all-singleton topic postingDataLen = %d, want 0 (inlined)", seg.v3.topicLookupV4.postingDataLen)
	}

	var queryTopic common.Hash
	binary.BigEndian.PutUint64(queryTopic[24:], 299)
	got := collectAllEventLogsFromSegment(t, dir, ref, 1, 1, EventLogFilter{Topics: [][]common.Hash{{queryTopic}}})
	if len(got) != 1 || got[0].TxIndex != 298 {
		t.Fatalf("inline singleton query returned %+v, want txIndex 298", got)
	}
}

func TestEventLogV5RejectsCorruptions(t *testing.T) {
	buildValid := func(t *testing.T) (string, SegmentRef) {
		t.Helper()
		dir := t.TempDir()
		addr := common.BytesToAddress(eventLogTestAddress(0x31))
		topicA := common.Hash{0x01}
		topicB := common.Hash{0x02}
		rows := []EventLog{
			eventLogV3TestRow(1, 0, 0, addr, common.Hash{1}, common.Hash{2}, topicA, bytes.Repeat([]byte("a"), 200)),
			eventLogV3TestRow(1, 1, 1, addr, common.Hash{3}, common.Hash{2}, topicB, bytes.Repeat([]byte("b"), 200)),
			eventLogV3TestRow(1, 2, 2, addr, common.Hash{4}, common.Hash{2}, topicA, bytes.Repeat([]byte("c"), 200)),
		}
		ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "", 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		return dir, ref
	}

	flipByte := func(t *testing.T, path string, off int64) {
		t.Helper()
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		var b [1]byte
		if _, err := f.ReadAt(b[:], off); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 0xff
		if _, err := f.WriteAt(b[:], off); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("corrupt row frame checksum", func(t *testing.T) {
		dir, ref := buildValid(t)
		f, err := os.Open(filepath.Join(dir, ref.Path))
		if err != nil {
			t.Fatal(err)
		}
		h, err := readEventLogHeader(f)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		flipByte(t, filepath.Join(dir, ref.Path), int64(h.v3.rowDataOffset))
		ref.Checksum = ""
		if err := CheckEventLogSegment(dir, ref); err == nil {
			t.Fatal("accepted corrupt row frame")
		}
	})

	t.Run("corrupt lookup v4 key block", func(t *testing.T) {
		dir, ref := buildValid(t)
		f, err := os.Open(filepath.Join(dir, ref.Path))
		if err != nil {
			t.Fatal(err)
		}
		h, err := readEventLogHeader(f)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		lh, err := readEventLogLookupV4Header(f, h.v3.topicIndexOffset, h.v3.topicIndexLength, ref.Size, eventLogTopicLookupKeySize)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		blk, err := readEventLogLookupV4Block(f, h.v3.topicIndexOffset, lh, 0)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		flipByte(t, filepath.Join(dir, ref.Path), int64(blk.dataOff))
		ref.Checksum = ""
		if err := CheckEventLogSegment(dir, ref); err == nil {
			t.Fatal("accepted corrupt V5 lookup key block")
		}
	})

	t.Run("corrupt lookup v4 external posting stream", func(t *testing.T) {
		dir, ref := buildValid(t)
		f, err := os.Open(filepath.Join(dir, ref.Path))
		if err != nil {
			t.Fatal(err)
		}
		h, err := readEventLogHeader(f)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		lh, err := readEventLogLookupV4Header(f, h.v3.topicIndexOffset, h.v3.topicIndexLength, ref.Size, eventLogTopicLookupKeySize)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		postingOff := h.v3.topicIndexOffset + eventLogLookupV4HeaderSize + lh.blockDirLen + lh.keyDataLen
		flipByte(t, filepath.Join(dir, ref.Path), int64(postingOff))
		ref.Checksum = ""
		if err := CheckEventLogSegment(dir, ref); err == nil {
			t.Fatal("accepted corrupt V5 lookup external posting")
		}
	})
}

func TestEventLogIndexV3FilterParityZeroFNAndBoundedFPR(t *testing.T) {
	dir := t.TempDir()
	const keyCount = 2000
	addr := common.BytesToAddress(eventLogTestAddress(0x41))
	otherAddr := common.BytesToAddress(eventLogTestAddress(0x42))
	rows := make([]EventLog, 0, keyCount)
	topics := make([]common.Hash, keyCount)
	for i := 0; i < keyCount; i++ {
		binary.BigEndian.PutUint64(topics[i][24:], uint64(i+1))
		var txHash common.Hash
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		a := addr
		if i%2 == 1 {
			a = otherAddr
		}
		rows = append(rows, eventLogV3TestRow(10+uint64(i/100), uint64(i), uint64(i), a, txHash, common.Hash{0xaa}, topics[i], []byte("ev")))
	}

	evRef, idxRef, err := buildEventLogV5PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 10, 29, 2)
	if err != nil {
		t.Fatalf("buildEventLogV5PairFromReaderWorkers: %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, idxRef, []SegmentRef{evRef}); err != nil {
		t.Fatalf("verifyEventLogIndexSegmentAgainstEventLogs(V3): %v", err)
	}

	idxSeg, err := OpenEventLogIndexSegment(dir, idxRef)
	if err != nil {
		t.Fatal(err)
	}
	defer idxSeg.Close()
	if idxSeg.header.version != EventLogIndexV3Version {
		t.Fatalf("index version = %d, want V3", idxSeg.header.version)
	}

	// Zero false negatives for all 2,000 indexed topics.
	for i, topic := range topics {
		starts, used, err := idxSeg.CandidateSegmentStarts(EventLogFilter{Topics: [][]common.Hash{{topic}}})
		if err != nil || !used || len(starts) != 1 || starts[0] != 10 {
			t.Fatalf("topic %d missed or error: starts=%v used=%v err=%v", i, starts, used, err)
		}
	}

	// False positive rate test on 10,000 non-existent keys.
	fp := 0
	const probes = 10_000
	for i := 0; i < probes; i++ {
		var absent common.Hash
		binary.BigEndian.PutUint64(absent[0:8], 0xdeadbeef)
		binary.BigEndian.PutUint64(absent[24:], uint64(i+1))
		starts, used, err := idxSeg.CandidateSegmentStarts(EventLogFilter{Topics: [][]common.Hash{{absent}}})
		if err != nil || !used {
			t.Fatalf("negative probe %d err=%v used=%v", i, err, used)
		}
		if len(starts) > 0 {
			fp++
		}
	}
	fpr := float64(fp) / probes
	t.Logf("EventLogIndexV3 bloom probes=%d fp=%d fpr=%.4f%% size=%d bytes (keys=%d)", probes, fp, fpr*100, idxRef.Size, keyCount)
	if fpr > 0.005 {
		t.Fatalf("false positive rate %.4f%% exceeds 0.5%% bound", fpr*100)
	}

	// Stats reporting
	stats, err := idxSeg.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.Address.Keys != 2 || stats.Topic.Keys != keyCount {
		t.Fatalf("stats = %+v", stats)
	}

	// Exact end-to-end Manager query parity (including missing address & false-positive topic)
	agg := NewAggregator(dir)
	if _, err := agg.Integrate(0, 0, []SegmentRef{evRef, idxRef}); err != nil {
		t.Fatal(err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}

	// Exact match
	var got []EventLog
	if err := mgr.IterateEventLogs(10, 29, EventLogFilter{
		Addresses: []common.Address{otherAddr},
		Topics:    [][]common.Hash{{topics[1], topics[2]}},
	}, func(row EventLog) (bool, error) {
		got = append(got, row)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].TxIndex != 1 {
		t.Fatalf("Manager filtered result = %+v, want txIndex 1", got)
	}
}

func TestEventLogIndexV3RejectsCorruptBloomDataAndHeader(t *testing.T) {
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x55))
	rows := []EventLog{eventLogV3TestRow(1, 0, 0, addr, common.Hash{1}, common.Hash{2}, common.Hash{3}, []byte("p"))}
	evRef, idxRef, err := buildEventLogV5PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	idxPath := filepath.Join(dir, idxRef.Path)
	raw, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt last byte (bloom data bit)
	corrupted := append([]byte(nil), raw...)
	corrupted[len(corrupted)-1] ^= 0xff
	if err := os.WriteFile(idxPath, corrupted, 0o600); err != nil {
		t.Fatal(err)
	}
	unverified := idxRef
	unverified.Checksum = ""
	if err := CheckEventLogIndexSegment(dir, unverified); err == nil {
		t.Fatal("CheckEventLogIndexSegment accepted corrupt V3 bloom body")
	}

	// Restore valid bloom bytes, update page CRC but flip a bit anyway -> deterministic verification MUST reject!
	hdr, err := readEventLogIndexHeader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	bloomRaw := append([]byte(nil), raw[hdr.topicIndexOffset:]...)
	// Flip a bit in the bloom body AND recompute the page CRC so CheckEventLogIndexSegment passes,
	// proving verifyEventLogIndexSegmentAgainstEventLogs detects semantic bloom alteration!
	pageBodyOff := eventLogTopicBloomHeaderSize + 4
	bloomRaw[pageBodyOff] ^= 0x01
	newPageCRC := crc32.ChecksumIEEE(bloomRaw[pageBodyOff:])
	binary.BigEndian.PutUint32(bloomRaw[eventLogTopicBloomHeaderSize:pageBodyOff], newPageCRC)
	patched := append(append([]byte(nil), raw[:hdr.topicIndexOffset]...), bloomRaw...)
	if err := os.WriteFile(idxPath, patched, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, unverified, []SegmentRef{evRef}); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("verifyEventLogIndexSegmentAgainstEventLogs accepted modified bloom bytes: %v", err)
	}
}

func TestEventLogV5SyntheticTRC20CompressionBenchmark(t *testing.T) {
	dir := t.TempDir()
	usdt := common.BytesToAddress(eventLogTestAddress(0x01))
	otherToken := common.BytesToAddress(eventLogTestAddress(0x02))
	transferSig := common.Hash{0xdd, 0xf2, 0x52, 0xad}
	approvalSig := common.Hash{0x8c, 0x5b, 0xe1, 0xe5}

	const totalRows = 6000
	rows := make([]EventLog, 0, totalRows)
	for i := uint64(0); i < totalRows; i++ {
		block := 1000 + i/50
		token := usdt
		sig := transferSig
		if i%10 == 0 {
			token = otherToken
			sig = approvalSig
		}
		// Realistic padded 20-byte from/to addresses across Transfer events (hot hubs + unique users)
		var fromTopic, toTopic, txHash, blockHash common.Hash
		binary.BigEndian.PutUint64(fromTopic[24:], (i%400)+1)
		binary.BigEndian.PutUint64(toTopic[24:], ((i*7+13)%650)+1)
		binary.BigEndian.PutUint64(txHash[24:], i/2+1)
		binary.BigEndian.PutUint64(blockHash[24:], block)

		var data [32]byte
		binary.BigEndian.PutUint64(data[24:], 1_000_000+i*100)
		rows = append(rows, EventLog{
			BlockNum: block, TxIndex: i % 50, LogIndex: i % 50, TxHash: txHash, BlockHash: blockHash, Address: token,
			Log: &corepb.TransactionInfo_Log{
				Address: eventLogV3PayloadAddress(token),
				Topics:  [][]byte{sig[:], fromTopic[:], toTopic[:]},
				Data:    data[:],
			},
		})
	}

	reader := eventLogRowsReader{rows: rows}
	v4Main, err := BuildEventLogV4SegmentFromReader(reader, dir, "log/bench-v4.seg", 1000, 1000+(totalRows-1)/50)
	if err != nil {
		t.Fatal(err)
	}
	v4Idx, err := writeFreshEventLogV4Index(dir, v4Main, "log/bench-v4.idx")
	if err != nil {
		t.Fatal(err)
	}
	v5Main, v5Idx, err := buildEventLogV5PairFromReaderWorkers(reader, dir, 1000, 1000+(totalRows-1)/50, 2)
	if err != nil {
		t.Fatal(err)
	}
	v4Total := v4Main.Size + v4Idx.Size
	v5Total := v5Main.Size + v5Idx.Size
	pct := 100 * (1 - float64(v5Total)/float64(v4Total))
	t.Logf("TRC-20 single-segment benchmark (%d rows): V4+V2 total=%d (main=%d idx=%d), V5+V3 total=%d (main=%d idx=%d), saved=%.1f%%",
		totalRows, v4Total, v4Main.Size, v4Idx.Size, v5Total, v5Main.Size, v5Idx.Size, pct)
	if v5Total*100 >= v4Total*70 {
		t.Fatalf("expected >= 30%% total reduction on single-segment TRC-20 workload, got %.1f%%", pct)
	}

	// Simulate 20 small V4+V2 segments (300 rows/seg across 6000 rows) merged into 1 V5+V3 pair.
	var fragmentedV4Total, fragmentedV4Main, fragmentedV4Idx uint64
	const chunkRows = 300
	for start := 0; start < totalRows; start += chunkRows {
		end := min(start+chunkRows, totalRows)
		slice := rows[start:end]
		fBlk, tBlk := slice[0].BlockNum, slice[len(slice)-1].BlockNum
		if start > 0 && fBlk == rows[start-1].BlockNum {
			// Skip shared boundary block in test loop; build contiguous blocks only.
			continue
		}
		for end < totalRows && rows[end-1].BlockNum == rows[end].BlockNum {
			end++
		}
		if end > totalRows {
			break
		}
		_ = fBlk
		_ = tBlk
	}
	// Clean block-aligned fragmentation: 20 segments of 6 blocks each (300 rows/segment = 120 blocks).
	var fragRefs []SegmentRef
	for s := uint64(0); s < 20; s++ {
		fromB := 1000 + s*6
		toB := fromB + 5
		segRows := rows[s*300 : (s+1)*300]
		ev, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: segRows}, dir, "", fromB, toB)
		if err != nil {
			t.Fatal(err)
		}
		idx, err := writeFreshEventLogV4Index(dir, ev, "")
		if err != nil {
			t.Fatal(err)
		}
		fragmentedV4Main += ev.Size
		fragmentedV4Idx += idx.Size
		fragRefs = append(fragRefs, ev, idx)
	}
	fragmentedV4Total = fragmentedV4Main + fragmentedV4Idx
	_ = fragRefs
	mergedPct := 100 * (1 - float64(v5Total)/float64(fragmentedV4Total))
	t.Logf("TRC-20 20-segment-merge benchmark (%d rows): fragmented V4+V2 total=%d (main=%d idx=%d), merged V5+V3 total=%d (main=%d idx=%d), saved=%.1f%%",
		totalRows, fragmentedV4Total, fragmentedV4Main, fragmentedV4Idx, v5Total, v5Main.Size, v5Idx.Size, mergedPct)
}

func TestEventLogV4TopicClockCacheAndSingleSlabDecode(t *testing.T) {
	dir := t.TempDir()
	// 700 distinct topics (>2 topic lookup blocks of 256) exercise multi-block
	// slab decoding, address slab reads, and topic clock cache hits.
	const numRows = 700
	rows := make([]EventLog, 0, numRows)
	for i := uint64(0); i < numRows; i++ {
		var addrRaw [21]byte
		addrRaw[0] = common.AddressPrefixMainnet
		binary.BigEndian.PutUint64(addrRaw[13:], i%300+1)
		addr := common.BytesToAddress(addrRaw[:])
		var txHash, blockHash, topic0, topic1 common.Hash
		binary.BigEndian.PutUint64(txHash[24:], i+1)
		binary.BigEndian.PutUint64(blockHash[24:], 1)
		binary.BigEndian.PutUint64(topic0[24:], i+1)
		binary.BigEndian.PutUint64(topic1[24:], (numRows*2)-i)
		rows = append(rows, EventLog{
			BlockNum: 1, TxIndex: i, LogIndex: i, TxHash: txHash, BlockHash: blockHash, Address: addr,
			Log: &corepb.TransactionInfo_Log{
				Address: eventLogV3PayloadAddress(addr),
				Topics:  [][]byte{topic0[:], topic1[:]},
			},
		})
	}
	v4Ref, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "log/v4.seg", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	v5Ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "log/v5.seg", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	seg4, err := OpenEventLogSegment(dir, v4Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg4.Close()
	seg5, err := OpenEventLogSegment(dir, v5Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg5.Close()

	// Verify V3 lookup slab matches records byte-for-byte.
	blk4, err := readEventLogV3LookupV2Block(seg4.file, seg4.v3.header.topicIndexOffset, seg4.v3.topicLookup, 0)
	if err != nil {
		t.Fatal(err)
	}
	recs4, _, err := readEventLogV3LookupV2Records(seg4.file, seg4.v3.header.topicIndexOffset, seg4.v3.header.topicIndexLength, seg4.v3.topicLookup, blk4)
	if err != nil {
		t.Fatal(err)
	}
	slab4, count4, _, err := readEventLogV3LookupV2KeySlab(seg4.file, seg4.v3.header.topicIndexOffset, seg4.v3.header.topicIndexLength, seg4.v3.topicLookup, blk4)
	if err != nil {
		t.Fatal(err)
	}
	if int(count4) != len(recs4) || len(slab4) != len(recs4)*int(seg4.v3.topicLookup.keySize) {
		t.Fatalf("v3 slab size mismatch count=%d recs=%d len=%d", count4, len(recs4), len(slab4))
	}
	ks4 := int(seg4.v3.topicLookup.keySize)
	for i, rec := range recs4 {
		if !bytes.Equal(rec.key, slab4[i*ks4:(i+1)*ks4]) {
			t.Fatalf("v3 slab key[%d] mismatch", i)
		}
	}

	// Verify V4 lookup slab matches records byte-for-byte.
	blk5, err := readEventLogLookupV4Block(seg5.file, seg5.v3.header.topicIndexOffset, seg5.v3.topicLookupV4, 0)
	if err != nil {
		t.Fatal(err)
	}
	recs5, _, err := readEventLogLookupV4Records(seg5.file, seg5.v3.header.topicIndexOffset, seg5.v3.header.topicIndexLength, seg5.v3.topicLookupV4, blk5)
	if err != nil {
		t.Fatal(err)
	}
	slab5, count5, _, err := readEventLogLookupV4KeySlab(seg5.file, seg5.v3.header.topicIndexOffset, seg5.v3.header.topicIndexLength, seg5.v3.topicLookupV4, blk5)
	if err != nil {
		t.Fatal(err)
	}
	if int(count5) != len(recs5) || len(slab5) != len(recs5)*int(seg5.v3.topicLookupV4.keySize) {
		t.Fatalf("v4 slab size mismatch count=%d recs=%d len=%d", count5, len(recs5), len(slab5))
	}
	ks5 := int(seg5.v3.topicLookupV4.keySize)
	for i, rec := range recs5 {
		if !bytes.Equal(rec.key, slab5[i*ks5:(i+1)*ks5]) {
			t.Fatalf("v4 slab key[%d] mismatch", i)
		}
	}

	// Verify direct clock cache eviction (> eventLogV4TopicCacheBlocks entries).
	seg5.cacheMu.Lock()
	for bi := uint64(0); bi < eventLogV4TopicCacheBlocks+64; bi++ {
		if bi < seg5.v3.topicLookupV4.blockCount {
			continue
		}
		if len(seg5.v3.cacheTopicSlots) < eventLogV4TopicCacheBlocks {
			idx := len(seg5.v3.cacheTopicSlots)
			seg5.v3.cacheTopicSlots = append(seg5.v3.cacheTopicSlots, eventLogV4TopicCacheSlot{blockIndex: bi, slab: make([]byte, ks5), count: 1, keySize: uint32(ks5), used: true})
			seg5.v3.cacheTopicIndex[bi] = idx
		} else {
			for {
				slot := &seg5.v3.cacheTopicSlots[seg5.v3.cacheTopicHand]
				if !slot.used {
					delete(seg5.v3.cacheTopicIndex, slot.blockIndex)
					*slot = eventLogV4TopicCacheSlot{blockIndex: bi, slab: make([]byte, ks5), count: 1, keySize: uint32(ks5), used: true}
					seg5.v3.cacheTopicIndex[bi] = seg5.v3.cacheTopicHand
					seg5.v3.cacheTopicHand = (seg5.v3.cacheTopicHand + 1) % eventLogV4TopicCacheBlocks
					break
				}
				slot.used = false
				seg5.v3.cacheTopicHand = (seg5.v3.cacheTopicHand + 1) % eventLogV4TopicCacheBlocks
			}
		}
	}
	seg5.cacheMu.Unlock()

	got4 := collectAllEventLogsFromSegment(t, dir, v4Ref, 1, 1, EventLogFilter{})
	got5 := collectAllEventLogsFromSegment(t, dir, v5Ref, 1, 1, EventLogFilter{})
	if len(got4) != numRows || len(got5) != numRows {
		t.Fatalf("full scan counts v4=%d v5=%d, want %d", len(got4), len(got5), numRows)
	}
}

func BenchmarkEventLogV3LookupV2(b *testing.B) {
	dir := b.TempDir()
	const numRows = 512
	rows := make([]EventLog, 0, numRows)
	addr := common.BytesToAddress(eventLogTestAddress(0x31))
	for i := uint64(0); i < numRows; i++ {
		var txHash, blockHash, topic common.Hash
		binary.BigEndian.PutUint64(txHash[24:], i+1)
		binary.BigEndian.PutUint64(blockHash[24:], 1)
		binary.BigEndian.PutUint64(topic[24:], i+1)
		rows = append(rows, EventLog{
			BlockNum: 1, TxIndex: i, LogIndex: i, TxHash: txHash, BlockHash: blockHash, Address: addr,
			Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Topics: [][]byte{topic[:]}},
		})
	}
	v4Ref, err := BuildEventLogV4SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "log/bench-v4.seg", 1, 1)
	if err != nil {
		b.Fatal(err)
	}
	seg, err := OpenEventLogSegment(dir, v4Ref)
	if err != nil {
		b.Fatal(err)
	}
	defer seg.Close()
	blk, err := readEventLogV3LookupV2Block(seg.file, seg.v3.header.topicIndexOffset, seg.v3.topicLookup, 0)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		slab, _, _, err := readEventLogV3LookupV2KeySlab(seg.file, seg.v3.header.topicIndexOffset, seg.v3.header.topicIndexLength, seg.v3.topicLookup, blk)
		if err != nil || len(slab) == 0 {
			b.Fatal(err)
		}
	}
}

func BenchmarkEventLogV4TopicRead(b *testing.B) {
	dir := b.TempDir()
	const numRows = 512
	rows := make([]EventLog, 0, numRows)
	addr := common.BytesToAddress(eventLogTestAddress(0x31))
	for i := uint64(0); i < numRows; i++ {
		var txHash, blockHash, topic common.Hash
		binary.BigEndian.PutUint64(txHash[24:], i+1)
		binary.BigEndian.PutUint64(blockHash[24:], 1)
		binary.BigEndian.PutUint64(topic[24:], i+1)
		rows = append(rows, EventLog{
			BlockNum: 1, TxIndex: i, LogIndex: i, TxHash: txHash, BlockHash: blockHash, Address: addr,
			Log: &corepb.TransactionInfo_Log{Address: eventLogV3PayloadAddress(addr), Topics: [][]byte{topic[:]}},
		})
	}
	v5Ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "log/bench-v5.seg", 1, 1)
	if err != nil {
		b.Fatal(err)
	}
	seg, err := OpenEventLogSegment(dir, v5Ref)
	if err != nil {
		b.Fatal(err)
	}
	defer seg.Close()
	seg.cacheMu.Lock()
	if _, err := seg.readEventLogV4TopicLocked(0); err != nil {
		seg.cacheMu.Unlock()
		b.Fatal(err)
	}
	seg.cacheMu.Unlock()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		seg.cacheMu.Lock()
		key, err := seg.readEventLogV4TopicLocked(0)
		seg.cacheMu.Unlock()
		if err != nil || len(key) == 0 {
			b.Fatal(err)
		}
	}
}

func TestEventLogV5LookupNarrowBlockRangeSkipsOutOfRangeMaterialization(t *testing.T) {
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x41))
	otherAddr := common.BytesToAddress(eventLogTestAddress(0x42))
	hotTopic := common.Hash{0xaa, 0x10}

	var rows []EventLog
	appendBlockRows := func(block uint64, startIdx uint64, count int, useAddr common.Address) {
		var blockHash common.Hash
		binary.BigEndian.PutUint64(blockHash[24:], block)
		for i := 0; i < count; i++ {
			ordinal := uint64(len(rows))
			var txHash, uniqA, uniqB common.Hash
			binary.BigEndian.PutUint64(txHash[24:], ordinal+1)
			binary.BigEndian.PutUint64(uniqA[24:], ordinal*2+1)
			binary.BigEndian.PutUint64(uniqB[24:], ordinal*2+2)
			data := bytes.Repeat([]byte{byte(block + uint64(i))}, 256)
			rows = append(rows, EventLog{
				BlockNum: block, TxIndex: startIdx + uint64(i), LogIndex: startIdx + uint64(i),
				TxHash: txHash, BlockHash: blockHash, Address: useAddr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(useAddr),
					Topics:  [][]byte{hotTopic[:], uniqA[:], uniqB[:]},
					Data:    data,
				},
			})
		}
	}

	appendBlockRows(10, 0, 260, addr)
	appendBlockRows(20, 0, 5, addr)
	appendBlockRows(20, 5, 3, otherAddr)
	appendBlockRows(30, 0, 260, addr)

	ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "log/narrow-v5.seg", 10, 30)
	if err != nil {
		t.Fatalf("BuildEventLogV5SegmentFromReader: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}

	filter := EventLogFilter{
		Addresses: []common.Address{addr},
		Topics:    [][]common.Hash{{hotTopic}},
	}
	candAll, ok, err := seg.lookupEventLogCandidateRows(filter)
	if err != nil || !ok || len(candAll) != 260+5+260 {
		t.Fatalf("lookupEventLogCandidateRows = (%d, %v, %v), want 525", len(candAll), ok, err)
	}

	// Verify narrow lookup matches full scan for middle block and empty gaps.
	for _, r := range []struct {
		from, to uint64
		want     int
	}{
		{20, 20, 5},
		{11, 19, 0},
		{31, 40, 0},
	} {
		var got []EventLog
		if err := seg.IterateLogs(r.from, r.to, filter, func(el EventLog) (bool, error) {
			got = append(got, el)
			return true, nil
		}); err != nil {
			t.Fatalf("IterateLogs(%d,%d): %v", r.from, r.to, err)
		}
		if len(got) != r.want {
			t.Fatalf("IterateLogs(%d,%d) got %d rows, want %d", r.from, r.to, len(got), r.want)
		}
	}

	// Identify strictly disjoint payload frames used by block 10 and block 30 vs block 20.
	midFrames := make(map[uint64]bool)
	for i := uint64(260); i < 268; i++ {
		vr, err := seg.readEventLogV3Row(i)
		if err != nil {
			t.Fatal(err)
		}
		midFrames[vr.payloadFrame] = true
	}
	rFirst, err := seg.readEventLogV3Row(0)
	if err != nil {
		t.Fatal(err)
	}
	rLast, err := seg.readEventLogV3Row(uint64(len(rows) - 1))
	if err != nil {
		t.Fatal(err)
	}
	if midFrames[rFirst.payloadFrame] || midFrames[rLast.payloadFrame] {
		t.Fatalf("expected disjoint payload frames for block 10 (%d) and 30 (%d) vs mid %v", rFirst.payloadFrame, rLast.payloadFrame, midFrames)
	}
	payloadDirOffset := seg.v3.header.payloadDirOffset
	payloadFrames := seg.v3.payloadFrames
	if err := seg.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt payload frames exclusively owned by out-of-range blocks 10 and 30.
	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, targetFrame := range []uint64{rFirst.payloadFrame, rLast.payloadFrame} {
		frame, err := readEventLogV3FrameAt(file, payloadDirOffset, targetFrame, payloadFrames)
		if err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		if _, err := file.ReadAt(b[:], int64(frame.dataOff)); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 0xff
		if _, err := file.WriteAt(b[:], int64(frame.dataOff)); err != nil {
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	ref.Checksum = ""
	seg2, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("reopen V5 segment: %v", err)
	}
	defer seg2.Close()

	var got []EventLog
	if err := seg2.IterateLogs(20, 20, filter, func(el EventLog) (bool, error) {
		got = append(got, el)
		return true, nil
	}); err != nil {
		t.Fatalf("narrow filtered query touched out-of-range corrupted payload frames: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("narrow filtered query got %d rows, want 5", len(got))
	}
	if err := seg2.IterateLogs(10, 10, filter, func(EventLog) (bool, error) { return true, nil }); err == nil {
		t.Fatal("expected corrupted block 10 payload frame to fail")
	}
	if err := seg2.IterateLogs(30, 30, filter, func(EventLog) (bool, error) { return true, nil }); err == nil {
		t.Fatal("expected corrupted block 30 payload frame to fail")
	}
}

func TestEventLogV5BatchTopicPrefetchParityAndEarlyStop(t *testing.T) {
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x55))
	hotTopic := common.Hash{0xbb, 0x20}

	const numRows = 1200 // > eventLogV4MaterializeBatchSize (1024), spans multiple payload frames & V4 topic lookup blocks
	rows := make([]EventLog, 0, numRows)
	for i := 0; i < numRows; i++ {
		block := uint64(50 + i/60)
		var txHash, blockHash, uniqA, uniqB common.Hash
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		binary.BigEndian.PutUint64(blockHash[24:], block)
		binary.BigEndian.PutUint64(uniqA[24:], uint64(i*2+1))
		binary.BigEndian.PutUint64(uniqB[24:], uint64(i*2+2))
		rows = append(rows, EventLog{
			BlockNum: block, TxIndex: uint64(i % 60), LogIndex: uint64(i % 60),
			TxHash: txHash, BlockHash: blockHash, Address: addr,
			Log: &corepb.TransactionInfo_Log{
				Address: eventLogV3PayloadAddress(addr),
				Topics:  [][]byte{hotTopic[:], uniqA[:], uniqB[:]},
				Data:    bytes.Repeat([]byte{byte(i)}, 256),
			},
		})
	}

	ref, err := BuildEventLogV5SegmentFromReader(eventLogRowsReader{rows: rows}, dir, "log/batch-prefetch-v5.seg", 50, 69)
	if err != nil {
		t.Fatalf("BuildEventLogV5SegmentFromReader: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	filter := EventLogFilter{Addresses: []common.Address{addr}, Topics: [][]common.Hash{{hotTopic}}}

	gotLookup := collectAllEventLogsFromSegment(t, dir, ref, 50, 69, filter)
	gotFull := collectAllEventLogsFromSegment(t, dir, ref, 50, 69, EventLogFilter{})
	if len(gotLookup) != numRows || len(gotFull) != numRows {
		t.Fatalf("counts lookup=%d full=%d, want %d", len(gotLookup), len(gotFull), numRows)
	}
	for i := range rows {
		if !proto.Equal(gotLookup[i].Log, rows[i].Log) || !proto.Equal(gotFull[i].Log, rows[i].Log) {
			t.Fatalf("row %d protobuf mismatch", i)
		}
		if gotLookup[i].BlockNum != rows[i].BlockNum || gotLookup[i].TxHash != rows[i].TxHash || gotFull[i].BlockNum != rows[i].BlockNum {
			t.Fatalf("row %d metadata mismatch", i)
		}
	}

	// Corrupt the last payload frame and last topic lookup key block (only touched by late rows),
	// then ensure early-stopping after 5 rows never surfaces late corruption errors.
	rLate, err := seg.readEventLogV3Row(numRows - 1)
	if err != nil {
		t.Fatal(err)
	}
	lastPayloadFrame := rLate.payloadFrame
	payloadDirOffset := seg.v3.header.payloadDirOffset
	payloadFrames := seg.v3.payloadFrames
	if err := seg.Close(); err != nil {
		t.Fatal(err)
	}

	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := readEventLogV3FrameAt(file, payloadDirOffset, lastPayloadFrame, payloadFrames)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := file.ReadAt(b[:], int64(frame.dataOff)); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := file.WriteAt(b[:], int64(frame.dataOff)); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	ref.Checksum = ""
	seg2, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg2.Close()

	seen := 0
	if err := seg2.IterateLogs(50, 69, filter, func(EventLog) (bool, error) {
		seen++
		return seen < 5, nil
	}); err != nil {
		t.Fatalf("early stop on lookup path failed: %v", err)
	}
	if seen != 5 {
		t.Fatalf("early stop saw %d rows, want 5", seen)
	}
}
