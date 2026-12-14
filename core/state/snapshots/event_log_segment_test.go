package snapshots

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type eventLogUncoveredReader struct{}

func (eventLogUncoveredReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return false, nil
}

func (eventLogUncoveredReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	return nil
}

type eventLogRowsReader struct {
	rows []EventLog
}

func (r eventLogRowsReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return true, nil
}

func (r eventLogRowsReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	for _, row := range r.rows {
		cont, err := fn(row)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func TestEventLogSegmentBuildVerifyLookup(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addrA := eventLogTestAddress(0x11)
	addrB := eventLogTestAddress(0x22)
	topicA := common.Hash{0xaa}
	topicB := common.Hash{0xbb}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x01}},
		{Address: addrB, Topics: [][]byte{topicB[:]}, Data: []byte{0x02}},
	})
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicB[:]}, Data: []byte{0x03}},
	})
	for _, block := range []*coretypes.Block{block1, block2} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 1: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 2, infos2); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 2: %v", err)
	}

	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 2)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	if len(result.Segments) != 2 {
		t.Fatalf("BuildEventLogs segments = %d, want event-log and event-log-index", len(result.Segments))
	}
	var ref, indexRef SegmentRef
	for _, candidate := range result.Segments {
		switch candidate.Kind {
		case SegmentEventLog:
			ref = candidate
		case SegmentEventLogIndex:
			indexRef = candidate
		}
	}
	if ref.Dataset != SegmentDatasetEventLog || ref.Kind != SegmentEventLog {
		t.Fatalf("ref family = %s/%s, want %s/%s", ref.Dataset, ref.Kind, SegmentDatasetEventLog, SegmentEventLog)
	}
	if indexRef.Dataset != SegmentDatasetEventLog || indexRef.Kind != SegmentEventLogIndex {
		t.Fatalf("index ref family = %s/%s, want %s/%s", indexRef.Dataset, indexRef.Kind, SegmentDatasetEventLog, SegmentEventLogIndex)
	}
	if ref.Size == 0 || ref.Checksum == "" {
		t.Fatalf("ref metadata missing: size=%d checksum=%q", ref.Size, ref.Checksum)
	}
	if err := CheckEventLogSegment(dir, ref); err != nil {
		t.Fatalf("CheckEventLogSegment: %v", err)
	}
	if err := CheckEventLogIndexSegment(dir, indexRef); err != nil {
		t.Fatalf("CheckEventLogIndexSegment: %v", err)
	}
	rebuiltIndexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref}, "log/rebuilt-event-log-index-1-2.idx")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	fastIndex, err := os.ReadFile(filepath.Join(dir, indexRef.Path))
	if err != nil {
		t.Fatalf("read fresh event-log index: %v", err)
	}
	rebuiltIndex, err := os.ReadFile(filepath.Join(dir, rebuiltIndexRef.Path))
	if err != nil {
		t.Fatalf("read rebuilt event-log index: %v", err)
	}
	if !bytes.Equal(fastIndex, rebuiltIndex) || indexRef.Checksum != rebuiltIndexRef.Checksum {
		t.Fatalf("fresh event-log index differs from verified rebuild: bytes_equal=%v checksum=%q rebuilt_checksum=%q", bytes.Equal(fastIndex, rebuiltIndex), indexRef.Checksum, rebuiltIndexRef.Checksum)
	}
	indexStats, err := InspectEventLogIndexes(dir)
	if err != nil {
		t.Fatalf("InspectEventLogIndexes: %v", err)
	}
	if len(indexStats.Segments) != 1 ||
		indexStats.Address.Keys != 2 || indexStats.Address.Postings != 2 || indexStats.Address.MaxPostingsPerKey != 1 ||
		indexStats.Address.AveragePostingsPerKeyMilli != 1000 || indexStats.Address.SingletonKeys != 2 || indexStats.Address.MultiPostingKeys != 0 ||
		indexStats.Topic.Keys != 2 || indexStats.Topic.Postings != 2 || indexStats.Topic.MaxPostingsPerKey != 1 ||
		indexStats.Topic.AveragePostingsPerKeyMilli != 1000 || indexStats.Topic.SingletonKeys != 2 || indexStats.Topic.MultiPostingKeys != 0 {
		t.Fatalf("event log index stats = %+v, want two address/topic keys with one posting each", indexStats)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}

	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	defer seg.Close()
	var rows []EventLog
	if err := seg.IterateLogs(1, 2, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addrA)},
		Topics:    [][]common.Hash{{topicB}},
	}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateLogs: %v", err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 2 || rows[0].TxIndex != 0 || rows[0].LogIndex != 0 || !bytes.Equal(rows[0].Log.GetData(), []byte{0x03}) {
		t.Fatalf("filtered rows = %+v, want block2 addrA/topicB", rows)
	}
	if rows[0].BlockHash != block2.Hash() || rows[0].TxHash != block2.Transactions()[0].Hash() {
		t.Fatalf("row hashes = block %x tx %x, want block %x tx %x", rows[0].BlockHash, rows[0].TxHash, block2.Hash(), block2.Transactions()[0].Hash())
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	rows = nil
	if err := mgr.IterateEventLogs(1, 1, EventLogFilter{Addresses: []common.Address{common.BytesToAddress(addrB)}}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("manager IterateEventLogs: %v", err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 1 || rows[0].LogIndex != 1 || !bytes.Equal(rows[0].Log.GetData(), []byte{0x02}) {
		t.Fatalf("manager rows = %+v, want block1 second log", rows)
	}

	visited := 0
	if err := mgr.IterateEventLogs(1, 2, EventLogFilter{}, func(row EventLog) (bool, error) {
		visited++
		return false, nil
	}); err != nil {
		t.Fatalf("manager IterateEventLogs short-circuit: %v", err)
	}
	if visited != 1 {
		t.Fatalf("short-circuit visited %d rows, want 1", visited)
	}
}

func TestAggregatorBuildEventLogsKeepsSegmentLocalIndexes(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	address := eventLogTestAddress(0x31)
	topic := common.Hash{0xcc}
	for blockNum := uint64(1); blockNum <= 2; blockNum++ {
		block, infos := eventLogTestBlock(t, blockNum, []*corepb.TransactionInfo_Log{{
			Address: address,
			Topics:  [][]byte{topic[:]},
			Data:    []byte{byte(blockNum)},
		}})
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", blockNum, err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, blockNum, infos); err != nil {
			t.Fatalf("WriteTransactionInfosByBlock %d: %v", blockNum, err)
		}
	}

	aggregator := NewAggregator(dir)
	if _, err := aggregator.BuildEventLogs(db, 1, 1); err != nil {
		t.Fatalf("BuildEventLogs 1: %v", err)
	}
	second, err := aggregator.BuildEventLogs(db, 2, 2)
	if err != nil {
		t.Fatalf("BuildEventLogs 2: %v", err)
	}
	indexes := eventLogIndexRefs(second.Manifest)
	if len(indexes) != 2 || indexes[0].FromTxNum != 1 || indexes[0].ToTxNum != 1 || indexes[1].FromTxNum != 2 || indexes[1].ToTxNum != 2 {
		t.Fatalf("incremental indexes = %+v, want [1,1] and [2,2]", indexes)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyManifestFiles incremental: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager incremental: %v", err)
	}
	if covered, err := mgr.EventLogIndexedRangeCovered(1, 2); err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered incremental = %v/%v, want true/nil", covered, err)
	}
	var rows []EventLog
	if err := mgr.IterateEventLogs(1, 2, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(address)},
		Topics:    [][]common.Hash{{topic}},
	}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs incremental: %v", err)
	}
	if len(rows) != 2 || rows[0].BlockNum != 1 || rows[1].BlockNum != 2 {
		t.Fatalf("incremental indexed rows = %+v, want blocks 1 and 2", rows)
	}

	merged, err := aggregator.BuildEventLogs(db, 1, 2)
	if err != nil {
		t.Fatalf("BuildEventLogs merged: %v", err)
	}
	indexes = eventLogIndexRefs(merged.Manifest)
	if len(indexes) != 1 || indexes[0].FromTxNum != 1 || indexes[0].ToTxNum != 2 {
		t.Fatalf("merged indexes = %+v, want [1,2]", indexes)
	}
	retiredIndexes := 0
	for _, ref := range merged.Manifest.Retired {
		if ref.Kind == SegmentEventLogIndex {
			retiredIndexes++
		}
	}
	if retiredIndexes != 2 {
		t.Fatalf("retired event indexes = %d, want 2", retiredIndexes)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyManifestFiles merged: %v", err)
	}
}

func TestBuildEventLogSegmentFromReaderMaterializesColdRows(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	targetDir := filepath.Join(root, "target")
	db := rawdb.NewMemoryChainDB()
	addrA := eventLogTestAddress(0x71)
	addrB := eventLogTestAddress(0x72)
	topicA := common.Hash{0x7a}
	topicB := common.Hash{0x7b}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x01}},
		{Address: addrB, Topics: [][]byte{topicB[:]}, Data: []byte{0x02}},
	})
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicB[:]}, Data: []byte{0x03}},
	})
	for _, block := range []*coretypes.Block{block1, block2} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 1: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 2, infos2); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 2: %v", err)
	}
	if _, err := NewAggregator(sourceDir).BuildEventLogs(db, 1, 2); err != nil {
		t.Fatalf("BuildEventLogs source: %v", err)
	}
	sourceManager, err := OpenManager(sourceDir)
	if err != nil {
		t.Fatalf("OpenManager source: %v", err)
	}

	result, err := NewAggregator(targetDir).BuildEventLogsFromReaderWithOptions(sourceManager, 1, 2, RestoreETLOptions{
		TempDir:     filepath.Join(root, "etl-scratch"),
		BufferLimit: 1,
	})
	if err != nil {
		t.Fatalf("BuildEventLogsFromReaderWithOptions: %v", err)
	}
	if len(result.Segments) != 2 {
		t.Fatalf("BuildEventLogsFromReaderWithOptions segments = %d, want event-log and event-log-index", len(result.Segments))
	}
	var ref, indexRef SegmentRef
	for _, candidate := range result.Segments {
		switch candidate.Kind {
		case SegmentEventLog:
			ref = candidate
		case SegmentEventLogIndex:
			indexRef = candidate
		}
	}
	if err := CheckEventLogSegment(targetDir, ref); err != nil {
		t.Fatalf("CheckEventLogSegment: %v", err)
	}
	if err := CheckEventLogIndexSegment(targetDir, indexRef); err != nil {
		t.Fatalf("CheckEventLogIndexSegment: %v", err)
	}
	if _, err := VerifyManifestFiles(targetDir, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}

	targetManager, err := OpenManager(targetDir)
	if err != nil {
		t.Fatalf("OpenManager target: %v", err)
	}
	if covered, err := targetManager.EventLogRangeCovered(1, 2); err != nil || !covered {
		t.Fatalf("EventLogRangeCovered = %v/%v, want true/nil", covered, err)
	}
	if covered, err := targetManager.EventLogIndexedRangeCovered(1, 2); err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered = %v/%v, want true/nil", covered, err)
	}
	var rows []EventLog
	if err := targetManager.IterateEventLogs(1, 2, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addrA)},
		Topics:    [][]common.Hash{{topicB}},
	}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("target IterateEventLogs: %v", err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 2 || rows[0].TxIndex != 0 || rows[0].LogIndex != 0 || !bytes.Equal(rows[0].Log.GetData(), []byte{0x03}) {
		t.Fatalf("target rows = %+v, want block2 addrA/topicB", rows)
	}
	if rows[0].BlockHash != block2.Hash() || rows[0].TxHash != block2.Transactions()[0].Hash() {
		t.Fatalf("target row hashes = block %x tx %x, want block %x tx %x", rows[0].BlockHash, rows[0].TxHash, block2.Hash(), block2.Transactions()[0].Hash())
	}
}

func TestBuildEventLogSegmentFromReaderRequiresCoverage(t *testing.T) {
	_, err := BuildEventLogSegmentFromReader(eventLogUncoveredReader{}, t.TempDir(), "", 1, 2)
	if err == nil || !strings.Contains(err.Error(), "does not cover") {
		t.Fatalf("BuildEventLogSegmentFromReader coverage error = %v, want coverage error", err)
	}
}

func TestBuildEventLogSegmentFromReaderRejectsAddressMismatch(t *testing.T) {
	addrA := eventLogTestAddress(0x73)
	addrB := eventLogTestAddress(0x74)
	topic := common.Hash{0x73}
	reader := eventLogRowsReader{rows: []EventLog{{
		BlockNum:  1,
		Address:   common.BytesToAddress(addrB),
		BlockHash: common.Hash{0x01},
		TxHash:    common.Hash{0x02},
		Log: &corepb.TransactionInfo_Log{
			Address: addrA,
			Topics:  [][]byte{topic[:]},
		},
	}}}

	_, err := BuildEventLogSegmentFromReader(reader, t.TempDir(), "", 1, 1)
	if err == nil || !strings.Contains(err.Error(), "payload address") {
		t.Fatalf("BuildEventLogSegmentFromReader address mismatch err = %v, want payload address error", err)
	}
}

func TestBuildEventLogSegmentFromReaderRejectsMalformedTopicLength(t *testing.T) {
	addr := eventLogTestAddress(0x75)
	reader := eventLogRowsReader{rows: []EventLog{{
		BlockNum:  1,
		Address:   common.BytesToAddress(addr),
		BlockHash: common.Hash{0x01},
		TxHash:    common.Hash{0x02},
		Log: &corepb.TransactionInfo_Log{
			Address: addr,
			Topics:  [][]byte{{0x01}},
		},
	}}}

	_, err := BuildEventLogSegmentFromReader(reader, t.TempDir(), "", 1, 1)
	if err == nil || !strings.Contains(err.Error(), "topic 0 length 1") {
		t.Fatalf("BuildEventLogSegmentFromReader malformed topic err = %v, want topic length error", err)
	}
}

func TestBuildEventLogSegmentFromChainRejectsMalformedTopicLength(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x76)
	block, infos := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{{
		Address: addr,
		Topics:  [][]byte{{0x01}},
	}})
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}

	_, err := BuildEventLogSegmentFromChain(db, t.TempDir(), "", 1, 1)
	if err == nil || !strings.Contains(err.Error(), "ordered event log row topic 0 length 1") {
		t.Fatalf("BuildEventLogSegmentFromChain malformed topic err = %v, want ordered topic length error", err)
	}
}

func TestEventLogPayloadReadRejectsOutOfBoundsBeforeAlloc(t *testing.T) {
	path := filepath.Join(t.TempDir(), "event-log-payload.bin")
	if err := os.WriteFile(path, []byte{0x01, 0x02, 0x03, 0x04}, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer file.Close()
	if _, err := readEventLogPayloadAt(file, 0, ^uint64(0), 4); err == nil || !strings.Contains(err.Error(), "exceeds segment bound") {
		t.Fatalf("readEventLogPayloadAt error = %v, want bounded rejection", err)
	}
}

func TestEventLogLookupRejectsOutOfFileBeforeAlloc(t *testing.T) {
	data := make([]byte, 64)
	binary.BigEndian.PutUint64(data[8:16], 1)
	key := make([]byte, eventLogAddressLookupKeySize)
	if _, err := readEventLogLookupRows(bytes.NewReader(data), 8, 1<<20, uint64(len(data)), key); err == nil || !strings.Contains(err.Error(), "outside file size") {
		t.Fatalf("readEventLogLookupRows error = %v, want file-size bound", err)
	}
	if _, err := readEventLogLookupPostings(bytes.NewReader(data), 8, 1<<20, uint64(len(data)), 16, 64, 1024); err == nil || !strings.Contains(err.Error(), "outside file size") {
		t.Fatalf("readEventLogLookupPostings error = %v, want file-size bound", err)
	}
}

func TestEventLogIndexLookupStatsAddRecomputesDistribution(t *testing.T) {
	var total EventLogIndexLookupStats
	total.add(EventLogIndexLookupStats{
		Keys:                       2,
		Postings:                   3,
		AveragePostingsPerKeyMilli: 1500,
		MaxPostingsPerKey:          2,
		SingletonKeys:              1,
		MultiPostingKeys:           1,
	})
	total.add(EventLogIndexLookupStats{
		Keys:                       1,
		Postings:                   3,
		AveragePostingsPerKeyMilli: 3000,
		MaxPostingsPerKey:          3,
		MultiPostingKeys:           1,
	})

	if total.Keys != 3 || total.Postings != 6 || total.AveragePostingsPerKeyMilli != 2000 ||
		total.MaxPostingsPerKey != 3 || total.SingletonKeys != 1 || total.MultiPostingKeys != 2 {
		t.Fatalf("total stats = %+v, want keys=3 postings=6 avg=2000 max=3 singleton=1 multi=2", total)
	}
}

func TestOrderedChainEventLogBuildMatchesETL(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "snapshot")
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x18)
	topic := common.Hash{0x18}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x18}},
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x19}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}

	etlTemp := filepath.Join(root, "etl-scratch")
	ref, err := BuildEventLogSegmentFromChainWithOptions(db, dir, "log/event-log-1-1.seg", 1, 1, RestoreETLOptions{
		TempDir:     etlTemp,
		BufferLimit: 1,
	})
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChainWithOptions: %v", err)
	}
	if _, err := os.Stat(etlTemp); !os.IsNotExist(err) {
		t.Fatalf("ordered chain build unexpectedly used ETL scratch: %v", err)
	}
	legacyDir := filepath.Join(root, "legacy")
	collector, err := etl.NewCollector(RestoreETLOptions{TempDir: etlTemp, BufferLimit: 1}.collectorOptions())
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	defer collector.Close()
	rowCount, err := collectEventLogRowsToETL(db, 1, 1, collector)
	if err != nil {
		t.Fatalf("collectEventLogRowsToETL: %v", err)
	}
	legacyBuild, err := writeEventLogSegmentBuildFromETL(legacyDir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLog,
		FromTxNum: 1,
		ToTxNum:   1,
		Path:      "log/event-log-1-1.seg",
	}, collector, rowCount)
	if err != nil {
		t.Fatalf("writeEventLogSegmentBuildFromETL: %v", err)
	}
	directBytes, err := os.ReadFile(filepath.Join(dir, ref.Path))
	if err != nil {
		t.Fatal(err)
	}
	legacyBytes, err := os.ReadFile(filepath.Join(legacyDir, legacyBuild.Ref.Path))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(directBytes, legacyBytes) || ref.Checksum != legacyBuild.Ref.Checksum {
		t.Fatalf("ordered and ETL event-log segments differ: bytes=%v checksum=%q/%q", bytes.Equal(directBytes, legacyBytes), ref.Checksum, legacyBuild.Ref.Checksum)
	}
	if err := CheckEventLogSegment(dir, ref); err != nil {
		t.Fatalf("CheckEventLogSegment: %v", err)
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	defer seg.Close()
	var rows []EventLog
	if err := seg.IterateLogs(1, 1, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addr)},
		Topics:    [][]common.Hash{{topic}},
	}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateLogs: %v", err)
	}
	if len(rows) != 2 || !bytes.Equal(rows[0].Log.GetData(), []byte{0x18}) || !bytes.Equal(rows[1].Log.GetData(), []byte{0x19}) {
		t.Fatalf("ordered event-log rows = %+v, want two ordered rows", rows)
	}
}

func BenchmarkFreshEventLogIndexVsVerifiedRebuild(b *testing.B) {
	const (
		blocks       = 5_000
		logsPerBlock = 10
	)
	rows := make([]EventLog, 0, blocks*logsPerBlock)
	for blockNum := uint64(1); blockNum <= blocks; blockNum++ {
		for logIndex := uint64(0); logIndex < logsPerBlock; logIndex++ {
			ordinal := (blockNum-1)*logsPerBlock + logIndex
			var address common.Address
			binary.BigEndian.PutUint64(address[len(address)-8:], ordinal%4096)
			var topic common.Hash
			binary.BigEndian.PutUint64(topic[len(topic)-8:], ordinal%8192)
			rows = append(rows, EventLog{
				BlockNum: blockNum,
				TxIndex:  logIndex,
				LogIndex: logIndex,
				Address:  address,
				Log: &corepb.TransactionInfo_Log{
					Address: address[:],
					Topics:  [][]byte{topic[:]},
					Data:    []byte{byte(ordinal)},
				},
			})
		}
	}
	dir := b.TempDir()
	build, err := buildEventLogSegmentFromReaderWithOptions(eventLogRowsReader{rows: rows}, dir, EventLogSegmentPath(1, blocks), 1, blocks, RestoreETLOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Run("fresh-postings", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := writeFreshEventLogIndexSegment(dir, build, "log/benchmark-fresh.idx"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("verified-rebuild", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{build.Ref}, "log/benchmark-rebuilt.idx"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkOrderedChainEventLogBuildVsETL(b *testing.B) {
	const (
		blocks       = 1_000
		logsPerBlock = 10
	)
	db := rawdb.NewMemoryChainDB()
	for blockNum := uint64(1); blockNum <= blocks; blockNum++ {
		logs := make([]*corepb.TransactionInfo_Log, 0, logsPerBlock)
		for logIndex := uint64(0); logIndex < logsPerBlock; logIndex++ {
			ordinal := (blockNum-1)*logsPerBlock + logIndex
			address := eventLogTestAddress(byte(ordinal))
			var topic common.Hash
			binary.BigEndian.PutUint64(topic[len(topic)-8:], ordinal%2048)
			logs = append(logs, &corepb.TransactionInfo_Log{
				Address: address,
				Topics:  [][]byte{topic[:]},
				Data:    bytes.Repeat([]byte{byte(ordinal)}, 64),
			})
		}
		block, infos := eventLogTestBlock(b, blockNum, logs)
		if err := rawdb.WriteBlock(db, block); err != nil {
			b.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, blockNum, infos); err != nil {
			b.Fatal(err)
		}
	}
	dir := b.TempDir()
	newRef := func(path string) SegmentRef {
		return SegmentRef{
			Dataset:   SegmentDatasetEventLog,
			Kind:      SegmentEventLog,
			FromTxNum: 1,
			ToTxNum:   blocks,
			Path:      path,
		}
	}
	b.Run("ordered-direct", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rows, err := collectOrderedEventLogRows(db, 1, blocks)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := writeEventLogSegmentBuildFromOrderedRows(dir, newRef(fmt.Sprintf("log/ordered-%d.seg", i)), rows); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("sorting-etl", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			collector, err := etl.NewCollector(RestoreETLOptions{BufferLimit: 64 << 20}.collectorOptions())
			if err != nil {
				b.Fatal(err)
			}
			rowCount, err := collectEventLogRowsToETL(db, 1, blocks, collector)
			if err == nil {
				_, err = writeEventLogSegmentBuildFromETL(dir, newRef(fmt.Sprintf("log/etl-%d.seg", i)), collector, rowCount)
			}
			closeErr := collector.Close()
			if err != nil {
				b.Fatal(err)
			}
			if closeErr != nil {
				b.Fatal(closeErr)
			}
		}
	})
}

func TestEventLogManagerIteratesContinuousSegmentsWithFilter(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addrA := eventLogTestAddress(0x31)
	addrB := eventLogTestAddress(0x41)
	topicA := common.Hash{0xa1}
	topicB := common.Hash{0xb2}
	blocks := make([]*coretypes.Block, 0, 3)
	infosByBlock := make(map[uint64][]*corepb.TransactionInfo)

	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x01}},
	})
	blocks = append(blocks, block1)
	infosByBlock[1] = infos1
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicB[:]}, Data: []byte{0x02}},
		{Address: addrB, Topics: [][]byte{topicA[:]}, Data: []byte{0x20}},
	})
	blocks = append(blocks, block2)
	infosByBlock[2] = infos2
	block3, infos3 := eventLogTestBlock(t, 3, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x03}},
	})
	blocks = append(blocks, block3)
	infosByBlock[3] = infos3
	for _, block := range blocks {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, block.Number(), infosByBlock[block.Number()]); err != nil {
			t.Fatalf("WriteTransactionInfosByBlock %d: %v", block.Number(), err)
		}
	}

	ref1, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 1: %v", err)
	}
	ref2, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-2-3.seg", 2, 3)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 2-3: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref2, ref1})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	covered, err := mgr.EventLogRangeCovered(1, 3)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCovered(1,3) = %v/%v, want true/nil", covered, err)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(1, 3)
	if err != nil || covered {
		t.Fatalf("EventLogIndexedRangeCovered without index = %v/%v, want false/nil", covered, err)
	}
	covered, err = mgr.EventLogRangeCovered(1, 4)
	if err != nil || covered {
		t.Fatalf("EventLogRangeCovered(1,4) = %v/%v, want false/nil", covered, err)
	}

	var rows []EventLog
	if err := mgr.IterateEventLogs(1, 3, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addrA)},
		Topics:    [][]common.Hash{{topicA}},
	}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs addrA/topicA: %v", err)
	}
	if len(rows) != 2 || rows[0].BlockNum != 1 || rows[1].BlockNum != 3 ||
		!bytes.Equal(rows[0].Log.GetData(), []byte{0x01}) || !bytes.Equal(rows[1].Log.GetData(), []byte{0x03}) {
		t.Fatalf("addrA/topicA rows = %+v, want block1 and block3 in order", rows)
	}

	rows = nil
	if err := mgr.IterateEventLogs(1, 3, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addrA)},
		Topics:    [][]common.Hash{{topicB}},
	}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs addrA/topicB: %v", err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 2 || rows[0].TxIndex != 0 || rows[0].LogIndex != 0 ||
		!bytes.Equal(rows[0].Log.GetData(), []byte{0x02}) {
		t.Fatalf("addrA/topicB rows = %+v, want block2 first log", rows)
	}

	visited := 0
	if err := mgr.IterateEventLogs(1, 3, EventLogFilter{Topics: [][]common.Hash{{topicA}}}, func(row EventLog) (bool, error) {
		visited++
		return false, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs short-circuit across segments: %v", err)
	}
	if visited != 1 {
		t.Fatalf("short-circuit visited %d rows, want 1", visited)
	}
}

func TestEventLogManagerUsesGlobalIndexToSkipUnrelatedSegments(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addrA := eventLogTestAddress(0x51)
	addrB := eventLogTestAddress(0x61)
	topicA := common.Hash{0xa5}
	topicB := common.Hash{0xb6}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x01}},
	})
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: addrB, Topics: [][]byte{topicB[:]}, Data: []byte{0x02}},
	})
	for _, block := range []*coretypes.Block{block1, block2} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 1: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 2, infos2); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 2: %v", err)
	}
	ref1, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 1: %v", err)
	}
	ref2, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-2-2.seg", 2, 2)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 2: %v", err)
	}
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref1, ref2}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref1, ref2, indexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}

	filter := EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addrA)},
		Topics:    [][]common.Hash{{topicA}},
	}
	covered, err := mgr.EventLogRangeCoveredForFilter(1, 2, filter)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCoveredForFilter with global index = %v/%v, want true/nil", covered, err)
	}
	var rows []EventLog
	if err := mgr.IterateEventLogs(1, 2, filter, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs with global index: %v", err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 1 || !bytes.Equal(rows[0].Log.GetData(), []byte{0x01}) {
		t.Fatalf("indexed rows = %+v, want only block1", rows)
	}
}

func TestEventLogManagerUsesAdjacentGlobalIndexesToSkipUnrelatedSegments(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addrA := eventLogTestAddress(0x52)
	addrB := eventLogTestAddress(0x62)
	topicA := common.Hash{0xa7}
	topicB := common.Hash{0xb8}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x01}},
	})
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: addrB, Topics: [][]byte{topicB[:]}, Data: []byte{0x02}},
	})
	block3, infos3 := eventLogTestBlock(t, 3, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x03}},
	})
	for _, block := range []*coretypes.Block{block1, block2, block3} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 1: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 2, infos2); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 2: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 3, infos3); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 3: %v", err)
	}
	ref1, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 1: %v", err)
	}
	ref2, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-2-2.seg", 2, 2)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 2: %v", err)
	}
	ref3, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-3-3.seg", 3, 3)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 3: %v", err)
	}
	indexRef1, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref1}, "log/event-log-index-1-1.idx")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments 1: %v", err)
	}
	indexRef2, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref2, ref3}, "log/event-log-index-2-3.idx")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments 2-3: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref1, ref2, ref3, indexRef1, indexRef2})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	covered, err := mgr.EventLogIndexedRangeCovered(1, 3)
	if err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered adjacent indexes = %v/%v, want true/nil", covered, err)
	}
	filter := EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addrA)},
		Topics:    [][]common.Hash{{topicA}},
	}
	covered, err = mgr.EventLogRangeCoveredForFilter(1, 3, filter)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCoveredForFilter adjacent indexes = %v/%v, want true/nil", covered, err)
	}
	var rows []EventLog
	if err := mgr.IterateEventLogs(1, 3, filter, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs adjacent indexes: %v", err)
	}
	if len(rows) != 2 || rows[0].BlockNum != 1 || rows[1].BlockNum != 3 ||
		!bytes.Equal(rows[0].Log.GetData(), []byte{0x01}) || !bytes.Equal(rows[1].Log.GetData(), []byte{0x03}) {
		t.Fatalf("indexed rows = %+v, want block1 and block3", rows)
	}
}

func TestBuildEventLogIndexSegmentWithOptionsUsesETLScratch(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "snapshot")
	db := rawdb.NewMemoryChainDB()
	addrA := eventLogTestAddress(0x62)
	addrB := eventLogTestAddress(0x63)
	topicA := common.Hash{0x62}
	topicB := common.Hash{0x63}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addrA, Topics: [][]byte{topicA[:]}, Data: []byte{0x01}},
	})
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: addrB, Topics: [][]byte{topicB[:]}, Data: []byte{0x02}},
	})
	for _, block := range []*coretypes.Block{block1, block2} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 1: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 2, infos2); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 2: %v", err)
	}
	ref1, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 1: %v", err)
	}
	ref2, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-2-2.seg", 2, 2)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 2: %v", err)
	}

	etlTemp := filepath.Join(root, "etl-index-scratch")
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegmentsWithOptions(dir, []SegmentRef{ref1, ref2}, "", RestoreETLOptions{
		TempDir:     etlTemp,
		BufferLimit: 1,
	})
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegmentsWithOptions: %v", err)
	}
	if _, err := os.Stat(etlTemp); err != nil {
		t.Fatalf("ETL temp parent stat: %v", err)
	}
	if err := CheckEventLogIndexSegment(dir, indexRef); err != nil {
		t.Fatalf("CheckEventLogIndexSegment: %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, []SegmentRef{ref1, ref2}); err != nil {
		t.Fatalf("verifyEventLogIndexSegmentAgainstEventLogs: %v", err)
	}
	index, err := OpenEventLogIndexSegment(dir, indexRef)
	if err != nil {
		t.Fatalf("OpenEventLogIndexSegment: %v", err)
	}
	defer index.Close()
	starts, used, err := index.CandidateSegmentStarts(EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addrB)},
		Topics:    [][]common.Hash{{topicB}},
	})
	if err != nil {
		t.Fatalf("CandidateSegmentStarts: %v", err)
	}
	if !used || len(starts) != 1 || starts[0] != ref2.FromTxNum {
		t.Fatalf("CandidateSegmentStarts = %v used=%v, want [%d]/true", starts, used, ref2.FromTxNum)
	}
}

func TestVerifyEventLogIndexSegmentAgainstEventLogsRejectsEventChecksumMismatch(t *testing.T) {
	dir := t.TempDir()
	ref := writeVerifiableEventLogSegment(t, dir, 1, 1)
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	ref.Checksum = badSnapshotChecksum()

	err = verifyEventLogIndexSegmentAgainstEventLogs(dir, indexRef, []SegmentRef{ref})
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("verifyEventLogIndexSegmentAgainstEventLogs err = %v, want checksum mismatch", err)
	}
}

func TestBuildEventLogIndexRejectsEventChecksumMismatch(t *testing.T) {
	dir := t.TempDir()
	ref := writeVerifiableEventLogSegment(t, dir, 1, 1)
	ref.Checksum = badSnapshotChecksum()

	_, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref}, "log/index-source-check.idx")
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments error = %v, want checksum mismatch", err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "log/index-source-check-*"))
	if err != nil {
		t.Fatalf("Glob index outputs: %v", err)
	}
	if len(files) != 0 {
		t.Fatalf("index outputs = %v, want none", files)
	}
}

func TestEventLogIndexBuildRejectsGappedSegments(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x71)
	topic := common.Hash{0x77}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x01}},
	})
	block3, infos3 := eventLogTestBlock(t, 3, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x03}},
	})
	for _, block := range []*coretypes.Block{block1, block3} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 1: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 3, infos3); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 3: %v", err)
	}
	ref1, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 1: %v", err)
	}
	ref3, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-3-3.seg", 3, 3)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 3: %v", err)
	}
	if _, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref1, ref3}, "log/event-log-index-1-3.idx"); err == nil {
		t.Fatal("BuildEventLogIndexSegmentFromEventLogSegments accepted gapped event-log coverage")
	}
}

func TestEventLogSegmentTopicLookupSkipsNonCandidatePayloads(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x33)
	topicA := common.Hash{0xaa}
	topicB := common.Hash{0xbb}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topicA[:]}, Data: []byte{0x01}},
		{Address: addr, Topics: [][]byte{topicB[:]}, Data: []byte{0x02}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	ref := result.Segments[0]
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	firstEntry, err := readEventLogIndexEntryAt(seg.file, eventLogIndexEntryOffset(seg.header, 0))
	if err != nil {
		t.Fatalf("read first index entry: %v", err)
	}
	if err := seg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := file.WriteAt(bytes.Repeat([]byte{0xff}, int(firstEntry.length)), int64(firstEntry.offset)); err != nil {
		_ = file.Close()
		t.Fatalf("corrupt first payload: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close corrupting file: %v", err)
	}

	seg, err = OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment after corruption: %v", err)
	}
	defer seg.Close()
	var rows []EventLog
	if err := seg.IterateLogs(1, 1, EventLogFilter{Topics: [][]common.Hash{{topicB}}}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateLogs with topic lookup: %v", err)
	}
	if len(rows) != 1 || !bytes.Equal(rows[0].Log.GetData(), []byte{0x02}) {
		t.Fatalf("topic lookup rows = %+v, want only topicB row", rows)
	}
}

func TestEventLogSegmentIterateRejectsPayloadAddressMismatch(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x34)
	otherAddr := eventLogTestAddress(0x35)
	topic := common.Hash{0xbc}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x03}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	ref := result.Segments[0]
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	entry, err := readEventLogIndexEntryAt(seg.file, eventLogIndexEntryOffset(seg.header, 0))
	if err != nil {
		_ = seg.Close()
		t.Fatalf("read index entry: %v", err)
	}
	if err := seg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	corruptPayload, err := proto.Marshal(&corepb.TransactionInfo_Log{
		Address: otherAddr,
		Topics:  [][]byte{topic[:]},
		Data:    []byte{0x03},
	})
	if err != nil {
		t.Fatalf("marshal corrupt payload: %v", err)
	}
	if uint64(len(corruptPayload)) != entry.length {
		t.Fatalf("corrupt payload length = %d, want existing payload length %d", len(corruptPayload), entry.length)
	}
	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := file.WriteAt(corruptPayload, int64(entry.offset)); err != nil {
		_ = file.Close()
		t.Fatalf("write corrupt payload: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close corrupting file: %v", err)
	}

	seg, err = OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment after corruption: %v", err)
	}
	defer seg.Close()
	err = seg.IterateLogs(1, 1, EventLogFilter{Topics: [][]common.Hash{{topic}}}, func(EventLog) (bool, error) {
		t.Fatal("callback called for address-mismatched event-log payload")
		return true, nil
	})
	if err == nil || !strings.Contains(err.Error(), "does not match payload address") {
		t.Fatalf("IterateLogs address mismatch error = %v, want payload address mismatch", err)
	}
}

func TestEventLogSegmentRejectsMalformedTopicPayload(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x36)
	topic := common.Hash{0xbe}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x04}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	ref := eventLogSegmentRefForTest(t, result.Segments)
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	entry, err := readEventLogIndexEntryAt(seg.file, eventLogIndexEntryOffset(seg.header, 0))
	if err != nil {
		_ = seg.Close()
		t.Fatalf("read index entry: %v", err)
	}
	if err := seg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	corruptPayload, err := proto.Marshal(&corepb.TransactionInfo_Log{
		Address: addr,
		Topics:  [][]byte{{0x01}},
		Data:    bytes.Repeat([]byte{0x44}, 32),
	})
	if err != nil {
		t.Fatalf("marshal corrupt payload: %v", err)
	}
	if uint64(len(corruptPayload)) != entry.length {
		t.Fatalf("corrupt payload length = %d, want existing payload length %d", len(corruptPayload), entry.length)
	}
	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := file.WriteAt(corruptPayload, int64(entry.offset)); err != nil {
		_ = file.Close()
		t.Fatalf("write corrupt payload: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close corrupting file: %v", err)
	}
	ref = refreshEventLogSegmentMetadata(t, dir, ref)
	if err := CheckEventLogSegment(dir, ref); err == nil || !strings.Contains(err.Error(), "topic 0 length 1") {
		t.Fatalf("CheckEventLogSegment malformed topic = %v, want topic length error", err)
	}

	seg, err = OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment after corruption: %v", err)
	}
	defer seg.Close()
	err = seg.IterateLogs(1, 1, EventLogFilter{}, func(EventLog) (bool, error) {
		t.Fatal("callback called for malformed-topic event-log payload")
		return true, nil
	})
	if err == nil || !strings.Contains(err.Error(), "topic 0 length 1") {
		t.Fatalf("IterateLogs malformed topic = %v, want topic length error", err)
	}
}

func TestEventLogSegmentIterateRejectsEmptyPayloadEntry(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x37)
	topic := common.Hash{0xbf}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x05}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	ref := eventLogSegmentRefForTest(t, result.Segments)
	rewriteEventLogIndexEntry(t, dir, ref, 0, func(_ eventLogHeader, entry *eventLogIndexEntry) {
		entry.length = 0
	})
	ref = refreshEventLogSegmentMetadata(t, dir, ref)
	if err := CheckEventLogSegment(dir, ref); err == nil || !strings.Contains(err.Error(), "empty payload") {
		t.Fatalf("CheckEventLogSegment empty payload = %v, want empty-payload error", err)
	}

	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment after corruption: %v", err)
	}
	defer seg.Close()
	err = seg.IterateLogs(1, 1, EventLogFilter{}, func(EventLog) (bool, error) {
		t.Fatal("callback called for empty event-log payload")
		return true, nil
	})
	if err == nil || !strings.Contains(err.Error(), "empty payload") {
		t.Fatalf("IterateLogs empty payload = %v, want empty-payload error", err)
	}
}

func TestEventLogSegmentIterateRejectsPayloadOutsidePayloadSection(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x38)
	topic := common.Hash{0xc0}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x06}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	ref := eventLogSegmentRefForTest(t, result.Segments)
	rewriteEventLogIndexEntry(t, dir, ref, 0, func(header eventLogHeader, entry *eventLogIndexEntry) {
		entry.offset = header.addressIndexOffset
		entry.length = 1
	})
	ref = refreshEventLogSegmentMetadata(t, dir, ref)
	if err := CheckEventLogSegment(dir, ref); err == nil || !strings.Contains(err.Error(), "outside payload section") {
		t.Fatalf("CheckEventLogSegment outside payload = %v, want payload-section error", err)
	}

	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment after corruption: %v", err)
	}
	defer seg.Close()
	err = seg.IterateLogs(1, 1, EventLogFilter{}, func(EventLog) (bool, error) {
		t.Fatal("callback called for out-of-section event-log payload")
		return true, nil
	})
	if err == nil || !strings.Contains(err.Error(), "outside payload section") {
		t.Fatalf("IterateLogs outside payload = %v, want payload-section error", err)
	}
}

func TestEventLogSegmentIterateRejectsStaleTopicLookupPosting(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x36)
	topicA := common.Hash{0xbd}
	topicB := common.Hash{0xbe}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topicA[:]}, Data: []byte{0x04}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	ref := result.Segments[0]
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment: %v", err)
	}
	entry, err := readEventLogIndexEntryAt(seg.file, eventLogIndexEntryOffset(seg.header, 0))
	if err != nil {
		_ = seg.Close()
		t.Fatalf("read index entry: %v", err)
	}
	if err := seg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	corruptPayload, err := proto.Marshal(&corepb.TransactionInfo_Log{
		Address: addr,
		Topics:  [][]byte{topicB[:]},
		Data:    []byte{0x04},
	})
	if err != nil {
		t.Fatalf("marshal corrupt payload: %v", err)
	}
	if uint64(len(corruptPayload)) != entry.length {
		t.Fatalf("corrupt payload length = %d, want existing payload length %d", len(corruptPayload), entry.length)
	}
	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := file.WriteAt(corruptPayload, int64(entry.offset)); err != nil {
		_ = file.Close()
		t.Fatalf("write corrupt payload: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close corrupting file: %v", err)
	}

	seg, err = OpenEventLogSegment(dir, ref)
	if err != nil {
		t.Fatalf("OpenEventLogSegment after corruption: %v", err)
	}
	defer seg.Close()
	err = seg.IterateLogs(1, 1, EventLogFilter{Topics: [][]common.Hash{{topicA}}}, func(EventLog) (bool, error) {
		t.Fatal("callback called for topic-mismatched event-log payload")
		return true, nil
	})
	if err == nil || !strings.Contains(err.Error(), "topics do not match topic filter") {
		t.Fatalf("IterateLogs stale topic posting error = %v, want topic lookup mismatch", err)
	}
}

func TestEventLogRangeCoveredRequiresReadableSegments(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x44)
	topic := common.Hash{0xcc}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x04}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	if len(result.Segments) != 2 {
		t.Fatalf("BuildEventLogs segments = %d, want event-log and event-log-index", len(result.Segments))
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	covered, err := mgr.EventLogRangeCovered(1, 1)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCovered before removal = %v, %v; want true, nil", covered, err)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(1, 1)
	if err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered before removal = %v, %v; want true, nil", covered, err)
	}
	var eventRef, indexRef SegmentRef
	for _, ref := range result.Segments {
		switch ref.Kind {
		case SegmentEventLog:
			eventRef = ref
		case SegmentEventLogIndex:
			indexRef = ref
		}
	}
	if err := os.Remove(filepath.Join(dir, indexRef.Path)); err != nil {
		t.Fatalf("Remove event-log-index segment: %v", err)
	}
	covered, err = mgr.EventLogRangeCovered(1, 1)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCovered after index removal = %v, %v; want true, nil", covered, err)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(1, 1)
	if err == nil || covered {
		t.Fatalf("EventLogIndexedRangeCovered after index removal = %v, %v; want false, error", covered, err)
	}
	if err := os.Remove(filepath.Join(dir, eventRef.Path)); err != nil {
		t.Fatalf("Remove segment: %v", err)
	}
	covered, err = mgr.EventLogRangeCovered(1, 1)
	if err == nil || covered {
		t.Fatalf("EventLogRangeCovered after removal = %v, %v; want false, error", covered, err)
	}
}

func TestCheckEventLogSegmentRejectsMissingAddressLookupKey(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x4a)
	topic := common.Hash{0xda}
	block, infos := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x0a}},
	})
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	ref, err := BuildEventLogSegmentFromChain(db, dir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	zeroEventLogLookupCount(t, dir, ref, "address")
	ref = refreshEventLogSegmentMetadata(t, dir, ref)
	if err := CheckEventLogSegment(dir, ref); err == nil || !strings.Contains(err.Error(), "address lookup keys 0, want 1") {
		t.Fatalf("CheckEventLogSegment missing address lookup = %v, want missing-key error", err)
	}
}

func TestCheckEventLogSegmentRejectsMissingTopicLookupKey(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x4b)
	topic := common.Hash{0xdb}
	block, infos := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x0b}},
	})
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	ref, err := BuildEventLogSegmentFromChain(db, dir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	zeroEventLogLookupCount(t, dir, ref, "topic")
	ref = refreshEventLogSegmentMetadata(t, dir, ref)
	if err := CheckEventLogSegment(dir, ref); err == nil || !strings.Contains(err.Error(), "topic lookup keys 0, want 1") {
		t.Fatalf("CheckEventLogSegment missing topic lookup = %v, want missing-key error", err)
	}
}

func TestManagerIterateCoveredEventLogsRejectsPartialCoverage(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x49)
	topic := common.Hash{0xd1}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x09}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	ref, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}

	covered, err := mgr.IterateCoveredEventLogs(1, 2, EventLogFilter{}, func(EventLog) (bool, error) {
		t.Fatal("callback called for partially covered event-log range")
		return true, nil
	})
	if err != nil || covered {
		t.Fatalf("IterateCoveredEventLogs partial coverage = %v/%v, want false/nil", covered, err)
	}

	var rows []EventLog
	covered, err = mgr.IterateCoveredEventLogs(1, 1, EventLogFilter{}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	})
	if err != nil || !covered {
		t.Fatalf("IterateCoveredEventLogs covered range = %v/%v, want true/nil", covered, err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 1 || !bytes.Equal(rows[0].Log.GetData(), []byte{0x09}) {
		t.Fatalf("covered rows = %+v, want block1 data 0x09", rows)
	}
}

func TestEventLogIndexedRangeCoveredRejectsStaleIndexPostings(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x45)
	topic := common.Hash{0xcd}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x05}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	eventRef, err := BuildEventLogSegmentFromChain(db, dir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	badIndexRef, err := writeEventLogIndexSegment(dir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: 1,
		ToTxNum:   1,
		Path:      "log/event-log-index-empty-1-1.idx",
	}, nil, nil)
	if err != nil {
		t.Fatalf("writeEventLogIndexSegment empty: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{eventRef, badIndexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	if _, err := VerifyManifestFiles(dir, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err == nil || !strings.Contains(err.Error(), "event-log-index") {
		t.Fatalf("VerifyManifestFiles stale event-log-index = %v, want semantic index error", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	covered, err := mgr.EventLogRangeCovered(1, 1)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCovered = %v/%v, want true/nil", covered, err)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(1, 1)
	if err == nil || covered {
		t.Fatalf("EventLogIndexedRangeCovered stale index = %v/%v, want false/error", covered, err)
	}
}

func TestEventLogRangeCoveredForFilterRejectsStaleEmptyIndex(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x46)
	topic := common.Hash{0xce}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x06}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	eventRef, err := BuildEventLogSegmentFromChain(db, dir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	badIndexRef, err := writeEventLogIndexSegment(dir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: 1,
		ToTxNum:   1,
		Path:      "log/event-log-index-empty-filter-1-1.idx",
	}, nil, nil)
	if err != nil {
		t.Fatalf("writeEventLogIndexSegment empty: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{eventRef, badIndexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	covered, err := mgr.EventLogRangeCoveredForFilter(1, 1, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addr)},
		Topics:    [][]common.Hash{{topic}},
	})
	if err == nil || covered || !strings.Contains(err.Error(), "lookup keys") {
		t.Fatalf("EventLogRangeCoveredForFilter stale empty index = %v/%v, want false/verification error", covered, err)
	}
	seen := 0
	covered, err = mgr.IterateCoveredEventLogs(1, 1, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addr)},
		Topics:    [][]common.Hash{{topic}},
	}, func(EventLog) (bool, error) {
		seen++
		return true, nil
	})
	if err == nil || covered || seen != 0 {
		t.Fatalf("IterateCoveredEventLogs stale empty index = covered %v rows %d err %v, want false/0/error", covered, seen, err)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(1, 1)
	if err == nil || covered {
		t.Fatalf("EventLogIndexedRangeCovered stale empty index = %v/%v, want false/error", covered, err)
	}
}

func TestManagerIterateCoveredEventLogsRejectsStaleSegmentLookup(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x4c)
	topic := common.Hash{0xdc}
	block, infos := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x0c}},
	})
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := NewAggregator(dir).BuildEventLogs(db, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	var eventRef, indexRef SegmentRef
	for _, ref := range result.Segments {
		switch ref.Kind {
		case SegmentEventLog:
			eventRef = ref
		case SegmentEventLogIndex:
			indexRef = ref
		}
	}
	zeroEventLogLookupCount(t, dir, eventRef, "address")
	eventRef = refreshEventLogSegmentMetadata(t, dir, eventRef)
	if err := CheckEventLogSegment(dir, eventRef); err == nil || !strings.Contains(err.Error(), "address lookup keys 0, want 1") {
		t.Fatalf("CheckEventLogSegment stale address lookup = %v, want lookup coverage error", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{eventRef, indexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	var rows []EventLog
	covered, err := mgr.IterateCoveredEventLogs(1, 1, EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addr)},
		Topics:    [][]common.Hash{{topic}},
	}, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	})
	if err == nil || covered {
		t.Fatalf("IterateCoveredEventLogs stale segment lookup = covered %v err %v, want false/error", covered, err)
	}
	if len(rows) != 0 {
		t.Fatalf("IterateCoveredEventLogs stale segment lookup rows = %+v, want none", rows)
	}
}

func TestManagerIterateCoveredEventLogsRejectsStaleGlobalAndSegmentLookups(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x4d)
	topic := common.Hash{0xdd}
	block, infos := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x0d}},
	})
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	eventRef, err := BuildEventLogSegmentFromChain(db, dir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	zeroEventLogLookupCount(t, dir, eventRef, "address")
	eventRef = refreshEventLogSegmentMetadata(t, dir, eventRef)
	badIndexRef, err := writeEventLogIndexSegment(dir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: 1,
		ToTxNum:   1,
		Path:      "log/event-log-index-empty-combined-1-1.idx",
	}, nil, nil)
	if err != nil {
		t.Fatalf("writeEventLogIndexSegment empty: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{eventRef, badIndexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	filter := EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addr)},
		Topics:    [][]common.Hash{{topic}},
	}
	covered, err := mgr.EventLogRangeCoveredForFilter(1, 1, filter)
	if err == nil || covered || !strings.Contains(err.Error(), "lookup keys") {
		t.Fatalf("EventLogRangeCoveredForFilter combined stale lookup = %v/%v, want false/verification error", covered, err)
	}
	var rows []EventLog
	covered, err = mgr.IterateCoveredEventLogs(1, 1, filter, func(row EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	})
	if err == nil || covered {
		t.Fatalf("IterateCoveredEventLogs combined stale lookup = covered %v err %v, want false/error", covered, err)
	}
	if len(rows) != 0 {
		t.Fatalf("IterateCoveredEventLogs combined stale lookup rows = %+v, want none", rows)
	}
}

func TestEventLogRangeCoveredForFilterRejectsMissingNonCandidateCompanion(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x48)
	otherAddr := eventLogTestAddress(0x49)
	topic := common.Hash{0xd0}
	otherTopic := common.Hash{0xd1}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x08}},
	})
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: otherAddr, Topics: [][]byte{otherTopic[:]}, Data: []byte{0x09}},
	})
	if err := rawdb.WriteBlock(db, block1); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteBlock(db, block2); err != nil {
		t.Fatalf("WriteBlock block2: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 2, infos2); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock block2: %v", err)
	}
	ref1, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 1: %v", err)
	}
	ref2, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-2-2.seg", 2, 2)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 2: %v", err)
	}
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref1, ref2}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, ref2.Path)); err != nil {
		t.Fatalf("remove non-candidate event-log segment: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref1, ref2, indexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	filter := EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addr)},
		Topics:    [][]common.Hash{{topic}},
	}
	covered, err := mgr.EventLogRangeCoveredForFilter(1, 2, filter)
	if err == nil || !errors.Is(err, os.ErrNotExist) || covered {
		t.Fatalf("EventLogRangeCoveredForFilter missing non-candidate = %v/%v, want false/not-exist error", covered, err)
	}
	seen := 0
	if err := mgr.IterateEventLogs(1, 2, filter, func(EventLog) (bool, error) {
		seen++
		return true, nil
	}); err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("IterateEventLogs missing non-candidate = %v, want not-exist error", err)
	}
	if seen != 0 {
		t.Fatalf("IterateEventLogs rows = %d, want no rows before verification", seen)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(1, 2)
	if err == nil || !errors.Is(err, os.ErrNotExist) || covered {
		t.Fatalf("EventLogIndexedRangeCovered missing non-candidate = %v/%v, want false/not-exist error", covered, err)
	}
}

func TestEventLogIndexedRangeCoveredRejectsPartialIndex(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryChainDB()
	addr := eventLogTestAddress(0x47)
	topic := common.Hash{0xcf}
	block1, infos1 := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x07}},
	})
	block2, infos2 := eventLogTestBlock(t, 2, []*corepb.TransactionInfo_Log{
		{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{0x08}},
	})
	for _, block := range []*coretypes.Block{block1, block2} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos1); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 1: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 2, infos2); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock 2: %v", err)
	}
	ref1, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 1: %v", err)
	}
	ref2, err := BuildEventLogSegmentFromChain(db, dir, "log/event-log-2-2.seg", 2, 2)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain 2: %v", err)
	}
	badIndexRef, err := writeEventLogIndexSegment(dir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: 1,
		ToTxNum:   2,
		Path:      "log/event-log-index-missing-candidate-1-2.idx",
	}, map[string][]uint64{
		string(eventLogAddressLookupKey(common.BytesToAddress(addr))): {1},
	}, map[string][]uint64{
		string(eventLogTopicLookupKey(0, topic)): {1},
	})
	if err != nil {
		t.Fatalf("writeEventLogIndexSegment partial: %v", err)
	}
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref1, ref2, badIndexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	filter := EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(addr)},
		Topics:    [][]common.Hash{{topic}},
	}
	covered, err := mgr.EventLogRangeCoveredForFilter(1, 2, filter)
	if err == nil || covered || !strings.Contains(err.Error(), "want [1 2]") {
		t.Fatalf("EventLogRangeCoveredForFilter partial index = %v/%v, want false/verification error", covered, err)
	}
	coveredRows := 0
	covered, err = mgr.IterateCoveredEventLogs(1, 2, filter, func(EventLog) (bool, error) {
		coveredRows++
		return true, nil
	})
	if err == nil || covered || coveredRows != 0 {
		t.Fatalf("IterateCoveredEventLogs partial index = covered %v rows %d err %v, want false/0/error", covered, coveredRows, err)
	}
	seen := 0
	if err := mgr.IterateEventLogs(1, 2, filter, func(EventLog) (bool, error) {
		seen++
		return true, nil
	}); err == nil {
		t.Fatal("IterateEventLogs partial index unexpectedly fell back")
	}
	if seen != 0 {
		t.Fatalf("IterateEventLogs rows = %d, want none before verification", seen)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(1, 2)
	if err == nil || covered {
		t.Fatalf("EventLogIndexedRangeCovered partial index = %v/%v, want false/error", covered, err)
	}
}

func TestEventLogSegmentBuildRejectsMissingBlock(t *testing.T) {
	_, err := BuildEventLogSegmentFromChain(rawdb.NewMemoryChainDB(), t.TempDir(), "", 1, 1)
	if err == nil {
		t.Fatal("BuildEventLogSegmentFromChain accepted missing block")
	}
}

func TestEventLogSegmentBuildRejectsMissingTransactionInfoCoverage(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	block, _ := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{{
		Address: eventLogTestAddress(0x91),
		Data:    []byte{0x01},
	}})
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if _, err := BuildEventLogSegmentFromChain(db, t.TempDir(), "", 1, 1); err == nil {
		t.Fatal("BuildEventLogSegmentFromChain accepted a tx-bearing block without TransactionInfo coverage")
	}
}

func TestEventLogSegmentBuildRejectsMismatchedTransactionInfo(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	block, infos := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{{
		Address: eventLogTestAddress(0x92),
		Data:    []byte{0x02},
	}})
	infos[0].Id = bytes.Repeat([]byte{0xee}, common.HashLength)
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 1, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	if _, err := BuildEventLogSegmentFromChain(db, t.TempDir(), "", 1, 1); err == nil {
		t.Fatal("BuildEventLogSegmentFromChain accepted mismatched TransactionInfo id")
	}
}

func TestEventLogSegmentBuildRejectsMismatchedTransactionInfoBlockNumber(t *testing.T) {
	hot := rawdb.NewMemoryDatabase()
	block, infos := eventLogTestBlock(t, 1, []*corepb.TransactionInfo_Log{{
		Address: eventLogTestAddress(0x93),
		Data:    []byte{0x03},
	}})
	infos[0].BlockNumber = 2
	if err := rawdb.WriteBlock(hot, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	db := rawdb.NewChainDB(hot, eventLogTestAncientWithTxInfos(t, 1, &corepb.TransactionRet{
		BlockNumber:     1,
		Transactioninfo: infos,
	}))
	if _, err := BuildEventLogSegmentFromChain(db, t.TempDir(), "", 1, 1); err == nil || !strings.Contains(err.Error(), "transaction info block number 2") {
		t.Fatalf("BuildEventLogSegmentFromChain error = %v, want block number mismatch", err)
	}
}

type eventLogTestAncient struct {
	rows map[string]map[uint64][]byte
}

func eventLogTestAncientWithTxInfos(t *testing.T, blockNum uint64, ret *corepb.TransactionRet) eventLogTestAncient {
	t.Helper()
	data, err := proto.Marshal(ret)
	if err != nil {
		t.Fatalf("marshal ancient TransactionRet: %v", err)
	}
	return eventLogTestAncient{rows: map[string]map[uint64][]byte{
		rawdb.AncientTxInfosTable: {blockNum: data},
	}}
}

func (a eventLogTestAncient) Ancient(kind string, number uint64) ([]byte, error) {
	if rows := a.rows[kind]; rows != nil {
		if data, ok := rows[number]; ok {
			return append([]byte(nil), data...), nil
		}
	}
	return nil, rawdb.ErrNotInAncient
}

func (a eventLogTestAncient) AncientRange(kind string, start, count, maxBytes uint64) ([][]byte, error) {
	if count == 0 {
		return nil, nil
	}
	out := make([][]byte, 0, count)
	var total uint64
	for i := uint64(0); i < count; i++ {
		data, err := a.Ancient(kind, start+i)
		if err != nil {
			if len(out) != 0 && err == rawdb.ErrNotInAncient {
				break
			}
			return nil, err
		}
		if maxBytes > 0 && len(out) != 0 && total+uint64(len(data)) > maxBytes {
			break
		}
		out = append(out, data)
		total += uint64(len(data))
	}
	if len(out) == 0 {
		return nil, rawdb.ErrNotInAncient
	}
	return out, nil
}

func (a eventLogTestAncient) AncientCount(kind string) (uint64, error) {
	rows := a.rows[kind]
	var max uint64
	for number := range rows {
		if number+1 > max {
			max = number + 1
		}
	}
	return max, nil
}

func (a eventLogTestAncient) HasAncient(kind string, number uint64) (bool, error) {
	rows := a.rows[kind]
	_, ok := rows[number]
	return ok, nil
}

func eventLogTestBlock(t testing.TB, number uint64, logs []*corepb.TransactionInfo_Log) (*coretypes.Block, []*corepb.TransactionInfo) {
	t.Helper()
	txPB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  int64(10_000 + number),
			Expiration: int64(20_000 + number),
			Data:       []byte{byte(number)},
		},
	}
	tx := coretypes.NewTransactionFromPB(txPB)
	info := &corepb.TransactionInfo{
		Id:             append([]byte(nil), tx.Hash().Bytes()...),
		BlockNumber:    int64(number),
		BlockTimeStamp: int64(30_000 + number),
		Log:            logs,
	}
	block := coretypes.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(number),
				Timestamp: int64(30_000 + number),
			},
		},
		Transactions: []*corepb.Transaction{txPB},
	})
	return block, []*corepb.TransactionInfo{info}
}

func eventLogTestAddress(seed byte) []byte {
	out := make([]byte, common.AccountIDLength)
	for i := range out {
		out[i] = seed + byte(i)
	}
	return out
}

func eventLogSegmentRefForTest(t *testing.T, refs []SegmentRef) SegmentRef {
	t.Helper()
	for _, ref := range refs {
		if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog {
			return ref
		}
	}
	t.Fatalf("event-log segment not found in refs %+v", refs)
	return SegmentRef{}
}

func rewriteEventLogIndexEntry(t *testing.T, dir string, ref SegmentRef, index uint64, mutate func(eventLogHeader, *eventLogIndexEntry)) eventLogIndexEntry {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer file.Close()
	header, err := readEventLogHeader(file)
	if err != nil {
		t.Fatalf("readEventLogHeader: %v", err)
	}
	if index >= header.rowCount {
		t.Fatalf("event-log entry index %d outside row count %d", index, header.rowCount)
	}
	offset := eventLogIndexEntryOffset(header, index)
	entry, err := readEventLogIndexEntryAt(file, offset)
	if err != nil {
		t.Fatalf("readEventLogIndexEntryAt: %v", err)
	}
	mutate(header, &entry)
	if err := writeEventLogIndexEntryAt(file, offset, entry); err != nil {
		t.Fatalf("writeEventLogIndexEntryAt: %v", err)
	}
	return entry
}

func zeroEventLogLookupCount(t *testing.T, dir string, ref SegmentRef, lookup string) {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(dir, ref.Path), os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer file.Close()
	header, err := readEventLogHeader(file)
	if err != nil {
		t.Fatalf("readEventLogHeader: %v", err)
	}
	var offset uint64
	switch lookup {
	case "address":
		offset = header.addressIndexOffset
	case "topic":
		offset = header.topicIndexOffset
	default:
		t.Fatalf("unknown event-log lookup %q", lookup)
	}
	if _, err := file.WriteAt(make([]byte, 8), int64(offset)); err != nil {
		t.Fatalf("zero %s lookup count: %v", lookup, err)
	}
}

func refreshEventLogSegmentMetadata(t *testing.T, dir string, ref SegmentRef) SegmentRef {
	t.Helper()
	size, checksum, err := stateDomainChangeBinaryFileMetadata(filepath.Join(dir, ref.Path))
	if err != nil {
		t.Fatalf("refresh segment metadata: %v", err)
	}
	ref.Size = size
	ref.Checksum = checksum
	return ref
}

func TestIterateCoveredEventLogsUncoveredTailSkipsCheckEventLogSegment(t *testing.T) {
	dir := t.TempDir()
	ref := SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLog,
		FromTxNum: 1,
		ToTxNum:   2,
		Path:      "log/event-log-1-2.seg",
	}
	indexRef := SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: 1,
		ToTxNum:   2,
		Path:      "log/event-log-index-1-2.idx",
	}
	// Publish a manifest covering only [1, 2] without creating the files on disk.
	// Any query straddling [1, 3] must return covered=false, err=nil purely from
	// manifest coverage without opening the index or running CheckEventLogSegment.
	if err := PublishManifest(dir, NewManifest(0, 0, []SegmentRef{ref, indexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	filters := []EventLogFilter{
		{},
		{Addresses: []common.Address{{0x41, 0x01}}},
		{Topics: [][]common.Hash{{{0xaa}}}},
	}
	for i, filter := range filters {
		covered, err := mgr.IterateCoveredEventLogs(1, 3, filter, func(EventLog) (bool, error) {
			t.Fatalf("case %d: unexpected callback on uncovered range", i)
			return false, nil
		})
		if err != nil || covered {
			t.Fatalf("case %d: IterateCoveredEventLogs(1, 3) = (%v, %v), want (false, nil)", i, covered, err)
		}
		covered, err = mgr.EventLogRangeCoveredForFilter(1, 3, filter)
		if err != nil || covered {
			t.Fatalf("case %d: EventLogRangeCoveredForFilter(1, 3) = (%v, %v), want (false, nil)", i, covered, err)
		}
	}
}
