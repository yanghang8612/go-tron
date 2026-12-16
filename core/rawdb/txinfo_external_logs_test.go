package rawdb

import (
	"bytes"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestTransactionInfoExternalLogsRoundTripThroughChainDB(t *testing.T) {
	block, txHashes := testChainDBEventLogBlockWithTransactions(7, 2)
	address0 := testChainDBEventLogAddress(0x31)
	address1 := testChainDBEventLogAddress(0x32)
	topic0 := common.Hash{0x41}
	topic1 := common.Hash{0x42}
	log0 := &corepb.TransactionInfo_Log{Address: []byte{0x31}, Topics: [][]byte{topic0[:]}, Data: bytes.Repeat([]byte{0xaa}, 512)}
	log1 := &corepb.TransactionInfo_Log{Address: []byte{0x32}, Topics: [][]byte{topic1[:]}, Data: bytes.Repeat([]byte{0xbb}, 512)}
	infos := []*corepb.TransactionInfo{
		{Id: txHashes[0][:], BlockNumber: 7, Fee: 11, Log: []*corepb.TransactionInfo_Log{log0}},
		{Id: txHashes[1][:], BlockNumber: 7, Fee: 22, Log: []*corepb.TransactionInfo_Log{log1}},
	}
	encoded, err := marshalTransactionInfosByBlock(7, infos, block.Timestamp())
	if err != nil {
		t.Fatal(err)
	}
	external, removed, err := ExternalizeTransactionInfoLogs(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if removed == 0 || len(external) >= len(encoded) {
		t.Fatalf("externalized bytes=%d original=%d removed=%d, want smaller", len(external), len(encoded), removed)
	}

	db := NewMemoryDatabase()
	if err := WriteBlock(db, block); err != nil {
		t.Fatal(err)
	}
	if err := WriteTransactionInfosRaw(db, block.Number(), external); err != nil {
		t.Fatal(err)
	}
	cdb := NewChainDB(db, NoopAncient{})
	cdb.SetEventLogReader(&recordingCoveredEventLogReader{
		covered: true,
		rows: []EventLog{
			{BlockNum: 7, TxIndex: 0, LogIndex: 0, TxHash: txHashes[0], BlockHash: block.Hash(), Address: address0, Log: proto.Clone(log0).(*corepb.TransactionInfo_Log)},
			{BlockNum: 7, TxIndex: 1, LogIndex: 1, TxHash: txHashes[1], BlockHash: block.Hash(), Address: address1, Log: proto.Clone(log1).(*corepb.TransactionInfo_Log)},
		},
	})

	got, ok, err := ReadTransactionInfosByBlockStrict(cdb, 7)
	if err != nil || !ok || len(got) != 2 {
		t.Fatalf("ReadTransactionInfosByBlockStrict = %+v/%v/%v", got, ok, err)
	}
	if got[0].Fee != 11 || got[1].Fee != 22 || len(got[0].Log) != 1 || len(got[1].Log) != 1 || !proto.Equal(got[0].Log[0], log0) || !proto.Equal(got[1].Log[0], log1) {
		t.Fatalf("hydrated infos = %+v", got)
	}
	if !proto.Equal(infos[0].Log[0], log0) || !proto.Equal(infos[1].Log[0], log1) {
		t.Fatal("externalization mutated input transaction infos")
	}
}

func TestTransactionInfoExternalLogsFailClosed(t *testing.T) {
	block, txHashes := testChainDBEventLogBlockWithTransactions(8, 1)
	log := &corepb.TransactionInfo_Log{Address: []byte{0x51}, Data: bytes.Repeat([]byte{0x52}, 128)}
	encoded, err := marshalTransactionInfosByBlock(8, []*corepb.TransactionInfo{{Id: txHashes[0][:], BlockNumber: 8, Log: []*corepb.TransactionInfo_Log{log}}}, block.Timestamp())
	if err != nil {
		t.Fatal(err)
	}
	external, _, err := ExternalizeTransactionInfoLogs(encoded)
	if err != nil {
		t.Fatal(err)
	}
	db := NewMemoryDatabase()
	if err := WriteBlock(db, block); err != nil {
		t.Fatal(err)
	}
	if err := WriteTransactionInfosRaw(db, block.Number(), external); err != nil {
		t.Fatal(err)
	}
	cdb := NewChainDB(db, NoopAncient{})
	if infos, ok, err := ReadTransactionInfosByBlockStrict(cdb, 8); err == nil || !ok || infos != nil || !strings.Contains(err.Error(), "require cold event-log coverage") {
		t.Fatalf("missing coverage = %+v/%v/%v", infos, ok, err)
	}
	cdb.SetEventLogReader(&recordingCoveredEventLogReader{covered: true})
	if infos, ok, err := ReadTransactionInfosByBlockStrict(cdb, 8); err == nil || !ok || infos != nil || !strings.Contains(err.Error(), "log count 0") {
		t.Fatalf("missing external log = %+v/%v/%v", infos, ok, err)
	}
}

func TestTransactionRetEnvelopeRejectsCorruption(t *testing.T) {
	encoded, err := marshalTransactionInfosByBlock(9, []*corepb.TransactionInfo{{BlockNumber: 9, Log: []*corepb.TransactionInfo_Log{{Address: []byte{1}, Data: bytes.Repeat([]byte{2}, 128)}}}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	external, _, err := ExternalizeTransactionInfoLogs(encoded)
	if err != nil {
		t.Fatal(err)
	}
	for _, offset := range []int{12, 28, transactionRetEnvelopeHeaderSize} {
		corrupt := append([]byte(nil), external...)
		corrupt[offset] ^= 0x80
		if _, err := decodeTransactionRetStorage(corrupt); err == nil {
			t.Fatalf("corruption at offset %d accepted", offset)
		}
	}
}

func TestExternalizeTransactionInfoLogsAvoidsNegativeSavings(t *testing.T) {
	encoded, err := marshalTransactionInfosByBlock(11, []*corepb.TransactionInfo{{BlockNumber: 11, Log: []*corepb.TransactionInfo_Log{{Address: []byte{1}}}}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, removed, err := ExternalizeTransactionInfoLogs(encoded)
	if err != nil || removed != 0 || !bytes.Equal(got, encoded) {
		t.Fatalf("tiny-log externalization len=%d removed=%d err=%v", len(got), removed, err)
	}
}

func TestCompactAncientV2ExternalLogsPreservesReceiptBodyMismatch(t *testing.T) {
	block, _ := testChainDBEventLogBlockWithTransactions(12, 1)
	body, err := block.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := marshalTransactionInfosByBlock(12, []*corepb.TransactionInfo{{
		Id:          bytes.Repeat([]byte{0xff}, 32),
		BlockNumber: 12,
		Log:         []*corepb.TransactionInfo_Log{{Address: []byte{1}, Data: bytes.Repeat([]byte{2}, 256)}},
	}}, block.Timestamp())
	if err != nil {
		t.Fatal(err)
	}
	got, err := CompactAncientV2RecordWithExternalLogs(ancientTxInfos, 12, encoded, body)
	if err != nil || !bytes.Equal(got, encoded) {
		t.Fatalf("mismatched receipt changed=%v err=%v", !bytes.Equal(got, encoded), err)
	}
}

func TestCompactAncientV2ExternalLogsAllowsEmptyGenesisReceipt(t *testing.T) {
	got, err := CompactAncientV2RecordWithExternalLogs(ancientTxInfos, 0, nil, nil)
	if err != nil || got != nil {
		t.Fatalf("empty genesis receipt = %x/%v, want nil/nil", got, err)
	}
}

func TestExternalizeTransactionInfoLogsLeavesLoglessRowsUnwrapped(t *testing.T) {
	encoded, err := marshalTransactionInfosByBlock(10, []*corepb.TransactionInfo{{BlockNumber: 10, Fee: 1}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, removed, err := ExternalizeTransactionInfoLogs(encoded)
	if err != nil || removed != 0 || !bytes.Equal(got, encoded) {
		t.Fatalf("logless externalization len=%d removed=%d err=%v", len(got), removed, err)
	}
}

type pinnedKVStoreWrapper struct {
	ethdb.KeyValueStore
}

func (pinnedKVStoreWrapper) IsPinnedKeyValueView() bool { return true }

func TestChainDBCloneWithKeyValueStoreInheritsSidecarsAndIsolatesCache(t *testing.T) {
	block, txHashes := testChainDBEventLogBlockWithTransactions(13, 1)
	log0 := &corepb.TransactionInfo_Log{Address: []byte{0x61}, Data: bytes.Repeat([]byte{0xab}, 256)}
	encoded, err := marshalTransactionInfosByBlock(13, []*corepb.TransactionInfo{{
		Id:          txHashes[0][:],
		BlockNumber: 13,
		Fee:         99,
		Log:         []*corepb.TransactionInfo_Log{log0},
	}}, block.Timestamp())
	if err != nil {
		t.Fatal(err)
	}
	external, removed, err := ExternalizeTransactionInfoLogs(encoded)
	if err != nil || removed == 0 {
		t.Fatalf("externalize removed=%d err=%v", removed, err)
	}

	db := NewMemoryDatabase()
	if err := WriteBlock(db, block); err != nil {
		t.Fatal(err)
	}
	if err := WriteTransactionInfosRaw(db, 13, external); err != nil {
		t.Fatal(err)
	}
	parent := NewChainDB(db, NoopAncient{})
	parentEv := &recordingCoveredEventLogReader{
		covered: true,
		rows: []EventLog{
			{BlockNum: 13, TxIndex: 0, LogIndex: 0, TxHash: txHashes[0], BlockHash: block.Hash(), Address: testChainDBEventLogAddress(0x61), Log: proto.Clone(log0).(*corepb.TransactionInfo_Log)},
		},
	}
	parent.SetEventLogReader(parentEv)

	// Clone inherits eventLog and can hydrate externalized receipts.
	clone := parent.CloneWithKeyValueStore(pinnedKVStoreWrapper{db})
	got, ok, err := ReadTransactionInfosForBlockStrict(clone, block)
	if err != nil || !ok || len(got) != 1 || got[0].Fee != 99 || len(got[0].Log) != 1 || !proto.Equal(got[0].Log[0], log0) {
		t.Fatalf("clone ReadTransactionInfosForBlockStrict = %+v/%v/%v", got, ok, err)
	}

	// Rebinding sidecars on the clone must not mutate the parent ChainDB.
	clone.SetEventLogReader(nil)
	if _, _, err := ReadTransactionInfosForBlockStrict(clone, block); err == nil || !strings.Contains(err.Error(), "require cold event-log coverage") {
		t.Fatalf("clone after SetEventLogReader(nil) err = %v, want missing cold event-log coverage", err)
	}
	gotParent, ok, err := ReadTransactionInfosByBlockStrict(parent, 13)
	if err != nil || !ok || len(gotParent) != 1 || !proto.Equal(gotParent[0].Log[0], log0) {
		t.Fatalf("parent ReadTransactionInfosByBlockStrict after clone rebind = %+v/%v/%v", gotParent, ok, err)
	}
}

func TestReadTransactionInfosForBlockStrictReusesPinnedBlockIdentity(t *testing.T) {
	block, txHashes := testChainDBEventLogBlockWithTransactions(14, 1)
	log0 := &corepb.TransactionInfo_Log{Address: []byte{0x71}, Data: bytes.Repeat([]byte{0xcd}, 256)}
	encoded, err := marshalTransactionInfosByBlock(14, []*corepb.TransactionInfo{{
		Id:          txHashes[0][:],
		BlockNumber: 14,
		Fee:         55,
		Log:         []*corepb.TransactionInfo_Log{log0},
	}}, block.Timestamp())
	if err != nil {
		t.Fatal(err)
	}
	external, removed, err := ExternalizeTransactionInfoLogs(encoded)
	if err != nil || removed == 0 {
		t.Fatalf("externalize removed=%d err=%v", removed, err)
	}

	// Intentionally omit block 14 from KV: a pinned view with the already-loaded
	// block must hydrate external logs without re-reading raw block bytes, while
	// an unpinned view must retain the independent block read and fail.
	db := NewMemoryDatabase()
	if err := WriteTransactionInfosRaw(db, 14, external); err != nil {
		t.Fatal(err)
	}
	ev := &recordingCoveredEventLogReader{
		covered: true,
		rows: []EventLog{
			{BlockNum: 14, TxIndex: 0, LogIndex: 0, TxHash: txHashes[0], BlockHash: block.Hash(), Address: testChainDBEventLogAddress(0x71), Log: proto.Clone(log0).(*corepb.TransactionInfo_Log)},
		},
	}

	pinnedCDB := NewChainDB(pinnedKVStoreWrapper{db}, NoopAncient{})
	pinnedCDB.SetEventLogReader(ev)
	got, ok, err := ReadTransactionInfosForBlockStrict(pinnedCDB, block)
	if err != nil || !ok || len(got) != 1 || got[0].Fee != 55 || len(got[0].Log) != 1 || !proto.Equal(got[0].Log[0], log0) {
		t.Fatalf("pinned ReadTransactionInfosForBlockStrict = %+v/%v/%v", got, ok, err)
	}
	if _, _, err := ReadTransactionInfosForBlockStrict(pinnedCDB, nil); err == nil {
		t.Fatal("ReadTransactionInfosForBlockStrict(nil) = nil, want error")
	}

	unpinnedCDB := NewChainDB(db, NoopAncient{})
	unpinnedCDB.SetEventLogReader(ev)
	if _, _, err := ReadTransactionInfosForBlockStrict(unpinnedCDB, block); err == nil || !strings.Contains(err.Error(), "missing for external transaction logs") {
		t.Fatalf("unpinned ReadTransactionInfosForBlockStrict err = %v, want missing block error", err)
	}
}
