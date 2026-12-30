package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
	"unsafe"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestWriteReadTransactionInfo(t *testing.T) {
	db := NewMemoryChainDB()

	txID := bytes.Repeat([]byte{0xAB}, 32)
	info := &corepb.TransactionInfo{
		Id:             txID,
		Fee:            12345,
		BlockNumber:    100,
		BlockTimeStamp: 300000,
		Receipt: &corepb.ResourceReceipt{
			EnergyUsage:      500,
			EnergyFee:        50000,
			EnergyUsageTotal: 500,
		},
	}

	WriteTransactionInfo(db, txID, info)

	got := ReadTransactionInfo(db, txID)
	if got == nil {
		t.Fatal("expected non-nil TransactionInfo")
	}
	if got.Fee != 12345 {
		t.Fatalf("fee: got %d, want 12345", got.Fee)
	}
	if got.BlockNumber != 100 {
		t.Fatalf("blockNumber: got %d, want 100", got.BlockNumber)
	}
	if got.Receipt.EnergyUsage != 500 {
		t.Fatalf("energyUsage: got %d, want 500", got.Receipt.EnergyUsage)
	}
	if has, err := HasHotTransactionInfo(db, txID); err != nil || !has {
		t.Fatalf("HasHotTransactionInfo = %v/%v, want true/nil", has, err)
	}
}

func TestHasHotTransactionInfoRejectsMalformedKey(t *testing.T) {
	db := NewMemoryChainDB()
	if has, err := HasHotTransactionInfo(db, []byte{0x01}); err == nil || has || !strings.Contains(err.Error(), "transaction hash length 1") {
		t.Fatalf("HasHotTransactionInfo malformed key = %v/%v, want false/hash length error", has, err)
	}
}

func TestReadTransactionInfo_NotFound(t *testing.T) {
	db := NewMemoryChainDB()
	got := ReadTransactionInfo(db, bytes.Repeat([]byte{0x00}, 32))
	if got != nil {
		t.Fatal("expected nil for missing key")
	}
}

func TestReadTransactionInfoRejectsMismatchedHotRow(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x11}, common.HashLength)
	otherID := bytes.Repeat([]byte{0x12}, common.HashLength)
	data, err := proto.Marshal(&corepb.TransactionInfo{Id: otherID, Fee: 99})
	if err != nil {
		t.Fatalf("marshal tx info: %v", err)
	}
	if err := db.Put(txInfoKey(txID), data); err != nil {
		t.Fatalf("put mismatched tx info: %v", err)
	}
	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo mismatched hot row = %+v, want nil", got)
	}
	if info, ok, err := ReadTransactionInfoStrict(db, txID); err == nil || !ok || info == nil {
		t.Fatalf("ReadTransactionInfoStrict mismatched hot row = info %+v ok %v err %v, want info/ok/error", info, ok, err)
	}
}

func TestReadTransactionInfoPrefersCanonicalBlockReceiptOverLegacyRow(t *testing.T) {
	db := NewMemoryChainDB()
	txPB := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 100, Expiration: 200}}
	tx := types.NewTransactionFromPB(txPB)
	txHash := tx.Hash()
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 7, Timestamp: 700}},
		Transactions: []*corepb.Transaction{txPB},
	})
	if err := WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := WriteTransactionIndex(db, txHash[:], 7); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	if err := WriteCompactTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{{
		Id: txHash[:], Fee: 700, BlockNumber: 7,
	}}); err != nil {
		t.Fatalf("WriteCompactTransactionInfosByBlock: %v", err)
	}
	stored, hasStored, err := ReadTransactionInfosByBlockStrict(db, 7)
	if err != nil || !hasStored || len(stored) != 1 || len(stored[0].Id) != 0 {
		t.Fatalf("stored compact infos = %+v/%v/%v, want one receipt without ID", stored, hasStored, err)
	}
	if err := WriteTransactionInfo(db, txHash[:], &corepb.TransactionInfo{
		Id: txHash[:], Fee: 999, BlockNumber: 7,
	}); err != nil {
		t.Fatalf("WriteTransactionInfo legacy row: %v", err)
	}

	info, ok, err := ReadTransactionInfoStrict(db, txHash[:])
	if err != nil || !ok || info == nil || info.Fee != 700 {
		t.Fatalf("ReadTransactionInfoStrict = %+v/%v/%v, want canonical fee 700", info, ok, err)
	}
	if !bytes.Equal(info.Id, txHash[:]) {
		t.Fatalf("ReadTransactionInfoStrict ID = %x, want reconstructed %x", info.Id, txHash)
	}
	if got := ReadTransactionInfo(db, txHash[:]); got == nil || got.Fee != 700 || !bytes.Equal(got.Id, txHash[:]) {
		t.Fatalf("ReadTransactionInfo = %+v, want canonical fee 700", got)
	}
	failingLegacy := NewChainDB(failingTxInfoHotStore{
		KeyValueStore: db.KeyValueStore,
		getKey:        txInfoKey(txHash[:]),
		getErr:        errors.New("legacy transaction info unreadable"),
	}, NoopAncient{})
	info, ok, err = ReadTransactionInfoStrict(failingLegacy, txHash[:])
	if err != nil || !ok || info == nil || info.Fee != 700 {
		t.Fatalf("ReadTransactionInfoStrict with unreadable legacy row = %+v/%v/%v, want canonical fee 700", info, ok, err)
	}
}

func TestWriteTransactionInfoRejectsMismatchedID(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x21}, common.HashLength)
	otherID := bytes.Repeat([]byte{0x22}, common.HashLength)
	if err := WriteTransactionInfo(db, txID, &corepb.TransactionInfo{Id: otherID, Fee: 99}); err == nil {
		t.Fatal("WriteTransactionInfo accepted mismatched transaction id")
	}
	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo after rejected write = %+v, want nil", got)
	}
}

func TestWriteTransactionInfoRejectsMalformedKey(t *testing.T) {
	db := NewMemoryChainDB()
	txID := []byte{0x21}
	if err := WriteTransactionInfo(db, txID, &corepb.TransactionInfo{Fee: 99}); err == nil || !strings.Contains(err.Error(), "transaction hash length 1") {
		t.Fatalf("WriteTransactionInfo malformed key err = %v, want hash length error", err)
	}
	if _, err := db.Get(txInfoKey(txID)); err == nil {
		t.Fatal("WriteTransactionInfo malformed key created a raw row")
	}
	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo malformed key = %+v, want nil", got)
	}
}

func TestReadTransactionInfoRejectsMalformedKey(t *testing.T) {
	db := NewMemoryChainDB()
	txID := []byte{0x23}
	data, err := proto.Marshal(&corepb.TransactionInfo{Fee: 99})
	if err != nil {
		t.Fatalf("marshal tx info: %v", err)
	}
	if err := db.Put(txInfoKey(txID), data); err != nil {
		t.Fatalf("put malformed tx info key: %v", err)
	}
	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo malformed key = %+v, want nil", got)
	}
}

func TestReadTransactionInfoUsesColdTxPositionWhenInfoIDMissing(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x34}, common.HashLength)
	infos := []*corepb.TransactionInfo{
		{Fee: 100, BlockNumber: 7, BlockTimeStamp: 7000},
		{Fee: 200, BlockNumber: 7, BlockTimeStamp: 7000},
	}
	if err := WriteTransactionInfosByBlock(db, 7, infos); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	var hash common.Hash
	copy(hash[:], txID)
	db.SetChainIndexReader(&fakeChainIndex{
		txs: map[common.Hash]uint64{hash: 7},
		positions: map[common.Hash]ChainIndexTxLookup{
			hash: {BlockNum: 7, TxIndex: 1},
		},
	})

	got := ReadTransactionInfo(db, txID)
	if got == nil || got.Fee != 200 || !bytes.Equal(got.Id, txID) {
		t.Fatalf("ReadTransactionInfo via cold tx position = %+v, want fee 200", got)
	}
}

func TestReadTransactionInfoColdPositionChecksReadableBlockBody(t *testing.T) {
	db := NewMemoryChainDB()
	txPB1 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7001, Expiration: 8001, Data: []byte{0x01}}}
	txPB2 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7002, Expiration: 8002, Data: []byte{0x02}}}
	txHash2 := types.NewTransactionFromPB(txPB2).Hash()
	blockPB := newBlockProto(7, 7000)
	blockPB.Transactions = []*corepb.Transaction{txPB1, txPB2}
	block := types.NewBlockFromPB(blockPB)
	if err := WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Fee: 100, BlockNumber: 7, BlockTimeStamp: 7000},
		{Fee: 200, BlockNumber: 7, BlockTimeStamp: 7000},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	db.SetChainIndexReader(&fakeChainIndex{
		txs: map[common.Hash]uint64{txHash2: 7},
		positions: map[common.Hash]ChainIndexTxLookup{
			txHash2: {BlockNum: 7, TxIndex: 1},
		},
	})

	got := ReadTransactionInfo(db, txHash2[:])
	if got == nil || got.Fee != 200 || !bytes.Equal(got.Id, txHash2[:]) {
		t.Fatalf("ReadTransactionInfo checked cold tx position = %+v, want fee 200", got)
	}
}

func TestReadTransactionInfoColdPositionRejectsCorruptReadableBlockBody(t *testing.T) {
	ancient := newFakeAncient()
	ancient.put(ancientBlocks, 7, []byte("not-a-valid-block"))
	db := NewChainDB(NewMemoryDatabase(), ancient)
	txID := bytes.Repeat([]byte{0x3b}, common.HashLength)
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Fee: 200, BlockNumber: 7, BlockTimeStamp: 7000},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	var hash common.Hash
	copy(hash[:], txID)
	db.SetChainIndexReader(&fakeChainIndex{
		txs: map[common.Hash]uint64{hash: 7},
		positions: map[common.Hash]ChainIndexTxLookup{
			hash: {BlockNum: 7, TxIndex: 0},
		},
	})

	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo corrupt readable block body = %+v, want nil", got)
	}
	if info, ok, err := ReadTransactionInfoStrict(db, txID); err == nil || !ok || info != nil || !strings.Contains(err.Error(), "block 7 decode") {
		t.Fatalf("ReadTransactionInfoStrict corrupt readable block body = info %+v ok %v err %v, want decode error", info, ok, err)
	}
}

func TestReadTransactionInfoUsesReadableBlockPositionWhenInfoIDMissing(t *testing.T) {
	db := NewMemoryChainDB()
	txPB1 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7051, Expiration: 8051, Data: []byte{0x51}}}
	txPB2 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7052, Expiration: 8052, Data: []byte{0x52}}}
	txHash2 := types.NewTransactionFromPB(txPB2).Hash()
	blockPB := newBlockProto(7, 7050)
	blockPB.Transactions = []*corepb.Transaction{txPB1, txPB2}
	block := types.NewBlockFromPB(blockPB)
	if err := WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := WriteTransactionIndex(db, txHash2[:], 7); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Fee: 100, BlockNumber: 7, BlockTimeStamp: 7050},
		{Fee: 200, BlockNumber: 7, BlockTimeStamp: 7050},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}

	got, ok, err := ReadTransactionInfoStrict(db, txHash2[:])
	if err != nil || !ok || got == nil || got.Fee != 200 || !bytes.Equal(got.Id, txHash2[:]) {
		t.Fatalf("ReadTransactionInfoStrict via readable block = %+v ok %v err %v, want fee 200", got, ok, err)
	}
	if got := ReadTransactionInfo(db, txHash2[:]); got == nil || got.Fee != 200 || !bytes.Equal(got.Id, txHash2[:]) {
		t.Fatalf("ReadTransactionInfo via readable block = %+v, want fee 200", got)
	}
}

func TestReadTransactionInfoHotReadablePositionIgnoresColdPositionError(t *testing.T) {
	db := NewMemoryChainDB()
	txPB1 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7061, Expiration: 8061, Data: []byte{0x61}}}
	txPB2 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7062, Expiration: 8062, Data: []byte{0x62}}}
	txHash2 := types.NewTransactionFromPB(txPB2).Hash()
	blockPB := newBlockProto(7, 7060)
	blockPB.Transactions = []*corepb.Transaction{txPB1, txPB2}
	block := types.NewBlockFromPB(blockPB)
	if err := WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := WriteTransactionIndex(db, txHash2[:], 7); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Fee: 100, BlockNumber: 7, BlockTimeStamp: 7060},
		{Fee: 200, BlockNumber: 7, BlockTimeStamp: 7060},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	db.SetChainIndexReader(failingTxPositionChainIndex{
		tx:     txHash2,
		block:  7,
		posErr: errors.New("cold tx position corrupt"),
	})

	got, ok, err := ReadTransactionInfoStrict(db, txHash2[:])
	if err != nil || !ok || got == nil || got.Fee != 200 {
		t.Fatalf("ReadTransactionInfoStrict hot readable = %+v ok %v err %v, want fee 200", got, ok, err)
	}
	if got := ReadTransactionInfo(db, txHash2[:]); got == nil || got.Fee != 200 {
		t.Fatalf("ReadTransactionInfo hot readable = %+v, want fee 200", got)
	}
}

func TestReadTransactionInfoHotExplicitIDIgnoresColdPositionError(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x63}, common.HashLength)
	otherID := bytes.Repeat([]byte{0x64}, common.HashLength)
	if err := WriteTransactionIndex(db, txID, 7); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Id: otherID, Fee: 100, BlockNumber: 7, BlockTimeStamp: 7070},
		{Id: txID, Fee: 200, BlockNumber: 7, BlockTimeStamp: 7070},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	var hash common.Hash
	copy(hash[:], txID)
	db.SetChainIndexReader(failingTxPositionChainIndex{
		tx:     hash,
		block:  7,
		posErr: errors.New("cold tx position corrupt"),
	})

	got, ok, err := ReadTransactionInfoStrict(db, txID)
	if err != nil || !ok || got == nil || got.Fee != 200 {
		t.Fatalf("ReadTransactionInfoStrict hot explicit id = %+v ok %v err %v, want fee 200", got, ok, err)
	}
	if got := ReadTransactionInfo(db, txID); got == nil || got.Fee != 200 {
		t.Fatalf("ReadTransactionInfo hot explicit id = %+v, want fee 200", got)
	}
}

func TestReadTransactionInfoReadableBlockPositionRejectsCorruptBlockBody(t *testing.T) {
	ancient := newFakeAncient()
	ancient.put(ancientBlocks, 7, []byte("not-a-valid-block"))
	db := NewChainDB(NewMemoryDatabase(), ancient)
	txID := bytes.Repeat([]byte{0x53}, common.HashLength)
	if err := WriteTransactionIndex(db, txID, 7); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Id: txID, Fee: 200, BlockNumber: 7, BlockTimeStamp: 7050},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}

	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo corrupt readable block fallback = %+v, want nil", got)
	}
	if got, ok, err := ReadTransactionInfoStrict(db, txID); err == nil || !ok || got != nil || !strings.Contains(err.Error(), "block 7 decode") {
		t.Fatalf("ReadTransactionInfoStrict corrupt readable block fallback = %+v ok %v err %v, want decode error", got, ok, err)
	}
}

func TestReadTransactionInfoRejectsColdTxPositionThatMismatchesReadableBlockBody(t *testing.T) {
	db := NewMemoryChainDB()
	txPB1 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7101, Expiration: 8101, Data: []byte{0x11}}}
	txPB2 := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 7102, Expiration: 8102, Data: []byte{0x12}}}
	txHash1 := types.NewTransactionFromPB(txPB1).Hash()
	blockPB := newBlockProto(7, 7100)
	blockPB.Transactions = []*corepb.Transaction{txPB1, txPB2}
	block := types.NewBlockFromPB(blockPB)
	if err := WriteBlock(db, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Fee: 100, BlockNumber: 7, BlockTimeStamp: 7100},
		{Fee: 200, BlockNumber: 7, BlockTimeStamp: 7100},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	db.SetChainIndexReader(&fakeChainIndex{
		txs: map[common.Hash]uint64{txHash1: 7},
		positions: map[common.Hash]ChainIndexTxLookup{
			txHash1: {BlockNum: 7, TxIndex: 1},
		},
	})

	if got := ReadTransactionInfo(db, txHash1[:]); got != nil {
		t.Fatalf("ReadTransactionInfo accepted cold tx position mismatching block body = %+v, want nil", got)
	}
	if info, ok, err := ReadTransactionInfoStrict(db, txHash1[:]); err == nil || !ok || info != nil {
		t.Fatalf("ReadTransactionInfoStrict mismatching block body = info %+v ok %v err %v, want nil/ok/error", info, ok, err)
	}
}

func TestReadTransactionInfoRejectsMismatchedColdTxPosition(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x35}, common.HashLength)
	otherID := bytes.Repeat([]byte{0x36}, common.HashLength)
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Id: otherID, Fee: 999, BlockNumber: 7, BlockTimeStamp: 7000},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	var hash common.Hash
	copy(hash[:], txID)
	db.SetChainIndexReader(&fakeChainIndex{
		txs: map[common.Hash]uint64{hash: 7},
		positions: map[common.Hash]ChainIndexTxLookup{
			hash: {BlockNum: 7, TxIndex: 0},
		},
	})

	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo mismatched cold position = %+v, want nil", got)
	}
	if info, ok, err := ReadTransactionInfoStrict(db, txID); err == nil || !ok || info == nil {
		t.Fatalf("ReadTransactionInfoStrict mismatched cold position = info %+v ok %v err %v, want info/ok/error", info, ok, err)
	}
}

func TestReadTransactionInfoDoesNotScanAfterMismatchedColdTxPosition(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x39}, common.HashLength)
	otherID := bytes.Repeat([]byte{0x3a}, common.HashLength)
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Id: txID, Fee: 111, BlockNumber: 7, BlockTimeStamp: 7000},
		{Id: otherID, Fee: 222, BlockNumber: 7, BlockTimeStamp: 7000},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	var hash common.Hash
	copy(hash[:], txID)
	db.SetChainIndexReader(&fakeChainIndex{
		txs: map[common.Hash]uint64{hash: 7},
		positions: map[common.Hash]ChainIndexTxLookup{
			hash: {BlockNum: 7, TxIndex: 1},
		},
	})

	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo scanned past mismatched cold position = %+v, want nil", got)
	}
	if info, ok, err := ReadTransactionInfoStrict(db, txID); err == nil || !ok || info == nil {
		t.Fatalf("ReadTransactionInfoStrict scanned past mismatched cold position = info %+v ok %v err %v, want info/ok/error", info, ok, err)
	}
}

func TestReadTransactionInfoRejectsColdBlockNumberMismatch(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x37}, common.HashLength)
	writeRawTransactionRetForTest(t, db, 7, &corepb.TransactionRet{
		BlockNumber: 7,
		Transactioninfo: []*corepb.TransactionInfo{
			{Fee: 999, BlockNumber: 8, BlockTimeStamp: 7000},
		},
	})
	var hash common.Hash
	copy(hash[:], txID)
	db.SetChainIndexReader(&fakeChainIndex{
		txs: map[common.Hash]uint64{hash: 7},
		positions: map[common.Hash]ChainIndexTxLookup{
			hash: {BlockNum: 7, TxIndex: 0},
		},
	})
	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo cold block mismatch by position = %+v, want nil", got)
	}
	if info, ok, err := ReadTransactionInfoStrict(db, txID); err == nil || !ok || info != nil {
		t.Fatalf("ReadTransactionInfoStrict cold block mismatch by position = info %+v ok %v err %v, want nil/ok/error", info, ok, err)
	}

	txID2 := bytes.Repeat([]byte{0x38}, common.HashLength)
	writeRawTransactionRetForTest(t, db, 9, &corepb.TransactionRet{
		BlockNumber: 9,
		Transactioninfo: []*corepb.TransactionInfo{
			{Id: txID2, Fee: 111, BlockNumber: 10, BlockTimeStamp: 9000},
		},
	})
	if err := WriteTransactionIndex(db, txID2, 9); err != nil {
		t.Fatalf("WriteTransactionIndex: %v", err)
	}
	if got := ReadTransactionInfo(db, txID2); got != nil {
		t.Fatalf("ReadTransactionInfo cold block mismatch by scan = %+v, want nil", got)
	}
	if info, ok, err := ReadTransactionInfoStrict(db, txID2); err == nil || !ok || info != nil {
		t.Fatalf("ReadTransactionInfoStrict cold block mismatch by scan = info %+v ok %v err %v, want nil/ok/error", info, ok, err)
	}
}

func TestWriteReadTransactionInfosByBlock(t *testing.T) {
	db := NewMemoryChainDB()

	infos := []*corepb.TransactionInfo{
		{Id: bytes.Repeat([]byte{0x01}, 32), Fee: 100, BlockNumber: 5, BlockTimeStamp: 15000},
		{Id: bytes.Repeat([]byte{0x02}, 32), Fee: 200, BlockNumber: 5, BlockTimeStamp: 15000},
	}

	WriteTransactionInfosByBlock(db, 5, infos)

	got := ReadTransactionInfosByBlock(db, 5)
	if len(got) != 2 {
		t.Fatalf("expected 2 infos, got %d", len(got))
	}
	if got[0].Fee != 100 {
		t.Fatalf("info[0] fee: got %d, want 100", got[0].Fee)
	}
	if got[1].Fee != 200 {
		t.Fatalf("info[1] fee: got %d, want 200", got[1].Fee)
	}
}

func TestWriteCompactTransactionInfosByBlockStripsIDsWithoutMutatingInput(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0x04}, common.HashLength)
	infos := []*corepb.TransactionInfo{{
		Id: txID, Fee: 400, BlockNumber: 5, BlockTimeStamp: 15_000,
		InternalTransactions: []*corepb.InternalTransaction{{
			Hash: []byte{0x77}, Note: []byte("call"),
		}},
	}}
	full, err := proto.Marshal(&corepb.TransactionRet{
		BlockNumber: 5, BlockTimeStamp: 15_000, Transactioninfo: infos,
	})
	if err != nil {
		t.Fatalf("marshal full TransactionRet: %v", err)
	}
	if err := WriteCompactTransactionInfosByBlock(db, 5, infos); err != nil {
		t.Fatalf("WriteCompactTransactionInfosByBlock: %v", err)
	}
	if !bytes.Equal(infos[0].Id, txID) {
		t.Fatalf("input TransactionInfo ID = %x, want unchanged %x", infos[0].Id, txID)
	}
	if infos[0].BlockNumber != 5 || infos[0].BlockTimeStamp != 15_000 {
		t.Fatalf("input TransactionInfo block metadata = %d/%d, want unchanged 5/15000", infos[0].BlockNumber, infos[0].BlockTimeStamp)
	}
	if len(infos[0].InternalTransactions) != 1 || infos[0].InternalTransactions[0].Hash[0] != 0x77 {
		t.Fatalf("input internal transactions changed: %+v", infos[0].InternalTransactions)
	}
	data, err := db.Get(txInfoBlockKey(5))
	if err != nil {
		t.Fatalf("read compact TransactionRet: %v", err)
	}
	if len(data) >= len(full) {
		t.Fatalf("compact TransactionRet length = %d, want less than full length %d", len(data), len(full))
	}
	storedRaw := &corepb.TransactionRet{}
	if err := proto.Unmarshal(data, storedRaw); err != nil {
		t.Fatalf("unmarshal compact TransactionRet: %v", err)
	}
	if storedRaw.BlockNumber != 5 || storedRaw.BlockTimeStamp != 15_000 || len(storedRaw.Transactioninfo) != 1 ||
		len(storedRaw.Transactioninfo[0].Id) != 0 || storedRaw.Transactioninfo[0].BlockNumber != 0 || storedRaw.Transactioninfo[0].BlockTimeStamp != 0 {
		t.Fatalf("stored compact TransactionRet = %+v, want block metadata only on TransactionRet", storedRaw)
	}
	stored, ok, err := ReadTransactionInfosByBlockStrict(db, 5)
	if err != nil || !ok || len(stored) != 1 || len(stored[0].Id) != 0 || stored[0].Fee != 400 ||
		stored[0].BlockNumber != 5 || stored[0].BlockTimeStamp != 15_000 {
		t.Fatalf("decoded compact TransactionRet = %+v/%v/%v, want restored block metadata and empty ID", stored, ok, err)
	}
	if len(stored[0].InternalTransactions) != 1 || !proto.Equal(stored[0].InternalTransactions[0], infos[0].InternalTransactions[0]) {
		t.Fatalf("decoded internal transactions = %+v, want %+v", stored[0].InternalTransactions, infos[0].InternalTransactions)
	}
}

func TestWriteCompactTransactionInfosByBlockRejectsMismatchedTimestamp(t *testing.T) {
	db := NewMemoryChainDB()
	err := WriteCompactTransactionInfosByBlock(db, 5, []*corepb.TransactionInfo{
		{BlockNumber: 5, BlockTimeStamp: 15_000},
		{BlockNumber: 5, BlockTimeStamp: 15_001},
	})
	if err == nil || !strings.Contains(err.Error(), "block timestamp 15001") {
		t.Fatalf("WriteCompactTransactionInfosByBlock error = %v, want timestamp mismatch", err)
	}
	if got := ReadTransactionInfosByBlock(db, 5); got != nil {
		t.Fatalf("ReadTransactionInfosByBlock after rejected compact write = %+v, want nil", got)
	}
}

func TestCompactAncientV2RecordStripsValidatedReceiptMetadata(t *testing.T) {
	const (
		blockNum  = uint64(42)
		timestamp = int64(1_785_733_537_000)
	)
	txPB := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: timestamp}}
	body, err := types.NewBlockFromPB(&corepb.Block{Transactions: []*corepb.Transaction{txPB}}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	txHash := types.NewTransactionFromPB(txPB).Hash()
	original, err := proto.Marshal(&corepb.TransactionRet{
		BlockNumber:    int64(blockNum),
		BlockTimeStamp: timestamp,
		Transactioninfo: []*corepb.TransactionInfo{{
			Id:             txHash[:],
			BlockNumber:    int64(blockNum),
			BlockTimeStamp: timestamp,
			Fee:            123,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	compact, err := CompactAncientV2Record(AncientTxInfosTable, blockNum, original, body)
	if err != nil {
		t.Fatal(err)
	}
	if len(compact) >= len(original) {
		t.Fatalf("compact size = %d, original = %d", len(compact), len(original))
	}
	ret := new(corepb.TransactionRet)
	if err := proto.Unmarshal(compact, ret); err != nil {
		t.Fatal(err)
	}
	if ret.BlockNumber != int64(blockNum) || ret.BlockTimeStamp != timestamp || len(ret.Transactioninfo) != 1 {
		t.Fatalf("unexpected compact row: %+v", ret)
	}
	info := ret.Transactioninfo[0]
	if len(info.Id) != 0 || info.BlockNumber != int64(blockNum) || info.BlockTimeStamp != timestamp || info.Fee != 123 {
		t.Fatalf("unexpected compact info: %+v", info)
	}

	bad := proto.Clone(ret).(*corepb.TransactionRet)
	bad.Transactioninfo[0].Id = bytes.Repeat([]byte{0xff}, common.HashLength)
	badData, err := proto.Marshal(bad)
	if err != nil {
		t.Fatal(err)
	}
	preserved, err := CompactAncientV2Record(AncientTxInfosTable, blockNum, badData, body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(preserved, badData) {
		t.Fatal("mismatched transaction-info ID was not preserved")
	}
}

func TestReadTransactionInfosByBlockAcceptsLegacyZeroBlockNumber(t *testing.T) {
	db := NewMemoryChainDB()
	data, err := proto.Marshal(&corepb.TransactionRet{
		Transactioninfo: []*corepb.TransactionInfo{
			{Id: bytes.Repeat([]byte{0x03}, 32), Fee: 300},
		},
	})
	if err != nil {
		t.Fatalf("marshal legacy ret: %v", err)
	}
	if err := db.Put(txInfoBlockKey(5), data); err != nil {
		t.Fatalf("put legacy ret: %v", err)
	}
	got := ReadTransactionInfosByBlock(db, 5)
	if len(got) != 1 || got[0].Fee != 300 {
		t.Fatalf("legacy zero block number read = %+v, want one fee 300", got)
	}
}

func TestReadTransactionInfosByBlockRejectsMismatchedRetBlockNumber(t *testing.T) {
	db := NewMemoryChainDB()
	data, err := proto.Marshal(&corepb.TransactionRet{
		BlockNumber: 6,
		Transactioninfo: []*corepb.TransactionInfo{
			{Id: bytes.Repeat([]byte{0x04}, 32), Fee: 400, BlockNumber: 5},
		},
	})
	if err != nil {
		t.Fatalf("marshal mismatched ret: %v", err)
	}
	if err := db.Put(txInfoBlockKey(5), data); err != nil {
		t.Fatalf("put mismatched ret: %v", err)
	}
	if got := ReadTransactionInfosByBlock(db, 5); got != nil {
		t.Fatalf("mismatched TransactionRet block number read = %+v, want nil", got)
	}
}

func TestReadTransactionInfosByBlockRejectsMismatchedInfoBlockNumber(t *testing.T) {
	db := NewMemoryChainDB()
	data, err := proto.Marshal(&corepb.TransactionRet{
		BlockNumber: 5,
		Transactioninfo: []*corepb.TransactionInfo{
			{Id: bytes.Repeat([]byte{0x05}, 32), Fee: 500, BlockNumber: 6},
		},
	})
	if err != nil {
		t.Fatalf("marshal mismatched info: %v", err)
	}
	if err := db.Put(txInfoBlockKey(5), data); err != nil {
		t.Fatalf("put mismatched info: %v", err)
	}
	if got := ReadTransactionInfosByBlock(db, 5); got != nil {
		t.Fatalf("mismatched TransactionInfo block number read = %+v, want nil", got)
	}
}

func TestReadTransactionInfosByBlockStrictReportsMismatchedPayload(t *testing.T) {
	db := NewMemoryChainDB()
	data, err := proto.Marshal(&corepb.TransactionRet{
		BlockNumber: 5,
		Transactioninfo: []*corepb.TransactionInfo{
			{Id: bytes.Repeat([]byte{0x06}, 32), Fee: 600, BlockNumber: 6},
		},
	})
	if err != nil {
		t.Fatalf("marshal mismatched strict ret: %v", err)
	}
	if err := db.Put(txInfoBlockKey(5), data); err != nil {
		t.Fatalf("put mismatched strict ret: %v", err)
	}
	infos, ok, err := ReadTransactionInfosByBlockStrict(db, 5)
	if err == nil || !strings.Contains(err.Error(), "transaction info block number 6") {
		t.Fatalf("strict tx-info read = %+v/%v/%v, want block number mismatch error", infos, ok, err)
	}
	if !ok {
		t.Fatal("strict tx-info read reported missing source row for mismatched payload")
	}
}

func TestReadTransactionInfosByBlockStrictReportsMalformedID(t *testing.T) {
	db := NewMemoryChainDB()
	writeRawTransactionRetForTest(t, db, 5, &corepb.TransactionRet{
		BlockNumber: 5,
		Transactioninfo: []*corepb.TransactionInfo{
			{Id: []byte{0x06}, Fee: 600, BlockNumber: 5},
		},
	})

	if got := ReadTransactionInfosByBlock(db, 5); got != nil {
		t.Fatalf("malformed TransactionInfo id read = %+v, want nil", got)
	}
	infos, ok, err := ReadTransactionInfosByBlockStrict(db, 5)
	if err == nil || !strings.Contains(err.Error(), "transaction info id length 1") {
		t.Fatalf("strict tx-info read = %+v/%v/%v, want id length error", infos, ok, err)
	}
	if !ok {
		t.Fatal("strict tx-info read reported missing source row for malformed id")
	}
}

func TestReadTransactionInfosByBlockStrictSurfacesHotReadError(t *testing.T) {
	base := NewMemoryDatabase()
	db := NewChainDB(base, NoopAncient{})
	txID := bytes.Repeat([]byte{0xd2}, common.HashLength)
	if err := WriteTransactionInfosByBlock(db, 5, []*corepb.TransactionInfo{{Id: txID, Fee: 700, BlockNumber: 5}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	wantErr := errors.New("hot tx infos unreadable")
	failing := NewChainDB(failingTxInfoHotStore{KeyValueStore: base, getKey: txInfoBlockKey(5), getErr: wantErr}, NoopAncient{})

	if got := ReadTransactionInfosByBlock(failing, 5); got != nil {
		t.Fatalf("ReadTransactionInfosByBlock hot read error = %+v, want nil compatibility miss", got)
	}
	infos, ok, err := ReadTransactionInfosByBlockStrict(failing, 5)
	if !errors.Is(err, wantErr) || ok || infos != nil {
		t.Fatalf("ReadTransactionInfosByBlockStrict hot read error = %+v/%v/%v, want hot error", infos, ok, err)
	}
}

func TestReadTransactionInfosByBlockStrictReportsMissingSource(t *testing.T) {
	db := NewMemoryChainDB()
	infos, ok, err := ReadTransactionInfosByBlockStrict(db, 5)
	if err != nil || ok || infos != nil {
		t.Fatalf("strict missing tx-info read = %+v/%v/%v, want nil/false/nil", infos, ok, err)
	}
}

func TestReadTransactionInfosByBlockStrictSurfacesAncientError(t *testing.T) {
	wantErr := errors.New("ancient tx infos corrupt")
	db := NewChainDB(NewMemoryDatabase(), failingAncientReader{kind: ancientTxInfos, err: wantErr})
	if err := WriteTransactionInfosByBlock(db, 5, []*corepb.TransactionInfo{
		{Id: bytes.Repeat([]byte{0x07}, common.HashLength), Fee: 700, BlockNumber: 5},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}

	if got := ReadTransactionInfosByBlock(db, 5); got != nil {
		t.Fatalf("ReadTransactionInfosByBlock ancient error = %+v, want nil compatibility miss", got)
	}
	infos, ok, err := ReadTransactionInfosByBlockStrict(db, 5)
	if !errors.Is(err, wantErr) || ok || infos != nil {
		t.Fatalf("ReadTransactionInfosByBlockStrict ancient error = %+v/%v/%v, want ancient error", infos, ok, err)
	}
}

func TestWriteTransactionInfosByBlockRejectsNilEntry(t *testing.T) {
	db := NewMemoryChainDB()
	err := WriteTransactionInfosByBlock(db, 5, []*corepb.TransactionInfo{nil})
	if err == nil {
		t.Fatal("WriteTransactionInfosByBlock accepted nil transaction info")
	}
}

func TestWriteTransactionInfosByBlockRejectsMismatchedBlockNumber(t *testing.T) {
	db := NewMemoryChainDB()
	err := WriteTransactionInfosByBlock(db, 5, []*corepb.TransactionInfo{{BlockNumber: 6}})
	if err == nil || !strings.Contains(err.Error(), "transaction info block number 6") {
		t.Fatalf("WriteTransactionInfosByBlock err = %v, want block number mismatch", err)
	}
	if got := ReadTransactionInfosByBlock(db, 5); got != nil {
		t.Fatalf("ReadTransactionInfosByBlock after rejected write = %+v, want nil", got)
	}
}

func TestWriteTransactionInfosByBlockRejectsMalformedID(t *testing.T) {
	db := NewMemoryChainDB()
	err := WriteTransactionInfosByBlock(db, 5, []*corepb.TransactionInfo{{Id: []byte{0x01}, BlockNumber: 5}})
	if err == nil || !strings.Contains(err.Error(), "transaction info id length 1") {
		t.Fatalf("WriteTransactionInfosByBlock err = %v, want id length error", err)
	}
	if got := ReadTransactionInfosByBlock(db, 5); got != nil {
		t.Fatalf("ReadTransactionInfosByBlock after rejected malformed id = %+v, want nil", got)
	}
}

func TestReadTransactionInfosByBlock_NotFound(t *testing.T) {
	db := NewMemoryChainDB()
	got := ReadTransactionInfosByBlock(db, 999)
	if len(got) != 0 {
		t.Fatalf("expected 0 infos, got %d", len(got))
	}
}

func writeRawTransactionRetForTest(t *testing.T, db *ChainDB, blockNum uint64, ret *corepb.TransactionRet) {
	t.Helper()
	data, err := proto.Marshal(ret)
	if err != nil {
		t.Fatalf("marshal raw TransactionRet: %v", err)
	}
	if err := db.Put(txInfoBlockKey(blockNum), data); err != nil {
		t.Fatalf("put raw TransactionRet: %v", err)
	}
}

func TestWriteReadTransactionIndex(t *testing.T) {
	db := NewMemoryChainDB()

	txHash := bytes.Repeat([]byte{0xCC}, 32)
	WriteTransactionIndex(db, txHash, 42)

	got := ReadTransactionIndex(db, txHash)
	if got == nil {
		t.Fatal("expected non-nil block number")
	}
	if *got != 42 {
		t.Fatalf("block number: got %d, want 42", *got)
	}
	strict, ok, err := ReadTransactionIndexStrict(db, txHash)
	if err != nil || !ok || strict != 42 {
		t.Fatalf("ReadTransactionIndexStrict = %d/%v/%v, want 42/true/nil", strict, ok, err)
	}
}

func TestReadTransactionIndexStrictReportsMalformedHotRow(t *testing.T) {
	db := NewMemoryChainDB()

	txHash := bytes.Repeat([]byte{0xCD}, 32)
	if err := db.Put(txKey(txHash), []byte{0x01, 0x02}); err != nil {
		t.Fatalf("put malformed tx index: %v", err)
	}

	if got := ReadTransactionIndex(db, txHash); got != nil {
		t.Fatalf("ReadTransactionIndex malformed hot row = %d, want nil compatibility miss", *got)
	}
	num, ok, err := ReadTransactionIndexStrict(db, txHash)
	if err == nil || !ok || num != 0 || !strings.Contains(err.Error(), "has length 2, want 8") {
		t.Fatalf("ReadTransactionIndexStrict malformed hot row = %d/%v/%v, want length error", num, ok, err)
	}
}

func TestReadTransactionIndexStrictSurfacesColdError(t *testing.T) {
	db := NewMemoryChainDB()
	wantErr := errors.New("cold chain index corrupt")
	db.SetChainIndexReader(failingTxChainIndex{err: wantErr})

	txHash := bytes.Repeat([]byte{0xCE}, 32)
	if got := ReadTransactionIndex(db, txHash); got != nil {
		t.Fatalf("ReadTransactionIndex cold error = %d, want nil compatibility miss", *got)
	}
	num, ok, err := ReadTransactionIndexStrict(db, txHash)
	if !errors.Is(err, wantErr) || ok || num != 0 {
		t.Fatalf("ReadTransactionIndexStrict cold error = %d/%v/%v, want cold error", num, ok, err)
	}
}

func TestReadTransactionInfoStrictSurfacesColdTransactionIndexError(t *testing.T) {
	db := NewMemoryChainDB()
	wantErr := errors.New("cold tx lookup corrupt")
	db.SetChainIndexReader(failingTxChainIndex{err: wantErr})

	txHash := bytes.Repeat([]byte{0xCF}, 32)
	if got := ReadTransactionInfo(db, txHash); got != nil {
		t.Fatalf("ReadTransactionInfo cold tx lookup error = %+v, want nil compatibility miss", got)
	}
	info, ok, err := ReadTransactionInfoStrict(db, txHash)
	if !errors.Is(err, wantErr) || ok || info != nil {
		t.Fatalf("ReadTransactionInfoStrict cold tx lookup error = %+v/%v/%v, want cold error", info, ok, err)
	}
}

func TestReadTransactionInfoStrictSurfacesHotReadError(t *testing.T) {
	base := NewMemoryDatabase()
	db := NewChainDB(base, NoopAncient{})
	txID := bytes.Repeat([]byte{0xd1}, common.HashLength)
	if err := WriteTransactionInfo(db, txID, &corepb.TransactionInfo{Id: txID, Fee: 700, BlockNumber: 7}); err != nil {
		t.Fatalf("WriteTransactionInfo: %v", err)
	}
	wantErr := errors.New("hot tx info unreadable")
	failing := NewChainDB(failingTxInfoHotStore{KeyValueStore: base, getKey: txInfoKey(txID), getErr: wantErr}, NoopAncient{})

	if got := ReadTransactionInfo(failing, txID); got != nil {
		t.Fatalf("ReadTransactionInfo hot read error = %+v, want nil compatibility miss", got)
	}
	info, ok, err := ReadTransactionInfoStrict(failing, txID)
	if !errors.Is(err, wantErr) || ok || info != nil {
		t.Fatalf("ReadTransactionInfoStrict hot read error = %+v/%v/%v, want hot error", info, ok, err)
	}
}

func TestReadTransactionInfoStrictSurfacesColdTransactionPositionError(t *testing.T) {
	db := NewMemoryChainDB()
	txID := bytes.Repeat([]byte{0xd0}, common.HashLength)
	if err := WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{
		{Id: txID, Fee: 700, BlockNumber: 7, BlockTimeStamp: 7000},
	}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	wantErr := errors.New("cold tx position corrupt")
	var hash common.Hash
	copy(hash[:], txID)
	db.SetChainIndexReader(failingTxPositionChainIndex{
		tx:     hash,
		block:  7,
		posErr: wantErr,
	})

	if got := ReadTransactionInfo(db, txID); got != nil {
		t.Fatalf("ReadTransactionInfo cold tx position error = %+v, want nil compatibility miss", got)
	}
	info, ok, err := ReadTransactionInfoStrict(db, txID)
	if !errors.Is(err, wantErr) || ok || info != nil {
		t.Fatalf("ReadTransactionInfoStrict cold tx position error = %+v/%v/%v, want cold position error", info, ok, err)
	}
}

func TestTransactionIndexRejectsMalformedHash(t *testing.T) {
	db := NewMemoryChainDB()
	txHash := []byte{0xcc}
	if err := WriteTransactionIndex(db, txHash, 42); err == nil || !strings.Contains(err.Error(), "transaction hash length 1") {
		t.Fatalf("WriteTransactionIndex malformed hash err = %v, want hash length error", err)
	}
	if _, err := db.Get(txKey(txHash)); err == nil {
		t.Fatal("WriteTransactionIndex malformed hash created a raw row")
	}
	if got := ReadTransactionIndex(db, txHash); got != nil {
		t.Fatalf("ReadTransactionIndex malformed hash = %d, want nil", *got)
	}
	if _, ok, err := ReadTransactionIndexStrict(db, txHash); err == nil || ok || !strings.Contains(err.Error(), "transaction hash length 1") {
		t.Fatalf("ReadTransactionIndexStrict malformed hash ok=%v err=%v, want hash length error", ok, err)
	}
	if err := DeleteTransactionIndex(db, txHash); err == nil || !strings.Contains(err.Error(), "transaction hash length 1") {
		t.Fatalf("DeleteTransactionIndex malformed hash err = %v, want hash length error", err)
	}
	if err := DeleteTransactionInfo(db, txHash); err == nil || !strings.Contains(err.Error(), "transaction hash length 1") {
		t.Fatalf("DeleteTransactionInfo malformed hash err = %v, want hash length error", err)
	}
}

func TestReadTransactionIndex_NotFound(t *testing.T) {
	db := NewMemoryChainDB()
	got := ReadTransactionIndex(db, bytes.Repeat([]byte{0x00}, 32))
	if got != nil {
		t.Fatal("expected nil for missing tx index")
	}
	if num, ok, err := ReadTransactionIndexStrict(db, bytes.Repeat([]byte{0x00}, 32)); err != nil || ok || num != 0 {
		t.Fatalf("ReadTransactionIndexStrict missing = %d/%v/%v, want 0/false/nil", num, ok, err)
	}
}

type failingTxChainIndex struct {
	err error
}

func (f failingTxChainIndex) BlockNumberByHash(hash common.Hash) (uint64, bool, error) {
	return 0, false, nil
}

func (f failingTxChainIndex) TransactionBlockNumberByHash(hash common.Hash) (uint64, bool, error) {
	return 0, false, f.err
}

type failingTxPositionChainIndex struct {
	tx     common.Hash
	block  uint64
	posErr error
}

func (f failingTxPositionChainIndex) BlockNumberByHash(hash common.Hash) (uint64, bool, error) {
	return 0, false, nil
}

func (f failingTxPositionChainIndex) TransactionBlockNumberByHash(hash common.Hash) (uint64, bool, error) {
	if hash == f.tx {
		return f.block, true, nil
	}
	return 0, false, nil
}

func (f failingTxPositionChainIndex) TransactionIndexByHash(hash common.Hash) (ChainIndexTxLookup, bool, error) {
	if hash == f.tx {
		return ChainIndexTxLookup{}, false, f.posErr
	}
	return ChainIndexTxLookup{}, false, nil
}

type failingTxInfoHotStore struct {
	ethdb.KeyValueStore
	getKey []byte
	getErr error
	hasErr error
}

func (s failingTxInfoHotStore) Has(key []byte) (bool, error) {
	if bytes.Equal(key, s.getKey) && s.hasErr != nil {
		return false, s.hasErr
	}
	return s.KeyValueStore.Has(key)
}

func (s failingTxInfoHotStore) Get(key []byte) ([]byte, error) {
	if bytes.Equal(key, s.getKey) && s.getErr != nil {
		return nil, s.getErr
	}
	return s.KeyValueStore.Get(key)
}

type failingAncientReader struct {
	kind string
	err  error
}

func (f failingAncientReader) Ancient(kind string, number uint64) ([]byte, error) {
	if kind == f.kind {
		return nil, f.err
	}
	return nil, ErrNotInAncient
}

func (f failingAncientReader) AncientRange(kind string, start, count, maxBytes uint64) ([][]byte, error) {
	if kind == f.kind {
		return nil, f.err
	}
	return nil, ErrNotInAncient
}

func (f failingAncientReader) AncientCount(kind string) (uint64, error) {
	if kind == f.kind {
		return 0, f.err
	}
	return 0, nil
}

func (f failingAncientReader) HasAncient(kind string, number uint64) (bool, error) {
	if kind == f.kind {
		return false, f.err
	}
	return false, nil
}

type countingTxIndexAncientReader struct {
	*fakeAncient
	coverage   uint64
	candidates map[[32]byte][]uint64
	blockReads int
	infoReads  int
}

func (a *countingTxIndexAncientReader) Ancient(kind string, number uint64) ([]byte, error) {
	switch kind {
	case ancientBlocks:
		a.blockReads++
	case ancientTxInfos:
		a.infoReads++
	}
	return a.fakeAncient.Ancient(kind, number)
}

func (a *countingTxIndexAncientReader) TransactionIndexCandidates(hash [32]byte) ([]uint64, error) {
	return append([]uint64(nil), a.candidates[hash]...), nil
}

func (a *countingTxIndexAncientReader) TransactionIndexCoverage() uint64 {
	return a.coverage
}

func TestTransactionOrdinalFastPathAndFallback(t *testing.T) {
	const (
		blockNum  = uint64(42)
		txCount   = 50
		targetIdx = 37
	)
	blockPB := newBlockProto(blockNum, 42_000)
	blockPB.Transactions = make([]*corepb.Transaction, txCount)
	txHashes := make([]common.Hash, txCount)
	infos := make([]*corepb.TransactionInfo, txCount)
	for i := 0; i < txCount; i++ {
		txPB := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  int64(42_000 + i),
				Expiration: int64(50_000 + i),
				Data:       []byte{byte(i), byte(i >> 8), 0xaa},
			},
		}
		blockPB.Transactions[i] = txPB
		txHashes[i] = types.NewTransactionFromPB(txPB).Hash()
		infos[i] = &corepb.TransactionInfo{
			Id:             txHashes[i][:],
			Fee:            int64(1000 + i),
			BlockNumber:    int64(blockNum),
			BlockTimeStamp: 42_000,
		}
	}
	block := types.NewBlockFromPB(blockPB)
	blockRaw, err := block.Marshal()
	if err != nil {
		t.Fatalf("marshal block: %v", err)
	}
	compactInfos, blockTS, err := compactTransactionInfosByBlock(blockNum, infos, "test")
	if err != nil {
		t.Fatalf("compact infos: %v", err)
	}
	infosRaw, err := marshalTransactionInfosByBlock(blockNum, compactInfos, blockTS)
	if err != nil {
		t.Fatalf("marshal infos: %v", err)
	}

	// Neighbor block 41 for fingerprint collision testing (does NOT contain target tx).
	otherBlockPB := newBlockProto(blockNum-1, 41_000)
	otherBlockPB.Transactions = []*corepb.Transaction{{
		RawData: &corepb.TransactionRaw{Timestamp: 41_001, Expiration: 49_001, Data: []byte{0xde, 0xad}},
	}}
	otherBlockRaw, err := types.NewBlockFromPB(otherBlockPB).Marshal()
	if err != nil {
		t.Fatalf("marshal neighbor block: %v", err)
	}

	targetHash := txHashes[targetIdx]
	exactLoc, err := EncodeTransactionLocation(blockNum, targetIdx)
	if err != nil {
		t.Fatalf("EncodeTransactionLocation exact: %v", err)
	}
	if gotBlock := TransactionIndexLocationBlock(exactLoc); gotBlock != blockNum {
		t.Fatalf("TransactionIndexLocationBlock = %d, want %d", gotBlock, blockNum)
	}
	if gotOrd, ok := TransactionIndexLocationOrdinal(exactLoc); !ok || gotOrd != targetIdx {
		t.Fatalf("TransactionIndexLocationOrdinal = %d/%t, want %d/true", gotOrd, ok, targetIdx)
	}
	if gotOrd, ok := TransactionIndexLocationOrdinal(blockNum); ok || gotOrd != 0 {
		t.Fatalf("legacy TransactionIndexLocationOrdinal = %d/%t, want 0/false", gotOrd, ok)
	}

	newTestDB := func(candidates []uint64) (*ChainDB, *countingTxIndexAncientReader) {
		anc := &countingTxIndexAncientReader{
			fakeAncient: newFakeAncient(),
			coverage:    blockNum + 1,
			candidates:  map[[32]byte][]uint64{targetHash: candidates},
		}
		anc.put(ancientBlocks, blockNum, blockRaw)
		anc.put(ancientTxInfos, blockNum, infosRaw)
		anc.put(ancientBlocks, blockNum-1, otherBlockRaw)
		return NewChainDB(NewMemoryDatabase(), anc), anc
	}

	t.Run("exact_packed_ordinal_single_block_read", func(t *testing.T) {
		db, anc := newTestDB([]uint64{exactLoc})

		tx, gotBlock, idx, ok, err := ReadTransactionByHashStrict(db, targetHash[:])
		if err != nil || !ok || tx == nil || gotBlock == nil || gotBlock.Number() != blockNum || idx != targetIdx {
			t.Fatalf("ReadTransactionByHashStrict = ok:%t idx:%d err:%v", ok, idx, err)
		}
		if anc.blockReads != 1 {
			t.Fatalf("ReadTransactionByHashStrict blockReads = %d, want 1", anc.blockReads)
		}

		anc.blockReads, anc.infoReads = 0, 0
		info, ok, err := ReadTransactionInfoStrict(db, targetHash[:])
		if err != nil || !ok || info == nil || info.Fee != int64(1000+targetIdx) || !bytes.Equal(info.Id, targetHash[:]) {
			t.Fatalf("ReadTransactionInfoStrict = %+v ok:%t err:%v", info, ok, err)
		}
		if anc.blockReads != 1 || anc.infoReads != 1 {
			t.Fatalf("ReadTransactionInfoStrict reads blocks=%d infos=%d, want 1/1", anc.blockReads, anc.infoReads)
		}

		anc.blockReads, anc.infoReads = 0, 0
		info, tx, gotBlock, idx, allInfos, ok, err := ReadTransactionReceiptDataStrict(db, targetHash[:])
		if err != nil || !ok || info == nil || tx == nil || gotBlock == nil || idx != targetIdx || len(allInfos) != txCount || info.Fee != int64(1000+targetIdx) {
			t.Fatalf("ReadTransactionReceiptDataStrict = ok:%t idx:%d len(infos):%d err:%v", ok, idx, len(allInfos), err)
		}
		if anc.blockReads != 1 || anc.infoReads != 1 {
			t.Fatalf("ReadTransactionReceiptDataStrict reads blocks=%d infos=%d, want 1/1", anc.blockReads, anc.infoReads)
		}

		anc.blockReads = 0
		lookup, ok, err := db.TransactionIndexByHash(targetHash)
		if err != nil || !ok || lookup.BlockNum != blockNum || lookup.TxIndex != targetIdx {
			t.Fatalf("TransactionIndexByHash = %+v ok:%t err:%v", lookup, ok, err)
		}
		if anc.blockReads != 1 {
			t.Fatalf("TransactionIndexByHash blockReads = %d, want 1", anc.blockReads)
		}
	})

	t.Run("out_of_range_and_mismatched_ordinal_fallbacks", func(t *testing.T) {
		outOfRangeLoc, err := EncodeTransactionLocation(blockNum, 999)
		if err != nil {
			t.Fatal(err)
		}
		mismatchedLoc, err := EncodeTransactionLocation(blockNum, 5)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			loc  uint64
		}{
			{name: "out_of_range_ordinal", loc: outOfRangeLoc},
			{name: "mismatched_ordinal", loc: mismatchedLoc},
			{name: "legacy_block_only", loc: blockNum},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db, anc := newTestDB([]uint64{tc.loc})
				tx, gotBlock, idx, ok, err := ReadTransactionByHashStrict(db, targetHash[:])
				if err != nil || !ok || tx == nil || gotBlock == nil || idx != targetIdx {
					t.Fatalf("ReadTransactionByHashStrict(%s) = ok:%t idx:%d err:%v", tc.name, ok, idx, err)
				}
				if anc.blockReads != 1 {
					t.Fatalf("ReadTransactionByHashStrict(%s) blockReads = %d, want 1", tc.name, anc.blockReads)
				}
				anc.blockReads, anc.infoReads = 0, 0
				info, ok, err := ReadTransactionInfoStrict(db, targetHash[:])
				if err != nil || !ok || info == nil || info.Fee != int64(1000+targetIdx) {
					t.Fatalf("ReadTransactionInfoStrict(%s) = %+v ok:%t err:%v", tc.name, info, ok, err)
				}
				if anc.blockReads != 1 || anc.infoReads != 1 {
					t.Fatalf("ReadTransactionInfoStrict(%s) reads blocks=%d infos=%d, want 1/1", tc.name, anc.blockReads, anc.infoReads)
				}
			})
		}
	})

	t.Run("fingerprint_collision_skips_false_candidate_and_never_false_positives", func(t *testing.T) {
		falseLoc, err := EncodeTransactionLocation(blockNum-1, 0)
		if err != nil {
			t.Fatal(err)
		}
		db, _ := newTestDB([]uint64{falseLoc, exactLoc})
		tx, gotBlock, idx, ok, err := ReadTransactionByHashStrict(db, targetHash[:])
		if err != nil || !ok || tx == nil || gotBlock == nil || gotBlock.Number() != blockNum || idx != targetIdx {
			t.Fatalf("collision ReadTransactionByHashStrict = ok:%t block:%v idx:%d err:%v", ok, gotBlock, idx, err)
		}

		// Unknown hash whose truncated fingerprint collides with block 42 slot 37 must NOT match.
		missingHash := bytes.Repeat([]byte{0x99}, common.HashLength)
		anc := &countingTxIndexAncientReader{
			fakeAncient: newFakeAncient(),
			coverage:    blockNum + 1,
			candidates:  map[[32]byte][]uint64{},
		}
		var missingKey [32]byte
		copy(missingKey[:], missingHash)
		anc.candidates[missingKey] = []uint64{exactLoc}
		anc.put(ancientBlocks, blockNum, blockRaw)
		anc.put(ancientTxInfos, blockNum, infosRaw)
		missingDB := NewChainDB(NewMemoryDatabase(), anc)
		if tx, _, _, ok, err := ReadTransactionByHashStrict(missingDB, missingHash); err != nil || ok || tx != nil {
			t.Fatalf("colliding unknown hash = tx:%v ok:%t err:%v, want nil/false/nil", tx, ok, err)
		}
	})

	t.Run("hot_packed_location_and_fail_closed_mismatched_receipt_id", func(t *testing.T) {
		hotDB := NewMemoryChainDB()
		if err := WriteBlock(hotDB, block); err != nil {
			t.Fatal(err)
		}
		if err := WriteCompactTransactionInfosByBlock(hotDB, blockNum, infos); err != nil {
			t.Fatal(err)
		}
		if err := WriteTransactionLocation(hotDB, targetHash[:], blockNum, targetIdx); err != nil {
			t.Fatal(err)
		}
		tx, gotBlock, idx, ok, err := ReadTransactionByHashStrict(hotDB, targetHash[:])
		if err != nil || !ok || tx == nil || gotBlock == nil || idx != targetIdx {
			t.Fatalf("hot packed ReadTransactionByHashStrict = ok:%t idx:%d err:%v", ok, idx, err)
		}
		info, tx2, _, idx2, allInfos, ok, err := ReadTransactionReceiptDataStrict(hotDB, targetHash[:])
		if err != nil || !ok || info == nil || tx2 == nil || idx2 != targetIdx || len(allInfos) != txCount || info.Fee != int64(1000+targetIdx) {
			t.Fatalf("hot packed ReadTransactionReceiptDataStrict = ok:%t idx:%d err:%v", ok, idx2, err)
		}

		// Corrupt an explicit receipt ID in the block and ensure ValidateTransactionInfosForBlock still fails closed.
		corruptInfos := make([]*corepb.TransactionInfo, len(infos))
		for i, item := range infos {
			corruptInfos[i] = proto.Clone(item).(*corepb.TransactionInfo)
		}
		corruptInfos[10].Id = bytes.Repeat([]byte{0xee}, common.HashLength)
		if err := WriteTransactionInfosByBlock(hotDB, blockNum, corruptInfos); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ReadTransactionInfoStrict(hotDB, targetHash[:]); err == nil || !strings.Contains(err.Error(), "does not match canonical tx") {
			t.Fatalf("ReadTransactionInfoStrict corrupt explicit id err=%v, want canonical tx mismatch", err)
		}
		if _, _, _, _, _, _, err := ReadTransactionReceiptDataStrict(hotDB, targetHash[:]); err == nil || !strings.Contains(err.Error(), "does not match canonical tx") {
			t.Fatalf("ReadTransactionReceiptDataStrict corrupt explicit id err=%v, want canonical tx mismatch", err)
		}
	})
}

type ownedValueTxIndexWriter struct {
	ethdb.KeyValueStore
	ownedCalls int
}

func (w *ownedValueTxIndexWriter) PutOwnedValue(key, value []byte) error {
	w.ownedCalls++
	return w.Put(key, value)
}

func TestWriteTransactionIndicesMatchesSingleWriter(t *testing.T) {
	txs := make([]*types.Transaction, 8)
	for i := range txs {
		txs[i] = types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp: int64(1000 + i),
				RefBlockBytes: []byte{
					byte(i), byte(i + 1),
				},
			},
		})
	}
	const blockNum = uint64(20_400_123)

	plainDB := NewMemoryChainDB()
	if err := WriteTransactionIndices(plainDB, txs, blockNum); err != nil {
		t.Fatalf("WriteTransactionIndices(plain): %v", err)
	}
	ownedStore := &ownedValueTxIndexWriter{KeyValueStore: NewMemoryDatabase()}
	if err := WriteTransactionIndices(ownedStore, txs, blockNum); err != nil {
		t.Fatalf("WriteTransactionIndices(owned): %v", err)
	}
	if ownedStore.ownedCalls != len(txs) {
		t.Fatalf("ownedCalls = %d, want %d", ownedStore.ownedCalls, len(txs))
	}
	for i, tx := range txs {
		h := tx.Hash()
		got, ok, err := ReadTransactionIndexStrict(plainDB, h[:])
		if err != nil || !ok || got != blockNum {
			t.Fatalf("tx[%d] plain = (%d,%v,%v), want (%d,true,nil)", i, got, ok, err, blockNum)
		}
		rawVal, err := ownedStore.Get(txKey(h[:]))
		if err != nil || len(rawVal) != 8 || binary.BigEndian.Uint64(rawVal) != blockNum {
			t.Fatalf("tx[%d] owned raw = (%x,%v)", i, rawVal, err)
		}
	}
	if err := WriteTransactionIndices(plainDB, nil, blockNum); err != nil {
		t.Fatalf("WriteTransactionIndices(empty): %v", err)
	}
	if err := WriteTransactionIndices(plainDB, []*types.Transaction{nil}, blockNum); err == nil {
		t.Fatal("WriteTransactionIndices accepted nil transaction")
	}
}

type noopKVWriter struct{}

func (noopKVWriter) Put(_, _ []byte) error { return nil }
func (noopKVWriter) Delete(_ []byte) error { return nil }

func BenchmarkWriteTransactionIndices(b *testing.B) {
	txs := make([]*types.Transaction, 200)
	for i := range txs {
		txs[i] = types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp: int64(2000 + i),
				RefBlockBytes: []byte{
					byte(i >> 8), byte(i),
				},
			},
		})
		_ = txs[i].Hash()
	}
	var w noopKVWriter
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := WriteTransactionIndices(w, txs, 20_400_000+uint64(i)); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCompactTransactionInfosByBlockAllFieldsAndUnknownFallback(t *testing.T) {
	if !transactionInfoCompactFieldLayoutOK {
		t.Fatal("transactionInfoCompactFieldLayoutOK is false; update shallow copy fields to match corepb.TransactionInfo")
	}
	full := &corepb.TransactionInfo{
		Id:                            bytes.Repeat([]byte{0x11}, 32),
		Fee:                           12345,
		BlockNumber:                   77,
		BlockTimeStamp:                77_000,
		ContractResult:                [][]byte{{0x01, 0x02}, {0x03}},
		ContractAddress:               bytes.Repeat([]byte{0x41}, 21),
		Receipt:                       &corepb.ResourceReceipt{EnergyUsage: 500, NetFee: 10, Result: corepb.Transaction_Result_SUCCESS},
		Log:                           []*corepb.TransactionInfo_Log{{Address: bytes.Repeat([]byte{0x22}, 20), Topics: [][]byte{bytes.Repeat([]byte{0x33}, 32)}, Data: []byte{4, 5}}},
		Result:                        corepb.TransactionInfo_FAILED,
		ResMessage:                    []byte("revert"),
		AssetIssueID:                  "1000007",
		WithdrawAmount:                11,
		UnfreezeAmount:                22,
		InternalTransactions:          []*corepb.InternalTransaction{{Hash: bytes.Repeat([]byte{0x44}, 32), Rejected: true, Extra: "x"}},
		ExchangeReceivedAmount:        33,
		ExchangeInjectAnotherAmount:   44,
		ExchangeWithdrawAnotherAmount: 55,
		ExchangeId:                    66,
		ShieldedTransactionFee:        77,
		OrderId:                       []byte{0x55, 0x66},
		OrderDetails:                  []*corepb.MarketOrderDetail{{MakerOrderId: []byte{1}, TakerOrderId: []byte{2}, FillSellQuantity: 3, FillBuyQuantity: 4}},
		PackingFee:                    88,
		WithdrawExpireAmount:          99,
		CancelUnfreezeV2Amount:        map[string]int64{"ENERGY": 111},
	}
	withUnknown := proto.Clone(full).(*corepb.TransactionInfo)
	withUnknown.ProtoReflect().SetUnknown(receiptReuseBytesField(999, []byte{0xca, 0xfe}))

	for name, src := range map[string]*corepb.TransactionInfo{
		"standard-all-fields": full,
		"with-unknown-fields": withUnknown,
	} {
		t.Run(name, func(t *testing.T) {
			before := proto.Clone(src).(*corepb.TransactionInfo)
			compact, ts, err := compactTransactionInfosByBlock(77, []*corepb.TransactionInfo{src}, "test")
			if err != nil {
				t.Fatalf("compactTransactionInfosByBlock: %v", err)
			}
			if ts != 77_000 {
				t.Fatalf("blockTimestamp = %d, want 77000", ts)
			}
			// Input must remain completely unmodified.
			if !proto.Equal(before, src) {
				t.Fatal("input TransactionInfo was mutated")
			}
			// Reference oracle via proto.Clone.
			want := proto.Clone(before).(*corepb.TransactionInfo)
			want.Id = nil
			want.BlockNumber = 0
			want.BlockTimeStamp = 0
			if !proto.Equal(want, compact[0]) {
				t.Fatalf("compacted proto mismatch:\ngot:  %v\nwant: %v", compact[0], want)
			}
			gotBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(compact[0])
			if err != nil {
				t.Fatal(err)
			}
			wantBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("wire bytes differ: got=%x want=%x", gotBytes, wantBytes)
			}
		})
	}
}

func BenchmarkWriteCompactTransactionInfosByBlock(b *testing.B) {
	infos := make([]*corepb.TransactionInfo, 500)
	for i := range infos {
		infos[i] = &corepb.TransactionInfo{
			Id:             bytes.Repeat([]byte{byte(i)}, 32),
			Fee:            1000 + int64(i),
			BlockNumber:    83_600_000,
			BlockTimeStamp: 1_750_000_000_000,
			Receipt:        &corepb.ResourceReceipt{EnergyUsage: 25_000, EnergyUsageTotal: 25_000, NetUsage: 345, Result: corepb.Transaction_Result_SUCCESS},
			Log: []*corepb.TransactionInfo_Log{{
				Address: bytes.Repeat([]byte{0xaa}, 20),
				Topics:  [][]byte{bytes.Repeat([]byte{0xbb}, 32), bytes.Repeat([]byte{0xcc}, 32)},
				Data:    bytes.Repeat([]byte{0xdd}, 64),
			}},
		}
	}
	var w noopKVWriter
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := WriteCompactTransactionInfosByBlock(w, 83_600_000, infos); err != nil {
			b.Fatal(err)
		}
	}
}

func TestReadTransaction_AncientV4CanonicalHashAndWireAliasRejection(t *testing.T) {
	// Build a block with a normal tx at slot 0 and a non-canonical unknown-field
	// tx at slot 1 whose CanonicalJavaTransactionHash(tx) != tx.Hash().
	var unk []byte
	unk = protowire.AppendTag(unk, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 7)
	unk = protowire.AppendTag(unk, 50, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 3)

	normalTxPB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  10_000,
			Expiration: 20_000,
			Data:       []byte("normal-tx"),
		},
	}
	aliasRaw := &corepb.TransactionRaw{
		RefBlockBytes: []byte{0x01, 0x02},
		RefBlockHash:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Timestamp:     10_001,
		Expiration:    20_001,
	}
	aliasRaw.ProtoReflect().SetUnknown(unk)
	aliasTxPB := &corepb.Transaction{RawData: aliasRaw}

	aliasTx := types.NewTransactionFromPB(aliasTxPB)
	wireHash := aliasTx.Hash()
	canonHash := types.CanonicalJavaTransactionHash(aliasTx)
	if wireHash == canonHash {
		t.Fatalf("fixture requires distinct wire and canonical hashes, both %x", wireHash)
	}

	const blockNum uint64 = 77
	const aliasIdx = 1
	blockPB := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: int64(blockNum), Timestamp: 77_000},
		},
		Transactions: []*corepb.Transaction{normalTxPB, aliasTxPB},
	}
	block := types.NewBlockFromPB(blockPB)
	blockRaw, err := block.Marshal()
	if err != nil {
		t.Fatalf("marshal block: %v", err)
	}
	// Ancient V2 stores compacted TransactionInfos with Id omitted.
	infosRaw, err := marshalTransactionInfosByBlock(blockNum, []*corepb.TransactionInfo{
		{Fee: 100},
		{Fee: 200},
	}, 77_000)
	if err != nil {
		t.Fatalf("marshal infos: %v", err)
	}

	exactLoc, err := EncodeTransactionLocation(blockNum, aliasIdx)
	if err != nil {
		t.Fatalf("EncodeTransactionLocation: %v", err)
	}
	mismatchedOrdLoc, err := EncodeTransactionLocation(blockNum, 0)
	if err != nil {
		t.Fatalf("EncodeTransactionLocation mismatched: %v", err)
	}

	newDB := func(canonCands, wireCands []uint64) *ChainDB {
		anc := &countingTxIndexAncientReader{
			fakeAncient: newFakeAncient(),
			coverage:    blockNum + 1,
			candidates: map[[32]byte][]uint64{
				canonHash: canonCands,
				wireHash:  wireCands,
			},
		}
		anc.put(ancientBlocks, blockNum, blockRaw)
		anc.put(ancientTxInfos, blockNum, infosRaw)
		return NewChainDB(NewMemoryDatabase(), anc)
	}

	for _, tc := range []struct {
		name  string
		cands []uint64
	}{
		{name: "exact_ordinal", cands: []uint64{exactLoc}},
		{name: "mismatched_ordinal_fallback", cands: []uint64{mismatchedOrdLoc}},
		{name: "legacy_block_only", cands: []uint64{blockNum}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newDB(tc.cands, []uint64{exactLoc})

			// 1. Canonical Java hash MUST resolve cleanly across all post-freeze read paths.
			tx, gotBlk, idx, ok, err := ReadTransactionByHashStrict(db, canonHash[:])
			if err != nil || !ok || tx == nil || gotBlk == nil || gotBlk.Number() != blockNum || idx != aliasIdx {
				t.Fatalf("ReadTransactionByHashStrict(canon) = (ok=%v, idx=%d, err=%v)", ok, idx, err)
			}
			info, ok, err := ReadTransactionInfoStrict(db, canonHash[:])
			if err != nil || !ok || info == nil || info.Fee != 200 || !bytes.Equal(info.Id, canonHash[:]) {
				t.Fatalf("ReadTransactionInfoStrict(canon) = (%+v, ok=%v, err=%v)", info, ok, err)
			}
			info2, tx2, gotBlk2, idx2, allInfos, ok, err := ReadTransactionReceiptDataStrict(db, canonHash[:])
			if err != nil || !ok || info2 == nil || tx2 == nil || gotBlk2 == nil || idx2 != aliasIdx || len(allInfos) != 2 || info2.Fee != 200 {
				t.Fatalf("ReadTransactionReceiptDataStrict(canon) = (ok=%v, idx=%d, err=%v)", ok, idx2, err)
			}
			gotNum, ok, err := ReadTransactionIndexSinceStrict(db, canonHash[:], blockNum)
			if err != nil || !ok || gotNum != blockNum {
				t.Fatalf("ReadTransactionIndexSinceStrict(canon) = (%d, ok=%v, err=%v)", gotNum, ok, err)
			}
			lookup, ok, err := db.TransactionIndexByHash(canonHash)
			if err != nil || !ok || lookup.BlockNum != blockNum || lookup.TxIndex != aliasIdx {
				t.Fatalf("TransactionIndexByHash(canon) = (%+v, ok=%v, err=%v)", lookup, ok, err)
			}

			// 2. Non-canonical wire alias MUST still be rejected even if a candidate slot collides.
			if tx, _, _, ok, err := ReadTransactionByHashStrict(db, wireHash[:]); err != nil || ok || tx != nil {
				t.Fatalf("ReadTransactionByHashStrict(wireAlias) = (tx=%v, ok=%v, err=%v), want nil/false/nil", tx != nil, ok, err)
			}
			if info, ok, err := ReadTransactionInfoStrict(db, wireHash[:]); err != nil || ok || info != nil {
				t.Fatalf("ReadTransactionInfoStrict(wireAlias) = (info=%v, ok=%v, err=%v), want nil/false/nil", info != nil, ok, err)
			}
			if num, ok, err := ReadTransactionIndexSinceStrict(db, wireHash[:], 0); err != nil || ok || num != 0 {
				t.Fatalf("ReadTransactionIndexSinceStrict(wireAlias) = (%d, ok=%v, err=%v), want 0/false/nil", num, ok, err)
			}
		})
	}
}

func TestCompactTxInfoScratchPoolCapClearAndNoRetain(t *testing.T) {
	if compactTxInfoPoolMaxCap <= 0 || compactTxInfoPoolMaxCap > 2048 {
		t.Fatalf("compactTxInfoPoolMaxCap = %d out of expected bounds", compactTxInfoPoolMaxCap)
	}
	if got := (&compactTxInfoScratch{}).backingBytes(); got > compactTxInfoScratchMaxBytes {
		t.Fatalf("empty scratch bytes = %d > %d", got, compactTxInfoScratchMaxBytes)
	}
	maxSized := &compactTxInfoScratch{
		compact: make([]*corepb.TransactionInfo, 0, compactTxInfoPoolMaxCap),
		shallow: make([]corepb.TransactionInfo, 0, compactTxInfoPoolMaxCap),
	}
	computedBytes := int(unsafe.Sizeof(*maxSized)) +
		cap(maxSized.compact)*int(unsafe.Sizeof((*corepb.TransactionInfo)(nil))) +
		cap(maxSized.shallow)*int(unsafe.Sizeof(corepb.TransactionInfo{}))
	if computedBytes > compactTxInfoScratchMaxBytes || maxSized.backingBytes() != computedBytes {
		t.Fatalf("maxSized scratch bytes = %d (backing=%d) > %d (cap=%d)", computedBytes, maxSized.backingBytes(), compactTxInfoScratchMaxBytes, compactTxInfoPoolMaxCap)
	}

	// Oversized scratch (> max cap or > 1 MiB backing bytes, including len < cap) must be dropped without panicking or pooling.
	overCap := &compactTxInfoScratch{
		compact: make([]*corepb.TransactionInfo, 2, compactTxInfoPoolMaxCap+64),
		shallow: make([]corepb.TransactionInfo, 2, compactTxInfoPoolMaxCap+64),
	}
	overCap.compact[:cap(overCap.compact)][cap(overCap.compact)-1] = &corepb.TransactionInfo{Fee: 1}
	overCap.shallow[:cap(overCap.shallow)][cap(overCap.shallow)-1] = corepb.TransactionInfo{Fee: 2}
	if cap(overCap.compact) <= compactTxInfoPoolMaxCap {
		t.Fatalf("expected overCap > %d, got %d", compactTxInfoPoolMaxCap, cap(overCap.compact))
	}
	putCalls := 0
	releaseCompactTxInfoScratchTo(overCap, func(any) { putCalls++ })
	if putCalls != 0 {
		t.Fatalf("oversized overCap scratch pooled %d times, want 0", putCalls)
	}

	overBytesCap := compactTxInfoScratchMaxBytes/compactTxInfoEntryBytes + 64
	overBytes := &compactTxInfoScratch{
		compact: make([]*corepb.TransactionInfo, 2, overBytesCap),
		shallow: make([]corepb.TransactionInfo, 2, overBytesCap),
	}
	overBytes.compact[:cap(overBytes.compact)][cap(overBytes.compact)-1] = &corepb.TransactionInfo{Fee: 3}
	overBytes.shallow[:cap(overBytes.shallow)][cap(overBytes.shallow)-1] = corepb.TransactionInfo{Fee: 4}
	if overBytes.backingBytes() <= compactTxInfoScratchMaxBytes {
		t.Fatalf("expected overBytes fixture > %d, got %d", compactTxInfoScratchMaxBytes, overBytes.backingBytes())
	}
	releaseCompactTxInfoScratchTo(overBytes, func(any) { putCalls++ })
	if putCalls != 0 {
		t.Fatalf("oversized overBytes scratch pooled %d times, want 0", putCalls)
	}

	// Releasable scratch must zero both compact pointers and shallow structs across full capacity before pooling.
	s := acquireCompactTxInfoScratch(4)
	if s == nil {
		t.Fatal("expected non-nil scratch")
	}
	s.compact[0] = &corepb.TransactionInfo{Fee: 99}
	s.compact[2] = &corepb.TransactionInfo{Fee: 95}
	s.compact[:cap(s.compact)][cap(s.compact)-1] = &corepb.TransactionInfo{Fee: 88}
	s.shallow[0] = corepb.TransactionInfo{Fee: 77, ContractResult: [][]byte{{1, 2}}}
	s.shallow[2] = corepb.TransactionInfo{Fee: 75}
	s.shallow[:cap(s.shallow)][cap(s.shallow)-1] = corepb.TransactionInfo{Fee: 66}
	// Shrink slice len < cap so the test explicitly verifies full [:cap] clearing.
	s.compact = s.compact[:2]
	s.shallow = s.shallow[:2]
	capCompact, capShallow := cap(s.compact), cap(s.shallow)
	releaseCompactTxInfoScratchTo(s, func(v any) {
		putCalls++
		got, ok := v.(*compactTxInfoScratch)
		if !ok || got == nil {
			t.Fatalf("unexpected pooled scratch value %T", v)
		}
		if len(got.compact) != 0 || len(got.shallow) != 0 {
			t.Fatalf("release left non-zero lens: compact=%d shallow=%d", len(got.compact), len(got.shallow))
		}
		if got.compact[:capCompact][0] != nil || got.compact[:capCompact][2] != nil || got.compact[:capCompact][capCompact-1] != nil {
			t.Fatal("release did not clear compact pointers across full capacity")
		}
		if got.shallow[:capShallow][0].Fee != 0 || got.shallow[:capShallow][0].ContractResult != nil ||
			got.shallow[:capShallow][2].Fee != 0 || got.shallow[:capShallow][capShallow-1].Fee != 0 {
			t.Fatal("release did not clear shallow structs across full capacity")
		}
	})
	if putCalls != 1 {
		t.Fatalf("expected releasable scratch putCalls=1, got %d", putCalls)
	}

	// Sequential WriteCompactTransactionInfosByBlock reusing pooled scratch (after error too) must stay isolated and handle oversized blocks.
	db := NewMemoryChainDB()
	_ = WriteCompactTransactionInfosByBlock(db, 10, []*corepb.TransactionInfo{
		{Id: bytes.Repeat([]byte{1}, common.HashLength), BlockNumber: 10, BlockTimeStamp: 1000, Fee: 1},
		{Id: bytes.Repeat([]byte{2}, common.HashLength), BlockNumber: 10, BlockTimeStamp: 2000, Fee: 2},
	})
	info1 := &corepb.TransactionInfo{
		Id:             bytes.Repeat([]byte{0xAA}, common.HashLength),
		BlockNumber:    11,
		BlockTimeStamp: 3000,
		Fee:            123,
		ContractResult: [][]byte{{0x01, 0x02}},
	}
	info2 := &corepb.TransactionInfo{
		Id:             bytes.Repeat([]byte{0xBB}, common.HashLength),
		BlockNumber:    11,
		BlockTimeStamp: 3000,
		Fee:            456,
	}
	if err := WriteCompactTransactionInfosByBlock(db, 11, []*corepb.TransactionInfo{info1, info2}); err != nil {
		t.Fatalf("write block 11: %v", err)
	}
	// Trigger later pool reuse with smaller block to confirm no tail leakage.
	if err := WriteCompactTransactionInfosByBlock(db, 12, []*corepb.TransactionInfo{
		{Id: bytes.Repeat([]byte{0xCC}, common.HashLength), BlockNumber: 12, BlockTimeStamp: 4000, Fee: 789},
	}); err != nil {
		t.Fatalf("write block 12: %v", err)
	}
	got11, ok, err := ReadTransactionInfosByBlockStrict(db, 11)
	if err != nil || !ok || len(got11) != 2 || got11[0].Fee != 123 || got11[1].Fee != 456 || len(got11[0].Id) != 0 {
		t.Fatalf("block 11 mismatch: ok=%v err=%v got=%+v", ok, err, got11)
	}
	got12, ok, err := ReadTransactionInfosByBlockStrict(db, 12)
	if err != nil || !ok || len(got12) != 1 || got12[0].Fee != 789 {
		t.Fatalf("block 12 mismatch: ok=%v err=%v got=%+v", ok, err, got12)
	}

	// Giant block (> compactTxInfoPoolMaxCap) still writes cleanly without pooling oversized scratch.
	giant := make([]*corepb.TransactionInfo, compactTxInfoPoolMaxCap+5)
	for i := range giant {
		giant[i] = &corepb.TransactionInfo{BlockNumber: 13, BlockTimeStamp: 5000, Fee: int64(i + 1)}
	}
	if err := WriteCompactTransactionInfosByBlock(db, 13, giant); err != nil {
		t.Fatalf("write giant block 13: %v", err)
	}
	got13, ok, err := ReadTransactionInfosByBlockStrict(db, 13)
	if err != nil || !ok || len(got13) != len(giant) || got13[len(giant)-1].Fee != int64(len(giant)) {
		t.Fatalf("block 13 mismatch: ok=%v err=%v len=%d", ok, err, len(got13))
	}
}
