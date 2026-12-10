package rawdb

import (
	"bytes"
	"sync/atomic"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

type countingCoveredEventLogReader struct {
	calls atomic.Int64
	logs  []EventLog
}

func (r *countingCoveredEventLogReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	return true, nil
}

func (r *countingCoveredEventLogReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	_, err := r.IterateCoveredEventLogs(fromBlock, toBlock, filter, fn)
	return err
}

func (r *countingCoveredEventLogReader) IterateCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) (bool, error) {
	r.calls.Add(1)
	for _, lg := range r.logs {
		if lg.BlockNum < fromBlock || lg.BlockNum > toBlock {
			continue
		}
		cont, err := fn(lg)
		if err != nil || !cont {
			return true, err
		}
	}
	return true, nil
}

func TestAncientTxInfoCacheHitsCloneIsolationAndEventLogReset(t *testing.T) {
	kv := NewMemoryDatabase()
	defer kv.Close()

	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{Timestamp: 12345},
	})
	txHash := tx.Hash()
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 50, Timestamp: 12345},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})
	blockRaw, err := proto.Marshal(block.Proto())
	if err != nil {
		t.Fatal(err)
	}
	origInfo := &corepb.TransactionInfo{
		Id:             txHash[:],
		Fee:            777,
		BlockNumber:    50,
		BlockTimeStamp: 12345,
		Log: []*corepb.TransactionInfo_Log{{
			Address: bytes.Repeat([]byte{0x11}, 20),
			Topics:  [][]byte{bytes.Repeat([]byte{0x22}, 32)},
			Data:    bytes.Repeat([]byte{0x33}, 64),
		}},
	}
	retRaw, err := proto.Marshal(&corepb.TransactionRet{
		BlockNumber:     50,
		BlockTimeStamp:  12345,
		Transactioninfo: []*corepb.TransactionInfo{origInfo},
	})
	if err != nil {
		t.Fatal(err)
	}
	extRaw, savedBytes, err := ExternalizeTransactionInfoLogs(retRaw)
	if err != nil || savedBytes == 0 {
		t.Fatalf("ExternalizeTransactionInfoLogs err=%v savedBytes=%d", err, savedBytes)
	}

	anc := newFakeAncient()
	anc.put(AncientBlocksTable, 50, blockRaw)
	anc.put(ancientTxInfos, 50, extRaw)
	cdb := NewChainDB(kv, anc)

	ev := &countingCoveredEventLogReader{
		logs: []EventLog{{
			BlockNum:  50,
			BlockHash: block.Hash(),
			TxIndex:   0,
			TxHash:    txHash,
			LogIndex:  0,
			Address:   common.BytesToAddress(origInfo.Log[0].Address),
			Log:       origInfo.Log[0],
		}},
	}
	cdb.SetEventLogReader(ev)

	// First read misses cache and hydrates from cold eventLog reader once.
	infos1, ok, err := ReadTransactionInfosByBlockStrict(cdb, 50)
	if err != nil || !ok || len(infos1) != 1 || len(infos1[0].Log) != 1 {
		t.Fatalf("first read: ok=%v err=%v infos=%+v", ok, err, infos1)
	}
	if ev.calls.Load() != 1 {
		t.Fatalf("expected 1 eventLog call on miss, got %d", ev.calls.Load())
	}

	// Mutating caller's returned proto must NOT corrupt cached copy.
	infos1[0].Fee = 999999
	infos1[0].Log[0].Data[0] = 0xff

	// Second read must hit cache (0 additional eventLog calls) with pristine values.
	infos2, ok, err := ReadTransactionInfosByBlockStrict(cdb, 50)
	if err != nil || !ok || len(infos2) != 1 || infos2[0].Fee != 777 || infos2[0].Log[0].Data[0] != 0x33 {
		t.Fatalf("second read mismatch: ok=%v err=%v infos=%+v", ok, err, infos2)
	}
	if ev.calls.Load() != 1 {
		t.Fatalf("expected cache hit (still 1 eventLog call), got %d", ev.calls.Load())
	}

	// Re-attaching EventLogReader resets ancientTxInfos cache.
	cdb.SetEventLogReader(ev)
	if _, ok, err := ReadTransactionInfosByBlockStrict(cdb, 50); err != nil || !ok {
		t.Fatalf("post-reset read failed: ok=%v err=%v", ok, err)
	}
	if ev.calls.Load() != 2 {
		t.Fatalf("expected cache reset on SetEventLogReader (2 calls), got %d", ev.calls.Load())
	}
	_ = common.Hash{}
}
