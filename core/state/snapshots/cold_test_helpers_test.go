package snapshots

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type coldBuilderChain struct {
	db              AggregatorDB
	solidified      int64
	syncRemaining   uint64
	syncRemainingOK bool
	canonicalHashes map[uint64]common.Hash
	canonicalErrs   map[uint64]error
}

func (c *coldBuilderChain) DB() AggregatorDB { return c.db }

func (c *coldBuilderChain) LatestSolidifiedBlockNum() int64 { return c.solidified }

func (c *coldBuilderChain) SyncRemainingBlocks() (uint64, bool) {
	return c.syncRemaining, c.syncRemainingOK
}

func (c *coldBuilderChain) CanonicalBlockHash(blockNum uint64) (common.Hash, bool) {
	hash, ok, err := c.CanonicalBlockHashStrict(blockNum)
	if err != nil {
		return common.Hash{}, false
	}
	return hash, ok
}

func (c *coldBuilderChain) CanonicalBlockHashStrict(blockNum uint64) (common.Hash, bool, error) {
	if err := c.canonicalErrs[blockNum]; err != nil {
		return common.Hash{}, false, err
	}
	if c.canonicalHashes != nil {
		hash, ok := c.canonicalHashes[blockNum]
		return hash, ok, nil
	}
	return rawdb.ReadBlockHashByNumberStrict(c.db, blockNum)
}

type canonicalHashCountChain struct {
	*coldBuilderChain
	calls map[uint64]int
}

func (c *canonicalHashCountChain) CanonicalBlockHashStrict(n uint64) (common.Hash, bool, error) {
	c.calls[n]++
	return c.coldBuilderChain.CanonicalBlockHashStrict(n)
}

func coldBuilderOwner(seed byte) common.Address {
	return common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{seed}, common.AccountIDLength)...))
}

func writeColdBuilderChange(t *testing.T, db ethdb.KeyValueWriter, owner common.Address, blockNum, txNum uint64, prev string) {
	t.Helper()
	blockHash := common.Hash{byte(blockNum)}
	if err := rawdb.WriteStateTxRange(db, blockNum, blockHash, txNum, txNum); err != nil {
		t.Fatalf("write tx range block %d: %v", blockNum, err)
	}
	change := &rawdb.StateDomainChange{
		BlockNum:   blockNum,
		BlockHash:  blockHash,
		TxNum:      txNum,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      owner,
		Domain:     kvdomains.SystemReward,
		Key:        []byte{byte('k'), byte(blockNum)},
		PrevExists: true,
		Prev:       []byte(prev),
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, []*rawdb.StateDomainChange{change}); err != nil {
		t.Fatalf("write change block %d: %v", blockNum, err)
	}
}

func writeColdBuilderCanonicalBlock(t *testing.T, db ethdb.KeyValueWriter, number uint64) common.Hash {
	t.Helper()
	block := coretypes.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(number),
				Timestamp: int64(number) * 3000,
			},
		},
	})
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatalf("write canonical block %d: %v", number, err)
	}
	return block.Hash()
}

func coldBuilderEventLogBlock(t *testing.T, number uint64, logs []*corepb.TransactionInfo_Log) (*coretypes.Block, []*corepb.TransactionInfo) {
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

func seedParallelHistoryEvent(t testing.TB, db ethdb.KeyValueStore, blocks, txs, changes, payload int) {
	t.Helper()
	random := rand.New(rand.NewSource(909))
	for number := 1; number <= blocks; number++ {
		txPBs := make([]*corepb.Transaction, txs)
		infos := make([]*corepb.TransactionInfo, txs)
		for tx := range txPBs {
			txPBs[tx] = &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: int64(number*1000 + tx), Data: []byte("parallel-source")}}
			hash := coretypes.NewTransactionFromPB(txPBs[tx]).Hash()
			data := make([]byte, payload)
			random.Read(data)
			log := &corepb.TransactionInfo_Log{Address: eventLogTestAddress(byte(tx%8 + 1)), Topics: [][]byte{common.Hash{byte(tx % 16)}.Bytes()}, Data: data}
			log.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
			infos[tx] = &corepb.TransactionInfo{Id: hash.Bytes(), BlockNumber: int64(number), BlockTimeStamp: int64(number * 3000), Log: []*corepb.TransactionInfo_Log{log}}
		}
		block := coretypes.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(number), Timestamp: int64(number * 3000)}}, Transactions: txPBs})
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, uint64(number), infos); err != nil {
			t.Fatal(err)
		}
		begin := uint64((number-1)*txs + 1)
		if err := rawdb.WriteStateTxRange(db, uint64(number), block.Hash(), begin, begin+uint64(txs)-1); err != nil {
			t.Fatal(err)
		}
		rows := make([]*rawdb.StateDomainChange, 0, txs*changes)
		for tx := 0; tx < txs; tx++ {
			for j := 0; j < changes; j++ {
				prev := make([]byte, payload)
				random.Read(prev)
				key := make([]byte, 16)
				binary.BigEndian.PutUint64(key, uint64(tx))
				binary.BigEndian.PutUint64(key[8:], uint64(j))
				rows = append(rows, &rawdb.StateDomainChange{BlockNum: uint64(number), BlockHash: block.Hash(), TxNum: begin + uint64(tx), Seq: uint64(tx*changes + j + 1), FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: coldBuilderOwner(byte(tx%8 + 1)), Domain: kvdomains.ContractStorage, Key: key, PrevExists: true, Prev: prev})
			}
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
			t.Fatal(err)
		}
	}
}

func independentEventFixture(t *testing.T) (string, *coldBuilderChain) {
	t.Helper()
	dir := t.TempDir()
	kv := rawdb.NewMemoryDatabase()
	chainDB := rawdb.NewChainDB(kv, rawdb.NoopAncient{})
	var lastHash common.Hash
	for n := uint64(1); n <= 4; n++ {
		block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{{Address: eventLogTestAddress(0x51), Data: []byte{byte(n)}}})
		if err := rawdb.WriteBlock(chainDB, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(chainDB, n, infos); err != nil {
			t.Fatal(err)
		}
		lastHash = block.Hash()
	}
	if err := rawdb.WriteStageProgressWithHash(chainDB, rawdb.StageFinish, 4, lastHash); err != nil {
		t.Fatal(err)
	}
	return dir, &coldBuilderChain{db: chainDB, solidified: 4}
}

func boolGauge(v bool) int64 {
	if v {
		return 1
	}
	return 0
}
