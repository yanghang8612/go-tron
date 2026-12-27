package rawdb

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

// DerivedIndexCollector is a typed ETL front-end for replay-derived rawdb
// indexes. Backfill and snapshot-build callers can add rows in block execution
// order, then Load writes the final stream in physical key order.
type DerivedIndexCollector struct {
	collector *etl.Collector
}

func NewDerivedIndexCollector(opts etl.Options) (*DerivedIndexCollector, error) {
	collector, err := etl.NewCollector(opts)
	if err != nil {
		return nil, err
	}
	return &DerivedIndexCollector{collector: collector}, nil
}

func (c *DerivedIndexCollector) TempDir() string {
	if c == nil || c.collector == nil {
		return ""
	}
	return c.collector.TempDir()
}

func (c *DerivedIndexCollector) Close() error {
	if c == nil || c.collector == nil {
		return nil
	}
	return c.collector.Close()
}

func (c *DerivedIndexCollector) Load(db ethdb.KeyValueWriter) (etl.Stats, error) {
	if c == nil || c.collector == nil {
		return etl.Stats{}, errors.New("rawdb: nil derived index collector")
	}
	return c.collector.Load(db)
}

// LoadInterruptible cooperatively aborts a recoverable derived-stage load.
// Callers must advance their stage watermark only after a successful return.
func (c *DerivedIndexCollector) LoadInterruptible(db ethdb.KeyValueWriter, interrupted func() bool) (etl.Stats, error) {
	if c == nil || c.collector == nil {
		return etl.Stats{}, errors.New("rawdb: nil derived index collector")
	}
	return c.collector.LoadInterruptible(db, interrupted)
}

func (c *DerivedIndexCollector) PutTransactionInfo(txID []byte, info *corepb.TransactionInfo) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	if err := validateTransactionInfoIDForKey(txID, info, "collect transaction info"); err != nil {
		return err
	}
	data, err := proto.Marshal(info)
	if err != nil {
		return err
	}
	return c.collector.Put(txInfoKey(txID), data)
}

// DeleteTransactionInfo removes a legacy per-transaction receipt row. Canonical
// receipt reads resolve through tx- plus tib-, so offline rebuilds use this to
// discard stale duplicate ti- rows while retaining the block-level payload.
func (c *DerivedIndexCollector) DeleteTransactionInfo(txID []byte) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	if err := validateTransactionHashKey(txID, "collect transaction info delete"); err != nil {
		return err
	}
	return c.collector.Delete(txInfoKey(txID))
}

func (c *DerivedIndexCollector) PutTransactionInfosByBlock(blockNum uint64, infos []*corepb.TransactionInfo) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	if err := validateTransactionInfosForKey(blockNum, infos, "collect transaction infos by block"); err != nil {
		return err
	}
	data, err := marshalTransactionInfosByBlock(blockNum, infos, transactionInfosBlockTimestamp(infos))
	if err != nil {
		return err
	}
	return c.collector.Put(txInfoBlockKey(blockNum), data)
}

// PutCompactTransactionInfosByBlock writes a verified canonical receipt row
// without redundant per-transaction IDs or block metadata. The matching block
// body and TransactionRet header provide those fields when readers need them.
func (c *DerivedIndexCollector) PutCompactTransactionInfosByBlock(blockNum uint64, infos []*corepb.TransactionInfo) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	compact, blockTimestamp, err := compactTransactionInfosByBlock(blockNum, infos, "collect compact transaction infos by block")
	if err != nil {
		return err
	}
	data, err := marshalTransactionInfosByBlock(blockNum, compact, blockTimestamp)
	if err != nil {
		return err
	}
	return c.collector.Put(txInfoBlockKey(blockNum), data)
}

func (c *DerivedIndexCollector) PutTransactionIndex(txHash []byte, blockNum uint64) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	if err := validateTransactionHashKey(txHash, "collect transaction index"); err != nil {
		return err
	}
	return c.collector.PutEncoded(len(txPrefix)+len(txHash), 8, func(key, value []byte) {
		n := copy(key, txPrefix)
		copy(key[n:], txHash)
		binary.BigEndian.PutUint64(value, blockNum)
	})
}

func (c *DerivedIndexCollector) PutAccountTrace(owner []byte, blockNum int64, balance int64) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	if len(owner) == 0 {
		return fmt.Errorf("account trace: empty owner")
	}
	data, err := proto.Marshal(&contractpb.AccountTrace{Balance: balance})
	if err != nil {
		return fmt.Errorf("account trace: marshal: %w", err)
	}
	return c.collector.Put(accountTraceKey(owner, blockNum), data)
}

func (c *DerivedIndexCollector) PutBlockBalanceTrace(blockNum int64, trace *contractpb.BlockBalanceTrace) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	if err := validateBlockBalanceTraceForKey(blockNum, trace, "collect block balance trace"); err != nil {
		return err
	}
	data, err := proto.Marshal(trace)
	if err != nil {
		return err
	}
	return c.collector.Put(balanceTraceKey(blockNum), data)
}

func (c *DerivedIndexCollector) PutSectionBloom(section, bitIndex uint64, bloom []byte) error {
	if c == nil || c.collector == nil {
		return errors.New("rawdb: nil derived index collector")
	}
	if err := validateSectionBloomCoordinates(section, bitIndex, "collect section bloom"); err != nil {
		return err
	}
	if err := validateSectionBloomValue(bloom, "collect section bloom"); err != nil {
		return err
	}
	return c.collector.Put(sectionBloomKey(section, bitIndex), bloom)
}
