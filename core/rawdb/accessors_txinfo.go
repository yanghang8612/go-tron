package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"unsafe"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ancientTxInfos names the freezer table holding marshalled
// `corepb.TransactionRet` blobs keyed by block number (the same payload
// `tib-<num>` stores in Pebble).
const ancientTxInfos = AncientTxInfosTable

// WriteTransactionInfo stores a single TransactionInfo indexed by txID.
func WriteTransactionInfo(db ethdb.KeyValueWriter, txID []byte, info *corepb.TransactionInfo) error {
	if err := validateTransactionInfoIDForKey(txID, info, "write transaction info"); err != nil {
		return err
	}
	return putProtoValue(db, txInfoKey(txID), info)
}

// HasHotTransactionInfo reports whether the legacy per-transaction
// `ti-<txid>` row exists in the hot key-value store. It deliberately does not
// consult per-block TransactionRet rows or cold indexes: callers use it only
// to migrate or prune the redundant physical row without suppressing the
// receipt-by-ID fallback path.
func HasHotTransactionInfo(db ethdb.KeyValueReader, txID []byte) (bool, error) {
	if err := validateTransactionHashKey(txID, "check hot transaction info"); err != nil {
		return false, err
	}
	if db == nil {
		return false, fmt.Errorf("rawdb: nil database during check hot transaction info")
	}
	return db.Has(txInfoKey(txID))
}

// ReadTransactionInfo retrieves a TransactionInfo by txID. A transaction
// lookup plus the canonical per-block TransactionRet is authoritative; the
// legacy hot `ti-<txid>` row is used only when that block-level coverage is
// unavailable. A ChainDB with a cold chain-index sidecar can resolve txID ->
// block number and read the TransactionRet payload from ancient storage.
func ReadTransactionInfo(db *ChainDB, txID []byte) *corepb.TransactionInfo {
	info, ok, err := ReadTransactionInfoStrict(db, txID)
	if err != nil || !ok {
		return nil
	}
	return info
}

// ReadTransactionInfoStrict retrieves a TransactionInfo by txID and surfaces
// malformed hot rows, corrupt per-block TransactionRet payloads, and
// hash/index mismatches as data errors.
func ReadTransactionInfoStrict(db *ChainDB, txID []byte) (*corepb.TransactionInfo, bool, error) {
	if err := validateTransactionHashKey(txID, "read transaction info"); err != nil {
		return nil, false, err
	}
	if info, ok, err := readTransactionInfoFromCanonicalBlock(db, txID); err != nil || ok {
		return info, ok, err
	}
	return readLegacyTransactionInfo(db, txID)
}

func readTransactionInfoFromCanonicalBlock(db *ChainDB, txID []byte) (*corepb.TransactionInfo, bool, error) {
	blockNum, ordinal, hasOrdinal, hasIndex, err := readHotTransactionLocationStrict(db, txID)
	if err != nil {
		return nil, hasIndex, err
	}
	hasHotIndex := hasIndex
	if !hasIndex {
		if hit, ok, err := readAncientTransactionHitStrict(db, txID); err != nil {
			return nil, false, err
		} else if ok {
			if data, hasRaw, rawErr := readAncientTransactionInfosStrict(db, hit.blockNum); rawErr != nil {
				return nil, hasRaw, rawErr
			} else if hasRaw {
				ck := makeAncientTxInfoCacheKey(hit.blockNum, data)
				if info, totalInfos, cached, err := db.ancientTxInfos.getAt(ck, hit.txIndex, hit.block); err != nil {
					return nil, true, err
				} else if cached {
					if totalInfos == len(hit.block.Transactions()) {
						if hit.txIndex >= totalInfos || info == nil {
							return nil, false, nil
						}
						if len(info.Id) == 0 {
							info.Id = append([]byte(nil), txID...)
						}
						return info, true, nil
					}
				}
				infos, err := decodeTransactionRetForBlockWithBlock(db, data, hit.blockNum, hit.block)
				if err != nil {
					return nil, true, err
				}
				if err := ValidateTransactionInfosForBlock(hit.blockNum, hit.block.Transactions(), infos, "read transaction info"); err != nil {
					return nil, true, err
				}
				db.ancientTxInfos.putValidated(ck, infos, hit.block.Hash())
				if hit.txIndex >= len(infos) {
					return nil, false, nil
				}
				info := infos[hit.txIndex]
				if len(info.Id) == 0 {
					info.Id = append([]byte(nil), txID...)
				}
				return info, true, nil
			}
			infos, hasInfos, err := readTransactionInfosByBlockStrict(db, hit.blockNum, hit.block)
			if err != nil || !hasInfos {
				return nil, hasInfos, err
			}
			if err := ValidateTransactionInfosForBlock(hit.blockNum, hit.block.Transactions(), infos, "read transaction info"); err != nil {
				return nil, true, err
			}
			if hit.txIndex >= len(infos) {
				return nil, false, nil
			}
			info := infos[hit.txIndex]
			if len(info.Id) == 0 {
				info.Id = append([]byte(nil), txID...)
			}
			return info, true, nil
		}
		blockNum, hasIndex, err = readColdChainIndexBlockNumberByHash(db, txID)
		if err != nil || !hasIndex {
			return nil, hasIndex, err
		}
	}
	infos, hasInfos, err := ReadTransactionInfosByBlockStrict(db, blockNum)
	if err != nil || !hasInfos {
		return nil, hasInfos, err
	}
	if hasHotIndex {
		if info, ok, err := transactionInfoByReadableBlockPositionWithHint(db, txID, blockNum, ordinal, hasOrdinal, infos, "read transaction info"); err != nil || ok {
			return info, ok, err
		}
		if info, ok, err := transactionInfoByExplicitIDPosition(txID, blockNum, infos, "read transaction info by explicit id"); err != nil || ok {
			return info, ok, err
		}
	}
	lookup, ok, err := readColdTransactionIndexByHash(db, txID)
	if err != nil {
		return nil, false, err
	}
	if ok && lookup.BlockNum == blockNum {
		tx, matchesBlock, err := matchColdTransactionPosition(db, txID, lookup)
		if err != nil {
			return nil, true, err
		}
		if !matchesBlock {
			return nil, true, fmt.Errorf("rawdb: cold transaction index position block %d tx %d does not match transaction %x", lookup.BlockNum, lookup.TxIndex, txID)
		}
		if int(lookup.TxIndex) < len(infos) {
			info := infos[lookup.TxIndex]
			if len(info.GetId()) == 0 && transactionInfoBlockNumberMatches(info.BlockNumber, blockNum) {
				info.Id = append([]byte(nil), txID...)
				return info, true, nil
			}
			if err := validateTransactionInfoIDForKey(txID, info, "read transaction info by cold position"); err != nil {
				if tx == nil || !matchesTransactionIndexHash(tx, info.GetId()) {
					return info, true, err
				}
			}
			if transactionInfoBlockNumberMatches(info.BlockNumber, blockNum) {
				return info, true, nil
			}
			return info, true, fmt.Errorf("rawdb: transaction info block number %d does not match indexed block %d during read transaction info by cold position", info.BlockNumber, blockNum)
		}
		return nil, true, fmt.Errorf("rawdb: cold transaction index position %d outside transaction info coverage %d for block %d", lookup.TxIndex, len(infos), blockNum)
	}
	if info, ok, err := transactionInfoByReadableBlockPosition(db, txID, blockNum, infos, "read transaction info"); err != nil || ok {
		return info, ok, err
	}
	return transactionInfoByExplicitIDPosition(txID, blockNum, infos, "read transaction info by explicit id")
}

// ReadTransactionReceiptDataStrict resolves a transaction's canonical receipt
// along with its transaction proto, containing block, block-local index, and
// per-block receipt slice in a single block and TransactionRet read when
// canonical block coverage is available. For cold-sidecar or legacy-only
// fallbacks without a loaded block, tx/block/blockInfos may be nil while info
// is returned so callers can fall back to standard lookups after visibility
// gating.
func ReadTransactionReceiptDataStrict(db *ChainDB, txID []byte) (*corepb.TransactionInfo, *corepb.Transaction, *types.Block, int, []*corepb.TransactionInfo, bool, error) {
	if err := validateTransactionHashKey(txID, "read transaction info"); err != nil {
		return nil, nil, nil, 0, nil, false, err
	}
	if blockNum, ordinal, hasOrdinal, ok, err := readHotTransactionLocationStrict(db, txID); err != nil {
		return nil, nil, nil, 0, nil, ok, err
	} else if ok {
		infos, hasInfos, err := ReadTransactionInfosByBlockStrict(db, blockNum)
		if err != nil {
			return nil, nil, nil, 0, nil, hasInfos, err
		}
		if hasInfos {
			block, hasBlock, err := ReadBlockStrict(db, blockNum)
			if err != nil {
				return nil, nil, nil, 0, nil, true, err
			}
			if hasBlock {
				info, tx, txIndex, err := transactionInfoFromLoadedBlock(block, txID, blockNum, infos, ordinal, hasOrdinal, "read transaction info")
				if err != nil {
					return nil, nil, nil, 0, nil, true, err
				}
				if info != nil {
					return info, tx.Proto(), block, txIndex, infos, true, nil
				}
			}
		}
		info, found, err := ReadTransactionInfoStrict(db, txID)
		return info, nil, nil, 0, nil, found, err
	}
	if hit, ok, err := readAncientTransactionHitStrict(db, txID); err != nil {
		return nil, nil, nil, 0, nil, false, err
	} else if ok {
		infos, hasInfos, err := ReadTransactionInfosByBlockStrict(db, hit.blockNum)
		if err != nil {
			return nil, nil, nil, 0, nil, hasInfos, err
		}
		if hasInfos {
			if err := ValidateTransactionInfosForBlock(hit.blockNum, hit.block.Transactions(), infos, "read transaction info"); err != nil {
				return nil, nil, nil, 0, nil, true, err
			}
			if hit.txIndex < len(infos) {
				info := infos[hit.txIndex]
				if len(info.Id) == 0 {
					info.Id = append([]byte(nil), txID...)
				}
				return info, hit.tx.Proto(), hit.block, hit.txIndex, infos, true, nil
			}
		}
		info, found, err := readLegacyTransactionInfo(db, txID)
		if err != nil || !found {
			return nil, nil, nil, 0, nil, found, err
		}
		return info, hit.tx.Proto(), hit.block, hit.txIndex, nil, true, nil
	}
	// A verified snapshot position is authoritative, not a scan hint. Keep
	// the block, ordinal and sibling receipts for full receipt callers even
	// when the transaction's canonical Java ID differs from its wire hash.
	if lookup, ok, err := readColdTransactionIndexByHash(db, txID); err != nil {
		return nil, nil, nil, 0, nil, false, err
	} else if ok {
		block, hasBlock, err := ReadBlockStrict(db, lookup.BlockNum)
		if err != nil {
			return nil, nil, nil, 0, nil, false, err
		}
		if hasBlock {
			txs := block.Transactions()
			if uint64(lookup.TxIndex) >= uint64(len(txs)) || !matchesTransactionIndexHash(txs[lookup.TxIndex], txID) {
				return nil, nil, nil, 0, nil, true, fmt.Errorf("rawdb: cold transaction index position block %d tx %d does not match transaction %x", lookup.BlockNum, lookup.TxIndex, txID)
			}
			infos, hasInfos, err := ReadTransactionInfosForBlockStrict(db, block)
			if err != nil {
				return nil, nil, nil, 0, nil, hasInfos, err
			}
			if hasInfos {
				if err := ValidateTransactionInfosForBlock(lookup.BlockNum, txs, infos, "read transaction info"); err != nil {
					return nil, nil, nil, 0, nil, true, err
				}
				if uint64(lookup.TxIndex) < uint64(len(infos)) {
					info := infos[lookup.TxIndex]
					if len(info.Id) == 0 {
						info.Id = bytes.Clone(txID)
					}
					return info, txs[lookup.TxIndex].Proto(), block, int(lookup.TxIndex), infos, true, nil
				}
			}
		}
	}
	info, ok, err := ReadTransactionInfoStrict(db, txID)
	return info, nil, nil, 0, nil, ok, err
}

func readLegacyTransactionInfo(db *ChainDB, txID []byte) (*corepb.TransactionInfo, bool, error) {
	data, ok, err := readValueThenVerifyMiss(db, txInfoKey(txID), fmt.Sprintf("transaction info %x", txID), nil)
	if err != nil || !ok {
		return nil, ok, err
	}
	info := &corepb.TransactionInfo{}
	if err := proto.Unmarshal(data, info); err != nil {
		return nil, true, err
	}
	if err := validateTransactionInfoIDForKey(txID, info, "read legacy transaction info"); err != nil {
		return info, true, err
	}
	return info, true, nil
}

func transactionInfoByExplicitIDPosition(txID []byte, blockNum uint64, infos []*corepb.TransactionInfo, context string) (*corepb.TransactionInfo, bool, error) {
	for _, info := range infos {
		if info == nil || len(info.Id) == 0 {
			continue
		}
		if !bytes.Equal(info.Id, txID) {
			continue
		}
		if err := validateTransactionInfoIDForKey(txID, info, context); err != nil {
			return info, true, err
		}
		if transactionInfoBlockNumberMatches(info.BlockNumber, blockNum) {
			return info, true, nil
		}
		return info, true, fmt.Errorf("rawdb: transaction info block number %d does not match indexed block %d during %s", info.BlockNumber, blockNum, context)
	}
	return nil, false, nil
}

func validateTransactionInfoIDForKey(txID []byte, info *corepb.TransactionInfo, context string) error {
	if info == nil {
		return fmt.Errorf("rawdb: nil transaction info during %s", context)
	}
	if err := validateTransactionHashKey(txID, context); err != nil {
		return err
	}
	if len(info.Id) == 0 {
		return nil
	}
	if len(info.Id) != common.HashLength {
		return fmt.Errorf("rawdb: transaction info id length %d during %s", len(info.Id), context)
	}
	if !bytes.Equal(info.Id, txID) {
		return fmt.Errorf("rawdb: transaction info id %x does not match key %x during %s", info.Id, txID, context)
	}
	return nil
}

func readColdTransactionIndexByHash(db *ChainDB, txHash []byte) (ChainIndexTxLookup, bool, error) {
	var zero ChainIndexTxLookup
	if db == nil || db.chainIndex == nil || len(txHash) != common.HashLength {
		return zero, false, nil
	}
	reader, ok := db.chainIndex.(ChainIndexTxPositionReader)
	if !ok {
		return zero, false, nil
	}
	var hash common.Hash
	copy(hash[:], txHash)
	lookup, ok, err := reader.TransactionIndexByHash(hash)
	if err != nil {
		return zero, false, err
	}
	if !ok {
		return zero, false, nil
	}
	return lookup, true, nil
}

func coldTransactionPositionMatchesReadableBlock(db *ChainDB, txID []byte, lookup ChainIndexTxLookup) (bool, error) {
	_, ok, err := matchColdTransactionPosition(db, txID, lookup)
	return ok, err
}

// Below body retention, a sidecar position can still be used for an exact
// ID match. Only a readable transaction can establish a second hash alias.
func matchColdTransactionPosition(db *ChainDB, txID []byte, lookup ChainIndexTxLookup) (*types.Transaction, bool, error) {
	block, ok, err := ReadBlockStrict(db, lookup.BlockNum)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, true, nil
	}
	txs := block.Transactions()
	if uint64(lookup.TxIndex) >= uint64(len(txs)) {
		return nil, false, nil
	}
	tx := txs[lookup.TxIndex]
	return tx, matchesTransactionIndexHash(tx, txID), nil
}

func matchesTransactionIndexHash(tx *types.Transaction, want []byte) bool {
	hashes, n := TransactionIndexHashes(tx)
	for _, hash := range hashes[:n] {
		if bytes.Equal(hash[:], want) {
			return true
		}
	}
	return false
}

func findTransactionInBlock(block *types.Block, txID []byte, ordinal int, hasOrdinal bool) (*types.Transaction, int, bool) {
	txs := block.Transactions()
	if hasOrdinal && ordinal >= 0 && ordinal < len(txs) {
		if tx := txs[ordinal]; matchesTransactionIndexHash(tx, txID) {
			return tx, ordinal, true
		}
	}
	for txIndex, tx := range txs {
		if hasOrdinal && txIndex == ordinal {
			continue
		}
		if matchesTransactionIndexHash(tx, txID) {
			return tx, txIndex, true
		}
	}
	return nil, -1, false
}

// findCanonicalTransactionInBlock matches txID strictly against
// types.CanonicalJavaTransactionHash(tx), matching the keys indexed in Ancient
// tx-index V4 while preserving intentional rejection of non-canonical wire
// hash aliases.
func findCanonicalTransactionInBlock(block *types.Block, txID []byte, ordinal int, hasOrdinal bool) (*types.Transaction, int, bool) {
	txs := block.Transactions()
	if hasOrdinal && ordinal >= 0 && ordinal < len(txs) {
		if tx := txs[ordinal]; tx != nil {
			txHash := types.CanonicalJavaTransactionHash(tx)
			if bytes.Equal(txHash[:], txID) {
				return tx, ordinal, true
			}
		}
	}
	for txIndex, tx := range txs {
		if hasOrdinal && txIndex == ordinal {
			continue
		}
		if tx == nil {
			continue
		}
		txHash := types.CanonicalJavaTransactionHash(tx)
		if bytes.Equal(txHash[:], txID) {
			return tx, txIndex, true
		}
	}
	return nil, -1, false
}

func transactionIndexInReadableBlock(db *ChainDB, txID []byte, blockNum uint64) (uint32, bool, error) {
	return transactionIndexInReadableBlockWithHint(db, txID, blockNum, 0, false)
}

func transactionIndexInReadableBlockWithHint(db *ChainDB, txID []byte, blockNum uint64, ordinal int, hasOrdinal bool) (uint32, bool, error) {
	block, ok, err := ReadBlockStrict(db, blockNum)
	if err != nil {
		return 0, true, err
	}
	if !ok {
		return 0, false, nil
	}
	_, txIndex, found := findTransactionInBlock(block, txID, ordinal, hasOrdinal)
	if !found {
		return 0, true, fmt.Errorf("rawdb: transaction index points to block %d but transaction %x is not in the readable block body", blockNum, txID)
	}
	if uint64(txIndex) > uint64(^uint32(0)) {
		return 0, true, fmt.Errorf("rawdb: transaction index %d exceeds uint32 for block %d", txIndex, blockNum)
	}
	return uint32(txIndex), true, nil
}

func transactionInfoFromLoadedBlock(block *types.Block, txID []byte, blockNum uint64, infos []*corepb.TransactionInfo, ordinal int, hasOrdinal bool, context string) (*corepb.TransactionInfo, *types.Transaction, int, error) {
	txs := block.Transactions()
	if err := ValidateTransactionInfosForBlock(blockNum, txs, infos, context); err != nil {
		return nil, nil, 0, err
	}
	tx, txIndex, found := findTransactionInBlock(block, txID, ordinal, hasOrdinal)
	if !found {
		return nil, nil, 0, fmt.Errorf("rawdb: transaction index points to block %d but transaction %x is not in the readable block body", blockNum, txID)
	}
	if txIndex >= len(infos) {
		return nil, tx, txIndex, nil
	}
	if len(infos[txIndex].Id) == 0 {
		infos[txIndex].Id = append([]byte(nil), txID...)
	}
	return infos[txIndex], tx, txIndex, nil
}

func transactionInfoByReadableBlockPosition(db *ChainDB, txID []byte, blockNum uint64, infos []*corepb.TransactionInfo, context string) (*corepb.TransactionInfo, bool, error) {
	return transactionInfoByReadableBlockPositionWithHint(db, txID, blockNum, 0, false, infos, context)
}

func transactionInfoByReadableBlockPositionWithHint(db *ChainDB, txID []byte, blockNum uint64, ordinal int, hasOrdinal bool, infos []*corepb.TransactionInfo, context string) (*corepb.TransactionInfo, bool, error) {
	block, ok, err := ReadBlockStrict(db, blockNum)
	if err != nil {
		return nil, true, err
	}
	if !ok {
		return nil, false, nil
	}
	info, _, _, err := transactionInfoFromLoadedBlock(block, txID, blockNum, infos, ordinal, hasOrdinal, context)
	if err != nil {
		return nil, true, err
	}
	if info == nil {
		return nil, false, nil
	}
	return info, true, nil
}

// WriteTransactionInfosByBlock stores all TransactionInfos for a block without
// changing their payload. Use WriteCompactTransactionInfosByBlock only when a
// matching canonical block body is retained to reconstruct omitted IDs.
func WriteTransactionInfosByBlock(db ethdb.KeyValueWriter, blockNum uint64, infos []*corepb.TransactionInfo) error {
	if err := validateTransactionInfosForKey(blockNum, infos, "write transaction infos by block"); err != nil {
		return err
	}
	return writeTransactionInfosByBlock(db, blockNum, infos, transactionInfosBlockTimestamp(infos))
}

func writeTransactionInfosByBlock(db ethdb.KeyValueWriter, blockNum uint64, infos []*corepb.TransactionInfo, blockTimestamp int64) error {
	return putProtoValue(db, txInfoBlockKey(blockNum), &corepb.TransactionRet{
		BlockNumber:     int64(blockNum),
		BlockTimeStamp:  blockTimestamp,
		Transactioninfo: infos,
	})
}

func marshalTransactionInfosByBlock(blockNum uint64, infos []*corepb.TransactionInfo, blockTimestamp int64) ([]byte, error) {
	ret := &corepb.TransactionRet{
		BlockNumber:     int64(blockNum),
		BlockTimeStamp:  blockTimestamp,
		Transactioninfo: infos,
	}
	data, err := proto.Marshal(ret)
	if err != nil {
		return nil, err
	}
	return data, nil
}

// WriteCompactTransactionInfosByBlock stores a block's receipt payload without
// per-transaction Id, block number, or timestamp fields. The ID duplicates the
// canonical block body's transaction hash at the same position, while the
// block metadata is retained once in TransactionRet. Canonical execution and
// verified rebuilds can therefore save that space while readers reconstruct it.
// The input slice and its messages are never modified.
func WriteCompactTransactionInfosByBlock(db ethdb.KeyValueWriter, blockNum uint64, infos []*corepb.TransactionInfo) error {
	var scratch *compactTxInfoScratch
	if len(infos) > 0 && len(infos) <= compactTxInfoPoolMaxCap {
		scratch = acquireCompactTxInfoScratch(len(infos))
		defer releaseCompactTxInfoScratch(scratch)
	}
	compact, blockTimestamp, err := compactTransactionInfosByBlockInto(blockNum, infos, "write compact transaction infos by block", scratch)
	if err != nil {
		return err
	}
	return writeTransactionInfosByBlock(db, blockNum, compact, blockTimestamp)
}

const (
	compactTxInfoScratchMaxBytes = 1 << 20
	compactTxInfoEntryBytes      = int(unsafe.Sizeof(corepb.TransactionInfo{})) + int(unsafe.Sizeof((*corepb.TransactionInfo)(nil)))
	compactTxInfoPoolMaxCap      = min(2048, (compactTxInfoScratchMaxBytes-int(unsafe.Sizeof(compactTxInfoScratch{})))/compactTxInfoEntryBytes)
)

type compactTxInfoScratch struct {
	compact []*corepb.TransactionInfo
	shallow []corepb.TransactionInfo
}

func (s *compactTxInfoScratch) backingBytes() int {
	if s == nil {
		return 0
	}
	return int(unsafe.Sizeof(*s)) +
		cap(s.compact)*int(unsafe.Sizeof((*corepb.TransactionInfo)(nil))) +
		cap(s.shallow)*int(unsafe.Sizeof(corepb.TransactionInfo{}))
}

var compactTxInfoScratchPool = sync.Pool{
	New: func() any {
		return &compactTxInfoScratch{}
	},
}

func acquireCompactTxInfoScratch(n int) *compactTxInfoScratch {
	if n <= 0 || n > compactTxInfoPoolMaxCap {
		return nil
	}
	s := compactTxInfoScratchPool.Get().(*compactTxInfoScratch)
	if cap(s.compact) < n {
		s.compact = make([]*corepb.TransactionInfo, n)
	} else {
		s.compact = s.compact[:n]
	}
	if transactionInfoCompactFieldLayoutOK {
		if cap(s.shallow) < n {
			s.shallow = make([]corepb.TransactionInfo, n)
		} else {
			s.shallow = s.shallow[:n]
		}
	} else {
		s.shallow = s.shallow[:0]
	}
	return s
}

func releaseCompactTxInfoScratch(s *compactTxInfoScratch) {
	releaseCompactTxInfoScratchTo(s, compactTxInfoScratchPool.Put)
}

func releaseCompactTxInfoScratchTo(s *compactTxInfoScratch, put func(any)) {
	if s == nil {
		return
	}
	if s.backingBytes() > compactTxInfoScratchMaxBytes ||
		cap(s.compact) > compactTxInfoPoolMaxCap ||
		cap(s.shallow) > compactTxInfoPoolMaxCap {
		return
	}
	clear(s.compact[:cap(s.compact)])
	clear(s.shallow[:cap(s.shallow)])
	s.compact = s.compact[:0]
	s.shallow = s.shallow[:0]
	put(s)
}

var transactionInfoCompactFieldLayoutOK = verifyTransactionInfoCompactFieldLayout()

func verifyTransactionInfoCompactFieldLayout() bool {
	fields := (&corepb.TransactionInfo{}).ProtoReflect().Descriptor().Fields()
	expected := []protoreflect.FieldNumber{
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
		14, 15, 16, 17, 18, 19, 20, 21, 22,
		25, 26, 27, 28, 29,
	}
	if fields.Len() != len(expected) {
		return false
	}
	for _, num := range expected {
		if fields.ByNumber(num) == nil {
			return false
		}
	}
	return true
}

// compactTransactionInfosByBlock builds transient read-only TransactionInfo
// views with Id, BlockNumber, and BlockTimeStamp cleared for immediate
// protobuf marshaling. The input slice and its messages are never modified;
// returned entries may alias nested slices/submessages of infos and must only
// be read (never mutated).
func compactTransactionInfosByBlock(blockNum uint64, infos []*corepb.TransactionInfo, context string) ([]*corepb.TransactionInfo, int64, error) {
	return compactTransactionInfosByBlockInto(blockNum, infos, context, nil)
}

func compactTransactionInfosByBlockInto(blockNum uint64, infos []*corepb.TransactionInfo, context string, scratch *compactTxInfoScratch) ([]*corepb.TransactionInfo, int64, error) {
	if err := validateTransactionInfosForKey(blockNum, infos, context); err != nil {
		return nil, 0, err
	}
	var compact []*corepb.TransactionInfo
	var shallowBuf []corepb.TransactionInfo
	if scratch != nil {
		compact = scratch.compact[:len(infos)]
		if transactionInfoCompactFieldLayoutOK && len(infos) > 0 {
			shallowBuf = scratch.shallow[:len(infos)]
		}
	} else {
		compact = make([]*corepb.TransactionInfo, len(infos))
		if transactionInfoCompactFieldLayoutOK && len(infos) > 0 {
			shallowBuf = make([]corepb.TransactionInfo, len(infos))
		}
	}
	var blockTimestamp int64
	for i, info := range infos {
		if info.BlockTimeStamp != 0 {
			if blockTimestamp != 0 && blockTimestamp != info.BlockTimeStamp {
				return nil, 0, fmt.Errorf("rawdb: transaction info block timestamp %d at block %d index %d during %s does not match timestamp %d", info.BlockTimeStamp, blockNum, i, context, blockTimestamp)
			}
			blockTimestamp = info.BlockTimeStamp
		}
		if shallowBuf != nil && len(info.ProtoReflect().GetUnknown()) == 0 {
			dst := &shallowBuf[i]
			*dst = corepb.TransactionInfo{
				Fee:                           info.Fee,
				ContractResult:                info.ContractResult,
				ContractAddress:               info.ContractAddress,
				Receipt:                       info.Receipt,
				Log:                           info.Log,
				Result:                        info.Result,
				ResMessage:                    info.ResMessage,
				AssetIssueID:                  info.AssetIssueID,
				WithdrawAmount:                info.WithdrawAmount,
				UnfreezeAmount:                info.UnfreezeAmount,
				InternalTransactions:          info.InternalTransactions,
				ExchangeReceivedAmount:        info.ExchangeReceivedAmount,
				ExchangeInjectAnotherAmount:   info.ExchangeInjectAnotherAmount,
				ExchangeWithdrawAnotherAmount: info.ExchangeWithdrawAnotherAmount,
				ExchangeId:                    info.ExchangeId,
				ShieldedTransactionFee:        info.ShieldedTransactionFee,
				OrderId:                       info.OrderId,
				OrderDetails:                  info.OrderDetails,
				PackingFee:                    info.PackingFee,
				WithdrawExpireAmount:          info.WithdrawExpireAmount,
				CancelUnfreezeV2Amount:        info.CancelUnfreezeV2Amount,
			}
			compact[i] = dst
			continue
		}
		cloned := proto.Clone(info).(*corepb.TransactionInfo)
		cloned.Id = nil
		cloned.BlockNumber = 0
		cloned.BlockTimeStamp = 0
		compact[i] = cloned
	}
	return compact, blockTimestamp, nil
}

func transactionInfosBlockTimestamp(infos []*corepb.TransactionInfo) int64 {
	if len(infos) == 0 {
		return 0
	}
	return infos[0].BlockTimeStamp
}

// ReadTransactionInfosByBlock retrieves all TransactionInfos for a block
// number. Consults the freezer first when the requested block is below
// the ancient cutoff; falls back to `tib-<num>` in Pebble otherwise.
func ReadTransactionInfosByBlock(db *ChainDB, blockNum uint64) []*corepb.TransactionInfo {
	infos, ok, err := ReadTransactionInfosByBlockStrict(db, blockNum)
	if err != nil || !ok {
		return nil
	}
	return infos
}

// ReadTransactionInfosByBlockStrict retrieves the per-block TransactionRet row
// and reports whether a source row existed. Unlike ReadTransactionInfosByBlock,
// malformed or block-number-mismatched payloads are returned as errors so
// rebuild/snapshot publishers can fail loudly instead of treating corrupt
// coverage as an ordinary miss.
func ReadTransactionInfosByBlockStrict(db *ChainDB, blockNum uint64) ([]*corepb.TransactionInfo, bool, error) {
	return readTransactionInfosByBlockStrict(db, blockNum, nil)
}

// ReadTransactionInfosForBlockStrict retrieves the per-block TransactionRet row
// for a canonical block the caller already holds. On a pinned view, the known
// block is reused during externalized V2 event-log hydration so the reader does
// not re-read raw block bytes or re-extract wire identity; live views retain
// the independent body read.
func ReadTransactionInfosForBlockStrict(db *ChainDB, block *types.Block) ([]*corepb.TransactionInfo, bool, error) {
	if block == nil {
		return nil, false, fmt.Errorf("rawdb: nil block during read transaction infos")
	}
	var reuse *types.Block
	if db != nil {
		if pinned, ok := db.KeyValueStore.(pointread.PinnedKeyValueView); ok && pinned.IsPinnedKeyValueView() {
			reuse = block
		}
	}
	infos, ok, err := readTransactionInfosByBlockStrict(db, block.Number(), reuse)
	if err == nil && ok {
		if err := ValidateTransactionInfosForBlock(block.Number(), block.Transactions(), infos, "read transaction infos for block"); err != nil {
			return nil, true, err
		}
	}
	return infos, ok, err
}

// ReadBlockAndTransactionInfosStrict authenticates the body before decoding
// receipts. Only a pinned view permits reusing that internally read block for
// external logs; live views retain the independent hydration body read.
// The returned raw bytes back the borrowed block and must remain immutable.
func ReadBlockAndTransactionInfosStrict(db *ChainDB, blockNum uint64) ([]byte, *types.Block, []*corepb.TransactionInfo, bool, error) {
	data, ok, err := ReadBlockRawStrict(db, blockNum)
	if err != nil || !ok {
		return nil, nil, nil, ok, err
	}
	block, err := types.UnmarshalBlockBorrowed(data)
	if err != nil {
		return nil, nil, nil, true, fmt.Errorf("rawdb: block %d decode: %w", blockNum, err)
	}
	if block.Number() != blockNum {
		return nil, nil, nil, true, fmt.Errorf("rawdb: block row %d contains block number %d", blockNum, block.Number())
	}
	var reuse *types.Block
	if pinned, ok := db.KeyValueStore.(pointread.PinnedKeyValueView); ok && pinned.IsPinnedKeyValueView() {
		reuse = block
	}
	infos, _, err := readTransactionInfosByBlockStrict(db, blockNum, reuse)
	return data, block, infos, true, err
}

// ReadBlockIdentityAndTransactionInfosStrict mirrors
// ReadBlockAndTransactionInfosStrict without decoding a full Block protobuf
// tree when raw block bytes are canonical.
func ReadBlockIdentityAndTransactionInfosStrict(db *ChainDB, blockNum uint64) ([]byte, common.Hash, []common.Hash, []*corepb.TransactionInfo, bool, error) {
	data, ok, err := ReadBlockRawStrict(db, blockNum)
	if err != nil || !ok {
		return nil, common.Hash{}, nil, nil, ok, err
	}
	gotNum, blockHash, txHashes, err := types.ExtractBlockWireIdentity(context.Background(), data, nil)
	if err != nil {
		return nil, common.Hash{}, nil, nil, true, fmt.Errorf("rawdb: block %d decode: %w", blockNum, err)
	}
	if gotNum != blockNum {
		return nil, common.Hash{}, nil, nil, true, fmt.Errorf("rawdb: block row %d contains block number %d", blockNum, gotNum)
	}
	pinnedIdentity := false
	if db != nil {
		if pinned, ok := db.KeyValueStore.(pointread.PinnedKeyValueView); ok && pinned.IsPinnedKeyValueView() {
			pinnedIdentity = true
		}
	}
	infos, _, err := readTransactionInfosByBlockWithIdentityStrict(db, blockNum, pinnedIdentity, blockHash, txHashes)
	return data, blockHash, txHashes, infos, true, err
}

func readTransactionInfosByBlockWithIdentityStrict(db *ChainDB, blockNum uint64, hasIdentity bool, blockHash common.Hash, txHashes []common.Hash) ([]*corepb.TransactionInfo, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read transaction infos by block")
	}
	if data, ok, err := readAncientTransactionInfosStrict(db, blockNum); err != nil || ok {
		if err != nil {
			return nil, ok, err
		}
		ck := makeAncientTxInfoCacheKey(blockNum, data)
		if cached, hit := db.ancientTxInfos.get(ck); hit {
			return cached, true, nil
		}
		infos, err := decodeTransactionRetForBlockWithIdentity(db, data, blockNum, hasIdentity, blockHash, txHashes)
		if err == nil {
			db.ancientTxInfos.put(ck, infos)
		}
		return infos, true, err
	}
	data, ok, err := readValueThenVerifyMiss(db, txInfoBlockKey(blockNum), fmt.Sprintf("transaction infos for block %d", blockNum), nil)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		if ancientData, ancientOK, ancientErr := readAncientTransactionInfosStrict(db, blockNum); ancientErr != nil || ancientOK {
			if ancientErr != nil {
				return nil, ancientOK, ancientErr
			}
			ck := makeAncientTxInfoCacheKey(blockNum, ancientData)
			if cached, hit := db.ancientTxInfos.get(ck); hit {
				return cached, true, nil
			}
			infos, decErr := decodeTransactionRetForBlockWithIdentity(db, ancientData, blockNum, hasIdentity, blockHash, txHashes)
			if decErr == nil {
				db.ancientTxInfos.put(ck, infos)
			}
			return infos, true, decErr
		}
		return nil, false, nil
	}
	infos, err := decodeTransactionRetForBlockWithIdentity(db, data, blockNum, hasIdentity, blockHash, txHashes)
	return infos, true, err
}

func readTransactionInfosByBlockStrict(db *ChainDB, blockNum uint64, block *types.Block) ([]*corepb.TransactionInfo, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database during read transaction infos by block")
	}
	if data, ok, err := readAncientTransactionInfosStrict(db, blockNum); err != nil || ok {
		if err != nil {
			return nil, ok, err
		}
		ck := makeAncientTxInfoCacheKey(blockNum, data)
		if cached, hit := db.ancientTxInfos.get(ck); hit {
			return cached, true, nil
		}
		infos, err := decodeTransactionRetForBlockWithBlock(db, data, blockNum, block)
		if err == nil {
			db.ancientTxInfos.put(ck, infos)
		}
		return infos, true, err
	}
	data, ok, err := readValueThenVerifyMiss(db, txInfoBlockKey(blockNum), fmt.Sprintf("transaction infos for block %d", blockNum), nil)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		if ancientData, ancientOK, ancientErr := readAncientTransactionInfosStrict(db, blockNum); ancientErr != nil || ancientOK {
			if ancientErr != nil {
				return nil, ancientOK, ancientErr
			}
			ck := makeAncientTxInfoCacheKey(blockNum, ancientData)
			if cached, hit := db.ancientTxInfos.get(ck); hit {
				return cached, true, nil
			}
			infos, decErr := decodeTransactionRetForBlockWithBlock(db, ancientData, blockNum, block)
			if decErr == nil {
				db.ancientTxInfos.put(ck, infos)
			}
			return infos, true, decErr
		}
		return nil, false, nil
	}
	infos, err := decodeTransactionRetForBlockWithBlock(db, data, blockNum, block)
	return infos, true, err
}

func readAncientTransactionInfosStrict(db *ChainDB, blockNum uint64) ([]byte, bool, error) {
	if db == nil || db.AncientReader == nil {
		return nil, false, nil
	}
	data, err := db.Ancient(ancientTxInfos, blockNum)
	if err != nil {
		if errors.Is(err, ErrNotInAncient) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return data, true, nil
}

func decodeTransactionRetEnvelope(data []byte, blockNum uint64) (decodedTransactionRetStorage, *corepb.TransactionRet, error) {
	stored, err := decodeTransactionRetStorage(data)
	if err != nil {
		return decodedTransactionRetStorage{}, nil, err
	}
	ret := &corepb.TransactionRet{}
	if err := proto.Unmarshal(stored.payload, ret); err != nil {
		return decodedTransactionRetStorage{}, nil, err
	}
	if !transactionInfoBlockNumberMatches(ret.BlockNumber, blockNum) {
		return decodedTransactionRetStorage{}, nil, fmt.Errorf("rawdb: transaction ret block number %d does not match key block %d", ret.BlockNumber, blockNum)
	}
	for txIndex, info := range ret.Transactioninfo {
		if info != nil && info.BlockNumber == 0 {
			info.BlockNumber = int64(blockNum)
		}
		if info != nil && info.BlockTimeStamp == 0 && ret.BlockTimeStamp != 0 {
			info.BlockTimeStamp = ret.BlockTimeStamp
		}
		if err := validateTransactionInfoForBlockKey(blockNum, txIndex, info, "read transaction infos by block"); err != nil {
			return decodedTransactionRetStorage{}, nil, err
		}
	}
	return stored, ret, nil
}

func decodeTransactionRetForBlockWithBlock(db *ChainDB, data []byte, blockNum uint64, block *types.Block) ([]*corepb.TransactionInfo, error) {
	stored, ret, err := decodeTransactionRetEnvelope(data, blockNum)
	if err != nil {
		return nil, err
	}
	if stored.externalLogs {
		if err := hydrateExternalTransactionInfoLogsWithBlock(db, blockNum, ret.Transactioninfo, stored.expectedLogCount, block); err != nil {
			return nil, err
		}
	}
	return ret.Transactioninfo, nil
}

func decodeTransactionRetForBlockWithIdentity(db *ChainDB, data []byte, blockNum uint64, hasIdentity bool, blockHash common.Hash, txHashes []common.Hash) ([]*corepb.TransactionInfo, error) {
	stored, ret, err := decodeTransactionRetEnvelope(data, blockNum)
	if err != nil {
		return nil, err
	}
	if stored.externalLogs {
		if err := hydrateExternalTransactionInfoLogsForIdentity(db, blockNum, ret.Transactioninfo, stored.expectedLogCount, hasIdentity, blockHash, txHashes); err != nil {
			return nil, err
		}
	}
	return ret.Transactioninfo, nil
}

func transactionInfoBlockNumberMatches(got int64, want uint64) bool {
	if got == 0 {
		return true
	}
	if got < 0 {
		return false
	}
	return uint64(got) == want
}

func validateTransactionInfosForKey(blockNum uint64, infos []*corepb.TransactionInfo, context string) error {
	for txIndex, info := range infos {
		if err := validateTransactionInfoForBlockKey(blockNum, txIndex, info, context); err != nil {
			return err
		}
	}
	return nil
}

func validateTransactionInfoForBlockKey(blockNum uint64, txIndex int, info *corepb.TransactionInfo, context string) error {
	if info == nil {
		return fmt.Errorf("rawdb: nil transaction info at block %d index %d during %s", blockNum, txIndex, context)
	}
	if !transactionInfoBlockNumberMatches(info.BlockNumber, blockNum) {
		return fmt.Errorf("rawdb: transaction info block number %d at block %d index %d during %s", info.BlockNumber, blockNum, txIndex, context)
	}
	if len(info.Id) != 0 && len(info.Id) != common.HashLength {
		return fmt.Errorf("rawdb: transaction info id length %d at block %d index %d during %s", len(info.Id), blockNum, txIndex, context)
	}
	return nil
}

// PopulateTransactionInfoIDsForBlock restores omitted compact receipt IDs from
// the matching canonical transaction positions. Callers receive decoded
// per-block payloads and may safely expose the populated values to APIs.
func PopulateTransactionInfoIDsForBlock(blockNum uint64, txs []*types.Transaction, infos []*corepb.TransactionInfo, context string) error {
	if err := ValidateTransactionInfosForBlock(blockNum, txs, infos, context); err != nil {
		return err
	}
	for txIndex, info := range infos {
		if len(info.Id) != 0 {
			continue
		}
		hash := txs[txIndex].Hash()
		info.Id = append([]byte(nil), hash[:]...)
	}
	return nil
}

type mutationBatchWriter interface {
	ApplyMutationBatch(count, totalKeyBytes, totalValBytes int, next func(i int) (key, value []byte, isDelete bool)) error
}

// WriteTransactionIndex stores a tx-hash to block-number mapping.
func WriteTransactionIndex(db ethdb.KeyValueWriter, txHash []byte, blockNum uint64) error {
	if err := validateTransactionHashKey(txHash, "write transaction index"); err != nil {
		return err
	}
	num := make([]byte, 8)
	binary.BigEndian.PutUint64(num, blockNum)
	if kp, ok := db.(keyPartsOwnedValueWriter); ok {
		return kp.PutKeyPartsOwnedValue(txPrefix, txHash, num)
	}
	if owned, ok := db.(ownedValueWriter); ok {
		return owned.PutOwnedValue(txKey(txHash), num)
	}
	return db.Put(txKey(txHash), num)
}

// TransactionIndexHashes returns the deduplicated hot `tx-*` lookup hashes for
// tx: always tx.Hash(), plus CanonicalJavaTransactionHash(tx) when non-zero
// and distinct from tx.Hash(). All hot `tx-*` writers, reorg/unwind deletions,
// and frozen lookup pruners MUST enumerate hashes via this helper so canonical
// Java aliases never outlive their containing block.
func TransactionIndexHashes(tx *types.Transaction) (out [2]common.Hash, count int) {
	if tx == nil {
		return out, 0
	}
	h := tx.Hash()
	out[0] = h
	count = 1
	if canon := types.CanonicalJavaTransactionHash(tx); canon != (common.Hash{}) && canon != h {
		out[1] = canon
		count = 2
	}
	return out, count
}

// CountTransactionIndexRows returns the exact number of deduplicated hot `tx-*`
// index keys emitted by WriteTransactionIndices for txs.
func CountTransactionIndexRows(txs []*types.Transaction) int {
	return visitTransactionIndexHashes(txs, nil)
}

// visitTransactionIndexHashes enumerates unique hot keys in first-seen order.
func visitTransactionIndexHashes(txs []*types.Transaction, visit func(common.Hash)) int {
	seen := make(map[common.Hash]struct{}, len(txs))
	for _, tx := range txs {
		pair, n := TransactionIndexHashes(tx)
		for _, hash := range pair[:n] {
			if _, dup := seen[hash]; dup {
				continue
			}
			seen[hash] = struct{}{}
			if visit != nil {
				visit(hash)
			}
		}
	}
	return len(seen)
}

// WriteTransactionIndices stores tx-hash to block-number mappings for every
// transaction in txs while reusing one physical key buffer and one immutable
// 8-byte block number across the entire block. Also indexes CanonicalJavaTransactionHash
// when distinct from tx.Hash() so --freezer.disable hot tx-* lookups match V4 tx-index.
func WriteTransactionIndices(db ethdb.KeyValueWriter, txs []*types.Transaction, blockNum uint64) error {
	if len(txs) == 0 {
		return nil
	}
	for _, tx := range txs {
		if tx == nil {
			return errors.New("rawdb: nil transaction during write transaction index")
		}
	}
	hashes := make([]common.Hash, 0, len(txs))
	visitTransactionIndexHashes(txs, func(hash common.Hash) { hashes = append(hashes, hash) })
	num := make([]byte, 8)
	binary.BigEndian.PutUint64(num, blockNum)
	keyBuf := make([]byte, len(txPrefix)+common.HashLength)
	copy(keyBuf, txPrefix)
	if bw, ok := db.(mutationBatchWriter); ok {
		return bw.ApplyMutationBatch(len(hashes), len(hashes)*len(keyBuf), len(hashes)*len(num), func(i int) ([]byte, []byte, bool) {
			hash := hashes[i]
			copy(keyBuf[len(txPrefix):], hash[:])
			return keyBuf, num, false
		})
	}
	if owned, ok := db.(ownedValueWriter); ok {
		for _, hash := range hashes {
			copy(keyBuf[len(txPrefix):], hash[:])
			if err := owned.PutOwnedValue(keyBuf, num); err != nil {
				return err
			}
		}
		return nil
	}
	for _, hash := range hashes {
		copy(keyBuf[len(txPrefix):], hash[:])
		if err := db.Put(keyBuf, num); err != nil {
			return err
		}
	}
	return nil
}

// ReadTransactionIndex retrieves the block number for a tx hash. The hot
// `tx-<hash>` row is preferred; on a miss, an attached cold chain-index sidecar
// can resolve historical tx hashes without keeping every old reverse index in
// Pebble.
func ReadTransactionIndex(db *ChainDB, txHash []byte) *uint64 {
	num, ok, err := ReadTransactionIndexStrict(db, txHash)
	if err != nil || !ok {
		return nil
	}
	return &num
}

// ReadTransactionIndexStrict retrieves the block number for a tx hash and
// surfaces malformed hot rows or cold sidecar lookup errors. Boundary checks
// use this to decide solid/PBFT visibility from the lookup index before reading
// full transaction or receipt payloads.
func ReadTransactionIndexStrict(db *ChainDB, txHash []byte) (uint64, bool, error) {
	if err := validateTransactionHashKey(txHash, "read transaction index"); err != nil {
		return 0, false, err
	}
	if num, ok, err := readHotTransactionIndexStrict(db, txHash); err != nil || ok {
		return num, ok, err
	}
	if num, ok, err := readAncientTransactionIndexStrict(db, txHash); err != nil || ok {
		return num, ok, err
	}
	return readColdChainIndexBlockNumberByHash(db, txHash)
}

// ChainIndexSinceReader resolves a transaction hash against cold chain-index
// segments whose upper block bound is at least minBlock.
type ChainIndexSinceReader interface {
	TransactionBlockNumberByHashSince(hash common.Hash, minBlock uint64) (uint64, bool, error)
}

// ChainIndexSinceView is a short-lived batch-pinned ChainIndexSinceReader that
// amortizes manifest freshness checks across a batch of dup-precheck lookups.
type ChainIndexSinceView interface {
	ChainIndexSinceReader
	Close() error
}

// ChainIndexSincePinner is optionally implemented by a cold ChainIndexReader to
// provide a manifest-pinned batch view for lookups bounded by >= minBlock.
type ChainIndexSincePinner interface {
	PinChainIndexSinceReader(minBlock uint64) (ChainIndexSinceView, error)
}

// ReadTransactionIndexSinceStrict retrieves the block number for txHash if it
// appears at or after minBlock, skipping ancient tx-index runs and cold
// chain-index segments strictly below minBlock.
func ReadTransactionIndexSinceStrict(db *ChainDB, txHash []byte, minBlock uint64) (uint64, bool, error) {
	return ReadTransactionIndexSinceStrictWithCursorAndChainIndex(db, nil, nil, txHash, minBlock)
}

// ReadTransactionIndexSinceStrictWithCursor matches ReadTransactionIndexSinceStrict
// while allowing callers processing a batch of lookups to reuse a hot `tx-`
// snapshot-scoped point-read cursor instead of creating a fresh DB iterator per
// transaction.
func ReadTransactionIndexSinceStrictWithCursor(db *ChainDB, txCursor pointread.Cursor, txHash []byte, minBlock uint64) (uint64, bool, error) {
	return ReadTransactionIndexSinceStrictWithCursorAndChainIndex(db, txCursor, nil, txHash, minBlock)
}

// ReadTransactionIndexSinceStrictWithCursorAndChainIndex matches
// ReadTransactionIndexSinceStrictWithCursor and optionally consults a
// batch-pinned cold chain-index view (captured after txCursor's hot snapshot so
// cold-publish-before-hot-prune visibility has zero gap) instead of re-statting
// the snapshot manifest on every transaction.
func ReadTransactionIndexSinceStrictWithCursorAndChainIndex(db *ChainDB, txCursor pointread.Cursor, chainIndex ChainIndexSinceReader, txHash []byte, minBlock uint64) (uint64, bool, error) {
	if err := validateTransactionHashKey(txHash, "read transaction index"); err != nil {
		return 0, false, err
	}
	var (
		num uint64
		ok  bool
		err error
	)
	if txCursor != nil {
		num, _, _, ok, err = readHotTransactionLocationWithCursorStrict(txCursor, txHash)
	} else {
		num, ok, err = readHotTransactionIndexStrict(db, txHash)
	}
	if err != nil {
		return 0, false, err
	}
	if ok {
		if num < minBlock {
			return 0, false, nil
		}
		return num, true, nil
	}
	var ancientCoverage uint64
	if db != nil && db.AncientReader != nil {
		if index, ok := db.AncientReader.(AncientTransactionIndexReader); ok {
			ancientCoverage = index.TransactionIndexCoverage()
		}
	}
	if ancientCoverage > minBlock {
		if hit, ok, err := readAncientTransactionHitSinceStrict(db, txHash, minBlock); err != nil || ok {
			if err != nil || !ok {
				return 0, false, err
			}
			return hit.blockNum, true, nil
		}
	}
	if db != nil && (db.chainIndex != nil || chainIndex != nil) {
		minChainIndex := minBlock
		if ancientCoverage > minChainIndex && transactionIndexTail(db.AncientReader) <= minBlock {
			minChainIndex = ancientCoverage
		}
		var hash common.Hash
		copy(hash[:], txHash)
		if chainIndex != nil {
			num, ok, err := chainIndex.TransactionBlockNumberByHashSince(hash, minChainIndex)
			if err != nil || !ok {
				return 0, ok, err
			}
			return num, true, nil
		}
		if bounded, ok := db.chainIndex.(ChainIndexSinceReader); ok {
			num, ok, err := bounded.TransactionBlockNumberByHashSince(hash, minChainIndex)
			if err != nil || !ok {
				return 0, ok, err
			}
			return num, true, nil
		}
		num, ok, err := readColdChainIndexBlockNumberByHash(db, txHash)
		if err != nil || !ok || num < minBlock {
			return 0, false, err
		}
		return num, true, nil
	}
	return 0, false, nil
}

// ReadTransactionByHashStrict resolves txHash to its canonical transaction,
// containing block, and block-local index in a single block read. When hot
// tx-* or ancient tx-index carries a packed transaction ordinal, that slot is
// verified in O(1) before falling back to a linear scan of the block body.
func ReadTransactionByHashStrict(db *ChainDB, txHash []byte) (*corepb.Transaction, *types.Block, int, bool, error) {
	if err := validateTransactionHashKey(txHash, "read transaction by hash"); err != nil {
		return nil, nil, 0, false, err
	}
	if blockNum, ordinal, hasOrdinal, ok, err := readHotTransactionLocationStrict(db, txHash); err != nil {
		return nil, nil, 0, false, err
	} else if ok {
		return readTransactionFromBlockByHintStrict(db, txHash, blockNum, ordinal, hasOrdinal)
	}
	if hit, ok, err := readAncientTransactionHitStrict(db, txHash); err != nil {
		return nil, nil, 0, false, err
	} else if ok {
		return hit.tx.Proto(), hit.block, hit.txIndex, true, nil
	}
	if db != nil && db.chainIndex != nil && len(txHash) == common.HashLength {
		if lookup, ok, err := readColdTransactionIndexByHash(db, txHash); err != nil {
			return nil, nil, 0, false, err
		} else if ok {
			return readTransactionFromBlockByHintStrict(db, txHash, lookup.BlockNum, int(lookup.TxIndex), true)
		}
		blockNum, ok, err := readColdChainIndexBlockNumberByHash(db, txHash)
		if err != nil || !ok {
			return nil, nil, 0, false, err
		}
		return readTransactionFromBlockByHintStrict(db, txHash, blockNum, 0, false)
	}
	return nil, nil, 0, false, nil
}

func readTransactionFromBlockByHintStrict(db *ChainDB, txHash []byte, blockNum uint64, ordinal int, hasOrdinal bool) (*corepb.Transaction, *types.Block, int, bool, error) {
	block, hasBlock, err := ReadBlockStrict(db, blockNum)
	if err != nil {
		return nil, nil, 0, false, err
	}
	if !hasBlock {
		return nil, nil, 0, false, fmt.Errorf("block body missing for indexed transaction %x at block %d", txHash, blockNum)
	}
	tx, txIndex, found := findTransactionInBlock(block, txHash, ordinal, hasOrdinal)
	if !found {
		return nil, nil, 0, false, fmt.Errorf("transaction not found in block %d", blockNum)
	}
	return tx.Proto(), block, txIndex, true, nil
}

type ancientTxHit struct {
	blockNum uint64
	block    *types.Block
	tx       *types.Transaction
	txIndex  int
}

func readAncientTransactionHitStrict(db *ChainDB, txHash []byte) (ancientTxHit, bool, error) {
	return readAncientTransactionHitSinceStrict(db, txHash, 0)
}

func readAncientTransactionHitSinceStrict(db *ChainDB, txHash []byte, minBlock uint64) (ancientTxHit, bool, error) {
	var zero ancientTxHit
	if db == nil || db.AncientReader == nil || len(txHash) != common.HashLength {
		return zero, false, nil
	}
	index, ok := db.AncientReader.(AncientTransactionIndexReader)
	if !ok || index.TransactionIndexCoverage() <= minBlock {
		return zero, false, nil
	}
	var hash [32]byte
	copy(hash[:], txHash)
	var (
		candidates []uint64
		err        error
	)
	if minBlock > 0 {
		if bounded, ok := db.AncientReader.(AncientTransactionIndexSinceReader); ok {
			candidates, err = bounded.TransactionIndexCandidatesSince(hash, minBlock)
		} else {
			candidates, err = index.TransactionIndexCandidates(hash)
		}
	} else {
		candidates, err = index.TransactionIndexCandidates(hash)
	}
	if err != nil {
		return zero, false, err
	}
	for _, location := range candidates {
		blockNum := transactionIndexLocationBlock(location)
		if blockNum < minBlock {
			continue
		}
		if blockNum >= index.TransactionIndexCoverage() {
			return zero, false, fmt.Errorf("rawdb: ancient transaction index candidate block %d exceeds coverage %d", blockNum, index.TransactionIndexCoverage())
		}
		ordinal, hasOrdinal := transactionIndexLocationOrdinal(location)
		block, hasBlock, err := ReadBlockStrict(db, blockNum)
		if err != nil {
			return zero, false, err
		}
		if !hasBlock {
			continue
		}
		tx, txIndex, found := findCanonicalTransactionInBlock(block, txHash, ordinal, hasOrdinal)
		if found {
			return ancientTxHit{
				blockNum: blockNum,
				block:    block,
				tx:       tx,
				txIndex:  txIndex,
			}, true, nil
		}
	}
	return zero, false, nil
}

func readAncientTransactionIndexStrict(db *ChainDB, txHash []byte) (uint64, bool, error) {
	hit, ok, err := readAncientTransactionHitStrict(db, txHash)
	if err != nil || !ok {
		return 0, false, err
	}
	return hit.blockNum, true, nil
}

func readColdChainIndexBlockNumberByHash(db *ChainDB, txHash []byte) (uint64, bool, error) {
	if db == nil || db.chainIndex == nil || len(txHash) != common.HashLength {
		return 0, false, nil
	}
	var hash common.Hash
	copy(hash[:], txHash)
	num, ok, err := db.chainIndex.TransactionBlockNumberByHash(hash)
	if err != nil || !ok {
		return 0, ok, err
	}
	return num, true, nil
}

// HasAncientTransactionIndex reports whether an immutable transaction-index
// run covers blockNum. Replay and derived-index rebuild paths use it to avoid
// recreating historical tx-* rows after their cold replacement is published.
func HasAncientTransactionIndex(db *ChainDB, blockNum uint64) bool {
	return db != nil && db.HasAncientTransactionIndex(blockNum)
}

// ReadHotTransactionIndexStrict retrieves the block number for a tx hash from
// the hot KV store only, without consulting ancient or cold chain-index
// sidecars. Callers that know a non-expired tx cannot originate from frozen
// ancient history (past the TAPOS/expiration window) use this to avoid cold
// index probes on the block-execution hot path.
func ReadHotTransactionIndexStrict(db ethdb.KeyValueReader, txHash []byte) (uint64, bool, error) {
	if err := validateTransactionHashKey(txHash, "read transaction index"); err != nil {
		return 0, false, err
	}
	return readHotTransactionIndexStrict(db, txHash)
}

// ReadHotTransactionIndexWithCursorStrict retrieves the block number for a tx
// hash from the hot KV store using an existing point-read cursor, avoiding
// per-key snapshot/table lookup overhead on sorted batch probes.
func ReadHotTransactionIndexWithCursorStrict(txCursor pointread.Cursor, txHash []byte) (uint64, bool, error) {
	if txCursor == nil {
		return 0, false, errors.New("rawdb: nil transaction index cursor")
	}
	if err := validateTransactionHashKey(txHash, "read transaction index"); err != nil {
		return 0, false, err
	}
	blockNum, _, _, ok, err := readHotTransactionLocationWithCursorStrict(txCursor, txHash)
	return blockNum, ok, err
}

func readHotTransactionIndexStrict(db ethdb.KeyValueReader, txHash []byte) (uint64, bool, error) {
	blockNum, _, _, ok, err := readHotTransactionLocationStrict(db, txHash)
	return blockNum, ok, err
}

func decodeHotTransactionLocationStrict(txHash, data []byte) (uint64, int, bool, bool, error) {
	if len(data) != 8 {
		return 0, 0, false, true, fmt.Errorf("rawdb: transaction index %x has length %d, want 8", txHash, len(data))
	}
	location := binary.BigEndian.Uint64(data)
	ordinal, hasOrdinal := transactionIndexLocationOrdinal(location)
	return transactionIndexLocationBlock(location), ordinal, hasOrdinal, true, nil
}

func txKeyInto(buf []byte, txHash []byte) []byte {
	need := len(txPrefix) + len(txHash)
	if need <= len(buf) {
		n := copy(buf, txPrefix)
		copy(buf[n:], txHash)
		return buf[:need]
	}
	return txKey(txHash)
}

func readHotTransactionLocationWithCursorStrict(txCursor pointread.Cursor, txHash []byte) (uint64, int, bool, bool, error) {
	if len(txHash) == common.HashLength {
		if fast, ok := txCursor.(pointread.PrefixedHashCursor); ok {
			var hash [32]byte
			copy(hash[:], txHash)
			raw, valLen, exists, err := fast.GetPrefixedHash8(txPrefix, hash)
			if err != nil {
				return 0, 0, false, false, err
			}
			if !exists {
				return 0, 0, false, false, nil
			}
			if valLen != len(raw) {
				return 0, 0, false, true, fmt.Errorf("rawdb: transaction index %x has length %d, want 8", txHash, valLen)
			}
			return decodeHotTransactionLocationStrict(txHash, raw[:])
		}
	}
	return readHotTransactionLocationWithCursorViewFallback(txCursor, txHash)
}

func readHotTransactionLocationWithCursorViewFallback(txCursor pointread.Cursor, txHash []byte) (uint64, int, bool, bool, error) {
	var keyBuf [64]byte
	key := txKeyInto(keyBuf[:], txHash)
	var (
		raw    [8]byte
		valLen int
	)
	exists, err := txCursor.View(key, func(data []byte) error {
		valLen = len(data)
		if valLen == len(raw) {
			copy(raw[:], data)
		}
		return nil
	})
	if err != nil {
		return 0, 0, false, false, err
	}
	if !exists {
		return 0, 0, false, false, nil
	}
	if valLen != len(raw) {
		return 0, 0, false, true, fmt.Errorf("rawdb: transaction index %x has length %d, want 8", txHash, valLen)
	}
	return decodeHotTransactionLocationStrict(txHash, raw[:])
}

func readHotTransactionLocationStrict(db ethdb.KeyValueReader, txHash []byte) (uint64, int, bool, bool, error) {
	if db == nil {
		return 0, 0, false, false, fmt.Errorf("rawdb: nil database during read transaction index")
	}
	if len(txHash) == common.HashLength {
		if fast, ok := db.(pointread.PrefixedHash8Reader); ok {
			var hash [32]byte
			copy(hash[:], txHash)
			raw, valLen, exists, err := fast.GetPrefixedHash8(txPrefix, hash)
			if err != nil {
				return 0, 0, false, false, err
			}
			if !exists {
				return 0, 0, false, false, nil
			}
			if valLen != len(raw) {
				return 0, 0, false, true, fmt.Errorf("rawdb: transaction index %x has length %d, want 8", txHash, valLen)
			}
			return decodeHotTransactionLocationStrict(txHash, raw[:])
		}
	}
	var keyBuf [64]byte
	key := txKeyInto(keyBuf[:], txHash)
	var (
		data   []byte
		exists bool
		err    error
	)
	if reader, ok := db.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		data, exists, err = reader.GetWithPresence(key)
	} else {
		exists, err = db.Has(key)
		if err != nil {
			return 0, 0, false, false, err
		}
		if exists {
			data, err = db.Get(key)
		}
	}
	if err != nil {
		return 0, 0, false, false, err
	}
	if !exists {
		return 0, 0, false, false, nil
	}
	return decodeHotTransactionLocationStrict(txHash, data)
}

// HasAnyTransactionInfo reports whether the database contains any legacy
// per-transaction TransactionInfo (`ti-*`) rows via a single prefix seek.
func HasAnyTransactionInfo(db ethdb.Iteratee) (bool, error) {
	if db == nil {
		return false, nil
	}
	it := db.NewIterator(txInfoPrefix, nil)
	defer it.Release()
	has := it.Next()
	return has, it.Error()
}

// DeleteTransactionInfo removes the per-tx TransactionInfo row for txID.
func DeleteTransactionInfo(db ethdb.KeyValueWriter, txID []byte) error {
	if err := validateTransactionHashKey(txID, "delete transaction info"); err != nil {
		return err
	}
	return db.Delete(txInfoKey(txID))
}

// DeleteTransactionInfoInto removes the per-tx TransactionInfo row for txID
// reusing caller-provided keyBuf when large enough.
func DeleteTransactionInfoInto(db ethdb.KeyValueWriter, keyBuf, txID []byte) error {
	if err := validateTransactionHashKey(txID, "delete transaction info"); err != nil {
		return err
	}
	need := len(txInfoPrefix) + common.HashLength
	if len(keyBuf) < need {
		return db.Delete(txInfoKey(txID))
	}
	copy(keyBuf, txInfoPrefix)
	copy(keyBuf[len(txInfoPrefix):need], txID)
	return db.Delete(keyBuf[:need])
}

// DeleteTransactionInfosByBlock removes the per-block TransactionRet row for blockNum.
func DeleteTransactionInfosByBlock(db ethdb.KeyValueWriter, blockNum uint64) error {
	return db.Delete(txInfoBlockKey(blockNum))
}

// HotTransactionInfoBlockNumbersAbove returns all block numbers strictly above
// headNum that currently have a hot `tib-` per-block receipt row in db.
func HotTransactionInfoBlockNumbersAbove(db ethdb.Iteratee, headNum uint64) ([]uint64, error) {
	if db == nil || headNum == ^uint64(0) {
		return nil, nil
	}
	var start [8]byte
	binary.BigEndian.PutUint64(start[:], headNum+1)
	it := db.NewIterator(txInfoBlockPrefix, start[:])
	defer it.Release()
	var nums []uint64
	for it.Next() {
		key := it.Key()
		if len(key) != len(txInfoBlockPrefix)+8 {
			continue
		}
		num := binary.BigEndian.Uint64(key[len(txInfoBlockPrefix):])
		if num > headNum {
			nums = append(nums, num)
		}
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	return nums, nil
}

// DeleteTransactionIndex removes the tx-hash→block-number reverse index row.
func DeleteTransactionIndex(db ethdb.KeyValueWriter, txHash []byte) error {
	if err := validateTransactionHashKey(txHash, "delete transaction index"); err != nil {
		return err
	}
	return db.Delete(txKey(txHash))
}

// DeleteTransactionIndexInto removes the tx-hash→block-number reverse index row
// using a caller-owned scratch key buffer of length >= len("tx-")+32 to avoid
// per-transaction heap allocations in bulk expiry loops.
func DeleteTransactionIndexInto(db ethdb.KeyValueWriter, keyBuf, txHash []byte) error {
	if err := validateTransactionHashKey(txHash, "delete transaction index"); err != nil {
		return err
	}
	need := len(txPrefix) + common.HashLength
	if len(keyBuf) < need {
		return db.Delete(txKey(txHash))
	}
	copy(keyBuf, txPrefix)
	copy(keyBuf[len(txPrefix):need], txHash)
	return db.Delete(keyBuf[:need])
}

func validateTransactionHashKey(hash []byte, context string) error {
	if !validTransactionHashKey(hash) {
		return fmt.Errorf("rawdb: transaction hash length %d during %s", len(hash), context)
	}
	return nil
}

func validTransactionHashKey(hash []byte) bool {
	return len(hash) == common.HashLength
}
