package rawdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"

	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// CompactAncientV2Record adapts transaction-info ID compaction to the Ancient
// V2 migration hook. Non-receipt tables pass through unchanged. Malformed or
// historically exceptional rows are deliberately preserved so migration can
// never turn an unusual ordinal relationship into corrupt data.
func CompactAncientV2Record(kind string, _ uint64, data, body []byte) ([]byte, error) {
	if kind != ancientTxInfos {
		return data, nil
	}
	compact, _, _, err := CompactTransactionInfoIDsForBlock(data, body)
	if err != nil {
		return data, nil
	}
	return compact, nil
}

// CompactTransactionInfoIDsForBlock validates receipt IDs against transaction
// hashes derived directly from the matching block wire bytes before removing
// them. Unexpected historical rows pass through unchanged.
func CompactTransactionInfoIDsForBlock(retData, blockData []byte) (data []byte, infos, removed int, err error) {
	hashes, err := transactionHashesFromBlockWire(blockData)
	if err != nil {
		return nil, 0, 0, err
	}
	return compactTransactionInfoIDsForHashes(retData, hashes)
}

// AncientTransactionIndexEntries derives immutable index rows directly from
// the canonical block wire encoding. It deliberately shares the lightweight
// transaction-ID parser used by receipt compaction, avoiding allocation of a
// complete Block/Transaction protobuf graph during Ancient V2 migration.
func AncientTransactionIndexEntries(blockNum uint64, blockData []byte) ([]rawdbfreezer.TransactionIndexEntry, error) {
	hashes, err := canonicalTransactionHashesFromBlockWire(blockData)
	if err != nil {
		return nil, err
	}
	entries := make([]rawdbfreezer.TransactionIndexEntry, len(hashes))
	for ordinal, hash := range hashes {
		location, err := EncodeTransactionLocation(blockNum, ordinal)
		if err != nil {
			return nil, err
		}
		entries[ordinal] = rawdbfreezer.TransactionIndexEntry{Hash: hash, Location: location}
	}
	return entries, nil
}

func compactTransactionInfoIDsForHashes(retData []byte, hashes [][sha256.Size]byte) (data []byte, infos, removed int, err error) {
	infoCount, err := countRepeatedBytesField(retData, 3)
	if err != nil || len(hashes) != infoCount {
		return retData, infoCount, 0, err
	}
	matched := true
	if err := visitTransactionInfoIDs(retData, func(ordinal int, id []byte) error {
		if ordinal >= len(hashes) || (len(id) != 0 && !bytes.Equal(id, hashes[ordinal][:])) {
			matched = false
		}
		return nil
	}); err != nil {
		return retData, infoCount, 0, err
	}
	if !matched || infoCount == 0 {
		return retData, infoCount, 0, nil
	}
	compact, removed, err := stripTransactionInfoIDs(retData)
	return compact, infoCount, removed, err
}

// canonicalTransactionHashesFromBlockWire derives canonical Java transaction IDs
// for Ancient V2 transaction-index lookups, falling back to per-transaction
// protobuf decoding on synthetic header-less test blocks.
func canonicalTransactionHashesFromBlockWire(data []byte) ([][sha256.Size]byte, error) {
	if _, _, txHashes, err := types.ExtractBlockWireIdentity(context.Background(), data, nil); err == nil {
		hashes := make([][sha256.Size]byte, len(txHashes))
		for i, h := range txHashes {
			hashes[i] = [sha256.Size]byte(h)
		}
		return hashes, nil
	}
	count, err := countRepeatedBytesField(data, 1)
	if err != nil {
		return nil, fmt.Errorf("count block transactions: %w", err)
	}
	hashes := make([][sha256.Size]byte, 0, count)
	rest := data
	for len(rest) > 0 {
		number, wireType, tagLen := protowire.ConsumeTag(rest)
		if tagLen < 0 {
			return nil, protowire.ParseError(tagLen)
		}
		rest = rest[tagLen:]
		if number == 1 && wireType == protowire.BytesType {
			txBytes, fieldLen := protowire.ConsumeBytes(rest)
			if fieldLen < 0 {
				return nil, protowire.ParseError(fieldLen)
			}
			var txPB corepb.Transaction
			if err := proto.Unmarshal(txBytes, &txPB); err != nil {
				return nil, err
			}
			h := types.CanonicalJavaTransactionHash(types.NewTransactionFromPB(&txPB))
			hashes = append(hashes, [sha256.Size]byte(h))
			rest = rest[fieldLen:]
			continue
		}
		fieldLen := protowire.ConsumeFieldValue(number, wireType, rest)
		if fieldLen < 0 {
			return nil, protowire.ParseError(fieldLen)
		}
		rest = rest[fieldLen:]
	}
	return hashes, nil
}

// transactionHashesFromBlockWire derives wire-exact transaction IDs without
// allocating full Block and Transaction protobuf graphs. Receipt ID compaction
// intentionally uses wire-exact hashes so exceptional non-canonical wire rows
// retain their explicit TransactionInfo.Id bytes untouched.
func transactionHashesFromBlockWire(data []byte) ([][sha256.Size]byte, error) {
	count, err := countRepeatedBytesField(data, 1)
	if err != nil {
		return nil, fmt.Errorf("count block transactions: %w", err)
	}
	hashes := make([][sha256.Size]byte, 0, count)
	for len(data) > 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 {
			return nil, protowire.ParseError(tagLen)
		}
		data = data[tagLen:]
		if number == 1 && wireType == protowire.BytesType {
			transaction, fieldLen := protowire.ConsumeBytes(data)
			if fieldLen < 0 {
				return nil, protowire.ParseError(fieldLen)
			}
			rawData, err := transactionRawDataWire(transaction)
			if err != nil {
				return nil, err
			}
			hashes = append(hashes, sha256.Sum256(rawData))
			data = data[fieldLen:]
			continue
		}
		fieldLen := protowire.ConsumeFieldValue(number, wireType, data)
		if fieldLen < 0 {
			return nil, protowire.ParseError(fieldLen)
		}
		data = data[fieldLen:]
	}
	return hashes, nil
}

func transactionRawDataWire(data []byte) ([]byte, error) {
	for len(data) > 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 {
			return nil, protowire.ParseError(tagLen)
		}
		data = data[tagLen:]
		if number == 1 && wireType == protowire.BytesType {
			raw, fieldLen := protowire.ConsumeBytes(data)
			if fieldLen < 0 {
				return nil, protowire.ParseError(fieldLen)
			}
			return raw, nil
		}
		fieldLen := protowire.ConsumeFieldValue(number, wireType, data)
		if fieldLen < 0 {
			return nil, protowire.ParseError(fieldLen)
		}
		data = data[fieldLen:]
	}
	return nil, fmt.Errorf("transaction has no raw_data")
}

func visitTransactionInfoIDs(data []byte, visit func(ordinal int, id []byte) error) error {
	ordinal := 0
	for len(data) > 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 {
			return protowire.ParseError(tagLen)
		}
		data = data[tagLen:]
		if number == 3 && wireType == protowire.BytesType {
			payload, fieldLen := protowire.ConsumeBytes(data)
			if fieldLen < 0 {
				return protowire.ParseError(fieldLen)
			}
			id, err := transactionInfoWireID(payload)
			if err != nil {
				return err
			}
			if err := visit(ordinal, id); err != nil {
				return err
			}
			ordinal++
			data = data[fieldLen:]
			continue
		}
		fieldLen := protowire.ConsumeFieldValue(number, wireType, data)
		if fieldLen < 0 {
			return protowire.ParseError(fieldLen)
		}
		data = data[fieldLen:]
	}
	return nil
}

func transactionInfoWireID(data []byte) ([]byte, error) {
	for len(data) > 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 {
			return nil, protowire.ParseError(tagLen)
		}
		data = data[tagLen:]
		if number == 1 && wireType == protowire.BytesType {
			id, fieldLen := protowire.ConsumeBytes(data)
			if fieldLen < 0 {
				return nil, protowire.ParseError(fieldLen)
			}
			return id, nil
		}
		fieldLen := protowire.ConsumeFieldValue(number, wireType, data)
		if fieldLen < 0 {
			return nil, protowire.ParseError(fieldLen)
		}
		data = data[fieldLen:]
	}
	return nil, nil
}

func stripTransactionInfoIDs(retData []byte) ([]byte, int, error) {
	var out, idScratch []byte
	remaining := retData
	removed := 0
	for len(remaining) > 0 {
		field := remaining
		number, wireType, tagLen := protowire.ConsumeTag(remaining)
		if tagLen < 0 {
			return nil, 0, protowire.ParseError(tagLen)
		}
		remaining = remaining[tagLen:]
		if number != 3 || wireType != protowire.BytesType {
			fieldLen := protowire.ConsumeFieldValue(number, wireType, remaining)
			if fieldLen < 0 {
				return nil, 0, protowire.ParseError(fieldLen)
			}
			if out != nil {
				out = append(out, field[:tagLen+fieldLen]...)
			}
			remaining = remaining[fieldLen:]
			continue
		}
		payload, payloadLen := protowire.ConsumeBytes(remaining)
		if payloadLen < 0 {
			return nil, 0, protowire.ParseError(payloadLen)
		}
		compact, dropped, err := appendStrippedTransactionInfoID(idScratch, payload)
		if err != nil {
			return nil, 0, err
		}
		if dropped > 0 {
			idScratch = compact[:0]
			removed += dropped
		}
		remaining = remaining[payloadLen:]
		if out == nil {
			// A compacted row re-encodes every field 3 with canonical framing.
			// Only pass through a prefix that would already encode identically.
			if dropped == 0 && tagLen == protowire.SizeTag(3) && payloadLen == protowire.SizeBytes(len(payload)) {
				continue
			}
			out = make([]byte, 0, len(retData)-dropped)
			out = append(out, retData[:len(retData)-len(field)]...)
		}
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendBytes(out, compact)
	}
	if removed == 0 {
		return retData, 0, nil
	}
	return out, removed, nil
}

func stripTransactionInfoID(data []byte) ([]byte, int, error) {
	return appendStrippedTransactionInfoID(nil, data)
}

// appendStrippedTransactionInfoID uses dst as scratch, which must not overlap
// data. If no bytes are removed, the result aliases data and must never be
// reused as writable scratch.
func appendStrippedTransactionInfoID(dst, data []byte) ([]byte, int, error) {
	original := data
	var out []byte
	removed := 0
	for len(data) > 0 {
		number, wireType, size := protowire.ConsumeField(data)
		if size < 0 {
			return nil, 0, protowire.ParseError(size)
		}
		if number == 1 && wireType == protowire.BytesType {
			if removed == 0 {
				out = slices.Grow(dst[:0], len(original)-size)
				out = append(out, original[:len(original)-len(data)]...)
			}
			removed += size
		} else if removed > 0 {
			out = append(out, data[:size]...)
		}
		data = data[size:]
	}
	if removed == 0 {
		return original, 0, nil
	}
	return out, removed, nil
}

func countRepeatedBytesField(data []byte, wanted protowire.Number) (int, error) {
	count := 0
	for len(data) > 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 {
			return 0, protowire.ParseError(tagLen)
		}
		data = data[tagLen:]
		fieldLen := protowire.ConsumeFieldValue(number, wireType, data)
		if fieldLen < 0 {
			return 0, protowire.ParseError(fieldLen)
		}
		if number == wanted && wireType == protowire.BytesType {
			count++
		}
		data = data[fieldLen:]
	}
	return count, nil
}
