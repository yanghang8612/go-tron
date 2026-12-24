package rawdb

import (
	"bytes"
	"fmt"
	"unicode/utf8"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const transactionRetWireMaxDepth = 16

type transactionRetWireField struct {
	kind     protoreflect.Kind
	repeated bool
	message  *transactionRetWireMessage
}

type transactionRetWireMessage struct {
	fields [32]transactionRetWireField
}

var (
	transactionRetWire     = buildTransactionRetWireMessage((&corepb.TransactionRet{}).ProtoReflect().Descriptor(), 0)
	transactionInfoWire    = buildTransactionRetWireMessage((&corepb.TransactionInfo{}).ProtoReflect().Descriptor(), 0)
	transactionRetLayoutOK = verifyTransactionRetWireLayout()
)

func verifyTransactionRetWireLayout() bool {
	if transactionRetWire == nil || transactionInfoWire == nil {
		return false
	}
	retFields := (&corepb.TransactionRet{}).ProtoReflect().Descriptor().Fields()
	if retFields.Len() != 3 {
		return false
	}
	f1 := retFields.ByNumber(1)
	f2 := retFields.ByNumber(2)
	f3 := retFields.ByNumber(3)
	if f1 == nil || f1.Kind() != protoreflect.Int64Kind || f1.IsList() ||
		f2 == nil || f2.Kind() != protoreflect.Int64Kind || f2.IsList() ||
		f3 == nil || f3.Kind() != protoreflect.MessageKind || !f3.IsList() {
		return false
	}
	infoFields := (&corepb.TransactionInfo{}).ProtoReflect().Descriptor().Fields()
	idField := infoFields.ByNumber(1)
	numField := infoFields.ByNumber(3)
	return idField != nil && idField.Kind() == protoreflect.BytesKind && !idField.IsList() &&
		numField != nil && numField.Kind() == protoreflect.Int64Kind && !numField.IsList()
}

func buildTransactionRetWireMessage(descriptor protoreflect.MessageDescriptor, depth int) *transactionRetWireMessage {
	if depth >= transactionRetWireMaxDepth || descriptor.Syntax() != protoreflect.Proto3 || descriptor.ExtensionRanges().Len() != 0 {
		return nil
	}
	message := new(transactionRetWireMessage)
	fields := descriptor.Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		number := int(field.Number())
		if number <= 0 || number >= len(message.fields) || field.IsMap() || field.IsPacked() || field.ContainingOneof() != nil || field.HasOptionalKeyword() {
			continue
		}
		rule := transactionRetWireField{kind: field.Kind(), repeated: field.IsList()}
		switch rule.kind {
		case protoreflect.BoolKind, protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.EnumKind, protoreflect.BytesKind, protoreflect.StringKind:
		case protoreflect.MessageKind:
			rule.message = buildTransactionRetWireMessage(field.Message(), depth+1)
			if rule.message == nil {
				continue
			}
		default:
			continue
		}
		message.fields[number] = rule
	}
	return message
}

// validateMessage checks a conservative subset of valid proto3 wire encodings
// that protobuf-go's proto.Unmarshal is guaranteed to accept without error.
// Any unknown field, map field, duplicate singular field, invalid UTF-8 string,
// or malformed framing returns false so callers fall back to proto.Unmarshal.
func (message *transactionRetWireMessage) validateMessage(data []byte, depth int) bool {
	if message == nil || depth >= transactionRetWireMaxDepth {
		return false
	}
	var seenSingular uint32
	for len(data) != 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 || number <= 0 || int64(number) >= int64(len(message.fields)) {
			return false
		}
		field := &message.fields[number]
		if field.kind == 0 {
			return false
		}
		if !field.repeated {
			bit := uint32(1) << uint(number)
			if seenSingular&bit != 0 {
				return false
			}
			seenSingular |= bit
		}
		data = data[tagLen:]
		switch field.kind {
		case protoreflect.BoolKind, protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.EnumKind:
			if wireType != protowire.VarintType {
				return false
			}
			_, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return false
			}
			data = data[n:]
		case protoreflect.BytesKind, protoreflect.StringKind, protoreflect.MessageKind:
			if wireType != protowire.BytesType {
				return false
			}
			value, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return false
			}
			if field.kind == protoreflect.MessageKind {
				if !field.message.validateMessage(value, depth+1) {
					return false
				}
			} else if field.kind == protoreflect.StringKind && !utf8.Valid(value) {
				return false
			}
			data = data[n:]
		default:
			return false
		}
	}
	return true
}

// validateTransactionInfoWire validates one TransactionInfo wire entry against
// blockNum and expectedTxHash without allocating a protobuf graph. Returns
// (ok, hasIDField); hasIDField is true whenever field 1 (id, bytes) appears on
// the wire (even if empty), matching stripTransactionInfoID.
func validateTransactionInfoWire(blockNum uint64, expectedTxHash common.Hash, data []byte) (bool, bool) {
	var seenSingular uint32
	hasIDField := false
	for len(data) != 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 || number <= 0 || int64(number) >= int64(len(transactionInfoWire.fields)) {
			return false, false
		}
		field := &transactionInfoWire.fields[number]
		if field.kind == 0 {
			return false, false
		}
		if !field.repeated {
			bit := uint32(1) << uint(number)
			if seenSingular&bit != 0 {
				return false, false
			}
			seenSingular |= bit
		}
		data = data[tagLen:]
		switch field.kind {
		case protoreflect.BoolKind, protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.EnumKind:
			if wireType != protowire.VarintType {
				return false, false
			}
			value, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return false, false
			}
			if number == 3 && int64(value) != 0 && int64(value) != int64(blockNum) {
				return false, false
			}
			data = data[n:]
		case protoreflect.BytesKind, protoreflect.StringKind, protoreflect.MessageKind:
			if wireType != protowire.BytesType {
				return false, false
			}
			value, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return false, false
			}
			if number == 1 {
				hasIDField = true
				if len(value) != 0 && (len(value) != common.HashLength || !bytes.Equal(value, expectedTxHash[:])) {
					return false, false
				}
			} else if field.kind == protoreflect.MessageKind {
				if !field.message.validateMessage(value, 2) {
					return false, false
				}
			} else if field.kind == protoreflect.StringKind && !utf8.Valid(value) {
				return false, false
			}
			data = data[n:]
		default:
			return false, false
		}
	}
	return true, hasIDField
}

// validateTransactionRetWireForHashes validates a non-empty TransactionRet
// payload directly on protobuf wire bytes for the non-externalized direct V2
// freezer path. Any mismatch, unknown/map field, duplicate singular field, or
// malformed framing returns ok=false so the caller falls back to proto.Unmarshal
// and produces the exact authoritative validation result and error message.
func validateTransactionRetWireForHashes(number uint64, txHashes []common.Hash, data []byte) (ok bool, hasAnyIDField bool) {
	if !transactionRetLayoutOK {
		return false, false
	}
	var seenSingular uint32
	infoCount := 0
	for len(data) != 0 {
		fieldNum, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 || fieldNum <= 0 || int64(fieldNum) >= int64(len(transactionRetWire.fields)) {
			return false, false
		}
		field := &transactionRetWire.fields[fieldNum]
		if field.kind == 0 {
			return false, false
		}
		if !field.repeated {
			bit := uint32(1) << uint(fieldNum)
			if seenSingular&bit != 0 {
				return false, false
			}
			seenSingular |= bit
		}
		data = data[tagLen:]
		switch fieldNum {
		case 1, 2:
			if wireType != protowire.VarintType {
				return false, false
			}
			value, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return false, false
			}
			if fieldNum == 1 && int64(value) != 0 && int64(value) != int64(number) {
				return false, false
			}
			data = data[n:]
		case 3:
			if wireType != protowire.BytesType {
				return false, false
			}
			payload, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return false, false
			}
			if infoCount >= len(txHashes) {
				return false, false
			}
			entryOK, entryHasID := validateTransactionInfoWire(number, txHashes[infoCount], payload)
			if !entryOK {
				return false, false
			}
			if entryHasID {
				hasAnyIDField = true
			}
			infoCount++
			data = data[n:]
		default:
			return false, false
		}
	}
	if number == 0 && infoCount == 0 {
		return true, hasAnyIDField
	}
	if infoCount != len(txHashes) {
		return false, false
	}
	return true, hasAnyIDField
}

// PrepareAncientV2TransactionInfos performs the strict direct-freezer coverage
// checks before applying the ordinary Ancient V2 receipt codec. The decoded
// receipt belongs exclusively to this call and is consumed by externalization;
// data and body remain immutable. Typed transaction hashes validate coverage,
// while the codec independently uses body wire hashes to decide ID stripping.
func PrepareAncientV2TransactionInfos(number uint64, txs []*types.Transaction, data, body []byte, externalize bool) ([]byte, error) {
	return prepareAncientV2TransactionInfosWithValidator(number, len(txs), data, body, externalize, func(infos []*corepb.TransactionInfo) error {
		return ValidateTransactionInfosForBlock(number, txs, infos, "chain freezer append")
	})
}

// PrepareAncientV2TransactionInfosForHashes performs the strict direct-freezer
// coverage checks using precomputed canonical transaction hashes before applying
// the ordinary Ancient V2 receipt codec.
func PrepareAncientV2TransactionInfosForHashes(number uint64, txHashes []common.Hash, data, body []byte, externalize bool) ([]byte, error) {
	if !externalize && len(data) > 0 {
		if ok, hasIDField := validateTransactionRetWireForHashes(number, txHashes, data); ok {
			if !hasIDField {
				// No TransactionInfo entry carries field 1 (id), so
				// CompactAncientV2Record / stripTransactionInfoIDs is an exact no-op.
				return data, nil
			}
			return CompactAncientV2Record(ancientTxInfos, number, data, body)
		}
	}
	return prepareAncientV2TransactionInfosWithValidator(number, len(txHashes), data, body, externalize, func(infos []*corepb.TransactionInfo) error {
		return ValidateTransactionInfosForHashes(number, txHashes, infos, "chain freezer append")
	})
}

func prepareAncientV2TransactionInfosWithValidator(number uint64, txCount int, data, body []byte, externalize bool, validate func([]*corepb.TransactionInfo) error) ([]byte, error) {
	if len(data) == 0 {
		if number == 0 {
			if err := validate(nil); err != nil {
				return nil, err
			}
		} else if txCount != 0 {
			return nil, fmt.Errorf("freezer: missing transaction info coverage for block %d with %d transactions", number, txCount)
		}
		// Preserve the codec's existing empty-row behavior, including the
		// externalizer's error for an empty non-genesis row.
		if externalize {
			return CompactAncientV2RecordWithExternalLogs(ancientTxInfos, number, data, body)
		}
		return CompactAncientV2Record(ancientTxInfos, number, data, body)
	}
	var ret corepb.TransactionRet
	if err := proto.Unmarshal(data, &ret); err != nil {
		return nil, fmt.Errorf("freezer: decode tx infos for block %d: %w", number, err)
	}
	if ret.BlockNumber != 0 && ret.BlockNumber != int64(number) {
		return nil, fmt.Errorf("freezer: tx infos row %d contains block number %d", number, ret.BlockNumber)
	}
	if err := validate(ret.Transactioninfo); err != nil {
		return nil, err
	}
	if !externalize {
		return CompactAncientV2Record(ancientTxInfos, number, data, body)
	}

	// These wire-derived hashes must not be replaced with tx.Hash(). In
	// particular duplicate/noncanonical raw_data encodings can differ.
	hashes, err := transactionHashesFromBlockWire(body)
	if err != nil {
		return data, nil
	}
	compact, _, removed, err := compactTransactionInfoIDsForHashes(data, hashes)
	if err != nil {
		compact, removed = data, 0
	}
	if removed > 0 {
		// The wire stripper removed every bytes-typed ID field, including
		// duplicates. Synchronize only those known fields in our owned graph;
		// unknown fields and all other decoded values are unchanged.
		for _, info := range ret.Transactioninfo {
			info.Id = nil
		}
	}
	if !transactionInfoLogsMatchHashes(number, &ret, hashes) {
		return compact, nil
	}
	external, _, err := externalizeDecodedTransactionInfoLogs(compact, &ret)
	return external, err
}
