package rawdb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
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
	logField := infoFields.ByNumber(8)
	return idField != nil && idField.Kind() == protoreflect.BytesKind && !idField.IsList() &&
		numField != nil && numField.Kind() == protoreflect.Int64Kind && !numField.IsList() &&
		logField != nil && logField.Kind() == protoreflect.MessageKind && logField.IsList()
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
// (ok, hasIDField, hasLogField); hasIDField is true whenever field 1 (id,
// bytes) appears on the wire (even if empty), matching stripTransactionInfoID,
// and hasLogField is true whenever field 8 (log, repeated message) appears on
// the wire.
func validateTransactionInfoWire(blockNum uint64, expectedTxHash common.Hash, data []byte) (bool, bool, bool) {
	var seenSingular uint32
	hasIDField := false
	hasLogField := false
	for len(data) != 0 {
		number, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 || number <= 0 || int64(number) >= int64(len(transactionInfoWire.fields)) {
			return false, false, false
		}
		field := &transactionInfoWire.fields[number]
		if field.kind == 0 {
			return false, false, false
		}
		if !field.repeated {
			bit := uint32(1) << uint(number)
			if seenSingular&bit != 0 {
				return false, false, false
			}
			seenSingular |= bit
		}
		data = data[tagLen:]
		switch field.kind {
		case protoreflect.BoolKind, protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.EnumKind:
			if wireType != protowire.VarintType {
				return false, false, false
			}
			value, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return false, false, false
			}
			if number == 3 && int64(value) != 0 && int64(value) != int64(blockNum) {
				return false, false, false
			}
			data = data[n:]
		case protoreflect.BytesKind, protoreflect.StringKind, protoreflect.MessageKind:
			if wireType != protowire.BytesType {
				return false, false, false
			}
			value, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return false, false, false
			}
			if number == 1 {
				hasIDField = true
				if len(value) != 0 && (len(value) != common.HashLength || !bytes.Equal(value, expectedTxHash[:])) {
					return false, false, false
				}
			} else if field.kind == protoreflect.MessageKind {
				if number == 8 {
					hasLogField = true
				}
				if !field.message.validateMessage(value, 2) {
					return false, false, false
				}
			} else if field.kind == protoreflect.StringKind && !utf8.Valid(value) {
				return false, false, false
			}
			data = data[n:]
		default:
			return false, false, false
		}
	}
	return true, hasIDField, hasLogField
}

// ValidateTransactionRetWireForHashes validates a non-empty TransactionRet
// payload directly on protobuf wire bytes without allocating a protobuf graph.
// Any mismatch, unknown/map field, duplicate singular field, or malformed
// framing returns ok=false so callers fall back to proto.Unmarshal.
func ValidateTransactionRetWireForHashes(number uint64, txHashes []common.Hash, data []byte) (ok, hasAnyIDField, hasAnyLogField bool) {
	return validateTransactionRetWireForHashes(number, txHashes, data)
}

// CompactAncientV2TxInfos applies receipt ID compaction to a TransactionRet
// wire record against its matching block body wire bytes.
func CompactAncientV2TxInfos(number uint64, data, body []byte) ([]byte, error) {
	return CompactAncientV2Record(ancientTxInfos, number, data, body)
}

// validateTransactionRetWireForHashes validates a non-empty TransactionRet
// payload directly on protobuf wire bytes for the direct V2 freezer path. Any
// mismatch, unknown/map field, duplicate singular field, or malformed framing
// returns ok=false so the caller falls back to proto.Unmarshal and produces
// the exact authoritative validation result and error message.
func validateTransactionRetWireForHashes(number uint64, txHashes []common.Hash, data []byte) (ok, hasAnyIDField, hasAnyLogField bool) {
	if !transactionRetLayoutOK {
		return false, false, false
	}
	var seenSingular uint32
	infoCount := 0
	for len(data) != 0 {
		fieldNum, wireType, tagLen := protowire.ConsumeTag(data)
		if tagLen < 0 || fieldNum <= 0 || int64(fieldNum) >= int64(len(transactionRetWire.fields)) {
			return false, false, false
		}
		field := &transactionRetWire.fields[fieldNum]
		if field.kind == 0 {
			return false, false, false
		}
		if !field.repeated {
			bit := uint32(1) << uint(fieldNum)
			if seenSingular&bit != 0 {
				return false, false, false
			}
			seenSingular |= bit
		}
		data = data[tagLen:]
		switch fieldNum {
		case 1, 2:
			if wireType != protowire.VarintType {
				return false, false, false
			}
			value, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return false, false, false
			}
			if fieldNum == 1 && int64(value) != 0 && int64(value) != int64(number) {
				return false, false, false
			}
			data = data[n:]
		case 3:
			if wireType != protowire.BytesType {
				return false, false, false
			}
			payload, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return false, false, false
			}
			if infoCount >= len(txHashes) {
				return false, false, false
			}
			entryOK, entryHasID, entryHasLog := validateTransactionInfoWire(number, txHashes[infoCount], payload)
			if !entryOK {
				return false, false, false
			}
			if entryHasID {
				hasAnyIDField = true
			}
			if entryHasLog {
				hasAnyLogField = true
			}
			infoCount++
			data = data[n:]
		default:
			return false, false, false
		}
	}
	if number == 0 && infoCount == 0 {
		return true, hasAnyIDField, hasAnyLogField
	}
	if infoCount != len(txHashes) {
		return false, false, false
	}
	return true, hasAnyIDField, hasAnyLogField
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
	if len(data) > 0 {
		if ok, hasIDField, hasLogField := validateTransactionRetWireForHashes(number, txHashes, data); ok && (!externalize || !hasLogField) {
			if !hasIDField {
				// No TransactionInfo entry carries field 1 (id), and either
				// externalization is disabled or no entry carries field 8 (log),
				// so receipt compaction and externalization are exact no-ops.
				return data, nil
			}
			return CompactAncientV2Record(ancientTxInfos, number, data, body)
		}
	}
	return prepareAncientV2TransactionInfosWithValidator(number, len(txHashes), data, body, externalize, func(infos []*corepb.TransactionInfo) error {
		return ValidateTransactionInfosForHashes(number, txHashes, infos, "chain freezer append")
	})
}

// PrepareAncientV2TransactionInfosDecoded applies the Ancient V2 receipt codec
// (ID compaction and optional log externalization) using an already-decoded and
// validated TransactionRet without mutating ret or any TransactionInfo entry.
// Callers (such as the fused epoch finalizer) that already decoded ret to feed
// EventLog V8 avoid a redundant proto.Unmarshal while keeping ret.Transactioninfo
// intact for subsequent event-log emission.
func PrepareAncientV2TransactionInfosDecoded(number uint64, ret *corepb.TransactionRet, txHashes []common.Hash, data, body []byte, externalize bool) ([]byte, error) {
	return prepareAncientV2TransactionInfosDecodedWithValidator(
		number,
		ret,
		data,
		body,
		externalize,
		func(infos []*corepb.TransactionInfo) error {
			return ValidateTransactionInfosForHashes(number, txHashes, infos, "chain freezer append")
		},
		func(ext bool) ([]byte, error) {
			return PrepareAncientV2TransactionInfosForHashes(number, txHashes, data, body, ext)
		},
	)
}

// PrepareAncientV2TransactionInfosDecodedForBlock is like
// PrepareAncientV2TransactionInfosDecoded for callers that have already decoded
// the authoritative transaction slice (including blocks where receipts carry an
// alternate non-canonical wire transaction hash).
func PrepareAncientV2TransactionInfosDecodedForBlock(number uint64, ret *corepb.TransactionRet, txs []*types.Transaction, data, body []byte, externalize bool) ([]byte, error) {
	return prepareAncientV2TransactionInfosDecodedWithValidator(
		number,
		ret,
		data,
		body,
		externalize,
		func(infos []*corepb.TransactionInfo) error {
			return ValidateTransactionInfosForBlock(number, txs, infos, "chain freezer append")
		},
		func(ext bool) ([]byte, error) {
			return PrepareAncientV2TransactionInfos(number, txs, data, body, ext)
		},
	)
}

// HasExternalizedTransactionRetEnvelope reports whether data begins with the
// Ancient V2 externalized-log TransactionRet envelope magic.
func HasExternalizedTransactionRetEnvelope(data []byte) bool {
	return bytes.HasPrefix(data, []byte(transactionRetEnvelopeMagic))
}

func prepareAncientV2TransactionInfosDecodedWithValidator(
	number uint64,
	ret *corepb.TransactionRet,
	data, body []byte,
	externalize bool,
	validate func([]*corepb.TransactionInfo) error,
	fallback func(bool) ([]byte, error),
) ([]byte, error) {
	if len(data) == 0 || ret == nil || bytes.HasPrefix(data, []byte(transactionRetEnvelopeMagic)) {
		return fallback(externalize)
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
	useCloneExternalizer := !transactionRetLayoutOK || !transactionInfoCompactFieldLayoutOK || len(ret.ProtoReflect().GetUnknown()) != 0

	var logCount uint64
	for _, info := range ret.Transactioninfo {
		if info == nil || len(info.ProtoReflect().GetUnknown()) != 0 {
			useCloneExternalizer = true
			continue
		}
		if uint64(len(info.Log)) > math.MaxUint64-logCount {
			return nil, errors.New("rawdb: transaction log count overflow")
		}
		logCount += uint64(len(info.Log))
	}

	// Derive wire-exact hashes from body (same authority as
	// prepareAncientV2TransactionInfosWithValidator / CompactAncientV2RecordWithExternalLogs).
	hashes, err := transactionHashesFromBlockWire(body)
	if err != nil {
		return data, nil
	}
	compact, _, removed, err := compactTransactionInfoIDsForHashes(data, hashes)
	if err != nil {
		compact, removed = data, 0
	}
	if useCloneExternalizer {
		// Reuse the already-decoded and validated TransactionRet via an owned
		// clone so unknown protobuf fields are preserved without re-unmarshaling
		// data, while keeping caller's ret untouched.
		clonedRet := proto.Clone(ret).(*corepb.TransactionRet)
		if removed > 0 {
			for _, info := range clonedRet.Transactioninfo {
				if info != nil {
					info.Id = nil
				}
			}
		}
		if !transactionInfoLogsMatchHashes(number, clonedRet, hashes) {
			return compact, nil
		}
		external, _, err := externalizeDecodedTransactionInfoLogs(compact, clonedRet)
		return external, err
	}
	if logCount == 0 {
		return compact, nil
	}
	if !transactionInfoLogsMatchHashesWithOptions(number, ret, hashes, removed > 0) {
		return compact, nil
	}

	n := len(ret.Transactioninfo)
	scratch := acquireCompactTxInfoScratch(n)
	var shallowPtrs []*corepb.TransactionInfo
	var shallowBuf []corepb.TransactionInfo
	if scratch != nil {
		defer releaseCompactTxInfoScratch(scratch)
		shallowPtrs = scratch.compact[:n]
		shallowBuf = scratch.shallow[:n]
	} else {
		shallowPtrs = make([]*corepb.TransactionInfo, n)
		shallowBuf = make([]corepb.TransactionInfo, n)
	}
	for i, info := range ret.Transactioninfo {
		dst := &shallowBuf[i]
		id := info.Id
		if removed > 0 {
			id = nil
		}
		*dst = corepb.TransactionInfo{
			Id:                            id,
			Fee:                           info.Fee,
			BlockNumber:                   info.BlockNumber,
			BlockTimeStamp:                info.BlockTimeStamp,
			ContractResult:                info.ContractResult,
			ContractAddress:               info.ContractAddress,
			Receipt:                       info.Receipt,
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
		shallowPtrs[i] = dst
	}
	shallowRet := corepb.TransactionRet{
		BlockNumber:     ret.BlockNumber,
		BlockTimeStamp:  ret.BlockTimeStamp,
		Transactioninfo: shallowPtrs,
	}
	payload, err := proto.Marshal(&shallowRet)
	if err != nil {
		return nil, fmt.Errorf("rawdb: encode transaction ret after log externalization: %w", err)
	}
	out := make([]byte, transactionRetEnvelopeHeaderSize+len(payload))
	copy(out[:8], transactionRetEnvelopeMagic)
	binary.BigEndian.PutUint32(out[8:12], transactionRetEnvelopeVersion)
	binary.BigEndian.PutUint32(out[12:16], transactionRetExternalLogs)
	binary.BigEndian.PutUint64(out[16:24], logCount)
	binary.BigEndian.PutUint32(out[24:28], crc32.Checksum(payload, transactionRetEnvelopeCRC))
	binary.BigEndian.PutUint32(out[28:32], crc32.Checksum(out[:28], transactionRetEnvelopeCRC))
	copy(out[transactionRetEnvelopeHeaderSize:], payload)
	if len(out) >= len(compact) {
		return compact, nil
	}
	return out, nil
}

func transactionInfoLogsMatchHashesWithOptions(number uint64, ret *corepb.TransactionRet, hashes [][sha256.Size]byte, ignoreID bool) bool {
	if !transactionInfoBlockNumberMatches(ret.BlockNumber, number) {
		return false
	}
	if number == 0 && len(ret.Transactioninfo) == 0 {
		return true
	}
	if len(ret.Transactioninfo) != len(hashes) {
		return false
	}
	for index, info := range ret.Transactioninfo {
		if info == nil || !transactionInfoBlockNumberMatches(info.BlockNumber, number) {
			return false
		}
		if !ignoreID && len(info.Id) != 0 && !bytes.Equal(info.Id, hashes[index][:]) {
			return false
		}
	}
	return true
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
