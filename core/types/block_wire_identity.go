package types

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Test hooks for deterministic mid-extraction cancellation testing (nil in production).
var (
	testAfterFallbackDecode func()
	testOnFallbackTxHash    func(index int)
)

func javaUnknownWireOrder(wt protowire.Type) int {
	// Matches protobuf-java UnknownFieldSet.Field.writeTo order:
	// varint, fixed32, fixed64, lengthDelimited, group.
	switch wt {
	case protowire.VarintType:
		return 0
	case protowire.Fixed32Type:
		return 1
	case protowire.Fixed64Type:
		return 2
	case protowire.BytesType:
		return 3
	case protowire.StartGroupType:
		return 4
	default:
		return 5
	}
}

type unknownFieldEntry struct {
	num       protowire.Number
	wireOrder int
	seq       int
	raw       []byte
}

func canonicalizeUnknownBytes(raw []byte) ([]byte, bool) {
	if len(raw) == 0 {
		return raw, false
	}
	var entries []unknownFieldEntry
	rest := raw
	needsRewrite := false
	var prevNum protowire.Number
	prevWireOrder := -1
	for len(rest) > 0 {
		num, wt, tagLen := protowire.ConsumeTag(rest)
		if tagLen < 0 {
			return raw, false
		}
		fieldLen := protowire.ConsumeFieldValue(num, wt, rest[tagLen:])
		if fieldLen < 0 {
			return raw, false
		}
		chunk := rest[:tagLen+fieldLen]
		rest = rest[tagLen+fieldLen:]
		if wt == protowire.StartGroupType {
			// Recursively canonicalize fields inside an unknown group.
			inner := chunk[tagLen:]
			endPos := len(inner)
			scan := inner
			for len(scan) > 0 {
				gNum, gWT, gTagLen := protowire.ConsumeTag(scan)
				if gTagLen < 0 {
					break
				}
				if gNum == num && gWT == protowire.EndGroupType {
					endPos = len(inner) - len(scan)
					break
				}
				gFieldLen := protowire.ConsumeFieldValue(gNum, gWT, scan[gTagLen:])
				if gFieldLen < 0 {
					break
				}
				scan = scan[gTagLen+gFieldLen:]
			}
			if endPos < len(inner) {
				if canonInner, innerChanged := canonicalizeUnknownBytes(inner[:endPos]); innerChanged {
					rebuilt := make([]byte, 0, tagLen+len(canonInner)+len(inner)-endPos)
					rebuilt = append(rebuilt, chunk[:tagLen]...)
					rebuilt = append(rebuilt, canonInner...)
					rebuilt = append(rebuilt, inner[endPos:]...)
					chunk = rebuilt
					needsRewrite = true
				}
			}
		}
		wo := javaUnknownWireOrder(wt)
		if len(entries) > 0 && (num < prevNum || (num == prevNum && wo < prevWireOrder)) {
			needsRewrite = true
		}
		prevNum = num
		prevWireOrder = wo
		entries = append(entries, unknownFieldEntry{
			num:       num,
			wireOrder: wo,
			seq:       len(entries),
			raw:       chunk,
		})
	}
	if !needsRewrite {
		return raw, false
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].num != entries[j].num {
			return entries[i].num < entries[j].num
		}
		if entries[i].wireOrder != entries[j].wireOrder {
			return entries[i].wireOrder < entries[j].wireOrder
		}
		return entries[i].seq < entries[j].seq
	})
	out := make([]byte, 0, len(raw))
	for _, e := range entries {
		out = append(out, e.raw...)
	}
	return out, true
}

func protoHasUnknownFields(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					if protoHasUnknownFields(list.Get(i).Message()) {
						found = true
						return false
					}
				}
			}
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind || fd.MapValue().Kind() == protoreflect.GroupKind {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					if protoHasUnknownFields(mv.Message()) {
						found = true
						return false
					}
					return true
				})
				if found {
					return false
				}
			}
		case fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind:
			if protoHasUnknownFields(v.Message()) {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func canonicalizeProtoUnknownFields(m protoreflect.Message) {
	if !m.IsValid() {
		return
	}
	if unk := m.GetUnknown(); len(unk) > 0 {
		if canon, changed := canonicalizeUnknownBytes(unk); changed {
			m.SetUnknown(canon)
		}
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					canonicalizeProtoUnknownFields(list.Get(i).Message())
				}
			}
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind || fd.MapValue().Kind() == protoreflect.GroupKind {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					canonicalizeProtoUnknownFields(mv.Message())
					return true
				})
			}
		case fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind:
			canonicalizeProtoUnknownFields(v.Message())
		}
		return true
	})
}

// CanonicalJavaTransactionRawBytes serializes TransactionRaw matching protobuf-java's
// deterministic serialization (including UnknownFieldSet sorting by ascending field number
// and wire-type group across both top-level and nested submessages).
func CanonicalJavaTransactionRawBytes(raw *corepb.TransactionRaw) ([]byte, error) {
	if raw == nil {
		return nil, nil
	}
	target := raw
	if protoHasUnknownFields(raw.ProtoReflect()) {
		target = proto.Clone(raw).(*corepb.TransactionRaw)
		canonicalizeProtoUnknownFields(target.ProtoReflect())
	}
	return (proto.MarshalOptions{Deterministic: true}).Marshal(target)
}

// CanonicalJavaTransactionHash returns the Java-compatible SHA-256 hash of tx's
// raw_data, matching protobuf-java UnknownFieldSet canonical ordering on non-canonical
// transactions while reusing tx.Hash() with zero overhead on standard transactions.
func CanonicalJavaTransactionHash(tx *Transaction) common.Hash {
	if tx == nil {
		return common.Hash{}
	}
	raw := tx.Proto().GetRawData()
	if raw == nil || !protoHasUnknownFields(raw.ProtoReflect()) {
		return tx.Hash()
	}
	rawBytes, err := CanonicalJavaTransactionRawBytes(raw)
	if err != nil {
		return tx.Hash()
	}
	sum := sha256.Sum256(rawBytes)
	return common.BytesToHash(sum[:])
}

// CanonicalJavaBlockHash returns the Java-compatible TRON BlockID hash of block,
// canonicalizing unknown protobuf fields in BlockHeader.raw_data if present.
func CanonicalJavaBlockHash(block *Block) common.Hash {
	if block == nil {
		return common.Hash{}
	}
	hdrRaw := block.Proto().GetBlockHeader().GetRawData()
	if hdrRaw == nil || !protoHasUnknownFields(hdrRaw.ProtoReflect()) {
		return block.Hash()
	}
	cloned := proto.Clone(hdrRaw).(*corepb.BlockHeaderRaw)
	canonicalizeProtoUnknownFields(cloned.ProtoReflect())
	rawBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(cloned)
	if err != nil {
		return block.Hash()
	}
	sum := sha256.Sum256(rawBytes)
	binary.BigEndian.PutUint64(sum[:8], uint64(cloned.GetNumber()))
	return common.BytesToHash(sum[:])
}

func canonicalBlockWire(ctx context.Context, data []byte) (context.Context, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ctx, false, err
	}
	if !blockDecodeReserveLayoutOK {
		return ctx, false, nil
	}
	canonical, err := transactionHashBlockWire.canonical(ctx, data, 0)
	if err != nil {
		return ctx, false, err
	}
	return ctx, canonical, nil
}

func parseCanonicalBlockHeaderRawFields(rawData []byte) (number int64, timestamp int64, err error) {
	rest := rawData
	for len(rest) > 0 {
		field, wireType, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return 0, 0, protowire.ParseError(n)
		}
		rest = rest[n:]
		if field == 1 || field == 7 {
			if wireType != protowire.VarintType {
				return 0, 0, fmt.Errorf("field %d has wire type %d, want varint", field, wireType)
			}
			value, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return 0, 0, protowire.ParseError(m)
			}
			if field == 1 {
				timestamp = int64(value)
			} else {
				number = int64(value)
			}
			rest = rest[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(field, wireType, rest)
		if m < 0 {
			return 0, 0, protowire.ParseError(m)
		}
		rest = rest[m:]
	}
	return number, timestamp, nil
}

func parseCanonicalBlockHeaderBytesWithTimestamp(headerBytes []byte) (uint64, int64, common.Hash, error) {
	rawData, hasRaw, err := protobufBytesField(headerBytes, 1)
	if err != nil {
		return 0, 0, common.Hash{}, err
	}
	if !hasRaw {
		return 0, 0, common.Hash{}, nil
	}
	number, timestamp, err := parseCanonicalBlockHeaderRawFields(rawData)
	if err != nil {
		return 0, 0, common.Hash{}, err
	}
	hash := sha256.Sum256(rawData)
	binary.BigEndian.PutUint64(hash[:8], uint64(number))
	return uint64(number), timestamp, common.Hash(hash), nil
}

func parseCanonicalBlockHeaderBytes(headerBytes []byte) (uint64, common.Hash, error) {
	number, _, hash, err := parseCanonicalBlockHeaderBytesWithTimestamp(headerBytes)
	return number, hash, err
}

func scanCanonicalBlockHeaderWithTimestamp(data []byte) (uint64, int64, common.Hash, error) {
	headerBytes, hasHeader, err := protobufBytesField(data, 2)
	if err != nil {
		return 0, 0, common.Hash{}, err
	}
	if !hasHeader {
		return 0, 0, common.Hash{}, nil
	}
	return parseCanonicalBlockHeaderBytesWithTimestamp(headerBytes)
}

func scanCanonicalBlockHeader(data []byte) (uint64, common.Hash, error) {
	number, _, hash, err := scanCanonicalBlockHeaderWithTimestamp(data)
	return number, hash, err
}

func transactionHashFromCanonicalWire(txBytes []byte) (common.Hash, error) {
	raw, hasRaw, err := protobufBytesField(txBytes, 1)
	if err != nil {
		return common.Hash{}, err
	}
	if !hasRaw {
		return common.Hash{}, nil
	}
	return common.Hash(sha256.Sum256(raw)), nil
}

// ExtractBlockWireHeader returns a block's number and canonical BlockID hash
// directly from wire bytes without allocating a protobuf Block tree on
// canonical inputs.
func ExtractBlockWireHeader(ctx context.Context, data []byte) (uint64, common.Hash, error) {
	number, _, hash, err := ExtractBlockWireHeaderWithTimestamp(ctx, data)
	return number, hash, err
}

// ExtractBlockWireHeaderWithTimestamp returns a block's number, millisecond
// timestamp, and canonical BlockID hash directly from wire bytes without
// allocating a protobuf Block tree on canonical inputs.
func ExtractBlockWireHeaderWithTimestamp(ctx context.Context, data []byte) (uint64, int64, common.Hash, error) {
	ctx, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return 0, 0, common.Hash{}, err
	}
	if canonical {
		return scanCanonicalBlockHeaderWithTimestamp(data)
	}
	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return 0, 0, common.Hash{}, err
	}
	if testAfterFallbackDecode != nil {
		testAfterFallbackDecode()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, common.Hash{}, err
	}
	return block.Number(), block.Timestamp(), CanonicalJavaBlockHash(block), nil
}

// ExtractBlockWireIdentity returns a block's number, canonical BlockID hash, and
// ordered transaction hashes into dst[:0] without allocating a protobuf Block
// tree on canonical inputs.
func ExtractBlockWireIdentity(ctx context.Context, data []byte, dst []common.Hash) (uint64, common.Hash, []common.Hash, error) {
	number, _, blockHash, txHashes, err := ExtractBlockWireIdentityWithTimestamp(ctx, data, dst)
	return number, blockHash, txHashes, err
}

// ExtractBlockWireIdentityWithTimestamp returns a block's number, millisecond
// timestamp, canonical BlockID hash, and ordered transaction hashes into
// dst[:0] without allocating a protobuf Block tree on canonical inputs.
func ExtractBlockWireIdentityWithTimestamp(ctx context.Context, data []byte, dst []common.Hash) (uint64, int64, common.Hash, []common.Hash, error) {
	ctx, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return 0, 0, common.Hash{}, nil, err
	}
	dst = dst[:0]
	if canonical {
		var headerBytes []byte
		var hasHeader bool
		rest := data
		for len(rest) > 0 {
			field, wireType, n := protowire.ConsumeTag(rest)
			if n < 0 {
				return 0, 0, common.Hash{}, nil, protowire.ParseError(n)
			}
			rest = rest[n:]
			if wireType == protowire.BytesType && (field == 1 || field == 2) {
				value, m := protowire.ConsumeBytes(rest)
				if m < 0 {
					return 0, 0, common.Hash{}, nil, protowire.ParseError(m)
				}
				rest = rest[m:]
				if field == 1 {
					if err := ctx.Err(); err != nil {
						return 0, 0, common.Hash{}, nil, err
					}
					hash, err := transactionHashFromCanonicalWire(value)
					if err != nil {
						return 0, 0, common.Hash{}, nil, err
					}
					dst = append(dst, hash)
				} else {
					headerBytes = value
					hasHeader = true
				}
				continue
			}
			m := protowire.ConsumeFieldValue(field, wireType, rest)
			if m < 0 {
				return 0, 0, common.Hash{}, nil, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
		var number uint64
		var timestamp int64
		var blockHash common.Hash
		if hasHeader {
			number, timestamp, blockHash, err = parseCanonicalBlockHeaderBytesWithTimestamp(headerBytes)
			if err != nil {
				return 0, 0, common.Hash{}, nil, err
			}
		}
		return number, timestamp, blockHash, dst, nil
	}

	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return 0, 0, common.Hash{}, nil, err
	}
	if testAfterFallbackDecode != nil {
		testAfterFallbackDecode()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, common.Hash{}, nil, err
	}
	txs := block.Transactions()
	for i, tx := range txs {
		if err := ctx.Err(); err != nil {
			return 0, 0, common.Hash{}, nil, err
		}
		if tx == nil {
			dst = append(dst, common.Hash{})
		} else {
			dst = append(dst, CanonicalJavaTransactionHash(tx))
		}
		if testOnFallbackTxHash != nil {
			testOnFallbackTxHash(i)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, common.Hash{}, nil, err
	}
	return block.Number(), block.Timestamp(), CanonicalJavaBlockHash(block), dst, nil
}

// IterateBlockWireIdentity resolves the block's number and hash, then yields
// each transaction hash in order.
func IterateBlockWireIdentity(ctx context.Context, data []byte, yield func(int, common.Hash) error) (uint64, common.Hash, error) {
	if yield == nil {
		return 0, common.Hash{}, errors.New("nil block wire identity iterator")
	}
	ctx, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if canonical {
		number, blockHash, err := scanCanonicalBlockHeader(data)
		if err != nil {
			return 0, common.Hash{}, err
		}
		ordinal := 0
		rest := data
		for len(rest) > 0 {
			field, wireType, n := protowire.ConsumeTag(rest)
			if n < 0 {
				return 0, common.Hash{}, protowire.ParseError(n)
			}
			rest = rest[n:]
			if field == 1 && wireType == protowire.BytesType {
				value, m := protowire.ConsumeBytes(rest)
				if m < 0 {
					return 0, common.Hash{}, protowire.ParseError(m)
				}
				rest = rest[m:]
				if err := ctx.Err(); err != nil {
					return 0, common.Hash{}, err
				}
				hash, err := transactionHashFromCanonicalWire(value)
				if err != nil {
					return 0, common.Hash{}, err
				}
				if err := yield(ordinal, hash); err != nil {
					return 0, common.Hash{}, err
				}
				ordinal++
				continue
			}
			m := protowire.ConsumeFieldValue(field, wireType, rest)
			if m < 0 {
				return 0, common.Hash{}, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
		return number, blockHash, nil
	}

	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if testAfterFallbackDecode != nil {
		testAfterFallbackDecode()
	}
	if err := ctx.Err(); err != nil {
		return 0, common.Hash{}, err
	}
	number, blockHash := block.Number(), CanonicalJavaBlockHash(block)
	for i, tx := range block.Transactions() {
		if err := ctx.Err(); err != nil {
			return 0, common.Hash{}, err
		}
		var txHash common.Hash
		if tx != nil {
			txHash = CanonicalJavaTransactionHash(tx)
		}
		if err := yield(i, txHash); err != nil {
			return 0, common.Hash{}, err
		}
	}
	return number, blockHash, nil
}
