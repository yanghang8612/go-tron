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
	"google.golang.org/protobuf/types/known/anypb"
)

// Test hooks for deterministic mid-extraction cancellation testing (nil in production).
var (
	testAfterFallbackDecode  func()
	testOnFallbackTxHash     func(index int)
	testAfterFinalHeaderHash func()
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

const maxUnknownGroupDepth = 100

func canonicalizeUnknownBytes(raw []byte) ([]byte, bool) {
	if len(raw) == 0 {
		return raw, false
	}
	out, _, changed, ok := canonicalizeUnknownSegment(raw, 0, 0)
	if !ok || !changed {
		return raw, false
	}
	return out, true
}

// canonicalizeUnknownSegment parses a sequence of unknown protobuf fields in a single
// O(N) pass, minimally re-encoding nonminimal tags/varints/lengths and recursively
// canonicalizing nested groups, then sorting fields into protobuf-java UnknownFieldSet
// order: ascending field number, wire-type group (varint, fixed32, fixed64, bytes, group),
// and original relative order within each (field number, wire type) bucket.
// When endGroupNum > 0, it stops upon encountering the matching EndGroup tag and returns
// the consumed byte length (including the EndGroup tag) and whether rewriting occurred.
func canonicalizeUnknownSegment(raw []byte, endGroupNum protowire.Number, depth int) ([]byte, int, bool, bool) {
	if depth > maxUnknownGroupDepth {
		return nil, 0, false, false
	}
	var entries []unknownFieldEntry
	rest := raw
	needsRewrite := false
	var prevNum protowire.Number
	prevWireOrder := -1
	endGroupFound := endGroupNum == 0
	endGroupTagLen := 0

	for len(rest) > 0 {
		num, wt, tagLen := protowire.ConsumeTag(rest)
		if tagLen < 0 {
			return nil, 0, false, false
		}
		minTagLen := protowire.SizeTag(num)
		tagNonMinimal := tagLen != minTagLen
		valBytes := rest[tagLen:]

		if wt == protowire.EndGroupType {
			if endGroupNum == 0 || num != endGroupNum {
				return nil, 0, false, false
			}
			endGroupFound = true
			endGroupTagLen = tagLen
			if tagNonMinimal {
				needsRewrite = true
			}
			rest = valBytes
			break
		}

		var chunk []byte
		var consumed int
		switch wt {
		case protowire.VarintType:
			v, n := protowire.ConsumeVarint(valBytes)
			if n < 0 {
				return nil, 0, false, false
			}
			consumed = tagLen + n
			if tagNonMinimal || n != protowire.SizeVarint(v) {
				rebuilt := make([]byte, 0, minTagLen+protowire.SizeVarint(v))
				rebuilt = protowire.AppendTag(rebuilt, num, wt)
				rebuilt = protowire.AppendVarint(rebuilt, v)
				chunk = rebuilt
				needsRewrite = true
			} else {
				chunk = rest[:consumed]
			}
		case protowire.Fixed32Type:
			_, n := protowire.ConsumeFixed32(valBytes)
			if n < 0 {
				return nil, 0, false, false
			}
			consumed = tagLen + n
			if tagNonMinimal {
				rebuilt := make([]byte, 0, minTagLen+n)
				rebuilt = protowire.AppendTag(rebuilt, num, wt)
				rebuilt = append(rebuilt, valBytes[:n]...)
				chunk = rebuilt
				needsRewrite = true
			} else {
				chunk = rest[:consumed]
			}
		case protowire.Fixed64Type:
			_, n := protowire.ConsumeFixed64(valBytes)
			if n < 0 {
				return nil, 0, false, false
			}
			consumed = tagLen + n
			if tagNonMinimal {
				rebuilt := make([]byte, 0, minTagLen+n)
				rebuilt = protowire.AppendTag(rebuilt, num, wt)
				rebuilt = append(rebuilt, valBytes[:n]...)
				chunk = rebuilt
				needsRewrite = true
			} else {
				chunk = rest[:consumed]
			}
		case protowire.BytesType:
			payload, n := protowire.ConsumeBytes(valBytes)
			if n < 0 {
				return nil, 0, false, false
			}
			consumed = tagLen + n
			minBytesLen := protowire.SizeBytes(len(payload))
			if tagNonMinimal || n != minBytesLen {
				// Minimally re-encode field tag and length prefix while preserving
				// opaque payload bytes verbatim (matches protobuf-java UnknownFieldSet).
				rebuilt := make([]byte, 0, minTagLen+minBytesLen)
				rebuilt = protowire.AppendTag(rebuilt, num, wt)
				rebuilt = protowire.AppendBytes(rebuilt, payload)
				chunk = rebuilt
				needsRewrite = true
			} else {
				chunk = rest[:consumed]
			}
		case protowire.StartGroupType:
			canonInner, innerConsumed, innerChanged, ok := canonicalizeUnknownSegment(valBytes, num, depth+1)
			if !ok {
				return nil, 0, false, false
			}
			consumed = tagLen + innerConsumed
			if tagNonMinimal || innerChanged {
				rebuilt := make([]byte, 0, minTagLen+len(canonInner)+minTagLen)
				rebuilt = protowire.AppendTag(rebuilt, num, protowire.StartGroupType)
				rebuilt = append(rebuilt, canonInner...)
				rebuilt = protowire.AppendTag(rebuilt, num, protowire.EndGroupType)
				chunk = rebuilt
				needsRewrite = true
			} else {
				chunk = rest[:consumed]
			}
		default:
			return nil, 0, false, false
		}

		rest = rest[consumed:]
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

	if !endGroupFound {
		return nil, 0, false, false
	}
	totalConsumed := len(raw) - len(rest)
	innerRaw := raw[:totalConsumed-endGroupTagLen]
	if !needsRewrite {
		return innerRaw, totalConsumed, false, true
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
	totalOut := 0
	for _, e := range entries {
		totalOut += len(e.raw)
	}
	out := make([]byte, 0, totalOut)
	for _, e := range entries {
		out = append(out, e.raw...)
	}
	return out, totalConsumed, true, true
}

// fastUnknownFieldsLayoutOK guards concrete zero-reflection unknown-field
// walkers against future protobuf schema additions. Verified once at init by
// inspecting every message/group-typed singular, repeated, and map-value field
// on the reachable Block/Transaction graph. If a new nested message field is
// ever generated via `make proto`, it automatically falls back to generic
// protoreflect walking until the concrete walker is updated.
var fastUnknownFieldsLayoutOK = verifyFastUnknownFieldsLayout()

func verifyMessageSubmessageFields(md protoreflect.MessageDescriptor, wantFields ...protoreflect.FieldNumber) bool {
	if md == nil {
		return false
	}
	want := make(map[protoreflect.FieldNumber]struct{}, len(wantFields))
	for _, num := range wantFields {
		want[num] = struct{}{}
	}
	fields := md.Fields()
	matched := 0
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		hasNestedMsg := false
		switch {
		case fd.IsMap():
			k := fd.MapValue().Kind()
			hasNestedMsg = k == protoreflect.MessageKind || k == protoreflect.GroupKind
		default:
			k := fd.Kind()
			hasNestedMsg = k == protoreflect.MessageKind || k == protoreflect.GroupKind
		}
		if !hasNestedMsg {
			continue
		}
		if _, ok := want[fd.Number()]; !ok {
			return false
		}
		matched++
	}
	return matched == len(want)
}

func verifyFastUnknownFieldsLayout() bool {
	return verifyMessageSubmessageFields((*corepb.AccountId)(nil).ProtoReflect().Descriptor()) &&
		verifyMessageSubmessageFields((*corepb.PQAuthSig)(nil).ProtoReflect().Descriptor()) &&
		verifyMessageSubmessageFields((*corepb.MarketOrderDetail)(nil).ProtoReflect().Descriptor()) &&
		verifyMessageSubmessageFields((*anypb.Any)(nil).ProtoReflect().Descriptor()) &&
		verifyMessageSubmessageFields((*corepb.BlockHeaderRaw)(nil).ProtoReflect().Descriptor()) &&
		verifyMessageSubmessageFields((*corepb.Authority)(nil).ProtoReflect().Descriptor(), 1) &&
		verifyMessageSubmessageFields((*corepb.Transaction_Contract)(nil).ProtoReflect().Descriptor(), 2) &&
		verifyMessageSubmessageFields((*corepb.Transaction_Result)(nil).ProtoReflect().Descriptor(), 26) &&
		verifyMessageSubmessageFields((*corepb.TransactionRaw)(nil).ProtoReflect().Descriptor(), 9, 11) &&
		verifyMessageSubmessageFields((*corepb.Transaction)(nil).ProtoReflect().Descriptor(), 1, 5, 6) &&
		verifyMessageSubmessageFields((*corepb.BlockHeader)(nil).ProtoReflect().Descriptor(), 1, 3) &&
		verifyMessageSubmessageFields((*corepb.Block)(nil).ProtoReflect().Descriptor(), 1, 2)
}

func anyHasUnknownFields(m *anypb.Any) bool {
	return m != nil && len(m.ProtoReflect().GetUnknown()) > 0
}

func accountIdHasUnknownFields(m *corepb.AccountId) bool {
	return m != nil && len(m.ProtoReflect().GetUnknown()) > 0
}

func pqAuthSigHasUnknownFields(m *corepb.PQAuthSig) bool {
	return m != nil && len(m.ProtoReflect().GetUnknown()) > 0
}

func marketOrderDetailHasUnknownFields(m *corepb.MarketOrderDetail) bool {
	return m != nil && len(m.ProtoReflect().GetUnknown()) > 0
}

func authorityHasUnknownFields(m *corepb.Authority) bool {
	if m == nil {
		return false
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	return accountIdHasUnknownFields(m.Account)
}

func transactionContractHasUnknownFields(m *corepb.Transaction_Contract) bool {
	if m == nil {
		return false
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	return anyHasUnknownFields(m.Parameter)
}

func transactionResultHasUnknownFields(m *corepb.Transaction_Result) bool {
	if m == nil {
		return false
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	for _, od := range m.OrderDetails {
		if marketOrderDetailHasUnknownFields(od) {
			return true
		}
	}
	return false
}

func transactionRawHasUnknownFields(m *corepb.TransactionRaw) bool {
	if m == nil {
		return false
	}
	if !fastUnknownFieldsLayoutOK {
		return protoHasUnknownFields(m.ProtoReflect())
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	for _, c := range m.Contract {
		if transactionContractHasUnknownFields(c) {
			return true
		}
	}
	for _, a := range m.Auths {
		if authorityHasUnknownFields(a) {
			return true
		}
	}
	return false
}

func transactionHasUnknownFields(m *corepb.Transaction) bool {
	if m == nil {
		return false
	}
	if !fastUnknownFieldsLayoutOK {
		return protoHasUnknownFields(m.ProtoReflect())
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	if transactionRawHasUnknownFields(m.RawData) {
		return true
	}
	for _, r := range m.Ret {
		if transactionResultHasUnknownFields(r) {
			return true
		}
	}
	for _, pq := range m.PqAuthSig {
		if pqAuthSigHasUnknownFields(pq) {
			return true
		}
	}
	return false
}

func blockHeaderRawHasUnknownFields(m *corepb.BlockHeaderRaw) bool {
	if m == nil {
		return false
	}
	if !fastUnknownFieldsLayoutOK {
		return protoHasUnknownFields(m.ProtoReflect())
	}
	return len(m.ProtoReflect().GetUnknown()) > 0
}

func blockHeaderHasUnknownFields(m *corepb.BlockHeader) bool {
	if m == nil {
		return false
	}
	if !fastUnknownFieldsLayoutOK {
		return protoHasUnknownFields(m.ProtoReflect())
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	if blockHeaderRawHasUnknownFields(m.RawData) {
		return true
	}
	return pqAuthSigHasUnknownFields(m.PqAuthSig)
}

func blockHasUnknownFields(m *corepb.Block) bool {
	if m == nil {
		return false
	}
	if !fastUnknownFieldsLayoutOK {
		return protoHasUnknownFields(m.ProtoReflect())
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return true
	}
	if blockHeaderHasUnknownFields(m.BlockHeader) {
		return true
	}
	for _, tx := range m.Transactions {
		if transactionHasUnknownFields(tx) {
			return true
		}
	}
	return false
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

func canonicalizeProtoUnknownFields(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	changed := false
	if unk := m.GetUnknown(); len(unk) > 0 {
		if canon, c := canonicalizeUnknownBytes(unk); c {
			m.SetUnknown(canon)
			changed = true
		}
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					if canonicalizeProtoUnknownFields(list.Get(i).Message()) {
						changed = true
					}
				}
			}
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind || fd.MapValue().Kind() == protoreflect.GroupKind {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					if canonicalizeProtoUnknownFields(mv.Message()) {
						changed = true
					}
					return true
				})
			}
		case fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind:
			if canonicalizeProtoUnknownFields(v.Message()) {
				changed = true
			}
		}
		return true
	})
	return changed
}

// NormalizeJavaTransactionProto canonicalizes unknown protobuf fields inside pbTx
// (including RawData and nested submessages) in place so Go proto marshaling and
// Transaction.Hash() match protobuf-java UnknownFieldSet wire encoding.
func NormalizeJavaTransactionProto(pbTx *corepb.Transaction) bool {
	if pbTx == nil || !transactionHasUnknownFields(pbTx) {
		return false
	}
	return canonicalizeProtoUnknownFields(pbTx.ProtoReflect())
}

// NormalizeJavaTransaction returns a transaction whose protobuf representation
// matches protobuf-java's canonical UnknownFieldSet encoding. For standard
// transactions without non-canonical unknown fields it returns tx unchanged with
// zero allocations.
func NormalizeJavaTransaction(tx *Transaction) *Transaction {
	if tx == nil || tx.Proto() == nil || !transactionHasUnknownFields(tx.Proto()) {
		return tx
	}
	cloned := NormalizeJavaTransactionProtoCopy(tx.pb)
	if cloned == tx.pb {
		return tx
	}
	return NewTransactionFromPB(cloned)
}

// ProtoHasUnknownFields reports whether m or any nested submessage carries
// unknown protobuf wire fields.
func ProtoHasUnknownFields(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	if fastUnknownFieldsLayoutOK {
		switch concrete := m.Interface().(type) {
		case *corepb.Transaction:
			return transactionHasUnknownFields(concrete)
		case *corepb.TransactionRaw:
			return transactionRawHasUnknownFields(concrete)
		case *corepb.Block:
			return blockHasUnknownFields(concrete)
		case *corepb.BlockHeader:
			return blockHeaderHasUnknownFields(concrete)
		case *corepb.BlockHeaderRaw:
			return blockHeaderRawHasUnknownFields(concrete)
		}
	}
	return protoHasUnknownFields(m)
}

// CanonicalJavaProtoBytes serializes m matching protobuf-java's deterministic
// serialization, including UnknownFieldSet canonicalization when present.
func CanonicalJavaProtoBytes(m proto.Message) ([]byte, error) {
	if m == nil {
		return nil, nil
	}
	target := m
	if protoHasUnknownFields(m.ProtoReflect()) {
		target = proto.Clone(m)
		canonicalizeProtoUnknownFields(target.ProtoReflect())
	}
	return (proto.MarshalOptions{Deterministic: true}).Marshal(target)
}

// CanonicalJavaBlockHeaderRawBytes serializes BlockHeaderRaw matching protobuf-java's
// deterministic serialization (including UnknownFieldSet canonicalization).
func CanonicalJavaBlockHeaderRawBytes(raw *corepb.BlockHeaderRaw) ([]byte, error) {
	if raw == nil {
		return nil, nil
	}
	target := raw
	if blockHeaderRawHasUnknownFields(raw) {
		target = proto.Clone(raw).(*corepb.BlockHeaderRaw)
		canonicalizeProtoUnknownFields(target.ProtoReflect())
	}
	return (proto.MarshalOptions{Deterministic: true}).Marshal(target)
}

// CanonicalJavaTransactionRawBytes serializes TransactionRaw matching protobuf-java's
// deterministic serialization (including UnknownFieldSet sorting by ascending field number
// and wire-type group across both top-level and nested submessages).
func CanonicalJavaTransactionRawBytes(raw *corepb.TransactionRaw) ([]byte, error) {
	if raw == nil {
		return nil, nil
	}
	return (proto.MarshalOptions{Deterministic: true}).Marshal(canonicalTransactionRaw(raw))
}

func canonicalTransactionRaw(raw *corepb.TransactionRaw) *corepb.TransactionRaw {
	if !transactionRawHasUnknownFields(raw) {
		return raw
	}
	target := proto.Clone(raw).(*corepb.TransactionRaw)
	canonicalizeProtoUnknownFields(target.ProtoReflect())
	return target
}

var emptySHA256Hash = common.Hash(sha256.Sum256(nil))

// NormalizeJavaTransactionProtoCopy returns a canonicalized copy of pbTx when
// pbTx (or any nested submessage) contains non-canonical unknown fields, or pbTx
// unchanged with zero allocations on standard transactions.
func NormalizeJavaTransactionProtoCopy(pbTx *corepb.Transaction) *corepb.Transaction {
	if pbTx == nil || !transactionHasUnknownFields(pbTx) {
		return pbTx
	}
	cloned := proto.Clone(pbTx).(*corepb.Transaction)
	if !canonicalizeProtoUnknownFields(cloned.ProtoReflect()) {
		return pbTx
	}
	copyResultOrders(cloned, pbTx)
	return cloned
}

// NormalizeJavaBlockHeaderProto returns a canonicalized copy of hdr when hdr
// contains non-canonical unknown fields, or hdr unchanged with zero allocations.
func NormalizeJavaBlockHeaderProto(hdr *corepb.BlockHeader) *corepb.BlockHeader {
	if hdr == nil || !blockHeaderHasUnknownFields(hdr) {
		return hdr
	}
	cloned := proto.Clone(hdr).(*corepb.BlockHeader)
	if !canonicalizeProtoUnknownFields(cloned.ProtoReflect()) {
		return hdr
	}
	return cloned
}

// NormalizeJavaBlockProto returns a canonicalized copy of blk when its header or
// transactions contain non-canonical unknown fields, or blk unchanged with zero
// allocations on standard blocks.
func NormalizeJavaBlockProto(blk *corepb.Block) *corepb.Block {
	if blk == nil || !blockHasUnknownFields(blk) {
		return blk
	}
	cloned := proto.Clone(blk).(*corepb.Block)
	if !canonicalizeProtoUnknownFields(cloned.ProtoReflect()) {
		return blk
	}
	for i, tx := range blk.Transactions {
		copyResultOrders(cloned.Transactions[i], tx)
	}
	return cloned
}

// CanonicalJavaTransactionHash returns the Java-compatible SHA-256 hash of tx's
// raw_data, matching protobuf-java UnknownFieldSet canonical ordering on non-canonical
// transactions and SHA-256("") when raw_data is absent, while reusing tx.Hash() with
// zero overhead on standard transactions.
func CanonicalJavaTransactionHash(tx *Transaction) common.Hash {
	if tx == nil {
		return common.Hash{}
	}
	if tx.pb == nil || tx.pb.RawData == nil {
		return emptySHA256Hash
	}
	if !transactionRawHasUnknownFields(tx.pb.RawData) {
		return tx.Hash()
	}
	tx.canonHashOnce.Do(func() {
		hash, err := hashProtoMessage(canonicalTransactionRaw(tx.pb.RawData))
		if err != nil {
			panic(fmt.Sprintf("transaction canonical raw marshal failed: %v", err))
		}
		tx.canonHash = hash
		tx.memoFlags.Or(txMemoFlagCanonHashReady)
	})
	return tx.canonHash
}

// CanonicalJavaBlockHash returns the Java-compatible TRON BlockID hash of block,
// canonicalizing unknown protobuf fields in BlockHeader.raw_data if present while
// preserving block.Hash() as the raw Go protobuf wire hash on non-canonical blocks.
func CanonicalJavaBlockHash(block *Block) common.Hash {
	if block == nil {
		return common.Hash{}
	}
	hdrRaw := block.Proto().GetBlockHeader().GetRawData()
	if hdrRaw == nil || !blockHeaderRawHasUnknownFields(hdrRaw) {
		return block.Hash()
	}
	rawBytes, err := CanonicalJavaBlockHeaderRawBytes(hdrRaw)
	if err != nil {
		return block.Hash()
	}
	sum := sha256.Sum256(rawBytes)
	binary.BigEndian.PutUint64(sum[:8], uint64(hdrRaw.GetNumber()))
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
		return emptySHA256Hash, nil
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
	blockHash := CanonicalJavaBlockHash(block)
	if testAfterFinalHeaderHash != nil {
		testAfterFinalHeaderHash()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, common.Hash{}, err
	}
	return block.Number(), block.Timestamp(), blockHash, nil
}

// ExtractBlockWireIdentity returns a block's number, canonical BlockID hash, and
// ordered transaction hashes into dst[:0] without allocating a protobuf Block
// tree on canonical inputs.
func ExtractBlockWireIdentity(ctx context.Context, data []byte, dst []common.Hash) (uint64, common.Hash, []common.Hash, error) {
	number, _, blockHash, txHashes, _, err := extractBlockWireIdentityWithTimestampAndBlock(ctx, data, dst)
	return number, blockHash, txHashes, err
}

// ExtractBlockWireIdentityWithDecodedFallback is like ExtractBlockWireIdentity,
// additionally returning the borrowed decoded *Block whenever non-canonical wire
// bytes required falling back to UnmarshalBlockBorrowed so callers never need to
// unmarshal the same block a second time.
func ExtractBlockWireIdentityWithDecodedFallback(ctx context.Context, data []byte, dst []common.Hash) (uint64, common.Hash, []common.Hash, *Block, error) {
	number, _, blockHash, txHashes, decodedBlk, err := extractBlockWireIdentityWithTimestampAndBlock(ctx, data, dst)
	return number, blockHash, txHashes, decodedBlk, err
}

// ExtractBlockWireIdentityWithTimestamp returns a block's number, millisecond
// timestamp, canonical BlockID hash, and ordered transaction hashes into
// dst[:0] without allocating a protobuf Block tree on canonical inputs.
func ExtractBlockWireIdentityWithTimestamp(ctx context.Context, data []byte, dst []common.Hash) (uint64, int64, common.Hash, []common.Hash, error) {
	number, ts, blockHash, txHashes, _, err := extractBlockWireIdentityWithTimestampAndBlock(ctx, data, dst)
	return number, ts, blockHash, txHashes, err
}

func extractBlockWireIdentityWithTimestampAndBlock(ctx context.Context, data []byte, dst []common.Hash) (uint64, int64, common.Hash, []common.Hash, *Block, error) {
	ctx, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return 0, 0, common.Hash{}, nil, nil, err
	}
	dst = dst[:0]
	if canonical {
		var headerBytes []byte
		var hasHeader bool
		rest := data
		for len(rest) > 0 {
			field, wireType, n := protowire.ConsumeTag(rest)
			if n < 0 {
				return 0, 0, common.Hash{}, nil, nil, protowire.ParseError(n)
			}
			rest = rest[n:]
			if wireType == protowire.BytesType && (field == 1 || field == 2) {
				value, m := protowire.ConsumeBytes(rest)
				if m < 0 {
					return 0, 0, common.Hash{}, nil, nil, protowire.ParseError(m)
				}
				rest = rest[m:]
				if field == 1 {
					if err := ctx.Err(); err != nil {
						return 0, 0, common.Hash{}, nil, nil, err
					}
					hash, err := transactionHashFromCanonicalWire(value)
					if err != nil {
						return 0, 0, common.Hash{}, nil, nil, err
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
				return 0, 0, common.Hash{}, nil, nil, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
		var number uint64
		var timestamp int64
		var blockHash common.Hash
		if hasHeader {
			number, timestamp, blockHash, err = parseCanonicalBlockHeaderBytesWithTimestamp(headerBytes)
			if err != nil {
				return 0, 0, common.Hash{}, nil, nil, err
			}
		}
		return number, timestamp, blockHash, dst, nil, nil
	}

	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return 0, 0, common.Hash{}, nil, nil, err
	}
	if testAfterFallbackDecode != nil {
		testAfterFallbackDecode()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, common.Hash{}, nil, nil, err
	}
	txs := block.Transactions()
	for i, tx := range txs {
		if err := ctx.Err(); err != nil {
			return 0, 0, common.Hash{}, nil, nil, err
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
		return 0, 0, common.Hash{}, nil, nil, err
	}
	blockHash := CanonicalJavaBlockHash(block)
	if testAfterFinalHeaderHash != nil {
		testAfterFinalHeaderHash()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, common.Hash{}, nil, nil, err
	}
	return block.Number(), block.Timestamp(), blockHash, dst, block, nil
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
		if err := ctx.Err(); err != nil {
			return 0, common.Hash{}, err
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
	if testAfterFinalHeaderHash != nil {
		testAfterFinalHeaderHash()
	}
	if err := ctx.Err(); err != nil {
		return 0, common.Hash{}, err
	}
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
	if err := ctx.Err(); err != nil {
		return 0, common.Hash{}, err
	}
	return number, blockHash, nil
}

// BlockWireTxHashes holds the canonical block header identity (number, hash,
// and millisecond timestamp) together with canonical transaction hashes for
// selected 0-based transaction ordinals in a raw protobuf Block wire payload.
type BlockWireTxHashes struct {
	BlockNum  uint64
	BlockHash common.Hash
	Timestamp int64
	TxHashes  map[uint64]common.Hash
}

// ExtractSelectedTxHashes returns canonical transaction hashes for the
// requested 0-based transaction ordinals in a raw protobuf Block wire payload.
// It uses a fast wire-only scan that hashes only requested tx.raw_data slices
// while validating top-level Block wire framing to EOF and falling back to
// ExtractBlockWireIdentity on any non-canonical/malformed wire structure so
// 100% parity with java-tron is guaranteed.
// Returns an error if any requested txIndex >= block transaction count.
func ExtractSelectedTxHashes(ctx context.Context, data []byte, txIndices []uint64) (map[uint64]common.Hash, error) {
	res, err := ExtractSelectedTxHashesWithHeader(ctx, data, txIndices)
	if err != nil {
		return nil, err
	}
	return res.TxHashes, nil
}

// ExtractSelectedTxHashesWithHeader returns the block's number, canonical
// BlockID hash, millisecond timestamp, and canonical transaction hashes for the
// requested 0-based transaction ordinals in a raw protobuf Block wire payload.
// It validates the complete top-level Block wire stream to EOF (including
// BlockHeader canonical verification and trailing-byte rejection), falling back
// to ExtractBlockWireIdentity on any non-canonical/malformed wire structure so
// 100% parity with ExtractBlockWireIdentity and java-tron is guaranteed.
// Returns an error if any requested txIndex >= block transaction count.
func ExtractSelectedTxHashesWithHeader(ctx context.Context, data []byte, txIndices []uint64) (BlockWireTxHashes, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return BlockWireTxHashes{}, err
	}

	var wantedSet map[uint64]struct{}
	wantCount := len(txIndices)
	var singleIdx uint64
	if wantCount == 1 {
		singleIdx = txIndices[0]
	} else if wantCount > 1 {
		wantedSet = make(map[uint64]struct{}, wantCount)
		for _, idx := range txIndices {
			wantedSet[idx] = struct{}{}
		}
		wantCount = len(wantedSet)
		if wantCount == 1 {
			singleIdx = txIndices[0]
			wantedSet = nil
		}
	}

	var txWireSchema, hdrWireSchema *transactionHashWireMessage
	if blockDecodeReserveLayoutOK && transactionHashBlockWire != nil {
		txWireSchema = transactionHashBlockWire.fields[1].message
		hdrWireSchema = transactionHashBlockWire.fields[2].message
	}
	if txWireSchema == nil || hdrWireSchema == nil {
		return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
	}

	out := make(map[uint64]common.Hash, wantCount)
	rest := data
	var txIdx uint64
	var headerBytes []byte
	seenHeader := false

	for len(rest) > 0 {
		field, wireType, tagLen := protowire.ConsumeTag(rest)
		if tagLen < 0 || field <= 0 || tagLen != protowire.SizeTag(field) {
			return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
		}
		valBytes := rest[tagLen:]
		switch field {
		case 1:
			if wireType != protowire.BytesType || seenHeader {
				return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
			}
			txBytes, n := protowire.ConsumeBytes(valBytes)
			if n < 0 || n != protowire.SizeBytes(len(txBytes)) {
				return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
			}
			if err := ctx.Err(); err != nil {
				return BlockWireTxHashes{}, err
			}
			txCanonical, err := txWireSchema.canonical(ctx, txBytes, 1)
			if err != nil {
				return BlockWireTxHashes{}, err
			}
			if !txCanonical {
				return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
			}
			wanted := false
			if wantCount > 0 {
				if wantedSet == nil {
					wanted = txIdx == singleIdx
				} else {
					_, wanted = wantedSet[txIdx]
				}
			}
			if wanted {
				hash, err := transactionHashFromCanonicalWire(txBytes)
				if err != nil {
					return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
				}
				out[txIdx] = hash
			}
			txIdx++
			rest = valBytes[n:]
		case 2:
			if wireType != protowire.BytesType || seenHeader {
				return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
			}
			hdrBytes, n := protowire.ConsumeBytes(valBytes)
			if n < 0 || n != protowire.SizeBytes(len(hdrBytes)) {
				return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
			}
			if err := ctx.Err(); err != nil {
				return BlockWireTxHashes{}, err
			}
			hdrCanonical, err := hdrWireSchema.canonical(ctx, hdrBytes, 1)
			if err != nil {
				return BlockWireTxHashes{}, err
			}
			if !hdrCanonical {
				return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
			}
			headerBytes = hdrBytes
			seenHeader = true
			rest = valBytes[n:]
		default:
			return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
		}
	}

	if err := ctx.Err(); err != nil {
		return BlockWireTxHashes{}, err
	}
	if len(data) > 0 && !seenHeader {
		return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
	}
	if len(out) < wantCount {
		missing := singleIdx
		if wantedSet != nil {
			first := true
			for idx := range wantedSet {
				if _, ok := out[idx]; !ok && (first || idx < missing) {
					missing = idx
					first = false
				}
			}
		}
		return BlockWireTxHashes{}, fmt.Errorf("types: requested txIndex %d out of range (block has %d transactions)", missing, txIdx)
	}
	res := BlockWireTxHashes{TxHashes: out}
	if seenHeader {
		var err error
		res.BlockNum, res.Timestamp, res.BlockHash, err = parseCanonicalBlockHeaderBytesWithTimestamp(headerBytes)
		if err != nil {
			return extractSelectedTxHashesWithHeaderFallback(ctx, data, singleIdx, wantedSet, wantCount)
		}
	}
	return res, nil
}

func extractSelectedTxHashesWithHeaderFallback(ctx context.Context, data []byte, singleIdx uint64, wantedSet map[uint64]struct{}, wantCount int) (BlockWireTxHashes, error) {
	isWanted := func(idx uint64) bool {
		if wantCount == 0 {
			return false
		}
		if wantedSet == nil {
			return idx == singleIdx
		}
		_, ok := wantedSet[idx]
		return ok
	}
	missingIndex := func(out map[uint64]common.Hash) uint64 {
		if wantedSet == nil {
			return singleIdx
		}
		var missing uint64
		first := true
		for idx := range wantedSet {
			if _, ok := out[idx]; !ok && (first || idx < missing) {
				missing = idx
				first = false
			}
		}
		return missing
	}

	ctx, canonical, err := canonicalBlockWire(ctx, data)
	if err != nil {
		return BlockWireTxHashes{}, err
	}
	out := make(map[uint64]common.Hash, wantCount)
	if canonical {
		var (
			headerBytes []byte
			hasHeader   bool
			txIdx       uint64
		)
		rest := data
		for len(rest) > 0 {
			field, wireType, n := protowire.ConsumeTag(rest)
			if n < 0 {
				return BlockWireTxHashes{}, protowire.ParseError(n)
			}
			rest = rest[n:]
			if wireType == protowire.BytesType && (field == 1 || field == 2) {
				value, m := protowire.ConsumeBytes(rest)
				if m < 0 {
					return BlockWireTxHashes{}, protowire.ParseError(m)
				}
				rest = rest[m:]
				if field == 1 {
					if err := ctx.Err(); err != nil {
						return BlockWireTxHashes{}, err
					}
					if isWanted(txIdx) {
						hash, err := transactionHashFromCanonicalWire(value)
						if err != nil {
							return BlockWireTxHashes{}, err
						}
						out[txIdx] = hash
					}
					txIdx++
				} else {
					headerBytes = value
					hasHeader = true
				}
				continue
			}
			m := protowire.ConsumeFieldValue(field, wireType, rest)
			if m < 0 {
				return BlockWireTxHashes{}, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
		if err := ctx.Err(); err != nil {
			return BlockWireTxHashes{}, err
		}
		if len(out) < wantCount {
			return BlockWireTxHashes{}, fmt.Errorf("types: requested txIndex %d out of range (block has %d transactions)", missingIndex(out), txIdx)
		}
		res := BlockWireTxHashes{TxHashes: out}
		if hasHeader {
			res.BlockNum, res.Timestamp, res.BlockHash, err = parseCanonicalBlockHeaderBytesWithTimestamp(headerBytes)
			if err != nil {
				return BlockWireTxHashes{}, err
			}
		}
		return res, nil
	}

	block, err := UnmarshalBlockBorrowed(data)
	if err != nil {
		return BlockWireTxHashes{}, err
	}
	if testAfterFallbackDecode != nil {
		testAfterFallbackDecode()
	}
	if err := ctx.Err(); err != nil {
		return BlockWireTxHashes{}, err
	}
	txs := block.Transactions()
	for i, tx := range txs {
		if !isWanted(uint64(i)) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return BlockWireTxHashes{}, err
		}
		if tx == nil {
			out[uint64(i)] = common.Hash{}
		} else {
			out[uint64(i)] = CanonicalJavaTransactionHash(tx)
		}
		if testOnFallbackTxHash != nil {
			testOnFallbackTxHash(i)
		}
	}
	if err := ctx.Err(); err != nil {
		return BlockWireTxHashes{}, err
	}
	if len(out) < wantCount {
		return BlockWireTxHashes{}, fmt.Errorf("types: requested txIndex %d out of range (block has %d transactions)", missingIndex(out), len(txs))
	}
	blockHash := CanonicalJavaBlockHash(block)
	if testAfterFinalHeaderHash != nil {
		testAfterFinalHeaderHash()
	}
	if err := ctx.Err(); err != nil {
		return BlockWireTxHashes{}, err
	}
	return BlockWireTxHashes{
		BlockNum:  block.Number(),
		BlockHash: blockHash,
		Timestamp: block.Timestamp(),
		TxHashes:  out,
	}, nil
}
