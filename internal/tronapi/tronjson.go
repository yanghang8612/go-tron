// Package tronapi provides TRON-compatible JSON serialization.
//
// java-tron encodes bytes fields as hex strings and outputs int64 as numbers.
// Standard protojson uses base64 for bytes and quotes int64 as strings.
// This file bridges that gap so go-tron API responses match java-tron's format.
package tronapi

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// marshalTronJSON converts a protobuf message to TRON-compatible JSON.
func marshalTronJSON(msg proto.Message) ([]byte, error) {
	return (tronJSON{}).marshal(msg)
}

// tronJSON controls whether protobuf 64-bit integers are encoded as strings
// and whether visible address/string formatting is applied.
type tronJSON struct {
	int64AsString bool
	visible       bool
	anyDepth      int
	anyUnpacks    *int
}

func (opts tronJSON) marshal(msg proto.Message) ([]byte, error) {
	return opts.marshalStream(msg)
}

func (opts tronJSON) marshalMessage(msg protoreflect.Message) map[string]any {
	if opts.anyUnpacks == nil {
		n := 0
		opts.anyUnpacks = &n
	}
	result := make(map[string]any)
	fields := msg.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if !msg.Has(fd) {
			continue
		}
		result[string(fd.Name())] = opts.marshalValue(fd, msg.Get(fd))
	}
	return result
}

func (opts tronJSON) marshalValue(fd protoreflect.FieldDescriptor, val protoreflect.Value) any {
	if fd.IsList() {
		return opts.marshalList(fd, val.List())
	}
	if fd.IsMap() {
		return opts.marshalMap(fd, val.Map())
	}
	return opts.marshalSingular(fd, val)
}

func (opts tronJSON) marshalList(fd protoreflect.FieldDescriptor, list protoreflect.List) any {
	out := make([]any, list.Len())
	for i := 0; i < list.Len(); i++ {
		out[i] = opts.marshalSingular(fd, list.Get(i))
	}
	return out
}

// marshalMap emits a proto map as a repeated [{key, value}] array. java-tron's
// JsonFormat predates the proto map type and serializes map fields as their
// underlying repeated MapEntry messages, so e.g. assetV2 is an array, not an
// object. Entries are sorted by key for deterministic output.
func (opts tronJSON) marshalMap(fd protoreflect.FieldDescriptor, m protoreflect.Map) any {
	keyFD := fd.MapKey()
	valFD := fd.MapValue()
	type entry struct {
		sortKey string
		obj     map[string]any
	}
	entries := make([]entry, 0, m.Len())
	m.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		entries = append(entries, entry{
			sortKey: fmt.Sprint(k.Value().Interface()),
			obj: map[string]any{
				"key":   opts.marshalSingular(keyFD, k.Value()),
				"value": opts.marshalSingular(valFD, v),
			},
		})
		return true
	})
	sort.Slice(entries, func(i, j int) bool { return entries[i].sortKey < entries[j].sortKey })
	out := make([]any, len(entries))
	for i, e := range entries {
		out[i] = e.obj
	}
	return out
}

func (opts tronJSON) marshalSingular(fd protoreflect.FieldDescriptor, val protoreflect.Value) any {
	switch fd.Kind() {
	case protoreflect.BytesKind:
		b := val.Bytes()
		if len(b) == 0 {
			return ""
		}
		// java-tron's Util.convertOutput decodes Account.asset_issued_ID from
		// its raw bytes to a UTF-8 string; every other bytes field stays hex.
		if fd.FullName() == "protocol.Account.asset_issued_ID" {
			return string(b)
		}
		if opts.visible {
			if isVisibleNameStringField(fd.FullName()) && utf8.Valid(b) {
				return string(b)
			}
			if fd.FullName() == "protocol.TransactionInfo.Log.address" && len(b) > 0 && len(b) <= 20 {
				var addr common.Address
				addr[0] = common.AddressPrefixMainnet
				copy(addr[common.AddressLength-len(b):], b)
				return crypto.AddressToBase58(addr)
			}
			name := string(fd.Name())
			if len(b) == 21 && b[0] == 0x41 && (name == "address" || strings.HasSuffix(name, "_address") || name == "vote_address" || name == "approved_list" || name == "approvals") {
				return crypto.AddressToBase58(common.BytesToAddress(b))
			}
		}
		return hex.EncodeToString(b)

	case protoreflect.MessageKind, protoreflect.GroupKind:
		if fd.Message().FullName() == "google.protobuf.Any" {
			return opts.marshalAny(val.Message())
		}
		return opts.marshalMessage(val.Message())

	case protoreflect.EnumKind:
		ed := fd.Enum().Values().ByNumber(val.Enum())
		if ed != nil {
			return string(ed.Name())
		}
		return int(val.Enum())

	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return int32(val.Int())

	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		if opts.int64AsString {
			return strconv.FormatInt(val.Int(), 10)
		}
		return val.Int()

	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return uint32(val.Uint())

	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if opts.int64AsString {
			return strconv.FormatUint(val.Uint(), 10)
		}
		return val.Uint()

	case protoreflect.FloatKind:
		return float32(val.Float())

	case protoreflect.DoubleKind:
		return val.Float()

	case protoreflect.BoolKind:
		return val.Bool()

	case protoreflect.StringKind:
		return val.String()

	default:
		return fmt.Sprint(val.Interface())
	}
}

// marshalAny handles google.protobuf.Any using java-tron's type_url/value wire format.
func (opts tronJSON) marshalAny(msg protoreflect.Message) map[string]any {
	typeURLFD := msg.Descriptor().Fields().ByName("type_url")
	valueFD := msg.Descriptor().Fields().ByName("value")

	typeURL := msg.Get(typeURLFD).String()
	valueBytes := msg.Get(valueFD).Bytes()

	result := map[string]any{
		"type_url": typeURL,
	}

	if len(valueBytes) > 0 {
		if opts.anyUnpacks == nil {
			n := 0
			opts.anyUnpacks = &n
		}
		if opts.anyDepth < maxAnyUnpackDepth && *opts.anyUnpacks < maxAnyUnpacksPerMessage {
			inner, err := unpackAny(typeURL, valueBytes)
			if err == nil {
				*opts.anyUnpacks++
				nested := opts
				nested.anyDepth++
				result["value"] = nested.marshalMessage(inner.ProtoReflect())
				return result
			}
		}
		result["value"] = hex.EncodeToString(valueBytes)
	}
	return result
}

// unpackAny resolves a type URL to a message and unmarshals the value bytes.
func unpackAny(typeURL string, value []byte) (proto.Message, error) {
	mt, ok := resolveAnyMessageType(typeURL)
	if !ok {
		return nil, protoregistry.NotFound
	}
	msg := mt.New().Interface()
	if err := proto.Unmarshal(value, msg); err != nil {
		return nil, err
	}
	return msg, nil
}

// --- Block / Transaction helpers ---

// MarshalBlock converts a Block proto to JSON, adding blockID and txID fields.
func MarshalBlock(msg proto.Message) ([]byte, error) {
	return (tronJSON{}).marshalBlockBytes(msg)
}

// MarshalTransactionMap converts a Transaction proto to a TRON HTTP JSON map
// (with txID, raw_data, raw_data_hex, and optional Base58 visible encoding).
func MarshalTransactionMap(tx proto.Message, visible bool) map[string]any {
	if tx == nil {
		return map[string]any{}
	}
	opts := tronJSON{visible: visible}
	result := opts.marshalMessage(tx.ProtoReflect())
	addTxComputedFields(result, tx.ProtoReflect())
	if visible {
		result["visible"] = true
	}
	return result
}

func (opts tronJSON) block(msg proto.Message) map[string]any {
	if msg == nil {
		return map[string]any{}
	}
	result := opts.marshalMessage(msg.ProtoReflect())
	addBlockID(result, msg)
	addTxIDsToBlock(result, msg)
	return result
}

// addBlockID computes and adds the blockID field.
// BlockID = 8 bytes block number (big-endian) + bytes 8..31 of SHA256(raw_data).
func addBlockID(result map[string]any, msg proto.Message) {
	headerFD := msg.ProtoReflect().Descriptor().Fields().ByName("block_header")
	if headerFD == nil || !msg.ProtoReflect().Has(headerFD) {
		return
	}
	headerMsg := msg.ProtoReflect().Get(headerFD).Message()
	rawFD := headerMsg.Descriptor().Fields().ByName("raw_data")
	if rawFD == nil || !headerMsg.Has(rawFD) {
		return
	}
	rawMsg := headerMsg.Get(rawFD).Message()
	rawBytes, err := proto.Marshal(rawMsg.Interface())
	if err != nil {
		return
	}
	numFD := rawMsg.Descriptor().Fields().ByName("number")
	blockNum := rawMsg.Get(numFD).Int()

	hash := sha256.Sum256(rawBytes)
	id := make([]byte, 32)
	binary.BigEndian.PutUint64(id[:8], uint64(blockNum))
	copy(id[8:], hash[8:])
	result["blockID"] = hex.EncodeToString(id)
}

// addTxIDsToBlock adds txID and raw_data_hex to each transaction in a block.
func addTxIDsToBlock(result map[string]any, msg proto.Message) {
	txsSlice, ok := result["transactions"].([]any)
	if !ok || len(txsSlice) == 0 {
		return
	}
	txsFD := msg.ProtoReflect().Descriptor().Fields().ByName("transactions")
	txsList := msg.ProtoReflect().Get(txsFD).List()

	for i, txRaw := range txsSlice {
		txMap, ok := txRaw.(map[string]any)
		if !ok || i >= txsList.Len() {
			continue
		}
		addTxComputedFields(txMap, txsList.Get(i).Message())
	}
}

// addTxComputedFields adds txID and raw_data_hex to a transaction map.
func addTxComputedFields(txMap map[string]any, txMsg protoreflect.Message) {
	rawFD := txMsg.Descriptor().Fields().ByName("raw_data")
	if rawFD == nil || !txMsg.Has(rawFD) {
		return
	}
	rawBytes, err := proto.Marshal(txMsg.Get(rawFD).Message().Interface())
	if err != nil {
		return
	}
	h := sha256.Sum256(rawBytes)
	txMap["txID"] = hex.EncodeToString(h[:])
	txMap["raw_data_hex"] = hex.EncodeToString(rawBytes)
}

// MarshalBroadcastResult creates a java-tron compatible broadcast response.
func MarshalBroadcastResult(success bool, txID string, errMsg string) ([]byte, error) {
	result := map[string]any{
		"result": success,
		"txid":   txID,
	}
	if success {
		result["code"] = "SUCCESS"
		result["message"] = ""
	} else {
		result["code"] = "OTHER_ERROR"
		result["message"] = hex.EncodeToString([]byte(errMsg))
	}
	return json.Marshal(result)
}
