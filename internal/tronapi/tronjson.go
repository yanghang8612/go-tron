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
	"unicode/utf16"
	"unicode/utf8"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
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
		if fd.FullName() == "protocol.Transaction.raw.contract" {
			if !msg.Has(fd) {
				result["contract"] = []any{}
				continue
			}
			result["contract"] = opts.marshalTxContracts(msg.Get(fd).List())
			continue
		}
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
		return fmt.Sprintf("UNKNOWN_ENUM_VALUE_%s_%d", fd.Enum().Name(), val.Enum())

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
				innerMap := nested.marshalMessage(inner.ProtoReflect())
				if inner.ProtoReflect().Descriptor().FullName() == "protocol.ProposalCreateContract" {
					if entries, ok := extractOrderedInt64MapEntries(valueBytes, 2); ok && len(entries) > 0 {
						ordered := make([]any, len(entries))
						for i, e := range entries {
							if opts.int64AsString {
								ordered[i] = map[string]any{
									"key":   strconv.FormatInt(e.key, 10),
									"value": strconv.FormatInt(e.value, 10),
								}
							} else {
								ordered[i] = map[string]any{
									"key":   e.key,
									"value": e.value,
								}
							}
						}
						innerMap["parameters"] = ordered
					}
				}
				result["value"] = innerMap
				return result
			}
		}
		result["value"] = hex.EncodeToString(valueBytes)
	}
	return result
}

// anyTypeURLMatches mirrors protobuf-java Any.is(Class): the suffix after the
// last '/' in typeURL must be non-empty and match the target protobuf FullName.
func anyTypeURLMatches(typeURL string, wantFullName protoreflect.FullName) bool {
	if typeURL == "" {
		return false
	}
	suffix := typeURL
	if slash := strings.LastIndexByte(typeURL, '/'); slash >= 0 {
		suffix = typeURL[slash+1:]
	}
	return protoreflect.FullName(suffix) == wantFullName
}

// prepareTxContractPresentation mirrors java-tron Util.printTransactionToJSON
// (Util.java:302-340): unpacks the contract parameter into the contract type's
// concrete protobuf message, omitting the contract when Any.unpack fails
// (e.g. empty/mismatched type_url or corrupt payload) while falling back to hex
// only when the shared DoS Any-unpack budget is exhausted.
func prepareTxContractPresentation(c *corepb.Transaction_Contract, anyDepth int, anyUnpacks *int) (typeURL string, valueBytes []byte, unpacked proto.Message, hasClass bool, keep bool) {
	if c == nil {
		return "", nil, nil, false, false
	}
	param := c.GetParameter()
	typeURL = param.GetTypeUrl()
	valueBytes = param.GetValue()
	inner, err := NewContractMessage(c.GetType())
	if err != nil {
		return typeURL, valueBytes, nil, false, true
	}
	if !anyTypeURLMatches(typeURL, inner.ProtoReflect().Descriptor().FullName()) {
		return "", nil, nil, true, false
	}
	if anyDepth < maxAnyUnpackDepth && *anyUnpacks < maxAnyUnpacksPerMessage {
		if err := proto.Unmarshal(valueBytes, inner); err != nil {
			return "", nil, nil, true, false
		}
		*anyUnpacks++
		return typeURL, valueBytes, inner, true, true
	}
	return typeURL, valueBytes, nil, true, true
}

func formatTxContractType(ct corepb.Transaction_Contract_ContractType) string {
	ed := ct.Descriptor().Values().ByNumber(protoreflect.EnumNumber(ct))
	if ed != nil {
		return string(ed.Name())
	}
	return fmt.Sprintf("UNKNOWN_ENUM_VALUE_%s_%d", ct.Descriptor().Name(), ct)
}

func (opts tronJSON) marshalTxContracts(list protoreflect.List) []any {
	if opts.anyUnpacks == nil {
		n := 0
		opts.anyUnpacks = &n
	}
	out := make([]any, 0, list.Len())
	for i := 0; i < list.Len(); i++ {
		c, ok := list.Get(i).Message().Interface().(*corepb.Transaction_Contract)
		if !ok || c == nil {
			continue
		}
		typeURL, valueBytes, inner, hasClass, keep := prepareTxContractPresentation(c, opts.anyDepth, opts.anyUnpacks)
		if !keep {
			continue
		}
		param := map[string]any{
			"type_url": typeURL,
		}
		if inner != nil {
			nested := opts
			nested.anyDepth++
			innerMap := nested.marshalMessage(inner.ProtoReflect())
			if inner.ProtoReflect().Descriptor().FullName() == "protocol.ProposalCreateContract" {
				if entries, ok := extractOrderedInt64MapEntries(valueBytes, 2); ok && len(entries) > 0 {
					ordered := make([]any, len(entries))
					for j, e := range entries {
						if opts.int64AsString {
							ordered[j] = map[string]any{
								"key":   strconv.FormatInt(e.key, 10),
								"value": strconv.FormatInt(e.value, 10),
							}
						} else {
							ordered[j] = map[string]any{
								"key":   e.key,
								"value": e.value,
							}
						}
					}
					innerMap["parameters"] = ordered
				}
			}
			param["value"] = innerMap
		} else if hasClass && len(valueBytes) > 0 {
			param["value"] = hex.EncodeToString(valueBytes)
		}
		entry := map[string]any{
			"parameter": param,
			"type":      formatTxContractType(c.GetType()),
		}
		if c.GetPermissionId() > 0 {
			entry["Permission_id"] = c.GetPermissionId()
		}
		out = append(out, entry)
	}
	return out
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

// addTxComputedFields adds txID, raw_data_hex, and (for CreateSmartContract)
// contract_address to a transaction map, matching java-tron Util.printTransactionToJSON.
func addTxComputedFields(txMap map[string]any, txMsg protoreflect.Message) {
	rawFD := txMsg.Descriptor().Fields().ByName("raw_data")
	if rawFD == nil || !txMsg.Has(rawFD) {
		return
	}
	// Mirror java-tron Util.printTransactionToJSON (Util.java:302,343):
	// raw_data always includes "contract":[] even for zero-contract transactions.
	if rawMap, ok := txMap["raw_data"].(map[string]any); ok {
		if _, hasContract := rawMap["contract"]; !hasContract {
			rawMap["contract"] = []any{}
		}
	} else {
		txMap["raw_data"] = map[string]any{"contract": []any{}}
	}
	rawMsg := txMsg.Get(rawFD).Message().Interface()
	rawBytes, err := proto.Marshal(rawMsg)
	if err != nil {
		return
	}
	h := sha256.Sum256(rawBytes)
	txMap["txID"] = hex.EncodeToString(h[:])
	txMap["raw_data_hex"] = hex.EncodeToString(rawBytes)
	if contractAddr, ok := computeCreateSmartContractAddress(rawMsg, h[:]); ok {
		txMap["contract_address"] = hex.EncodeToString(contractAddr[:])
	}
}

func computeCreateSmartContractAddress(rawMsg proto.Message, txHash []byte) (common.Address, bool) {
	raw, ok := rawMsg.(*corepb.TransactionRaw)
	if !ok || raw == nil || len(raw.Contract) == 0 {
		return common.Address{}, false
	}
	c := raw.Contract[0]
	if c == nil || c.Type != corepb.Transaction_Contract_CreateSmartContract || c.Parameter == nil {
		return common.Address{}, false
	}
	var deploy contractpb.CreateSmartContract
	if err := proto.Unmarshal(c.Parameter.Value, &deploy); err != nil {
		return common.Address{}, false
	}
	owner := deploy.GetOwnerAddress()
	combined := make([]byte, len(txHash)+len(owner))
	copy(combined, txHash)
	copy(combined[len(txHash):], owner)
	h := crypto.Keccak256(combined)
	var addr common.Address
	addr[0] = common.AddressPrefixMainnet
	copy(addr[1:], h[12:32])
	return addr, true
}

type orderedInt64MapEntry struct {
	key   int64
	value int64
}

// extractOrderedInt64MapEntries parses a protobuf map<int64,int64> field directly
// from raw protobuf wire bytes, preserving Java LinkedHashMap first-seen insertion
// order (with last-wins value semantics on duplicate keys) so structured JSON
// round-trips preserve exact wire bytes and SHA-256 transaction IDs.
func extractOrderedInt64MapEntries(raw []byte, mapFieldNum protowire.Number) ([]orderedInt64MapEntry, bool) {
	var (
		entries []orderedInt64MapEntry
		seenIdx map[int64]int
	)
	b := raw
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, false
		}
		b = b[n:]
		if num == mapFieldNum && typ == protowire.BytesType {
			entryBytes, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil, false
			}
			b = b[m:]
			var k, v int64
			eb := entryBytes
			for len(eb) > 0 {
				en, et, l := protowire.ConsumeTag(eb)
				if l < 0 {
					return nil, false
				}
				eb = eb[l:]
				if en == 1 && et == protowire.VarintType {
					val, vl := protowire.ConsumeVarint(eb)
					if vl < 0 {
						return nil, false
					}
					k = int64(val)
					eb = eb[vl:]
				} else if en == 2 && et == protowire.VarintType {
					val, vl := protowire.ConsumeVarint(eb)
					if vl < 0 {
						return nil, false
					}
					v = int64(val)
					eb = eb[vl:]
				} else {
					sl := protowire.ConsumeFieldValue(en, et, eb)
					if sl < 0 {
						return nil, false
					}
					eb = eb[sl:]
				}
			}
			if seenIdx == nil {
				seenIdx = make(map[int64]int, 4)
			}
			if idx, exists := seenIdx[k]; exists {
				entries[idx].value = v
			} else {
				seenIdx[k] = len(entries)
				entries = append(entries, orderedInt64MapEntry{key: k, value: v})
			}
			continue
		}
		skip := protowire.ConsumeFieldValue(num, typ, b)
		if skip < 0 {
			return nil, false
		}
		b = b[skip:]
	}
	return entries, true
}

// encodeOrderedProposalCreateContract marshals a ProposalCreateContract directly
// in the caller's parameter order (first-seen dedup, matching Java LinkedHashMap)
// so /wallet/proposalcreate produces deterministic wire bytes matching input order.
func encodeOrderedProposalCreateContract(owner common.Address, params []orderedInt64MapEntry) []byte {
	var out []byte
	if owner != (common.Address{}) {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, owner[:])
	}
	seenIdx := make(map[int64]int, len(params))
	dedup := make([]orderedInt64MapEntry, 0, len(params))
	for _, p := range params {
		if idx, exists := seenIdx[p.key]; exists {
			dedup[idx].value = p.value
		} else {
			seenIdx[p.key] = len(dedup)
			dedup = append(dedup, p)
		}
	}
	for _, p := range dedup {
		// Protobuf map entries always serialize both key (field 1) and value (field 2),
		// even when either is 0 (matching both protobuf-java MapEntryLite and Go proto.Marshal).
		var eb []byte
		eb = protowire.AppendTag(eb, 1, protowire.VarintType)
		eb = protowire.AppendVarint(eb, uint64(p.key))
		eb = protowire.AppendTag(eb, 2, protowire.VarintType)
		eb = protowire.AppendVarint(eb, uint64(p.value))
		out = protowire.AppendTag(out, 2, protowire.BytesType)
		out = protowire.AppendBytes(out, eb)
	}
	return out
}

// MarshalBroadcastResult creates a java-tron compatible broadcast response.
// Mirrors BroadcastServlet.java:58-61 (JsonFormat.printToString(Return, visible)
// + txid): proto3 omits default result=false on failure and default code=SUCCESS
// / empty message on success.
func MarshalBroadcastResult(success bool, txID string, errMsg string) ([]byte, error) {
	if success {
		return marshalBroadcastResultVisible(true, txID, "", "", false)
	}
	return marshalBroadcastResultVisible(false, txID, "OTHER_ERROR", errMsg, false)
}

func marshalBroadcastResultVisible(success bool, txID string, code string, errMsg string, visible bool) ([]byte, error) {
	result := map[string]any{
		"txid": txID,
	}
	if success {
		result["result"] = true
	} else {
		if code != "" {
			result["code"] = code
		}
		if errMsg != "" {
			result["message"] = formatHTTPResultMessage(errMsg, visible)
		}
	}
	return json.Marshal(result)
}

// marshalJavaJsonFormatString mirrors java-tron JsonFormat.printToString(msg, selfType)
// (JsonFormat.java:171-463): fields sorted by proto field number, `": "` after
// field names, `","` between fields, NO google.protobuf.Any unpacking (so Any.value
// prints as hex, matching BroadcastHexServlet.java:54).
func marshalJavaJsonFormatString(msg protoreflect.Message, selfType bool) string {
	var buf []byte
	buf = appendJavaJsonFormatMessage(buf, msg, selfType)
	return string(buf)
}

// appendJavaJsonFormatString mirrors java-tron JsonFormat.escapeText (JsonFormat.java:944-985):
// no HTML escaping of '<', '>', '&'; control chars <0x20 as \u00xx; supplementary runes
// encoded as lowercase UTF-16 surrogate escapes \uXXXX\uXXXX; invalid UTF-8 bytes as '?'.
func appendJavaJsonFormatString(buf []byte, s string) []byte {
	const hexChars = "0123456789abcdef"
	appendU16 := func(b []byte, u uint16) []byte {
		return append(b, '\\', 'u',
			hexChars[(u>>12)&0xF], hexChars[(u>>8)&0xF], hexChars[(u>>4)&0xF], hexChars[u&0xF])
	}
	buf = append(buf, '"')
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			switch b {
			case '\b':
				buf = append(buf, '\\', 'b')
			case '\f':
				buf = append(buf, '\\', 'f')
			case '\n':
				buf = append(buf, '\\', 'n')
			case '\r':
				buf = append(buf, '\\', 'r')
			case '\t':
				buf = append(buf, '\\', 't')
			case '\\':
				buf = append(buf, '\\', '\\')
			case '"':
				buf = append(buf, '\\', '"')
			default:
				if b < 0x20 {
					buf = appendU16(buf, uint16(b))
				} else {
					buf = append(buf, b)
				}
			}
			i++
			continue
		}
		r, sz := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && sz == 1 {
			buf = append(buf, '?')
			i++
			continue
		}
		if r > 0xFFFF {
			r1, r2 := utf16.EncodeRune(r)
			buf = appendU16(buf, uint16(r1))
			buf = appendU16(buf, uint16(r2))
		} else {
			buf = append(buf, s[i:i+sz]...)
		}
		i += sz
	}
	buf = append(buf, '"')
	return buf
}

func appendJavaJsonFormatMessage(buf []byte, msg protoreflect.Message, selfType bool) []byte {
	type fieldEntry struct {
		fd  protoreflect.FieldDescriptor
		val protoreflect.Value
	}
	var entries []fieldEntry
	msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		entries = append(entries, fieldEntry{fd: fd, val: v})
		return true
	})
	// Sort by protobuf field number (matching Java TreeMap<FieldDescriptor, Object>).
	for i := 1; i < len(entries); i++ {
		for j := i; j > 0 && entries[j].fd.Number() < entries[j-1].fd.Number(); j-- {
			entries[j], entries[j-1] = entries[j-1], entries[j]
		}
	}
	buf = append(buf, '{')
	for i, e := range entries {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = appendJavaJsonFormatString(buf, string(e.fd.Name()))
		buf = append(buf, ':', ' ')
		switch {
		case e.fd.IsMap():
			buf = appendJavaJsonFormatMap(buf, e.fd, e.val.Map(), selfType)
		case e.fd.IsList():
			list := e.val.List()
			buf = append(buf, '[')
			for k := 0; k < list.Len(); k++ {
				if k > 0 {
					buf = append(buf, ',')
				}
				buf = appendJavaJsonFormatFieldValue(buf, e.fd, list.Get(k), selfType)
			}
			buf = append(buf, ']')
		default:
			buf = appendJavaJsonFormatFieldValue(buf, e.fd, e.val, selfType)
		}
	}
	buf = append(buf, '}')
	return buf
}

func appendJavaJsonFormatMap(buf []byte, fd protoreflect.FieldDescriptor, m protoreflect.Map, selfType bool) []byte {
	type mapEntry struct {
		sortKey string
		k       protoreflect.Value
		v       protoreflect.Value
	}
	keyFD := fd.MapKey()
	valFD := fd.MapValue()
	entries := make([]mapEntry, 0, m.Len())
	m.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		kv := k.Value()
		var sk string
		if keyFD.Kind() == protoreflect.StringKind {
			sk = kv.String()
		} else {
			sk = fmt.Sprint(kv.Interface())
		}
		entries = append(entries, mapEntry{sortKey: sk, k: kv, v: v})
		return true
	})
	sort.Slice(entries, func(i, j int) bool { return entries[i].sortKey < entries[j].sortKey })
	buf = append(buf, '[')
	for i, e := range entries {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, `{"key": `...)
		buf = appendJavaJsonFormatFieldValue(buf, keyFD, e.k, selfType)
		buf = append(buf, `,"value": `...)
		buf = appendJavaJsonFormatFieldValue(buf, valFD, e.v, selfType)
		buf = append(buf, '}')
	}
	buf = append(buf, ']')
	return buf
}

func appendJavaJsonFormatFieldValue(buf []byte, fd protoreflect.FieldDescriptor, val protoreflect.Value, selfType bool) []byte {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return strconv.AppendBool(buf, val.Bool())
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return strconv.AppendInt(buf, val.Int(), 10)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return strconv.AppendUint(buf, val.Uint(), 10)
	case protoreflect.FloatKind:
		return strconv.AppendFloat(buf, val.Float(), 'g', -1, 32)
	case protoreflect.DoubleKind:
		return strconv.AppendFloat(buf, val.Float(), 'g', -1, 64)
	case protoreflect.StringKind:
		return appendJavaJsonFormatString(buf, val.String())
	case protoreflect.BytesKind:
		b := val.Bytes()
		if selfType {
			fullName := fd.FullName()
			if isVisibleNameStringField(fullName) && utf8.Valid(b) {
				return appendJavaJsonFormatString(buf, string(b))
			}
			name := string(fd.Name())
			if len(b) == 21 && b[0] == common.AddressPrefixMainnet &&
				(name == "address" || strings.HasSuffix(name, "_address") || name == "vote_address" || name == "approved_list" || name == "approvals") {
				return appendJavaJsonFormatString(buf, crypto.AddressToBase58(common.BytesToAddress(b)))
			}
		}
		return appendHexJSONString(buf, b)
	case protoreflect.EnumKind:
		if ed := fd.Enum().Values().ByNumber(val.Enum()); ed != nil {
			return appendJavaJsonFormatString(buf, string(ed.Name()))
		}
		return appendJavaJsonFormatString(buf, fmt.Sprintf("UNKNOWN_ENUM_VALUE_%s_%d", fd.Enum().Name(), val.Enum()))
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return appendJavaJsonFormatMessage(buf, val.Message(), selfType)
	default:
		return appendJavaJsonFormatString(buf, fmt.Sprint(val.Interface()))
	}
}
