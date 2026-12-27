package statecodec

import (
	"encoding/binary"
	"hash"
	"math"
	"slices"
	"sync"
	"unicode/utf8"

	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"golang.org/x/crypto/sha3"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var (
	abiSelectorKeccakPool = sync.Pool{
		New: func() any {
			return sha3.NewLegacyKeccak256()
		},
	}
	abiSigOpenParen  = [1]byte{'('}
	abiSigComma      = [1]byte{','}
	abiSigCloseParen = [1]byte{')'}
)

// ContractRuntimeFields is the subset of SmartContract needed during execution.
// OriginAddress, CodeHash, and TrxHash borrow data passed to ReadContractRuntime;
// callers must not modify them or retain them beyond the input's lifetime.
type ContractRuntimeFields struct {
	OriginAddress              []byte
	ConsumeUserResourcePercent int64
	OriginEnergyLimit          int64
	CodeHash                   []byte
	TrxHash                    []byte
	Version                    int32
}

type contractRuntimeField struct {
	typeCode byte
	message  []contractRuntimeField
}

// These schemas describe every field, including the ABI graph that runtime
// callers do not need. The schema test checks them against generated descriptors.
var contractRuntimeParamSchema = []contractRuntimeField{
	{typeCode: byte(protoreflect.BoolKind)},
	{typeCode: byte(protoreflect.StringKind)},
	{typeCode: byte(protoreflect.StringKind)},
}

var contractRuntimeEntrySchema = []contractRuntimeField{
	{typeCode: byte(protoreflect.BoolKind)},
	{typeCode: byte(protoreflect.BoolKind)},
	{typeCode: byte(protoreflect.StringKind)},
	{typeCode: shapeList | byte(protoreflect.MessageKind), message: contractRuntimeParamSchema},
	{typeCode: shapeList | byte(protoreflect.MessageKind), message: contractRuntimeParamSchema},
	{typeCode: byte(protoreflect.EnumKind)},
	{typeCode: byte(protoreflect.BoolKind)},
	{typeCode: byte(protoreflect.EnumKind)},
}

var contractRuntimeABISchema = []contractRuntimeField{
	{typeCode: shapeList | byte(protoreflect.MessageKind), message: contractRuntimeEntrySchema},
}

var contractRuntimeSchema = []contractRuntimeField{
	{typeCode: byte(protoreflect.BytesKind)},
	{typeCode: byte(protoreflect.BytesKind)},
	{typeCode: byte(protoreflect.MessageKind), message: contractRuntimeABISchema},
	{typeCode: byte(protoreflect.BytesKind)},
	{typeCode: byte(protoreflect.Int64Kind)},
	{typeCode: byte(protoreflect.Int64Kind)},
	{typeCode: byte(protoreflect.StringKind)},
	{typeCode: byte(protoreflect.Int64Kind)},
	{typeCode: byte(protoreflect.BytesKind)},
	{typeCode: byte(protoreflect.BytesKind)},
	{typeCode: byte(protoreflect.Int32Kind)},
}

// ReadContractRuntime validates a native SmartContract as strictly as Unmarshal,
// including every nested ABI field, without allocating a protobuf object graph.
// Unknown trailers remain opaque, exactly as in the native codec. Invalid rows
// use Unmarshal to preserve its diagnostics; this fallback also preserves the
// generic decoder's acceptance if its schema gains a field before this reader.
func clipBorrowedBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return b[:len(b):len(b)]
}

func ReadContractRuntime(data []byte) (ContractRuntimeFields, error) {
	var fields [11][]byte
	if IsNative(data) && validateContractRuntimeMessage(data[len(magic):], contractRuntimeSchema, &fields) {
		out := ContractRuntimeFields{
			OriginAddress: clipBorrowedBytes(fields[0]),
			CodeHash:      clipBorrowedBytes(fields[8]),
			TrxHash:       clipBorrowedBytes(fields[9]),
		}
		if fields[5] != nil {
			out.ConsumeUserResourcePercent = int64(binary.BigEndian.Uint64(fields[5]))
		}
		if fields[7] != nil {
			out.OriginEnergyLimit = int64(binary.BigEndian.Uint64(fields[7]))
		}
		if fields[10] != nil {
			out.Version = int32(binary.BigEndian.Uint64(fields[10]))
		}
		return out, nil
	}
	var out contractpb.SmartContract
	if err := Unmarshal(data, &out); err != nil {
		return ContractRuntimeFields{}, err
	}
	return ContractRuntimeFields{
		OriginAddress: out.OriginAddress, ConsumeUserResourcePercent: out.ConsumeUserResourcePercent,
		OriginEnergyLimit: out.OriginEnergyLimit, CodeHash: out.CodeHash, TrxHash: out.TrxHash, Version: out.Version,
	}, nil
}

func validateContractRuntimeMessage(data []byte, schema []contractRuntimeField, fields *[11][]byte) bool {
	count, data, err := consumeUvarint(data)
	if err != nil || count > uint64(len(schema)) {
		return false
	}
	var previous uint64
	for i := uint64(0); i < count; i++ {
		number, rest, err := consumeUvarint(data)
		if err != nil || number <= previous || number > uint64(len(schema)) || len(rest) == 0 {
			return false
		}
		previous = number
		field := schema[number-1]
		if rest[0] != field.typeCode {
			return false
		}
		payload, rest, err := consumeBytes(rest[1:])
		if err != nil {
			return false
		}
		if !validateContractRuntimeField(payload, field) {
			return false
		}
		if fields != nil {
			fields[number-1] = payload
		}
		data = rest
	}
	_, rest, err := consumeBytes(data)
	return err == nil && len(rest) == 0
}

func validateContractRuntimeField(data []byte, field contractRuntimeField) bool {
	switch field.typeCode {
	case byte(protoreflect.BytesKind):
		return len(data) != 0
	case byte(protoreflect.StringKind):
		return len(data) != 0 && utf8.Valid(data)
	case byte(protoreflect.BoolKind):
		return len(data) == 1 && data[0] == 1
	case byte(protoreflect.Int64Kind):
		return len(data) == 8 && binary.BigEndian.Uint64(data) != 0
	case byte(protoreflect.Int32Kind), byte(protoreflect.EnumKind):
		if len(data) != 8 {
			return false
		}
		value := int64(binary.BigEndian.Uint64(data))
		return value != 0 && value >= math.MinInt32 && value <= math.MaxInt32
	case byte(protoreflect.MessageKind):
		return validateContractRuntimeMessage(data, field.message, nil)
	case shapeList | byte(protoreflect.MessageKind):
		count, data, err := consumeUvarint(data)
		// Every element requires at least its length prefix. Bound corrupt counts
		// before iterating, and reject explicit empty lists like consumeList.
		if err != nil || count == 0 || count > uint64(len(data)) {
			return false
		}
		for i := uint64(0); i < count; i++ {
			payload, rest, err := consumeBytes(data)
			if err != nil || !validateContractRuntimeMessage(payload, field.message, nil) {
				return false
			}
			data = rest
		}
		return len(data) == 0
	default:
		return false
	}
}

// ReadContractConstantSelectors validates a native SmartContract as strictly as
// Unmarshal and returns the sorted, deduplicated 4-byte big-endian ABI function
// selectors whose first Function entry in ABI declaration order is marked
// constant, view, or pure (matching java-tron TransactionTrace.checkIsConstant).
// No protobuf object graph or signature strings are allocated on valid rows.
func ReadContractConstantSelectors(data []byte) ([]uint32, error) {
	var fields [11][]byte
	if IsNative(data) && validateContractRuntimeMessage(data[len(magic):], contractRuntimeSchema, &fields) {
		if sels, ok := extractNativeABIConstantSelectors(fields[2]); ok {
			return sels, nil
		}
	}
	var out contractpb.SmartContract
	if err := Unmarshal(data, &out); err != nil {
		return nil, err
	}
	return ContractConstantSelectorsFromABI(out.GetAbi()), nil
}

func extractNativeABIConstantSelectors(abiData []byte) ([]uint32, bool) {
	if len(abiData) == 0 {
		return nil, true
	}
	count, rest, err := consumeUvarint(abiData)
	if err != nil {
		return nil, false
	}
	if count == 0 {
		return nil, true
	}
	if count != 1 {
		return nil, false
	}
	num, rest, err := consumeUvarint(rest)
	if err != nil || num != 1 || len(rest) == 0 || rest[0] != (shapeList|byte(protoreflect.MessageKind)) {
		return nil, false
	}
	listData, _, err := consumeBytes(rest[1:])
	if err != nil {
		return nil, false
	}
	entryCount, entryRest, err := consumeUvarint(listData)
	if err != nil {
		return nil, false
	}

	h := abiSelectorKeccakPool.Get().(hash.Hash)
	defer abiSelectorKeccakPool.Put(h)

	var (
		seenSmall [32]uint32
		seenCount int
		seenMap   map[uint32]struct{}
		constSels []uint32
		sum       [32]byte
	)
	markSeen := func(sel uint32) bool {
		if seenMap != nil {
			if _, dup := seenMap[sel]; dup {
				return false
			}
			seenMap[sel] = struct{}{}
			return true
		}
		for i := 0; i < seenCount; i++ {
			if seenSmall[i] == sel {
				return false
			}
		}
		if seenCount < len(seenSmall) {
			seenSmall[seenCount] = sel
			seenCount++
			return true
		}
		capHint := 64
		if entryCount > 64 && entryCount <= 256 {
			capHint = int(entryCount)
		} else if entryCount > 256 {
			capHint = 256
		}
		seenMap = make(map[uint32]struct{}, capHint)
		for i := 0; i < seenCount; i++ {
			seenMap[seenSmall[i]] = struct{}{}
		}
		seenMap[sel] = struct{}{}
		return true
	}

	for i := uint64(0); i < entryCount; i++ {
		entryData, nextEntryRest, err := consumeBytes(entryRest)
		if err != nil {
			return nil, false
		}
		entryRest = nextEntryRest

		fCount, fRest, err := consumeUvarint(entryData)
		if err != nil {
			return nil, false
		}
		var (
			isConstant bool
			nameBytes  []byte
			inputsData []byte
			entryType  int32
			stateMut   int32
		)
		for f := uint64(0); f < fCount; f++ {
			fNum, tail, err := consumeUvarint(fRest)
			if err != nil || len(tail) == 0 {
				return nil, false
			}
			payload, tail, err := consumeBytes(tail[1:])
			if err != nil {
				return nil, false
			}
			fRest = tail
			switch fNum {
			case 2:
				isConstant = len(payload) == 1 && payload[0] == 1
			case 3:
				nameBytes = payload
			case 4:
				inputsData = payload
			case 6:
				entryType = int32(int64(binary.BigEndian.Uint64(payload)))
			case 8:
				stateMut = int32(int64(binary.BigEndian.Uint64(payload)))
			}
		}
		if entryType != int32(contractpb.SmartContract_ABI_Entry_Function) {
			continue
		}

		h.Reset()
		if len(nameBytes) > 0 {
			_, _ = h.Write(nameBytes)
		}
		_, _ = h.Write(abiSigOpenParen[:])
		if len(inputsData) > 0 {
			pCount, pRest, err := consumeUvarint(inputsData)
			if err != nil {
				return nil, false
			}
			for p := uint64(0); p < pCount; p++ {
				if p > 0 {
					_, _ = h.Write(abiSigComma[:])
				}
				pData, nextPRest, err := consumeBytes(pRest)
				if err != nil {
					return nil, false
				}
				pRest = nextPRest
				pfCount, pfRest, err := consumeUvarint(pData)
				if err != nil {
					return nil, false
				}
				var pType []byte
				for pf := uint64(0); pf < pfCount; pf++ {
					pfNum, pfTail, err := consumeUvarint(pfRest)
					if err != nil || len(pfTail) == 0 {
						return nil, false
					}
					pfPayload, pfTail, err := consumeBytes(pfTail[1:])
					if err != nil {
						return nil, false
					}
					pfRest = pfTail
					if pfNum == 3 {
						pType = pfPayload
					}
				}
				if len(pType) > 0 {
					_, _ = h.Write(pType)
				}
			}
		}
		_, _ = h.Write(abiSigCloseParen[:])
		h.Sum(sum[:0])
		sel := binary.BigEndian.Uint32(sum[:4])
		if !markSeen(sel) {
			continue
		}
		if isConstant ||
			stateMut == int32(contractpb.SmartContract_ABI_Entry_Pure) ||
			stateMut == int32(contractpb.SmartContract_ABI_Entry_View) {
			constSels = append(constSels, sel)
		}
	}
	if len(constSels) > 1 {
		slices.Sort(constSels)
	}
	return constSels, true
}

func computeProtoABIEntrySelector(h hash.Hash, entry *contractpb.SmartContract_ABI_Entry, sum *[32]byte) uint32 {
	h.Reset()
	if len(entry.Name) > 0 {
		_, _ = h.Write([]byte(entry.Name))
	}
	_, _ = h.Write(abiSigOpenParen[:])
	for i, p := range entry.Inputs {
		if i > 0 {
			_, _ = h.Write(abiSigComma[:])
		}
		if p != nil && len(p.Type) > 0 {
			_, _ = h.Write([]byte(p.Type))
		}
	}
	_, _ = h.Write(abiSigCloseParen[:])
	h.Sum(sum[:0])
	return binary.BigEndian.Uint32(sum[:4])
}

// ContractConstantSelectorsFromABI extracts sorted constant/view/pure 4-byte
// big-endian function selectors from a decoded protobuf ABI, honoring first-
// Function-entry precedence on duplicate selectors.
func ContractConstantSelectorsFromABI(abi *contractpb.SmartContract_ABI) []uint32 {
	if abi == nil || len(abi.Entrys) == 0 {
		return nil
	}
	h := abiSelectorKeccakPool.Get().(hash.Hash)
	defer abiSelectorKeccakPool.Put(h)

	var (
		seenSmall [32]uint32
		seenCount int
		seenMap   map[uint32]struct{}
		constSels []uint32
		sum       [32]byte
	)
	for _, entry := range abi.Entrys {
		if entry == nil || entry.Type != contractpb.SmartContract_ABI_Entry_Function {
			continue
		}
		sel := computeProtoABIEntrySelector(h, entry, &sum)
		if seenMap != nil {
			if _, dup := seenMap[sel]; dup {
				continue
			}
			seenMap[sel] = struct{}{}
		} else {
			dup := false
			for i := 0; i < seenCount; i++ {
				if seenSmall[i] == sel {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			if seenCount < len(seenSmall) {
				seenSmall[seenCount] = sel
				seenCount++
			} else {
				seenMap = make(map[uint32]struct{}, min(len(abi.Entrys), 256))
				for i := 0; i < seenCount; i++ {
					seenMap[seenSmall[i]] = struct{}{}
				}
				seenMap[sel] = struct{}{}
			}
		}
		if entry.Constant ||
			entry.StateMutability == contractpb.SmartContract_ABI_Entry_Pure ||
			entry.StateMutability == contractpb.SmartContract_ABI_Entry_View {
			constSels = append(constSels, sel)
		}
	}
	if len(constSels) > 1 {
		slices.Sort(constSels)
	}
	return constSels
}

// IsABIMethodConstant evaluates java-tron TransactionTrace.checkIsConstant on
// a materialized SmartContract_ABI using a pooled Keccak sponge.
func IsABIMethodConstant(abi *contractpb.SmartContract_ABI, selector [4]byte) bool {
	if abi == nil || len(abi.Entrys) == 0 {
		return false
	}
	want := binary.BigEndian.Uint32(selector[:])
	h := abiSelectorKeccakPool.Get().(hash.Hash)
	defer abiSelectorKeccakPool.Put(h)

	var sum [32]byte
	for _, entry := range abi.Entrys {
		if entry == nil || entry.Type != contractpb.SmartContract_ABI_Entry_Function {
			continue
		}
		if computeProtoABIEntrySelector(h, entry, &sum) == want {
			return entry.Constant ||
				entry.StateMutability == contractpb.SmartContract_ABI_Entry_View ||
				entry.StateMutability == contractpb.SmartContract_ABI_Entry_Pure
		}
	}
	return false
}
