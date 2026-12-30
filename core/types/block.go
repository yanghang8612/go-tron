package types

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"unicode/utf8"
	"unsafe"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
)

var ErrInvalidTransactionMerkleRoot = errors.New("block transaction merkle root mismatch")

var blockDecodeReserveLayoutOK = verifyBlockDecodeReserveLayout()

// Canonical Any URLs are immutable schema metadata repeated by virtually every
// transaction. Intern them once from the protobuf registry so block decoding
// does not allocate the same 50-70 byte type_url string for every contract.
// Non-canonical or future URLs retain ordinary owned-string semantics.
var canonicalAnyTypeURLs = buildCanonicalAnyTypeURLs()

func buildCanonicalAnyTypeURLs() map[string]string {
	urls := make(map[string]string)
	protoregistry.GlobalTypes.RangeMessages(func(messageType protoreflect.MessageType) bool {
		url := "type.googleapis.com/" + string(messageType.Descriptor().FullName())
		urls[url] = url
		return true
	})
	return urls
}

// decodedWireBlock coallocates the wrapper and the two singular block-header
// messages that every canonical block carries. decodedWireTransaction does the
// same for Transaction.raw_data and reserves the overwhelmingly common single
// signature/result/contract slots inline. A block allocates all of its
// decodedWireTransaction values as one contiguous slice; pointers embedded in
// the protobuf graph keep that backing allocation alive. The protobuf decoder
// appends into these zero-length slices under Merge mode, preserving generated
// decode semantics while avoiding several tiny heap objects per transaction.
type decodedWireBlock struct {
	block     Block
	pb        corepb.Block
	header    corepb.BlockHeader
	headerRaw corepb.BlockHeaderRaw
}

type decodedWireTransaction struct {
	tx            corepb.Transaction
	raw           corepb.TransactionRaw
	result        corepb.Transaction_Result
	contract      corepb.Transaction_Contract
	parameter     anypb.Any
	signatureSlot [1][]byte
	resultSlot    [1]*corepb.Transaction_Result
	contractSlot  [1]*corepb.Transaction_Contract
	// Canonical transactions carry a 2-byte block-number suffix and an 8-byte
	// block-hash slice. Keep both in the already coallocated transaction wrapper;
	// historical/non-canonical lengths fall back to independent owned copies.
	refBlockBytes [2]byte
	refBlockHash  [8]byte
}

func verifyBlockDecodeReserveLayout() bool {
	blockFields := (&corepb.Block{}).ProtoReflect().Descriptor().Fields()
	if blockFields.Len() != 2 || !protoFieldShape(blockFields, 1, protoreflect.MessageKind, true) ||
		!protoFieldShape(blockFields, 2, protoreflect.MessageKind, false) {
		return false
	}
	txFields := (&corepb.Transaction{}).ProtoReflect().Descriptor().Fields()
	if txFields.Len() != 4 || !protoFieldShape(txFields, 1, protoreflect.MessageKind, false) ||
		!protoFieldShape(txFields, 2, protoreflect.BytesKind, true) ||
		!protoFieldShape(txFields, 5, protoreflect.MessageKind, true) ||
		!protoFieldShape(txFields, 6, protoreflect.MessageKind, true) {
		return false
	}
	rawFields := (&corepb.TransactionRaw{}).ProtoReflect().Descriptor().Fields()
	if rawFields.Len() != 10 || !protoFieldShape(rawFields, 1, protoreflect.BytesKind, false) ||
		!protoFieldShape(rawFields, 3, protoreflect.Int64Kind, false) ||
		!protoFieldShape(rawFields, 4, protoreflect.BytesKind, false) ||
		!protoFieldShape(rawFields, 8, protoreflect.Int64Kind, false) ||
		!protoFieldShape(rawFields, 9, protoreflect.MessageKind, true) ||
		!protoFieldShape(rawFields, 10, protoreflect.BytesKind, false) ||
		!protoFieldShape(rawFields, 11, protoreflect.MessageKind, true) ||
		!protoFieldShape(rawFields, 12, protoreflect.BytesKind, false) ||
		!protoFieldShape(rawFields, 14, protoreflect.Int64Kind, false) ||
		!protoFieldShape(rawFields, 18, protoreflect.Int64Kind, false) {
		return false
	}
	contractFields := (&corepb.Transaction_Contract{}).ProtoReflect().Descriptor().Fields()
	if contractFields.Len() != 5 || !protoFieldShape(contractFields, 1, protoreflect.EnumKind, false) ||
		!protoFieldShape(contractFields, 2, protoreflect.MessageKind, false) ||
		!protoFieldShape(contractFields, 3, protoreflect.BytesKind, false) ||
		!protoFieldShape(contractFields, 4, protoreflect.BytesKind, false) ||
		!protoFieldShape(contractFields, 5, protoreflect.Int32Kind, false) {
		return false
	}
	anyFields := (&anypb.Any{}).ProtoReflect().Descriptor().Fields()
	if anyFields.Len() != 2 || !protoFieldShape(anyFields, 1, protoreflect.StringKind, false) ||
		!protoFieldShape(anyFields, 2, protoreflect.BytesKind, false) {
		return false
	}
	headerFields := (&corepb.BlockHeader{}).ProtoReflect().Descriptor().Fields()
	if headerFields.Len() != 3 || !protoFieldShape(headerFields, 1, protoreflect.MessageKind, false) {
		return false
	}
	headerRawFields := (&corepb.BlockHeaderRaw{}).ProtoReflect().Descriptor().Fields()
	return protoFieldShape(headerRawFields, 7, protoreflect.Int64Kind, false)
}

func protoFieldShape(fields protoreflect.FieldDescriptors, number protoreflect.FieldNumber, kind protoreflect.Kind, list bool) bool {
	field := fields.ByNumber(number)
	return field != nil && field.Kind() == kind && field.IsList() == list
}

// BlockID combines a block hash with its number. The first 8 bytes of the hash
// are overwritten with the big-endian block number.
type BlockID struct {
	Hash common.Hash
	Num  uint64
}

func (id BlockID) Number() uint64 {
	return id.Num
}

// Block wraps a protobuf Block message with cached derived fields.
type Block struct {
	pb       *corepb.Block
	hash     common.Hash
	hashDone bool
	hashMu   sync.Mutex
	// wireBacking keeps an immutable borrowed protobuf buffer alive for freezer
	// replay and staged sync import. Only allocation-sensitive byte fields alias
	// it, always with capacity clamped to length; ordinary decoders leave this
	// nil and retain an independently-owned protobuf graph.
	wireBacking    []byte
	nonCanonicalTx map[int]bool

	// marshalScratch is an exclusively-owned wire buffer transferred by the
	// sync pipeline after decode. Commit marshals the protobuf back into this
	// capacity, preserving canonical proto.Marshal output while avoiding a
	// second full-block allocation. It is consumed exactly once.
	marshalScratch []byte

	// txs memoizes the wrapped Transaction slice so the same *Transaction
	// instances are returned on every Transactions() call. This is what lets a
	// parallel signer-recovery pre-pass warm each tx's signers memo and have the
	// serial execution path observe the warm result (it re-fetches via
	// Transactions()). pb.Transactions is never mutated after construction
	// (block_builder builds the full slice before NewBlockFromPB; sync blocks
	// come from UnmarshalBlock), so caching the wrappers is safe.
	txsOnce sync.Once
	txs     []*Transaction
	// transactionMerkleOnce lets the batch preprocessing pool compute the full
	// transaction Merkle root before ordered header validation reaches this
	// block. The protobuf transaction graph is immutable after construction.
	transactionMerkleOnce sync.Once
	transactionMerkleRoot common.Hash
	transactionMerkleErr  error

	// witness memoizes the ECDSA recovery of the block's witness signature
	// (recovered address or error), keyed by this block's identity. Header
	// verification reads it through CachedRecoveredWitness so the parallel
	// pre-pass can move the single per-block SR-signature recovery off the
	// serial critical path. SetWitnessSignature / ResetHash clear it.
	witnessMu       sync.Mutex
	witnessDone     bool
	witnessStrict   bool
	witnessAddr     common.Address
	witnessRecovErr error
}

func NewBlockFromPB(pb *corepb.Block) *Block {
	return &Block{pb: pb}
}

func (b *Block) Proto() *corepb.Block { return b.pb }

func (b *Block) Number() uint64 {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return 0
	}
	return uint64(b.pb.BlockHeader.RawData.Number)
}

func (b *Block) Timestamp() int64 {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return 0
	}
	return b.pb.BlockHeader.RawData.Timestamp
}

func (b *Block) ParentHash() common.Hash {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return common.Hash{}
	}
	return common.BytesToHash(b.pb.BlockHeader.RawData.ParentHash)
}

func (b *Block) WitnessAddress() common.Address {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return common.Address{}
	}
	return common.BytesToAddress(b.pb.BlockHeader.RawData.WitnessAddress)
}

func (b *Block) WitnessSignature() []byte {
	if b.pb.BlockHeader == nil {
		return nil
	}
	return b.pb.BlockHeader.WitnessSignature
}

func (b *Block) AccountStateRoot() common.Hash {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return common.Hash{}
	}
	return common.BytesToHash(b.pb.BlockHeader.RawData.AccountStateRoot)
}

// RawAccountStateRoot returns the raw wire bytes of block_header.raw_data.account_state_root
// without normalizing length or collapsing 32 zero bytes to common.Hash{}.
func (b *Block) RawAccountStateRoot() []byte {
	if b.pb == nil || b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return nil
	}
	return b.pb.BlockHeader.RawData.AccountStateRoot
}

func (b *Block) TransactionMerkleRoot() common.Hash {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return common.Hash{}
	}
	return common.BytesToHash(b.pb.BlockHeader.RawData.TxTrieRoot)
}

// ValidateTransactionMerkleRoot mirrors java-tron's
// BlockCapsule.validateMerkleRoot. Normal blocks must carry exactly 32 bytes,
// including the all-zero root for an empty transaction list.
func (b *Block) ValidateTransactionMerkleRoot() error {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return fmt.Errorf("%w: missing block header", ErrInvalidTransactionMerkleRoot)
	}
	encoded := b.pb.BlockHeader.RawData.TxTrieRoot
	if len(encoded) != common.HashLength {
		return fmt.Errorf("%w for block %d: root length %d, want %d", ErrInvalidTransactionMerkleRoot, b.Number(), len(encoded), common.HashLength)
	}
	actual, err := b.cachedTransactionMerkleRoot()
	if err != nil {
		return fmt.Errorf("%w for block %d: %v", ErrInvalidTransactionMerkleRoot, b.Number(), err)
	}
	expected := common.BytesToHash(encoded)
	if actual != expected {
		return fmt.Errorf("%w for block %d: expected %x, actual %x", ErrInvalidTransactionMerkleRoot, b.Number(), expected, actual)
	}
	return nil
}

func (b *Block) cachedTransactionMerkleRoot() (common.Hash, error) {
	b.transactionMerkleOnce.Do(func() {
		b.transactionMerkleRoot, b.transactionMerkleErr = TransactionMerkleRoot(b.pb.Transactions)
	})
	return b.transactionMerkleRoot, b.transactionMerkleErr
}

// PrewarmTransactionMerkleRoot computes the immutable body root without making
// an accept/reject decision. ValidateTransactionMerkleRoot still compares it
// with the header in canonical order and returns the memoized error unchanged.
func (b *Block) PrewarmTransactionMerkleRoot() {
	if b != nil {
		_, _ = b.cachedTransactionMerkleRoot()
	}
}

func (b *Block) Version() int32 {
	if b.pb.BlockHeader == nil || b.pb.BlockHeader.RawData == nil {
		return 0
	}
	return b.pb.BlockHeader.RawData.Version
}

func (b *Block) Transactions() []*Transaction {
	b.txsOnce.Do(func() {
		// The pointers stored in txs keep storage's backing allocation alive.
		// Each element therefore owns independent sync.Once-backed caches while
		// all wrappers require only one block-sized heap object.
		storage := make([]Transaction, len(b.pb.Transactions))
		txs := make([]*Transaction, len(b.pb.Transactions))
		for i, pb := range b.pb.Transactions {
			storage[i].pb = pb
			storage[i].nonCanonicalWire = b.nonCanonicalTx[i]
			storage[i].borrowTriggerData = true
			storage[i].immutableBlockMember = true
			txs[i] = &storage[i]
		}
		b.txs = txs
	})
	return b.txs
}

// Hash returns the canonical block identifier: SHA-256 of serialized
// BlockHeader.RawData with the first 8 bytes overwritten by the
// big-endian block number. This matches java-tron's `BlockId` format and
// is what `block_header.raw_data.parent_hash` references on the wire.
//
// Use `recoverWitness` / `SignBlock` for the raw SHA256(RawData) bytes
// when verifying / producing witness signatures — those compute the
// pre-overwrite digest directly.
func (b *Block) Hash() common.Hash {
	b.hashMu.Lock()
	defer b.hashMu.Unlock()
	if !b.hashDone {
		if b.pb != nil && b.pb.BlockHeader != nil && b.pb.BlockHeader.RawData != nil {
			data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(b.pb.BlockHeader.RawData)
			if err != nil {
				panic(fmt.Sprintf("block header marshal failed: %v", err))
			}
			b.hash = sha256.Sum256(data)
			binary.BigEndian.PutUint64(b.hash[:8], uint64(b.pb.BlockHeader.RawData.Number))
		}
		b.hashDone = true
	}
	return b.hash
}

// ID returns BlockID. With Hash() now in BlockId format, this is a thin
// wrapper kept for callers that need the explicit (Hash, Num) pair.
func (b *Block) ID() BlockID {
	return BlockID{Hash: b.Hash(), Num: b.Number()}
}

// CachedRecoveredWitness returns the address recovered from this block's witness
// signature, memoizing the result. On a cache miss it calls recover (which owns
// the actual ECDSA recovery, living in the consensus package) exactly once; the
// stored (addr, err) is returned on every subsequent call. Recovery is a pure
// function of the immutable BlockHeader.RawData + WitnessSignature, so the memo
// is identical-by-construction to an inline recompute — a performance memo only.
// SetWitnessSignature / ResetHash clear it.
func (b *Block) CachedRecoveredWitness(recover func(*Block) (common.Address, error)) (common.Address, error) {
	return b.CachedRecoveredWitnessMode(false, recover)
}

// CachedRecoveredWitnessMode memoizes block witness signature recovery scoped
// to the ECDSA validation mode (legacy vs Proposal 100 strict) so a legacy
// recovery result is never reused after ALLOW_STRICT_ECDSA_VALIDATION activates.
func (b *Block) CachedRecoveredWitnessMode(strict bool, recover func(*Block) (common.Address, error)) (common.Address, error) {
	b.witnessMu.Lock()
	defer b.witnessMu.Unlock()
	if !b.witnessDone || b.witnessStrict != strict {
		b.witnessAddr, b.witnessRecovErr = recover(b)
		b.witnessStrict = strict
		b.witnessDone = true
	}
	return b.witnessAddr, b.witnessRecovErr
}

// SetWitnessSignature sets the witness signature on the block header. It clears
// the cached witness recovery so a re-signed block re-derives the signer.
func (b *Block) SetWitnessSignature(sig []byte) {
	if b.pb.BlockHeader == nil {
		b.pb.BlockHeader = &corepb.BlockHeader{}
	}
	b.pb.BlockHeader.WitnessSignature = sig
	b.witnessMu.Lock()
	b.witnessDone = false
	b.witnessMu.Unlock()
}

// SetAccountStateRoot sets the account state root in the block header raw data.
func (b *Block) SetAccountStateRoot(root common.Hash) {
	if b.pb.BlockHeader == nil {
		b.pb.BlockHeader = &corepb.BlockHeader{}
	}
	if b.pb.BlockHeader.RawData == nil {
		b.pb.BlockHeader.RawData = &corepb.BlockHeaderRaw{}
	}
	b.pb.BlockHeader.RawData.AccountStateRoot = root.Bytes()
	b.ResetHash()
}

// ResetHash clears the cached hash so it will be recomputed on next Hash() call.
// It also clears the cached witness recovery, since a header-raw change (the
// reason to reset the hash) invalidates the recovered signer.
func (b *Block) ResetHash() {
	b.hashMu.Lock()
	b.hashDone = false
	b.hashMu.Unlock()
	b.witnessMu.Lock()
	b.witnessDone = false
	b.witnessMu.Unlock()
}

const blockWitnessSigLength = 65

// SanitizeBlockPB strips unknown protobuf fields from Block and BlockHeader and
// truncates an oversized WitnessSignature to 65 bytes, mirroring java-tron
// BlockCapsule.sanitize(). Unknown fields inside contained transactions are
// intentionally preserved (required for historical pre-PQ blocks).
func SanitizeBlockPB(pb *corepb.Block) bool {
	if pb == nil {
		return false
	}
	changed := false
	if len(pb.ProtoReflect().GetUnknown()) > 0 {
		pb.ProtoReflect().SetUnknown(nil)
		changed = true
	}
	if pb.BlockHeader != nil {
		if len(pb.BlockHeader.ProtoReflect().GetUnknown()) > 0 {
			pb.BlockHeader.ProtoReflect().SetUnknown(nil)
			changed = true
		}
		if len(pb.BlockHeader.WitnessSignature) > blockWitnessSigLength {
			sig := make([]byte, blockWitnessSigLength)
			copy(sig, pb.BlockHeader.WitnessSignature[:blockWitnessSigLength])
			pb.BlockHeader.WitnessSignature = sig
			changed = true
		}
	}
	return changed
}

// Sanitize applies SanitizeBlockPB to b and invalidates any cached recovered
// witness address when an oversized WitnessSignature was truncated.
func (b *Block) Sanitize() bool {
	if b == nil || b.pb == nil {
		return false
	}
	truncatedSig := b.pb.BlockHeader != nil && len(b.pb.BlockHeader.WitnessSignature) > blockWitnessSigLength
	changed := SanitizeBlockPB(b.pb)
	if truncatedSig {
		b.witnessMu.Lock()
		b.witnessDone = false
		b.witnessRecovErr = nil
		b.witnessMu.Unlock()
	}
	return changed
}

func (b *Block) Marshal() ([]byte, error) {
	return (proto.MarshalOptions{Deterministic: true}).Marshal(blockForWire(b.pb))
}

// MarshalReusable is Marshal with a one-shot, exclusively-owned destination
// buffer. Sync blocks already own their received frame bytes after decoding;
// reusing that capacity through MarshalAppend retains canonical protobuf
// encoding (unlike persisting arbitrary raw wire order) without allocating a
// second block-sized slice. The returned bytes belong to the caller.
func (b *Block) MarshalReusable() ([]byte, error) {
	scratch := b.marshalScratch
	b.marshalScratch = nil
	return (proto.MarshalOptions{Deterministic: true}).MarshalAppend(scratch[:0], blockForWire(b.pb))
}

// AdoptMarshalScratch transfers an immutable wire buffer's capacity to b for
// its next MarshalReusable call. The caller must not access or mutate data
// afterward. It is public only for the network sync package's ownership
// handoff; ordinary callers should use Marshal.
func (b *Block) AdoptMarshalScratch(data []byte) {
	if len(data) == 0 || overlapsWire(data, b.wireBacking) {
		b.marshalScratch = nil
		return
	}
	// Clamp capacity to the owned message bytes. Even if a transport handed us
	// a subslice of a larger frame allocation, MarshalAppend must never overwrite
	// adjacent frame storage through spare capacity.
	b.marshalScratch = data[:len(data):len(data)]
}

// Compare the address ranges actually writable after capacity clamping.
func overlapsWire(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	return uintptr(unsafe.Pointer(&a[0])) <= uintptr(unsafe.Pointer(&b[len(b)-1])) &&
		uintptr(unsafe.Pointer(&b[0])) <= uintptr(unsafe.Pointer(&a[len(a)-1]))
}

func (b *Block) captureTransactionWire(i int, tx *corepb.Transaction, data []byte) {
	captureResultOrders(tx, data)
	if nonCanonicalTransactionWire(tx, data) {
		if b.nonCanonicalTx == nil {
			b.nonCanonicalTx = make(map[int]bool)
		}
		b.nonCanonicalTx[i] = true
	}
}

// Generated and pre-PQ fallback decoders do not see the individual wire
// transactions while building their protobuf graph.
func decodedBlockFromPB(pb *corepb.Block, data []byte) *Block {
	b := NewBlockFromPB(pb)
	i := 0
	for raw := range wireMessages(data, 1) {
		b.captureTransactionWire(i, pb.Transactions[i], raw)
		i++
	}
	return b
}

func UnmarshalBlock(data []byte) (*Block, error) {
	block, err := unmarshalBlockReserved(data)
	if err != nil {
		// Keep the generated decoder authoritative on malformed input. The fast
		// path only changes allocation layout for valid messages; rerunning this
		// cold path preserves its exact error and partial-decode behaviour before
		// the historical pre-PQ compatibility retry below.
		pb := &corepb.Block{}
		err = (proto.UnmarshalOptions{RecursionLimit: 100}).Unmarshal(data, pb)
		if err == nil {
			return decodedBlockFromPB(pb, data), nil
		}
		// VERSION_4_8_2_PQ1 assigned protobuf fields that older nodes had
		// treated as unknown. Historical mainnet blocks can therefore contain
		// arbitrary length-delimited data at Transaction field 6 (block
		// 10,476,461 is one example). The PQ-aware decoder tries to interpret
		// that legacy value as a nested PQAuthSig and rejects the whole block.
		// Preserve such values in protobuf's unknown-field set for pre-PQ block
		// versions, exactly matching the schema that produced those blocks.
		legacyPB, ok := unmarshalPrePQBlock(data)
		if !ok {
			return nil, err
		}
		return decodedBlockFromPB(legacyPB, data), nil
	}
	return block, nil
}

var blockMergeUnmarshal = proto.UnmarshalOptions{Merge: true, RecursionLimit: 100}

// unmarshalBlockReserved decodes the allocation-sensitive Block, Transaction,
// TransactionRaw, Contract and Any envelopes directly. Header, result,
// authority and PQ payloads still use protobuf's generated decoder. This lets
// transactions seed repeated-slice capacity and intern canonical Any URLs
// without reimplementing domain message payloads. A schema guard makes any
// regenerated envelope layout fall back to the generated decoder automatically.
func unmarshalBlockReserved(data []byte) (*Block, error) {
	return unmarshalBlockReservedMode(data, true)
}

func unmarshalBlockReservedMode(data []byte, ownByteValues bool) (*Block, error) {
	if !blockDecodeReserveLayoutOK {
		pb := new(corepb.Block)
		if err := proto.Unmarshal(data, pb); err != nil {
			return nil, err
		}
		return decodedBlockFromPB(pb, data), nil
	}
	txCount, ok := countBlockTransactionFields(data)
	if !ok {
		return nil, errors.New("malformed block wire envelope")
	}
	decoded := new(decodedWireBlock)
	decoded.block.pb = &decoded.pb
	var transactions []decodedWireTransaction
	if txCount != 0 {
		decoded.pb.Transactions = make([]*corepb.Transaction, 0, txCount)
		transactions = make([]decodedWireTransaction, txCount)
	}
	transactionIndex := 0
	ownedByteValuesSize := 0

	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			if n >= 0 {
				return nil, errors.New("invalid block field number")
			}
			return nil, protowire.ParseError(n)
		}
		data = data[n:]
		if wireType != protowire.BytesType || (field != 1 && field != 2) {
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
			continue
		}
		value, ok := bytesFieldValue(fieldData[:n])
		if !ok {
			return nil, errors.New("malformed block bytes field")
		}
		if field == 1 {
			tx, err := unmarshalBlockTransactionReserved(value, &transactions[transactionIndex])
			if err != nil {
				return nil, err
			}
			decoded.block.captureTransactionWire(transactionIndex, tx, value)
			transactionIndex++
			decoded.pb.Transactions = append(decoded.pb.Transactions, tx)
			if ownByteValues {
				ownedByteValuesSize += blockTransactionBorrowedByteValuesSize(tx)
			}
			continue
		}
		if decoded.pb.BlockHeader == nil {
			decoded.pb.BlockHeader = &decoded.header
		}
		if decoded.header.RawData == nil && hasBytesField(value, 1) {
			decoded.header.RawData = &decoded.headerRaw
		}
		if err := blockMergeUnmarshal.Unmarshal(value, &decoded.header); err != nil {
			return nil, err
		}
	}
	appendProtoUnknown(&decoded.pb, unknown)
	if ownByteValues {
		ownBlockByteValues(&decoded.pb, ownedByteValuesSize)
	}
	return &decoded.block, nil
}

func countBlockTransactionFields(data []byte) (int, bool) {
	count := 0
	for len(data) != 0 {
		field, wireType, n := protowire.ConsumeField(data)
		if n < 0 || !field.IsValid() {
			return 0, false
		}
		if field == 1 && wireType == protowire.BytesType {
			count++
		}
		data = data[n:]
	}
	return count, true
}

func unmarshalBlockTransactionReserved(data []byte, decoded *decodedWireTransaction) (*corepb.Transaction, error) {
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return nil, errors.New("malformed transaction wire envelope")
		}
		data = data[n:]
		if wireType != protowire.BytesType {
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
			continue
		}
		value, ok := bytesFieldValue(fieldData[:n])
		if !ok {
			return nil, errors.New("malformed transaction bytes field")
		}
		switch field {
		case 1:
			if decoded.tx.RawData == nil {
				decoded.tx.RawData = &decoded.raw
			}
			if err := unmarshalTransactionRawReserved(value, decoded); err != nil {
				return nil, err
			}
		case 2:
			// Borrow until ownBlockByteValues coalesces signatures with the other
			// allocation-sensitive byte fields. UnmarshalBlockBorrowed retains the
			// immutable wire buffer instead.
			if decoded.tx.Signature == nil {
				decoded.tx.Signature = decoded.signatureSlot[:0]
			}
			decoded.tx.Signature = append(decoded.tx.Signature, value[:len(value):len(value)])
		case 5:
			var result *corepb.Transaction_Result
			if decoded.tx.Ret == nil {
				decoded.tx.Ret = decoded.resultSlot[:0]
				result = &decoded.result
			} else {
				result = new(corepb.Transaction_Result)
			}
			if err := blockMergeUnmarshal.Unmarshal(value, result); err != nil {
				return nil, err
			}
			decoded.tx.Ret = append(decoded.tx.Ret, result)
		case 6:
			pqAuthSig := new(corepb.PQAuthSig)
			if err := blockMergeUnmarshal.Unmarshal(value, pqAuthSig); err != nil {
				return nil, err
			}
			decoded.tx.PqAuthSig = append(decoded.tx.PqAuthSig, pqAuthSig)
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(&decoded.tx, unknown)
	return &decoded.tx, nil
}

func unmarshalTransactionRawReserved(data []byte, decoded *decodedWireTransaction) error {
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return errors.New("malformed transaction raw wire envelope")
		}
		data = data[n:]
		switch {
		case wireType == protowire.BytesType && (field == 1 || field == 4 || field == 10 || field == 12):
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction raw bytes field")
			}
			switch field {
			case 1:
				decoded.raw.RefBlockBytes = copyBytesInto(value, decoded.refBlockBytes[:])
			case 4:
				decoded.raw.RefBlockHash = copyBytesInto(value, decoded.refBlockHash[:])
			case 10:
				// Borrow until ownBlockByteValues coalesces every transaction's
				// final data field into one block-owned arena. This also avoids
				// allocating discarded storage for duplicate occurrences.
				decoded.raw.Data = value[:len(value):len(value)]
			case 12:
				decoded.raw.Scripts = value[:len(value):len(value)]
			}
		case wireType == protowire.VarintType && (field == 3 || field == 8 || field == 14 || field == 18):
			value, ok := varintFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction raw varint field")
			}
			switch field {
			case 3:
				decoded.raw.RefBlockNum = int64(value)
			case 8:
				decoded.raw.Expiration = int64(value)
			case 14:
				decoded.raw.Timestamp = int64(value)
			case 18:
				decoded.raw.FeeLimit = int64(value)
			}
		case field == 9 && wireType == protowire.BytesType:
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction authority field")
			}
			authority := new(corepb.Authority)
			if err := blockMergeUnmarshal.Unmarshal(value, authority); err != nil {
				return err
			}
			decoded.raw.Auths = append(decoded.raw.Auths, authority)
		case field == 11 && wireType == protowire.BytesType:
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction contract field")
			}
			var contract *corepb.Transaction_Contract
			var inlineParameter *anypb.Any
			if decoded.raw.Contract == nil {
				decoded.raw.Contract = decoded.contractSlot[:0]
				contract = &decoded.contract
				inlineParameter = &decoded.parameter
			} else {
				contract = new(corepb.Transaction_Contract)
			}
			if err := unmarshalTransactionContractReservedBorrowingValue(value, contract, inlineParameter); err != nil {
				return err
			}
			decoded.raw.Contract = append(decoded.raw.Contract, contract)
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(&decoded.raw, unknown)
	return nil
}

// unmarshalTransactionContractReserved preserves generated merge/unknown-field
// semantics while letting the first Any object share decodedWireTransaction.
func unmarshalTransactionContractReserved(data []byte, contract *corepb.Transaction_Contract, inlineParameter *anypb.Any) error {
	return unmarshalTransactionContractReservedMode(data, contract, inlineParameter, false)
}

func unmarshalTransactionContractReservedBorrowingValue(data []byte, contract *corepb.Transaction_Contract, inlineParameter *anypb.Any) error {
	return unmarshalTransactionContractReservedMode(data, contract, inlineParameter, true)
}

func unmarshalTransactionContractReservedMode(data []byte, contract *corepb.Transaction_Contract, inlineParameter *anypb.Any, borrowValue bool) error {
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return errors.New("malformed transaction contract wire envelope")
		}
		data = data[n:]
		switch {
		case field == 1 && wireType == protowire.VarintType:
			value, ok := varintFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction contract type")
			}
			contract.Type = corepb.Transaction_Contract_ContractType(int32(value))
		case field == 2 && wireType == protowire.BytesType:
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction contract parameter")
			}
			if contract.Parameter == nil {
				if inlineParameter != nil {
					contract.Parameter = inlineParameter
					inlineParameter = nil
				} else {
					contract.Parameter = new(anypb.Any)
				}
			}
			if err := unmarshalAnyReserved(value, contract.Parameter, borrowValue); err != nil {
				return err
			}
		case (field == 3 || field == 4) && wireType == protowire.BytesType:
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction contract bytes field")
			}
			owned := value[:len(value):len(value)]
			if !borrowValue {
				owned = append([]byte(nil), value...)
			}
			if field == 3 {
				contract.Provider = owned
			} else {
				contract.ContractName = owned
			}
		case field == 5 && wireType == protowire.VarintType:
			value, ok := varintFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transaction contract permission id")
			}
			contract.PermissionId = int32(value)
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(contract, unknown)
	return nil
}

// unmarshalAnyReserved preserves generated protobuf values, except canonical
// registered type URLs use immutable process-wide strings. The block fast path
// may temporarily borrow Value bytes; ownBlockByteValues replaces every
// non-empty view before the block becomes observable.
func unmarshalAnyReserved(data []byte, parameter *anypb.Any, borrowValue bool) error {
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return errors.New("malformed Any wire envelope")
		}
		data = data[n:]
		switch {
		case field == 1 && wireType == protowire.BytesType:
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok || !utf8.Valid(value) {
				return errors.New("invalid Any type_url")
			}
			if canonical, ok := canonicalAnyTypeURLs[string(value)]; ok {
				parameter.TypeUrl = canonical
			} else {
				parameter.TypeUrl = string(value)
			}
		case field == 2 && wireType == protowire.BytesType:
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed Any value")
			}
			if borrowValue {
				parameter.Value = value[:len(value):len(value)]
			} else {
				parameter.Value = append([]byte(nil), value...)
			}
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(parameter, unknown)
	return nil
}

// blockTransactionBorrowedByteValuesSize returns the exact arena contribution
// for one fully decoded transaction. Computing it while that transaction is hot
// avoids a separate whole-block object-graph walk before ownership transfer.
func blockTransactionBorrowedByteValuesSize(transaction *corepb.Transaction) int {
	total := 0
	for _, signature := range transaction.Signature {
		total += len(signature)
	}
	if transaction.RawData == nil {
		return total
	}
	raw := transaction.RawData
	total += len(raw.Data) + len(raw.Scripts)
	for _, contract := range raw.Contract {
		if contract == nil {
			continue
		}
		total += len(contract.Provider) + len(contract.ContractName)
		if contract.Parameter != nil {
			total += len(contract.Parameter.Value)
		}
	}
	return total
}

// ownBlockByteValues replaces the temporary input-buffer views installed for
// transaction signatures, TransactionRaw data/scripts and contract byte values
// with one exact-size arena owned by the decoded block. It runs before
// unmarshalBlockReserved returns, so callers never observe or retain borrowed
// wire bytes. Capacity-clamping keeps adjacent values isolated if a caller later
// appends to one field.
func ownBlockByteValues(block *corepb.Block, total int) {
	if total == 0 {
		return
	}
	arena := make([]byte, total)
	offset := 0
	for _, transaction := range block.Transactions {
		for i, signature := range transaction.Signature {
			if len(signature) == 0 {
				continue
			}
			end := offset + len(signature)
			owned := arena[offset:end:end]
			copy(owned, signature)
			transaction.Signature[i] = owned
			offset = end
		}
		if transaction.RawData == nil {
			continue
		}
		raw := transaction.RawData
		if len(raw.Data) != 0 {
			end := offset + len(raw.Data)
			owned := arena[offset:end:end]
			copy(owned, raw.Data)
			raw.Data = owned
			offset = end
		}
		if len(raw.Scripts) != 0 {
			end := offset + len(raw.Scripts)
			owned := arena[offset:end:end]
			copy(owned, raw.Scripts)
			raw.Scripts = owned
			offset = end
		}
		for _, contract := range raw.Contract {
			if contract == nil {
				continue
			}
			if len(contract.Provider) != 0 {
				end := offset + len(contract.Provider)
				owned := arena[offset:end:end]
				copy(owned, contract.Provider)
				contract.Provider = owned
				offset = end
			}
			if len(contract.ContractName) != 0 {
				end := offset + len(contract.ContractName)
				owned := arena[offset:end:end]
				copy(owned, contract.ContractName)
				contract.ContractName = owned
				offset = end
			}
			if contract.Parameter != nil && len(contract.Parameter.Value) != 0 {
				end := offset + len(contract.Parameter.Value)
				owned := arena[offset:end:end]
				copy(owned, contract.Parameter.Value)
				contract.Parameter.Value = owned
				offset = end
			}
		}
	}
}

func hasBytesField(data []byte, want protowire.Number) bool {
	for len(data) != 0 {
		field, wireType, n := protowire.ConsumeField(data)
		if n < 0 || !field.IsValid() {
			return false
		}
		if field == want && wireType == protowire.BytesType {
			return true
		}
		data = data[n:]
	}
	return false
}

func bytesFieldValue(fieldData []byte) ([]byte, bool) {
	field, _, tagLen := protowire.ConsumeTag(fieldData)
	if tagLen < 0 || !field.IsValid() {
		return nil, false
	}
	value, valueLen := protowire.ConsumeBytes(fieldData[tagLen:])
	return value, valueLen >= 0 && tagLen+valueLen == len(fieldData)
}

func varintFieldValue(fieldData []byte) (uint64, bool) {
	field, _, tagLen := protowire.ConsumeTag(fieldData)
	if tagLen < 0 || !field.IsValid() {
		return 0, false
	}
	value, valueLen := protowire.ConsumeVarint(fieldData[tagLen:])
	return value, valueLen >= 0 && tagLen+valueLen == len(fieldData)
}

func appendCanonicalUnknown(dst, fieldData []byte, field protowire.Number, wireType protowire.Type) []byte {
	_, _, tagLen := protowire.ConsumeTag(fieldData)
	dst = protowire.AppendTag(dst, field, wireType)
	return append(dst, fieldData[tagLen:]...)
}

// firstPQBlockVersion is VERSION_4_8_2_PQ1. Blocks below this version were
// produced with a schema where Transaction field 6 and BlockHeader field 3
// were unknown, so their contents must not be recursively decoded as PQAuthSig.
const firstPQBlockVersion int64 = 37

// unmarshalPrePQBlock retries a block after moving malformed values that
// collide with later PQAuthSig field assignments into protobuf unknown-field
// storage. It returns ok=false unless the block is pre-PQ, contains at least
// one such collision, and is otherwise a valid core.Block protobuf.
func unmarshalPrePQBlock(data []byte) (*corepb.Block, bool) {
	// Check the merged version even when raw_data and a legacy collision
	// occur in separate BlockHeader fields.
	header, err := unmarshalBlockHeaderProto(data)
	if err != nil || int64(header.RawData.Version) >= firstPQBlockVersion {
		return nil, false
	}

	cleanBlock := make([]byte, 0, len(data))
	var txUnknown [][]byte
	var headerUnknown []byte
	changed := false
	for len(data) > 0 {
		field, wireType, n := protowire.ConsumeField(data)
		if n < 0 {
			return nil, false
		}
		rawField := data[:n]
		data = data[n:]
		if (field != 1 && field != 2) || wireType != protowire.BytesType {
			cleanBlock = append(cleanBlock, rawField...)
			continue
		}
		_, _, tagLen := protowire.ConsumeTag(rawField)
		if tagLen < 0 {
			return nil, false
		}
		value, valueLen := protowire.ConsumeBytes(rawField[tagLen:])
		if valueLen < 0 {
			return nil, false
		}

		pqField := protowire.Number(6)
		if field == 2 {
			pqField = 3
		}
		var message proto.Message = &corepb.Transaction{}
		if field == 2 {
			message = &corepb.BlockHeader{}
		}
		cleanValue, unknown, fieldChanged, err := stripMalformedPQFields(value, pqField, message)
		if err != nil {
			return nil, false
		}
		// Untouched fields survive the intermediate decode.
		if !fieldChanged {
			unknown = nil
		}
		if field == 1 {
			txUnknown = append(txUnknown, unknown)
		} else {
			headerUnknown = append(headerUnknown, unknown...)
		}
		if !fieldChanged {
			cleanBlock = append(cleanBlock, rawField...)
			continue
		}
		changed = true
		cleanBlock = protowire.AppendTag(cleanBlock, field, protowire.BytesType)
		cleanBlock = protowire.AppendBytes(cleanBlock, cleanValue)
	}
	if !changed {
		return nil, false
	}

	pb := &corepb.Block{}
	if err := proto.Unmarshal(cleanBlock, pb); err != nil || len(pb.Transactions) != len(txUnknown) {
		return nil, false
	}
	for i, unknown := range txUnknown {
		appendProtoUnknown(pb.Transactions[i], unknown)
	}
	if len(headerUnknown) != 0 {
		if pb.BlockHeader == nil {
			return nil, false
		}
		appendProtoUnknown(pb.BlockHeader, headerUnknown)
	}
	return pb, true
}

// stripMalformedPQFields removes only values that cannot be decoded as the
// newer nested PQAuthSig message. The returned unknown bytes include their
// original field tags and lengths so proto.Marshal preserves block size and
// legacy wire contents.
func stripMalformedPQFields(data []byte, pqField protowire.Number, message proto.Message) (clean, unknown []byte, changed bool, err error) {
	clean = make([]byte, 0, len(data))
	fields := message.ProtoReflect().Descriptor().Fields()
	for len(data) > 0 {
		field, wireType, n := protowire.ConsumeField(data)
		if n < 0 {
			return nil, nil, false, protowire.ParseError(n)
		}
		rawField := data[:n]
		data = data[n:]
		malformedPQ := false
		if field == pqField {
			if wireType != protowire.BytesType {
				malformedPQ = true
			} else {
				_, _, tagLen := protowire.ConsumeTag(rawField)
				if tagLen < 0 {
					return nil, nil, false, errors.New("malformed PQ field envelope")
				}
				value, valueLen := protowire.ConsumeBytes(rawField[tagLen:])
				if valueLen < 0 {
					return nil, nil, false, errors.New("malformed PQ field envelope")
				}
				malformedPQ = proto.Unmarshal(value, &corepb.PQAuthSig{}) != nil
			}
		}
		// Once a malformed PQ collision requires rebuilding this message, keep
		// every unknown field out of the intermediate decode. They are restored
		// together below in their original order; otherwise protobuf would place
		// the removed PQ field after unknown fields that originally followed it.
		if malformedPQ || fields.ByNumber(protoreflect.FieldNumber(field)) == nil {
			unknown = append(unknown, rawField...)
			changed = changed || malformedPQ
			continue
		}
		clean = append(clean, rawField...)
	}
	return clean, unknown, changed, nil
}

func appendProtoUnknown(message proto.Message, unknown []byte) {
	if len(unknown) == 0 {
		return
	}
	reflection := message.ProtoReflect()
	existing := reflection.GetUnknown()
	combined := make([]byte, 0, len(existing)+len(unknown))
	combined = append(combined, existing...)
	combined = append(combined, unknown...)
	reflection.SetUnknown(combined)
}

// UnmarshalBlockOwned is UnmarshalBlock plus ownership transfer of data's
// backing capacity. protobuf decoding does not alias input bytes, so the block
// may later overwrite that buffer while producing its canonical durable
// encoding through MarshalReusable.
func UnmarshalBlockOwned(data []byte) (*Block, error) {
	block, err := UnmarshalBlock(data)
	if err != nil {
		return nil, err
	}
	block.AdoptMarshalScratch(data)
	return block, nil
}

// UnmarshalBlockBorrowed decodes a block while borrowing allocation-sensitive
// transaction byte fields from immutable data. The caller must keep data
// immutable for the returned block's lifetime; Block retains the backing
// allocation explicitly. It is intended for immutable freezer record views
// and sync-owned staged bodies. Malformed/legacy fallback decoding remains
// independently owned.
func UnmarshalBlockBorrowed(data []byte) (*Block, error) {
	block, err := unmarshalBlockReservedMode(data, false)
	if err != nil {
		return UnmarshalBlock(data)
	}
	block.wireBacking = data[:len(data):len(data)]
	return block, nil
}

// BlockIDFromRaw decodes only the block header fields needed for a BlockID.
// This accepts arbitrary valid protobuf field order
// and duplicate singular message fields with the same merge semantics as the
// generated decoder. Transaction bodies are skipped without constructing their
// pointer-rich protobuf graph, which makes this suitable for sync admission:
// the staged-body importer performs the one authoritative full decode when the
// body reaches the contiguous canonical frontier.
func BlockIDFromRaw(data []byte) (BlockID, error) {
	id, _, err := BlockHeaderSummaryFromRaw(data)
	return id, err
}

// UnmarshalBlockHeader decodes only the protobuf BlockHeader (field 2),
// skipping transaction bodies without constructing transaction protobuf graphs.
// Suitable for read-only constant calls and trace contexts that only require
// block number, timestamp, hash, parent hash, and witness metadata.
func UnmarshalBlockHeader(data []byte) (*Block, error) {
	header, err := unmarshalBlockHeaderProto(data)
	if err != nil {
		return nil, err
	}
	return NewBlockFromPB(&corepb.Block{BlockHeader: header}), nil
}

// BlockHeaderSummaryFromRaw decodes only the block header fields needed for
// BlockID and ParentHash validation without unmarshaling transaction bodies,
// matching Block.Hash() deterministic Go protobuf encoding.
func BlockHeaderSummaryFromRaw(data []byte) (BlockID, common.Hash, error) {
	return blockHeaderSummaryFromRawMode(data, false)
}

// CanonicalJavaBlockIDFromRaw decodes the Java-canonical BlockID directly from
// raw block wire bytes without unmarshaling transaction bodies.
func CanonicalJavaBlockIDFromRaw(data []byte) (BlockID, error) {
	id, _, err := blockHeaderSummaryFromRawMode(data, true)
	return id, err
}

// CanonicalJavaBlockHeaderSummaryFromRaw decodes the Java-canonical BlockID and
// ParentHash directly from raw block wire bytes without unmarshaling transactions.
func CanonicalJavaBlockHeaderSummaryFromRaw(data []byte) (BlockID, common.Hash, error) {
	return blockHeaderSummaryFromRawMode(data, true)
}

func blockHeaderSummaryFromRawMode(data []byte, canonicalJava bool) (BlockID, common.Hash, error) {
	var number uint64
	var parent, encoded []byte
	if raw, ok := canonicalHeaderRaw(data); ok {
		// Schema validation proved both fields are correctly typed and unique.
		num, _ := protobufInt64Field(raw, 7)
		number = uint64(num)
		parent, _, _ = protobufBytesField(raw, 3)
		encoded = raw
	} else {
		header, err := unmarshalBlockHeaderProto(data)
		if err != nil {
			return BlockID{}, common.Hash{}, err
		}
		number, parent = uint64(header.RawData.Number), header.RawData.ParentHash
		if canonicalJava {
			encoded, err = CanonicalJavaBlockHeaderRawBytes(header.RawData)
		} else {
			encoded, err = (proto.MarshalOptions{Deterministic: true}).Marshal(header.RawData)
		}
		if err != nil {
			return BlockID{}, common.Hash{}, fmt.Errorf("block raw header marshal: %w", err)
		}
	}
	hash := sha256.Sum256(encoded)
	binary.BigEndian.PutUint64(hash[:8], number)
	return BlockID{Hash: hash, Num: number}, common.BytesToHash(parent), nil
}

// canonicalHeaderRaw recognizes only a single canonical header. Unknown fields,
// duplicate occurrences and nonminimal encodings need the Java fallback.
func canonicalHeaderRaw(data []byte) ([]byte, bool) {
	var header []byte
	for len(data) > 0 {
		num, wt, n := protowire.ConsumeField(data)
		if n < 0 || !num.IsValid() || (num == 1 || num == 2) && wt != protowire.BytesType {
			return nil, false
		}
		if num == 2 {
			if header != nil {
				return nil, false
			}
			header, _ = bytesFieldValue(data[:n])
		}
		data = data[n:]
	}
	if len(header) == 0 || header[0] != byte(protowire.EncodeTag(1, protowire.BytesType)) || transactionHashBlockWire == nil {
		return nil, false
	}
	if ok, _ := transactionHashBlockWire.fields[2].message.canonical(context.Background(), header, 1); !ok {
		return nil, false
	}
	raw, _ := protowire.ConsumeBytes(header[1:])
	return raw, true
}

func unmarshalBlockHeaderProto(data []byte) (*corepb.BlockHeader, error) {
	var header *corepb.BlockHeader
	var legacyErr error
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			if n >= 0 {
				return nil, errors.New("invalid block field number")
			}
			return nil, protowire.ParseError(n)
		}
		data = data[n:]
		if field != 2 {
			if field == 1 && wireType != protowire.BytesType {
				return nil, fmt.Errorf("block transaction has wire type %d, want bytes", wireType)
			}
			continue
		}
		if wireType != protowire.BytesType {
			return nil, fmt.Errorf("block header has wire type %d, want bytes", wireType)
		}
		value, ok := bytesFieldValue(fieldData[:n])
		if !ok {
			return nil, errors.New("malformed block header bytes field")
		}
		var one corepb.BlockHeader
		if err := blockMergeUnmarshal.Unmarshal(value, &one); err != nil {
			// A failed nested PQ decode may have populated part of one.
			// Retry from scratch and merge this occurrence exactly once.
			clean, unknown, changed, stripErr := stripMalformedPQFields(value, 3, &one)
			one.Reset()
			if stripErr != nil || !changed || blockMergeUnmarshal.Unmarshal(clean, &one) != nil {
				return nil, fmt.Errorf("block header: %w", err)
			}
			appendProtoUnknown(&one, unknown)
			legacyErr = err
		}
		if header == nil {
			header = &one
		} else {
			proto.Merge(header, &one)
		}
	}
	if header == nil || header.RawData == nil {
		return nil, errors.New("block raw header: missing raw_data")
	}
	if legacyErr != nil && int64(header.RawData.Version) >= firstPQBlockVersion {
		return nil, fmt.Errorf("block header: %w", legacyErr)
	}
	return header, nil
}

// BlockHashFromRaw skips transaction bodies. A single canonical header can
// be hashed directly without allocating. Merged headers and unknown fields
// need the same decode and Java serialization as Block.Hash.
func BlockHashFromRaw(data []byte) (common.Hash, error) {
	id, err := BlockIDFromRaw(data)
	return id.Hash, err
}

// protobufBytesField returns the last occurrence of a bytes/message field.
// Canonical Block.Marshal output contains one occurrence of both fields used
// here; unrelated fields are skipped without allocating.
func protobufBytesField(data []byte, field protowire.Number) ([]byte, bool, error) {
	var out []byte
	var found bool
	for len(data) > 0 {
		number, wireType, n := protowire.ConsumeTag(data)
		if n < 0 {
			return nil, false, protowire.ParseError(n)
		}
		data = data[n:]
		if number == field {
			if wireType != protowire.BytesType {
				return nil, false, fmt.Errorf("field %d has wire type %d, want bytes", field, wireType)
			}
			value, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return nil, false, protowire.ParseError(m)
			}
			out, found = value, true
			data = data[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(number, wireType, data)
		if m < 0 {
			return nil, false, protowire.ParseError(m)
		}
		data = data[m:]
	}
	return out, found, nil
}

func protobufInt64Field(data []byte, field protowire.Number) (int64, error) {
	var out int64
	for len(data) > 0 {
		number, wireType, n := protowire.ConsumeTag(data)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		data = data[n:]
		if number == field {
			if wireType != protowire.VarintType {
				return 0, fmt.Errorf("field %d has wire type %d, want varint", field, wireType)
			}
			value, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return 0, protowire.ParseError(m)
			}
			out = int64(value)
			data = data[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(number, wireType, data)
		if m < 0 {
			return 0, protowire.ParseError(m)
		}
		data = data[m:]
	}
	return out, nil
}
