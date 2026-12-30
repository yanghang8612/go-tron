package types

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ContractTypeNone indicates no contract is present in the transaction.
const ContractTypeNone corepb.Transaction_Contract_ContractType = -1

// triggerDataInlineSize fits the dominant token-call shape: a 4-byte selector
// plus two 32-byte ABI words. Keeping four words inline saved one allocation for
// some larger calls but charged every transaction wrapper another 64 bytes;
// larger calls already retain an exact-sized owned copy on the cold path below.
const triggerDataInlineSize = 68

// Current TRC10 IDs are seven ASCII digits. Keep the dominant replay shape in
// the one owned decode object without charging every transfer for the legacy
// 32-byte asset-name limit; longer names retain an exact standalone copy.
const transferAssetNameInlineSize = 8

// Exchange token IDs use "_" for TRX or the same seven-digit TRC10 ID shape.
const exchangeTokenIDInlineSize = 8

var (
	triggerDecodeReserveLayoutOK       = verifyTriggerDecodeReserveLayout()
	transferDecodeReserveLayoutOK      = verifyTransferDecodeReserveLayout()
	transferAssetDecodeReserveLayoutOK = verifyTransferAssetDecodeReserveLayout()
	exchangeTxDecodeReserveLayoutOK    = verifyExchangeTransactionDecodeReserveLayout()
)

// decodedTransferContract coalesces the message and its two canonical TRON
// addresses into one 144-byte ownership object. A pointer to contract keeps the
// entire wrapper reachable through Transaction.contractMessage.
type decodedTransferContract struct {
	contract     contractpb.TransferContract
	ownerAddress [common.AddressLength]byte
	toAddress    [common.AddressLength]byte
}

// decodedTransferAssetContract coalesces the protobuf message and its three
// byte fields into one ownership object. A pointer to contract keeps the whole
// wrapper reachable through Transaction.contractMessage.
type decodedTransferAssetContract struct {
	contract     contractpb.TransferAssetContract
	assetName    [transferAssetNameInlineSize]byte
	ownerAddress [common.AddressLength]byte
	toAddress    [common.AddressLength]byte
}

type decodedExchangeTransactionContract struct {
	contract     contractpb.ExchangeTransactionContract
	ownerAddress [common.AddressLength]byte
	tokenID      [exchangeTokenIDInlineSize]byte
}

type Transaction struct {
	pb            *corepb.Transaction
	hash          common.Hash
	hashOnce      sync.Once
	canonHash     common.Hash
	canonHashOnce sync.Once
	// immutableBlockMember is set only by Block.Transactions. Network/stored
	// blocks own an immutable protobuf graph, so pure serialized-size facts may
	// be retained beside the already memoized contract decode. Standalone
	// transactions keep recomputing sizes because builders and tests may mutate
	// their protobuf before admission.
	immutableBlockMember bool
	nonCanonicalWire     bool
	// Wire transactions are bounded far below 4 GiB (consensus accepts at most
	// 500 KiB). uint32 keeps these three facts to 12 bytes per block member.
	serializedSizeOnce   sync.Once
	serializedSizeFull   uint32
	serializedWithoutRet uint32
	serializedResults    uint32

	// contractMessage memoizes Any.UnmarshalNew for the first (and, by TRON
	// envelope rules, only) contract. Envelope validation, bandwidth charging,
	// actuator validation/execution and energy settlement all inspect the same
	// immutable transaction parameter. Keeping one decoded, read-only message
	// avoids rebuilding the protobuf object at every stage. Callers must not
	// mutate the returned message; actuators that modify their local contract
	// representation must continue to decode or clone their own copy.
	contractMessageOnce sync.Once
	contractMessage     proto.Message
	contractMessageErr  error
	// triggerContract owns the dominant mainnet contract type inline. Block
	// wrappers are already coallocated in one []Transaction backing object, so
	// decoding a matching Any into this slot removes one standalone protobuf
	// allocation without extending the lifetime of any additional object.
	triggerContract        contractpb.TriggerSmartContract
	triggerOwnerAddress    [common.AddressLength]byte
	triggerContractAddress [common.AddressLength]byte
	triggerData            [triggerDataInlineSize]byte
	// borrowTriggerData is set only by Block.Transactions. A block owns its
	// immutable protobuf graph (including Any.Value), so oversized calldata can
	// safely alias that storage for the wrapper's equally long lifetime. A
	// standalone transaction retains the established independent-copy behavior.
	borrowTriggerData bool

	// signers memoizes RecoverSigners' ECDSA output (recovered addresses or
	// the first recovery error) so the parallel pre-verification pass in
	// InsertBlocks can warm it off the serial critical path. The result is a
	// pure function of pb.RawData + pb.Signature, both immutable after
	// construction, so the cached value is identical-by-construction to an
	// inline recompute — this is a performance memo, never a semantics change.
	signersOnce sync.Once
	signers     []common.Address
	signersErr  error
	// signerInline owns the overwhelmingly common single-signature result.
	// RecoverSigners caches the returned slice for the wrapper's lifetime, so
	// placing its one element here removes one tiny heap object per ordinary
	// transaction without changing the public []Address result.
	signerInline [1]common.Address

	// strictSigners memoizes RecoverSignersStrict (Proposal 100 /
	// ALLOW_STRICT_ECDSA_VALIDATION) separately from legacy RecoverSigners so
	// legacy verification results can never leak across the activation boundary.
	strictSignersOnce  sync.Once
	strictSigners      []common.Address
	strictSignersErr   error
	strictSignerInline [1]common.Address

	// memoFlags publishes lock-free readiness bits after hashOnce, signersOnce,
	// or strictSignersOnce finishes writing its memoized fields, establishing a
	// happens-before edge for concurrent HasCachedSigners / CopySignerCacheFrom
	// readers without spinning on or copying sync.Once.
	memoFlags             atomic.Uint32
	signersChecksum       atomic.Uint64
	strictSignersChecksum atomic.Uint64

	// validatedPermToken stamps the 1-based permission-update sequence token
	// captured at ValidateTransaction entry so block building detects permission
	// updates that committed between ValidateTransaction and TxPool.Add even if
	// PruneToPool ran in between (0 means unstamped direct TxPool insertion).
	validatedPermToken atomic.Uint64
}

const (
	txMemoFlagHashReady uint32 = 1 << iota
	txMemoFlagSignersReady
	txMemoFlagStrictSignersReady
	txMemoFlagCanonHashReady
)

// TransactionSerializedSizes contains the protobuf size facts shared by
// common validation, result-size checks, and bandwidth charging.
type TransactionSerializedSizes struct {
	Full       int
	WithoutRet int
	Results    int
}

func NewTransactionFromPB(pb *corepb.Transaction) *Transaction {
	return &Transaction{pb: pb}
}

// Proto returns the shared protobuf. Treat it as read-only after publication.
// Standalone builders must call ResetCaches after edits and before any reads.
// A block member and its protobuf graph must remain immutable.
func (tx *Transaction) Proto() *corepb.Transaction {
	if tx == nil {
		return nil
	}
	return tx.pb
}

// ResetCaches discards all derived data, including signer and permission
// validation. It requires exclusive access, just like editing Proto itself.
func (tx *Transaction) ResetCaches() {
	if tx == nil {
		return
	}
	*tx = Transaction{pb: tx.pb, immutableBlockMember: tx.immutableBlockMember, borrowTriggerData: tx.borrowTriggerData}
}

func (tx *Transaction) SetValidatedPermToken(token uint64) {
	if tx != nil {
		tx.validatedPermToken.Store(token)
	}
}

func (tx *Transaction) ValidatedPermToken() uint64 {
	if tx == nil {
		return 0
	}
	return tx.validatedPermToken.Load()
}

func (tx *Transaction) Hash() common.Hash {
	if tx == nil {
		return common.Hash{}
	}
	tx.hashOnce.Do(func() {
		if tx.pb == nil || tx.pb.RawData == nil {
			return
		}
		hash, err := hashProtoMessage(tx.pb.RawData)
		if err != nil {
			panic(fmt.Sprintf("transaction raw marshal failed: %v", err))
		}
		tx.hash = hash
		tx.memoFlags.Or(txMemoFlagHashReady)
	})
	return tx.hash
}

func (tx *Transaction) canonicalSigningDigest() []byte {
	if tx == nil || tx.pb == nil || tx.pb.RawData == nil {
		return emptySHA256Hash[:]
	}
	if !transactionRawHasUnknownFields(tx.pb.RawData) {
		tx.Hash()
		return tx.hash[:]
	}
	CanonicalJavaTransactionHash(tx)
	return tx.canonHash[:]
}

func (tx *Transaction) ContractType() corepb.Transaction_Contract_ContractType {
	if c := tx.Contract(); c != nil {
		return c.Type
	}
	return ContractTypeNone
}

func (tx *Transaction) Contract() *corepb.Transaction_Contract {
	contracts := tx.Proto().GetRawData().GetContract()
	if len(contracts) == 0 {
		return nil
	}
	return contracts[0]
}

// The 38 executable contract enum names exactly match their protocol message
// names. Java Any.unpack checks the full name after the last URL slash.
func matchesContractParameter(c *corepb.Transaction_Contract) bool {
	if c == nil || c.Parameter == nil {
		return false
	}
	switch c.Type {
	case corepb.Transaction_Contract_CustomContract, corepb.Transaction_Contract_GetContract, corepb.Transaction_Contract_VoteAssetContract:
		return false
	}
	name, ok := corepb.Transaction_Contract_ContractType_name[int32(c.Type)]
	url := c.Parameter.TypeUrl
	slash := strings.LastIndexByte(url, '/')
	message, protocol := strings.CutPrefix(url[slash+1:], "protocol.")
	return ok && slash >= 0 && protocol && message == name
}

// DecodedContract returns the first contract parameter decoded as its concrete
// protobuf message. The returned message is owned by tx and must be treated as
// read-only. Both a successful result and an error are memoized.
func (tx *Transaction) DecodedContract() (proto.Message, error) {
	if tx == nil {
		return nil, errors.New("transaction has no contract")
	}
	tx.contractMessageOnce.Do(func() {
		contract := tx.Contract()
		if contract == nil {
			tx.contractMessageErr = errors.New("transaction has no contract")
			return
		}
		if contract.Parameter == nil {
			tx.contractMessageErr = errors.New("contract has no parameter")
			return
		}
		if !matchesContractParameter(contract) {
			tx.contractMessageErr = fmt.Errorf("contract %v does not match parameter %q", contract.Type, contract.Parameter.TypeUrl)
			return
		}
		if contract.Type == corepb.Transaction_Contract_TriggerSmartContract {
			tx.contractMessage = &tx.triggerContract
			if triggerDecodeReserveLayoutOK {
				tx.contractMessageErr = tx.unmarshalTriggerContractInline(contract.Parameter.Value)
				if tx.contractMessageErr == nil {
					return
				}
			}
			// Preserve the generated decoder's exact error on the cold malformed
			// path, and retain the allocation-only R99 fast path if a regenerated
			// TriggerSmartContract schema disables the manual envelope decoder.
			tx.contractMessageErr = contract.Parameter.UnmarshalTo(tx.contractMessage)
			return
		}
		if contract.Type == corepb.Transaction_Contract_TransferContract {
			decoded := new(decodedTransferContract)
			tx.contractMessage = &decoded.contract
			if transferDecodeReserveLayoutOK {
				tx.contractMessageErr = decoded.unmarshal(contract.Parameter.Value)
				if tx.contractMessageErr == nil {
					return
				}
			}
			// Preserve generated decoding errors for malformed data and act as
			// the schema-regeneration fallback.
			tx.contractMessageErr = contract.Parameter.UnmarshalTo(tx.contractMessage)
			return
		}
		if contract.Type == corepb.Transaction_Contract_TransferAssetContract {
			decoded := new(decodedTransferAssetContract)
			tx.contractMessage = &decoded.contract
			if transferAssetDecodeReserveLayoutOK {
				tx.contractMessageErr = decoded.unmarshal(contract.Parameter.Value)
				if tx.contractMessageErr == nil {
					return
				}
			}
			// Preserve generated decoding errors for malformed data and act as
			// the schema-regeneration fallback.
			tx.contractMessageErr = contract.Parameter.UnmarshalTo(tx.contractMessage)
			return
		}
		if contract.Type == corepb.Transaction_Contract_ExchangeTransactionContract {
			decoded := new(decodedExchangeTransactionContract)
			tx.contractMessage = &decoded.contract
			if exchangeTxDecodeReserveLayoutOK {
				tx.contractMessageErr = decoded.unmarshal(contract.Parameter.Value)
				if tx.contractMessageErr == nil {
					return
				}
			}
			// Preserve generated decoding errors for malformed data and act as
			// the schema-regeneration fallback.
			tx.contractMessageErr = contract.Parameter.UnmarshalTo(tx.contractMessage)
			return
		}
		tx.contractMessage, tx.contractMessageErr = contract.Parameter.UnmarshalNew()
	})
	return tx.contractMessage, tx.contractMessageErr
}

// SerializedSizes returns the transaction's complete encoded size, its size
// without field-5 Ret entries, and the Ret payload total. Immutable block
// members retain the result in a dedicated memo; mutable standalone
// transactions are measured on every call. Keeping this independent from
// DecodedContract avoids forcing contract decoding before an ordered size
// rejection on sub-threshold batches.
func (tx *Transaction) SerializedSizes() TransactionSerializedSizes {
	if tx == nil {
		return TransactionSerializedSizes{}
	}
	if !tx.immutableBlockMember {
		return measureTransactionSerializedSizes(tx.pb)
	}
	tx.serializedSizeOnce.Do(func() {
		sizes := measureTransactionSerializedSizes(tx.pb)
		tx.serializedSizeFull = uint32(sizes.Full)
		tx.serializedWithoutRet = uint32(sizes.WithoutRet)
		tx.serializedResults = uint32(sizes.Results)
	})
	return TransactionSerializedSizes{
		Full:       int(tx.serializedSizeFull),
		WithoutRet: int(tx.serializedWithoutRet),
		Results:    int(tx.serializedResults),
	}
}

// ContractOwnerAddress returns the cached contract's owner field. Fully
// shielded transfers may return an empty address; the boolean identifies that
// contract family so consensus validation can preserve java-tron's exception.
func (tx *Transaction) ContractOwnerAddress() ([]byte, bool, error) {
	contract := tx.Contract()
	if contract == nil {
		return nil, false, errors.New("transaction has no contract")
	}
	message, err := tx.DecodedContract()
	if err != nil {
		return nil, false, err
	}
	isShielded := contract.Type == corepb.Transaction_Contract_ShieldedTransferContract
	if value, ok := message.(interface{ GetOwnerAddress() []byte }); ok {
		return value.GetOwnerAddress(), isShielded, nil
	}
	if value, ok := message.(interface{ GetTransparentFromAddress() []byte }); ok {
		return value.GetTransparentFromAddress(), isShielded, nil
	}
	return nil, isShielded, nil
}

func measureTransactionSerializedSizes(pb *corepb.Transaction) TransactionSerializedSizes {
	if pb == nil {
		return TransactionSerializedSizes{}
	}
	pb = NormalizeJavaTransactionProtoCopy(pb)
	sizes := TransactionSerializedSizes{Full: proto.Size(pb)}
	sizes.WithoutRet = sizes.Full
	const retFieldNumber = protowire.Number(5)
	for _, result := range pb.Ret {
		resultSize := proto.Size(result)
		sizes.Results += resultSize
		sizes.WithoutRet -= protowire.SizeTag(retFieldNumber) + protowire.SizeBytes(resultSize)
	}
	return sizes
}

func verifyTriggerDecodeReserveLayout() bool {
	fields := (&contractpb.TriggerSmartContract{}).ProtoReflect().Descriptor().Fields()
	return fields.Len() == 6 &&
		protoFieldShape(fields, 1, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 2, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 3, protoreflect.Int64Kind, false) &&
		protoFieldShape(fields, 4, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 5, protoreflect.Int64Kind, false) &&
		protoFieldShape(fields, 6, protoreflect.Int64Kind, false)
}

func verifyTransferDecodeReserveLayout() bool {
	fields := (&contractpb.TransferContract{}).ProtoReflect().Descriptor().Fields()
	return fields.Len() == 3 &&
		protoFieldShape(fields, 1, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 2, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 3, protoreflect.Int64Kind, false)
}

func verifyTransferAssetDecodeReserveLayout() bool {
	fields := (&contractpb.TransferAssetContract{}).ProtoReflect().Descriptor().Fields()
	return fields.Len() == 4 &&
		protoFieldShape(fields, 1, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 2, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 3, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 4, protoreflect.Int64Kind, false)
}

func verifyExchangeTransactionDecodeReserveLayout() bool {
	fields := (&contractpb.ExchangeTransactionContract{}).ProtoReflect().Descriptor().Fields()
	return fields.Len() == 5 &&
		protoFieldShape(fields, 1, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 2, protoreflect.Int64Kind, false) &&
		protoFieldShape(fields, 3, protoreflect.BytesKind, false) &&
		protoFieldShape(fields, 4, protoreflect.Int64Kind, false) &&
		protoFieldShape(fields, 5, protoreflect.Int64Kind, false)
}

func (decoded *decodedTransferContract) unmarshal(data []byte) error {
	decoded.contract = contractpb.TransferContract{}
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return errors.New("malformed transfer contract wire envelope")
		}
		data = data[n:]
		switch {
		case wireType == protowire.BytesType && (field == 1 || field == 2):
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transfer contract bytes field")
			}
			if field == 1 {
				decoded.contract.OwnerAddress = copyBytesInto(value, decoded.ownerAddress[:])
			} else {
				decoded.contract.ToAddress = copyBytesInto(value, decoded.toAddress[:])
			}
		case wireType == protowire.VarintType && field == 3:
			value, ok := varintFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transfer contract amount field")
			}
			decoded.contract.Amount = int64(value)
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(&decoded.contract, unknown)
	return nil
}

func (decoded *decodedTransferAssetContract) unmarshal(data []byte) error {
	decoded.contract = contractpb.TransferAssetContract{}
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return errors.New("malformed transfer asset contract wire envelope")
		}
		data = data[n:]
		switch {
		case wireType == protowire.BytesType && (field == 1 || field == 2 || field == 3):
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transfer asset contract bytes field")
			}
			switch field {
			case 1:
				decoded.contract.AssetName = copyBytesInto(value, decoded.assetName[:])
			case 2:
				decoded.contract.OwnerAddress = copyBytesInto(value, decoded.ownerAddress[:])
			case 3:
				decoded.contract.ToAddress = copyBytesInto(value, decoded.toAddress[:])
			}
		case wireType == protowire.VarintType && field == 4:
			value, ok := varintFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed transfer asset contract amount field")
			}
			decoded.contract.Amount = int64(value)
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(&decoded.contract, unknown)
	return nil
}

func (decoded *decodedExchangeTransactionContract) unmarshal(data []byte) error {
	decoded.contract = contractpb.ExchangeTransactionContract{}
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return errors.New("malformed exchange transaction contract wire envelope")
		}
		data = data[n:]
		switch {
		case wireType == protowire.BytesType && (field == 1 || field == 3):
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed exchange transaction contract bytes field")
			}
			if field == 1 {
				decoded.contract.OwnerAddress = copyBytesInto(value, decoded.ownerAddress[:])
			} else {
				decoded.contract.TokenId = copyBytesInto(value, decoded.tokenID[:])
			}
		case wireType == protowire.VarintType && (field == 2 || field == 4 || field == 5):
			value, ok := varintFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed exchange transaction contract varint field")
			}
			switch field {
			case 2:
				decoded.contract.ExchangeId = int64(value)
			case 4:
				decoded.contract.Quant = int64(value)
			case 5:
				decoded.contract.Expected = int64(value)
			}
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(&decoded.contract, unknown)
	return nil
}

func (tx *Transaction) unmarshalTriggerContractInline(data []byte) error {
	tx.triggerContract = contractpb.TriggerSmartContract{}
	var unknown []byte
	for len(data) != 0 {
		fieldData := data
		field, wireType, n := protowire.ConsumeField(fieldData)
		if n < 0 || !field.IsValid() {
			return errors.New("malformed trigger contract wire envelope")
		}
		data = data[n:]
		switch {
		case wireType == protowire.BytesType && (field == 1 || field == 2 || field == 4):
			value, ok := bytesFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed trigger contract bytes field")
			}
			switch field {
			case 1:
				tx.triggerContract.OwnerAddress = copyBytesInto(value, tx.triggerOwnerAddress[:])
			case 2:
				tx.triggerContract.ContractAddress = copyBytesInto(value, tx.triggerContractAddress[:])
			case 4:
				tx.triggerContract.Data = tx.copyTriggerData(value)
			}
		case wireType == protowire.VarintType && (field == 3 || field == 5 || field == 6):
			value, ok := varintFieldValue(fieldData[:n])
			if !ok {
				return errors.New("malformed trigger contract varint field")
			}
			switch field {
			case 3:
				tx.triggerContract.CallValue = int64(value)
			case 5:
				tx.triggerContract.CallTokenValue = int64(value)
			case 6:
				tx.triggerContract.TokenId = int64(value)
			}
		default:
			unknown = appendCanonicalUnknown(unknown, fieldData[:n], field, wireType)
		}
	}
	appendProtoUnknown(&tx.triggerContract, unknown)
	return nil
}

func (tx *Transaction) copyTriggerData(value []byte) []byte {
	if len(value) == 0 {
		return nil
	}
	if len(value) <= cap(tx.triggerData) {
		out := tx.triggerData[:len(value)]
		copy(out, value)
		return out
	}
	if tx.borrowTriggerData {
		return value[:len(value):len(value)]
	}
	return append([]byte(nil), value...)
}

func copyBytesInto(value, storage []byte) []byte {
	if len(value) == 0 {
		return nil
	}
	if len(value) <= cap(storage) {
		out := storage[:len(value)]
		copy(out, value)
		return out
	}
	return append([]byte(nil), value...)
}

func (tx *Transaction) Timestamp() int64 {
	return tx.Proto().GetRawData().GetTimestamp()
}

func (tx *Transaction) Expiration() int64 {
	return tx.Proto().GetRawData().GetExpiration()
}

func (tx *Transaction) FeeLimit() int64 {
	return tx.Proto().GetRawData().GetFeeLimit()
}

func (tx *Transaction) Signatures() [][]byte {
	return tx.Proto().GetSignature()
}

// ErrBadSignatureLength means a tx signature element was shorter than the
// canonical 65 bytes (r ‖ s ‖ v). Returned by RecoverSigners.
var ErrBadSignatureLength = errors.New("transaction: signature length < 65")

// ErrBadSignatureRecoveryID means a tx signature's v/recovery-id byte is outside
// java-tron's accepted range after Rsv.fromSignature normalization.
var ErrBadSignatureRecoveryID = errors.New("transaction: signature recovery id out of range")

func javaSignatureHeader(sig []byte) (byte, error) {
	if len(sig) < 65 {
		return 0, ErrBadSignatureLength
	}
	v := int(sig[64])
	if v < 27 {
		v += 27
	}
	if v < 27 || v > 34 {
		return 0, ErrBadSignatureRecoveryID
	}
	return byte(v), nil
}

// SignatureForRecovery normalizes a java-tron ECDSA signature (>=65 bytes,
// v in {0..7, 27..34}) into a 65-byte geth-compatible r||s||v slice with v in
// {0, 1}. Matches java-tron's TransactionCapsule.getBase64FromByteString +
// Rsv.fromSignature used by both transaction and block-header validation.
func SignatureForRecovery(sig []byte) ([]byte, error) {
	return signatureForRecovery(sig)
}

func signatureForRecovery(sig []byte) ([]byte, error) {
	header, err := javaSignatureHeader(sig)
	if err != nil {
		return nil, err
	}
	if header >= 31 {
		header -= 4
	}
	recoveryID := header - 27
	// Signatures produced by java-tron and gtron normally already carry the
	// geth recovery id (0/1). Transaction protobufs are immutable after their
	// wrapper is constructed and Ecrecover only reads its input, so the common
	// case can borrow the first 65 bytes directly. Historical Java-style v=27/28
	// (and v=31..34) still need a private normalized copy. Besides the copy this
	// removes one heap allocation per ordinary signature from sync prewarming.
	if sig[64] == recoveryID {
		return sig[:65], nil
	}
	out := make([]byte, 65)
	copy(out, sig[:65])
	out[64] = recoveryID
	return out, nil
}

// CanonicalSignatureKey returns java-tron's pre-VERSION_4_7_1 duplicate-signature
// key for a transaction signature. TransactionCapsule.getBase64FromByteString
// canonicalizes through Rsv.fromSignature and ECDSASignature.toBase64, which is
// v||r||s with v normalized into java's 27..34 header range; bytes after the
// first 65 are ignored.
func CanonicalSignatureKey(sig []byte) (string, error) {
	header, err := javaSignatureHeader(sig)
	if err != nil {
		return "", err
	}
	key := make([]byte, 65)
	key[0] = header
	copy(key[1:33], sig[:32])
	copy(key[33:65], sig[32:64])
	return string(key), nil
}

// RecoverSigners returns the address recovered from each signature in
// tx.Signatures, signing over the tx RawData hash. The order matches the
// signature order; callers that need set semantics (e.g. weight summation
// across distinct keys) must dedupe themselves.
//
// Canonical signatures are at least 65 bytes (r ‖ s ‖ v). java's
// Rsv.fromSignature takes [0:32], [32:64], [64], maps v<27 to v+27, and
// silently ignores anything past byte 65; checkWeight only rejects
// sig.size() < 65 (TransactionCapsule.checkWeight). Historical Nile txs carry
// both 66-byte payloads with trailing bytes and Java-style v=27/28 signatures.
// Match the parity rule: require len(sig) >= 65, normalize v like java-tron,
// then pass a geth-compatible recovery id to crypto.SigToPub.
func (tx *Transaction) RecoverSigners() ([]common.Address, error) {
	if tx == nil || tx.pb == nil {
		return nil, nil
	}
	tx.signersOnce.Do(func() {
		tx.signers, tx.signersErr = tx.recoverSignersWithMode(false)
		tx.signersChecksum.Store(computeSignaturesChecksum(tx.Signatures()))
		tx.memoFlags.Or(txMemoFlagSignersReady)
	})
	return tx.signers, tx.signersErr
}

// RecoverSignersStrict recovers signers under Proposal 100 strict ECDSA rules
// (65..68-byte signature length, r,s in [1,N), Q != infinity). Memoized
// independently of legacy RecoverSigners.
func (tx *Transaction) RecoverSignersStrict() ([]common.Address, error) {
	if tx == nil || tx.pb == nil {
		return nil, nil
	}
	tx.strictSignersOnce.Do(func() {
		tx.strictSigners, tx.strictSignersErr = tx.recoverSignersWithMode(true)
		tx.strictSignersChecksum.Store(computeSignaturesChecksum(tx.Signatures()))
		tx.memoFlags.Or(txMemoFlagStrictSignersReady)
	})
	return tx.strictSigners, tx.strictSignersErr
}

// RecoverSignersWithMode selects strict (Proposal 100) or legacy signer recovery.
func (tx *Transaction) RecoverSignersWithMode(strict bool) ([]common.Address, error) {
	if strict {
		return tx.RecoverSignersStrict()
	}
	return tx.RecoverSigners()
}

// HasCachedSigners reports whether signer recovery for the requested ECDSA mode
// (Proposal 100 strict vs legacy) has already been memoized on tx. Safe to call
// concurrently with RecoverSigners / RecoverSignersStrict.
func (tx *Transaction) HasCachedSigners(strict bool) bool {
	if tx == nil {
		return false
	}
	if strict {
		return tx.memoFlags.Load()&txMemoFlagStrictSignersReady != 0
	}
	return tx.memoFlags.Load()&txMemoFlagSignersReady != 0
}

// HasVerifiedSigners reports whether signer recovery for the requested ECDSA
// mode has completed without error for at least one ECDSA signature. Safe to
// call concurrently with RecoverSigners / RecoverSignersStrict.
func (tx *Transaction) HasVerifiedSigners(strict bool) bool {
	if tx == nil {
		return false
	}
	if strict {
		if tx.memoFlags.Load()&txMemoFlagStrictSignersReady == 0 {
			return false
		}
		return tx.strictSignersErr == nil && len(tx.strictSigners) > 0
	}
	if tx.memoFlags.Load()&txMemoFlagSignersReady == 0 {
		return false
	}
	return tx.signersErr == nil && len(tx.signers) > 0
}

// CopySignerCacheFrom propagates already-computed verified ECDSA signer memos
// (legacy and/or Proposal 100 strict) and the RawData hash from src onto dst,
// if and only if src and dst carry byte-for-byte identical canonical RawData
// and Signature slices matching the digest and signature fingerprint captured
// when src recovered its signers.
//
// No mutable slice backing storage or sync.Once state is shared between src and
// dst, so CopySignerCacheFrom is race-free under concurrent RecoverSigners* and
// CopySignerCacheFrom calls on either wrapper.
func (dst *Transaction) CopySignerCacheFrom(src *Transaction) bool {
	if dst == nil || src == nil || dst.pb == nil || src.pb == nil {
		return false
	}
	if dst.pb.RawData == nil || src.pb.RawData == nil {
		return false
	}
	srcFlags := src.memoFlags.Load()
	hasLegacy := srcFlags&txMemoFlagSignersReady != 0 && src.signersErr == nil && len(src.signers) > 0
	hasStrict := srcFlags&txMemoFlagStrictSignersReady != 0 && src.strictSignersErr == nil && len(src.strictSigners) > 0
	if !hasLegacy && !hasStrict {
		return false
	}
	if dst == src {
		return true
	}

	dstSigs := dst.pb.Signature
	srcSigs := src.pb.Signature
	if len(dstSigs) == 0 || len(dstSigs) != len(srcSigs) {
		return false
	}
	for i := range dstSigs {
		if !bytes.Equal(dstSigs[i], srcSigs[i]) {
			return false
		}
	}
	sigSum := computeSignaturesChecksum(dstSigs)
	if hasLegacy && (len(src.signers) != len(dstSigs) || sigSum != src.signersChecksum.Load()) {
		hasLegacy = false
	}
	if hasStrict && (len(src.strictSigners) != len(dstSigs) || sigSum != src.strictSignersChecksum.Load()) {
		hasStrict = false
	}
	if !hasLegacy && !hasStrict {
		return false
	}
	var srcCanonHash common.Hash
	if src.pb.RawData == nil {
		srcCanonHash = emptySHA256Hash
	} else if srcFlags&txMemoFlagCanonHashReady != 0 {
		srcCanonHash = src.canonHash
	} else if srcFlags&txMemoFlagHashReady != 0 && !transactionRawHasUnknownFields(src.pb.RawData) {
		srcCanonHash = src.hash
	} else {
		return false
	}
	rawHash, rawMatch := equalCanonicalRawDataAndHash(dst.pb.RawData, src.pb.RawData, srcCanonHash)
	if !rawMatch {
		return false
	}

	if dst.pb.RawData != nil {
		if !transactionRawHasUnknownFields(dst.pb.RawData) {
			dst.hashOnce.Do(func() {
				dst.hash = rawHash
				dst.memoFlags.Or(txMemoFlagHashReady)
			})
			if dst.Hash() != rawHash {
				return false
			}
		} else {
			dst.canonHashOnce.Do(func() {
				dst.canonHash = rawHash
				dst.memoFlags.Or(txMemoFlagCanonHashReady)
			})
			if CanonicalJavaTransactionHash(dst) != rawHash {
				return false
			}
		}
	}

	applied := false
	if hasLegacy {
		srcSigners := src.signers
		dst.signersOnce.Do(func() {
			if len(srcSigners) == 1 {
				dst.signerInline[0] = srcSigners[0]
				dst.signers = dst.signerInline[:]
			} else {
				cp := make([]common.Address, len(srcSigners))
				copy(cp, srcSigners)
				dst.signers = cp
			}
			dst.signersErr = nil
			dst.signersChecksum.Store(sigSum)
			dst.memoFlags.Or(txMemoFlagSignersReady)
		})
		if dst.signersErr == nil && equalAddresses(dst.signers, srcSigners) {
			applied = true
		}
	}
	if hasStrict {
		srcStrict := src.strictSigners
		dst.strictSignersOnce.Do(func() {
			if len(srcStrict) == 1 {
				dst.strictSignerInline[0] = srcStrict[0]
				dst.strictSigners = dst.strictSignerInline[:]
			} else {
				cp := make([]common.Address, len(srcStrict))
				copy(cp, srcStrict)
				dst.strictSigners = cp
			}
			dst.strictSignersErr = nil
			dst.strictSignersChecksum.Store(sigSum)
			dst.memoFlags.Or(txMemoFlagStrictSignersReady)
		})
		if dst.strictSignersErr == nil && equalAddresses(dst.strictSigners, srcStrict) {
			applied = true
		}
	}
	return applied
}

// CloneWithoutRet clears field-5 Ret and outer unknown fields without
// mutating tx or value-copying protobuf v2's DoNotCopy MessageState/sizeCache
// (java-tron #7050), while preserving verified ECDSA signer memos and
// ValidatedPermToken when RawData and Signature are unchanged.
func (tx *Transaction) CloneWithoutRet() *Transaction {
	if tx == nil || tx.pb == nil || (len(tx.pb.Ret) == 0 && len(tx.pb.ProtoReflect().GetUnknown()) == 0) {
		return tx
	}
	orig := tx.pb
	cp := &corepb.Transaction{
		RawData:   orig.RawData,
		Signature: orig.Signature,
		PqAuthSig: orig.PqAuthSig,
	}
	clean := NewTransactionFromPB(cp)
	clean.nonCanonicalWire = tx.nonCanonicalWire
	clean.CopySignerCacheFrom(tx)
	if tok := tx.ValidatedPermToken(); tok != 0 {
		clean.SetValidatedPermToken(tok)
	}
	return clean
}

// WrapProtoWithSignerCache wraps pb in a new Transaction and propagates any
// verified ECDSA signer memos from src when pb carries identical canonical
// RawData bytes and Signature slices (e.g. block assembly cloning a pool tx
// and attaching Ret).
func WrapProtoWithSignerCache(pb *corepb.Transaction, src *Transaction) *Transaction {
	tx := NewTransactionFromPB(pb)
	if src != nil {
		tx.CopySignerCacheFrom(src)
	}
	return tx
}

func computeSignaturesChecksum(sigs [][]byte) uint64 {
	const (
		fnvOffset64 = 14695981039346656037
		fnvPrime64  = 1099511628211
	)
	h := uint64(fnvOffset64)
	h ^= uint64(len(sigs))
	h *= fnvPrime64
	for _, sig := range sigs {
		h ^= uint64(len(sig))
		h *= fnvPrime64
		for _, b := range sig {
			h ^= uint64(b)
			h *= fnvPrime64
		}
	}
	return h
}

func equalAddresses(a, b []common.Address) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalCanonicalRawDataAndHash(dstRaw, srcRaw *corepb.TransactionRaw, expectedHash common.Hash) (common.Hash, bool) {
	if dstRaw == nil || srcRaw == nil {
		return common.Hash{}, false
	}
	dstBufPtr := protoHashBufferPool.Get().(*[]byte)
	dstScratch := (*dstBufPtr)[:0]
	dstEncoded, err := (proto.MarshalOptions{Deterministic: true}).MarshalAppend(dstScratch, canonicalTransactionRaw(dstRaw))
	if err != nil {
		if cap(dstScratch) <= maxPooledProtoHashBuffer {
			*dstBufPtr = dstScratch[:0]
			protoHashBufferPool.Put(dstBufPtr)
		}
		return common.Hash{}, false
	}
	defer func() {
		if cap(dstEncoded) <= maxPooledProtoHashBuffer {
			*dstBufPtr = dstEncoded[:0]
			protoHashBufferPool.Put(dstBufPtr)
		}
	}()

	if dstRaw != srcRaw {
		srcBufPtr := protoHashBufferPool.Get().(*[]byte)
		srcScratch := (*srcBufPtr)[:0]
		srcEncoded, srcErr := (proto.MarshalOptions{Deterministic: true}).MarshalAppend(srcScratch, canonicalTransactionRaw(srcRaw))
		if srcErr != nil {
			if cap(srcScratch) <= maxPooledProtoHashBuffer {
				*srcBufPtr = srcScratch[:0]
				protoHashBufferPool.Put(srcBufPtr)
			}
			return common.Hash{}, false
		}
		equal := bytes.Equal(dstEncoded, srcEncoded)
		if cap(srcEncoded) <= maxPooledProtoHashBuffer {
			*srcBufPtr = srcEncoded[:0]
			protoHashBufferPool.Put(srcBufPtr)
		}
		if !equal {
			return common.Hash{}, false
		}
	}

	hash := common.Hash(sha256.Sum256(dstEncoded))
	if hash != expectedHash {
		return common.Hash{}, false
	}
	return hash, true
}

func (tx *Transaction) recoverSigners() ([]common.Address, error) {
	return tx.recoverSignersWithMode(false)
}

// recoverSignersWithMode performs the actual per-signature ECDSA recovery. It is
// a pure function of the transaction's immutable raw data and signatures, so its
// result is safe to memoize and to compute concurrently during pre-verification.
func (tx *Transaction) recoverSignersWithMode(strict bool) ([]common.Address, error) {
	// Warm the canonical Java raw_data digest once, then lend the recovery routine
	// the Transaction-owned bytes directly without per-call slice escape.
	digest := tx.canonicalSigningDigest()
	sigs := tx.Signatures()
	var addrs []common.Address
	switch len(sigs) {
	case 0:
		return nil, nil
	case 1:
		if strict {
			addrs = tx.strictSignerInline[:]
		} else {
			addrs = tx.signerInline[:]
		}
	default:
		addrs = make([]common.Address, len(sigs))
	}
	for i, sig := range sigs {
		if strict && (len(sig) < 65 || len(sig) > 68) {
			return nil, ErrBadSignatureLength
		}
		recoverySig, err := signatureForRecovery(sig)
		if err != nil {
			return nil, err
		}
		var addr common.Address
		if strict {
			addr, err = crypto.SigToAddressStrictJava(digest, recoverySig)
		} else {
			// SigToAddressJavaCompat mirrors java-tron's ECKey.signatureToAddress,
			// including the point-at-infinity quirk where a recovery that lands on
			// the infinity point resolves to keccak256("")[12:] rather than
			// failing (Nile block 18,278,266). Genuine bad signatures still error.
			addr, err = crypto.SigToAddressJavaCompat(digest, recoverySig)
		}
		if err != nil {
			return nil, fmt.Errorf("transaction: recover signer: %w", err)
		}
		addrs[i] = addr
	}
	return addrs, nil
}

// Sanitize mirrors TransactionCapsule.sanitize. Only call on an exclusively
// owned standalone transaction. Admission uses CloneWithoutRet for shared input.
func (tx *Transaction) Sanitize() bool {
	if tx.Proto() == nil || tx.immutableBlockMember || len(tx.pb.ProtoReflect().GetUnknown()) == 0 {
		return false
	}
	tx.pb.ProtoReflect().SetUnknown(nil)
	return true
}

func (tx *Transaction) Size() int {
	return proto.Size(NormalizeJavaTransactionProtoCopy(tx.Proto()))
}

func (tx *Transaction) Marshal() ([]byte, error) {
	return (proto.MarshalOptions{Deterministic: true}).Marshal(transactionForWire(tx.Proto()))
}

func UnmarshalTransaction(data []byte) (*Transaction, error) {
	pb := &corepb.Transaction{}
	if err := proto.Unmarshal(data, pb); err != nil {
		clean, unknown, changed, stripErr := stripMalformedPQFields(data, 6, pb)
		if stripErr != nil || !changed || proto.Unmarshal(clean, pb) != nil {
			return nil, err
		}
		appendProtoUnknown(pb, unknown)
	}
	captureResultOrders(pb, data)
	NormalizeJavaTransactionProto(pb)
	tx := NewTransactionFromPB(pb)
	tx.nonCanonicalWire = nonCanonicalTransactionWire(pb, data)
	return tx, nil
}

// HasUnknownWireFields checks the envelope and the Any payloads, which are
// opaque during transaction decoding. A malformed or non-canonical encoding
// also fails the admission filter. Unknown payloads never change the txid.
func (tx *Transaction) HasUnknownWireFields() bool {
	if tx.Proto() == nil {
		return false
	}
	if tx.nonCanonicalWire || transactionHasUnknownFields(tx.pb) {
		return true
	}
	for i, c := range tx.pb.GetRawData().GetContract() {
		if !matchesContractParameter(c) {
			return true
		}
		var m proto.Message
		var err error
		if i == 0 {
			m, err = tx.DecodedContract()
		} else {
			m, err = c.Parameter.UnmarshalNew()
		}
		if err != nil || ProtoHasUnknownFields(m.ProtoReflect()) || !matchesWire(m, c.Parameter.Value) {
			return true
		}
	}
	return false
}
