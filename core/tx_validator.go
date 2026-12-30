package core

import (
	"errors"
	"fmt"
	"math"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto/pq"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

const (
	transactionMaxByteSize     int64 = 500 * 1024
	maximumTimeUntilExpiration int64 = 24 * 60 * 60 * 1000
)

// Tx-envelope validation errors. They're separate from actuator.Validate
// errors so the caller (state_processor / txpool) can distinguish a
// permission/signature failure (always reject, no replay tolerance) from a
// state-precondition failure (insufficient balance, missing token, etc.).
var (
	ErrNoContract                 = errors.New("transaction has no contract")
	ErrContractSizeNotEqualToOne  = errors.New("transaction contract size should be exactly 1")
	ErrTransactionHasAuths        = errors.New("transaction auths are not supported")
	ErrAccountCreateNonNormalType = errors.New("AccountCreateContract only supports the Normal account type")
	ErrInvalidTxSignatureLength   = errors.New("transaction signature length out of range")
	ErrTransactionRetCount        = errors.New("transaction result count exceeds contract count")
	ErrTransactionRetMissing      = errors.New("transaction vm result missing")
	ErrTransactionRetMismatch     = errors.New("transaction vm result mismatch")
	ErrTransactionTooLarge        = errors.New("transaction size exceeds maximum")
	ErrTransactionExpiration      = errors.New("transaction expiration out of range")
	ErrMissingOwnerAddress        = errors.New("contract has no owner address")
	ErrInvalidOwnerLength         = errors.New("owner address must be 21 bytes")
	ErrUnknownWireFields          = errors.New("unknown or noncanonical transaction wire fields")
	ErrNoSignature                = errors.New("transaction has no signature")
	ErrTooManySignatures          = errors.New("transaction exceeds signature limit")
	ErrPermissionNotFound         = errors.New("permission_id not configured on account")
	ErrPermissionForbidsType      = errors.New("permission operations bitmask forbids this contract type")
	ErrInsufficientWeight         = errors.New("signature weight below permission threshold")
	ErrUnauthorizedSigner         = errors.New("signer not in permission key set")
	ErrInvalidTxSignature         = errors.New("invalid transaction signature")
	ErrDuplicateSignature         = errors.New("transaction has duplicate signer")
	ErrSignatureWeightOverflow    = errors.New("signature weight overflow")
	// ErrShieldedUnexpectedSignature mirrors java TransactionCapsule
	// .validateSignature: a transfer FROM a shielded address (no transparent
	// owner) must carry NO transparent ECDSA signatures.
	ErrShieldedUnexpectedSignature = errors.New("shielded transfer must not carry transparent signatures")
	// ErrTransactionResultTooLarge mirrors java BandwidthProcessor.consume's
	// always-on getResultSerializedSize() > MAX_RESULT_SIZE_IN_TX*contractCount
	// guard (TooBigTransactionResultException).
	ErrTransactionResultTooLarge = errors.New("transaction result size exceeds maximum")
	// ErrDuplicateTransaction mirrors java Manager.validateDup: a transaction
	// whose ID already appeared earlier in the same block or in a prior
	// canonical block is rejected (DupTransactionException).
	ErrDuplicateTransaction = errors.New("duplicate transaction")
	// ErrTooManyShieldedTxs mirrors java Manager.pushBlock's
	// SHIELDED_TRANS_IN_BLOCK_COUNTS (1) cap per block.
	ErrTooManyShieldedTxs = errors.New("shielded transaction count exceeds block limit")
)

// ValidateTxEnvelope verifies the signature(s) on a transaction match the
// account permission named by contract[0].Permission_id under java-tron's
// multi-key, weight-based rules. Mirrors
// `TransactionUtil.validateSignature` + `AccountCapsule.getPermissionById`.
//
// BlockChain.ValidateTransaction checks admission against the current head.
// Block assembly checks again at packing time. Received blocks use the
// parent account permissions for every transaction.
//
// Shielded transfer (ShieldedTransferContract) with no transparent input
// has no ECDSA signature path; the zk-proof check lives in the shielded
// actuator itself. We detect that case via the absence of a transparent
// owner address and short-circuit. Mixed shielded txs (with transparent
// input) carry an owner_address on `transparent_from_address` and fall
// through to the normal permission check.
//
// `multiSigByAddress` selects the dedup key for repeated signers, mirroring
// java-tron `TransactionCapsule.getCurrentWeight`:
//   - true  (VERSION_4_7_1 passed): dedup by recovered address; the same
//     address signing twice with different signatures collides.
//   - false (pre-VERSION_4_7_1):    dedup by raw signature bytes; the same
//     address may contribute multiple times if the signatures differ.
//
// Either way, a duplicate aborts with ErrDuplicateSignature — java throws
// "has signed twice". We always scan ALL signatures (no early return when
// threshold is met) so a duplicate or unauthorized signer trailing a
// satisfied threshold still rejects the tx.
func ValidateTxEnvelope(tx *types.Transaction, statedb *state.StateDB, multiSigByAddress bool, dynProps ...*state.DynamicProperties) error {
	var dp *state.DynamicProperties
	if len(dynProps) != 0 {
		dp = dynProps[0]
	}
	return ValidateTxEnvelopeOnNetwork(tx, statedb, multiSigByAddress, false, dp)
}

var ErrPQSignatureNotAllowed = errors.New("pq_auth_sig not allowed: no post-quantum scheme is activated")

// ValidateTxEnvelopeOnNetwork extends ValidateTxEnvelope with Nile PQ1 awareness:
// once Nile VERSION_4_8_2_PQ1 (wire version 37) has activated, field 6 (pq_auth_sig)
// is a recognized schema field and non-empty pq_auth_sig must be rejected with
// ErrPQSignatureNotAllowed whenever no PQ scheme proposal is active.
func ValidateTxEnvelopeOnNetwork(tx *types.Transaction, statedb *state.StateDB, multiSigByAddress bool, nilePQ1Active bool, dp *state.DynamicProperties) error {
	if err := ValidateContractCount(tx); err != nil {
		return err
	}
	pb := tx.Proto()
	contract := pb.RawData.Contract[0]
	pqSigs := pb.GetPqAuthSig()
	if !dp.AllowPQSignatures() {
		if nilePQ1Active && len(pqSigs) > 0 {
			return ErrPQSignatureNotAllowed
		}
		// Field 6 was unknown to pre-PQ java-tron. Historical mainnet includes
		// transactions carrying an empty length-delimited value at that tag
		// (for example block 10,476,216 tx 11). The PQ-aware protobuf decodes it
		// as one empty PQAuthSig, but legacy consensus ignored it entirely.
		pqSigs = nil
	}

	ownerBytes, isShielded, err := extractContractOwner(tx)
	if err != nil {
		return err
	}
	if isShielded && len(ownerBytes) == 0 {
		// Fully shielded transfer: no ECDSA signer; zk-proof check is the
		// actuator's responsibility. But java TransactionCapsule.validateSignature
		// still REJECTS a shielded-source tx that carries transparent signatures
		// ("there should be no signatures ... when transfer from shielded address");
		// gtron previously skipped envelope validation entirely, accepting it.
		if len(tx.Proto().GetSignature()) > 0 || len(pqSigs) > 0 {
			return ErrShieldedUnexpectedSignature
		}
		return nil
	}
	if len(ownerBytes) == 0 {
		return ErrMissingOwnerAddress
	}
	if len(ownerBytes) != tcommon.AddressLength {
		return ErrInvalidOwnerLength
	}
	ownerAddr := tcommon.BytesToAddress(ownerBytes)

	sigs := tx.Signatures()
	if len(sigs)+len(pqSigs) == 0 {
		return ErrNoSignature
	}

	if dp != nil && int64(len(sigs)+len(pqSigs)) > dp.TotalSignNum() {
		return ErrTooManySignatures
	}
	permID := contract.PermissionId
	perm, accountExists, err := statedb.AccountPermissionOrMissing(ownerAddr, permID)
	if err != nil {
		return err
	}
	if !accountExists {
		// For an absent parent account Java synthesizes owner and active
		// permissions, even before AllowMultiSign enables storing them.
		switch permID {
		case 0:
			return validateDefaultOwnerPermission(tx, ownerAddr, dp, sigs, pqSigs)
		case 2:
			if dp == nil {
				return ErrPermissionNotFound
			}
			perm = types.MakeDefaultActivePermission(ownerAddr, dp.ActiveDefaultOperations())
		default:
			return ErrPermissionNotFound
		}
	} else if perm == nil {
		// Legacy account materialized before the multi-sign fork
		// stored an explicit owner_permission, OR a fresh account
		// created via on-chain side-effect (Transfer-to-new-address)
		// that never ran ApplyDefaultAccountPermissions. java-tron
		// rebuilds the default Owner permission on the fly for these
		// when permission_id == 0. Without this fallback every such
		// historical account becomes unspendable — chain-split shape.
		if permID != 0 {
			return ErrPermissionNotFound
		}
		return validateDefaultOwnerPermission(tx, ownerAddr, dp, sigs, pqSigs)
	}

	if !types.OperationAllowedForID(perm, permID, contract.Type) {
		return ErrPermissionForbidsType
	}

	// Cap sig count at len(perm.Keys): if you'd need more than `keys`
	// distinct signers to clear the threshold, the math can't work out and
	// extra signatures only waste bandwidth + dust the recovered-address
	// set. java-tron has the same guard.
	if len(sigs)+len(pqSigs) > len(perm.Keys) {
		return ErrTooManySignatures
	}

	var addrs []tcommon.Address
	if len(sigs) != 0 {
		strictEcdsa := dp != nil && dp.AllowStrictEcdsaValidation()
		addrs, err = tx.RecoverSignersWithMode(strictEcdsa)
		if err != nil {
			return ErrInvalidTxSignature
		}
	}

	// Mirrors java-tron TransactionCapsule.getCurrentWeight: scan every
	// signature, reject on duplicate, and never short-circuit once threshold
	// is reached — a later unauthorized or duplicate signer still aborts.
	//
	// Pre-VERSION_4_7_1 java dedups by getBase64FromByteString:
	// Rsv.fromSignature over bytes [0:65] followed by ECDSASignature.toBase64,
	// i.e. canonical v||r||s. This normalizes v=0/1 to 27/28 and ignores
	// trailing bytes past v. A naive string(sigs[i]) key would silently accept
	// duplicates that java rejects.
	var totalWeight int64
	// A single ECDSA signature cannot duplicate itself. Avoid both dedup maps
	// and canonical v||r||s ownership for the overwhelmingly common case. The
	// address set is still required when PQ signatures follow so cross-scheme
	// duplicates remain rejected.
	var seenAddr map[tcommon.Address]struct{}
	if (multiSigByAddress && len(addrs) > 1) || len(pqSigs) > 0 {
		seenAddr = make(map[tcommon.Address]struct{}, len(addrs)+len(pqSigs))
	}
	var seenSig map[string]struct{}
	if !multiSigByAddress && len(sigs) > 1 {
		seenSig = make(map[string]struct{}, len(sigs))
	}
	for i, addr := range addrs {
		if multiSigByAddress {
			if seenAddr != nil {
				if _, dup := seenAddr[addr]; dup {
					return ErrDuplicateSignature
				}
			}
		} else if seenSig != nil {
			sigKey, err := types.CanonicalSignatureKey(sigs[i])
			if err != nil {
				return ErrInvalidTxSignature
			}
			if _, dup := seenSig[sigKey]; dup {
				return ErrDuplicateSignature
			}
			seenSig[sigKey] = struct{}{}
		}
		if seenAddr != nil {
			// In pre-4.7.1 mode two distinct signatures from the same ECDSA
			// address remain legal. Assignment (rather than a duplicate check)
			// records that address only for a following PQ cross-scheme check.
			seenAddr[addr] = struct{}{}
		}

		w := types.KeyWeight(perm, addr)
		if w == 0 {
			return ErrUnauthorizedSigner
		}
		if w > 0 && totalWeight > math.MaxInt64-w {
			return ErrSignatureWeightOverflow
		}
		totalWeight += w
	}

	// PQ signatures use the same permission key set and contribute the same
	// weights as ECDSA signatures. Their derived address must be unique across
	// both schemes, so a hybrid transaction cannot count the same permission
	// key twice. java-tron enables each scheme independently by proposal.
	if len(pqSigs) > 0 {
		digest := types.CanonicalJavaTransactionHash(tx)
		for _, auth := range pqSigs {
			if dp == nil || !pqTxSchemeAllowed(auth.GetScheme(), dp) {
				return ErrInvalidTxSignature
			}
			addr, err := pq.Address(auth.GetScheme(), auth.GetPublicKey())
			if err != nil {
				return ErrInvalidTxSignature
			}
			if _, duplicate := seenAddr[addr]; duplicate {
				return ErrDuplicateSignature
			}
			seenAddr[addr] = struct{}{}
			w := types.KeyWeight(perm, addr)
			if w == 0 {
				return ErrUnauthorizedSigner
			}
			if err := pq.Validate(auth, addr, digest[:]); err != nil {
				return ErrInvalidTxSignature
			}
			if w > 0 && totalWeight > math.MaxInt64-w {
				return ErrSignatureWeightOverflow
			}
			totalWeight += w
		}
	}
	if totalWeight < perm.Threshold {
		return ErrInsufficientWeight
	}
	return nil
}

func validateDefaultOwnerPermission(tx *types.Transaction, ownerAddr tcommon.Address, dp *state.DynamicProperties, sigs [][]byte, pqSigs []*corepb.PQAuthSig) error {
	// Default owner permission allows all operations, has threshold 1, and holds
	// a single key (ownerAddr, weight=1). Validating directly avoids allocating
	// a temporary Permission/Key protobuf graph on every legacy/new-account tx.
	if len(sigs)+len(pqSigs) > 1 {
		return ErrTooManySignatures
	}
	if len(sigs) == 1 {
		strictEcdsa := dp != nil && dp.AllowStrictEcdsaValidation()
		addrs, err := tx.RecoverSignersWithMode(strictEcdsa)
		if err != nil {
			return ErrInvalidTxSignature
		}
		if len(addrs) != 1 || addrs[0] != ownerAddr {
			return ErrUnauthorizedSigner
		}
		return nil
	}
	auth := pqSigs[0]
	if dp == nil || !pqTxSchemeAllowed(auth.GetScheme(), dp) {
		return ErrInvalidTxSignature
	}
	addr, err := pq.Address(auth.GetScheme(), auth.GetPublicKey())
	if err != nil {
		return ErrInvalidTxSignature
	}
	if addr != ownerAddr {
		return ErrUnauthorizedSigner
	}
	digest := types.CanonicalJavaTransactionHash(tx)
	if err := pq.Validate(auth, addr, digest[:]); err != nil {
		return ErrInvalidTxSignature
	}
	return nil
}

func pqTxSchemeAllowed(scheme corepb.PQScheme, dp *state.DynamicProperties) bool {
	switch scheme {
	case corepb.PQScheme_FN_DSA_512:
		return dp.AllowFnDsa512()
	case corepb.PQScheme_ML_DSA_44:
		return dp.AllowMlDsa44()
	default:
		return false
	}
}

func ValidateTxRetCount(tx *types.Transaction) error {
	if err := ValidateContractCount(tx); err != nil {
		return err
	}
	if len(tx.Proto().Ret) > len(tx.Proto().RawData.Contract) {
		return ErrTransactionRetCount
	}
	return nil
}

func ValidateTxVMContractRet(tx *types.Transaction, actual corepb.Transaction_ResultContractResult) error {
	if err := ValidateContractCount(tx); err != nil {
		return err
	}
	switch tx.ContractType() {
	case corepb.Transaction_Contract_CreateSmartContract, corepb.Transaction_Contract_TriggerSmartContract:
	default:
		return nil
	}

	ret := tx.Proto().Ret
	if len(ret) == 0 {
		return fmt.Errorf("%w: tx %s", ErrTransactionRetMissing, tx.Hash())
	}
	expected := ret[0].GetContractRet()
	if expected != actual {
		return fmt.Errorf("%w: tx %s expected %s actual %s", ErrTransactionRetMismatch, tx.Hash(), expected, actual)
	}
	return nil
}

const (
	// MinECDSASignatureLength and MaxECDSASignatureLength match java-tron
	// SignUtils.isValidLength (PER_SIGN_LENGTH = 65, MAX_PER_SIGN_LENGTH = 68).
	MinECDSASignatureLength = 65
	MaxECDSASignatureLength = 68
)

// ValidateTxSignatureLength mirrors java-tron SignUtils.isValidLength:
// ECDSA signatures accepted on network/API ingress must be 65..68 bytes.
func ValidateTxSignatureLength(sig []byte) bool {
	return len(sig) >= MinECDSASignatureLength && len(sig) <= MaxECDSASignatureLength
}

// ValidateTxAuths rejects deprecated raw_data.auths entries (Zellic 3.7 / #7064).
func ValidateTxAuths(tx *types.Transaction) error {
	if tx == nil || tx.Proto() == nil || tx.Proto().RawData == nil {
		return nil
	}
	if len(tx.Proto().RawData.Auths) > 0 {
		return ErrTransactionHasAuths
	}
	return nil
}

// ValidateTxProtoFilter binds the Any payload to its declared contract type
// on admission. Only the optional wire filter rejects unknown fields.
func ValidateTxProtoFilter(tx *types.Transaction, dp *state.DynamicProperties) error {
	if err := ValidateContractCount(tx); err != nil {
		return err
	}
	if _, err := tx.DecodedContract(); err != nil {
		return fmt.Errorf("decode contract: %w", err)
	}
	if dp != nil && dp.AllowProtoFilterNum() == 1 && tx.HasUnknownWireFields() {
		return ErrUnknownWireFields
	}
	return nil
}

// ValidateTxAccountCreateType rejects AccountCreateContract transactions whose
// requested account type is not Normal on admission (java-tron #7087).
func ValidateTxAccountCreateType(tx *types.Transaction) error {
	if tx == nil || tx.ContractType() != corepb.Transaction_Contract_AccountCreateContract {
		return nil
	}
	msg, err := tx.DecodedContract()
	if err != nil {
		return fmt.Errorf("decode account create: %w", err)
	}
	ac, ok := msg.(*contractpb.AccountCreateContract)
	if !ok {
		return fmt.Errorf("expected AccountCreateContract, got %T", msg)
	}
	if ac.Type != corepb.AccountType_Normal {
		return ErrAccountCreateNonNormalType
	}
	return nil
}

func ValidateContractCount(tx *types.Transaction) error {
	if tx == nil {
		return ErrNoContract
	}
	pb := tx.Proto()
	if pb == nil || pb.RawData == nil {
		return ErrNoContract
	}
	switch len(pb.RawData.Contract) {
	case 0:
		return ErrNoContract
	case 1:
		if pb.RawData.Contract[0] == nil {
			return ErrNoContract
		}
		return nil
	default:
		return ErrContractSizeNotEqualToOne
	}
}

func ValidateTxCommon(tx *types.Transaction, headBlockTime int64) error {
	return validateTxCommon(tx, headBlockTime, true)
}

func validateTxCommon(tx *types.Transaction, headBlockTime int64, validateResultSize bool) error {
	_, err := validateTxCommonWithSizes(tx, headBlockTime, validateResultSize)
	return err
}

func validateTxCommonWithSizes(tx *types.Transaction, headBlockTime int64, validateResultSize bool) (transactionWireSizes, error) {
	if err := ValidateContractCount(tx); err != nil {
		return transactionWireSizes{}, err
	}
	sizes := measureTransactionWireSizes(tx)
	if validateResultSize {
		generalBytesSize := int64(sizes.withoutRet) + maxResultSizeInTx + maxResultSizeInTx
		if generalBytesSize > transactionMaxByteSize {
			return transactionWireSizes{}, ErrTransactionTooLarge
		}
	}
	if int64(sizes.full) > transactionMaxByteSize {
		return transactionWireSizes{}, ErrTransactionTooLarge
	}

	expiration := tx.Expiration()
	if expiration <= headBlockTime || expiration > headBlockTime+maximumTimeUntilExpiration {
		return transactionWireSizes{}, ErrTransactionExpiration
	}
	return sizes, nil
}

// extractContractOwner reads the typed owner accessor from the transaction's
// memoized concrete contract. Almost every TRON contract carries
// `bytes owner_address`; ShieldedTransferContract uses
// `bytes transparent_from_address` and may legitimately leave it empty.
//
// Returns:
//   - owner: the address bytes (may be empty for fully shielded txs)
//   - isShielded: true iff the contract type is ShieldedTransfer
//   - err: malformed parameter or unmarshal failure
func extractContractOwner(tx *types.Transaction) ([]byte, bool, error) {
	contract := tx.Contract()
	if contract == nil {
		return nil, false, ErrNoContract
	}
	owner, isShielded, err := tx.ContractOwnerAddress()
	if err != nil {
		return nil, false, fmt.Errorf("unmarshal contract parameter: %w", err)
	}
	return owner, isShielded, nil
}

// ValidateTxCloseExchange enforces Proposal 101 (TIP-937 CLOSE_EXCHANGE) at
// TxPool admission, broadcast, and transaction creation boundaries so closed
// Bancor transactions are rejected before entering the pool or being relayed
// to peers (matching java-tron Wallet.createTransactionCapsule + Manager.pushTransaction).
func ValidateTxCloseExchange(contractType corepb.Transaction_Contract_ContractType, dp *state.DynamicProperties) error {
	if dp == nil {
		return nil
	}
	closeLevel := dp.CloseExchange()
	if closeLevel < 1 {
		return nil
	}
	switch contractType {
	case corepb.Transaction_Contract_ExchangeCreateContract,
		corepb.Transaction_Contract_ExchangeInjectContract,
		corepb.Transaction_Contract_ExchangeTransactionContract:
		return fmt.Errorf("%s is rejected by exchange close level %d", contractType.String(), closeLevel)
	case corepb.Transaction_Contract_ExchangeWithdrawContract:
		if closeLevel >= 2 {
			return fmt.Errorf("%s is rejected by exchange close level %d", contractType.String(), closeLevel)
		}
	}
	return nil
}
