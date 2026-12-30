package core

import (
	"crypto/ecdsa"
	"errors"
	"testing"

	"github.com/cloudflare/circl/sign/mldsa/mldsa44"
	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func mlDsaSigner(t *testing.T, message []byte) ([]byte, []byte, tcommon.Address) {
	t.Helper()
	var seed [mldsa44.SeedSize]byte
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	pk, sk := mldsa44.NewKeyFromSeed(&seed)
	pkBytes, err := pk.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	sig := make([]byte, mldsa44.SignatureSize)
	if err := mldsa44.SignTo(sk, message, nil, false, sig); err != nil {
		t.Fatal(err)
	}
	addr, err := pq.Address(corepb.PQScheme_ML_DSA_44, pkBytes)
	if err != nil {
		t.Fatal(err)
	}
	return pkBytes, sig, addr
}

// newValidatorState builds an in-memory StateDB suitable for unit-testing
// ValidateTxEnvelope. A live DynamicProperties is wired so the default
// `active_default_operations` bitmap (matching java-tron mainnet) flows
// through to MakeDefaultActivePermission.
func newValidatorState(t testing.TB) (*state.StateDB, *state.DynamicProperties) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	statedb, err := state.New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	return statedb, state.NewDynamicProperties()
}

// buildTransferTx assembles a TransferContract tx with the given owner +
// permission_id and signs it once with each provided key. ref_block fields
// are deliberately zero-valued: chain-level tests that go through
// bc.ValidateTransaction (which checks TAPOS) should rebuild via
// buildTransferTxWithRef pointing at a real recent-block ring slot. The
// unit-level ValidateTxEnvelope tests bypass TAPOS and don't care.
func buildTransferTx(t testing.TB, owner, recipient tcommon.Address, amount, permissionID int32, signers ...*ecdsa.PrivateKey) *types.Transaction {
	t.Helper()
	return buildTransferTxWithRef(t, owner, recipient, amount, permissionID, nil, nil, signers...)
}

// buildTransferTxWithRef extends buildTransferTx with caller-supplied
// ref_block_bytes (2B) / ref_block_hash (8B). Pass nil for both to skip
// (default zero-value protobuf encoding).
func buildTransferTxWithRef(t testing.TB, owner, recipient tcommon.Address, amount, permissionID int32, refBytes, refHash []byte, signers ...*ecdsa.PrivateKey) *types.Transaction {
	t.Helper()
	tc := &contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    recipient.Bytes(),
		Amount:       int64(amount),
	}
	param, err := anypb.New(tc)
	if err != nil {
		t.Fatal(err)
	}
	pbTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration:    60_000,
			RefBlockBytes: refBytes,
			RefBlockHash:  refHash,
			Contract: []*corepb.Transaction_Contract{{
				Type:         corepb.Transaction_Contract_TransferContract,
				Parameter:    param,
				PermissionId: permissionID,
			}},
		},
	}
	tx := types.NewTransactionFromPB(pbTx)
	hash := tx.Hash()
	for _, k := range signers {
		sig, err := crypto.Sign(hash[:], k)
		if err != nil {
			t.Fatal(err)
		}
		tx.Proto().Signature = append(tx.Proto().Signature, sig)
	}
	return tx
}

func keyAndAddr(t testing.TB) (*ecdsa.PrivateKey, tcommon.Address) {
	t.Helper()
	k, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return k, crypto.PubkeyToAddress(&k.PublicKey)
}

// TestValidateTxEnvelope_DefaultPermission_NewAccount: an account that
// doesn't yet exist still validates with the default Owner permission
// (single key = owner_address). This is the "first transaction creates the
// account" path — pool admission can't refuse on `account not found` since
// the very first tx is exactly that case.
func TestValidateTxEnvelope_DefaultPermission_NewAccount(t *testing.T) {
	statedb, _ := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	if err := ValidateTxEnvelope(tx, statedb, true); err != nil {
		t.Fatalf("expected accept, got %v", err)
	}
}

func TestValidateTxEnvelope_MlDsa44Permission(t *testing.T) {
	statedb, dp := newValidatorState(t)
	dp.SetAllowMlDsa44(true)
	_, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	tx := buildTransferTx(t, owner, recipient, 100, 2)
	hash := tx.Hash()
	pk, sig, signer := mlDsaSigner(t, hash[:])

	ops := make([]byte, 32)
	transferOp := int(corepb.Transaction_Contract_TransferContract)
	ops[transferOp/8] |= 1 << uint(transferOp%8)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.SetPermissions(owner, types.MakeDefaultOwnerPermission(owner), nil, []*corepb.Permission{{
		Type: corepb.Permission_Active, Id: 2, Threshold: 1, Operations: ops,
		Keys: []*corepb.Key{{Address: signer.Bytes(), Weight: 1}},
	}})
	tx.Proto().PqAuthSig = []*corepb.PQAuthSig{{
		Scheme: corepb.PQScheme_ML_DSA_44, PublicKey: pk, Signature: sig,
	}}
	if err := ValidateTxEnvelope(tx, statedb, true, dp); err != nil {
		t.Fatalf("valid ML-DSA transaction rejected: %v", err)
	}

	dp.SetAllowMlDsa44(false)
	dp.SetAllowFnDsa512(true)
	if err := ValidateTxEnvelope(tx, statedb, true, dp); !errors.Is(err, ErrInvalidTxSignature) {
		t.Fatalf("disabled ML-DSA scheme: got %v", err)
	}
}

// Historical mainnet transactions can contain an empty length-delimited value
// at outer Transaction field 6. Old java-tron treated that tag as unknown; the
// PQ-aware protobuf decodes the exact bytes (0x32, 0x00) as one empty
// PQAuthSig. Before either PQ proposal activates it must not count as a second
// signature or change otherwise-valid legacy ECDSA authorization.
func TestValidateTxEnvelope_IgnoresPrePQEmptyFieldSix(t *testing.T) {
	statedb, dp := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	tx.Proto().PqAuthSig = []*corepb.PQAuthSig{{}}
	tx.Proto().ProtoReflect().SetUnknown([]byte{0x3a, 0x00})

	if err := ValidateTxEnvelope(tx, statedb, true, dp); err != nil {
		t.Fatalf("pre-PQ legacy transaction rejected: %v", err)
	}

	// Once PQ semantics are active, the same decoded field is no longer
	// inert; the hybrid envelope is invalid and must still be rejected.
	dp.SetAllowFnDsa512(true)
	if err := ValidateTxEnvelope(tx, statedb, true, dp); !errors.Is(err, ErrTooManySignatures) {
		t.Fatalf("active PQ field: got %v, want %v", err, ErrTooManySignatures)
	}

	// EXEC-HIGH-10: On Nile after VERSION_4_8_2_PQ1 activates, even when both
	// PQ scheme proposals are disabled (0), a non-empty pq_auth_sig must be
	// rejected with ErrPQSignatureNotAllowed rather than silently ignored.
	dp.SetAllowFnDsa512(false)
	dp.SetAllowMlDsa44(false)
	if err := ValidateTxEnvelopeOnNetwork(tx, statedb, true, true, dp); !errors.Is(err, ErrPQSignatureNotAllowed) {
		t.Fatalf("Nile PQ1 disabled schemes with pq_auth_sig: got %v, want %v", err, ErrPQSignatureNotAllowed)
	}
}

// TestValidateTxEnvelope_ShieldedRejectsTransparentSignature pins java
// TransactionCapsule.validateSignature: a transfer FROM a shielded address
// (no transparent owner) is accepted with NO transparent signatures but
// REJECTED if it carries any. gtron previously skipped envelope validation
// for fully-shielded txs entirely, accepting bogus transparent signatures.
func TestValidateTxEnvelope_ShieldedRejectsTransparentSignature(t *testing.T) {
	statedb, _ := newValidatorState(t)
	build := func(withSig bool) *types.Transaction {
		sc := &contractpb.ShieldedTransferContract{} // fully shielded: empty transparent_from_address
		param, err := anypb.New(sc)
		if err != nil {
			t.Fatal(err)
		}
		pbTx := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Expiration: 60_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_ShieldedTransferContract,
					Parameter: param,
				}},
			},
		}
		tx := types.NewTransactionFromPB(pbTx)
		if withSig {
			k, _ := keyAndAddr(t)
			hash := tx.Hash()
			sig, err := crypto.Sign(hash[:], k)
			if err != nil {
				t.Fatal(err)
			}
			tx.Proto().Signature = append(tx.Proto().Signature, sig)
		}
		return tx
	}

	if err := ValidateTxEnvelope(build(false), statedb, true); err != nil {
		t.Fatalf("fully-shielded without transparent sig: expected accept, got %v", err)
	}
	if err := ValidateTxEnvelope(build(true), statedb, true); !errors.Is(err, ErrShieldedUnexpectedSignature) {
		t.Fatalf("fully-shielded WITH transparent sig: expected ErrShieldedUnexpectedSignature, got %v", err)
	}
}

func TestValidateTxEnvelope_RejectsContractCountNotEqualToOne(t *testing.T) {
	statedb, _ := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	tx.Proto().RawData.Contract = append(tx.Proto().RawData.Contract, tx.Proto().RawData.Contract[0])

	err := ValidateTxEnvelope(tx, statedb, true)
	if !errors.Is(err, ErrContractSizeNotEqualToOne) {
		t.Fatalf("expected ErrContractSizeNotEqualToOne, got %v", err)
	}

	dp := state.NewDynamicProperties()
	_, err = ApplyTransaction(statedb, dp, tx, 0, 0, 0, nil, nil, false, false)
	if !errors.Is(err, ErrContractSizeNotEqualToOne) {
		t.Fatalf("ApplyTransaction expected ErrContractSizeNotEqualToOne, got %v", err)
	}
}

func TestValidateTxCommon_ExpirationAndSize(t *testing.T) {
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	tx.Proto().RawData.Expiration = 1001
	if err := ValidateTxCommon(tx, 1000); err != nil {
		t.Fatalf("valid expiration rejected: %v", err)
	}

	tx.Proto().RawData.Expiration = 1000
	if err := ValidateTxCommon(tx, 1000); !errors.Is(err, ErrTransactionExpiration) {
		t.Fatalf("expected expired tx rejection, got %v", err)
	}

	tx.Proto().RawData.Expiration = 1000 + maximumTimeUntilExpiration + 1
	if err := ValidateTxCommon(tx, 1000); !errors.Is(err, ErrTransactionExpiration) {
		t.Fatalf("expected too-far expiration rejection, got %v", err)
	}

	tx.Proto().RawData.Expiration = 1001
	tx.Proto().RawData.Data = make([]byte, int(transactionMaxByteSize))
	if err := ValidateTxCommon(tx, 1000); !errors.Is(err, ErrTransactionTooLarge) {
		t.Fatalf("expected oversized tx rejection, got %v", err)
	}
}

func TestValidateTxCommon_InBlockPreConsensusSkipsResultSizeGate(t *testing.T) {
	_, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	tx := buildTransferTx(t, owner, recipient, 100, 0)
	tx.Proto().RawData.Expiration = 1001
	padTxDataToLargestValidSize(t, tx)

	withoutRet := proto.Clone(tx.Proto()).(*corepb.Transaction)
	withoutRet.Ret = nil
	withResultSize := int64(proto.Size(withoutRet)) + maxResultSizeInTx + maxResultSizeInTx
	if got := int64(tx.Size()); got > transactionMaxByteSize {
		t.Fatalf("test transaction wire size = %d, want <= %d", got, transactionMaxByteSize)
	}
	if withResultSize <= transactionMaxByteSize {
		t.Fatalf("test transaction synthetic result size = %d, want > %d", withResultSize, transactionMaxByteSize)
	}

	if err := validateTxCommon(tx, 1000, false); err != nil {
		t.Fatalf("pre-consensus in-block validation rejected tx: %v", err)
	}
	if err := validateTxCommon(tx, 1000, true); !errors.Is(err, ErrTransactionTooLarge) {
		t.Fatalf("expected result-size validation to reject tx, got %v", err)
	}
}

func padTxDataToLargestValidSize(t *testing.T, tx *types.Transaction) {
	t.Helper()
	low, high := 0, int(transactionMaxByteSize)
	best := 0
	for low <= high {
		mid := low + (high-low)/2
		tx.Proto().RawData.Data = make([]byte, mid)
		if int64(tx.Size()) <= transactionMaxByteSize {
			best = mid
			low = mid + 1
			continue
		}
		high = mid - 1
	}
	tx.Proto().RawData.Data = make([]byte, best)
}

// TestValidateTxEnvelope_DefaultPermission_WrongKey: same shape, but signed
// by an unrelated key. Recovered address isn't in the default permission's
// key set ⇒ unauthorized.
func TestValidateTxEnvelope_DefaultPermission_WrongKey(t *testing.T) {
	statedb, _ := newValidatorState(t)
	_, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	wrongKey, _ := keyAndAddr(t)

	tx := buildTransferTx(t, owner, recipient, 100, 0, wrongKey)
	err := ValidateTxEnvelope(tx, statedb, true)
	if !errors.Is(err, ErrUnauthorizedSigner) {
		t.Fatalf("expected ErrUnauthorizedSigner, got %v", err)
	}
}

// TestValidateTxEnvelope_NoSignature.
func TestValidateTxEnvelope_NoSignature(t *testing.T) {
	statedb, _ := newValidatorState(t)
	_, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	tx := buildTransferTx(t, owner, recipient, 100, 0)
	if err := ValidateTxEnvelope(tx, statedb, true); !errors.Is(err, ErrNoSignature) {
		t.Fatalf("expected ErrNoSignature, got %v", err)
	}
}

// TestValidateTxEnvelope_ExistingAccount_OwnerPermission: account
// materialized with the default Owner permission; signing with the owner
// key still works (regression of the default-perm path when an account
// exists).
func TestValidateTxEnvelope_ExistingAccount_OwnerPermission(t *testing.T) {
	statedb, dp := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.ApplyDefaultAccountPermissions(owner, dp)

	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	if err := ValidateTxEnvelope(tx, statedb, true); err != nil {
		t.Fatalf("expected accept, got %v", err)
	}
	// Envelope validation needs only one permission row. It must not populate
	// the account proto's split permission and asset fields as a side effect.
	account := statedb.AccountReference(owner)
	if account == nil {
		t.Fatal("owner account missing after validation")
	}
	if pb := account.Proto(); pb.OwnerPermission != nil || pb.WitnessPermission != nil || len(pb.ActivePermission) != 0 || len(pb.AssetV2) != 0 {
		t.Fatalf("envelope validation materialized split account fields: %+v", pb)
	}
}

func TestValidateTxEnvelope_DoesNotMaterializeAccountAux(t *testing.T) {
	statedb, dp := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.ApplyDefaultAccountPermissions(owner, dp)
	statedb.SetTRC10Balance(owner, 1_000_001, 99)

	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	if err := ValidateTxEnvelope(tx, statedb, true); err != nil {
		t.Fatalf("expected accept, got %v", err)
	}
	account := statedb.AccountReference(owner)
	if account == nil {
		t.Fatal("owner account missing after validation")
	}
	if pb := account.Proto(); pb.OwnerPermission != nil || len(pb.AssetV2) != 0 {
		t.Fatalf("envelope validation materialized split fields: owner=%+v assetV2=%+v", pb.OwnerPermission, pb.AssetV2)
	}
	if got := statedb.GetTRC10Balance(owner, 1_000_001); got != 99 {
		t.Fatalf("point-read balance = %d, want 99", got)
	}
}

// TestValidateTxEnvelope_ActivePermission_AllowedOp: a custom Active
// permission with a single delegate key authorizes the contract type via
// its operations bitmask.
func TestValidateTxEnvelope_ActivePermission_AllowedOp(t *testing.T) {
	statedb, dp := newValidatorState(t)
	_, owner := keyAndAddr(t)
	delegateKey, delegate := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	// Bitmask with TransferContract bit set (type id = 1).
	ops := make([]byte, 32)
	const transferOp = int(corepb.Transaction_Contract_TransferContract)
	ops[transferOp/8] |= 1 << uint(transferOp%8)
	active := &corepb.Permission{
		Type:       corepb.Permission_Active,
		Id:         2,
		Threshold:  1,
		Operations: ops,
		Keys:       []*corepb.Key{{Address: delegate.Bytes(), Weight: 1}},
	}
	statedb.SetPermissions(owner,
		types.MakeDefaultOwnerPermission(owner),
		nil,
		[]*corepb.Permission{active},
	)
	_ = dp

	tx := buildTransferTx(t, owner, recipient, 100, 2, delegateKey)
	if err := ValidateTxEnvelope(tx, statedb, true); err != nil {
		t.Fatalf("expected accept (delegate active perm), got %v", err)
	}
}

// TestValidateTxEnvelope_ActivePermission_ForbiddenOp: same shape but the
// bitmask has the TransferContract bit *cleared*; java-tron rejects with
// "permission denied". Our analog: ErrPermissionForbidsType.
func TestValidateTxEnvelope_ActivePermission_ForbiddenOp(t *testing.T) {
	statedb, _ := newValidatorState(t)
	_, owner := keyAndAddr(t)
	delegateKey, delegate := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	ops := make([]byte, 32) // all zeros — no op allowed
	active := &corepb.Permission{
		Type:       corepb.Permission_Active,
		Id:         2,
		Threshold:  1,
		Operations: ops,
		Keys:       []*corepb.Key{{Address: delegate.Bytes(), Weight: 1}},
	}
	statedb.SetPermissions(owner,
		types.MakeDefaultOwnerPermission(owner),
		nil,
		[]*corepb.Permission{active},
	)

	tx := buildTransferTx(t, owner, recipient, 100, 2, delegateKey)
	if err := ValidateTxEnvelope(tx, statedb, true); !errors.Is(err, ErrPermissionForbidsType) {
		t.Fatalf("expected ErrPermissionForbidsType, got %v", err)
	}
}

// TestValidateTxEnvelope_MultiSig_Pass: 2-of-3 weighted permission with two
// signers reaches threshold; pass.
func TestValidateTxEnvelope_MultiSig_Pass(t *testing.T) {
	statedb, _ := newValidatorState(t)
	_, owner := keyAndAddr(t)
	k1, a1 := keyAndAddr(t)
	k2, a2 := keyAndAddr(t)
	_, a3 := keyAndAddr(t) // third key, unused
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	ops := make([]byte, 32)
	const transferOp = int(corepb.Transaction_Contract_TransferContract)
	ops[transferOp/8] |= 1 << uint(transferOp%8)
	active := &corepb.Permission{
		Type:       corepb.Permission_Active,
		Id:         2,
		Threshold:  2,
		Operations: ops,
		Keys: []*corepb.Key{
			{Address: a1.Bytes(), Weight: 1},
			{Address: a2.Bytes(), Weight: 1},
			{Address: a3.Bytes(), Weight: 1},
		},
	}
	statedb.SetPermissions(owner,
		types.MakeDefaultOwnerPermission(owner),
		nil,
		[]*corepb.Permission{active},
	)

	tx := buildTransferTx(t, owner, recipient, 100, 2, k1, k2)
	if err := ValidateTxEnvelope(tx, statedb, true); err != nil {
		t.Fatalf("expected accept (2 sigs ≥ threshold 2), got %v", err)
	}
}

// TestValidateTxEnvelope_MultiSig_InsufficientWeight: 2-of-3 threshold but
// only one valid signer ⇒ reject.
func TestValidateTxEnvelope_MultiSig_InsufficientWeight(t *testing.T) {
	statedb, _ := newValidatorState(t)
	_, owner := keyAndAddr(t)
	k1, a1 := keyAndAddr(t)
	_, a2 := keyAndAddr(t)
	_, a3 := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	ops := make([]byte, 32)
	const transferOp = int(corepb.Transaction_Contract_TransferContract)
	ops[transferOp/8] |= 1 << uint(transferOp%8)
	active := &corepb.Permission{
		Type:       corepb.Permission_Active,
		Id:         2,
		Threshold:  2,
		Operations: ops,
		Keys: []*corepb.Key{
			{Address: a1.Bytes(), Weight: 1},
			{Address: a2.Bytes(), Weight: 1},
			{Address: a3.Bytes(), Weight: 1},
		},
	}
	statedb.SetPermissions(owner,
		types.MakeDefaultOwnerPermission(owner),
		nil,
		[]*corepb.Permission{active},
	)

	tx := buildTransferTx(t, owner, recipient, 100, 2, k1)
	if err := ValidateTxEnvelope(tx, statedb, true); !errors.Is(err, ErrInsufficientWeight) {
		t.Fatalf("expected ErrInsufficientWeight, got %v", err)
	}
}

// TestValidateTxEnvelope_DuplicateSigners_NoDoubleCount: same key signing
// twice counts as one weight; threshold 2 with a single duplicated signer
// must fail. java-tron post-VERSION_4_7_1 throws "has signed twice" the
// moment it sees the second signature from a1 (the dedup key is address);
// we surface that as ErrDuplicateSignature.
func TestValidateTxEnvelope_DuplicateSigners_PostV4_7_1_Rejected(t *testing.T) {
	statedb, _ := newValidatorState(t)
	_, owner := keyAndAddr(t)
	k1, a1 := keyAndAddr(t)
	_, a2 := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	ops := make([]byte, 32)
	const transferOp = int(corepb.Transaction_Contract_TransferContract)
	ops[transferOp/8] |= 1 << uint(transferOp%8)
	active := &corepb.Permission{
		Type:       corepb.Permission_Active,
		Id:         2,
		Threshold:  2,
		Operations: ops,
		Keys: []*corepb.Key{
			{Address: a1.Bytes(), Weight: 1},
			{Address: a2.Bytes(), Weight: 1},
		},
	}
	statedb.SetPermissions(owner,
		types.MakeDefaultOwnerPermission(owner),
		nil,
		[]*corepb.Permission{active},
	)

	// Sign with k1 twice. multiSigByAddress=true → second a1 is a duplicate.
	tx := buildTransferTx(t, owner, recipient, 100, 2, k1, k1)
	if err := ValidateTxEnvelope(tx, statedb, true); !errors.Is(err, ErrDuplicateSignature) {
		t.Fatalf("expected ErrDuplicateSignature (post-4_7_1 has signed twice), got %v", err)
	}
}

// Pre-VERSION_4_7_1 dedup-by-signature behaviour is not directly testable
// from go's deterministic ECDSA: signing identical (key, hash) twice with
// crypto.Sign yields byte-identical output, which dedup-by-sig correctly
// treats as a duplicate. The pre-fork java case where the same address
// signs twice with *distinct* signatures (non-deterministic k) would
// require a fixture-loaded historical multi-sig tx — tracked separately
// from this conformance pass.

// TestValidateTxEnvelope_DedupAcrossTrailingBytes: pre-VERSION_4_7_1 java
// dedups by base64(canonical r||s||v); the same r||s||v with two different
// trailing-byte tails (the Nile 66-byte historical shape) must collide.
// Regression guard for the dedup key change in ValidateTxEnvelope.
func TestValidateTxEnvelope_DedupAcrossTrailingBytes(t *testing.T) {
	statedb, _ := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	// 2-key Owner permission, threshold 2, so a single signer is below
	// threshold and only a duplicate signature could trip a (broken) dedup.
	_, peer := keyAndAddr(t)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.SetPermissions(owner,
		&corepb.Permission{
			Type:      corepb.Permission_Owner,
			Id:        0,
			Threshold: 2,
			Keys: []*corepb.Key{
				{Address: owner.Bytes(), Weight: 1},
				{Address: peer.Bytes(), Weight: 1},
			},
		},
		nil,
		nil,
	)

	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	canon := tx.Proto().Signature[0]
	if len(canon) != 65 {
		t.Fatalf("base sig should be 65 bytes, got %d", len(canon))
	}
	// Two sigs with identical r||s||v but distinct trailing bytes — what
	// the Nile historical tx shape looks like. A correct dedup key strips
	// the tail; a naive string(sig) key would treat these as distinct and
	// silently sum their weights to clear the threshold.
	sigA := append([]byte{}, canon...)
	sigA = append(sigA, 0x01)
	sigB := append([]byte{}, canon...)
	sigB = append(sigB, 0x02)
	tx.Proto().Signature = [][]byte{sigA, sigB}

	if err := ValidateTxEnvelope(tx, statedb, false); !errors.Is(err, ErrDuplicateSignature) {
		t.Fatalf("expected ErrDuplicateSignature for r||s||v collision across trailing bytes, got %v", err)
	}
}

// TestValidateTxEnvelope_PermissionNotFound: contract names permission_id=2
// but the account has only the default Owner+Active[0] (id=2 IS active[0]).
// Make permission_id=5 to actually miss.
func TestValidateTxEnvelope_PermissionNotFound(t *testing.T) {
	statedb, dp := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.ApplyDefaultAccountPermissions(owner, dp)

	tx := buildTransferTx(t, owner, recipient, 100, 5, ownerKey)
	if err := ValidateTxEnvelope(tx, statedb, true); !errors.Is(err, ErrPermissionNotFound) {
		t.Fatalf("expected ErrPermissionNotFound, got %v", err)
	}
}

func signedPermissionRotation(t *testing.T, owner, next tcommon.Address, k *ecdsa.PrivateKey, ref, hash []byte) *types.Transaction {
	t.Helper()
	ops := make([]byte, 32)
	ops[0] = 1 << corepb.Transaction_Contract_TransferContract
	param, err := anypb.New(&contractpb.AccountPermissionUpdateContract{
		OwnerAddress: owner.Bytes(), Owner: types.MakeDefaultOwnerPermission(next),
		Actives: []*corepb.Permission{types.MakeDefaultActivePermission(next, ops)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return signTestTx(t, types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Expiration: 60000, RefBlockBytes: ref, RefBlockHash: hash,
		Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_AccountPermissionUpdateContract, Parameter: param}},
	}}), k)
}

func TestValidateTxEnvelope_ReceivedBlockParentPermissions(t *testing.T) {
	oldKey, owner := keyAndAddr(t)
	newKey, next := keyAndAddr(t)
	_, recipient := keyAndAddr(t)
	ref := []byte{0, 0}
	hash := tcommon.Hash{8: 1}
	rotation := signedPermissionRotation(t, owner, next, oldKey, ref, hash[8:16])
	transfer := func(k *ecdsa.PrivateKey) *types.Transaction {
		return buildTransferTxWithRef(t, owner, recipient, 100, 0, ref, hash[8:16], k)
	}
	// The second signature must be rejected even before checking tx 0's
	// missing TAPOS reference or its unfunded permission-update fee.
	t.Run("signature_before_tx_zero", func(t *testing.T) {
		s, db := newTestStateWithDB(t)
		dp := state.NewDynamicProperties()
		dp.Set("allow_multi_sign", 1)
		s.CreateAccount(owner, corepb.AccountType_Normal)
		s.ApplyDefaultAccountPermissions(owner, dp)
		if _, err := ProcessBlock(s, dp, receivedBlock(rotation, transfer(newKey)), db, nil, 0, true); !errors.Is(err, ErrUnauthorizedSigner) {
			t.Fatalf("first error: %v", err)
		}
	})
	for _, tc := range []struct {
		name    string
		signer  *ecdsa.PrivateKey
		wantErr error
	}{
		{"old_key", oldKey, nil}, {"new_key", newKey, ErrUnauthorizedSigner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, db := newTestStateWithDB(t)
			dp := state.NewDynamicProperties()
			dp.Set("allow_multi_sign", 1)
			s.CreateAccount(owner, corepb.AccountType_Normal)
			s.AddBalance(owner, 10_000_000_000)
			s.ApplyDefaultAccountPermissions(owner, dp)
			if err := rawdb.WriteTaposRef(db, 0, hash); err != nil {
				t.Fatal(err)
			}
			b := receivedBlock(rotation, transfer(tc.signer))
			_, err := ProcessBlock(s, dp, b, db, nil, 0, true)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("received block: %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				if s.GetBalance(owner) != 10_000_000_000 || s.AccountExists(recipient) {
					t.Fatal("rejected block mutated state")
				}
				return
			}
			if s.GetBalance(recipient) != 100 {
				t.Fatal("transfer not executed")
			}
			if err := ValidateTxEnvelope(transfer(newKey), s, true, dp); err != nil {
				t.Fatalf("new key not active for next block: %v", err)
			}
			if err := ValidateTxEnvelope(transfer(oldKey), s, true, dp); !errors.Is(err, ErrUnauthorizedSigner) {
				t.Fatalf("old key after rotation: %v", err)
			}
		})
	}
}

func receivedBlock(txs ...*types.Transaction) *types.Block {
	b := &corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 3000, WitnessAddress: testCoreAddr(99).Bytes()}}}
	for _, tx := range txs {
		b.Transactions = append(b.Transactions, tx.Proto())
	}
	return types.NewBlockFromPB(b)
}

func TestValidateTxEnvelope_AbsentParentActivePermission(t *testing.T) {
	s, db := newTestStateWithDB(t)
	dp := state.NewDynamicProperties()
	dp.Set("allow_multi_sign", 0)
	key, from := keyAndAddr(t)
	newKey, created := keyAndAddr(t)
	_, to := keyAndAddr(t)
	s.CreateAccount(from, corepb.AccountType_Normal)
	s.AddBalance(from, 100_000_000)
	ref, hash := []byte{0, 0}, tcommon.Hash{8: 42}
	if err := rawdb.WriteTaposRef(db, 0, hash); err != nil {
		t.Fatal(err)
	}
	create := buildTransferTxWithRef(t, from, created, 10_000_000, 0, ref, hash[8:16], key)
	spend := buildTransferTxWithRef(t, created, to, 100, 2, ref, hash[8:16], newKey)
	if _, err := ProcessBlock(s, dp, receivedBlock(create, spend), db, nil, 0, true); err != nil {
		t.Fatal(err)
	}
	if s.GetBalance(to) != 100 {
		t.Fatal("active permission spend failed")
	}
	if err := ValidateTxEnvelope(spend, s, true, dp); !errors.Is(err, ErrPermissionNotFound) {
		t.Fatalf("materialized permission: %v", err)
	}
}

// TestValidateTxEnvelope_LegacyAccount_NoOwnerPermission: an account
// materialized before multi-sign existed (or via on-chain side-effect like
// receive-Transfer) has no explicit owner_permission. Java-tron's
// TransactionUtil.validateSignature falls back to the default single-key
// Owner permission for permission_id=0. Without this fallback every such
// historical account becomes unspendable on replay.
func TestValidateTxEnvelope_LegacyAccount_NoOwnerPermission(t *testing.T) {
	statedb, _ := newValidatorState(t)
	ownerKey, owner := keyAndAddr(t)
	_, recipient := keyAndAddr(t)

	// Materialize the account but DO NOT install permissions — emulates a
	// fresh account created by Transfer-to-new-address before multi-sign.
	statedb.CreateAccount(owner, corepb.AccountType_Normal)

	tx := buildTransferTx(t, owner, recipient, 100, 0, ownerKey)
	if err := ValidateTxEnvelope(tx, statedb, true); err != nil {
		t.Fatalf("legacy account fallback: expected accept, got %v", err)
	}
}

// TestValidateTxEnvelope_AccountPermissionUpdate_ActivePermissionAllowed:
// java-tron allows AccountPermissionUpdateContract to be authorized by an
// Active permission when that permission's operations bitmap includes the
// AccountPermissionUpdateContract type.
func TestValidateTxEnvelope_AccountPermissionUpdate_ActivePermissionAllowed(t *testing.T) {
	statedb, _ := newValidatorState(t)
	_, owner := keyAndAddr(t)
	delegateKey, delegate := keyAndAddr(t)

	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	const apuOp = int(corepb.Transaction_Contract_AccountPermissionUpdateContract)
	ops := make([]byte, 32)
	ops[apuOp/8] |= 1 << uint(apuOp%8) // deliberately permissive
	active := &corepb.Permission{
		Type:       corepb.Permission_Active,
		Id:         2,
		Threshold:  1,
		Operations: ops,
		Keys:       []*corepb.Key{{Address: delegate.Bytes(), Weight: 1}},
	}
	statedb.SetPermissions(owner,
		types.MakeDefaultOwnerPermission(owner),
		nil,
		[]*corepb.Permission{active},
	)

	// Build an AccountPermissionUpdateContract tx and sign with delegate.
	apu := &contractpb.AccountPermissionUpdateContract{
		OwnerAddress: owner.Bytes(),
	}
	param, _ := anypb.New(apu)
	pbTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:         corepb.Transaction_Contract_AccountPermissionUpdateContract,
				Parameter:    param,
				PermissionId: 2, // active, NOT owner
			}},
		},
	}
	tx := types.NewTransactionFromPB(pbTx)
	hash := tx.Hash()
	sig, _ := crypto.Sign(hash[:], delegateKey)
	tx.Proto().Signature = [][]byte{sig}

	if err := ValidateTxEnvelope(tx, statedb, true); err != nil {
		t.Fatalf("expected active permission to authorize AccountPermissionUpdateContract, got %v", err)
	}
}

func BenchmarkValidateTxEnvelope(b *testing.B) {
	statedb, dp := newValidatorState(b)
	ownerKey, owner := keyAndAddr(b)
	_, recipient := keyAndAddr(b)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.ApplyDefaultAccountPermissions(owner, dp)

	tx := buildTransferTx(b, owner, recipient, 100, 0, ownerKey)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := ValidateTxEnvelope(tx, statedb, true, dp); err != nil {
			b.Fatal(err)
		}
	}
}

func TestValidateTxOwnerLengthAndPermissionLimits(t *testing.T) {
	s, dp := newValidatorState(t)
	k, owner := keyAndAddr(t)
	k2, second := keyAndAddr(t)
	for _, n := range []int{20, 22} {
		for _, shielded := range []bool{false, true} {
			tx := buildTransferTx(t, owner, second, 1, 0, k)
			c := tx.Contract()
			var payload proto.Message = &contractpb.TransferContract{OwnerAddress: make([]byte, n)}
			if shielded {
				c.Type = corepb.Transaction_Contract_ShieldedTransferContract
				payload = &contractpb.ShieldedTransferContract{TransparentFromAddress: make([]byte, n)}
			}
			c.Parameter, _ = anypb.New(payload)
			tx.ResetCaches()
			if err := ValidateTxEnvelope(tx, s, true, dp); !errors.Is(err, ErrInvalidOwnerLength) {
				t.Fatalf("length %d, shielded %v: %v", n, shielded, err)
			}
		}
	}
	s.CreateAccount(owner, corepb.AccountType_Normal)
	perm := types.MakeDefaultOwnerPermission(owner)
	perm.Keys = append(perm.Keys, &corepb.Key{Address: second.Bytes(), Weight: 1})
	s.SetPermissions(owner, perm, nil, nil)
	dp.Set("total_sign_num", 1)
	tx := buildTransferTx(t, owner, second, 1, 0, k, k2)
	if err := ValidateTxEnvelope(tx, s, true, dp); !errors.Is(err, ErrTooManySignatures) {
		t.Fatalf("total_sign_num: %v", err)
	}
	dp.SetAllowMlDsa44(true)
	tx.Proto().Signature = tx.Proto().Signature[:1]
	tx.Proto().PqAuthSig = []*corepb.PQAuthSig{{Scheme: corepb.PQScheme_ML_DSA_44}}
	tx.ResetCaches()
	if err := ValidateTxEnvelope(tx, s, true, dp); !errors.Is(err, ErrTooManySignatures) {
		t.Fatalf("combined signature count: %v", err)
	}
	active := types.MakeDefaultActivePermission(owner, dp.ActiveDefaultOperations())
	// SetPermissions normalizes the owner slot on write. Simulate a
	// malformed stored permission on the materialized account instead.
	s.GetAccount(owner).SetOwnerPermission(active)
	if err := ValidateTxEnvelope(buildTransferTx(t, owner, second, 1, 0, k), s, true, dp); !errors.Is(err, ErrPermissionForbidsType) {
		t.Fatalf("active permission in slot 0: %v", err)
	}
}

func TestValidateTxProtoFilterAndAccountCreateType(t *testing.T) {
	_, dp := newValidatorState(t)
	tx := makeTestTransferTx(1, 2, 10)
	tx.Proto().ProtoReflect().SetUnknown([]byte{0x78, 1})
	if err := ValidateTxProtoFilter(tx, dp); err != nil {
		t.Fatal(err)
	}
	dp.SetAllowProtoFilterNum(1)
	if err := ValidateTxProtoFilter(tx, dp); !errors.Is(err, ErrUnknownWireFields) {
		t.Fatalf("filter: %v", err)
	}
	tx = makeTestTransferTx(1, 2, 10)
	if err := ValidateTxProtoFilter(tx, dp); err != nil {
		t.Fatal(err)
	}
	tx.Contract().Type = corepb.Transaction_Contract_AccountCreateContract
	tx.ResetCaches()
	if ValidateTxProtoFilter(tx, nil) == nil || ValidateTxAccountCreateType(tx) == nil {
		t.Fatal("mismatched Any accepted")
	}
}
