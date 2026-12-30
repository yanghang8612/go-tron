package tronapi

import (
	"crypto/sha256"
	"fmt"
	"math"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/crypto/pq"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	defaultTotalSignNum = 5
	minECDSASigLength   = 65
	maxECDSASigLength   = 68
)

// TotalSignNumBackend is optionally implemented by Backend to expose the active
// total_sign_num dynamic property (matching java-tron getTotalSignNum).
type TotalSignNumBackend interface {
	TotalSignNum() int
}

func backendTotalSignNum(backend Backend) int {
	if b, ok := backend.(TotalSignNumBackend); ok {
		if n := b.TotalSignNum(); n > 0 {
			return n
		}
	}
	return defaultTotalSignNum
}

func isValidECDSASignatureLength(sig []byte) bool {
	return len(sig) >= minECDSASigLength && len(sig) <= maxECDSASigLength
}

func recoverTransactionSigner(txHash []byte, sig []byte) (common.Address, error) {
	recSig, err := types.SignatureForRecovery(sig)
	if err != nil {
		return common.Address{}, err
	}
	// Match java-tron Wallet.java:735-736 & 829-830 (`checkWeight(..., true)`):
	// getTransactionSignWeight and getTransactionApprovedList always enforce
	// strict ECDSA recovery (Proposal 100 / #7001).
	return crypto.SigToAddressStrictJava(txHash, recSig)
}

func resolveTxRawHash(tx *corepb.Transaction, rawBytes []byte) ([32]byte, error) {
	if len(rawBytes) > 0 {
		return sha256.Sum256(rawBytes), nil
	}
	marshaled, err := types.CanonicalJavaTransactionRawBytes(tx.GetRawData())
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(marshaled), nil
}

// EvaluateTransactionSignWeight mirrors java-tron's Wallet.getTransactionSignWeight:
// validates contract count and signature format, resolves the target permission on
// the owner account, recovers signer addresses, sums matching weights, and reports
// ENOUGH_PERMISSION / NOT_ENOUGH_PERMISSION / PERMISSION_ERROR / SIGNATURE_FORMAT_ERROR.
func EvaluateTransactionSignWeight(backend Backend, tx *corepb.Transaction) *apipb.TransactionSignWeight {
	return EvaluateTransactionSignWeightWithRawBytes(backend, tx, nil)
}

// EvaluateTransactionSignWeightWithRawBytes behaves like EvaluateTransactionSignWeight
// while hashing exact caller-provided raw_data_hex bytes when non-empty so protobuf
// re-serialization never alters txHash.
func EvaluateTransactionSignWeightWithRawBytes(backend Backend, tx *corepb.Transaction, rawBytes []byte) *apipb.TransactionSignWeight {
	res := &apipb.TransactionSignWeight{
		Result: &apipb.TransactionSignWeight_Result{},
	}
	if tx == nil {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: missing raw_data"
		return res
	}

	contractCount := len(tx.GetRawData().GetContract())
	if contractCount > 1 {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = fmt.Sprintf("Invalid transaction: "+contractCountFormat, contractCount)
		return res
	}
	pqSigs := tx.GetPqAuthSig()
	maxSignNum := backendTotalSignNum(backend)
	if len(tx.Signature)+len(pqSigs) > maxSignNum {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "too many signatures"
		return res
	}
	for _, sig := range tx.Signature {
		if !isValidECDSASignatureLength(sig) {
			res.Result.Code = apipb.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR
			res.Result.Message = fmt.Sprintf("Signature size is %d", len(sig))
			return res
		}
	}

	normTx := types.NormalizeJavaTransactionProtoCopy(tx)
	txHash, err := resolveTxRawHash(normTx, rawBytes)
	if err != nil {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = err.Error()
		return res
	}
	res.Transaction = &apipb.TransactionExtention{
		Transaction: normTx,
		Txid:        txHash[:],
		Result:      &apipb.Return{Result: true, Code: apipb.Return_SUCCESS},
	}

	if contractCount == 0 {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: no valid contract"
		return res
	}

	wrapped := types.NewTransactionFromPB(normTx)
	ownerBytes, _, err := wrapped.ContractOwnerAddress()
	if err != nil || len(ownerBytes) != common.AddressLength {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: missing owner address"
		return res
	}
	ownerAddr := common.BytesToAddress(ownerBytes)

	var acc *types.Account
	if backend != nil {
		acc, err = backend.GetAccount(ownerAddr)
		if err != nil && !accountLookupNotFound(err) {
			res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
			res.Result.Message = err.Error()
			return res
		}
	}
	if acc == nil || acc.Proto() == nil {
		res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
		res.Result.Message = "Account does not exist!"
		return res
	}

	contract := normTx.GetRawData().GetContract()[0]
	perm := resolveAccountPermission(acc.Proto(), ownerAddr, contract.PermissionId)
	var reason string
	switch {
	case perm == nil:
		reason = "Permission for this, does not exist!"
	case contract.PermissionId != 0 && perm.Type != corepb.Permission_Active:
		reason = "Permission type is wrong!"
	case contract.PermissionId != 0 && len(perm.Operations) != 32:
		reason = fmt.Sprintf("operations size must 32, actual: %d", len(perm.Operations))
	case contract.PermissionId != 0 && !types.OperationAllowed(perm, contract.Type):
		reason = "Permission denied!"
	}
	if reason != "" {
		res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
		res.Result.Message = reason
		return res
	}
	res.Permission = perm
	if n := len(tx.Signature) + len(pqSigs); n > len(perm.Keys) {
		res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
		res.Result.Message = fmt.Sprintf("Signature count is %d more than key counts of permission : %d", n, len(perm.Keys))
		return res
	}
	var approved [][]byte
	seen := make(map[common.Address]struct{}, len(tx.Signature)+len(pqSigs))
	var currentWeight int64
	addSigner := func(signer common.Address) bool {
		if _, dup := seen[signer]; dup {
			res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
			res.Result.Message = crypto.AddressToBase58(signer) + " has signed twice!"
			return false
		}
		weight := types.KeyWeight(perm, signer)
		if weight <= 0 {
			res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
			res.Result.Message = fmt.Sprintf("%x is signed by %s but it is not contained of permission.", txHash, crypto.AddressToBase58(signer))
			return false
		}
		if currentWeight > math.MaxInt64-weight {
			res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
			res.Result.Message = "signature weight overflow"
			return false
		}
		seen[signer] = struct{}{}
		approved = append(approved, append([]byte(nil), signer[:]...))
		currentWeight += weight
		return true
	}

	for _, sig := range tx.Signature {
		signer, recErr := recoverTransactionSigner(txHash[:], sig)
		if recErr != nil {
			res.Result.Code = apipb.TransactionSignWeight_Result_COMPUTE_ADDRESS_ERROR
			res.Result.Message = recErr.Error()
			return res
		}
		if !addSigner(signer) {
			return res
		}
	}
	for _, auth := range pqSigs {
		signer, pqErr := pq.Address(auth.GetScheme(), auth.GetPublicKey())
		if pqErr != nil {
			res.Result.Code = apipb.TransactionSignWeight_Result_COMPUTE_ADDRESS_ERROR
			res.Result.Message = pqErr.Error()
			return res
		}
		if valErr := pq.Validate(auth, signer, txHash[:]); valErr != nil {
			res.Result.Code = apipb.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR
			res.Result.Message = valErr.Error()
			return res
		}
		if !addSigner(signer) {
			return res
		}
	}
	res.ApprovedList = approved
	res.CurrentWeight = currentWeight

	if currentWeight >= perm.Threshold {
		res.Result.Code = apipb.TransactionSignWeight_Result_ENOUGH_PERMISSION
	} else {
		res.Result.Code = apipb.TransactionSignWeight_Result_NOT_ENOUGH_PERMISSION
	}
	return res
}

// EvaluateTransactionApprovedList mirrors java-tron's Wallet.getTransactionApprovedList:
// recovers unique valid signer addresses from a transaction's signatures.
func EvaluateTransactionApprovedList(backend Backend, tx *corepb.Transaction) *apipb.TransactionApprovedList {
	return EvaluateTransactionApprovedListWithRawBytes(backend, tx, nil)
}

// EvaluateTransactionApprovedListWithRawBytes behaves like EvaluateTransactionApprovedList
// while hashing exact caller-provided raw_data_hex bytes when non-empty.
func EvaluateTransactionApprovedListWithRawBytes(backend Backend, tx *corepb.Transaction, rawBytes []byte) *apipb.TransactionApprovedList {
	// Both Wallet methods run the same permission and checkWeight logic.
	// ApprovedList accepts a valid partial quorum and wraps PermissionException.
	w := EvaluateTransactionSignWeightWithRawBytes(backend, tx, rawBytes)
	result := &apipb.TransactionApprovedList_Result{Message: w.Result.Message}
	switch w.Result.Code {
	case apipb.TransactionSignWeight_Result_ENOUGH_PERMISSION, apipb.TransactionSignWeight_Result_NOT_ENOUGH_PERMISSION:
		result.Code = apipb.TransactionApprovedList_Result_SUCCESS
	case apipb.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR:
		result.Code = apipb.TransactionApprovedList_Result_SIGNATURE_FORMAT_ERROR
	case apipb.TransactionSignWeight_Result_COMPUTE_ADDRESS_ERROR:
		result.Code = apipb.TransactionApprovedList_Result_COMPUTE_ADDRESS_ERROR
	case apipb.TransactionSignWeight_Result_PERMISSION_ERROR:
		result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
		result.Message = "class org.tron.core.exception.PermissionException : " + result.Message
	default:
		result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
	}
	return &apipb.TransactionApprovedList{Transaction: w.Transaction, ApprovedList: w.ApprovedList, Result: result}
}

const contractCountFormat = "contract size should be exactly 1, this is extend feature ,actual :%d"

// Resolve the permission first so a missing permission, a witness permission
// and a denied operation produce distinct Wallet errors.
func resolveAccountPermission(acc *corepb.Account, owner common.Address, permID int32) *corepb.Permission {
	if permID == 0 {
		if acc.OwnerPermission != nil {
			return acc.OwnerPermission
		}
		return &corepb.Permission{
			Type:           corepb.Permission_Owner,
			Id:             0,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: append([]byte(nil), owner[:]...), Weight: 1}},
		}
	}
	if permID == 1 {
		return acc.WitnessPermission
	}
	for _, ap := range acc.ActivePermission {
		if ap != nil && ap.Id == permID {
			return ap
		}
	}
	return nil
}
