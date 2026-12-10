package tronapi

import (
	"bytes"
	"crypto/sha256"
	"fmt"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	defaultTotalSignNum = 5
	ecdsaSigLength      = 65
)

// EvaluateTransactionSignWeight mirrors java-tron's Wallet.getTransactionSignWeight:
// validates contract count and signature format, resolves the target permission on
// the owner account, recovers signer addresses, sums matching weights, and reports
// ENOUGH_PERMISSION / NOT_ENOUGH_PERMISSION / PERMISSION_ERROR / SIGNATURE_FORMAT_ERROR.
func EvaluateTransactionSignWeight(backend Backend, tx *corepb.Transaction) *apipb.TransactionSignWeight {
	res := &apipb.TransactionSignWeight{
		Result: &apipb.TransactionSignWeight_Result{},
	}
	if tx == nil || tx.RawData == nil {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: missing raw_data"
		return res
	}

	contractCount := len(tx.RawData.Contract)
	if contractCount > 1 {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = fmt.Sprintf("Invalid transaction: contract size is %d, expected 1", contractCount)
		return res
	}
	if len(tx.Signature) > defaultTotalSignNum {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "too many signatures"
		return res
	}
	for _, sig := range tx.Signature {
		if len(sig) != ecdsaSigLength {
			res.Result.Code = apipb.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR
			res.Result.Message = fmt.Sprintf("Signature length must be %d bytes, got %d", ecdsaSigLength, len(sig))
			return res
		}
	}

	rawBytes, err := proto.Marshal(tx.RawData)
	if err != nil {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = err.Error()
		return res
	}
	txHash := sha256.Sum256(rawBytes)
	res.Transaction = &apipb.TransactionExtention{
		Transaction: tx,
		Txid:        txHash[:],
		Result:      &apipb.Return{Result: true, Code: apipb.Return_SUCCESS},
	}

	if contractCount == 0 {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: no valid contract"
		return res
	}

	wrapped := types.NewTransactionFromPB(tx)
	ownerBytes, _, err := wrapped.ContractOwnerAddress()
	if err != nil || len(ownerBytes) == 0 {
		res.Result.Code = apipb.TransactionSignWeight_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: missing owner address"
		return res
	}
	ownerAddr := common.BytesToAddress(ownerBytes)

	var accProto *corepb.Account
	if backend != nil {
		if acc, err := backend.GetAccount(ownerAddr); err == nil && acc != nil {
			accProto = acc.Proto()
		}
	}
	if accProto == nil {
		res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
		res.Result.Message = "Account does not exist!"
		return res
	}

	contract := tx.RawData.Contract[0]
	perm := resolveAccountPermission(accProto, ownerAddr, contract.PermissionId, contract.Type)
	if perm == nil {
		res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
		res.Result.Message = fmt.Sprintf("Permission id %d does not exist or does not allow contract %s",
			contract.PermissionId, contract.Type.String())
		return res
	}
	res.Permission = perm

	seen := make(map[common.Address]struct{}, len(tx.Signature))
	var currentWeight int64
	for _, sig := range tx.Signature {
		signer, recErr := crypto.SigToAddressJavaCompat(txHash[:], sig)
		if recErr != nil {
			res.Result.Code = apipb.TransactionSignWeight_Result_COMPUTE_ADDRESS_ERROR
			res.Result.Message = recErr.Error()
			return res
		}
		if _, dup := seen[signer]; dup {
			continue
		}
		weight := findPermissionKeyWeight(perm, signer)
		if weight <= 0 {
			res.Result.Code = apipb.TransactionSignWeight_Result_PERMISSION_ERROR
			res.Result.Message = fmt.Sprintf("Signature address %s is not in permission", crypto.AddressToBase58(signer))
			return res
		}
		seen[signer] = struct{}{}
		res.ApprovedList = append(res.ApprovedList, append([]byte(nil), signer[:]...))
		currentWeight += weight
	}
	res.CurrentWeight = currentWeight

	if currentWeight >= perm.Threshold {
		res.Result.Code = apipb.TransactionSignWeight_Result_ENOUGH_PERMISSION
	} else {
		res.Result.Code = apipb.TransactionSignWeight_Result_NOT_ENOUGH_PERMISSION
		res.Result.Message = "Not enough permission"
	}
	return res
}

// EvaluateTransactionApprovedList mirrors java-tron's Wallet.getTransactionApprovedList:
// recovers unique valid signer addresses from a transaction's signatures.
func EvaluateTransactionApprovedList(backend Backend, tx *corepb.Transaction) *apipb.TransactionApprovedList {
	res := &apipb.TransactionApprovedList{
		Result: &apipb.TransactionApprovedList_Result{},
	}
	if tx == nil || tx.RawData == nil {
		res.Result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: missing raw_data"
		return res
	}

	contractCount := len(tx.RawData.Contract)
	if contractCount > 1 {
		res.Result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
		res.Result.Message = fmt.Sprintf("Invalid transaction: contract size is %d, expected 1", contractCount)
		return res
	}
	if len(tx.Signature) > defaultTotalSignNum {
		res.Result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
		res.Result.Message = "too many signatures"
		return res
	}
	for _, sig := range tx.Signature {
		if len(sig) != ecdsaSigLength {
			res.Result.Code = apipb.TransactionApprovedList_Result_SIGNATURE_FORMAT_ERROR
			res.Result.Message = fmt.Sprintf("Signature length must be %d bytes, got %d", ecdsaSigLength, len(sig))
			return res
		}
	}

	rawBytes, err := proto.Marshal(tx.RawData)
	if err != nil {
		res.Result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
		res.Result.Message = err.Error()
		return res
	}
	txHash := sha256.Sum256(rawBytes)
	res.Transaction = &apipb.TransactionExtention{
		Transaction: tx,
		Txid:        txHash[:],
		Result:      &apipb.Return{Result: true, Code: apipb.Return_SUCCESS},
	}

	if contractCount == 0 {
		res.Result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: no valid contract"
		return res
	}

	wrapped := types.NewTransactionFromPB(tx)
	ownerBytes, _, err := wrapped.ContractOwnerAddress()
	if err != nil || len(ownerBytes) == 0 {
		res.Result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
		res.Result.Message = "Invalid transaction: missing owner address"
		return res
	}
	ownerAddr := common.BytesToAddress(ownerBytes)
	if backend != nil {
		if acc, err := backend.GetAccount(ownerAddr); err != nil || acc == nil {
			res.Result.Code = apipb.TransactionApprovedList_Result_OTHER_ERROR
			res.Result.Message = "Account does not exist!"
			return res
		}
	}

	seen := make(map[common.Address]struct{}, len(tx.Signature))
	for _, sig := range tx.Signature {
		signer, recErr := crypto.SigToAddressJavaCompat(txHash[:], sig)
		if recErr != nil {
			res.Result.Code = apipb.TransactionApprovedList_Result_COMPUTE_ADDRESS_ERROR
			res.Result.Message = recErr.Error()
			return res
		}
		if _, dup := seen[signer]; dup {
			continue
		}
		seen[signer] = struct{}{}
		res.ApprovedList = append(res.ApprovedList, append([]byte(nil), signer[:]...))
	}
	res.Result.Code = apipb.TransactionApprovedList_Result_SUCCESS
	return res
}

func resolveAccountPermission(acc *corepb.Account, owner common.Address, permID int32, contractType corepb.Transaction_Contract_ContractType) *corepb.Permission {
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
		if acc.WitnessPermission != nil {
			return acc.WitnessPermission
		}
		if acc.IsWitness {
			return &corepb.Permission{
				Type:           corepb.Permission_Witness,
				Id:             1,
				PermissionName: "witness",
				Threshold:      1,
				Keys:           []*corepb.Key{{Address: append([]byte(nil), owner[:]...), Weight: 1}},
			}
		}
		return nil
	}
	for _, ap := range acc.ActivePermission {
		if ap != nil && ap.Id == permID {
			if len(ap.Operations) > 0 && !permissionAllowsOperation(ap.Operations, int(contractType)) {
				return nil
			}
			return ap
		}
	}
	return nil
}

func permissionAllowsOperation(ops []byte, contractNum int) bool {
	if contractNum < 0 {
		return false
	}
	byteIdx := contractNum / 8
	bitIdx := uint(contractNum % 8)
	if byteIdx >= len(ops) {
		return false
	}
	return (ops[byteIdx] & (1 << bitIdx)) != 0
}

func findPermissionKeyWeight(perm *corepb.Permission, signer common.Address) int64 {
	if perm == nil {
		return 0
	}
	for _, k := range perm.Keys {
		if k != nil && bytes.Equal(k.Address, signer[:]) {
			return k.Weight
		}
	}
	return 0
}
