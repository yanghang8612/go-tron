package tronapi

import (
	"errors"
	"fmt"
	"strings"

	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	apipb "github.com/tronprotocol/go-tron/proto/api"
)

func prefixedMessage(prefix, msg string) string {
	if strings.HasPrefix(msg, prefix) {
		return msg
	}
	return prefix + msg
}

// ClassifyBroadcastError is shared by the two HTTP servlets and Wallet gRPC.
// Prefer typed failures. Core also returns wrapped, package-local sentinels.
func ClassifyBroadcastError(err error) (apipb.ReturnResponseCode, string) {
	if err == nil {
		return apipb.Return_SUCCESS, ""
	}
	var validation *ContractValidateError
	var execution *ContractExeError
	var infra *ContractInfraError
	msg := err.Error()
	lower := strings.ToLower(msg)
	has := func(keys ...string) bool {
		for _, key := range keys {
			if strings.Contains(lower, key) {
				return true
			}
		}
		return false
	}
	switch {
	case errors.As(err, &infra):
		return apipb.Return_OTHER_ERROR, prefixedMessage("Error: ", msg)
	case errors.As(err, &execution):
		return apipb.Return_CONTRACT_EXE_ERROR, prefixedMessage("Contract execute error : ", execution.Error())
	case errors.As(err, &validation):
		return apipb.Return_CONTRACT_VALIDATE_ERROR, prefixedMessage("Contract validate error : ", validation.Error())
	case errors.Is(err, txpool.ErrAlreadyKnown), has("already in pool", "dup_transaction_error", "already known", "already exists", "dup transaction", "duplicate transaction", "duplicate tx"):
		return apipb.Return_DUP_TRANSACTION_ERROR, "Dup transaction."
	case errors.Is(err, txpool.ErrPoolFull), has("pool is full", "server_busy", "pool full", "server busy", "too many pending"):
		return apipb.Return_SERVER_BUSY, "Server busy."
	case has("unsolidified", "block not solidified"):
		return apipb.Return_BLOCK_UNSOLIDIFIED, "Block unsolidified."
	case has("effective connection", "effective_connection", "mineffectiveconnection", "p2p broadcast failed"):
		return apipb.Return_NOT_ENOUGH_EFFECTIVE_CONNECTION, msg
	case has("no connection", "no_connection", "no peers"):
		return apipb.Return_NO_CONNECTION, "No connection."
	case has("tapos", "ref_block_bytes", "ref_block_hash", "unknown recent block"):
		return apipb.Return_TAPOS_ERROR, "Tapos check error."
	case has("expir"):
		return apipb.Return_TRANSACTION_EXPIRATION_ERROR, "Transaction expired"
	case has("too big", "too_big_transaction_error", "too large", "size exceed", "max transaction size"):
		return apipb.Return_TOO_BIG_TRANSACTION_ERROR, msg
	case has("signature", "sigerror", "permission", "weight", "signer", "multi-sig", "pq_auth_sig"):
		return apipb.Return_SIGERROR, prefixedMessage("Validate signature error: ", msg)
	case has("bandwidth", "bandwith", "net insufficient", "resource insufficient"):
		return apipb.Return_BANDWITH_ERROR, "Account resource insufficient error."
	case has("contract execute", "contract_exe_error", "contract execution"):
		return apipb.Return_CONTRACT_EXE_ERROR, prefixedMessage("Contract execute error : ", msg)
	case errors.Is(err, txpool.ErrNoContract), errors.Is(err, txpool.ErrTooManyContracts), errors.Is(err, txpool.ErrAuthsNotAllowed), errors.Is(err, txpool.ErrExchangeRejected), has("contract_validate_error", "only supports the normal account type", "contract has no owner address", "contract validate", "validation failed", "invalid contract", "no contract", "transaction auths", "account not found", "not exist", "insufficient balance"):
		return apipb.Return_CONTRACT_VALIDATE_ERROR, prefixedMessage("Contract validate error : ", msg)
	default:
		return apipb.Return_OTHER_ERROR, prefixedMessage("Error: ", msg)
	}
}

func contractCountError(n int) error {
	msg := "No contract!"
	if n > 1 {
		msg = fmt.Sprintf(contractCountFormat, n)
	}
	return &ContractValidateError{Msg: msg}
}

func checkBroadcast(backend Backend, tx *types.Transaction) error {
	pb := tx.Proto()
	for _, sig := range pb.GetSignature() {
		if !isValidECDSASignatureLength(sig) {
			return fmt.Errorf("Signature size is %d", len(sig))
		}
	}
	if len(pb.GetSignature())+len(pb.GetPqAuthSig()) > backendTotalSignNum(backend) {
		return errors.New("too many signatures")
	}
	if auth, ok := backend.(AuthoritativeBroadcastBackend); ok {
		if n := len(pb.GetRawData().GetContract()); n != 1 {
			if n > 1 {
				return &ContractValidateError{Msg: fmt.Sprintf("tx %x "+contractCountFormat, types.CanonicalJavaTransactionHash(tx).Bytes(), n)}
			}
			return contractCountError(n)
		}
		const maxSize, resultSize = 500 * 1024, 64
		sizes := tx.SerializedSizes()
		if size := sizes.WithoutRet + 2*resultSize; size > maxSize {
			return fmt.Errorf("Too big transaction with result, TxId %x, the size is %d bytes, maxTxSize %d", types.CanonicalJavaTransactionHash(tx).Bytes(), size, maxSize)
		}
		if sizes.Full > maxSize {
			return fmt.Errorf("Too big transaction, TxId %x, the size is %d bytes, maxTxSize %d", types.CanonicalJavaTransactionHash(tx).Bytes(), sizes.Full, maxSize)
		}
		return auth.BroadcastTransactionAuthoritative(tx)
	}
	if checker, ok := backend.(BroadcastPreflightBackend); ok {
		if err := checker.CheckBroadcastPreconditions(tx); err != nil {
			return err
		}
	} else {
		hash := types.CanonicalJavaTransactionHash(tx)
		if pending, err := backend.GetTransactionFromPending(hash.Hex()); err == nil && pending != nil {
			return txpool.ErrAlreadyKnown
		}
		if _, known, err := backend.GetTransactionBlockNumByID(hash); err == nil && known {
			return txpool.ErrAlreadyKnown
		}
	}
	if n := len(pb.GetRawData().GetContract()); n != 1 {
		if n > 1 {
			return &ContractValidateError{Msg: fmt.Sprintf("tx %x "+contractCountFormat, types.CanonicalJavaTransactionHash(tx).Bytes(), n)}
		}
		return contractCountError(n)
	}
	// Manager.validateCommon reserves two MAX_RESULT_SIZE_IN_TX entries.
	// Check only wire sizes here. Expiration and TAPOS require the chain view.
	const maxSize, resultSize = 500 * 1024, 64
	sizes := tx.SerializedSizes()
	if size := sizes.WithoutRet + 2*resultSize; size > maxSize {
		return fmt.Errorf("Too big transaction with result, TxId %x, the size is %d bytes, maxTxSize %d", types.CanonicalJavaTransactionHash(tx).Bytes(), size, maxSize)
	}
	if sizes.Full > maxSize {
		return fmt.Errorf("Too big transaction, TxId %x, the size is %d bytes, maxTxSize %d", types.CanonicalJavaTransactionHash(tx).Bytes(), sizes.Full, maxSize)
	}
	// The current chain's BroadcastTransaction validates the envelope, then
	// inserts and relays. It does not run actuator.Validate. Never use a
	// side-effecting submission as a probe for errors in that backend.
	if err := backend.ValidateTransaction(tx); err != nil {
		return err
	}
	return backend.BroadcastTransaction(tx)
}

func Broadcast(backend Backend, tx *types.Transaction) *apipb.Return {
	code, msg := ClassifyBroadcastError(checkBroadcast(backend, tx))
	return &apipb.Return{Result: code == apipb.Return_SUCCESS, Code: code, Message: []byte(msg)}
}
