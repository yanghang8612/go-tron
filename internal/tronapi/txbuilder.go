package tronapi

import (
	"encoding/binary"
	"errors"
	"time"

	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

const txExpirationSeconds = 60

// BuildTransaction creates an unsigned Transaction wrapping the given contract.
// Exported so core/tron_backend.go can use it.
func BuildTransaction(
	headBlockNum uint64,
	headBlockHash []byte,
	headBlockTimestamp int64,
	contractType corepb.Transaction_Contract_ContractType,
	contractMsg proto.Message,
	feeLimit int64,
) (*corepb.Transaction, error) {
	paramAny := &anypb.Any{}
	if err := anypb.MarshalFrom(paramAny, contractMsg, proto.MarshalOptions{Deterministic: true}); err != nil {
		return nil, err
	}

	numBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(numBytes, headBlockNum)
	refBlockBytes := numBytes[6:8]

	var refBlockHash []byte
	if len(headBlockHash) >= 16 {
		refBlockHash = headBlockHash[8:16]
	}

	now := time.Now().UnixMilli()
	expiration := headBlockTimestamp + txExpirationSeconds*1000

	rawData := &corepb.TransactionRaw{
		RefBlockBytes: refBlockBytes,
		RefBlockHash:  refBlockHash,
		Expiration:    expiration,
		Timestamp:     now,
		Contract: []*corepb.Transaction_Contract{{
			Type:      contractType,
			Parameter: paramAny,
		}},
	}

	if feeLimit != 0 {
		rawData.FeeLimit = feeLimit
	}

	return &corepb.Transaction{
		RawData: rawData,
	}, nil
}

// BuildCommonTransaction accepts the transaction envelope used by Wallet gRPC.
// Unlike the HTTP servlet's flat contract, it contains an already packed Any.
// Only its type and parameter survive TransactionCapsule construction.
func BuildCommonTransaction(b Backend, in *corepb.Transaction) (*corepb.Transaction, error) {
	contracts := in.GetRawData().GetContract()
	if len(contracts) != 1 {
		return nil, contractCountError(len(contracts))
	}
	c := contracts[0]
	param := c.GetParameter()
	if param == nil {
		param = &anypb.Any{}
	}
	inner, err := NewContractMessage(c.GetType())
	if err != nil {
		return nil, &ContractValidateError{Err: err}
	}
	switch c.GetType() {
	case corepb.Transaction_Contract_TriggerSmartContract:
		// Wallet skips unpack and validation. Use a placeholder for TAPOS only.
	case corepb.Transaction_Contract_CreateSmartContract:
		if param.UnmarshalTo(inner) != nil || inner.(*contractpb.CreateSmartContract).NewContract == nil {
			return nil, errors.New("class java.lang.NullPointerException : null")
		}
	default:
		if err := param.UnmarshalTo(inner); err != nil {
			return nil, &ContractValidateError{Err: err}
		}
	}
	tx, err := b.BuildContractTransaction(c.GetType(), inner, 0)
	if err != nil {
		return nil, err
	}
	if len(tx.GetRawData().GetContract()) != 1 {
		return nil, errors.New("missing built contract")
	}
	tx.RawData.Contract[0] = &corepb.Transaction_Contract{Type: c.GetType(), Parameter: proto.CloneOf(param)}
	if c.GetType() != corepb.Transaction_Contract_TriggerSmartContract {
		if err := b.ValidateTransaction(types.NewTransactionFromPB(tx)); err != nil {
			var infra *ContractInfraError
			if errors.As(err, &infra) {
				return nil, err
			}
			return nil, &ContractValidateError{Err: err}
		}
	}
	return tx, nil
}
