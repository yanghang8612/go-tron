package jsonrpc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// isEOA never consults live metadata for a historical estimate. Backends
// without metadata readers retain their existing simulation routing.
func (e *EthAPI) isEOA(target common.Address, latest bool, height uint64) (bool, error) {
	var sc *contractpb.SmartContract
	var err error
	switch {
	case latest && e.contracts != nil:
		sc, err = e.contracts.GetContract(target)
	case !latest && e.contractsAt != nil:
		sc, err = e.contractsAt.GetContractAt(target, height)
	default:
		return false, nil
	}
	if err != nil && err.Error() != "contract not found" {
		return false, err
	}
	return sc == nil, nil
}

type executionError struct {
	code    int
	message string
	data    any
}

func (e *executionError) Error() string  { return e.message }
func (e *executionError) ErrorCode() int { return e.code }
func (e *executionError) ErrorData() any { return e.data }

const maxRevertReasonPayloadBytes = 4096

// tryDecodeRevertReason decodes Solidity Error(string). Java's payload limit
// excludes the four-byte selector.
func tryDecodeRevertReason(ret []byte) string {
	if len(ret) < 68 || len(ret)-4 > maxRevertReasonPayloadBytes || !bytes.Equal(ret[:4], []byte{0x08, 0xc3, 0x79, 0xa0}) {
		return ""
	}
	payload := ret[4:]
	var zero [24]byte
	if !bytes.Equal(payload[:24], zero[:]) {
		return ""
	}
	off := binary.BigEndian.Uint64(payload[24:32])
	if off > uint64(len(payload)-32) {
		return ""
	}
	field := payload[off:]
	if !bytes.Equal(field[:24], zero[:]) {
		return ""
	}
	n := binary.BigEndian.Uint64(field[24:32])
	if n == 0 || n > uint64(len(field)-32) {
		return ""
	}
	return ": " + string(field[32:32+n])
}

func simulationError(res *tronapi.TriggerResult, err error) error {
	var validation *tronapi.ContractValidateError
	if errors.As(err, &validation) {
		return &invalidRequestError{message: validation.Error()}
	}
	if res != nil && (res.Reverted || res.RuntimeError != "") {
		failure := &executionError{code: -32000, message: res.RuntimeError}
		if res.Reverted {
			failure.code = 3
			if failure.message == "" {
				failure.message = "REVERT opcode executed"
			}
		}
		failure.message += tryDecodeRevertReason(res.Result)
		if res.Reverted || len(res.Result) > 0 {
			failure.data = hexBytes(res.Result)
		}
		return failure
	}
	if err == nil {
		return nil
	}
	// CallContext and legacy EstimateGas implementations may have already
	// decoded a reason with a higher limit. Keep the original data intact.
	var rpcErr interface {
		ErrorCode() int
		ErrorData() any
	}
	if errors.As(err, &rpcErr) && rpcErr.ErrorCode() == 3 {
		if data, ok := rpcErr.ErrorData().(string); ok && len(strings.TrimPrefix(data, "0x")) > 2*(4+maxRevertReasonPayloadBytes) {
			return &executionError{code: 3, message: "REVERT opcode executed", data: data}
		}
	}
	switch err.Error() {
	case "Cannot transfer trx to the same account", "Amount must be greater than 0.",
		"Validate TransferContract error, no OwnerAccount.",
		"Validate TransferContract error, balance is not sufficient.",
		"recipient balance overflows int64", "Smart contract is not exist.",
		"No contract or not a valid smart contract":
		return &invalidRequestError{message: err.Error()}
	}
	return err
}
