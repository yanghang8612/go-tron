// Command txsign reads an unsigned transaction JSON (tron-format) from stdin,
// signs it with the given private key, and writes the signed transaction JSON
// to stdout (suitable for /wallet/broadcasttransaction on both go-tron and
// java-tron).
//
// The input JSON must contain a "raw_data_hex" field (hex-encoded marshaled
// TransactionRaw protobuf). All existing fields in the input JSON (including
// "raw_data" and "visible") are preserved verbatim without re-encoding numbers,
// while "txID", "raw_data_hex", and "signature" are populated on the output.
//
// Usage: echo '{"txID":"...","raw_data":{...},"raw_data_hex":"..."}' | txsign <hex-private-key>
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/tronprotocol/go-tron/crypto"
)

func signTransactionJSON(input []byte, keyHex string) ([]byte, error) {
	keyBytes, err := hex.DecodeString(keyHex)
	if err != nil {
		return nil, fmt.Errorf("invalid hex key: %w", err)
	}
	privKey, err := crypto.BytesToPrivateKey(keyBytes)
	if err != nil {
		return nil, fmt.Errorf("invalid private key: %w", err)
	}

	// Preserve all existing fields (such as raw_data and visible) verbatim as
	// json.RawMessage so 64-bit integer timestamps/amounts are never converted to
	// float64 scientific notation and java-tron / go-tron broadcasttransaction
	// receives the full transaction object.
	var txMap map[string]json.RawMessage
	if err := json.Unmarshal(input, &txMap); err != nil {
		return nil, fmt.Errorf("unmarshal JSON: %w", err)
	}
	if txMap == nil {
		return nil, errors.New("expected JSON object")
	}

	rawHexField, ok := txMap["raw_data_hex"]
	if !ok {
		return nil, errors.New("missing raw_data_hex field")
	}
	var rawHex string
	if err := json.Unmarshal(rawHexField, &rawHex); err != nil || rawHex == "" {
		return nil, errors.New("missing raw_data_hex field")
	}

	rawBytes, err := hex.DecodeString(rawHex)
	if err != nil {
		return nil, fmt.Errorf("decode raw_data_hex: %w", err)
	}

	// Sign: SHA256(rawBytes) → ECDSA
	hash := sha256.Sum256(rawBytes)
	sig, err := crypto.Sign(hash[:], privKey)
	if err != nil {
		return nil, fmt.Errorf("sign: %w", err)
	}

	// Compute txID and update signature fields in place.
	txIDBytes, err := json.Marshal(hex.EncodeToString(hash[:]))
	if err != nil {
		return nil, fmt.Errorf("marshal txID: %w", err)
	}
	rawHexBytes, err := json.Marshal(rawHex)
	if err != nil {
		return nil, fmt.Errorf("marshal raw_data_hex: %w", err)
	}
	sigBytes, err := json.Marshal([]string{hex.EncodeToString(sig)})
	if err != nil {
		return nil, fmt.Errorf("marshal signature: %w", err)
	}

	txMap["txID"] = txIDBytes
	txMap["raw_data_hex"] = rawHexBytes
	txMap["signature"] = sigBytes

	outBytes, err := json.Marshal(txMap)
	if err != nil {
		return nil, fmt.Errorf("marshal output: %w", err)
	}
	return outBytes, nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: txsign <hex-private-key>")
		os.Exit(1)
	}

	input, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read stdin: %v\n", err)
		os.Exit(1)
	}

	outBytes, err := signTransactionJSON(input, os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Println(string(outBytes))
}
