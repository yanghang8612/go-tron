package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/crypto"
)

const testPrivKeyHex = "c85ef7d79691fe79573b1a7064c19c1a9819ebdbd1faaab1a8ec92344438aaf4"

func TestSignTransactionJSONPreservesRawDataAndVisible(t *testing.T) {
	rawHex := "0a02123422080102030405060708409001"
	input := `{
		"visible": true,
		"txID": "stale",
		"raw_data": {
			"contract": [{"type": "TransferContract", "parameter": {"value": {"amount": 9007199254740993}}}],
			"expiration": 1798091550789,
			"timestamp": 1798091490789
		},
		"raw_data_hex": "` + rawHex + `"
	}`

	out, err := signTransactionJSON([]byte(input), testPrivKeyHex)
	if err != nil {
		t.Fatalf("signTransactionJSON failed: %v", err)
	}

	// Verify exact 64-bit integer precision is preserved verbatim inside raw_data.
	if !bytes.Contains(out, []byte("9007199254740993")) {
		t.Fatalf("expected 64-bit integer to be preserved verbatim, got: %s", out)
	}

	var parsed struct {
		Visible    bool            `json:"visible"`
		TxID       string          `json:"txID"`
		RawData    json.RawMessage `json:"raw_data"`
		RawDataHex string          `json:"raw_data_hex"`
		Signature  []string        `json:"signature"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if !parsed.Visible {
		t.Fatalf("expected visible=true to be preserved")
	}
	if len(parsed.RawData) == 0 {
		t.Fatalf("expected raw_data to be preserved")
	}
	if parsed.RawDataHex != rawHex {
		t.Fatalf("raw_data_hex = %q, want %q", parsed.RawDataHex, rawHex)
	}

	rawBytes, _ := hex.DecodeString(rawHex)
	wantHash := sha256.Sum256(rawBytes)
	wantTxID := hex.EncodeToString(wantHash[:])
	if parsed.TxID != wantTxID {
		t.Fatalf("txID = %q, want %q", parsed.TxID, wantTxID)
	}
	if len(parsed.Signature) != 1 {
		t.Fatalf("expected 1 signature, got %d", len(parsed.Signature))
	}

	sigBytes, err := hex.DecodeString(parsed.Signature[0])
	if err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	keyBytes, _ := hex.DecodeString(testPrivKeyHex)
	privKey, _ := crypto.BytesToPrivateKey(keyBytes)
	wantAddr := crypto.PubkeyToAddress(&privKey.PublicKey)
	gotPub, err := crypto.SigToPub(wantHash[:], sigBytes)
	if err != nil {
		t.Fatalf("SigToPub failed: %v", err)
	}
	gotAddr := crypto.PubkeyToAddress(gotPub)
	if gotAddr != wantAddr {
		t.Fatalf("recovered address = %s, want %s", gotAddr.Hex(), wantAddr.Hex())
	}
}

func TestSignTransactionJSONErrors(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		key     string
		wantErr string
	}{
		{
			name:    "invalid hex key",
			input:   `{"raw_data_hex":"aa"}`,
			key:     "zzzz",
			wantErr: "invalid hex key",
		},
		{
			name:    "invalid json",
			input:   `{bad`,
			key:     testPrivKeyHex,
			wantErr: "unmarshal JSON",
		},
		{
			name:    "missing raw_data_hex",
			input:   `{"raw_data":{}}`,
			key:     testPrivKeyHex,
			wantErr: "missing raw_data_hex",
		},
		{
			name:    "invalid raw_data_hex",
			input:   `{"raw_data_hex":"not-hex"}`,
			key:     testPrivKeyHex,
			wantErr: "decode raw_data_hex",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := signTransactionJSON([]byte(tc.input), tc.key); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}
