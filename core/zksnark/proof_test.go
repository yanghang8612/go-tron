package zksnark

import (
	"testing"

	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func validShieldedTransferFixture() (*contractpb.ShieldedTransferContract, []byte) {
	return &contractpb.ShieldedTransferContract{
		SpendDescription: []*contractpb.SpendDescription{
			{
				ValueCommitment:         make([]byte, 32),
				Anchor:                  make([]byte, 32),
				Nullifier:               make([]byte, 32),
				Rk:                      make([]byte, 32),
				Zkproof:                 make([]byte, 192),
				SpendAuthoritySignature: make([]byte, 64),
			},
		},
		ReceiveDescription: []*contractpb.ReceiveDescription{
			{
				ValueCommitment: make([]byte, 32),
				NoteCommitment:  make([]byte, 32),
				Epk:             make([]byte, 32),
				Zkproof:         make([]byte, 192),
			},
		},
		BindingSignature: make([]byte, 64),
	}, make([]byte, 32)
}

// TestValidateShieldedTransferProofInputs verifies EXEC-03: every slice passed
// across CGO FFI to librustzcash is strictly length-checked (and nil pointers
// are rejected) before any C call can dereference them.
func TestValidateShieldedTransferProofInputs(t *testing.T) {
	c, sighash := validShieldedTransferFixture()
	if err := validateShieldedTransferProofInputs(c, sighash); err != nil {
		t.Fatalf("valid fixture rejected: %v", err)
	}

	if err := validateShieldedTransferProofInputs(nil, sighash); err == nil {
		t.Fatal("nil contract must fail validation")
	}

	cases := []struct {
		name   string
		mutate func(c *contractpb.ShieldedTransferContract, sh *[]byte)
	}{
		{"sighash_empty", func(_ *contractpb.ShieldedTransferContract, sh *[]byte) { *sh = nil }},
		{"sighash_1B", func(_ *contractpb.ShieldedTransferContract, sh *[]byte) { *sh = make([]byte, 1) }},
		{"sighash_31B", func(_ *contractpb.ShieldedTransferContract, sh *[]byte) { *sh = make([]byte, 31) }},
		{"sighash_33B", func(_ *contractpb.ShieldedTransferContract, sh *[]byte) { *sh = make([]byte, 33) }},

		{"binding_sig_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.BindingSignature = nil }},
		{"binding_sig_1B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.BindingSignature = make([]byte, 1) }},
		{"binding_sig_63B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.BindingSignature = make([]byte, 63) }},
		{"binding_sig_65B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.BindingSignature = make([]byte, 65) }},

		{"spend_nil", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.SpendDescription[0] = nil }},
		{"spend_cv_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.SpendDescription[0].ValueCommitment = nil }},
		{"spend_cv_31B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.SpendDescription[0].ValueCommitment = make([]byte, 31)
		}},
		{"spend_anchor_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.SpendDescription[0].Anchor = nil }},
		{"spend_anchor_31B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.SpendDescription[0].Anchor = make([]byte, 31)
		}},
		{"spend_nullifier_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.SpendDescription[0].Nullifier = nil }},
		{"spend_nullifier_31B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.SpendDescription[0].Nullifier = make([]byte, 31)
		}},
		{"spend_rk_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.SpendDescription[0].Rk = nil }},
		{"spend_rk_31B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.SpendDescription[0].Rk = make([]byte, 31) }},
		{"spend_zkproof_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.SpendDescription[0].Zkproof = nil }},
		{"spend_zkproof_191B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.SpendDescription[0].Zkproof = make([]byte, 191)
		}},
		{"spend_auth_sig_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.SpendDescription[0].SpendAuthoritySignature = nil
		}},
		{"spend_auth_sig_63B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.SpendDescription[0].SpendAuthoritySignature = make([]byte, 63)
		}},

		{"recv_nil", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.ReceiveDescription[0] = nil }},
		{"recv_cv_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.ReceiveDescription[0].ValueCommitment = nil }},
		{"recv_cv_31B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.ReceiveDescription[0].ValueCommitment = make([]byte, 31)
		}},
		{"recv_cm_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.ReceiveDescription[0].NoteCommitment = nil }},
		{"recv_cm_31B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.ReceiveDescription[0].NoteCommitment = make([]byte, 31)
		}},
		{"recv_epk_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.ReceiveDescription[0].Epk = nil }},
		{"recv_epk_31B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.ReceiveDescription[0].Epk = make([]byte, 31)
		}},
		{"recv_zkproof_empty", func(c *contractpb.ShieldedTransferContract, _ *[]byte) { c.ReceiveDescription[0].Zkproof = nil }},
		{"recv_zkproof_191B", func(c *contractpb.ShieldedTransferContract, _ *[]byte) {
			c.ReceiveDescription[0].Zkproof = make([]byte, 191)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc, fsh := validShieldedTransferFixture()
			tc.mutate(fc, &fsh)
			if err := validateShieldedTransferProofInputs(fc, fsh); err == nil {
				t.Fatalf("case %s: expected validation error, got nil", tc.name)
			}
		})
	}
}
