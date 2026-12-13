package zksnark

import (
	"errors"
	"fmt"

	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

var (
	ErrProofVerificationUnavailable = errors.New("zksnark: Sapling proof verification backend not built")
	ErrProofParamsUnavailable       = errors.New("zksnark: Sapling parameter files not found")
)

type ShieldedTRC20Spend struct {
	Nullifier               []byte
	Anchor                  []byte
	ValueCommitment         []byte
	Rk                      []byte
	Proof                   []byte
	SpendAuthoritySignature []byte
}

type ShieldedTRC20Receive struct {
	NoteCommitment  []byte
	ValueCommitment []byte
	Epk             []byte
	Proof           []byte
}

// CheckProofParams verifies that both the Sapling proof backend and its
// sapling-{spend,output}.params files are loaded and ready.
func CheckProofParams() error {
	return checkProofParams()
}

func VerifyShieldedTransfer(c *contractpb.ShieldedTransferContract, valueBalance int64, sighash []byte) error {
	return verifyShieldedTransfer(c, valueBalance, sighash)
}

func VerifyShieldedTRC20Mint(cm, cv, epk, proof, bindingSig, sighash []byte, value int64) error {
	return verifyShieldedTRC20Mint(cm, cv, epk, proof, bindingSig, sighash, value)
}

func VerifyShieldedTRC20Transfer(spends []ShieldedTRC20Spend, receives []ShieldedTRC20Receive, bindingSig, sighash []byte, valueBalance int64) error {
	return verifyShieldedTRC20Transfer(spends, receives, bindingSig, sighash, valueBalance)
}

func VerifyShieldedTRC20Burn(spend ShieldedTRC20Spend, bindingSig, sighash []byte, value int64) error {
	return verifyShieldedTRC20Burn(spend, bindingSig, sighash, value)
}

func validateShieldedTransferProofInputs(c *contractpb.ShieldedTransferContract, sighash []byte) error {
	if c == nil {
		return errors.New("shielded transfer contract is nil")
	}
	if err := fixedLen(sighash, 32, "sighash"); err != nil {
		return err
	}
	if err := fixedLen(c.BindingSignature, 64, "binding signature"); err != nil {
		return err
	}
	for i, spend := range c.SpendDescription {
		if spend == nil {
			return fmt.Errorf("spend description[%d] is nil", i)
		}
		if err := fixedLen(spend.ValueCommitment, 32, "spend value commitment"); err != nil {
			return err
		}
		if err := fixedLen(spend.Anchor, 32, "spend anchor"); err != nil {
			return err
		}
		if err := fixedLen(spend.Nullifier, 32, "spend nullifier"); err != nil {
			return err
		}
		if err := fixedLen(spend.Rk, 32, "spend rk"); err != nil {
			return err
		}
		if err := fixedLen(spend.Zkproof, 192, "spend zkproof"); err != nil {
			return err
		}
		if err := fixedLen(spend.SpendAuthoritySignature, 64, "spend authority signature"); err != nil {
			return err
		}
	}
	for i, recv := range c.ReceiveDescription {
		if recv == nil {
			return fmt.Errorf("receive description[%d] is nil", i)
		}
		if err := fixedLen(recv.ValueCommitment, 32, "receive value commitment"); err != nil {
			return err
		}
		if err := fixedLen(recv.NoteCommitment, 32, "receive note commitment"); err != nil {
			return err
		}
		if err := fixedLen(recv.Epk, 32, "receive epk"); err != nil {
			return err
		}
		if err := fixedLen(recv.Zkproof, 192, "receive zkproof"); err != nil {
			return err
		}
	}
	return nil
}

func fixedLen(b []byte, n int, name string) error {
	if len(b) != n {
		return fmt.Errorf("%s must be %d bytes", name, n)
	}
	return nil
}
