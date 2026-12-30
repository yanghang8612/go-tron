package crypto

import (
	"crypto/ecdsa"
	"fmt"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
)

func GenerateKey() (*ecdsa.PrivateKey, error) {
	return ethcrypto.GenerateKey()
}

func Sign(hash []byte, prv *ecdsa.PrivateKey) ([]byte, error) {
	return ethcrypto.Sign(hash, prv)
}

// Validate before dispatch: pure-Go recovery also accepts compressed-key
// flags in the recovery ID, while libsecp256k1 only accepts IDs 0 through 3.
func validateRecoverySignature(sig []byte) error {
	if len(sig) != ethcrypto.SignatureLength {
		return fmt.Errorf("invalid signature length %d, want %d", len(sig), ethcrypto.SignatureLength)
	}
	if id := sig[ethcrypto.RecoveryIDOffset]; id > 3 {
		return fmt.Errorf("invalid recovery id %d", id)
	}
	return nil
}

func SigToPub(hash, sig []byte) (*ecdsa.PublicKey, error) {
	if err := validateRecoverySignature(sig); err != nil {
		return nil, err
	}
	return ethcrypto.SigToPub(hash, sig)
}

func PubkeyToBytes(pub *ecdsa.PublicKey) []byte {
	return ethcrypto.FromECDSAPub(pub)
}

func PrivateKeyToBytes(prv *ecdsa.PrivateKey) []byte {
	return ethcrypto.FromECDSA(prv)
}

func BytesToPrivateKey(b []byte) (*ecdsa.PrivateKey, error) {
	return ethcrypto.ToECDSA(b)
}

func Keccak256(data []byte) []byte {
	return ethcrypto.Keccak256(data)
}
