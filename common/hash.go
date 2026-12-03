package common

import (
	"crypto/sha256"
	"encoding/hex"

	"golang.org/x/crypto/sha3"
)

const HashLength = 32

type Hash [HashLength]byte

func BytesToHash(b []byte) Hash {
	var h Hash
	if len(b) > HashLength {
		b = b[len(b)-HashLength:]
	}
	copy(h[HashLength-len(b):], b)
	return h
}

func HexToHash(s string) Hash {
	b, _ := hex.DecodeString(s)
	return BytesToHash(b)
}

func Sha256(data []byte) Hash {
	return sha256.Sum256(data)
}

func (h Hash) Bytes() []byte  { return h[:] }
func (h Hash) Hex() string    { return hex.EncodeToString(h[:]) }
func (h Hash) String() string { return h.Hex() }

// TerminalString implements log.TerminalStringer, returning a shortened
// 14-character hex representation ("aabbcc..ddeeff") for terminal logs while
// keeping full 64-char hex in String() / JSON output.
func (h Hash) TerminalString() string {
	var buf [14]byte
	hex.Encode(buf[:6], h[:3])
	buf[6] = '.'
	buf[7] = '.'
	hex.Encode(buf[8:], h[HashLength-3:])
	return string(buf[:])
}

func Keccak256(data []byte) Hash {
	h := sha3.NewLegacyKeccak256()
	h.Write(data)
	var result Hash
	h.Sum(result[:0])
	return result
}

func (h Hash) IsEmpty() bool {
	for _, b := range h {
		if b != 0 {
			return false
		}
	}
	return true
}
