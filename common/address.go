package common

import "encoding/hex"

const (
	AddressLength        = 21
	AddressPrefixMainnet = 0x41
)

type Address [AddressLength]byte

func BytesToAddress(b []byte) Address {
	var a Address
	if len(b) > AddressLength {
		b = b[len(b)-AddressLength:]
	}
	copy(a[AddressLength-len(b):], b)
	return a
}

func (a Address) Bytes() []byte  { return a[:] }
func (a Address) Hex() string    { return hex.EncodeToString(a[:]) }
func (a Address) String() string { return a.Hex() }

// TerminalString implements log.TerminalStringer, returning a shortened
// 14-character hex representation ("41aabb..ddeeff") for terminal logs while
// preserving the full 42-char hex in String() / JSON output.
func (a Address) TerminalString() string {
	var buf [14]byte
	hex.Encode(buf[:6], a[:3])
	buf[6] = '.'
	buf[7] = '.'
	hex.Encode(buf[8:], a[AddressLength-3:])
	return string(buf[:])
}

func (a Address) IsEmpty() bool {
	for _, b := range a {
		if b != 0 {
			return false
		}
	}
	return true
}

// AccountIDLength is the rooted-state account identity size: a TRON address
// with its 1-byte network prefix (0x41) stripped.
const AccountIDLength = AddressLength - 1

// AccountID is the 20-byte rooted-state owner identity. It matches the
// Solidity/TVM ABI address-word shape and is used for all internal rooted-state
// keying. Protocol boundaries keep the 21-byte Address; only the state layer
// normalizes to AccountID.
type AccountID [AccountIDLength]byte

// AccountID strips the network prefix byte. The caller is responsible for
// prefix validation at protocol boundaries; the state layer keys by identity.
func (a Address) AccountID() AccountID {
	var id AccountID
	copy(id[:], a[1:])
	return id
}

// ValidPrefix reports whether the address carries the TRON network prefix.
// go-tron accepts only the mainnet prefix 0x41 (matching java-tron's single
// configured addressPreFixByte; modern Nile also uses 0x41). Accepting a second
// prefix would let two distinct 21-byte addresses sharing a 20-byte tail
// collapse onto one AccountID trie key.
func (a Address) ValidPrefix() bool {
	return a[0] == AddressPrefixMainnet
}

func (id AccountID) Bytes() []byte { return id[:] }

// TerminalString implements log.TerminalStringer, returning a shortened
// 14-character hex representation for terminal logs.
func (id AccountID) TerminalString() string {
	var buf [14]byte
	hex.Encode(buf[:6], id[:3])
	buf[6] = '.'
	buf[7] = '.'
	hex.Encode(buf[8:], id[AccountIDLength-3:])
	return string(buf[:])
}

// Address re-attaches a network prefix to produce a 21-byte TRON address.
func (id AccountID) Address(prefix byte) Address {
	var a Address
	a[0] = prefix
	copy(a[1:], id[:])
	return a
}
