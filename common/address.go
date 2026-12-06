package common

import (
	"encoding/hex"
	"fmt"
)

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

// Format implements fmt.Formatter so %x and %X encode the raw 21 address bytes
// instead of hex-encoding the ASCII string returned by String().
func (a Address) Format(s fmt.State, c rune) {
	switch c {
	case 'x', 'X':
		_, hasW := s.Width()
		_, hasP := s.Precision()
		if !hasW && !hasP && !s.Flag(' ') && !s.Flag('-') && !s.Flag('+') && !s.Flag('0') {
			var buf [2 + AddressLength*2]byte
			prefixLen := 0
			if s.Flag('#') {
				buf[0] = '0'
				buf[1] = byte(c)
				prefixLen = 2
			}
			hex.Encode(buf[prefixLen:], a[:])
			out := buf[:prefixLen+AddressLength*2]
			if c == 'X' {
				for i := prefixLen; i < len(out); i++ {
					if out[i] >= 'a' && out[i] <= 'f' {
						out[i] -= 'a' - 'A'
					}
				}
			}
			_, _ = s.Write(out)
			return
		}
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, c), a[:])
	case 'v':
		if s.Flag('#') {
			_, _ = fmt.Fprint(s, "common.Address{")
			for i, b := range a {
				if i > 0 {
					_, _ = fmt.Fprint(s, ", ")
				}
				_, _ = fmt.Fprintf(s, "%#x", b)
			}
			_, _ = fmt.Fprint(s, "}")
			return
		}
		_, hasW := s.Width()
		_, hasP := s.Precision()
		if !hasW && !hasP && !s.Flag(' ') && !s.Flag('-') && !s.Flag('0') {
			var buf [AddressLength * 2]byte
			hex.Encode(buf[:], a[:])
			_, _ = s.Write(buf[:])
			return
		}
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, 's'), a.Hex())
	case 's', 'q':
		_, hasW := s.Width()
		_, hasP := s.Precision()
		if !hasW && !hasP && !s.Flag('#') && !s.Flag(' ') && !s.Flag('-') && !s.Flag('+') && !s.Flag('0') {
			var buf [2 + AddressLength*2]byte
			if c == 'q' {
				buf[0] = '"'
				hex.Encode(buf[1:1+AddressLength*2], a[:])
				buf[1+AddressLength*2] = '"'
				_, _ = s.Write(buf[:])
				return
			}
			hex.Encode(buf[:AddressLength*2], a[:])
			_, _ = s.Write(buf[:AddressLength*2])
			return
		}
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, c), a.Hex())
	case 'd':
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, c), [AddressLength]byte(a))
	default:
		_, _ = fmt.Fprintf(s, "%%!%c(common.Address=%s)", c, a.Hex())
	}
}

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
