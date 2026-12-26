package common

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"sync"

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
	return BytesToHash(FromHex(s))
}

// ParseHashHex strictly parses a 64-character hex string (with optional 0x/0X
// prefix) into a 32-byte Hash, rejecting malformed or wrong-length inputs.
func ParseHashHex(s string) (Hash, error) {
	if len(s) >= 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X') {
		s = s[2:]
	}
	if len(s) != HashLength*2 {
		return Hash{}, fmt.Errorf("invalid hash hex length %d (want %d)", len(s), HashLength*2)
	}
	var h Hash
	if _, err := hex.Decode(h[:], []byte(s)); err != nil {
		return Hash{}, err
	}
	return h, nil
}

func Sha256(data []byte) Hash {
	return sha256.Sum256(data)
}

func (h Hash) Bytes() []byte  { return h[:] }
func (h Hash) Hex() string    { return hex.EncodeToString(h[:]) }
func (h Hash) String() string { return h.Hex() }

// Format implements fmt.Formatter so %x and %X encode the raw 32 hash bytes
// instead of hex-encoding the ASCII string returned by String().
func (h Hash) Format(s fmt.State, c rune) {
	switch c {
	case 'x', 'X':
		_, hasW := s.Width()
		_, hasP := s.Precision()
		if !hasW && !hasP && !s.Flag(' ') && !s.Flag('-') && !s.Flag('+') && !s.Flag('0') {
			var buf [2 + HashLength*2]byte
			prefixLen := 0
			if s.Flag('#') {
				buf[0] = '0'
				buf[1] = byte(c)
				prefixLen = 2
			}
			hex.Encode(buf[prefixLen:], h[:])
			out := buf[:prefixLen+HashLength*2]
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
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, c), h[:])
	case 'v':
		if s.Flag('#') {
			_, _ = fmt.Fprint(s, "common.Hash{")
			for i, b := range h {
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
			var buf [HashLength * 2]byte
			hex.Encode(buf[:], h[:])
			_, _ = s.Write(buf[:])
			return
		}
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, 's'), h.Hex())
	case 's', 'q':
		_, hasW := s.Width()
		_, hasP := s.Precision()
		if !hasW && !hasP && !s.Flag('#') && !s.Flag(' ') && !s.Flag('-') && !s.Flag('+') && !s.Flag('0') {
			var buf [2 + HashLength*2]byte
			if c == 'q' {
				buf[0] = '"'
				hex.Encode(buf[1:1+HashLength*2], h[:])
				buf[1+HashLength*2] = '"'
				_, _ = s.Write(buf[:])
				return
			}
			hex.Encode(buf[:HashLength*2], h[:])
			_, _ = s.Write(buf[:HashLength*2])
			return
		}
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, c), h.Hex())
	case 'd':
		_, _ = fmt.Fprintf(s, fmt.FormatString(s, c), [HashLength]byte(h))
	default:
		_, _ = fmt.Fprintf(s, "%%!%c(common.Hash=%s)", c, h.Hex())
	}
}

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

type keccakState interface {
	hash.Hash
	Read([]byte) (int, error)
}

type pooledKeccak256 struct {
	h   keccakState
	in  [544]byte // 4x Keccak-256 rate (136B); staging input prevents interface Write from escaping caller buffers.
	buf [HashLength]byte
}

var legacyKeccak256Pool = sync.Pool{
	New: func() any {
		return &pooledKeccak256{h: sha3.NewLegacyKeccak256().(keccakState)}
	},
}

func Keccak256(data []byte) Hash {
	p := legacyKeccak256Pool.Get().(*pooledKeccak256)
	p.h.Reset()
	for len(data) > 0 {
		n := copy(p.in[:], data)
		_, _ = p.h.Write(p.in[:n])
		data = data[n:]
	}
	_, _ = p.h.Read(p.buf[:])
	result := Hash(p.buf)
	legacyKeccak256Pool.Put(p)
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
