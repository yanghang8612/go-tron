package p2p

import (
	"encoding/binary"
	"fmt"
	"io"
)

// varint32Size returns the encoded byte length of v as an unsigned varint.
func varint32Size(v uint32) int {
	var buf [5]byte
	return binary.PutUvarint(buf[:], uint64(v))
}

// WriteVarint32 writes v as a protobuf-style varint (1-5 bytes, LSB first).
func WriteVarint32(w io.Writer, v uint32) error {
	var buf [5]byte
	n := binary.PutUvarint(buf[:], uint64(v))
	_, err := w.Write(buf[:n])
	return err
}

// ReadVarint32 reads a protobuf-style varint from r. Reads at most 5 bytes.
// Returns an error on overflow (>32 bits) or unterminated sequences.
func ReadVarint32(r io.Reader) (uint32, error) {
	var b [1]byte
	return readVarint32Into(r, b[:])
}

// readVarint32Into is ReadVarint32 with a caller-owned one-byte scratch.
func readVarint32Into(r io.Reader, b []byte) (uint32, error) {
	n, _, err := readVarint32WithLen(r, b)
	return n, err
}

func readVarint32WithLen(r io.Reader, b []byte) (uint32, int, error) {
	if br, ok := r.(io.ByteReader); ok {
		var result uint64
		for i := 0; i < 5; i++ {
			c, err := br.ReadByte()
			if err != nil {
				return 0, i, err
			}
			result |= uint64(c&0x7F) << (7 * i)
			if c&0x80 == 0 {
				if result > 0xFFFFFFFF {
					return 0, i + 1, fmt.Errorf("varint32 overflow")
				}
				return uint32(result), i + 1, nil
			}
		}
		return 0, 5, fmt.Errorf("varint32 too long (>5 bytes)")
	}
	if len(b) == 0 {
		var one [1]byte
		b = one[:]
	}
	var result uint64
	for i := 0; i < 5; i++ {
		if _, err := io.ReadFull(r, b[:1]); err != nil {
			return 0, i, err
		}
		result |= uint64(b[0]&0x7F) << (7 * i)
		if b[0]&0x80 == 0 {
			if result > 0xFFFFFFFF {
				return 0, i + 1, fmt.Errorf("varint32 overflow")
			}
			return uint32(result), i + 1, nil
		}
	}
	return 0, 5, fmt.Errorf("varint32 too long (>5 bytes)")
}
