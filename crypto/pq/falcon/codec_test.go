package falcon

import (
	"bytes"
	"testing"
)

func TestCompDecodeExactLength(t *testing.T) {
	const logn = 9
	var polynomial [1 << logn]int16
	polynomial[0] = 128 // one extra bit, with seven unused bits in the final byte
	src := make([]byte, 9*len(polynomial)/8+1)
	if !comp_encode(logn, polynomial[:], src) {
		t.Fatal("comp_encode failed")
	}
	var decoded [1 << logn]int16
	if err := comp_decode(logn, src, decoded[:]); err != nil || decoded != polynomial {
		t.Fatalf("canonical decode failed: %v", err)
	}
	for _, pad := range []byte{0, 1} {
		for n := 1; n <= SignatureMaxSize-41-len(src); n++ {
			if err := comp_decode(logn, append(src, bytes.Repeat([]byte{pad}, n)...), decoded[:]); err == nil {
				t.Errorf("accepted %d trailing %02x bytes", n, pad)
			}
		}
	}
	src[len(src)-1] |= 1
	if err := comp_decode(logn, src, decoded[:]); err == nil {
		t.Fatal("accepted a non-zero unused bit")
	}
}
