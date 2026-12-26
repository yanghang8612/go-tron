//go:build !sapling

package zksnark

import "fmt"

// Available reports whether the Sapling Pedersen backend is linked into this
// binary.
func Available() bool {
	return false
}

// Combine is the no-CGO fallback: returns ErrPedersenUnimplemented. Build
// with `-tags=sapling` to link the cgo backend.
func Combine(depth int, left, right PedersenHash) (PedersenHash, error) {
	if depth < 0 || depth >= 63 {
		return PedersenHash{}, fmt.Errorf("zksnark: merkle depth %d out of range [0, 63)", depth)
	}
	_ = left
	_ = right
	return PedersenHash{}, ErrPedersenUnimplemented
}

// Uncommitted is the no-CGO fallback. See Combine.
func Uncommitted() (PedersenHash, error) {
	return PedersenHash{}, ErrPedersenUnimplemented
}
