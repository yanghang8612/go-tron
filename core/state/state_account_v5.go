package state

import (
	"bytes"

	"github.com/ethereum/go-ethereum/rlp"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

// V5 retains the five-field RLP envelope and the exact storage-core bytes.
// Root: empty means EmptyKVRoot; 32 bytes preserve any explicit root.
// Code hash: empty means zero; {1} references a canonical 32-byte core CodeHash;
// {2} means Keccak256(empty code); 32 bytes preserve an independent hash.
// A core hash of a different length or
// value is never inferred or dropped. Codec-2 cores restore a matching address
// from the enclosing row owner; unknown fields remain opaque and self-contained.
const (
	stateAccountV5CoreCodeHashReference  byte = 1
	stateAccountV5EmptyCodeHashReference byte = 2
)

var stateAccountV5EmptyCodeHash = tcommon.Keccak256(nil)

func stateAccountV5ReferencesCodeHash(core []byte, hash tcommon.Hash) bool {
	if hash == (tcommon.Hash{}) || hash == stateAccountV5EmptyCodeHash || !types.IsAccountStorageCoreV4(core) {
		return false
	}
	inner, err := types.AccountStorageCoreV4CodeHash(core)
	return err == nil && bytes.Equal(inner, hash[:])
}

func stateAccountV5TrailerSize(root tcommon.Hash, generation uint64, hash tcommon.Hash, reference bool) int {
	n := 1 + rlp.IntSize(generation) + 1
	if root != EmptyKVRoot {
		n += tcommon.HashLength
	}
	if hash != (tcommon.Hash{}) && hash != stateAccountV5EmptyCodeHash && !reference {
		n += tcommon.HashLength
	}
	return n
}

func stateAccountV5EncodedSize(core []byte, root tcommon.Hash, generation uint64, hash tcommon.Hash) int {
	n := rlp.IntSize(StateAccountVersion) + rlpBytesSize(core) + stateAccountV5TrailerSize(root, generation, hash, stateAccountV5ReferencesCodeHash(core, hash))
	return int(rlp.ListSize(uint64(n)))
}

func stateAccountV5EncodedSizeFromCoreSize(coreSize int, root tcommon.Hash, generation uint64, hash tcommon.Hash, reference bool) int {
	n := rlp.IntSize(StateAccountVersion) + rlpBytesSizeFromNonUnitLength(coreSize) + stateAccountV5TrailerSize(root, generation, hash, reference)
	return int(rlp.ListSize(uint64(n)))
}

func appendStateAccountV5Prefix(dst []byte, coreSize int, root tcommon.Hash, generation uint64, hash tcommon.Hash, reference bool) []byte {
	n := rlp.IntSize(StateAccountVersion) + rlpBytesSizeFromNonUnitLength(coreSize) + stateAccountV5TrailerSize(root, generation, hash, reference)
	dst = reserveStateAccountV5(dst, int(rlp.ListSize(uint64(n))))
	dst = appendRLPSize(dst, 0xc0, 0xf7, n)
	dst = rlp.AppendUint64(dst, StateAccountVersion)
	return appendRLPSize(dst, 0x80, 0xb7, coreSize)
}

func reserveStateAccountV5(dst []byte, size int) []byte {
	if cap(dst)-len(dst) < size {
		grown := make([]byte, len(dst), len(dst)+size)
		copy(grown, dst)
		return grown
	}
	return dst
}

func appendStateAccountV5Trailer(dst []byte, root tcommon.Hash, generation uint64, hash tcommon.Hash, reference bool) []byte {
	if root == EmptyKVRoot {
		dst = append(dst, 0x80)
	} else {
		dst = append(dst, 0xa0)
		dst = append(dst, root[:]...)
	}
	dst = rlp.AppendUint64(dst, generation)
	switch {
	case hash == (tcommon.Hash{}):
		return append(dst, 0x80)
	case hash == stateAccountV5EmptyCodeHash:
		return append(dst, stateAccountV5EmptyCodeHashReference)
	case reference:
		return append(dst, stateAccountV5CoreCodeHashReference)
	default:
		dst = append(dst, 0xa0)
		return append(dst, hash[:]...)
	}
}

func appendStateAccountV5Fields(dst, core []byte, root tcommon.Hash, generation uint64, hash tcommon.Hash) []byte {
	reference := stateAccountV5ReferencesCodeHash(core, hash)
	n := rlp.IntSize(StateAccountVersion) + rlpBytesSize(core) + stateAccountV5TrailerSize(root, generation, hash, reference)
	dst = reserveStateAccountV5(dst, int(rlp.ListSize(uint64(n))))
	dst = appendRLPSize(dst, 0xc0, 0xf7, n)
	dst = rlp.AppendUint64(dst, StateAccountVersion)
	dst = appendRLPBytes(dst, core)
	return appendStateAccountV5Trailer(dst, root, generation, hash, reference)
}

// isCanonicalFlatStateAccountV5 reports whether data is already a canonical
// version-5 flat AccountLatest envelope with EmptyKVRoot, matching the exact
// output of appendStateAccountV5Fields(nil, core, EmptyKVRoot, gen, codeHash).
func isCanonicalFlatStateAccountV5(data []byte) bool {
	content, trailing, err := rlp.SplitList(data)
	if err != nil || len(trailing) != 0 {
		return false
	}
	version, content, err := rlp.SplitUint64(content)
	if err != nil || version != StateAccountVersion {
		return false
	}
	core, content, err := rlp.SplitString(content)
	if err != nil || !types.IsAccountStorageCoreV4(core) {
		return false
	}
	// Canonical flat V5 elides EmptyKVRoot as empty RLP bytes (0x80).
	root, content, err := rlp.SplitString(content)
	if err != nil || len(root) != 0 {
		return false
	}
	_, content, err = rlp.SplitUint64(content)
	if err != nil {
		return false
	}
	codeHash, content, err := rlp.SplitString(content)
	if err != nil || len(content) != 0 {
		return false
	}
	switch len(codeHash) {
	case 0:
		return true
	case 1:
		if codeHash[0] == stateAccountV5EmptyCodeHashReference {
			return true
		}
		if codeHash[0] != stateAccountV5CoreCodeHashReference {
			return false
		}
		inner, err := types.AccountStorageCoreV4CodeHash(core)
		if err != nil || len(inner) != tcommon.HashLength {
			return false
		}
		var h tcommon.Hash
		copy(h[:], inner)
		return h != (tcommon.Hash{}) && h != stateAccountV5EmptyCodeHash
	case tcommon.HashLength:
		var h tcommon.Hash
		copy(h[:], codeHash)
		return h != (tcommon.Hash{}) && h != stateAccountV5EmptyCodeHash && !stateAccountV5ReferencesCodeHash(core, h)
	default:
		return false
	}
}
