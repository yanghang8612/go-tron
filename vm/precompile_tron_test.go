package vm

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func putUint64Word(dst []byte, offset int, v uint64) {
	for i := 0; i < 24; i++ {
		dst[offset+i] = 0
	}
	binary.BigEndian.PutUint64(dst[offset+24:offset+32], v)
}

func isZeroWord32(b []byte) bool {
	if len(b) != 32 {
		return false
	}
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// buildPre94BatchValidateSignInput encodes standard Solidity ABI:
// (bytes32 hash, bytes[] sigs, address[] addrs).
func buildPre94BatchValidateSignInput(hash []byte, sigs [][]byte, addrs []tcommon.Address) []byte {
	n := len(sigs)
	// Header: word0=hash, word1=sigsOffset(96), word2=addrsOffset
	sigsOffset := 96
	// sigs section: count (32) + n*32 rel offsets + n*(32 len + 96 padded sig)
	sigsSectionSize := 32 + n*32 + n*(32+96)
	addrsOffset := sigsOffset + sigsSectionSize
	addrsSectionSize := 32 + len(addrs)*32
	input := make([]byte, addrsOffset+addrsSectionSize)

	copy(input[0:32], hash)
	putUint64Word(input, 32, uint64(sigsOffset))
	putUint64Word(input, 64, uint64(addrsOffset))

	// sigs array
	putUint64Word(input, sigsOffset, uint64(n))
	elemBase := n * 32
	for i, sig := range sigs {
		relOff := elemBase + i*(32+96)
		putUint64Word(input, sigsOffset+32+i*32, uint64(relOff))
		elemPos := sigsOffset + 32 + relOff
		putUint64Word(input, elemPos, uint64(len(sig)))
		copy(input[elemPos+32:], sig)
	}

	// addrs array
	putUint64Word(input, addrsOffset, uint64(len(addrs)))
	for i, addr := range addrs {
		copy(input[addrsOffset+32+i*32+12:addrsOffset+32+(i+1)*32], addr[1:])
	}
	return input
}

// buildPre94ValidateMultiSignInput encodes standard Solidity ABI:
// (address owner, uint256 permId, bytes32 msgData, bytes[] sigs).
func buildPre94ValidateMultiSignInput(owner tcommon.Address, permID uint64, msgData []byte, sigs [][]byte) []byte {
	n := len(sigs)
	sigsOffset := 128
	sigsSectionSize := 32 + n*32 + n*(32+96)
	input := make([]byte, sigsOffset+sigsSectionSize)

	copy(input[12:32], owner[1:])
	putUint64Word(input, 32, permID)
	copy(input[64:96], msgData)
	putUint64Word(input, 96, uint64(sigsOffset))

	putUint64Word(input, sigsOffset, uint64(n))
	elemBase := n * 32
	for i, sig := range sigs {
		relOff := elemBase + i*(32+96)
		putUint64Word(input, sigsOffset+32+i*32, uint64(relOff))
		elemPos := sigsOffset + 32 + relOff
		putUint64Word(input, elemPos, uint64(len(sig)))
		copy(input[elemPos+32:], sig)
	}
	return input
}

// TestPre94SignaturePrecompiles_MalformedOffsetsAndLengthsSafe verifies EXEC-02:
// pre-Proposal-#94 (SelfdestructRestrict=false) 0x09 and 0x0a never panic or OOM
// on negative/bit-63 offsets, negative relOff, bit-63 elemLen, huge elemLen,
// or oversized counts, and return clean (32 zero bytes, true, nil).
func TestPre94SignaturePrecompiles_MalformedOffsetsAndLengthsSafe(t *testing.T) {
	tvm, _, _ := newTestTVMWithDB(t)
	tvm.cfg.SelfdestructRestrict = false

	t.Run("BatchValidateSign_0x09", func(t *testing.T) {
		buildBase := func() []byte {
			// 224 bytes: header(96) + sigs.len(32) + sigs[0].relOff(32) + sigs[0].len(32) + addrs.len(32)
			in := make([]byte, 256)
			putUint64Word(in, 32, 96)  // sigsOffset
			putUint64Word(in, 64, 192) // addrsOffset
			putUint64Word(in, 96, 1)   // sigs count = 1
			putUint64Word(in, 128, 32) // sigs[0] relOff = 32 -> lenPos = 160
			putUint64Word(in, 160, 65) // sigs[0] elemLen = 65
			putUint64Word(in, 192, 1)  // addrs count = 1
			return in
		}

		cases := []struct {
			name  string
			build func() []byte
		}{
			{
				name: "bit63_sigsOffset",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 32, uint64(1)<<63)
					return in
				},
			},
			{
				name: "neg32_sigsOffset",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 32, ^uint64(31)) // -32 as int64
					return in
				},
			},
			{
				name: "bit63_addrsOffset",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 64, uint64(1)<<63)
					return in
				},
			},
			{
				name: "negative_relOff_lenPos_neg33",
				build: func() []byte {
					in := buildBase()
					// byteOffset+32 = 128; relOff = -161 -> lenPos = -33
					putUint64Word(in, 128, ^uint64(160))
					return in
				},
			},
			{
				name: "bit63_elemLen",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 160, uint64(1)<<63)
					return in
				},
			},
			{
				name: "huge_elemLen_1TiB",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 160, uint64(1)<<40)
					return in
				},
			},
			{
				name: "count_exceeds_maxBatchSignSize",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 96, maxBatchSignSize+1)
					return in
				},
			},
			{
				name: "addrs_count_exceeds_maxBatchSignSize",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 192, maxBatchSignSize+1)
					return in
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, tc.build(), 100_000)
				if err != nil || !ok || !isZeroWord32(out) {
					t.Fatalf("got (out=%x, ok=%v, err=%v), want (32 zero bytes, true, nil)", out, ok, err)
				}
			})
		}
	})

	t.Run("ValidateMultiSign_0x0a", func(t *testing.T) {
		buildBase := func() []byte {
			// 224 bytes: header(128) + sigs.len(32) + sigs[0].relOff(32) + sigs[0].len(32)
			in := make([]byte, 224)
			putUint64Word(in, 96, 128) // sigsOffset
			putUint64Word(in, 128, 1)  // sigs count = 1
			putUint64Word(in, 160, 32) // sigs[0] relOff = 32 -> lenPos = 192
			putUint64Word(in, 192, 65) // sigs[0] elemLen = 65
			return in
		}

		cases := []struct {
			name  string
			build func() []byte
		}{
			{
				name: "bit63_sigsOffset",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 96, uint64(1)<<63)
					return in
				},
			},
			{
				name: "neg32_sigsOffset",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 96, ^uint64(31)) // -32
					return in
				},
			},
			{
				name: "negative_relOff_lenPos_neg33",
				build: func() []byte {
					in := buildBase()
					// byteOffset+32 = 160; relOff = -193 -> lenPos = -33
					putUint64Word(in, 160, ^uint64(192))
					return in
				},
			},
			{
				name: "bit63_elemLen",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 192, uint64(1)<<63)
					return in
				},
			},
			{
				name: "huge_elemLen_1TiB",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 192, uint64(1)<<40)
					return in
				},
			},
			{
				name: "count_exceeds_maxMultiSignSize",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 128, maxMultiSignSize+1)
					return in
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out, _, ok, err := (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, tc.build(), 100_000)
				if err != nil || !ok || !isZeroWord32(out) {
					t.Fatalf("got (out=%x, ok=%v, err=%v), want (32 zero bytes, true, nil)", out, ok, err)
				}
			})
		}
	})

	// Direct helper checks for negative byteOffset & invalid maxCount.
	if got := parseBytesArray(make([]byte, 64), -32, maxBatchSignSize); got != nil {
		t.Fatalf("parseBytesArray negative offset should return nil, got %v", got)
	}
	if got := parseAddressArray(make([]byte, 64), -32, maxBatchSignSize); got != nil {
		t.Fatalf("parseAddressArray negative offset should return nil, got %v", got)
	}
}

// TestPre94SignaturePrecompiles_ValidVectorsUnchanged verifies valid pre-Proposal-#94
// ABI-encoded 0x09 and 0x0a inputs continue validating identically.
func TestPre94SignaturePrecompiles_ValidVectorsUnchanged(t *testing.T) {
	tvm, _, _ := newTestTVMWithDB(t)
	tvm.cfg.SelfdestructRestrict = false

	key1, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	key2, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	addr1 := crypto.PubkeyToAddress(&key1.PublicKey)
	addr2 := crypto.PubkeyToAddress(&key2.PublicKey)

	// 1. Valid 0x09 BatchValidateSign (2 valid sigs, 1 mismatched addr -> [1, 0])
	hash := sha256.Sum256([]byte("pre94-batch-validate-sign"))
	sig1, err := crypto.Sign(hash[:], key1)
	if err != nil {
		t.Fatal(err)
	}
	sig2, err := crypto.Sign(hash[:], key2)
	if err != nil {
		t.Fatal(err)
	}
	batchIn := buildPre94BatchValidateSignInput(hash[:], [][]byte{sig1, sig2}, []tcommon.Address{addr1, addr2})
	out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, batchIn, 100_000)
	if err != nil || !ok || len(out) != 32 {
		t.Fatalf("pre94 0x09 valid vector: ok=%v len=%d err=%v", ok, len(out), err)
	}
	if out[0] != 1 || out[1] != 1 {
		t.Fatalf("pre94 0x09 unexpected bitmap: got [%d, %d], want [1, 1]", out[0], out[1])
	}
	batchMismatch := buildPre94BatchValidateSignInput(hash[:], [][]byte{sig1, sig2}, []tcommon.Address{addr1, addr1})
	out, _, ok, err = (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, batchMismatch, 100_000)
	if err != nil || !ok || len(out) != 32 || out[0] != 1 || out[1] != 0 {
		t.Fatalf("pre94 0x09 mismatch vector: out=%x ok=%v err=%v", out, ok, err)
	}

	// 2. Valid 0x0a ValidateMultiSign
	tvm.StateDB.CreateAccount(addr1, corepb.AccountType_Normal)
	tvm.StateDB.SetPermissions(addr1, coretypes.MakeDefaultOwnerPermission(addr1), nil, nil)

	msgData := make([]byte, 32)
	msgData[31] = 0x42
	var combine [21 + 4 + 32]byte
	copy(combine[0:21], addr1[:])
	copy(combine[25:57], msgData)
	multiHash := sha256.Sum256(combine[:])
	multiSig, err := crypto.Sign(multiHash[:], key1)
	if err != nil {
		t.Fatal(err)
	}
	multiIn := buildPre94ValidateMultiSignInput(addr1, 0, msgData, [][]byte{multiSig})
	out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, multiIn, 100_000)
	if err != nil || !ok || len(out) != 32 || out[31] != 1 {
		t.Fatalf("pre94 0x0a valid vector: out=%x ok=%v err=%v", out, ok, err)
	}
}
