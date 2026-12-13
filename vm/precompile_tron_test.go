package vm

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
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
			name    string
			build   func() []byte
			wantOOB bool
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
					putUint64Word(in, 96, ^uint64(31)) // -32 -> intValueSafe saturates -> offset > words-1 -> empty
					return in
				},
			},
			{
				name: "negative_relOff_lenPos_oob",
				build: func() []byte {
					in := buildBase()
					// element relOff saturates to Integer.MAX_VALUE -> length word index OOB -> AIOOBE
					putUint64Word(in, 160, ^uint64(192))
					return in
				},
				wantOOB: true,
			},
			{
				name: "bit63_elemLen",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 192, uint64(1)<<63)
					return in
				},
				// intValueSafe saturates to MaxInt32 -> HotSpot VM array limit OOM outside inner try.
				wantOOB: true,
			},
			{
				name: "huge_elemLen_1TiB",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 192, uint64(1)<<40)
					return in
				},
				// intValueSafe saturates to MaxInt32 -> HotSpot VM array limit OOM outside inner try.
				wantOOB: true,
			},
			{
				name: "count_exceeds_maxMultiSignSize_truncated_oob",
				build: func() []byte {
					in := buildBase()
					putUint64Word(in, 128, maxMultiSignSize+1)
					return in
				},
				wantOOB: true,
			},
			{
				name: "count_exceeds_maxMultiSignSize_in_bounds",
				build: func() []byte {
					sig := make([]byte, 65)
					sigs := make([][]byte, maxMultiSignSize+1)
					for i := range sigs {
						sigs[i] = sig
					}
					return buildPre94ValidateMultiSignInput(tcommon.Address{0x41, 0x01}, 0, make([]byte, 32), sigs)
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out, _, ok, err := (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, tc.build(), 100_000)
				if tc.wantOOB {
					if !errors.Is(err, ErrPrecompileUnknown) || ok {
						t.Fatalf("got (out=%x, ok=%v, err=%v), want ErrPrecompileUnknown and ok=false", out, ok, err)
					}
					return
				}
				if err != nil || !ok || !isZeroWord32(out) {
					t.Fatalf("got (out=%x, ok=%v, err=%v), want (32 zero bytes, true, nil)", out, ok, err)
				}
			})
		}
	})

	// Direct helper checks for negative word offsets.
	if _, err := extractBytesArrayWordIndex(make([]byte, 64), -1); !errors.Is(err, ErrPrecompileUnknown) || errors.Is(err, ErrPrecompileJVMOOM) {
		t.Fatalf("extractBytesArrayWordIndex negative offset = %v, want non-OOM ErrPrecompileUnknown", err)
	}
	if _, oob := extractBytes32ArrayWordIndex(make([]byte, 64), -1); !oob {
		t.Fatal("extractBytes32ArrayWordIndex negative offset should report oob=true")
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

// TestPre94SignaturePrecompiles_JavaWordIndexParity verifies EXEC-02 parity
// with java-tron PrecompiledContracts.extractBytesArray / extractBytes32Array
// when SelfdestructRestrict=false:
//   - declared elemLen > len(data)+65 (e.g. 512 or MaxInt32) recovers valid sig
//     via virtual zero-padding without allocating elemLen bytes;
//   - misaligned byte offsets (97 -> word 3, 129 -> word 4) decode by word index;
//   - high-byte offset words saturate via DataWord.intValueSafe;
//   - missing element-offset/length words abort extraction with oob=true
//     (0x09 returns all-zero discarding prior valid sig; 0x0a raises ErrPrecompileUnknown);
//   - 0x0a seenSig deduplication preserves exact logical byte-slice equality
//     across differing padded lengths and O(input) memory for MaxInt32.
func TestPre94SignaturePrecompiles_JavaWordIndexParity(t *testing.T) {
	tvm, _, _ := newTestTVMWithDB(t)
	tvm.cfg.SelfdestructRestrict = false

	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	addr := crypto.PubkeyToAddress(&key.PublicKey)
	tvm.StateDB.CreateAccount(addr, corepb.AccountType_Normal)
	tvm.StateDB.SetPermissions(addr, coretypes.MakeDefaultOwnerPermission(addr), nil, nil)

	batchHash := sha256.Sum256([]byte("pre94-java-parity-0x09"))
	batchSig, err := crypto.Sign(batchHash[:], key)
	if err != nil {
		t.Fatal(err)
	}

	msgData := make([]byte, 32)
	msgData[31] = 0x9c
	multiHash := hashForMultiSign(addr, 0, msgData)
	multiSig, err := crypto.Sign(multiHash[:], key)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("elemLen_512_valid_and_HotSpot_VM_limit_and_merge_overflow", func(t *testing.T) {
		// elemLen = 512 (> len(data)+65): recovers validly on both 0x09 and 0x0a.
		in09 := buildPre94BatchValidateSignInput(batchHash[:], [][]byte{batchSig}, []tcommon.Address{addr})
		if len(in09) != 352 {
			t.Fatalf("expected 352-byte fixture, got %d", len(in09))
		}
		putUint64Word(in09, 160, 512)
		out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, in09, 100_000)
		if err != nil || !ok || len(out) != 32 || out[0] != 1 {
			t.Fatalf("0x09 elemLen=512: got (out=%x, ok=%v, err=%v), want out[0]=1", out, ok, err)
		}

		in0a := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
		if len(in0a) != 320 {
			t.Fatalf("expected 320-byte fixture, got %d", len(in0a))
		}
		putUint64Word(in0a, 192, 512)
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0a, 100_000)
		if err != nil || !ok || len(out) != 32 || out[31] != 1 {
			t.Fatalf("0x0a elemLen=512: got (out=%x, ok=%v, err=%v), want out[31]=1", out, ok, err)
		}

		// HotSpot VM array limit (MaxInt32 and MaxInt32-1):
		// Arrays.copyOfRange throws OutOfMemoryError deterministically ->
		// 0x09 catches Throwable (32 zero bytes, ok=true, err=nil);
		// 0x0a propagates uncaught outside inner try as fatal ErrPrecompileJVMOOM (wraps ErrPrecompileUnknown).
		for _, elemLen := range []uint64{math.MaxInt32, math.MaxInt32 - 1} {
			in09Lim := buildPre94BatchValidateSignInput(batchHash[:], [][]byte{batchSig}, []tcommon.Address{addr})
			putUint64Word(in09Lim, 160, elemLen)
			out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, in09Lim, 100_000)
			if err != nil || !ok || !isZeroWord32(out) {
				t.Fatalf("0x09 elemLen=%d: got (out=%x, ok=%v, err=%v), want (32 zero bytes, true, nil)", elemLen, out, ok, err)
			}

			in0aLim := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
			putUint64Word(in0aLim, 192, elemLen)
			out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0aLim, 100_000)
			if !errors.Is(err, ErrPrecompileJVMOOM) || !errors.Is(err, ErrPrecompileUnknown) || ok {
				t.Fatalf("0x0a elemLen=%d: got (out=%x, ok=%v, err=%v), want (ErrPrecompileJVMOOM, false)", elemLen, out, ok, err)
			}
		}

		// 0x0a ByteUtil.merge(recoveredAddr, sign) merged-array ceiling:
		//   - maxJavaByteArrayLen - 21 = 2,147,483,624 -> merged len = MaxInt32-2 -> succeeds!
		//   - 2,147,483,625 / 2,147,483,626 -> merged len = MaxInt32-1 / MaxInt32 -> HotSpot OOM in inner try -> DATA_FALSE!
		//   - MaxInt32-20 / MaxInt32-2 -> signed int32 overflow -> NegativeArraySizeException in inner try -> DATA_FALSE!
		// (Meanwhile 0x09 does not call ByteUtil.merge and recovers validly for all of these.)
		const maxMergeSafe = uint64(maxJavaByteArrayLen - tcommon.AddressLength)
		in0aBoundaryOK := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
		putUint64Word(in0aBoundaryOK, 192, maxMergeSafe)
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0aBoundaryOK, 100_000)
		if err != nil || !ok || len(out) != 32 || out[31] != 1 {
			t.Fatalf("0x0a elemLen=%d (max merge-safe): got (out=%x, ok=%v, err=%v), want out[31]=1", maxMergeSafe, out, ok, err)
		}

		for _, elemLen := range []uint64{maxMergeSafe + 1, maxMergeSafe + 2, math.MaxInt32 - 20, math.MaxInt32 - 2} {
			in09Merge := buildPre94BatchValidateSignInput(batchHash[:], [][]byte{batchSig}, []tcommon.Address{addr})
			putUint64Word(in09Merge, 160, elemLen)
			out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, in09Merge, 100_000)
			if err != nil || !ok || len(out) != 32 || out[0] != 1 {
				t.Fatalf("0x09 elemLen=%d: got (out=%x, ok=%v, err=%v), want out[0]=1", elemLen, out, ok, err)
			}

			in0aMerge := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
			putUint64Word(in0aMerge, 192, elemLen)
			out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0aMerge, 100_000)
			if err != nil || !ok || !isZeroWord32(out) {
				t.Fatalf("0x0a elemLen=%d (merge VM-limit/int32 overflow): got (out=%x, ok=%v, err=%v), want (DATA_FALSE, true, nil)", elemLen, out, ok, err)
			}
		}
	})

	t.Run("misaligned_offset_97_and_129_word_index", func(t *testing.T) {
		// 0x09: sigsOffset = 97 (word index 97/32 == 3), addrsOffset = 289 (word index 289/32 == 9).
		in09 := buildPre94BatchValidateSignInput(batchHash[:], [][]byte{batchSig}, []tcommon.Address{addr})
		putUint64Word(in09, 32, 97)
		putUint64Word(in09, 64, 289)
		putUint64Word(in09, 128, 33) // elem0 relOff = 33 -> 33/32 == 1
		out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, in09, 100_000)
		if err != nil || !ok || len(out) != 32 || out[0] != 1 {
			t.Fatalf("0x09 misaligned offset 97: got (out=%x, ok=%v, err=%v), want out[0]=1", out, ok, err)
		}

		// 0x0a: sigsOffset = 129 (word index 129/32 == 4), elem0 relOff = 33 (word index 1).
		in0a := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
		putUint64Word(in0a, 96, 129)
		putUint64Word(in0a, 160, 33)
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0a, 100_000)
		if err != nil || !ok || len(out) != 32 || out[31] != 1 {
			t.Fatalf("0x0a misaligned offset 129: got (out=%x, ok=%v, err=%v), want out[31]=1", out, ok, err)
		}
	})

	t.Run("high_byte_saturation", func(t *testing.T) {
		// Top-level sigsOffset with non-zero high byte saturates to Integer.MAX_VALUE:
		// offset > words.length-1 -> empty sigs -> DATA_FALSE (does NOT read low-64 offset 96/128).
		in09 := buildPre94BatchValidateSignInput(batchHash[:], [][]byte{batchSig}, []tcommon.Address{addr})
		in09[32] = 0x01 // word[1] high byte set; low byte remains 96
		out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, in09, 100_000)
		if err != nil || !ok || !isZeroWord32(out) {
			t.Fatalf("0x09 high-byte sigsOffset: got (out=%x, ok=%v, err=%v), want all-zero success", out, ok, err)
		}

		in0a := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
		in0a[96] = 0x01 // word[3] high byte set; low byte remains 128
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0a, 100_000)
		if err != nil || !ok || !isZeroWord32(out) {
			t.Fatalf("0x0a high-byte sigsOffset: got (out=%x, ok=%v, err=%v), want DATA_FALSE", out, ok, err)
		}

		// Per-element relOff with non-zero high byte saturates -> length word index OOB:
		// 0x09 catches AIOOBE -> all-zero; 0x0a propagates -> ErrPrecompileUnknown.
		in09Elem := buildPre94BatchValidateSignInput(batchHash[:], [][]byte{batchSig}, []tcommon.Address{addr})
		in09Elem[128] = 0x01 // elem0 relOff high byte set
		out, _, ok, err = (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, in09Elem, 100_000)
		if err != nil || !ok || !isZeroWord32(out) {
			t.Fatalf("0x09 high-byte elem relOff: got (out=%x, ok=%v, err=%v), want all-zero success", out, ok, err)
		}

		in0aElem := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
		in0aElem[160] = 0x01 // elem0 relOff high byte set
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0aElem, 100_000)
		if !errors.Is(err, ErrPrecompileUnknown) || ok {
			t.Fatalf("0x0a high-byte elem relOff: got (out=%x, ok=%v, err=%v), want ErrPrecompileUnknown", out, ok, err)
		}
	})

	t.Run("missing_word_oob_discards_prior_valid_element", func(t *testing.T) {
		// 0x09: element 0 is a VALID signature, element 1 points past input end ->
		// AIOOBE must discard element 0 and return 32 all-zero bytes (not [1, 0, ...]).
		in09 := buildPre94BatchValidateSignInput(batchHash[:], [][]byte{batchSig, batchSig}, []tcommon.Address{addr, addr})
		// sigs[1] relOff word sits at sigsOffset(96) + 32 + 32 = 160. Point it past EOF.
		putUint64Word(in09, 160, 10_000)
		out, _, ok, err := (&batchValidateSign{}).RunWithStatus(tvm, zeroCaller, in09, 100_000)
		if err != nil || !ok || !isZeroWord32(out) {
			t.Fatalf("0x09 second-elem oob must return all-zero (discarding elem 0), got (out=%x, ok=%v, err=%v)", out, ok, err)
		}

		// 0x0a: element 0 is a VALID signature, element 1 points past input end ->
		// uncaught AIOOBE propagates as ErrPrecompileUnknown.
		in0a := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig, multiSig})
		// sigs[1] relOff word sits at sigsOffset(128) + 32 + 32 = 192. Point it past EOF.
		putUint64Word(in0a, 192, 10_000)
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, in0a, 100_000)
		if !errors.Is(err, ErrPrecompileUnknown) || ok {
			t.Fatalf("0x0a second-elem oob must return ErrPrecompileUnknown, got (out=%x, ok=%v, err=%v)", out, ok, err)
		}
	})

	t.Run("0x0a_dedup_across_differing_and_equal_padded_lengths", func(t *testing.T) {
		// Owner permission with threshold=2 and key weight=1 so we can observe
		// whether a second signature from the same signer is skipped (weight=1 < 2 -> false)
		// or treated as a different sig (MultiSigCheckV2=true -> ErrAlreadyTimeOut;
		// MultiSigCheckV2=false -> weight=2 >= 2 -> true).
		perm := &corepb.Permission{
			Type:           corepb.Permission_Owner,
			Id:             0,
			PermissionName: "owner",
			Threshold:      2,
			Keys:           []*corepb.Key{{Address: addr.Bytes(), Weight: 1}},
		}
		tvm.StateDB.SetPermissions(addr, perm, nil, nil)

		// Helper to build a 2-sig pre-#94 0x0a input with customizable elemLen0, elemLen1,
		// and optional non-zero byte at offset 70 of sig1.
		buildTwoSig := func(len0, len1 uint64, trimTail bool, mutateByte70 byte) []byte {
			in := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig, multiSig})
			// sigsOffset=128, count at 128, relOff0 at 160 (=64), relOff1 at 192 (=192).
			// elem0 len at 128+32+64 = 224, elem0 data at 256..351 (96 bytes).
			// elem1 len at 128+32+192 = 352, elem1 data at 384..479 (96 bytes).
			putUint64Word(in, 224, len0)
			putUint64Word(in, 352, len1)
			if mutateByte70 != 0 {
				in[384+70] = mutateByte70
			}
			if trimTail {
				// Truncate right after elem1's 65-byte sig so bytes [65, len1) are
				// virtually zero-padded while elem0 has explicit zeros in [65, 96).
				in = in[:384+65]
			}
			return in
		}

		// Case A: same 65B prefix, different logical lengths (65 vs 512) -> distinct sigs!
		diffLenIn := buildTwoSig(65, 512, false, 0)
		tvm.cfg.MultiSigCheckV2 = true
		_, _, ok, err := (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, diffLenIn, 100_000)
		if !errors.Is(err, ErrAlreadyTimeOut) || ok {
			t.Fatalf("MultiSigCheckV2=true differing padded lengths (65 vs 512): got (ok=%v, err=%v), want ErrAlreadyTimeOut", ok, err)
		}
		tvm.cfg.MultiSigCheckV2 = false
		out, _, ok, err := (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, diffLenIn, 100_000)
		if err != nil || !ok || len(out) != 32 || out[31] != 1 {
			t.Fatalf("MultiSigCheckV2=false differing padded lengths (65 vs 512): got (out=%x, ok=%v, err=%v), want weight=2 -> true", out, ok, err)
		}

		// Case B: same 65B prefix, same logical length (512 vs 512) with NON-overlapping
		// payloads: elem0 has all 512 bytes physically present in input (65B sig + 447 explicit zeros),
		// while elem1 sits at EOF with only 65B present (remaining 447B virtually zero-padded).
		// Both logically equal sig65 || 0x00*447 -> EXACT dup skipped!
		buildNonOverlappingEqual512 := func() []byte {
			// word 0..3: header (0..127), word 3 = sigsOffset = 128 (idx 4)
			// word 4 (128): count = 2
			// word 5 (160): relOff0 = 64 -> bytesOffset0 = 2 -> len0 at word 7 (224), data0 at word 8 (256..767)
			// word 6 (192): relOff1 = 608 (19*32) -> bytesOffset1 = 19 -> len1 at word 24 (768), data1 at word 25 (800..864)
			in := make([]byte, 800+65)
			copy(in[12:32], addr[1:])
			putUint64Word(in, 32, 0)
			copy(in[64:96], msgData)
			putUint64Word(in, 96, 128)
			putUint64Word(in, 128, 2)
			putUint64Word(in, 160, 2*32)
			putUint64Word(in, 192, 19*32)
			putUint64Word(in, 224, 512)
			copy(in[256:256+65], multiSig)
			// bytes 256+65 .. 767 are explicit zeros (447 bytes)
			putUint64Word(in, 768, 512)
			copy(in[800:800+65], multiSig)
			// EOF right after 65B so elem1's remaining 447B are virtually zero-padded
			return in
		}
		sameLenPaddedIn := buildNonOverlappingEqual512()
		tvm.cfg.MultiSigCheckV2 = true
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, sameLenPaddedIn, 100_000)
		if err != nil || !ok || !isZeroWord32(out) {
			t.Fatalf("MultiSigCheckV2=true equal logical padded length (512 vs 512): got (out=%x, ok=%v, err=%v), want exact dup skipped -> DATA_FALSE", out, ok, err)
		}
		tvm.cfg.MultiSigCheckV2 = false
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, sameLenPaddedIn, 100_000)
		if err != nil || !ok || !isZeroWord32(out) {
			t.Fatalf("MultiSigCheckV2=false equal logical padded length (512 vs 512): got (out=%x, ok=%v, err=%v), want exact dup skipped (weight=1 < 2) -> DATA_FALSE", out, ok, err)
		}

		// Case C: largest merge-safe logical length = maxJavaByteArrayLen - AddressLength (2,147,483,624):
		//   - two distinct payloads (byte 70 differs: 0x01 vs 0x00) -> ErrAlreadyTimeOut with O(input) memory;
		//   - two entries pointing to the same huge payload -> exact dup skipped without OOM!
		const maxMergeSafeLen = uint64(maxJavaByteArrayLen - tcommon.AddressLength)
		hugeDiffByteIn := buildTwoSig(maxMergeSafeLen, maxMergeSafeLen, false, 0x01)
		tvm.cfg.MultiSigCheckV2 = true
		_, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, hugeDiffByteIn, 100_000)
		if !errors.Is(err, ErrAlreadyTimeOut) || ok {
			t.Fatalf("MultiSigCheckV2=true maxMergeSafeLen differing tail byte: got (ok=%v, err=%v), want ErrAlreadyTimeOut", ok, err)
		}
		hugeSameIn := buildTwoSig(maxMergeSafeLen, maxMergeSafeLen, false, 0)
		// Point both relOff0 and relOff1 at elem0 (relOff = 64 -> lenWord at 224 = maxMergeSafeLen).
		putUint64Word(hugeSameIn, 192, 64)
		out, _, ok, err = (&validateMultiSign{}).RunWithStatus(tvm, zeroCaller, hugeSameIn, 100_000)
		if err != nil || !ok || !isZeroWord32(out) {
			t.Fatalf("MultiSigCheckV2=true equal maxMergeSafeLen padded slices: got (out=%x, ok=%v, err=%v), want exact dup skipped -> DATA_FALSE", out, ok, err)
		}
	})

	t.Run("nested_A_calls_B_calls_0x0a_OOM_escapes_vs_AIOOBE_caught", func(t *testing.T) {
		if got := ErrPrecompileJVMOOM.Error(); got != "Unknown Throwable" {
			t.Fatalf("ErrPrecompileJVMOOM.Error() = %q, want %q", got, "Unknown Throwable")
		}

		// Build contract C (trivial leaf called by B to generate a child internalTx),
		// contract B (factor 2.0x: emits LOG0, calls C, copies calldata and calls 0x0a),
		// and contract A (factor 1.0x: emits LOG0, forwards calldata to B, returns [status, 0xaa]).
		addrA := tcommon.Address{0x41, 0xa1}
		addrB := tcommon.Address{0x41, 0xb1}
		addrC := tcommon.Address{0x41, 0xc1}
		caller := tcommon.Address{0x41, 0x01}

		codeC := []byte{byte(STOP)}

		var codeB []byte
		codeB = append(codeB,
			// Emit child LOG0 (empty) so we can assert child logs are discarded on OOM.
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(LOG0),
			// Call leaf C so B accumulates a child internal transaction (B -> C).
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x00, byte(PUSH20),
		)
		codeB = append(codeB, addrC[1:]...)
		codeB = append(codeB,
			byte(PUSH2), 0x27, 0x10, byte(CALL), byte(POP),
			// CALLDATACOPY(0, 0, CALLDATASIZE)
			byte(CALLDATASIZE), byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(CALLDATACOPY),
			// CALL(gas=50000, addr=0x0a, value=0, inOff=0, inSize=CALLDATASIZE, outOff=0, outSize=32)
			byte(PUSH1), 0x20, byte(PUSH1), 0x00,
			byte(CALLDATASIZE), byte(PUSH1), 0x00,
			byte(PUSH1), 0x00,
			byte(PUSH1), 0x0a,
			byte(PUSH2), 0xc3, 0x50,
			byte(CALL), byte(POP),
			byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(MSTORE8),
			byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(RETURN),
		)

		var codeA []byte
		codeA = append(codeA,
			// Emit entry-frame LOG0 (data byte 0xaa) to verify pre-Osaka retention vs Osaka clearing.
			byte(PUSH1), 0xaa, byte(PUSH1), 0x00, byte(MSTORE8),
			byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(LOG0),
			byte(CALLDATASIZE), byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(CALLDATACOPY),
			byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(CALLDATASIZE), byte(PUSH1), 0x00,
			byte(PUSH1), 0x00,
			byte(PUSH20),
		)
		codeA = append(codeA, addrB[1:]...)
		codeA = append(codeA,
			byte(PUSH3), 0x01, 0x86, 0xa0,
			byte(CALL),
			byte(PUSH1), 0x00, byte(MSTORE8),
			byte(PUSH1), 0xaa, byte(PUSH1), 0x01, byte(MSTORE8),
			byte(PUSH1), 0x02, byte(PUSH1), 0x00, byte(RETURN),
		)

		runNested := func(precompileInput []byte, osaka bool) (*TVM, []byte, uint64, error) {
			runTVM, sdb, dp := newTestTVMWithDB(t)
			dp.SetAllowDynamicEnergy(true)
			dp.SetCurrentCycleNumber(5)
			dp.SetDynamicEnergyThreshold(1_000_000)
			dp.SetDynamicEnergyIncreaseFactor(2_000)
			dp.SetDynamicEnergyMaxFactor(34_000)

			runTVM.cfg.Solidity059 = true
			runTVM.cfg.SelfdestructRestrict = false
			runTVM.cfg.DynamicEnergy = true
			runTVM.cfg.Osaka = osaka
			sdb.CreateAccount(caller, corepb.AccountType_Normal)
			sdb.CreateAccount(addrA, corepb.AccountType_Contract)
			sdb.CreateAccount(addrB, corepb.AccountType_Contract)
			sdb.CreateAccount(addrC, corepb.AccountType_Contract)
			sdb.SetCode(addrA, codeA)
			sdb.SetCode(addrB, codeB)
			sdb.SetCode(addrC, codeC)

			// A at 1.0x (stored factor 0), B at 2.0x (stored factor 10_000).
			csA := coretypes.NewContractState(5)
			csA.SetEnergyFactor(0)
			_ = sdb.WriteContractState(addrA, csA)
			csB := coretypes.NewContractState(5)
			csB.SetEnergyFactor(10_000)
			_ = sdb.WriteContractState(addrB, csB)

			ret, left, err := runTVM.Call(caller, addrA, precompileInput, 500_000, 0)
			return runTVM, ret, left, err
		}

		// 0. Sanity: valid pre-#94 0x0a call completes cleanly through B -> A returns [0x01, 0xaa],
		//    and B's 2.0x penalty, B->C internal tx, and both logs are merged normally.
		validIn := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
		tvm0, ret, left, err := runNested(validIn, false)
		if err != nil || len(ret) != 2 || ret[0] != 0x01 || ret[1] != 0xaa || left == 0 {
			ReleaseTVM(tvm0)
			t.Fatalf("nested valid 0x0a sanity failed: ret=%x left=%d err=%v", ret, left, err)
		}
		if tvm0.EnergyPenaltyTotal == 0 || len(tvm0.InternalTransactions) != 2 || len(tvm0.Logs) != 2 {
			ReleaseTVM(tvm0)
			t.Fatalf("nested valid sanity expected non-zero B penalty, 2 internal txs, 2 logs; got pen=%d itxs=%d logs=%d",
				tvm0.EnergyPenaltyTotal, len(tvm0.InternalTransactions), len(tvm0.Logs))
		}
		ReleaseTVM(tvm0)

		// 1. AIOOBE (RuntimeException): aborts B, but VM.play catches RuntimeException
		//    so A observes CALL=0 and finishes normally returning [0x00, 0xaa].
		aioobeIn := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig, multiSig})
		putUint64Word(aioobeIn, 192, 10_000) // sigs[1] relOff past EOF -> AIOOBE
		tvm1, ret, left, err := runNested(aioobeIn, false)
		ReleaseTVM(tvm1)
		if err != nil {
			t.Fatalf("nested AIOOBE should be caught by caller A, got err=%v", err)
		}
		if len(ret) != 2 || ret[0] != 0x00 || ret[1] != 0xaa || left == 0 {
			t.Fatalf("nested AIOOBE expected A to observe CALL=0 and return [00 aa] with remaining energy, got ret=%x left=%d", ret, left)
		}

		// 2. Inner copyOfRange OOM & outer new byte[len][] OOM across pre-Osaka vs Osaka:
		//    - escapes both B and A with exact message "Unknown Throwable" and left=0;
		//    - unmerged child penalty from B (2.0x) is discarded -> EnergyPenaltyTotal == 0 (A is 1.0x);
		//    - unmerged child internal tx (B -> C) is truncated -> only A -> B (Rejected=true) remains;
		//    - pre-Osaka preserves A's entry-frame LOG0 (len=1, child log discarded); Osaka clears all logs (len=0).
		for _, osaka := range []bool{false, true} {
			for _, tc := range []struct {
				name  string
				build func() []byte
			}{
				{
					name: "inner_copyOfRange_OOM",
					build: func() []byte {
						in := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
						putUint64Word(in, 192, math.MaxInt32)
						return in
					},
				},
				{
					name: "outer_newArray_OOM",
					build: func() []byte {
						in := buildPre94ValidateMultiSignInput(addr, 0, msgData, [][]byte{multiSig})
						putUint64Word(in, 128, math.MaxInt32)
						return in
					},
				},
			} {
				// Note: Osaka ABI validation runs on 0x0a before extractBytesArray, and buildPre94ValidateMultiSignInput
				// has 10 words = 5 header + 1*5 item words, so validAbiEncoding(in, 5, 5) == true!
				tvmOOM, _, left, err := runNested(tc.build(), osaka)
				if !errors.Is(err, ErrPrecompileJVMOOM) || !errors.Is(err, ErrPrecompileUnknown) || err.Error() != "Unknown Throwable" || left != 0 {
					ReleaseTVM(tvmOOM)
					t.Fatalf("osaka=%v %s: got err=%q left=%d, want ErrPrecompileJVMOOM(\"Unknown Throwable\") left=0", osaka, tc.name, err, left)
				}
				if tvmOOM.EnergyPenaltyTotal != 0 {
					ReleaseTVM(tvmOOM)
					t.Fatalf("osaka=%v %s: unmerged child B penalty leaked into EnergyPenaltyTotal=%d, want 0", osaka, tc.name, tvmOOM.EnergyPenaltyTotal)
				}
				if len(tvmOOM.InternalTransactions) != 1 || !tvmOOM.InternalTransactions[0].Rejected {
					ReleaseTVM(tvmOOM)
					t.Fatalf("osaka=%v %s: expected 1 rejected internal tx (A->B only, B->C truncated), got %d (%+v)",
						osaka, tc.name, len(tvmOOM.InternalTransactions), tvmOOM.InternalTransactions)
				}
				wantLogs := 1
				if osaka {
					wantLogs = 0
				}
				if len(tvmOOM.Logs) != wantLogs {
					ReleaseTVM(tvmOOM)
					t.Fatalf("osaka=%v %s: entry-frame logs=%d, want %d", osaka, tc.name, len(tvmOOM.Logs), wantLogs)
				}
				if !osaka && (len(tvmOOM.Logs[0].Data) != 1 || tvmOOM.Logs[0].Data[0] != 0xaa) {
					ReleaseTVM(tvmOOM)
					t.Fatalf("pre-Osaka %s: retained wrong log data %x, want [aa]", tc.name, tvmOOM.Logs[0].Data)
				}
				ReleaseTVM(tvmOOM)
			}
		}
	})
}
