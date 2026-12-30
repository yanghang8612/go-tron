package vm

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/big"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/core/zksnark"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	tronPrecompileWordSize = 32
	maxBatchSignSize       = 16
	maxMultiSignSize       = 5
	trxPrecision           = 1_000_000 // SUN per TRX
)

// ── Signature helpers ─────────────────────────────────────────────────────────

// recoverTronAddr recovers the TRON address from a 65-byte secp256k1 signature,
// matching java-tron PrecompiledContracts.recoverAddrBySign:
//   - Rsv.fromSignature normalizes v < 27 by adding 27;
//   - ECKey.validateComponents requires v in {27, 28} and r,s in [1, N);
//   - SignUtils.signatureToAddress recovers via SigToAddressJavaCompat (so a
//     point-at-infinity Q recovers 0x41 || keccak("")[12:]).
//
// Returns (addr, false) on any failure so callers never match a zero address
// word against a failed recovery.
func recoverTronAddr(sig, hash []byte, strict bool) (tcommon.Address, bool) {
	if len(sig) < 65 || len(hash) != 32 {
		return tcommon.Address{}, false
	}
	v := sig[64]
	if v < 27 {
		v += 27
	}
	if (v != 27 && v != 28) || !validJavaECDSAComponents(sig[0:32], sig[32:64]) {
		return tcommon.Address{}, false
	}
	var s [65]byte
	copy(s[:64], sig[:64])
	s[64] = v - 27

	var (
		addr tcommon.Address
		err  error
	)
	if strict {
		addr, err = crypto.SigToAddressStrictJava(hash, s[:])
	} else {
		addr, err = crypto.SigToAddressJavaCompat(hash, s[:])
	}
	if err != nil {
		return tcommon.Address{}, false
	}
	return addr, true
}

// ── Logical byte-slice helpers (O(input) copyOfRange parity) ──────────────────

// logicalBytes models java's Arrays.copyOfRange(data, start, start+logicalLen)
// without allocating logicalLen bytes. prefix holds the in-bounds subslice
// data[start : min(len(data), start+logicalLen)], and all bytes in
// [len(prefix), logicalLen) are logically 0x00.
type logicalBytes struct {
	prefix     []byte
	logicalLen int
}

// maxJavaByteArrayLen mirrors OpenJDK 8/17 HotSpot's deterministic byte-array
// length ceiling (Integer.MAX_VALUE - 2). Arrays.copyOfRange throws
// OutOfMemoryError ("Requested array size exceeds VM limit") for any length
// >= Integer.MAX_VALUE - 1 regardless of heap size.
const maxJavaByteArrayLen = math.MaxInt32 - 2

// copyOfRangeLogical mirrors Arrays.copyOfRange(data, start, start+size) in
// O(1) memory: returns ErrPrecompileUnknown on size < 0 or start out of bounds
// (java IllegalArgumentException / AIOOBE, both RuntimeExceptions) and
// ErrPrecompileJVMOOM when size > maxJavaByteArrayLen (HotSpot VM-limit
// OutOfMemoryError, a java.lang.Error checked before arraycopy bounds).
// Otherwise returns a logicalBytes referencing only the overlapping subslice
// of data with virtual zero padding up to size.
func copyOfRangeLogical(data []byte, start, size int) (logicalBytes, error) {
	if size < 0 {
		return logicalBytes{}, ErrPrecompileUnknown
	}
	if size > maxJavaByteArrayLen {
		return logicalBytes{}, ErrPrecompileJVMOOM
	}
	if start < 0 || start > len(data) {
		return logicalBytes{}, ErrPrecompileUnknown
	}
	avail := len(data) - start
	n := size
	if n > avail {
		n = avail
	}
	var prefix []byte
	if n > 0 {
		prefix = data[start : start+n]
	}
	return logicalBytes{prefix: prefix, logicalLen: size}, nil
}

// recoverTronAddrLogical recovers a TRON address from a logical signature slice,
// preserving java's sign.length >= 65 check and zero-padding of trailing bytes
// into a stack [65]byte without allocating logicalLen bytes.
func recoverTronAddrLogical(sig logicalBytes, hash []byte, strict bool) (tcommon.Address, bool) {
	if sig.logicalLen < 65 || len(hash) != 32 {
		return tcommon.Address{}, false
	}
	var sig65 [65]byte
	copy(sig65[:], sig.prefix)
	return recoverTronAddr(sig65[:], hash, strict)
}

func trimRightZeros(b []byte) []byte {
	end := len(b)
	for end > 0 && b[end-1] == 0 {
		end--
	}
	return b[:end]
}

// sigDedupKey preserves exact byte-for-byte equality of (recoveredAddr || sig)
// for ValidateMultiSign's executedSignList deduplication in O(len(prefix))
// memory even when logicalLen is large (up to Integer.MAX_VALUE).
type sigDedupKey struct {
	addr       tcommon.Address
	logicalLen int
	trimmed    string
}

func makeSigDedupKey(addr tcommon.Address, sig logicalBytes) sigDedupKey {
	return sigDedupKey{
		addr:       addr,
		logicalLen: sig.logicalLen,
		trimmed:    string(trimRightZeros(sig.prefix)),
	}
}

func validAbiEncoding(data []byte, headerWords, itemWords int) bool {
	if len(data) == 0 || len(data)%tronPrecompileWordSize != 0 {
		return false
	}
	tail := len(data) - headerWords*tronPrecompileWordSize
	return tail > 0 && tail%(itemWords*tronPrecompileWordSize) == 0
}

// ── Word-index array decoders ─────────────────────────────────────────────────
//
// java reads array sizes and element offsets by WORD INDEX, not by exact byte
// offset: words[byteOffset/WORD_SIZE]. These mirror PrecompiledContracts'
// extractSigArray / extractBytesArray / extractBytes32Array
// (PrecompiledContracts.java:394-434) bit-for-bit, including
// DataWord.intValueSafe saturation and AIOOBE propagation.
//
// `oob` reports an out-of-bounds word access (java AIOOBE). The caller maps it:
//   0x0a ValidateMultiSign — reads happen OUTSIDE the inner try, so AIOOBE
//     escapes the precompile → spendAllEnergy + UNKNOWN(13).
//   0x09 BatchValidateSign — the whole doExecute is inside a try/catch(Throwable)
//     → Pair.of(true, new byte[32]) (zero-success).
// extractBytes (Arrays.copyOfRange) throws AIOOBE when the start offset is < 0 or
// > data.length, but PADS with zeroes when end > data.length.

// extractSigArrayWordIndex ports extractSigArray: fixed 65-byte elements.
func extractSigArrayWordIndex(words []byte, offset int) (sigs [][]byte, oob bool) {
	if offset < 0 {
		return nil, true
	}
	if offset > wordCount(words)-1 {
		return nil, false // java guard → empty array (not oob)
	}
	length, _ := wordIntValueSafe(words, offset)
	result := make([][]byte, 0, clampArrayLen(length))
	for i := 0; i < length; i++ {
		elemWord, ok := wordIntValueSafe(words, offset+i+1)
		if !ok {
			return nil, true // words[offset+i+1] AIOOBE
		}
		bytesOffset := elemWord / tronPrecompileWordSize
		start := (bytesOffset + offset + 2) * tronPrecompileWordSize
		sig, ok := copyOfRangePadded(words, start, 65)
		if !ok {
			return nil, true
		}
		result = append(result, sig)
	}
	return result, false
}

// extractSigArrayLogicalWordIndex ports extractSigArray returning bounded
// 65-byte logical slices (zero per-element heap allocation).
func extractSigArrayLogicalWordIndex(words []byte, offset int) (sigs []logicalBytes, oob bool) {
	if offset < 0 {
		return nil, true
	}
	if offset > wordCount(words)-1 {
		return nil, false // java guard → empty array (not oob)
	}
	length, _ := wordIntValueSafe(words, offset)
	result := make([]logicalBytes, 0, clampArrayLen(length))
	for i := 0; i < length; i++ {
		elemWord, ok := wordIntValueSafe(words, offset+i+1)
		if !ok {
			return nil, true // words[offset+i+1] AIOOBE
		}
		bytesOffset := elemWord / tronPrecompileWordSize
		start := (bytesOffset + offset + 2) * tronPrecompileWordSize
		sig, err := copyOfRangeLogical(words, start, 65)
		if err != nil {
			return nil, true
		}
		result = append(result, sig)
	}
	return result, false
}

// extractBytesArrayWordIndex ports extractBytesArray: variable-length elements
// (length word at words[offset+bytesOffset+1], then bytesLen bytes) represented
// as bounded logicalBytes slices so large bytesLen values preserve java's
// zero-padded copyOfRange semantics in O(len(words)) memory. Returns
// ErrPrecompileJVMOOM on deterministic HotSpot VM array-limit OutOfMemoryError
// (outer `new byte[len][]` or inner `Arrays.copyOfRange` with len > MaxInt32-2)
// and ErrPrecompileUnknown on out-of-bounds RuntimeExceptions (AIOOBE).
func extractBytesArrayWordIndex(words []byte, offset int) ([]logicalBytes, error) {
	if offset < 0 {
		return nil, ErrPrecompileUnknown
	}
	if offset > wordCount(words)-1 {
		return nil, nil
	}
	length, _ := wordIntValueSafe(words, offset)
	if length > maxJavaByteArrayLen {
		// Mirrors Java `new byte[len][]` HotSpot VM-limit OutOfMemoryError.
		return nil, ErrPrecompileJVMOOM
	}
	result := make([]logicalBytes, 0, clampArrayLen(length))
	for i := 0; i < length; i++ {
		elemWord, ok := wordIntValueSafe(words, offset+i+1)
		if !ok {
			return nil, ErrPrecompileUnknown
		}
		bytesOffset := elemWord / tronPrecompileWordSize
		lenWord, ok := wordIntValueSafe(words, offset+bytesOffset+1)
		if !ok {
			return nil, ErrPrecompileUnknown
		}
		start := (bytesOffset + offset + 2) * tronPrecompileWordSize
		elem, err := copyOfRangeLogical(words, start, lenWord)
		if err != nil {
			return nil, err
		}
		result = append(result, elem)
	}
	return result, nil
}

// extractBytes32ArrayWordIndex ports extractBytes32Array: inlined 32-byte
// elements (no per-element offset table). NB: java's extractBytes32Array has NO
// offset > words.length-1 guard, so words[offset] itself can AIOOBE.
func extractBytes32ArrayWordIndex(words []byte, offset int) (out [][]byte, oob bool) {
	length, ok := wordIntValueSafe(words, offset)
	if !ok {
		return nil, true // words[offset] AIOOBE (no guard in java)
	}
	result := make([][]byte, 0, clampArrayLen(length))
	for i := 0; i < length; i++ {
		w, ok := wordAtIndexBytes(words, offset+i+1)
		if !ok {
			return nil, true
		}
		result = append(result, w)
	}
	return result, false
}

// clampArrayLen bounds a slice pre-allocation so a hostile size word (saturated
// to Integer.MAX_VALUE) can't OOM the make() before the element loop trips oob.
// java allocates new byte[len][] eagerly, but the very next words[] read inside
// the loop AIOOBEs for any oversized len on a finite input; gtron reaches the
// same homing without the huge allocation. The size *value* itself is unchanged
// (the caller's > MAX_SIZE check sees the true saturated size).
func clampArrayLen(length int) int {
	const cap = 256
	if length < 0 || length > cap {
		return 0
	}
	return length
}

// copyOfRangePadded mirrors Arrays.copyOfRange(data, start, start+size): AIOOBE
// when start < 0 or start > len(data); otherwise a fresh size-byte slice with
// the overlap copied and the tail zero-padded.
func copyOfRangePadded(data []byte, start, size int) ([]byte, bool) {
	if size < 0 || start < 0 || start > len(data) {
		return nil, false
	}
	out := make([]byte, size)
	if start < len(data) {
		copy(out, data[start:])
	}
	return out, true
}

// wordAtIndexBytes returns the 32 bytes of the word at word index wordIdx, or
// ok=false if it is out of the truncated word array.
func wordAtIndexBytes(data []byte, wordIdx int) ([]byte, bool) {
	if wordIdx < 0 || wordIdx >= wordCount(data) {
		return nil, false
	}
	start := wordIdx * tronPrecompileWordSize
	w := make([]byte, tronPrecompileWordSize)
	copy(w, data[start:start+tronPrecompileWordSize])
	return w, true
}

// ── 0x09 BatchValidateSign ────────────────────────────────────────────────────

type batchValidateSign struct{}

func (c *batchValidateSign) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(tvm, tcommon.Address{}, input, energy)
	return ret, used, err
}

func (c *batchValidateSign) RunWithStatus(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	// Energy: 1500 per signature (ceil of full count from input length).
	// Formula: (words-5)/6 signatures, each costs 1500.
	words := len(input) / 32
	sigCount := 0
	if words > 5 {
		sigCount = (words - 5) / 6
	}
	cost := uint64(1500 * sigCount)
	if energy < cost {
		return nil, energy, false, ErrOutOfEnergy
	}
	ret, success, err := c.executeWithStatus(tvm, input)
	if err != nil {
		return nil, cost, false, err
	}
	return ret, cost, success, nil
}

func (c *batchValidateSign) execute(tvm *TVM, input []byte) []byte {
	ret, _, _ := c.executeWithStatus(tvm, input)
	return ret
}

func (c *batchValidateSign) executeWithStatus(tvm *TVM, input []byte) ([]byte, bool, error) {
	// Match java-tron PrecompiledContracts.BatchValidateSign.doExecute: under
	// Osaka, ABI encoding validation runs BEFORE word-length checks so short
	// malformed inputs fail the sub-call (burning forwarded energy) rather than
	// returning (32 zero bytes, true).
	if tvm != nil && tvm.cfg.Osaka && !validAbiEncoding(input, 5, 6) {
		return nil, false, nil
	}
	if len(input) < 96 {
		return make([]byte, 32), true, nil
	}

	// word[0]: hash
	hash := parseWord32(input, 0)

	// java reads offsets via DataWord.intValueSafe() / WORD_SIZE on both
	// pre-#94 and post-#94 paths. Any out-of-bounds word access throws AIOOBE,
	// which BatchValidateSign.execute catches in try/catch(Throwable) and maps
	// to Pair.of(true, new byte[32]).
	sigsOffsetWord, _ := wordIntValueSafe(input, 1)  // word[1] in bounds (len >= 96)
	addrsOffsetWord, _ := wordIntValueSafe(input, 2) // word[2] in bounds (len >= 96)
	sigSizeIdx := sigsOffsetWord / tronPrecompileWordSize
	addrSizeIdx := addrsOffsetWord / tronPrecompileWordSize

	var (
		sigs  []logicalBytes
		addrs [][]byte
		oob   bool
	)
	if tvm != nil && tvm.cfg.SelfdestructRestrict {
		sigArraySize, ok1 := wordIntValueSafe(input, sigSizeIdx)
		addrArraySize, ok2 := wordIntValueSafe(input, addrSizeIdx)
		if !ok1 || !ok2 {
			return make([]byte, 32), true, nil // java outer catch(Throwable)
		}
		if sigArraySize > maxBatchSignSize || addrArraySize > maxBatchSignSize {
			return make([]byte, 32), true, nil // DATA_FALSE
		}
		sigs, oob = extractSigArrayLogicalWordIndex(input, sigSizeIdx)
		if oob {
			return make([]byte, 32), true, nil
		}
	} else {
		var extractErr error
		sigs, extractErr = extractBytesArrayWordIndex(input, sigSizeIdx)
		if extractErr != nil {
			// BatchValidateSign.execute wraps doExecute in catch(Throwable),
			// catching both AIOOBE and HotSpot VM-limit OutOfMemoryError.
			return make([]byte, 32), true, nil
		}
	}
	addrs, oob = extractBytes32ArrayWordIndex(input, addrSizeIdx)
	if oob {
		return make([]byte, 32), true, nil
	}

	if len(sigs) == 0 || len(sigs) > maxBatchSignSize || len(sigs) != len(addrs) {
		return make([]byte, 32), true, nil
	}

	result := make([]byte, 32)
	// Match java-tron PrecompiledContracts.BatchValidateSign: constant calls
	// run inline with no latch timeout, and on non-constant calls the outer
	// `catch (Throwable)` converts a worker timeout into Pair.of(true, new byte[32]).
	strictEcdsa := tvm != nil && tvm.cfg.StrictEcdsaValidation
	checkDeadline := tvm != nil && !tvm.cfg.IsConstantCall && !tvm.cfg.Deadline.IsZero()
	for i, sig := range sigs {
		if checkDeadline && time.Now().After(tvm.cfg.Deadline) {
			return make([]byte, 32), true, nil
		}
		recovered, ok := recoverTronAddrLogical(sig, hash, strictEcdsa)
		if !ok {
			continue
		}
		// java DataWord.equalAddressByteArray compares the last 20 bytes of the
		// 32-byte address word against the recovered address. addrs[i] is a raw
		// 32-byte word; recovered is a 21-byte TRON address (0x41 || 20).
		if equalAddressLast20(addrs[i], recovered.Bytes()) {
			result[i] = 1
		}
	}
	if checkDeadline && time.Now().After(tvm.cfg.Deadline) {
		return make([]byte, 32), true, nil
	}
	return result, true, nil
}

// equalAddressLast20 mirrors DataWord.equalAddressByteArray: compares the last
// 20 bytes of both byte slices, false if either is shorter than 20.
func equalAddressLast20(a, b []byte) bool {
	if len(a) < 20 || len(b) < 20 {
		return false
	}
	ai, bi := len(a)-20, len(b)-20
	for ai < len(a) && bi < len(b) {
		if a[ai] != b[bi] {
			return false
		}
		ai++
		bi++
	}
	return true
}

// ── 0x0a ValidateMultiSign ───────────────────────────────────────────────────

type validateMultiSign struct{}

func (c *validateMultiSign) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(tvm, tcommon.Address{}, input, energy)
	return ret, used, err
}

func (c *validateMultiSign) RunWithStatus(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	words := len(input) / 32
	sigCount := 0
	if words > 5 {
		sigCount = (words - 5) / 5
	}
	cost := uint64(1500 * sigCount)
	if energy < cost {
		return nil, energy, false, ErrOutOfEnergy
	}

	ret, success, err := c.executeWithStatus(tvm, input)
	if err != nil {
		return nil, cost, false, err
	}
	return ret, cost, success, nil
}

func (c *validateMultiSign) execute(tvm *TVM, input []byte) []byte {
	ret, _, _ := c.executeWithStatus(tvm, input)
	return ret
}

func (c *validateMultiSign) executeWithStatus(tvm *TVM, input []byte) ([]byte, bool, error) {
	falseResult := make([]byte, 32)
	trueResult := make([]byte, 32)
	trueResult[31] = 1

	// java PrecompiledContracts.ValidateMultiSign.execute reads words[0..3]
	// (DataWord.parseArray) BEFORE its inner try/catch, so an input shorter than
	// 4 words throws an uncaught ArrayIndexOutOfBoundsException → spendAllEnergy +
	// tx failure with contractResult.UNKNOWN(13). gtron previously returned
	// DATA_FALSE+success here — a latent fork. Surface the uncaught-exception
	// sentinel instead. The restriction-ON sigsOffset word index and the in-loop
	// element-offset word accesses are now ported faithfully below (D-2).
	// Match java-tron PrecompiledContracts.ValidateMultiSign.execute: under
	// Osaka, ABI encoding check runs BEFORE reading words[0..3] so short inputs
	// return Pair.of(false, EMPTY) instead of throwing ArrayIndexOutOfBounds.
	if tvm != nil && tvm.cfg.Osaka && !validAbiEncoding(input, 5, 5) {
		return nil, false, nil
	}
	if len(input) < 128 {
		return nil, false, ErrPrecompileUnknown
	}

	// word[0]: owner address
	ownerAddr := tronAddrFromWord(parseWord32(input, 0))
	// word[1]: permission ID. java reads it via words[1].intValueSafe()
	// (PrecompiledContracts.java:1059) — a >4-byte or negative word saturates to
	// Integer.MAX_VALUE — then hashes ByteArray.fromInt(permID) and looks up
	// getPermissionById(permID). A raw low-64 read would decode a different id
	// (e.g. a 2^64 word -> 0, the owner permission) and diverge.
	permID, _ := wordIntValueSafe(input, 1) // word[1] in bounds (len >= 128 above)
	// word[2]: 32-byte message data (to be included in the signed hash)
	msgData := parseWord32(input, 64)

	// Compute what was signed: SHA256(ownerAddr(21) || permID(4 BE) || msgData(32))
	var combine [21 + 4 + 32]byte
	copy(combine[0:21], ownerAddr[:])
	combine[21] = byte(permID >> 24)
	combine[22] = byte(permID >> 16)
	combine[23] = byte(permID >> 8)
	combine[24] = byte(permID)
	copy(combine[25:57], msgData)
	hash := sha256.Sum256(combine[:])

	// Both pre-#94 and post-#94 read word[3] via DataWord.intValueSafe() / 32
	// OUTSIDE ValidateMultiSign.execute's inner try, so any AIOOBE escapes the
	// precompile → VM spendAllEnergy + contractResult.UNKNOWN(13) (ErrPrecompileUnknown).
	// Under SelfdestructRestrict, java performs an eager size word read before
	// extractSigArray; pre-#94 calls extractBytesArray directly (where an initial
	// sizeIdx > wordCount-1 returns an empty slice -> DATA_FALSE, while missing
	// in-loop offset/length words still throw AIOOBE -> ErrPrecompileUnknown).
	sigsOffsetWord, _ := wordIntValueSafe(input, 3) // word[3] in bounds (len >= 128)
	sizeIdx := sigsOffsetWord / tronPrecompileWordSize

	var sigs []logicalBytes
	if tvm != nil && tvm.cfg.SelfdestructRestrict {
		sigArraySize, ok := wordIntValueSafe(input, sizeIdx)
		if !ok {
			return nil, false, ErrPrecompileUnknown // words[sizeIdx] AIOOBE
		}
		if sigArraySize > maxMultiSignSize {
			return falseResult, true, nil // DATA_FALSE
		}
		var oob bool
		sigs, oob = extractSigArrayLogicalWordIndex(input, sizeIdx)
		if oob {
			return nil, false, ErrPrecompileUnknown
		}
	} else {
		var extractErr error
		sigs, extractErr = extractBytesArrayWordIndex(input, sizeIdx)
		if extractErr != nil {
			return nil, false, extractErr
		}
	}
	if len(sigs) == 0 || len(sigs) > maxMultiSignSize {
		return falseResult, true, nil
	}

	perm, err := tvm.signingPermission(ownerAddr, permID)
	if err != nil {
		return nil, false, err
	}
	if perm == nil {
		return falseResult, true, nil
	}

	// Mirrors java-tron PrecompiledContracts.ValidateMultiSign + MUtil.checkCPUTime:
	//
	//   for each sig:
	//     if executedSignList contains recoveredAddr:
	//       if executedSignList contains (addr || sig): continue          // exact dup
	//       MUtil.checkCPUTime()                                          // same addr, diff sig
	//       // pre-4_7_1: no-op, fall through and ACCUMULATE again
	//       // post-4_7_1: throws OutOfTimeException → precompile fails
	//     accumulate weight
	//
	// Java's outer try/catch RETHROWS OutOfTimeException specifically
	// (PrecompiledContracts.java:1106-1108), so it propagates as a VM
	// failure rather than a precompile-returned-false result.
	multiSigCheckV2 := tvm != nil && tvm.cfg.MultiSigCheckV2
	strictEcdsa := tvm != nil && tvm.cfg.StrictEcdsaValidation

	var totalWeight int64
	seenAddr := make(map[tcommon.Address]bool)
	seenSig := make(map[sigDedupKey]bool)
	for _, sig := range sigs {
		recovered, ok := recoverTronAddrLogical(sig, hash[:], strictEcdsa)
		if !ok {
			return falseResult, true, nil
		}
		if sig.logicalLen > maxJavaByteArrayLen-tcommon.AddressLength {
			// Mirrors java ByteUtil.merge(recoveredAddr, sign):
			//   - 21 + sign.length in {MaxInt32-1, MaxInt32} throws HotSpot
			//     VM-limit OutOfMemoryError;
			//   - 21 + sign.length > MaxInt32 wraps negative in signed 32-bit
			//     int and throws NegativeArraySizeException.
			// Both are caught by ValidateMultiSign's inner try/catch(Throwable)
			// → DATA_FALSE.
			return falseResult, true, nil
		}
		dedupKey := makeSigDedupKey(recovered, sig)
		if seenAddr[recovered] {
			if seenSig[dedupKey] {
				// Exact (addr, sig) duplicate — java's `continue`,
				// independent of the fork gate.
				continue
			}
			if multiSigCheckV2 {
				// post-4_7_1: java throws OutOfTimeException.
				return nil, false, cpuTimeoutError("CPU timeout for 0x0a executing")
			}
			// pre-4_7_1: fall through and re-accumulate weight, matching
			// java's `MUtil.checkCPUTime()` no-op return.
		}
		weight := permissionWeight(perm, recovered)
		if weight == 0 {
			return falseResult, true, nil // wrong signer
		}
		totalWeight += weight
		seenSig[dedupKey] = true
		seenAddr[recovered] = true
	}

	if totalWeight >= perm.GetThreshold() {
		return trueResult, true, nil
	}
	return falseResult, true, nil
}

// AccountCapsule.getPermissionById synthesizes the owner permission for
// existing accounts only. Do not persist it on the account.
func (tvm *TVM) signingPermission(owner tcommon.Address, id int) (*corepb.Permission, error) {
	acc := tvm.StateDB.GetAccount(owner)
	if acc == nil {
		if err := tvm.StateDB.Error(); err != nil {
			return nil, WrapFatalStorageError(err)
		}
		return nil, nil
	}
	switch id {
	case 0:
		if perm := acc.OwnerPermission(); perm != nil {
			return perm, nil
		}
		return types.MakeDefaultOwnerPermission(owner), nil
	case 1:
		return acc.WitnessPermission(), nil
	default:
		for _, p := range acc.ActivePermission() {
			if int(p.GetId()) == id {
				return p, nil
			}
		}
	}
	return nil, nil
}

// permissionWeight returns the weight of addr in the permission's key list, or 0.
func permissionWeight(perm *corepb.Permission, addr tcommon.Address) int64 {
	for _, key := range perm.GetKeys() {
		if tcommon.BytesToAddress(key.GetAddress()) == addr {
			return key.GetWeight()
		}
	}
	return 0
}

// ── 0x01000001–0x01000004 Shielded token precompiles ─────────────────────────

const (
	shieldedTreeWidth                         = uint64(1) << 32
	shieldedTRC20NileActivationBlock          = 6_360_101
	shieldedTRC20NileValueBalanceCutoverBlock = 7_000_000
)

type verifyMintProof struct{}

func (c *verifyMintProof) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 150000
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 1504 {
		return shieldedFailurePayload(), cost, nil
	}
	cm := input[0:32]
	cv := input[32:64]
	epk := input[64:96]
	proof := input[96:288]
	bindingSig := input[288:352]
	value := shieldedValueBalance(input, 352)
	signHash := input[384:416]
	frontier, ok := shieldedParseFrontier(input, 416)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	leafCount := shieldedLeafCount(input, 1472)
	if leafCount >= shieldedTreeWidth {
		return shieldedFailurePayload(), cost, nil
	}
	if err := zksnark.VerifyShieldedTRC20Mint(cm, cv, epk, proof, bindingSig, signHash, value); err != nil {
		if IsShieldedBackendUnavailableError(err) {
			return nil, cost, err
		}
		receive := zksnark.ShieldedTRC20Receive{NoteCommitment: cm, ValueCommitment: cv, Epk: epk, Proof: proof}
		if !historicalNileShieldedKeys(tvm) || !zksnark.VerifyHistoricalNileTRC20(nil, []zksnark.ShieldedTRC20Receive{receive}, bindingSig, signHash, -value) {
			return shieldedFailurePayload(), cost, nil
		}
	}
	var leaf zksnark.PedersenHash
	copy(leaf[:], cm)
	out, err := shieldedInsertLeaves(frontier, leafCount, []zksnark.PedersenHash{leaf})
	if err != nil {
		return nil, cost, err
	}
	return out, cost, nil
}

type verifyTransferProof struct{}

func (c *verifyTransferProof) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 200000
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	frontierOffset, leafCountOffset, hasValueBalance, validLen := shieldedTransferLayoutForTVM(tvm, len(input))
	if !validLen {
		return shieldedFailurePayload(), cost, nil
	}

	spendOffset, ok := shieldedParseOffset(input, 0)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	spendAuthSigOffset, ok := shieldedParseOffset(input, 32)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	receiveOffset, ok := shieldedParseOffset(input, 64)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	bindingSig := input[96:160]
	signHash := input[160:192]
	value := int64(0)
	if hasValueBalance {
		value = shieldedValueBalance(input, 192)
	}
	frontier, ok := shieldedParseFrontier(input, frontierOffset)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	leafCount := shieldedLeafCount(input, leafCountOffset)
	if leafCount >= shieldedTreeWidth-1 {
		return shieldedFailurePayload(), cost, nil
	}

	spendCount, ok := shieldedParseCount(input, spendOffset)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	spendAuthSigCount, ok := shieldedParseCount(input, spendAuthSigOffset)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	receiveCount, ok := shieldedParseCount(input, receiveOffset)
	if !ok {
		return shieldedFailurePayload(), cost, nil
	}
	if spendCount != spendAuthSigCount || spendCount < 1 || spendCount > 2 || receiveCount < 1 || receiveCount > 2 {
		return shieldedFailurePayload(), cost, nil
	}

	spends := make([]zksnark.ShieldedTRC20Spend, spendCount)
	seenNullifiers := make(map[string]struct{}, spendCount)
	spendOffset += 32
	for i := 0; i < spendCount; i++ {
		base := spendOffset + 320*i
		spendData, ok := shieldedSlice(input, base, 320)
		if !ok {
			return shieldedFailurePayload(), cost, nil
		}
		nullifier := spendData[0:32]
		if _, exists := seenNullifiers[string(nullifier)]; exists {
			return shieldedFailurePayload(), cost, nil
		}
		seenNullifiers[string(nullifier)] = struct{}{}
		spends[i] = zksnark.ShieldedTRC20Spend{
			Nullifier:               nullifier,
			Anchor:                  spendData[32:64],
			ValueCommitment:         spendData[64:96],
			Rk:                      spendData[96:128],
			Proof:                   spendData[128:320],
			SpendAuthoritySignature: nil,
		}
	}
	spendAuthSigOffset += 32
	for i := 0; i < spendCount; i++ {
		base := spendAuthSigOffset + 64*i
		sig, ok := shieldedSlice(input, base, 64)
		if !ok {
			return shieldedFailurePayload(), cost, nil
		}
		spends[i].SpendAuthoritySignature = sig
	}

	receives := make([]zksnark.ShieldedTRC20Receive, receiveCount)
	leaves := make([]zksnark.PedersenHash, receiveCount)
	seenCommitments := make(map[string]struct{}, receiveCount)
	receiveOffset += 32
	for i := 0; i < receiveCount; i++ {
		base := receiveOffset + 288*i
		receiveData, ok := shieldedSlice(input, base, 288)
		if !ok {
			return shieldedFailurePayload(), cost, nil
		}
		cm := receiveData[0:32]
		if _, exists := seenCommitments[string(cm)]; exists {
			return shieldedFailurePayload(), cost, nil
		}
		seenCommitments[string(cm)] = struct{}{}
		receives[i] = zksnark.ShieldedTRC20Receive{
			NoteCommitment:  cm,
			ValueCommitment: receiveData[32:64],
			Epk:             receiveData[64:96],
			Proof:           receiveData[96:288],
		}
		copy(leaves[i][:], cm)
	}

	checkDeadline := tvm != nil && !tvm.cfg.IsConstantCall && !tvm.cfg.Deadline.IsZero() && tvm.cfg.EnergyAdjustment
	if checkDeadline && time.Now().After(tvm.cfg.Deadline) {
		return shieldedFailurePayload(), cost, nil
	}
	if err := zksnark.VerifyShieldedTRC20Transfer(spends, receives, bindingSig, signHash, value); err != nil {
		if IsShieldedBackendUnavailableError(err) {
			return nil, cost, err
		}
		if !historicalNileShieldedKeys(tvm) || !zksnark.VerifyHistoricalNileTRC20(spends, receives, bindingSig, signHash, value) {
			return shieldedFailurePayload(), cost, nil
		}
	}
	if checkDeadline && time.Now().After(tvm.cfg.Deadline) {
		return shieldedFailurePayload(), cost, nil
	}
	out, err := shieldedInsertLeaves(frontier, leafCount, leaves)
	if err != nil {
		return nil, cost, err
	}
	return out, cost, nil
}

type verifyBurnProof struct{}

func (c *verifyBurnProof) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 150000
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 512 {
		return shieldedFailurePayload(), cost, nil
	}
	spend := zksnark.ShieldedTRC20Spend{
		Nullifier:               input[0:32],
		Anchor:                  input[32:64],
		ValueCommitment:         input[64:96],
		Rk:                      input[96:128],
		Proof:                   input[128:320],
		SpendAuthoritySignature: input[320:384],
	}
	value := shieldedValueBalance(input, 384)
	bindingSig := input[416:480]
	signHash := input[480:512]
	if err := zksnark.VerifyShieldedTRC20Burn(spend, bindingSig, signHash, value); err != nil {
		if IsShieldedBackendUnavailableError(err) {
			return nil, cost, err
		}
		if !historicalNileShieldedKeys(tvm) || !zksnark.VerifyHistoricalNileTRC20([]zksnark.ShieldedTRC20Spend{spend}, nil, bindingSig, signHash, value) {
			return shieldedFailurePayload(), cost, nil
		}
	}
	return shieldedSuccessPayload(), cost, nil
}

type shieldedMerkleHash struct{}

func (c *shieldedMerkleHash) Run(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	ret, used, _, err := c.RunWithStatus(nil, tcommon.Address{}, input, energy)
	return ret, used, err
}

func (c *shieldedMerkleHash) RunWithStatus(_ *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, bool, error) {
	const cost = 500
	if energy < cost {
		return nil, energy, false, ErrOutOfEnergy
	}
	if len(input) < 96 {
		return nil, cost, false, nil
	}
	level, ok := shieldedParseIntWord(input, 0)
	if !ok || level < 0 || level > 62 {
		return nil, cost, false, nil
	}
	var left, right zksnark.PedersenHash
	copy(left[:], input[32:64])
	copy(right[:], input[64:96])
	hash, err := zksnark.Combine(level, left, right)
	if err != nil {
		if IsShieldedBackendUnavailableError(err) {
			return nil, cost, false, err
		}
		return nil, cost, false, nil
	}
	out := make([]byte, 32)
	copy(out, hash[:])
	return out, cost, true, nil
}

func shieldedFailurePayload() []byte {
	return make([]byte, 32)
}

// shieldedValueBalance decodes a shielded value/valueBalance scalar like java
// PrecompiledContracts.parseLong -> DataWord.longValueSafe(): a word occupying more
// than 8 bytes (or with a negative low-8) saturates to Long.MAX_VALUE rather than
// wrapping to its low-64 bits, so a crafted high-byte word can no longer flip the
// librustzcash binding-signature check.
func shieldedValueBalance(input []byte, offset int) int64 {
	return parseInt64SafeFromWord(input, offset)
}

// shieldedLeafCount decodes a shielded leafCount the same way (java parseLong ->
// longValueSafe), as an unsigned tree index. A high-byte word saturates to
// Long.MAX_VALUE, which trips the `>= TREE_WIDTH(2^32)` bound where a raw low-64
// read would have slipped a small value past it.
func shieldedLeafCount(input []byte, offset int) uint64 {
	return uint64(parseInt64SafeFromWord(input, offset))
}

func shieldedSuccessPayload() []byte {
	out := make([]byte, 32)
	out[31] = 1
	return out
}

// shieldedTransferLayout maps a verifyTransferProof input length to its field
// offsets. java-tron commit d2ab1c7304 (2020-06-16) inserted a 32-byte
// valueBalance word: shielded TRC20 contracts compiled before it emit the
// original layout (no valueBalance; frontier at 192, leafCount at 1248) and
// ones compiled after emit the current layout (valueBalance at 192, frontier at
// 224, leafCount at 1280). The two size sets are disjoint, so the length
// selects the layout — replaying Nile/mainnet history requires accepting both
// (e.g. Nile block 6,498,505 predates the change and emits the legacy layout).
// shieldedTransferLayoutForTVM gates the pre-d2ab1c7304 legacy layout
// ({2048, 2336, 2432, 2720}, no valueBalance word) strictly to historical Nile
// blocks prior to the June 2020 cutover. Mainnet and current Nile accept ONLY
// the canonical {2080, 2368, 2464, 2752} sizes matching java-tron v4.8.2.4.
func shieldedTransferLayoutForTVM(tvm *TVM, inputLen int) (frontierOffset, leafCountOffset int, hasValueBalance, ok bool) {
	allowLegacy := tvm != nil &&
		tvm.GenesisHash == params.NileGenesisHash &&
		tvm.BlockNumber < shieldedTRC20NileValueBalanceCutoverBlock
	return shieldedTransferLayoutWithLegacy(inputLen, allowLegacy)
}

func shieldedTransferLayout(inputLen int) (frontierOffset, leafCountOffset int, hasValueBalance, ok bool) {
	return shieldedTransferLayoutWithLegacy(inputLen, true)
}

func shieldedTransferLayoutWithLegacy(inputLen int, allowLegacy bool) (frontierOffset, leafCountOffset int, hasValueBalance, ok bool) {
	switch inputLen {
	case 2080, 2368, 2464, 2752:
		return 224, 1280, true, true
	case 2048, 2336, 2432, 2720:
		if !allowLegacy {
			return 0, 0, false, false
		}
		return 192, 1248, false, true
	default:
		return 0, 0, false, false
	}
}

func historicalNileShieldedKeys(tvm *TVM) bool {
	return tvm != nil &&
		tvm.GenesisHash == params.NileGenesisHash &&
		tvm.BlockNumber >= shieldedTRC20NileActivationBlock &&
		tvm.BlockNumber < shieldedTRC20NileValueBalanceCutoverBlock
}

func shieldedParseOffset(input []byte, offset int) (int, bool) {
	value, ok := shieldedParseIntWord(input, offset)
	if !ok || value < 0 || value > len(input) {
		return 0, false
	}
	return value, true
}

func shieldedParseCount(input []byte, offset int) (int, bool) {
	value, ok := shieldedParseIntWord(input, offset)
	if !ok || value < 0 {
		return 0, false
	}
	return value, true
}

// shieldedParseIntWord mirrors java-tron DataWord.intValueSafe(): any non-zero
// high 28 bytes or bit 31 set saturates to math.MaxInt32 instead of truncating
// to the low 64 bits.
func shieldedParseIntWord(input []byte, offset int) (int, bool) {
	word, ok := shieldedSlice(input, offset, 32)
	if !ok {
		return 0, false
	}
	for i := 0; i < 28; i++ {
		if word[i] != 0 {
			return math.MaxInt32, true
		}
	}
	v := binary.BigEndian.Uint32(word[28:32])
	if v > math.MaxInt32 {
		return math.MaxInt32, true
	}
	return int(v), true
}

func shieldedSlice(input []byte, offset, size int) ([]byte, bool) {
	if offset < 0 || size < 0 || offset > len(input) || size > len(input)-offset {
		return nil, false
	}
	return input[offset : offset+size], true
}

func shieldedParseFrontier(input []byte, offset int) ([33]zksnark.PedersenHash, bool) {
	var frontier [33]zksnark.PedersenHash
	for i := range frontier {
		word, ok := shieldedSlice(input, offset+i*32, 32)
		if !ok {
			return frontier, false
		}
		copy(frontier[i][:], word)
	}
	return frontier, true
}

func shieldedFrontierSlot(leafIndex uint64) int {
	if leafIndex%2 == 0 {
		return 0
	}
	exp := 1
	pow1 := uint64(2)
	pow2 := pow1 << 1
	for {
		if (leafIndex+1-pow1)%pow2 == 0 {
			return exp
		}
		pow1 = pow2
		pow2 <<= 1
		exp++
	}
}

func shieldedInsertLeaves(frontier [33]zksnark.PedersenHash, leafCount uint64, leaves []zksnark.PedersenHash) ([]byte, error) {
	if len(leaves) == 0 {
		return shieldedFailurePayload(), nil
	}
	empties, err := zksnark.EmptyRoots()
	if err != nil {
		if IsShieldedBackendUnavailableError(err) {
			return nil, err
		}
		return shieldedFailurePayload(), nil
	}

	slots := make([]int, len(leaves))
	resultWords := 1 // final root
	for i := range leaves {
		slots[i] = shieldedFrontierSlot(leafCount + uint64(i))
		resultWords += slots[i] + 1
	}
	result := make([]byte, resultWords*32)

	offset := 0
	var nodeIndex uint64
	var nodeValue zksnark.PedersenHash
	for i, leaf := range leaves {
		copy(result[offset:offset+32], int64ToBytes32(int64(slots[i])))
		offset += 32
		nodeIndex = leafCount + uint64(i) + shieldedTreeWidth - 1
		nodeValue = leaf
		if slots[i] == 0 {
			frontier[0] = nodeValue
			continue
		}
		for level := 1; level <= slots[i]; level++ {
			var left, right zksnark.PedersenHash
			if nodeIndex%2 == 0 {
				left = frontier[level-1]
				right = nodeValue
				nodeIndex = (nodeIndex - 1) / 2
			} else {
				left = nodeValue
				right = empties[level-1]
				nodeIndex /= 2
			}
			hash, err := zksnark.Combine(level-1, left, right)
			if err != nil {
				if IsShieldedBackendUnavailableError(err) {
					return nil, err
				}
				return shieldedFailurePayload(), nil
			}
			nodeValue = hash
			copy(result[offset:offset+32], hash[:])
			offset += 32
		}
		frontier[slots[i]] = nodeValue
	}

	for level := slots[len(slots)-1] + 1; level <= zksnark.Depth; level++ {
		var left, right zksnark.PedersenHash
		if nodeIndex%2 == 0 {
			left = frontier[level-1]
			right = nodeValue
			nodeIndex = (nodeIndex - 1) / 2
		} else {
			left = nodeValue
			right = empties[level-1]
			nodeIndex /= 2
		}
		hash, err := zksnark.Combine(level-1, left, right)
		if err != nil {
			if IsShieldedBackendUnavailableError(err) {
				return nil, err
			}
			return shieldedFailurePayload(), nil
		}
		nodeValue = hash
	}
	copy(result[offset:offset+32], nodeValue[:])

	out := make([]byte, 32+len(result))
	out[31] = 1
	copy(out[32:], result)
	return out, nil
}

// ── 0x01000005 RewardBalance ──────────────────────────────────────────────────

type rewardBalance struct{}

func (c *rewardBalance) Run(tvm *TVM, caller tcommon.Address, _ []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 500
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	return int64ToBytes32(tvmQueryReward(tvm, caller)), cost, nil
}

// ── 0x01000006 IsSrCandidate ──────────────────────────────────────────────────

type isSrCandidate struct{}

func (c *isSrCandidate) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 20
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 32 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input)
	result := make([]byte, 32)
	if tvm.StateDB.GetWitness(addr) != nil {
		result[31] = 1
	}
	return result, cost, nil
}

// ── 0x01000007 VoteCount ──────────────────────────────────────────────────────

type voteCount struct{}

func (c *voteCount) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 500
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 32), cost, nil
	}
	ownerAddr := tronAddrFromWord(input[0:32])
	srAddr := tronAddrFromWord(input[32:64])

	var count int64
	for _, vote := range tvm.StateDB.GetVotes(ownerAddr) {
		if tcommon.BytesToAddress(vote.GetVoteAddress()) == srAddr {
			count += vote.GetVoteCount()
		}
	}
	return int64ToBytes32(count), cost, nil
}

// ── 0x01000008 UsedVoteCount ──────────────────────────────────────────────────

type usedVoteCount struct{}

func (c *usedVoteCount) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 20
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 32 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input)
	var total int64
	for _, vote := range tvm.StateDB.GetVotes(addr) {
		total += vote.GetVoteCount()
	}
	return int64ToBytes32(total), cost, nil
}

// ── 0x01000009 ReceivedVoteCount ─────────────────────────────────────────────

type receivedVoteCount struct{}

func (c *receivedVoteCount) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 20
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 32 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input)
	var count int64
	if w := tvm.StateDB.GetWitness(addr); w != nil {
		count = w.VoteCount()
	}
	return int64ToBytes32(count), cost, nil
}

// ── 0x0100000a TotalVoteCount ─────────────────────────────────────────────────

type totalVoteCount struct{}

func (c *totalVoteCount) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 20
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 32 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input)
	var tp int64
	if tvm.cfg.NewResourceModelPower {
		tp = tvm.StateDB.GetAllTronPower(addr)
	} else {
		tp = tvm.StateDB.GetLegacyTronPower(addr)
	}
	return int64ToBytes32(tp / trxPrecision), cost, nil
}

// ── 0x0100000b GetChainParameter ─────────────────────────────────────────────

type getChainParameter struct{}

func (c *getChainParameter) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 32 {
		return make([]byte, 32), cost, nil
	}
	// java GetChainParameter.execute reads new DataWord(data).longValueSafe(): a
	// high-byte code saturates to maxInt64 → ChainParameterEnum.INVALID → 0, NOT a
	// low-byte truncation that could match a valid code 1..5.
	code := parseInt64SafeFromWord(input, 0)
	// Use the wired dp (tvm.DynProps), NOT tvm.StateDB.DynamicProperties():
	// production never calls StateDB.SetDynamicProperties, so the StateDB dp is
	// the empty genesis-default from state.New (e.g. unfreeze_delay_days=0,
	// total_energy_current_limit=50e9) — getChainParameter would return stale
	// defaults instead of the live chain values. Same class as the dynamic-energy
	// fix. Nile 34,563,685: STRXG1 read getChainParameter(5)=UNFREEZE_DELAY_DAYS
	// and got 0 (vs java 14), diverging its rental/round math (expected SUCCESS,
	// got REVERT).
	dp := stakingDynamicProperties(tvm)
	if dp == nil {
		return int64ToBytes32(0), cost, nil
	}
	var val int64
	switch code {
	case 1: // TOTAL_NET_LIMIT
		val = dp.TotalNetLimit()
	case 2: // TOTAL_NET_WEIGHT
		val = dp.TotalNetWeight()
	case 3: // TOTAL_ENERGY_CURRENT_LIMIT
		val = dp.TotalEnergyCurrentLimit()
	case 4: // TOTAL_ENERGY_WEIGHT
		val = dp.TotalEnergyWeight()
	case 5: // UNFREEZE_DELAY_DAYS
		val = dp.UnfreezeDelayDays()
	default: // java ChainParameterEnum.INVALID_PARAMETER_KEY -> 0
		val = 0
	}
	return int64ToBytes32(val), cost, nil
}

// ── 0x0100000c AvailableUnfreezeV2Size ────────────────────────────────────────

const maxUnfreezeV2 = 32

type availableUnfreezeV2Size struct{}

func (c *availableUnfreezeV2Size) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 32 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input)
	acc := tvm.StateDB.GetAccount(addr)
	if acc == nil {
		return make([]byte, 32), cost, nil
	}
	used := tvmUnfreezingV2Count(acc, stakingNowMs(tvm))
	available := int64(maxUnfreezeV2 - used)
	if available < 0 {
		available = 0
	}
	return int64ToBytes32(available), cost, nil
}

// ── 0x0100000d UnfreezableBalanceV2 ──────────────────────────────────────────

type unfreezableBalanceV2 struct{}

func (c *unfreezableBalanceV2) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	resType, ok := freezeV2ResourceFromInt(parseInt64SafeFromWord(input, 32))
	if !ok {
		return make([]byte, 32), cost, nil
	}
	bal := tvm.StateDB.GetFrozenV2Amount(addr, resType)
	return int64ToBytes32(bal), cost, nil
}

// ── 0x0100000e ExpireUnfreezeBalanceV2 ────────────────────────────────────────

type expireUnfreezeBalanceV2 struct{}

func (c *expireUnfreezeBalanceV2) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	// Input time is in seconds; java-tron converts to milliseconds (* 1000).
	// Saturating decode (java DataWord.longValueSafe): an out-of-int64 time
	// becomes maxInt64, not a wrapped/negative value.
	timeSec := parseInt64SafeFromWord(input, 32)
	if timeSec < 0 {
		return make([]byte, 32), cost, nil
	}
	// java ExpireUnfreezeBalanceV2.execute: saturate at Long.MAX_VALUE/1000, not
	// 2^62/1000 — the threshold must match exactly (both saturated values exceed any
	// real expire time so the sum is unchanged, but keep byte-parity with java).
	var timeMs int64
	if timeSec >= math.MaxInt64/1000 {
		timeMs = math.MaxInt64
	} else {
		timeMs = timeSec * 1000
	}

	acc := tvm.StateDB.GetAccount(addr)
	if acc == nil {
		return make([]byte, 32), cost, nil
	}

	var total int64
	for _, u := range acc.UnfrozenV2() {
		if u.GetUnfreezeExpireTime() <= timeMs {
			total += u.GetUnfreezeAmount()
		}
	}
	return int64ToBytes32(total), cost, nil
}

// ── 0x0100000f DelegatableResource ───────────────────────────────────────────

type delegatableResource struct{}

func (c *delegatableResource) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	resType, ok := stakingResourceFromInt(parseInt64SafeFromWord(input, 32))
	if !ok {
		return make([]byte, 32), cost, nil
	}

	return int64ToBytes32(delegatableFrozenV2(tvm, addr, resType)), cost, nil
}

// ── 0x01000010 ResourceV2 ─────────────────────────────────────────────────────

type resourceV2 struct{}

func (c *resourceV2) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 96 {
		return make([]byte, 32), cost, nil
	}
	target := tronAddrFromWord(input[0:32])
	from := tronAddrFromWord(input[32:64])
	// java ResourceV2.execute reads words[2].longValueSafe() — a high-byte type
	// word saturates to maxInt64 and is rejected, NOT truncated to its low bytes.
	typeCode := parseInt64SafeFromWord(input, 64)

	var balance int64
	if from == target {
		resType, ok := freezeV2ResourceFromInt(typeCode)
		if !ok {
			return make([]byte, 32), cost, nil
		}
		balance = tvm.StateDB.GetFrozenV2Amount(from, resType)
	} else {
		resType, ok := stakingResourceFromInt(typeCode)
		if !ok {
			return make([]byte, 32), cost, nil
		}
		balance = delegatedPairV2(tvm, from, target, resType)
	}
	return int64ToBytes32(balance), cost, nil
}

// ── 0x01000011 CheckUnDelegateResource ───────────────────────────────────────

type checkUnDelegateResource struct{}

func (c *checkUnDelegateResource) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 96 {
		return make([]byte, 96), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	// Saturating decode (java DataWord.longValueSafe): an out-of-int64 amount
	// becomes maxInt64, not a wrapped/negative value that the amount<=0 guard
	// below would wrongly reject where java proceeds.
	amount := parseInt64SafeFromWord(input, 32)
	resType, ok := stakingResourceFromInt(parseInt64SafeFromWord(input, 64))
	if !ok || amount <= 0 {
		return make([]byte, 96), cost, nil
	}
	acc := tvm.StateDB.AccountDelegationResourceReference(addr, resType)
	if acc == nil {
		return make([]byte, 96), cost, nil
	}

	usage, restoreSeconds := resourceUsageBalanceAndRestoreSecondsForAccount(tvm, addr, acc, resType)
	resourceLimit := totalResourceBalanceWithFrozenV2(acc, resType, tvm.StateDB.GetFrozenV2Amount(addr, resType))
	if amount > resourceLimit {
		amount = resourceLimit
	}
	if resourceLimit <= usage {
		return encodeInt64Words(0, amount, restoreSeconds), cost, nil
	}

	clean := tcommon.JavaDoubleToInt64(float64(amount) * (float64(resourceLimit-usage) / float64(resourceLimit)))
	return encodeInt64Words(clean, amount-clean, restoreSeconds), cost, nil
}

// ── 0x01000012 ResourceUsage ──────────────────────────────────────────────────

type resourceUsage struct{}

func (c *resourceUsage) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 64), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	resType, ok := stakingResourceFromInt(parseInt64SafeFromWord(input, 32))
	if !ok {
		return make([]byte, 64), cost, nil
	}
	acc := tvm.StateDB.AccountResourceReference(addr)
	if acc == nil {
		return make([]byte, 64), cost, nil
	}
	usage, restoreSeconds := resourceUsageBalanceAndRestoreSecondsForAccount(tvm, addr, acc, resType)
	return encodeInt64Words(usage, restoreSeconds), cost, nil
}

// ── 0x01000013 TotalResource ──────────────────────────────────────────────────

type totalResource struct{}

func (c *totalResource) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	resType, ok := stakingResourceFromInt(parseInt64SafeFromWord(input, 32))
	if !ok {
		return make([]byte, 32), cost, nil
	}
	acc := tvm.StateDB.AccountDelegationResourceReference(addr, resType)
	if acc == nil {
		return make([]byte, 32), cost, nil
	}
	return int64ToBytes32(totalResourceBalanceWithFrozenV2(acc, resType, tvm.StateDB.GetFrozenV2Amount(addr, resType))), cost, nil
}

// ── 0x01000014 TotalDelegatedResource ────────────────────────────────────────

type totalDelegatedResource struct{}

func (c *totalDelegatedResource) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	resType, ok := stakingResourceFromInt(parseInt64SafeFromWord(input, 32))
	if !ok {
		return make([]byte, 32), cost, nil
	}
	acc := tvm.StateDB.AccountResourceReference(addr)
	if acc == nil {
		return make([]byte, 32), cost, nil
	}
	return int64ToBytes32(totalDelegatedResourceBalance(acc, resType)), cost, nil
}

// ── 0x01000015 TotalAcquiredResource ─────────────────────────────────────────

type totalAcquiredResource struct{}

func (c *totalAcquiredResource) Run(tvm *TVM, _ tcommon.Address, input []byte, energy uint64) ([]byte, uint64, error) {
	const cost = 50
	if energy < cost {
		return nil, energy, ErrOutOfEnergy
	}
	if len(input) != 64 {
		return make([]byte, 32), cost, nil
	}
	addr := tronAddrFromWord(input[0:32])
	resType, ok := stakingResourceFromInt(parseInt64SafeFromWord(input, 32))
	if !ok {
		return make([]byte, 32), cost, nil
	}
	acc := tvm.StateDB.AccountResourceReference(addr)
	if acc == nil {
		return make([]byte, 32), cost, nil
	}
	return int64ToBytes32(totalAcquiredResourceBalance(acc, resType)), cost, nil
}

// ── Resource helpers ──────────────────────────────────────────────────────────

func stakingResourceFromInt(v int64) (corepb.ResourceCode, bool) {
	switch v {
	case 0:
		return corepb.ResourceCode_BANDWIDTH, true
	case 1:
		return corepb.ResourceCode_ENERGY, true
	default:
		return corepb.ResourceCode_BANDWIDTH, false
	}
}

func freezeV2ResourceFromInt(v int64) (corepb.ResourceCode, bool) {
	if v == 2 {
		return corepb.ResourceCode_TRON_POWER, true
	}
	return stakingResourceFromInt(v)
}

func delegatedPairV2(tvm *TVM, from, to tcommon.Address, resType corepb.ResourceCode) int64 {
	if tvm == nil || tvm.StateDB == nil {
		return 0
	}
	var total int64
	for _, locked := range []bool{false, true} {
		dr := tvm.StateDB.ReadDelegatedResourceV2(from, to, locked)
		if dr == nil {
			continue
		}
		switch resType {
		case corepb.ResourceCode_BANDWIDTH:
			total += dr.FrozenBalanceForBandwidth
		case corepb.ResourceCode_ENERGY:
			total += dr.FrozenBalanceForEnergy
		}
	}
	return total
}

func delegatableFrozenV2(tvm *TVM, addr tcommon.Address, resType corepb.ResourceCode) int64 {
	acc := tvm.StateDB.AccountDelegationResourceReference(addr, resType)
	if acc == nil {
		return 0
	}
	frozenV2 := tvm.StateDB.GetFrozenV2Amount(addr, resType)
	if frozenV2 <= 0 {
		return 0
	}
	usage, _ := resourceUsageBalanceAndRestoreSecondsForAccount(tvm, addr, acc, resType)
	if usage <= 0 {
		return frozenV2
	}

	var v2Usage int64
	switch resType {
	case corepb.ResourceCode_BANDWIDTH:
		v2Usage = usage - acc.TotalFrozenBandwidth() -
			acc.AcquiredDelegatedFrozenBandwidth() -
			acc.AcquiredDelegatedFrozenV2BalanceForBandwidth()
	case corepb.ResourceCode_ENERGY:
		v2Usage = usage - acc.FrozenEnergyAmount() -
			acc.AcquiredDelegatedFrozenEnergy() -
			acc.AcquiredDelegatedFrozenV2BalanceForEnergy()
	}
	if v2Usage < 0 {
		v2Usage = 0
	}
	available := frozenV2 - v2Usage
	if available < 0 {
		return 0
	}
	return available
}

func resourceUsageBalanceAndRestoreSeconds(tvm *TVM, addr tcommon.Address, resType corepb.ResourceCode) (int64, int64) {
	acc := tvm.StateDB.AccountResourceReference(addr)
	return resourceUsageBalanceAndRestoreSecondsForAccount(tvm, addr, acc, resType)
}

func resourceUsageBalanceAndRestoreSecondsForAccount(tvm *TVM, addr tcommon.Address, acc *types.Account, resType corepb.ResourceCode) (int64, int64) {
	dp := stakingDynamicProperties(tvm)
	if acc == nil || dp == nil {
		return 0, 0
	}

	var usage, lastTime, totalLimit, totalWeight int64
	switch resType {
	case corepb.ResourceCode_BANDWIDTH:
		usage = tvm.StateDB.GetNetUsage(addr)
		lastTime = tvm.StateDB.GetLatestConsumeTime(addr)
		totalLimit = dp.TotalNetLimit()
		totalWeight = dp.TotalNetWeight()
	case corepb.ResourceCode_ENERGY:
		usage = tvm.StateDB.GetEnergyUsage(addr)
		lastTime = tvm.StateDB.GetLatestConsumeTimeForEnergy(addr)
		totalLimit = dp.TotalEnergyCurrentLimit()
		totalWeight = dp.TotalEnergyWeight()
	default:
		return 0, 0
	}

	now := stakingNowSlot(tvm)
	window := stakingWindowSizeSlots(acc, resType)
	if now >= lastTime+window {
		return 0, 0
	}
	restoreSeconds := (lastTime + window - now) * params.BlockProducedInterval / 1000
	harden := dp.AllowHardenResourceCalculation()
	recovered := recoverStakingUsageWithHarden(usage, lastTime, now, window, harden)
	balance := stakingUsageToBalanceWithHarden(recovered, totalWeight, totalLimit, harden)
	return balance, restoreSeconds
}

func totalResourceBalance(acc *types.Account, resType corepb.ResourceCode) int64 {
	return totalResourceBalanceWithFrozenV2(acc, resType, acc.GetFrozenV2Amount(resType))
}

func totalResourceBalanceWithFrozenV2(acc *types.Account, resType corepb.ResourceCode, frozenV2 int64) int64 {
	switch resType {
	case corepb.ResourceCode_BANDWIDTH:
		return acc.TotalFrozenBandwidth() +
			acc.AcquiredDelegatedFrozenBandwidth() +
			frozenV2 +
			acc.AcquiredDelegatedFrozenV2BalanceForBandwidth()
	case corepb.ResourceCode_ENERGY:
		return acc.FrozenEnergyAmount() +
			acc.AcquiredDelegatedFrozenEnergy() +
			frozenV2 +
			acc.AcquiredDelegatedFrozenV2BalanceForEnergy()
	}
	return 0
}

func totalDelegatedResourceBalance(acc *types.Account, resType corepb.ResourceCode) int64 {
	switch resType {
	case corepb.ResourceCode_BANDWIDTH:
		return acc.DelegatedFrozenBandwidth() + acc.DelegatedFrozenV2BalanceForBandwidth()
	case corepb.ResourceCode_ENERGY:
		return acc.DelegatedFrozenEnergy() + acc.DelegatedFrozenV2BalanceForEnergy()
	}
	return 0
}

func totalAcquiredResourceBalance(acc *types.Account, resType corepb.ResourceCode) int64 {
	switch resType {
	case corepb.ResourceCode_BANDWIDTH:
		return acc.AcquiredDelegatedFrozenBandwidth() + acc.AcquiredDelegatedFrozenV2BalanceForBandwidth()
	case corepb.ResourceCode_ENERGY:
		return acc.AcquiredDelegatedFrozenEnergy() + acc.AcquiredDelegatedFrozenV2BalanceForEnergy()
	}
	return 0
}

func stakingDynamicProperties(tvm *TVM) *state.DynamicProperties {
	if tvm.DynProps != nil {
		return tvm.DynProps
	}
	if tvm.StateDB != nil {
		return tvm.StateDB.DynamicProperties()
	}
	return nil
}

func stakingNowSlot(tvm *TVM) int64 {
	if tvm != nil && tvm.HasHeadSlot {
		return tvm.HeadSlot
	}
	if dp := stakingDynamicProperties(tvm); dp != nil {
		return dp.LatestBlockHeaderTimestamp() / params.BlockProducedInterval
	}
	if tvm == nil {
		return 0
	}
	return tvm.Timestamp / params.BlockProducedInterval
}

func stakingNowMs(tvm *TVM) int64 {
	if dp := stakingDynamicProperties(tvm); dp != nil {
		return dp.LatestBlockHeaderTimestamp()
	}
	if tvm == nil {
		return 0
	}
	return tvm.Timestamp
}

func stakingWindowSizeSlots(acc *types.Account, resType corepb.ResourceCode) int64 {
	const windowSizePrecision = int64(1000)
	pb := acc.Proto()
	var windowSize int64
	var optimized bool
	if resType == corepb.ResourceCode_BANDWIDTH {
		windowSize = pb.GetNetWindowSize()
		optimized = pb.GetNetWindowOptimized()
	} else if pb.GetAccountResource() != nil {
		windowSize = pb.GetAccountResource().GetEnergyWindowSize()
		optimized = pb.GetAccountResource().GetEnergyWindowOptimized()
	}
	if windowSize == 0 {
		return int64(params.WindowSizeSlots)
	}
	if optimized {
		if windowSize < windowSizePrecision {
			return int64(params.WindowSizeSlots)
		}
		return windowSize / windowSizePrecision
	}
	return windowSize
}

// recoverStakingUsage mirrors java RepositoryImpl.recover/increase (the VM-side
// Repository getter behind the checkUnDelegateResource / resourceUsage /
// totalAcquiredResource precompiles). The no-flag wrapper is retained for
// legacy-focused unit tests; production calls recoverStakingUsageWithHarden
// using allow_harden_resource_calculation from rooted dynamic properties.
func recoverStakingUsage(oldUsage, lastTime, now, windowSize int64) int64 {
	return recoverStakingUsageWithHarden(oldUsage, lastTime, now, windowSize, false)
}

func recoverStakingUsageWithHarden(oldUsage, lastTime, now, windowSize int64, harden bool) int64 {
	if oldUsage <= 0 {
		return 0
	}
	elapsed := now - lastTime
	if elapsed >= windowSize {
		return 0
	}
	var averageLastUsage int64
	if harden {
		averageLastUsage = divideCeilStakingBig(
			new(big.Int).Mul(big.NewInt(oldUsage), big.NewInt(resourcePrecisionForStaking)),
			big.NewInt(windowSize),
		)
	} else {
		// int64 arithmetic to match Java long overflow before proposal #95.
		averageLastUsage = divideCeilInt64(oldUsage*resourcePrecisionForStaking, windowSize)
	}
	if lastTime != now {
		if lastTime+windowSize > now {
			delta := now - lastTime
			decay := float64(windowSize-delta) / float64(windowSize)
			averageLastUsage = tcommon.JavaMathRoundToInt64(float64(averageLastUsage) * decay)
		} else {
			averageLastUsage = 0
		}
	}
	if harden {
		result := new(big.Int).Mul(big.NewInt(averageLastUsage), big.NewInt(windowSize))
		result.Quo(result, big.NewInt(resourcePrecisionForStaking))
		return tcommon.BigInt64Exact(result, "staking precompile resource usage")
	}
	return averageLastUsage * windowSize / resourcePrecisionForStaking
}

// stakingUsageToBalance mirrors java RepositoryImpl.getAccount{Energy,Net}Usage
// BalanceAndRestoreSeconds conversion. The legacy branch uses Java's saturating
// double-to-long cast; proposal #95 widens the complete product/division to
// BigInteger and applies longValueExact to the quotient.
func stakingUsageToBalance(usage, totalWeight, totalLimit int64) int64 {
	return stakingUsageToBalanceWithHarden(usage, totalWeight, totalLimit, false)
}

func stakingUsageToBalanceWithHarden(usage, totalWeight, totalLimit int64, harden bool) int64 {
	if harden {
		result := new(big.Int).Mul(big.NewInt(usage), big.NewInt(totalWeight))
		result.Mul(result, big.NewInt(trxPrecision))
		result.Quo(result, big.NewInt(totalLimit))
		return tcommon.BigInt64Exact(result, "staking precompile usage balance")
	}
	return tcommon.JavaDoubleToInt64(float64(usage) * float64(totalWeight) / float64(totalLimit) * float64(trxPrecision))
}

const resourcePrecisionForStaking = int64(1_000_000)

// divideCeilInt64 mirrors core.divideCeil: ceil(numerator/denominator) in int64
// arithmetic. Used by the non-harden recovery branch so it stays byte-identical
// to the settle path's core.increase (and to java's primitive-long path).
func divideCeilInt64(numerator, denominator int64) int64 {
	result := numerator / denominator
	if numerator%denominator > 0 {
		result++
	}
	return result
}

func divideCeilStakingBig(numerator, denominator *big.Int) int64 {
	quotient, remainder := new(big.Int).QuoRem(numerator, denominator, new(big.Int))
	if remainder.Sign() > 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	return tcommon.BigInt64Exact(quotient, "staking precompile divideCeil")
}

func encodeInt64Words(values ...int64) []byte {
	out := make([]byte, 32*len(values))
	for i, v := range values {
		copy(out[i*32:(i+1)*32], int64ToBytes32(v))
	}
	return out
}
