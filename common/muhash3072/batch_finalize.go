package muhash3072

import (
	"crypto/sha256"
	"encoding/binary"
	"math/big"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
)

const (
	elemLimbs64                    = 48
	batchFinalizeParallelThreshold = 16
	batchFinalizeMaxWorkers        = 8
	batchFinalizeScratchMaxCap     = 4096
)

// elem3072 is a fixed-width 3072-bit unsigned integer stored as 48 little-endian
// 64-bit limbs. Canonical field elements satisfy 1 <= x < 2^3072 - 1103717.
type elem3072 [elemLimbs64]uint64

// Snapshot captures an immutable rational accumulator state (num / den mod p)
// without paying a modular inversion or heap allocation. Consecutive blocks can
// continue folding into one running Accumulator, capture a Snapshot per block,
// and finalize all snapshots together via FinalizeSnapshots.
type Snapshot struct {
	num   elem3072
	den   elem3072
	valid bool
}

func elemIsZero(w *elem3072) bool {
	var acc uint64
	for i := 0; i < elemLimbs64; i++ {
		acc |= w[i]
	}
	return acc == 0
}

func elemIsOne(w *elem3072) bool {
	if w[0] != 1 {
		return false
	}
	var acc uint64
	for i := 1; i < elemLimbs64; i++ {
		acc |= w[i]
	}
	return acc == 0
}

func elemGEModulus(w *elem3072) bool {
	for i := elemLimbs64 - 1; i >= 1; i-- {
		if w[i] != ^uint64(0) {
			return false
		}
	}
	return w[0] >= modulusWord0
}

func elemIsCanonical(w *elem3072) bool {
	return !elemIsZero(w) && !elemGEModulus(w)
}

func bigToElem(dst *elem3072, n *big.Int) bool {
	if n == nil || n.Sign() <= 0 {
		return false
	}
	if bigWordIs64 {
		words := n.Bits()
		if len(words) > elemLimbs64 {
			return false
		}
		*dst = elem3072{}
		for i, w := range words {
			dst[i] = uint64(w)
		}
		return !elemGEModulus(dst) && !elemIsZero(dst)
	}
	if n.BitLen() > fieldBits {
		return false
	}
	var be [fieldBytes]byte
	n.FillBytes(be[:])
	for i := 0; i < elemLimbs64; i++ {
		off := fieldBytes - (i+1)*8
		dst[i] = binary.BigEndian.Uint64(be[off : off+8])
	}
	return !elemGEModulus(dst) && !elemIsZero(dst)
}

func elemToBig(dst *big.Int, src *elem3072) {
	if bigWordIs64 {
		trimmed := elemLimbs64
		for trimmed > 0 && src[trimmed-1] == 0 {
			trimmed--
		}
		if trimmed == 0 {
			dst.SetBits(nil)
			return
		}
		words := dst.Bits()
		if cap(words) < trimmed {
			words = make([]big.Word, trimmed)
		} else {
			words = words[:trimmed]
		}
		for i := 0; i < trimmed; i++ {
			words[i] = big.Word(src[i])
		}
		dst.SetBits(words)
		return
	}
	var be [fieldBytes]byte
	for i := 0; i < elemLimbs64; i++ {
		off := fieldBytes - (i+1)*8
		binary.BigEndian.PutUint64(be[off:off+8], src[i])
	}
	dst.SetBytes(be[:])
}

// mulMod3072Elem computes dst = (a * b) mod (2^3072 - 1103717) for canonical
// field elements 0 <= a, b < p using the package's Karatsuba + mul24Fast kernel
// (BMI2/ADX assembly on amd64, portable 64-bit limbs elsewhere).
func mulMod3072Elem(dst, a, b *elem3072) {
	var prod [2 * elemLimbs64]uint64
	mul48Karatsuba(&prod, (*[48]uint64)(a), (*[48]uint64)(b))

	var carry uint64
	for i := 0; i < elemLimbs64; i++ {
		hi, lo := bits.Mul64(prod[elemLimbs64+i], fieldCorrectionWord)
		sum, c1 := bits.Add64(prod[i], lo, 0)
		sum, c2 := bits.Add64(sum, carry, 0)
		dst[i] = sum
		carry = hi + c1 + c2
	}
	if carry != 0 {
		var c2 uint64
		dst[0], c2 = bits.Add64(dst[0], carry*fieldCorrectionWord, 0)
		for i := 1; i < elemLimbs64 && c2 != 0; i++ {
			dst[i], c2 = bits.Add64(dst[i], c2, 0)
		}
		if c2 != 0 {
			var c3 uint64
			dst[0], c3 = bits.Add64(dst[0], fieldCorrectionWord, 0)
			for i := 1; i < elemLimbs64 && c3 != 0; i++ {
				dst[i], c3 = bits.Add64(dst[i], c3, 0)
			}
		}
	}
	if elemGEModulus(dst) {
		rem := dst[0] + fieldCorrectionWord
		*dst = elem3072{0: rem}
	}
}

func elemToLEState(out *State, src *elem3072) {
	for i := 0; i < elemLimbs64; i++ {
		binary.LittleEndian.PutUint64(out[i*8:], src[i])
	}
}

// Snapshot captures an observational rational snapshot of a without mutating a
// or computing a modular inverse.
func (a *Accumulator) Snapshot() (Snapshot, error) {
	var snap Snapshot
	if a == nil {
		return snap, errState
	}
	if !bigToElem(&snap.num, &a.num) || !bigToElem(&snap.den, &a.den) {
		return Snapshot{}, errState
	}
	snap.valid = true
	return snap, nil
}

// RestoreSnapshot resets a's rational state (num, den) back to a previously
// captured Snapshot in O(1) without computing a modular inverse.
func (a *Accumulator) RestoreSnapshot(snap Snapshot) error {
	if a == nil || !snap.valid || !elemIsCanonical(&snap.num) || !elemIsCanonical(&snap.den) {
		return errState
	}
	elemToBig(&a.num, &snap.num)
	elemToBig(&a.den, &snap.den)
	return nil
}

// Finalize computes the canonical State and SHA-256 Digest for a single Snapshot.
func (s Snapshot) Finalize() (Finalized, error) {
	var buf [1]Finalized
	var in [1]Snapshot
	in[0] = s
	out, err := FinalizeSnapshots(in[:], buf[:0])
	if err != nil {
		return Finalized{}, err
	}
	return out[0], nil
}

type batchFinalizeScratch struct {
	snaps      []Snapshot
	prefixes   []elem3072
	prods      []elem3072
	nonTrivial []int
	modInput   big.Int
	invBig     big.Int
}

var batchFinalizeScratchPool = sync.Pool{
	New: func() any { return new(batchFinalizeScratch) },
}

func acquireBatchFinalizeScratch(n int, needSnaps bool) *batchFinalizeScratch {
	sc := batchFinalizeScratchPool.Get().(*batchFinalizeScratch)
	if needSnaps {
		if cap(sc.snaps) < n {
			sc.snaps = make([]Snapshot, n)
		} else {
			sc.snaps = sc.snaps[:n]
		}
	}
	if cap(sc.prods) < n {
		sc.prods = make([]elem3072, n)
	} else {
		sc.prods = sc.prods[:n]
	}
	if cap(sc.prefixes) < n {
		sc.prefixes = make([]elem3072, n)
	} else {
		sc.prefixes = sc.prefixes[:0]
	}
	if cap(sc.nonTrivial) < n {
		sc.nonTrivial = make([]int, 0, n)
	} else {
		sc.nonTrivial = sc.nonTrivial[:0]
	}
	return sc
}

func releaseBatchFinalizeScratch(sc *batchFinalizeScratch) {
	if sc == nil || cap(sc.prods) > batchFinalizeScratchMaxCap || cap(sc.snaps) > batchFinalizeScratchMaxCap {
		return
	}
	sc.snaps = sc.snaps[:0]
	sc.prods = sc.prods[:0]
	sc.prefixes = sc.prefixes[:0]
	sc.nonTrivial = sc.nonTrivial[:0]
	batchFinalizeScratchPool.Put(sc)
}

func batchFinalizeWorkerCount(n int) int {
	if n < batchFinalizeParallelThreshold {
		return 1
	}
	return min(runtime.GOMAXPROCS(0), batchFinalizeMaxWorkers, n/4)
}

// FinalizeMany finalizes N accumulators simultaneously using Montgomery's
// batch inversion trick (at most 1 3072-bit modular inverse for the whole
// batch), returning bit-identical results to per-accumulator Finalize().
// Observational: none of the input accumulators are mutated.
func FinalizeMany(accs []*Accumulator) ([]Finalized, error) {
	if len(accs) == 0 {
		return nil, nil
	}
	out := make([]Finalized, len(accs))
	return FinalizeManyInto(accs, out)
}

// FinalizeManyInto finalizes N accumulators into dst (growing dst if needed)
// using Montgomery simultaneous batch inversion.
func FinalizeManyInto(accs []*Accumulator, dst []Finalized) ([]Finalized, error) {
	n := len(accs)
	if n == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	sc := acquireBatchFinalizeScratch(n, true)
	defer releaseBatchFinalizeScratch(sc)

	snaps := sc.snaps
	for i, a := range accs {
		snap, err := a.Snapshot()
		if err != nil {
			return nil, err
		}
		snaps[i] = snap
	}
	if cap(dst) < n {
		dst = make([]Finalized, n)
	} else {
		dst = dst[:n]
	}
	if err := finalizeSnapshotsCore(sc, snaps, dst, nil); err != nil {
		return nil, err
	}
	return dst, nil
}

// FinalizeDigestsInto finalizes N accumulators and writes only their 32-byte
// SHA-256 digests into dst (growing dst if needed).
func FinalizeDigestsInto(accs []*Accumulator, dst [][32]byte) ([][32]byte, error) {
	n := len(accs)
	if n == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	sc := acquireBatchFinalizeScratch(n, true)
	defer releaseBatchFinalizeScratch(sc)

	snaps := sc.snaps
	for i, a := range accs {
		snap, err := a.Snapshot()
		if err != nil {
			return nil, err
		}
		snaps[i] = snap
	}
	if cap(dst) < n {
		dst = make([][32]byte, n)
	} else {
		dst = dst[:n]
	}
	if err := finalizeSnapshotsCore(sc, snaps, nil, dst); err != nil {
		return nil, err
	}
	return dst, nil
}

// FinalizeSnapshots finalizes N accumulator Snapshots into dst (growing dst if
// needed) using Montgomery simultaneous batch inversion.
func FinalizeSnapshots(snaps []Snapshot, dst []Finalized) ([]Finalized, error) {
	n := len(snaps)
	if n == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	sc := acquireBatchFinalizeScratch(n, false)
	defer releaseBatchFinalizeScratch(sc)

	if cap(dst) < n {
		dst = make([]Finalized, n)
	} else {
		dst = dst[:n]
	}
	if err := finalizeSnapshotsCore(sc, snaps, dst, nil); err != nil {
		return nil, err
	}
	return dst, nil
}

// FinalizeSnapshotDigests finalizes N accumulator Snapshots and writes only
// their 32-byte SHA-256 digests into dst (growing dst if needed).
func FinalizeSnapshotDigests(snaps []Snapshot, dst [][32]byte) ([][32]byte, error) {
	n := len(snaps)
	if n == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	sc := acquireBatchFinalizeScratch(n, false)
	defer releaseBatchFinalizeScratch(sc)

	if cap(dst) < n {
		dst = make([][32]byte, n)
	} else {
		dst = dst[:n]
	}
	if err := finalizeSnapshotsCore(sc, snaps, nil, dst); err != nil {
		return nil, err
	}
	return dst, nil
}

func finalizeSnapshotsCore(sc *batchFinalizeScratch, snaps []Snapshot, outFinal []Finalized, outDigests [][32]byte) error {
	n := len(snaps)
	nonTrivial := sc.nonTrivial[:0]
	prods := sc.prods[:n]

	// 1. Validate inputs and separate trivial den == 1 entries from den != 1.
	for i := 0; i < n; i++ {
		s := &snaps[i]
		if !s.valid || !elemIsCanonical(&s.num) || !elemIsCanonical(&s.den) {
			return errState
		}
		if !elemIsOne(&s.den) {
			nonTrivial = append(nonTrivial, i)
		}
	}

	// 2. Simultaneous Montgomery inversion over the M non-trivial denominators:
	//    - M == 0: 0 inversions, 0 multiplications.
	//    - M == 1: 1 inversion.
	//    - M >= 2: (M-1) prefix multiplications + 1 single 3072-bit modular
	//      inverse + 2(M-1) reverse-unwind multiplications (+ M numerator
	//      multiplications in step 3 = 3(M-1) + M total multiplications).
	m := len(nonTrivial)
	if m == 1 {
		idx := nonTrivial[0]
		elemToBig(&sc.modInput, &snaps[idx].den)
		if sc.invBig.ModInverse(&sc.modInput, modulus) == nil {
			return errState
		}
		if !bigToElem(&prods[idx], &sc.invBig) {
			return errState
		}
	} else if m >= 2 {
		prefixes := sc.prefixes[:m]
		prefixes[0] = snaps[nonTrivial[0]].den
		for k := 1; k < m; k++ {
			mulMod3072Elem(&prefixes[k], &prefixes[k-1], &snaps[nonTrivial[k]].den)
		}
		elemToBig(&sc.modInput, &prefixes[m-1])
		if sc.invBig.ModInverse(&sc.modInput, modulus) == nil {
			return errState
		}
		var invRun elem3072
		if !bigToElem(&invRun, &sc.invBig) {
			return errState
		}
		var invK elem3072
		for k := m - 1; k >= 1; k-- {
			idx := nonTrivial[k]
			mulMod3072Elem(&invK, &invRun, &prefixes[k-1])
			mulMod3072Elem(&invRun, &invRun, &snaps[idx].den)
			prods[idx] = invK
		}
		prods[nonTrivial[0]] = invRun
	}

	// 3. Multiply num_i * invDen_i mod p, serialize 384-byte little-endian State,
	//    and compute SHA-256. Parallelize across workers when N >= 16.
	finalizeRange := func(start, end int) bool {
		var prod elem3072
		for i := start; i < end; i++ {
			s := &snaps[i]
			if elemIsOne(&s.den) {
				prod = s.num
			} else if elemIsOne(&s.num) {
				prod = prods[i]
			} else {
				mulMod3072Elem(&prod, &s.num, &prods[i])
			}
			if elemIsZero(&prod) {
				return false
			}
			if outFinal != nil {
				elemToLEState(&outFinal[i].State, &prod)
				outFinal[i].Digest = sha256.Sum256(outFinal[i].State[:])
			} else {
				var st State
				elemToLEState(&st, &prod)
				outDigests[i] = sha256.Sum256(st[:])
			}
		}
		return true
	}

	workers := batchFinalizeWorkerCount(n)
	if workers <= 1 {
		if !finalizeRange(0, n) {
			return errState
		}
		return nil
	}

	var (
		wg     sync.WaitGroup
		failed atomic.Bool
	)
	for w := 1; w < workers; w++ {
		start := w * n / workers
		end := (w + 1) * n / workers
		wg.Add(1)
		go func(s, e int) {
			defer wg.Done()
			if !finalizeRange(s, e) {
				failed.Store(true)
			}
		}(start, end)
	}
	if !finalizeRange(0, n/workers) {
		failed.Store(true)
	}
	wg.Wait()
	if failed.Load() {
		return errState
	}
	return nil
}
