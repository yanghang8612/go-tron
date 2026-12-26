package muhash3072

import (
	"encoding/binary"
	"fmt"
	"math/big"
	"math/rand"
	"testing"
)

func verifyFinalizeManyParity(t *testing.T, accs []*Accumulator) {
	t.Helper()

	// Capture per-item ground truth before FinalizeMany and again after to
	// prove FinalizeMany is purely observational (zero input mutation).
	want := make([]Finalized, len(accs))
	snaps := make([]Snapshot, len(accs))
	for i, a := range accs {
		f, err := a.Finalize()
		if err != nil {
			t.Fatalf("item %d single Finalize failed: %v", i, err)
		}
		want[i] = f
		s, err := a.Snapshot()
		if err != nil {
			t.Fatalf("item %d Snapshot failed: %v", i, err)
		}
		snaps[i] = s
	}

	got, err := FinalizeMany(accs)
	if err != nil {
		t.Fatalf("FinalizeMany(len=%d) failed: %v", len(accs), err)
	}
	if len(got) != len(want) {
		t.Fatalf("FinalizeMany len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("FinalizeMany item %d/%d mismatch:\n got digest=%x\nwant digest=%x", i, len(accs), got[i].Digest, want[i].Digest)
		}
	}

	gotSnaps, err := FinalizeSnapshots(snaps, nil)
	if err != nil {
		t.Fatalf("FinalizeSnapshots(len=%d) failed: %v", len(snaps), err)
	}
	for i := range want {
		if gotSnaps[i] != want[i] {
			t.Fatalf("FinalizeSnapshots item %d/%d mismatch:\n got digest=%x\nwant digest=%x", i, len(snaps), gotSnaps[i].Digest, want[i].Digest)
		}
	}

	gotDigests, err := FinalizeDigestsInto(accs, nil)
	if err != nil {
		t.Fatalf("FinalizeDigestsInto(len=%d) failed: %v", len(accs), err)
	}
	gotSnapDigests, err := FinalizeSnapshotDigests(snaps, nil)
	if err != nil {
		t.Fatalf("FinalizeSnapshotDigests(len=%d) failed: %v", len(snaps), err)
	}
	for i := range want {
		if gotDigests[i] != want[i].Digest {
			t.Fatalf("FinalizeDigestsInto item %d/%d mismatch: got %x want %x", i, len(accs), gotDigests[i], want[i].Digest)
		}
		if gotSnapDigests[i] != want[i].Digest {
			t.Fatalf("FinalizeSnapshotDigests item %d/%d mismatch: got %x want %x", i, len(snaps), gotSnapDigests[i], want[i].Digest)
		}
	}

	// Verify input accumulators were not mutated.
	for i, a := range accs {
		after, err := a.Finalize()
		if err != nil {
			t.Fatalf("post-FinalizeMany item %d single Finalize failed: %v", i, err)
		}
		if after != want[i] {
			t.Fatalf("FinalizeMany mutated input accumulator %d", i)
		}
	}
}

func TestFinalizeManySizesAndEdgeCases(t *testing.T) {
	sizes := []int{0, 1, 2, 7, 64, 256}
	rng := rand.New(rand.NewSource(0x3072_2026))

	for _, n := range sizes {
		t.Run(fmt.Sprintf("N=%d_mixed", n), func(t *testing.T) {
			accs := make([]*Accumulator, n)
			for i := 0; i < n; i++ {
				a := NewAccumulator()
				switch i % 6 {
				case 0:
					// Empty accumulator (num == 1, den == 1).
				case 1:
					// Insert-only accumulator (num != 1, den == 1).
					var buf [16]byte
					binary.LittleEndian.PutUint64(buf[:8], uint64(i+1))
					binary.LittleEndian.PutUint64(buf[8:], rng.Uint64())
					if err := a.Insert(buf[:]); err != nil {
						t.Fatal(err)
					}
				case 2:
					// Remove-only accumulator (num == 1, den != 1).
					var buf [16]byte
					binary.LittleEndian.PutUint64(buf[:8], uint64(i+1000))
					binary.LittleEndian.PutUint64(buf[8:], rng.Uint64())
					if err := a.Remove(buf[:]); err != nil {
						t.Fatal(err)
					}
				case 3:
					// Insert + Remove of exact same elements back to identity (num == den != 1).
					for k := 0; k < 3; k++ {
						elem := fmt.Appendf(nil, "cancel-%d-%d", i, k)
						if err := a.Insert(elem); err != nil {
							t.Fatal(err)
						}
						if err := a.Remove(elem); err != nil {
							t.Fatal(err)
						}
					}
					fin, err := a.Finalize()
					if err != nil {
						t.Fatal(err)
					}
					if fin.State != EmptyState() || fin.Digest != EmptyDigest() {
						t.Fatalf("expected cancelled identity, got %x", fin.Digest)
					}
				case 4:
					// Duplicate denominator shared across multiple entries in the batch.
					var numElem [12]byte
					binary.LittleEndian.PutUint64(numElem[:8], uint64(i))
					if err := a.Insert(numElem[:]); err != nil {
						t.Fatal(err)
					}
					if err := a.Remove([]byte("shared-denominator-element")); err != nil {
						t.Fatal(err)
					}
				case 5:
					// Multi-op general rational state.
					for k := 0; k < 4; k++ {
						var ins, rem [16]byte
						rng.Read(ins[:])
						rng.Read(rem[:])
						if err := a.Insert(ins[:]); err != nil {
							t.Fatal(err)
						}
						if err := a.Remove(rem[:]); err != nil {
							t.Fatal(err)
						}
					}
				}
				accs[i] = a
			}
			verifyFinalizeManyParity(t, accs)
		})

		t.Run(fmt.Sprintf("N=%d_all_empty", n), func(t *testing.T) {
			accs := make([]*Accumulator, n)
			for i := 0; i < n; i++ {
				accs[i] = NewAccumulator()
			}
			verifyFinalizeManyParity(t, accs)
		})

		t.Run(fmt.Sprintf("N=%d_all_duplicate_denominators", n), func(t *testing.T) {
			accs := make([]*Accumulator, n)
			for i := 0; i < n; i++ {
				a := NewAccumulator()
				if err := a.Insert(fmt.Appendf(nil, "unique-num-%d", i)); err != nil {
					t.Fatal(err)
				}
				if err := a.Remove([]byte("identical-den-across-whole-batch")); err != nil {
					t.Fatal(err)
				}
				accs[i] = a
			}
			verifyFinalizeManyParity(t, accs)
		})
	}
}

func TestFinalizeSnapshotsRunningChainEquivalence(t *testing.T) {
	// Prove the core multi-block algebraic identity:
	// Folding consecutive block deltas into ONE running Accumulator without
	// intermediate ModInverse/FromState and batch-finalizing the N Snapshots
	// produces 100% bit-identical State and Digest at every block compared to
	// finalizing + FromState-reloading after every single block!
	const blocks = 64
	rng := rand.New(rand.NewSource(0x99887766))

	serialAcc := NewAccumulator()
	runningAcc := NewAccumulator()
	// Seed genesis with 16 elements, finalize & reload both identically.
	for i := 0; i < 16; i++ {
		var item [24]byte
		rng.Read(item[:])
		if err := serialAcc.Insert(item[:]); err != nil {
			t.Fatal(err)
		}
	}
	genFin, err := serialAcc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	serialAcc, err = FromState(genFin.State)
	if err != nil {
		t.Fatal(err)
	}
	runningAcc, err = FromState(genFin.State)
	if err != nil {
		t.Fatal(err)
	}

	want := make([]Finalized, blocks)
	snaps := make([]Snapshot, blocks)

	for b := 0; b < blocks; b++ {
		ops := b % 7 // includes 0-op empty blocks!
		for op := 0; op < ops; op++ {
			var ins, rem [20]byte
			rng.Read(ins[:])
			rng.Read(rem[:])
			if err := serialAcc.Remove(rem[:]); err != nil {
				t.Fatal(err)
			}
			if err := serialAcc.Insert(ins[:]); err != nil {
				t.Fatal(err)
			}
			if err := runningAcc.Remove(rem[:]); err != nil {
				t.Fatal(err)
			}
			if err := runningAcc.Insert(ins[:]); err != nil {
				t.Fatal(err)
			}
		}

		// Serial path: Finalize() + FromState() at every block boundary.
		fin, err := serialAcc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		want[b] = fin
		serialAcc, err = FromState(fin.State)
		if err != nil {
			t.Fatal(err)
		}

		// Running batch path: zero-alloc Snapshot(), keep folding into runningAcc!
		snap, err := runningAcc.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snaps[b] = snap
	}

	got, err := FinalizeSnapshots(snaps, nil)
	if err != nil {
		t.Fatalf("FinalizeSnapshots: %v", err)
	}
	for b := 0; b < blocks; b++ {
		if got[b] != want[b] {
			t.Fatalf("block %d running-snapshot mismatch:\n got=%x\nwant=%x", b, got[b].Digest, want[b].Digest)
		}
	}
}

func TestFinalizeManyBoundaryAndInvalidInputs(t *testing.T) {
	// Boundary field values near modulus-1, 1, 2, modulus-2.
	pm1 := new(big.Int).Sub(new(big.Int).Set(modulus), big.NewInt(1))
	pm2 := new(big.Int).Sub(new(big.Int).Set(modulus), big.NewInt(2))

	makeRawAcc := func(num, den *big.Int) *Accumulator {
		a := NewAccumulator()
		a.num.Set(num)
		a.den.Set(den)
		return a
	}

	boundaryAccs := []*Accumulator{
		makeRawAcc(big.NewInt(1), big.NewInt(1)),
		makeRawAcc(pm1, pm1),
		makeRawAcc(pm1, pm2),
		makeRawAcc(pm2, pm1),
		makeRawAcc(big.NewInt(1), pm1),
		makeRawAcc(pm1, big.NewInt(1)),
		makeRawAcc(big.NewInt(2), pm2),
	}
	verifyFinalizeManyParity(t, boundaryAccs)

	// Invalid nil, zero-value, and out-of-range accumulators/snapshots must fail closed.
	validAcc := NewAccumulator()
	var zeroAcc Accumulator
	overMod := makeRawAcc(modulus, big.NewInt(1))

	for name, bad := range map[string][]*Accumulator{
		"nil_entry":  {validAcc, nil},
		"zero_value": {validAcc, &zeroAcc},
		"ge_modulus": {overMod, validAcc},
	} {
		if _, err := FinalizeMany(bad); err == nil {
			t.Fatalf("%s: expected error from FinalizeMany, got nil", name)
		}
	}

	validSnap, err := validAcc.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := FinalizeSnapshots([]Snapshot{validSnap, {}}, nil); err == nil {
		t.Fatal("expected error for zero-value Snapshot, got nil")
	}
}

func FuzzFinalizeManyParity(f *testing.F) {
	f.Add([]byte{}, uint8(0))
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8}, uint8(1))
	f.Add([]byte("tron-muhash3072-montgomery-batch-inversion-seed"), uint8(19))
	f.Add(bytesRepeat([]byte{0xff, 0x00, 0xa5, 0x5a}, 64), uint8(33))

	f.Fuzz(func(t *testing.T, data []byte, countHint uint8) {
		n := int(countHint % 40) // covers 0..39 including >=16 parallel worker path
		accs := make([]*Accumulator, n)
		cursor := 0
		nextBytes := func(size int) []byte {
			if len(data) == 0 {
				return []byte{byte(cursor)}
			}
			out := make([]byte, size)
			for i := 0; i < size; i++ {
				out[i] = data[cursor%len(data)] ^ byte(cursor>>3)
				cursor++
			}
			return out
		}

		var sharedDen []byte
		if len(data) > 0 {
			sharedDen = nextBytes(8)
		}

		for i := 0; i < n; i++ {
			a := NewAccumulator()
			mode := 0
			if len(data) > 0 {
				mode = int(data[i%len(data)]) % 5
			}
			switch mode {
			case 0:
				// identity 1/1
			case 1:
				// insert only (den == 1)
				_ = a.Insert(nextBytes(12))
			case 2:
				// insert + remove back to identity
				elem := nextBytes(10)
				_ = a.Insert(elem)
				_ = a.Remove(elem)
			case 3:
				// duplicate denominator
				_ = a.Insert(nextBytes(12))
				if len(sharedDen) > 0 {
					_ = a.Remove(sharedDen)
				}
			case 4:
				// general rational accumulator
				_ = a.Insert(nextBytes(16))
				_ = a.Remove(nextBytes(16))
				_ = a.Insert(nextBytes(9))
			}
			accs[i] = a
		}
		verifyFinalizeManyParity(t, accs)
	})
}

func bytesRepeat(pattern []byte, count int) []byte {
	out := make([]byte, 0, len(pattern)*count)
	for i := 0; i < count; i++ {
		out = append(out, pattern...)
	}
	return out
}

func BenchmarkFinalizeManyVsSingle(b *testing.B) {
	for _, n := range []int{2, 4, 8, 16, 64, 256} {
		accs := make([]*Accumulator, n)
		snaps := make([]Snapshot, n)
		for i := 0; i < n; i++ {
			a := NewAccumulator()
			var ins, rem [16]byte
			binary.LittleEndian.PutUint64(ins[:8], uint64(i+1))
			binary.LittleEndian.PutUint64(rem[:8], uint64(i+1_000_000))
			if err := a.Insert(ins[:]); err != nil {
				b.Fatal(err)
			}
			if err := a.Remove(rem[:]); err != nil {
				b.Fatal(err)
			}
			accs[i] = a
			s, err := a.Snapshot()
			if err != nil {
				b.Fatal(err)
			}
			snaps[i] = s
		}

		b.Run(fmt.Sprintf("Single/N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				for _, a := range accs {
					if _, err := a.Finalize(); err != nil {
						b.Fatal(err)
					}
				}
			}
		})

		b.Run(fmt.Sprintf("BatchAccs/N=%d", n), func(b *testing.B) {
			out := make([]Finalized, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := FinalizeManyInto(accs, out); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("BatchSnapshots/N=%d", n), func(b *testing.B) {
			out := make([]Finalized, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := FinalizeSnapshots(snaps, out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
