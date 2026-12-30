package common

import (
	"math"
	"math/big"
	"math/rand"
	"testing"
)

func TestBigInt64Exact(t *testing.T) {
	if got := BigInt64Exact(big.NewInt(math.MaxInt64), "test"); got != math.MaxInt64 {
		t.Fatalf("got %d, want MaxInt64", got)
	}
	defer func() {
		recovered := recover()
		if _, ok := ArithmeticOverflowFromPanic(recovered); !ok {
			t.Fatalf("got panic %T, want ArithmeticOverflowError", recovered)
		}
	}()
	BigInt64Exact(new(big.Int).Add(big.NewInt(math.MaxInt64), big.NewInt(1)), "test overflow")
}

func TestJavaDoubleToInt64(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   float64
		want int64
	}{
		{name: "positive", in: 123.9, want: 123},
		{name: "negative", in: -123.9, want: -123},
		{name: "nan", in: math.NaN(), want: 0},
		{name: "positive infinity", in: math.Inf(1), want: math.MaxInt64},
		{name: "negative infinity", in: math.Inf(-1), want: math.MinInt64},
		{name: "positive endpoint", in: math.Ldexp(1, 63), want: math.MaxInt64},
		{name: "negative endpoint", in: -math.Ldexp(1, 63), want: math.MinInt64},
		{name: "largest in range", in: math.Nextafter(math.Ldexp(1, 63), 0), want: math.MaxInt64 - 1023},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := JavaDoubleToInt64(tc.in); got != tc.want {
				t.Fatalf("JavaDoubleToInt64(%v): got %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

func TestJavaMathRoundToInt64(t *testing.T) {
	tests := []struct {
		name string
		in   float64
		want int64
	}{
		{"nan", math.NaN(), 0},
		{"pos_inf", math.Inf(1), math.MaxInt64},
		{"neg_inf", math.Inf(-1), math.MinInt64},
		{"pos_zero", 0.0, 0},
		{"neg_zero", math.Copysign(0, -1), 0},
		{"subnormal_pos", math.SmallestNonzeroFloat64, 0},
		{"subnormal_neg", -math.SmallestNonzeroFloat64, 0},
		{"jdk6430675_just_below_half", math.Float64frombits(0x3fdfffffffffffff), 0}, // 0.49999999999999994
		{"exact_half", 0.5, 1},
		{"neg_half", -0.5, 0},
		{"just_below_neg_half", math.Nextafter(-0.5, -1), -1}, // -0.5000000000000001
		{"pos_1_49", 1.49, 1},
		{"pos_1_5", 1.5, 2},
		{"neg_1_49", -1.49, -1},
		{"neg_1_5", -1.5, -1},
		{"neg_1_51", -1.51, -2},
		{"jdk6430675_odd_2p52_plus_1", 4503599627370497.0, 4503599627370497},
		{"jdk6430675_neg_odd_2p52_plus_1", -4503599627370497.0, -4503599627370497},
		{"2p52_minus_half", 4503599627370495.5, 4503599627370496},
		{"neg_2p52_plus_half", -4503599627370495.5, -4503599627370495},
		{"pos_2p63", math.Ldexp(1, 63), math.MaxInt64},
		{"neg_2p63", -math.Ldexp(1, 63), math.MinInt64},
		{"largest_int64_float", math.Nextafter(math.Ldexp(1, 63), 0), math.MaxInt64 - 1023},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := JavaMathRoundToInt64(tt.in); got != tt.want {
				t.Fatalf("JavaMathRoundToInt64(%g / 0x%x): got %d, want %d", tt.in, math.Float64bits(tt.in), got, tt.want)
			}
		})
	}
}

func captureOverflowPanic(fn func() int64) (val int64, overflow bool) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := ArithmeticOverflowFromPanic(r); ok {
				overflow = true
				return
			}
			panic(r)
		}
	}()
	return fn(), false
}

func refMulDiv(a, b, c int64) (int64, bool) {
	n := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	n.Quo(n, big.NewInt(c))
	if !n.IsInt64() {
		return 0, false
	}
	return n.Int64(), true
}

func refMulDivCeil(a, b, c int64) (int64, bool) {
	num := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	q, r := new(big.Int).QuoRem(num, big.NewInt(c), new(big.Int))
	// Match Java ResourceProcessor.divideCeil: longValueExact() BEFORE addExact(q, 1).
	if !q.IsInt64() {
		return 0, false
	}
	qv := q.Int64()
	if r.Sign() > 0 {
		if qv == math.MaxInt64 {
			return 0, false
		}
		qv++
	}
	return qv, true
}

func refMulDivMul(a, b, c, d int64) (int64, bool) {
	num := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	den := new(big.Int).Mul(big.NewInt(c), big.NewInt(d))
	num.Quo(num, den)
	if !num.IsInt64() {
		return 0, false
	}
	return num.Int64(), true
}

func refMulAddMulDiv(a, b, c, d, denom int64, ceil bool) (int64, bool) {
	num := new(big.Int).Add(
		new(big.Int).Mul(big.NewInt(a), big.NewInt(b)),
		new(big.Int).Mul(big.NewInt(c), big.NewInt(d)),
	)
	if ceil {
		q, r := new(big.Int).QuoRem(num, big.NewInt(denom), new(big.Int))
		// Match Java ResourceProcessor.divideCeil: longValueExact() BEFORE addExact(q, 1).
		if !q.IsInt64() {
			return 0, false
		}
		qv := q.Int64()
		if r.Sign() > 0 {
			if qv == math.MaxInt64 {
				return 0, false
			}
			qv++
		}
		return qv, true
	}
	q := new(big.Int).Quo(num, big.NewInt(denom))
	if !q.IsInt64() {
		return 0, false
	}
	return q.Int64(), true
}

func TestExact128MathDifferential(t *testing.T) {
	boundaries := []int64{
		0, 1, 2, 3, -1, -2,
		1_000_000, 28_800, 28_800_000,
		1 << 31, (1 << 31) - 1, -(1 << 31),
		math.MaxInt64 / 2, math.MaxInt64 - 1, math.MaxInt64,
		math.MinInt64 / 2, math.MinInt64 + 1, math.MinInt64,
	}

	// MulInt64Exact over all boundary pairs.
	for _, a := range boundaries {
		for _, b := range boundaries {
			wantBig := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
			got, ok := MulInt64Exact(a, b)
			if wantBig.IsInt64() != ok || (ok && got != wantBig.Int64()) {
				t.Fatalf("MulInt64Exact(%d, %d) = (%d, %v), want (%s, %v)", a, b, got, ok, wantBig, wantBig.IsInt64())
			}
		}
	}

	// MulDivInt64Check / MulDivInt64Exact / MulDivCeilInt64Exact over boundaries.
	for _, a := range boundaries {
		for _, b := range boundaries {
			for _, c := range boundaries {
				if c == 0 {
					continue
				}
				want, wantOK := refMulDiv(a, b, c)
				gotCheck, okCheck := MulDivInt64Check(a, b, c)
				if okCheck != wantOK || (wantOK && gotCheck != want) {
					t.Fatalf("MulDivInt64Check(%d,%d,%d) = (%d,%v), want (%d,%v)", a, b, c, gotCheck, okCheck, want, wantOK)
				}
				gotExact, ovf := captureOverflowPanic(func() int64 {
					return MulDivInt64Exact(a, b, c, "test")
				})
				if ovf == wantOK || (wantOK && gotExact != want) {
					t.Fatalf("MulDivInt64Exact(%d,%d,%d) = (%d,ovf=%v), want (%d,ok=%v)", a, b, c, gotExact, ovf, want, wantOK)
				}
				wantCeil, wantCeilOK := refMulDivCeil(a, b, c)
				gotCeil, ovfCeil := captureOverflowPanic(func() int64 {
					return MulDivCeilInt64Exact(a, b, c, "test")
				})
				if ovfCeil == wantCeilOK || (wantCeilOK && gotCeil != wantCeil) {
					t.Fatalf("MulDivCeilInt64Exact(%d,%d,%d) = (%d,ovf=%v), want (%d,ok=%v)", a, b, c, gotCeil, ovfCeil, wantCeil, wantCeilOK)
				}
			}
		}
	}

	// Randomized differential across MulDivMul and MulAddMulDiv (trunc + ceil).
	rng := rand.New(rand.NewSource(20261213))
	randVal := func() int64 {
		switch rng.Intn(6) {
		case 0:
			return boundaries[rng.Intn(len(boundaries))]
		case 1:
			return rng.Int63()
		case 2:
			return rng.Int63n(1 << 40)
		case 3:
			return -rng.Int63n(1 << 40)
		case 4:
			return rng.Int63n(1000)
		default:
			return math.MaxInt64 - rng.Int63n(1024)
		}
	}
	for range 2000 {
		a, b, c, d, denom := randVal(), randVal(), randVal(), randVal(), randVal()
		if c != 0 && d != 0 {
			want, wantOK := refMulDivMul(a, b, c, d)
			got, ovf := captureOverflowPanic(func() int64 {
				return MulDivMulInt64Exact(a, b, c, d, "test")
			})
			if ovf == wantOK || (wantOK && got != want) {
				t.Fatalf("MulDivMulInt64Exact(%d,%d,%d,%d) = (%d,ovf=%v), want (%d,ok=%v)", a, b, c, d, got, ovf, want, wantOK)
			}
		}
		if denom != 0 {
			want, wantOK := refMulAddMulDiv(a, b, c, d, denom, false)
			got, ovf := captureOverflowPanic(func() int64 {
				return MulAddMulDivInt64Exact(a, b, c, d, denom, "test")
			})
			if ovf == wantOK || (wantOK && got != want) {
				t.Fatalf("MulAddMulDivInt64Exact(%d,%d,%d,%d,%d) = (%d,ovf=%v), want (%d,ok=%v)", a, b, c, d, denom, got, ovf, want, wantOK)
			}
			wantC, wantCOK := refMulAddMulDiv(a, b, c, d, denom, true)
			gotC, ovfC := captureOverflowPanic(func() int64 {
				return MulAddMulDivCeilInt64Exact(a, b, c, d, denom, "test")
			})
			if ovfC == wantCOK || (wantCOK && gotC != wantC) {
				t.Fatalf("MulAddMulDivCeilInt64Exact(%d,%d,%d,%d,%d) = (%d,ovf=%v), want (%d,ok=%v)", a, b, c, d, denom, gotC, ovfC, wantC, wantCOK)
			}
		}
	}

	// Specifically verify ceil overflow boundary: q == MaxInt64 && r > 0 must panic.
	if _, ovf := captureOverflowPanic(func() int64 {
		return MulDivCeilInt64Exact(math.MaxInt64, 2, 2, "exact_max")
	}); ovf {
		t.Fatal("MulDivCeilInt64Exact(MaxInt64, 2, 2) should succeed with MaxInt64")
	}
	if _, ovf := captureOverflowPanic(func() int64 {
		return MulAddMulDivCeilInt64Exact(math.MaxInt64, 2, 1, 1, 2, "ceil_overflow")
	}); !ovf {
		t.Fatal("MulAddMulDivCeilInt64Exact(MaxInt64*2 + 1 / 2) must overflow")
	}

	// Java ResourceProcessor.divideCeil checks q.longValueExact() BEFORE
	// StrictMath.addExact(q, 1): q = MinInt64 - 1 with r = +1 MUST panic
	// instead of incrementing to MinInt64 first.
	if got, ovf := captureOverflowPanic(func() int64 {
		return MulDivCeilInt64Exact(4, 6917529027641081857, -3, "java_order_muldiv")
	}); !ovf {
		t.Fatalf("MulDivCeilInt64Exact(4, 6917529027641081857, -3) = %d, want overflow panic", got)
	}
	if got, ovf := captureOverflowPanic(func() int64 {
		return MulAddMulDivCeilInt64Exact(4, 6917529027641081857, 0, 0, -3, "java_order_muladd")
	}); !ovf {
		t.Fatalf("MulAddMulDivCeilInt64Exact(4, 6917529027641081857, 0, 0, -3) = %d, want overflow panic", got)
	}
	if got, ovf := captureOverflowPanic(func() int64 {
		return MulDivCeilInt64Exact(6917529027641081857, 1_000_000, -750_000, "java_order_precision")
	}); !ovf {
		t.Fatalf("MulDivCeilInt64Exact(6917529027641081857, 1e6, -750e3) = %d, want overflow panic", got)
	}
}

func TestExact128MathZeroAllocs(t *testing.T) {
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = MulInt64Exact(90_000_000_000, 1000)
		_, _ = MulDivInt64Check(90_000_000_000, 1000, 999)
		_ = MulDivInt64Exact(1_234_567_890, 28_800, 1_000_000, "op")
		_ = MulDivCeilInt64Exact(1_234_567_890, 1_000_000, 28_800, "op")
		_ = MulDivMulInt64Exact(50_000_000_000, 43_200_000_000, 1_000_000, 10_000_000_000, "op")
		_ = MulAddMulDivInt64Exact(500_000, 28_000, 300, 28_800, 1_000_000, "op")
		_ = MulAddMulDivCeilInt64Exact(500_000, 28_000_000, 300, 28_800_000, 500_300, "op")
	}); allocs != 0 {
		t.Fatalf("128-bit exact math fast paths allocated %v allocs/op, want 0", allocs)
	}
}

func TestExactMathZeroDivisors(t *testing.T) {
	const op = "zero divisor"
	for name, call := range map[string]func(){
		"MulDiv":           func() { MulDivInt64Exact(1, 2, 0, op) },
		"MulDivCeil":       func() { MulDivCeilInt64Exact(0, 2, 0, op) },
		"MulDivMul/c":      func() { MulDivMulInt64Exact(1, 2, 0, 4, op) },
		"MulDivMul/d":      func() { MulDivMulInt64Exact(1, 2, 3, 0, op) },
		"MulAddMulDiv":     func() { MulAddMulDivInt64Exact(-1, 2, 3, 4, 0, op) },
		"MulAddMulDivCeil": func() { MulAddMulDivCeilInt64Exact(1, 2, 3, 4, 0, op) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				v := recover()
				err, ok := ArithmeticOverflowFromPanic(v)
				if !ok || err.(*ArithmeticOverflowError).Operation != op {
					t.Fatalf("unexpected panic: %#v", v)
				}
			}()
			call()
		})
	}
}
