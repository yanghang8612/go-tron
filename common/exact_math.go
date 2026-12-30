package common

import (
	"fmt"
	"math"
	"math/big"
	"math/bits"
)

// ArithmeticOverflowError mirrors java.math.BigInteger.longValueExact's
// unchecked ArithmeticException. Consensus callers recover only this concrete
// type at transaction/block boundaries; unrelated panics remain fatal.
type ArithmeticOverflowError struct {
	Operation string
}

func (e *ArithmeticOverflowError) Error() string {
	return fmt.Sprintf("arithmetic overflow in %s: result does not fit int64", e.Operation)
}

// BigInt64Exact returns v as int64 or panics with ArithmeticOverflowError,
// matching BigInteger.longValueExact rather than big.Int.Int64's truncation.
func BigInt64Exact(v *big.Int, operation string) int64 {
	if v == nil || !v.IsInt64() {
		panic(&ArithmeticOverflowError{Operation: operation})
	}
	return v.Int64()
}

// ArithmeticOverflowFromPanic converts only the exact arithmetic panic above.
func ArithmeticOverflowFromPanic(v any) (error, bool) {
	err, ok := v.(*ArithmeticOverflowError)
	return err, ok
}

// JavaDoubleToInt64 mirrors Java's narrowing primitive conversion from double
// to long (JLS 5.1.3): NaN becomes zero, finite/out-of-range values and
// infinities saturate to the nearest endpoint, and in-range values truncate
// toward zero. Go deliberately leaves an out-of-range float-to-int conversion
// implementation-dependent, so consensus math must not use a raw cast there.
func JavaDoubleToInt64(v float64) int64 {
	if math.IsNaN(v) {
		return 0
	}
	// float64(math.MaxInt64) rounds to exactly 2^63, the first value outside
	// int64. The preceding representable float is in range and converts safely.
	if v >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	if v <= float64(math.MinInt64) {
		return math.MinInt64
	}
	return int64(v)
}

// JavaMathRoundToInt64 mirrors OpenJDK Math.round(double) / StrictMath.round(double)
// bit-for-bit, avoiding binary64 double-rounding bugs in floor(v + 0.5) (JDK-6430675),
// such as 0.49999999999999994 -> 0 and 4503599627370497.0 -> 4503599627370497.
func JavaMathRoundToInt64(v float64) int64 {
	rawBits := math.Float64bits(v)
	biasedExp := int64((rawBits & 0x7ff0000000000000) >> 52)
	shift := (53 - 2 + 1023) - biasedExp
	if (shift & -64) == 0 {
		r := int64((rawBits & 0x000fffffffffffff) | 0x0010000000000000)
		if int64(rawBits) < 0 {
			r = -r
		}
		return ((r >> uint(shift)) + 1) >> 1
	}
	return JavaDoubleToInt64(v)
}

// MulInt64Exact computes a * b and reports whether the exact product fits in a
// signed int64, matching Java BigInteger.multiply().longValueExact() with zero
// heap allocations.
func MulInt64Exact(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	neg := (a < 0) != (b < 0)
	ua := uint64(a)
	if a < 0 {
		ua = -ua
	}
	ub := uint64(b)
	if b < 0 {
		ub = -ub
	}
	hi, lo := bits.Mul64(ua, ub)
	if hi != 0 {
		return 0, false
	}
	if neg {
		if lo > uint64(math.MaxInt64)+1 {
			return 0, false
		}
		return int64(-lo), true
	}
	if lo > math.MaxInt64 {
		return 0, false
	}
	return int64(lo), true
}

// MulDivInt64Check computes truncating (a * b) / c (matching Java
// BigInteger.multiply().divide().longValueExact()) and reports whether the
// quotient fits in int64. Non-negative in-range operands run allocation-free
// via 128-bit math/bits arithmetic; negative inputs and zero divisors fall back
// to big.Int so edge-case signs and division-by-zero panics stay identical.
func MulDivInt64Check(a, b, c int64) (int64, bool) {
	if a >= 0 && b >= 0 && c > 0 {
		hi, lo := bits.Mul64(uint64(a), uint64(b))
		if hi >= uint64(c) {
			return 0, false
		}
		q, _ := bits.Div64(hi, lo, uint64(c))
		if q > math.MaxInt64 {
			return 0, false
		}
		return int64(q), true
	}
	n := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	n.Quo(n, big.NewInt(c))
	if !n.IsInt64() {
		return 0, false
	}
	return n.Int64(), true
}

// MulDivInt64Exact computes truncating (a * b) / c or panics with
// ArithmeticOverflowError if the divisor is zero or the quotient does not fit in int64.
func MulDivInt64Exact(a, b, c int64, operation string) int64 {
	if c == 0 {
		panic(&ArithmeticOverflowError{Operation: operation})
	}
	if a >= 0 && b >= 0 && c > 0 {
		hi, lo := bits.Mul64(uint64(a), uint64(b))
		if hi >= uint64(c) {
			panic(&ArithmeticOverflowError{Operation: operation})
		}
		q, _ := bits.Div64(hi, lo, uint64(c))
		if q > math.MaxInt64 {
			panic(&ArithmeticOverflowError{Operation: operation})
		}
		return int64(q)
	}
	n := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	n.Quo(n, big.NewInt(c))
	return BigInt64Exact(n, operation)
}

// MulDivCeilInt64Exact computes (a * b) / c rounded up when the QuoRem
// remainder is strictly positive (matching divideCeilBig), or panics with
// ArithmeticOverflowError if the divisor is zero or the result does not fit in int64.
func MulDivCeilInt64Exact(a, b, c int64, operation string) int64 {
	if c == 0 {
		panic(&ArithmeticOverflowError{Operation: operation})
	}
	if a >= 0 && b >= 0 && c > 0 {
		hi, lo := bits.Mul64(uint64(a), uint64(b))
		if hi >= uint64(c) {
			panic(&ArithmeticOverflowError{Operation: operation})
		}
		q, r := bits.Div64(hi, lo, uint64(c))
		if r > 0 {
			if q >= math.MaxInt64 {
				panic(&ArithmeticOverflowError{Operation: operation})
			}
			return int64(q + 1)
		}
		if q > math.MaxInt64 {
			panic(&ArithmeticOverflowError{Operation: operation})
		}
		return int64(q)
	}
	num := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	q, r := new(big.Int).QuoRem(num, big.NewInt(c), new(big.Int))
	// Match Java ResourceProcessor.divideCeil: check longValueExact() on the
	// quotient BEFORE StrictMath.addExact(q, 1) when remainder > 0.
	qv := BigInt64Exact(q, operation)
	if r.Sign() > 0 {
		if qv == math.MaxInt64 {
			panic(&ArithmeticOverflowError{Operation: operation})
		}
		return qv + 1
	}
	return qv
}

// MulDivMulInt64Exact computes truncating (a * b) / (c * d) or panics with
// ArithmeticOverflowError if the divisor is zero or the quotient does not fit in int64.
func MulDivMulInt64Exact(a, b, c, d int64, operation string) int64 {
	if c == 0 || d == 0 {
		panic(&ArithmeticOverflowError{Operation: operation})
	}
	if a >= 0 && b >= 0 && c > 0 && d > 0 {
		dHi, dLo := bits.Mul64(uint64(c), uint64(d))
		if dHi == 0 {
			nHi, nLo := bits.Mul64(uint64(a), uint64(b))
			if nHi >= dLo {
				panic(&ArithmeticOverflowError{Operation: operation})
			}
			q, _ := bits.Div64(nHi, nLo, dLo)
			if q > math.MaxInt64 {
				panic(&ArithmeticOverflowError{Operation: operation})
			}
			return int64(q)
		}
	}
	num := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	den := new(big.Int).Mul(big.NewInt(c), big.NewInt(d))
	num.Quo(num, den)
	return BigInt64Exact(num, operation)
}

// MulAddMulDivInt64Exact computes truncating (a*b + c*d) / denom or panics with
// ArithmeticOverflowError if the divisor is zero or the quotient does not fit in int64.
func MulAddMulDivInt64Exact(a, b, c, d, denom int64, operation string) int64 {
	if denom == 0 {
		panic(&ArithmeticOverflowError{Operation: operation})
	}
	if a >= 0 && b >= 0 && c >= 0 && d >= 0 && denom > 0 {
		hi1, lo1 := bits.Mul64(uint64(a), uint64(b))
		hi2, lo2 := bits.Mul64(uint64(c), uint64(d))
		lo, carry := bits.Add64(lo1, lo2, 0)
		hi, ovf := bits.Add64(hi1, hi2, carry)
		if ovf == 0 {
			if hi >= uint64(denom) {
				panic(&ArithmeticOverflowError{Operation: operation})
			}
			q, _ := bits.Div64(hi, lo, uint64(denom))
			if q > math.MaxInt64 {
				panic(&ArithmeticOverflowError{Operation: operation})
			}
			return int64(q)
		}
	}
	num := new(big.Int).Add(
		new(big.Int).Mul(big.NewInt(a), big.NewInt(b)),
		new(big.Int).Mul(big.NewInt(c), big.NewInt(d)),
	)
	num.Quo(num, big.NewInt(denom))
	return BigInt64Exact(num, operation)
}

// MulAddMulDivCeilInt64Exact computes (a*b + c*d) / denom rounded up when the
// QuoRem remainder is strictly positive, or panics with ArithmeticOverflowError
// if the divisor is zero or the result does not fit in int64.
func MulAddMulDivCeilInt64Exact(a, b, c, d, denom int64, operation string) int64 {
	if denom == 0 {
		panic(&ArithmeticOverflowError{Operation: operation})
	}
	if a >= 0 && b >= 0 && c >= 0 && d >= 0 && denom > 0 {
		hi1, lo1 := bits.Mul64(uint64(a), uint64(b))
		hi2, lo2 := bits.Mul64(uint64(c), uint64(d))
		lo, carry := bits.Add64(lo1, lo2, 0)
		hi, ovf := bits.Add64(hi1, hi2, carry)
		if ovf == 0 {
			if hi >= uint64(denom) {
				panic(&ArithmeticOverflowError{Operation: operation})
			}
			q, r := bits.Div64(hi, lo, uint64(denom))
			if r > 0 {
				if q >= math.MaxInt64 {
					panic(&ArithmeticOverflowError{Operation: operation})
				}
				return int64(q + 1)
			}
			if q > math.MaxInt64 {
				panic(&ArithmeticOverflowError{Operation: operation})
			}
			return int64(q)
		}
	}
	num := new(big.Int).Add(
		new(big.Int).Mul(big.NewInt(a), big.NewInt(b)),
		new(big.Int).Mul(big.NewInt(c), big.NewInt(d)),
	)
	q, r := new(big.Int).QuoRem(num, big.NewInt(denom), new(big.Int))
	// Match Java ResourceProcessor.divideCeil: check longValueExact() on the
	// quotient BEFORE StrictMath.addExact(q, 1) when remainder > 0.
	qv := BigInt64Exact(q, operation)
	if r.Sign() > 0 {
		if qv == math.MaxInt64 {
			panic(&ArithmeticOverflowError{Operation: operation})
		}
		return qv + 1
	}
	return qv
}
