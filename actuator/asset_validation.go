package actuator

import (
	"math"
	"strings"
	"unicode/utf8"
)

func validReadableBytes(b []byte, max int) bool {
	if len(b) == 0 || len(b) > max {
		return false
	}
	for _, c := range b {
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

func validBytesLen(b []byte, max int, allowEmpty bool) bool {
	if len(b) == 0 {
		return allowEmpty
	}
	return len(b) <= max
}

// isNumericBytes mirrors java-tron TransactionUtil.isNumber: non-empty ASCII
// digits with no leading zero when length > 1 (rejects "+1000001", "01000001").
func isNumericBytes(b []byte) bool {
	if len(b) == 0 || (len(b) > 1 && b[0] == '0') {
		return false
	}
	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// decodeJavaUTF8 reproduces com.google.protobuf.ByteString.toStringUtf8() /
// Java StandardCharsets.UTF_8 decoding using the Unicode maximal-subpart
// U+FFFD replacement algorithm. Unlike Go's strings.ToValidUTF8 (which
// collapses adjacent invalid sequences into one U+FFFD) or a naive
// utf8.DecodeRune loop (which emits one U+FFFD per byte even for a valid
// truncated 2- or 3-byte prefix), this matches Java's UTF-8 decoder
// byte-for-byte while guaranteeing valid UTF-8 for protobuf string marshaling.
func decodeJavaUTF8(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	var sb strings.Builder
	sb.Grow(len(b))
	n := len(b)
	for i := 0; i < n; {
		b0 := b[i]
		if b0 < 0x80 {
			sb.WriteByte(b0)
			i++
			continue
		}
		if b0 >= 0xC2 && b0 <= 0xDF {
			if i+1 < n && b[i+1] >= 0x80 && b[i+1] <= 0xBF {
				sb.Write(b[i : i+2])
				i += 2
				continue
			}
			sb.WriteRune(utf8.RuneError)
			i++
			continue
		}
		if b0 >= 0xE0 && b0 <= 0xEF {
			lo := byte(0x80)
			if b0 == 0xE0 {
				lo = 0xA0
			}
			// Match JDK 8/17 UTF-8 decoder (ByteString.toStringUtf8): isMalformed3
			// checks continuation bits without rejecting 0xED 0xA0..0xBF up front,
			// then replaces a decoded surrogate 3-byte sequence with a single U+FFFD.
			if i+1 < n && b[i+1] >= lo && b[i+1] <= 0xBF {
				if i+2 < n && b[i+2] >= 0x80 && b[i+2] <= 0xBF {
					if b0 == 0xED && b[i+1] >= 0xA0 {
						sb.WriteRune(utf8.RuneError)
					} else {
						sb.Write(b[i : i+3])
					}
					i += 3
					continue
				}
				// Valid 2-byte prefix of a 3-byte sequence: consume 2 bytes as U+FFFD.
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
			sb.WriteRune(utf8.RuneError)
			i++
			continue
		}
		if b0 >= 0xF0 && b0 <= 0xF4 {
			lo, hi := byte(0x80), byte(0xBF)
			if b0 == 0xF0 {
				lo = 0x90
			} else if b0 == 0xF4 {
				hi = 0x8F
			}
			if i+1 < n && b[i+1] >= lo && b[i+1] <= hi {
				if i+2 < n && b[i+2] >= 0x80 && b[i+2] <= 0xBF {
					if i+3 < n && b[i+3] >= 0x80 && b[i+3] <= 0xBF {
						sb.Write(b[i : i+4])
						i += 4
						continue
					}
					// Valid 3-byte prefix of a 4-byte sequence: maximal subpart = 3 bytes.
					sb.WriteRune(utf8.RuneError)
					i += 3
					continue
				}
				// Valid 2-byte prefix of a 4-byte sequence: maximal subpart = 2 bytes.
				sb.WriteRune(utf8.RuneError)
				i += 2
				continue
			}
			sb.WriteRune(utf8.RuneError)
			i++
			continue
		}
		// Invalid lead or unexpected continuation byte: maximal subpart = 1 byte.
		sb.WriteRune(utf8.RuneError)
		i++
	}
	return sb.String()
}

func checkedAddInt64(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}

func checkedSubInt64(a, b int64) (int64, bool) {
	if (b > 0 && a < math.MinInt64+b) || (b < 0 && a > math.MaxInt64+b) {
		return 0, false
	}
	return a - b, true
}
