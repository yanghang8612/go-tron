package log

import (
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// TerminalValuer is implemented by log value wrappers that want a concise,
// human-friendly rendering in TerminalHandler while exposing structured raw
// values via slog.LogValuer in JSON/logfmt handlers.
type TerminalValuer interface {
	TerminalValue() string
}

// TerminalStringer matches go-ethereum's log.TerminalStringer so types like
// common.Hash and common.Address render in shortened form on terminals without
// importing this package.
type TerminalStringer interface {
	TerminalString() string
}

// Duration wraps time.Duration so terminal and JSON/logfmt logs consistently
// emit human-scaled rounded durations (never raw 9-digit nanoseconds).
type Duration time.Duration

func (d Duration) TerminalValue() string { return FormatDuration(time.Duration(d)) }
func (d Duration) String() string        { return FormatDuration(time.Duration(d)) }
func (d Duration) LogValue() slog.Value  { return slog.StringValue(FormatDuration(time.Duration(d))) }

// ETA wraps a remaining duration: TerminalHandler renders the two largest units
// (e.g. "21d19h", "29m54s", "42s"), while JSON/logfmt emits int64 seconds for
// numeric aggregation and alerting.
type ETA time.Duration

func (e ETA) TerminalValue() string { return FormatETA(time.Duration(e)) }
func (e ETA) String() string        { return FormatETA(time.Duration(e)) }
func (e ETA) LogValue() slog.Value {
	d := time.Duration(e)
	if d <= 0 {
		return slog.Int64Value(0)
	}
	return slog.Int64Value(int64(math.Round(d.Seconds())))
}

// Age wraps a past timestamp: TerminalHandler renders how far behind wall-clock
// time it is using the two largest human units (e.g. "4mo2w", "3d5h", "12s"),
// while JSON/logfmt emits int64 seconds behind now.
type Age time.Time

func (a Age) TerminalValue() string { return FormatAge(time.Time(a)) }
func (a Age) String() string        { return FormatAge(time.Time(a)) }
func (a Age) LogValue() slog.Value {
	t := time.Time(a)
	if t.IsZero() {
		return slog.Int64Value(0)
	}
	sec := int64(time.Since(t).Seconds())
	if sec < 0 {
		sec = 0
	}
	return slog.Int64Value(sec)
}

// Bytes wraps a byte count: TerminalHandler renders compact IEC units
// ("15.95MiB", "21.84GiB"), while JSON/logfmt preserves the exact uint64 count.
type Bytes uint64

func (b Bytes) TerminalValue() string { return FormatBytes(uint64(b)) }
func (b Bytes) String() string        { return FormatBytes(uint64(b)) }
func (b Bytes) LogValue() slog.Value  { return slog.Uint64Value(uint64(b)) }

// Rate wraps a per-second throughput value: TerminalHandler formats with
// adaptive precision ("12,500", "44.3", "2.45"), while JSON preserves float64
// (or string "NaN"/"Inf" for non-finite values).
type Rate float64

func (r Rate) TerminalValue() string { return FormatRate(float64(r)) }
func (r Rate) String() string        { return FormatRate(float64(r)) }
func (r Rate) LogValue() slog.Value  { return safeFloatLogValue(float64(r)) }

// Pct wraps a percentage value on a 0..100 scale: TerminalHandler renders
// "96.1%" / "100%", while JSON preserves numeric float64.
type Pct float64

// PctRatio constructs a Pct from a 0..1 ratio.
func PctRatio(ratio float64) Pct { return Pct(ratio * 100) }

func (p Pct) TerminalValue() string { return FormatPct(float64(p)) }
func (p Pct) String() string        { return FormatPct(float64(p)) }
func (p Pct) LogValue() slog.Value  { return safeFloatLogValue(float64(p)) }

// Compact wraps a large numeric metric (such as TRON energy): TerminalHandler
// renders SI-scaled values ("172.6M", "19.9k"), while JSON keeps float64.
type Compact float64

func (c Compact) TerminalValue() string { return FormatCompact(float64(c)) }
func (c Compact) String() string        { return FormatCompact(float64(c)) }
func (c Compact) LogValue() slog.Value  { return safeFloatLogValue(float64(c)) }

// RawInt renders an integer without thousand separators on terminals (useful
// for ports, PIDs, error codes, and IDs).
type RawInt int64

func (n RawInt) TerminalValue() string { return strconv.FormatInt(int64(n), 10) }
func (n RawInt) String() string        { return strconv.FormatInt(int64(n), 10) }
func (n RawInt) LogValue() slog.Value  { return slog.Int64Value(int64(n)) }

// RawUint renders an unsigned integer without thousand separators on terminals.
type RawUint uint64

func (n RawUint) TerminalValue() string { return strconv.FormatUint(uint64(n), 10) }
func (n RawUint) String() string        { return strconv.FormatUint(uint64(n), 10) }
func (n RawUint) LogValue() slog.Value  { return slog.Uint64Value(uint64(n)) }

// FormatDuration renders d in concise ASCII units with bounded precision.
// Using ASCII "us" instead of Unicode "µs" prevents quoting in terminal/logfmt.
func FormatDuration(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	neg := d < 0
	if neg {
		if d == math.MinInt64 {
			return "-2562047h"
		}
		d = -d
	}
	var out string
	switch {
	case d < time.Microsecond:
		out = strconv.FormatInt(int64(d), 10) + "ns"
	case d < time.Millisecond:
		us := float64(d) / float64(time.Microsecond)
		if us < 10 {
			out = FormatFloatTrim(us, 2) + "us"
		} else if us < 100 {
			out = FormatFloatTrim(us, 1) + "us"
		} else if rounded := int64(math.Round(us)); rounded >= 1000 {
			out = "1ms"
		} else {
			out = strconv.FormatInt(rounded, 10) + "us"
		}
	case d < time.Second:
		ms := float64(d) / float64(time.Millisecond)
		if ms < 10 {
			out = FormatFloatTrim(ms, 2) + "ms"
		} else if ms < 100 {
			out = FormatFloatTrim(ms, 1) + "ms"
		} else if rounded := int64(math.Round(ms)); rounded >= 1000 {
			out = "1s"
		} else {
			out = strconv.FormatInt(rounded, 10) + "ms"
		}
	case d < time.Minute:
		sec := float64(d) / float64(time.Second)
		if sec < 10 {
			out = FormatFloatTrim(sec, 2) + "s"
		} else if math.Round(sec*10)/10 >= 60 {
			out = "1m"
		} else {
			out = FormatFloatTrim(sec, 1) + "s"
		}
	case d < time.Hour:
		totalSec := int64(math.Round(d.Seconds()))
		m := totalSec / 60
		s := totalSec % 60
		if m >= 60 {
			out = formatHourMinSec(m/60, m%60, s)
		} else if s == 0 {
			out = strconv.FormatInt(m, 10) + "m"
		} else {
			out = strconv.FormatInt(m, 10) + "m" + strconv.FormatInt(s, 10) + "s"
		}
	default:
		totalSec := int64(math.Round(d.Seconds()))
		h := totalSec / 3600
		m := (totalSec % 3600) / 60
		s := totalSec % 60
		out = formatHourMinSec(h, m, s)
	}
	if neg {
		return "-" + out
	}
	return out
}

func formatHourMinSec(h, m, s int64) string {
	var b strings.Builder
	b.WriteString(strconv.FormatInt(h, 10))
	b.WriteByte('h')
	if m > 0 {
		b.WriteString(strconv.FormatInt(m, 10))
		b.WriteByte('m')
	}
	if h < 10 && s > 0 {
		if m == 0 {
			b.WriteString("0m")
		}
		b.WriteString(strconv.FormatInt(s, 10))
		b.WriteByte('s')
	}
	return b.String()
}

var humanAgeUnits = []struct {
	size   time.Duration
	symbol string
}{
	{12 * 30 * 24 * time.Hour, "y"},
	{30 * 24 * time.Hour, "mo"},
	{7 * 24 * time.Hour, "w"},
	{24 * time.Hour, "d"},
	{time.Hour, "h"},
	{time.Minute, "m"},
	{time.Second, "s"},
}

var etaUnits = []struct {
	size   time.Duration
	symbol string
}{
	{24 * time.Hour, "d"},
	{time.Hour, "h"},
	{time.Minute, "m"},
	{time.Second, "s"},
}

const maxDisplayETA = 10 * 365 * 24 * time.Hour

// FormatETA formats a positive remaining duration with up to 2 leading units
// from d/h/m/s (e.g. "21d19h", "29m54s", "42s").
func FormatETA(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	if d > maxDisplayETA {
		return ">10y"
	}
	return formatUnits(d, etaUnits, 2)
}

// FormatAge formats the elapsed wall-clock age since t using up to 2 leading
// human units.
func FormatAge(t time.Time) string {
	if t.IsZero() {
		return "0s"
	}
	return FormatAgeDuration(time.Since(t))
}

// FormatAgeDuration formats an age duration using up to 2 leading human units.
func FormatAgeDuration(d time.Duration) string {
	if d < time.Second {
		return "0s"
	}
	return formatUnits(d, humanAgeUnits, 2)
}

func formatUnits(d time.Duration, units []struct {
	size   time.Duration
	symbol string
}, maxParts int) string {
	if d < time.Second {
		return "0s"
	}
	var b strings.Builder
	parts := 0
	for _, u := range units {
		if d >= u.size {
			b.WriteString(strconv.FormatInt(int64(d/u.size), 10))
			b.WriteString(u.symbol)
			d %= u.size
			parts++
			if parts >= maxParts {
				break
			}
		}
	}
	if b.Len() == 0 {
		return "0s"
	}
	return b.String()
}

// FormatBytes formats a byte count using compact IEC binary units without
// trailing ".00" noise (e.g. "512B", "128MiB", "15.95MiB", "21.8GiB").
func FormatBytes(n uint64) string {
	const (
		kib = 1024.0
		mib = kib * 1024
		gib = mib * 1024
		tib = gib * 1024
		pib = tib * 1024
	)
	f := float64(n)
	switch {
	case n < 1024:
		return strconv.FormatUint(n, 10) + "B"
	case f < mib:
		return formatScaledUnit(f/kib, "KiB")
	case f < gib:
		return formatScaledUnit(f/mib, "MiB")
	case f < tib:
		return formatScaledUnit(f/gib, "GiB")
	case f < pib:
		return formatScaledUnit(f/tib, "TiB")
	default:
		return formatScaledUnit(f/pib, "PiB")
	}
}

func formatScaledUnit(v float64, unit string) string {
	switch {
	case v < 10:
		return FormatFloatTrim(v, 2) + unit
	case v < 100:
		return FormatFloatTrim(v, 2) + unit
	default:
		return FormatFloatTrim(v, 1) + unit
	}
}

// FormatRate formats a throughput rate adaptively for terminal scanning.
func FormatRate(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	abs := math.Abs(v)
	switch {
	case abs == 0:
		return "0"
	case abs >= 1e15:
		// Guard against float64 -> int64 overflow/UB on extreme magnitudes.
		return strconv.FormatFloat(v, 'g', 4, 64)
	case abs >= 1000:
		rounded := int64(math.Round(v))
		if rounded < 0 {
			return "-" + string(appendUintComma(nil, uint64(-rounded), terminalCommaThreshold))
		}
		return string(appendUintComma(nil, uint64(rounded), terminalCommaThreshold))
	case abs >= 100:
		return strconv.FormatInt(int64(math.Round(v)), 10)
	case abs >= 10:
		return FormatFloatTrim(v, 1)
	default:
		return FormatFloatTrim(v, 2)
	}
}

// FormatPct formats a 0..100 percentage with up to 1 decimal place.
func FormatPct(pct float64) string {
	if math.IsNaN(pct) || math.IsInf(pct, 0) {
		return strconv.FormatFloat(pct, 'f', -1, 64)
	}
	return FormatFloatTrim(pct, 1) + "%"
}

// FormatCompact formats a large count using SI suffixes ("k", "M", "G", "T").
func FormatCompact(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	abs := math.Abs(v)
	switch {
	case abs >= 1e12:
		return FormatFloatTrim(v/1e12, 2) + "T"
	case abs >= 1e9:
		return FormatFloatTrim(v/1e9, 2) + "G"
	case abs >= 1e6:
		return FormatFloatTrim(v/1e6, 2) + "M"
	case abs >= 1e3:
		return FormatFloatTrim(v/1e3, 1) + "k"
	default:
		return FormatFloatTrim(v, 2)
	}
}

// FormatFloatTrim formats f with up to maxPrec fractional digits and trims
// trailing zeroes and any dangling decimal point.
func FormatFloatTrim(f float64, maxPrec int) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	if maxPrec < 0 {
		maxPrec = 0
	}
	s := strconv.FormatFloat(f, 'f', maxPrec, 64)
	if maxPrec == 0 || !strings.ContainsRune(s, '.') {
		if s == "-0" {
			return "0"
		}
		return s
	}
	s = strings.TrimRight(s, "0")
	s = strings.TrimRight(s, ".")
	if s == "-0" || s == "" {
		return "0"
	}
	return s
}

func safeFloatLogValue(f float64) slog.Value {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return slog.StringValue(strconv.FormatFloat(f, 'f', -1, 64))
	}
	rounded := math.Round(f*100) / 100
	if math.IsInf(rounded, 0) {
		return slog.Float64Value(f)
	}
	return slog.Float64Value(rounded)
}

// appendIntComma appends n to dst with thousand commas when |n| >= threshold.
func appendIntComma(dst []byte, n int64, threshold uint64) []byte {
	if n < 0 {
		dst = append(dst, '-')
		// Handle math.MinInt64 without overflow.
		return appendUintComma(dst, uint64(-(n+1))+1, threshold)
	}
	return appendUintComma(dst, uint64(n), threshold)
}

func appendUintComma(dst []byte, n uint64, threshold uint64) []byte {
	if n < threshold {
		return strconv.AppendUint(dst, n, 10)
	}
	var out [26]byte
	i := len(out) - 1
	comma := 0
	for ; n > 0; i-- {
		if comma == 3 {
			comma = 0
			out[i] = ','
		} else {
			comma++
			out[i] = '0' + byte(n%10)
			n /= 10
		}
	}
	return append(dst, out[i+1:]...)
}

// FormatLogfmtUint64 formats n with thousand separators for terminal display.
func FormatLogfmtUint64(n uint64) string {
	return string(appendUintComma(nil, n, terminalCommaThreshold))
}

// fmtStringerSafe avoids crashing on typed-nil or panicking fmt.Stringer implementations.
func fmtStringerSafe(v fmt.Stringer) (out string) {
	if v == nil {
		return "<nil>"
	}
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return "<nil>"
	}
	defer func() {
		if r := recover(); r != nil {
			out = fmt.Sprintf("!PANIC(%v)", r)
		}
	}()
	return v.String()
}
