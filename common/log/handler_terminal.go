package log

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	gethlog "github.com/ethereum/go-ethereum/log"
	"github.com/holiman/uint256"
)

const (
	// termMsgJust aligns the start of key=value pairs for short messages while
	// letting longer messages overflow cleanly with a single space.
	termMsgJust = 32
	// tagColWidth fixes the Erigon-style "[tag]" column to 10 characters
	// (e.g. "[sync]    ", "[freezer] ", "[producer]") for fast visual scanning.
	tagColWidth = 10
	// terminalCommaThreshold inserts thousand separators for integers >= 10,000
	// while keeping 4-digit ports/years/small counts clean.
	terminalCommaThreshold = 10_000

	// maxPooledTermBuf caps retained sync.Pool buffer capacity so one huge log
	// line cannot permanently pin memory.
	maxPooledTermBuf = 64 * 1024

	rfc3339TimeFormat = "2006-01-02T15:04:05Z07:00"
)

var (
	padSpaces   = []byte("                                ")
	termBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 256)
			return &b
		},
	}
)

type groupedAttr struct {
	prefix string
	attr   slog.Attr
}

// TerminalHandler formats slog records for human consumption:
//
//	INFO [12-03|15:08:01.099] [sync]     Imported blocks                  head=81,642,100 blocks=1344 ...
//
// Unlike go-ethereum's TerminalHandler, it renders the module as a fixed-width
// left "[tag]" column (Erigon style) and intentionally omits cross-record
// fieldPadding so unrelated modules never poison each other's column spacing.
type TerminalHandler struct {
	mu          *sync.Mutex
	wr          io.Writer
	lvl         slog.Level
	useColor    bool
	attrs       []groupedAttr
	groupPrefix string
}

// NewTerminalHandler returns a TerminalHandler accepting all levels.
func NewTerminalHandler(wr io.Writer, useColor bool) *TerminalHandler {
	return NewTerminalHandlerWithLevel(wr, LevelTrace, useColor)
}

// NewTerminalHandlerWithLevel returns a TerminalHandler filtering below lvl.
func NewTerminalHandlerWithLevel(wr io.Writer, lvl slog.Level, useColor bool) *TerminalHandler {
	return &TerminalHandler{
		mu:       &sync.Mutex{},
		wr:       wr,
		lvl:      lvl,
		useColor: useColor,
	}
}

func (h *TerminalHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.lvl
}

func (h *TerminalHandler) Handle(_ context.Context, r slog.Record) error {
	// Format outside h.mu so slow/complex formatters do not serialize writers
	// and a Stringer that itself logs cannot deadlock logging.
	bp := termBufPool.Get().(*[]byte)
	buf := h.format((*bp)[:0], r)

	h.mu.Lock()
	_, err := h.wr.Write(buf)
	h.mu.Unlock()

	if cap(buf) <= maxPooledTermBuf {
		*bp = buf[:0]
		termBufPool.Put(bp)
	}
	return err
}

func (h *TerminalHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]groupedAttr, len(h.attrs), len(h.attrs)+len(attrs))
	copy(next, h.attrs)
	for _, a := range attrs {
		next = append(next, groupedAttr{prefix: h.groupPrefix, attr: a})
	}
	return &TerminalHandler{
		mu:          h.mu,
		wr:          h.wr,
		lvl:         h.lvl,
		useColor:    h.useColor,
		attrs:       next,
		groupPrefix: h.groupPrefix,
	}
}

func (h *TerminalHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &TerminalHandler{
		mu:          h.mu,
		wr:          h.wr,
		lvl:         h.lvl,
		useColor:    h.useColor,
		attrs:       slices.Clone(h.attrs),
		groupPrefix: joinGroupPrefix(h.groupPrefix, name),
	}
}

func joinGroupPrefix(prefix, key string) string {
	if prefix == "" {
		return key
	}
	if key == "" {
		return prefix
	}
	return prefix + "." + key
}

func (h *TerminalHandler) format(buf []byte, r slog.Record) []byte {
	var color string
	if h.useColor {
		switch {
		case r.Level >= LevelCrit:
			color = "\x1b[35m"
		case r.Level >= LevelError:
			color = "\x1b[31m"
		case r.Level >= LevelWarn:
			color = "\x1b[33m"
		case r.Level >= LevelInfo:
			color = "\x1b[32m"
		case r.Level >= LevelDebug:
			color = "\x1b[36m"
		default:
			color = "\x1b[34m"
		}
	}

	b := bytes.NewBuffer(buf)
	if color != "" {
		b.WriteString(color)
		b.WriteString(gethlog.LevelAlignedString(r.Level))
		b.WriteString("\x1b[0m")
	} else {
		b.WriteString(gethlog.LevelAlignedString(r.Level))
	}

	b.WriteByte('[')
	writeTermTime(b, r.Time)
	b.WriteString("] ")

	// Resolve module tag from top-level handler attrs or record attrs.
	module := findGroupedModuleAttr(h.attrs, h.groupPrefix, r)
	if tag := ModuleTag(module); tag != "" {
		bracketed := "[" + tag + "]"
		if h.useColor {
			b.WriteString("\x1b[2m")
			b.WriteString(bracketed)
			b.WriteString("\x1b[0m")
		} else {
			b.WriteString(bracketed)
		}
		if len(bracketed) < tagColWidth {
			b.Write(padSpaces[:tagColWidth-len(bracketed)])
		}
		b.WriteByte(' ')
	}

	msg := escapeTermMessage(r.Message)
	b.WriteString(msg)

	hasKV := countVisibleGroupedAttrs(h.attrs, h.groupPrefix, r, module != "") > 0
	if hasKV && len(msg) < termMsgJust {
		b.Write(padSpaces[:termMsgJust-len(msg)])
	}

	// Skip only the single top-level "module" attr that populated the left [tag],
	// preserving any additional user-provided "module" attrs.
	skippedModule := module == ""
	var writeAttr func(prefix string, attr slog.Attr)
	writeAttr = func(prefix string, attr slog.Attr) {
		if attr.Equal(slog.Attr{}) {
			return
		}
		if attr.Value.Kind() == slog.KindGroup {
			sub := attr.Value.Group()
			if len(sub) == 0 {
				return
			}
			subPrefix := joinGroupPrefix(prefix, attr.Key)
			for _, child := range sub {
				writeAttr(subPrefix, child)
			}
			return
		}
		if attr.Key == "" {
			return
		}
		if prefix == "" && attr.Key == "module" && !skippedModule {
			skippedModule = true
			return
		}
		fullKey := joinGroupPrefix(prefix, attr.Key)
		b.WriteByte(' ')
		if color != "" {
			b.WriteString(color)
			b.Write(appendEscapeTermString(b.AvailableBuffer(), fullKey))
			b.WriteString("\x1b[0m=")
		} else {
			b.Write(appendEscapeTermString(b.AvailableBuffer(), fullKey))
			b.WriteByte('=')
		}
		val := formatTermValue(attr.Value, b.AvailableBuffer())
		b.Write(val)
	}

	for _, ga := range h.attrs {
		writeAttr(ga.prefix, ga.attr)
	}
	r.Attrs(func(attr slog.Attr) bool {
		writeAttr(h.groupPrefix, attr)
		return true
	})

	b.WriteByte('\n')
	return b.Bytes()
}

func findGroupedModuleAttr(handlerAttrs []groupedAttr, recordPrefix string, r slog.Record) string {
	for _, ga := range handlerAttrs {
		if ga.prefix == "" && ga.attr.Key == "module" {
			return ga.attr.Value.String()
		}
	}
	if recordPrefix != "" {
		return ""
	}
	var module string
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "module" {
			module = a.Value.String()
			return false
		}
		return true
	})
	return module
}

func findModuleAttr(handlerAttrs []slog.Attr, r slog.Record) string {
	var module string
	for _, a := range handlerAttrs {
		if a.Key == "module" {
			return a.Value.String()
		}
	}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "module" {
			module = a.Value.String()
			return false
		}
		return true
	})
	return module
}

func countVisibleGroupedAttrs(handlerAttrs []groupedAttr, recordPrefix string, r slog.Record, skipOneTopModule bool) int {
	n := 0
	skipped := !skipOneTopModule
	var countAttr func(prefix string, a slog.Attr)
	countAttr = func(prefix string, a slog.Attr) {
		if a.Equal(slog.Attr{}) {
			return
		}
		if a.Value.Kind() == slog.KindGroup {
			subPrefix := joinGroupPrefix(prefix, a.Key)
			for _, child := range a.Value.Group() {
				countAttr(subPrefix, child)
			}
			return
		}
		if a.Key == "" {
			return
		}
		if prefix == "" && a.Key == "module" && !skipped {
			skipped = true
			return
		}
		n++
	}
	for _, ga := range handlerAttrs {
		countAttr(ga.prefix, ga.attr)
	}
	r.Attrs(func(a slog.Attr) bool {
		countAttr(recordPrefix, a)
		return true
	})
	return n
}

func formatTermValue(v slog.Value, tmp []byte) (result []byte) {
	var raw any
	defer func() {
		if err := recover(); err != nil {
			if raw != nil {
				if rv := reflect.ValueOf(raw); rv.Kind() == reflect.Pointer && rv.IsNil() {
					result = append(tmp, "<nil>"...)
					return
				}
			}
			result = appendEscapeTermString(tmp, fmt.Sprintf("!PANIC(%v)", err))
		}
	}()

	// Check dual-view TerminalValuer and TerminalStringer BEFORE v.Resolve()
	// so types like log.Bytes emit "15.95MiB" on terminals while JSON gets uint64.
	// Note: Go's slog stores slog.LogValuer implementations under KindLogValuer,
	// not KindAny, so we must inspect both kinds prior to resolving.
	switch v.Kind() {
	case slog.KindAny, slog.KindLogValuer:
		raw = v.Any()
		if raw == nil {
			return append(tmp, "<nil>"...)
		}
		switch tv := raw.(type) {
		case TerminalValuer:
			return appendEscapeTermString(tmp, tv.TerminalValue())
		case TerminalStringer:
			return appendEscapeTermString(tmp, tv.TerminalString())
		}
	}

	v = v.Resolve()
	switch v.Kind() {
	case slog.KindString:
		return appendEscapeTermString(tmp, v.String())
	case slog.KindInt64:
		return appendIntComma(tmp, v.Int64(), terminalCommaThreshold)
	case slog.KindUint64:
		return appendUintComma(tmp, v.Uint64(), terminalCommaThreshold)
	case slog.KindFloat64:
		return append(tmp, FormatFloatTrim(v.Float64(), 3)...)
	case slog.KindBool:
		return strconv.AppendBool(tmp, v.Bool())
	case slog.KindDuration:
		return appendEscapeTermString(tmp, FormatDuration(v.Duration()))
	case slog.KindTime:
		return v.Time().AppendFormat(tmp, rfc3339TimeFormat)
	}

	raw = v.Any()
	if raw == nil {
		return append(tmp, "<nil>"...)
	}
	switch x := raw.(type) {
	case *big.Int:
		if x == nil {
			return append(tmp, "<nil>"...)
		}
		return appendBigIntComma(tmp, x)
	case *uint256.Int:
		if x == nil {
			return append(tmp, "<nil>"...)
		}
		if x.IsUint64() {
			return appendUintComma(tmp, x.Uint64(), terminalCommaThreshold)
		}
		return append(tmp, x.PrettyDec(',')...)
	case error:
		return appendEscapeTermString(tmp, x.Error())
	case TerminalValuer:
		return appendEscapeTermString(tmp, x.TerminalValue())
	case TerminalStringer:
		return appendEscapeTermString(tmp, x.TerminalString())
	case fmt.Stringer:
		return appendEscapeTermString(tmp, x.String())
	}

	internal := fmt.Appendf(nil, "%+v", raw)
	return appendEscapeTermString(tmp, string(internal))
}

func appendBigIntComma(dst []byte, n *big.Int) []byte {
	if n.IsUint64() {
		return appendUintComma(dst, n.Uint64(), terminalCommaThreshold)
	}
	if n.IsInt64() {
		return appendIntComma(dst, n.Int64(), terminalCommaThreshold)
	}
	text := n.String()
	buf := make([]byte, len(text)+len(text)/3)
	comma := 0
	i := len(buf) - 1
	for j := len(text) - 1; j >= 0; j, i = j-1, i-1 {
		c := text[j]
		switch {
		case c == '-':
			buf[i] = c
		case comma == 3:
			buf[i] = ','
			i--
			comma = 0
			buf[i] = c
			comma++
		default:
			buf[i] = c
			comma++
		}
	}
	return append(dst, buf[i+1:]...)
}

func appendEscapeTermString(dst []byte, s string) []byte {
	needsQuoting := false
	needsEscaping := false
	for _, r := range s {
		if r == ' ' || r == '=' {
			needsQuoting = true
			continue
		}
		if r <= '"' || r > '~' {
			needsEscaping = true
			break
		}
	}
	if needsEscaping {
		return strconv.AppendQuote(dst, s)
	}
	if needsQuoting {
		dst = append(dst, '"')
		dst = append(dst, s...)
		return append(dst, '"')
	}
	return append(dst, s...)
}

func escapeTermMessage(s string) string {
	for _, r := range s {
		if r < ' ' || r > '~' || r == '=' {
			return strconv.Quote(s)
		}
	}
	return s
}

func writeTermTime(buf *bytes.Buffer, t time.Time) {
	_, month, day := t.Date()
	writeTwoDigits(buf, int(month))
	buf.WriteByte('-')
	writeTwoDigits(buf, day)
	buf.WriteByte('|')
	hour, min, sec := t.Clock()
	writeTwoDigits(buf, hour)
	buf.WriteByte(':')
	writeTwoDigits(buf, min)
	buf.WriteByte(':')
	writeTwoDigits(buf, sec)
	buf.WriteByte('.')
	ms := t.Nanosecond() / 1e6
	buf.WriteByte(byte('0' + ms/100))
	buf.WriteByte(byte('0' + (ms/10)%10))
	buf.WriteByte(byte('0' + ms%10))
}

func writeTwoDigits(buf *bytes.Buffer, n int) {
	if n < 0 {
		n = 0
	}
	buf.WriteByte(byte('0' + (n/10)%10))
	buf.WriteByte(byte('0' + n%10))
}
