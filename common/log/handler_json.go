package log

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"strconv"
	"time"

	gethlog "github.com/ethereum/go-ethereum/log"
	"github.com/holiman/uint256"
)

const rfc3339MilliFormat = "2006-01-02T15:04:05.000Z07:00"

type staticLeveler struct{ lvl slog.Level }

func (l staticLeveler) Level() slog.Level { return l.lvl }

// JSONHandlerWithLevel returns a structured JSON slog.Handler.
//
// Top-level fields use "t" (RFC3339Milli), "lvl", "msg", and "module".
// Dual-view types like log.Bytes / log.Rate resolve via slog.LogValuer to
// raw JSON numbers, while time.Duration values format cleanly with FormatDuration
// instead of opaque nanosecond integers. Reserved top-level user attribute keys
// are disambiguated so records never contain duplicate JSON keys.
func JSONHandlerWithLevel(wr io.Writer, level slog.Level) slog.Handler {
	return sanitizingHandler{
		next: slog.NewJSONHandler(wr, &slog.HandlerOptions{
			Level:       staticLeveler{lvl: level},
			ReplaceAttr: replaceStructuredAttrJSON,
		}),
	}
}

// LogfmtHandlerWithLevel returns a key=value logfmt slog.Handler.
func LogfmtHandlerWithLevel(wr io.Writer, level slog.Level) slog.Handler {
	return sanitizingHandler{
		next: slog.NewTextHandler(wr, &slog.HandlerOptions{
			Level:       staticLeveler{lvl: level},
			ReplaceAttr: replaceStructuredAttrLogfmt,
		}),
	}
}

type sanitizingHandler struct {
	next       slog.Handler
	inGroup    bool
	seenModule bool
}

func (h sanitizingHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	return h.next.Enabled(ctx, lvl)
}

func (h sanitizingHandler) Handle(ctx context.Context, r slog.Record) error {
	if h.inGroup || r.NumAttrs() == 0 {
		return h.next.Handle(ctx, r)
	}
	needsRewrite := false
	seenMod := h.seenModule
	r.Attrs(func(a slog.Attr) bool {
		if isReservedTopKey(a.Key) {
			needsRewrite = true
			return false
		}
		if a.Key == "module" {
			if seenMod {
				needsRewrite = true
				return false
			}
			seenMod = true
		}
		return true
	})
	if !needsRewrite {
		return h.next.Handle(ctx, r)
	}
	clean := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	seenMod = h.seenModule
	r.Attrs(func(a slog.Attr) bool {
		if isReservedTopKey(a.Key) {
			a.Key += "_"
		} else if a.Key == "module" {
			if seenMod {
				a.Key = "module_"
			} else {
				seenMod = true
			}
		}
		clean.AddAttrs(a)
		return true
	})
	return h.next.Handle(ctx, clean)
}

func (h sanitizingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if h.inGroup || len(attrs) == 0 {
		return sanitizingHandler{
			next:       h.next.WithAttrs(attrs),
			inGroup:    h.inGroup,
			seenModule: h.seenModule,
		}
	}
	seenMod := h.seenModule
	clean := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		if isReservedTopKey(a.Key) {
			a.Key += "_"
		} else if a.Key == "module" {
			if seenMod {
				a.Key = "module_"
			} else {
				seenMod = true
			}
		}
		clean[i] = a
	}
	return sanitizingHandler{
		next:       h.next.WithAttrs(clean),
		inGroup:    false,
		seenModule: seenMod,
	}
}

func (h sanitizingHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return sanitizingHandler{
		next:       h.next.WithGroup(name),
		inGroup:    true,
		seenModule: h.seenModule,
	}
}

func isReservedTopKey(k string) bool {
	switch k {
	case slog.TimeKey, slog.LevelKey, slog.MessageKey, "t", "lvl":
		return true
	default:
		return false
	}
}

func replaceStructuredAttrJSON(groups []string, attr slog.Attr) slog.Attr {
	return replaceStructuredAttr(groups, attr, false)
}

func replaceStructuredAttrLogfmt(groups []string, attr slog.Attr) slog.Attr {
	return replaceStructuredAttr(groups, attr, true)
}

func replaceStructuredAttr(groups []string, attr slog.Attr, logfmt bool) slog.Attr {
	if len(groups) == 0 {
		switch attr.Key {
		case slog.TimeKey:
			if attr.Value.Kind() == slog.KindTime {
				return slog.String("t", attr.Value.Time().Format(rfc3339MilliFormat))
			}
		case slog.LevelKey:
			if l, ok := attr.Value.Any().(slog.Level); ok {
				return slog.String("lvl", gethlog.LevelString(l))
			}
		}
	}

	switch attr.Value.Kind() {
	case slog.KindDuration:
		return slog.String(attr.Key, FormatDuration(attr.Value.Duration()))
	case slog.KindFloat64:
		f := attr.Value.Float64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return slog.String(attr.Key, strconv.FormatFloat(f, 'f', -1, 64))
		}
		return attr
	case slog.KindTime:
		if logfmt {
			return slog.String(attr.Key, attr.Value.Time().Format(rfc3339TimeFormat))
		}
		return attr
	}

	switch v := attr.Value.Any().(type) {
	case *big.Int:
		if v == nil {
			attr.Value = slog.StringValue("<nil>")
		} else {
			attr.Value = slog.StringValue(v.String())
		}
	case *uint256.Int:
		if v == nil {
			attr.Value = slog.StringValue("<nil>")
		} else {
			attr.Value = slog.StringValue(v.Dec())
		}
	case time.Time:
		if logfmt {
			attr.Value = slog.StringValue(v.Format(rfc3339TimeFormat))
		}
	case fmt.Stringer:
		attr.Value = slog.StringValue(fmtStringerSafe(v))
	}
	return attr
}
