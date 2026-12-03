package log

import (
	"context"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"strings"
	"time"
)

// moduleAliases normalizes legacy module identifiers and parent prefixes into
// canonical names so CLI overrides (--log.module) and runtime /debug/log
// filters continue to work regardless of whether callers pass old or canonical names.
var moduleAliases = map[string]string{
	"gtron":                "node",
	"consensus":            "core/dpos",
	"consensus/dpos":       "core/dpos",
	"core/state":           "state",
	"core/state/snapshots": "state/snapshots",
	"core/state/pruning":   "state/pruning",
	"core/state/lifecycle": "state/lifecycle",
	"core/state/code":      "state/code",
	"debugapi":             "api/debug",
	"grpcapi":              "api/grpc",
	"metricsapi":           "api/metrics",
}

// moduleTags maps canonical module names to compact Erigon-style terminal tags.
// Tags are rendered as "[tag]" in a fixed 10-character left column.
var moduleTags = map[string]string{
	"node":            "node",
	"core/chain":      "chain",
	"core/dpos":       "dpos",
	"core/forks":      "forks",
	"core/txpool":     "txpool",
	"core/producer":   "producer",
	"core/freezer":    "freezer",
	"db/pebble":       "pebble",
	"db/freezer":      "ancient",
	"state/snapshots": "snap",
	"state/pruning":   "prune",
	"state/lifecycle": "maint",
	"state/code":      "state",
	"net/sync":        "sync",
	"net/handler":     "net",
	"net/pbft":        "pbft",
	"p2p/server":      "p2p",
	"p2p/peer":        "p2p",
	"p2p/discover":    "disc",
	"p2p/dns":         "dns",
	"api/http":        "http",
	"api/jsonrpc":     "jsonrpc",
	"api/grpc":        "grpc",
	"api/rpc":         "rpc",
	"api/debug":       "debug",
	"api/metrics":     "metrics",
}

// CanonicalModule returns the normalized hierarchical module name for name.
func CanonicalModule(name string) string {
	name = strings.TrimSpace(name)
	if canonical, ok := moduleAliases[name]; ok {
		return canonical
	}
	if rest, ok := strings.CutPrefix(name, "core/state/"); ok && rest != "" {
		return "state/" + rest
	}
	return name
}

// ModuleTag returns the compact terminal bracket label for module.
func ModuleTag(module string) string {
	canonical := CanonicalModule(module)
	if tag, ok := moduleTags[canonical]; ok {
		return tag
	}
	if canonical == "" {
		return ""
	}
	if idx := strings.LastIndexByte(canonical, '/'); idx >= 0 && idx+1 < len(canonical) {
		return canonical[idx+1:]
	}
	return canonical
}

// Module is a package-scoped, lazily-bound structured logger handle.
//
// Each emission resolves the current global root handler dynamically so calling
// Setup or SetDefault at process start or in tests propagates automatically
// without recreating package-level handles. Unlike geth's log.New, Module also
// supports contextual child handles via With(...) while staying lazy.
type Module struct {
	name  string
	attrs []slog.Attr
}

// NewModule returns a Module logger tagged with module=<name>.
func NewModule(name string) Module {
	return Module{name: CanonicalModule(name)}
}

// Name returns the canonical module name.
func (m Module) Name() string { return m.name }

// With returns a derived Module handle that attaches ctx key/value pairs to
// every record while still resolving the active root handler lazily.
func (m Module) With(ctx ...any) Module {
	extra := argsToAttrs(ctx)
	if len(extra) == 0 {
		return m
	}
	combined := make([]slog.Attr, 0, len(m.attrs)+len(extra))
	combined = append(combined, m.attrs...)
	combined = append(combined, extra...)
	return Module{
		name:  m.name,
		attrs: combined,
	}
}

// enabled performs a lock-free fast-path check before building a slog.Record.
func (m Module) enabled(level slog.Level) bool {
	if state := activeFilter.Load(); state != nil {
		// If file-level vmodule rules are installed, defer to record handling
		// (where the caller PC is known) unless even the lowest possible rule
		// is above level.
		if len(state.vmodule) > 0 {
			if level < state.lowestAny {
				return false
			}
			return rootHandler().Enabled(context.Background(), level)
		}
		if lvl, ok := matchModuleLevel(state.modules, m.name); ok {
			return level >= lvl
		}
		// No module override and no vmodule rules: compare against the active
		// base sink threshold (never lowestFor across unrelated modules) so
		// raising one quiet module to trace never wakes up hot-path guards in
		// core/chain or state/snapshots.
		return level >= state.baseAny
	}
	return rootHandler().Enabled(context.Background(), level)
}

// Enabled reports whether records at level for this module are currently active.
func (m Module) Enabled(level slog.Level) bool { return m.enabled(level) }

// TraceEnabled reports whether Trace records for this module are currently enabled.
func (m Module) TraceEnabled() bool { return m.enabled(LevelTrace) }

// DebugEnabled reports whether Debug records for this module are currently enabled.
func (m Module) DebugEnabled() bool { return m.enabled(LevelDebug) }

// Log emits a record at the specified slog.Level.
func (m Module) Log(level slog.Level, msg string, ctx ...any) {
	if !m.enabled(level) {
		return
	}
	m.emit(level, msg, ctx)
}

// Trace logs at Trace level.
func (m Module) Trace(msg string, ctx ...any) {
	if !m.enabled(LevelTrace) {
		return
	}
	m.emit(LevelTrace, msg, ctx)
}

// Debug logs at Debug level.
func (m Module) Debug(msg string, ctx ...any) {
	if !m.enabled(LevelDebug) {
		return
	}
	m.emit(LevelDebug, msg, ctx)
}

// Info logs at Info level.
func (m Module) Info(msg string, ctx ...any) {
	if !m.enabled(LevelInfo) {
		return
	}
	m.emit(LevelInfo, msg, ctx)
}

// Warn logs at Warn level.
func (m Module) Warn(msg string, ctx ...any) {
	if !m.enabled(LevelWarn) {
		return
	}
	m.emit(LevelWarn, msg, ctx)
}

// Error logs at Error level.
func (m Module) Error(msg string, ctx ...any) {
	if !m.enabled(LevelError) {
		return
	}
	m.emit(LevelError, msg, ctx)
}

// Crit logs at Crit level and terminates the process with exit code 1.
func (m Module) Crit(msg string, ctx ...any) {
	m.emit(LevelCrit, msg, ctx)
	os.Exit(1)
}

func (m Module) emit(level slog.Level, msg string, ctx []any) {
	h := rootHandler()
	if !h.Enabled(context.Background(), level) {
		return
	}
	var pcs [1]uintptr
	// Frame 0: runtime.Callers
	// Frame 1: Module.emit
	// Frame 2: Module.Info / Warn / Debug / ...
	// Frame 3: actual call site
	runtime.Callers(3, pcs[:])

	r := slog.NewRecord(time.Now(), level, msg, pcs[0])
	if m.name != "" {
		r.AddAttrs(slog.String("module", m.name))
	}
	if len(m.attrs) > 0 {
		r.AddAttrs(m.attrs...)
	}
	if len(ctx) > 0 {
		if len(ctx)%2 != 0 {
			padded := make([]any, 0, len(ctx)+3)
			padded = append(padded, ctx...)
			padded = append(padded, nil, "LOG_ERROR", "Normalized odd number of arguments by adding nil")
			r.Add(padded...)
		} else {
			r.Add(ctx...)
		}
	}
	_ = h.Handle(context.Background(), r)
}

func argsToAttrs(args []any) []slog.Attr {
	if len(args) == 0 {
		return nil
	}
	var r slog.Record
	if len(args)%2 != 0 {
		padded := slices.Clone(args)
		padded = append(padded, nil, "LOG_ERROR", "Normalized odd number of arguments by adding nil")
		r.Add(padded...)
	} else {
		r.Add(args...)
	}
	out := make([]slog.Attr, 0, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		out = append(out, a)
		return true
	})
	return out
}
