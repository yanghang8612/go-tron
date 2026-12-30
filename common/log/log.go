// Package log is gtron's structured-logging engine built directly on Go's
// log/slog while preserving interface compatibility with go-ethereum/log.
// Every gtron package imports this package (never go-ethereum/log or stdlib
// log directly) so terminal formatting, JSON fidelity, module tags, dynamic
// runtime filtering, and rotating file sinks work uniformly everywhere.
//
// Typical use — package-level Module so each line carries a left "[tag]" on
// terminals and "module=<name>" in structured sinks:
//
//	import gtronlog "github.com/tronprotocol/go-tron/common/log"
//	var log = gtronlog.NewModule("net/sync")
//	log.Info("Sync started", "peer", id, "head", n)
//
// Contextual child loggers stay lazy (safe to construct at any time):
//
//	dbLog := log.With("db", "chaindata")
//	dbLog.Info("Database opened", "cache", gtronlog.Bytes(cacheBytes))
package log

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gethlog "github.com/ethereum/go-ethereum/log"
	"gopkg.in/natefinch/lumberjack.v2"
)

// Logger is the gtron logger interface, compatible with go-ethereum/log.Logger.
type Logger = gethlog.Logger

// Level constants — re-exported under shorter names.
const (
	LevelTrace = gethlog.LevelTrace
	LevelDebug = gethlog.LevelDebug
	LevelInfo  = gethlog.LevelInfo
	LevelWarn  = gethlog.LevelWarn
	LevelError = gethlog.LevelError
	LevelCrit  = gethlog.LevelCrit
)

// Re-exports for handler construction and compatibility with tests.
var (
	NewLogger      = gethlog.NewLogger
	DiscardHandler = gethlog.DiscardHandler
)

var defaultLogger atomic.Pointer[Logger]

func init() {
	l := gethlog.Root()
	defaultLogger.Store(&l)
}

// Root returns the current process-wide default Logger.
func Root() Logger {
	if ptr := defaultLogger.Load(); ptr != nil && *ptr != nil {
		return *ptr
	}
	return gethlog.Root()
}

func rootHandler() slog.Handler {
	return Root().Handler()
}

// SetDefault replaces the process-wide default Logger and bridges both
// go-ethereum/log and Go's stdlib log/slog default logger to the same handler.
// When installing a custom (non-managed) handler, any prior global dynamic
// filter state and pending TTL timer are cleared so stale module/vmodule rules
// cannot silently filter records emitted through the new logger.
func SetDefault(l Logger) {
	if l == nil {
		l = NewLogger(DiscardHandler())
	}
	installLogger(l, nil)
}

// EmitAudit emits a WARN-level audit record directly to the active console/file
// sinks, bypassing dynamic verbosity/module/vmodule suppression so security-
// relevant runtime changes (such as /debug/log raising verbosity to crit)
// cannot hide their own audit trail.
func EmitAudit(module, msg string, ctx ...any) {
	h := bypassFilterHandler(rootHandler())
	var pcs [1]uintptr
	runtime.Callers(2, pcs[:])
	r := slog.NewRecord(time.Now(), LevelWarn, msg, pcs[0])
	if canonical := CanonicalModule(module); canonical != "" {
		r.AddAttrs(slog.String("module", canonical))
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

// New returns a Logger derived from the current Root with ctx attributes attached.
// For package-level loggers, prefer NewModule (and Module.With) so Setup updates
// propagate automatically.
func New(ctx ...any) Logger {
	return Root().With(ctx...)
}

// Top-level convenience logging functions (mainly for one-shot CLI tools).
func Trace(msg string, ctx ...any) { emitTopLevel(LevelTrace, msg, ctx) }
func Debug(msg string, ctx ...any) { emitTopLevel(LevelDebug, msg, ctx) }
func Info(msg string, ctx ...any)  { emitTopLevel(LevelInfo, msg, ctx) }
func Warn(msg string, ctx ...any)  { emitTopLevel(LevelWarn, msg, ctx) }
func Error(msg string, ctx ...any) { emitTopLevel(LevelError, msg, ctx) }
func Crit(msg string, ctx ...any) {
	emitTopLevel(LevelCrit, msg, ctx)
	os.Exit(1)
}

func emitTopLevel(level slog.Level, msg string, ctx []any) {
	h := rootHandler()
	if !h.Enabled(context.Background(), level) {
		return
	}
	var pcs [1]uintptr
	runtime.Callers(3, pcs[:])
	r := slog.NewRecord(time.Now(), level, msg, pcs[0])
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

// SetupCLI installs a sensible default logger for standalone CLI utilities:
// terminal output on stderr at Info level.
func SetupCLI() {
	_ = Setup(3, "terminal", "")
}

// Setup configures the global root logger. Safe to call multiple times.
//
//   - verbosity uses the 0-5 scale: 0=Crit 1=Error 2=Warn 3=Info 4=Debug 5=Trace.
//   - format must be one of "terminal" (default), "json", "logfmt".
//   - file is optional; if non-empty, records are tee'd to that path in JSON.
func Setup(verbosity int, format, file string) error {
	return SetupWithModules(verbosity, format, file, nil)
}

const (
	defaultFileMaxSizeMB = 200
	defaultFileBackups   = 10
	defaultFileMaxAge    = 28
)

// SetupOptions configures console and rotating-file logging. FileVerbosity -1
// inherits Verbosity; otherwise it accepts the same 0-5 scale.
type SetupOptions struct {
	Verbosity      int
	Format         string
	Color          string // auto (default) | always | never
	File           string
	Dir            string // optional Erigon-style log directory (defaults filename to gtron.log when File is empty)
	FileFormat     string
	Modules        []string
	Vmodule        string // optional Geth-style glob=level ruleset
	FileVerbosity  int
	FileMaxSizeMB  int
	FileMaxBackups int
	FileMaxAgeDays int
	FileCompress   bool
}

// SetupWithModules configures the global logger with optional per-module levels.
func SetupWithModules(verbosity int, format, file string, modules []string) error {
	return SetupWithOptions(SetupOptions{
		Verbosity:      verbosity,
		Format:         format,
		File:           file,
		FileFormat:     "json",
		Modules:        modules,
		FileVerbosity:  -1,
		FileMaxSizeMB:  defaultFileMaxSizeMB,
		FileMaxBackups: defaultFileBackups,
		FileMaxAgeDays: defaultFileMaxAge,
		FileCompress:   true,
	})
}

// SetupWithOptions configures the root logger and optional rotating file sink.
func SetupWithOptions(opts SetupOptions) error {
	if opts.Verbosity < 0 || opts.Verbosity > 5 {
		return fmt.Errorf("verbosity %d out of range 0-5", opts.Verbosity)
	}
	if opts.FileVerbosity < -1 || opts.FileVerbosity > 5 {
		return fmt.Errorf("file verbosity %d out of range -1 or 0-5", opts.FileVerbosity)
	}
	colorMode, err := parseColorMode(opts.Color)
	if err != nil {
		return err
	}

	logFile := strings.TrimSpace(opts.File)
	if logFile == "" && strings.TrimSpace(opts.Dir) != "" {
		logFile = filepath.Join(strings.TrimSpace(opts.Dir), "gtron.log")
	}

	if logFile != "" {
		fileFormat := strings.ToLower(strings.TrimSpace(opts.FileFormat))
		if fileFormat != "" && fileFormat != "terminal" && fileFormat != "json" && fileFormat != "logfmt" {
			return fmt.Errorf("unknown file log format %q (want terminal|json|logfmt)", opts.FileFormat)
		}
		if opts.FileMaxSizeMB < 1 {
			return fmt.Errorf("log file max size must be >= 1 MiB")
		}
		if opts.FileMaxBackups < 0 {
			return fmt.Errorf("log file max backups must be >= 0")
		}
		if opts.FileMaxAgeDays < 0 {
			return fmt.Errorf("log file max age must be >= 0 days")
		}
	}

	consoleLevel := gethlog.FromLegacyLevel(opts.Verbosity)
	fileLevel := consoleLevel
	if opts.FileVerbosity >= 0 {
		fileLevel = gethlog.FromLegacyLevel(opts.FileVerbosity)
	}
	moduleLevels, err := ParseModuleLevels(opts.Modules)
	if err != nil {
		return err
	}
	vmoduleRules, err := ParseVmodule(opts.Vmodule)
	if err != nil {
		return err
	}

	// Inner formatters accept down to LevelTrace; dynamicFilterHandler applies
	// active console/file levels, module overrides, and vmodule rules so
	// runtime /debug/log adjustments work without recreating sinks.
	var primary slog.Handler
	switch strings.ToLower(strings.TrimSpace(opts.Format)) {
	case "", "terminal":
		primary = NewTerminalHandlerWithLevel(os.Stderr, LevelTrace, shouldUseColor(os.Stderr, colorMode))
	case "json":
		primary = JSONHandlerWithLevel(os.Stderr, LevelTrace)
	case "logfmt":
		primary = LogfmtHandlerWithLevel(os.Stderr, LevelTrace)
	default:
		return fmt.Errorf("unknown log format %q (want terminal|json|logfmt)", opts.Format)
	}
	state := newFilterState(consoleLevel, fileLevel, logFile != "", moduleLevels, vmoduleRules, strings.TrimSpace(opts.Vmodule))
	primary = dynamicFilterHandler{next: primary, baseline: state}

	handler := primary
	var closer io.Closer
	if state.hasFile {
		if err := prepareLogFile(logFile); err != nil {
			return err
		}
		writer := &fileSink{writer: &lumberjack.Logger{
			Filename:   logFile,
			MaxSize:    opts.FileMaxSizeMB,
			MaxBackups: opts.FileMaxBackups,
			MaxAge:     opts.FileMaxAgeDays,
			LocalTime:  true,
			Compress:   opts.FileCompress,
		}}
		var secondary slog.Handler
		switch strings.ToLower(strings.TrimSpace(opts.FileFormat)) {
		case "terminal":
			secondary = NewTerminalHandlerWithLevel(writer, LevelTrace, false)
		case "logfmt":
			secondary = LogfmtHandlerWithLevel(writer, LevelTrace)
		case "", "json":
			secondary = JSONHandlerWithLevel(writer, LevelTrace)
		}
		secondary = dynamicFilterHandler{next: secondary, isFile: true, baseline: state}
		handler = teeHandler{primary: primary, secondary: secondary, reportOnce: new(sync.Once)}
		closer = writer
	}

	installLogger(NewLogger(handler), closer)
	return nil
}

func prepareLogFile(path string) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create log directory: %w", err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open log file: %w", err)
	}
	if err := f.Chmod(0o600); err != nil {
		f.Close()
		return fmt.Errorf("set log file permissions: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close prepared log file: %w", err)
	}
	return nil
}

// lumberjack reopens a closed file on the next Write. Serialize the closed
// check with Write and Close, including calls through previously saved loggers.
type fileSink struct {
	mu     sync.Mutex
	writer io.WriteCloser
	closed bool
}

func (s *fileSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return len(p), nil
	}
	return s.writer.Write(p)
}

func (s *fileSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.writer.Close()
}

var fileSinkState struct {
	sync.Mutex
	closer   io.Closer
	baseline *filterState
}

func installLogger(logger Logger, closer io.Closer) {
	handler := logger.Handler()
	baseline, managed := managedFilter(handler)
	var previous io.Closer
	fileSinkState.Lock()
	// Deriving from the current setup preserves live overrides and the sink.
	// Restoring an older logger must not inherit a newer setup's filter.
	if !managed || (baseline != nil && baseline != fileSinkState.baseline) {
		fileSinkState.baseline = baseline
		if baseline != nil && baseline.hasFile && closer == nil {
			// Rotation already closed this saved logger's file.
			baseline = newFilterState(baseline.consoleLevel, baseline.fileLevel, false, baseline.modules, baseline.vmodule, baseline.vmoduleRaw)
		}
		setBaselineFilter(baseline)
		previous = fileSinkState.closer
		fileSinkState.closer = closer
	}
	defaultLogger.Store(&logger)
	gethlog.SetDefault(logger)
	slog.SetDefault(slog.New(handler))
	fileSinkState.Unlock()
	if previous != nil {
		if err := previous.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close previous log file: %v\n", err)
		}
	}
}

// Close flushes and closes the active rotating file sink, if any.
func Close() error {
	fileSinkState.Lock()
	closer := fileSinkState.closer
	fileSinkState.closer = nil
	fileSinkState.Unlock()
	if closer == nil {
		return nil
	}
	return closer.Close()
}

// RedactArgs returns a copy of argv with values for the named flags replaced.
// Both double-dash (--flag=val / --flag val) and single-dash (-flag=val / -flag val)
// forms accepted by Go's flag/urfave/cli parsers are redacted; scanning stops at "--".
func RedactArgs(argv []string, sensitiveFlags ...string) []string {
	sensitive := make(map[string]struct{}, len(sensitiveFlags))
	for _, flag := range sensitiveFlags {
		trimmed := strings.TrimLeft(flag, "-")
		if trimmed != "" {
			sensitive[trimmed] = struct{}{}
		}
	}
	out := append([]string(nil), argv...)
	for i := 0; i < len(out); i++ {
		arg := out[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		prefix := "-"
		nameValue := arg[1:]
		if strings.HasPrefix(arg, "--") {
			prefix = "--"
			nameValue = arg[2:]
		}
		name, _, hasValue := strings.Cut(nameValue, "=")
		if _, ok := sensitive[name]; !ok {
			continue
		}
		if hasValue {
			out[i] = prefix + name + "=<redacted>"
			continue
		}
		if i+1 < len(out) {
			out[i+1] = "<redacted>"
			i++
		}
	}
	return out
}

// ParseModuleLevels parses module-specific level overrides. Legacy module names
// are normalized automatically to canonical module names.
func ParseModuleLevels(specs []string) (map[string]slog.Level, error) {
	levels := make(map[string]slog.Level)
	for _, spec := range specs {
		for _, part := range strings.Split(spec, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			key, val, ok := strings.Cut(part, "=")
			if !ok {
				return nil, fmt.Errorf("invalid log module override %q (want module=level)", part)
			}
			module := CanonicalModule(key)
			if module == "" {
				return nil, fmt.Errorf("invalid log module override %q (empty module)", part)
			}
			level, err := ParseLevel(strings.TrimSpace(val))
			if err != nil {
				return nil, fmt.Errorf("invalid log module override %q: %w", part, err)
			}
			levels[module] = level
		}
	}
	return levels, nil
}

// ParseLevel parses either a named slog level or the legacy 0-5 verbosity scale.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "trace":
		return LevelTrace, nil
	case "debug":
		return LevelDebug, nil
	case "info":
		return LevelInfo, nil
	case "warn", "warning":
		return LevelWarn, nil
	case "error":
		return LevelError, nil
	case "crit", "critical":
		return LevelCrit, nil
	}
	v, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0, fmt.Errorf("unknown level %q", s)
	}
	if v < 0 || v > 5 {
		return 0, fmt.Errorf("verbosity %d out of range 0-5", v)
	}
	return gethlog.FromLegacyLevel(v), nil
}

func parseColorMode(mode string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "auto":
		return "auto", nil
	case "always":
		return "always", nil
	case "never":
		return "never", nil
	default:
		return "", fmt.Errorf("unknown log color mode %q (want auto|always|never)", mode)
	}
}

func shouldUseColor(f *os.File, mode string) bool {
	switch mode {
	case "always":
		return true
	case "never":
		return false
	default:
		return useColor(f)
	}
}

func useColor(f *os.File) bool {
	// Per https://no-color.org/, NO_COLOR disables color only when non-empty.
	if os.Getenv("NO_COLOR") != "" {
		return false
	}
	if os.Getenv("TERM") == "dumb" {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}
