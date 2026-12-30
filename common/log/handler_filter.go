package log

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

type vmoduleRule struct {
	raw     string
	pattern *regexp.Regexp
	level   slog.Level
}

const (
	maxVmoduleRulesetLen = 4096
	maxVmoduleRules      = 64
)

type filterState struct {
	consoleLevel  slog.Level
	fileLevel     slog.Level
	hasFile       bool
	modules       map[string]slog.Level
	vmodule       []vmoduleRule
	vmoduleRaw    string
	pcCache       sync.Map // uintptr -> pcCacheEntry
	baseAny       slog.Level
	lowestConsole slog.Level
	lowestFile    slog.Level
	lowestAny     slog.Level
}

type pcCacheEntry struct {
	matched bool
	level   slog.Level
}

var activeFilter atomic.Pointer[filterState]

func newFilterState(consoleLevel, fileLevel slog.Level, hasFile bool, modules map[string]slog.Level, vmodule []vmoduleRule, vmoduleRaw string) *filterState {
	cp := make(map[string]slog.Level, len(modules))
	for mod, lvl := range modules {
		cp[CanonicalModule(mod)] = lvl
	}
	baseAll := consoleLevel
	if hasFile && fileLevel < baseAll {
		baseAll = fileLevel
	}
	lowestC := computeLowest(consoleLevel, cp, vmodule)
	lowestF := computeLowest(fileLevel, cp, vmodule)
	lowestAll := lowestC
	if hasFile && lowestF < lowestAll {
		lowestAll = lowestF
	}
	return &filterState{
		consoleLevel:  consoleLevel,
		fileLevel:     fileLevel,
		hasFile:       hasFile,
		modules:       cp,
		vmodule:       vmodule,
		vmoduleRaw:    vmoduleRaw,
		baseAny:       baseAll,
		lowestConsole: lowestC,
		lowestFile:    lowestF,
		lowestAny:     lowestAll,
	}
}

func computeLowest(base slog.Level, modules map[string]slog.Level, vmodule []vmoduleRule) slog.Level {
	lowest := base
	for _, lvl := range modules {
		if lvl < lowest {
			lowest = lvl
		}
	}
	for _, rule := range vmodule {
		if rule.level < lowest {
			lowest = rule.level
		}
	}
	return lowest
}

func (s *filterState) baseFor(isFile bool) slog.Level {
	if isFile {
		return s.fileLevel
	}
	return s.consoleLevel
}

func (s *filterState) lowestFor(isFile bool) slog.Level {
	if isFile {
		return s.lowestFile
	}
	return s.lowestConsole
}

func (s *filterState) matchPC(pc uintptr) (slog.Level, bool) {
	if len(s.vmodule) == 0 || pc == 0 {
		return 0, false
	}
	if cached, ok := s.pcCache.Load(pc); ok {
		entry := cached.(pcCacheEntry)
		return entry.level, entry.matched
	}
	fs := runtime.CallersFrames([]uintptr{pc})
	frame, _ := fs.Next()
	file := frame.File
	var matched bool
	var lvl slog.Level
	for _, rule := range s.vmodule {
		if rule.pattern.MatchString("+" + file) {
			lvl = rule.level
			matched = true
		}
	}
	s.pcCache.Store(pc, pcCacheEntry{matched: matched, level: lvl})
	return lvl, matched
}

// ParseVmodule parses a Geth-compatible comma-separated list of file/path
// glob patterns and levels: e.g. "sync.go=debug,p2p/peer.go=5,core/freezer/*=warn".
// Semantics follow go-ethereum's GlogHandler: "*" path segments match zero or
// more subdirectories ("(/.*)?"), last matching rule wins, and rules may both
// raise and lower verbosity for matching files.
func ParseVmodule(ruleset string) ([]vmoduleRule, error) {
	ruleset = strings.TrimSpace(ruleset)
	if ruleset == "" {
		return nil, nil
	}
	if len(ruleset) > maxVmoduleRulesetLen {
		return nil, fmt.Errorf("vmodule ruleset too long (%d > %d bytes)", len(ruleset), maxVmoduleRulesetLen)
	}
	var rules []vmoduleRule
	for _, part := range strings.Split(ruleset, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if len(rules) >= maxVmoduleRules {
			return nil, fmt.Errorf("too many vmodule rules (max %d)", maxVmoduleRules)
		}
		pat, lvlStr, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("invalid vmodule rule %q (want pattern=level)", part)
		}
		pat = strings.TrimSpace(pat)
		lvlStr = strings.TrimSpace(lvlStr)
		if pat == "" || lvlStr == "" {
			return nil, fmt.Errorf("invalid vmodule rule %q (empty pattern or level)", part)
		}
		lvl, err := ParseLevel(lvlStr)
		if err != nil {
			return nil, fmt.Errorf("invalid vmodule rule %q: %w", part, err)
		}
		var comps []string
		for _, comp := range strings.Split(pat, "/") {
			if comp != "" {
				comps = append(comps, comp)
			}
		}
		if len(comps) == 0 {
			return nil, fmt.Errorf("invalid vmodule pattern %q", pat)
		}
		isGoFile := strings.HasSuffix(pat, ".go")
		matcher := ".*"
		stemGlobTail := false
		for i, comp := range comps {
			isLast := i == len(comps)-1
			switch {
			case comp == "*":
				// Geth semantics: "*" matches either the directory itself or any
				// nested subdirectory, so "core/freezer/*" matches both
				// "core/freezer/runner.go" and "core/freezer/sub/a.go".
				matcher += "(/.*)?"
			case isLast && !isGoFile && strings.Contains(comp, "*"):
				// Support file-stem/dir prefix globs such as "sync*=debug" to
				// match both "net/sync.go" / "net/sync_logging.go" and "net/sync/*.go".
				matcher += "/" + globComponentToRegex(comp) + "(?:\\.go|/[^/]+\\.go)"
				stemGlobTail = true
			default:
				matcher += "/" + globComponentToRegex(comp)
			}
		}
		if !isGoFile && !stemGlobTail {
			matcher += "/[^/]+\\.go"
		}
		matcher += "$"
		re, err := regexp.Compile(matcher)
		if err != nil {
			return nil, fmt.Errorf("invalid vmodule pattern %q: %w", pat, err)
		}
		rules = append(rules, vmoduleRule{raw: part, pattern: re, level: lvl})
	}
	return rules, nil
}

func globComponentToRegex(comp string) string {
	var b strings.Builder
	for i := 0; i < len(comp); i++ {
		if comp[i] == '*' {
			b.WriteString("[^/]*")
		} else {
			b.WriteString(regexp.QuoteMeta(comp[i : i+1]))
		}
	}
	return b.String()
}

// dynamicFilterHandler reads the active atomic filterState so runtime level
// changes take effect immediately without rebuilding writers or rotating files.
type dynamicFilterHandler struct {
	// Retain the setup baseline when a saved or derived logger is reinstalled.
	baseline *filterState
	next     slog.Handler
	isFile   bool
	attrs    []slog.Attr
}

func (h dynamicFilterHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	state := activeFilter.Load()
	if state == nil {
		// Fail closed to Info if filter state is unset, rather than failing open to Trace.
		return lvl >= LevelInfo && h.next.Enabled(ctx, lvl)
	}
	return lvl >= state.lowestFor(h.isFile) && h.next.Enabled(ctx, lvl)
}

func (h dynamicFilterHandler) Handle(ctx context.Context, r slog.Record) error {
	state := activeFilter.Load()
	threshold := LevelInfo
	if state != nil {
		threshold = state.baseFor(h.isFile)
		if vLvl, ok := state.matchPC(r.PC); ok {
			threshold = vLvl
		} else {
			module := findModuleAttr(h.attrs, r)
			if module != "" {
				if mLvl, ok := matchModuleLevel(state.modules, module); ok {
					threshold = mLvl
				}
			}
		}
	}
	if r.Level < threshold {
		return nil
	}
	return h.next.Handle(ctx, r)
}

func (h dynamicFilterHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	nextAttrs := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	nextAttrs = append(nextAttrs, h.attrs...)
	nextAttrs = append(nextAttrs, attrs...)
	h.next = h.next.WithAttrs(attrs)
	h.attrs = nextAttrs
	return h
}

func (h dynamicFilterHandler) WithGroup(name string) slog.Handler {
	h.next = h.next.WithGroup(name)
	return h
}

// teeHandler fans each record out to two slog handlers.
type teeHandler struct {
	primary, secondary slog.Handler
	// Shared by derived loggers and audit records. slog callers can discard
	// Handle errors, so report the first failed file write at the tee itself.
	reportOnce *sync.Once
}

func (t teeHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	return t.primary.Enabled(ctx, lvl) || t.secondary.Enabled(ctx, lvl)
}

func (t teeHandler) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	if t.primary.Enabled(ctx, r.Level) {
		if err := t.primary.Handle(ctx, r.Clone()); err != nil {
			errs = append(errs, err)
		}
	}
	if t.secondary.Enabled(ctx, r.Level) {
		if err := t.secondary.Handle(ctx, r.Clone()); err != nil {
			if t.reportOnce != nil {
				t.reportOnce.Do(func() { fmt.Fprintf(os.Stderr, "write log file: %v\n", err) })
			}
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (t teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	t.primary = t.primary.WithAttrs(attrs)
	t.secondary = t.secondary.WithAttrs(attrs)
	return t
}

func (t teeHandler) WithGroup(name string) slog.Handler {
	t.primary = t.primary.WithGroup(name)
	t.secondary = t.secondary.WithGroup(name)
	return t
}

// managedFilter returns the original Setup baseline. Internal handlers
// built without Setup share the filter installed by their caller.
func managedFilter(h slog.Handler) (*filterState, bool) {
	switch x := h.(type) {
	case dynamicFilterHandler:
		return x.baseline, true
	case *dynamicFilterHandler:
		return x.baseline, true
	case moduleLevelHandler, *moduleLevelHandler:
		return nil, true
	case teeHandler:
		if baseline, ok := managedFilter(x.primary); ok {
			return baseline, true
		}
		return managedFilter(x.secondary)
	case *teeHandler:
		if x != nil {
			return managedFilter(*x)
		}
	}
	return nil, false
}

func bypassFilterHandler(h slog.Handler) slog.Handler {
	switch x := h.(type) {
	case dynamicFilterHandler:
		return bypassFilterHandler(x.next)
	case *dynamicFilterHandler:
		if x == nil {
			return h
		}
		return bypassFilterHandler(x.next)
	case moduleLevelHandler:
		return bypassFilterHandler(x.next)
	case *moduleLevelHandler:
		if x == nil {
			return h
		}
		return bypassFilterHandler(x.next)
	case teeHandler:
		x.primary = bypassFilterHandler(x.primary)
		x.secondary = bypassFilterHandler(x.secondary)
		return x
	case *teeHandler:
		if x == nil {
			return h
		}
		return bypassFilterHandler(*x)
	default:
		return h
	}
}

// moduleLevelHandler is a static module-override wrapper kept for focused tests.
type moduleLevelHandler struct {
	next    slog.Handler
	global  slog.Level
	modules map[string]slog.Level
	attrs   []slog.Attr
}

func (h moduleLevelHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	return lvl >= lowestLevel(h.global, h.modules) && h.next.Enabled(ctx, lvl)
}

func (h moduleLevelHandler) Handle(ctx context.Context, r slog.Record) error {
	module := findModuleAttr(h.attrs, r)
	level := h.global
	if module != "" {
		if override, ok := matchModuleLevel(h.modules, module); ok {
			level = override
		}
	}
	if r.Level < level {
		return nil
	}
	return h.next.Handle(ctx, r)
}

func (h moduleLevelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	nextAttrs := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	nextAttrs = append(nextAttrs, h.attrs...)
	nextAttrs = append(nextAttrs, attrs...)
	return moduleLevelHandler{
		next:    h.next.WithAttrs(attrs),
		global:  h.global,
		modules: h.modules,
		attrs:   nextAttrs,
	}
}

func (h moduleLevelHandler) WithGroup(name string) slog.Handler {
	return moduleLevelHandler{
		next:    h.next.WithGroup(name),
		global:  h.global,
		modules: h.modules,
		attrs:   h.attrs,
	}
}

func lowestLevel(global slog.Level, modules map[string]slog.Level) slog.Level {
	lowest := global
	for _, level := range modules {
		if level < lowest {
			lowest = level
		}
	}
	return lowest
}

// setLevels updates the active filter state for tests and legacy callers.
func setLevels(global slog.Level, levels map[string]slog.Level) {
	if len(levels) == 0 {
		activeFilter.Store(nil)
		return
	}
	cp := make(map[string]slog.Level, len(levels))
	maps.Copy(cp, levels)
	activeFilter.Store(newFilterState(global, global, false, cp, nil, ""))
}

func matchModuleLevel(levels map[string]slog.Level, module string) (slog.Level, bool) {
	if len(levels) == 0 {
		return 0, false
	}
	canonical := CanonicalModule(module)
	level, ok := levels[canonical]
	bestLen := 0
	if ok {
		bestLen = len(canonical)
	}
	for prefix, candidate := range levels {
		if len(prefix) <= bestLen {
			continue
		}
		if strings.HasPrefix(canonical, prefix+"/") {
			level = candidate
			ok = true
			bestLen = len(prefix)
		}
	}
	return level, ok
}
