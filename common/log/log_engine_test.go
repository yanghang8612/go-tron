package log

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type stubHash string

func (h stubHash) String() string         { return string(h) }
func (h stubHash) TerminalString() string { return string(h[:6]) + ".." + string(h[len(h)-6:]) }

type panicStringer struct{ boom bool }

func (p *panicStringer) String() string {
	if p.boom {
		panic("boom-stringer")
	}
	return "ok"
}

type reentrantStringer struct {
	mod Module
}

func (r reentrantStringer) String() string {
	r.mod.Info("inner-from-stringer")
	return "outer-val"
}

func TestTerminalHandler_LeftTagAndNoFieldPaddingDrift(t *testing.T) {
	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)
	defer setBaselineFilter(nil)

	SetDefault(NewLogger(NewTerminalHandlerWithLevel(&buf, LevelInfo, false)))

	syncMod := NewModule("net/sync")
	freezerMod := NewModule("core/freezer")

	// Long "from" value in sync must NEVER poison subsequent "from" fields in freezer.
	syncMod.Info("Sync window", "from", "2026-10-20T13:30:00+08:00", "to", "2026-10-20T13:35:00+08:00")
	freezerMod.Info("Direct V2 job started", "from", 10813440, "to", 10878976)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2:\n%s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], "[sync]     Sync window") {
		t.Errorf("line 0 missing aligned [sync] tag: %q", lines[0])
	}
	if strings.Contains(lines[0], "module=") {
		t.Errorf("line 0 should not duplicate module= in KV tail: %q", lines[0])
	}
	if !strings.Contains(lines[1], "[freezer]  Direct V2 job started") {
		t.Errorf("line 1 missing aligned [freezer] tag: %q", lines[1])
	}
	if !strings.Contains(lines[1], "from=10,813,440 to=10,878,976") {
		t.Errorf("line 1 suffered fieldPadding drift or bad comma format: %q", lines[1])
	}
}

func TestDualViewValues_TerminalVsJSON(t *testing.T) {
	fullHash := stubHash("881dc3ec940e3735b52c92e08dbf44a2c79f9c3eedae14169940fe90bd19b3c6")
	etaDur := 523*time.Hour + 57*time.Minute + 3*time.Second
	ageTime := time.Now().Add(-(3*24*time.Hour + 5*time.Hour + 10*time.Second))

	emit := func(h slog.Handler) {
		prev := Root()
		defer SetDefault(prev)
		defer setBaselineFilter(nil)
		SetDefault(NewLogger(h))
		NewModule("state/snapshots").Info("Published cold history",
			"size", Bytes(16_720_170),
			"blk/s", Rate(44.32),
			"progress", Pct(96.07),
			"energy/s", Compact(172_560_000),
			"elapsed", Duration(2_291_456_789*time.Nanosecond),
			"rawDur", 40_406_873_138*time.Nanosecond,
			"eta", ETA(etaDur),
			"age", Age(ageTime),
			"port", RawInt(50051),
			"root", fullHash,
			"floatVal", 100.000,
		)
	}

	var termBuf bytes.Buffer
	emit(NewTerminalHandlerWithLevel(&termBuf, LevelInfo, false))
	termOut := termBuf.String()
	for _, want := range []string{
		"[snap]     Published cold history",
		"size=15.95MiB",
		"blk/s=44.3",
		"progress=96.1%",
		"energy/s=172.56M",
		"elapsed=2.29s",
		"rawDur=40.4s",
		"eta=21d19h",
		"age=3d5h",
		"port=50051",
		"root=881dc3..19b3c6",
		"floatVal=100",
	} {
		if !strings.Contains(termOut, want) {
			t.Errorf("terminal output missing %q:\n%s", want, termOut)
		}
	}

	var jsonBuf bytes.Buffer
	emit(JSONHandlerWithLevel(&jsonBuf, LevelInfo))
	var rec map[string]any
	if err := json.Unmarshal(jsonBuf.Bytes(), &rec); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, jsonBuf.String())
	}
	if rec["lvl"] != "info" {
		t.Errorf("json lvl = %v, want info", rec["lvl"])
	}
	if rec["module"] != "state/snapshots" {
		t.Errorf("json module = %v, want state/snapshots", rec["module"])
	}
	if rec["size"] != float64(16_720_170) {
		t.Errorf("json size = %v (%T), want exact uint64 16720170", rec["size"], rec["size"])
	}
	if rec["blk/s"] != 44.32 {
		t.Errorf("json blk/s = %v, want 44.32", rec["blk/s"])
	}
	if rec["progress"] != 96.07 {
		t.Errorf("json progress = %v, want 96.07", rec["progress"])
	}
	if rec["elapsed"] != "2.29s" {
		t.Errorf("json elapsed = %v, want 2.29s", rec["elapsed"])
	}
	if rec["rawDur"] != "40.4s" {
		t.Errorf("json rawDur = %v, want 40.4s (not nanoseconds)", rec["rawDur"])
	}
	wantETASecs := float64(int64(math.Round(etaDur.Seconds())))
	if rec["eta"] != wantETASecs {
		t.Errorf("json eta = %v (%T), want int64 seconds %v", rec["eta"], rec["eta"], wantETASecs)
	}
	ageSecs, ok := rec["age"].(float64)
	if !ok || ageSecs < 3*86400+5*3600 || ageSecs > 3*86400+5*3600+60 {
		t.Errorf("json age = %v (%T), want numeric seconds ~%d", rec["age"], rec["age"], 3*86400+5*3600+10)
	}
	if rec["port"] != float64(50051) {
		t.Errorf("json port = %v, want 50051", rec["port"])
	}
	if rec["root"] != string(fullHash) {
		t.Errorf("json root = %v, want full 64-char hash", rec["root"])
	}
}

func TestModuleWith_LazyRootAndLegacyAlias(t *testing.T) {
	// Construct contextual child BEFORE installing handler to prove laziness.
	child := NewModule("core/state/snapshots").With("db", "history")
	if child.Name() != "state/snapshots" {
		t.Fatalf("canonical name = %q, want state/snapshots", child.Name())
	}

	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)
	defer setBaselineFilter(nil)

	mods, err := ParseModuleLevels([]string{"core/state/snapshots=debug"})
	if err != nil {
		t.Fatalf("ParseModuleLevels: %v", err)
	}
	setBaselineFilter(newFilterState(LevelInfo, LevelInfo, false, mods, nil, ""))
	SetDefault(NewLogger(dynamicFilterHandler{next: NewTerminalHandlerWithLevel(&buf, LevelTrace, false)}))

	child.Debug("Cache warm", "entries", 42)
	out := buf.String()
	if !strings.Contains(out, "[snap]") || !strings.Contains(out, "db=history") || !strings.Contains(out, "entries=42") {
		t.Fatalf("unexpected child output: %s", out)
	}
}

func TestVmoduleMatchesRealCallsitePC(t *testing.T) {
	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)
	defer setBaselineFilter(nil)

	rules, err := ParseVmodule("log_engine_test.go=debug")
	if err != nil {
		t.Fatalf("ParseVmodule: %v", err)
	}
	setBaselineFilter(newFilterState(LevelWarn, LevelWarn, false, nil, rules, "log_engine_test.go=debug"))
	SetDefault(NewLogger(dynamicFilterHandler{next: LogfmtHandlerWithLevel(&buf, LevelTrace)}))

	NewModule("net/sync").Debug("vmodule-matched-debug", "ok", true)
	if !strings.Contains(buf.String(), "vmodule-matched-debug") {
		t.Fatalf("vmodule failed to match caller PC in Module.Debug:\n%s", buf.String())
	}
}

func TestSlogDefaultBridge(t *testing.T) {
	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)
	defer setBaselineFilter(nil)

	SetDefault(NewLogger(LogfmtHandlerWithLevel(&buf, LevelInfo)))
	slog.Warn("bridged-slog-warning", "k", "v")
	if !strings.Contains(buf.String(), "bridged-slog-warning") {
		t.Fatalf("slog.Warn did not route through gtron logger:\n%s", buf.String())
	}
}

func TestDynamicRuntimeOverrideAndTTLRevert(t *testing.T) {
	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)
	defer setBaselineFilter(nil)

	setBaselineFilter(newFilterState(LevelInfo, LevelInfo, false, nil, nil, ""))
	SetDefault(NewLogger(dynamicFilterHandler{next: LogfmtHandlerWithLevel(&buf, LevelTrace)}))

	mod := NewModule("net/sync")
	mod.Debug("before-override")
	if strings.Contains(buf.String(), "before-override") {
		t.Fatal("debug emitted before override")
	}

	snap, err := ApplyRuntimeOverride(RuntimeOverride{
		Modules: []string{"net/sync=debug"},
		TTL:     80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("ApplyRuntimeOverride: %v", err)
	}
	if !snap.OverrideActive || snap.Modules["net/sync"] != "debug" {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	mod.Debug("during-override")
	if !strings.Contains(buf.String(), "during-override") {
		t.Fatal("debug missing during override")
	}

	time.Sleep(150 * time.Millisecond)
	buf.Reset()
	mod.Debug("after-ttl-revert")
	if strings.Contains(buf.String(), "after-ttl-revert") {
		t.Fatal("debug still active after TTL expired")
	}
	if CurrentConfig().OverrideActive {
		t.Fatal("OverrideActive should be false after TTL expiry")
	}
}

func TestSetupWithOptions_DirCreatesLogFile(t *testing.T) {
	prev := Root()
	defer SetDefault(prev)
	dir := filepath.Join(t.TempDir(), "logs")
	if err := SetupWithOptions(SetupOptions{
		Verbosity:      3,
		Format:         "terminal",
		Dir:            dir,
		FileFormat:     "json",
		FileVerbosity:  4,
		FileMaxSizeMB:  1,
		FileMaxBackups: 1,
		FileMaxAgeDays: 1,
	}); err != nil {
		t.Fatalf("SetupWithOptions with Dir: %v", err)
	}
	t.Cleanup(func() { _ = Close() })

	NewModule("net/sync").Debug("dir-debug-record", "head", 100)
	if CurrentConfig().FileVerbosity != "debug" {
		t.Fatalf("FileVerbosity = %q, want debug", CurrentConfig().FileVerbosity)
	}
	logPath := filepath.Join(dir, "gtron.log")
	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat %s: %v", logPath, err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("log file perms = %o, want 600", got)
	}
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read %s: %v", logPath, err)
	}
	if !strings.Contains(string(raw), `"msg":"dir-debug-record"`) || !strings.Contains(string(raw), `"head":100`) {
		t.Fatalf("expected JSON debug record in %s, got:\n%s", logPath, string(raw))
	}
}

func TestRedactArgs_SingleDashAndTerminator(t *testing.T) {
	got := RedactArgs([]string{
		"gtron",
		"-witness.key=deadbeef",
		"-witness.key", "cafebabe",
		"--snapshot.signing-key=secret3",
		"--",
		"-witness.key=after-terminator",
	}, "witness.key", "snapshot.signing-key")
	want := []string{
		"gtron",
		"-witness.key=<redacted>",
		"-witness.key", "<redacted>",
		"--snapshot.signing-key=<redacted>",
		"--",
		"-witness.key=after-terminator",
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("RedactArgs = %#v, want %#v", got, want)
	}
}

func TestModuleHotPathGuard_UnrelatedModuleOverrideDoesNotLeak(t *testing.T) {
	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)

	mods, err := ParseModuleLevels([]string{"p2p/dns=trace"})
	if err != nil {
		t.Fatalf("ParseModuleLevels: %v", err)
	}
	setBaselineFilter(newFilterState(LevelInfo, LevelInfo, false, mods, nil, ""))
	SetDefault(NewLogger(dynamicFilterHandler{next: LogfmtHandlerWithLevel(&buf, LevelTrace)}))

	if !NewModule("p2p/dns").TraceEnabled() {
		t.Fatal("p2p/dns trace should be enabled")
	}
	if NewModule("core/chain").TraceEnabled() {
		t.Fatal("core/chain.TraceEnabled leaked true from unrelated p2p/dns=trace override")
	}
	if NewModule("core/chain").DebugEnabled() {
		t.Fatal("core/chain.DebugEnabled leaked true from unrelated p2p/dns=trace override")
	}

	// Installing a custom non-managed handler clears activeFilter so stale rules cannot suppress logs.
	SetDefault(NewLogger(LogfmtHandlerWithLevel(&buf, LevelDebug)))
	if activeFilter.Load() != nil {
		t.Fatal("SetDefault with custom handler should clear activeFilter")
	}
	NewModule("core/chain").Debug("custom-handler-debug")
	if !strings.Contains(buf.String(), "custom-handler-debug") {
		t.Fatalf("custom handler debug missing:\n%s", buf.String())
	}
}

func TestLegacyModulePrefixAliases(t *testing.T) {
	mods, err := ParseModuleLevels([]string{"core/state=debug", "consensus=warn"})
	if err != nil {
		t.Fatalf("ParseModuleLevels: %v", err)
	}
	for _, mod := range []string{"state/snapshots", "state/pruning", "state/code", "core/state/snapshots"} {
		lvl, ok := matchModuleLevel(mods, mod)
		if !ok || lvl != LevelDebug {
			t.Errorf("matchModuleLevel(%q) = (%v, %v), want (debug, true)", mod, lvl, ok)
		}
	}
	if lvl, ok := matchModuleLevel(mods, "core/dpos"); !ok || lvl != LevelWarn {
		t.Errorf("matchModuleLevel(core/dpos) = (%v, %v), want (warn, true)", lvl, ok)
	}
}

func TestVmoduleGlobTable(t *testing.T) {
	cases := []struct {
		ruleset string
		file    string
		wantOK  bool
		wantLvl slog.Level
	}{
		{"core/freezer/*=warn", "/repo/core/freezer/runner.go", true, LevelWarn},
		{"core/freezer/*=warn", "/repo/core/freezer/sub/deep.go", true, LevelWarn},
		{"core/freezer/*=warn", "/repo/core/freezer_other/runner.go", false, 0},
		{"p2p/*=debug", "/repo/p2p/server.go", true, LevelDebug},
		{"p2p/*=debug", "/repo/p2p/discover/table.go", true, LevelDebug},
		{"p2p=debug", "/repo/p2p/server.go", true, LevelDebug},
		{"p2p=debug", "/repo/p2p/discover/table.go", false, 0},
		{"sync*=debug", "/repo/net/sync.go", true, LevelDebug},
		{"sync*=debug", "/repo/net/sync_logging.go", true, LevelDebug},
		{"sync*=debug", "/repo/net/sync/types.go", true, LevelDebug},
		{"sync*=debug", "/repo/net/async.go", false, 0},
		{"sync.go=debug", "/repo/net/sync.go", true, LevelDebug},
		// Last match wins & suppress-capable (matches Geth handler_glog.go).
		{"p2p/*=debug,p2p/server.go=error", "/repo/p2p/server.go", true, LevelError},
		{"p2p/*=debug,p2p/server.go=error", "/repo/p2p/peer.go", true, LevelDebug},
	}
	for _, tc := range cases {
		rules, err := ParseVmodule(tc.ruleset)
		if err != nil {
			t.Fatalf("ParseVmodule(%q): %v", tc.ruleset, err)
		}
		var matched bool
		var got slog.Level
		for _, r := range rules {
			if r.pattern.MatchString("+" + tc.file) {
				matched = true
				got = r.level
			}
		}
		if matched != tc.wantOK || (matched && got != tc.wantLvl) {
			t.Errorf("ruleset=%q file=%q => (%v, %v), want (%v, %v)", tc.ruleset, tc.file, matched, got, tc.wantOK, tc.wantLvl)
		}
	}
}

func TestDynamicOverride_TTLNeverPoisonsBaselineAndResetRestoresStartup(t *testing.T) {
	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)

	setBaselineFilter(newFilterState(LevelInfo, LevelInfo, false, nil, nil, ""))
	SetDefault(NewLogger(dynamicFilterHandler{next: LogfmtHandlerWithLevel(&buf, LevelTrace)}))

	dbg := "debug"
	if _, err := ApplyRuntimeOverride(RuntimeOverride{Verbosity: &dbg, TTL: 60 * time.Millisecond}); err != nil {
		t.Fatalf("TTL override: %v", err)
	}
	// A non-TTL persistent override arriving while TTL is active MUST NOT fold
	// the temporary debug verbosity into the persistent baseline.
	snap, err := ApplyRuntimeOverride(RuntimeOverride{Modules: []string{"p2p=warn"}})
	if err != nil {
		t.Fatalf("persistent override: %v", err)
	}
	if snap.Verbosity != "info" || snap.OverrideActive || snap.Modules["p2p"] != "warn" {
		t.Fatalf("TTL leaked into persistent baseline: %+v", snap)
	}
	// Reset must restore original startup baseline (clearing p2p=warn too).
	resetSnap, err := ApplyRuntimeOverride(RuntimeOverride{Reset: true})
	if err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if resetSnap.Verbosity != "info" || len(resetSnap.Modules) != 0 {
		t.Fatalf("Reset did not restore startup baseline: %+v", resetSnap)
	}
	// Reset combined with other fields must fail.
	if _, err := ApplyRuntimeOverride(RuntimeOverride{Reset: true, Verbosity: &dbg}); err == nil {
		t.Fatal("expected error combining Reset with Verbosity")
	}
	// FileVerbosity without file sink must fail.
	if _, err := ApplyRuntimeOverride(RuntimeOverride{FileVerbosity: &dbg}); err == nil {
		t.Fatal("expected error setting FileVerbosity when file sink disabled")
	}
}

func TestDynamicOverride_ConcurrentRaceWithTTL(t *testing.T) {
	var buf bytes.Buffer
	prev := Root()
	defer SetDefault(prev)

	setBaselineFilter(newFilterState(LevelInfo, LevelInfo, false, nil, nil, ""))
	SetDefault(NewLogger(dynamicFilterHandler{next: NewTerminalHandlerWithLevel(&buf, LevelTrace, false)}))

	var wg sync.WaitGroup
	mod := NewModule("net/sync")
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				mod.Info("concurrent-log", "i", i)
				mod.Debug("concurrent-debug", "i", i)
				_ = CurrentConfig()
			}
		}()
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		dbg := "debug"
		for range 25 {
			_, _ = ApplyRuntimeOverride(RuntimeOverride{Verbosity: &dbg, TTL: 5 * time.Millisecond})
			time.Sleep(2 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for range 25 {
			_, _ = ApplyRuntimeOverride(RuntimeOverride{Modules: []string{"net/sync=debug"}, TTL: 5 * time.Millisecond})
			_, _ = ApplyRuntimeOverride(RuntimeOverride{Reset: true})
		}
	}()
	wg.Wait()
}

func TestTerminalAndJSON_EdgeCasesAndSecurity(t *testing.T) {
	// 1. Log-line forgery via newline in message must be quoted.
	var termBuf bytes.Buffer
	h := NewTerminalHandlerWithLevel(&termBuf, LevelInfo, false)
	prev := Root()
	defer SetDefault(prev)
	SetDefault(NewLogger(h))

	NewModule("net/handler").Info("hello\nWARN [12-03|00:00:00.000] [p2p] forged", "k", "v")
	if lines := strings.Split(strings.TrimSpace(termBuf.String()), "\n"); len(lines) != 1 {
		t.Fatalf("newline in message forged extra line (%d lines):\n%s", len(lines), termBuf.String())
	}

	// 2. Rounding carry & extreme Rate / NaN / Inf formatting.
	if got := FormatDuration(999_600 * time.Nanosecond); got != "1ms" {
		t.Errorf("FormatDuration(999.6us) = %q, want 1ms", got)
	}
	if got := FormatDuration(999_600 * time.Microsecond); got != "1s" {
		t.Errorf("FormatDuration(999.6ms) = %q, want 1s", got)
	}
	if got := FormatDuration(59_960 * time.Millisecond); got != "1m" {
		t.Errorf("FormatDuration(59.96s) = %q, want 1m", got)
	}
	if got := FormatRate(1e300); strings.HasPrefix(got, "-") || strings.Contains(got, "9,223,372") {
		t.Errorf("FormatRate(1e300) overflowed: %q", got)
	}
	if got := FormatRate(math.NaN()); got != "NaN" {
		t.Errorf("FormatRate(NaN) = %q, want NaN", got)
	}
	if got := FormatPct(math.Inf(1)); got != "+Inf" {
		t.Errorf("FormatPct(+Inf) = %q, want +Inf", got)
	}

	// 3. Panicking Stringer renders !PANIC(...) without crashing; typed-nil renders <nil>;
	// re-entrant Stringer does not deadlock TerminalHandler.
	termBuf.Reset()
	var typedNil *panicStringer
	NewModule("core/chain").Info("safety-check",
		"nilPtr", typedNil,
		"boom", &panicStringer{boom: true},
		"reentrant", reentrantStringer{mod: NewModule("core/chain")},
		"module", "user-module-val",
	)
	out := termBuf.String()
	for _, want := range []string{"nilPtr=<nil>", `boom="!PANIC(boom-stringer)"`, "reentrant=outer-val", "inner-from-stringer", "module=user-module-val"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in terminal safety output:\n%s", want, out)
		}
	}

	// Empty NO_COLOR must not disable color per no-color.org; non-empty NO_COLOR and TERM=dumb do.
	t.Setenv("NO_COLOR", "")
	t.Setenv("TERM", "xterm-256color")
	if shouldUseColor(os.Stderr, "never") {
		t.Error("color=never should disable color")
	}
	if !shouldUseColor(os.Stderr, "always") {
		t.Error("color=always should enable color")
	}
	t.Setenv("NO_COLOR", "1")
	if useColor(os.Stderr) {
		t.Error("non-empty NO_COLOR should disable color")
	}
	t.Setenv("NO_COLOR", "")
	t.Setenv("TERM", "dumb")
	if useColor(os.Stderr) {
		t.Error("TERM=dumb should disable color")
	}

	// 4. WithGroup & slog.Group in TerminalHandler.
	termBuf.Reset()
	gh := NewTerminalHandlerWithLevel(&termBuf, LevelInfo, false).WithGroup("req")
	SetDefault(NewLogger(gh))
	NewModule("api/rpc").Info("grouped", slog.Group("sub", slog.Int("code", 200)))
	if !strings.Contains(termBuf.String(), "req.sub.code=200") {
		t.Errorf("WithGroup/KindGroup missing expected prefix:\n%s", termBuf.String())
	}

	// 5. JSON reserved-key collision & raw NaN/Inf safety.
	var jsonBuf bytes.Buffer
	SetDefault(NewLogger(JSONHandlerWithLevel(&jsonBuf, LevelInfo)))
	NewModule("api/rpc").Info("json-safety",
		"time", time.Unix(0, 0).UTC(),
		"level", LevelWarn,
		"t", "user-t",
		"lvl", "user-lvl",
		"module", "extra-module",
		"rawNaN", math.NaN(),
		"rateNaN", Rate(math.NaN()),
		"boom", &panicStringer{boom: true},
	)
	var rec map[string]any
	if err := json.Unmarshal(jsonBuf.Bytes(), &rec); err != nil {
		t.Fatalf("invalid JSON output: %v\n%s", err, jsonBuf.String())
	}
	if rec["lvl"] != "info" || rec["lvl_"] != "user-lvl" || rec["t_"] != "user-t" || rec["module"] != "api/rpc" || rec["module_"] != "extra-module" {
		t.Errorf("JSON reserved key disambiguation failed: %+v\nraw: %s", rec, jsonBuf.String())
	}
	if rec["rawNaN"] != "NaN" || rec["rateNaN"] != "NaN" || rec["boom"] != "!PANIC(boom-stringer)" {
		t.Errorf("JSON NaN/panic safety failed: %+v", rec)
	}

	// 6. EmitAudit bypasses crit filter.
	var auditBuf bytes.Buffer
	mods, _ := ParseModuleLevels([]string{"api/debug=crit"})
	setBaselineFilter(newFilterState(LevelCrit, LevelCrit, false, mods, nil, ""))
	SetDefault(NewLogger(dynamicFilterHandler{next: LogfmtHandlerWithLevel(&auditBuf, LevelTrace)}))
	EmitAudit("api/debug", "Runtime log config updated", "verbosity", "crit")
	if !strings.Contains(auditBuf.String(), "Runtime log config updated") {
		t.Fatalf("EmitAudit was suppressed by crit filter:\n%s", auditBuf.String())
	}
}

func TestThrottlePrimitivesAndMemStats(t *testing.T) {
	p := Every(10 * time.Second)
	t0 := time.Now()
	if !p.Due(t0) {
		t.Fatal("first Due should fire")
	}
	if p.Due(t0.Add(5 * time.Second)) {
		t.Fatal("second Due within interval should not fire")
	}
	if !p.Due(t0.Add(10 * time.Second)) {
		t.Fatal("Due after interval should fire")
	}

	lim := NewIntervalLimiter(time.Minute)
	if ok, sup := lim.Allow(t0); !ok || sup != 0 {
		t.Fatalf("first Allow = (%v, %d), want (true, 0)", ok, sup)
	}
	for range 3 {
		if ok, _ := lim.Allow(t0.Add(time.Second)); ok {
			t.Fatal("suppressed call unexpectedly allowed")
		}
	}
	if ok, sup := lim.Allow(t0.Add(time.Minute)); !ok || sup != 3 {
		t.Fatalf("next Allow = (%v, %d), want (true, 3)", ok, sup)
	}

	tr := NewDegradationTracker(10 * time.Minute)
	if d := tr.ObserveDegraded(t0); d.Event != DegradationEntered {
		t.Fatalf("first degraded = %+v", d)
	}
	if d := tr.ObserveDegraded(t0.Add(time.Minute)); d.Event != DegradationNone {
		t.Fatalf("suppressed degraded = %+v", d)
	}
	if d := tr.ObserveDegraded(t0.Add(10 * time.Minute)); d.Event != DegradationSummary || d.Suppressed != 1 {
		t.Fatalf("summary degraded = %+v", d)
	}
	if d := tr.ObserveHealthy(t0.Add(11 * time.Minute)); d.Event != DegradationRecovered || d.Count != 3 {
		t.Fatalf("recovered = %+v", d)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			alloc, sys := MemStatsSnapshot()
			if alloc == 0 || sys == 0 {
				t.Errorf("unexpected zero memstats: alloc=%d sys=%d", alloc, sys)
			}
		}()
	}
	wg.Wait()
}

func TestFileSinkDefaultsAndClose(t *testing.T) {
	if defaultFileMaxSizeMB != 200 || defaultFileBackups != 10 {
		t.Fatalf("file rotation defaults: %d MiB x %d", defaultFileMaxSizeMB, defaultFileBackups)
	}
	defer SetDefault(Root())
	path := filepath.Join(t.TempDir(), "gtron.log")
	if err := Setup(3, "logfmt", path); err != nil {
		t.Fatal(err)
	}
	saved := New("source", "saved")
	Info("before close")
	if err := Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	Info("after close")
	saved.Info("saved logger after close")
	EmitAudit("test", "after close")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("closed log recreated or inaccessible: %v", err)
	}
}

func TestConcurrentSetupAndClose(t *testing.T) {
	defer SetDefault(Root())
	defer Close()
	opts := SetupOptions{
		Verbosity: 1, FileVerbosity: 4, FileMaxSizeMB: 1,
		File: filepath.Join(t.TempDir(), "concurrent.log"),
	}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range 30 {
				if err := SetupWithOptions(opts); err != nil {
					t.Error(err)
					return
				}
				Debug("concurrent file log")
			}
		})
	}
	wg.Go(func() {
		for range 60 {
			if err := Close(); err != nil {
				t.Error(err)
			}
			SetDefault(NewLogger(DiscardHandler()))
		}
	})
	wg.Go(func() {
		for range 200 {
			Debug("concurrent write")
			fileSinkState.Lock()
			baseline, managed := managedFilter(rootHandler())
			state := activeFilter.Load()
			fileSinkState.Unlock()
			if managed != (state != nil) || baseline != state {
				t.Error("filter and logger out of sync")
				return
			}
		}
	})
	wg.Wait()
}

type failedLogFile struct{ err error }

func (f failedLogFile) Write([]byte) (int, error) { return 0, f.err }
func (f failedLogFile) Close() error              { return f.err }

func TestFileSinkDiagnostics(t *testing.T) {
	defer SetDefault(Root())
	stderr, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = stderr
	defer func() { os.Stderr = old; stderr.Close() }()

	failure := errors.New("file unavailable")
	state := newFilterState(LevelInfo, LevelInfo, true, nil, nil, "")
	sink := &fileSink{writer: failedLogFile{failure}}
	h := teeHandler{primary: dynamicFilterHandler{next: DiscardHandler(), baseline: state}, secondary: JSONHandlerWithLevel(sink, LevelInfo), reportOnce: new(sync.Once)}
	installLogger(NewLogger(h), sink)
	Info("first")
	New("extra", 1).Warn("second")
	EmitAudit("test", "third")
	SetDefault(NewLogger(DiscardHandler()))
	raw, err := os.ReadFile(stderr.Name())
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range []string{"write log file: file unavailable", "close previous log file: file unavailable"} {
		if strings.Count(string(raw), msg) != 1 {
			t.Fatalf("expected one %q in %q", msg, raw)
		}
	}
	installLogger(NewLogger(h), &fileSink{writer: failedLogFile{failure}})
	if err := Close(); !errors.Is(err, failure) {
		t.Fatalf("Close = %v, want %v", err, failure)
	}
}

func TestSetDefaultRestoresSavedFilter(t *testing.T) {
	defer SetDefault(Root())
	path := filepath.Join(t.TempDir(), "saved.log")
	if err := Setup(4, "logfmt", path); err != nil {
		t.Fatal(err)
	}
	saved := New("source", "saved")
	if err := Setup(1, "logfmt", ""); err != nil {
		t.Fatal(err)
	}
	SetDefault(saved)
	if cfg := CurrentConfig(); cfg.Verbosity != "debug" || cfg.FileEnabled {
		t.Fatalf("saved logger restored with wrong configuration: %+v", cfg)
	}
}
