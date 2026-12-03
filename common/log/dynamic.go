package log

import (
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	gethlog "github.com/ethereum/go-ethereum/log"
)

// ConfigSnapshot is a JSON-serializable view of the live logging configuration
// returned by /debug/log and runtime helpers.
type ConfigSnapshot struct {
	Verbosity         string            `json:"verbosity"`
	BaselineVerbosity string            `json:"baselineVerbosity,omitempty"`
	FileEnabled       bool              `json:"fileEnabled"`
	FileVerbosity     string            `json:"fileVerbosity,omitempty"`
	Modules           map[string]string `json:"modules,omitempty"`
	Vmodule           string            `json:"vmodule,omitempty"`
	OverrideActive    bool              `json:"overrideActive"`
	OverrideExpires   string            `json:"overrideExpires,omitempty"`
}

// RuntimeOverride specifies an in-place logging adjustment applied via /debug/log
// or RPC without restarting the node. Nil fields preserve current values.
type RuntimeOverride struct {
	Verbosity     *string  `json:"verbosity,omitempty"`
	FileVerbosity *string  `json:"fileVerbosity,omitempty"`
	Modules       []string `json:"modules,omitempty"`
	ReplaceMods   bool     `json:"replaceModules,omitempty"`
	Vmodule       *string  `json:"vmodule,omitempty"`
	TTL           time.Duration
	Reset         bool `json:"reset,omitempty"`
}

var dynamicCtrl struct {
	mu          sync.Mutex
	startup     *filterState // immutable baseline installed by Setup/setBaselineFilter
	persistent  *filterState // baseline updated only by non-TTL overrides; restored when TTL expires
	overrideGen uint64
	overrideExp time.Time
	timer       *time.Timer
}

func setBaselineFilter(state *filterState) {
	dynamicCtrl.mu.Lock()
	defer dynamicCtrl.mu.Unlock()
	if dynamicCtrl.timer != nil {
		dynamicCtrl.timer.Stop()
		dynamicCtrl.timer = nil
	}
	dynamicCtrl.overrideGen++
	dynamicCtrl.overrideExp = time.Time{}
	dynamicCtrl.startup = state
	dynamicCtrl.persistent = state
	activeFilter.Store(state)
}

// CurrentConfig returns a consistent snapshot of the active runtime logging configuration.
func CurrentConfig() ConfigSnapshot {
	dynamicCtrl.mu.Lock()
	defer dynamicCtrl.mu.Unlock()
	return currentConfigLocked()
}

// SetVerbosity updates the active console verbosity level at runtime (0-5).
func SetVerbosity(verbosity int) error {
	if verbosity < 0 || verbosity > 5 {
		return fmt.Errorf("verbosity %d out of range 0-5", verbosity)
	}
	lvlStr := gethlog.LevelString(gethlog.FromLegacyLevel(verbosity))
	_, err := ApplyRuntimeOverride(RuntimeOverride{Verbosity: &lvlStr})
	return err
}

// SetVmodule updates the active Geth-style file/path vmodule ruleset at runtime.
func SetVmodule(ruleset string) error {
	_, err := ApplyRuntimeOverride(RuntimeOverride{Vmodule: &ruleset})
	return err
}

// ApplyRuntimeOverride updates active log levels/modules/vmodule in place.
//
// Baseline separation guarantees:
//   - Temporary overrides (req.TTL > 0) are built on top of the persistent baseline
//     and revert automatically to that baseline when TTL expires.
//   - Persistent overrides (req.TTL == 0) update only the persistent baseline
//     (never folding an active TTL overlay into the baseline).
//   - Reset restores the immutable startup baseline installed by Setup.
func ApplyRuntimeOverride(req RuntimeOverride) (ConfigSnapshot, error) {
	dynamicCtrl.mu.Lock()
	defer dynamicCtrl.mu.Unlock()

	if req.TTL < 0 {
		return ConfigSnapshot{}, fmt.Errorf("ttl must be >= 0")
	}
	if req.Reset {
		if req.Verbosity != nil || req.FileVerbosity != nil || len(req.Modules) > 0 || req.ReplaceMods || req.Vmodule != nil || req.TTL > 0 {
			return ConfigSnapshot{}, fmt.Errorf("reset cannot be combined with other override fields")
		}
		if dynamicCtrl.timer != nil {
			dynamicCtrl.timer.Stop()
			dynamicCtrl.timer = nil
		}
		dynamicCtrl.overrideGen++
		dynamicCtrl.overrideExp = time.Time{}
		dynamicCtrl.persistent = dynamicCtrl.startup
		if dynamicCtrl.startup != nil {
			activeFilter.Store(dynamicCtrl.startup)
		}
		return currentConfigLocked(), nil
	}

	base := dynamicCtrl.persistent
	if base == nil {
		base = activeFilter.Load()
	}
	if base == nil {
		base = newFilterState(LevelInfo, LevelInfo, false, nil, nil, "")
		dynamicCtrl.startup = base
		dynamicCtrl.persistent = base
	} else {
		if dynamicCtrl.startup == nil {
			dynamicCtrl.startup = base
		}
		if dynamicCtrl.persistent == nil {
			dynamicCtrl.persistent = base
		}
	}

	consoleLvl := base.consoleLevel
	fileLvl := base.fileLevel
	hasFile := base.hasFile
	modules := make(map[string]slog.Level, len(base.modules))
	if !req.ReplaceMods {
		maps.Copy(modules, base.modules)
	}
	vmodule := base.vmodule
	vmoduleRaw := base.vmoduleRaw

	if req.Verbosity != nil && *req.Verbosity != "" {
		lvl, err := ParseLevel(*req.Verbosity)
		if err != nil {
			return ConfigSnapshot{}, fmt.Errorf("invalid verbosity %q: %w", *req.Verbosity, err)
		}
		consoleLvl = lvl
	}
	if req.FileVerbosity != nil && *req.FileVerbosity != "" {
		if !hasFile {
			return ConfigSnapshot{}, fmt.Errorf("fileVerbosity cannot be set when file logging is disabled")
		}
		lvl, err := ParseLevel(*req.FileVerbosity)
		if err != nil {
			return ConfigSnapshot{}, fmt.Errorf("invalid file verbosity %q: %w", *req.FileVerbosity, err)
		}
		fileLvl = lvl
	}
	if len(req.Modules) > 0 {
		parsed, err := ParseModuleLevels(req.Modules)
		if err != nil {
			return ConfigSnapshot{}, err
		}
		maps.Copy(modules, parsed)
	}
	if req.Vmodule != nil {
		rules, err := ParseVmodule(*req.Vmodule)
		if err != nil {
			return ConfigSnapshot{}, err
		}
		vmodule = rules
		vmoduleRaw = *req.Vmodule
	}

	next := newFilterState(consoleLvl, fileLvl, hasFile, modules, vmodule, vmoduleRaw)
	if dynamicCtrl.timer != nil {
		dynamicCtrl.timer.Stop()
		dynamicCtrl.timer = nil
	}
	dynamicCtrl.overrideGen++
	gen := dynamicCtrl.overrideGen

	if req.TTL > 0 {
		dynamicCtrl.overrideExp = time.Now().Add(req.TTL)
		dynamicCtrl.timer = time.AfterFunc(req.TTL, func() {
			dynamicCtrl.mu.Lock()
			defer dynamicCtrl.mu.Unlock()
			if dynamicCtrl.overrideGen != gen {
				return
			}
			dynamicCtrl.overrideExp = time.Time{}
			dynamicCtrl.timer = nil
			if dynamicCtrl.persistent != nil {
				activeFilter.Store(dynamicCtrl.persistent)
			}
		})
	} else {
		dynamicCtrl.persistent = next
		dynamicCtrl.overrideExp = time.Time{}
	}

	activeFilter.Store(next)
	return currentConfigLocked(), nil
}

func currentConfigLocked() ConfigSnapshot {
	state := activeFilter.Load()
	if state == nil {
		return ConfigSnapshot{Verbosity: gethlog.LevelString(LevelInfo)}
	}
	snap := ConfigSnapshot{
		Verbosity:      gethlog.LevelString(state.consoleLevel),
		FileEnabled:    state.hasFile,
		Vmodule:        state.vmoduleRaw,
		OverrideActive: !dynamicCtrl.overrideExp.IsZero(),
	}
	if dynamicCtrl.persistent != nil {
		snap.BaselineVerbosity = gethlog.LevelString(dynamicCtrl.persistent.consoleLevel)
	}
	if state.hasFile {
		snap.FileVerbosity = gethlog.LevelString(state.fileLevel)
	}
	if len(state.modules) > 0 {
		snap.Modules = make(map[string]string, len(state.modules))
		for k, v := range state.modules {
			snap.Modules[k] = gethlog.LevelString(v)
		}
	}
	if !dynamicCtrl.overrideExp.IsZero() {
		snap.OverrideExpires = dynamicCtrl.overrideExp.Format(rfc3339TimeFormat)
	}
	return snap
}
