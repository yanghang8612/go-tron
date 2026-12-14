package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statepruning "github.com/tronprotocol/go-tron/core/state/pruning"
	tnet "github.com/tronprotocol/go-tron/net"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
)

// applyHistoryConfig wires the operator-level flat temporal-state retention
// settings into a chain config. Precedence (highest first):
//
//  1. --prune.mode CLI flag
//  2. [history] section in the TOML file (when --config is set)
//  3. params.ChainConfig defaults
//
// Slice 5 deliberately keeps this surface tiny: two scalars (mode,
// prune_window) and no nesting. A future "wider node config TOML" slice
// can hoist this into a richer loader; until then a focused
// section-parser keeps the dep tree clean.
//
// applyHistoryConfig also enables HistoryEnabled by default so a plain `gtron`
// invocation matches Erigon 3.5's default `--prune.mode=full` semantics
// (262,144-block rolling retention for BOTH state history and blocks, keeping
// /walletsolidity/* and WalletSolidity state queries working out of the box and
// eliminating silent history gaps on restart). Operators who explicitly want
// validation-only zero-history capture can pass `--history.enabled=false` (or
// `[history] enabled = false` in TOML) without setting `--prune.mode`.
//
// Precedence for the enable toggle: --history.enabled CLI flag (when set)
// overrides [history] enabled TOML. A later explicit prune-mode implication
// forces capture back on, because an explicit retention mode without capture is
// operationally inconsistent.
//
// Block-expiring modes (full and minimal) reject custom prune_window overrides
// smaller than params.HistoryMinimalDefaultPruneWindow (65,536 blocks) so an
// operator typo cannot expire blocks inside TRON's mandatory 65,536-block TAPOS
// and transaction-deduplication window.
func applyHistoryConfig(ctx *cli.Context, cfg *params.ChainConfig) error {
	if cfg == nil {
		return nil
	}

	// Step 1: load [history] from the TOML config file when present.
	tomlCfg, tomlPresent, err := loadHistoryTOMLConfig(ctx.String("config"))
	if err != nil {
		return err
	}
	if tomlPresent {
		if tomlCfg.mode != "" {
			cfg.HistoryMode = tomlCfg.mode
		}
		if tomlCfg.historyWindow > 0 {
			cfg.HistoryPruneWindow = tomlCfg.historyWindow
		}
		if tomlCfg.blockWindow > 0 {
			cfg.BlockPruneWindow = tomlCfg.blockWindow
		}
		if tomlCfg.enabled != nil {
			cfg.HistoryEnabled = *tomlCfg.enabled
		}
	}

	// Step 2: CLI flags override the TOML. cli/v2 treats flags with a
	// default value as "set" even when the user didn't pass them; we
	// detect explicit setting via IsSet so a TOML value is not trampled.
	if mode, ok, err := historyModeFromFlags(ctx); err != nil {
		return err
	} else if ok {
		cfg.HistoryMode = mode
	}
	if ctx != nil && ctx.IsSet("prune.distance.history") {
		cfg.HistoryPruneWindow = ctx.Uint64("prune.distance.history")
	}
	blockDistanceExplicit := tomlPresent && tomlCfg.blockWindowSet
	if ctx != nil && ctx.IsSet("prune.distance.blocks") {
		cfg.BlockPruneWindow = ctx.Uint64("prune.distance.blocks")
		blockDistanceExplicit = cfg.BlockPruneWindow > 0
	}
	if ctx != nil && ctx.IsSet("history.enabled") {
		cfg.HistoryEnabled = ctx.Bool("history.enabled")
	}

	// Step 3: resolve HistoryEnabled. Explicit retention modes and cold modes
	// always require capture. Unset mode + unset enabled toggle defaults to
	// Erigon 3.5 full mode (HistoryEnabled=true) so default launch matches
	// explicit --prune.mode=full.
	modeExplicit := (tomlPresent && tomlCfg.mode != "") || modeFlagExplicit(ctx)
	enabledExplicit := (tomlPresent && tomlCfg.enabled != nil) || (ctx != nil && ctx.IsSet("history.enabled"))
	switch {
	case modeExplicit:
		cfg.HistoryEnabled = true
	case cfg.EffectiveHistoryMode() == params.HistoryModeArchive || cfg.EffectiveHistoryMode() == params.HistoryModeSnap:
		cfg.HistoryEnabled = true
	case !enabledExplicit:
		cfg.HistoryEnabled = true
	}

	// Step 4: validate operator retention floors so typos cannot expire blocks
	// inside TRON's 65,536-block TAPOS/tx-dedup window or silently enable block
	// expiry on complete-block modes (blocks, snap, archive).
	mode := cfg.EffectiveHistoryMode()
	if blockDistanceExplicit || cfg.BlockPruneWindow > 0 {
		if !cfg.PrunesBlockHistory() {
			return fmt.Errorf("invalid --prune.distance.blocks (%d) for %s mode: %s mode retains complete block history from genesis (use full or minimal mode for block expiry)",
				cfg.BlockPruneWindow, mode, mode)
		}
		if cfg.BlockPruneWindow > 0 && cfg.BlockPruneWindow < params.HistoryMinimalDefaultPruneWindow {
			return fmt.Errorf("invalid --prune.distance.blocks %d for %s mode: minimum safe block-expiry window is %d blocks (TRON TAPOS/tx-dedup window)",
				cfg.BlockPruneWindow, mode, params.HistoryMinimalDefaultPruneWindow)
		}
	}
	if cfg.HistoryPruneWindow > 0 {
		minStateWindow := historyMinBlocksStatePruneWindow
		if domainStateReorgWindow > minStateWindow {
			minStateWindow = domainStateReorgWindow
		}
		switch {
		case cfg.PrunesBlockHistory() && cfg.BlockPruneWindow == 0 && cfg.HistoryPruneWindow < params.HistoryMinimalDefaultPruneWindow:
			return fmt.Errorf("invalid history prune_window %d for %s mode: minimum safe block-expiry window is %d blocks (TRON TAPOS/tx-dedup window)",
				cfg.HistoryPruneWindow, mode, params.HistoryMinimalDefaultPruneWindow)
		case cfg.PrunesBlockHistory() && cfg.BlockPruneWindow > 0 && cfg.HistoryPruneWindow < minStateWindow:
			return fmt.Errorf("invalid --prune.distance.history %d for %s mode: minimum safe state retention window is %d blocks",
				cfg.HistoryPruneWindow, mode, minStateWindow)
		case (mode == params.HistoryModeBlocks || mode == params.HistoryModeSnap || mode == params.HistoryModeArchive) && cfg.HistoryPruneWindow < minStateWindow:
			return fmt.Errorf("invalid --prune.distance.history %d for %s mode: minimum safe state retention window is %d blocks",
				cfg.HistoryPruneWindow, mode, minStateWindow)
		}
	}
	return nil
}

const historyMinBlocksStatePruneWindow uint64 = 256

func modeFlagExplicit(ctx *cli.Context) bool {
	return ctx != nil && ctx.IsSet("prune.mode")
}

func historyModeFromFlags(ctx *cli.Context) (string, bool, error) {
	if ctx == nil {
		return "", false, nil
	}
	if !ctx.IsSet("prune.mode") {
		return "", false, nil
	}
	mode, err := normaliseHistoryMode(ctx.String("prune.mode"))
	return mode, true, err
}

func shouldEnableDomainStatePruner(cfg *params.ChainConfig) bool {
	if cfg == nil {
		return false
	}
	switch cfg.EffectiveHistoryMode() {
	case params.HistoryModeFull, params.HistoryModeSnap, params.HistoryModeArchive, params.HistoryModeBlocks, params.HistoryModeMinimal:
	default:
		return false
	}
	return cfg.HistoryEnabled
}

func shouldEnableChainLookupPruner(cfg *params.ChainConfig) bool {
	if cfg == nil {
		return false
	}
	switch cfg.EffectiveHistoryMode() {
	case params.HistoryModeFull, params.HistoryModeSnap, params.HistoryModeBlocks, params.HistoryModeMinimal:
		return true
	default:
		return false
	}
}

// shouldBuildEventLogSnapshots reports whether the node should continuously
// build cold event-log + event-log-index segments for fast indexed eth_getLogs
// queries. Both snap and archive modes build cold event logs; archive keeps
// self-contained receipts and never prunes hot section blooms or balance traces.
func shouldBuildEventLogSnapshots(cfg *params.ChainConfig) bool {
	if cfg == nil || !cfg.HistoryEnabled {
		return false
	}
	switch cfg.EffectiveHistoryMode() {
	case params.HistoryModeSnap, params.HistoryModeArchive:
		return true
	default:
		return false
	}
}

// blockExpiryWindow returns the rolling block-history retention window for
// Erigon 3.5-aligned modes that expire historical blocks, receipts, and tx
// indexes without building cold chain snapshots (full = 262,144; minimal =
// 65,536). Modes that preserve complete block history (blocks, snap, archive)
// return 0.
func blockExpiryWindow(cfg *params.ChainConfig) uint64 {
	if cfg == nil {
		return 0
	}
	return cfg.EffectiveBlockPruneWindow()
}

// disableStateHistoryIndexExpiryGuard reports whether rolling block expiry
// should bypass the StageStateHistoryIndex watermark guard because state
// history capture is explicitly disabled (--history.enabled=false).
func disableStateHistoryIndexExpiryGuard(cfg *params.ChainConfig) bool {
	return cfg != nil && !cfg.HistoryEnabled
}

// shouldEnableChainFreezerTailPruner returns false now that Erigon 3.5-aligned
// full and minimal modes expire historical blocks directly via the chain
// freezer's BlockExpiryWindow without requiring cold chain-freezer snapshots.
func shouldEnableChainFreezerTailPruner(cfg *params.ChainConfig) bool {
	return false
}

// validateAncientV2PruneMode validates local Ancient V2 compatibility with the
// configured prune mode. Both full and minimal modes natively expire V2
// segments (and skip V2 compression for already-expired catch-up ranges).
func validateAncientV2PruneMode(cfg *params.ChainConfig, coverage uint64) error {
	return nil
}

// shouldEnableChainFreezerSnapshotBuilder returns false because no runtime
// mode needs duplicate cold chain-freezer snapshots: blocks/snap/archive retain
// complete local ancient history, while full and minimal permanently expire
// blocks outside their rolling window via BlockExpiryWindow.
func shouldEnableChainFreezerSnapshotBuilder(cfg *params.ChainConfig, ancientAvailable, freezerEnabled bool) bool {
	return false
}

// shouldDeferColdSnapshotHistoryWhileSyncing lets cold-backed modes accumulate
// a bounded hot-history backlog while deep sync owns the foreground. The cold
// builder's MaxDeferredHistoryBlocks high-water mark forces accelerated passes
// before that backlog can grow without bound; full, blocks, and minimal do not
// run this state-history snapshot builder.
func shouldDeferColdSnapshotHistoryWhileSyncing(cfg *params.ChainConfig) bool {
	if cfg == nil {
		return false
	}
	switch cfg.EffectiveHistoryMode() {
	case params.HistoryModeSnap, params.HistoryModeArchive:
		return cfg.HistoryEnabled
	default:
		return false
	}
}

func maxDeferredColdHistoryBlocks(historyWindow uint64) uint64 {
	const multiplier = uint64(4)
	if historyWindow > ^uint64(0)/multiplier {
		return ^uint64(0)
	}
	return historyWindow * multiplier
}

func maxBusyDeferredColdHistoryBlocks(maxDeferred uint64) uint64 {
	const multiplier = uint64(2)
	if maxDeferred > ^uint64(0)/multiplier {
		return ^uint64(0)
	}
	return maxDeferred * multiplier
}

// syncImporterMaintenanceAdmission requires an active downloader to remain
// supply-idle across observations before admitting cold history. Comparing the
// monotonic session progress prevents a transient empty buffer between import
// batches from looking like sustained spare capacity. The builder's hard
// backlog cap remains the independent liveness fallback.
type syncImporterMaintenanceAdmission struct {
	mu          sync.Mutex
	quietPeriod time.Duration
	idleSince   time.Time
	observed    bool
	targetHead  uint64
	appliedTip  uint64
	blocks      int
}

func newSyncImporterMaintenanceAdmission(quietPeriod time.Duration) *syncImporterMaintenanceAdmission {
	if quietPeriod < 0 {
		quietPeriod = 0
	}
	return &syncImporterMaintenanceAdmission{quietPeriod: quietPeriod}
}

func (a *syncImporterMaintenanceAdmission) Ready(status tnet.SyncStatus, now time.Time) bool {
	if a == nil {
		return true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !status.Active || status.Paused {
		a.idleSince = time.Time{}
		a.observed = false
		return true
	}
	progressUnchanged := a.observed && a.targetHead == status.TargetHead && a.appliedTip == status.AppliedTip && a.blocks == status.SessionBlocks
	a.observed = true
	a.targetHead = status.TargetHead
	a.appliedTip = status.AppliedTip
	a.blocks = status.SessionBlocks
	if status.BufferedBlocks > 0 || status.Inflight > 0 {
		a.idleSince = time.Time{}
		return false
	}
	if !progressUnchanged || a.idleSince.IsZero() || now.Before(a.idleSince) {
		a.idleSince = now
		return false
	}
	return now.Sub(a.idleSince) >= a.quietPeriod
}

func domainStatePrunePolicy(cfg *params.ChainConfig, targetReorgWindow uint64) statepruning.Policy {
	historyWindow := params.HistoryDefaultPruneWindow
	mode := params.HistoryModeFull
	if cfg != nil {
		historyWindow = cfg.EffectiveHistoryPruneWindow()
		mode = cfg.EffectiveHistoryMode()
	}
	reorgWindow := targetReorgWindow
	if reorgWindow == 0 || historyWindow < reorgWindow {
		reorgWindow = historyWindow
	}
	switch mode {
	case params.HistoryModeArchive:
		return statepruning.ArchiveColdPolicy(historyWindow, reorgWindow)
	case params.HistoryModeBlocks:
		return statepruning.BlocksPolicy(historyWindow, reorgWindow)
	case params.HistoryModeMinimal:
		return statepruning.MinimalPolicy(historyWindow, reorgWindow)
	case params.HistoryModeSnap:
		return statepruning.SnapPolicy(historyWindow, reorgWindow)
	default:
		return statepruning.FullPolicy(historyWindow, reorgWindow)
	}
}

// domainStatePrunerMaxSyncLag controls whether the background pruner pauses
// while the node is catching up. Full, blocks, and minimal modes delete hot
// history solely by their local retention window, so pruning old rows remains
// safe during sync and prevents a long replay from accumulating an unbounded
// hot history backlog. Snap mode is also safe because it only deletes history
// already covered by verified, published cold segments. Archive keeps the
// catch-up guard so cold construction does not compete with a far-behind
// importer unless the operator explicitly chooses snap mode.
func domainStatePrunerMaxSyncLag(cfg *params.ChainConfig, policy statepruning.Policy) uint64 {
	if cfg == nil {
		return policy.HistoryWindow
	}
	switch cfg.EffectiveHistoryMode() {
	case params.HistoryModeFull, params.HistoryModeBlocks, params.HistoryModeMinimal, params.HistoryModeSnap:
		return 0
	default:
		return policy.HistoryWindow
	}
}

func ensureHistoryPruneModeLocked(db ethdb.KeyValueStore, requested string) error {
	mode, err := normaliseHistoryMode(requested)
	if err != nil {
		return err
	}
	stored, ok, err := rawdb.ReadHistoryPruneMode(db)
	if err != nil {
		return fmt.Errorf("read persisted prune mode: %w", err)
	}
	if !ok {
		if err := ensureHistoryPruneModeStagesCompatible(db, mode); err != nil {
			return err
		}
		if err := rawdb.WriteHistoryPruneMode(db, mode); err != nil {
			return fmt.Errorf("persist prune mode: %w", err)
		}
		return nil
	}
	storedMode, err := normaliseHistoryMode(stored)
	if err != nil {
		return fmt.Errorf("persisted prune mode %q is invalid: %w", stored, err)
	}
	if storedMode != mode {
		return fmt.Errorf("datadir prune mode mismatch: stored %q, requested %q; use --prune.mode=%s or a fresh datadir", storedMode, mode, storedMode)
	}
	if stored != storedMode {
		if err := rawdb.WriteHistoryPruneMode(db, storedMode); err != nil {
			return fmt.Errorf("canonicalise persisted prune mode: %w", err)
		}
	}
	if err := ensureHistoryPruneModeStagesCompatible(db, storedMode); err != nil {
		return err
	}
	return nil
}

type historyPruneModeStageConflict struct {
	kind   string
	detail string
}

func ensureHistoryPruneModeStagesCompatible(db ethdb.KeyValueReader, mode string) error {
	conflicts, err := historyPruneModeStageConflicts(db, mode)
	if err != nil {
		return err
	}
	if len(conflicts) == 0 {
		return nil
	}
	return fmt.Errorf("datadir prune mode %q conflicts with stage progress: %s", mode, historyPruneModeStageConflictSummary(conflicts))
}

func historyPruneModeStageConflicts(db ethdb.KeyValueReader, mode string) ([]historyPruneModeStageConflict, error) {
	var conflicts []historyPruneModeStageConflict
	for _, stage := range historyPruneModeConflictStages(mode) {
		row, ok, err := rawdb.ReadStageProgressRow(db, stage)
		if err != nil {
			return nil, fmt.Errorf("read %s stage progress for prune mode %s: %w", stage, mode, err)
		}
		if !ok {
			continue
		}
		kind, detail, ok := historyPruneModeStageConflictFor(mode, stage, row.BlockNum)
		if ok {
			conflicts = append(conflicts, historyPruneModeStageConflict{kind: kind, detail: detail})
		}
	}
	return conflicts, nil
}

func historyPruneModeConflictStages(mode string) []rawdb.StageID {
	switch mode {
	case params.HistoryModeArchive:
		return historyPruneModeArchiveForbiddenStages()
	case params.HistoryModeMinimal:
		return nil
	case params.HistoryModeFull:
		return []rawdb.StageID{rawdb.StageSnapshotChainFreezerTailPrune}
	default:
		return []rawdb.StageID{
			rawdb.StageSnapshotChainFreezerTailPrune,
			rawdb.StageChainBlockExpiry,
		}
	}
}

func historyPruneModeArchiveForbiddenStages() []rawdb.StageID {
	return []rawdb.StageID{
		rawdb.StageSnapshotChainLookupPrune,
		rawdb.StageSnapshotSectionBloomPrune,
		rawdb.StageSnapshotBalanceTracePrune,
		rawdb.StageSnapshotChainFreezerTailPrune,
		rawdb.StageChainBlockExpiry,
	}
}

func historyPruneModeStageConflictFor(mode string, stage rawdb.StageID, block uint64) (string, string, bool) {
	if mode == params.HistoryModeArchive {
		for _, forbidden := range historyPruneModeArchiveForbiddenStages() {
			if stage == forbidden {
				return "archive-prune-stage", fmt.Sprintf("archive mode must not have %s progress at block %d", stage, block), true
			}
		}
	}
	if mode != params.HistoryModeMinimal && mode != params.HistoryModeArchive && stage == rawdb.StageSnapshotChainFreezerTailPrune {
		return "tail-prune-mode-mismatch", fmt.Sprintf("mode %s must not have minimal-only %s progress at block %d", mode, rawdb.StageSnapshotChainFreezerTailPrune, block), true
	}
	if mode != params.HistoryModeFull && mode != params.HistoryModeMinimal && mode != params.HistoryModeArchive && stage == rawdb.StageChainBlockExpiry {
		return "block-expiry-mode-mismatch", fmt.Sprintf("mode %s must not have block-expiry %s progress at block %d", mode, rawdb.StageChainBlockExpiry, block), true
	}
	return "", "", false
}

func historyPruneModeStageConflictSummary(conflicts []historyPruneModeStageConflict) string {
	if len(conflicts) == 0 {
		return "none"
	}
	parts := make([]string, 0, len(conflicts))
	for _, conflict := range conflicts {
		parts = append(parts, conflict.kind+": "+conflict.detail)
	}
	return strings.Join(parts, "; ")
}

// normaliseHistoryMode validates a user-supplied --prune.mode value.
// Unknown values are a hard error rather than a silent fallback so a typo
// doesn't degrade an archive node to full mode without warning.
func normaliseHistoryMode(s string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", params.HistoryModeFull:
		return params.HistoryModeFull, nil
	case params.HistoryModeBlocks:
		return params.HistoryModeBlocks, nil
	case params.HistoryModeMinimal:
		return params.HistoryModeMinimal, nil
	case params.HistoryModeSnap:
		return params.HistoryModeSnap, nil
	case params.HistoryModeArchive:
		return params.HistoryModeArchive, nil
	default:
		return "", fmt.Errorf("unknown prune mode %q (want full|blocks|minimal|snap|archive)", s)
	}
}

// loadHistoryTOML reads the [history] section out of the operator's
// config file. The parser is intentionally narrow — it understands a
// single [history] section header, key=value lines with bare strings or
// integers, comments starting with '#', and blank lines. Anything else
// is ignored (not an error) so a richer TOML in the same file (added by
// a future slice) doesn't break this loader.
//
// Returns (mode, window, enabled, present, err):
//   - present=false when path is empty or the file has no [history]
//     section
//   - mode is the literal value before normalisation; the caller runs
//     normaliseHistoryMode after applying CLI precedence
//   - window is the parsed prune_window (uint64); 0 means "absent"
//   - enabled is a tri-state *bool: nil means the key was absent (leave
//     cfg.HistoryEnabled untouched), non-nil carries the explicit value
//   - a non-empty path must exist; an explicit --config typo is a hard
//     startup error rather than a silent fallback to defaults
//
// The narrow contract avoids pulling in a TOML library for three scalars.
// A future slice that needs deeply-nested config can swap this for a
// real parser without changing the call site.
type historyTOMLConfig struct {
	mode           string
	historyWindow  uint64
	blockWindow    uint64
	blockWindowSet bool
	enabled        *bool
}

func loadHistoryTOML(path string) (string, uint64, *bool, bool, error) {
	cfg, present, err := loadHistoryTOMLConfig(path)
	if err != nil {
		return "", 0, nil, false, err
	}
	return cfg.mode, cfg.historyWindow, cfg.enabled, present, nil
}

func loadHistoryTOMLConfig(path string) (historyTOMLConfig, bool, error) {
	if path == "" {
		return historyTOMLConfig{}, false, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return historyTOMLConfig{}, false, fmt.Errorf("config: open %s: %w", path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	inSection := false
	sawSection := false
	var out historyTOMLConfig
	var legacyWindow uint64
	var explicitHistoryWindow bool
	for lineNum := 1; scanner.Scan(); lineNum++ {
		line := strings.TrimSpace(scanner.Text())
		// Strip trailing comments. Quotes within keys are not supported
		// — the [history] TOML schema is scalars, no string values
		// containing '#'.
		if idx := strings.Index(line, "#"); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		}
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section := strings.TrimSpace(line[1 : len(line)-1])
			inSection = (section == "history")
			if inSection {
				sawSection = true
			}
			continue
		}
		if !inSection {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			return historyTOMLConfig{}, false, fmt.Errorf("config %s:%d: expected key = value in [history]", path, lineNum)
		}
		key := strings.TrimSpace(line[:eq])
		value := strings.TrimSpace(line[eq+1:])
		// Strip surrounding quotes — TOML allows "string" or 'string'.
		value = trimMatching(value, '"')
		value = trimMatching(value, '\'')
		switch key {
		case "mode":
			out.mode = value
		case "prune_window":
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return historyTOMLConfig{}, false, fmt.Errorf("config %s:%d: prune_window: %w", path, lineNum, err)
			}
			legacyWindow = n
		case "history_prune_window":
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return historyTOMLConfig{}, false, fmt.Errorf("config %s:%d: history_prune_window: %w", path, lineNum, err)
			}
			out.historyWindow = n
			explicitHistoryWindow = true
		case "block_prune_window":
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return historyTOMLConfig{}, false, fmt.Errorf("config %s:%d: block_prune_window: %w", path, lineNum, err)
			}
			out.blockWindow = n
			out.blockWindowSet = n > 0
		case "enabled":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return historyTOMLConfig{}, false, fmt.Errorf("config %s:%d: enabled: %w", path, lineNum, err)
			}
			out.enabled = &b
		default:
			// Unknown keys in [history] are ignored rather than
			// rejected so a forward-compatible TOML written by a
			// newer gtron doesn't break old binaries.
		}
	}
	if err := scanner.Err(); err != nil {
		return historyTOMLConfig{}, false, fmt.Errorf("config %s: %w", path, err)
	}
	if !explicitHistoryWindow {
		out.historyWindow = legacyWindow
	}
	if out.mode != "" {
		normalised, err := normaliseHistoryMode(out.mode)
		if err != nil {
			return historyTOMLConfig{}, false, fmt.Errorf("config %s: %w", path, err)
		}
		out.mode = normalised
	}
	return out, sawSection, nil
}

// trimMatching removes a matching pair of surrounding quote runes. Used
// so [history] mode = "archive" parses the same as mode = archive.
func trimMatching(s string, q byte) string {
	if len(s) >= 2 && s[0] == q && s[len(s)-1] == q {
		return s[1 : len(s)-1]
	}
	return s
}
