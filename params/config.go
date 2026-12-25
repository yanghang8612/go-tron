package params

import "github.com/tronprotocol/go-tron/common"

type ChainConfig struct {
	ChainID     int64
	P2PVersion  int32
	GenesisHash common.Hash
	// BlockVersion is written by witnesses into BlockHeader.raw.version.
	// Zero selects params.BlockVersion. It is chain-configurable because Nile
	// may advertise testnet-only software versions that mainnet must not claim.
	BlockVersion int32
	P2PPort      int
	HTTPPort     int
	GRPCPort     int
	JSONRPCPort  int
	// Java-tron config key: enery.limit.block.num.
	// A nil pointer means the java-tron default.
	BlockNumForEnergyLimit *int64
	// HistoryEnabled toggles flat temporal StateDomainChange capture. false
	// (the default) leaves applyBlock and StateDB on the zero-overhead fast
	// path — no per-mutation accounting, no per-block temporal flush. Explicit
	// prune modes and archive/snap defaults turn it on via node config; the gate
	// is independent of any java-tron proposal, so flipping it never affects
	// consensus.
	HistoryEnabled bool
	// HistoryMode is the retention policy for StateDomainChange/StateTxRange
	// and canonical block history. "full" and "minimal" follow Erigon 3's
	// bounded retention semantics for BOTH state history and historical blocks /
	// receipts / tx-indexes (retaining genesis #0 plus the recent rolling window
	// without building cold snapshots); "blocks" retains complete local block
	// history while pruning state history outside the window; "archive" retains
	// permanent cold state history alongside complete local blocks, pruning
	// duplicate hot rows only after verified cold coverage.
	//
	// State-history capture itself is gated by HistoryEnabled; block-history
	// expiry in "full" and "minimal" modes operates independently of whether
	// temporal state capture is enabled.
	HistoryMode string
	// HistoryPruneWindow is the operator override for the number of recent
	// blocks of state history retained in finite prune modes. Temporal rows for
	// blocks below (solidified - window) become eligible for deletion by the
	// background pruner. When unset, defaults are mode-specific to match
	// Erigon's current retention policy. In archive mode this is the mutable hot
	// tail; it never limits historical query availability.
	HistoryPruneWindow uint64
	// BlockPruneWindow is the optional independent override (--prune.distance.blocks)
	// for the rolling block, receipt, and transaction-index retention window in
	// block-expiring modes (full and minimal). When zero, EffectiveBlockPruneWindow
	// falls back to EffectiveHistoryPruneWindow so legacy single-window overrides
	// continue to govern both. Must never be used to expire blocks in complete-block
	// modes (blocks, snap, archive).
	BlockPruneWindow uint64
	// BalanceTraceEnabled enables java-tron-specific BlockBalanceTrace and
	// AccountTrace capture. It is deliberately independent of flat temporal
	// state history: Ethereum-compatible historical state queries use
	// StateDomainChange rows and do not need these denormalized TRON traces.
	// Production chain configs leave this disabled; the offline balance-trace
	// replay tool enables it explicitly when rebuilding legacy trace data.
	BalanceTraceEnabled bool
	// CallTracesEnabled enables Erigon-style unified CallTraces inverted
	// indexing (all 38 TRON native contracts, TVM internal calls/creates/
	// selfdestructs/native ops, and all 40 precompile calls) for trace_filter,
	// ots_* (Otterscan), and gtron_getPrecompileCalls. Independent of consensus
	// and MuHash3072.
	CallTracesEnabled bool
}

const DefaultBlockNumForEnergyLimit int64 = 4_727_890

// History retention modes for ChainConfig.HistoryMode. "full", "blocks", and
// "minimal" prune hot history below the local window; "archive" prunes
// duplicate hot history only after verified cold snapshot coverage exists.
const (
	HistoryModeFull    = "full"
	HistoryModeArchive = "archive"
	HistoryModeBlocks  = "blocks"
	HistoryModeMinimal = "minimal"
)

// HistoryDefaultPruneWindow is the default retention window for full and blocks
// modes: 262,144 blocks (2^18). It matches EIP-8252's REORG_RETENTION_WINDOW
// and Erigon 3.5's full/blocks window. At TRON's 3-second cadence this retains
// ~9.1 days (~36 maintenance cycles, 4x TRON's 65,536-block TAPOS/tx-dedup
// window, 4 exact Ancient V2 segments, and >3x the 3-day governance proposal
// period).
const HistoryDefaultPruneWindow uint64 = 262_144

// HistoryColdDefaultPruneWindow is the fresh-genesis archive hot duplicate
// window. Verified cold history remains permanent, so retaining more than one
// 65,536-block immutable segment in Pebble only duplicates data. At TRON's
// three-second cadence this still leaves roughly 2.3 days of local history and
// is far wider than the reorg safety window.
const HistoryColdDefaultPruneWindow uint64 = 65_536

// HistoryMinimalDefaultPruneWindow is the default retention window for minimal
// mode: 65,536 blocks (2^16). Unlike Ethereum's 12-second PoS inactivity-leak
// horizon (where Erigon 3.5 uses 100,000 blocks), TRON's 27-SR DPoS + PBFT
// solidifies within ~18-20 blocks (~1 min) while TAPOS (recent-block ring),
// transaction deduplication (hasTransactionBefore), and Ancient V2 segments are
// all natively aligned to 65,536 blocks (~2.28 days / 9 maintenance cycles).
const HistoryMinimalDefaultPruneWindow uint64 = 65_536

func chainConfigInt64(v int64) *int64 { return &v }

func (c *ChainConfig) EnergyLimitForkBlockNum() int64 {
	if c != nil && c.BlockNumForEnergyLimit != nil {
		return *c.BlockNumForEnergyLimit
	}
	return DefaultBlockNumForEnergyLimit
}

func (c *ChainConfig) EffectiveBlockVersion() int32 {
	if c != nil && c.BlockVersion != 0 {
		return c.BlockVersion
	}
	return BlockVersion
}

// EffectiveHistoryMode returns the resolved retention mode: blank /
// unrecognised values normalise to HistoryModeFull so the pruner is always
// conservative by default. Archive operators must opt in explicitly.
func (c *ChainConfig) EffectiveHistoryMode() string {
	if c == nil || c.HistoryMode == "" {
		return HistoryModeFull
	}
	switch c.HistoryMode {
	case HistoryModeArchive:
		return HistoryModeArchive
	case HistoryModeBlocks:
		return HistoryModeBlocks
	case HistoryModeMinimal:
		return HistoryModeMinimal
	default:
		return HistoryModeFull
	}
}

// DefaultHistoryPruneWindowForMode returns the zero-config hot retention
// window. Unknown modes intentionally fall back to full mode's default,
// matching EffectiveHistoryMode's conservative normalisation.
func DefaultHistoryPruneWindowForMode(mode string) uint64 {
	if mode == HistoryModeMinimal {
		return HistoryMinimalDefaultPruneWindow
	}
	if mode == HistoryModeArchive {
		return HistoryColdDefaultPruneWindow
	}
	return HistoryDefaultPruneWindow
}

// EffectiveHistoryPruneWindow returns the active hot retention window. Zero
// (the field default for unconfigured chains) falls back to the mode-specific
// default so test fixtures and dev chains get the same safety margin without
// per-test boilerplate.
func (c *ChainConfig) EffectiveHistoryPruneWindow() uint64 {
	if c == nil || c.HistoryPruneWindow == 0 {
		mode := HistoryModeFull
		if c != nil {
			mode = c.EffectiveHistoryMode()
		}
		return DefaultHistoryPruneWindowForMode(mode)
	}
	return c.HistoryPruneWindow
}

// PrunesBlockHistory reports whether the active prune mode permanently expires
// historical blocks, receipts, and transaction indexes older than the rolling
// retention window (Erigon 3 full and minimal modes). Blocks and archive modes
// retain complete canonical chain history from genesis.
func (c *ChainConfig) PrunesBlockHistory() bool {
	if c == nil {
		return true
	}
	switch c.EffectiveHistoryMode() {
	case HistoryModeFull, HistoryModeMinimal:
		return true
	default:
		return false
	}
}

// EffectiveBlockPruneWindow returns the rolling block-retention window for
// block-expiring modes (full and minimal), or 0 when complete chain history
// must be preserved (blocks, archive). An explicit BlockPruneWindow
// overrides HistoryPruneWindow so operators can tune block expiry independently
// of hot state history retention.
func (c *ChainConfig) EffectiveBlockPruneWindow() uint64 {
	if !c.PrunesBlockHistory() {
		return 0
	}
	if c != nil && c.BlockPruneWindow > 0 {
		return c.BlockPruneWindow
	}
	return c.EffectiveHistoryPruneWindow()
}

var MainnetChainConfig = &ChainConfig{
	ChainID:                1,
	BlockVersion:           BlockVersion,
	P2PVersion:             11111,
	P2PPort:                18888,
	HTTPPort:               8090,
	GRPCPort:               50051,
	JSONRPCPort:            8545,
	BlockNumForEnergyLimit: chainConfigInt64(DefaultBlockNumForEnergyLimit),
}

var NileChainConfig = &ChainConfig{
	ChainID: 3448148188,
	// Nile's PQ1 builds use a distinct SR version sequence (VERSION_4_8_3_PQ1 = 41).
	BlockVersion:           41,
	GenesisHash:            NileGenesisHash,
	P2PVersion:             201910292,
	P2PPort:                18888,
	HTTPPort:               8090,
	GRPCPort:               50051,
	JSONRPCPort:            8545,
	BlockNumForEnergyLimit: chainConfigInt64(DefaultBlockNumForEnergyLimit),
}
