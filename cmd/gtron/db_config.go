package main

import (
	"fmt"
	"path/filepath"

	"github.com/ethereum/go-ethereum/common/fdlimit"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/urfave/cli/v2"
)

const (
	// Production node Pebble defaults calibrated from live mainnet sync tuning:
	// 4 GiB cache leaves >3 GiB real block cache above 4x256 MiB memtable
	// reservations (plus 512 MiB for history/ and 512 MiB auto state.trie.cache),
	// while 4096 handles prevents SST table-cache FD thrashing across chaindata
	// and history (handles/8 = 512).
	defaultNodeDBCacheMiB = 4096
	defaultNodeDBHandles  = 4096

	// Lightweight defaults for --dev and short-lived offline db/snapshot commands.
	defaultOfflineDBCacheMiB = 256
	defaultOfflineDBHandles  = 500
	defaultDevDBMemtableMiB  = 64
	minAutoDBHandles         = 16
)

func openPebbleDB(ctx *cli.Context, path string) (ethdb.KeyValueStore, error) {
	cache, handles, tune, err := makePebbleConfig(ctx)
	if err != nil {
		return nil, err
	}
	hot, err := rawdb.NewPebbleDBWithOptions(path, cache, handles, tune)
	if err != nil {
		return nil, err
	}
	marked, err := rawdb.DirectHistoryLayoutInitialized(hot)
	if err != nil {
		hot.Close()
		return nil, err
	}
	if !marked {
		_, paired, err := rawdb.ReadDirectHistoryPair(hot)
		if err != nil || paired {
			hot.Close()
			if err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("history layout conversion is incomplete; use a pre-v1.0 binary (archive/pre-v1-legacy-cleanup) to finish migrating or resync cleanly")
		}
		if err := rawdb.CheckNoLegacyStateChangePostingV3(hot); err != nil {
			hot.Close()
			return nil, err
		}
		return hot, nil
	}
	historyPath := cliString(ctx, historyStoreFlag.Name)
	if historyPath == "" {
		historyPath = filepath.Join(filepath.Dir(path), "history")
	}
	history, err := rawdb.NewDirectHistoryPebbleDB(historyPath, max(16, cache/8), max(16, handles/8), false)
	if err != nil {
		hot.Close()
		return nil, err
	}
	if err := rawdb.EnsureDirectHistoryPair(hot, history, false); err != nil {
		history.Close()
		hot.Close()
		return nil, err
	}
	historyMarked, err := rawdb.DirectHistoryLayoutInitialized(history)
	if err != nil || !historyMarked {
		history.Close()
		hot.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("history database is missing its completed layout marker")
	}
	return rawdb.NewDirectHistoryStore(hot, history), nil
}

// resolveOfflineDBCacheHandles returns the Pebble cache (MiB) and file-handle
// budget for short-lived offline maintenance subcommands (init, db, snapshot),
// staying lightweight (256 MiB / 500 handles) unless explicitly overridden.
func resolveOfflineDBCacheHandles(ctx *cli.Context) (int, int, error) {
	cache := defaultOfflineDBCacheMiB
	if cliIsSet(ctx, "db.cache") {
		cache = cliInt(ctx, "db.cache")
	}
	if cache <= 0 {
		return 0, 0, fmt.Errorf("--db.cache must be positive")
	}
	handles := defaultOfflineDBHandles
	if ctx.IsSet("db.handles") {
		handles = ctx.Int("db.handles")
	}
	if handles <= 0 {
		return 0, 0, fmt.Errorf("--db.handles must be positive")
	}
	return cache, handles, nil
}

// clampNodeDBHandlesForFDLimit keeps auto-selected node file handles within
// half of the process soft RLIMIT_NOFILE budget so containers or macOS hosts
// with conservative ulimits never fail startup with EMFILE.
func clampNodeDBHandlesForFDLimit(target, fdLimit int) int {
	if target <= 0 {
		return minAutoDBHandles
	}
	if fdLimit <= 0 {
		return target
	}
	half := fdLimit / 2
	if half < minAutoDBHandles {
		return minAutoDBHandles
	}
	if target > half {
		return half
	}
	return target
}

func resolveAutoNodeDBHandles(target int) int {
	if target <= 0 {
		return minAutoDBHandles
	}
	wantRaise := uint64(target * 2)
	if wantRaise < 16384 {
		wantRaise = 16384
	}
	if maxLimit, err := fdlimit.Maximum(); err == nil && maxLimit > 0 {
		if wantRaise > uint64(maxLimit) {
			wantRaise = uint64(maxLimit)
		}
		_, _ = fdlimit.Raise(wantRaise)
	}
	if current, err := fdlimit.Current(); err == nil && current > 0 {
		return clampNodeDBHandlesForFDLimit(target, current)
	}
	return target
}

func effectiveNodeDBCacheMiB(ctx *cli.Context) (int, error) {
	var cache int
	switch {
	case ctx.IsSet("db.cache"):
		cache = ctx.Int("db.cache")
	case ctx.Bool("dev"):
		cache = defaultOfflineDBCacheMiB
	default:
		cache = defaultNodeDBCacheMiB
	}
	if cache <= 0 {
		return 0, fmt.Errorf("--db.cache must be positive")
	}
	return cache, nil
}

func makePebbleOptions(ctx *cli.Context, defaultMemtableMiB uint64) (rawdb.PebbleOptions, error) {
	memtableMiB := defaultMemtableMiB
	if ctx.IsSet("db.memtable") {
		memtableMiB = ctx.Uint64("db.memtable")
	}
	if memtableMiB == 0 {
		return rawdb.PebbleOptions{}, fmt.Errorf("--db.memtable must be positive")
	}
	targetFileMiB := uint64FlagOrDefault(ctx, "db.target-file-size", dbTargetFileSizeFlag.Value)
	if targetFileMiB == 0 || targetFileMiB > uint64(^uint64(0)>>1)/(1024*1024*64) {
		return rawdb.PebbleOptions{}, fmt.Errorf("--db.target-file-size must be a positive int64 MiB value")
	}
	lbaseMaxMiB := uint64FlagOrDefault(ctx, "db.lbase-max-size", dbLBaseMaxSizeFlag.Value)
	if lbaseMaxMiB == 0 || lbaseMaxMiB > uint64(^uint64(0)>>1)/(1024*1024) {
		return rawdb.PebbleOptions{}, fmt.Errorf("--db.lbase-max-size must be a positive int64 MiB value")
	}
	l0Compact := intFlagOrDefault(ctx, "db.l0.compact", dbL0CompactionFlag.Value)
	if l0Compact <= 0 {
		return rawdb.PebbleOptions{}, fmt.Errorf("--db.l0.compact must be positive")
	}
	l0Stop := intFlagOrDefault(ctx, "db.l0.stop", dbL0StopFlag.Value)
	if l0Stop < l0Compact {
		return rawdb.PebbleOptions{}, fmt.Errorf("--db.l0.stop must be >= --db.l0.compact")
	}
	tune := rawdb.DefaultPebbleOptions()
	tune.MemTableSizeBytes = memtableMiB * 1024 * 1024
	tune.TargetFileSizeBytes = int64(targetFileMiB * 1024 * 1024)
	tune.LBaseMaxBytes = int64(lbaseMaxMiB * 1024 * 1024)
	tune.L0CompactionThreshold = l0Compact
	tune.L0StopWritesThreshold = l0Stop
	return tune, nil
}

// makePebbleConfig builds Pebble settings for offline subcommands and tools
// (lightweight 256 MiB / 500 handles defaults unless explicitly overridden).
func makePebbleConfig(ctx *cli.Context) (int, int, rawdb.PebbleOptions, error) {
	cache, handles, err := resolveOfflineDBCacheHandles(ctx)
	if err != nil {
		return 0, 0, rawdb.PebbleOptions{}, err
	}
	tune, err := makePebbleOptions(ctx, dbMemtableFlag.Value)
	if err != nil {
		return 0, 0, rawdb.PebbleOptions{}, err
	}
	return cache, handles, tune, nil
}

// makeNodePebbleConfig builds Pebble settings for the live gtron node process:
// production defaults (4096 MiB cache, 4096 handles clamped to OS fdlimit) on
// mainnet/testnet/custom networks, and lightweight defaults (256 MiB cache,
// 500 handles, 64 MiB memtable) in --dev mode unless explicitly overridden.
func makeNodePebbleConfig(ctx *cli.Context) (int, int, rawdb.PebbleOptions, error) {
	cache, err := effectiveNodeDBCacheMiB(ctx)
	if err != nil {
		return 0, 0, rawdb.PebbleOptions{}, err
	}
	var handles int
	switch {
	case ctx.IsSet("db.handles"):
		handles = ctx.Int("db.handles")
	case ctx.Bool("dev"):
		handles = defaultOfflineDBHandles
	default:
		handles = resolveAutoNodeDBHandles(defaultNodeDBHandles)
	}
	if handles <= 0 {
		return 0, 0, rawdb.PebbleOptions{}, fmt.Errorf("--db.handles must be positive")
	}
	defaultMemtable := dbMemtableFlag.Value
	if ctx.Bool("dev") {
		defaultMemtable = defaultDevDBMemtableMiB
	}
	tune, err := makePebbleOptions(ctx, defaultMemtable)
	if err != nil {
		return 0, 0, rawdb.PebbleOptions{}, err
	}
	return cache, handles, tune, nil
}

func makeStateDatabaseConfig(ctx *cli.Context) (state.DatabaseConfig, error) {
	trieCacheMiB := intFlagOrDefault(ctx, "state.trie.cache", stateTrieCacheFlag.Value)
	if trieCacheMiB < -1 {
		return state.DatabaseConfig{}, fmt.Errorf("--state.trie.cache must be >= -1")
	}
	if trieCacheMiB == -1 {
		dbCacheMiB, err := effectiveNodeDBCacheMiB(ctx)
		if err != nil {
			return state.DatabaseConfig{}, err
		}
		trieCacheMiB = dbCacheMiB / 8
		if trieCacheMiB < 32 {
			trieCacheMiB = 32
		}
		if trieCacheMiB > 1024 {
			trieCacheMiB = 1024
		}
	}
	codeCacheMiB := intFlagOrDefault(ctx, "state.code.cache", stateCodeCacheFlag.Value)
	if codeCacheMiB < 0 {
		return state.DatabaseConfig{}, fmt.Errorf("--state.code.cache must be >= 0")
	}
	recordStoragePreimages := ctx.Bool("state.storage-preimages")
	storagePreimagesCacheMiB := intFlagOrDefault(ctx, "state.storage-preimages.cache", stateStoragePreimagesCacheFlag.Value)
	if storagePreimagesCacheMiB < 0 {
		return state.DatabaseConfig{}, fmt.Errorf("--state.storage-preimages.cache must be >= 0")
	}
	storagePreimagesCacheBytes := 0
	if recordStoragePreimages {
		if storagePreimagesCacheMiB == 0 {
			storagePreimagesCacheBytes = state.DisableStoragePreimageCache
		} else {
			storagePreimagesCacheBytes = storagePreimagesCacheMiB * 1024 * 1024
		}
	}
	return state.DatabaseConfig{
		CleanTrieCacheSizeBytes:       trieCacheMiB * 1024 * 1024,
		CodeCacheSizeBytes:            codeCacheMiB * 1024 * 1024,
		RecordStoragePreimages:        recordStoragePreimages,
		StoragePreimageCacheSizeBytes: storagePreimagesCacheBytes,
	}, nil
}

func intFlagOrDefault(ctx *cli.Context, name string, fallback int) int {
	if ctx.IsSet(name) {
		return ctx.Int(name)
	}
	value := ctx.Int(name)
	if value == 0 {
		return fallback
	}
	return value
}

func uint64FlagOrDefault(ctx *cli.Context, name string, fallback uint64) uint64 {
	if ctx.IsSet(name) {
		return ctx.Uint64(name)
	}
	value := ctx.Uint64(name)
	if value == 0 {
		return fallback
	}
	return value
}
