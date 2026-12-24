package main

import (
	"flag"
	"testing"

	"github.com/tronprotocol/go-tron/core/state"
	"github.com/urfave/cli/v2"
)

func makeDBFlagSet(t *testing.T, argv []string) *cli.Context {
	t.Helper()
	app := cli.NewApp()
	app.Flags = []cli.Flag{
		devFlag,
		dbCacheFlag,
		dbHandlesFlag,
		dbMemtableFlag,
		dbTargetFileSizeFlag,
		dbLBaseMaxSizeFlag,
		dbL0CompactionFlag,
		dbL0StopFlag,
		stateTrieCacheFlag,
		stateCodeCacheFlag,
		stateStoragePreimagesFlag,
		stateStoragePreimagesCacheFlag,
	}
	set := flag.NewFlagSet("test", flag.ContinueOnError)
	for _, f := range app.Flags {
		if err := f.Apply(set); err != nil {
			t.Fatalf("apply flag: %v", err)
		}
	}
	if err := set.Parse(argv); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	return cli.NewContext(app, set, nil)
}

func TestMakePebbleConfigDefaults(t *testing.T) {
	ctx := makeDBFlagSet(t, nil)

	cache, handles, tune, err := makePebbleConfig(ctx)
	if err != nil {
		t.Fatalf("makePebbleConfig: %v", err)
	}
	if cache != 256 || handles != 500 {
		t.Fatalf("defaults: cache=%d handles=%d", cache, handles)
	}
	if tune.MemTableSizeBytes != 256*1024*1024 {
		t.Fatalf("memtable=%d", tune.MemTableSizeBytes)
	}
	if tune.TargetFileSizeBytes != 8*1024*1024 {
		t.Fatalf("target file size=%d", tune.TargetFileSizeBytes)
	}
	if tune.LBaseMaxBytes != 1024*1024*1024 {
		t.Fatalf("lbase max size=%d", tune.LBaseMaxBytes)
	}
	if tune.L0CompactionThreshold != 8 || tune.L0StopWritesThreshold != 64 {
		t.Fatalf("l0 compact=%d stop=%d", tune.L0CompactionThreshold, tune.L0StopWritesThreshold)
	}
}

func TestMakeNodePebbleConfigDefaultsAndDevFallback(t *testing.T) {
	ctx := makeDBFlagSet(t, nil)
	cache, handles, tune, err := makeNodePebbleConfig(ctx)
	if err != nil {
		t.Fatalf("makeNodePebbleConfig: %v", err)
	}
	if cache != defaultNodeDBCacheMiB {
		t.Fatalf("node default cache=%d, want %d", cache, defaultNodeDBCacheMiB)
	}
	if handles <= 0 || handles > defaultNodeDBHandles {
		t.Fatalf("node default handles=%d, want in (0,%d]", handles, defaultNodeDBHandles)
	}
	if tune.MemTableSizeBytes != 256*1024*1024 {
		t.Fatalf("node default memtable=%d, want 256MiB", tune.MemTableSizeBytes)
	}

	// --dev stays lightweight unless overridden explicitly.
	devCtx := makeDBFlagSet(t, []string{"--dev"})
	devCache, devHandles, devTune, err := makeNodePebbleConfig(devCtx)
	if err != nil {
		t.Fatalf("makeNodePebbleConfig(--dev): %v", err)
	}
	if devCache != defaultOfflineDBCacheMiB || devHandles != defaultOfflineDBHandles {
		t.Fatalf("dev defaults: cache=%d handles=%d, want %d/%d", devCache, devHandles, defaultOfflineDBCacheMiB, defaultOfflineDBHandles)
	}
	if devTune.MemTableSizeBytes != defaultDevDBMemtableMiB*1024*1024 {
		t.Fatalf("dev memtable=%d, want %dMiB", devTune.MemTableSizeBytes, defaultDevDBMemtableMiB)
	}

	// Explicit flags override --dev lightweight fallbacks.
	devOverrideCtx := makeDBFlagSet(t, []string{"--dev", "--db.cache", "1024", "--db.handles", "2048", "--db.memtable", "128"})
	ovCache, ovHandles, ovTune, err := makeNodePebbleConfig(devOverrideCtx)
	if err != nil {
		t.Fatalf("makeNodePebbleConfig(--dev overrides): %v", err)
	}
	if ovCache != 1024 || ovHandles != 2048 || ovTune.MemTableSizeBytes != 128*1024*1024 {
		t.Fatalf("dev overrides: cache=%d handles=%d memtable=%d", ovCache, ovHandles, ovTune.MemTableSizeBytes)
	}
}

func TestClampNodeDBHandlesForFDLimit(t *testing.T) {
	cases := []struct {
		target, fdLimit, want int
	}{
		{4096, 131072, 4096},
		{4096, 8192, 4096},
		{4096, 1024, 512},
		{4096, 256, 128},
		{4096, 20, 16},
		{4096, 0, 4096},
	}
	for _, tc := range cases {
		if got := clampNodeDBHandlesForFDLimit(tc.target, tc.fdLimit); got != tc.want {
			t.Errorf("clampNodeDBHandlesForFDLimit(%d, %d) = %d, want %d", tc.target, tc.fdLimit, got, tc.want)
		}
	}
}

func TestMakeStateDatabaseConfigAutoScalesFromNodeDefault(t *testing.T) {
	// Mainnet/testnet default db.cache=4096 -> clean trie cache auto-scales to 512 MiB.
	ctx := makeDBFlagSet(t, nil)
	cfg, err := makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("makeStateDatabaseConfig(default): %v", err)
	}
	if cfg.CleanTrieCacheSizeBytes != 512*1024*1024 {
		t.Fatalf("default clean trie cache=%d, want 512MiB", cfg.CleanTrieCacheSizeBytes)
	}

	// --dev default db.cache=256 -> clean trie cache auto-scales to 32 MiB.
	devCtx := makeDBFlagSet(t, []string{"--dev"})
	devCfg, err := makeStateDatabaseConfig(devCtx)
	if err != nil {
		t.Fatalf("makeStateDatabaseConfig(--dev): %v", err)
	}
	if devCfg.CleanTrieCacheSizeBytes != 32*1024*1024 {
		t.Fatalf("dev clean trie cache=%d, want 32MiB", devCfg.CleanTrieCacheSizeBytes)
	}
}

func TestMakePebbleConfigOverrides(t *testing.T) {
	ctx := makeDBFlagSet(t, []string{
		"--db.cache", "2048",
		"--db.handles", "4096",
		"--db.memtable", "192",
		"--db.target-file-size", "16",
		"--db.lbase-max-size", "512",
		"--db.l0.compact", "6",
		"--db.l0.stop", "48",
	})

	cache, handles, tune, err := makePebbleConfig(ctx)
	if err != nil {
		t.Fatalf("makePebbleConfig: %v", err)
	}
	if cache != 2048 || handles != 4096 {
		t.Fatalf("overrides: cache=%d handles=%d", cache, handles)
	}
	if tune.MemTableSizeBytes != 192*1024*1024 {
		t.Fatalf("memtable=%d", tune.MemTableSizeBytes)
	}
	if tune.TargetFileSizeBytes != 16*1024*1024 {
		t.Fatalf("target file size=%d", tune.TargetFileSizeBytes)
	}
	if tune.LBaseMaxBytes != 512*1024*1024 {
		t.Fatalf("lbase max size=%d", tune.LBaseMaxBytes)
	}
	if tune.L0CompactionThreshold != 6 || tune.L0StopWritesThreshold != 48 {
		t.Fatalf("l0 compact=%d stop=%d", tune.L0CompactionThreshold, tune.L0StopWritesThreshold)
	}
}

func TestMakePebbleConfigRejectsInvalidL0Stop(t *testing.T) {
	ctx := makeDBFlagSet(t, []string{"--db.l0.compact", "8", "--db.l0.stop", "4"})

	if _, _, _, err := makePebbleConfig(ctx); err == nil {
		t.Fatal("expected invalid l0 stop to fail")
	}
}

func TestMakePebbleConfigRejectsExplicitZero(t *testing.T) {
	ctx := makeDBFlagSet(t, []string{"--db.cache", "0"})

	if _, _, _, err := makePebbleConfig(ctx); err == nil {
		t.Fatal("expected explicit zero cache to fail")
	}

	ctx = makeDBFlagSet(t, []string{"--db.target-file-size", "0"})
	if _, _, _, err := makePebbleConfig(ctx); err == nil {
		t.Fatal("expected explicit zero target file size to fail")
	}

	ctx = makeDBFlagSet(t, []string{"--db.lbase-max-size", "0"})
	if _, _, _, err := makePebbleConfig(ctx); err == nil {
		t.Fatal("expected explicit zero lbase max size to fail")
	}
}

func TestMakeStateDatabaseConfigAutoScalesFromDBCache(t *testing.T) {
	ctx := makeDBFlagSet(t, []string{"--db.cache", "8192"})

	cfg, err := makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("makeStateDatabaseConfig: %v", err)
	}
	if cfg.CleanTrieCacheSizeBytes != 1024*1024*1024 {
		t.Fatalf("clean trie cache=%d, want 1GiB", cfg.CleanTrieCacheSizeBytes)
	}
	if cfg.CodeCacheSizeBytes != 64*1024*1024 {
		t.Fatalf("code cache=%d, want 64MiB", cfg.CodeCacheSizeBytes)
	}
}

func TestMakeStateDatabaseConfigOverrideAndDisable(t *testing.T) {
	ctx := makeDBFlagSet(t, []string{"--state.trie.cache", "256"})
	cfg, err := makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("override: %v", err)
	}
	if cfg.CleanTrieCacheSizeBytes != 256*1024*1024 {
		t.Fatalf("override clean trie cache=%d, want 256MiB", cfg.CleanTrieCacheSizeBytes)
	}

	ctx = makeDBFlagSet(t, []string{"--state.trie.cache", "0"})
	cfg, err = makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("disable: %v", err)
	}
	if cfg.CleanTrieCacheSizeBytes != 0 {
		t.Fatalf("disabled clean trie cache=%d, want 0", cfg.CleanTrieCacheSizeBytes)
	}
}

func TestMakeStateDatabaseConfigRejectsInvalidValue(t *testing.T) {
	ctx := makeDBFlagSet(t, []string{"--state.trie.cache", "-2"})

	if _, err := makeStateDatabaseConfig(ctx); err == nil {
		t.Fatal("expected invalid trie cache to fail")
	}

	ctx = makeDBFlagSet(t, []string{"--state.code.cache", "-1"})
	if _, err := makeStateDatabaseConfig(ctx); err == nil {
		t.Fatal("expected invalid code cache to fail")
	}
}

func TestMakeStateDatabaseConfigCodeCacheOverrideAndDisable(t *testing.T) {
	ctx := makeDBFlagSet(t, []string{"--state.code.cache", "8"})
	cfg, err := makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("override: %v", err)
	}
	if cfg.CodeCacheSizeBytes != 8*1024*1024 {
		t.Fatalf("code cache=%d, want 8MiB", cfg.CodeCacheSizeBytes)
	}

	ctx = makeDBFlagSet(t, []string{"--state.code.cache", "0"})
	cfg, err = makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("disable: %v", err)
	}
	if cfg.CodeCacheSizeBytes != 0 {
		t.Fatalf("disabled code cache=%d, want 0", cfg.CodeCacheSizeBytes)
	}
}

func TestMakeStateDatabaseConfigStoragePreimages(t *testing.T) {
	ctx := makeDBFlagSet(t, nil)
	cfg, err := makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if cfg.RecordStoragePreimages || cfg.StoragePreimageCacheSizeBytes != 0 {
		t.Fatalf("defaults: record=%v cache=%d, want false/0", cfg.RecordStoragePreimages, cfg.StoragePreimageCacheSizeBytes)
	}

	ctx = makeDBFlagSet(t, []string{"--state.storage-preimages"})
	cfg, err = makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("enabled default cache: %v", err)
	}
	if !cfg.RecordStoragePreimages || cfg.StoragePreimageCacheSizeBytes != state.DefaultStoragePreimageCacheSizeBytes {
		t.Fatalf("enabled default: record=%v cache=%d, want true/%d", cfg.RecordStoragePreimages, cfg.StoragePreimageCacheSizeBytes, state.DefaultStoragePreimageCacheSizeBytes)
	}

	ctx = makeDBFlagSet(t, []string{"--state.storage-preimages", "--state.storage-preimages.cache", "64"})
	cfg, err = makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("enabled 64MiB cache: %v", err)
	}
	if !cfg.RecordStoragePreimages || cfg.StoragePreimageCacheSizeBytes != 64*1024*1024 {
		t.Fatalf("enabled 64MiB: record=%v cache=%d, want true/64MiB", cfg.RecordStoragePreimages, cfg.StoragePreimageCacheSizeBytes)
	}

	ctx = makeDBFlagSet(t, []string{"--state.storage-preimages", "--state.storage-preimages.cache", "0"})
	cfg, err = makeStateDatabaseConfig(ctx)
	if err != nil {
		t.Fatalf("enabled zero cache: %v", err)
	}
	if !cfg.RecordStoragePreimages || cfg.StoragePreimageCacheSizeBytes != state.DisableStoragePreimageCache {
		t.Fatalf("enabled zero cache: record=%v cache=%d, want true/%d", cfg.RecordStoragePreimages, cfg.StoragePreimageCacheSizeBytes, state.DisableStoragePreimageCache)
	}

	ctx = makeDBFlagSet(t, []string{"--state.storage-preimages.cache", "-1"})
	if _, err := makeStateDatabaseConfig(ctx); err == nil {
		t.Fatal("expected negative --state.storage-preimages.cache to fail")
	}
}
