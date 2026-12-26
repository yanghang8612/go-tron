package main

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/urfave/cli/v2"
)

var historyStoreFlag = &cli.StringFlag{
	Name:  "history.store",
	Usage: "Independent history database directory (default: datadir/gtron/history)",
}

func directHistoryPath(ctx *cli.Context, datadir string) string {
	if path := ctx.String(historyStoreFlag.Name); path != "" {
		return path
	}
	return filepath.Join(filepath.Dir(chainDataDir(datadir)), "history")
}

// Startup reads two format bits, not a history inventory or semantic proof.
// Pre-v1.0 single-DB stores must be migrated with archive/pre-v1-legacy-cleanup
// or resynced cleanly before this path runs.
func openDirectHistoryRuntime(ctx *cli.Context, datadir, hotPath string, cache, handles int, tune rawdb.PebbleOptions) (*rawdb.DirectHistoryStore, string, error) {
	path := directHistoryPath(ctx, datadir)
	if err := rawdb.ValidateHistoryStagingPaths(hotPath, path, snapshotDir(ctx, datadir)); err != nil {
		return nil, "", err
	}
	hotCache, historyCache, err := directHistoryRuntimeCacheSplit(cache)
	if err != nil {
		return nil, "", err
	}
	hot, err := rawdb.NewPebbleDBWithOptions(hotPath, hotCache, handles, tune)
	if err != nil {
		return nil, "", err
	}
	marked, err := rawdb.DirectHistoryLayoutInitialized(hot)
	if err != nil {
		hot.Close()
		return nil, "", err
	}
	if !marked {
		_, hasHead, readErr := rawdb.ReadHeadBlockHashStrict(hot)
		if readErr != nil || hasHead {
			hot.Close()
			return nil, "", errors.Join(errors.New("existing single-DB layout requires pre-v1.0 migration (archive/pre-v1-legacy-cleanup) or clean resync before startup"), readErr)
		}
		if err := rawdb.CheckNoLegacyStateChangePostingV3(hot); err != nil {
			hot.Close()
			return nil, "", err
		}
	}
	history, err := rawdb.NewDirectHistoryPebbleDB(path, historyCache, max(32, handles/8), false)
	if err != nil {
		hot.Close()
		return nil, "", fmt.Errorf("open history database: %w", err)
	}
	historyMarked, err := rawdb.DirectHistoryLayoutInitialized(history)
	if err == nil {
		err = rawdb.EnsureDirectHistoryPair(hot, history, !marked)
	}
	if err == nil && marked && !historyMarked {
		err = errors.New("configured history database is missing its format marker")
	}
	if err == nil && !marked {
		err = rawdb.MarkDirectHistoryLayout(history)
		if err == nil {
			err = history.SyncKeyValue()
		}
		if err == nil {
			err = rawdb.MarkDirectHistoryLayout(hot)
		}
		if err == nil {
			err = hot.SyncKeyValue()
		}
	}
	if err != nil {
		history.Close()
		hot.Close()
		return nil, "", err
	}
	dhs := rawdb.NewDirectHistoryStore(hot, history)
	_, _ = rawdb.EnablePersistentSidecars(dhs, rawdb.ProductionPersistentSidecarOptions())
	return dhs, path, nil
}

func directHistoryRuntimeCacheSplit(total int) (hot, history int, err error) {
	if total < 32 {
		return 0, 0, errors.New("direct history requires --db.cache >= 32 MiB")
	}
	history = total / 8
	if history < 16 {
		history = 16
	}
	if history > 512 {
		history = 512
	}
	return total - history, history, nil
}
