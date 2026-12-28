package main

import (
	"encoding/json"
	"fmt"

	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/urfave/cli/v2"
)

func dbInspectPebbleCompressionCommand() *cli.Command {
	return &cli.Command{
		Name:        "inspect-pebble-compression",
		Usage:       "Inspect Pebble SSTable compression codecs and data-block sizes by level (read-only)",
		Description: "Opens chaindata (or history) read-only while gtron is stopped and prints a JSON summary of SSTable compression codecs, block sizes, and legacy non-ZSTD / small-block L6 footprint.",
		Flags: []cli.Flag{
			dataDirFlag,
			dbCacheFlag,
			dbHandlesFlag,
			&cli.StringFlag{
				Name:  "db.target",
				Value: "chaindata",
				Usage: "Target Pebble database inside datadir (chaindata)",
			},
			&cli.Uint64Flag{
				Name:  "db.small-block-cutoff",
				Value: pebbledb.DefaultSmallBlockCutoffBytes,
				Usage: "Average raw data-block size cutoff in bytes for classifying legacy 4 KiB SSTables",
			},
		},
		Action: dbInspectPebbleCompressionCmd,
	}
}

func dbCompactL6Command() *cli.Command {
	return &cli.Command{
		Name:        "compact-l6",
		Usage:       "Offline recompress legacy non-ZSTD or 4 KiB L6 SSTables into 16 KiB ZstdBetter format",
		Description: "Opens chaindata (or history) offline with automatic compactions disabled (stop gtron first) and compacts only L6 SSTables using legacy Snappy or <8 KiB data blocks.",
		Flags: []cli.Flag{
			dataDirFlag,
			dbCacheFlag,
			dbHandlesFlag,
			&cli.StringFlag{
				Name:  "db.target",
				Value: "chaindata",
				Usage: "Target Pebble database inside datadir (chaindata)",
			},
			&cli.BoolFlag{
				Name:  "db.include-small-blocks",
				Value: true,
				Usage: "Also recompact L6 ZSTD SSTables whose average raw block size is below --db.small-block-cutoff",
			},
			&cli.Uint64Flag{
				Name:  "db.small-block-cutoff",
				Value: pebbledb.DefaultSmallBlockCutoffBytes,
				Usage: "Average raw data-block size cutoff in bytes for classifying legacy small-block SSTables",
			},
			&cli.Uint64Flag{
				Name:  "db.max-batch-mib",
				Value: 4096,
				Usage: "Maximum contiguous L6 bytes per Pebble Compact call in MiB",
			},
			&cli.BoolFlag{
				Name:  "dry-run",
				Usage: "Report target legacy L6 SSTables and ranges without mutating the database",
			},
		},
		Action: dbCompactL6Cmd,
	}
}

func resolvePebbleTargetPath(ctx *cli.Context, target string) (string, int, error) {
	dataDir := ctx.String("datadir")
	switch target {
	case "", "chaindata":
		return chainDataDir(dataDir), 5, nil
	case "history":
		return "", 0, fmt.Errorf("unsupported --db.target %q: history/ Pebble is retired in the greenfield archive-journal layout (use chaindata)", target)
	default:
		return "", 0, fmt.Errorf("unsupported --db.target %q (want chaindata)", target)
	}
}

func dbInspectPebbleCompressionCmd(ctx *cli.Context) error {
	path, minZstd, err := resolvePebbleTargetPath(ctx, ctx.String("db.target"))
	if err != nil {
		return err
	}
	if err := ensureGreenfieldNoLegacyHistoryDir(path); err != nil {
		return err
	}
	cache, handles, err := resolveOfflineDBCacheHandles(ctx)
	if err != nil {
		return err
	}
	opts := pebbledb.DefaultOptions()
	opts.MinZstdLevel = minZstd
	opts.DisableAutomaticCompactions = true
	db, err := pebbledb.New(path, cache, handles, "inspect-compression/", true, opts)
	if err != nil {
		return fmt.Errorf("open %q read-only (stop gtron first): %w", path, err)
	}
	defer db.Close()
	if err := ensureGreenfieldChaindataMetadata(db); err != nil {
		return err
	}

	report, err := db.InspectSSTCompression(ctx.Uint64("db.small-block-cutoff"))
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(raw))
	return nil
}

func dbCompactL6Cmd(ctx *cli.Context) error {
	path, minZstd, err := resolvePebbleTargetPath(ctx, ctx.String("db.target"))
	if err != nil {
		return err
	}
	if err := ensureGreenfieldNoLegacyHistoryDir(path); err != nil {
		return err
	}
	cache, handles, err := resolveOfflineDBCacheHandles(ctx)
	if err != nil {
		return err
	}
	opts := pebbledb.DefaultOptions()
	opts.MinZstdLevel = minZstd
	opts.DisableAutomaticCompactions = true
	opts.MaxConcurrentCompactions = 1
	opts.ErrorIfNotExists = true
	if ctx.String("db.target") == "" || ctx.String("db.target") == "chaindata" {
		opts.EnableL6Filter = true
	}
	readonly := ctx.Bool("dry-run")
	db, err := pebbledb.New(path, cache, handles, "compact-l6/", readonly, opts)
	if err != nil {
		return fmt.Errorf("open %q (stop gtron first): %w", path, err)
	}
	defer db.Close()
	if err := ensureGreenfieldChaindataMetadata(db); err != nil {
		return err
	}

	res, err := db.CompactLegacyL6SSTs(ctx.Context, pebbledb.LegacyL6CompactOptions{
		IncludeSmallBlocks: ctx.Bool("db.include-small-blocks"),
		SmallBlockCutoff:   ctx.Uint64("db.small-block-cutoff"),
		MaxBatchBytes:      ctx.Uint64("db.max-batch-mib") << 20,
		DryRun:             readonly,
	})
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(raw))
	return nil
}
