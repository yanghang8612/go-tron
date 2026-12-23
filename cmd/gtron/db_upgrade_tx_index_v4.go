package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/urfave/cli/v2"
)

var (
	dbUpgradeTxIndexV4WorkersFlag = &cli.IntFlag{
		Name:  "workers",
		Usage: "Number of concurrent run upgrade workers",
		Value: 4,
	}
	dbUpgradeTxIndexV4YesFlag = &cli.BoolFlag{
		Name:  "yes",
		Usage: "Confirm in-place upgrade of legacy tx-index runs to V4",
	}
	dbUpgradeTxIndexV4DryRunFlag = &cli.BoolFlag{
		Name:  "dry-run",
		Usage: "Inspect manifest and report legacy runs without modifying disk",
	}
	dbUpgradeTxIndexV4JSONFlag = &cli.BoolFlag{
		Name:  "json",
		Usage: "Write the upgrade summary as JSON",
	}
)

type txIndexV4UpgradeOutput struct {
	AncientPath       string                                            `json:"ancient_path"`
	DryRun            bool                                              `json:"dry_run"`
	Workers           int                                               `json:"workers"`
	TotalRuns         int                                               `json:"total_runs"`
	AlreadyV4Runs     int                                               `json:"already_v4_runs"`
	CandidateRuns     int                                               `json:"candidate_runs"`
	UpgradedRuns      int                                               `json:"upgraded_runs"`
	TotalRowsUpgraded uint64                                            `json:"total_rows_upgraded"`
	BytesBefore       uint64                                            `json:"bytes_before"`
	BytesAfter        uint64                                            `json:"bytes_after"`
	ReclaimedBytes    uint64                                            `json:"reclaimed_bytes"`
	ElapsedSeconds    float64                                           `json:"elapsed_seconds"`
	Runs              []rawdbfreezer.TransactionIndexV4UpgradeRunResult `json:"runs"`
}

func dbUpgradeTxIndexV4Command() *cli.Command {
	return &cli.Command{
		Name:        "upgrade-tx-index-v4",
		Usage:       "Upgrade legacy V1/V2/V3 ancient tx-index runs in-place to V4",
		Description: "The node using this datadir must be stopped. Legacy runs listed in ancient/tx-index/manifest.json are streamed bucket-by-bucket into verified V4 Elias-Fano temp files, fsynced, and atomically renamed into place while holding ancient/FLOCK. Interrupted runs are safe to resume.",
		Flags: []cli.Flag{
			dataDirFlag,
			dbUpgradeTxIndexV4WorkersFlag,
			dbUpgradeTxIndexV4YesFlag,
			dbUpgradeTxIndexV4DryRunFlag,
			dbUpgradeTxIndexV4JSONFlag,
		},
		Action: dbUpgradeTxIndexV4Cmd,
	}
}

func dbUpgradeTxIndexV4Cmd(ctx *cli.Context) error {
	workers := ctx.Int("workers")
	if workers <= 0 {
		return fmt.Errorf("--workers must be >= 1")
	}
	dryRun := ctx.Bool("dry-run")
	if !dryRun && !ctx.Bool("yes") {
		return fmt.Errorf("refusing to upgrade tx-index runs to V4 without --yes; stop gtron and rerun with --yes (or pass --dry-run to inspect)")
	}
	ancientPath := ancientDataDir(ctx.String("datadir"))
	if info, err := os.Stat(ancientPath); err != nil {
		return fmt.Errorf("stat ancient %q: %w", ancientPath, err)
	} else if !info.IsDir() {
		return fmt.Errorf("ancient path %q is not a directory", ancientPath)
	}

	errWriter := ctx.App.ErrWriter
	if errWriter == nil {
		errWriter = os.Stderr
	}
	opts := rawdbfreezer.TransactionIndexV4UpgradeOptions{
		Workers: workers,
		DryRun:  dryRun,
	}
	if !dryRun {
		opts.Progress = func(p rawdbfreezer.TransactionIndexV4UpgradeProgress) {
			fmt.Fprintf(errWriter, "upgraded tx-index run %d/%d file=%s v%d->v4 rows=%d size=%s->%s elapsed=%s\n",
				p.Completed, p.Total, p.File, p.FromVersion, p.Rows,
				formatIEC(p.BytesBefore), formatIEC(p.BytesAfter), p.Elapsed.Round(time.Millisecond))
		}
	}

	result, err := rawdbfreezer.UpgradeTransactionIndexRunsV4Context(ctx.Context, ancientPath, opts)
	if err != nil {
		return err
	}

	output := txIndexV4UpgradeOutput{
		AncientPath:       result.AncientDir,
		DryRun:            result.DryRun,
		Workers:           workers,
		TotalRuns:         result.TotalRuns,
		AlreadyV4Runs:     result.AlreadyV4Runs,
		CandidateRuns:     result.CandidateRuns,
		UpgradedRuns:      result.UpgradedRuns,
		TotalRowsUpgraded: result.TotalRowsUpgraded,
		BytesBefore:       result.BytesBefore,
		BytesAfter:        result.BytesAfter,
		ReclaimedBytes:    result.ReclaimedBytes,
		ElapsedSeconds:    result.Elapsed.Seconds(),
		Runs:              result.Runs,
	}
	writer := ctx.App.Writer
	if writer == nil {
		writer = os.Stdout
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(writer)
		encoder.SetIndent("", "  ")
		return encoder.Encode(output)
	}
	if output.DryRun {
		fmt.Fprintf(writer, "Transaction index V4 upgrade dry-run: total=%d alreadyV4=%d candidates=%d candidateBytes=%s.\n",
			output.TotalRuns, output.AlreadyV4Runs, output.CandidateRuns, formatIEC(output.BytesBefore))
		return nil
	}
	fmt.Fprintf(writer, "Transaction index V4 upgrade complete: total=%d alreadyV4=%d upgraded=%d rows=%d bytes=%s->%s reclaimed=%s elapsed=%s.\n",
		output.TotalRuns, output.AlreadyV4Runs, output.UpgradedRuns, output.TotalRowsUpgraded,
		formatIEC(output.BytesBefore), formatIEC(output.BytesAfter), formatIEC(output.ReclaimedBytes),
		result.Elapsed.Round(time.Millisecond))
	return nil
}
