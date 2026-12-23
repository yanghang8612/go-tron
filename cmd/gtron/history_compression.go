package main

import (
	"fmt"
	"os"

	"github.com/urfave/cli/v2"
)

// Configure once before opening stores/starting any node lifecycle. Individual
// builders select an explicit per-build format; they never temporarily mutate
// the environment around a concurrent build or merge.
func applyRuntimeHistoryCompression(ctx *cli.Context) (string, error) {
	format := ctx.String(historyCompressionFormatFlag.Name)
	if format == "" {
		format = "auto"
	}
	switch format {
	case "auto", "auto-columns", "1", "2", "3", "4", "5", "7":
	default:
		return "", fmt.Errorf("invalid history.compression-format %q (want auto, auto-columns, 1, 2, 3, 4, 5 or 7)", format)
	}
	if err := os.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", format); err != nil {
		return "", err
	}
	return format, nil
}
