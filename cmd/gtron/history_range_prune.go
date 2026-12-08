package main

import (
	"fmt"

	"github.com/urfave/cli/v2"
)

func historyRangePruneEnabled(value string) (bool, error) {
	switch value {
	case "", "0":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("GTRON_HISTORY_RANGE_PRUNE must be 0 or 1")
	}
}

func historyRangeQueueEnabled(value string, rangeEnabled bool) (bool, error) {
	switch value {
	case "", "0":
		return false, nil
	case "1":
		if !rangeEnabled {
			return false, fmt.Errorf("GTRON_HISTORY_RANGE_QUEUE requires GTRON_HISTORY_RANGE_PRUNE=1")
		}
		return true, nil
	default:
		return false, fmt.Errorf("GTRON_HISTORY_RANGE_QUEUE must be 0 or 1")
	}
}

// resolveHistoryRangePruneOption resolves Pebble DeleteRange batching for hot
// history pruning with precedence: explicit --prune.history-range flag >
// explicit GTRON_HISTORY_RANGE_PRUNE env var > defaultEnabled.
func resolveHistoryRangePruneOption(ctx *cli.Context, envVal string, envSet bool, defaultEnabled bool) (enabled bool, explicit bool, err error) {
	if ctx != nil && ctx.IsSet(pruneHistoryRangeFlag.Name) {
		return ctx.Bool(pruneHistoryRangeFlag.Name), true, nil
	}
	if envSet && envVal != "" {
		v, err := historyRangePruneEnabled(envVal)
		return v, true, err
	}
	return defaultEnabled, false, nil
}

// resolveHistoryRangeQueueOption resolves bounded queued chain-lock acquisition
// for history range pruning with precedence: explicit --prune.history-range-queue
// flag > explicit GTRON_HISTORY_RANGE_QUEUE env var > false.
func resolveHistoryRangeQueueOption(ctx *cli.Context, envVal string, envSet bool, rangeEnabled bool) (enabled bool, explicit bool, err error) {
	if ctx != nil && ctx.IsSet(pruneHistoryRangeQueueFlag.Name) {
		v := ctx.Bool(pruneHistoryRangeQueueFlag.Name)
		if v && !rangeEnabled {
			return false, true, fmt.Errorf("--%s requires --%s", pruneHistoryRangeQueueFlag.Name, pruneHistoryRangeFlag.Name)
		}
		return v, true, nil
	}
	if envSet && envVal != "" {
		v, err := historyRangeQueueEnabled(envVal, rangeEnabled)
		return v, true, err
	}
	return false, false, nil
}
