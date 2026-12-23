package main

import (
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/urfave/cli/v2"
)

func runtimeHistoryCatchupMode(ctx *cli.Context) (snapshots.HistoryCatchupMode, error) {
	return snapshots.ParseHistoryCatchupMode(ctx.String(historyCatchupModeFlag.Name))
}
