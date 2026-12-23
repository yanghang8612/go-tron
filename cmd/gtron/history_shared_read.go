package main

import (
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/urfave/cli/v2"
)

func runtimeHistorySharedReadOptions(ctx *cli.Context) (snapshots.HistoryReadOptions, error) {
	opts := snapshots.HistoryReadOptions{Workers: ctx.Int(historySharedReadWorkersFlag.Name), ChunkCache: ctx.Bool(historySharedChunkCacheFlag.Name)}
	return opts, opts.Validate()
}
