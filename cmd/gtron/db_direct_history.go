package main

import (
	"encoding/json"

	"github.com/urfave/cli/v2"
)

func dbDirectHistoryCapabilityCommand() *cli.Command {
	return &cli.Command{Name: "direct-history-capability", Action: func(ctx *cli.Context) error {
		return json.NewEncoder(ctx.App.Writer).Encode(map[string]any{"direct_history": true, "format_version": 1})
	}}
}
