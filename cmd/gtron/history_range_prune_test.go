package main

import (
	"flag"
	"testing"

	"github.com/urfave/cli/v2"
)

func makePruneOptionContext(t *testing.T, args []string) *cli.Context {
	t.Helper()
	app := cli.NewApp()
	app.Flags = []cli.Flag{prunePostingFlag, pruneHistoryRangeFlag, pruneHistoryRangeQueueFlag}
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	for _, f := range app.Flags {
		if err := f.Apply(fs); err != nil {
			t.Fatalf("apply flag: %v", err)
		}
	}
	if err := fs.Parse(args); err != nil {
		t.Fatalf("parse args %v: %v", args, err)
	}
	return cli.NewContext(app, fs, nil)
}

func TestHistoryRangePruneEnabled(t *testing.T) {
	for _, tc := range []struct {
		value         string
		want, invalid bool
	}{{"", false, false}, {"0", false, false}, {"1", true, false}, {"true", false, true}, {" 1", false, true}, {"2", false, true}} {
		t.Run(tc.value, func(t *testing.T) {
			got, err := historyRangePruneEnabled(tc.value)
			if got != tc.want || (err != nil) != tc.invalid {
				t.Fatalf("enabled(%q) = %v, %v", tc.value, got, err)
			}
		})
	}
}

func TestHistoryRangeQueueRequiresExplicitRangeOptIn(t *testing.T) {
	for _, tc := range []struct {
		value                 string
		ranges, want, invalid bool
	}{{"", false, false, false}, {"0", false, false, false}, {"1", false, false, true},
		{"1", true, true, false}, {"0", true, false, false}, {"true", true, false, true}, {" 1", true, false, true}} {
		got, err := historyRangeQueueEnabled(tc.value, tc.ranges)
		if got != tc.want || (err != nil) != tc.invalid {
			t.Fatalf("queue(%q, ranges=%v) = %v, %v", tc.value, tc.ranges, got, err)
		}
	}
}

func TestResolvePostingAndHistoryRangePrunePrecedence(t *testing.T) {
	// Default follows history-enabled state (true across full/blocks/minimal/snap/archive, false when disabled).
	ctxDefault := makePruneOptionContext(t, nil)
	if v, exp, err := resolvePostingPruneOption(ctxDefault, "", false, true); err != nil || !v || exp {
		t.Fatalf("default enabled posting = (%v,%v,%v), want (true,false,nil)", v, exp, err)
	}
	if v, exp, err := resolvePostingPruneOption(ctxDefault, "", false, false); err != nil || v || exp {
		t.Fatalf("default disabled posting = (%v,%v,%v), want (false,false,nil)", v, exp, err)
	}
	if v, exp, err := resolveHistoryRangePruneOption(ctxDefault, "", false, true); err != nil || !v || exp {
		t.Fatalf("default enabled range = (%v,%v,%v), want (true,false,nil)", v, exp, err)
	}

	// Env var overrides default.
	if v, exp, err := resolvePostingPruneOption(ctxDefault, "0", true, true); err != nil || v || !exp {
		t.Fatalf("env=0 posting = (%v,%v,%v), want (false,true,nil)", v, exp, err)
	}
	if v, exp, err := resolveHistoryRangePruneOption(ctxDefault, "0", true, true); err != nil || v || !exp {
		t.Fatalf("env=0 range = (%v,%v,%v), want (false,true,nil)", v, exp, err)
	}

	// Explicit CLI flag overrides env var.
	ctxOptOut := makePruneOptionContext(t, []string{"--prune.posting=false", "--prune.history-range=false"})
	if v, exp, err := resolvePostingPruneOption(ctxOptOut, "1", true, true); err != nil || v || !exp {
		t.Fatalf("flag=false over env=1 posting = (%v,%v,%v), want (false,true,nil)", v, exp, err)
	}
	if v, exp, err := resolveHistoryRangePruneOption(ctxOptOut, "1", true, true); err != nil || v || !exp {
		t.Fatalf("flag=false over env=1 range = (%v,%v,%v), want (false,true,nil)", v, exp, err)
	}

	// Queue flag requires range prune enabled.
	ctxQueue := makePruneOptionContext(t, []string{"--prune.history-range-queue=true"})
	if _, _, err := resolveHistoryRangeQueueOption(ctxQueue, "", false, false); err == nil {
		t.Fatal("--prune.history-range-queue=true without range prune must fail")
	}
	if v, exp, err := resolveHistoryRangeQueueOption(ctxQueue, "", false, true); err != nil || !v || !exp {
		t.Fatalf("queue=true with range=true = (%v,%v,%v), want (true,true,nil)", v, exp, err)
	}
}
