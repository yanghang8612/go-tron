package snapshots

import (
	"bytes"
	"strings"
	"testing"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/maintenance"
)

func TestHistoryLoadBudgetFlapThrottleAndReadableFields(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	r := &Runner{}
	base := time.Now()
	// Seed initial recovering state (level 2) from healthy sample.
	healthy := func(ts time.Time) maintenance.StoragePressure {
		return maintenance.StoragePressure{
			Available:             true,
			SampledAt:             ts,
			L0Sublevels:           2,
			L0CompactionThreshold: 10,
			L0StopWritesThreshold: 40,
			CompactionDebt:        16 << 20,
			DeviceAvailable:       true,
			DeviceSampledAt:       ts,
			DeviceAwait:           2 * time.Millisecond,
		}
	}
	pressured := func(ts time.Time) maintenance.StoragePressure {
		p := healthy(ts)
		p.L0Sublevels = 20 // >= 2x L0CompactionThreshold (soft L0 pressure, below hard stop-writes 40)
		p.CompactionDebt = 512 << 20
		return p
	}

	// 0 -> 2 (unknown -> recovering) logs immediately at Info.
	r.refreshHistoryLoadFromProbe(base, func() maintenance.StoragePressure { return healthy(base) })
	out0 := buf.String()
	for _, want := range []string{`msg="Storage budget changed"`, "tier=recovering", "duty=", "l0=2", "debt="} {
		if !strings.Contains(out0, want) {
			t.Errorf("missing %q in initial budget log:\n%s", want, out0)
		}
	}

	// Rapid 2 -> 1 -> 2 -> 1 -> 2 flips within 1 minute:
	// - Entering pressure (2 -> 1) ALWAYS logs immediately at Info (never stale "recovering").
	// - First 1 -> 2 recovery emits at Info; subsequent 1 -> 2 recoveries inside 1m are throttled.
	buf.Reset()
	t1 := base.Add(10 * time.Second)
	r.refreshHistoryLoadFromProbe(t1, func() maintenance.StoragePressure { return pressured(t1) })
	if got := strings.Count(buf.String(), "tier=pressured"); got != 1 {
		t.Fatalf("first 2->1 flip pressured count = %d, want 1:\n%s", got, buf.String())
	}
	if !strings.Contains(buf.String(), "reason=") {
		t.Errorf("expected reason= on pressured transition:\n%s", buf.String())
	}

	// First 1 -> 2 recovery emits immediately at Info.
	buf.Reset()
	t2a := base.Add(16 * time.Second)
	r.refreshHistoryLoadFromProbe(t2a, func() maintenance.StoragePressure { return healthy(t2a) })
	t2b := base.Add(22 * time.Second)
	r.refreshHistoryLoadFromProbe(t2b, func() maintenance.StoragePressure { return healthy(t2b) })
	if !strings.Contains(buf.String(), "tier=recovering") {
		t.Fatalf("first 1->2 recovery should log at Info:\n%s", buf.String())
	}

	// Drop back to tier 1 MUST still log at Info; second 1 -> 2 within 1m is suppressed.
	buf.Reset()
	t3 := base.Add(28 * time.Second)
	r.refreshHistoryLoadFromProbe(t3, func() maintenance.StoragePressure { return pressured(t3) })
	if !strings.Contains(buf.String(), "tier=pressured") {
		t.Fatalf("re-entering pressure must never be throttled at Info:\n%s", buf.String())
	}
	buf.Reset()
	t3a := base.Add(34 * time.Second)
	r.refreshHistoryLoadFromProbe(t3a, func() maintenance.StoragePressure { return healthy(t3a) })
	t3b := base.Add(40 * time.Second)
	r.refreshHistoryLoadFromProbe(t3b, func() maintenance.StoragePressure { return healthy(t3b) })
	if buf.Len() != 0 {
		t.Fatalf("expected rapid second 1->2 recovery within 1m to be suppressed, got:\n%s", buf.String())
	}

	// Drop to pressure again, then recover after 1m window reopens -> logs suppressed=1.
	t4 := base.Add(46 * time.Second)
	r.refreshHistoryLoadFromProbe(t4, func() maintenance.StoragePressure { return pressured(t4) })
	buf.Reset()
	t5a := t2b.Add(62 * time.Second)
	r.refreshHistoryLoadFromProbe(t5a, func() maintenance.StoragePressure { return healthy(t5a) })
	t5b := t2b.Add(68 * time.Second)
	r.refreshHistoryLoadFromProbe(t5b, func() maintenance.StoragePressure { return healthy(t5b) })
	out5 := buf.String()
	if !strings.Contains(out5, "tier=recovering") || !strings.Contains(out5, "suppressed=1") {
		t.Fatalf("expected post-window recovery with suppressed=1, got:\n%s", out5)
	}
}
