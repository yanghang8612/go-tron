package pebbledb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
)

func TestWriteStallActiveAndDeferredRecoveryLogging(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	db := &Database{
		log:       pebbleLog.With("db", "chaindata"),
		namespace: "test/pebble/",
	}
	db.onWriteStallBegin(pebble.WriteStallBeginInfo{Reason: "L0 file count limit exceeded"})
	if !db.writeStalled.Load() {
		t.Fatal("expected writeStalled=true after onWriteStallBegin")
	}

	// Simulate meter() emitting the active stall warning outside DB.mu.
	lastReport := time.Now().Add(-2 * degradationWarnInterval)
	time.Sleep(5 * time.Millisecond)
	db.emitWriteStallLogs(time.Now(), 12, 256<<20, &lastReport, true)
	activeOut := buf.String()
	for _, want := range []string{`msg="Write stall active"`, "db=chaindata", "reason=L0", "l0=12", "debt=", "stalledFor="} {
		if !strings.Contains(activeOut, want) {
			t.Errorf("missing %q in active stall log:\n%s", want, activeOut)
		}
	}

	// onWriteStallEnd must NOT emit synchronously (DB.mu is held by Pebble).
	buf.Reset()
	time.Sleep(5 * time.Millisecond)
	db.onWriteStallEnd()
	if db.writeStalled.Load() {
		t.Fatal("expected writeStalled=false after onWriteStallEnd")
	}
	if buf.Len() != 0 {
		t.Fatalf("onWriteStallEnd must not log synchronously under DB.mu, got:\n%s", buf.String())
	}

	// Next meter() tick drains the deferred recovery log cleanly.
	db.emitWriteStallLogs(time.Now(), 4, 0, &lastReport, true)
	recOut := buf.String()
	for _, want := range []string{`msg="Write stall recovered"`, "db=chaindata", "reason=L0", "stalledFor="} {
		if !strings.Contains(recOut, want) {
			t.Errorf("missing %q in deferred recovery log:\n%s", want, recOut)
		}
	}
}

func TestWriteStallRaceBetweenEndAndMeterProducesNoBogusUnknownWarning(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	db := &Database{
		log:       pebbleLog.With("db", "chaindata"),
		namespace: "test/pebble/",
	}
	// Simulate meter() observing writeStalled=true right before onWriteStallEnd clears start/reason.
	db.writeStalled.Store(true)
	lastReport := time.Now().Add(-2 * degradationWarnInterval)
	db.emitWriteStallLogs(time.Now(), 10, 64<<20, &lastReport, true)
	if buf.Len() != 0 {
		t.Fatalf("expected no warning when writeDelayStartTime is zero, got:\n%s", buf.String())
	}
	db.writeDelayMu.Lock()
	warned := db.writeStallWarned
	db.writeDelayMu.Unlock()
	if warned {
		t.Fatal("writeStallWarned must remain false when active warning was skipped")
	}
}
