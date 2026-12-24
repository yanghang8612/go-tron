// Copyright 2021 The go-ethereum Authors
// Copyright 2026 The go-tron Authors
//
// SPDX-License-Identifier: LGPL-3.0-or-later

package freezer

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/metrics"
)

var testTables = map[string]TableConfig{
	"raw": {NoSnappy: true},
	"cmp": {NoSnappy: false},
}

var prunableTestTables = map[string]TableConfig{
	"raw": {NoSnappy: true, Prunable: true},
	"cmp": {NoSnappy: false, Prunable: true},
}

func getChunk(size int, seed int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i + seed) % 251)
	}
	return out
}

func newTestFreezer(t *testing.T) *Freezer {
	t.Helper()
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, testTables)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func TestFreezerModifyAndRead(t *testing.T) {
	t.Parallel()
	f := newTestFreezer(t)

	var (
		rawVals [][]byte
		cmpVals [][]byte
	)
	for i := 0; i < 50; i++ {
		rawVals = append(rawVals, getChunk(256, i))
		cmpVals = append(cmpVals, []byte("compressible payload payload payload payload payload payload"))
	}

	written, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for i := range rawVals {
			if err := op.AppendRaw("raw", uint64(i), rawVals[i]); err != nil {
				return err
			}
			if err := op.AppendRaw("cmp", uint64(i), cmpVals[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ModifyAncients: %v", err)
	}
	if written <= 0 {
		t.Fatalf("non-positive written bytes: %d", written)
	}

	for kind, want := range map[string][][]byte{"raw": rawVals, "cmp": cmpVals} {
		count, err := f.AncientCount(kind)
		if err != nil {
			t.Fatalf("AncientCount(%s): %v", kind, err)
		}
		if count != uint64(len(want)) {
			t.Fatalf("%s count: want %d, got %d", kind, len(want), count)
		}
		for i, exp := range want {
			got, err := f.Ancient(kind, uint64(i))
			if err != nil {
				t.Fatalf("%s[%d]: %v", kind, i, err)
			}
			if !bytes.Equal(got, exp) {
				t.Fatalf("%s[%d]: %x != %x", kind, i, got, exp)
			}
		}
		ok, err := f.HasAncient(kind, uint64(len(want)))
		if err != nil {
			t.Fatalf("HasAncient(%s, head): %v", kind, err)
		}
		if ok {
			t.Fatalf("HasAncient(%s, %d) at head returned true", kind, len(want))
		}
		ok, err = f.HasAncient(kind, uint64(len(want)-1))
		if err != nil {
			t.Fatalf("HasAncient(%s, head-1): %v", kind, err)
		}
		if !ok {
			t.Fatalf("HasAncient(%s, %d) at head-1 returned false", kind, len(want)-1)
		}
	}

	if _, err := f.Ancient("raw", uint64(len(rawVals))); !errors.Is(err, ErrOutOfBounds) {
		t.Fatalf("expected ErrOutOfBounds, got %v", err)
	}
	if _, err := f.Ancient("nope", 0); !errors.Is(err, ErrUnknownTable) {
		t.Fatalf("expected ErrUnknownTable, got %v", err)
	}
}

func TestFreezerModifyRollback(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	tables := map[string]TableConfig{"raw": {NoSnappy: true}}
	f, err := NewFreezer(dir, "", false, 2049, tables)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}

	theErr := errors.New("intentional rollback")
	_, err = f.ModifyAncients(func(op AncientWriteOp) error {
		if err := op.AppendRaw("raw", 0, make([]byte, 2048)); err != nil {
			return err
		}
		if err := op.AppendRaw("raw", 1, make([]byte, 2048)); err != nil {
			return err
		}
		if err := op.AppendRaw("raw", 2, make([]byte, 2048)); err != nil {
			return err
		}
		return theErr
	})
	if !errors.Is(err, theErr) {
		t.Fatalf("ModifyAncients returned %v, want %v", err, theErr)
	}
	if got, _ := f.AncientCount("raw"); got != 0 {
		t.Fatalf("count after rollback: want 0, got %d", got)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	f2, err := NewFreezer(dir, "", false, 2049, tables)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = f2.Close() })
	if got, _ := f2.AncientCount("raw"); got != 0 {
		t.Fatalf("reopen count after rollback: want 0, got %d", got)
	}
}

func TestFreezerTruncateHeadRejectsImmutableV2Coverage(t *testing.T) {
	t.Parallel()
	f := newTestFreezer(t)

	const N = 64
	_, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for i := uint64(0); i < N; i++ {
			if err := op.AppendRaw("raw", i, getChunk(128, int(i))); err != nil {
				return err
			}
			if err := op.AppendRaw("cmp", i, getChunk(128, int(i))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("modify: %v", err)
	}

	if old, err := f.TruncateHead(N); err != nil || old != N {
		t.Fatalf("TruncateHead(N) = (%d, %v), want (%d, nil)", old, err, N)
	}
	if old, err := f.TruncateHead(N + 5); err != nil || old != N {
		t.Fatalf("TruncateHead(N+5) = (%d, %v), want (%d, nil)", old, err, N)
	}
	if _, err := f.TruncateHead(10); err == nil || !strings.Contains(err.Error(), "below immutable V2 coverage") {
		t.Fatalf("TruncateHead(10) err = %v, want below immutable V2 coverage", err)
	}
}

func TestFreezerStatsExposeTailBounds(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 50, prunableTestTables)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })

	const split, N = 7, 10
	appendRange := func(from, to uint64) {
		t.Helper()
		_, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for i := from; i < to; i++ {
				if err := op.AppendRaw("raw", i, getChunk(15, int(i))); err != nil {
					return err
				}
				if err := op.AppendRaw("cmp", i, getChunk(15, int(i))); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("modify [%d,%d): %v", from, to, err)
		}
	}
	appendRange(0, split)
	appendRange(split, N)

	stats, err := f.Stats()
	if err != nil {
		t.Fatalf("Stats before expire: %v", err)
	}
	if stats.Datadir != dir || stats.ReadOnly || stats.Head != N || stats.Tail != 0 || stats.V2Tail != 0 || stats.V2Coverage != N {
		t.Fatalf("stats before expire = %+v", stats)
	}
	if len(stats.Tables) != 2 || stats.Tables[0].Name != "cmp" || stats.Tables[1].Name != "raw" {
		t.Fatalf("table order = %+v, want cmp/raw", stats.Tables)
	}
	for _, table := range stats.Tables {
		if table.Head != N || table.PhysicalTail != 0 || table.HiddenTail != 0 || table.V2Size == 0 || table.VisibleSize != table.V2Size {
			t.Fatalf("table before expire = %+v", table)
		}
	}

	oldTail, newTail, removed, err := f.ExpireV2Tail(split)
	if err != nil || oldTail != 0 || newTail != split || removed != 1 {
		t.Fatalf("ExpireV2Tail(%d) = (%d, %d, %d, %v)", split, oldTail, newTail, removed, err)
	}
	stats, err = f.Stats()
	if err != nil {
		t.Fatalf("Stats after expire: %v", err)
	}
	if stats.Tail != split || stats.V2Tail != split || stats.V2Coverage != N {
		t.Fatalf("stats after expire = %+v", stats)
	}
	for _, table := range stats.Tables {
		if table.PhysicalTail != split || table.HiddenTail != split || table.V2Size == 0 || table.VisibleSize != table.V2Size {
			t.Fatalf("table after expire = %+v", table)
		}
	}
}

func TestFreezerRange(t *testing.T) {
	t.Parallel()
	f := newTestFreezer(t)

	const N = 100
	_, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for i := uint64(0); i < N; i++ {
			if err := op.AppendRaw("raw", i, getChunk(64, int(i))); err != nil {
				return err
			}
			if err := op.AppendRaw("cmp", i, getChunk(64, int(i))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("modify: %v", err)
	}

	for _, kind := range []string{"raw", "cmp"} {
		got, err := f.AncientRange(kind, 10, 20, 0)
		if err != nil {
			t.Fatalf("AncientRange(%s): %v", kind, err)
		}
		if len(got) != 20 {
			t.Fatalf("%s range len: want 20, got %d", kind, len(got))
		}
		for i, blob := range got {
			want := getChunk(64, 10+i)
			if !bytes.Equal(blob, want) {
				t.Fatalf("%s range[%d]: %x != %x", kind, i, blob, want)
			}
		}
	}
}

func TestNewFreezerToleratesEmptyV1StubsAndRejectsNonEmptyV1(t *testing.T) {
	t.Parallel()
	tables := map[string]TableConfig{
		"bodies":      {Prunable: true},
		"tx_infos":    {Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}

	t.Run("tolerates_empty_v1_stubs", func(t *testing.T) {
		dir := t.TempDir()
		stubs := map[string][]byte{
			"bodies.0000.cdat":      {},
			"bodies.cidx":           make([]byte, 6),
			"bodies.meta":           {0xc3, 0x02, 0x80, 0x06},
			"tx_infos.0000.cdat":    {},
			"tx_infos.cidx":         make([]byte, 6),
			"tx_infos.meta":         {0xc3, 0x02, 0x80, 0x06},
			"state_roots.0000.rdat": {},
			"state_roots.ridx":      make([]byte, 6),
			"state_roots.meta":      {0xc3, 0x02, 0x80, 0x06},
			"v1-tables.json":        []byte(`{"version":1,"tables":["bodies","state_roots","tx_infos"]}`),
			"repair.json":           []byte(`{"applied":false}`),
		}
		for name, content := range stubs {
			if err := os.WriteFile(filepath.Join(dir, name), content, 0644); err != nil {
				t.Fatal(err)
			}
		}
		f, err := NewFreezer(dir, "", false, FreezerTableSize, tables)
		if err != nil {
			t.Fatalf("NewFreezer with empty V1 stubs: %v", err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for kind := range tables {
				if err := op.AppendRaw(kind, 0, []byte(kind+"-0")); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatalf("ModifyAncients on stub dir: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		ro, err := NewFreezer(dir, "", true, FreezerTableSize, tables)
		if err != nil {
			t.Fatalf("readonly NewFreezer with empty V1 stubs: %v", err)
		}
		defer ro.Close()
		if got, err := ro.Ancient("bodies", 0); err != nil || string(got) != "bodies-0" {
			t.Fatalf("readonly read = %q err=%v", got, err)
		}
	})

	t.Run("rejects_non_empty_v1_index", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "bodies.cidx"), make([]byte, 12), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := NewFreezer(dir, "", false, FreezerTableSize, tables); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
			t.Fatalf("NewFreezer with non-empty V1 index err = %v, want archive/pre-v1-legacy-cleanup guidance", err)
		}
	})

	t.Run("rejects_non_empty_v1_shard", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "bodies.0000.cdat"), []byte("non-empty-v1-data"), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := NewFreezer(dir, "", false, FreezerTableSize, tables); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
			t.Fatalf("NewFreezer with non-empty V1 shard err = %v, want archive/pre-v1-legacy-cleanup guidance", err)
		}
	})

	t.Run("rejects_v1_batch_pending_marker", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, batchPendingFilename), []byte(`{"version":1,"prevItem":0,"tables":["bodies"]}`), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := NewFreezer(dir, "", false, FreezerTableSize, tables); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
			t.Fatalf("NewFreezer with V1 pending batch marker err = %v, want archive/pre-v1-legacy-cleanup guidance", err)
		}
	})
}

func TestFreezerStatsVisibleSizeAndMetrics(t *testing.T) {
	if !metrics.Enabled() {
		metrics.Enable()
	}
	ns := "test/freezer_stats_metrics/"
	dir := t.TempDir()
	f, err := NewFreezer(dir, ns, false, FreezerTableSize, prunableTestTables)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	sizeGauge := metrics.GetOrRegisterGauge(ns+"ancient/size", nil)
	readMeter := metrics.GetOrRegisterMeter(ns+"ancient/read", nil)
	writeMeter := metrics.GetOrRegisterMeter(ns+"ancient/write", nil)
	readBefore := readMeter.Snapshot().Count()
	writeBefore := writeMeter.Snapshot().Count()

	const split = 8
	const total = 16
	appendRange := func(from, to uint64) {
		t.Helper()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for i := from; i < to; i++ {
				if err := op.AppendRaw("raw", i, getChunk(64, int(i))); err != nil {
					return err
				}
				if err := op.AppendRaw("cmp", i, getChunk(64, int(i+100))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("ModifyAncients [%d,%d): %v", from, to, err)
		}
	}
	appendRange(0, split)
	appendRange(split, total)

	stats, err := f.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	var sumVisible uint64
	for _, tbl := range stats.Tables {
		if tbl.V2Size == 0 || tbl.VisibleSize != tbl.V2Size {
			t.Fatalf("table %s VisibleSize=%d V2Size=%d, want equal non-zero", tbl.Name, tbl.VisibleSize, tbl.V2Size)
		}
		sumVisible += tbl.VisibleSize
	}
	if got := uint64(sizeGauge.Snapshot().Value()); got != sumVisible {
		t.Fatalf("ancient/size gauge = %d, want %d", got, sumVisible)
	}
	if got := writeMeter.Snapshot().Count() - writeBefore; uint64(got) != sumVisible {
		t.Fatalf("ancient/write meter delta = %d, want %d", got, sumVisible)
	}

	// Opening an unrelated read-only freezer in the same namespace must not clobber the writable gauge.
	roEmpty, err := NewFreezer(t.TempDir(), ns, true, FreezerTableSize, prunableTestTables)
	if err != nil {
		t.Fatalf("NewFreezer readonly: %v", err)
	}
	_ = roEmpty.Close()
	if got := uint64(sizeGauge.Snapshot().Value()); got != sumVisible {
		t.Fatalf("readonly NewFreezer clobbered ancient/size gauge: got %d, want %d", got, sumVisible)
	}

	// Single read and range read both increment ancient/read.
	if _, err := f.Ancient("raw", 0); err != nil {
		t.Fatalf("Ancient: %v", err)
	}
	if _, err := f.AncientRange("cmp", 0, 4, 4096); err != nil {
		t.Fatalf("AncientRange: %v", err)
	}
	if got := readMeter.Snapshot().Count() - readBefore; got < 64+4*64 {
		t.Fatalf("ancient/read meter delta = %d, want >= %d", got, 64+4*64)
	}

	// Expiring a leading V2 segment reduces VisibleSize and ancient/size gauge together.
	if _, _, removed, err := f.ExpireV2Tail(split); err != nil || removed != 1 {
		t.Fatalf("ExpireV2Tail(%d) removed=%d err=%v", split, removed, err)
	}
	after, err := f.Stats()
	if err != nil {
		t.Fatalf("Stats after expire: %v", err)
	}
	var sumAfter uint64
	for _, tbl := range after.Tables {
		if tbl.V2Size == 0 || tbl.VisibleSize != tbl.V2Size {
			t.Fatalf("after expire table %s VisibleSize=%d V2Size=%d", tbl.Name, tbl.VisibleSize, tbl.V2Size)
		}
		sumAfter += tbl.VisibleSize
	}
	if sumAfter >= sumVisible {
		t.Fatalf("expected total size to shrink after expire: before=%d after=%d", sumVisible, sumAfter)
	}
	if got := uint64(sizeGauge.Snapshot().Value()); got != sumAfter {
		t.Fatalf("ancient/size gauge after expire = %d, want %d", got, sumAfter)
	}
}
