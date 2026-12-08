package freezer

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestFreezerExpireV2TailAndReopen(t *testing.T) {
	dir := t.TempDir()
	tables := map[string]TableConfig{
		"bodies":      {Prunable: true},
		"tx_infos":    {Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	want := make(map[string][][]byte, len(tables))
	for kind := range tables {
		want[kind] = make([][]byte, 16)
		for number := uint64(0); number < 16; number++ {
			want[kind][number] = []byte(fmt.Sprintf("%s-exp-%d", kind, number))
		}
	}

	f, err := NewFreezer(dir, "", false, 2049, tables)
	if err != nil {
		t.Fatal(err)
	}
	// Publish two direct V2 segments: [0, 8) and [8, 16).
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		MaxSegments:   2,
		Online:        true,
		SourceHead:    16,
		Source: func(kind string, number uint64) ([]byte, error) {
			return want[kind][number], nil
		},
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	// Publish matching transaction-index runs for [0, 8) and [8, 16).
	var txSeg0, txSeg1 TransactionIndexEntry
	txSeg0.Hash[0] = 0x11
	txSeg0.Location = transactionLocationMarker | 3<<transactionLocationOrdinalBits
	txSeg1.Hash[0] = 0x22
	txSeg1.Location = transactionLocationMarker | 10<<transactionLocationOrdinalBits

	run0, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, 0, 8), TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 0,
		EndBlock:   8,
		Iterate:    transactionIndexTestIterator([]TransactionIndexEntry{txSeg0}),
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.PublishTransactionIndexRun(run0); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	run1, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, 8, 16), TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 8,
		EndBlock:   16,
		Iterate:    transactionIndexTestIterator([]TransactionIndexEntry{txSeg1}),
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.PublishTransactionIndexRun(run1); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	if got := f.ExpirableV2Tail(7); got != 0 {
		t.Fatalf("ExpirableV2Tail(7) = %d, want 0", got)
	}
	if got := f.ExpirableV2Tail(8); got != 8 {
		t.Fatalf("ExpirableV2Tail(8) = %d, want 8", got)
	}
	if got := f.ExpirableV2Tail(15); got != 8 {
		t.Fatalf("ExpirableV2Tail(15) = %d, want 8", got)
	}
	if got := f.ExpirableV2Tail(16); got != 16 {
		t.Fatalf("ExpirableV2Tail(16) = %d, want 16", got)
	}

	// Expire [0, 8) while keeping [8, 16).
	oldTail, newTail, removed, err := f.ExpireV2Tail(10)
	if err != nil {
		_ = f.Close()
		t.Fatalf("ExpireV2Tail(10): %v", err)
	}
	if oldTail != 0 || newTail != 8 || removed != 1 {
		_ = f.Close()
		t.Fatalf("ExpireV2Tail(10) = (%d, %d, %d), want (0, 8, 1)", oldTail, newTail, removed)
	}
	if f.V2Tail() != 8 || f.V2Coverage() != 16 || f.TransactionIndexTail() != 8 {
		_ = f.Close()
		t.Fatalf("state after expire: v2Tail=%d v2Coverage=%d txTail=%d", f.V2Tail(), f.V2Coverage(), f.TransactionIndexTail())
	}
	if tail, err := f.Tail(); err != nil || tail != 8 {
		_ = f.Close()
		t.Fatalf("Tail() = %d err=%v, want 8", tail, err)
	}

	// Expired segment files must be physically unlinked.
	expiredBodySeg := filepath.Join(dir, "v2", "bodies", v2SegmentName(0, 8))
	if _, err := os.Stat(expiredBodySeg); !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("expired V2 segment still present: %s (err=%v)", expiredBodySeg, err)
	}
	expiredTxRun := TransactionIndexRunPath(dir, 0, 8)
	if _, err := os.Stat(expiredTxRun); !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("expired tx-index run still present: %s (err=%v)", expiredTxRun, err)
	}

	// Expired blocks return out-of-bounds/not-in-ancient; retained blocks read cleanly.
	if _, err := f.Ancient("bodies", 3); err == nil {
		_ = f.Close()
		t.Fatal("expected error reading expired block 3")
	}
	if has, err := f.HasAncient("bodies", 3); err != nil || has {
		_ = f.Close()
		t.Fatalf("HasAncient(3) = %v err=%v, want false", has, err)
	}
	if got, err := f.Ancient("bodies", 10); err != nil || !bytes.Equal(got, want["bodies"][10]) {
		_ = f.Close()
		t.Fatalf("Ancient(10) = %q err=%v, want %q", got, err, want["bodies"][10])
	}
	if locs, err := f.TransactionIndexCandidates(txSeg0.Hash); err != nil || len(locs) != 0 {
		_ = f.Close()
		t.Fatalf("expired tx candidate lookup = %v err=%v, want empty", locs, err)
	}
	if locs, err := f.TransactionIndexCandidates(txSeg1.Hash); err != nil || len(locs) != 1 || locs[0] != txSeg1.Location {
		_ = f.Close()
		t.Fatalf("retained tx candidate lookup = %v err=%v, want [%d]", locs, err, txSeg1.Location)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen read-only and read-write to verify durable tail & contiguity validation.
	for _, readonly := range []bool{true, false} {
		reopened, err := NewFreezer(dir, "", readonly, 2049, tables)
		if err != nil {
			t.Fatalf("reopen(readonly=%v): %v", readonly, err)
		}
		if reopened.V2Tail() != 8 || reopened.V2Coverage() != 16 || reopened.TransactionIndexTail() != 8 {
			_ = reopened.Close()
			t.Fatalf("reopened(readonly=%v) v2Tail=%d coverage=%d txTail=%d", readonly, reopened.V2Tail(), reopened.V2Coverage(), reopened.TransactionIndexTail())
		}
		if stats, err := reopened.Stats(); err != nil || stats.Head != 16 || stats.V2Tail != 8 || stats.V2Coverage != 16 {
			_ = reopened.Close()
			t.Fatalf("reopened Stats = %+v err=%v", stats, err)
		}
		if got, err := reopened.Ancient("bodies", 8); err != nil || !bytes.Equal(got, want["bodies"][8]) {
			_ = reopened.Close()
			t.Fatalf("reopened Ancient(8) = %q err=%v", got, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// Removing a live manifest below persisted head must fail closed on reopen.
	liveManifest := filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8))
	if err := os.Remove(liveManifest); err != nil {
		t.Fatalf("remove live manifest: %v", err)
	}
	if reopened, err := NewFreezer(dir, "", true, 2049, tables); err == nil {
		_ = reopened.Close()
		t.Fatal("expected fail-closed error when live V2 manifest below persisted head is missing")
	}
}

func TestFreezerAdvanceExpiredV2RangeThenPublishAndExpire(t *testing.T) {
	dir := t.TempDir()
	tables := map[string]TableConfig{
		"bodies":      {Prunable: true},
		"tx_infos":    {Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}

	f, err := NewFreezer(dir, "", false, 2049, tables)
	if err != nil {
		t.Fatal(err)
	}
	// Fast-forward expired range [0, 8) without writing any V2 segment files.
	if err := f.AdvanceExpiredV2Range(0, 8); err != nil {
		_ = f.Close()
		t.Fatalf("AdvanceExpiredV2Range(0, 8): %v", err)
	}
	if f.V2Tail() != 8 || f.V2Coverage() != 8 || f.TransactionIndexTail() != 8 {
		_ = f.Close()
		t.Fatalf("after direct expiry: v2Tail=%d coverage=%d txTail=%d", f.V2Tail(), f.V2Coverage(), f.TransactionIndexTail())
	}
	if count, err := f.Ancients(); err != nil || count != 8 {
		_ = f.Close()
		t.Fatalf("Ancients() = %d err=%v, want 8", count, err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "v2", "bodies"))
	if err == nil && len(entries) != 0 {
		_ = f.Close()
		t.Fatalf("expected no V2 body segment files after direct expiry, got %d", len(entries))
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen, publish real V2 segment [8, 16), then expire [8, 16) as well.
	f, err = NewFreezer(dir, "", false, 2049, tables)
	if err != nil {
		t.Fatalf("reopen after AdvanceExpiredV2Range: %v", err)
	}
	if !f.CanAppendV2Direct(8) || f.V2Tail() != 8 || f.V2Coverage() != 8 {
		_ = f.Close()
		t.Fatalf("reopened direct state: canAppend=%v v2Tail=%d coverage=%d", f.CanAppendV2Direct(8), f.V2Tail(), f.V2Coverage())
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		MaxSegments:   1,
		Online:        true,
		SourceHead:    16,
		Source: func(kind string, number uint64) ([]byte, error) {
			return []byte(fmt.Sprintf("%s-%d", kind, number)), nil
		},
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2 [8,16): %v", err)
	}
	if got, err := f.Ancient("bodies", 12); err != nil || string(got) != "bodies-12" {
		_ = f.Close()
		t.Fatalf("Ancient(12) = %q err=%v", got, err)
	}
	oldTail, newTail, removed, err := f.ExpireV2Tail(16)
	if err != nil || oldTail != 8 || newTail != 16 || removed != 1 {
		_ = f.Close()
		t.Fatalf("ExpireV2Tail(16) = (%d, %d, %d, %v), want (8, 16, 1, nil)", oldTail, newTail, removed, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewFreezer(dir, "", true, 2049, tables)
	if err != nil {
		t.Fatalf("reopen after expiring all segments: %v", err)
	}
	defer reopened.Close()
	if reopened.V2Tail() != 16 || reopened.V2Coverage() != 16 {
		t.Fatalf("reopened tail=%d coverage=%d, want 16/16", reopened.V2Tail(), reopened.V2Coverage())
	}
}

func TestFreezerTailAfterCloseDoesNotLeakReclaimedV1Tail(t *testing.T) {
	dir := t.TempDir()
	tables := map[string]TableConfig{
		"bodies":      {Prunable: true},
		"tx_infos":    {Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}

	f, err := NewFreezer(dir, "", false, 2049, tables)
	if err != nil {
		t.Fatal(err)
	}
	// Populate mutable V1 items [0, 8), then migrate [0, 8) to V2 (which
	// advances reclaimed V1 f.tail to 8 while V2 logical tail stays 0).
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 8; n++ {
			for kind := range tables {
				if err := op.AppendRaw(kind, n, []byte(fmt.Sprintf("%s-%d", kind, n))); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		MaxSegments:   1,
		Online:        true,
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if got, err := f.Tail(); err != nil || got != 0 {
		_ = f.Close()
		t.Fatalf("Tail() before Close = (%d, %v), want (0, nil)", got, err)
	}
	if f.tail.Load() != 8 {
		_ = f.Close()
		t.Fatalf("expected reclaimed V1 tail=8 before Close, got %d", f.tail.Load())
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	// After Close(), Tail() must return errClosed rather than falling through to reclaimed V1 tail=8.
	if tail, err := f.Tail(); !errors.Is(err, errClosed) || tail != 0 {
		t.Fatalf("Tail() after Close = (%d, %v), want (0, errClosed)", tail, err)
	}
}
