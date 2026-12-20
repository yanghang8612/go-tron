package pebbledb

import (
	"errors"
	"fmt"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/tronprotocol/go-tron/core/pointread"
	"testing"
)

// Exercise the actual production factories rather than duplicating their options.
func TestStorageCursorRetentionRoleIsolation(t *testing.T) {
	engine, err := pebble.Open(t.TempDir(), &pebble.Options{DisableAutomaticCompactions: true, L0StopWritesThreshold: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	for i := 0; i < 20; i++ {
		for _, k := range []string{"a", "z"} {
			if err = engine.Set([]byte(k), []byte(fmt.Sprint(i)), pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
		if err = engine.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if got := engine.Metrics().Levels[0].Sublevels; got != 20 {
		t.Fatalf("actual L0=%d", got)
	}
	db := &Database{db: engine, boundedPointGet: true}
	snap, err := db.NewKeyValueSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	cursor, err := snap.(pointread.KeyValueCursorSnapshot).NewPointReadCursor()
	if err != nil {
		t.Fatal(err)
	}
	c := cursor.(*storagePointCursor)
	if found, e := c.View([]byte("m"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("missing: %v %v", found, e)
	}
	if st := c.inner.Stats(); st.MaxRetained <= 16 || st.MaxRetained > 64 || st.TableFallbackAllLeased != 0 {
		t.Fatalf("canonical retention %+v", st)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	// Bounded commitment cursor keeps four retained pairs.
	p, e := db.NewPointReadSnapshot()
	if e != nil {
		t.Fatal(e)
	}
	r, e := p.NewCursor([]byte("m"))
	if e != nil {
		t.Fatal(e)
	}
	if found, e := r.View([]byte("m"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("role missing: %v %v", found, e)
	}
	stats := r.(*pointReadCursor).getCursor.Stats()
	if stats.MaxRetained != 4 || stats.TableFallbackAllLeased == 0 {
		t.Fatalf("bounded commitment retention %+v", stats)
	}
	if e = r.Close(); e != nil {
		t.Fatal(e)
	}
	if e = p.Close(); e != nil {
		t.Fatal(e)
	}

	// Flush past 64 overlapping L0 tables; unbounded prefetch retains 64 before falling back.
	for i := 20; i < 68; i++ {
		for _, k := range []string{"a", "z"} {
			if err = engine.Set([]byte(k), []byte(fmt.Sprint(i)), pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
		if err = engine.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	p2, e := db.NewPointReadSnapshot()
	if e != nil {
		t.Fatal(e)
	}
	r2, e := p2.NewCursor(nil)
	if e != nil {
		t.Fatal(e)
	}
	if found, e := r2.View([]byte("m"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("unbounded role missing: %v %v", found, e)
	}
	stats2 := r2.(*pointReadCursor).getCursor.Stats()
	if stats2.MaxRetained != 64 || stats2.TableFallbackAllLeased == 0 {
		t.Fatalf("unbounded prefetch retention %+v", stats2)
	}
	if e = r2.Close(); e != nil {
		t.Fatal(e)
	}
	if e = p2.Close(); e != nil {
		t.Fatal(e)
	}
}

func TestPrefetchRetentionRecoveryKeepsSixteenAndSnapshot(t *testing.T) {
	fs := &pointGetFailFS{FS: vfs.NewMem()}
	cache := pebble.NewCache(0)
	p, e := pebble.Open("recovery-retention", &pebble.Options{FS: fs, Cache: cache, Comparer: exactPointComparer, DisableAutomaticCompactions: true, L0StopWritesThreshold: 128})
	cache.Unref()
	if e != nil {
		t.Fatal(e)
	}
	d := &Database{db: p, boundedPointGet: true}
	defer d.Close()
	for i := 0; i < 68; i++ {
		for _, key := range []string{"a", "z"} {
			if e = p.Set([]byte(key), []byte(fmt.Sprint(i)), pebble.NoSync); e != nil {
				t.Fatal(e)
			}
		}
		if e = p.Flush(); e != nil {
			t.Fatal(e)
		}
	}
	s, e := d.NewPointReadSnapshot()
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	r, e := s.NewCursor(nil)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	fs.fail.Store(true)
	_, e = r.View([]byte("m"), func([]byte) error { t.Fatal("missing callback"); return nil })
	fs.fail.Store(false)
	if !errors.Is(e, errPointGetIO) || r.(*pointReadCursor).getCursor != nil {
		t.Fatalf("failed inner was not discarded: %v", e)
	}
	if e = p.Set([]byte("m"), []byte("newer"), pebble.NoSync); e != nil {
		t.Fatal(e)
	}
	if e = p.Flush(); e != nil {
		t.Fatal(e)
	}
	ok, e := r.View([]byte("m"), func([]byte) error { t.Fatal("retry changed pinned cut"); return nil })
	if ok || e != nil {
		t.Fatalf("pinned missing retry: %t/%v", ok, e)
	}
	stats := r.(*pointReadCursor).getCursor.Stats()
	if stats.MaxRetained != 64 || stats.TableFallbackAllLeased == 0 {
		t.Fatalf("recreated prefetch policy: %+v", stats)
	}
}

func TestStorageCursorRetainsUpTo64Tables(t *testing.T) {
	engine, err := pebble.Open(t.TempDir(), &pebble.Options{DisableAutomaticCompactions: true, L0StopWritesThreshold: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	for i := 0; i < 48; i++ {
		for _, k := range []string{"a", "z"} {
			if err = engine.Set([]byte(k), []byte(fmt.Sprint(i)), pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
		if err = engine.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if got := engine.Metrics().Levels[0].Sublevels; got != 48 {
		t.Fatalf("actual L0=%d", got)
	}
	db := &Database{db: engine, boundedPointGet: true}
	snap, err := db.NewKeyValueSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	cursor, err := snap.(pointread.KeyValueCursorSnapshot).NewPointReadCursor()
	if err != nil {
		t.Fatal(err)
	}
	c := cursor.(*storagePointCursor)
	if found, e := c.View([]byte("m"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("missing: %v %v", found, e)
	}
	if st := c.inner.Stats(); st.MaxRetained != 48 || st.TableFallbackAllLeased != 0 || st.TableEvictions != 0 {
		t.Fatalf("64-table canonical retention failed: %+v", st)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStorageCursorRetains64AndEvictsAt65WithReleaseReuseAndErrorCleanup(t *testing.T) {
	engine, err := pebble.Open(t.TempDir(), &pebble.Options{
		DisableAutomaticCompactions: true,
		L0StopWritesThreshold:       256,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Build 64 overlapping L0 tables spanning ["a", "m"], each with a unique
	// probe key "k-%03d".
	writeOverlappingTable := func(i int) {
		t.Helper()
		for _, kv := range [][2]string{
			{"a", fmt.Sprint(i)},
			{fmt.Sprintf("k-%03d", i), fmt.Sprintf("val-%03d", i)},
			{"m", fmt.Sprint(i)},
		} {
			if err := engine.Set([]byte(kv[0]), []byte(kv[1]), pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
		if err := engine.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 64; i++ {
		writeOverlappingTable(i)
	}
	if got := engine.Metrics().Levels[0].Sublevels; got != 64 {
		t.Fatalf("actual L0=%d, want 64", got)
	}
	db := &Database{db: engine, boundedPointGet: true}

	// 1. At exactly 64 overlapping tables: zero evictions, full 64-table
	// retention, and a second probe reuses all 64 retained iterators cleanly.
	snap64, err := db.NewKeyValueSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	cur64, err := snap64.(pointread.KeyValueCursorSnapshot).NewPointReadCursor()
	if err != nil {
		t.Fatal(err)
	}
	c64 := cur64.(*storagePointCursor)
	if found, e := c64.View([]byte("f-missing"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("64-table missing probe: found=%v err=%v", found, e)
	}
	if st := c64.inner.Stats(); st.MaxRetained != 64 || st.TableEvictions != 0 || st.TableFallbackAllLeased != 0 {
		t.Fatalf("64-table stats = %+v, want MaxRetained=64 TableEvictions=0 TableFallbackAllLeased=0", st)
	}
	if found, e := c64.View([]byte("f-missing"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("64-table reuse probe: found=%v err=%v", found, e)
	}
	if st := c64.inner.Stats(); st.TableReuses != 64 || st.TableOpens != 64 || st.TableEvictions != 0 {
		t.Fatalf("64-table reuse stats = %+v, want TableReuses=64 TableOpens=64 TableEvictions=0", st)
	}
	if err = c64.Close(); err != nil {
		t.Fatal(err)
	}
	if err = snap64.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Add a 65th table spanning a disjoint key range ["p", "z"]. Filling all
	// 64 slots via ["a", "m"] releases all leases on View return; probing ["p", "z"]
	// then triggers LRU eviction & reuse (TableEvictions == 1, TableFallbackAllLeased == 0).
	for _, kv := range [][2]string{{"p", "64"}, {"q-064", "val-064"}, {"z", "64"}} {
		if err := engine.Set([]byte(kv[0]), []byte(kv[1]), pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Flush(); err != nil {
		t.Fatal(err)
	}
	snap65, err := db.NewKeyValueSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	cur65, err := snap65.(pointread.KeyValueCursorSnapshot).NewPointReadCursor()
	if err != nil {
		t.Fatal(err)
	}
	c65 := cur65.(*storagePointCursor)
	if found, e := c65.View([]byte("f-missing"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("65-table fill probe: found=%v err=%v", found, e)
	}
	var got64 string
	if found, e := c65.View([]byte("q-064"), func(v []byte) error { got64 = string(v); return nil }); e != nil || !found || got64 != "val-064" {
		t.Fatalf("65th table read: found=%v val=%q err=%v", found, got64, e)
	}
	if st := c65.inner.Stats(); st.MaxRetained != 64 || st.TableEvictions != 1 || st.TableFallbackAllLeased != 0 {
		t.Fatalf("65-table eviction stats = %+v, want MaxRetained=64 TableEvictions=1 TableFallbackAllLeased=0", st)
	}
	// Re-reading q-064 reuses the newly populated slot without extra eviction.
	reusesBefore := c65.inner.Stats().TableReuses
	if found, e := c65.View([]byte("q-064"), func(v []byte) error { got64 = string(v); return nil }); e != nil || !found || got64 != "val-064" {
		t.Fatalf("65th table reuse read: found=%v val=%q err=%v", found, got64, e)
	}
	if st := c65.inner.Stats(); st.TableReuses != reusesBefore+1 || st.TableEvictions != 1 {
		t.Fatalf("65th table reuse failed: %+v (reusesBefore=%d)", st, reusesBefore)
	}
	// Reading oldest and middle tables after eviction succeeds cleanly via slot reuse.
	for _, idx := range []int{0, 32, 63} {
		var gotVal string
		wantVal := fmt.Sprintf("val-%03d", idx)
		found, e := c65.View([]byte(fmt.Sprintf("k-%03d", idx)), func(v []byte) error {
			gotVal = string(v)
			return nil
		})
		if e != nil || !found || gotVal != wantVal {
			t.Fatalf("65-table read k-%03d: found=%v val=%q err=%v, want %q", idx, found, gotVal, e, wantVal)
		}
	}

	// 3. Callback error on a found value must propagate cleanly and release the
	// table lease so subsequent reads & Close succeed with zero all-leased fallback.
	sentinel := errors.New("callback failed")
	found, e := c65.View([]byte("k-000"), func(v []byte) error {
		if string(v) != "val-000" {
			t.Fatalf("unexpected value %q", string(v))
		}
		return sentinel
	})
	if !found || !errors.Is(e, sentinel) {
		t.Fatalf("callback error probe: found=%v err=%v, want true / sentinel", found, e)
	}
	var afterErr string
	if found, e = c65.View([]byte("q-064"), func(v []byte) error { afterErr = string(v); return nil }); e != nil || !found || afterErr != "val-064" {
		t.Fatalf("post-error reuse failed: found=%v val=%q err=%v", found, afterErr, e)
	}
	if st := c65.inner.Stats(); st.TableFallbackAllLeased != 0 {
		t.Fatalf("lease leak after callback error: %+v", st)
	}
	if err = c65.Close(); err != nil {
		t.Fatal(err)
	}
	if err = snap65.Close(); err != nil {
		t.Fatal(err)
	}

	// 4. Add a 65th overlapping table on ["a", "m"] so a single Get leases all
	// 64 retained slots simultaneously: the 65th must cleanly take all-leased
	// upstream fallback and still release all leases when View finishes.
	writeOverlappingTable(64)
	snapAllLeased, err := db.NewKeyValueSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapAllLeased.Close()
	curAllLeased, err := snapAllLeased.(pointread.KeyValueCursorSnapshot).NewPointReadCursor()
	if err != nil {
		t.Fatal(err)
	}
	cAll := curAllLeased.(*storagePointCursor)
	if found, e := cAll.View([]byte("f-missing"), func([]byte) error { t.Fatal("unexpected value"); return nil }); found || e != nil {
		t.Fatalf("65-overlapping missing probe: found=%v err=%v", found, e)
	}
	if st := cAll.inner.Stats(); st.MaxRetained != 64 || st.TableFallbackAllLeased != 1 {
		t.Fatalf("65-overlapping stats = %+v, want MaxRetained=64 TableFallbackAllLeased=1", st)
	}
	if err = cAll.Close(); err != nil {
		t.Fatal(err)
	}
}
