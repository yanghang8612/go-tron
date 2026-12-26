package pebbledb

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
)

type thinSSTWrapper struct {
	ethdb.KeyValueStore
}

func (w *thinSSTWrapper) SSTIngestTarget() any { return w.KeyValueStore }

func TestSSTIngestSessionZeroWAL6PlacementAndFilterPolicy(t *testing.T) {
	for _, l6Filter := range []bool{true, false} {
		t.Run(fmt.Sprintf("l6Filter=%t", l6Filter), func(t *testing.T) {
			root := t.TempDir()
			dbDir := filepath.Join(root, "chaindata")
			opts := DefaultOptions()
			opts.EnableL6Filter = l6Filter
			opts.DisableAutomaticCompactions = true

			db, err := New(dbDir, 16, 32, "test-ingest/", false, opts)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer db.Close()

			if got := db.L6FilterEnabled(); got != l6Filter {
				t.Fatalf("L6FilterEnabled() = %t, want %t", got, l6Filter)
			}

			wrapped := &thinSSTWrapper{KeyValueStore: db}
			resolved, ok := ResolveSSTIngestStore(wrapped)
			if !ok || resolved != db {
				t.Fatalf("ResolveSSTIngestStore failed through wrapper: ok=%t resolved=%v", ok, resolved)
			}

			session, err := OpenSSTIngestSession(wrapped, SSTWriterOptions{
				TargetFileSize: 64 << 10, // Force rotation across multiple SSTs per shard
			})
			if err != nil {
				t.Fatalf("OpenSSTIngestSession: %v", err)
			}
			defer func() { _ = session.Abort() }()
			if !session.UsesSSTIngest() {
				t.Fatal("expected UsesSSTIngest() == true on wrapped Pebble DB")
			}

			prefixes := []string{
				"kv3-",
				"state-account-latest-v1-",
				"state-code-v1-",
				"state-kv-generation-v2-",
			}
			var wg sync.WaitGroup
			for _, pfx := range prefixes {
				shard, err := session.NewShardWriter(pfx)
				if err != nil {
					t.Fatalf("NewShardWriter(%s): %v", pfx, err)
				}
				wg.Add(1)
				go func(prefix string, sw SSTShardWriter) {
					defer wg.Done()
					val := bytes.Repeat([]byte(prefix), 16)
					for i := 0; i < 500; i++ {
						key := fmt.Appendf(nil, "%s%06d", prefix, i)
						if err := sw.Put(key, val); err != nil {
							t.Errorf("Put(%s): %v", key, err)
							return
						}
					}
					if err := sw.Finish(); err != nil {
						t.Errorf("Finish(%s): %v", prefix, err)
					}
				}(pfx, shard)
			}
			// Empty shard must create zero SSTs and succeed cleanly.
			emptyShard, err := session.NewShardWriter("empty")
			if err != nil {
				t.Fatalf("NewShardWriter(empty): %v", err)
			}
			if err := emptyShard.Finish(); err != nil {
				t.Fatalf("Finish(empty): %v", err)
			}
			wg.Wait()

			stats, err := session.Commit()
			if err != nil {
				t.Fatalf("session.Commit: %v", err)
			}
			if !stats.UsedSSTIngest || stats.EntriesWritten != 2000 || stats.FilesIngested < len(prefixes) {
				t.Fatalf("unexpected ingest stats: %+v", stats)
			}
			if stats.ApproxIngestedIntoL0Bytes != 0 || stats.MemtableOverlappingFiles != 0 {
				t.Fatalf("expected direct L6 placement (zero L0 overlap), got %+v", stats)
			}

			// Verify WA = 1.0x: zero WAL state data, zero flushes, zero compactions,
			// and all SSTs placed directly into L6 with 16 KiB ZstdBetter + exact filter policy.
			m := db.db.Metrics()
			if m.Flush.Count != 0 {
				t.Fatalf("Flush.Count = %d, want 0", m.Flush.Count)
			}
			report, err := db.InspectSSTCompression(DefaultSmallBlockCutoffBytes)
			if err != nil {
				t.Fatalf("InspectSSTCompression: %v", err)
			}
			if report.L6Files != report.TotalFiles || report.L6Files == 0 {
				t.Fatalf("expected all %d SSTs in L6, got L6Files=%d", report.TotalFiles, report.L6Files)
			}
			if report.L6NonZstdFiles != 0 || report.L6SmallBlockFiles != 0 {
				t.Fatalf("expected 16 KiB Zstd L6 tables, got report=%+v", report)
			}
			tables, err := db.db.SSTables(pebble.WithProperties())
			if err != nil {
				t.Fatalf("SSTables: %v", err)
			}
			for _, tbl := range tables[6] {
				if (tbl.Properties.FilterSize > 0) != l6Filter {
					t.Fatalf("L6 table filter size = %d, want filter=%t", tbl.Properties.FilterSize, l6Filter)
				}
			}

			// Verify every key is readable and staging dir was cleaned up.
			for _, pfx := range prefixes {
				val := bytes.Repeat([]byte(pfx), 16)
				for i := 0; i < 500; i++ {
					key := fmt.Appendf(nil, "%s%06d", pfx, i)
					got, err := db.Get(key)
					if err != nil || !bytes.Equal(got, val) {
						t.Fatalf("Get(%s) = (%x, %v), want %x", key, got, err, val)
					}
				}
			}
			entries, err := os.ReadDir(root)
			if err != nil {
				t.Fatalf("ReadDir(root): %v", err)
			}
			if len(entries) != 1 || entries[0].Name() != "chaindata" {
				t.Fatalf("staging dir leaked in parent root: %v", entries)
			}
		})
	}
}

func TestSSTIngestSessionRejectsUnsortedOverlappingAndCleansUpOnAbort(t *testing.T) {
	root := t.TempDir()
	dbDir := filepath.Join(root, "chaindata")
	db, err := New(dbDir, 16, 32, "test-ingest-safety/", false, DefaultOptions())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer db.Close()

	// 1. Unsorted key within a shard fails closed.
	s1, err := OpenSSTIngestSession(db, SSTWriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := s1.NewShardWriter("unsorted")
	if err != nil {
		t.Fatal(err)
	}
	if err := w1.Put([]byte("b"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := w1.Put([]byte("b"), []byte("2")); err == nil {
		t.Fatal("expected duplicate/unsorted key error")
	}
	_ = w1.Finish()
	if _, err := s1.Commit(); err == nil {
		t.Fatal("expected Commit to fail after shard Put error")
	}

	// 2. Overlapping key ranges across shards fail closed before DB.Ingest.
	s2, err := OpenSSTIngestSession(db, SSTWriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	shA, _ := s2.NewShardWriter("a")
	shB, _ := s2.NewShardWriter("b")
	_ = shA.Put([]byte("k-01"), []byte("v1"))
	_ = shA.Put([]byte("k-10"), []byte("v2"))
	_ = shA.Finish()
	_ = shB.Put([]byte("k-05"), []byte("v3"))
	_ = shB.Put([]byte("k-20"), []byte("v4"))
	_ = shB.Finish()
	if _, err := s2.Commit(); err == nil {
		t.Fatal("expected overlapping shard ranges to be rejected")
	}
	if has, err := db.Has([]byte("k-01")); err != nil || has {
		t.Fatalf("failed overlapping Commit leaked data into DB: has=%t err=%v", has, err)
	}

	// 3. Explicit Abort before Commit leaves DB completely empty and removes temp dir.
	s3, err := OpenSSTIngestSession(db, SSTWriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	shC, _ := s3.NewShardWriter("c")
	_ = shC.Put([]byte("valid-key"), []byte("valid-val"))
	_ = shC.Finish()
	if err := s3.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if has, err := db.Has([]byte("valid-key")); err != nil || has {
		t.Fatalf("aborted session leaked data into DB: has=%t err=%v", has, err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "chaindata" {
		t.Fatalf("staging dir leaked after failures/abort: %v", entries)
	}
}

func TestSSTIngestSessionMemoryDBBatchFallback(t *testing.T) {
	mem := memorydb.New()
	defer mem.Close()

	session, err := OpenSSTIngestSession(mem, SSTWriterOptions{})
	if err != nil {
		t.Fatalf("OpenSSTIngestSession(memorydb): %v", err)
	}
	if session.UsesSSTIngest() {
		t.Fatal("memorydb should use NewBatch fallback, not SST ingest")
	}
	sh1, _ := session.NewShardWriter("s1")
	sh2, _ := session.NewShardWriter("s2")
	_ = sh2.Put([]byte("z-1"), []byte("vz1"))
	_ = sh2.Put([]byte("z-2"), []byte("vz2"))
	_ = sh1.Put([]byte("a-1"), []byte("va1"))
	_ = sh1.Put([]byte("a-2"), []byte("va2"))
	if err := sh1.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := sh2.Finish(); err != nil {
		t.Fatal(err)
	}
	// Before Commit, memorydb must still be untouched!
	if has, _ := mem.Has([]byte("a-1")); has {
		t.Fatal("fallback session mutated target before Commit()")
	}
	stats, err := session.Commit()
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if stats.UsedSSTIngest || stats.EntriesWritten != 4 {
		t.Fatalf("unexpected fallback stats: %+v", stats)
	}
	for k, v := range map[string]string{"a-1": "va1", "a-2": "va2", "z-1": "vz1", "z-2": "vz2"} {
		got, err := mem.Get([]byte(k))
		if err != nil || string(got) != v {
			t.Fatalf("Get(%s) = (%q, %v), want %q", k, got, err, v)
		}
	}
}
