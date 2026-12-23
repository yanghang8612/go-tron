package freezer

import (
	"path/filepath"
	"runtime"
	"sync"
	"testing"
)

func TestTransactionIndexRunMmapParityAndFallback(t *testing.T) {
	dir := t.TempDir()
	entries := buildOrderedV4TestEntries(512, 0, 1000, 14, 9)
	runPath := filepath.Join(dir, "mmap_parity.gtxi")
	if _, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
		PrefixBits: 10,
		StartBlock: 0,
		EndBlock:   1000,
		Iterate:    transactionIndexTestIterator(entries),
	}); err != nil {
		t.Fatalf("build run: %v", err)
	}

	run, err := OpenTransactionIndexRun(runPath)
	if err != nil {
		t.Fatalf("open run: %v", err)
	}
	defer run.Close()

	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		if uint64(len(run.mmapData)) != run.fileBytes {
			t.Fatalf("expected mmapData len %d, got %d", run.fileBytes, len(run.mmapData))
		}
	}

	// Verify hit & miss on mmap path.
	for _, e := range entries[:32] {
		got, err := run.Candidates(e.Hash)
		if err != nil || len(got) == 0 || got[0] != e.Location {
			t.Fatalf("mmap hit %x = (%v, %v), want %d", e.Hash[:4], got, err, e.Location)
		}
	}
	var missHash [32]byte
	missHash[0] = 0xff
	missHash[31] = 0xee
	if got, err := run.Candidates(missHash); err != nil || len(got) != 0 {
		t.Fatalf("mmap miss = (%v, %v), want empty", got, err)
	}

	// Force fallback path by unmapping and verify identical results.
	if run.mmapData != nil {
		if err := munmapTransactionIndexFile(run.mmapData); err != nil {
			t.Fatalf("munmap: %v", err)
		}
		run.mmapData = nil
	}
	for _, e := range entries[:32] {
		got, err := run.Candidates(e.Hash)
		if err != nil || len(got) == 0 || got[0] != e.Location {
			t.Fatalf("fallback hit %x = (%v, %v), want %d", e.Hash[:4], got, err, e.Location)
		}
	}
	if got, err := run.Candidates(missHash); err != nil || len(got) != 0 {
		t.Fatalf("fallback miss = (%v, %v), want empty", got, err)
	}
}

func TestFreezerTxIndexConcurrentReadersAndPublish(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 0, nil)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	entries1 := buildOrderedV4TestEntries(128, 0, 50, 12, 1)
	path1 := filepath.Join(dir, "run1.gtxi")
	if _, err := BuildTransactionIndexRun(path1, TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 0,
		EndBlock:   50,
		Iterate:    transactionIndexTestIterator(entries1),
	}); err != nil {
		t.Fatalf("build run1: %v", err)
	}
	run1, err := OpenTransactionIndexRun(path1)
	if err != nil {
		t.Fatalf("open run1: %v", err)
	}
	store1 := &TransactionIndexStore{runs: []*TransactionIndexRun{run1}, coverage: 50}
	f.replaceTransactionIndexStore(store1)

	entries2 := buildOrderedV4TestEntries(128, 0, 50, 12, 1)
	path2 := filepath.Join(dir, "run2.gtxi")
	if _, err := BuildTransactionIndexRun(path2, TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 0,
		EndBlock:   50,
		Iterate:    transactionIndexTestIterator(entries2),
	}); err != nil {
		t.Fatalf("build run2: %v", err)
	}
	run2, err := OpenTransactionIndexRun(path2)
	if err != nil {
		t.Fatalf("open run2: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = f.TransactionIndexCoverage()
				_ = f.TransactionIndexTail()
				e := entries1[(id+i)%len(entries1)]
				got, err := f.TransactionIndexCandidatesSince(e.Hash, 0)
				if err != nil || len(got) == 0 {
					errCh <- err
					return
				}
			}
		}(g)
	}
	f.replaceTransactionIndexStore(&TransactionIndexStore{runs: []*TransactionIndexRun{run2}, coverage: 50})
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reader error: %v", err)
	}
}

func BenchmarkTransactionIndexRunCandidatesV3(b *testing.B) {
	dir := b.TempDir()
	entries := buildOrderedV4TestEntries(32768, 72_000_000, 65_536, 16, 42)
	runPath := filepath.Join(dir, "bench_v3.gtxi")
	if _, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
		PrefixBits: 12,
		StartBlock: 72_000_000,
		EndBlock:   72_065_536,
		Iterate:    transactionIndexTestIterator(entries),
	}); err != nil {
		b.Fatalf("build bench run: %v", err)
	}

	var miss [32]byte
	miss[0] = 0xde
	miss[1] = 0xad

	b.Run("mmap_miss", func(b *testing.B) {
		run, err := OpenTransactionIndexRun(runPath)
		if err != nil {
			b.Fatal(err)
		}
		defer run.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			miss[31] = byte(i)
			miss[30] = byte(i >> 8)
			if _, err := run.Candidates(miss); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("pread_fallback_miss", func(b *testing.B) {
		run, err := OpenTransactionIndexRun(runPath)
		if err != nil {
			b.Fatal(err)
		}
		defer run.Close()
		if run.mmapData != nil {
			_ = munmapTransactionIndexFile(run.mmapData)
			run.mmapData = nil
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			miss[31] = byte(i)
			miss[30] = byte(i >> 8)
			if _, err := run.Candidates(miss); err != nil {
				b.Fatal(err)
			}
		}
	})
}
