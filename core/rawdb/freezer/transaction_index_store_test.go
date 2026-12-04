package freezer

import "testing"

func TestTransactionIndexStorePublishAndOpen(t *testing.T) {
	ancientDir := t.TempDir()
	var first, second TransactionIndexEntry
	first.Hash[0] = 0x10
	first.Location = transactionLocationMarker | 11<<transactionLocationOrdinalBits
	second.Hash[0] = 0x90
	second.Location = transactionLocationMarker | 22<<transactionLocationOrdinalBits
	path := TransactionIndexRunPath(ancientDir, 0, 100)
	result, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 0,
		EndBlock:   100,
		Iterate:    transactionIndexTestIterator([]TransactionIndexEntry{first, second}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishTransactionIndexRun(ancientDir, result); err != nil {
		t.Fatal(err)
	}
	store, err := OpenTransactionIndexStore(ancientDir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if store.Coverage() != 100 || !store.CoversBlock(99) || store.CoversBlock(100) {
		t.Fatalf("coverage = %d", store.Coverage())
	}
	locations, err := store.Candidates(second.Hash)
	if err != nil {
		t.Fatal(err)
	}
	if len(locations) != 1 || locations[0] != second.Location {
		t.Fatalf("locations = %v", locations)
	}
}

func TestTransactionIndexStoreIgnoresUnpublishedRun(t *testing.T) {
	ancientDir := t.TempDir()
	var entry TransactionIndexEntry
	entry.Hash[0] = 1
	path := TransactionIndexRunPath(ancientDir, 0, 10)
	if _, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 0,
		EndBlock:   10,
		Iterate:    transactionIndexTestIterator([]TransactionIndexEntry{entry}),
	}); err != nil {
		t.Fatal(err)
	}
	store, err := OpenTransactionIndexStore(ancientDir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if store.Coverage() != 0 {
		t.Fatalf("unpublished coverage = %d", store.Coverage())
	}
	locations, err := store.Candidates(entry.Hash)
	if err != nil {
		t.Fatal(err)
	}
	if len(locations) != 0 {
		t.Fatalf("unpublished run returned %v", locations)
	}
}

func TestPublishTransactionIndexRunRejectsGap(t *testing.T) {
	ancientDir := t.TempDir()
	path := TransactionIndexRunPath(ancientDir, 10, 20)
	result, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 10,
		EndBlock:   20,
		Iterate:    transactionIndexTestIterator(nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishTransactionIndexRun(ancientDir, result); err == nil {
		t.Fatal("manifest gap accepted")
	}
}

func TestTransactionIndexStoreCandidatesSinceSkipsOlderRuns(t *testing.T) {
	ancientDir := t.TempDir()
	var oldEntry, midEntry, newEntry TransactionIndexEntry
	oldEntry.Hash[0] = 0x11
	oldEntry.Location = transactionLocationMarker | 50<<transactionLocationOrdinalBits
	midEntry.Hash[0] = 0x22
	midEntry.Location = transactionLocationMarker | 120<<transactionLocationOrdinalBits
	newEntry.Hash[0] = 0x33
	newEntry.Location = transactionLocationMarker | 180<<transactionLocationOrdinalBits

	run1, err := BuildTransactionIndexRun(TransactionIndexRunPath(ancientDir, 0, 100), TransactionIndexBuildOptions{
		PrefixBits: 8, StartBlock: 0, EndBlock: 100,
		Iterate: transactionIndexTestIterator([]TransactionIndexEntry{oldEntry}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishTransactionIndexRun(ancientDir, run1); err != nil {
		t.Fatal(err)
	}
	run2, err := BuildTransactionIndexRun(TransactionIndexRunPath(ancientDir, 100, 200), TransactionIndexBuildOptions{
		PrefixBits: 8, StartBlock: 100, EndBlock: 200,
		Iterate: transactionIndexTestIterator([]TransactionIndexEntry{midEntry, newEntry}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishTransactionIndexRun(ancientDir, run2); err != nil {
		t.Fatal(err)
	}

	store, err := OpenTransactionIndexStore(ancientDir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Close run 0 ([0, 100)): CandidatesSince with minBlock=100 or 150 must
	// stop before probing run 0 and therefore must not fail on the closed file.
	if err := store.runs[0].Close(); err != nil {
		t.Fatal(err)
	}

	got, err := store.CandidatesSince(newEntry.Hash, 150)
	if err != nil {
		t.Fatalf("CandidatesSince(newEntry, 150) err = %v", err)
	}
	if len(got) != 1 || got[0] != newEntry.Location {
		t.Fatalf("CandidatesSince(newEntry, 150) = %v, want [%x]", got, newEntry.Location)
	}
	// midEntry at block 120 is inside run 1 but below minBlock=150 -> filtered out.
	got, err = store.CandidatesSince(midEntry.Hash, 150)
	if err != nil {
		t.Fatalf("CandidatesSince(midEntry, 150) err = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("CandidatesSince(midEntry, 150) = %v, want empty", got)
	}
	// oldEntry in closed run 0 must not be probed when minBlock=100.
	got, err = store.CandidatesSince(oldEntry.Hash, 100)
	if err != nil {
		t.Fatalf("CandidatesSince(oldEntry, 100) err = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("CandidatesSince(oldEntry, 100) = %v, want empty", got)
	}
}
