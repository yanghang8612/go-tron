package freezer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCompactTransactionIndexTailGeometricMerge(t *testing.T) {
	dir := t.TempDir()
	type expectedEntry struct {
		hash     [32]byte
		location uint64
	}
	var expected []expectedEntry
	for segment := uint64(0); segment < 4; segment++ {
		start := segment * 10
		end := start + 10
		entries := make([]TransactionIndexEntry, 0, 10)
		for block := start; block < end; block++ {
			var hash [32]byte
			binary.BigEndian.PutUint64(hash[:8], (block*17+1)<<16)
			binary.BigEndian.PutUint64(hash[24:], block+1000)
			entries = append(entries, TransactionIndexEntry{Hash: hash, Location: block})
			expected = append(expected, expectedEntry{hash: hash, location: block})
		}
		path := TransactionIndexRunPath(dir, start, end)
		result, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate:    transactionIndexTestIterator(entries),
		})
		if err != nil {
			t.Fatalf("build segment %d: %v", segment, err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatalf("publish segment %d: %v", segment, err)
		}
		for {
			_, _, merged, err := CompactTransactionIndexTail(dir)
			if err != nil {
				t.Fatalf("merge after segment %d: %v", segment, err)
			}
			if !merged {
				break
			}
		}
	}

	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if store.Coverage() != 40 || len(store.runs) != 1 {
		t.Fatalf("merged store coverage=%d runs=%d, want 40/1", store.Coverage(), len(store.runs))
	}
	if got := filepath.Base(store.runs[0].Path()); got != "00000000000000000000-00000000000000000040.gtxi" {
		t.Fatalf("merged filename=%q", got)
	}
	for _, want := range expected {
		locations, err := store.Candidates(want.hash)
		if err != nil {
			t.Fatal(err)
		}
		if len(locations) != 1 || locations[0] != want.location {
			t.Fatalf("candidate %x=%v, want [%d]", want.hash[:8], locations, want.location)
		}
	}
}

func TestCompactTransactionIndexTailRepairsDeferredBacklog(t *testing.T) {
	dir := t.TempDir()
	for segment := uint64(0); segment < 4; segment++ {
		start, end := segment*10, segment*10+10
		var hash [32]byte
		binary.BigEndian.PutUint64(hash[:8], (segment+1)<<16)
		result, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate: transactionIndexTestIterator([]TransactionIndexEntry{{
				Hash: hash, Location: start,
			}}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatal(err)
		}
	}
	merges := 0
	for {
		_, _, merged, err := CompactTransactionIndexTail(dir)
		if err != nil {
			t.Fatal(err)
		}
		if !merged {
			break
		}
		merges++
	}
	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if merges != 3 || len(store.runs) != 1 || store.Coverage() != 40 {
		t.Fatalf("deferred compaction merges=%d runs=%d coverage=%d, want 3/1/40", merges, len(store.runs), store.Coverage())
	}
}

func TestTransactionIndexRunGenerationAdmitsBalancedPeers(t *testing.T) {
	for _, tc := range []struct {
		left, right transactionIndexManifestRun
		want        bool
	}{
		{
			left:  transactionIndexManifestRun{StartBlock: 0, EndBlock: 4_097, CompactionLevelSet: true},
			right: transactionIndexManifestRun{StartBlock: 4_097, EndBlock: 8_193, CompactionLevelSet: true},
			want:  true,
		},
		{
			left:  transactionIndexManifestRun{StartBlock: 0, EndBlock: 8_193, CompactionLevel: 1, CompactionLevelSet: true},
			right: transactionIndexManifestRun{StartBlock: 8_193, EndBlock: 12_290, CompactionLevelSet: true},
			want:  false,
		},
		{
			left:  transactionIndexManifestRun{StartBlock: 0, EndBlock: 5_001},
			right: transactionIndexManifestRun{StartBlock: 5_001, EndBlock: 10_001},
			want:  true,
		},
		{
			left:  transactionIndexManifestRun{StartBlock: 0, EndBlock: 8_192},
			right: transactionIndexManifestRun{StartBlock: 8_192, EndBlock: 12_288, CompactionLevelSet: true},
			want:  false,
		},
	} {
		if got := transactionIndexRunsCanMerge(tc.left, tc.right); got != tc.want {
			t.Fatalf("merge eligibility left=%+v right=%+v got=%t, want %t", tc.left, tc.right, got, tc.want)
		}
	}
}

func TestTransactionIndexBaseCompactionLevelMatchesMaintenanceLeaves(t *testing.T) {
	for _, tc := range []struct {
		blocks uint64
		want   uint32
	}{
		{blocks: 1, want: 0},
		{blocks: 8_192, want: 0},
		{blocks: 8_193, want: 1},
		{blocks: 65_536, want: 3},
		{blocks: 1_000_003, want: 7},
	} {
		if got := transactionIndexBaseCompactionLevel(tc.blocks); got != tc.want {
			t.Fatalf("base compaction level blocks=%d got=%d, want %d", tc.blocks, got, tc.want)
		}
	}
}

func TestCompactTransactionIndexTailMergesPrimeSegmentBalancedChunks(t *testing.T) {
	dir := t.TempDir()
	start := uint64(0)
	for leaf := 0; leaf < 8; leaf++ {
		blocks := uint64(4_096)
		if leaf%2 == 0 {
			blocks++
		}
		end := start + blocks
		var hash [32]byte
		binary.BigEndian.PutUint64(hash[24:], uint64(leaf+1))
		result, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate: transactionIndexTestIterator([]TransactionIndexEntry{{
				Hash: hash, Location: start,
			}}),
		})
		if err != nil {
			t.Fatalf("build balanced leaf %d: %v", leaf, err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatalf("publish balanced leaf %d: %v", leaf, err)
		}
		for {
			_, _, merged, err := CompactTransactionIndexTail(dir)
			if err != nil {
				t.Fatalf("compact balanced leaf %d: %v", leaf, err)
			}
			if !merged {
				break
			}
		}
		start = end
	}
	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if len(store.runs) != 1 || store.Coverage() != 4*8_193 {
		t.Fatalf("balanced prime compaction runs=%d coverage=%d, want 1/%d", len(store.runs), store.Coverage(), 4*8_193)
	}
}

func TestCompactTransactionIndexTailContextCancelKeepsManifest(t *testing.T) {
	dir := t.TempDir()
	const rowsPerRun = 50_000
	for segment := uint64(0); segment < 2; segment++ {
		entries := make([]TransactionIndexEntry, rowsPerRun)
		for i := range entries {
			binary.BigEndian.PutUint64(entries[i].Hash[:8], uint64(i)+1)
			entries[i].Location = segment * 10
		}
		result, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, segment*10, segment*10+10), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: segment * 10,
			EndBlock:   segment*10 + 10,
			Iterate:    transactionIndexTestIterator(entries),
		})
		if err != nil {
			t.Fatalf("build run %d: %v", segment, err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatalf("publish run %d: %v", segment, err)
		}
	}
	manifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
	before, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, merged, err := CompactTransactionIndexTailContext(ctx, dir)
		if merged && err == nil {
			err = errors.New("merge unexpectedly published before cancellation")
		}
		done <- err
	}()
	runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
	deadline := time.After(2 * time.Second)
	for {
		matches, err := filepath.Glob(filepath.Join(runsDir, ".tx-index-*.tmp"))
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) > 0 {
			cancel()
			break
		}
		select {
		case err := <-done:
			t.Fatalf("merge completed before cancellation hook: %v", err)
		case <-deadline:
			t.Fatal("timed out waiting for merge build")
		case <-time.After(time.Millisecond):
		}
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled merge error=%v, want context cancellation", err)
	}
	after, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Fatal("canceled merge changed transaction-index manifest")
	}
	if _, err := os.Stat(TransactionIndexRunPath(dir, 0, 20)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled merge published merged run: %v", err)
	}
}

func TestVerifyTransactionIndexBuildResultContextPreservesLegacyWrapper(t *testing.T) {
	dir := t.TempDir()
	result, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, 0, 1), TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 0,
		EndBlock:   1,
		Iterate: transactionIndexTestIterator([]TransactionIndexEntry{{
			Hash: [32]byte{1}, Location: 0,
		}}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := verifyTransactionIndexBuildResultContext(ctx, dir, result); !errors.Is(err, context.Canceled) {
		t.Fatalf("context verification error=%v, want cancellation", err)
	}
	if err := verifyTransactionIndexBuildResult(dir, result); err != nil {
		t.Fatalf("legacy background verification: %v", err)
	}
}

func TestCompactTransactionIndexTailMergesDifferentPrefixWidths(t *testing.T) {
	dir := t.TempDir()
	entries := make([]TransactionIndexEntry, 0, 64)
	for segment, prefixBits := range []uint32{8, 12} {
		start, end := uint64(segment*10), uint64(segment*10+10)
		var runEntries []TransactionIndexEntry
		for i := 0; i < 32; i++ {
			var hash [32]byte
			binary.BigEndian.PutUint64(hash[:8], uint64(segment*10_000+i*17+1)<<16)
			binary.BigEndian.PutUint64(hash[8:16], uint64(i)*0x9e3779b97f4a7c15)
			entry := TransactionIndexEntry{Hash: hash, Location: start + uint64(i%10)}
			runEntries = append(runEntries, entry)
			entries = append(entries, entry)
		}
		path := TransactionIndexRunPath(dir, start, end)
		result, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
			PrefixBits: prefixBits,
			StartBlock: start,
			EndBlock:   end,
			Iterate:    transactionIndexTestIterator(runEntries),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, merged, err := CompactTransactionIndexTail(dir); err != nil || !merged {
		t.Fatalf("merge=%v err=%v", merged, err)
	}
	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if len(store.runs) != 1 || store.runs[0].PrefixBits() != 8 {
		t.Fatalf("merged runs=%d prefix=%d, want 1/8", len(store.runs), store.runs[0].PrefixBits())
	}
	for _, entry := range entries {
		locations, err := store.Candidates(entry.Hash)
		if err != nil {
			t.Fatal(err)
		}
		if len(locations) != 1 || locations[0] != entry.Location {
			t.Fatalf("candidate %x = %v, want [%d]", entry.Hash[:8], locations, entry.Location)
		}
	}
}

func TestTransactionIndexOrphanCleanupRecoversPublishedMergeCrash(t *testing.T) {
	dir := t.TempDir()
	var obsolete []string
	for segment := uint64(0); segment < 2; segment++ {
		start, end := segment*10, segment*10+10
		path := TransactionIndexRunPath(dir, start, end)
		result, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate: transactionIndexTestIterator([]TransactionIndexEntry{{
				Hash:     [32]byte{byte(segment + 1)},
				Location: start,
			}}),
		})
		if err != nil {
			t.Fatalf("build segment %d: %v", segment, err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatalf("publish segment %d: %v", segment, err)
		}
		obsolete = append(obsolete, path)
	}
	stale, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatalf("open pre-merge store: %v", err)
	}
	defer stale.Close()
	if _, returnedObsolete, merged, err := CompactTransactionIndexTail(dir); err != nil || !merged {
		t.Fatalf("publish merged manifest: merged=%v err=%v", merged, err)
	} else if len(returnedObsolete) != len(obsolete) {
		t.Fatalf("obsolete paths=%v, want %v", returnedObsolete, obsolete)
	}
	if _, err := cleanupUnreferencedTransactionIndexRuns(dir, stale); err == nil {
		t.Fatal("orphan cleanup accepted a pre-merge selected store")
	}
	// Model an abrupt exit after manifest publication: the caller never gets a
	// chance to unlink returnedObsolete. Reopening selects only the merged run.
	for _, path := range obsolete {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("crash orphan %q missing before recovery: %v", path, err)
		}
	}
	selected, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatalf("reopen selected store: %v", err)
	}
	defer selected.Close()
	if selected.Coverage() != 20 || len(selected.runs) != 1 {
		t.Fatalf("selected coverage/runs=%d/%d, want 20/1", selected.Coverage(), len(selected.runs))
	}

	// A complete run beyond manifest coverage may be an interrupted future
	// build. It must survive cleanup so a later publication can recover it.
	futurePath := TransactionIndexRunPath(dir, 20, 30)
	if _, err := BuildTransactionIndexRun(futurePath, TransactionIndexBuildOptions{
		PrefixBits: 8,
		StartBlock: 20,
		EndBlock:   30,
		Iterate: transactionIndexTestIterator([]TransactionIndexEntry{{
			Hash:     [32]byte{3},
			Location: 20,
		}}),
	}); err != nil {
		t.Fatalf("build future recovery run: %v", err)
	}
	unknownPath := filepath.Join(filepath.Dir(futurePath), "operator-note.gtxi")
	if err := os.WriteFile(unknownPath, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cleanupUnreferencedTransactionIndexRunsContext(canceled, dir, selected); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled orphan cleanup error=%v, want context cancellation", err)
	}
	for _, path := range obsolete {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("canceled cleanup removed %q: %v", path, err)
		}
	}

	cleanup, err := cleanupUnreferencedTransactionIndexRuns(dir, selected)
	if err != nil {
		t.Fatalf("clean crash orphans: %v", err)
	}
	if cleanup.Files != 2 || cleanup.Bytes == 0 {
		t.Fatalf("cleanup=%+v, want two non-empty obsolete runs", cleanup)
	}
	for _, path := range obsolete {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("obsolete run %q survived cleanup: %v", path, err)
		}
	}
	for _, path := range []string{selected.runs[0].Path(), futurePath, unknownPath} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("protected run %q removed: %v", path, err)
		}
	}
}

func TestParseTransactionIndexRunFilenameStrict(t *testing.T) {
	valid := "00000000000000000001-00000000000000000002.gtxi"
	if start, end, ok := parseTransactionIndexRunFilename(valid); !ok || start != 1 || end != 2 {
		t.Fatalf("parse valid run=%d/%d/%v", start, end, ok)
	}
	for _, name := range []string{
		"1-2.gtxi",
		"00000000000000000002-00000000000000000001.gtxi",
		"00000000000000000001-00000000000000000002.gtxi.bak",
		"0000000000000000000x-00000000000000000002.gtxi",
	} {
		if _, _, ok := parseTransactionIndexRunFilename(name); ok {
			t.Fatalf("accepted non-canonical run filename %q", name)
		}
	}
}

func TestMergeTransactionIndexRunsPreservesFingerprintCollisions(t *testing.T) {
	dir := t.TempDir()
	makeHash := func(tail byte) [32]byte {
		var hash [32]byte
		copy(hash[:16], []byte("same-prefix-fp!!"))
		hash[31] = tail
		return hash
	}
	leftEntry := TransactionIndexEntry{Hash: makeHash(1), Location: 1}
	rightEntry := TransactionIndexEntry{Hash: makeHash(2), Location: 2}
	for i, run := range []struct {
		start, end uint64
		entry      TransactionIndexEntry
	}{{0, 2, leftEntry}, {2, 4, rightEntry}} {
		path := TransactionIndexRunPath(dir, run.start, run.end)
		result, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: run.start,
			EndBlock:   run.end,
			Iterate:    transactionIndexTestIterator([]TransactionIndexEntry{run.entry}),
		})
		if err != nil {
			t.Fatalf("build %d: %v", i, err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if _, _, merged, err := CompactTransactionIndexTail(dir); err != nil || !merged {
		t.Fatalf("merge=%v err=%v", merged, err)
	}
	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for i, entry := range []TransactionIndexEntry{leftEntry, rightEntry} {
		locations, err := store.Candidates(entry.Hash)
		if err != nil {
			t.Fatal(err)
		}
		if len(locations) != 2 {
			t.Fatalf("collision candidate %d=%v, want both locations", i, locations)
		}
	}
	if err := store.runs[0].Verify(); err != nil {
		t.Fatal(fmt.Errorf("verify merged collision run: %w", err))
	}
}

func TestMergeTransactionIndexRunsPreservesCollisionsAcrossPrefixWidths(t *testing.T) {
	dir := t.TempDir()
	makeHash := func(tail byte) [32]byte {
		var hash [32]byte
		copy(hash[:16], []byte("same-route-bits!"))
		hash[31] = tail
		return hash
	}
	entries := []TransactionIndexEntry{
		{Hash: makeHash(1), Location: 1},
		{Hash: makeHash(2), Location: 2},
	}
	for i, prefixBits := range []uint32{8, 12} {
		start := uint64(i * 2)
		result, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, start+2), TransactionIndexBuildOptions{
			PrefixBits: prefixBits,
			StartBlock: start,
			EndBlock:   start + 2,
			Iterate:    transactionIndexTestIterator(entries[i : i+1]),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := PublishTransactionIndexRun(dir, result); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, merged, err := CompactTransactionIndexTail(dir); err != nil || !merged {
		t.Fatalf("merge=%v err=%v", merged, err)
	}
	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, entry := range entries {
		locations, err := store.Candidates(entry.Hash)
		if err != nil {
			t.Fatal(err)
		}
		if len(locations) != 2 {
			t.Fatalf("collision candidates for %x = %v, want both locations", entry.Hash[:16], locations)
		}
	}
}

func TestCompactTransactionIndexDrainsMismatchedLevelsAndLegacyV2Runs(t *testing.T) {
	t.Run("mismatched_levels_L3_L0_L1_L2_L3", func(t *testing.T) {
		dir := t.TempDir()
		levels := []uint32{3, 0, 1, 2, 3}
		var all []TransactionIndexEntry
		var manifestRuns []transactionIndexManifestRun
		for i, lvl := range levels {
			start := uint64(i * 100)
			end := start + 100
			entries := buildOrderedV3TestEntries(40, start, 100, 16, byte(i+1))
			all = append(all, entries...)
			res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
				PrefixBits: 8,
				StartBlock: start,
				EndBlock:   end,
				Iterate:    transactionIndexTestIterator(entries),
			}, transactionIndexVersionV2)
			if err != nil {
				t.Fatalf("build run %d: %v", i, err)
			}
			manifestRuns = append(manifestRuns, transactionIndexManifestRun{
				File:               filepath.Base(res.Path),
				StartBlock:         res.StartBlock,
				EndBlock:           res.EndBlock,
				Rows:               res.Rows,
				CompactionLevel:    lvl,
				CompactionLevelSet: true,
			})
		}
		base := filepath.Join(dir, transactionIndexDirectoryName)
		if err := writeTransactionIndexManifest(base, transactionIndexManifest{
			Version: transactionIndexManifestVersion,
			Runs:    manifestRuns,
		}); err != nil {
			t.Fatal(err)
		}

		merges := 0
		for {
			_, _, merged, err := CompactTransactionIndexTail(dir)
			if err != nil {
				t.Fatalf("merge %d: %v", merges, err)
			}
			if !merged {
				break
			}
			merges++
		}
		if merges != len(levels)-1 {
			t.Fatalf("merges=%d, want %d", merges, len(levels)-1)
		}
		store, err := OpenTransactionIndexStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		if len(store.runs) != 1 || store.runs[0].Version() != transactionIndexVersion || !store.manifestRuns[0].CompactionLevelSet {
			t.Fatalf("final store runs=%d v=%d levelSet=%t", len(store.runs), store.runs[0].Version(), store.manifestRuns[0].CompactionLevelSet)
		}
		if err := store.runs[0].Verify(); err != nil {
			t.Fatal(err)
		}
		for _, entry := range all {
			locs, err := store.Candidates(entry.Hash)
			if err != nil || len(locs) == 0 || locs[0] != entry.Location {
				t.Fatalf("lookup %x = %v err=%v, want %d", entry.Hash[:8], locs, err, entry.Location)
			}
		}
	})

	t.Run("legacy_compaction_level_boundary", func(t *testing.T) {
		dir := t.TempDir()
		specs := []struct {
			blocks   uint64
			levelSet bool
			level    uint32
			version  uint32
		}{
			{blocks: 4_096, levelSet: false, version: transactionIndexVersionV2},
			{blocks: 8_192, levelSet: false, version: transactionIndexVersionV2},
			{blocks: 4_096, levelSet: true, level: 0, version: transactionIndexVersionV2},
			{blocks: 8_192, levelSet: true, level: 0, version: transactionIndexVersionV3},
		}
		var all []TransactionIndexEntry
		var manifestRuns []transactionIndexManifestRun
		var start uint64
		for i, sp := range specs {
			end := start + sp.blocks
			entries := buildOrderedV3TestEntries(30, start, sp.blocks, 16, byte(20+i))
			all = append(all, entries...)
			res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
				PrefixBits: 8,
				StartBlock: start,
				EndBlock:   end,
				Iterate:    transactionIndexTestIterator(entries),
			}, sp.version)
			if err != nil {
				t.Fatalf("build run %d: %v", i, err)
			}
			manifestRuns = append(manifestRuns, transactionIndexManifestRun{
				File:               filepath.Base(res.Path),
				StartBlock:         res.StartBlock,
				EndBlock:           res.EndBlock,
				Rows:               res.Rows,
				CompactionLevel:    sp.level,
				CompactionLevelSet: sp.levelSet,
			})
			start = end
		}
		base := filepath.Join(dir, transactionIndexDirectoryName)
		if err := writeTransactionIndexManifest(base, transactionIndexManifest{
			Version: transactionIndexManifestVersion,
			Runs:    manifestRuns,
		}); err != nil {
			t.Fatal(err)
		}

		for {
			_, _, merged, err := CompactTransactionIndexTail(dir)
			if err != nil {
				t.Fatal(err)
			}
			if !merged {
				break
			}
		}
		store, err := OpenTransactionIndexStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		if len(store.runs) != 1 || store.runs[0].Version() != transactionIndexVersion || !store.manifestRuns[0].CompactionLevelSet {
			t.Fatalf("healed legacy boundary runs=%d v=%d levelSet=%t, want 1/%d/true", len(store.runs), store.runs[0].Version(), store.manifestRuns[0].CompactionLevelSet, transactionIndexVersion)
		}
		for _, entry := range all {
			locs, err := store.Candidates(entry.Hash)
			if err != nil || len(locs) == 0 || locs[0] != entry.Location {
				t.Fatalf("lookup %x = %v err=%v, want %d", entry.Hash[:8], locs, err, entry.Location)
			}
		}
	})

	t.Run("strictly_decreasing_V2_upgrades_while_V3_pyramid_stays_stable", func(t *testing.T) {
		buildDescending := func(t *testing.T, version uint32) (string, []TransactionIndexEntry) {
			t.Helper()
			dir := t.TempDir()
			var all []TransactionIndexEntry
			var manifestRuns []transactionIndexManifestRun
			var start uint64
			for idx, blocks := range []uint64{65_536, 32_768, 16_384, 8_192} {
				end := start + blocks
				entries := buildOrderedV3TestEntries(25, start, blocks, 16, byte(40+idx))
				all = append(all, entries...)
				res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
					PrefixBits: 8,
					StartBlock: start,
					EndBlock:   end,
					Iterate:    transactionIndexTestIterator(entries),
				}, version)
				if err != nil {
					t.Fatalf("build v%d run %d: %v", version, idx, err)
				}
				manifestRuns = append(manifestRuns, transactionIndexManifestRun{
					File:               filepath.Base(res.Path),
					StartBlock:         res.StartBlock,
					EndBlock:           res.EndBlock,
					Rows:               res.Rows,
					CompactionLevel:    uint32(3 - idx),
					CompactionLevelSet: true,
				})
				start = end
			}
			base := filepath.Join(dir, transactionIndexDirectoryName)
			if err := writeTransactionIndexManifest(base, transactionIndexManifest{
				Version: transactionIndexManifestVersion,
				Runs:    manifestRuns,
			}); err != nil {
				t.Fatal(err)
			}
			return dir, all
		}

		// Healthy V4 descending pyramid must NOT trigger spurious merges.
		v4Dir, _ := buildDescending(t, transactionIndexVersionV4)
		if _, _, merged, err := CompactTransactionIndexTail(v4Dir); err != nil || merged {
			t.Fatalf("healthy V4 pyramid merged=%t err=%v, want false/nil", merged, err)
		}

		// Descending V2 and V3 pyramids must upgrade every legacy run into V4.
		for _, legacyVer := range []uint32{transactionIndexVersionV2, transactionIndexVersionV3} {
			legacyDir, legacyEntries := buildDescending(t, legacyVer)
			merges := 0
			for {
				_, _, merged, err := CompactTransactionIndexTail(legacyDir)
				if err != nil {
					t.Fatalf("V%d upgrade merge %d: %v", legacyVer, merges, err)
				}
				if !merged {
					break
				}
				merges++
			}
			if merges == 0 {
				t.Fatalf("expected V%d descending pyramid to upgrade into V4", legacyVer)
			}
			store, err := OpenTransactionIndexStore(legacyDir)
			if err != nil {
				t.Fatal(err)
			}
			for i, run := range store.runs {
				if run.Version() != transactionIndexVersion {
					store.Close()
					t.Fatalf("run %d remained V%d after compaction from V%d, want V%d", i, run.Version(), legacyVer, transactionIndexVersion)
				}
			}
			for _, entry := range legacyEntries {
				locs, err := store.Candidates(entry.Hash)
				if err != nil || len(locs) == 0 || locs[0] != entry.Location {
					store.Close()
					t.Fatalf("lookup %x = %v err=%v, want %d", entry.Hash[:8], locs, err, entry.Location)
				}
			}
			store.Close()
		}
	})

	t.Run("fragmented_runs_fast_drain_and_freezer_converges_to_logN_V3", func(t *testing.T) {
		// Unit-test fast-drain prioritization: 70 small V2 fragments on the left
		// and 2 giant equal-level V3 runs on the right (20M rows each).
		runs := make([]transactionIndexManifestRun, 0, 72)
		versions := make([]uint32, 0, 72)
		var start uint64
		for i := 0; i < 70; i++ {
			end := start + TransactionIndexCompactionLeafBlocks
			runs = append(runs, transactionIndexManifestRun{
				File:               filepath.Base(TransactionIndexRunPath("", start, end)),
				StartBlock:         start,
				EndBlock:           end,
				Rows:               500_000,
				CompactionLevel:    uint32(i % 4), // deliberately mismatched levels
				CompactionLevelSet: i%2 == 0,
			})
			versions = append(versions, transactionIndexVersionV2)
			start = end
		}
		for i := 0; i < 2; i++ {
			end := start + 256*TransactionIndexCompactionLeafBlocks
			runs = append(runs, transactionIndexManifestRun{
				File:               filepath.Base(TransactionIndexRunPath("", start, end)),
				StartBlock:         start,
				EndBlock:           end,
				Rows:               20_000_000,
				CompactionLevel:    8,
				CompactionLevelSet: true,
			})
			versions = append(versions, transactionIndexVersion)
			start = end
		}
		mergeAt, ok, err := selectTransactionIndexMergePairWithVersions(
			transactionIndexManifest{Runs: runs},
			func(i int) (uint32, error) { return versions[i], nil },
			0,
		)
		if err != nil || !ok {
			t.Fatalf("select fast-drain pair ok=%t err=%v", ok, err)
		}
		if mergeAt >= 69 {
			t.Fatalf("selected huge right-side pair at %d instead of draining small V2 fragments first", mergeAt)
		}

		// End-to-end Freezer compaction of 16 fragmented mixed-level V2/V3 runs.
		dir := t.TempDir()
		pattern := []uint32{3, 0, 1, 0, 2, 0, 3, 1, 0, 2, 0, 1, 3, 0, 2, 0}
		var all []TransactionIndexEntry
		var manifestRuns []transactionIndexManifestRun
		start = 0
		for i, lvl := range pattern {
			blocks := uint64(100)
			end := start + blocks
			ver := transactionIndexVersionV2
			if i%5 == 4 {
				ver = transactionIndexVersionV3
			}
			entries := buildOrderedV3TestEntries(20, start, blocks, 16, byte(80+i))
			all = append(all, entries...)
			res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
				PrefixBits: 8,
				StartBlock: start,
				EndBlock:   end,
				Iterate:    transactionIndexTestIterator(entries),
			}, ver)
			if err != nil {
				t.Fatalf("build fragmented run %d: %v", i, err)
			}
			manifestRuns = append(manifestRuns, transactionIndexManifestRun{
				File:               filepath.Base(res.Path),
				StartBlock:         res.StartBlock,
				EndBlock:           res.EndBlock,
				Rows:               res.Rows,
				CompactionLevel:    lvl,
				CompactionLevelSet: i%3 != 0,
			})
			start = end
		}
		base := filepath.Join(dir, transactionIndexDirectoryName)
		if err := writeTransactionIndexManifest(base, transactionIndexManifest{
			Version: transactionIndexManifestVersion,
			Runs:    manifestRuns,
		}); err != nil {
			t.Fatal(err)
		}

		f := testPublishFreezer(t, dir, start)
		defer func() { _ = f.txIndex.Close() }()

		for step := 0; step < len(pattern)+2; step++ {
			stats, err := f.CompactTransactionIndexTailWithStatsContext(context.Background())
			if err != nil {
				t.Fatalf("freezer compact step %d: %v", step, err)
			}
			if !stats.Merged {
				break
			}
		}
		if len(f.txIndex.runs) > 4 {
			t.Fatalf("fragmented store converged to %d runs, want O(log N) <= 4", len(f.txIndex.runs))
		}
		for i, run := range f.txIndex.runs {
			if run.Version() != transactionIndexVersion {
				t.Fatalf("converged run %d has version V%d, want V%d", i, run.Version(), transactionIndexVersion)
			}
			if !f.txIndex.manifestRuns[i].CompactionLevelSet {
				t.Fatalf("converged run %d did not normalize CompactionLevelSet", i)
			}
			if i > 0 && f.txIndex.manifestRuns[i-1].CompactionLevel <= f.txIndex.manifestRuns[i].CompactionLevel {
				t.Fatalf("converged levels not strictly decreasing: %+v", f.txIndex.manifestRuns)
			}
		}
		for _, entry := range all {
			locs, err := f.TransactionIndexCandidates(entry.Hash)
			if err != nil || len(locs) == 0 || locs[0] != entry.Location {
				t.Fatalf("post-compaction lookup %x = %v err=%v, want %d", entry.Hash[:8], locs, err, entry.Location)
			}
		}
	})

	t.Run("fragment_consolidation_respects_context_cancel", func(t *testing.T) {
		dir := t.TempDir()
		const rowsPerRun = 50_000
		var manifestRuns []transactionIndexManifestRun
		for seg := uint64(0); seg < 2; seg++ {
			start, end := seg*100, seg*100+100
			entries := buildOrderedV3TestEntries(rowsPerRun, start, 100, 16, byte(120+seg))
			res, err := buildTransactionIndexRunWithVersion(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
				PrefixBits: 8,
				StartBlock: start,
				EndBlock:   end,
				Iterate:    transactionIndexTestIterator(entries),
			}, transactionIndexVersionV2)
			if err != nil {
				t.Fatal(err)
			}
			manifestRuns = append(manifestRuns, transactionIndexManifestRun{
				File:               filepath.Base(res.Path),
				StartBlock:         res.StartBlock,
				EndBlock:           res.EndBlock,
				Rows:               res.Rows,
				CompactionLevel:    uint32(2 - seg), // strictly decreasing V2 -> Priority 2c
				CompactionLevelSet: true,
			})
		}
		base := filepath.Join(dir, transactionIndexDirectoryName)
		if err := writeTransactionIndexManifest(base, transactionIndexManifest{
			Version: transactionIndexManifestVersion,
			Runs:    manifestRuns,
		}); err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(base, transactionIndexManifestName)
		before, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}

		// 1. Pre-canceled context returns promptly.
		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		if _, _, merged, err := CompactTransactionIndexTailContext(canceledCtx, dir); !errors.Is(err, context.Canceled) || merged {
			t.Fatalf("pre-canceled fragment compaction merged=%t err=%v, want false/context.Canceled", merged, err)
		}

		// 2. Mid-merge cancellation aborts cleanly without mutating manifest.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, merged, err := CompactTransactionIndexTailContext(ctx, dir)
			if merged && err == nil {
				err = errors.New("fragment merge published before cancellation")
			}
			done <- err
		}()
		runsDir := filepath.Join(base, transactionIndexRunsDirectory)
		deadline := time.After(2 * time.Second)
		for {
			matches, err := filepath.Glob(filepath.Join(runsDir, ".tx-index-*.tmp"))
			if err != nil {
				t.Fatal(err)
			}
			if len(matches) > 0 {
				cancel()
				break
			}
			select {
			case err := <-done:
				t.Fatalf("fragment merge completed before cancellation hook: %v", err)
			case <-deadline:
				t.Fatal("timed out waiting for fragment merge temp file")
			case <-time.After(time.Millisecond):
			}
		}
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-merge cancel err=%v, want context.Canceled", err)
		}
		after, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(after) != string(before) {
			t.Fatal("canceled fragment compaction modified manifest")
		}
	})
}
