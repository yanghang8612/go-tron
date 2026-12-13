package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	coretypes "github.com/tronprotocol/go-tron/core/types"
)

type transactionReplayStore struct {
	*freezerWriter
	reads        int
	failPublish  error
	afterPublish func()
}

func (s *transactionReplayStore) Ancient(kind string, number uint64) ([]byte, error) {
	if kind == rawdbAncientBlocks {
		s.reads++
	}
	return s.freezerWriter.Ancient(kind, number)
}

func (s *transactionReplayStore) PublishTransactionIndexRun(result rawdbfreezer.TransactionIndexBuildResult) error {
	if s.failPublish != nil {
		return s.failPublish
	}
	if err := s.freezerWriter.PublishTransactionIndexRun(result); err != nil {
		return err
	}
	if s.afterPublish != nil {
		s.afterPublish()
	}
	return nil
}

func newTransactionReplayFixture(t *testing.T) (*Runner, *transactionReplayStore, []common.Hash) {
	t.Helper()
	chain := newFakeChain()
	t.Cleanup(func() { _ = chain.db.Close() })
	fz := newFreezer(t)
	var hashes []common.Hash
	for n := uint64(0); n < 4; n++ {
		body, err := coretypes.UnmarshalBlockBorrowed(auditTransactionBlockBytes(n))
		if err != nil {
			t.Fatal(err)
		}
		hash := body.Transactions()[0].Hash()
		hashes = append(hashes, hash)
		if err := rawdb.WriteTransactionIndex(chain.db, hash[:], n); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
		SegmentBlocks: 4, FrameBlocks: 2, SourceHead: 4, Online: true,
		Source: func(kind string, number uint64) ([]byte, error) {
			if kind == rawdbAncientBlocks {
				return auditTransactionBlockBytes(number), nil
			}
			if kind == rawdbAncientStateRoots {
				return stateRootBytes(number), nil
			}
			return nil, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	store := &transactionReplayStore{freezerWriter: &freezerWriter{AncientReader: rawdb.NewFreezerReader(fz), f: fz}}
	r := New(chain, store, Config{Enabled: true, V2Enabled: true, TransactionIndexEnabled: true, V2SegmentBlocks: 4, TransactionIndexPrefixBits: 8, SyncActive: func() bool { return true }})
	return r, store, hashes
}

func TestTransactionIndexReplayReadsBodiesOnceAndPreservesColdLookups(t *testing.T) {
	r, store, hashes := newTransactionReplayFixture(t)
	if changed, err := r.MaintainTransactionIndexOnce(); err != nil || !changed {
		t.Fatalf("build/prune = %t/%v", changed, err)
	}
	if store.reads != 4 {
		t.Fatalf("read %d bodies, want one pass over four blocks", store.reads)
	}
	for number, hash := range hashes {
		if _, ok, err := rawdb.ReadTransactionIndexStrict(rawdb.NewChainDB(r.chain.DB(), nil), hash[:]); err != nil || ok {
			t.Fatalf("hot index %d remains: ok=%v err=%v", number, ok, err)
		}
		locations, err := store.f.TransactionIndexCandidates(hash)
		want, _ := rawdb.EncodeTransactionLocation(uint64(number), 0)
		if err != nil || len(locations) != 1 || locations[0] != want {
			t.Fatalf("cold lookup %d = %v/%v", number, locations, err)
		}
	}
	if p, ok, err := rawdb.ReadStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune); err != nil || !ok || p != 4 {
		t.Fatalf("durable prune = %d/%t/%v", p, ok, err)
	}
	dir, _ := store.AncientDatadir()
	if entries, err := os.ReadDir(filepath.Join(dir, "tx-index", "etl")); err != nil || len(entries) != 0 {
		t.Fatalf("replay/collector scratch leaked: %v/%v", entries, err)
	}
}

func TestTransactionIndexReplayPublicationFailureAndCanceledPruneRecover(t *testing.T) {
	for _, mode := range []string{"publication", "canceled_prune"} {
		t.Run(mode, func(t *testing.T) {
			r, store, hashes := newTransactionReplayFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "publication" {
				store.failPublish = errors.New("injected publish failure")
			} else {
				store.afterPublish = cancel
			}
			if _, err := r.maintainTransactionIndexOnceContext(ctx); err == nil {
				t.Fatal("injected failure was lost")
			}
			for _, hash := range hashes {
				if got := rawdb.ReadTransactionIndex(rawdb.NewChainDB(r.chain.DB(), nil), hash[:]); got == nil {
					t.Fatal("failed publication/canceled prune deleted hot lookup")
				}
			}
			if p, _, _ := rawdb.ReadStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune); p != 0 {
				t.Fatal("failed prune advanced durable cursor")
			}
			store.failPublish, store.afterPublish = nil, nil
			// A new runner has no in-process replay. The orphan run is verified,
			// published when necessary, and the original body scan repays deletion.
			r = New(r.chain, store, r.cfg)
			store.reads = 0
			if changed, err := r.maintainTransactionIndexOnceContext(context.Background()); err != nil || !changed {
				t.Fatalf("recovery = %t/%v", changed, err)
			}
			if store.reads != 4 {
				t.Fatalf("recovery read %d bodies, want four", store.reads)
			}
			for _, hash := range hashes {
				if _, ok, err := rawdb.ReadTransactionIndexStrict(rawdb.NewChainDB(r.chain.DB(), nil), hash[:]); err != nil || ok {
					t.Fatalf("recovery left hot duplicate: ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

func TestTransactionHashReplayBoundedSpillAndCorruption(t *testing.T) {
	for _, spill := range []bool{false, true} {
		s := &transactionHashReplay{dir: t.TempDir(), limit: 64}
		defer s.close()
		rows := 2
		if spill {
			rows = 19
		}
		var expected []byte
		for n := 0; n < rows; n++ {
			hash := make([]byte, 32)
			binary.BigEndian.PutUint64(hash, uint64(n))
			expected = append(expected, hash...)
			if err := s.append(hash); err != nil {
				t.Fatal(err)
			}
			if cap(s.buffer) > s.limit {
				t.Fatalf("actual allocation %d exceeds budget %d", cap(s.buffer), s.limit)
			}
		}
		if err := s.seal(uint64(rows)); err != nil {
			t.Fatal(err)
		}
		if (s.file != nil) != spill {
			t.Fatalf("unexpected spill %t", s.file != nil)
		}
		var got []byte
		if err := s.iterate(context.Background(), func(hash []byte) error { got = append(got, hash...); return nil }); err != nil || !bytes.Equal(got, expected) {
			t.Fatalf("replay differs: %v", err)
		}
		if spill {
			if _, err := s.file.WriteAt([]byte{0xff}, 8); err != nil {
				t.Fatal(err)
			}
			calls := 0
			if err := s.iterate(context.Background(), func([]byte) error { calls++; return nil }); err == nil || calls != 0 {
				t.Fatalf("corrupt chunk consumed: calls=%d err=%v", calls, err)
			}
		}
	}
}

func TestOnlineBackfillRebuildsStaleUncommittedTxIndexRun(t *testing.T) {
	r, store, newHashes := newTransactionReplayFixture(t)
	dir, err := store.AncientDatadir()
	if err != nil {
		t.Fatal(err)
	}

	// Pre-plant a valid, uncommitted .gtxi run for [0,4) containing STALE
	// transaction hashes (same block range, same row count 4, valid checksums)
	// simulating an orphan fused run left before V1 truncation/replacement.
	staleHashes := make([]common.Hash, 4)
	for i := range staleHashes {
		staleHashes[i][0] = 0xAA
		binary.BigEndian.PutUint64(staleHashes[i][24:], uint64(i+100))
	}
	runPath := rawdbfreezer.TransactionIndexRunPath(dir, 0, 4)
	if _, err := rawdbfreezer.BuildTransactionIndexRun(runPath, rawdbfreezer.TransactionIndexBuildOptions{
		PrefixBits: rawdbfreezer.AdaptiveTransactionIndexPrefixBits(4, 8),
		StartBlock: 0,
		EndBlock:   4,
		Iterate: func(yield func(rawdbfreezer.TransactionIndexEntry) error) error {
			for i, h := range staleHashes {
				loc, err := rawdb.EncodeTransactionLocation(uint64(i), 0)
				if err != nil {
					return err
				}
				if err := yield(rawdbfreezer.TransactionIndexEntry{Hash: h, Location: loc}); err != nil {
					return err
				}
			}
			return nil
		},
	}); err != nil {
		t.Fatalf("pre-build stale uncommitted .gtxi run: %v", err)
	}

	// Online backfill must detect the mismatch against the archived bodies,
	// replace the stale unpublished run, publish the replacement hashes, and
	// prune hot lookups without losing cold resolution.
	changed, err := r.MaintainTransactionIndexOnce()
	if err != nil || !changed {
		t.Fatalf("MaintainTransactionIndexOnce = %v/%v, want true/nil", changed, err)
	}
	for number, hash := range newHashes {
		if _, ok, err := rawdb.ReadTransactionIndexStrict(rawdb.NewChainDB(r.chain.DB(), nil), hash[:]); err != nil || ok {
			t.Fatalf("hot lookup %d remains after online backfill: ok=%v err=%v", number, ok, err)
		}
		locations, err := store.f.TransactionIndexCandidates(hash)
		want, _ := rawdb.EncodeTransactionLocation(uint64(number), 0)
		if err != nil || len(locations) != 1 || locations[0] != want {
			t.Fatalf("cold lookup for replacement tx %d = %v/%v, want [%d]", number, locations, err, want)
		}
	}
	for i, stale := range staleHashes {
		locations, err := store.f.TransactionIndexCandidates(stale)
		if err != nil || len(locations) != 0 {
			t.Fatalf("stale pre-replacement hash %d leaked into published index: %v/%v", i, locations, err)
		}
	}
}

func TestTransactionHashReplaySpillResetOnLateLocationMismatch(t *testing.T) {
	type sortedEntry struct {
		entry rawdbfreezer.TransactionIndexEntry
		block uint64
	}
	sortedFixtureEntries := func(hashes []common.Hash) []sortedEntry {
		entries := make([]sortedEntry, len(hashes))
		for i, h := range hashes {
			loc, err := rawdb.EncodeTransactionLocation(uint64(i), 0)
			if err != nil {
				t.Fatal(err)
			}
			entries[i] = sortedEntry{
				entry: rawdbfreezer.TransactionIndexEntry{Hash: h, Location: loc},
				block: uint64(i),
			}
		}
		sort.Slice(entries, func(i, j int) bool {
			return bytes.Compare(entries[i].entry.Hash[:], entries[j].entry.Hash[:]) < 0
		})
		return entries
	}

	plantLateLocationMismatchRun := func(t *testing.T, runPath string, sorted []sortedEntry) {
		t.Helper()
		stale := make([]rawdbfreezer.TransactionIndexEntry, len(sorted))
		for i, item := range sorted {
			stale[i] = item.entry
		}
		// First 3 sorted entries match BOTH hash and location; 4th entry matches
		// hash but has a wrong ordinal (1 instead of 0) so replay spills on row 3
		// before row 4 trips errRecoveredTransactionIndexMismatch and onReset().
		loc, err := rawdb.EncodeTransactionLocation(sorted[3].block, 1)
		if err != nil {
			t.Fatal(err)
		}
		stale[3].Location = loc
		if _, err := rawdbfreezer.BuildTransactionIndexRun(runPath, rawdbfreezer.TransactionIndexBuildOptions{
			PrefixBits: rawdbfreezer.AdaptiveTransactionIndexPrefixBits(uint64(len(stale)), 8),
			StartBlock: 0,
			EndBlock:   4,
			Iterate: func(yield func(rawdbfreezer.TransactionIndexEntry) error) error {
				for _, e := range stale {
					if err := yield(e); err != nil {
						return err
					}
				}
				return nil
			},
		}); err != nil {
			t.Fatalf("plant late-mismatch run: %v", err)
		}
	}

	t.Run("spillFileCreatedAndRemovedByReset", func(t *testing.T) {
		_, store, hashes := newTransactionReplayFixture(t)
		dir, err := store.AncientDatadir()
		if err != nil {
			t.Fatal(err)
		}
		sorted := sortedFixtureEntries(hashes)
		runPath := rawdbfreezer.TransactionIndexRunPath(dir, 0, 4)
		plantLateLocationMismatchRun(t, runPath, sorted)

		collector, err := etl.NewCollector(etl.Options{TempDir: t.TempDir(), BufferLimit: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		defer collector.Close()
		for _, item := range sorted {
			e := item.entry
			if err := collector.PutEncoded(40, 0, func(key, _ []byte) {
				copy(key[:32], e.Hash[:])
				binary.BigEndian.PutUint64(key[32:], e.Location)
			}); err != nil {
				t.Fatal(err)
			}
		}

		replayDir := t.TempDir()
		replay := &transactionHashReplay{dir: replayDir, limit: 64}
		defer replay.close()

		var (
			firstSpillFile *os.File
			firstSpillPath string
			resetCalled    bool
		)
		res, recovered, err := rawdbfreezer.BuildOrRecoverTransactionIndexRun(
			context.Background(),
			runPath,
			0, 4, 8,
			collector,
			func(entry rawdbfreezer.TransactionIndexEntry) error {
				if err := replay.append(entry.Hash[:]); err != nil {
					return err
				}
				if !resetCalled && replay.rows == 3 {
					if replay.file == nil || replay.spilledBytes == 0 {
						t.Fatalf("expected 3rd matching entry under 64B budget to spill, file=%v spilled=%d", replay.file, replay.spilledBytes)
					}
					firstSpillFile = replay.file
					firstSpillPath = replay.file.Name()
					if _, statErr := os.Stat(firstSpillPath); statErr != nil {
						t.Fatalf("expected spill file %s to exist before reset: %v", firstSpillPath, statErr)
					}
				}
				return nil
			},
			func() {
				if firstSpillPath == "" || firstSpillFile == nil {
					t.Fatal("onReset called before spill file was created")
				}
				if replay.rows != 3 || replay.spilledBytes == 0 {
					t.Fatalf("pre-reset state: rows=%d spilledBytes=%d, want 3/>0", replay.rows, replay.spilledBytes)
				}
				replay.reset()
				resetCalled = true
				if replay.file != nil || len(replay.buffer) != 0 || replay.rows != 0 || replay.spilledBytes != 0 || replay.sealed {
					t.Fatalf("reset did not clear replay state: file=%v bufLen=%d rows=%d spilled=%d sealed=%v",
						replay.file, len(replay.buffer), replay.rows, replay.spilledBytes, replay.sealed)
				}
				if _, statErr := firstSpillFile.Stat(); !errors.Is(statErr, os.ErrClosed) {
					t.Fatalf("reset did not close spill file descriptor %s: stat err=%v, want os.ErrClosed", firstSpillPath, statErr)
				}
				if _, statErr := os.Stat(firstSpillPath); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("reset did not remove spill file %s: stat err=%v", firstSpillPath, statErr)
				}
			},
		)
		if err != nil || recovered || res.Rows != 4 {
			t.Fatalf("BuildOrRecoverTransactionIndexRun = res=%+v recovered=%v err=%v, want rows=4 recovered=false err=nil", res, recovered, err)
		}
		if !resetCalled {
			t.Fatal("expected onReset to be invoked on 4th-entry location mismatch")
		}
		if err := replay.seal(res.Rows); err != nil {
			t.Fatalf("replay.seal(4): %v", err)
		}
		if replay.file == nil || replay.file.Name() == firstSpillPath {
			t.Fatalf("expected fresh spill file after rebuild, got %v (first=%s)", replay.file, firstSpillPath)
		}
		var emitted [][32]byte
		if err := replay.iterate(context.Background(), func(h []byte) error {
			var cp [32]byte
			copy(cp[:], h)
			emitted = append(emitted, cp)
			return nil
		}); err != nil {
			t.Fatalf("replay.iterate: %v", err)
		}
		if len(emitted) != len(sorted) {
			t.Fatalf("replay emitted %d hashes, want %d without duplicates", len(emitted), len(sorted))
		}
		for i, want := range sorted {
			if emitted[i] != want.entry.Hash {
				t.Fatalf("emitted[%d]=%x, want %x", i, emitted[i], want.entry.Hash)
			}
		}
	})

	t.Run("endToEndRunnerPruneAndReopen", func(t *testing.T) {
		r, store, hashes := newTransactionReplayFixture(t)
		dir, err := store.AncientDatadir()
		if err != nil {
			t.Fatal(err)
		}
		sorted := sortedFixtureEntries(hashes)
		plantLateLocationMismatchRun(t, rawdbfreezer.TransactionIndexRunPath(dir, 0, 4), sorted)

		replay := &transactionHashReplay{limit: 64}
		changed, err := r.ensureTransactionIndexCoverageReplay(context.Background(), 4, replay)
		if err != nil || !changed {
			replay.close()
			t.Fatalf("ensureTransactionIndexCoverageReplay = %v/%v, want true/nil", changed, err)
		}
		if !replay.sealed || replay.rows != 4 || replay.file == nil || replay.spilledBytes == 0 {
			replay.close()
			t.Fatalf("unexpected post-rebuild replay state: sealed=%v rows=%d file=%v spilled=%d",
				replay.sealed, replay.rows, replay.file, replay.spilledBytes)
		}
		// Only one active spill file should exist in replay.dir (the pre-reset
		// spill file was closed and removed).
		spillEntries, err := os.ReadDir(replay.dir)
		if err != nil {
			replay.close()
			t.Fatalf("ReadDir(replay.dir): %v", err)
		}
		spillFiles := 0
		for _, entry := range spillEntries {
			if !entry.IsDir() && filepath.Ext(entry.Name()) == ".tmp" {
				spillFiles++
			}
		}
		if spillFiles != 1 {
			replay.close()
			t.Fatalf("expected exactly 1 active spill file after reset+rebuild, found %d (%v)", spillFiles, spillEntries)
		}

		if _, err := r.pruneTransactionIndexDebtReplay(context.Background(), 4, replay); err != nil {
			replay.close()
			t.Fatalf("pruneTransactionIndexDebtReplay: %v", err)
		}
		replay.close()

		if entries, err := os.ReadDir(filepath.Join(dir, "tx-index", "etl")); err != nil || len(entries) != 0 {
			t.Fatalf("expected empty tx-index/etl after close, got entries=%v err=%v", entries, err)
		}

		hotOnlyDB := rawdb.NewChainDB(r.chain.DB(), nil)
		for number, hash := range hashes {
			got, ok, err := rawdb.ReadTransactionIndexStrict(hotOnlyDB, hash[:])
			if err != nil || ok {
				t.Fatalf("hot lookup %d still present after replay prune: got=%d ok=%v err=%v", number, got, ok, err)
			}
		}
		if progress, ok, err := rawdb.ReadStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != 4 {
			t.Fatalf("StageFreezerTxIndexPrune=%d/%v/%v, want 4/true/nil", progress, ok, err)
		}

		if err := store.f.Close(); err != nil {
			t.Fatalf("Close freezer: %v", err)
		}
		reopened, err := rawdbfreezer.NewFreezer(dir, "", false, 2049, FreezerTableSet())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		coldChainDB := rawdb.NewChainDB(r.chain.DB(), rawdb.NewFreezerReader(reopened))
		for number, hash := range hashes {
			wantLoc, _ := rawdb.EncodeTransactionLocation(uint64(number), 0)
			locs, err := reopened.TransactionIndexCandidates(hash)
			if err != nil || len(locs) != 1 || locs[0] != wantLoc {
				t.Fatalf("reopened cold candidates %d = %v/%v, want [%d]", number, locs, err, wantLoc)
			}
			gotBlock, ok, err := rawdb.ReadTransactionIndexStrict(coldChainDB, hash[:])
			if err != nil || !ok || gotBlock != uint64(number) {
				t.Fatalf("reopened ReadTransactionIndexStrict %d = %d/%v/%v, want %d/true/nil", number, gotBlock, ok, err, number)
			}
		}
		if progress, ok, err := rawdb.ReadStageProgress(r.chain.DB(), rawdb.StageFreezerTxIndexPrune); err != nil || !ok || progress != 4 {
			t.Fatalf("reopened StageFreezerTxIndexPrune=%d/%v/%v, want 4/true/nil", progress, ok, err)
		}
	})
}
