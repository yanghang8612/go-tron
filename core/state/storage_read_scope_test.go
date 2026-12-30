package state

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// The old live route is the oracle. Both arms receive exactly the same logical
// sequence, but own independent databases, commitments and pending overlays.
func TestCanonicalStorageScopeLifecycleDifferential(t *testing.T) {
	var reference []tcommon.Hash
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			s, err := New(tcommon.Hash{}, NewDatabase(rawdb.WrapKeyValueStore(db)))
			if err != nil {
				t.Fatal(err)
			}
			addr := testAddr(0xfa)
			s.CreateAccount(addr, corepb.AccountType_Contract)
			var slots [16]tcommon.Hash
			for i := range slots {
				slots[i][31] = byte(i + 1)
				if i%4 != 0 {
					s.SetState(addr, slots[i], tcommon.Hash{31: byte(i + 1)})
				}
			}
			if _, err := s.Commit(); err != nil {
				t.Fatal(err)
			}
			buffer := blockbuffer.New(db)
			buffer.SetBaseReadCacheSize(1 << 20)
			s.SetAccountKVIndexStore(buffer)
			commits := s.NewCommitScope()
			defer commits.Discard()
			for block := uint64(1); block <= 12; block++ {
				buffer.BeginBlock(tcommon.Hash{31: byte(block)}, block)
				s.getStateObject(addr).releaseStorage()
				closeScope := func() error { return nil }
				if enabled {
					closeScope, err = s.BeginCanonicalStorageReadScope(block)
					if err != nil || s.storageReadScope == nil {
						t.Fatalf("open %v", err)
					}
					for _, entry := range []struct {
						name string
						copy func() (*StateDB, error)
					}{{"Copy", s.Copy}, {"CopyBlockExecutionBase", s.CopyBlockExecutionBase}} {
						copy, err := entry.copy()
						if err != nil {
							t.Fatalf("%s: %v", entry.name, err)
						}
						if copy.storageReadScope != nil || copy.storageReadScopeReader != nil {
							t.Fatalf("%s inherited canonical scope", entry.name)
						}
					}
				}
				// A completed older commit can flush and prune its pending map
				// after capture. The retained layer and base are a matching cut.
				if block > 1 {
					if err := buffer.FlushUpTo(block-1, db); err != nil {
						t.Fatal(err)
					}
					commits.latestWriter.prunePending(block - 1)
				}
				for i, slot := range slots {
					got, exists := s.GetStateWithExist(addr, slot)
					if i > 0 && (exists != (i%4 != 0) || (exists && got != (tcommon.Hash{31: byte(i + 1)}))) {
						t.Fatalf("slot%d %x/%v", i, got, exists)
					}
				}
				snapshot := s.Snapshot()
				s.SetState(addr, slots[5], tcommon.Hash{0: 0xbb})
				s.RevertToSnapshot(snapshot)
				if got := s.GetState(addr, slots[5]); got != (tcommon.Hash{31: 6}) {
					t.Fatalf("revert %x", got)
				}
				reset := s.Snapshot()
				if err := s.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				if got, exists := s.GetStateWithExist(addr, slots[5]); exists || got != (tcommon.Hash{}) {
					t.Fatalf("reset read old generation: %x/%v", got, exists)
				}
				s.SetState(addr, slots[5], tcommon.Hash{0: 0xcc})
				s.RevertToSnapshot(reset)
				if got := s.GetState(addr, slots[5]); got != (tcommon.Hash{31: 6}) {
					t.Fatalf("reset revert %x", got)
				}
				s.SetState(addr, slots[0], tcommon.Hash{30: byte(block), 31: 1})
				if got := s.GetState(addr, slots[0]); got != (tcommon.Hash{30: byte(block), 31: 1}) {
					t.Fatalf("SSTORE %x", got)
				}
				if err := closeScope(); err != nil {
					t.Fatal(err)
				}
				if s.storageReadScope != nil {
					t.Fatal("scope retained after close")
				}
				root, _, err := s.CommitWithStatsOptionsInScope(commits, CommitOptions{BlockNumber: block})
				if err != nil {
					t.Fatal(err)
				}
				if enabled {
					if root != reference[block-1] {
						t.Fatalf("block%d root %x want %x", block, root, reference[block-1])
					}
				} else {
					reference = append(reference, root)
				}
				if err := commits.FlushLatest(); err != nil {
					t.Fatal(err)
				}
				buffer.CommitBlock()
			}
		})
	}
}

func TestCanonicalStorageScopeRejectsReaderReplacement(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := New(tcommon.Hash{}, NewDatabase(rawdb.WrapKeyValueStore(db)))
	if err != nil {
		t.Fatal(err)
	}
	buffer := blockbuffer.New(db)
	s.SetAccountKVIndexStore(buffer)
	commits := s.NewCommitScope()
	defer commits.Discard()
	buffer.BeginBlock(tcommon.Hash{1}, 1)
	closeScope, err := s.BeginCanonicalStorageReadScope(1)
	if err != nil || s.storageReadScope == nil {
		t.Fatalf("open %v", err)
	}
	defer closeScope()
	s.accountKVLatestReader = &commitScopeLatestReader{state: s, writer: commits.latestWriter}
	if _, _, err := s.readAccountKVLatestForDecoding(testAddr(1), 0, kvdomains.ContractStorage, bytes.Repeat([]byte{1}, 32)); err == nil {
		t.Fatal("replacement reader accepted old scope")
	}
	s.flatLatestReader = &commitScopeLatestReader{state: s, writer: commits.latestWriter}
	if _, _, err := s.readStateKVGeneration(testAddr(1)); err == nil {
		t.Fatal("replacement flat reader accepted old scope")
	}
}

func TestCanonicalStorageScopeCopyDoesNotShareKVGenerationScope(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	database := NewDatabase(rawdb.WrapKeyValueStore(disk))
	seed, err := New(tcommon.Hash{}, database)
	if err != nil {
		t.Fatal(err)
	}
	existing := testAddr(0xb1)
	seed.CreateAccount(existing, corepb.AccountType_Contract)
	for i := byte(0); i < 8; i++ {
		seed.SetState(existing, tcommon.Hash{31: i}, tcommon.Hash{31: i + 1})
	}
	root, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}

	s, err := New(root, database)
	if err != nil {
		t.Fatal(err)
	}
	buffer := blockbuffer.New(disk)
	s.SetAccountKVIndexStore(buffer)
	commits := s.NewCommitScope()
	defer commits.Discard()
	buffer.BeginBlock(tcommon.Hash{1}, 1)

	closeScope, err := s.BeginCanonicalStorageReadScope(1)
	if err != nil || s.storageReadScope == nil {
		t.Fatalf("open scope: %v", err)
	}
	defer func() {
		if err := closeScope(); err != nil {
			t.Fatal(err)
		}
	}()

	execCopy, err := s.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	deepCopy, err := s.Copy()
	if err != nil {
		t.Fatal(err)
	}

	durable := metrics.GetOrRegisterCounter("blockbuffer/storage_read/durable_calls", nil)
	before := durable.Snapshot().Count()
	if _, _, err := execCopy.readStateKVGeneration(testAddr(0xc1)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := deepCopy.readStateKVGeneration(testAddr(0xc2)); err != nil {
		t.Fatal(err)
	}
	if got := durable.Snapshot().Count() - before; got != 0 {
		t.Fatalf("copy readStateKVGeneration used canonical storageReadScope %d times, want 0", got)
	}

	before = durable.Snapshot().Count()
	if _, _, err := s.readStateKVGeneration(testAddr(0xc3)); err != nil {
		t.Fatal(err)
	}
	if got := durable.Snapshot().Count() - before; got == 0 {
		t.Fatal("canonical StateDB did not route readStateKVGeneration through storageReadScope")
	}

	const workers = 4
	workerCopies := make([]*StateDB, workers)
	for i := range workerCopies {
		workerCopies[i], err = execCopy.CopyBlockExecutionBase()
		if err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int, cp *StateDB) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				target := testAddr(byte(0xe0 + workerID*16 + i%16))
				if _, _, err := cp.readStateKVGeneration(target); err != nil {
					errCh <- err
					return
				}
				cp.CreateAccount(target, corepb.AccountType_Normal)
			}
		}(w, workerCopies[w])
	}

	for i := 0; i < 150; i++ {
		if _, _, err := s.readStateKVGeneration(testAddr(byte(0xd0 + i%16))); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.readAccountKVLatestForDecoding(existing, 0, kvdomains.ContractStorage, tcommon.Hash{31: byte(i % 8)}.Bytes()); err != nil {
			t.Fatal(err)
		}
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestCanonicalStorageScopeCachesUnavailableFilterAndResets(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	contract := testAddr(0x88)
	seedDB := NewDatabase(rawdb.WrapKeyValueStore(db))
	seed, err := New(tcommon.Hash{}, seedDB)
	if err != nil {
		t.Fatal(err)
	}
	seed.CreateAccount(contract, corepb.AccountType_Contract)
	if _, err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	buffer := blockbuffer.New(db)
	s, err := New(tcommon.Hash{}, NewDatabase(rawdb.WrapKeyValueStore(db)))
	if err != nil {
		t.Fatal(err)
	}
	s.SetAccountKVIndexStore(buffer)
	commits := s.NewCommitScope()
	defer commits.Discard()

	// Block 1: no storage filter tracker attached -> FilterUnavailable cached true, resets on Close.
	buffer.BeginBlock(tcommon.Hash{1}, 1)
	closeScope, err := s.BeginCanonicalStorageReadScope(1)
	if err != nil || s.storageReadScope == nil {
		t.Fatalf("open scope 1: %v", err)
	}
	scopeRef := s.storageReadScope
	if !scopeRef.FilterUnavailable() {
		t.Fatal("expected FilterUnavailable()=true when no tracker is attached")
	}
	obj := s.getStateObject(contract)
	if obj == nil {
		t.Fatalf("expected existing contract object %s", contract.Hex())
	}
	if s.definitelyAbsentSolidifiedContractStorage(obj, contract, tcommon.Hash{31: 1}.Bytes()) {
		t.Fatal("expected definitelyAbsentSolidifiedContractStorage=false when filter is unavailable")
	}
	if err := closeScope(); err != nil {
		t.Fatal(err)
	}
	if scopeRef.FilterUnavailable() {
		t.Fatal("expected FilterUnavailable()=false after scope Close")
	}
	buffer.CommitBlock()

	// Block 2: attach an enrolled EmptySloadTracker to durable DB -> FilterUnavailable must be false
	// and definitelyAbsentSolidifiedContractStorage can prove solidified absence.
	tracker := rawdb.NewEmptySloadTracker(rawdb.NewSolidifiedStorageFilter(4096, 16), 0)
	cdb := rawdb.NewChainDB(db, nil)
	cdb.SetStorageFilterTracker(tracker)
	defer cdb.SetStorageFilterTracker(nil)
	if _, err := tracker.EnrollContract(cdb.KeyValueStore, contract, 0); err != nil {
		t.Fatalf("EnrollContract: %v", err)
	}
	buffer2 := blockbuffer.New(cdb.KeyValueStore)
	s.SetAccountKVIndexStore(buffer2)
	commits2 := s.NewCommitScope()
	defer commits2.Discard()

	buffer2.BeginBlock(tcommon.Hash{2}, 2)
	closeScope2, err := s.BeginCanonicalStorageReadScope(2)
	if err != nil || s.storageReadScope == nil {
		t.Fatalf("open scope 2: %v", err)
	}
	defer func() { _ = closeScope2() }()
	if s.storageReadScope.FilterUnavailable() {
		t.Fatal("expected FilterUnavailable()=false when tracker is attached")
	}
	if !s.definitelyAbsentSolidifiedContractStorage(obj, contract, tcommon.Hash{31: 2}.Bytes()) {
		t.Fatal("expected definitelyAbsentSolidifiedContractStorage=true for enrolled empty slot")
	}
}
