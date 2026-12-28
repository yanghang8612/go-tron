package state

import (
	"bytes"
	"errors"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// scratchProbeLatestReader wraps the durable KV latest reader to verify both:
//  1. ContractMetadata is read BEFORE ContractStorage (layout warming precedes
//     the borrowed durable storage pre-image read), and
//  2. Every ContractMetadata read deliberately overwrites scratch with sentinel
//     bytes so any post-storage metadata reload would immediately clobber a
//     borrowed ContractStorage prevValue.
type scratchProbeLatestReader struct {
	store          accountKVPhysicalLatestStore
	domainsRead    []kvdomains.KVDomain
	failStorageErr error
}

func (r *scratchProbeLatestReader) GetLatest(owner tcommon.Address, domain kvdomains.KVDomain, key []byte) ([]byte, bool, error) {
	return r.store.ReadKVLatest(owner, 0, domain, key)
}

func (r *scratchProbeLatestReader) kvLatestForDecodingInto(owner tcommon.Address, generation uint64, domain kvdomains.KVDomain, key []byte, scratch *[tcommon.HashLength]byte) ([]byte, bool, error) {
	r.domainsRead = append(r.domainsRead, domain)
	if domain == kvdomains.ContractStorage && r.failStorageErr != nil {
		return nil, false, r.failStorageErr
	}
	if domain == kvdomains.ContractMetadata && scratch != nil {
		for i := range scratch {
			scratch[i] = 0xee
		}
	}
	if fast, ok := r.store.(accountKVLatestNoCopyIntoPhysicalStore); ok {
		return fast.ReadKVLatestNoCopyInto(owner, generation, domain, key, scratch)
	}
	val, exists, err := r.store.ReadKVLatest(owner, generation, domain, key)
	if err != nil || !exists {
		return val, exists, err
	}
	if domain == kvdomains.ContractStorage && scratch != nil && len(val) == len(scratch) {
		copy(scratch[:], val)
		return scratch[:], true, nil
	}
	return val, true, nil
}

// Regression test for P1-A: warming the contract storage layout before
// readAccountKVLatestBorrowed prevents a cold ContractMetadata reload from
// overwriting s.kvDecodeScratch while preserving pre-mutation error atomicity
// if the subsequent ContractStorage read fails.
func TestPhysicalContractStorageMutationDoesNotClobberKVDecodeScratch(t *testing.T) {
	slot := tcommon.Hash{31: 0x07}
	vDurable := tcommon.Hash{31: 0xaa}
	vLogical := tcommon.Hash{31: 0xbb}
	vUpdated := tcommon.Hash{31: 0xcc}

	setup := func(t *testing.T) (*StateDB, *scratchProbeLatestReader, tcommon.Address, tcommon.Hash) {
		t.Helper()
		addr := testAddr(0xd4)
		meta := &contractpb.SmartContract{
			ContractAddress: addr.Bytes(),
			Name:            "scratch-clobber-regression-contract",
			TrxHash:         bytes.Repeat([]byte{0x42}, 32),
			Version:         1,
		}
		db := NewDatabase(ethrawdb.NewMemoryDatabase())
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		rowKey := s1.LegacyTVMStorageRowKey(addr, slot)
		s1.SetState(addr, slot, vDurable)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		// Seed conflicting logical dirtyStorage, then invalidate ALL per-object
		// and StateDB layout/runtime caches so resolveStorageLayoutForObject
		// must reload ContractMetadata through our scratch-clobbering probe.
		s2.SetState(addr, slot, vLogical)
		obj := s2.stateObjects[addr]
		obj.storageKeyLayoutCached = false
		obj.contractRuntimeLoaded = false
		obj.contractMeta = nil
		delete(s2.contractRuntimeCache, addr)

		probe := &scratchProbeLatestReader{store: s2.accountKVPhysicalLatestStore()}
		s2.accountKVLatestReader = probe
		return s2, probe, addr, rowKey
	}

	assertReadOrder := func(t *testing.T, probe *scratchProbeLatestReader) {
		t.Helper()
		metaIdx, storageIdx := -1, -1
		for i, d := range probe.domainsRead {
			if d == kvdomains.ContractMetadata && metaIdx < 0 {
				metaIdx = i
			}
			if d == kvdomains.ContractStorage && storageIdx < 0 {
				storageIdx = i
			}
		}
		if metaIdx < 0 || storageIdx < 0 || metaIdx > storageIdx {
			t.Fatalf("expected ContractMetadata read before ContractStorage read, got sequence %v", probe.domainsRead)
		}
	}

	assertPrevDurable := func(t *testing.T, s *StateDB, addr tcommon.Address, rowKey tcommon.Hash) {
		t.Helper()
		obj := s.stateObjects[addr]
		entry, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, rowKey[:])
		if !ok {
			t.Fatalf("expected dirty ContractStorage entry for %x", rowKey)
		}
		if !entry.prevLoaded || !entry.prevExists || !bytes.Equal(entry.prev, vDurable[:]) {
			t.Fatalf("corrupted before-image: prevLoaded=%v prevExists=%v prev=%x want=%x",
				entry.prevLoaded, entry.prevExists, entry.prev, vDurable[:])
		}
	}

	t.Run("writeLegacyContractStorageRowKV_write_and_revert", func(t *testing.T) {
		s, probe, addr, rowKey := setup(t)
		snap := s.Snapshot()
		obj := s.stateObjects[addr]
		if err := s.writeLegacyContractStorageRowKV(obj, rowKey, vUpdated, false, nil, false, false); err != nil {
			t.Fatal(err)
		}
		assertReadOrder(t, probe)
		assertPrevDurable(t, s, addr, rowKey)
		// Reverting to pre-mutation snapshot must restore logical dirtyStorage.
		s.RevertToSnapshot(snap)
		if got := s.GetState(addr, slot); got != vLogical {
			t.Fatalf("after revert GetState = %x, want %x", got, vLogical)
		}
		// Re-applying and committing must persist vUpdated cleanly.
		if err := s.writeLegacyContractStorageRowKV(obj, rowKey, vUpdated, false, nil, false, false); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if got, exists, err := rawdb.ReadStateKVLatest(s.db.DiskDB(), addr, 0, kvdomains.ContractStorage, rowKey[:]); err != nil || !exists || !bytes.Equal(got, vUpdated[:]) {
			t.Fatalf("committed storage row = (%x, %v, %v), want %x", got, exists, err, vUpdated[:])
		}
	})

	t.Run("writeLegacyContractStorageRowKV_noop_same_value", func(t *testing.T) {
		s, probe, addr, rowKey := setup(t)
		obj := s.stateObjects[addr]
		if err := s.writeLegacyContractStorageRowKV(obj, rowKey, vDurable, false, nil, false, false); err != nil {
			t.Fatal(err)
		}
		assertReadOrder(t, probe)
		if _, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, rowKey[:]); ok {
			t.Fatalf("no-op write equal to durable value unexpectedly dirtied kvDirty")
		}
		if len(obj.dirtyStorage) != 0 {
			t.Fatalf("expected conflicting dirtyStorage slot to be reconciled on no-op write")
		}
	})

	t.Run("writeLegacyContractStorageRowKV_delete", func(t *testing.T) {
		s, probe, addr, rowKey := setup(t)
		obj := s.stateObjects[addr]
		if err := s.writeLegacyContractStorageRowKV(obj, rowKey, tcommon.Hash{}, true, nil, false, false); err != nil {
			t.Fatal(err)
		}
		assertReadOrder(t, probe)
		assertPrevDurable(t, s, addr, rowKey)
	})

	t.Run("SetAccountKV_write_and_noop", func(t *testing.T) {
		s, probe, addr, rowKey := setup(t)
		if err := s.SetAccountKV(addr, kvdomains.ContractStorage, rowKey[:], vUpdated[:]); err != nil {
			t.Fatal(err)
		}
		assertReadOrder(t, probe)
		assertPrevDurable(t, s, addr, rowKey)

		sNoop, probeNoop, addrNoop, rowKeyNoop := setup(t)
		if err := sNoop.SetAccountKV(addrNoop, kvdomains.ContractStorage, rowKeyNoop[:], vDurable[:]); err != nil {
			t.Fatal(err)
		}
		assertReadOrder(t, probeNoop)
		if _, ok := lookupKVEntry(sNoop.stateObjects[addrNoop].kvDirty, kvdomains.ContractStorage, rowKeyNoop[:]); ok {
			t.Fatalf("SetAccountKV no-op write unexpectedly dirtied kvDirty")
		}
	})

	t.Run("setAccountKVForObjectWithPrev_write", func(t *testing.T) {
		s, probe, addr, rowKey := setup(t)
		obj := s.stateObjects[addr]
		if err := s.setAccountKVForObjectWithPrev(obj, kvdomains.ContractStorage, rowKey[:], vUpdated[:], true, nil, false, false); err != nil {
			t.Fatal(err)
		}
		assertReadOrder(t, probe)
		assertPrevDurable(t, s, addr, rowKey)
	})

	t.Run("DeleteAccountKV", func(t *testing.T) {
		s, probe, addr, rowKey := setup(t)
		if err := s.DeleteAccountKV(addr, kvdomains.ContractStorage, rowKey[:]); err != nil {
			t.Fatal(err)
		}
		assertReadOrder(t, probe)
		assertPrevDurable(t, s, addr, rowKey)
	})

	t.Run("storage_read_error_preserves_dirtyStorage_and_journal_atomicity", func(t *testing.T) {
		injected := errors.New("injected storage pre-image read error")
		for _, op := range []string{"writeLegacy", "SetAccountKV", "DeleteAccountKV"} {
			t.Run(op, func(t *testing.T) {
				s, probe, addr, rowKey := setup(t)
				probe.failStorageErr = injected
				obj := s.stateObjects[addr]
				jLenBefore := s.journal.length()

				var err error
				switch op {
				case "writeLegacy":
					err = s.writeLegacyContractStorageRowKV(obj, rowKey, vUpdated, false, nil, false, false)
				case "SetAccountKV":
					err = s.SetAccountKV(addr, kvdomains.ContractStorage, rowKey[:], vUpdated[:])
				case "DeleteAccountKV":
					err = s.DeleteAccountKV(addr, kvdomains.ContractStorage, rowKey[:])
				}
				if !errors.Is(err, injected) {
					t.Fatalf("%s err = %v, want %v", op, err, injected)
				}
				if len(obj.dirtyStorage) != 1 || s.journal.length() != jLenBefore {
					t.Fatalf("%s mutated state before storage read failure: dirtyStorage=%d journal=%d (want 1, %d)",
						op, len(obj.dirtyStorage), s.journal.length(), jLenBefore)
				}
			})
		}
	})
}
