package rawdb_test

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestPersistentSidecarsLifecycleAndFrontierCheck(t *testing.T) {
	hotDir := t.TempDir()

	hot, err := rawdb.NewPebbleDB(hotDir, 16, 16)
	if err != nil {
		t.Fatalf("NewPebbleDB(hot): %v", err)
	}

	// 1. Default options: .cidx is ON by default, .sflt is OFF by default.
	wrappedDefault, defaultSidecars := rawdb.EnablePersistentSidecars(hot, rawdb.DefaultPersistentSidecarOptions())
	if defaultSidecars == nil || defaultSidecars.CodeSizeIndex() == nil {
		t.Fatalf("expected non-nil default CodeSizeIndex, got %+v", defaultSidecars)
	}
	if defaultSidecars.StorageFilterTracker() != nil {
		t.Fatalf("expected .sflt StorageFilterTracker OFF by default, got %+v", defaultSidecars.StorageFilterTracker())
	}

	// 2. Explicit opt-in (EnableStorageFilter=true / GTRON_ENABLE_STORAGE_FILTER=1): enables .sflt too.
	optIn := rawdb.DefaultPersistentSidecarOptions()
	optIn.EnableStorageFilter = true
	wrapped, sidecars := rawdb.EnablePersistentSidecars(wrappedDefault, optIn)
	if sidecars == nil || sidecars.CodeSizeIndex() == nil || sidecars.StorageFilterTracker() == nil {
		t.Fatalf("expected non-nil opt-in sidecars, got %+v", sidecars)
	}
	// Idempotency check.
	_, sidecars2 := rawdb.EnablePersistentSidecars(wrapped, optIn)
	if sidecars2.CodeSizeIndex() != sidecars.CodeSizeIndex() || sidecars2.StorageFilterTracker() != sidecars.StorageFilterTracker() {
		t.Fatal("EnablePersistentSidecars must be idempotent on an already-wrapped store")
	}

	// Verify batch + PutString forwarding updates both .cidx and .sflt!
	code := bytes.Repeat([]byte{0x60, 0x00}, 128)
	codeHash := common.Keccak256(code)
	codeKey := append([]byte("state-code-v1-"), codeHash[:]...)

	contract := common.Address{0x41, 0xaa, 0xbb, 0xcc}
	accountID := contract.AccountID()
	slotKey := bytes.Repeat([]byte{0x55}, 48)
	slotVal := bytes.Repeat([]byte{0x77}, 32)
	var physKVKey []byte
	physKVKey = append(physKVKey, "kv3-"...)
	physKVKey = append(physKVKey, accountID[:]...)
	physKVKey = binary.BigEndian.AppendUint64(physKVKey, 0)
	physKVKey = binary.BigEndian.AppendUint16(physKVKey, uint16(kvdomains.ContractStorage))
	physKVKey = append(physKVKey, slotKey...)

	// Enroll BEFORE PutString batch write so ObserveSolidifiedKVWrite tracks this enrolled contract.
	if n, err := sidecars.StorageFilterTracker().EnrollContract(wrapped, contract, 0); err != nil || n != 0 {
		t.Fatalf("initial EnrollContract = (%d, %v), want (0, nil)", n, err)
	}

	batch := wrapped.NewBatchWithSize(512)
	sw, ok := batch.(interface{ PutString(string, []byte) error })
	if !ok {
		t.Fatal("sidecar batch must preserve PutString")
	}
	if err := sw.PutString(string(codeKey), code); err != nil {
		t.Fatalf("PutString(code): %v", err)
	}
	if err := sw.PutString(string(physKVKey), slotVal); err != nil {
		t.Fatalf("PutString(kv3): %v", err)
	}
	if err := batch.Write(); err != nil {
		t.Fatalf("batch.Write: %v", err)
	}
	if closer, ok := batch.(interface{ Close() }); ok {
		closer.Close()
	}

	if gotLen, ok := sidecars.CodeSizeIndex().Lookup(codeHash); !ok || gotLen != uint32(len(code)) {
		t.Fatalf("cidx PutString write-through = (%d, %v), want (%d, true)", gotLen, ok, len(code))
	}
	if sidecars.StorageFilterTracker().DefinitelyAbsentInSolidified(contract.AccountID(), 0, slotKey) {
		t.Fatal("FALSE NEGATIVE after PutString batch write")
	}

	// Write a valid StateCommitmentHead and persist sidecars on clean shutdown.
	anchorHash := common.Keccak256([]byte("block-100"))
	head100 := rawdb.NewStateCommitmentHead()
	head100.BlockNum = 100
	head100.BlockHash = anchorHash
	head100.TxNum = 500
	if err := rawdb.WriteStateCommitmentHead(wrapped, head100); err != nil {
		t.Fatalf("WriteStateCommitmentHead: %v", err)
	}
	sidecars.SaveAndClose(wrapped)
	if err := wrapped.Close(); err != nil {
		t.Fatalf("wrapped.Close: %v", err)
	}

	if _, err := os.Stat(filepath.Join(hotDir, rawdb.CodeSizeSidecarFilename)); err != nil {
		t.Fatalf("missing saved .cidx file: %v", err)
	}
	if _, err := os.Stat(filepath.Join(hotDir, rawdb.StorageFilterSidecarFilename)); err != nil {
		t.Fatalf("missing saved .sflt file: %v", err)
	}

	// Reopen with matching StateCommitmentHead and optIn -> both .cidx and .sflt must reload!
	hot2, err := rawdb.NewPebbleDB(hotDir, 16, 16)
	if err != nil {
		t.Fatalf("reopen hot2: %v", err)
	}
	wrappedHot2, reloaded := rawdb.EnablePersistentSidecars(hot2, optIn)
	if gotLen, ok := reloaded.CodeSizeIndex().Lookup(codeHash); !ok || gotLen != uint32(len(code)) {
		t.Fatalf("reloaded .cidx Lookup = (%d, %v), want (%d, true)", gotLen, ok, len(code))
	}
	if !reloaded.StorageFilterTracker().IsEnrolled(contract.AccountID(), 0) {
		t.Fatal("expected contract enrollment restored from matching .sflt frontier")
	}
	if reloaded.StorageFilterTracker().DefinitelyAbsentInSolidified(contract.AccountID(), 0, slotKey) {
		t.Fatal("FALSE NEGATIVE after .sflt reload")
	}

	// Advance StateCommitmentHead without updating .sflt (simulating unclean crash
	// after saving an older .sflt) -> next open must reject stale .sflt fail-closed!
	head101 := rawdb.NewStateCommitmentHead()
	head101.BlockNum = 101
	head101.BlockHash = common.Keccak256([]byte("block-101"))
	head101.TxNum = 505
	if err := rawdb.WriteStateCommitmentHead(wrappedHot2, head101); err != nil {
		t.Fatalf("WriteStateCommitmentHead(101): %v", err)
	}
	reloaded.Detach()
	if err := wrappedHot2.Close(); err != nil {
		t.Fatalf("wrappedHot2.Close: %v", err)
	}

	hot3, err := rawdb.NewPebbleDB(hotDir, 16, 16)
	if err != nil {
		t.Fatalf("reopen hot3: %v", err)
	}
	wrappedHot3, afterDrift := rawdb.EnablePersistentSidecars(hot3, optIn)
	defer func() {
		afterDrift.Detach()
		_ = wrappedHot3.Close()
	}()
	// .cidx is content-addressed immutable so it remains valid across head drift,
	// whereas .sflt MUST be discarded on frontier mismatch!
	if gotLen, ok := afterDrift.CodeSizeIndex().Lookup(codeHash); !ok || gotLen != uint32(len(code)) {
		t.Fatalf("post-drift .cidx Lookup = (%d, %v), want (%d, true)", gotLen, ok, len(code))
	}
	if afterDrift.StorageFilterTracker().IsEnrolled(contract.AccountID(), 0) {
		t.Fatal("stale .sflt with mismatched StateCommitmentHead must be rejected fail-closed")
	}
}

type testUnwrapKeyValueStore struct {
	ethdb.KeyValueStore
}

func (w *testUnwrapKeyValueStore) Unwrap() ethdb.KeyValueStore {
	return w.KeyValueStore
}

func TestSidecarWrappedSSTIngestTargetAndInvalidation(t *testing.T) {
	hotDir := t.TempDir()

	hot, err := rawdb.NewPebbleDB(hotDir, 16, 16)
	if err != nil {
		t.Fatalf("NewPebbleDB(hot): %v", err)
	}
	opts := rawdb.DefaultPersistentSidecarOptions()
	opts.EnableStorageFilter = true
	sidecarStore, sidecars := rawdb.EnablePersistentSidecars(hot, opts)
	defer func() {
		sidecars.Detach()
		_ = sidecarStore.Close()
	}()

	if _, ok := pebbledb.ResolveSSTIngestStore(sidecarStore); !ok {
		t.Fatal("ResolveSSTIngestStore(sidecarStore) returned false")
	}
	wrapped := &testUnwrapKeyValueStore{KeyValueStore: sidecarStore}
	if _, ok := pebbledb.ResolveSSTIngestStore(wrapped); !ok {
		t.Fatal("ResolveSSTIngestStore(Unwrap -> sidecarStore) returned false")
	}

	// Populate sidecars in memory and on disk, then ingest an SST and verify
	// InvalidateSidecarsOnDirectMutation sees through the Unwrap() wrapper.
	codeHash := common.Keccak256([]byte{0x60, 0x01, 0x00})
	sidecars.CodeSizeIndex().Put(codeHash, 3)
	contract := common.Address{0x41, 0xde, 0xad, 0xbe}
	if _, err := sidecars.StorageFilterTracker().EnrollContract(sidecarStore, contract, 0); err != nil {
		t.Fatalf("EnrollContract: %v", err)
	}
	cidxPath := filepath.Join(hotDir, rawdb.CodeSizeSidecarFilename)
	sfltPath := filepath.Join(hotDir, rawdb.StorageFilterSidecarFilename)
	if err := sidecars.CodeSizeIndex().SaveFile(cidxPath); err != nil {
		t.Fatal(err)
	}
	if err := sidecars.StorageFilterTracker().SaveFile(sfltPath, rawdb.StorageFilterMeta{
		SolidifiedBlock: 1,
		SolidifiedHash:  common.Hash{0x01},
	}); err != nil {
		t.Fatal(err)
	}

	session, err := pebbledb.OpenSSTIngestSession(wrapped, pebbledb.SSTWriterOptions{})
	if err != nil {
		t.Fatalf("OpenSSTIngestSession: %v", err)
	}
	if !session.UsesSSTIngest() {
		_ = session.Abort()
		t.Fatal("expected DirectHistoryStore session to use direct SST ingest instead of batch fallback")
	}
	w, err := session.NewShardWriter("test")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put([]byte("acct-v1-testkey"), []byte("val")); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	stats, err := session.Commit()
	if err != nil {
		t.Fatalf("session.Commit: %v", err)
	}
	if !stats.UsedSSTIngest || stats.FilesIngested != 1 {
		t.Fatalf("unexpected SSTIngestStats: %+v", stats)
	}

	rawdb.InvalidateSidecarsOnDirectMutation(wrapped)

	if _, ok := sidecars.CodeSizeIndex().Lookup(codeHash); ok {
		t.Fatal("InvalidateSidecarsOnDirectMutation failed to reset CodeSizeIndex through Unwrap wrapper")
	}
	if sidecars.StorageFilterTracker().IsEnrolled(contract.AccountID(), 0) {
		t.Fatal("InvalidateSidecarsOnDirectMutation failed to reset EmptySloadTracker through Unwrap wrapper")
	}
	if _, err := os.Stat(cidxPath); !os.IsNotExist(err) {
		t.Fatalf("expected .cidx file removed, stat err=%v", err)
	}
	if _, err := os.Stat(sfltPath); !os.IsNotExist(err) {
		t.Fatalf("expected .sflt file removed, stat err=%v", err)
	}
}

func TestEnablePersistentSidecarsPreservesPressureAndDiskEstimate(t *testing.T) {
	for _, enableSflt := range []bool{false, true} {
		name := "cidx_only"
		if enableSflt {
			name = "cidx_and_sflt"
		}
		t.Run(name, func(t *testing.T) {
			hotDir := filepath.Join(t.TempDir(), "chaindata")
			hot, err := pebbledb.New(hotDir, 16, 64, "test-hot", false, pebbledb.Options{})
			if err != nil {
				t.Fatalf("open hot pebble: %v", err)
			}
			defer hot.Close()

			wrapped, sidecars := rawdb.EnablePersistentSidecars(hot, rawdb.PersistentSidecarOptions{
				ExpectedCodeEntries:     64,
				EnableStorageFilter:     enableSflt,
				ExpectedStorageKeys:     1024,
				StorageFilterBitsPerKey: 16,
				AutoEnrollThreshold:     4,
			})
			if sidecars == nil {
				t.Fatal("expected non-nil PersistentSidecars")
			}
			defer sidecars.Detach()

			// Write enough hot-prefix data and compact so hot Pebble reports non-zero
			// disk usage and valid pressure thresholds through the sidecar wrapper.
			val := make([]byte, 4096)
			for i := range val {
				val[i] = byte(i*31 + 7)
			}
			batch := wrapped.NewBatch()
			for i := 0; i < 64; i++ {
				k := append([]byte("b"), byte(i>>8), byte(i))
				if err := batch.Put(k, val); err != nil {
					t.Fatalf("batch.Put: %v", err)
				}
			}
			if err := batch.Write(); err != nil {
				t.Fatalf("batch.Write: %v", err)
			}
			if err := wrapped.Compact([]byte("b"), []byte("c")); err != nil {
				t.Fatalf("wrapped.Compact: %v", err)
			}

			// Hot-prefix EstimateDiskUsage must succeed through sidecar wrappers
			// (previously returned "disk usage estimates unsupported").
			estimator, ok := wrapped.(interface {
				EstimateDiskUsage([]byte, []byte) (uint64, error)
			})
			if !ok {
				t.Fatal("wrapped sidecar store lost EstimateDiskUsage")
			}
			usage, err := estimator.EstimateDiskUsage([]byte("b"), []byte("c"))
			if err != nil {
				t.Fatalf("EstimateDiskUsage failed after EnablePersistentSidecars: %v", err)
			}
			if usage == 0 {
				t.Fatal("expected non-zero EstimateDiskUsage for compacted hot prefix")
			}

			// MaintenancePressure on the wrapped hot store itself must remain active
			// instead of being silently dropped.
			hotPressure := hot.MaintenancePressure()
			provider, ok := wrapped.(interface {
				MaintenancePressure() maintenance.StoragePressure
			})
			if !ok {
				t.Fatal("wrapped sidecar store lost MaintenancePressure")
			}
			wrappedPressure := provider.MaintenancePressure()
			if !hotPressure.Available || hotPressure.L0StopWritesThreshold == 0 {
				t.Fatalf("expected underlying hot Pebble to report available pressure: %+v", hotPressure)
			}
			if !wrappedPressure.Available || wrappedPressure.L0StopWritesThreshold != hotPressure.L0StopWritesThreshold {
				t.Fatalf("wrapped.MaintenancePressure dropped hot Pebble pressure: got %+v, want Available=true L0StopWrites=%d", wrappedPressure, hotPressure.L0StopWritesThreshold)
			}
		})
	}
}
