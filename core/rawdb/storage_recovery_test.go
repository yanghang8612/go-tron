package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func requireStorageSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type failedHotRead struct {
	ethdb.KeyValueStore
	onGet func()
}

func (s failedHotRead) Get([]byte) ([]byte, error) {
	if s.onGet != nil {
		s.onGet()
	}
	return nil, io.ErrUnexpectedEOF
}
func (s failedHotRead) GetNoCopyCachedKeyParts([]byte, []byte) ([]byte, error) {
	return nil, io.ErrUnexpectedEOF
}

func TestStrictBlockDoesNotMaskHotFailure(t *testing.T) {
	a := newFakeAncient()
	hot := NewMemoryDatabase()
	requireStorageSuccess(t, hot.Put(blockKey(3), []byte{1}))
	db := NewChainDB(failedHotRead{hot, func() { a.put(ancientBlocks, 3, []byte{2}) }}, a)
	if _, ok, err := ReadBlockRawStrict(db, 3); ok || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("read %v %v", ok, err)
	}
}

func TestStrictTaposReaders(t *testing.T) {
	hot := NewMemoryDatabase()
	ref := []byte{0, 7}
	key := TaposRefStorageKey(7)
	h := common.Hash{8: 11, 15: 55}
	for _, read := range []func(ethdb.KeyValueReader) ([]byte, bool, error){
		func(r ethdb.KeyValueReader) ([]byte, bool, error) { return ReadTaposRefStrict(r, ref) },
		func(r ethdb.KeyValueReader) ([]byte, bool, error) { return ReadTaposRefNoCopyStrict(r, ref) },
		func(r ethdb.KeyValueReader) ([]byte, bool, error) { return ReadTaposRefByBlockNumStrict(r, 65543) },
	} {
		requireStorageSuccess(t, hot.Delete(key))
		if got, ok, err := read(hot); got != nil || ok || err != nil {
			t.Fatalf("miss %x %v %v", got, ok, err)
		}
		requireStorageSuccess(t, hot.Put(key, []byte{0}))
		if _, _, err := read(hot); err == nil {
			t.Fatal("accepted short slot")
		}
		if _, _, err := read(failedHotRead{KeyValueStore: hot}); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("I/O %v", err)
		}
		requireStorageSuccess(t, WriteTaposRef(hot, 7, h))
		if got, ok, err := read(hot); !ok || err != nil || !bytes.Equal(got, h[8:16]) {
			t.Fatalf("hit %x %v %v", got, ok, err)
		}
	}
	if _, _, err := ReadTaposRefStrict(hot, ref[:1]); err == nil {
		t.Fatal("accepted short reference")
	}
}

func TestClampLatestPbftRequiresCanonicalCertificate(t *testing.T) {
	db := NewMemoryDatabase()
	writeCert := func(n int64, hash common.Hash, view int64, kind corepb.PBFTMessage_DataType) {
		t.Helper()
		payload, err := proto.Marshal(&corepb.PBFTMessage_Raw{MsgType: corepb.PBFTMessage_COMMIT, DataType: kind, ViewN: view, Data: hash[:]})
		requireStorageSuccess(t, err)
		requireStorageSuccess(t, WriteBlockSignData(db, n, &corepb.PBFTCommitResult{Data: payload, Signature: [][]byte{{1}}}))
	}
	for n := int64(4); n <= 7; n++ {
		b := types.NewBlockFromPB(newBlockProto(uint64(n), n*1000))
		requireStorageSuccess(t, WriteBlock(db, b))
		switch n {
		case 4:
			writeCert(4, b.Hash(), 4, corepb.PBFTMessage_BLOCK)
		case 5:
			writeCert(5, b.Hash(), 4, corepb.PBFTMessage_BLOCK)
		case 6:
			writeCert(6, b.Hash(), 6, corepb.PBFTMessage_SRL)
		case 7:
			stale := types.NewBlockFromPB(newBlockProto(7, 7001)).Hash()
			requireStorageSuccess(t, WriteBlockNumber(db, stale, 7))
			writeCert(7, stale, 7, corepb.PBFTMessage_BLOCK)
		}
	}
	for _, cur := range []int64{4, 7, 8, 12} {
		WriteLatestPbftBlockNum(db, cur)
		requireStorageSuccess(t, ClampLatestPbftBlockNum(db, db, 8))
		if n := ReadLatestPbftBlockNum(db); n != 4 {
			t.Fatalf("clamp %d = %d", cur, n)
		}
	}
	requireStorageSuccess(t, DeleteBlockSignData(db, 4))
	requireStorageSuccess(t, ClampLatestPbftBlockNum(db, db, 8))
	if n := ReadLatestPbftBlockNum(db); n != -1 {
		t.Fatalf("unbacked cursor %d", n)
	}
	requireStorageSuccess(t, db.Put(latestPbftBlockNumKey, []byte{1}))
	if err := ClampLatestPbftBlockNum(db, db, 8); err == nil {
		t.Fatal("accepted corrupt cursor")
	}
	if err := ClampLatestPbftBlockNum(failedHotRead{KeyValueStore: db}, db, 8); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("read failure %v", err)
	}
}

type scanOnlyDelete struct{ ethdb.KeyValueStore }

func (scanOnlyDelete) DeleteRange([]byte, []byte) error { return ethdb.ErrTooManyKeys }

type failedRootDelete struct{ ethdb.KeyValueWriter }

func (failedRootDelete) Delete([]byte) error { return io.ErrClosedPipe }

func TestDeleteBlockHashesAboveAndStrictRootDeletion(t *testing.T) {
	for _, db := range []ethdb.KeyValueStore{NewMemoryDatabase(), scanOnlyDelete{NewMemoryDatabase()}} {
		var keep, drop, other common.Hash
		binary.BigEndian.PutUint64(keep[:], 9)
		binary.BigEndian.PutUint64(drop[:], 10)
		other = drop
		other[31] = 1
		for _, h := range []common.Hash{keep, drop, other} {
			requireStorageSuccess(t, WriteBlockNumber(db, h, binary.BigEndian.Uint64(h[:8])))
			requireStorageSuccess(t, WriteBlockStateRoot(db, h, common.Hash{42}))
		}
		requireStorageSuccess(t, DeleteBlockHashesAbove(db, ^uint64(0)))
		requireStorageSuccess(t, DeleteBlockHashesAbove(db, 9))
		for _, h := range []common.Hash{keep, drop, other} {
			for _, key := range [][]byte{blockHashKey(h[:]), blockStateRootKey(h[:])} {
				if ok, err := db.Has(key); err != nil || ok != (h == keep) {
					t.Fatalf("key %x %v %v", key, ok, err)
				}
			}
		}
		if err := DeleteBlockStateRootStrict(failedRootDelete{db}, keep); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("delete error %v", err)
		}
		requireStorageSuccess(t, DeleteBlockStateRootStrict(db, keep))
		if ok, err := db.Has(blockStateRootKey(keep[:])); err != nil || ok {
			t.Fatalf("root remains %v %v", ok, err)
		}
	}
}

func TestResetReplaySingletonsAndRestoreGuard(t *testing.T) {
	db := NewMemoryDatabase()
	for _, key := range [][]byte{pagedDelegationLayoutKey, ancientRestoreAlignmentBoundaryKey, stateCommitmentRestoreMarkerKey, genesisBlackholeAddrKey, stateGenesisRecipeKey} {
		requireStorageSuccess(t, db.Put(key, []byte{0}))
	}
	h := common.Hash{7: 10}
	requireStorageSuccess(t, WriteBlockNumber(db, h, 10))
	requireStorageSuccess(t, ResetMutableStateKeepingRestoreMarkerAbove(db, 9))
	for _, key := range [][]byte{pagedDelegationLayoutKey, ancientRestoreAlignmentBoundaryKey, blockHashKey(h[:])} {
		if ok, err := db.Has(key); err != nil || ok {
			t.Fatalf("stale %q %v %v", key, ok, err)
		}
	}
	for _, key := range [][]byte{stateCommitmentRestoreMarkerKey, genesisBlackholeAddrKey, stateGenesisRecipeKey} {
		if ok, err := db.Has(key); err != nil || !ok {
			t.Fatalf("lost %q %v %v", key, ok, err)
		}
	}
}

func TestStorageMetadataInspectionAndProtection(t *testing.T) {
	for _, tc := range []struct {
		key    []byte
		name   string
		family PhysicalKeyFamily
	}{
		{pagedDelegationLayoutKey, "paged-delegation-layout", PhysicalKeyFamilyChainMetadata},
		{ancientRestoreAlignmentBoundaryKey, "ancient-restore-alignment", PhysicalKeyFamilyChainMetadata},
		{callTraceBlockPrefix, "call-trace-block", PhysicalKeyFamilyStateChangeIndex},
		{callTracePostingPrefix, "call-trace-posting", PhysicalKeyFamilyStateChangeIndex},
		{callTraceMetaPrefix, "call-trace-meta", PhysicalKeyFamilyStateChangeIndex},
		{stateHistoryIndexMetaPrefix, "state-history-index-meta", PhysicalKeyFamilyStateChangeIndex},
	} {
		if inspectKeyspaceFor(tc.key).name != tc.name || ClassifyPhysicalKeyString(string(tc.key)) != tc.family || !IsProtectedStateMutationKey(tc.key) {
			t.Fatalf("unregistered %q", tc.key)
		}
	}
}

func TestExpiryGenerationFollowsCommitAndReset(t *testing.T) {
	db, err := NewPebbleDB(t.TempDir(), 16, 32)
	requireStorageSuccess(t, err)
	defer db.Close()
	v := NewStageProgressValue(5)
	gen := ChainBlockExpiryStageGeneration()
	requireStorageSuccess(t, v.Write(db, StageChainBlockExpiry))
	if ChainBlockExpiryStageGeneration() == gen {
		t.Fatal("direct write did not invalidate")
	}
	for _, store := range []ethdb.KeyValueStore{db, WrapStoreWithCodeSizeIndex(db, NewCodeSizeIndex(64)), WrapStoreWithStorageFilter(db, NewEmptySloadTracker(NewSolidifiedStorageFilter(64, 16), 4))} {
		b := store.NewBatch()
		gen = ChainBlockExpiryStageGeneration()
		requireStorageSuccess(t, DeleteStageProgress(b, StageChainBlockExpiry))
		b.Reset()
		requireStorageSuccess(t, b.Write())
		b.Reset()
		requireStorageSuccess(t, WriteStageProgressWithHash(b, StageChainBlockExpiry, 6, common.Hash{1}))
		if ChainBlockExpiryStageGeneration() != gen {
			t.Fatal("invalidated before commit")
		}
		requireStorageSuccess(t, b.Write())
		b.Close()
		if ChainBlockExpiryStageGeneration() == gen {
			t.Fatal("committed expiry not visible")
		}
	}
	gen = ChainBlockExpiryStageGeneration()
	requireStorageSuccess(t, ResetMutableState(db))
	if ChainBlockExpiryStageGeneration() == gen {
		t.Fatal("reset did not invalidate")
	}
}

type failTraceDelete struct{ ethdb.KeyValueStore }

func (s failTraceDelete) DeleteRange(start, end []byte) error {
	if bytes.HasPrefix(start, callTraceBlockPrefix) {
		return io.ErrClosedPipe
	}
	return s.KeyValueStore.DeleteRange(start, end)
}
func TestOrphanPostingCleanupRetriesWithoutBlockRows(t *testing.T) {
	db := NewMemoryDatabase()
	addr := testCallTraceAddr(1)
	current := callTracePostingKey(0, addr, 1)
	future := callTracePostingKey(1, addr, 3)
	writeFrames := func() {
		frame, err := encodeCallTracePostingFrame([]CallTraceHit{{BlockNum: 9, TxNum: 1, Role: CallTraceRoleFrom}, {BlockNum: 11, TxNum: 2, Role: CallTraceRoleTo}})
		requireStorageSuccess(t, err)
		requireStorageSuccess(t, db.Put(current, frame))
		frame, err = encodeCallTracePostingFrame([]CallTraceHit{{BlockNum: 65536, TxNum: 3, Role: CallTraceRoleTo}})
		requireStorageSuccess(t, err)
		requireStorageSuccess(t, db.Put(future, frame))
	}
	requireStorageSuccess(t, WriteStageProgress(db, StageCallTraceIndex, 9))
	requireStorageSuccess(t, db.Put(callTraceBlockKey(11), []byte{1}))
	writeFrames()
	if _, err := CleanupOrphanedCallTracesAbove(failTraceDelete{db}, 10); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("failure %v", err)
	}
	verify := func() {
		t.Helper()
		if ok, err := db.Has(future); err != nil || ok {
			t.Fatalf("future epoch %v %v", ok, err)
		}
		data, err := db.Get(current)
		requireStorageSuccess(t, err)
		hits, err := decodeCallTracePostingFrame(data)
		if err != nil || len(hits) != 1 || hits[0].BlockNum != 9 {
			t.Fatalf("postings %v %v", hits, err)
		}
	}
	verify()
	requireStorageSuccess(t, db.Delete(callTraceBlockKey(11)))
	writeFrames()
	if changed, err := CleanupOrphanedCallTracesAbove(db, 10); err != nil || !changed {
		t.Fatalf("retry %v %v", changed, err)
	}
	verify()
	if changed, err := CleanupOrphanedCallTracesAbove(db, 10); err != nil || changed {
		t.Fatalf("repeat %v %v", changed, err)
	}
}

type sidecarReleaseFailure struct{ ethdb.KeyValueStore }
type sidecarFailedIterator struct {
	ethdb.Iterator
	released bool
}

func (s sidecarReleaseFailure) NewIterator(prefix, start []byte) ethdb.Iterator {
	return &sidecarFailedIterator{Iterator: s.KeyValueStore.NewIterator(prefix, start)}
}
func (it *sidecarFailedIterator) Release() { it.Iterator.Release(); it.released = true }
func (it *sidecarFailedIterator) Error() error {
	if it.released {
		return io.ErrClosedPipe
	}
	return nil
}

func TestSidecarPresenceSnapshotsAndIteratorErrors(t *testing.T) {
	db, err := NewPebbleDB(t.TempDir(), 16, 32)
	requireStorageSuccess(t, err)
	defer db.Close()
	wrapped := WrapKeyValueStore(db)
	if target, ok := pebbledb.ResolveSSTIngestStore(NewChainDB(wrapped, nil)); !ok || any(target) != db {
		t.Fatal("lost ingest target")
	}
	for _, wrap := range []func(ethdb.KeyValueStore) ethdb.KeyValueStore{
		func(s ethdb.KeyValueStore) ethdb.KeyValueStore {
			return WrapStoreWithCodeSizeIndex(s, NewCodeSizeIndex(64))
		},
		func(s ethdb.KeyValueStore) ethdb.KeyValueStore {
			return WrapStoreWithStorageFilter(s, NewEmptySloadTracker(NewSolidifiedStorageFilter(64, 16), 4))
		},
	} {
		source := wrap(wrapped)
		view, release, err := AcquireStateHistoryReadView(source)
		requireStorageSuccess(t, err)
		if !view.IsPinnedKeyValueView() {
			t.Error("unusable KV-only snapshot")
		}
		requireStorageSuccess(t, release())
		generic := NewMemoryDatabase()
		requireStorageSuccess(t, generic.Put([]byte("k"), []byte{1}))
		if _, ok, err := ReadSyncStagedBlockMetadata(wrap(generic), 1); err != nil || ok {
			t.Fatalf("staged miss %v %v", ok, err)
		}
		seeker := wrap(sidecarReleaseFailure{generic}).(pointread.PrefixSeeker)
		if k, v, ok, err := seeker.SeekPrefix(nil, nil); !errors.Is(err, io.ErrClosedPipe) || ok || k != nil || v != nil {
			t.Fatalf("release error %x %x %v %v", k, v, ok, err)
		}
	}
}

func TestClampLatestPbftLegacyAndHistoricalReplacement(t *testing.T) {
	db := NewMemoryDatabase()
	defer db.Close()
	proof := func(n int64) *corepb.PBFTCommitResult {
		b := types.NewBlockFromPB(newBlockProto(uint64(n), n*1000))
		requireStorageSuccess(t, WriteBlock(db, b))
		data, err := proto.Marshal(&corepb.PBFTMessage_Raw{MsgType: corepb.PBFTMessage_COMMIT, DataType: corepb.PBFTMessage_BLOCK, ViewN: n, Data: b.Hash().Bytes()})
		requireStorageSuccess(t, err)
		return &corepb.PBFTCommitResult{Data: data, Signature: [][]byte{{1}}}
	}
	requireStorageSuccess(t, WriteBlockSignData(db, 90, proof(90)))
	legacy := proof(100)
	raw, err := proto.Marshal(legacy)
	requireStorageSuccess(t, err)
	requireStorageSuccess(t, db.Put(pbftBlockSignKey(100), raw))
	for _, kind := range []string{"legacy", "replacement", "live"} {
		want := int64(90)
		switch kind {
		case "replacement":
			requireStorageSuccess(t, WriteBlockSignData(db, 100, &corepb.PBFTCommitResult{Data: []byte{1}}))
			requireStorageSuccess(t, WriteHistoricalBlockSignData(db, 100, legacy))
		case "live":
			requireStorageSuccess(t, WriteBlockSignData(db, 100, legacy))
			want = 100
		}
		WriteLatestPbftBlockNum(db, 120)
		requireStorageSuccess(t, ClampLatestPbftBlockNum(db, db, 105))
		if got := ReadLatestPbftBlockNum(db); got != want {
			t.Fatalf("%s clamp = %d, want %d", kind, got, want)
		}
	}
	if _, err := DeleteBlockSignDataAbove(db, db, 90); err != nil {
		t.Fatal(err)
	}
	if ok, err := db.Has(pbftLiveBlockSignKey(100)); err != nil || ok {
		t.Fatalf("live marker after cleanup: %t %v", ok, err)
	}
}
