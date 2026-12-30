package snapshots

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestRewindAndPruneStageBoundaries(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	for kind, stage := range map[SegmentKind]rawdb.StageID{
		SegmentBalanceTrace:   rawdb.StageSnapshotBalanceTracePrune,
		SegmentSectionBloom:   rawdb.StageSnapshotSectionBloomPrune,
		SegmentChainFreezer:   rawdb.StageSnapshotChainLookupPrune,
		SegmentChainIndex:     rawdb.StageSnapshotChainLookupPrune,
		SegmentCallTraceIndex: rawdb.StageCallTraceHotPrune,
		SegmentHistory:        rawdb.StageSnapshotHotPrune,
	} {
		seg := SegmentRef{Kind: kind, FromTxNum: 1, ToTxNum: 12}
		if kind == SegmentHistory {
			seg.Dataset = SegmentDatasetStateDomainChange
		}
		m := newPinnedManager(t.TempDir(), NewManifest(1, 12, []SegmentRef{seg}), nil)
		if err := rawdb.WriteStageProgress(db, stage, 12); err != nil {
			t.Fatal(err)
		}
		if err := m.PreflightRewindManifestWithDB(db, 10, 10, 0); err == nil {
			t.Errorf("allowed %s straddle", kind)
		}
		if kind != SegmentHistory && m.PreflightRewindManifestWithTxNum(10, 0, 10, true) == nil {
			t.Errorf("allowed %s straddle without db", kind)
		}
	}
	legacy := NewManifest(1, 12, []SegmentRef{{Kind: SegmentCallTraceIndex, Dataset: SegmentDatasetCallTraces, FromTxNum: 1, ToTxNum: 12}})
	legacy.Progress = &Progress{}
	mgr := newPinnedManager(t.TempDir(), legacy, nil)
	if err := mgr.PreflightRewindManifestWithTxNum(10, 0, 10, true); err != nil {
		t.Fatal(err)
	}
	if err := mgr.PreflightRewindManifestWithDB(db, 10, 10, 0); err == nil {
		t.Fatal("legacy progress masked independent call-trace prune")
	}
	batch := db.NewBatch()
	if err := ClampSnapshotPruneStagesAbove(db, batch, NewManifest(0, 0, nil), 10); err != nil {
		t.Fatal(err)
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []rawdb.StageID{rawdb.StageSnapshotBalanceTracePrune, rawdb.StageSnapshotSectionBloomPrune, rawdb.StageSnapshotChainLookupPrune} {
		if _, ok, err := rawdb.ReadStageProgress(db, stage); err != nil || ok {
			t.Errorf("stale %s: %v", stage, err)
		}
	}
}

func TestPruneLifecycleStartStopOrder(t *testing.T) {
	for _, l := range []interface {
		Start() error
		Stop() error
	}{
		NewChainLookupPruneLifecycle(nil, ChainLookupPruneLifecycleConfig{}),
		NewSectionBloomPruneLifecycle(nil, SectionBloomPruneLifecycleConfig{}),
		NewBalanceTracePruneLifecycle(nil, BalanceTracePruneLifecycleConfig{}),
	} {
		if l.Stop() != nil || l.Start() != nil || l.Start() == nil || l.Stop() != nil || l.Stop() != nil {
			t.Errorf("invalid lifecycle for %T", l)
		}
	}
}

type pruneDeleteFailure struct {
	ethdb.KeyValueWriter
	key     []byte
	failure error
}

func (d pruneDeleteFailure) Delete(key []byte) error {
	if bytes.Equal(key, d.key) {
		return d.failure
	}
	return d.KeyValueWriter.Delete(key)
}

func TestChainPruneGapLockAndStrictRootFailure(t *testing.T) {
	dir := t.TempDir()
	src := openChainFreezerTestStore(t, t.TempDir())
	defer src.Close()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	var rows []chainFreezerRawTestRow
	for b := uint64(0); b < 3; b++ {
		rows = append(rows, chainFreezerRawTestRow{block: canonicalBoundaryTestBlock(t, b), stateRoot: common.Hash{1}.Bytes()})
	}
	appendChainFreezerRawRows(t, src, rows)
	var refs []SegmentRef
	for _, b := range []uint64{2, 0} {
		fr, err := BuildChainFreezerSegmentFromAncient(src, dir, "", b, b)
		if err != nil {
			t.Fatal(err)
		}
		idx, err := BuildChainIndexSegmentFromChainFreezerSegment(dir, fr, "")
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, fr, idx)
	}
	m := NewManifest(0, 0, refs)
	if _, err := PruneHotChainLookups(db, dir, m); err == nil {
		t.Fatal("pruned before publication")
	}
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	unlock, err := AcquireSnapshotMigrationLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if _, err := PruneHotChainLookups(db, dir, m); err == nil {
		t.Fatal("ignored migration lock")
	}
	capture := new(keyCapture)
	if err := rawdb.WriteBlockStateRoot(capture, rows[0].block.Hash(), common.Hash{1}); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("root delete failed")
	if _, err := PruneHotChainLookupsWithOptions(pruneDeleteFailure{db, capture.key, failure}, dir, m, SnapshotPruneOptions{MigrationLockHeld: true}); !errors.Is(err, failure) {
		t.Fatalf("root failure: %v", err)
	}
	if err := rawdb.WriteBlockNumber(db, rows[1].block.Hash(), 1); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageChainFreezer, 2, rows[2].block.Hash()); err != nil {
		t.Fatal(err)
	}
	result, err := PruneHotChainLookupsWithOptions(db, dir, m, SnapshotPruneOptions{MigrationLockHeld: true, WithProgress: true})
	if err != nil || !result.HasRange || result.ToBlock != 0 {
		t.Fatalf("prune gap: %+v %v", result, err)
	}
	if b, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotChainLookupPrune); err != nil || !ok || b != 0 {
		t.Fatalf("gap stage: %d %v %v", b, ok, err)
	}
}

func TestCanonicalTransactionAliasesAcrossFreezerRestoreAndPrune(t *testing.T) {
	dir := t.TempDir()
	src := openChainFreezerTestStore(t, t.TempDir())
	defer src.Close()
	raw := &corepb.TransactionRaw{Timestamp: 10001, Expiration: 20001}
	raw.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 7, 0x90, 0x03, 3})
	block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: 30001}}, Transactions: []*corepb.Transaction{{RawData: raw}}})
	hashes, n := rawdb.TransactionIndexHashes(block.Transactions()[0])
	if n != 2 {
		t.Fatal("fixture lacks distinct Java hash")
	}
	ret, err := proto.Marshal(&corepb.TransactionRet{BlockNumber: 1, BlockTimeStamp: 30001, Transactioninfo: []*corepb.TransactionInfo{{Id: hashes[1][:], BlockNumber: 1, BlockTimeStamp: 30001}}})
	if err != nil {
		t.Fatal(err)
	}
	genesis := canonicalBoundaryTestBlock(t, 0)
	appendChainFreezerRawRows(t, src, []chainFreezerRawTestRow{{block: genesis}, {block: block, txInfosRaw: ret, stateRoot: common.Hash{1}.Bytes()}})
	fr, err := BuildChainFreezerSegmentFromAncient(src, dir, "", 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := BuildChainIndexSegmentFromChainFreezerSegment(dir, fr, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, legacy := range []bool{false, true} {
		if legacy {
			blocks := []chainIndexBlockEntry{{hash: genesis.Hash()}, {hash: block.Hash(), blockNum: 1}}
			txs := []chainIndexTxEntry{{hash: hashes[0], blockNum: 1}}
			sortChainIndexEntries(blocks, txs)
			idx, err = writeChainIndexSegment(dir, SegmentRef{Kind: SegmentChainIndex, Dataset: SegmentDatasetChainFreezer, FromTxNum: 0, ToTxNum: 1, Path: "chain/legacy.idx"}, blocks, txs)
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := VerifyChainIndexSegmentAgainstChainFreezer(dir, idx, fr); err != nil {
			t.Fatal(err)
		}
		m := NewManifest(0, 0, []SegmentRef{fr, idx})
		if err := PublishManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		mgr, err := OpenManager(dir)
		if err != nil {
			t.Fatal(err)
		}
		hot := rawdb.NewMemoryChainDB()
		defer hot.Close()
		result, err := RestoreChainFreezerIndexes(hot, dir, fr)
		if err != nil || result.TxIndexesRestored != uint64(rawdb.CountTransactionIndexRows(block.Transactions())) {
			t.Fatalf("restore: %+v %v", result, err)
		}
		for i, h := range hashes {
			if got := rawdb.ReadTransactionIndex(hot, h[:]); got == nil || *got != 1 {
				t.Fatalf("missing hot hash %x", h)
			}
			if got, ok, err := mgr.TransactionIndexByHash(h); err != nil || ok != (!legacy || i == 0) || (ok && got.BlockNum != 1) {
				t.Fatalf("cold hash %x: %v %v %v", h, got, ok, err)
			}
		}
		if _, err := PruneHotChainLookups(hot, dir, m); err != nil {
			t.Fatal(err)
		}
		if got := rawdb.ReadTransactionIndex(hot, hashes[1][:]); (got != nil) != legacy {
			t.Fatalf("alias retention legacy=%v: %v", legacy, got)
		}
	}
}

func TestCallTraceImmutableFilesAndOverflowBounds(t *testing.T) {
	dir := t.TempDir()
	build := func() []os.FileInfo {
		ref, err := BuildCallTraceSegmentFromRecords(dir, 1, 1, common.Hash{1}, []*rawdb.CallTraceBlockRecord{{BlockNum: 1, TxCount: 1, Entries: []rawdb.CallTraceBlockEntry{{Addr: testCTAddr(1), Role: rawdb.CallTraceRoleFrom}}}}, []uint64{1})
		if err != nil {
			t.Fatal(err)
		}
		route, err := BuildCallTraceRoutingShard(t.Context(), dir, []SegmentRef{ref})
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckCallTraceRouting(dir, route); err != nil {
			t.Fatal(err)
		}
		var files []os.FileInfo
		for _, r := range []SegmentRef{ref, route} {
			info, err := os.Stat(filepath.Join(dir, r.Path))
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, info)
		}
		return files
	}
	first, second := build(), build()
	for i := range first {
		if !os.SameFile(first[i], second[i]) {
			t.Fatal("immutable file replaced")
		}
	}
	if (&CallTraceSegment{}).validChunkRange(callTraceKeyEntry{firstChunkIdx: math.MaxUint32, chunkCount: 1}) {
		t.Fatal("wrapped chunk range accepted")
	}
	page := make([]byte, 56)
	binary.BigEndian.PutUint64(page[8:], math.MaxUint64)
	binary.BigEndian.PutUint32(page[16:], 1)
	binary.BigEndian.PutUint32(page[20:], 1)
	if _, err := (&CallTraceRoutingReader{dataBytes: 10}).readPage(page, 0); err == nil {
		t.Fatal("wrapped page accepted")
	}
	dirs := map[string]struct{}{}
	if err := recordMissingTraceParent(dirs, filepath.Join(dir, "traces", "missing.cti")); err != nil {
		t.Fatal(err)
	}
	if _, ok := dirs[filepath.Join(dir, "traces")]; !ok {
		t.Fatal("missing retry skipped traces directory")
	}
}

func TestPruneResumeReconcilesRewoundHead(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	if err := rawdb.WriteStageProgress(db, rawdb.StageFinish, 5); err != nil {
		t.Fatal(err)
	}
	stage := rawdb.StageSnapshotBalanceTracePrune
	if err := rawdb.WriteStageProgress(db, stage, 10); err != nil {
		t.Fatal(err)
	}
	stale := NewManifest(0, 0, []SegmentRef{{Kind: SegmentBalanceTrace, FromTxNum: 1, ToTxNum: 10}})
	if err := reconcilePruneResume(db, stale, stage); err == nil {
		t.Fatal("accepted stale manifest above canonical head")
	}
	if _, ok, err := rawdb.ReadStageProgress(db, stage); err != nil || ok {
		t.Fatal("cursor not reconciled")
	}
	if err := reconcilePruneResume(db, NewManifest(0, 0, nil), stage); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyRetainedHotRowsCorruptPayloads(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	defer db.Close()
	dir := t.TempDir()
	owner := balanceTraceTestAddress(1)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(rawdb.WriteBlockBalanceTrace(db, 10, balanceTraceTestBlockTrace(10, 1000)))
	must(rawdb.WriteAccountTrace(db, owner.Bytes(), 10, 0))
	must(rawdb.WriteSectionBloom(db, 0, 42, sectionBloomTestEncodedBit(t, 5)))
	trace, err := BuildBalanceTraceSegmentFromDB(db, dir, "", 10, 10)
	must(err)
	bloom, err := BuildSectionBloomSegmentFromDB(db, dir, "", 0, rawdb.SectionBloomBlockPerSection-1)
	must(err)
	m := NewManifest(0, 0, []SegmentRef{trace, bloom})
	must(PublishManifest(dir, m))
	mgr, err := OpenPinnedManager(dir, m)
	must(err)
	defer mgr.Close()
	verify := func(seg SegmentRef) error { return mgr.VerifyRetainedHotRows(db, seg, 10) }
	must(verify(trace))
	must(verify(bloom))
	corrupt := func(seg SegmentRef) {
		t.Helper()
		if err := verify(seg); err == nil || errors.Is(err, ErrRetainedHotRowMissing) {
			t.Fatalf("corruption classified as %v for %v", err, seg.Kind)
		}
	}
	must(rawdb.WriteAccountTrace(db, owner.Bytes(), 10, 99))
	corrupt(trace)
	must(rawdb.WriteAccountTrace(db, owner.Bytes(), 10, 0))
	bad := balanceTraceTestBlockTrace(10, 1000)
	bad.BlockIdentifier = nil
	must(rawdb.WriteBlockBalanceTrace(db, 10, bad))
	corrupt(trace)
	must(rawdb.WriteSectionBloom(db, 0, 42, nil))
	corrupt(bloom)
	must(rawdb.DeleteSectionBloom(db, 0, 42))
	must(rawdb.DeleteBlockBalanceTrace(db, 10))
	for _, seg := range []SegmentRef{trace, bloom} {
		if err := verify(seg); !errors.Is(err, ErrRetainedHotRowMissing) {
			t.Fatalf("%s missing: %v", seg.Kind, err)
		}
	}
}
