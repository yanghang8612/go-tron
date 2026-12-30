package freezer

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

type measuredEpochSource struct {
	*pebbleEpochChainSource
	end, bytes uint64
}

func (s *measuredEpochSource) OnEpochFrozenWithBytes(end, n uint64) { s.end, s.bytes = end, n }

func TestEpochCanonicalUnknownFieldsAndCoveredEventRecovery(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	env.seedBlocks(0, 16)
	env.setStageFinish(16)
	env.source.solidified.Store(16)
	const last = 15
	var pb corepb.Block
	if err := proto.Unmarshal(env.blocks[last].rawBlock, &pb); err != nil {
		t.Fatal(err)
	}
	// Java sorts unknown fields by tag. Put field 200 before field 199.
	pb.BlockHeader.RawData.ProtoReflect().SetUnknown([]byte{0xc0, 0x0c, 1, 0xb8, 0x0c, 2})
	pb.Transactions[0].RawData.ProtoReflect().SetUnknown([]byte{0xc0, 0x0c, 1, 0xb8, 0x0c, 2})
	raw, err := proto.Marshal(&pb)
	if err != nil {
		t.Fatal(err)
	}
	block, err := coretypes.UnmarshalBlock(raw)
	if err != nil {
		t.Fatal(err)
	}
	canonical := coretypes.CanonicalJavaBlockHash(block)
	tx := block.Transactions()[0]
	if canonical == block.Hash() || tx.Hash() == coretypes.CanonicalJavaTransactionHash(tx) {
		t.Fatal("fixture must have two identities")
	}
	if err := rawdb.WriteBlockEncoded(env.pdb, block, raw); err != nil {
		t.Fatal(err)
	}
	ret := env.blocks[last].ret
	ret.Transactioninfo[0].Id = tx.Hash().Bytes()
	ret.Transactioninfo[0].Log = env.blocks[2].ret.Transactioninfo[0].Log
	receipt, err := proto.Marshal(ret)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionInfosRaw(env.pdb, last, receipt); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := env.source.ReadBlockHashByNumberStrict(last); err != nil || !ok || got != canonical {
		t.Fatalf("canonical boundary: %x %v %v", got, ok, err)
	}
	source := &measuredEpochSource{pebbleEpochChainSource: env.source}
	crash := errors.New("after event manifest")
	opts := ChainEpochFinalizeOptions{Count: 16, FrameBlocks: 4, Workers: 2, TransactionIndexPrefixBits: 8, BuildEventLogs: true, ExternalizeV2ReceiptLogs: true, EventLogPublisher: env.eventPub, Source: source, Freezer: env.fz, AfterEventLogPublish: func(*snapshots.Manifest) error { return crash }}
	if _, err := FinalizeChainEpoch(context.Background(), opts); !errors.Is(err, crash) {
		t.Fatalf("event publish: %v", err)
	}
	if err := rawdb.DeleteStageProgress(env.pdb, rawdb.StageSnapshotEventLogBuild); err != nil {
		t.Fatal(err)
	}
	opts.AfterEventLogPublish = nil
	result, err := FinalizeChainEpoch(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if !result.EventLogSkippedCovered || !result.V2Committed {
		t.Fatalf("did not resume covered range: %+v", result)
	}
	row, ok, err := rawdb.ReadStageProgressRow(env.pdb, rawdb.StageSnapshotEventLogBuild)
	if err != nil || !ok || row.BlockNum != last || row.BlockHash != canonical {
		t.Fatalf("event stage = %+v %v %v", row, ok, err)
	}
	want := uint64(len(raw)+len(receipt)) + 16*epochBlockMetadataOverheadB
	for i := uint64(0); i < last; i++ {
		want += env.blocks[i].totalBytes
	}
	if result.ReclaimedHotBytes != want || source.bytes != want || source.end != 16 || len(source.frozenCalls()) != 0 {
		t.Fatalf("bytes result=%d observer=%d want=%d end=%d", result.ReclaimedHotBytes, source.bytes, want, source.end)
	}
}

type blockedExpiryStore struct {
	*rawdbfreezer.Freezer
	preflight, expire error
	calls             int
}

func (s *blockedExpiryStore) CanExpireV2Tail(n uint64) error {
	if s.preflight != nil {
		return s.preflight
	}
	return s.Freezer.CanExpireV2Tail(n)
}
func (s *blockedExpiryStore) ExpireV2Tail(n uint64) (uint64, uint64, int, error) {
	s.calls++
	if s.expire != nil {
		return 0, 0, 0, s.expire
	}
	return s.Freezer.ExpireV2Tail(n)
}

func TestRetainedExpiryPreflightSnapshotAndDerivedCleanup(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const count = 2048
	env.seedBlocks(0, count)
	env.setStageFinish(count)
	env.source.solidified.Store(count)
	ctx := context.Background()
	if _, err := FinalizeChainEpoch(ctx, ChainEpochFinalizeOptions{Count: count, FrameBlocks: 64, Workers: 2, TransactionIndexPrefixBits: 8, Source: env.source, Freezer: env.fz}); err != nil {
		t.Fatal(err)
	}
	db := env.pdb
	owner := common.Address{0x41, 1}
	trace := &contractpb.BlockBalanceTrace{TransactionBalanceTrace: []*contractpb.TransactionBalanceTrace{{Operation: []*contractpb.TransactionBalanceTrace_Operation{{Address: owner.Bytes()}}}}}
	if err := errors.Join(rawdb.WriteAccountTrace(db, owner.Bytes(), 3, 10), rawdb.WriteBlockBalanceTrace(db, 3, trace), rawdb.WriteBlockSignData(db, 3, &corepb.PBFTCommitResult{Data: []byte{1}}), rawdb.WriteTreeBlockIndex(db, 3, []byte{2}), rawdb.WriteMerkleTreeRootByBlock(db, 3, make([]byte, 32)), rawdb.WriteSectionBloom(db, 0, 3, []byte{1}), rawdb.WriteTreeBlockIndex(db, count, []byte{1})); err != nil {
		t.Fatal(err)
	}
	store := &blockedExpiryStore{Freezer: env.fz}
	r := NewEpochRunner(env.source, store, EpochRunnerConfig{Enabled: true, BlockExpiryWindow: count, SegmentBlocks: count, FrameBlocks: 64})
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 7, env.blocks[7].hash); err != nil {
		t.Fatal(err)
	}
	if n, _, err := r.expireRetainedV2Tail(ctx, count); err != nil || n != 0 || store.calls != 0 {
		t.Fatalf("ran past snapshot %d %v", n, err)
	}
	if err := rawdb.DeleteStageProgress(db, rawdb.StageSnapshotBuild); err != nil {
		t.Fatal(err)
	}
	fault := errors.New("blocked")
	store.preflight = fault
	if _, _, err := r.expireRetainedV2Tail(ctx, count); !errors.Is(err, fault) || store.calls != 0 {
		t.Fatalf("preflight: %v", err)
	}
	store.preflight = nil
	store.expire = fault
	if _, _, err := r.expireRetainedV2Tail(ctx, count); !errors.Is(err, fault) || store.calls != 1 {
		t.Fatalf("failed expiry: %v", err)
	}
	if _, ok, err := rawdb.ReadStageProgress(db, rawdb.StageChainBlockExpiry); ok || err != nil || !rawdb.HasBlockSignData(db, 3) {
		t.Fatal("failed expiry advanced cleanup")
	}
	store.expire = nil
	if n, _, err := r.expireRetainedV2Tail(ctx, count); err != nil || n != count {
		t.Fatalf("expiry: %d %v", n, err)
	}
	_, at := rawdb.ReadAccountTrace(db, owner.Bytes(), 3)
	_, sb, err := rawdb.ReadHotSectionBloomStrict(db, 0, 3)
	if err != nil || at || sb || rawdb.HasBlockBalanceTrace(db, 3) || rawdb.HasBlockSignData(db, 3) || rawdb.ReadTreeBlockIndex(db, 3) != nil || rawdb.ReadMerkleTreeRootByBlock(db, 3) != nil || rawdb.ReadTreeBlockIndex(db, count) == nil {
		t.Fatalf("derived cleanup incomplete or overran boundary, account=%v bloom=%v err=%v", at, sb, err)
	}
	// Simulate a crash after durable tail publication but before cleanup.
	if err := errors.Join(rawdb.DeleteStageProgress(db, rawdb.StageChainBlockExpiry), rawdb.WriteTreeBlockIndex(db, 3, []byte{1})); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.FinalizeNextEpochOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageChainBlockExpiry); err != nil || !ok || row.BlockNum != count || row.BlockHash != env.blocks[count].hash || rawdb.ReadTreeBlockIndex(db, 3) != nil {
		t.Fatalf("expiry cursor recovery: %+v %v", row, err)
	}
}

func TestDirectExpiryPinsGenesisTransactionsAndMeasuresRows(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	env.seedBlocks(0, 16)
	var pb corepb.Block
	if err := proto.Unmarshal(env.blocks[1].rawBlock, &pb); err != nil {
		t.Fatal(err)
	}
	pb.BlockHeader.RawData.Number = 0
	pb.Transactions[0].RawData.ProtoReflect().SetUnknown([]byte{0xc0, 0x0c, 1, 0xb8, 0x0c, 2})
	raw, err := proto.Marshal(&pb)
	if err != nil {
		t.Fatal(err)
	}
	block, err := coretypes.UnmarshalBlock(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlockEncoded(env.pdb, block, raw); err != nil {
		t.Fatal(err)
	}
	hashes, n := rawdb.TransactionIndexHashes(block.Transactions()[0])
	if n != 2 {
		t.Fatalf("expected alternate genesis ID, got %d", n)
	}
	for _, h := range hashes[:n] {
		if err := rawdb.DeleteTransactionIndex(env.pdb, h[:]); err != nil {
			t.Fatal(err)
		}
	}
	source := &measuredEpochSource{pebbleEpochChainSource: env.source}
	r := NewEpochRunner(source, env.fz, EpochRunnerConfig{Enabled: true, BlockExpiryWindow: 16, SegmentBlocks: 16, FrameBlocks: 4, MarginBlocks: 128})
	if r.computeEpochBlockExpiryTarget(100, 100, false) != 0 {
		t.Fatal("expired without ceiling")
	}
	result, did, err := r.expireDirectHotEpochO1(context.Background(), 0, 16)
	if err != nil || !did {
		t.Fatalf("direct expiry: %v %v", did, err)
	}
	for _, h := range hashes[:n] {
		if num, ok, err := rawdb.ReadHotTransactionIndexStrict(env.pdb, h[:]); err != nil || !ok || num != 0 {
			t.Fatalf("missing genesis index %x %v", h, err)
		}
	}
	want := uint64(len(raw)) + 16*epochBlockMetadataOverheadB
	for i := uint64(1); i < 16; i++ {
		want += env.blocks[i].totalBytes
	}
	if source.bytes != want || result.ReclaimedHotBytes != want || source.end != 16 {
		t.Fatalf("measured=%d notified=%d want=%d", result.ReclaimedHotBytes, source.bytes, want)
	}
}

type missingEpochSegment struct{ *rawdbfreezer.Freezer }

func (s missingEpochSegment) HasAncient(table string, n uint64) (bool, error) {
	if table == rawdbAncientTxInfos {
		return false, nil
	}
	return s.Freezer.HasAncient(table, n)
}

func TestEpochRefusesMissingInstalledSegmentAndBadAnchor(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	env.seedBlocks(0, 64)
	env.source.solidified.Store(64)
	env.setStageFinish(64)
	r := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{Enabled: true, SegmentBlocks: 64, FrameBlocks: 16})
	for _, a := range []uint64{12, 15, 16} {
		if err := rawdb.WriteAncientRestoreAlignmentBoundary(env.pdb, 16, a, env.blocks[a].hash); err != nil {
			t.Fatal(err)
		}
		if _, _, ok, err := r.authorizedRestoreBridge(16); err != nil || ok != (a != 12) {
			t.Fatalf("anchor %d authorized=%v err=%v", a, ok, err)
		}
	}
	if err := rawdb.WriteAncientRestoreAlignmentBoundary(env.pdb, 16, 15, env.blocks[15].hash); err != nil {
		t.Fatal(err)
	}
	var pb corepb.Block
	if err := proto.Unmarshal(env.blocks[16].rawBlock, &pb); err != nil {
		t.Fatal(err)
	}
	pb.BlockHeader.RawData.ParentHash = env.blocks[14].hash.Bytes()
	if err := rawdb.WriteBlock(env.pdb, coretypes.NewBlockFromPB(&pb)); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := r.authorizedRestoreBridge(16); ok || err != nil {
		t.Fatalf("mismatched parent: %v %v", ok, err)
	}
	if err := r.finishExpiry(0, 16, env.blocks[14].hash); err == nil {
		t.Fatal("accepted wrong height")
	}
	if _, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{Count: 16, FrameBlocks: 4, Workers: 2, TransactionIndexPrefixBits: 8, Source: env.source, Freezer: missingEpochSegment{env.fz}}); err == nil || env.fz.V2Coverage() != 16 {
		t.Fatalf("post-install guard: %v", err)
	}
	env.assertHotBlockPresent(1)
}

func TestEpochRewindPausesBothLanesAndRefreshesAdmission(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	env.seedBlocks(0, 128)
	env.setStageFinish(128)
	env.source.solidified.Store(128)
	r := NewEpochRunner(env.source, env.fz, EpochRunnerConfig{Enabled: true, SegmentBlocks: 64, FrameBlocks: 16, Interval: time.Hour})
	if n, _ := r.ChainEpochBacklog(); n != 2 {
		t.Fatalf("initial backlog %d", n)
	}
	resume := r.Pause()
	defer resume()
	if r.pauseMu.TryRLock() {
		r.pauseMu.RUnlock()
		t.Fatal("pause did not exclude workers")
	}
	env.source.solidified.Store(0)
	env.setStageFinish(1)
	resume()
	if n, _ := r.ChainEpochBacklog(); n != 0 || r.finishBlockAtomic.Load() != 1 {
		t.Fatalf("stale rewind: %d", n)
	}
	r.NotifyStageFinish(128)
	r.NotifySolidified(128)
	r.NotifySolidified(0)
	if n, _ := r.ChainEpochBacklog(); n != 0 {
		t.Fatalf("stale notification: %d", n)
	}
	r.NotifySolidified(128)
	if _, did, err := r.FinalizeNextEpochOnce(context.Background()); did || err != nil {
		t.Fatalf("regressed chain: %v %v", did, err)
	}
	if n, _ := r.ChainEpochBacklog(); n != 0 {
		t.Fatalf("execution and admission disagree: %d", n)
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if err := r.Start(); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			if err := r.Stop(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

type panickingReconciliation struct{ *rawdbfreezer.Freezer }

func (panickingReconciliation) HasUnresolvedV2Publication() bool { return true }
func (panickingReconciliation) ReconcileUnresolvedV2Publication(context.Context) (bool, error) {
	panic("reconciliation")
}

func TestEpochRecoveryReleasesLeaseOnPanic(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	s := maintenance.NewResourceScheduler(maintenance.SchedulerConfig{})
	defer s.Close()
	r := NewEpochRunner(env.source, panickingReconciliation{env.fz}, EpochRunnerConfig{Enabled: true, Scheduler: s, EpochMemoryBytes: 1, EpochCPUWorkers: 1})
	func() {
		defer func() {
			if recover() != "reconciliation" {
				t.Fatal("expected recovery callback panic")
			}
		}()
		_, _, _ = r.FinalizeNextEpochOnce(context.Background())
	}()
	if s.Stats().CPUUsed != 0 {
		t.Fatal("leaked epoch lease after panic")
	}
}

func TestEpochMixedAlternateReceiptIDsConsistentAcrossReaders(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	env.seedBlocks(0, 16)
	env.setStageFinish(16)
	env.source.solidified.Store(16)

	const target = 15
	var pb corepb.Block
	if err := proto.Unmarshal(env.blocks[target].rawBlock, &pb); err != nil {
		t.Fatal(err)
	}
	t1Copy := proto.Clone(pb.Transactions[0]).(*corepb.Transaction)
	t1Copy.RawData.Timestamp += 7
	pb.Transactions = []*corepb.Transaction{pb.Transactions[0], t1Copy}
	// Out-of-order unknown fields on both transactions so tx.Hash() != CanonicalJavaTransactionHash(tx).
	pb.Transactions[0].RawData.ProtoReflect().SetUnknown([]byte{0xc0, 0x0c, 1, 0xb8, 0x0c, 2})
	pb.Transactions[1].RawData.ProtoReflect().SetUnknown([]byte{0xc0, 0x0c, 3, 0xb8, 0x0c, 4})
	raw, err := proto.Marshal(&pb)
	if err != nil {
		t.Fatal(err)
	}
	block, err := coretypes.UnmarshalBlock(raw)
	if err != nil {
		t.Fatal(err)
	}
	txs := block.Transactions()
	canon0 := coretypes.CanonicalJavaTransactionHash(txs[0])
	canon1 := coretypes.CanonicalJavaTransactionHash(txs[1])
	if txs[0].Hash() == canon0 || txs[1].Hash() == canon1 {
		t.Fatal("expected distinct Go wire and canonical Java tx hashes")
	}
	if err := rawdb.WriteBlockEncoded(env.pdb, block, raw); err != nil {
		t.Fatal(err)
	}
	// Mixed-ID logless receipt: T0 carries wire tx.Hash() while T1 carries canonical hash,
	// preventing all-or-nothing wire ID stripping in Ancient V2.
	mixedRet := &corepb.TransactionRet{
		BlockNumber:    target,
		BlockTimeStamp: block.Timestamp(),
		Transactioninfo: []*corepb.TransactionInfo{
			{BlockNumber: target, BlockTimeStamp: block.Timestamp(), Id: txs[0].Hash().Bytes(), Fee: 100},
			{BlockNumber: target, BlockTimeStamp: block.Timestamp(), Id: canon1.Bytes(), Fee: 200},
		},
	}
	receipt, err := proto.Marshal(mixedRet)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionInfosRaw(env.pdb, target, receipt); err != nil {
		t.Fatal(err)
	}

	opts := ChainEpochFinalizeOptions{
		Count:                      16,
		FrameBlocks:                4,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             true,
		ExternalizeV2ReceiptLogs:   true,
		EventLogPublisher:          env.eventPub,
		Source:                     env.source,
		Freezer:                    env.fz,
	}
	res, err := FinalizeChainEpoch(context.Background(), opts)
	if err != nil || !res.V2Committed {
		t.Fatalf("FinalizeChainEpoch(mixed alternate IDs): res=%+v err=%v", res, err)
	}

	// Verify Ancient V2 preserved T0's alternate wire ID in storage, and 2-pass
	// BuildEventLogSegmentFromChain (both first pass and cached pass) succeeds cleanly!
	chainDB := rawdb.NewChainDB(env.pdb, env.fz)
	chainDB.SetEventLogReader(env.eventPub.mgr)
	rawStored, ok, err := rawdb.ReadTransactionInfosByBlockStrict(chainDB, target)
	if err != nil || !ok || len(rawStored) != 2 || !bytes.Equal(rawStored[0].Id, txs[0].Hash().Bytes()) {
		t.Fatalf("stored ancient receipts = (%+v, %v, %v), expected retained mixed wire ID on T0", rawStored, ok, err)
	}
	rebuildDir := t.TempDir()
	if _, err := snapshots.BuildEventLogSegmentFromChain(chainDB, rebuildDir, "events-000001-000015.seg", 1, 15); err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain failed on mixed-ID frozen block: %v", err)
	}
}
