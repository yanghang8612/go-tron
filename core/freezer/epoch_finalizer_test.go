package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type seededEpochBlock struct {
	num        uint64
	block      *coretypes.Block
	rawBlock   []byte
	hash       tcommon.Hash
	txHashes   []tcommon.Hash
	ret        *corepb.TransactionRet
	rawTxInfo  []byte
	stateRoot  tcommon.Hash
	hasRoot    bool
	logCount   int
	totalBytes uint64
}

type pebbleEpochChainSource struct {
	db            *pebbledb.Database
	chainDB       *rawdb.ChainDB
	solidified    atomic.Int64
	unfrozenBytes atomic.Uint64

	mu            sync.Mutex
	frozenHistory []uint64
	onFrozenHook  func(uint64)
}

func (s *pebbleEpochChainSource) LatestSolidifiedBlockNum() int64 {
	return s.solidified.Load()
}

func (s *pebbleEpochChainSource) DB() ethdb.KeyValueStore {
	return s.db
}

func (s *pebbleEpochChainSource) ReadBlockRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadBlockRawStrict(s.chainDB, number)
}

func (s *pebbleEpochChainSource) ReadTransactionInfosRawStrict(number uint64) ([]byte, bool, error) {
	return rawdb.ReadTransactionInfosRawStrict(s.chainDB, number)
}

func (s *pebbleEpochChainSource) ReadBlockHashByNumberStrict(number uint64) (tcommon.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(s.chainDB, number)
}

func (s *pebbleEpochChainSource) ReadBlockStateRootRaw(hash tcommon.Hash) ([]byte, error) {
	data, _, err := rawdb.ReadBlockStateRootRawStrict(s.chainDB, hash)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (s *pebbleEpochChainSource) OnEpochFrozen(epochEnd uint64) {
	s.mu.Lock()
	s.frozenHistory = append(s.frozenHistory, epochEnd)
	hook := s.onFrozenHook
	s.mu.Unlock()
	if hook != nil {
		hook(epochEnd)
	}
}

func (s *pebbleEpochChainSource) UnfrozenChainBytes() uint64 {
	return s.unfrozenBytes.Load()
}

func (s *pebbleEpochChainSource) frozenCalls() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.frozenHistory...)
}

type epochTestEnv struct {
	t             testing.TB
	rootDir       string
	pebbleDir     string
	ancientDir    string
	snapDir       string
	pdb           *pebbledb.Database
	fz            *rawdbfreezer.Freezer
	chainDB       *rawdb.ChainDB
	source        *pebbleEpochChainSource
	manifestPub   *snapshots.ManifestPublisher
	verCache      *snapshots.ChainFreezerVerificationCache
	snapMgr       *snapshots.Manager
	eventPub      *ManifestEventLogPublisher
	blocks        map[uint64]seededEpochBlock
	removeOnClose bool
	closeOnce     sync.Once
}

func (e *epochTestEnv) close() {
	if e == nil {
		return
	}
	e.closeOnce.Do(func() {
		_ = e.eventPub.Close()
		_ = e.manifestPub.Close()
		_ = e.snapMgr.Close()
		_ = e.fz.Close()
		_ = e.pdb.Close()
		e.blocks = nil
		if e.removeOnClose && e.rootDir != "" {
			_ = os.RemoveAll(e.rootDir)
		}
	})
}

func newEpochTestEnv(t *testing.T, syncActive func() bool) *epochTestEnv {
	t.Helper()
	return newEpochEnv(t, syncActive, true)
}

func newEpochBenchEnv(t testing.TB, syncActive func() bool) *epochTestEnv {
	t.Helper()
	return newEpochEnv(t, syncActive, false)
}

func newEpochEnv(t testing.TB, syncActive func() bool, registerCleanup bool) *epochTestEnv {
	t.Helper()
	var rootDir string
	if registerCleanup {
		rootDir = t.TempDir()
	} else {
		var err error
		rootDir, err = os.MkdirTemp("", "gtron-epoch-bench-*")
		if err != nil {
			t.Fatalf("os.MkdirTemp: %v", err)
		}
	}
	initOK := false
	defer func() {
		if !initOK && !registerCleanup && rootDir != "" {
			_ = os.RemoveAll(rootDir)
		}
	}()
	pebbleDir := filepath.Join(rootDir, "chaindata")
	ancientDir := filepath.Join(rootDir, "ancient")
	snapDir := filepath.Join(rootDir, "state-snapshots")

	pdb, err := pebbledb.New(pebbleDir, 16, 64, "epochtest", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	fz, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 0, FreezerTableSet())
	if err != nil {
		_ = pdb.Close()
		t.Fatalf("NewFreezer: %v", err)
	}
	chainDB := rawdb.NewChainDB(pdb, rawdb.NewFreezerReader(fz))
	verCache := snapshots.NewChainFreezerVerificationCache(snapDir)
	snapMgr, err := snapshots.OpenManagerWithChainVerificationCache(snapDir, verCache)
	if err != nil {
		_ = fz.Close()
		_ = pdb.Close()
		t.Fatalf("OpenManagerWithChainVerificationCache: %v", err)
	}
	snapMgr.SetEventLogTxHashResolver(snapshots.NewChainDBEventLogTxHashResolver(chainDB))
	chainDB.SetEventLogReader(snapMgr)

	manifestPub := snapshots.NewManifestPublisher(snapshots.ManifestPublisherConfig{
		Dir:            snapDir,
		SyncActive:     syncActive,
		CoalesceWindow: -1, // immediate in unit tests for deterministic timing
	})
	if err := manifestPub.Start(); err != nil {
		_ = snapMgr.Close()
		_ = fz.Close()
		_ = pdb.Close()
		t.Fatalf("ManifestPublisher.Start: %v", err)
	}

	source := &pebbleEpochChainSource{
		db:      pdb,
		chainDB: chainDB,
	}

	eventPub, err := NewManifestEventLogPublisher(ManifestEventLogPublisherConfig{
		Dir:               snapDir,
		Publisher:         manifestPub,
		Manager:           snapMgr,
		VerificationCache: verCache,
		DB:                pdb,
		CanonicalHash:     source.ReadBlockHashByNumberStrict,
		Priority:          snapshots.PublishImmediate,
	})
	if err != nil {
		_ = manifestPub.Close()
		_ = snapMgr.Close()
		_ = fz.Close()
		_ = pdb.Close()
		t.Fatalf("NewManifestEventLogPublisher: %v", err)
	}

	env := &epochTestEnv{
		t:             t,
		rootDir:       rootDir,
		pebbleDir:     pebbleDir,
		ancientDir:    ancientDir,
		snapDir:       snapDir,
		pdb:           pdb,
		fz:            fz,
		chainDB:       chainDB,
		source:        source,
		manifestPub:   manifestPub,
		verCache:      verCache,
		snapMgr:       snapMgr,
		eventPub:      eventPub,
		blocks:        make(map[uint64]seededEpochBlock),
		removeOnClose: !registerCleanup,
	}
	if registerCleanup {
		t.Cleanup(env.close)
	}
	initOK = true
	return env
}

// seedBlocks plants canonical height-prefixed TRON blocks [from, to] into
// chaindata/ Pebble (b-, tib-, bh-, bnh-, bsr-) and updates unfrozenBytes.
func (e *epochTestEnv) seedBlocks(from, to uint64) {
	e.t.Helper()
	var prevHash tcommon.Hash
	if from > 0 {
		if prev, ok := e.blocks[from-1]; ok {
			prevHash = prev.hash
		}
	}

	addrPool := make([][]byte, 8)
	for i := range addrPool {
		a := make([]byte, 20)
		a[0] = 0xAA
		a[19] = byte(i + 1)
		addrPool[i] = a
	}

	batch := e.pdb.NewBatch()
	defer batch.Close()

	for num := from; num <= to; num++ {
		var txs []*corepb.Transaction
		var infos []*corepb.TransactionInfo
		var logCount int

		if num > 0 && num%7 != 0 {
			nTx := int(num%3) + 1
			txs = make([]*corepb.Transaction, nTx)
			infos = make([]*corepb.TransactionInfo, nTx)
			for txIdx := 0; txIdx < nTx; txIdx++ {
				var refBytes [2]byte
				binary.BigEndian.PutUint16(refBytes[:], uint16(num))
				payload := make([]byte, 64)
				copy(payload, bytes.Repeat([]byte("tron-tx-payload-"), 4))
				binary.BigEndian.PutUint64(payload[0:8], num)
				binary.BigEndian.PutUint64(payload[8:16], uint64(txIdx))

				txPB := &corepb.Transaction{
					RawData: &corepb.TransactionRaw{
						RefBlockBytes: refBytes[:],
						Timestamp:     int64(1_700_000_000_000 + num*3000 + uint64(txIdx)),
						Data:          payload,
					},
				}
				txs[txIdx] = txPB
				txHash := coretypes.CanonicalJavaTransactionHash(coretypes.NewTransactionFromPB(txPB))

				var logs []*corepb.TransactionInfo_Log
				// Emit substantial logs on even blocks so externalization shrinks
				// receipts and triggers the gtrcpt01 envelope; leave odd blocks
				// logless to exercise both log-bearing and logless receipt paths.
				if num%2 == 0 {
					for l := 0; l < 2; l++ {
						var t0, t1 tcommon.Hash
						binary.BigEndian.PutUint64(t0[:8], 0xCAFE0000+uint64((int(num)+l)%5))
						binary.BigEndian.PutUint64(t1[:8], num)
						binary.BigEndian.PutUint64(t1[24:32], uint64(txIdx*10+l))
						data := bytes.Repeat([]byte{byte(num), byte(txIdx), byte(l), 0x55}, 32)
						logs = append(logs, &corepb.TransactionInfo_Log{
							Address: addrPool[(int(num)+txIdx+l)%len(addrPool)],
							Topics:  [][]byte{t0[:], t1[:]},
							Data:    data,
						})
						logCount++
					}
				}
				infos[txIdx] = &corepb.TransactionInfo{
					Id:             txHash[:],
					BlockNumber:    int64(num),
					BlockTimeStamp: int64(1_700_000_000_000 + num*3000),
					Fee:            1000,
					Log:            logs,
				}
			}
		}

		blkPB := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(num),
					ParentHash: prevHash[:],
					Timestamp:  int64(1_700_000_000_000 + num*3000),
					WitnessId:  int64(num % 27),
				},
			},
			Transactions: txs,
		}
		rawBlock, err := proto.Marshal(blkPB)
		if err != nil {
			e.t.Fatalf("marshal block %d: %v", num, err)
		}
		blk, err := coretypes.UnmarshalBlock(rawBlock)
		if err != nil {
			e.t.Fatalf("unmarshal block %d: %v", num, err)
		}
		hash := blk.Hash()
		if gotPrefix := binary.BigEndian.Uint64(hash[:8]); gotPrefix != num {
			e.t.Fatalf("block %d hash %s missing canonical height prefix (got %d)", num, hash.Hex(), gotPrefix)
		}
		prevHash = hash

		if err := rawdb.WriteBlock(batch, blk); err != nil {
			e.t.Fatalf("WriteBlock(%d): %v", num, err)
		}

		var rawTxInfo []byte
		var ret *corepb.TransactionRet
		if num > 0 {
			ret = &corepb.TransactionRet{
				BlockNumber:     int64(num),
				BlockTimeStamp:  int64(1_700_000_000_000 + num*3000),
				Transactioninfo: infos,
			}
			rawTxInfo, err = proto.Marshal(ret)
			if err != nil {
				e.t.Fatalf("marshal TransactionRet %d: %v", num, err)
			}
			if err := rawdb.WriteTransactionInfosRaw(batch, num, rawTxInfo); err != nil {
				e.t.Fatalf("WriteTransactionInfosRaw(%d): %v", num, err)
			}
		}

		var root tcommon.Hash
		hasRoot := num == 0 || num%5 != 0
		if hasRoot {
			binary.BigEndian.PutUint64(root[:8], num+10000)
			binary.BigEndian.PutUint64(root[24:32], num*73+9)
			if err := rawdb.WriteBlockStateRoot(batch, hash, root); err != nil {
				e.t.Fatalf("WriteBlockStateRoot(%d): %v", num, err)
			}
		}

		var txHashes []tcommon.Hash
		for _, tx := range blk.Transactions() {
			txHashes = append(txHashes, coretypes.CanonicalJavaTransactionHash(tx))
		}
		blockBytes := uint64(len(rawBlock) + len(rawTxInfo))
		e.source.unfrozenBytes.Add(blockBytes)
		e.blocks[num] = seededEpochBlock{
			num:        num,
			block:      blk,
			rawBlock:   rawBlock,
			hash:       hash,
			txHashes:   txHashes,
			ret:        ret,
			rawTxInfo:  rawTxInfo,
			stateRoot:  root,
			hasRoot:    hasRoot,
			logCount:   logCount,
			totalBytes: blockBytes,
		}

		if batch.ValueSize() >= 1<<20 {
			if err := batch.Write(); err != nil {
				e.t.Fatalf("batch.Write: %v", err)
			}
			batch.Reset()
		}
	}
	if err := batch.Write(); err != nil {
		e.t.Fatalf("final batch.Write: %v", err)
	}
}

func (e *epochTestEnv) setStageFinish(blockNum uint64) {
	e.t.Helper()
	blk, ok := e.blocks[blockNum]
	if !ok {
		e.t.Fatalf("setStageFinish: block %d not seeded", blockNum)
	}
	if err := rawdb.WriteStageProgressWithHash(e.pdb, rawdb.StageFinish, blockNum, blk.hash); err != nil {
		e.t.Fatalf("WriteStageProgressWithHash(StageFinish, %d): %v", blockNum, err)
	}
}

func (e *epochTestEnv) assertGenesisPreservedHot() {
	e.t.Helper()
	gen := e.blocks[0]
	hasB, err := e.pdb.Has(rawdb.BlockStorageKey(0))
	if err != nil || !hasB {
		e.t.Fatalf("genesis b-0 missing from hot Pebble: has=%v err=%v", hasB, err)
	}
	bhStart, _ := rawdb.BlockHashRangeBounds(0, 0)
	bhKey := append(bytes.Clone(bhStart[:len(bhStart)-8]), gen.hash[:]...)
	hasBH, err := e.pdb.Has(bhKey)
	if err != nil || !hasBH {
		e.t.Fatalf("genesis bh-<hash> missing from hot Pebble: has=%v err=%v", hasBH, err)
	}
	if gen.hasRoot {
		hasBSR, err := rawdb.HasHotBlockStateRoot(e.pdb, gen.hash)
		if err != nil || !hasBSR {
			e.t.Fatalf("genesis bsr-<hash> missing from hot Pebble: has=%v err=%v", hasBSR, err)
		}
	}
}

func (e *epochTestEnv) assertHotRangePruned(lo, hi uint64) {
	e.t.Helper()
	if foundBlock, found, err := rawdb.FirstHotFrozenBlockInRange(e.pdb, lo, hi); err != nil || found {
		e.t.Fatalf("hot b-/tib- leaked in [%d,%d]: found=%v block=%d err=%v", lo, hi, found, foundBlock, err)
	}
	if hasSR, err := rawdb.HasAnyHotBlockStateRootInRange(e.pdb, lo, hi); err != nil || hasSR {
		e.t.Fatalf("hot bsr- leaked in [%d,%d]: has=%v err=%v", lo, hi, hasSR, err)
	}
	bhStart, bhLimit := rawdb.BlockHashRangeBounds(lo, hi)
	bhPrefix := bhStart[:len(bhStart)-8]
	it := e.pdb.NewIterator(bhPrefix, bhStart[len(bhPrefix):])
	defer it.Release()
	if it.Next() && bytes.Compare(it.Key(), bhLimit) < 0 {
		e.t.Fatalf("hot bh- key %x leaked in [%d,%d]", it.Key(), lo, hi)
	}
	if err := it.Error(); err != nil {
		e.t.Fatalf("iterate bh- [%d,%d]: %v", lo, hi, err)
	}
}

func (e *epochTestEnv) assertHotBlockPresent(num uint64) {
	e.t.Helper()
	hasB, err := e.pdb.Has(rawdb.BlockStorageKey(num))
	if err != nil || !hasB {
		e.t.Fatalf("expected hot block %d to remain present: has=%v err=%v", num, hasB, err)
	}
}

type countingEventLogPublisher struct {
	EventLogPublisher
	newStreamCalls atomic.Int64
	publishCalls   atomic.Int64
}

func (c *countingEventLogPublisher) NewEventLogStream(ctx context.Context, fromBlock, toBlock uint64, sourceBlockHash tcommon.Hash, workers int) (EventLogStream, error) {
	c.newStreamCalls.Add(1)
	return c.EventLogPublisher.NewEventLogStream(ctx, fromBlock, toBlock, sourceBlockHash, workers)
}

func (c *countingEventLogPublisher) PublishEventLogEpoch(ctx context.Context, fromBlock, toBlock uint64, terminalHash tcommon.Hash, evRef, idxRef snapshots.SegmentRef) (*snapshots.Manifest, error) {
	c.publishCalls.Add(1)
	return c.EventLogPublisher.PublishEventLogEpoch(ctx, fromBlock, toBlock, terminalHash, evRef, idxRef)
}

func TestFinalizeChainEpoch_MultiEpochFullFusedWithSyncActive(t *testing.T) {
	syncActive := func() bool { return true }
	env := newEpochTestEnv(t, syncActive)

	const (
		segBlocks   uint64 = 64
		frameBlocks uint32 = 16
		totalBlocks uint64 = segBlocks*3 + 10 // 3 full epochs + 10 hot tail blocks
	)
	env.seedBlocks(0, totalBlocks-1)
	env.source.solidified.Store(int64(totalBlocks - 1))
	env.setStageFinish(totalBlocks - 1)

	var bpNotified atomic.Int64
	var readyEpochsAtomic atomic.Uint64
	readyEpochsAtomic.Store(3)
	bp, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled:              true,
		ChainEpochHighEpochs: 2,
		ChainEpochLowEpochs:  1,
		Probes: maintenance.BackpressureProbes{
			ChainEpochBacklog: func() (uint64, uint64) {
				return readyEpochsAtomic.Load(), env.source.UnfrozenChainBytes()
			},
		},
	})
	if err != nil {
		t.Fatalf("NewBackpressureController: %v", err)
	}
	bp.OnRelease(func() { bpNotified.Add(1) })
	if !bp.Evaluate().Holding {
		t.Fatal("expected backpressure holding at 3 ready epochs")
	}

	var order []string
	var orderMu sync.Mutex
	recordOrder := func(step string) {
		orderMu.Lock()
		order = append(order, step)
		orderMu.Unlock()
	}

	for ep := uint64(0); ep < 3; ep++ {
		start := ep * segBlocks
		end := start + segBlocks
		order = nil

		env.source.mu.Lock()
		env.source.onFrozenHook = func(gotEnd uint64) {
			recordOrder("on_epoch_frozen")
			// Subtract unfrozen bytes for the newly frozen epoch.
			var epBytes uint64
			for n := start; n < end; n++ {
				epBytes += env.blocks[n].totalBytes
			}
			for {
				cur := env.source.unfrozenBytes.Load()
				next := uint64(0)
				if cur > epBytes {
					next = cur - epBytes
				}
				if env.source.unfrozenBytes.CompareAndSwap(cur, next) {
					break
				}
			}
			readyEpochsAtomic.Store(3 - (ep + 1))
		}
		env.source.mu.Unlock()

		res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
			StartBlock:                 start,
			Count:                      segBlocks,
			FrameBlocks:                frameBlocks,
			Workers:                    4,
			TransactionIndexPrefixBits: 8,
			BuildEventLogs:             true,
			ExternalizeV2ReceiptLogs:   true,
			SyncActive:                 syncActive,
			EventLogPublisher:          env.eventPub,
			Source:                     env.source,
			Freezer:                    env.fz,
			Backpressure:               bp,
			AfterEventLogPublish: func(m *snapshots.Manifest) error {
				recordOrder("eventlog_published")
				if m == nil {
					return errors.New("nil manifest returned from EventLog publish")
				}
				if env.fz.V2Coverage() != start {
					return errors.New("V2 advanced before EventLog publish")
				}
				return nil
			},
			AfterV2Commit: func(v2 rawdbfreezer.V2MigrationResult) error {
				recordOrder("v2_committed")
				if env.fz.V2Coverage() != end || env.fz.TransactionIndexCoverage() != end {
					return errors.New("V2 or fused tx-index not installed at AfterV2Commit")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("FinalizeChainEpoch[%d,%d): %v", start, end, err)
		}

		wantOrder := []string{"eventlog_published", "v2_committed", "on_epoch_frozen"}
		if len(order) != len(wantOrder) {
			t.Fatalf("epoch %d durability order = %v, want %v", ep, order, wantOrder)
		}
		for i := range wantOrder {
			if order[i] != wantOrder[i] {
				t.Fatalf("epoch %d order[%d] = %q, want %q", ep, i, order[i], wantOrder[i])
			}
		}

		if !res.EventLogPublished || res.EventLogSkippedCovered || res.EventLogManifest == nil {
			t.Fatalf("epoch %d EventLog flags = %+v", ep, res)
		}
		if !res.V2Committed || res.V2SkippedCovered {
			t.Fatalf("epoch %d V2 flags = %+v", ep, res)
		}
		if !res.HotPruned || !res.UsedO1RangeDelete || !res.AllCanonicalHashes {
			t.Fatalf("epoch %d hot-prune flags = %+v", ep, res)
		}
		if env.fz.V2Coverage() != end || env.fz.TransactionIndexCoverage() != end {
			t.Fatalf("epoch %d coverage v2=%d tx=%d, want %d (zero debt during sync)",
				ep, env.fz.V2Coverage(), env.fz.TransactionIndexCoverage(), end)
		}

		// Verify StageSnapshotEventLogBuild advanced monotonically with canonical hash.
		evStage, ok, err := rawdb.ReadStageProgressRow(env.pdb, rawdb.StageSnapshotEventLogBuild)
		if err != nil || !ok || evStage.BlockNum != end-1 || !evStage.HasBlockHash || evStage.BlockHash != env.blocks[end-1].hash {
			t.Fatalf("epoch %d StageSnapshotEventLogBuild = (%+v, ok=%v, err=%v)", ep, evStage, ok, err)
		}
	}

	// Backpressure must have released automatically via NotifyProgress().
	if bp.HoldingFast() {
		t.Fatal("expected backpressure to release after draining 3 epochs")
	}
	if bpNotified.Load() == 0 {
		t.Fatal("expected Backpressure.OnRelease hook to fire")
	}

	// Genesis #0 MUST remain hot; [1, 191] MUST be pruned from hot Pebble; [192, 201] MUST remain hot.
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks*3-1)
	for n := segBlocks * 3; n < totalBlocks; n++ {
		env.assertHotBlockPresent(n)
	}

	// All 3 freezer stages MUST point to 191 with canonical hash.
	wantTarget := segBlocks*3 - 1
	wantHash := env.blocks[wantTarget].hash
	for _, st := range []rawdb.StageID{
		rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
	} {
		row, ok, err := rawdb.ReadStageProgressRow(env.pdb, st)
		if err != nil || !ok || row.BlockNum != wantTarget || !row.HasBlockHash || row.BlockHash != wantHash {
			t.Fatalf("stage %s = (%+v, ok=%v, err=%v), want (%d, %s)", st, row, ok, err, wantTarget, wantHash.Hex())
		}
	}

	// ChainFreezerVerificationCache MUST have warmed entries.
	if vcStats := env.verCache.Stats(); vcStats.EventFullVerified == 0 && vcStats.EventMemoryHits == 0 {
		t.Fatalf("expected ChainFreezerVerificationCache to record verified event logs, got %+v", vcStats)
	}

	// Verify EVERY frozen tx resolves via fused tx-index V4, every receipt
	// hydrates externalized logs bit-for-bit via ChainDB + snapshots.Manager,
	// and every state root matches.
	var sawExternalEnvelope int
	for n := uint64(0); n < segBlocks*3; n++ {
		sb := env.blocks[n]
		for txIdx, txHash := range sb.txHashes {
			cands, err := env.fz.TransactionIndexCandidates([32]byte(txHash))
			if err != nil {
				t.Fatalf("TransactionIndexCandidates(blk=%d tx=%d): %v", n, txIdx, err)
			}
			wantLoc, _ := rawdb.EncodeTransactionLocation(n, txIdx)
			found := false
			for _, c := range cands {
				if c == wantLoc {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("tx-index miss for block=%d tx=%d hash=%s (got %v)", n, txIdx, txHash.Hex(), cands)
			}
		}

		if n > 0 {
			rawAncientTx, err := env.fz.Ancient(rawdbAncientTxInfos, n)
			if err != nil {
				t.Fatalf("Ancient(tx_infos, %d): %v", n, err)
			}
			_, external, expectedLogs, err := rawdb.DecodeStoredTransactionRetPayload(rawAncientTx)
			if err != nil {
				t.Fatalf("DecodeStoredTransactionRetPayload(%d): %v", n, err)
			}
			if external {
				sawExternalEnvelope++
				if expectedLogs != uint64(sb.logCount) {
					t.Fatalf("block %d external expectedLogs=%d, want %d", n, expectedLogs, sb.logCount)
				}
			}
			gotInfos, okInfos, err := rawdb.ReadTransactionInfosByBlockStrict(env.chainDB, n)
			if err != nil || !okInfos {
				t.Fatalf("ReadTransactionInfosByBlockStrict(%d): ok=%v err=%v", n, okInfos, err)
			}
			if len(gotInfos) != len(sb.ret.Transactioninfo) {
				t.Fatalf("block %d hydrated infos len=%d, want %d", n, len(gotInfos), len(sb.ret.Transactioninfo))
			}
			for i, got := range gotInfos {
				want := sb.ret.Transactioninfo[i]
				if len(got.Log) != len(want.Log) {
					t.Fatalf("block %d tx %d hydrated logs=%d, want %d", n, i, len(got.Log), len(want.Log))
				}
				for j := range want.Log {
					if !proto.Equal(got.Log[j], want.Log[j]) {
						t.Fatalf("block %d tx %d log %d mismatch after hydration", n, i, j)
					}
				}
			}
		}

		gotSR, err := env.fz.Ancient(rawdbAncientStateRoots, n)
		if err != nil {
			t.Fatalf("Ancient(state_roots, %d): %v", n, err)
		}
		if sb.hasRoot {
			if !bytes.Equal(gotSR, sb.stateRoot[:]) {
				t.Fatalf("block %d ancient state root mismatch: got=%x want=%x", n, gotSR, sb.stateRoot[:])
			}
			if gotRoot := rawdb.ReadBlockStateRoot(env.chainDB, sb.hash); gotRoot != sb.stateRoot {
				t.Fatalf("block %d ReadBlockStateRoot = %s, want %s", n, gotRoot.Hex(), sb.stateRoot.Hex())
			}
		} else {
			if len(gotSR) != 0 {
				t.Fatalf("block %d expected empty ancient state root, got %x", n, gotSR)
			}
			if gotRoot := rawdb.ReadBlockStateRoot(env.chainDB, sb.hash); gotRoot != (tcommon.Hash{}) {
				t.Fatalf("block %d ReadBlockStateRoot = %s, want zero", n, gotRoot.Hex())
			}
		}
	}
	if sawExternalEnvelope == 0 {
		t.Fatal("expected at least one block to use gtrcpt01 log-externalized V2 receipt envelope")
	}
}

func TestFinalizeChainEpoch_CrashBetweenEventLogAndV2Resume(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks+4)
	env.source.solidified.Store(int64(segBlocks + 4))
	env.setStageFinish(segBlocks + 4)

	countingPub := &countingEventLogPublisher{EventLogPublisher: env.eventPub}
	errCrash := errors.New("simulated crash after EventLog publish before V2 commit")

	// Run 1: crashes right after EventLog V8+V3 is durably published.
	_, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             true,
		ExternalizeV2ReceiptLogs:   true,
		EventLogPublisher:          countingPub,
		Source:                     env.source,
		Freezer:                    env.fz,
		AfterEventLogPublish: func(*snapshots.Manifest) error {
			return errCrash
		},
	})
	if !errors.Is(err, errCrash) {
		t.Fatalf("Run 1 err = %v, want %v", err, errCrash)
	}
	if countingPub.newStreamCalls.Load() != 1 || countingPub.publishCalls.Load() != 1 {
		t.Fatalf("Run 1 EventLog calls = (%d,%d), want (1,1)", countingPub.newStreamCalls.Load(), countingPub.publishCalls.Load())
	}
	if env.fz.V2Coverage() != 0 || env.fz.TransactionIndexCoverage() != 0 {
		t.Fatalf("V2/txIndex should remain 0 after crash, got v2=%d tx=%d", env.fz.V2Coverage(), env.fz.TransactionIndexCoverage())
	}
	if len(env.source.frozenCalls()) != 0 {
		t.Fatalf("OnEpochFrozen must not fire before V2 commit, got %v", env.source.frozenCalls())
	}
	env.assertHotBlockPresent(1)
	env.assertHotBlockPresent(segBlocks - 1)

	// Run 2: crash-idempotent resume MUST skip rebuilding EventLog and finish V2 + O(1) prune.
	res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             true,
		ExternalizeV2ReceiptLogs:   true,
		EventLogPublisher:          countingPub,
		Source:                     env.source,
		Freezer:                    env.fz,
	})
	if err != nil {
		t.Fatalf("Run 2 resume failed: %v", err)
	}
	if !res.EventLogSkippedCovered || res.EventLogPublished {
		t.Fatalf("Run 2 should skip already-covered EventLog, got %+v", res)
	}
	if countingPub.newStreamCalls.Load() != 1 || countingPub.publishCalls.Load() != 1 {
		t.Fatalf("Run 2 rebuilt EventLog unexpectedly: calls=(%d,%d), want (1,1)",
			countingPub.newStreamCalls.Load(), countingPub.publishCalls.Load())
	}
	if !res.V2Committed || !res.HotPruned || !res.UsedO1RangeDelete {
		t.Fatalf("Run 2 commit/prune flags = %+v", res)
	}
	if env.fz.V2Coverage() != segBlocks || env.fz.TransactionIndexCoverage() != segBlocks {
		t.Fatalf("Run 2 coverage v2=%d tx=%d, want %d", env.fz.V2Coverage(), env.fz.TransactionIndexCoverage(), segBlocks)
	}
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks-1)
	env.assertHotBlockPresent(segBlocks)
}

func TestFinalizeChainEpoch_CrashBetweenV2AndHotPruneResume(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks+2)

	errCrash := errors.New("simulated crash after V2 commit before hot prune")
	_, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             false,
		ExternalizeV2ReceiptLogs:   false,
		Source:                     env.source,
		Freezer:                    env.fz,
		AfterV2Commit: func(rawdbfreezer.V2MigrationResult) error {
			return errCrash
		},
	})
	if !errors.Is(err, errCrash) {
		t.Fatalf("Run 1 err = %v, want %v", err, errCrash)
	}
	if env.fz.V2Coverage() != segBlocks || env.fz.TransactionIndexCoverage() != segBlocks {
		t.Fatalf("Run 1 should have durable V2+txIndex=%d, got v2=%d tx=%d",
			segBlocks, env.fz.V2Coverage(), env.fz.TransactionIndexCoverage())
	}
	// Hot rows must still be present because crash occurred before Phase 4.
	env.assertHotBlockPresent(1)
	env.assertHotBlockPresent(segBlocks - 1)

	// Run 2: V2 is already covered -> completes OnEpochFrozen + O(1) hot prune cleanly!
	res2, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		Source:                     env.source,
		Freezer:                    env.fz,
	})
	if err != nil {
		t.Fatalf("Run 2 resume failed: %v", err)
	}
	if !res2.V2SkippedCovered || res2.V2Committed || !res2.HotPruned || !res2.UsedO1RangeDelete {
		t.Fatalf("Run 2 flags = %+v", res2)
	}
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks-1)
	env.assertHotBlockPresent(segBlocks)

	// Run 3: completely idempotent no-op.
	res3, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		Source:                     env.source,
		Freezer:                    env.fz,
	})
	if err != nil {
		t.Fatalf("Run 3 idempotent call failed: %v", err)
	}
	if !res3.V2SkippedCovered || res3.HotPruned {
		t.Fatalf("Run 3 should be clean no-op, got %+v", res3)
	}
}

func TestFinalizeChainEpoch_CrashBetweenV2AndTxIndexRecovery(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks*2+2)

	// Simulate a crash where epoch 0 V2 committed WITHOUT its fused tx-index run.
	_, err := env.fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
		Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
		MaxSegments:   1,
		SegmentBlocks: segBlocks,
		FrameBlocks:   16,
		Online:        true,
		SourceHead:    segBlocks,
		Source: func(kind string, num uint64) ([]byte, error) {
			sb := env.blocks[num]
			switch kind {
			case rawdbAncientBlocks:
				return sb.rawBlock, nil
			case rawdbAncientTxInfos:
				return sb.rawTxInfo, nil
			case rawdbAncientStateRoots:
				if sb.hasRoot {
					return sb.stateRoot[:], nil
				}
				return nil, nil
			}
			return nil, errors.New("unknown table")
		},
	})
	if err != nil {
		t.Fatalf("seed V2-only epoch 0: %v", err)
	}
	if env.fz.V2Coverage() != segBlocks || env.fz.TransactionIndexCoverage() != 0 {
		t.Fatalf("precondition failed: v2=%d tx=%d", env.fz.V2Coverage(), env.fz.TransactionIndexCoverage())
	}

	// Finalizing epoch 1 [64, 128) MUST reconcile missing [0, 64) tx-index first
	// and then commit epoch 1 with fused tx-index!
	res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 segBlocks,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		Source:                     env.source,
		Freezer:                    env.fz,
	})
	if err != nil {
		t.Fatalf("FinalizeChainEpoch[64,128) after tx-index gap: %v", err)
	}
	if !res.TxIndexRecovered || !res.V2Committed || !res.UsedO1RangeDelete {
		t.Fatalf("expected TxIndexRecovered+V2Committed+UsedO1RangeDelete, got %+v", res)
	}
	if env.fz.V2Coverage() != segBlocks*2 || env.fz.TransactionIndexCoverage() != segBlocks*2 {
		t.Fatalf("post-recovery coverage v2=%d tx=%d, want %d",
			env.fz.V2Coverage(), env.fz.TransactionIndexCoverage(), segBlocks*2)
	}

	// Verify transactions from BOTH recovered epoch 0 and newly finalized epoch 1 resolve.
	for _, n := range []uint64{1, 10, 63, 64, 100, 127} {
		for txIdx, h := range env.blocks[n].txHashes {
			cands, err := env.fz.TransactionIndexCandidates([32]byte(h))
			if err != nil || len(cands) == 0 {
				t.Fatalf("tx lookup failed for blk=%d tx=%d: cands=%v err=%v", n, txIdx, cands, err)
			}
		}
	}
}

func TestFinalizeChainEpoch_EventLogSourceBlockHashFailClosed(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks)

	// 1. ExternalizeV2ReceiptLogs=true without BuildEventLogs=true MUST fail closed when uncovered.
	if _, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:               0,
		Count:                    segBlocks,
		FrameBlocks:              16,
		BuildEventLogs:           false,
		ExternalizeV2ReceiptLogs: true,
		EventLogPublisher:        env.eventPub,
		Source:                   env.source,
		Freezer:                  env.fz,
	}); err == nil {
		t.Fatal("expected error when ExternalizeV2ReceiptLogs=true without EventLog coverage")
	}
	if env.fz.V2Coverage() != 0 {
		t.Fatalf("V2 must not commit when EventLog coverage is missing, got %d", env.fz.V2Coverage())
	}

	buildEventPair := func(from, to uint64) (snapshots.SegmentRef, snapshots.SegmentRef) {
		t.Helper()
		th := env.blocks[to].hash
		stream, err := env.eventPub.NewEventLogStream(context.Background(), from, to, th, 2)
		if err != nil {
			t.Fatalf("NewEventLogStream(%d,%d): %v", from, to, err)
		}
		defer stream.Abort()
		for n := from; n <= to; n++ {
			sb := env.blocks[n]
			if err := stream.AddBlock(n, sb.hash, sb.ret.Transactioninfo); err != nil {
				t.Fatalf("AddBlock(%d): %v", n, err)
			}
		}
		ev, idx, err := stream.Finish(context.Background())
		if err != nil {
			t.Fatalf("Finish(%d,%d): %v", from, to, err)
		}
		return ev, idx
	}
	assertRemoved := func(ref snapshots.SegmentRef) {
		t.Helper()
		abs := filepath.Join(env.snapDir, filepath.FromSlash(ref.Path))
		if _, err := os.Stat(abs); !os.IsNotExist(err) {
			t.Fatalf("expected orphan file %s removed on publish failure, stat err=%v", abs, err)
		}
	}
	assertExists := func(ref snapshots.SegmentRef) {
		t.Helper()
		abs := filepath.Join(env.snapDir, filepath.FromSlash(ref.Path))
		if _, err := os.Stat(abs); err != nil {
			t.Fatalf("expected live file %s preserved, stat err=%v", abs, err)
		}
	}

	// 2. Verify PublishEventLogEpoch rejects zero terminalHash, wrong SourceBlockHash,
	// and canceled ctx fail-closed AND cleans up unreferenced orphan .seg/.idx files!
	termHash := env.blocks[segBlocks-1].hash
	ev1, idx1 := buildEventPair(1, segBlocks-1)
	if _, err := env.eventPub.PublishEventLogEpoch(context.Background(), 1, segBlocks-1, tcommon.Hash{}, ev1, idx1); err == nil {
		t.Fatal("expected error for zero terminalHash")
	}
	assertRemoved(ev1)
	assertRemoved(idx1)

	ev2, idx2 := buildEventPair(1, segBlocks-1)
	wrongHash := termHash
	wrongHash[31] ^= 0xFF
	if _, err := env.eventPub.PublishEventLogEpoch(context.Background(), 1, segBlocks-1, wrongHash, ev2, idx2); err == nil {
		t.Fatal("expected error for mismatched SourceBlockHash")
	}
	assertRemoved(ev2)
	assertRemoved(idx2)

	ev3, idx3 := buildEventPair(1, segBlocks-1)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := env.eventPub.PublishEventLogEpoch(canceledCtx, 1, segBlocks-1, termHash, ev3, idx3); err == nil {
		t.Fatal("expected error for canceled ctx")
	}
	assertRemoved(ev3)
	assertRemoved(idx3)

	// Matching terminalHash succeeds and persists manifest.json.
	evLive, idxLive := buildEventPair(1, segBlocks-1)
	manifest, err := env.eventPub.PublishEventLogEpoch(context.Background(), 1, segBlocks-1, termHash, evLive, idxLive)
	if err != nil || manifest == nil {
		t.Fatalf("valid PublishEventLogEpoch failed: manifest=%v err=%v", manifest, err)
	}
	if _, err := os.Stat(filepath.Join(env.snapDir, snapshots.ManifestFile)); err != nil {
		t.Fatalf("manifest.json missing after PublishEventLogEpoch: %v", err)
	}
	assertExists(evLive)
	assertExists(idxLive)

	// Failed publish reusing already-live content-addressed paths MUST NOT delete live files!
	if _, err := env.eventPub.PublishEventLogEpoch(context.Background(), 1, segBlocks-1, wrongHash, evLive, idxLive); err == nil {
		t.Fatal("expected error when publishing live refs with wrong hash")
	}
	assertExists(evLive)
	assertExists(idxLive)

	// Wider active segment displacement [10, 20] inside active [1, 63] MUST fail closed,
	// remove the rejected [10, 20] orphans, and preserve live [1, 63] files!
	subEv, subIdx := buildEventPair(10, 20)
	if _, err := env.eventPub.PublishEventLogEpoch(context.Background(), 10, 20, env.blocks[20].hash, subEv, subIdx); err == nil {
		t.Fatal("expected error rejecting rewrite that would displace wider active EventLog [1,63]")
	}
	assertRemoved(subEv)
	assertRemoved(subIdx)
	assertExists(evLive)
	assertExists(idxLive)
}

func TestFinalizeChainEpoch_PinnedSnapshotIsolationUnderConcurrentWrites(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return true })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks-1)

	stopWriter := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		key := []byte("concurrent-tip-key")
		var i uint64
		for {
			select {
			case <-stopWriter:
				return
			default:
				var v [8]byte
				binary.BigEndian.PutUint64(v[:], i)
				_ = env.pdb.Put(key, v[:])
				i++
				time.Sleep(time.Millisecond)
			}
		}
	}()

	res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    4,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             true,
		ExternalizeV2ReceiptLogs:   true,
		SyncActive:                 func() bool { return true },
		EventLogPublisher:          env.eventPub,
		Source:                     env.source,
		Freezer:                    env.fz,
	})
	close(stopWriter)
	<-writerDone

	if err != nil {
		t.Fatalf("FinalizeChainEpoch under concurrent Pebble writes: %v", err)
	}
	if !res.EventLogPublished || !res.V2Committed || !res.UsedO1RangeDelete {
		t.Fatalf("unexpected result: %+v", res)
	}
	env.assertGenesisPreservedHot()
	env.assertHotRangePruned(1, segBlocks-1)
}

func TestFinalizeChainEpoch_CoalescedManifestPublisherConcurrentLanes(t *testing.T) {
	syncActive := func() bool { return true }
	env := newEpochTestEnv(t, syncActive)
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks-1)

	// Configure a coalescing ManifestPublisher + ManifestEventLogPublisher
	// simulating production bulk sync where LaneChainEpoch and LaneStateHistory
	// concurrently publish into the same manifest.json.
	coalesceDir := filepath.Join(env.rootDir, "coalesce-snapshots")
	coalescePub := snapshots.NewManifestPublisher(snapshots.ManifestPublisherConfig{
		Dir:            coalesceDir,
		SyncActive:     syncActive,
		CoalesceWindow: 30 * time.Millisecond,
		MaxBatchSize:   8,
	})
	if err := coalescePub.Start(); err != nil {
		t.Fatalf("coalescePub.Start: %v", err)
	}
	t.Cleanup(func() { _ = coalescePub.Close() })

	coalesceCache := snapshots.NewChainFreezerVerificationCache(coalesceDir)
	coalesceEvPub, err := NewManifestEventLogPublisher(ManifestEventLogPublisherConfig{
		Dir:               coalesceDir,
		Publisher:         coalescePub,
		VerificationCache: coalesceCache,
		DB:                env.pdb,
		CanonicalHash:     env.source.ReadBlockHashByNumberStrict,
		Priority:          snapshots.PublishCoalesce,
	})
	if err != nil {
		t.Fatalf("NewManifestEventLogPublisher: %v", err)
	}
	t.Cleanup(func() { _ = coalesceEvPub.Close() })

	var otherLaneErr error
	var otherLaneWG sync.WaitGroup
	otherLaneWG.Add(1)
	go func() {
		defer otherLaneWG.Done()
		_, otherLaneErr = coalescePub.Publish(context.Background(), snapshots.ManifestMutation{
			Lane:         maintenance.LaneStateHistory,
			Kind:         snapshots.MutationCustom,
			Priority:     snapshots.PublishCoalesce,
			VisibleTxEnd: 12345,
		})
	}()

	res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             true,
		ExternalizeV2ReceiptLogs:   true,
		SyncActive:                 syncActive,
		EventLogPublisher:          coalesceEvPub,
		Source:                     env.source,
		Freezer:                    env.fz,
	})
	otherLaneWG.Wait()
	if otherLaneErr != nil {
		t.Fatalf("concurrent LaneStateHistory publish failed: %v", otherLaneErr)
	}
	if err != nil {
		t.Fatalf("FinalizeChainEpoch with coalesced ManifestPublisher failed: %v", err)
	}
	if !res.EventLogPublished || !res.V2Committed || !res.UsedO1RangeDelete {
		t.Fatalf("unexpected result: %+v", res)
	}
	loaded, err := snapshots.LoadProductionManifest(coalesceDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if loaded.VisibleTxEnd < 12345 {
		t.Fatalf("coalesced VisibleTxEnd = %d, want >= 12345", loaded.VisibleTxEnd)
	}
	covered, err := coalesceEvPub.ReceiptLogRangeCovered(1, segBlocks-1)
	if err != nil || !covered {
		t.Fatalf("ReceiptLogRangeCovered = (%v, %v), want (true, nil)", covered, err)
	}
}

func TestFinalizeChainEpoch_CrashAfterV2RefusesLaggingPruneWithoutEventLog(t *testing.T) {
	env := newEpochTestEnv(t, func() bool { return false })
	const segBlocks uint64 = 64
	env.seedBlocks(0, segBlocks)

	// Commit V2+txIndex without EventLog, crashing before hot prune.
	errCrash := errors.New("crash before prune")
	_, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             false,
		ExternalizeV2ReceiptLogs:   false,
		Source:                     env.source,
		Freezer:                    env.fz,
		AfterV2Commit: func(rawdbfreezer.V2MigrationResult) error {
			return errCrash
		},
	})
	if !errors.Is(err, errCrash) {
		t.Fatalf("seed err = %v, want %v", err, errCrash)
	}

	// Resuming with ExternalizeV2ReceiptLogs=true when manifest has NO EventLog
	// coverage MUST fail closed and preserve hot rows!
	if _, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                16,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		ExternalizeV2ReceiptLogs:   true,
		EventLogPublisher:          env.eventPub,
		Source:                     env.source,
		Freezer:                    env.fz,
	}); err == nil {
		t.Fatal("expected fail-closed error when lagging hot prune lacks EventLog coverage")
	}
	env.assertHotBlockPresent(1)
	env.assertHotBlockPresent(segBlocks - 1)
}

type laggingTxTailFreezer struct {
	EpochFreezerStore
	lagging           atomic.Bool
	expireTxTailCalls atomic.Int64
	lastExpireTarget  atomic.Uint64
	ancientCalls      atomic.Int64
}

func (f *laggingTxTailFreezer) TransactionIndexCoverage() uint64 {
	if f.lagging.Load() {
		return 0
	}
	return f.EpochFreezerStore.TransactionIndexCoverage()
}

func (f *laggingTxTailFreezer) TransactionIndexTail() uint64 {
	if f.lagging.Load() {
		return 0
	}
	return f.EpochFreezerStore.TransactionIndexTail()
}

func (f *laggingTxTailFreezer) ExpireTransactionIndexTail(targetTail uint64) (uint64, error) {
	f.expireTxTailCalls.Add(1)
	f.lastExpireTarget.Store(targetTail)
	tail, err := f.EpochFreezerStore.ExpireTransactionIndexTail(targetTail)
	if err == nil {
		f.lagging.Store(false)
	}
	return tail, err
}

func (f *laggingTxTailFreezer) Ancient(kind string, number uint64) ([]byte, error) {
	if number < f.EpochFreezerStore.V2Tail() {
		f.ancientCalls.Add(1)
	}
	return f.EpochFreezerStore.Ancient(kind, number)
}

func TestFinalizeChainEpoch_RecoverTxIndexLaggingBehindV2Tail(t *testing.T) {
	const (
		segBlocks   uint64 = 64
		frameBlocks uint32 = 16
	)

	t.Run("V2Tail_equals_V2Coverage", func(t *testing.T) {
		env := newEpochTestEnv(t, func() bool { return false })
		env.seedBlocks(0, segBlocks*2+2)

		// Expire [0, 64) on real Freezer, then simulate live crash state where
		// V2Tail==V2Coverage==64 while TransactionIndexCoverage==0 < V2Tail.
		if err := env.fz.AdvanceExpiredV2Range(0, segBlocks); err != nil {
			t.Fatalf("AdvanceExpiredV2Range: %v", err)
		}
		fz := &laggingTxTailFreezer{EpochFreezerStore: env.fz}
		fz.lagging.Store(true)
		if fz.V2Tail() != segBlocks || fz.V2Coverage() != segBlocks || fz.TransactionIndexCoverage() != 0 {
			t.Fatalf("precondition mismatch: v2Tail=%d v2Cov=%d txCov=%d",
				fz.V2Tail(), fz.V2Coverage(), fz.TransactionIndexCoverage())
		}

		// FinalizeChainEpoch for [64, 128) MUST advance tx-index tail to 64 via
		// ExpireTransactionIndexTail(64) (never reading expired [0, 64)) and then commit [64, 128)!
		res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
			StartBlock:                 segBlocks,
			Count:                      segBlocks,
			FrameBlocks:                frameBlocks,
			Workers:                    2,
			TransactionIndexPrefixBits: 8,
			Source:                     env.source,
			Freezer:                    fz,
		})
		if err != nil {
			t.Fatalf("FinalizeChainEpoch[64,128) after V2Tail>txCov crash: %v", err)
		}
		if fz.expireTxTailCalls.Load() != 1 || fz.lastExpireTarget.Load() != segBlocks {
			t.Fatalf("ExpireTransactionIndexTail calls=%d target=%d, want 1 / %d",
				fz.expireTxTailCalls.Load(), fz.lastExpireTarget.Load(), segBlocks)
		}
		if fz.ancientCalls.Load() != 0 {
			t.Fatalf("must never read expired ancient bodies < V2Tail, got %d calls", fz.ancientCalls.Load())
		}
		if !res.TxIndexRecovered || !res.V2Committed || !res.UsedO1RangeDelete {
			t.Fatalf("unexpected result: %+v", res)
		}
		if env.fz.TransactionIndexTail() != segBlocks || env.fz.TransactionIndexCoverage() != segBlocks*2 {
			t.Fatalf("tx-index post-recovery = [%d,%d), want [%d,%d)",
				env.fz.TransactionIndexTail(), env.fz.TransactionIndexCoverage(), segBlocks, segBlocks*2)
		}
	})

	t.Run("V2Tail_below_V2Coverage", func(t *testing.T) {
		env := newEpochTestEnv(t, func() bool { return false })
		env.seedBlocks(0, segBlocks*3+2)

		// Expire [0, 64) and write V2-only [64, 128) (no .gtxi for [64, 128)),
		// then simulate lagging txCov=0 < V2Tail=64 < V2Coverage=128.
		if err := env.fz.AdvanceExpiredV2Range(0, segBlocks); err != nil {
			t.Fatalf("AdvanceExpiredV2Range: %v", err)
		}
		if _, err := env.fz.MigrateV2(rawdbfreezer.V2MigrationOptions{
			Tables:        []string{rawdbAncientBlocks, rawdbAncientTxInfos, rawdbAncientStateRoots},
			MaxSegments:   1,
			SegmentBlocks: segBlocks,
			FrameBlocks:   frameBlocks,
			Online:        true,
			SourceHead:    segBlocks * 2,
			Source: func(kind string, num uint64) ([]byte, error) {
				sb := env.blocks[num]
				switch kind {
				case rawdbAncientBlocks:
					return sb.rawBlock, nil
				case rawdbAncientTxInfos:
					return sb.rawTxInfo, nil
				case rawdbAncientStateRoots:
					if sb.hasRoot {
						return sb.stateRoot[:], nil
					}
					return nil, nil
				}
				return nil, errors.New("unknown table")
			},
		}); err != nil {
			t.Fatalf("seed V2-only epoch 1: %v", err)
		}
		fz := &laggingTxTailFreezer{EpochFreezerStore: env.fz}
		fz.lagging.Store(true)
		if fz.V2Tail() != segBlocks || fz.V2Coverage() != segBlocks*2 || fz.TransactionIndexCoverage() != 0 {
			t.Fatalf("precondition mismatch: v2Tail=%d v2Cov=%d txCov=%d",
				fz.V2Tail(), fz.V2Coverage(), fz.TransactionIndexCoverage())
		}

		// FinalizeChainEpoch for [128, 192) MUST expire tx-index tail to 64,
		// rebuild [64, 128).gtxi from Ancient V2 (never reading [0, 64)), and commit [128, 192)!
		res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
			StartBlock:                 segBlocks * 2,
			Count:                      segBlocks,
			FrameBlocks:                frameBlocks,
			Workers:                    2,
			TransactionIndexPrefixBits: 8,
			Source:                     env.source,
			Freezer:                    fz,
		})
		if err != nil {
			t.Fatalf("FinalizeChainEpoch[128,192) after V2Tail<V2Cov crash: %v", err)
		}
		if fz.expireTxTailCalls.Load() != 1 || fz.lastExpireTarget.Load() != segBlocks {
			t.Fatalf("ExpireTransactionIndexTail calls=%d target=%d, want 1 / %d",
				fz.expireTxTailCalls.Load(), fz.lastExpireTarget.Load(), segBlocks)
		}
		if fz.ancientCalls.Load() != 0 {
			t.Fatalf("must never read expired ancient bodies < V2Tail, got %d calls", fz.ancientCalls.Load())
		}
		if !res.TxIndexRecovered || !res.V2Committed || !res.UsedO1RangeDelete {
			t.Fatalf("unexpected result: %+v", res)
		}
		if env.fz.TransactionIndexTail() != segBlocks || env.fz.TransactionIndexCoverage() != segBlocks*3 {
			t.Fatalf("tx-index post-recovery = [%d,%d), want [%d,%d)",
				env.fz.TransactionIndexTail(), env.fz.TransactionIndexCoverage(), segBlocks, segBlocks*3)
		}
		for _, n := range []uint64{segBlocks, segBlocks + 10, segBlocks*2 - 1, segBlocks * 2, segBlocks*3 - 1} {
			for txIdx, h := range env.blocks[n].txHashes {
				cands, err := env.fz.TransactionIndexCandidates([32]byte(h))
				if err != nil || len(cands) == 0 {
					t.Fatalf("tx lookup failed blk=%d tx=%d: cands=%v err=%v", n, txIdx, cands, err)
				}
			}
		}
	})
}

func TestFinalizeChainEpoch_EventLogManifestDirSyncFaultInjection(t *testing.T) {
	// P0-03 regression: if a prior EventLog publish renamed manifest.json on disk
	// and failed its parent-directory fsync, the next pass MUST invoke
	// EnsureManifestDirSynced and REFUSE to skip publication, externalize receipt
	// logs, commit V2, or prune hot receipts until directory fsync succeeds.
	const (
		segBlocks   uint64 = 32
		frameBlocks uint32 = 8
	)

	rootDir := t.TempDir()
	pebbleDir := filepath.Join(rootDir, "chaindata")
	ancientDir := filepath.Join(rootDir, "ancient")
	snapDir := filepath.Join(rootDir, "state-snapshots")

	pdb, err := pebbledb.New(pebbleDir, 16, 64, "dirsync-test", false, pebbledb.Options{})
	if err != nil {
		t.Fatalf("pebbledb.New: %v", err)
	}
	defer pdb.Close()
	fz, err := rawdbfreezer.NewFreezer(ancientDir, "", false, 0, FreezerTableSet())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer fz.Close()
	chainDB := rawdb.NewChainDB(pdb, rawdb.NewFreezerReader(fz))
	verCache := snapshots.NewChainFreezerVerificationCache(snapDir)
	snapMgr, err := snapshots.OpenManagerWithChainVerificationCache(snapDir, verCache)
	if err != nil {
		t.Fatalf("OpenManagerWithChainVerificationCache: %v", err)
	}
	defer snapMgr.Close()
	snapMgr.SetEventLogTxHashResolver(snapshots.NewChainDBEventLogTxHashResolver(chainDB))
	chainDB.SetEventLogReader(snapMgr)

	// Fail ManifestPublisher's post-rename directory fsync on snapDir (only after
	// manifest.json exists on disk, so nested leaf dir syncs succeed).
	dirSyncErr := errors.New("injected post-rename manifest dirsync failure")
	var failPubDirSync atomic.Bool
	failPubDirSync.Store(true)
	manifestPub := snapshots.NewManifestPublisher(snapshots.ManifestPublisherConfig{
		Dir:            snapDir,
		CoalesceWindow: -1,
		SyncDir: func(d string) error {
			if failPubDirSync.Load() {
				if _, statErr := os.Stat(filepath.Join(d, snapshots.ManifestFile)); statErr == nil {
					return dirSyncErr
				}
			}
			return nil
		},
	})
	if err := manifestPub.Start(); err != nil {
		t.Fatalf("ManifestPublisher.Start: %v", err)
	}
	defer manifestPub.Close()

	source := &pebbleEpochChainSource{db: pdb, chainDB: chainDB}
	eventPub, err := NewManifestEventLogPublisher(ManifestEventLogPublisherConfig{
		Dir:               snapDir,
		Publisher:         manifestPub,
		Manager:           snapMgr,
		VerificationCache: verCache,
		DB:                pdb,
		CanonicalHash:     source.ReadBlockHashByNumberStrict,
		Priority:          snapshots.PublishImmediate,
	})
	if err != nil {
		t.Fatalf("NewManifestEventLogPublisher: %v", err)
	}
	defer eventPub.Close()

	env := &epochTestEnv{
		t:           t,
		rootDir:     rootDir,
		pebbleDir:   pebbleDir,
		ancientDir:  ancientDir,
		snapDir:     snapDir,
		pdb:         pdb,
		fz:          fz,
		chainDB:     chainDB,
		source:      source,
		manifestPub: manifestPub,
		verCache:    verCache,
		snapMgr:     snapMgr,
		eventPub:    eventPub,
		blocks:      make(map[uint64]seededEpochBlock),
	}
	env.seedBlocks(0, segBlocks-1)

	runOpts := ChainEpochFinalizeOptions{
		StartBlock:                 0,
		Count:                      segBlocks,
		FrameBlocks:                frameBlocks,
		Workers:                    2,
		TransactionIndexPrefixBits: 8,
		BuildEventLogs:             true,
		ExternalizeV2ReceiptLogs:   true,
		EventLogPublisher:          eventPub,
		Source:                     source,
		Freezer:                    fz,
	}

	// Pass 1: EventLog manifest.json is renamed on disk, then parent dirsync fails!
	_, err = FinalizeChainEpoch(context.Background(), runOpts)
	if !errors.Is(err, dirSyncErr) {
		t.Fatalf("Pass 1 err = %v, want %v", err, dirSyncErr)
	}
	// manifest.json ALREADY covers [1, segBlocks-1] on disk, yet V2 MUST NOT commit
	// and hot receipts MUST NOT be pruned!
	if fz.V2Coverage() != 0 {
		t.Fatalf("Pass 1 committed V2 (%d) despite post-rename dirsync failure", fz.V2Coverage())
	}
	if hasHot, _ := rawdb.HasHotTransactionInfos(pdb, 1); !hasHot {
		t.Fatal("Pass 1 pruned hot receipts despite post-rename dirsync failure")
	}

	// Pass 2: Simulate dirsync STILL failing when EnsureManifestDirSynced is retried.
	prevEnsure := ensureManifestDirSyncedFn
	var ensureCalls atomic.Int32
	ensureManifestDirSyncedFn = func(dir string) error {
		ensureCalls.Add(1)
		return dirSyncErr
	}
	t.Cleanup(func() { ensureManifestDirSyncedFn = prevEnsure })

	_, err = FinalizeChainEpoch(context.Background(), runOpts)
	if !errors.Is(err, dirSyncErr) {
		t.Fatalf("Pass 2 err = %v, want %v (must refuse covered manifest while dirsync fails)", err, dirSyncErr)
	}
	if ensureCalls.Load() == 0 {
		t.Fatal("Pass 2 never called EnsureManifestDirSynced before trusting covered EventLog manifest")
	}
	if fz.V2Coverage() != 0 {
		t.Fatalf("Pass 2 committed V2 (%d) while manifest dirsync still failed", fz.V2Coverage())
	}
	if hasHot, _ := rawdb.HasHotTransactionInfos(pdb, 1); !hasHot {
		t.Fatal("Pass 2 pruned hot receipts while manifest dirsync still failed")
	}

	// Pass 3: Restore real snapshots.EnsureManifestDirSynced -> clears pending
	// post-rename sync on disk, skips EventLog rebuild, commits V2, and prunes hot receipts!
	var realEnsureCalls atomic.Int32
	ensureManifestDirSyncedFn = func(dir string) error {
		realEnsureCalls.Add(1)
		return snapshots.EnsureManifestDirSynced(dir)
	}
	res, err := FinalizeChainEpoch(context.Background(), runOpts)
	if err != nil {
		t.Fatalf("Pass 3 after dirsync recovery failed: %v", err)
	}
	if realEnsureCalls.Load() == 0 {
		t.Fatal("Pass 3 did not invoke snapshots.EnsureManifestDirSynced")
	}
	if !res.EventLogSkippedCovered || !res.V2Committed || !res.HotPruned {
		t.Fatalf("Pass 3 unexpected result: %+v", res)
	}
	if fz.V2Coverage() != segBlocks {
		t.Fatalf("Pass 3 V2Coverage = %d, want %d", fz.V2Coverage(), segBlocks)
	}

	// Also verify lagging hot prune path (v2Cov >= end) refuses destructive hot
	// receipt prune when EnsureManifestDirSynced fails.
	if err := rawdb.WriteTransactionInfosRaw(pdb, 1, env.blocks[1].rawTxInfo); err != nil {
		t.Fatal(err)
	}
	ensureManifestDirSyncedFn = func(dir string) error { return dirSyncErr }
	if _, err := FinalizeChainEpoch(context.Background(), runOpts); !errors.Is(err, dirSyncErr) {
		t.Fatalf("lagging hot prune with failing dirsync err = %v, want %v", err, dirSyncErr)
	}
	if hasHot, _ := rawdb.HasHotTransactionInfos(pdb, 1); !hasHot {
		t.Fatal("lagging hot prune deleted hot receipt despite dirsync failure")
	}
}

func TestFinalizeChainEpoch_StateRootFallbackAndConflictRefusal(t *testing.T) {
	// P1-06 regression: construct a block whose BlockHeader.raw_data carries
	// out-of-order unknown protobuf fields so CanonicalJavaBlockHash(blk) != blk.Hash().
	const (
		segBlocks   uint64 = 16
		frameBlocks uint32 = 4
		specialNum  uint64 = 5
	)

	makeReorderedHeaderBlock := func(num uint64, parentHash tcommon.Hash) (*coretypes.Block, []byte, tcommon.Hash, tcommon.Hash) {
		var unk []byte
		unk = protowire.AppendTag(unk, 99, protowire.VarintType)
		unk = protowire.AppendVarint(unk, 7)
		unk = protowire.AppendTag(unk, 50, protowire.VarintType)
		unk = protowire.AppendVarint(unk, 3)

		hdrRaw := &corepb.BlockHeaderRaw{
			Timestamp:  int64(1_700_000_000_000 + num*3000),
			ParentHash: append([]byte(nil), parentHash[:]...),
			Number:     int64(num),
		}
		hdrRaw.ProtoReflect().SetUnknown(unk)
		blkPB := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: hdrRaw},
		}
		blk := coretypes.NewBlockFromPB(blkPB)
		rawBody, err := blk.Marshal()
		if err != nil {
			t.Fatalf("marshal reordered-header block: %v", err)
		}
		canonHash := coretypes.CanonicalJavaBlockHash(blk)
		rawHash := blk.Hash()
		if canonHash == rawHash {
			t.Fatalf("expected distinct canonHash and rawHash, both %s", canonHash.Hex())
		}
		return blk, rawBody, canonHash, rawHash
	}

	seedWithSpecial := func(t *testing.T, writeCanon, writeRaw bool, canonRoot, rawRoot tcommon.Hash) (*epochTestEnv, tcommon.Hash, tcommon.Hash) {
		t.Helper()
		env := newEpochTestEnv(t, func() bool { return false })
		env.seedBlocks(0, segBlocks-1)

		blk, _, canonHash, rawHash := makeReorderedHeaderBlock(specialNum, env.blocks[specialNum-1].hash)
		oldSB := env.blocks[specialNum]
		batch := env.pdb.NewBatch()
		defer batch.Close()
		// Remove previously seeded bsr-/bh- for old block 5, replace with reordered-header block 5.
		rawdb.DeleteBlockStateRoot(batch, oldSB.hash)
		if err := rawdb.DeleteBlockNumber(batch, oldSB.hash); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteBlock(batch, blk); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteBlockNumber(batch, canonHash, specialNum); err != nil {
			t.Fatal(err)
		}
		// Empty tx infos matching 0 txs on special block 5.
		emptyRet, err := proto.Marshal(&corepb.TransactionRet{BlockNumber: int64(specialNum)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosRaw(batch, specialNum, emptyRet); err != nil {
			t.Fatal(err)
		}
		if writeCanon {
			if err := rawdb.WriteBlockStateRoot(batch, canonHash, canonRoot); err != nil {
				t.Fatal(err)
			}
		}
		if writeRaw {
			if err := rawdb.WriteBlockStateRoot(batch, rawHash, rawRoot); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Write(); err != nil {
			t.Fatal(err)
		}
		return env, canonHash, rawHash
	}

	rootA := tcommon.BytesToHash(bytes.Repeat([]byte{0xA1}, 32))
	rootB := tcommon.BytesToHash(bytes.Repeat([]byte{0xB2}, 32))

	t.Run("fallback_to_raw_block_hash_preserves_state_root", func(t *testing.T) {
		env, _, rawHash := seedWithSpecial(t, false, true, tcommon.Hash{}, rootA)
		res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
			StartBlock:                 0,
			Count:                      segBlocks,
			FrameBlocks:                frameBlocks,
			Workers:                    2,
			TransactionIndexPrefixBits: 8,
			Source:                     env.source,
			Freezer:                    env.fz,
		})
		if err != nil {
			t.Fatalf("FinalizeChainEpoch fallback failed: %v", err)
		}
		if !res.V2Committed || !res.HotPruned {
			t.Fatalf("unexpected result: %+v", res)
		}
		gotAncient, err := env.fz.Ancient(rawdbAncientStateRoots, specialNum)
		if err != nil || !bytes.Equal(gotAncient, rootA[:]) {
			t.Fatalf("ancient state_roots[%d] = %x (err=%v), want %x", specialNum, gotAncient, err, rootA[:])
		}
		if hasRaw, err := rawdb.HasHotBlockStateRoot(env.pdb, rawHash); err != nil || hasRaw {
			t.Fatalf("hot bsr-<rawHash> should be pruned, has=%v err=%v", hasRaw, err)
		}
	})

	t.Run("equal_canonical_and_raw_state_roots_succeed", func(t *testing.T) {
		env, _, _ := seedWithSpecial(t, true, true, rootA, rootA)
		res, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
			StartBlock:                 0,
			Count:                      segBlocks,
			FrameBlocks:                frameBlocks,
			Workers:                    2,
			TransactionIndexPrefixBits: 8,
			Source:                     env.source,
			Freezer:                    env.fz,
		})
		if err != nil || !res.V2Committed {
			t.Fatalf("FinalizeChainEpoch equal roots: res=%+v err=%v", res, err)
		}
		gotAncient, err := env.fz.Ancient(rawdbAncientStateRoots, specialNum)
		if err != nil || !bytes.Equal(gotAncient, rootA[:]) {
			t.Fatalf("ancient state_roots[%d] = %x (err=%v), want %x", specialNum, gotAncient, err, rootA[:])
		}
	})

	t.Run("conflicting_canonical_and_raw_state_roots_refuse_prune", func(t *testing.T) {
		env, canonHash, rawHash := seedWithSpecial(t, true, true, rootA, rootB)
		_, err := FinalizeChainEpoch(context.Background(), ChainEpochFinalizeOptions{
			StartBlock:                 0,
			Count:                      segBlocks,
			FrameBlocks:                frameBlocks,
			Workers:                    2,
			TransactionIndexPrefixBits: 8,
			Source:                     env.source,
			Freezer:                    env.fz,
		})
		if err == nil || !strings.Contains(err.Error(), "conflicting hot state roots") {
			t.Fatalf("expected conflicting state roots error, got: %v", err)
		}
		if env.fz.V2Coverage() != 0 {
			t.Fatalf("V2 must not commit on conflicting state roots, got cov=%d", env.fz.V2Coverage())
		}
		if hasCanon, _ := rawdb.HasHotBlockStateRoot(env.pdb, canonHash); !hasCanon {
			t.Fatal("hot bsr-<canonHash> was pruned despite conflict")
		}
		if hasRaw, _ := rawdb.HasHotBlockStateRoot(env.pdb, rawHash); !hasRaw {
			t.Fatal("hot bsr-<rawHash> was pruned despite conflict")
		}
	})
}

func TestPartitionEpochWorkers_NeverExceedsBudget(t *testing.T) {
	for _, buildEv := range []bool{false, true} {
		for budget := 0; budget <= 32; budget++ {
			plan := partitionEpochWorkers(budget, buildEv)
			if plan.decode < 1 || plan.bodies < 1 || plan.txInfos < 1 || plan.eventLogs < 1 {
				t.Fatalf("budget=%d buildEv=%v produced zero/negative stage worker: %+v", budget, buildEv, plan)
			}
			wantCap := max(1, budget)
			if peak := plan.peakConcurrent(buildEv); peak > wantCap {
				t.Fatalf("budget=%d buildEv=%v peakConcurrent=%d exceeds budget %d: %+v",
					budget, buildEv, peak, wantCap, plan)
			}
		}
	}
	// Specifically assert 4-CPU grant stays <= 4 active workers (never 4x4=16).
	p4 := partitionEpochWorkers(4, true)
	if peak := p4.peakConcurrent(true); peak > 4 {
		t.Fatalf("4-CPU grant oversubscribed to %d workers: %+v", peak, p4)
	}
}

func BenchmarkEpochFinalizer(b *testing.B) {
	const (
		segBlocks   uint64 = 256
		frameBlocks uint32 = 16
	)
	runBench := func(b *testing.B, buildEvents bool) {
		syncActive := func() bool { return true }
		b.StopTimer()
		var totalBytes uint64
		func() {
			warm := newEpochBenchEnv(b, syncActive)
			defer warm.close()
			warm.seedBlocks(0, segBlocks-1)
			for n := uint64(0); n < segBlocks; n++ {
				totalBytes += warm.blocks[n].totalBytes
			}
		}()
		b.SetBytes(int64(totalBytes))
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			func() {
				env := newEpochBenchEnv(b, syncActive)
				defer env.close()
				env.seedBlocks(0, segBlocks-1)
				env.source.solidified.Store(int64(segBlocks - 1))
				env.setStageFinish(segBlocks - 1)

				opts := ChainEpochFinalizeOptions{
					StartBlock:                 0,
					Count:                      segBlocks,
					FrameBlocks:                frameBlocks,
					Workers:                    4,
					TransactionIndexPrefixBits: 8,
					BuildEventLogs:             buildEvents,
					ExternalizeV2ReceiptLogs:   buildEvents,
					SyncActive:                 syncActive,
					Source:                     env.source,
					Freezer:                    env.fz,
				}
				if buildEvents {
					opts.EventLogPublisher = env.eventPub
				}
				b.StartTimer()
				res, err := FinalizeChainEpoch(context.Background(), opts)
				b.StopTimer()
				if err != nil {
					b.Fatalf("FinalizeChainEpoch: %v", err)
				}
				if !res.V2Committed || !res.HotPruned {
					b.Fatalf("unexpected FinalizeChainEpoch result: %+v", res)
				}
			}()
		}
	}

	b.Run("Fused_EventLogs_Externalize", func(b *testing.B) {
		runBench(b, true)
	})
	b.Run("V2Only_NoExternalize", func(b *testing.B) {
		runBench(b, false)
	})
}

func TestEpochChunkArenaBoundariesAndReuse(t *testing.T) {
	var arena epochChunkArena
	defer arena.release()

	if got := arena.cloneValue(nil); got != nil {
		t.Fatalf("cloneValue(nil) = %v, want nil", got)
	}
	if got := arena.cloneValue([]byte{}); got == nil || len(got) != 0 {
		t.Fatalf("cloneValue(empty) = %#v, want non-nil empty slice", got)
	}

	// Fill past one slab to exercise multi-slab spill + capacity clipping.
	a := arena.cloneValue(bytes.Repeat([]byte{0x11}, 600<<10))
	b := arena.cloneValue(bytes.Repeat([]byte{0x22}, 600<<10))
	if len(arena.slabs) != 2 {
		t.Fatalf("expected 2 slabs, got %d", len(arena.slabs))
	}
	if cap(a) != len(a) || cap(b) != len(b) {
		t.Fatalf("arena slices not capacity-clipped: cap(a)=%d len(a)=%d cap(b)=%d len(b)=%d", cap(a), len(a), cap(b), len(b))
	}
	if a[0] != 0x11 || b[0] != 0x22 {
		t.Fatalf("unexpected slab payload: a[0]=%x b[0]=%x", a[0], b[0])
	}

	// Oversized single block > 1 MiB must allocate detached without growing slabs.
	big := arena.cloneValue(bytes.Repeat([]byte{0x33}, epochChunkArenaSlabSize+17))
	if len(arena.slabs) != 2 || len(big) != epochChunkArenaSlabSize+17 || big[len(big)-1] != 0x33 {
		t.Fatalf("oversized cloneValue grew slabs=%d len=%d", len(arena.slabs), len(big))
	}

	// Reset reuses existing slab 0 without allocating new slabs.
	slab0Ptr := &arena.slabs[0][0]
	arena.reset()
	c := arena.cloneValue([]byte("reused-chunk"))
	if &arena.slabs[0][0] != slab0Ptr || string(c) != "reused-chunk" {
		t.Fatalf("arena reset failed to reuse slab 0: got %q", c)
	}
	if big[0] != 0x33 {
		t.Fatal("reset affected detached oversized slice")
	}

	arena.release()
	if arena.slabs != nil || arena.slabIdx != 0 || arena.off != 0 {
		t.Fatalf("release did not clear arena: %+v", arena)
	}
}
