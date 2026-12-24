package main

import (
	"bytes"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	snapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type independentArchiveSource struct{ db *rawdb.ChainDB }

func (s independentArchiveSource) DB() ethdb.KeyValueStore         { return s.db }
func (s independentArchiveSource) LatestSolidifiedBlockNum() int64 { return 8 }
func (s independentArchiveSource) ReadBlockRawStrict(n uint64) ([]byte, bool, error) {
	return rawdb.ReadBlockRawStrict(s.db, n)
}
func (s independentArchiveSource) ReadTransactionInfosRawStrict(n uint64) ([]byte, bool, error) {
	return rawdb.ReadTransactionInfosRawStrict(s.db, n)
}
func (s independentArchiveSource) ReadBlockHashByNumberStrict(n uint64) (common.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(s.db, n)
}
func (s independentArchiveSource) ReadBlockStateRootRaw(common.Hash) ([]byte, error) { return nil, nil }
func (s independentArchiveSource) ReceiptLogRangeCovered(from, to uint64) (bool, error) {
	return s.db.EventLogRangeCovered(from, to)
}

type independentArchiveColdSource struct{ db *rawdb.ChainDB }

func (s independentArchiveColdSource) DB() snapshots.AggregatorDB          { return s.db }
func (s independentArchiveColdSource) LatestSolidifiedBlockNum() int64     { return 8 }
func (s independentArchiveColdSource) SyncRemainingBlocks() (uint64, bool) { return 1000, true }
func (s independentArchiveColdSource) CanonicalBlockHashStrict(n uint64) (common.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(s.db, n)
}

// Real direct V2 publication + hot deletion + external receipt hydration. No
// state tx ranges/history/source rows exist, so SnapshotBuild cannot advance.
func TestDirectV2EventFrontierUnblocksWithoutStateHistory(t *testing.T) {
	f, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	db := rawdb.NewChainDB(rawdb.NewMemoryDatabase(), rawdb.NewFreezerReader(f))
	defer db.Close()
	logPayloadFor := func(n uint64) []byte {
		return bytes.Repeat([]byte{byte(n + 1)}, 128)
	}
	for n := uint64(0); n <= 8; n++ {
		tx := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: int64(n + 100), Data: []byte{byte(n)}}}
		block := coretypes.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(n), Timestamp: int64(n * 3000)}}, Transactions: []*corepb.Transaction{tx}})
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatal(err)
		}
		var logs []*corepb.TransactionInfo_Log
		if n > 0 {
			logs = []*corepb.TransactionInfo_Log{{Address: bytes.Repeat([]byte{0x31}, 20), Data: logPayloadFor(n)}}
		}
		info := &corepb.TransactionInfo{Id: coretypes.NewTransactionFromPB(tx).Hash().Bytes(), BlockNumber: int64(n), Log: logs}
		if err := rawdb.WriteTransactionInfosByBlock(db, n, []*corepb.TransactionInfo{info}); err != nil {
			t.Fatal(err)
		}
		if n == 8 {
			if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, n, block.Hash()); err != nil {
				t.Fatal(err)
			}
		}
	}
	dir := t.TempDir()
	coldSource := independentArchiveColdSource{db: db}
	cold := snapshots.NewRunner(coldSource, snapshots.Config{Dir: dir, Enabled: true, HistoryWindow: 100,
		BuildEventLogs: true,
		BuildEventLogsWhileSyncing: true, DeferDerivedSidecarsWhileSyncing: true, DeferLatestBuildWhileSyncing: true,
		EventLogIndependentFrontier: true, SyncEventLogCatchupBlocks: 4,
		SyncEventLogTargetBlock: makeSyncEventLogTargetBlock(f, 4, nil),
	})
	// Manager and actual freezer source use the same mandatory runtime guard.
	manager, err := snapshots.OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	manager.SetEventLogCanonicalSource(coldSource)
	manager.SetEventLogTxHashResolver(snapshots.NewChainDBEventLogTxHashResolver(db))
	db.SetEventLogReader(manager)
	freezer := chainfreezer.New(independentArchiveSource{db: db}, newFreezerStore(f), chainfreezer.Config{
		Enabled: true, MarginBlocks: 1, V2Enabled: true, DirectV2: true, V2SegmentBlocks: 4, V2FrameBlocks: 2, ExternalizeV2ReceiptLogs: true,
	})
	if n, err := freezer.OnePass(); err != nil || n != 0 {
		t.Fatal("missing event coverage must block direct publication", n, err)
	}
	for pass := uint64(1); pass <= 2; pass++ {
		result, err := cold.OnePass()
		if err != nil || !result.EventLogBuilt || !result.EventLogFreezerHandoff || result.Built {
			t.Fatalf("event pass %d %+v %v", pass, result, err)
		}
		if n, err := freezer.OnePass(); err != nil || n != 4 {
			t.Fatal("direct publication remained coupled to state", n, err)
		}
		if f.V2Coverage() != pass*4 {
			t.Fatal("incomplete segment", f.V2Coverage())
		}
		if _, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotBuild); err != nil || ok {
			t.Fatal("fabricated state history", ok, err)
		}
		startBlock := pass*4 - 4
		if startBlock == 0 {
			startBlock = 1
		}
		for n := startBlock; n < pass*4; n++ {
			infos, _, err := rawdb.ReadTransactionInfosByBlockStrict(db, n)
			if err != nil || len(infos) != 1 || len(infos[0].Log) != 1 || !bytes.Equal(infos[0].Log[0].Data, logPayloadFor(n)) {
				t.Fatalf("external receipt %d: %+v %v", n, infos, err)
			}
		}
	}
	for _, rewrite := range []string{"compact", "from-reader"} {
		if rewrite == "compact" {
			if res, err := snapshots.CompactEventLogs(dir, snapshots.EventLogCompactionConfig{
				TargetBlocks:       65_536,
				MinV5MergeSegments: 2,
			}); err != nil || !res.Compacted {
				t.Fatalf("CompactEventLogs: %+v %v", res, err)
			}
		} else {
			if _, err := snapshots.NewAggregator(dir).BuildEventLogsFromReaderWithBuildOptions(manager, 1, 7, snapshots.EventLogBuildOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		// Prove receipts are genuinely externalized (detaching cold event reader
		// clears the receipt cache and fails hydration), then reattach and verify.
		db.SetEventLogReader(nil)
		if _, _, err := rawdb.ReadTransactionInfosByBlockStrict(db, 4); err == nil {
			t.Fatalf("%s: expected detached event reader to fail externalized receipt hydration for block 4", rewrite)
		}
		db.SetEventLogReader(manager)
		for n := uint64(1); n < 8; n++ {
			infos, _, err := rawdb.ReadTransactionInfosByBlockStrict(db, n)
			if err != nil || len(infos) != 1 || len(infos[0].Log) != 1 || !bytes.Equal(infos[0].Log[0].Data, logPayloadFor(n)) {
				t.Fatalf("%s lost externalized/pruned receipt %d: %+v %v", rewrite, n, infos, err)
			}
		}
	}
}
