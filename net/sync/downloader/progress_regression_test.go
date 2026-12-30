package downloader

import (
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	"math"
	"testing"
	"time"
)

func TestDeferredFetchFailoverProtectsDrain(t *testing.T) {
	p := SessionProgress{Syncing: true, RetryListLen: 1, Peers: []PeerProgress{{FetchListLen: 22, AllDeferred: true}}}
	if !p.ShouldRestartForStalledRetries() {
		t.Fatal("deferred tail masked gap")
	}
	p.RetryListLen = 0
	if !p.ShouldRestartForStalledRetries() {
		t.Fatal("deferred-only gap ignored")
	}
	p.RetryListLen = 1
	p.Peers = nil
	p.BlockBufferLen = 1
	if PlanPeerFailover(PeerFailoverInput{Progress: p}).Reset || p.ShouldRestartForStalledRetries() {
		t.Fatal("reset pending prefix")
	}
	p.BlockBufferLen = 0
	p.DrainPending = true
	if PlanPeerFailover(PeerFailoverInput{Progress: p}).Reset || p.ShouldRestartForStalledRetries() {
		t.Fatal("reset during storage hold")
	}
}

func TestFetchBatchUniqueLimit(t *testing.T) {
	ids := []types.BlockID{queueID(1), queueID(1), queueID(2)}
	plan := PlanFetchSlot(FetchSlotInput{Batch: ids, Now: time.Now()})
	if len(plan.Batch) != 2 || plan.Request.Inflight != 2 || len(plan.Request.Pending) != 2 || NewFetchRequestState(ids).Inflight != 2 {
		t.Fatalf("duplicate reservations %+v", plan)
	}
	batch, tail := DrainNextFetchBatchPrefix(ids, 2, func(types.BlockID) FetchCandidateFacts { return FetchCandidateFacts{ReservedPath: true} })
	if len(batch) != 2 || batch[1].Num != 2 || len(tail) > 0 {
		t.Fatalf("batch %v tail %v", batch, tail)
	}
}

func TestRestoreContinuesAfterPeerAttributedPrefix(t *testing.T) {
	peer := new(p2p.Peer)
	buf := map[uint64]BufferedBlock{1: {Num: 1, Peer: peer}}
	row := stagedRestoreRow(t, testBufferedBlock(2))
	result := RestoreStagedBodies(1, 2, 0, buf, nil, nil, func(start uint64, visit func(rawdb.SyncStagedBlockRow) (bool, error)) error {
		if start != 2 {
			t.Fatalf("re-read from %d", start)
		}
		_, err := visit(row)
		return err
	})
	if result.Restored != 2 || buf[1].Peer != peer {
		t.Fatalf("lost sender %+v", result)
	}
}

func TestGapFillRepairsCorruptStagedTail(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	if err := rawdb.WriteSyncStagedBlockRaw(db, testBufferedBlock(3), []byte{1, 2}); err != nil {
		t.Fatal(err)
	}
	for n := int64(1); n <= 2; n++ {
		r := AcceptStagedBody(db, testBufferedBlock(n), nil, 1, 5)
		if r.Failed() {
			t.Fatal(r.FailureError())
		}
	}
	if _, ok, err := rawdb.ReadSyncStagedBlockRaw(db, 3); ok || err != nil {
		t.Fatalf("bad row still present %v %v", ok, err)
	}
	if ready := ReadStagedBodyReadyDrainLimit(db, 1); !ready.Valid() || ready.Limit != 2 {
		t.Fatalf("frontier %+v", ready)
	}
}

func TestStrictRepairRechecksUnboundUpstream(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	if err := rawdb.WriteStageProgress(db, rawdb.StageSyncImport, 7); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSyncExecution, 7, tcommon.Hash{1}); err != nil {
		t.Fatal(err)
	}
	r := RepairSyncPipelineProgressOrderFromDB(db, SyncPipelineProgressOrderOptions{RequireUpstream: true})
	if !r.Complete || r.Deleted != 2 {
		t.Fatalf("incomplete repair %+v", r)
	}
}

func TestProgressExtremesAndGenesis(t *testing.T) {
	p := SessionProgress{TargetHead: math.MaxUint64}
	if p.EstimatedRemaining() != math.MaxInt64 {
		t.Fatal("remaining overflow")
	}
	resp := PlanChainInventoryResponse(ChainInventoryResponseInput{HeadBlock: math.MaxUint64})
	if resp.RemainNum != math.MaxInt64 {
		t.Fatalf("remain %d", resp.RemainNum)
	}
	if limit, ok := StagedBodyDrainLimit(0, 100, math.MaxUint64, true); !ok || limit != 100 {
		t.Fatalf("drain %d", limit)
	}
	ci := ChainInventoryInput{Candidates: []InventoryCandidate{{ID: queueID(0)}}, RemainNum: 3}
	if plan := PlanChainInventory(ci); !plan.HasTarget || !plan.HasStageTarget || plan.Target.Observed != 3 {
		t.Fatalf("genesis %+v", plan)
	}
	ci.HasRequestHead = true
	if plan := PlanChainInventory(ci); !plan.Done || plan.HasTarget {
		t.Fatalf("nonadvancing genesis %+v", plan)
	}
}
