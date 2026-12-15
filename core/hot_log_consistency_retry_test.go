package core

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestHotLogConsistencyRetrySchedule(t *testing.T) {
	want := []time.Duration{
		0,
		2 * time.Millisecond,
		4 * time.Millisecond,
		8 * time.Millisecond,
		16 * time.Millisecond,
		32 * time.Millisecond,
		64 * time.Millisecond,
		100 * time.Millisecond,
		100 * time.Millisecond,
		100 * time.Millisecond,
		100 * time.Millisecond,
	}
	if len(want) != hotLogConsistencyMaxAttempts-1 {
		t.Fatalf("want schedule length = %d, hotLogConsistencyMaxAttempts-1 = %d", len(want), hotLogConsistencyMaxAttempts-1)
	}
	var total time.Duration
	for attempt, wantDelay := range want {
		got := hotLogConsistencyRetryDelay(attempt)
		if got != wantDelay {
			t.Fatalf("attempt %d delay = %v, want %v", attempt, got, wantDelay)
		}
		total += got
	}
	if total != 526*time.Millisecond {
		t.Fatalf("total scheduled retry delay = %v, want 526ms", total)
	}
}

func TestRetryHistoryReadLeaseBusyRespectsPreCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	err := retryHistoryReadLeaseBusy(ctx, time.Second, func() error {
		called = true
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if called {
		t.Fatal("fn should not be invoked when context is already cancelled")
	}
}

// TestScanHotLogsWaitsOutTransientHeadStateSeqTransition verifies that
// scanHotLogsAtBlockWithBloomSeq waits across realistic live InsertBlock
// seqlock windows (45ms and 420ms), fails closed on persistent instability,
// aborts promptly on cancellation, and respects shared range deadlines.
func TestScanHotLogsWaitsOutTransientHeadStateSeqTransition(t *testing.T) {
	mem := ethrawdb.NewMemoryDatabase()
	defer mem.Close()
	cdb := rawdb.NewChainDB(mem, nil)

	var witness, emitter tcommon.Address
	witness[0], witness[20] = 0x41, 0x61
	emitter[0], emitter[20] = 0x41, 0x62
	topic0 := tcommon.Hash{0xaa}
	tx := makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
		OwnerAddress: witness[:],
		ToAddress:    emitter[:],
		Amount:       100,
	}, 4000, 60_000)
	txHash := types.NewTransactionFromPB(tx).Hash()
	blk := makeSignedBlockForAuditTest(t, 1, 4000, tcommon.Hash{0x01}, witness, tx)
	info := &corepb.TransactionInfo{
		Id:             txHash[:],
		BlockNumber:    1,
		BlockTimeStamp: blk.Timestamp(),
		Log: []*corepb.TransactionInfo_Log{{
			Address: emitter[1:],
			Topics:  [][]byte{topic0[:]},
			Data:    []byte{0x42},
		}},
	}
	if err := rawdb.WriteBlock(mem, blk); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(mem, 1, []*corepb.TransactionInfo{info}); err != nil {
		t.Fatal(err)
	}

	// 1. 45ms live transition succeeds.
	var seq45 atomic.Uint64
	seq45.Store(7)
	go func() {
		time.Sleep(45 * time.Millisecond)
		seq45.Store(8)
	}()
	logs, err := scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{}, nil, false, seq45.Load)
	if err != nil {
		t.Fatalf("scanHotLogsAtBlockWithBloomSeq failed during 45ms transition: %v", err)
	}
	if len(logs) != 1 || logs[0].Data != "0x42" {
		t.Fatalf("logs = %+v, want 1 log with data 0x42", logs)
	}

	// 2. 420ms transition succeeds (exceeds the buggy 382ms cap and proves the full 526ms schedule).
	var seq420 atomic.Uint64
	seq420.Store(11)
	go func() {
		time.Sleep(420 * time.Millisecond)
		seq420.Store(12)
	}()
	logs, err = scanHotLogsAtBlockWithBloomSeq(context.Background(), cdb, 1, jsonrpc.LogFilter{}, nil, false, seq420.Load)
	if err != nil {
		t.Fatalf("scanHotLogsAtBlockWithBloomSeq failed during 420ms transition: %v", err)
	}
	if len(logs) != 1 || logs[0].Data != "0x42" {
		t.Fatalf("420ms logs = %+v, want 1 log with data 0x42", logs)
	}

	// 3. Cancelled context during odd HeadStateSeq aborts promptly with ctx.Err().
	var stuckSeq atomic.Uint64
	stuckSeq.Store(9)
	cancelCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := scanHotLogsAtBlockWithBloomSeq(cancelCtx, cdb, 1, jsonrpc.LogFilter{}, nil, false, stuckSeq.Load); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled scan err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("cancelled scan took %v, want prompt return", elapsed)
	}

	// 4. Shared range retry deadline bounds wait tightly even on persistent odd seq.
	deadline := time.Now().Add(40 * time.Millisecond)
	start = time.Now()
	if _, err := scanHotLogsAtBlockWithBloomSeqDeadline(context.Background(), cdb, 1, jsonrpc.LogFilter{}, nil, false, stuckSeq.Load, deadline); err == nil || !strings.Contains(err.Error(), "concurrent canonical block change") {
		t.Fatalf("deadline-bounded scan err = %v, want concurrent canonical block change", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("deadline-bounded scan took %v, want <= 200ms", elapsed)
	}
}

// TestScanHotLogsRangeRejectsMixedBranchReorg verifies P1-02: if a fork switch
// (reorgEpoch increment) occurs between scanning height 1 (branch A) and height
// 2 (branch B) in an unsolidified range, scanHotLogsRangeContext retries and
// returns consistent branch B logs rather than a mixed A+B response, and fails
// closed if reorgs continue across all retries.
func TestScanHotLogsRangeRejectsMixedBranchReorg(t *testing.T) {
	mem := ethrawdb.NewMemoryDatabase()
	defer mem.Close()
	intercept := &auditInterceptKV{Database: mem}
	cdb := rawdb.NewChainDB(intercept, nil)

	var witness, emitter tcommon.Address
	witness[0], witness[20] = 0x41, 0x71
	emitter[0], emitter[20] = 0x41, 0x72
	topic0 := tcommon.Hash{0xbb}

	makeHeight := func(num uint64, ts int64, parentSeed byte, payload byte) (*types.Block, *corepb.TransactionInfo) {
		tx := makeAnyContractTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
			OwnerAddress: witness[:],
			ToAddress:    emitter[:],
			Amount:       int64(100 + num),
		}, ts, 60_000)
		txHash := types.NewTransactionFromPB(tx).Hash()
		blk := makeSignedBlockForAuditTest(t, int64(num), ts, tcommon.Hash{parentSeed, byte(num)}, witness, tx)
		info := &corepb.TransactionInfo{
			Id:             txHash[:],
			BlockNumber:    int64(num),
			BlockTimeStamp: blk.Timestamp(),
			Log: []*corepb.TransactionInfo_Log{{
				Address: emitter[1:],
				Topics:  [][]byte{topic0[:]},
				Data:    []byte{payload},
			}},
		}
		return blk, info
	}

	seedBranch := func(b1, b2 *types.Block, i1, i2 *corepb.TransactionInfo) {
		for _, pair := range []struct {
			b *types.Block
			i *corepb.TransactionInfo
		}{{b1, i1}, {b2, i2}} {
			if err := rawdb.WriteBlock(mem, pair.b); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteTransactionInfosByBlock(mem, pair.b.Number(), []*corepb.TransactionInfo{pair.i}); err != nil {
				t.Fatal(err)
			}
		}
	}

	blkA1, infoA1 := makeHeight(1, 3000, 0xA0, 0xA1)
	blkA2, infoA2 := makeHeight(2, 6000, 0xA0, 0xA2)
	blkB1, infoB1 := makeHeight(1, 3000, 0xB0, 0xB1)
	blkB2, infoB2 := makeHeight(2, 6000, 0xB0, 0xB2)

	bc := &BlockChain{chaindb: cdb}
	bc.currentBlock.Store(blkA2)
	backend := &TronBackend{chain: bc}

	// Case 1: Single reorg happens right after height 1 completes on branch A
	// and before height 2 reads its transaction infos -> retry must yield
	// consistent branch B logs (0xb1, 0xb2), never mixed (0xa1, 0xb2)!
	seedBranch(blkA1, blkA2, infoA1, infoA2)
	var infoReads atomic.Int32
	reorged := false
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyTransactionHistory {
			n := infoReads.Add(1)
			if n == 2 && !reorged {
				reorged = true
				bc.headStateSeq.Add(1) // enter transition
				seedBranch(blkB1, blkB2, infoB1, infoB2)
				bc.currentBlock.Store(blkB2)
				bc.reorgEpoch.Add(1)
				bc.headStateSeq.Add(1) // finish transition
			}
		}
		return nil
	}

	logs, err := backend.scanHotLogsRangeContext(context.Background(), 1, 2, jsonrpc.LogFilter{}, nil)
	if err != nil {
		t.Fatalf("scanHotLogsRangeContext after single reorg: %v", err)
	}
	if !reorged {
		t.Fatal("expected reorg hook to trigger")
	}
	if len(logs) != 2 || logs[0].Data != "0xb1" || logs[1].Data != "0xb2" {
		t.Fatalf("got logs = %+v, want consistent branch B [0xb1, 0xb2]", logs)
	}

	// Case 2: Continuous reorg on every scan attempt fails closed instead of
	// returning mixed-generation logs.
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyTransactionHistory {
			bc.reorgEpoch.Add(1)
		}
		return nil
	}
	if _, err := backend.scanHotLogsRangeContext(context.Background(), 1, 2, jsonrpc.LogFilter{}, nil); err == nil || !strings.Contains(err.Error(), "concurrent canonical reorg") {
		t.Fatalf("continuous reorg err = %v, want concurrent canonical reorg", err)
	}

	// Case 3 (R-03): Simultaneous context cancellation + reorg must return
	// ctx.Err() instead of masking cancellation behind a generic reorg error.
	cancelCtx, cancel := context.WithCancel(context.Background())
	intercept.onGet = func(_ []byte, fam rawdb.PhysicalKeyFamily) error {
		if fam == rawdb.PhysicalKeyFamilyTransactionHistory {
			bc.reorgEpoch.Add(1)
			cancel()
		}
		return nil
	}
	if _, err := backend.scanHotLogsRangeContext(cancelCtx, 1, 2, jsonrpc.LogFilter{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel+reorg err = %v, want context.Canceled", err)
	}

	// Case 4 (R-01): Entering scanHotLogsRangeContext while switchFork holds
	// archiveSnapshotMu.Lock() must wait until the switch finishes and observe
	// the consistent post-switch branch (never a provisional mixed branch).
	seedBranch(blkA1, blkA2, infoA1, infoA2)
	bc.currentBlock.Store(blkA2)
	intercept.onGet = nil
	bc.archiveSnapshotMu.Lock()
	doneSwitch := make(chan struct{})
	go func() {
		time.Sleep(30 * time.Millisecond)
		seedBranch(blkB1, blkB2, infoB1, infoB2)
		bc.currentBlock.Store(blkB2)
		bc.reorgEpoch.Add(1)
		bc.archiveSnapshotMu.Unlock()
		close(doneSwitch)
	}()
	logs, err = backend.scanHotLogsRangeContext(context.Background(), 1, 2, jsonrpc.LogFilter{}, nil)
	<-doneSwitch
	if err != nil {
		t.Fatalf("scanHotLogsRangeContext waiting on in-flight switchFork: %v", err)
	}
	if len(logs) != 2 || logs[0].Data != "0xb1" || logs[1].Data != "0xb2" {
		t.Fatalf("post-switch logs = %+v, want consistent branch B [0xb1, 0xb2]", logs)
	}
}
