package core

import (
	"math"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
)

func TestBlockBufferBackpressureLimitsForHeapLimit(t *testing.T) {
	for _, limit := range []int64{0, -1, math.MaxInt64, 8 << 30, 20 << 30} {
		soft, hard := BlockBufferBackpressureLimitsForHeapLimit(limit)
		if soft != defaultBufferBackpressureSoftBytes || hard != defaultBufferBackpressureHardBytes {
			t.Fatalf("limit=%d got (%d, %d), want (%d, %d)", limit, soft, hard, defaultBufferBackpressureSoftBytes, defaultBufferBackpressureHardBytes)
		}
	}

	soft, hard := BlockBufferBackpressureLimitsForHeapLimit(2 << 30)
	if soft != 64<<20 || hard != 128<<20 {
		t.Fatalf("2 GiB got (%d, %d), want (64 MiB, 128 MiB)", soft, hard)
	}

	soft, hard = BlockBufferBackpressureLimitsForHeapLimit(256 << 20)
	if soft != minBufferBackpressureSoftBytes || hard != minBufferBackpressureHardBytes {
		t.Fatalf("256 MiB got (%d, %d), want (%d, %d)", soft, hard, minBufferBackpressureSoftBytes, minBufferBackpressureHardBytes)
	}
}

func TestCollectFlushCutoffsExpediteEndsCoalesceWaitEarly(t *testing.T) {
	queue := make(chan uint64, 4)
	queue <- 15
	expedite := make(chan struct{}, 1)
	expedite <- struct{}{}

	neverTimer := make(chan time.Time)
	before := flushCollectionExpeditedCounter.Snapshot().Count()
	cutoff, pending, closed := collectFlushCutoffsWithExpedite(queue, 10, neverTimer, expedite)
	if cutoff != 15 || pending != 2 || closed {
		t.Fatalf("got cutoff=%d pending=%d closed=%v, want 15/2/false", cutoff, pending, closed)
	}
	if flushCollectionExpeditedCounter.Snapshot().Count()-before != 1 {
		t.Fatalf("expected flushCollectionExpeditedCounter to increment by 1")
	}
}

func TestBlockBufferByteBackpressureRespectsSolidifiedFence(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	buf := blockbuffer.New(disk)

	payload := make([]byte, 4096)
	for n := uint64(1); n <= 3; n++ {
		buf.BeginBlock(common.Hash{byte(n)}, n)
		if err := buf.Put([]byte{byte(n), 'k'}, payload); err != nil {
			t.Fatalf("Put(%d): %v", n, err)
		}
		buf.CommitBlock()
	}

	total := buf.BufferedLayersBytes()
	solid2 := buf.SolidifiedBufferedBytes(2)
	if total <= solid2 || solid2 <= 0 {
		t.Fatalf("expected 0 < solid2(%d) < total(%d)", solid2, total)
	}

	bc := &BlockChain{
		db:            disk,
		buffer:        buf,
		flushQueue:    make(chan uint64, flushQueueCap),
		flushExpedite: make(chan struct{}, 1),
		flushPending:  newFlushBarrier(),
	}

	// Case 1: Hard limit exceeded ONLY by unsolidified layer 3 (solidified=0):
	// postFlush(1) with hard limit > layer1 but soft limit <= total triggers expedite, not sync.
	layer1Bytes := buf.SolidifiedBufferedBytes(1)
	bc.SetBufferBackpressureLimits(total, layer1Bytes+1)
	beforeExp := bufferBackpressureExpediteCount.Snapshot().Count()
	beforeSync := bufferBackpressureSyncCount.Snapshot().Count()
	if err := bc.postFlush(1); err != nil {
		t.Fatalf("postFlush(1): %v", err)
	}
	if bufferBackpressureExpediteCount.Snapshot().Count()-beforeExp != 1 {
		t.Fatalf("expected soft expedite flush count +1")
	}
	if bufferBackpressureSyncCount.Snapshot().Count()-beforeSync != 0 {
		t.Fatalf("expected no hard sync flush when solidified bytes < hard limit")
	}
	select {
	case <-bc.flushExpedite:
	default:
		t.Fatalf("expected flushExpedite signal on soft backpressure")
	}
	// Drain queued cutoff manually since startFlushWorker is not running in this unit test.
	<-bc.flushQueue
	bc.flushPending.done()

	// Case 2: Hard limit <= solidified bytes for cutoff=2 forces synchronous flush
	// of layers 1..2 while strictly leaving unsolidified layer 3 buffered!
	bc.SetBufferBackpressureLimits(1, solid2)
	beforeSync = bufferBackpressureSyncCount.Snapshot().Count()
	if err := bc.postFlush(2); err != nil {
		t.Fatalf("postFlush(2): %v", err)
	}
	if bufferBackpressureSyncCount.Snapshot().Count()-beforeSync != 1 {
		t.Fatalf("expected hard sync flush count +1")
	}
	pending := buf.PendingBlocks()
	if len(pending) != 1 || pending[0] != (common.Hash{3}) {
		t.Fatalf("pending layers after hard sync flush(2) = %v, want only unsolidified block 3", pending)
	}
	if has, err := disk.Has([]byte{2, 'k'}); err != nil || !has {
		t.Fatalf("expected solidified block 2 flushed to disk, has=%v err=%v", has, err)
	}
	if has, err := disk.Has([]byte{3, 'k'}); err != nil || has {
		t.Fatalf("unsolidified block 3 must NOT be flushed to disk, has=%v err=%v", has, err)
	}
}
