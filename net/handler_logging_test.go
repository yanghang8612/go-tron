package net

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestPeerRateLimitWarningsAreAggregated(t *testing.T) {
	var buf bytes.Buffer
	previous := gtronlog.Root()
	defer gtronlog.SetDefault(previous)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelWarn)))

	ps := &peerState{peer: p2p.NewPeer(nil, "limited-peer", false, nil)}
	now := time.Now()
	var handler TronHandler
	handler.reportPeerRateLimited(ps, p2p.MsgTx, now)
	handler.reportPeerRateLimited(ps, p2p.MsgTx, now.Add(time.Second))
	handler.reportPeerRateLimited(ps, p2p.MsgTrxs, now.Add(peerRateLimitSummaryInterval))

	out := buf.String()
	if got := strings.Count(out, `msg="Peer message rate-limit drops"`); got != 2 {
		t.Fatalf("summary count = %d, want 2:\n%s", got, out)
	}
	for _, field := range []string{"droppedSinceLastReport=1", "droppedSinceLastReport=2", "sampleMsg=", "sampleCode="} {
		if !strings.Contains(out, field) {
			t.Errorf("missing aggregate field %q:\n%s", field, out)
		}
	}
}

func TestPeerRateLimitConcurrentAccounting(t *testing.T) {
	ps := &peerState{peer: p2p.NewPeer(nil, "limited-peer", false, nil)}
	ps.lastRateLimitSummaryNanos.Store(time.Now().UnixNano())
	var handler TronHandler
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handler.reportPeerRateLimited(ps, p2p.MsgTx, time.Now())
		}()
	}
	wg.Wait()
	if got := ps.rateLimitDrops.Load(); got != 64 {
		t.Fatalf("pending rate-limit drops = %d, want 64", got)
	}
}

func TestLiveBlockImportSummaryAggregatesAndLogs(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	h := &TronHandler{
		peers:              map[string]*peerState{"p1": {peer: p2p.NewPeer(nil, "p1", false, nil), connState: peerStateHandshaked}},
		liveImportInterval: 10 * time.Second,
	}
	base := time.Now()
	b1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: base.Add(-3 * time.Second).UnixMilli()}},
		Transactions: []*corepb.Transaction{{}},
	})
	b2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 101, Timestamp: base.UnixMilli()}},
		Transactions: []*corepb.Transaction{{}, {}},
	})

	h.recordLiveBlockImported(b1, 12*time.Millisecond, base)
	if buf.Len() != 0 {
		t.Fatalf("emitted before live import interval: %s", buf.String())
	}
	h.recordLiveBlockImported(b2, 18*time.Millisecond, base.Add(10*time.Second))
	out := buf.String()
	for _, want := range []string{`msg="Imported blocks"`, "module=core/chain", "head=101", "hash=", "blocks=2", "txs=3", "peers=1", "alloc=", "sys=", "exec=30ms", "elapsed=10s"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in live import log:\n%s", want, out)
		}
	}

	// resetLiveBlockImportWindow discards pre-sync blocks so they cannot bleed into post-sync summary.
	buf.Reset()
	h.recordLiveBlockImported(b1, 5*time.Millisecond, base.Add(20*time.Second))
	h.resetLiveBlockImportWindow()
	h.recordLiveBlockImported(b2, 7*time.Millisecond, base.Add(30*time.Second))
	if buf.Len() != 0 {
		t.Fatalf("resetLiveBlockImportWindow failed to clear pre-sync window:\n%s", buf.String())
	}
}

func TestLiveBlockImportWindowAnchorsStartAndNeverExceedsElapsed(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	h := &TronHandler{
		peers:              map[string]*peerState{"p1": {peer: p2p.NewPeer(nil, "p1", false, nil), connState: peerStateHandshaked}},
		liveImportInterval: 10 * time.Second,
	}
	base := time.Now()
	b1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 200, Timestamp: base.UnixMilli()}},
		Transactions: []*corepb.Transaction{{}},
	})
	b2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 201, Timestamp: base.Add(5 * time.Second).UnixMilli()}},
		Transactions: []*corepb.Transaction{{}, {}},
	})

	// Block 1 took 6s ending at base (started at base-6s); block 2 took 5s ending at base+5s.
	// Window spans [base-6s, base+5s] = 11s, so exec=11s == elapsed=11s (never exec > elapsed).
	h.recordLiveBlockImported(b1, 6*time.Second, base)
	if buf.Len() != 0 {
		t.Fatalf("unexpected flush before interval: %s", buf.String())
	}
	h.recordLiveBlockImported(b2, 5*time.Second, base.Add(5*time.Second))
	out := buf.String()
	for _, want := range []string{`msg="Imported blocks"`, "blocks=2", "txs=3", "exec=11s", "elapsed=11s"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in slow-window log:\n%s", want, out)
		}
	}

	// A single slow block exceeding the interval flushes immediately with exec == elapsed.
	buf.Reset()
	b3 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 202, Timestamp: base.Add(20 * time.Second).UnixMilli()}},
		Transactions: []*corepb.Transaction{{}},
	})
	h.recordLiveBlockImported(b3, 12*time.Second, base.Add(20*time.Second))
	out = buf.String()
	for _, want := range []string{`msg="Imported blocks"`, "blocks=1", "exec=12s", "elapsed=12s"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in single-slow-block log:\n%s", want, out)
		}
	}
}

func TestPeriodicStatusHeartbeatLogsPeersAndPool(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	pool := txpool.New()
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract}},
		},
	})
	if err := pool.Add(tx); err != nil {
		t.Fatalf("pool.Add: %v", err)
	}
	h := &TronHandler{
		pool: pool,
		peers: map[string]*peerState{
			"in":  {peer: p2p.NewPeer(nil, "in", true, nil), connState: peerStateHandshaked, headNum: 500},
			"out": {peer: p2p.NewPeer(nil, "out", false, nil), connState: peerStateHandshaked, headNum: 510},
		},
		statusHeartbeat: gtronlog.Every(5 * time.Minute),
	}
	now := time.Now()
	h.maybeLogPeriodicStatus(now)
	h.maybeLogPeriodicStatus(now.Add(time.Minute)) // throttled

	out := buf.String()
	if got := strings.Count(out, `msg="Peers status"`); got != 1 {
		t.Fatalf("Peers status count = %d, want 1:\n%s", got, out)
	}
	if got := strings.Count(out, `msg="Pool status"`); got != 1 {
		t.Fatalf("Pool status count = %d, want 1:\n%s", got, out)
	}
	for _, want := range []string{"total=2", "inbound=1", "outbound=1", "bestHead=510", "pending=1", "capacity=10000"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in heartbeat output:\n%s", want, out)
		}
	}

	// After pool drains to 0 with no new rejections, Pool status must stop firing.
	pool.Remove(tx.Hash())
	buf.Reset()
	h.maybeLogPeriodicStatus(now.Add(10 * time.Minute))
	if strings.Contains(buf.String(), `msg="Pool status"`) {
		t.Fatalf("unexpected Pool status when drained and no new rejections:\n%s", buf.String())
	}
}
