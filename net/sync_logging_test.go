package net

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	gnet "net"

	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	tsync "github.com/tronprotocol/go-tron/net/sync"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// TestSync_BatchSummaryReportedOnInterval drives a stream of blocks through
// HandleBlock with StatsReportInterval temporarily shrunk to 50ms, then
// asserts the throttled "Sync import progress" summary line is emitted at
// least once with the expected fields.
func TestSync_BatchSummaryReportedOnInterval(t *testing.T) {
	oldInterval := tsync.StatsReportInterval
	tsync.StatsReportInterval = 50 * time.Millisecond
	defer func() { tsync.StatsReportInterval = oldInterval }()

	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	h := gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelDebug)
	gtronlog.SetDefault(gtronlog.NewLogger(h))

	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)

	// Pipe + peer so HandleBlock's bookkeeping has a peer to record stats
	// against. We don't drive the writer end — the test never causes
	// fetchNextBatch to send, so the pipe stays quiescent.
	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "summary-peer", false, nil)

	now := time.Now()
	ss.stats.InitSession(now)
	ss.mu.Lock()
	ss.syncing.Store(true)
	ss.syncPeer = peer
	ss.inflight = 1
	ss.armFetchTimer()
	ss.mu.Unlock()

	// Insert 3 blocks with a 60ms gap before the third so the rolling
	// window definitely exceeds statsReportInterval=50ms and triggers a
	// summary emit at least once. Each block must be pre-registered in
	// ss.pending so HandleBlock's request-dedup gate accepts it.
	parent := bc.CurrentBlock().Hash()
	for i := int64(1); i <= 3; i++ {
		if i == 3 {
			time.Sleep(60 * time.Millisecond)
		}
		blk := stubBlock(i, parent)
		ss.mu.Lock()
		ss.inflight = 1
		if ss.pending == nil {
			ss.pending = make(map[tcommon.Hash]uint64)
		}
		ss.pending[blk.Hash()] = uint64(i)
		ss.mu.Unlock()
		if !ss.HandleBlock(peer, blk, nil) {
			t.Fatalf("HandleBlock(%d) returned false", i)
		}
		parent = blk.Hash()
	}

	out := buf.String()
	var summary, detail string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "Sync import diagnostics") {
			detail = line
		} else if strings.Contains(line, `msg="Imported blocks"`) {
			summary = line
		}
	}
	if summary == "" {
		t.Fatalf("expected 'Imported blocks' summary line, got:\n%s", out)
	}
	for _, k := range []string{
		"head=",
		"blocks=",
		"txs=",
		"blk/s=",
		"tx/s=",
		"energy/s=",
		"peers=",
		"peersTotal=",
		"buf=",
		"alloc=",
		"sys=",
		"elapsed=",
	} {
		if !strings.Contains(summary, k) {
			t.Errorf("missing key %q in summary line:\n%s", k, summary)
		}
	}
	for _, k := range []string{
		"target=",
		"progress=",
		"speedWindow=",
		"avgBlocks/s=",
		"minBlocks/s=",
		"maxBlocks/s=",
		"eta=",
		"execElapsed=",
		"applyElapsed=",
		"vmMsPerVMTx=",
		"vmNsPerRawEnergy=",
		"outsideTxMsPerBlock=",
		"stateCommitNsPerUpdate=",
		"persistMetadataBytesPerTx=",
		"statePrefetchEnqueued=",
		"slowPhase=",
		"syncStageComplete=",
		"peer=",
	} {
		if strings.Contains(summary, k) {
			t.Errorf("diagnostic key %q leaked into compact summary:\n%s", k, summary)
		}
	}
	if detail == "" {
		t.Fatalf("expected debug detail line, got:\n%s", out)
	}
	for _, k := range []string{
		"txsPerBlock=",
		"energyPerBlock=",
		"energyPerTx=",
		"vmTxsPerBlock=",
		"nativeTxsPerBlock=",
		"vmTxSharePct=",
		"rawEnergyPerSec=",
		"rawEnergyPerVMTx=",
		"billedToRawEnergyRatio=",
		"vmMsPerVMTx=",
		"vmNsPerRawEnergy=",
		"execBusyPct=",
		"bufferWaitPct=",
		"applySamples=",
		"applyCoveragePct=",
		"importMsPerBlock=",
		"applyMsPerBlock=",
		"importOverheadMsPerBlock=",
		"outsideTxMsPerBlock=",
		"executeFixedMsPerBlock=",
		"transactionMsPerTx=",
		"rewardsMsPerBlock=",
		"blockStatsMsPerBlock=",
		"inflight=",
		"stateCommitMsPerBlock=",
		"commitmentUpdatesPerBlock=",
		"stateCommitNsPerUpdate=",
		"persistMsPerBlock=",
		"persistMetadataBytesPerBlock=",
		"persistMetadataBytesPerTx=",
		"execElapsed=",
		"applyElapsed=",
		"bufferWaitElapsed=",
		"validate=",
		"execute=",
		"transactionExecute=",
		"accountStateRoot=",
		"adaptiveEnergy=",
		"rewards=",
		"shieldedFinalize=",
		"witnessFlush=",
		"blockStatistics=",
		"energy=",
		"energyPerSec=",
		"vmTransactions=",
		"nativeTransactions=",
		"vmExecution=",
		"vmRawEnergy=",
		"maintenance=",
		"stateCommit=",
		"stateCommitMeasured=",
		"stateCommitPrepare=",
		"stateCommitFlatWrite=",
		"stateCommitFlatFlush=",
		"stateCommitKVCompute=",
		"stateCommitKVNodes=",
		"stateCommitAccountTrieUpdate=",
		"stateCommitAccountTrieMarshal=",
		"stateCommitAccountTrieGeneration=",
		"stateCommitAccountTrieWrite=",
		"stateCommitFinalize=",
		"stateCommitAccountTrieCommit=",
		"stateCommitTrieNodes=",
		"stateCommitTrieFlush=",
		"stateCommitReopen=",
		"stateCommitAccounts=",
		"stateCommitKVAccounts=",
		"stateCommitKVItems=",
		"stateCommitmentUpdates=",
		"stateMutAccountCreates=",
		"stateMutAccountUpdates=",
		"stateMutAccountDeletes=",
		"stateMutCodeUpdates=",
		"stateMutCodeDeletes=",
		"stateMutContractMetaUpdates=",
		"stateMutContractMetaDeletes=",
		"stateMutStoragePuts=",
		"stateMutStorageDeletes=",
		"stateMutStorageNoops=",
		"stateMutKVPuts=",
		"stateMutKVDeletes=",
		"stateMutKVNoops=",
		"stateMutTop=",
		"stateMutKVTop=",
		"dpUpdate=",
		"persist=",
		"persistMetadataRecords=",
		"persistMetadataBytes=",
		"persistTransactionLookupRows=",
		"persistTraceAccounts=",
		"hooks=",
		"blockBuffer=",
		"requested=",
		"retryList=",
		"syncStageComplete=",
		"syncStageCompleted=",
		"syncStageScheduled=",
		"peerState=",
		"inflight=",
		"fetchList=",
	} {
		if !strings.Contains(detail, k) {
			t.Errorf("missing key %q in detail line:\n%s", k, detail)
		}
	}
}

func TestReportSegmentInfoIsCompactOperationalStatus(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	h := gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)
	gtronlog.SetDefault(gtronlog.NewLogger(h))

	start := time.Now().Add(-2 * time.Second)
	(&SyncService{stats: tsync.NewStats()}).reportSegment(tsync.Snapshot{
		StartTime:   start,
		TotalStart:  start.Add(-8 * time.Second),
		Blocks:      20,
		Txs:         40,
		ApplyBlocks: 20,
		ApplyTxs:    40,
		TotalBlocks: 80,
		TotalTxs:    160,
		TxKinds:     map[string]int{"TransferContract": 40},
		ApplyStats: core.ApplyStats{EnergyUsageTotal: 6_000_000_000, StateCommitDetail: state.CommitStats{
			Mutations: state.CommitMutationStats{StoragePuts: 12, AccountUpdates: 8},
		}},
	}, syncdl.NewDiagnostics(3, 4, 1, []syncdl.PeerDiagnostics{
		{ID: "active", Inflight: 2},
		{ID: "done", Done: true},
	}), 90, 10, nil)

	out := buf.String()
	var segmentLine string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, `msg="Imported blocks"`) {
			segmentLine = line
		}
	}
	for _, field := range []string{
		"head=90", "blocks=20", "txs=40", "blk/s=10", "tx/s=20", "energy/s=",
		"remain=10", "peers=1", "peersTotal=2", "buf=3", "retries=1", "alloc=", "sys=", "elapsed=",
	} {
		if !strings.Contains(segmentLine, field) {
			t.Errorf("missing real-time field %q:\n%s", field, segmentLine)
		}
	}
	for _, field := range []string{
		"Sync import diagnostics", "execElapsed=", "stateCommit=", "peerState=",
		"energy=", "txTop=", "stateMutTop=", "stateMutKVTop=",
		"vmMsPerVMTx=", "outsideTxMsPerBlock=", "persistMetadataBytesPerTx=",
	} {
		if strings.Contains(out, field) {
			t.Errorf("diagnostic field %q emitted at info level:\n%s", field, out)
		}
	}
}

func TestFormatCompactEnergy(t *testing.T) {
	for _, tc := range []struct {
		value float64
		want  string
	}{
		{0, "0"},
		{999.125, "999.13"},
		{1_000, "1.00k"},
		{18_436.725, "18.44k"},
		{999_999.125, "1000.00k"},
		{1_000_000, "1.00M"},
		{18_436_725, "18.44M"},
		{1_000_000_000, "1.00B"},
		{18_436_725_910, "18.44B"},
		{-2_304_014_432.64, "-2.30B"},
	} {
		if got := formatCompactEnergy(tc.value); got != tc.want {
			t.Errorf("formatCompactEnergy(%v) = %q, want %q", tc.value, got, tc.want)
		}
	}
}

func TestSyncEnergyPerSecCalculationAndFormatting(t *testing.T) {
	if got := syncEnergyPerSec(6_000_000_001, 2*time.Second); got != 3_000_000_000.5 {
		t.Fatalf("energyPerSec = %v, want 3000000000.5", got)
	}
	if got := formatSyncEnergyPerSec(6_000_000_001, 2*time.Second); got != "3.00B" {
		t.Fatalf("formatted energyPerSec = %q, want 3.00B", got)
	}
	if got := formatSyncEnergyPerSec(36_873, 2*time.Second); got != "18.44k" {
		t.Fatalf("formatted energyPerSec = %q, want 18.44k", got)
	}
	for _, tc := range []struct {
		total   int64
		elapsed time.Duration
	}{
		{0, time.Second},
		{-1, time.Second},
		{1, 0},
	} {
		if got := syncEnergyPerSec(tc.total, tc.elapsed); got != 0 {
			t.Errorf("syncEnergyPerSec(%d, %s) = %v, want 0", tc.total, tc.elapsed, got)
		}
	}
}

func TestSyncImportWindowObservationSeparatesWorkAndSupply(t *testing.T) {
	s := tsync.Snapshot{
		Blocks:            10,
		Txs:               40,
		ApplyBlocks:       10,
		ApplyTxs:          40,
		ExecElapsed:       800 * time.Millisecond,
		BufferWaitElapsed: 100 * time.Millisecond,
		ApplyStats: core.ApplyStats{
			Validate:           50 * time.Millisecond,
			Execute:            400 * time.Millisecond,
			TransactionExecute: 300 * time.Millisecond,
			AccountStateRoot:   10 * time.Millisecond,
			AdaptiveEnergy:     20 * time.Millisecond,
			Rewards:            30 * time.Millisecond,
			ShieldedFinalize:   5 * time.Millisecond,
			WitnessFlush:       5 * time.Millisecond,
			BlockStatistics:    10 * time.Millisecond,
			EnergyUsageTotal:   8_000_000,
			VMTransactions:     10,
			NativeTransactions: 30,
			VMExecution:        100 * time.Millisecond,
			VMRawEnergyUsage:   4_000_000,
			Maintenance:        10 * time.Millisecond,
			StateCommit:        200 * time.Millisecond,
			StateCommitDetail: state.CommitStats{
				Accounts:          30,
				KVAccounts:        20,
				KVItems:           100,
				CommitmentUpdates: 50,
				Mutations: state.CommitMutationStats{
					StoragePuts:    40,
					StorageDeletes: 10,
					KVPutItems:     60,
					KVDeleteItems:  20,
				},
			},
			DPUpdate: 20 * time.Millisecond,
			Persist:  100 * time.Millisecond,
			PersistDetail: core.PersistStats{
				MetadataRecords:       20,
				MetadataBytes:         10_000,
				TransactionLookupRows: 10,
				TraceAccounts:         5,
			},
			Hooks: 20 * time.Millisecond,
		},
	}
	s.ApplyP95 = 99*time.Millisecond + 250*time.Microsecond
	s.ApplyP95Samples = s.ApplyBlocks
	got := newSyncImportWindowObservation(s, 2*time.Second)
	for name, check := range map[string]struct{ got, want float64 }{
		"blocks/s":                 {got.BlocksPerSec, 5},
		"txs/s":                    {got.TxsPerSec, 20},
		"txs/block":                {got.TxsPerBlock, 4},
		"energy/s":                 {got.EnergyPerSec, 4_000_000},
		"energy/block":             {got.EnergyPerBlock, 800_000},
		"energy/tx":                {got.EnergyPerTx, 200_000},
		"vm tx/s":                  {got.VMTransactionsPerSec, 5},
		"native tx/s":              {got.NativeTransactionsPerSec, 15},
		"vm tx/block":              {got.VMTransactionsPerBlock, 1},
		"native tx/block":          {got.NativeTransactionsPerBlock, 3},
		"vm tx share":              {got.VMTransactionShare, 0.25},
		"raw energy/s":             {got.RawEnergyPerSec, 2_000_000},
		"raw energy/vm tx":         {got.RawEnergyPerVMTransaction, 400_000},
		"billed/raw energy":        {got.BilledToRawEnergyRatio, 2},
		"vm ms/vm tx":              {got.VMExecutionMillisPerVMTransaction, 10},
		"vm ns/raw energy":         {got.VMExecutionNanosPerRawEnergy, 25},
		"exec busy":                {got.ExecBusyRatio, 0.4},
		"buffer wait":              {got.BufferWaitRatio, 0.05},
		"apply coverage":           {got.ApplyCoverageRatio, 1},
		"import ms/block":          {got.ImportMillisPerBlock, 80},
		"apply ms/block":           {got.ApplyMillisPerBlock, 80},
		"apply p95 ms/block":       {got.ApplyP95Millis, 99.25},
		"import overhead/block":    {got.ImportOverheadMillisPerBlock, 0},
		"outside tx ms/block":      {got.OutsideTxMillisPerBlock, 50},
		"execute fixed ms/block":   {got.ExecuteFixedMillisPerBlock, 10},
		"execute ms/block":         {got.ExecuteMillisPerBlock, 40},
		"transaction ms/block":     {got.TransactionMillisPerBlock, 30},
		"transaction ms/tx":        {got.TransactionMillisPerTx, 7.5},
		"reward ms/block":          {got.RewardsMillisPerBlock, 3},
		"block stats ms/block":     {got.BlockStatsMillisPerBlock, 1},
		"commit ms/block":          {got.StateCommitMillisPerBlock, 20},
		"commit accounts/block":    {got.StateCommitAccountsPerBlock, 3},
		"commit kv accounts/block": {got.StateCommitKVAccountsPerBlock, 2},
		"commit kv items/block":    {got.StateCommitKVItemsPerBlock, 10},
		"storage writes/block":     {got.StateStorageWritesPerBlock, 5},
		"kv writes/block":          {got.StateKVWritesPerBlock, 8},
		"commitment updates/block": {got.CommitmentUpdatesPerBlock, 5},
		"commit ns/update":         {got.StateCommitNanosPerCommitmentUpdate, 4_000_000},
		"persist ms/block":         {got.PersistMillisPerBlock, 10},
		"metadata bytes/block":     {got.PersistMetadataBytesPerBlock, 1_000},
		"metadata bytes/tx":        {got.PersistMetadataBytesPerTx, 250},
		"metadata records/block":   {got.PersistMetadataRecordsPerBlock, 2},
		"lookup rows/block":        {got.PersistLookupRowsPerBlock, 1},
		"trace accounts/block":     {got.PersistTraceAccountsPerBlock, 0.5},
	} {
		if check.got != check.want {
			t.Errorf("%s = %v, want %v", name, check.got, check.want)
		}
	}
}

func TestSyncImportWindowObservationUsesCompletedApplyCoverage(t *testing.T) {
	s := tsync.Snapshot{
		Blocks:      10,
		Txs:         40,
		ApplyBlocks: 8,
		ApplyTxs:    32,
		ExecElapsed: 800 * time.Millisecond,
		ApplyStats: core.ApplyStats{
			Execute:            320 * time.Millisecond,
			TransactionExecute: 240 * time.Millisecond,
			EnergyUsageTotal:   6_400,
		},
	}
	got := newSyncImportWindowObservation(s, time.Second)
	if got.ApplyCoverageRatio != 0.8 {
		t.Fatalf("apply coverage = %v, want 0.8", got.ApplyCoverageRatio)
	}
	if got.ApplyMillisPerBlock != 40 || got.TransactionMillisPerTx != 7.5 {
		t.Fatalf("coverage-normalized apply/tx = %v/%v, want 40/7.5", got.ApplyMillisPerBlock, got.TransactionMillisPerTx)
	}
	if got.EnergyPerBlock != 800 || got.EnergyPerTx != 200 {
		t.Fatalf("coverage-normalized energy = %v/block %v/tx, want 800/200", got.EnergyPerBlock, got.EnergyPerTx)
	}
	if got.ImportOverheadMillisPerBlock != 0 {
		t.Fatalf("mismatched coverage must suppress import-overhead subtraction, got %v", got.ImportOverheadMillisPerBlock)
	}
}

func TestSyncProgressWindowsAlignToWallClock(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	now := time.Date(2026, 7, 31, 12, 3, 27, 0, loc)
	wantNext := time.Date(2026, 7, 31, 12, 5, 0, 0, loc)
	if got := nextSyncProgressBoundary(now); !got.Equal(wantNext) {
		t.Fatalf("next boundary = %v, want %v", got, wantNext)
	}

	hour := time.Date(2026, 7, 31, 13, 0, 0, 0, loc)
	windows := dueSyncProgressWindows(hour)
	if len(windows) != 3 || windows[0].label != "5m" || windows[1].label != "30m" || windows[2].label != "1h" {
		t.Fatalf("hour windows = %+v, want 5m/30m/1h", windows)
	}
	halfHour := time.Date(2026, 7, 31, 13, 30, 0, 0, loc)
	windows = dueSyncProgressWindows(halfHour)
	if len(windows) != 2 || windows[0].label != "5m" || windows[1].label != "30m" {
		t.Fatalf("half-hour windows = %+v, want 5m/30m", windows)
	}
	midnight := time.Date(2026, 8, 1, 0, 0, 0, 0, loc)
	windows = dueSyncProgressWindows(midnight)
	if len(windows) != 4 || windows[3].label != "1d" || !windows[3].from.Equal(midnight.AddDate(0, 0, -1)) {
		t.Fatalf("midnight windows = %+v, want natural previous day", windows)
	}
}

func TestReportCalendarProgressEmitsDueWindows(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	h := gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)
	gtronlog.SetDefault(gtronlog.NewLogger(h))

	loc := time.FixedZone("UTC+8", 8*60*60)
	boundary := time.Date(2026, 7, 31, 12, 0, 0, 0, loc)
	stats := tsync.NewStats()
	stats.InitSession(boundary.Add(-2 * time.Hour))
	stats.ObserveSpeed(boundary.Add(-30*time.Minute), 300, 5*time.Minute, time.Hour)
	ss := &SyncService{
		stats:        stats,
		pause:        tsync.NewPauseGate(),
		syncedTipNum: 90,
	}
	ss.syncing.Store(true)
	ss.targetHeadNum.Store(100)
	ss.reportCalendarProgress(boundary)

	out := buf.String()
	if got := strings.Count(out, `msg="Sync window summary"`); got != 3 {
		t.Fatalf("progress line count = %d, want 3:\n%s", got, out)
	}
	for _, field := range []string{
		"window=5m", "window=30m", "window=1h",
		"head=90", "progress=90", "remain=10", "blocks=", "avg=", "min=", "max=", "eta=",
	} {
		if !strings.Contains(out, field) {
			t.Errorf("missing progress field %q:\n%s", field, out)
		}
	}
	if strings.Contains(out, "warming=") || strings.Contains(out, "from=") {
		t.Errorf("unexpected warmup/timestamp fields on full window:\n%s", out)
	}
}

func TestReportCalendarProgressSuppressesWarmupETA(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	loc := time.FixedZone("UTC+8", 8*60*60)
	boundary := time.Date(2026, 7, 31, 12, 0, 0, 0, loc)
	stats := tsync.NewStats()
	stats.InitSession(boundary.Add(-5 * time.Minute))
	stats.ObserveSpeed(boundary, 300, 5*time.Minute, time.Hour)
	ss := &SyncService{
		stats:        stats,
		pause:        tsync.NewPauseGate(),
		syncedTipNum: 90,
	}
	ss.syncing.Store(true)
	ss.targetHeadNum.Store(100)
	ss.reportCalendarProgress(boundary)

	for _, line := range strings.Split(buf.String(), "\n") {
		if !strings.Contains(line, "window=1h") {
			continue
		}
		if !strings.Contains(line, "warming=true") {
			t.Fatalf("1h warmup line missing warming=true:\n%s", line)
		}
		if strings.Contains(line, " eta=") {
			t.Fatalf("1h warmup line emitted unstable ETA:\n%s", line)
		}
		return
	}
	t.Fatalf("missing 1h progress line:\n%s", buf.String())
}

func TestUnavailableSyncPeerInfoIsRateLimited(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "range-peer", false, nil)
	ss := &SyncService{}
	ss.reportUnavailableSyncPeer(peer, 100, 1_000, 2_000)
	ss.reportUnavailableSyncPeer(peer, 101, 1_000, 2_000)

	out := buf.String()
	if got := strings.Count(out, `msg="Historical sync peers unavailable"`); got != 1 {
		t.Fatalf("range summary count = %d, want 1:\n%s", got, out)
	}
	for _, field := range []string{"rejectedSinceLastReport=1", "needFrom=100", "samplePeerLowest=1000", "samplePeerHead=2000"} {
		if !strings.Contains(out, field) {
			t.Errorf("missing range summary field %q:\n%s", field, out)
		}
	}
}

func TestUnavailableSyncPeerConcurrentAccounting(t *testing.T) {
	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, "range-peer", false, nil)
	ss := &SyncService{}
	ss.lastPeerRangeSummary.Store(time.Now().UnixNano())

	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ss.reportUnavailableSyncPeer(peer, 100, 1_000, 2_000)
		}()
	}
	wg.Wait()
	if got := ss.peerRangeRejects.Load(); got != 64 {
		t.Fatalf("pending rejected peers = %d, want 64", got)
	}
}

func TestSync_StartupRepairSummaryLogged(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	h := gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelDebug)
	gtronlog.SetDefault(gtronlog.NewLogger(h))

	ss := &SyncService{}
	ss.logSyncStartupRepairSummary(syncdl.SessionStartupApplyResult{
		HasSyncPipelineRepair: true,
		SyncPipelineRepairResult: syncdl.SyncPipelineProgressRepairResult{
			Repairs:           []syncdl.SyncStageProgressRepair{{Stage: rawdb.StageSyncImport}, {Stage: rawdb.StageSyncExecution}, {Stage: rawdb.StageSyncCommitment}},
			Kept:              2,
			Deleted:           1,
			HasBlocked:        true,
			FirstBlockedStage: rawdb.StageSyncCommitment,
		},
		HasSyncPipelineOrderRepair: true,
		SyncPipelineOrderRepair: syncdl.SyncPipelineProgressOrderRepairResult{
			Complete: true,
			Deleted:  1,
			Updated:  2,
			Repairs: []syncdl.SyncPipelineProgressOrderRepair{
				{Stage: rawdb.StageSyncBodies},
				{Stage: rawdb.StageSyncImport},
				{Stage: rawdb.StageSyncExecution},
			},
		},
		HasSyncPipelineCursor: true,
		SyncPipelineCursor: syncdl.SyncPipelineProgressCursor{
			StageRows:   4,
			HasLast:     true,
			LastStage:   rawdb.StageSyncExecution,
			LastBlock:   6,
			LastHasHash: true,
			HasNext:     true,
			NextStage:   rawdb.StageSyncCommitment,
		},
		HasStagedBodyRestore: true,
		StagedBodyRestore: syncdl.StagedBodyRestoreResult{
			Restored:         3,
			TargetHead:       9,
			NextExpected:     7,
			NeedPruneTail:    true,
			PruneFrom:        8,
			HaveLastRestored: true,
			LastRestoredNum:  6,
		},
	})

	out := buf.String()
	var summaryLine, diagnosticLine string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "Sync startup repair summary") {
			summaryLine = line
		}
		if strings.Contains(line, "Sync startup repair diagnostics") {
			diagnosticLine = line
		}
	}
	if summaryLine == "" {
		t.Fatalf("expected startup repair summary line, got:\n%s", out)
	}
	for _, field := range []string{"repairComplete=false", "repairRows=3", "kept=2", "deleted=1", "blockedStage=SyncCommitment", "orderDeleted=1", "orderUpdated=2", "cursorRows=4", "cursorLastBlock=6", "cursorNextStage=SyncCommitment", "stagedBodiesRestored=3", "stagedPruneFrom=8"} {
		if !strings.Contains(summaryLine, field) {
			t.Errorf("missing compact summary field %q:\n%s", field, summaryLine)
		}
	}
	if strings.Contains(summaryLine, "syncStartup") {
		t.Fatalf("verbose diagnostic fields leaked into Info summary:\n%s", summaryLine)
	}
	if diagnosticLine == "" {
		t.Fatalf("expected startup repair diagnostics at Debug, got:\n%s", out)
	}
	for _, k := range []string{
		"syncStartupRepairComplete=false",
		"syncStartupRepairKept=2",
		"syncStartupRepairMissing=0",
		"syncStartupRepairDeleted=1",
		"syncStartupRepairHasBlocked=true",
		"syncStartupRepairFirstBlocked=SyncCommitment",
		"syncStartupRepairRows=3",
		"syncStartupPipelineOrderRepairChecked=true",
		"syncStartupPipelineOrderRepairComplete=true",
		"syncStartupPipelineOrderRepairDeleted=1",
		"syncStartupPipelineOrderRepairUpdated=2",
		"syncStartupPipelineOrderRepairRows=3",
		"syncStartupPipelineCursorChecked=true",
		"syncStartupPipelineCursorRows=4",
		"syncStartupPipelineCursorHasLast=true",
		"syncStartupPipelineCursorLastStage=SyncExecution",
		"syncStartupPipelineCursorLastBlock=6",
		"syncStartupPipelineCursorLastHasHash=true",
		"syncStartupPipelineCursorHasNext=true",
		"syncStartupPipelineCursorNextStage=SyncCommitment",
		"syncStartupStagedRestored=3",
		"syncStartupStagedTargetHead=9",
		"syncStartupStagedNextExpected=7",
		"syncStartupStagedNeedPruneTail=true",
		"syncStartupStagedPruneFrom=8",
		"syncStartupStagedHaveLastRestored=true",
		"syncStartupStagedLastRestored=6",
	} {
		if !strings.Contains(out, k) {
			t.Errorf("missing key/value %q in startup summary line:\n%s", k, out)
		}
	}
}

func TestSlowestStateCommitPhasePrefersAccountTrieLeafWhenAvailable(t *testing.T) {
	phase, elapsed := slowestStateCommitPhase(core.ApplyStats{
		StateCommitDetail: state.CommitStats{
			KVCompute:             2 * time.Second,
			AccountTrieUpdate:     10 * time.Second,
			AccountTrieMarshal:    time.Second,
			AccountTrieGeneration: 500 * time.Millisecond,
			AccountTrieWrite:      6 * time.Second,
		},
	})
	if phase != "accountTrieWrite" || elapsed != 6*time.Second {
		t.Fatalf("slowestStateCommitPhase = %s %v, want accountTrieWrite 6s", phase, elapsed)
	}
}

func TestSlowestStateCommitPhaseFallsBackToAccountTrieAggregate(t *testing.T) {
	phase, elapsed := slowestStateCommitPhase(core.ApplyStats{
		StateCommitDetail: state.CommitStats{
			KVCompute:         2 * time.Second,
			AccountTrieUpdate: 10 * time.Second,
		},
	})
	if phase != "accountTrieUpdate" || elapsed != 10*time.Second {
		t.Fatalf("slowestStateCommitPhase = %s %v, want accountTrieUpdate 10s", phase, elapsed)
	}
}

func TestUnresponsiveSyncPeerDisconnectQuarantinesAndRateLimits(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	bc := makeTestChain(t)
	handler := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{MaxPeers: 5}, handler)
	handler.SetServer(srv)
	ss := NewSyncService(bc, handler)
	handler.SetSyncService(ss)

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	d1, d2 := gnet.Pipe()
	defer d1.Close()
	defer d2.Close()

	peer1 := p2p.NewPeer(c1, "198.51.100.31:18888", false, nil)
	peer1.RecordDisconnectCause("read: EOF")
	peer2 := p2p.NewPeer(d1, "198.51.100.32:18888", false, nil)
	peer2.RecordDisconnectCause("read: EOF")

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps1, _ := ss.addPeerStateLocked(peer1)
	ps1.initialSyncRequested = true
	ps2, _ := ss.addPeerStateLocked(peer2)
	ps2.initialSyncRequested = true
	ss.mu.Unlock()

	ss.peerDisconnectedWithEndpoint(peer1, &corepb.Endpoint{Port: 18888})
	ss.peerDisconnectedWithEndpoint(peer2, &corepb.Endpoint{Port: 18888})

	out := buf.String()
	if got := strings.Count(out, `msg="Unresponsive sync peers disconnected"`); got != 1 {
		t.Fatalf("unresponsive disconnect summary count = %d, want 1:\n%s", got, out)
	}
	if strings.Contains(out, `msg="Sync peer disconnected"`) {
		t.Fatalf("unexpected active-peer disconnect log for unresponsive peers:\n%s", out)
	}
	for _, field := range []string{`sampleCause="read: EOF"`, "quarantined=true", "disconnectedSinceLastReport=1"} {
		if !strings.Contains(out, field) {
			t.Errorf("missing unresponsive summary field %q:\n%s", field, out)
		}
	}
	if err := srv.AddPeer(peer1.ID()); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("expected peer1 to be quarantined after unresponsive disconnect, got err=%v", err)
	}
	if err := srv.AddPeer(peer2.ID()); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("expected peer2 to be quarantined after unresponsive disconnect, got err=%v", err)
	}

	// Stopping must not quarantine peers on local teardown.
	e1, e2 := gnet.Pipe()
	defer e1.Close()
	defer e2.Close()
	peer3 := p2p.NewPeer(e1, "198.51.100.33:18888", false, nil)
	peer3.RecordDisconnectCause("local shutdown: PEER_QUITING")
	ss.lastPeerDisconnectSummary.Store(0)
	ss.mu.Lock()
	if !ss.initSessionLocked(time.Now()) {
		ss.mu.Unlock()
		t.Fatal("initSessionLocked failed before teardown test")
	}
	ps3, _ := ss.addPeerStateLocked(peer3)
	ps3.initialSyncRequested = true
	ss.mu.Unlock()
	ss.stopping.Store(true)
	ss.peerDisconnectedWithEndpoint(peer3, nil)
	if !strings.Contains(buf.String(), "quarantined=false") {
		t.Fatalf("expected quarantined=false while stopping:\n%s", buf.String())
	}
}

func TestActiveSyncPeerDisconnectLogsCause(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	bc := makeTestChain(t)
	handler := NewTronHandler(bc, nil, nil)
	srv := p2p.NewServer(p2p.ServerConfig{MaxPeers: 5}, handler)
	handler.SetServer(srv)
	ss := NewSyncService(bc, handler)
	handler.SetSyncService(ss)

	ln, err := gnet.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peerAddr := ln.Addr().String()
	_ = ln.Close()

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	peer := p2p.NewPeer(c1, peerAddr, false, nil)
	peer.RecordDisconnectCause("keepalive timeout")

	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ps, _ := ss.addPeerStateLocked(peer)
	ps.initialSyncRequested = true
	ps.inventoryResponses = 1
	ps.blocksReceived = 5
	ss.mu.Unlock()

	ss.peerDisconnectedWithEndpoint(peer, nil)

	out := buf.String()
	if got := strings.Count(out, `msg="Sync peer disconnected"`); got != 1 {
		t.Fatalf("active disconnect log count = %d, want 1:\n%s", got, out)
	}
	for _, field := range []string{`cause="keepalive timeout"`, "blocksReceived=5", "remainingPeers=0"} {
		if !strings.Contains(out, field) {
			t.Errorf("missing active disconnect field %q:\n%s", field, out)
		}
	}
	if err := srv.AddPeer(peer.ID()); err != nil && strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("active sync peer should not be quarantined on disconnect: %v", err)
	}
}

func TestSyncStartupRepairSummaryLevelBySessionAndAction(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	noopResult := syncdl.SessionStartupApplyResult{
		HasSyncPipelineRepair:    true,
		SyncPipelineRepairResult: syncdl.SyncPipelineProgressRepairResult{Complete: true, Kept: 4},
		HasSyncPipelineCursor:    true,
		SyncPipelineCursor:       syncdl.SyncPipelineProgressCursor{Complete: true, StageRows: 4},
		HasBodiesReadyRefresh:    true,
	}

	// First session emits at Info even for clean no-op startup.
	ss := &SyncService{sessionGen: 1}
	ss.logSyncStartupRepairSummary(noopResult)
	if !strings.Contains(buf.String(), `msg="Sync startup repair summary"`) {
		t.Fatalf("expected sessionGen=1 startup summary at Info, got:\n%s", buf.String())
	}

	// Subsequent clean no-op sessions suppress Info and emit only at Debug.
	buf.Reset()
	ss.sessionGen = 2
	ss.logSyncStartupRepairSummary(noopResult)
	if buf.Len() != 0 {
		t.Fatalf("expected sessionGen>1 clean startup summary to be suppressed at Info, got:\n%s", buf.String())
	}

	// Actual repair action on sessionGen > 1 still emits at Info.
	actionResult := noopResult
	actionResult.SyncPipelineRepairResult.Deleted = 1
	ss.logSyncStartupRepairSummary(actionResult)
	if !strings.Contains(buf.String(), `msg="Sync startup repair summary"`) {
		t.Fatalf("expected startup repair summary with Deleted=1 at Info, got:\n%s", buf.String())
	}
}

func TestStartSyncWithReasonAndFinishSyncLogsContext(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	bc := makeTestChain(t)
	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer h.Stop()

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	go func() {
		drain := make([]byte, 4096)
		for {
			if _, err := c2.Read(drain); err != nil {
				return
			}
		}
	}()

	peer := p2p.NewPeer(c1, "198.51.100.40:18888", false, h)
	peer.Start()
	defer peer.Stop()
	h.mu.Lock()
	h.peers[peer.ID()] = &peerState{
		peer:      peer,
		connState: peerStateHandshaked,
		rl:        p2p.NewRateLimiter(),
		headNum:   42,
	}
	h.mu.Unlock()

	ss.StartSyncWithReason(peer, "hello")
	ss.mu.Lock()
	if ps := ss.peers[peer.ID()]; ps != nil {
		ps.chainRequested = false
		ps.done = true
	}
	ss.mu.Unlock()
	ss.finishSyncInternal(false)

	out := buf.String()
	for _, want := range []string{
		`msg="Sync started"`,
		"localHead=0",
		"peerHead=42",
		"gap=42",
		"reason=hello",
		"session=1",
		"peers=1",
		`msg="Sync complete"`,
		"fromHead=0",
		"head=0",
		"totalBlocks=0",
		"totalTxs=0",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in sync start/complete logs:\n%s", want, out)
		}
	}
}

func TestInitSessionLockedCleanStartupSuppressesInfoSummary(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	bc := makeTestChain(t)
	for i := int64(1); i <= 3; i++ {
		blk := stubBlock(i, bc.CurrentBlock().Hash())
		if err := bc.InsertBlockWithoutVerify(blk); err != nil {
			t.Fatalf("insert block %d: %v", i, err)
		}
	}
	b1 := bc.GetBlockByNumber(1)
	if b1 == nil {
		t.Fatal("missing block 1")
	}
	// Seed canonical pipeline stage progress at block 1 while canonical head has
	// advanced to block 3 via gossip (matching mainnet live-tip state where no
	// staged bodies and no StageSyncBodiesReady row exist).
	for _, stage := range syncdl.SyncPipelineProgressStages() {
		if err := rawdb.WriteStageProgressWithHash(bc.DB(), stage, b1.Number(), b1.Hash()); err != nil {
			t.Fatalf("write stage %s: %v", stage, err)
		}
	}

	h := NewTronHandler(bc, nil, nil)
	ss := NewSyncService(bc, h)
	h.SetSyncService(ss)
	defer h.Stop()

	// Session 1 still emits the startup summary at Info for initial observability.
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	if !strings.Contains(buf.String(), `msg="Sync startup repair summary"`) {
		t.Fatalf("expected session 1 startup summary at Info, got:\n%s", buf.String())
	}

	// Subsequent clean sessions with no staged bodies and no StageSyncBodiesReady
	// row must suppress "Sync startup repair summary" at Info level.
	buf.Reset()
	ss.mu.Lock()
	ss.initSessionLocked(time.Now())
	ss.mu.Unlock()
	if strings.Contains(buf.String(), `msg="Sync startup repair summary"`) {
		t.Fatalf("expected clean subsequent initSessionLocked to suppress startup repair summary at Info, got:\n%s", buf.String())
	}
}

func TestDishonestSyncPeerDisconnectSummaryThrottlesInfoAndEscalatesWarn(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	bc := makeTestChain(t)
	ss := NewSyncService(bc, nil)
	defer ss.Stop()

	c1, c2 := gnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	p1 := p2p.NewPeer(c1, "198.51.100.81:18888", false, nil)

	d1, d2 := gnet.Pipe()
	defer d1.Close()
	defer d2.Close()
	p2 := p2p.NewPeer(d1, "198.51.100.82:18888", false, nil)

	e1, e2 := gnet.Pipe()
	defer e1.Close()
	defer e2.Close()
	p3 := p2p.NewPeer(e1, "198.51.100.83:18888", false, nil)

	// Burst with remainingPeers > 0: only 1 INFO summary emitted, no WARN storm.
	ss.reportDishonestSyncPeerDisconnect(p1, "inventory tip #10 (remain=0) below hello head #20", 10, 20, 0, true, 5)
	ss.reportDishonestSyncPeerDisconnect(p2, "inventory tip #10 (remain=0) below hello head #20", 10, 20, 0, true, 4)

	out := buf.String()
	if got := strings.Count(out, `msg="Dishonest sync peers disconnected"`); got != 1 {
		t.Fatalf("dishonest disconnect summary count = %d, want 1:\n%s", got, out)
	}
	if strings.Contains(out, "lvl=warn") {
		t.Fatalf("unexpected WARN when remainingPeers > 0:\n%s", out)
	}
	for _, want := range []string{"lvl=info", "disconnectedSinceLastReport=1", "samplePeer=198.51.100.81:18888", "quarantined=true", "remainingPeers=5"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in throttled INFO summary:\n%s", want, out)
		}
	}

	// Exhausting remainingPeers == 0 immediately escalates to WARN even inside the throttle window
	// and flushes the suppressed count (p2 + p3 = 2).
	buf.Reset()
	ss.reportDishonestSyncPeerDisconnect(p3, "inventory tip #10 (remain=0) below hello head #20", 10, 20, 0, true, 0)
	out = buf.String()
	if got := strings.Count(out, `msg="Dishonest sync peers disconnected"`); got != 1 {
		t.Fatalf("exhausted dishonest disconnect WARN count = %d, want 1:\n%s", got, out)
	}
	for _, want := range []string{"lvl=warn", "disconnectedSinceLastReport=2", "samplePeer=198.51.100.83:18888", "remainingPeers=0"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in escalated WARN summary:\n%s", want, out)
		}
	}
}
