package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus/dpos"
	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	tnet "github.com/tronprotocol/go-tron/net"
	"github.com/tronprotocol/go-tron/node"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestGreenfieldFailClosedOnLegacyHistoryDirectory(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := chainDataDir(dataDir)
	legacyHistDir := historyDataDir(dataDir)
	if err := os.MkdirAll(legacyHistDir, 0o755); err != nil {
		t.Fatalf("mkdir legacy history: %v", err)
	}

	if err := ensureGreenfieldNoLegacyHistoryDir(dbPath); err == nil ||
		!strings.Contains(err.Error(), "legacy history/ Pebble") ||
		!strings.Contains(err.Error(), "fresh sync from #0") {
		t.Fatalf("ensureGreenfieldNoLegacyHistoryDir = %v, want fail-closed legacy history/ error", err)
	}

	ctx := makeDBFlagSet(t, nil)
	if _, err := openPebbleDB(ctx, dbPath); err == nil || !strings.Contains(err.Error(), "archive-journal") {
		t.Fatalf("openPebbleDB on legacy history/ dir = %v, want fail-closed error", err)
	}

	if _, _, err := openGreenfieldChaindataDB(ctx, dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), false); err == nil ||
		!strings.Contains(err.Error(), "archive-journal") {
		t.Fatalf("openGreenfieldChaindataDB on legacy history/ dir = %v, want fail-closed error", err)
	}
}

func TestGreenfieldFailClosedOnLegacyDirectHistoryMetadataMarkers(t *testing.T) {
	for _, marker := range [][]byte{legacyDirectHistoryLayoutKey, legacyDirectHistoryPairKey} {
		t.Run(string(marker), func(t *testing.T) {
			dataDir := t.TempDir()
			dbPath := chainDataDir(dataDir)
			rawDB, err := rawdb.NewPebbleDB(dbPath, 16, 16)
			if err != nil {
				t.Fatalf("NewPebbleDB: %v", err)
			}
			if err := rawDB.Put(marker, []byte{1}); err != nil {
				_ = rawDB.Close()
				t.Fatalf("put marker: %v", err)
			}
			if err := rawDB.Close(); err != nil {
				t.Fatalf("close rawDB: %v", err)
			}

			ctx := makeDBFlagSet(t, nil)
			if _, err := openPebbleDB(ctx, dbPath); err == nil || !strings.Contains(err.Error(), "DirectHistoryStore") {
				t.Fatalf("openPebbleDB accepted legacy marker %q: %v", string(marker), err)
			}
			if _, _, err := openGreenfieldChaindataDB(ctx, dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), false); err == nil ||
				!strings.Contains(err.Error(), "DirectHistoryStore") {
				t.Fatalf("openGreenfieldChaindataDB accepted legacy marker %q: %v", string(marker), err)
			}
		})
	}
}

func TestGreenfieldArchiveJournalBootstrapOnlyWhenEnabled(t *testing.T) {
	// Neither history nor call traces enabled -> nil journal and no directory created.
	dirDisabled := t.TempDir()
	j, jDir, err := openGreenfieldArchiveJournal(dirDisabled, &params.ChainConfig{
		HistoryEnabled:    false,
		CallTracesEnabled: false,
	}, nil)
	if err != nil || j != nil || jDir != "" {
		t.Fatalf("disabled journal = (%v, %q, %v), want (nil, \"\", nil)", j, jDir, err)
	}
	if _, statErr := os.Stat(journalDataDir(dirDisabled)); !os.IsNotExist(statErr) {
		t.Fatalf("journal directory unexpectedly created when disabled: %v", statErr)
	}

	// History + CallTraces enabled -> opens under <datadir>/gtron/journal with both streams.
	dirEnabled := t.TempDir()
	var syncFlag atomic.Bool
	syncFlag.Store(true)
	j, jDir, err = openGreenfieldArchiveJournal(dirEnabled, &params.ChainConfig{
		HistoryEnabled:    true,
		CallTracesEnabled: true,
	}, syncFlag.Load)
	if err != nil || j == nil {
		t.Fatalf("enabled journal = (%v, %q, %v), want non-nil", j, jDir, err)
	}
	defer func() {
		if closeErr := j.Close(); closeErr != nil {
			t.Errorf("journal.Close: %v", closeErr)
		}
	}()
	if jDir != journalDataDir(dirEnabled) {
		t.Fatalf("journalDir = %q, want %q", jDir, journalDataDir(dirEnabled))
	}
	for _, sub := range []string{"state", "calltrace"} {
		if info, err := os.Stat(filepath.Join(jDir, sub)); err != nil || !info.IsDir() {
			t.Fatalf("expected journal subdir %q to exist: err=%v", sub, err)
		}
	}
	if _, statErr := os.Stat(historyDataDir(dirEnabled)); !os.IsNotExist(statErr) {
		t.Fatalf("legacy history/ directory must never be created: %v", statErr)
	}
}

func TestResolveGreenfieldCPUWorkersAndBudgetClamping(t *testing.T) {
	syncW, idleW, err := resolveGreenfieldCPUWorkers(0, 16)
	if err != nil || syncW != 10 || idleW != 14 {
		t.Fatalf("16 vCPU auto = (%d, %d, %v), want (10, 14, nil)", syncW, idleW, err)
	}
	syncW, idleW, err = resolveGreenfieldCPUWorkers(0, 4)
	if err != nil || syncW != 2 || idleW != 2 {
		t.Fatalf("4 vCPU auto = (%d, %d, %v), want (2, 2, nil)", syncW, idleW, err)
	}
	syncW, idleW, err = resolveGreenfieldCPUWorkers(3, 16)
	if err != nil || syncW != 3 || idleW != 3 {
		t.Fatalf("override 3 = (%d, %d, %v), want (3, 3, nil)", syncW, idleW, err)
	}
	if _, _, err := resolveGreenfieldCPUWorkers(-1, 16); err == nil {
		t.Fatal("expected negative cpu workers override to fail")
	}
}

func TestCachedDiskAvailProbeTTLAndMinVolume(t *testing.T) {
	now := time.Unix(1000, 0)
	var calls int
	probe := &cachedDiskAvailProbe{
		paths: []string{"/volA", "/volB"},
		ttl:   diskAvailProbeCacheTTL,
		now:   func() time.Time { return now },
		diskFn: func(p string) (vfs.DiskUsage, error) {
			calls++
			if p == "/volA" {
				return vfs.DiskUsage{AvailBytes: 10 << 30, TotalBytes: 100 << 30}, nil
			}
			return vfs.DiskUsage{AvailBytes: 3 << 30, TotalBytes: 50 << 30}, nil
		},
	}

	avail, total, ok := probe.sample()
	if !ok || avail != 3<<30 || total != 50<<30 || calls != 2 {
		t.Fatalf("first sample = (%d, %d, %v) calls=%d, want (3GiB, 50GiB, true) calls=2", avail, total, ok, calls)
	}
	// Within 5s TTL, returns cached result without additional syscalls.
	now = now.Add(4 * time.Second)
	avail2, total2, ok2 := probe.sample()
	if !ok2 || avail2 != avail || total2 != total || calls != 2 {
		t.Fatalf("cached sample = (%d, %d, %v) calls=%d, want cached with calls=2", avail2, total2, ok2, calls)
	}
	// Past 5s TTL, refreshes.
	now = now.Add(2 * time.Second)
	_, _, _ = probe.sample()
	if calls != 4 {
		t.Fatalf("refreshed calls = %d, want 4", calls)
	}
}

func TestResolveGreenfieldColdCoverageModes(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	chainDB := rawdb.NewChainDB(db, rawdb.NoopAncient{})

	blk5 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 5}},
	})
	blk10 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 10}},
	})
	if err := rawdb.WriteBlock(db, blk5); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlock(db, blk10); err != nil {
		t.Fatal(err)
	}
	hash5 := blk5.Hash()
	hash10 := blk10.Hash()

	// 1. Fresh DB -> (0, 0).
	stCov, ctCov, err := resolveGreenfieldColdCoverage(db, chainDB, nil)
	if err != nil || stCov != 0 || ctCov != 0 {
		t.Fatalf("fresh cold coverage = (%d, %d, %v), want (0, 0, nil)", stCov, ctCov, err)
	}

	// 2. Snapshot-restored DB (StageSnapshotInstall present, StageSnapshotBuild absent) -> head block.
	head := rawdb.NewStateCommitmentHead()
	head.BlockNum = 10
	head.BlockHash = hash10
	head.TxNum = 500
	if err := rawdb.WriteStateCommitmentHead(db, head); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotInstall, 500); err != nil {
		t.Fatal(err)
	}
	stCov, ctCov, err = resolveGreenfieldColdCoverage(db, chainDB, nil)
	if err != nil || stCov != 10 || ctCov != 0 {
		t.Fatalf("restored archive coverage = (%d, %d, %v), want (10, 0, nil)", stCov, ctCov, err)
	}

	// 3. Verified StageSnapshotBuild + StageSnapshotCallTraceBuild take strict precedence.
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 5, hash5); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotCallTraceBuild, 5, hash5); err != nil {
		t.Fatal(err)
	}
	stCov, ctCov, err = resolveGreenfieldColdCoverage(db, chainDB, nil)
	if err != nil || stCov != 5 || ctCov != 5 {
		t.Fatalf("verified stage coverage = (%d, %d, %v), want (5, 5, nil)", stCov, ctCov, err)
	}
}

func TestGreenfieldMaintenanceRuntimeLifecycleWiringAllModes(t *testing.T) {
	modes := []struct {
		name            string
		historyMode     string
		callTraces      bool
		wantEventLogs   bool
		wantBlockExpiry uint64
		wantHistWindow  uint64
	}{
		{
			name:            "archive_with_call_traces",
			historyMode:     params.HistoryModeArchive,
			callTraces:      true,
			wantEventLogs:   true,
			wantBlockExpiry: 0,
			wantHistWindow:  0,
		},
		{
			name:            "full",
			historyMode:     params.HistoryModeFull,
			callTraces:      false,
			wantEventLogs:   false,
			wantBlockExpiry: params.HistoryDefaultPruneWindow,
			wantHistWindow:  params.HistoryDefaultPruneWindow,
		},
		{
			name:            "minimal",
			historyMode:     params.HistoryModeMinimal,
			callTraces:      false,
			wantEventLogs:   false,
			wantBlockExpiry: params.HistoryMinimalDefaultPruneWindow,
			wantHistWindow:  params.HistoryMinimalDefaultPruneWindow,
		},
		{
			name:            "blocks",
			historyMode:     params.HistoryModeBlocks,
			callTraces:      false,
			wantEventLogs:   false,
			wantBlockExpiry: 0,
			wantHistWindow:  params.HistoryDefaultPruneWindow,
		},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			dbPath := chainDataDir(dataDir)
			ancientPath := ancientDataDir(dataDir)
			snapDir := stateSnapshotsDir(dataDir)

			db, syncDB, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), true)
			if err != nil {
				t.Fatalf("openGreenfieldChaindataDB: %v", err)
			}

			fz, err := rawdbfreezer.NewFreezer(ancientPath, "", false, 2049, chainfreezer.FreezerTableSet())
			if err != nil {
				_ = db.Close()
				t.Fatalf("NewFreezer: %v", err)
			}

			verCache := statesnapshots.NewChainFreezerVerificationCache(snapDir)
			snapMgr, err := statesnapshots.OpenManagerWithChainVerificationCache(snapDir, verCache)
			if err != nil {
				_ = fz.Close()
				_ = db.Close()
				t.Fatalf("OpenManager: %v", err)
			}

			key, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
			genesis := makeDevGenesis(witnessAddr, false, 21600000)
			chainCfg, _, err := core.SetupGenesisBlockWithAncient(db, rawdb.NewFreezerReader(fz), genesis)
			if err != nil {
				t.Fatalf("SetupGenesisBlock: %v", err)
			}
			chainCfg.HistoryMode = tc.historyMode
			chainCfg.HistoryEnabled = true
			chainCfg.CallTracesEnabled = tc.callTraces

			var syncActive atomicSyncActive
			journal, journalDir, err := openGreenfieldArchiveJournal(dataDir, chainCfg, syncActive.Active)
			if err != nil {
				t.Fatalf("openGreenfieldArchiveJournal: %v", err)
			}

			sdb := state.NewDatabaseWithConfig(rawdb.WrapKeyValueStore(db), state.DatabaseConfig{})
			bc, err := core.NewBlockChainWithConfig(db, sdb, chainCfg, core.BlockChainConfig{
				Ancient:        rawdb.NewFreezerReader(fz),
				ArchiveJournal: journal,
			})
			if err != nil {
				t.Fatalf("NewBlockChainWithConfig: %v", err)
			}
			engine := dpos.New(bc)
			bc.SetEngine(engine)
			bc.SetFlushSolidifiedOnClose(true)
			bc.SetStateCodeColdHistory(snapMgr)
			snapMgr.SetEventLogCanonicalSource(newGreenfieldSnapshotChainSource(bc))
			snapMgr.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(bc.ChainDB()))
			bc.ChainDB().SetEventLogReader(snapMgr)
			bc.ChainDB().SetCallTraceColdReader(snapMgr)

			pool := txpool.New()
			broadcaster := tnet.NewBroadcastService(nil)
			handler := tnet.NewTronHandler(bc, pool, broadcaster)
			syncService := tnet.NewSyncService(bc, handler)
			syncActive.Bind(syncService.IsSyncing)
			handler.SetSyncService(syncService)

			epochCfg := chainfreezer.DefaultEpochRunnerConfig()
			epochCfg.Interval = 50 * time.Millisecond
			epochCfg.TxCompactInterval = 50 * time.Millisecond
			epochCfg.SegmentBlocks = 4
			epochCfg.FrameBlocks = 2
			epochCfg.MarginBlocks = 0
			epochCfg.MetricsNamespace = "test/cmd/wiring/" + tc.name + "/"

			rt, err := newGreenfieldMaintenanceRuntime(greenfieldMaintenanceConfig{
				DataDir:            dataDir,
				ChainDataDir:       dbPath,
				JournalDir:         journalDir,
				AncientDir:         ancientPath,
				StateSnapshotDir:   snapDir,
				ChainConfig:        chainCfg,
				DB:                 db,
				SyncDB:             syncDB,
				BlockChain:         bc,
				AncientStore:       fz,
				Journal:            journal,
				SnapshotManager:    snapMgr,
				VerificationCache:  verCache,
				SyncActive:         syncActive.Active,
				EpochRunnerConfig:  epochCfg,
				MemoryBudgetMiB:    256, // exercise clamping below default 1536 MiB worker budget
				CPUWorkersOverride: 2,
			})
			if err != nil {
				t.Fatalf("newGreenfieldMaintenanceRuntime: %v", err)
			}
			if rt.Publisher == nil || rt.Scheduler == nil || rt.Backpressure == nil ||
				rt.HistoryWorker == nil || rt.EpochRunner == nil || rt.MaintenanceWorker == nil {
				t.Fatalf("missing core maintenance components: %+v", rt)
			}
			if (rt.CallTraceWorker != nil) != tc.callTraces {
				t.Fatalf("CallTraceWorker present=%v, want %v", rt.CallTraceWorker != nil, tc.callTraces)
			}
			if (rt.EventLogPublisher != nil) != tc.wantEventLogs {
				t.Fatalf("EventLogPublisher present=%v, want %v", rt.EventLogPublisher != nil, tc.wantEventLogs)
			}
			if got := historyRetentionWindow(chainCfg); got != tc.wantHistWindow {
				t.Fatalf("historyRetentionWindow = %d, want %d", got, tc.wantHistWindow)
			}
			if got := blockExpiryWindow(chainCfg); got != tc.wantBlockExpiry {
				t.Fatalf("blockExpiryWindow = %d, want %d", got, tc.wantBlockExpiry)
			}

			// Attach hooks BEFORE syncService.Start()!
			if err := rt.AttachHooks(bc, syncService); err != nil {
				t.Fatalf("AttachHooks: %v", err)
			}
			syncService.Start()

			stack, err := node.New(&node.Config{DataDir: dataDir})
			if err != nil {
				t.Fatalf("node.New: %v", err)
			}
			rt.RegisterLifecycles(stack)
			if err := stack.Start(); err != nil {
				t.Fatalf("stack.Start: %v", err)
			}

			// Insert 3 signed blocks (solidified on single-witness dev chain) to
			// exercise OnSolidifiedFlushed -> ArchiveJournal + workers under -race.
			emptyTxRoot, err := types.TransactionMerkleRoot(nil)
			if err != nil {
				t.Fatalf("TransactionMerkleRoot: %v", err)
			}
			parent := bc.CurrentBlock()
			for n := int64(1); n <= 3; n++ {
				blk := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:         n,
							Timestamp:      n * params.BlockProducedInterval,
							ParentHash:     parent.Hash().Bytes(),
							WitnessAddress: witnessAddr.Bytes(),
							TxTrieRoot:     emptyTxRoot.Bytes(),
						},
					},
				})
				if err := core.SignBlock(blk, key); err != nil {
					t.Fatalf("SignBlock(%d): %v", n, err)
				}
				if err := bc.InsertBlock(blk); err != nil {
					t.Fatalf("InsertBlock(%d): %v", n, err)
				}
				parent = blk
			}

			// Verify shutdown ordering: BeginStop -> sync stop -> stack.Stop ->
			// bc.Close (flushes into open journal) -> rt.Close -> snapMgr -> journal -> fz -> db.
			rt.BeginStop()
			handler.Stop()
			syncService.Stop()
			if err := stack.Stop(); err != nil {
				t.Fatalf("stack.Stop: %v", err)
			}
			if err := bc.Close(); err != nil {
				t.Fatalf("bc.Close: %v", err)
			}
			if err := rt.Close(); err != nil {
				t.Fatalf("rt.Close: %v", err)
			}
			if err := snapMgr.Close(); err != nil {
				t.Fatalf("snapMgr.Close: %v", err)
			}
			if err := journal.Close(); err != nil {
				t.Fatalf("journal.Close: %v", err)
			}
			if err := fz.Close(); err != nil {
				t.Fatalf("fz.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}

			// Ensure zero legacy history/ directory was created.
			if _, statErr := os.Stat(historyDataDir(dataDir)); !os.IsNotExist(statErr) {
				t.Fatalf("legacy history/ directory unexpectedly created: %v", statErr)
			}

			// Reopen ArchiveJournal + BlockChain cleanly to verify crash-free persistence.
			db2, _, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), false)
			if err != nil {
				t.Fatalf("reopen chaindata: %v", err)
			}
			defer db2.Close()
			fz2, err := rawdbfreezer.NewFreezer(ancientPath, "", false, 2049, chainfreezer.FreezerTableSet())
			if err != nil {
				t.Fatalf("reopen freezer: %v", err)
			}
			defer fz2.Close()
			snapMgr2, err := statesnapshots.OpenManager(snapDir)
			if err != nil {
				t.Fatalf("reopen snapMgr: %v", err)
			}
			defer snapMgr2.Close()
			j2, _, err := openGreenfieldArchiveJournal(dataDir, chainCfg, nil)
			if err != nil {
				t.Fatalf("reopen archive journal: %v", err)
			}
			defer j2.Close()
			stCov, ctCov, err := resolveGreenfieldColdCoverage(db2, rawdb.NewChainDB(db2, rawdb.NewFreezerReader(fz2)), snapMgr2)
			if err != nil {
				t.Fatalf("resolveGreenfieldColdCoverage on reopen: %v", err)
			}
			bc2, err := core.NewBlockChainWithConfig(db2, state.NewDatabase(rawdb.WrapKeyValueStore(db2)), chainCfg, core.BlockChainConfig{
				Ancient:              rawdb.NewFreezerReader(fz2),
				ArchiveJournal:       j2,
				ColdStateCovered:     stCov,
				ColdCallTraceCovered: ctCov,
			})
			if err != nil {
				t.Fatalf("reopen BlockChainWithConfig: %v", err)
			}
			if got := bc2.CurrentBlock().Number(); got != 3 {
				_ = bc2.Close()
				t.Fatalf("reopened head = %d, want 3", got)
			}
			if err := bc2.Close(); err != nil {
				t.Fatalf("bc2.Close: %v", err)
			}
		})
	}
}

type orderedStopLifecycle struct {
	name  string
	mu    *sync.Mutex
	order *[]string
}

func (l orderedStopLifecycle) Start() error { return nil }
func (l orderedStopLifecycle) Stop() error {
	l.mu.Lock()
	*l.order = append(*l.order, l.name)
	l.mu.Unlock()
	return nil
}

func TestGreenfieldLifecycleRegistrationOrderStopsWorkersBeforePublisherAndScheduler(t *testing.T) {
	// Verify node.Node stops lifecycles in strict reverse order of RegisterLifecycles.
	stack, err := node.New(&node.Config{})
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu    sync.Mutex
		order []string
	)
	for _, name := range []string{
		"scheduler",
		"publisher",
		"history-worker",
		"calltrace-worker",
		"epoch-runner",
		"maintenance-worker",
	} {
		stack.RegisterLifecycle(orderedStopLifecycle{name: name, mu: &mu, order: &order})
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	if err := stack.Stop(); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"maintenance-worker",
		"epoch-runner",
		"calltrace-worker",
		"history-worker",
		"publisher",
		"scheduler",
	}
	if !slices.Equal(order, want) {
		t.Fatalf("reverse stop order = %v, want %v", order, want)
	}
}

func TestBackpressureChainEpochDrainableOnlyGuardPreventsZeroEpochDeadlock(t *testing.T) {
	// Even if UnfrozenChainBytes exceeds 6 GiB while readyEpochs == 0,
	// BackpressureController MUST NOT latch BackpressureChainEpoch because
	// EpochRunner cannot drain an incomplete 65,536-block epoch.
	var readyEpochs atomic.Uint64
	var unfrozenBytes atomic.Uint64
	unfrozenBytes.Store(10 << 30)

	bp, err := maintenance.NewBackpressureController(maintenance.BackpressureConfig{
		Enabled: true,
		Probes: maintenance.BackpressureProbes{
			ChainEpochBacklog: func() (uint64, uint64) {
				r := readyEpochs.Load()
				if r == 0 {
					return 0, 0
				}
				return r, unfrozenBytes.Load()
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bp.AdmissionReady() || bp.HoldingFast() {
		t.Fatal("expected AdmissionReady=true when readyEpochs==0 despite large unfrozenBytes")
	}

	// Once 1 complete epoch becomes drainable AND unfrozenBytes >= 6 GiB, latch engages.
	readyEpochs.Store(1)
	if bp.AdmissionReady() || !bp.HoldingFast() {
		t.Fatal("expected backpressure hold when readyEpochs==1 and unfrozenBytes==10GiB")
	}

	// Draining that epoch back to readyEpochs==0 immediately releases backpressure.
	readyEpochs.Store(0)
	bp.NotifyProgress()
	if bp.HoldingFast() {
		t.Fatal("expected backpressure release after draining readyEpochs to 0")
	}
}

func TestFreezerChainEpochSourceOnEpochFrozenDrainsUnfrozenBytes(t *testing.T) {
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	fz, err := rawdbfreezer.NewFreezer(t.TempDir(), "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	defer fz.Close()

	cfg := *params.MainnetChainConfig
	cfg.HistoryEnabled = false
	genesis := &params.Genesis{Config: &cfg, DynamicProperties: map[string]int64{}}
	_, parent, err := core.SetupGenesisBlock(db, genesis)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := core.NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), &cfg, core.BlockChainConfig{
		Ancient: rawdb.NewFreezerReader(fz),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()

	for n := int64(1); n <= 8; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     n,
					Timestamp:  3000 * n,
					ParentHash: parent[:],
				},
			},
		})
		if err := bc.InsertSyncBlocksWithStageHook([]*types.Block{blk}, nil); err != nil {
			t.Fatal(err)
		}
		parent = blk.Hash()
	}

	before := bc.UnfrozenChainBytes()
	if before == 0 {
		t.Fatal("expected non-zero UnfrozenChainBytes after inserting 8 blocks")
	}
	src := newFreezerChainEpochSource(bc, 0)
	// Simulate freezing [0, 4) after reading blocks 1..3.
	for n := uint64(1); n <= 3; n++ {
		if _, _, err := src.ReadBlockRawStrict(n); err != nil {
			t.Fatal(err)
		}
	}
	src.OnEpochFrozen(4)
	mid := bc.UnfrozenChainBytes()
	if mid >= before {
		t.Fatalf("UnfrozenChainBytes did not decrease after OnEpochFrozen(4): before=%d mid=%d", before, mid)
	}
	// Freezing through head+1 drains remaining bytes cleanly to 0 without underflow.
	src.OnEpochFrozen(9)
	if after := bc.UnfrozenChainBytes(); after != 0 {
		t.Fatalf("UnfrozenChainBytes after draining past head = %d, want 0", after)
	}
}

func TestSystemdServiceGreenfieldDefaults(t *testing.T) {
	path := filepath.Join("..", "..", "deploy", "systemd", "gtron.service")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	body := string(raw)
	if strings.Contains(body, "--history.cross-block-dedup") {
		t.Fatal("gtron.service must not contain retired --history.cross-block-dedup")
	}
	for _, want := range []string{
		"Environment=GOMEMLIMIT=20GiB",
		"Environment=GOGC=100",
		"Environment=MALLOC_ARENA_MAX=4",
		"Environment=GTRON_ASYNC_COMMIT_DEPTH=4",
		"--prune.mode archive",
		"--db.cache 8192",
		"--db.handles 8192",
		"--index.call-traces",
		"LimitNOFILE=131072",
		"MemoryMax=40G",
		"TimeoutStopSec=600",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("gtron.service missing required directive/flag %q", want)
		}
	}
}

type hiddenSyncWrapper struct {
	ethdb.KeyValueStore
}

func (w *hiddenSyncWrapper) Unwrap() ethdb.KeyValueStore { return w.KeyValueStore }

func TestGreenfieldStageWriteSyncsUnwrappedPebbleThroughSidecars(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := chainDataDir(dataDir)
	db, syncDB, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), true)
	if err != nil {
		t.Fatalf("openGreenfieldChaindataDB(withSidecars=true): %v", err)
	}
	defer db.Close()

	// Persistent sidecars wrap *pebbledb.Database; verify db is actually
	// sidecar-wrapped and both syncDB and resolveKeyValueSyncer unwrap to the
	// underlying Pebble SyncKeyValue callback.
	if rawdb.CodeSizeIndexFor(db) == nil {
		t.Fatal("expected openGreenfieldChaindataDB(withSidecars=true) to attach CodeSizeIndex sidecar")
	}
	if _, hasUnwrap := db.(interface{ Unwrap() ethdb.KeyValueStore }); !hasUnwrap {
		t.Fatalf("expected sidecar-wrapped db (%T) to expose Unwrap()", db)
	}
	if syncDB == nil {
		t.Fatal("openGreenfieldChaindataDB returned nil syncDB")
	}
	if err := syncDB(); err != nil {
		t.Fatalf("syncDB() on sidecar-wrapped db failed: %v", err)
	}
	unwrappedSync := resolveKeyValueSyncer(&hiddenSyncWrapper{KeyValueStore: db})
	if unwrappedSync == nil {
		t.Fatal("resolveKeyValueSyncer returned nil for nested sidecar-wrapped Pebble")
	}
	if err := unwrappedSync(); err != nil {
		t.Fatalf("resolveKeyValueSyncer()() failed: %v", err)
	}

	var syncCalls atomic.Int64
	trackedSync := func() error {
		syncCalls.Add(1)
		return syncDB()
	}
	h5 := tcommon.Hash{0x05}
	h10 := tcommon.Hash{0x10}
	h7 := tcommon.Hash{0x07}
	if err := writeMonotonicVerifiedStageSync(db, trackedSync, rawdb.StageSnapshotBuild, 5, h5); err != nil {
		t.Fatalf("advance to 5: %v", err)
	}
	if err := writeMonotonicVerifiedStageSync(db, trackedSync, rawdb.StageSnapshotBuild, 10, h10); err != nil {
		t.Fatalf("advance to 10: %v", err)
	}
	// Regressing write (7 < 10) must be a monotonic no-op (no overwrite, no sync).
	if err := writeMonotonicVerifiedStageSync(db, trackedSync, rawdb.StageSnapshotBuild, 7, h7); err != nil {
		t.Fatalf("regressive write 7: %v", err)
	}
	if got := syncCalls.Load(); got != 2 {
		t.Fatalf("syncCalls = %d, want 2", got)
	}
	row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBuild)
	if err != nil || !ok || row.BlockNum != 10 || row.BlockHash != h10 {
		t.Fatalf("StageSnapshotBuild = (%+v, %v, %v), want block 10 hash %s", row, ok, err, h10.Hex())
	}
}

func TestGreenfieldSnapshotRestoredDatadirSurvivesPostRestoreSyncAndRestart(t *testing.T) {
	for _, tc := range []struct {
		name         string
		historyMode  string
		writeInstall bool
		writeExpiry  bool
	}{
		{name: "archive_install_without_stage_snapshot_build", historyMode: params.HistoryModeArchive, writeInstall: true},
		{name: "full_expiry_without_stage_snapshot_build", historyMode: params.HistoryModeFull, writeExpiry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			dbPath := chainDataDir(dataDir)
			snapDir := stateSnapshotsDir(dataDir)

			key, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
			genesis := makeDevGenesis(witnessAddr, false, 21600000)
			emptyTxRoot, err := types.TransactionMerkleRoot(nil)
			if err != nil {
				t.Fatal(err)
			}

			// Step 1: Build a chain through block 3 (simulating a snapshot restore at cut block 3
			// where no ArchiveJournal extents exist for blocks 1..3 and StageSnapshotBuild was NOT
			// persisted yet, while block 3's canonical StateTxRange row exists in chaindata).
			db, _, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), false)
			if err != nil {
				t.Fatal(err)
			}
			chainCfg, _, err := core.SetupGenesisBlock(db, genesis)
			if err != nil {
				t.Fatal(err)
			}
			chainCfg.HistoryMode = tc.historyMode
			chainCfg.HistoryEnabled = true

			bc, err := core.NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), chainCfg, core.BlockChainConfig{})
			if err != nil {
				t.Fatal(err)
			}
			bc.SetEngine(dpos.New(bc))
			bc.SetFlushSolidifiedOnClose(true)

			parent := bc.CurrentBlock()
			var blk2Hash tcommon.Hash
			for n := int64(1); n <= 3; n++ {
				blk := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:         n,
							Timestamp:      n * params.BlockProducedInterval,
							ParentHash:     parent.Hash().Bytes(),
							WitnessAddress: witnessAddr.Bytes(),
							TxTrieRoot:     emptyTxRoot.Bytes(),
						},
					},
				})
				if err := core.SignBlock(blk, key); err != nil {
					t.Fatal(err)
				}
				if err := bc.InsertBlock(blk); err != nil {
					t.Fatal(err)
				}
				if n == 2 {
					blk2Hash = blk.Hash()
				}
				parent = blk
			}
			if err := bc.Close(); err != nil {
				t.Fatal(err)
			}

			// Mark restored stage metadata (WITHOUT StageSnapshotBuild) to reproduce
			// a pre-existing snapshot-restored datadir.
			head3, ok, err := rawdb.ReadStateCommitmentHead(db)
			if err != nil || !ok || head3.BlockNum != 3 {
				t.Fatalf("commitment head at cut 3 = (%+v, %v, %v)", head3, ok, err)
			}
			if tc.writeInstall {
				if err := rawdb.WriteStageProgress(db, rawdb.StageSnapshotInstall, head3.TxNum); err != nil {
					t.Fatal(err)
				}
			}
			if tc.writeExpiry {
				if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, 2, blk2Hash); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// Step 2: Boot greenfield node with ArchiveJournal, sync blocks 4..5 into
			// ArchiveJournal (WITHOUT coldifying/writing StageSnapshotBuild), and stop.
			db2, _, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), false)
			if err != nil {
				t.Fatal(err)
			}
			snapMgr2, err := statesnapshots.OpenManager(snapDir)
			if err != nil {
				t.Fatal(err)
			}
			j2, _, err := openGreenfieldArchiveJournal(dataDir, chainCfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			stCov2, ctCov2, err := resolveGreenfieldColdCoverage(db2, rawdb.NewChainDB(db2, rawdb.NoopAncient{}), snapMgr2)
			if err != nil || stCov2 != 3 {
				t.Fatalf("boot 1 coldStateCovered = (%d, %d, %v), want 3", stCov2, ctCov2, err)
			}
			bc2, err := core.NewBlockChainWithConfig(db2, state.NewDatabase(rawdb.WrapKeyValueStore(db2)), chainCfg, core.BlockChainConfig{
				ArchiveJournal:       j2,
				ColdStateCovered:     stCov2,
				ColdCallTraceCovered: ctCov2,
			})
			if err != nil {
				t.Fatalf("boot 1 NewBlockChainWithConfig: %v", err)
			}
			bc2.SetEngine(dpos.New(bc2))
			bc2.SetFlushSolidifiedOnClose(true)
			parent = bc2.CurrentBlock()
			for n := int64(4); n <= 5; n++ {
				blk := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{
						RawData: &corepb.BlockHeaderRaw{
							Number:         n,
							Timestamp:      n * params.BlockProducedInterval,
							ParentHash:     parent.Hash().Bytes(),
							WitnessAddress: witnessAddr.Bytes(),
							TxTrieRoot:     emptyTxRoot.Bytes(),
						},
					},
				})
				if err := core.SignBlock(blk, key); err != nil {
					t.Fatal(err)
				}
				if err := bc2.InsertBlock(blk); err != nil {
					t.Fatal(err)
				}
				parent = blk
			}
			if err := bc2.Close(); err != nil {
				t.Fatal(err)
			}
			if err := snapMgr2.Close(); err != nil {
				t.Fatal(err)
			}
			if err := j2.Close(); err != nil {
				t.Fatal(err)
			}
			if err := db2.Close(); err != nil {
				t.Fatal(err)
			}

			// Step 3: Restart BEFORE any cold extent publishes (StageSnapshotBuild still absent,
			// head == 5 > cut == 3, journal has [4..5]). Must resolve coldStateCovered == 3 and
			// recover cleanly without ErrCoverageGap!
			db3, _, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), false)
			if err != nil {
				t.Fatal(err)
			}
			defer db3.Close()
			snapMgr3, err := statesnapshots.OpenManager(snapDir)
			if err != nil {
				t.Fatal(err)
			}
			defer snapMgr3.Close()
			j3, _, err := openGreenfieldArchiveJournal(dataDir, chainCfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer j3.Close()
			stCov3, ctCov3, err := resolveGreenfieldColdCoverage(db3, rawdb.NewChainDB(db3, rawdb.NoopAncient{}), snapMgr3)
			if err != nil || stCov3 != 3 {
				t.Fatalf("boot 2 post-sync coldStateCovered = (%d, %d, %v), want 3", stCov3, ctCov3, err)
			}
			bc3, err := core.NewBlockChainWithConfig(db3, state.NewDatabase(rawdb.WrapKeyValueStore(db3)), chainCfg, core.BlockChainConfig{
				ArchiveJournal:       j3,
				ColdStateCovered:     stCov3,
				ColdCallTraceCovered: ctCov3,
			})
			if err != nil {
				t.Fatalf("boot 2 NewBlockChainWithConfig failed after post-restore sync: %v", err)
			}
			if got := bc3.CurrentBlock().Number(); got != 5 {
				_ = bc3.Close()
				t.Fatalf("boot 2 head = %d, want 5", got)
			}
			if err := bc3.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGreenfieldRewindBelowStageSnapshotBuildReconcilesAndReopens(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := chainDataDir(dataDir)
	snapDir := stateSnapshotsDir(dataDir)

	db, syncDB, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), true)
	if err != nil {
		t.Fatal(err)
	}

	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	witnessAddr := crypto.PubkeyToAddress(&key.PublicKey)
	genesis := makeDevGenesis(witnessAddr, false, 21600000)
	emptyTxRoot, err := types.TransactionMerkleRoot(nil)
	if err != nil {
		t.Fatal(err)
	}

	chainCfg, _, err := core.SetupGenesisBlock(db, genesis)
	if err != nil {
		t.Fatal(err)
	}
	chainCfg.HistoryMode = params.HistoryModeArchive
	chainCfg.HistoryEnabled = true

	j, err := archivejournal.Open(archivejournal.Config{
		Dir:          journalDataDir(dataDir),
		StateEnabled: true,
		BulkStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           4,
			MaxTxNums:           100_000,
			MaxLogicalPrevBytes: 16 << 20,
			MaxRecords:          100_000,
			MaxFileBytes:        16 << 20,
		},
		LiveTipStateLimits: archivejournal.StateSealLimits{
			MaxBlocks:           4,
			MaxTxNums:           100_000,
			MaxLogicalPrevBytes: 16 << 20,
			MaxRecords:          100_000,
			MaxFileBytes:        16 << 20,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	bc, err := core.NewBlockChainWithConfig(db, state.NewDatabase(rawdb.WrapKeyValueStore(db)), chainCfg, core.BlockChainConfig{
		ArchiveJournal: j,
	})
	if err != nil {
		t.Fatal(err)
	}
	bc.SetEngine(dpos.New(bc))
	bc.SetFlushSolidifiedOnClose(true)

	snapMgr, err := statesnapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	bc.SetStateCodeColdHistory(snapMgr)

	// Insert blocks 1..10:
	//   [1..4] -> sealed extent 1
	//   [5..8] -> sealed extent 2
	//   [9..10] -> active journal
	parent := bc.CurrentBlock()
	hashes := make(map[uint64]tcommon.Hash)
	hashes[0] = parent.Hash()
	for n := int64(1); n <= 10; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         n,
					Timestamp:      n * params.BlockProducedInterval,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witnessAddr.Bytes(),
					TxTrieRoot:     emptyTxRoot.Bytes(),
				},
			},
		})
		if err := core.SignBlock(blk, key); err != nil {
			t.Fatal(err)
		}
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatal(err)
		}
		hashes[uint64(n)] = blk.Hash()
		parent = blk
	}
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()

	// Coldify both sealed extents [1..4] and [5..8] via HistoryColdWorker with
	// synced OnStageSnapshotBuild!
	var stageSyncCalls atomic.Int64
	pub := statesnapshots.NewManifestPublisher(statesnapshots.ManifestPublisherConfig{
		Dir:            snapDir,
		CoalesceWindow: -1,
	})
	if err := pub.Start(); err != nil {
		t.Fatal(err)
	}
	hw, err := statesnapshots.NewHistoryColdWorker(statesnapshots.HistoryColdWorkerConfig{
		Dir:       snapDir,
		Journal:   j,
		Publisher: pub,
		OnStageSnapshotBuild: func(toBlock uint64, toBlockHash tcommon.Hash, _ uint64) error {
			stageSyncCalls.Add(1)
			return writeMonotonicVerifiedStageSync(db, syncDB, rawdb.StageSnapshotBuild, toBlock, toBlockHash)
		},
		DisableLiveTipSeals: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		progressed, err := hw.StepOnce(context.Background())
		if err != nil || !progressed {
			t.Fatalf("HistoryColdWorker.StepOnce[%d] = (%v, %v), want progressed", i, progressed, err)
		}
	}
	if err := pub.Close(); err != nil {
		t.Fatal(err)
	}
	if stageSyncCalls.Load() != 2 {
		t.Fatalf("expected 2 synced OnStageSnapshotBuild calls, got %d", stageSyncCalls.Load())
	}
	stageRow, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotBuild)
	if err != nil || !ok || stageRow.BlockNum != 8 {
		t.Fatalf("StageSnapshotBuild after coldify = (%+v, %v, %v), want block 8", stageRow, ok, err)
	}

	// Rewinding strictly into the middle of already-coldified extent [5..8]
	// (target=6) whose journal was already reclaimed MUST fail closed in
	// preflight before touching disk.
	if err := preflightGreenfieldRestartSync(db, chainCfg, j, snapMgr, 6); err == nil || !strings.Contains(err.Error(), "strictly inside already-coldified") {
		t.Fatalf("preflightGreenfieldRestartSync(6) = %v, want fail-closed mid-extent error", err)
	}

	// Rewind to extent boundary 4 (< StageSnapshotBuild 8): preflight passes,
	// extent [5..8] is retired while [1..4] survives, and reconcile clamps
	// StageSnapshotBuild from 8 down to 4.
	if err := preflightGreenfieldRestartSync(db, chainCfg, j, snapMgr, 4); err != nil {
		t.Fatalf("preflightGreenfieldRestartSync(4): %v", err)
	}
	if err := bc.RestartSyncFromHeightWithOptions(4, genesis, nil, nil, core.RestartSyncOptions{}); err != nil {
		t.Fatalf("RestartSyncFromHeightWithOptions(4): %v", err)
	}
	if err := reconcileStageSnapshotBuildAfterRewind(db, bc.ChainDB(), syncDB, j, snapDir, 4); err != nil {
		t.Fatalf("reconcileStageSnapshotBuildAfterRewind(4): %v", err)
	}
	if err := bc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := snapMgr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen cleanly after rewind: resolveGreenfieldColdCoverage MUST NOT fail
	// on deleted block 8, and BlockChain + ArchiveJournal must recover at head 4!
	db2, syncDB2, err := openGreenfieldChaindataDB(makeDBFlagSet(t, nil), dataDir, dbPath, 32, 32, rawdb.DefaultPebbleOptions(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	snapMgr2, err := statesnapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer snapMgr2.Close()
	j2, _, err := openGreenfieldArchiveJournal(dataDir, chainCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()

	stCov, ctCov, err := resolveGreenfieldColdCoverage(db2, rawdb.NewChainDB(db2, rawdb.NoopAncient{}), snapMgr2)
	if err != nil {
		t.Fatalf("resolveGreenfieldColdCoverage after rewind failed: %v", err)
	}
	if stCov != 4 {
		t.Fatalf("coldStateCovered after rewind to 4 = %d, want 4", stCov)
	}
	bc2, err := core.NewBlockChainWithConfig(db2, state.NewDatabase(rawdb.WrapKeyValueStore(db2)), chainCfg, core.BlockChainConfig{
		ArchiveJournal:       j2,
		ColdStateCovered:     stCov,
		ColdCallTraceCovered: ctCov,
	})
	if err != nil {
		t.Fatalf("reopen BlockChain after rewind below StageSnapshotBuild: %v", err)
	}
	bc2.SetStateCodeColdHistory(snapMgr2)
	if got := bc2.CurrentBlock().Number(); got != 4 || bc2.CurrentBlock().Hash() != hashes[4] {
		_ = bc2.Close()
		t.Fatalf("reopened head = (%d, %s), want (4, %s)", got, bc2.CurrentBlock().Hash().Hex(), hashes[4].Hex())
	}

	// Also test rewind to genesis (target=0): StageSnapshotBuild must be deleted cleanly.
	if err := preflightGreenfieldRestartSync(db2, chainCfg, j2, snapMgr2, 0); err != nil {
		_ = bc2.Close()
		t.Fatalf("preflightGreenfieldRestartSync(0): %v", err)
	}
	if err := bc2.RestartSyncFromHeightWithOptions(0, genesis, nil, nil, core.RestartSyncOptions{}); err != nil {
		_ = bc2.Close()
		t.Fatalf("RestartSyncFromHeightWithOptions(0): %v", err)
	}
	if err := reconcileStageSnapshotBuildAfterRewind(db2, bc2.ChainDB(), syncDB2, j2, snapDir, 0); err != nil {
		_ = bc2.Close()
		t.Fatalf("reconcileStageSnapshotBuildAfterRewind(0): %v", err)
	}
	if _, present, err := rawdb.ReadStageProgressRow(db2, rawdb.StageSnapshotBuild); err != nil || present {
		_ = bc2.Close()
		t.Fatalf("StageSnapshotBuild still present after rewind to 0: present=%v err=%v", present, err)
	}
	if err := bc2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGreenfieldRejectsUnsupportedRuntimeSnapshotFlags(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "catalog_signing_key_file",
			args: []string{"--snapshot.catalog-signing-key-file", "/tmp/catalog.key"},
			want: "--snapshot.catalog-signing-key-file is not supported",
		},
		{
			name: "snapshot_serve",
			args: []string{"--snapshot.serve"},
			want: "--snapshot.serve is not supported",
		},
		{
			name: "latest_build_blocks",
			args: []string{"--snapshot.latest-build-blocks", "40000"},
			want: "--snapshot.latest-build-blocks is not supported",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := storedReplayTestContext(t, tc.args...)
			err := validateUnsupportedRuntimeSnapshotFlags(ctx)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validateUnsupportedRuntimeSnapshotFlags(%v) = %v, want %q", tc.args, err, tc.want)
			}
			// Must also fail closed before opening databases in gtron().
			err = gtron(ctx)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("gtron(%v) = %v, want %q", tc.args, err, tc.want)
			}
		})
	}
}
