package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	"github.com/urfave/cli/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

func requireOpsOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestAPIPortBoundsAndSolidityListener(t *testing.T) {
	for _, flag := range []string{"http.port", "jsonrpc.port", "grpc.port", "grpc.solidity.port", "pprof.port", "metrics.port"} {
		for _, value := range []string{"-1", "65536"} {
			ctx := storedReplayTestContext(t, "--"+flag+"="+value)
			if _, err := resolveAPIServerConfig(ctx); err == nil || !strings.Contains(err.Error(), flag) {
				t.Fatalf("%s=%s: %v", flag, value, err)
			}
		}
	}
	cfg, err := resolveAPIServerConfig(storedReplayTestContext(t))
	requireOpsOK(t, err)
	if cfg.GRPCSolidityAddr != "" {
		t.Fatal("solidity listener enabled by default")
	}
	cfg, err = resolveAPIServerConfig(storedReplayTestContext(t, "--grpc.addr=::1", "--grpc.solidity.port=50055"))
	requireOpsOK(t, err)
	if cfg.GRPCSolidityAddr != "[::1]:50055" {
		t.Fatalf("solidity address %q", cfg.GRPCSolidityAddr)
	}
}

func TestGRPCTrustRequiresIndependentOptIn(t *testing.T) {
	saved := *rateLimitGRPCTrustProxyHeadersFlag
	defer func() { *rateLimitGRPCTrustProxyHeadersFlag = saved }()
	for _, trust := range []string{"false", "true"} {
		t.Setenv("GTRON_RATELIMIT_GRPC_TRUST_PROXY_HEADERS", trust)
		ctx := storedReplayTestContext(t, "--ratelimit.trust-proxy-headers", "--ratelimit.trusted-proxies=127.0.0.1")
		mgr, err := buildRateLimitManagerWithContext(ctx, makeConfig(ctx))
		requireOpsOK(t, err)
		call := func(ip string) error {
			c := peer.NewContext(t.Context(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 5555}})
			c = metadata.NewIncomingContext(c, metadata.Pairs("x-forwarded-for", ip))
			_, err := mgr.GRPCUnaryInterceptor()(c, nil, &grpc.UnaryServerInfo{FullMethod: "/protocol.Wallet/GetNowBlock"}, func(context.Context, any) (any, error) { return nil, nil })
			return err
		}
		requireOpsOK(t, call("192.0.2.1"))
		requireOpsOK(t, call("192.0.2.2"))
		want := 1
		if trust == "true" {
			want = 2
		}
		if got := mgr.Stats().GlobalIPCacheSize; got != want {
			t.Fatalf("gRPC trust=%s created %d IP buckets, want %d", trust, got, want)
		}
	}
}

func TestStartupPreflightBeforeMutation(t *testing.T) {
	for _, args := range [][]string{
		{"--sync.restart-from=9", "--sync.restart-only", "--sync.stop-at=8"},
		{"--sync.stop-at=0"},
		{"--snapshot.bootstrap", "--snapshot.fetch.mode=blocks", "--prune.mode=full"},
	} {
		dir := t.TempDir()
		ctx := storedReplayTestContext(t, append(args, "--datadir", dir)...)
		if err := gtron(ctx); err == nil || (!strings.Contains(err.Error(), "--sync.stop-at") && !strings.Contains(err.Error(), "--prune.mode")) {
			t.Fatalf("preflight %v: %v", args, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "gtron")); !os.IsNotExist(err) {
			t.Fatal("preflight touched datadir")
		}
	}
	cfg := &params.ChainConfig{}
	requireOpsOK(t, validateBootstrapHistory(storedReplayTestContext(t, "--snapshot.fetch.mode=minimal"), cfg))
	if cfg.HistoryMode != "minimal" {
		t.Fatal("bootstrap did not select minimal mode")
	}
}

func TestResetAndOfflineSnapshotWriterExclusion(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "node")
	dir := filepath.Join(root, "external")
	requireOpsOK(t, os.MkdirAll(chainDataDir(data), 0755))
	requireOpsOK(t, os.MkdirAll(filepath.Join(dir, "journal"), 0755))
	requireOpsOK(t, os.Symlink(data, filepath.Join(root, "alias")))
	keep := filepath.Join(dir, "a.seg")
	requireOpsOK(t, os.WriteFile(keep, []byte("keep"), 0600))
	for _, path := range []string{data, filepath.Join(data, "gtron"), root, dir, chainDataDir(filepath.Join(root, "alias"))} {
		if err := resetSnapshotFetchDir(path, data); err == nil {
			t.Fatalf("allowed reset of %s", path)
		}
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatal("partial wipe before checking all entries")
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{"--datadir", data, "--snapshot.dir", dir, "--snapshot.reset", "--snapshot.to-block=1", "--snapshot.from-cold"})
	if err := snapshotSyncCmd(ctx); err == nil || !strings.Contains(err.Error(), "--snapshot.reset") {
		t.Fatalf("sync: %v", err)
	}
	lock, err := acquireRuntimeSnapshotWriterLock(dir)
	requireOpsOK(t, err)
	defer lock.Close()
	for _, cmd := range []func(*cli.Context) error{snapshotRestoreCmd, snapshotBootstrapCmd, snapshotBuildBalanceTracesCmd, snapshotBuildSectionBloomsCmd, snapshotPruneChainLookupsCmd, snapshotPruneBalanceTracesCmd, snapshotPruneSectionBloomsCmd} {
		if err := cmd(ctx); err == nil || !strings.Contains(err.Error(), "locked") {
			t.Fatalf("command missed writer lock: %v", err)
		}
	}
}

func TestColdCoverageExpiryAndDiagnostics(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	chain := rawdb.NewChainDB(db, rawdb.NoopAncient{})
	dir := t.TempDir()
	mgr, err := statesnapshots.OpenManager(dir)
	requireOpsOK(t, err)
	defer mgr.Close()
	head := rawdb.NewStateCommitmentHead()
	head.BlockNum, head.BlockHash, head.TxNum = 10, snapshotCmdBlock(10).Hash(), 10
	requireOpsOK(t, rawdb.WriteStateCommitmentHead(db, head))
	requireOpsOK(t, rawdb.WriteBlock(db, snapshotCmdBlock(10)))
	requireOpsOK(t, rawdb.WriteBlock(db, snapshotCmdBlock(7)))
	requireOpsOK(t, rawdb.WriteStageProgressWithHash(db, rawdb.StageChainBlockExpiry, 7, snapshotCmdBlock(7).Hash()))
	for _, stage := range []rawdb.StageID{rawdb.StageSnapshotBuild, rawdb.StageSnapshotCallTraceBuild} {
		requireOpsOK(t, rawdb.WriteStageProgressWithHash(db, stage, 5, snapshotCmdBlock(5).Hash()))
	}
	cfg := &params.ChainConfig{HistoryEnabled: true, HistoryMode: params.HistoryModeFull}
	st, ct, err := resolveGreenfieldColdCoverageForConfig(db, chain, mgr, cfg)
	if err != nil || st != 5 || ct != 0 {
		t.Fatalf("expired state/dormant traces: %d %d %v", st, ct, err)
	}
	requireOpsOK(t, rawdb.WriteHistoryPruneMode(db, params.HistoryModeFull))
	rows, err := dbStageStatusRows(db, chain)
	requireOpsOK(t, err)
	if issues := dbStageStatusSnapshotCoverageForNode(rows, dir, chain, storedReplayTestContext(t, "--index.call-traces=false")); len(issues) != 0 {
		t.Fatalf("dormant expired trace stage: %v", issues)
	}
	if issues := dbStageStatusSnapshotCoverageForNode(rows, dir, chain, storedReplayTestContext(t, "--index.call-traces")); len(issues) == 0 {
		t.Fatal("enabled expired trace stage lacks a cold prefix")
	}
	cfg.CallTracesEnabled = true
	if _, _, err := resolveGreenfieldColdCoverageForConfig(db, chain, mgr, cfg); err == nil {
		t.Fatal("missing active CT prefix accepted")
	}
	requireOpsOK(t, statesnapshots.PublishManifest(dir, statesnapshots.NewManifest(0, 0, nil)))
	ref, err := statesnapshots.BuildCallTraceSegmentFromRecords(dir, 1, 5, snapshotCmdBlock(5).Hash(), nil, []uint64{1, 2, 3, 4, 5})
	requireOpsOK(t, err)
	_, err = statesnapshots.PublishCallTraceSegments(dir, []statesnapshots.SegmentRef{ref}, nil)
	requireOpsOK(t, err)
	if _, ct, err := resolveGreenfieldColdCoverageForConfig(db, chain, mgr, cfg); err != nil || ct != 5 {
		t.Fatalf("expired CT prefix: %d %v", ct, err)
	}
	requireOpsOK(t, rawdb.WriteStageProgress(db, rawdb.StageSnapshotCallTraceBuild, 5))
	if _, _, err := resolveGreenfieldColdCoverageForConfig(db, chain, mgr, cfg); err == nil {
		t.Fatal("unbound trace stage accepted")
	}
	requireOpsOK(t, rawdb.DeleteStageProgress(db, rawdb.StageSnapshotCallTraceBuild))
	requireOpsOK(t, rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 10, head.BlockHash))
	rows, err = dbStageStatusRows(db, chain)
	requireOpsOK(t, err)
	if issues := dbStageStatusSnapshotCoverageForNode(rows, dir, chain, nil); !strings.Contains(strings.Join(issues, " "), "SnapshotBuild") {
		t.Fatalf("missing runtime failure: %v", issues)
	}
	requireOpsOK(t, reconcileStageSnapshotBuildAfterRewind(db, chain, nil, nil, dir, 10))
	if _, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotBuild); ok || err != nil {
		t.Fatalf("uncovered rewind stage remains: %v", err)
	}
}

func TestCanonicalJavaBlockHashStrictAndHotTail(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	// raw_data.number (field 7) precedes timestamp (field 1), with out-of-order
	// unknown fields 99 (0x98,0x06,1) and 98 (0x90,0x06,2) so Go wire hash
	// preserves unknown-field wire order while Java UnknownFieldSet sorts them.
	raw := []byte{0x12, 12, 0x0a, 10, 0x38, 1, 0x08, 2, 0x98, 0x06, 1, 0x90, 0x06, 2}
	block, err := types.UnmarshalBlock(raw)
	requireOpsOK(t, err)
	requireOpsOK(t, rawdb.WriteBlockEncoded(db, block, raw))
	got, ok, err := readCanonicalJavaBlockHashByNumberStrict(db, 1)
	if err != nil || !ok || got != types.CanonicalJavaBlockHash(block) {
		t.Fatalf("canonical ID %x: %v", got, err)
	}
	if wire, err := types.BlockHashFromRaw(raw); err != nil || wire == got {
		t.Fatal("fixture did not distinguish wire encoding")
	}
	if n, ok := hotRangeBytes(db, 1, 1, 64); !ok || n != uint64(len(raw)+epochBlockMetadataOverheadB) {
		t.Fatalf("hot tail %d, ok=%v", n, ok)
	}
	requireOpsOK(t, rawdb.WriteBlockEncoded(db, block, []byte{0xff}))
	if _, _, err := readCanonicalJavaBlockHashByNumberStrict(db, 1); err == nil {
		t.Fatal("malformed body fell back to index")
	}
}

func TestCallTraceImportSuffixAndVerifiedPrefix(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	chain := rawdb.NewChainDB(db, rawdb.NoopAncient{})
	dest := t.TempDir()
	importPart := func(n uint64) error {
		dir := t.TempDir()
		ref, err := statesnapshots.BuildCallTraceSegmentFromRecords(dir, n, n, snapshotCmdBlock(n).Hash(), nil, []uint64{n})
		requireOpsOK(t, err)
		requireOpsOK(t, saveBackfillProgress(dir, &callTraceBackfillProgress{Completed: []statesnapshots.SegmentRef{ref}}))
		_, _, err = runCallTraceImport(dir, dest, db, chain, true)
		return err
	}
	if err := importPart(2); err == nil {
		t.Fatal("missing canonical hash accepted")
	}
	for _, n := range []uint64{1, 2} {
		requireOpsOK(t, rawdb.WriteBlock(db, snapshotCmdBlock(n)))
	}
	requireOpsOK(t, importPart(2))
	if _, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotCallTraceBuild); err != nil || ok {
		t.Fatalf("suffix stage: %v", err)
	}
	requireOpsOK(t, importPart(1))
	row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotCallTraceBuild)
	if err != nil || !ok || !row.HasBlockHash || row.BlockNum != 2 || row.BlockHash != snapshotCmdBlock(2).Hash() {
		t.Fatalf("prefix stage %+v: %v", row, err)
	}
}

func TestBackfillSparseCutFallsThroughToJournal(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	hash := snapshotCmdBlock(1).Hash()
	requireOpsOK(t, rawdb.WriteStateTxRange(db, 1, hash, 1, 2))
	u := &bfUnwinder{histDB: db}
	if _, err := u.unwindBlock(db, 1); err == nil {
		t.Fatal("sparse range accepted without changes")
	}
	if err := u.unwindRange(t.Context(), db, 1, 0); err == nil {
		t.Fatal("batched sparse range accepted without changes")
	}
	u.journalDir = t.TempDir()
	j, err := archivejournal.Open(archivejournal.Config{Dir: u.journalDir, StateEnabled: true})
	requireOpsOK(t, err)
	owner := bfTestAddr(1)
	frame, err := archivejournal.EncodeStateBlockFrame(&rawdb.StateTxRange{BlockNum: 1, BlockHash: hash, BeginTxNum: 1, EndTxNum: 2}, []*rawdb.StateDomainChange{{BlockNum: 1, BlockHash: hash, TxNum: 1, Seq: 1, Owner: owner, FlatDomain: rawdb.StateFlatDomainAccountLatest, PrevExists: true, Prev: []byte("before")}})
	requireOpsOK(t, err)
	requireOpsOK(t, j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: 1, StateFrame: frame}}))
	requireOpsOK(t, j.Sync())
	requireOpsOK(t, j.PublishAppended())
	requireOpsOK(t, j.Close())
	requireOpsOK(t, u.unwindRange(t.Context(), db, 1, 0))
	if data, ok, err := rawdb.ReadStateAccountLatest(db, owner); err != nil || !ok || string(data) != "before" {
		t.Fatalf("journal undo %q: %v", data, err)
	}
}

type drainErrorService struct{ calls int }

func (s *drainErrorService) Start() error { return nil }
func (s *drainErrorService) Stop() error  { s.calls++; return errors.New("first drain error") }

func TestDrainAndEpochFailureRecovery(t *testing.T) {
	svc := new(drainErrorService)
	wrapped := newOnceStopLifecycle(svc)
	first := wrapped.Stop()
	if first == nil || wrapped.Stop() != first || svc.calls != 1 {
		t.Fatal("drain error lost or repeated")
	}
	rt := new(greenfieldMaintenanceRuntime)
	stats := chainfreezer.EpochRunnerStats{EpochErrors: 1, BlockExpiryErrors: 1, TxCompactErrors: 1}
	if rt.failureActive() || !rt.epochFailureActive(stats) {
		t.Fatal("epoch failure not active")
	}
	stats.EpochsFrozen, stats.BlockExpiryTail = 1, 1
	if !rt.epochFailureActive(stats) {
		t.Fatal("unrelated progress cleared compaction failure")
	}
	stats.TxCompactMerges = 1
	if rt.epochFailureActive(stats) {
		t.Fatal("recovered failure latched")
	}
}

func TestUnwindCleanupResumesAndRejectsWrongCut(t *testing.T) {
	data := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	chain := rawdb.NewChainDB(db, rawdb.NoopAncient{})
	mgr, err := statesnapshots.OpenManager(stateSnapshotsDir(data))
	requireOpsOK(t, err)
	defer mgr.Close()
	head := rawdb.NewStateCommitmentHead()
	head.BlockNum, head.TxNum, head.BlockHash = 1, 1, snapshotCmdBlock(1).Hash()
	requireOpsOK(t, rawdb.WriteStateCommitmentHead(db, head))
	requireOpsOK(t, rawdb.WriteBlock(db, snapshotCmdBlock(1)))
	orphan, txHash, _ := snapshotCmdBlockWithTx(t, 2)
	requireOpsOK(t, rawdb.WriteBlock(db, orphan))
	requireOpsOK(t, rawdb.WriteTransactionIndex(db, txHash[:], 2))
	requireOpsOK(t, rawdb.WriteBlockStateRoot(db, orphan.Hash(), common.Hash{1}))
	requireOpsOK(t, rawdb.WriteAccountTrace(db, bfTestAddr(1).Bytes(), 2, 11))
	requireOpsOK(t, rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 2, orphan.Hash()))
	requireOpsOK(t, rawdb.WriteStateCommitmentUnwindCleanup(db, 2, 0))
	syncs := 0
	resume := func() error {
		return resumeGreenfieldUnwindCleanup(db, chain, nil, mgr, data, func() error {
			syncs++
			if syncs == 2 {
				return errors.New("interrupted sync")
			}
			return nil
		})
	}
	if err := resume(); err == nil || rawdb.ReadBlock(chain, 2) == nil {
		t.Fatal("modified mismatched cut")
	}
	requireOpsOK(t, rawdb.WriteStateCommitmentUnwindCleanup(db, 2, 1))
	if err := resume(); err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("first attempt: %v", err)
	}
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(db); err != nil || !pending {
		t.Fatal("lost marker")
	}
	requireOpsOK(t, resume())
	requireOpsOK(t, resume())
	if pending, err := rawdb.StateCommitmentUnwindCleanupPending(db); err != nil || pending {
		t.Fatal("cleanup still pending")
	}
	if rawdb.ReadBlock(chain, 2) != nil || rawdb.ReadBlock(chain, 1) == nil || rawdb.ReadBlockNumber(chain, orphan.Hash()) != nil || rawdb.ReadTransactionIndex(chain, txHash[:]) != nil || rawdb.ReadBlockStateRoot(chain, orphan.Hash()) != (common.Hash{}) {
		t.Fatal("incorrect orphan cleanup")
	}
	if _, ok := rawdb.ReadAccountTrace(db, bfTestAddr(1).Bytes(), 2); ok {
		t.Fatal("orphan account trace survived")
	}
}

func TestDormantCallTraceRewindAndTerminalVerification(t *testing.T) {
	data := t.TempDir()
	cfg := archivejournal.Config{Dir: journalDataDir(data), CallTracesEnabled: true}
	j, err := archivejournal.Open(cfg)
	requireOpsOK(t, err)
	for _, n := range []uint64{1, 2} {
		frame, err := archivejournal.EncodeCallTraceBlockFrame(&rawdb.CallTraceBlockRecord{BlockNum: n}, snapshotCmdBlock(n).Hash(), n)
		requireOpsOK(t, err)
		requireOpsOK(t, j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: n, CallTraceFrame: frame}}))
		requireOpsOK(t, j.Sync())
		requireOpsOK(t, j.PublishAppended())
	}
	requireOpsOK(t, j.Close())
	// A disabled stream may already end below the new head. Preserve
	// that prefix rather than demanding it has kept up with execution.
	requireOpsOK(t, truncateOfflineJournal(data, 3, true, true))
	requireOpsOK(t, truncateOfflineJournal(data, 1, false, true))
	j, err = archivejournal.Open(cfg)
	requireOpsOK(t, err)
	defer j.Close()
	if err := j.Recover(2, 0, 0); err == nil {
		t.Fatal("orphan call trace survived rewind")
	}
	requireOpsOK(t, j.Recover(1, 0, 0))
	db := rawdb.NewMemoryDatabase()
	defer db.Close()
	chain := rawdb.NewChainDB(db, rawdb.NoopAncient{})
	other := snapshotCmdBlock(1)
	other.SetAccountStateRoot(common.Hash{42})
	requireOpsOK(t, rawdb.WriteBlock(db, other))
	if err := verifyCallTraceJournalTip(chain, j, 1); err == nil || !strings.Contains(err.Error(), "backfill-call-traces") {
		t.Fatalf("wrong fork: %v", err)
	}
	requireOpsOK(t, rawdb.WriteBlock(db, snapshotCmdBlock(1)))
	requireOpsOK(t, verifyCallTraceJournalTip(chain, j, 1))
}

func TestStartupResumesPendingUnwindBeforeGenesis(t *testing.T) {
	f := seedStoredReplayTestDatadir(t, false)
	args := f.args(filepath.Join(t.TempDir(), "replay.jsonl"), "2")
	requireOpsOK(t, gtron(storedReplayTestContext(t, append(args, "--history.enabled=false")...)))
	base := []string{"--datadir", f.dir, "--genesis", f.genesisPath, "--history.enabled=false", "--freezer.disable", "--db.cache=32", "--db.memtable=8", "--state.trie.cache=0"}
	ctx := storedReplayTestContext(t, base...)
	db, err := openPebbleDB(ctx, chainDataDir(f.dir))
	requireOpsOK(t, err)
	requireOpsOK(t, rawdb.WriteBlock(db, snapshotCmdBlock(3)))
	requireOpsOK(t, rawdb.WriteStateCommitmentUnwindCleanup(db, 3, 2))
	requireOpsOK(t, db.Close())
	if err := gtron(storedReplayTestContext(t, append(base, "--sync.stop-at=1")...)); err == nil || !strings.Contains(err.Error(), "below current head") {
		t.Fatalf("invalid stop height: %v", err)
	}
	check := func(wantPending bool) {
		t.Helper()
		ro, err := openDiagnosticDB(ctx, f.dir)
		requireOpsOK(t, err)
		defer ro.Close()
		pending, err := rawdb.StateCommitmentUnwindCleanupPending(ro)
		requireOpsOK(t, err)
		_, hasOrphan, err := rawdb.ReadBlockRawStrict(ro, 3)
		requireOpsOK(t, err)
		if pending != wantPending || hasOrphan != wantPending || rawdb.ReadHeadBlockHash(ro) != f.blocks[1].Hash() {
			t.Fatalf("pending=%t orphan=%t want both %t and unchanged head", pending, hasOrphan, wantPending)
		}
	}
	check(true)
	requireOpsOK(t, gtron(storedReplayTestContext(t, append(base, "--sync.restart-from=2", "--sync.restart-only", "--sync.restart-require-incremental")...)))
	check(false)
}

type testWitnessSetter struct {
	witness common.Address
}

func (s *testWitnessSetter) SetWitnessAddress(a common.Address) { s.witness = a }

func TestWitnessAssociationOnlyForSingleSigner(t *testing.T) {
	signer, delegated := bfTestAddr(1), bfTestAddr(2)
	producer := &testWitnessSetter{signer}
	if assignWitnessAddress(producer, 2, delegated) || producer.witness != signer {
		t.Fatal("delegated address replaced primary signer in multi-SR mode")
	}
	if !assignWitnessAddress(producer, 1, delegated) || producer.witness != delegated {
		t.Fatal("single signer did not receive witness association")
	}
	if assignWitnessAddress(struct{}{}, 1, delegated) || assignWitnessAddress(producer, 1, common.Address{}) {
		t.Fatal("unexpected witness assignment")
	}
}

func TestInitUsesDevGenesis(t *testing.T) {
	data := t.TempDir()
	ctx := storedReplayTestContext(t, "--datadir", data, "--dev", "--witness.key", snapshotTestWitnessKey)
	requireOpsOK(t, initCmd(ctx))
	db, err := openDiagnosticDB(ctx, data)
	requireOpsOK(t, err)
	defer db.Close()
	expected, err := dbReplayGenesis(ctx)
	requireOpsOK(t, err)
	genesis, err := core.GenesisWireBlock(expected)
	requireOpsOK(t, err)
	hash, ok, err := readCanonicalJavaBlockHashByNumberStrict(db, 0)
	if err != nil || !ok || hash != genesis.Hash() || hash == params.MainnetGenesisHash {
		t.Fatalf("unexpected dev genesis %x, want %x: %v", hash, genesis.Hash(), err)
	}
}
