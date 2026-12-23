package snapshots

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func independentEventFixture(t *testing.T) (*Runner, *coldBuilderChain) {
	t.Helper()
	db := rawdb.NewMemoryChainDB()
	for n := uint64(1); n <= 4; n++ {
		block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{{Address: eventLogTestAddress(0x51), Data: []byte{byte(n)}}})
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, n, infos); err != nil {
			t.Fatal(err)
		}
	}
	hash, ok, err := rawdb.ReadBlockHashByNumberStrict(db, 4)
	if err != nil || !ok {
		t.Fatal(hash, ok, err)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, 4, hash); err != nil {
		t.Fatal(err)
	}
	chain := &coldBuilderChain{db: db, solidified: 4, syncRemaining: 1000, syncRemainingOK: true}
	r := NewRunner(chain, Config{Dir: t.TempDir(), Enabled: true, HistoryWindow: 100,
		BuildEventLogs: true,
		DeferDerivedSidecarsWhileSyncing: true, DeferLatestBuildWhileSyncing: true,
		BuildEventLogsWhileSyncing: true, EventLogIndependentFrontier: true,
		SyncEventLogCatchupBlocks: 2, SyncEventLogTargetBlock: func() (uint64, bool, bool) { return 3, true, false },
	})
	t.Cleanup(r.cancel)
	return r, chain
}

func TestIndependentEventFrontierLeadsStateAndHandsOff(t *testing.T) {
	r, chain := independentEventFixture(t)
	for pass := 0; pass < 2; pass++ {
		result, err := r.OnePass()
		if err != nil || !result.EventLogBuilt || result.Built || !result.DerivedSidecarCatchup {
			t.Fatalf("pass %d: %+v %v", pass, result, err)
		}
		if result.EventLogFreezerHandoff != (pass == 1) {
			t.Fatalf("handoff %d: %+v", pass, result)
		}
		if _, ok, err := rawdb.ReadStageProgress(chain.db, rawdb.StageSnapshotBuild); err != nil || ok {
			t.Fatalf("event work manufactured state progress: %v %v", ok, err)
		}
		if result.Manifest.VisibleTxEnd != 0 {
			t.Fatal("event-only manifest changed history coverage")
		}
	}
	manager, err := OpenManager(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	manager.SetEventLogTxHashResolver(NewChainDBEventLogTxHashResolver(chain.db.(*rawdb.ChainDB)))
	var seen uint64
	if err := manager.IterateEventLogs(1, 3, EventLogFilter{}, func(row EventLog) (bool, error) {
		seen++
		if row.BlockNum != seen || len(row.Log.Data) != 1 || row.Log.Data[0] != byte(seen) {
			t.Fatalf("wrong event: %+v", row)
		}
		return true, nil
	}); err != nil || seen != 3 {
		t.Fatal(seen, err)
	}
	if covered, err := manager.EventLogIndexedRangeCovered(1, 4); err != nil || covered {
		t.Fatal("escaped next-segment target", covered, err)
	}
	if err := rawdb.DeleteStageProgress(chain.db.(*rawdb.ChainDB), rawdb.StageSnapshotEventLogBuild); err != nil {
		t.Fatal(err)
	}
	restarted := NewRunner(chain, r.cfg)
	t.Cleanup(restarted.cancel)
	result, err := restarted.OnePass()
	if err != nil || result.EventLogBuilt {
		t.Fatalf("manifest-first recovery rebuilt: %+v %v", result, err)
	}
	if n, ok, err := rawdb.ReadVerifiedStageProgressBlock(chain.db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || n != 3 {
		t.Fatal(n, ok, err)
	}
}

func TestIndependentEventFrontierRequiresVerifiedFinishAndSource(t *testing.T) {
	for _, fault := range []string{"missing-finish", "unbound-finish", "wrong-finish", "missing-receipt", "solid-cap", "finish-cap"} {
		t.Run(fault, func(t *testing.T) {
			r, chain := independentEventFixture(t)
			switch fault {
			case "missing-finish":
				_ = rawdb.DeleteStageProgress(chain.db.(*rawdb.ChainDB), rawdb.StageFinish)
			case "unbound-finish":
				_ = rawdb.WriteStageProgress(chain.db.(*rawdb.ChainDB), rawdb.StageFinish, 4)
			case "wrong-finish":
				_ = rawdb.WriteStageProgressWithHash(chain.db.(*rawdb.ChainDB), rawdb.StageFinish, 4, common.Hash{0x99})
			case "missing-receipt":
				_ = rawdb.DeleteTransactionInfosByBlock(chain.db.(*rawdb.ChainDB), 2)
			case "solid-cap":
				chain.solidified = 1
			case "finish-cap":
				h, _, _ := rawdb.ReadBlockHashByNumberStrict(chain.db, 1)
				_ = rawdb.WriteStageProgressWithHash(chain.db.(*rawdb.ChainDB), rawdb.StageFinish, 1, h)
			}
			result, err := r.OnePass()
			if fault == "solid-cap" || fault == "finish-cap" {
				if err != nil || !result.EventLogBuilt || result.EventLogFreezerHandoff {
					t.Fatalf("cap: %+v %v", result, err)
				}
				if n, _, _ := rawdb.ReadStageProgress(chain.db, rawdb.StageSnapshotEventLogBuild); n != 1 {
					t.Fatal(n)
				}
				return
			}
			if fault != "missing-finish" && err == nil {
				t.Fatalf("accepted %s: %+v", fault, result)
			}
			if _, err := os.Stat(r.cfg.Dir + "/" + ManifestFile); !os.IsNotExist(err) {
				t.Fatal("invalid source published manifest", err)
			}
			if _, ok, _ := rawdb.ReadStageProgress(chain.db, rawdb.StageSnapshotEventLogBuild); ok {
				t.Fatal("invalid source advanced event stage")
			}
		})
	}
}

type eventFrontierMutatingChain struct {
	*coldBuilderChain
	calls int
}

func (c *eventFrontierMutatingChain) CanonicalBlockHashStrict(n uint64) (common.Hash, bool, error) {
	if n == 2 {
		c.calls++
		if c.calls > 1 {
			return common.Hash{0xfe}, true, nil
		}
	}
	return c.coldBuilderChain.CanonicalBlockHashStrict(n)
}

func TestIndependentEventFrontierRejectsChangedPublicationAnchor(t *testing.T) {
	r, chain := independentEventFixture(t)
	r.chain = &eventFrontierMutatingChain{coldBuilderChain: chain}
	result, err := r.OnePass()
	if err == nil || !strings.Contains(err.Error(), "changed") || result.DerivedSidecarCatchup {
		t.Fatalf("source replacement: %+v %v", result, err)
	}
	if _, err := os.Stat(r.cfg.Dir + "/" + ManifestFile); !os.IsNotExist(err) {
		t.Fatal("changed source activated", err)
	}
}

func TestIndependentEventFrontierPreservesGateAndBudget(t *testing.T) {
	r, _ := independentEventFixture(t)
	r.cfg.HistoryCatchupMode = HistoryCatchupThroughput
	r.cfg.HistoryLoadProbe = func() maintenance.StoragePressure {
		return maintenance.StoragePressure{Available: true, SampledAt: time.Now(), L0CompactionThreshold: 8, L0StopWritesThreshold: 64, MemTableCount: 1, MemTableStopWritesThreshold: 8}
	}
	deadline := time.Now().Add(time.Minute).UnixNano()
	r.historyNotBefore.Store(deadline)
	result, err := r.OnePass()
	if err != nil || !result.HistoryRateLimited || result.EventLogBuilt || r.historyNotBefore.Load() != deadline {
		t.Fatalf("recovery: %+v %v", result, err)
	}
	r.historyNotBefore.Store(0)
	r.cfg.HeavyWorkGate = maintenance.NewHeavyWorkGate()
	release, ok := r.cfg.HeavyWorkGate.TryAcquire()
	if !ok {
		t.Fatal("test gate")
	}
	result, err = r.OnePass()
	release()
	if err != nil || !result.HistoryGateDeferred || result.EventLogBuilt {
		t.Fatalf("gate: %+v %v", result, err)
	}
	// Failure-density feedback retains its bounded retry even though event
	// authority no longer comes from the history cursor.
	r.historyLoad.eventFailureBlocks = 1
	result, err = r.OnePass()
	if err != nil || !result.EventLogBuilt || result.historyEventBatchBlocks != 1 {
		t.Fatalf("bounded retry: %+v %v", result, err)
	}
}

func TestIndependentEventFutureFilesRequireCanonicalCompleteCut(t *testing.T) {
	r, chain := independentEventFixture(t)
	result, err := r.OnePass()
	if err != nil || !result.EventLogBuilt {
		t.Fatal(result, err)
	}
	manager, err := OpenManager(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	manager.SetEventLogTxHashResolver(NewChainDBEventLogTxHashResolver(chain.db.(*rawdb.ChainDB)))
	manager.SetEventLogCanonicalVerifier(NewCanonicalEventLogVerifier(chain))
	// Even a request for the known prefix must not trust an incomplete whole
	// ref: a filtered empty candidate set is not proof that future logs are absent.
	chain.solidified = 1
	filter := EventLogFilter{Addresses: []common.Address{{0xff}}}
	checkUnavailable := func(m *Manager) {
		t.Helper()
		if covered, err := m.EventLogRangeCovered(1, 1); err != nil || covered {
			t.Fatal("future plain coverage", covered, err)
		}
		if covered, err := m.EventLogIndexedRangeCovered(1, 1); err != nil || covered {
			t.Fatal("future indexed coverage", covered, err)
		}
		if covered, err := m.EventLogRangeCoveredForFilter(1, 1, filter); err != nil || covered {
			t.Fatal("future filtered coverage", covered, err)
		}
		if covered, err := m.IterateCoveredEventLogs(1, 1, filter, func(EventLog) (bool, error) { t.Fatal("future row delivered"); return true, nil }); err != nil || covered {
			t.Fatal("future covered iteration", covered, err)
		}
		if err := m.IterateEventLogs(1, 1, filter, func(EventLog) (bool, error) { return true, nil }); err == nil {
			t.Fatal("future empty lookup incorrectly succeeded")
		}
	}
	checkUnavailable(manager)
	pinned, release, err := manager.PinHistoryReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	checkUnavailable(pinned)
	chain.solidified = 4
	if covered, err := manager.EventLogRangeCovered(1, 2); err != nil || !covered {
		t.Fatal("replayed source not activated", covered, err)
	}
	var seen int
	if err := manager.IterateEventLogs(1, 2, EventLogFilter{}, func(EventLog) (bool, error) { seen++; return true, nil }); err != nil || seen != 2 {
		t.Fatal(seen, err)
	}
	// An independently signed file must never be accepted on a different
	// local fork merely because its checksums and range are intact.
	h4, _, _ := rawdb.ReadBlockHashByNumberStrict(chain.db, 4)
	chain.canonicalHashes = map[uint64]common.Hash{4: h4, 2: {0x77}}
	if covered, err := manager.EventLogRangeCovered(1, 1); err == nil || covered {
		t.Fatal("mismatched terminal source trusted", covered, err)
	}
}

func TestIndependentEventInstallCapsProgressAndRetainsAheadFiles(t *testing.T) {
	r, chain := independentEventFixture(t)
	for i := 0; i < 2; i++ {
		if result, err := r.OnePass(); err != nil || !result.EventLogBuilt {
			t.Fatal(result, err)
		}
	}
	manifest, err := LoadProductionManifest(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	// This is the real final-publication stage planner's reader surface,
	// including a restored HEAD held in unpublishedRestore's anchor overlay.
	head := rawdb.NewStateCommitmentHead()
	head.BlockNum = 2
	head.BlockHash, _, _ = rawdb.ReadBlockHashByNumberStrict(chain.db, 2)
	head.TxNum = 7
	if err := rawdb.WriteStateCommitmentHead(chain.db.(*rawdb.ChainDB), head); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteStageProgress(chain.db.(*rawdb.ChainDB), rawdb.StageSnapshotEventLogBuild); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteSnapshotInstallProgress(chain.db.(*rawdb.ChainDB), manifest); err != nil {
		t.Fatal(err)
	}
	if n, ok, err := rawdb.ReadVerifiedStageProgressBlock(chain.db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || n != 2 {
		t.Fatal("install escaped authenticated HEAD", n, ok, err)
	}
	loaded, err := LoadProductionManifest(r.cfg.Dir)
	if err != nil || len(eventLogRefs(loaded)) != 2 {
		t.Fatal("ahead metadata discarded", err)
	}
	for _, ref := range eventLogRefs(loaded) {
		if _, err := os.Stat(r.cfg.Dir + "/" + ref.Path); err != nil {
			t.Fatal("ahead file removed", err)
		}
	}
	// Source validation is mandatory even when the install cut is known.
	for i := range manifest.Segments {
		if manifest.Segments[i].Kind == SegmentEventLog && manifest.Segments[i].ToTxNum == 2 {
			manifest.Segments[i].SourceBlockHash = common.Hash{0xee}.Hex()
		}
	}
	if _, err := WriteSnapshotInstallProgress(chain.db.(*rawdb.ChainDB), manifest); err == nil {
		t.Fatal("wrong fork event anchor accepted on install")
	}
}

func TestIndependentEventRejectsMalformedOrMissingAnchors(t *testing.T) {
	for _, raw := range []string{"0x", common.Hash{}.Hex(), strings.Repeat("a", 66), "0x" + strings.Repeat("z", 64)} {
		if _, err := parseEventSourceBlockHash(raw); err == nil {
			t.Fatal("accepted source hash", raw)
		}
	}
	r, chain := independentEventFixture(t)
	result, err := r.OnePass()
	if err != nil || !result.EventLogBuilt {
		t.Fatal(result, err)
	}
	manifest := result.Manifest
	for i := range manifest.Segments {
		manifest.Segments[i].SourceBlockHash = ""
	}
	manager, err := OpenPinnedManager(r.cfg.Dir, manifest)
	if err != nil {
		t.Fatal(err)
	}
	manager.SetEventLogCanonicalVerifier(NewCanonicalEventLogVerifier(chain))
	if covered, err := manager.EventLogRangeCovered(1, 1); err != nil || covered {
		t.Fatal("missing source hash grants authority", covered, err)
	}
}

func TestIndependentEventHistoryBatchPreservesPreparedSuffix(t *testing.T) {
	r, chain := independentEventFixture(t)
	for i := 0; i < 2; i++ {
		if result, err := r.OnePass(); err != nil || !result.EventLogBuilt {
			t.Fatal(result, err)
		}
	}
	before, err := LoadProductionManifest(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	for n := uint64(1); n <= 4; n++ {
		hash, _, _ := rawdb.ReadBlockHashByNumberStrict(chain.db, n)
		if err := rawdb.WriteStateTxRange(chain.db.(*rawdb.ChainDB), n, hash, n, n); err != nil {
			t.Fatal(err)
		}
		change := &rawdb.StateDomainChange{BlockNum: n, BlockHash: hash, TxNum: n, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: coldBuilderOwner(0x11), Domain: kvdomains.SystemReward, Key: []byte{byte(n)}, PrevExists: true, Prev: []byte("before")}
		if err := rawdb.WriteStateDomainChangeBlockRows(chain.db.(*rawdb.ChainDB), []*rawdb.StateDomainChange{change}); err != nil {
			t.Fatal(err)
		}
	}
	r.cfg.HistoryWindow = 1
	r.cfg.BatchBlocks = 1
	result, err := r.OnePass()
	if err != nil || !result.Built || result.EventLogBuilt || result.ToBlock != 1 {
		t.Fatalf("short state batch %+v %v", result, err)
	}
	if a, b := eventLogRefs(before), eventLogRefs(result.Manifest); len(a) != len(b) || a[0] != b[0] || a[1] != b[1] {
		t.Fatal("state batch retired prepared event suffix")
	}
	manager, err := OpenManager(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	manager.SetEventLogTxHashResolver(NewChainDBEventLogTxHashResolver(chain.db.(*rawdb.ChainDB)))
	manager.SetEventLogCanonicalVerifier(NewCanonicalEventLogVerifier(chain))
	if covered, err := manager.EventLogIndexedRangeCovered(1, 3); err != nil || !covered {
		t.Fatal("prepared suffix became unavailable", covered, err)
	}
}

func TestIndependentEventRepairBeyondDemandRequiresOfflineRebuild(t *testing.T) {
	r, chain := independentEventFixture(t)
	built, err := NewAggregator(r.cfg.Dir).BuildEventLogsWithBuildOptions(chain.db.(*rawdb.ChainDB), 1, 4, EventLogBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	manifest := *built.Manifest
	manifest.Segments = eventLogRefs(built.Manifest) // Missing the whole companion.
	if err := PublishManifest(r.cfg.Dir, &manifest); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteStageProgress(chain.db.(*rawdb.ChainDB), rawdb.StageSnapshotEventLogBuild); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(r.cfg.Dir + "/" + ManifestFile)
	if err != nil {
		t.Fatal(err)
	}
	attempts := eventReplayMetrics.attempts.Snapshot().Count()
	files, err := os.ReadDir(r.cfg.Dir + "/log")
	if err != nil {
		t.Fatal(err)
	}
	result, err := r.OnePass()
	if !errors.Is(err, ErrEventLogCompanionRepairRequired) || !strings.Contains(err.Error(), "requested [1,3]") || !strings.Contains(err.Error(), "repair [1,4]") {
		t.Fatal("unsupported repair did not fail explicitly", result, err)
	}
	if result.EventLogBuilt || result.HistoryEventAttempted || result.DerivedSidecarCatchup || eventReplayMetrics.attempts.Snapshot().Count() != attempts {
		t.Fatal("unsupported repair started a source build", result)
	}
	after, readErr := os.ReadFile(r.cfg.Dir + "/" + ManifestFile)
	if readErr != nil || !bytes.Equal(before, after) {
		t.Fatal("unsupported repair changed manifest", readErr)
	}
	afterFiles, readErr := os.ReadDir(r.cfg.Dir + "/log")
	if readErr != nil || len(afterFiles) != len(files) {
		t.Fatal("unsupported repair wrote files", readErr)
	}
	if n, ok, readErr := rawdb.ReadStageProgress(chain.db, rawdb.StageSnapshotEventLogBuild); readErr != nil || ok {
		t.Fatal("unsupported repair advanced stage", n, ok, readErr)
	}
}

// Legacy V4 mainnet catalogs contain unanchored event-log segments covered by
// StageSnapshotBuild while new independent-frontier segments beyond it carry
// SourceBlockHash. Both must interoperate safely, while unanchored refs beyond
// StageSnapshotBuild or with missing/corrupt StageSnapshotBuild must fail closed.
func TestIndependentEventLegacyV4UnanchoredCompatAndBoundary(t *testing.T) {
	r, chain := independentEventFixture(t)
	db := chain.db.(*rawdb.ChainDB)
	built, err := NewAggregator(r.cfg.Dir).BuildEventLogsWithBuildOptions(db, 1, 2, EventLogBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	legacy := cloneDecodedManifest(built.Manifest)
	for i := range legacy.Segments {
		if legacy.Segments[i].Kind == SegmentEventLog {
			legacy.Segments[i].SourceBlockHash = ""
		}
	}
	if err := PublishManifest(r.cfg.Dir, legacy); err != nil {
		t.Fatal(err)
	}
	h2, ok, err := rawdb.ReadBlockHashByNumberStrict(db, 2)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageSnapshotBuild, 2, h2); err != nil {
		t.Fatal(err)
	}
	r.cfg.SyncEventLogTargetBlock = func() (uint64, bool, bool) { return 4, true, false }
	result, err := r.OnePass()
	if err != nil || !result.EventLogBuilt {
		t.Fatalf("legacy V4 upgrade build = %+v %v", result, err)
	}
	if n, ok, err := rawdb.ReadVerifiedStageProgressBlock(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || n != 4 {
		t.Fatalf("event stage = %d/%v/%v, want 4", n, ok, err)
	}
	updatedRefs := eventLogRefs(result.Manifest)
	if len(updatedRefs) != 2 || updatedRefs[0].SourceBlockHash != "" || updatedRefs[1].SourceBlockHash == "" {
		t.Fatalf("unexpected upgraded event refs: %+v", updatedRefs)
	}
	mgr, err := OpenManager(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetEventLogTxHashResolver(NewChainDBEventLogTxHashResolver(db))
	mgr.SetEventLogCanonicalSource(chain)
	if covered, err := mgr.EventLogIndexedRangeCovered(1, 4); err != nil || !covered {
		t.Fatalf("mixed legacy+anchored coverage = %v/%v, want true/nil", covered, err)
	}
	var seen int
	if err := mgr.IterateEventLogs(1, 4, EventLogFilter{}, func(EventLog) (bool, error) { seen++; return true, nil }); err != nil || seen != 4 {
		t.Fatalf("mixed legacy+anchored rows = %d/%v, want 4", seen, err)
	}

	// Unanchored segment beyond StageSnapshotBuild=2 must be refused.
	badAhead := cloneDecodedManifest(result.Manifest)
	for i := range badAhead.Segments {
		if badAhead.Segments[i].Kind == SegmentEventLog && badAhead.Segments[i].ToTxNum == 4 {
			badAhead.Segments[i].SourceBlockHash = ""
		}
	}
	badMgr, err := OpenPinnedManager(r.cfg.Dir, badAhead)
	if err != nil {
		t.Fatal(err)
	}
	badMgr.SetEventLogCanonicalSource(chain)
	if covered, err := badMgr.EventLogRangeCovered(3, 4); err != nil || covered {
		t.Fatalf("unanchored beyond SnapshotBuild trusted: %v/%v", covered, err)
	}

	// Rewinding or corrupting StageSnapshotBuild revokes legacy unanchored authority.
	if err := rawdb.DeleteStageProgress(db, rawdb.StageSnapshotBuild); err != nil {
		t.Fatal(err)
	}
	if covered, err := mgr.EventLogRangeCovered(1, 2); err != nil || covered {
		t.Fatalf("legacy unanchored without SnapshotBuild trusted: %v/%v", covered, err)
	}
}

type canonicalHashCountChain struct {
	*coldBuilderChain
	calls map[uint64]int
}

func (c *canonicalHashCountChain) CanonicalBlockHashStrict(n uint64) (common.Hash, bool, error) {
	c.calls[n]++
	return c.coldBuilderChain.CanonicalBlockHashStrict(n)
}

func TestReconcileEventLogBuildStageIncrementalVerifiesOnlyNewSuffixAndFallsBack(t *testing.T) {
	r, baseChain := independentEventFixture(t)
	counted := &canonicalHashCountChain{coldBuilderChain: baseChain, calls: make(map[uint64]int)}
	r.chain = counted
	r.cfg.SyncEventLogTargetBlock = func() (uint64, bool, bool) { return 4, true, false }

	// Pass 1 builds [1,2] and writes StageSnapshotEventLogBuild=2.
	if res, err := r.OnePass(); err != nil || !res.EventLogBuilt {
		t.Fatalf("pass 1: %+v %v", res, err)
	}
	// Pass 2 appends [3,4] monotonically: pre-build skips via stage match,
	// post-publish checks anchor block 2 once and new suffix block 4 without
	// re-reading older segment anchors on subsequent appends.
	if res, err := r.OnePass(); err != nil || !res.EventLogBuilt {
		t.Fatalf("pass 2: %+v %v", res, err)
	}
	if n, ok, err := rawdb.ReadVerifiedStageProgressBlock(baseChain.db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || n != 4 {
		t.Fatalf("stage after incremental pass 2 = %d/%v/%v, want 4", n, ok, err)
	}
	// Extend chain to 6 blocks and test pass 3 skips block 2 completely.
	chainDB := baseChain.db.(*rawdb.ChainDB)
	for n := uint64(5); n <= 6; n++ {
		block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{{Address: eventLogTestAddress(0x51), Data: []byte{byte(n)}}})
		if err := rawdb.WriteBlock(chainDB, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(chainDB, n, infos); err != nil {
			t.Fatal(err)
		}
	}
	h6, ok, err := rawdb.ReadBlockHashByNumberStrict(chainDB, 6)
	if err != nil || !ok {
		t.Fatal(h6, ok, err)
	}
	if err := rawdb.WriteStageProgressWithHash(chainDB, rawdb.StageFinish, 6, h6); err != nil {
		t.Fatal(err)
	}
	baseChain.solidified = 6
	r.cfg.SyncEventLogTargetBlock = func() (uint64, bool, bool) { return 6, true, false }
	counted.calls = make(map[uint64]int)
	if res, err := r.OnePass(); err != nil || !res.EventLogBuilt {
		t.Fatalf("pass 3: %+v %v", res, err)
	}
	if counted.calls[2] != 0 {
		t.Fatalf("incremental append unnecessarily re-verified older segment block 2 (%d calls)", counted.calls[2])
	}
	// If StageSnapshotEventLogBuild is missing/tampered, reconcileEventLogBuildStageWithHint
	// falls back to full verification of all segments [1,4] (checking block 2 anchor).
	manifest, err := LoadProductionManifest(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(baseChain.db.(*rawdb.ChainDB), rawdb.StageSnapshotEventLogBuild, 2, common.Hash{0xaa}); err != nil {
		t.Fatal(err)
	}
	counted.calls = make(map[uint64]int)
	if err := r.reconcileEventLogBuildStageWithHint(manifest, false, 2); err != nil {
		t.Fatalf("fallback full verify on mismatched stage failed: %v", err)
	}
	if counted.calls[2] == 0 || counted.calls[4] == 0 {
		t.Fatalf("fallback did not verify both blocks 2 and 4: calls=%v", counted.calls)
	}
	if n, ok, err := rawdb.ReadVerifiedStageProgressBlock(baseChain.db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || n != 6 {
		t.Fatalf("stage after fallback = %d/%v/%v, want 6", n, ok, err)
	}
}

func TestEventLogBuildBlockFromManifestUpToMatchesFiltered(t *testing.T) {
	manifest := &Manifest{
		Segments: []SegmentRef{
			{Kind: SegmentHistory, Dataset: SegmentDatasetStateDomainChange, FromTxNum: 1, ToTxNum: 500},
			{Kind: SegmentInverted, Dataset: SegmentDatasetStateDomainChange, FromTxNum: 1, ToTxNum: 500},
			{Kind: SegmentEventLog, Dataset: SegmentDatasetEventLog, FromTxNum: 1, ToTxNum: 10},
			{Kind: SegmentEventLogIndex, Dataset: SegmentDatasetEventLog, FromTxNum: 1, ToTxNum: 10},
			{Kind: SegmentEventLog, Dataset: SegmentDatasetEventLog, FromTxNum: 11, ToTxNum: 20},
			{Kind: SegmentEventLogIndex, Dataset: SegmentDatasetEventLog, FromTxNum: 11, ToTxNum: 18},
			{Kind: SegmentEventLog, Dataset: SegmentDatasetEventLog, FromTxNum: 25, ToTxNum: 30},
			{Kind: SegmentEventLogIndex, Dataset: SegmentDatasetEventLog, FromTxNum: 25, ToTxNum: 30},
		},
	}
	for _, capBlock := range []uint64{0, 5, 10, 18, 20, 25, 30, ^uint64(0)} {
		filtered, _ := eventLogOnlyManifestAtBlock(manifest, capBlock)
		want, wantOK := eventLogBuildBlockFromManifest(filtered)
		got, gotOK := eventLogBuildBlockFromManifestUpTo(manifest, capBlock)
		if got != want || gotOK != wantOK {
			t.Fatalf("cap=%d got (%d,%v), want (%d,%v)", capBlock, got, gotOK, want, wantOK)
		}
	}
}

func BenchmarkEventLogBuildBlockFromManifestUpTo(b *testing.B) {
	segments := make([]SegmentRef, 0, 12000)
	for i := 0; i < 10000; i++ {
		segments = append(segments, SegmentRef{
			Kind:      SegmentHistory,
			Dataset:   SegmentDatasetStateDomainChange,
			FromTxNum: uint64(i*100 + 1),
			ToTxNum:   uint64((i + 1) * 100),
		})
	}
	for i := 0; i < 1000; i++ {
		from := uint64(i*500 + 1)
		to := uint64((i + 1) * 500)
		segments = append(segments,
			SegmentRef{Kind: SegmentEventLog, Dataset: SegmentDatasetEventLog, FromTxNum: from, ToTxNum: to},
			SegmentRef{Kind: SegmentEventLogIndex, Dataset: SegmentDatasetEventLog, FromTxNum: from, ToTxNum: to},
		)
	}
	manifest := &Manifest{Segments: segments}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		block, ok := eventLogBuildBlockFromManifestUpTo(manifest, 490000)
		if !ok || block != 490000 {
			b.Fatalf("unexpected frontier (%d,%v)", block, ok)
		}
	}
}
