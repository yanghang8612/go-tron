package snapshots

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestSyncEventLogMinUncappedBlocksScaling(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		sync bool
		want uint64
	}{
		{
			name: "production-65k-throughput-syncing",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupThroughput,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: true,
			want: 4_096,
		},
		{
			name: "small-test-catchup-blocks-unthrottled",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupThroughput,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   64,
			},
			sync: true,
			want: 0,
		},
		{
			name: "explicit-override",
			cfg: Config{
				HistoryCatchupMode:           HistoryCatchupThroughput,
				BuildEventLogs:               true,
				BuildEventLogsWhileSyncing:   true,
				EventLogIndependentFrontier:  true,
				SyncEventLogCatchupBlocks:    65_536,
				SyncEventLogMinUncappedBlocks: 256,
			},
			sync: true,
			want: 256,
		},
		{
			name: "idle-disables-throttle",
			cfg: Config{
				HistoryCatchupMode:          HistoryCatchupThroughput,
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: false,
			want: 0,
		},
		{
			name: "non-throughput-disables-throttle",
			cfg: Config{
				BuildEventLogs:              true,
				BuildEventLogsWhileSyncing:  true,
				EventLogIndependentFrontier: true,
				SyncEventLogCatchupBlocks:   65_536,
			},
			sync: true,
			want: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chain := &coldBuilderChain{
				db:              rawdb.NewMemoryChainDB(),
				syncRemaining:   1000,
				syncRemainingOK: tc.sync,
			}
			r := NewRunner(chain, tc.cfg)
			t.Cleanup(r.cancel)
			if got := r.syncEventLogMinUncappedBlocks(); got != tc.want {
				t.Fatalf("syncEventLogMinUncappedBlocks() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestSyncEventLogUncappedThrottlePreservesFreezerHandoffAndIdleFlush(t *testing.T) {
	db := rawdb.NewMemoryChainDB()
	writeTip := func(upTo uint64) {
		for n := uint64(1); n <= upTo; n++ {
			if _, ok, _ := rawdb.ReadBlockHashByNumberStrict(db, n); ok {
				continue
			}
			block, infos := coldBuilderEventLogBlock(t, n, []*corepb.TransactionInfo_Log{
				{Address: eventLogTestAddress(0x52), Data: []byte{byte(n)}},
			})
			if err := rawdb.WriteBlock(db, block); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteTransactionInfosByBlock(db, n, infos); err != nil {
				t.Fatal(err)
			}
		}
		h, ok, err := rawdb.ReadBlockHashByNumberStrict(db, upTo)
		if err != nil || !ok {
			t.Fatalf("ReadBlockHashByNumberStrict(%d): ok=%v err=%v", upTo, ok, err)
		}
		if err := rawdb.WriteStageProgressWithHash(db, rawdb.StageFinish, upTo, h); err != nil {
			t.Fatal(err)
		}
	}

	writeTip(3)
	chain := &coldBuilderChain{db: db, solidified: 3, syncRemaining: 1000, syncRemainingOK: true}
	var target uint64 = 8
	r := NewRunner(chain, Config{
		Dir:                              t.TempDir(),
		Enabled:                          true,
		HistoryWindow:                    100,
		HistoryCatchupMode:               HistoryCatchupThroughput,
		BuildEventLogs:                   true,
		EventLogVersion:                  EventLogSegmentV5Version,
		DeferDerivedSidecarsWhileSyncing: true,
		DeferLatestBuildWhileSyncing:     true,
		BuildEventLogsWhileSyncing:       true,
		EventLogIndependentFrontier:      true,
		SyncEventLogCatchupBlocks:        65_536,
		SyncEventLogMinUncappedBlocks:    4,
		SyncEventLogTargetBlock:          func() (uint64, bool, bool) { return target, true, false },
	})
	t.Cleanup(r.cancel)

	// Pass 1: cap=3 < target=8 (!eventTargetCapped), gap=3 < 4 => throttled.
	p1, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if p1.EventLogBuilt || p1.DerivedSidecarCatchup || p1.HistoryEventAttempted {
		t.Fatalf("expected uncapped sliver [1..3] to be throttled, got %+v", p1)
	}

	// Advance cap to 4 < target=8: gap=4 >= 4 => builds [1..4] without handoff.
	writeTip(4)
	chain.solidified = 4
	r.historyNotBefore.Store(0)
	p2, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if !p2.EventLogBuilt || p2.EventLogFreezerHandoff {
		t.Fatalf("expected [1..4] build without handoff, got %+v", p2)
	}
	if covered, ok := eventLogBuildBlockFromManifest(p2.Manifest); !ok || covered != 4 {
		t.Fatalf("covered after pass 2 = %d/%v, want 4/true", covered, ok)
	}

	// Advance cap to 6 < target=8: gap=2 < 4 => throttled.
	writeTip(6)
	chain.solidified = 6
	r.historyNotBefore.Store(0)
	p3, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if p3.EventLogBuilt || p3.DerivedSidecarCatchup || p3.HistoryEventAttempted {
		t.Fatalf("expected uncapped sliver [5..6] to be throttled, got %+v", p3)
	}

	// Lower target to 6 so cap >= target (eventTargetCapped == true):
	// small tail [5..6] builds immediately with EventLogFreezerHandoff!
	target = 6
	r.historyNotBefore.Store(0)
	p4, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 4: %v", err)
	}
	if !p4.EventLogBuilt || !p4.EventLogFreezerHandoff {
		t.Fatalf("expected capped tail [5..6] build + handoff, got %+v", p4)
	}
	if covered, ok := eventLogBuildBlockFromManifest(p4.Manifest); !ok || covered != 6 {
		t.Fatalf("covered after pass 4 = %d/%v, want 6/true", covered, ok)
	}

	// Advance cap to 7 with target=8 (gap=1 < 4) while syncing => throttled,
	// then go idle => flushes [7..7] immediately without handoff since target=8.
	writeTip(7)
	chain.solidified = 7
	target = 8
	r.historyNotBefore.Store(0)
	p5, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 5: %v", err)
	}
	if p5.EventLogBuilt {
		t.Fatalf("expected [7..7] throttled while syncing, got %+v", p5)
	}
	chain.syncRemainingOK = false
	r.historyNotBefore.Store(0)
	p6, err := r.OnePass()
	if err != nil {
		t.Fatalf("pass 6: %v", err)
	}
	if !p6.EventLogBuilt || p6.EventLogFreezerHandoff {
		t.Fatalf("expected idle [7..7] build without handoff, got %+v", p6)
	}
	if covered, ok := eventLogBuildBlockFromManifest(p6.Manifest); !ok || covered != 7 {
		t.Fatalf("covered after pass 6 = %d/%v, want 7/true", covered, ok)
	}
}
