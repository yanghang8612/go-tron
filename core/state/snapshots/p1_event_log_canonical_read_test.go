package snapshots

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestChainDBIterateAuthenticatedEventLogsAvoidsPerBlockAncientReadsWithLiveManager(t *testing.T) {
	r, baseChain := independentEventFixture(t)
	r.cfg.SyncEventLogTargetBlock = func() (uint64, bool, bool) { return 4, true, false }
	if res, err := r.OnePass(); err != nil || !res.EventLogBuilt {
		t.Fatalf("initial event log build = %+v err=%v", res, err)
	}
	if res, err := r.OnePass(); err != nil || !res.EventLogBuilt {
		t.Fatalf("second event log build = %+v err=%v", res, err)
	}

	counted := &canonicalHashCountChain{coldBuilderChain: baseChain, calls: make(map[uint64]int)}
	mgr, err := OpenManager(r.cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetEventLogCanonicalSource(counted)
	mgr.SetEventLogTxHashResolver(NewChainDBEventLogTxHashResolver(baseChain.db.(*rawdb.ChainDB)))

	// Attach a ChainDB whose hot block bodies for [1..3] are missing/corrupt so any
	// per-block ReadBlockHashByNumberStrict for blocks 1..3 would fail loudly.
	probeDB := rawdb.NewMemoryDatabase()
	for n := uint64(1); n <= 3; n++ {
		if err := probeDB.Put(append([]byte("b-"), []byte{0, 0, 0, 0, 0, 0, 0, byte(n)}...), []byte("corrupt-body")); err != nil {
			t.Fatal(err)
		}
	}
	cdb := rawdb.NewChainDB(probeDB, rawdb.NoopAncient{})
	cdb.SetEventLogReader(mgr)

	var rows []rawdb.EventLog
	covered, err := cdb.IterateAuthenticatedEventLogs(1, 4, rawdb.EventLogFilter{}, func(row rawdb.EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	})
	if err != nil || !covered || len(rows) != 4 {
		t.Fatalf("IterateAuthenticatedEventLogs = covered=%v rows=%d err=%v, want true/4/nil", covered, len(rows), err)
	}
	// Canonical hash checks only happen on segment terminal boundaries (blocks 2 and 4),
	// never on intermediate blocks 1 or 3.
	if counted.calls[1] != 0 || counted.calls[3] != 0 {
		t.Fatalf("unexpected canonical hash lookups on interior blocks: calls=%v", counted.calls)
	}
	if counted.calls[2] == 0 || counted.calls[4] == 0 {
		t.Fatalf("expected segment terminal boundary verification on blocks 2 and 4: calls=%v", counted.calls)
	}
}
