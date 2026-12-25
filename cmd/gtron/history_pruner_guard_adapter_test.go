package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corestate "github.com/tronprotocol/go-tron/core/state"
	statepruning "github.com/tronprotocol/go-tron/core/state/pruning"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/params"
)

func TestDomainPrunerGuardAdapterFailsClosed(t *testing.T) {
	for _, adapter := range []*domainPrunerChainSource{nil, {}, {prunerChainSource: &prunerChainSource{}}, {prunerChainSource: &prunerChainSource{chain: &core.BlockChain{}}}} {
		called := false
		ran, err := adapter.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, common.Hash{1}, func() error { called = true; return nil })
		if ran || err == nil || called {
			t.Fatalf("unavailable adapter ran=%v err=%v called=%v", ran, err, called)
		}
	}
	adapter := &domainPrunerChainSource{prunerChainSource: &prunerChainSource{chain: &core.BlockChain{}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ran, err := adapter.TryWithStateDomainChangePruneGuard(ctx, 2, 4, common.Hash{1}, func() error { return nil }); ran || !errors.Is(err, context.Canceled) {
		t.Fatalf("context not forwarded: ran=%v err=%v", ran, err)
	}
}

func TestDomainPrunerQueuedGuardAdapterFailsClosed(t *testing.T) {
	for _, adapter := range []*domainPrunerChainSource{nil, {}, {prunerChainSource: &prunerChainSource{}}, {prunerChainSource: &prunerChainSource{chain: &core.BlockChain{}}}} {
		called := false
		ran, err := adapter.WithStateDomainChangePruneGuard(context.Background(), 2, 4, common.Hash{1}, func() error { called = true; return nil })
		if ran || err == nil || called {
			t.Fatalf("unavailable queued adapter ran=%v err=%v called=%v", ran, err, called)
		}
	}
	adapter := &domainPrunerChainSource{prunerChainSource: &prunerChainSource{chain: &core.BlockChain{}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ran, err := adapter.WithStateDomainChangePruneGuard(ctx, 2, 4, common.Hash{1}, func() error { return nil }); ran || !errors.Is(err, context.Canceled) {
		t.Fatalf("context not forwarded to queued guard: ran=%v err=%v", ran, err)
	}
}

func TestDomainPrunerGuardProbeAdapterFailsClosed(t *testing.T) {
	for _, adapter := range []*domainPrunerChainSource{nil, {}, {prunerChainSource: &prunerChainSource{}}} {
		ready, err := adapter.TryStateDomainChangePruneGuardReady(context.Background())
		if ready || err == nil {
			t.Fatalf("unavailable probe ready=%v err=%v", ready, err)
		}
	}
	adapter := &domainPrunerChainSource{prunerChainSource: &prunerChainSource{chain: &core.BlockChain{}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ready, err := adapter.TryStateDomainChangePruneGuardReady(ctx); ready || !errors.Is(err, context.Canceled) {
		t.Fatalf("probe context not forwarded: ready=%v err=%v", ready, err)
	}
}

func TestDomainPrunerLatestSnapshotAdapterForwardsAndFailsClosed(t *testing.T) {
	// 1. Unavailable / nil adapters must fail closed cleanly without panicking.
	for _, adapter := range []*domainPrunerChainSource{nil, {}, {prunerChainSource: &prunerChainSource{}}} {
		view, _, err := adapter.AcquireStateLatestSnapshot(context.Background())
		if view != nil || err == nil {
			t.Fatalf("unavailable adapter returned view=%v err=%v, want nil+err", view, err)
		}
	}
	nilCtxAdapter := &domainPrunerChainSource{prunerChainSource: &prunerChainSource{chain: &core.BlockChain{}}}
	if view, _, err := nilCtxAdapter.AcquireStateLatestSnapshot(nil); view != nil || err == nil {
		t.Fatalf("nil context returned view=%v err=%v, want nil+err", view, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if view, _, err := nilCtxAdapter.AcquireStateLatestSnapshot(ctx); view != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context not forwarded: view=%v err=%v", view, err)
	}

	// 2. Production adapter passed to NewSnapshotLifecycle must satisfy the
	// coherent latest snapshot pin interface and forward to BlockChain cleanly.
	db, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatalf("NewPebbleDB: %v", err)
	}
	defer db.Close()
	genesis := params.DefaultMainnetGenesis()
	genesis.Config.HistoryEnabled = true
	genesis.Config.HistoryMode = params.HistoryModeArchive
	if _, _, err := core.SetupGenesisBlock(db, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	bc, err := core.NewBlockChainWithAncient(db, corestate.NewDatabase(rawdb.WrapKeyValueStore(db)), genesis.Config, rawdb.NoopAncient{})
	if err != nil {
		t.Fatalf("NewBlockChainWithAncient: %v", err)
	}
	defer bc.Close()

	adapter := newDomainPrunerChainSource(bc, nil)
	pinner, ok := adapter.(interface {
		AcquireStateLatestSnapshot(context.Context) (pointread.KeyValueSnapshot, rawdb.StateCommitmentHead, error)
	})
	if !ok {
		t.Fatal("newDomainPrunerChainSource does not implement AcquireStateLatestSnapshot")
	}
	view, head, err := pinner.AcquireStateLatestSnapshot(context.Background())
	if err != nil || view == nil {
		t.Fatalf("AcquireStateLatestSnapshot failed: view=%v err=%v", view, err)
	}
	_ = view.Close()
	if head.BlockHash != bc.CurrentBlock().Hash() {
		t.Fatalf("pinned HEAD hash=%s, want current %s", head.BlockHash.Hex(), bc.CurrentBlock().Hash().Hex())
	}

	// 3. End-to-end SnapshotLifecycle pass with LatestBuildBlocks=1 must never
	// fail with "coherent latest source/HEAD pin unavailable".
	lc := statepruning.NewSnapshotLifecycle(adapter, statepruning.SnapshotLifecycleConfig{
		Snapshot: statesnapshots.Config{
			Dir:               t.TempDir(),
			Enabled:           true,
			HistoryDataset:    statesnapshots.SegmentDatasetStateDomainChange,
			LatestBuildBlocks: 1,
		},
	})
	if _, err := lc.OnePass(); err != nil && strings.Contains(err.Error(), "coherent latest source/HEAD pin unavailable") {
		t.Fatalf("SnapshotLifecycle OnePass hit missing adapter pin error: %v", err)
	}
}
