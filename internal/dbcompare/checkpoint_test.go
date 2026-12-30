package dbcompare

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
)

func seedCheckpointCompareFixture(t *testing.T, height uint64, blockTimestamp int64) (ethdb.KeyValueStore, *JavaStores, *types.Block) {
	t.Helper()
	gtron := rawdb.NewMemoryDatabase()
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         int64(height),
				Timestamp:      blockTimestamp,
				WitnessAddress: address(0x11),
			},
		},
	})
	if err := rawdb.WriteBlock(gtron, blk); err != nil {
		t.Fatal(err)
	}
	rawdb.WriteHeadBlockHash(gtron, blk.Hash())

	javaProps := rawdb.NewMemoryDatabase()
	var heightBytes [8]byte
	binary.BigEndian.PutUint64(heightBytes[:], height)
	if err := javaProps.Put([]byte("latest_block_header_number"), heightBytes[:]); err != nil {
		t.Fatal(err)
	}
	if err := javaProps.Put([]byte("latest_block_header_hash"), blk.Hash().Bytes()); err != nil {
		t.Fatal(err)
	}

	javaBlockIndex := rawdb.NewMemoryDatabase()
	if err := javaBlockIndex.Put(heightBytes[:], blk.Hash().Bytes()); err != nil {
		t.Fatal(err)
	}
	javaBlock := rawdb.NewMemoryDatabase()
	rawBlk, err := blk.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := javaBlock.Put(blk.Hash().Bytes(), rawBlk); err != nil {
		t.Fatal(err)
	}

	javaContracts := rawdb.NewMemoryDatabase()
	javaAccount := rawdb.NewMemoryDatabase()
	javaWitness := rawdb.NewMemoryDatabase()
	javaStorageRow := rawdb.NewMemoryDatabase()

	// Seed one equal contract on both sides plus one gtron-only contract so
	// ReverseStores=false reports 0 mismatches while ReverseStores=true detects
	// missing_java=1.
	sharedAddr := tcommon.BytesToAddress(address(0x41))
	writeGtronAccount(t, gtron, &corepb.Account{Address: sharedAddr.Bytes(), Type: corepb.AccountType_Contract})
	sharedMeta := &contractpb.SmartContract{
		Name:            "Shared",
		ContractAddress: sharedAddr.Bytes(),
		OriginAddress:   address(0x01),
	}
	rawShared, err := statecodec.Marshal(sharedMeta)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, sharedAddr, 0, kvdomains.ContractMetadata, []byte("meta"), rawShared); err != nil {
		t.Fatal(err)
	}
	writeJavaProto(t, javaContracts, sharedAddr.Bytes(), sharedMeta)

	gtronOnlyAddr := tcommon.BytesToAddress(address(0x42))
	writeGtronAccount(t, gtron, &corepb.Account{Address: gtronOnlyAddr.Bytes(), Type: corepb.AccountType_Contract})
	gtronOnlyMeta := &contractpb.SmartContract{
		Name:            "GtronOnly",
		ContractAddress: gtronOnlyAddr.Bytes(),
		OriginAddress:   address(0x01),
	}
	rawOnly, err := statecodec.Marshal(gtronOnlyMeta)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, gtronOnlyAddr, 0, kvdomains.ContractMetadata, []byte("meta"), rawOnly); err != nil {
		t.Fatal(err)
	}
	if _, err := domains.RebuildMuHashCommitment(gtron); err != nil {
		t.Fatal(err)
	}

	java := &JavaStores{
		Engine:     "LEVELDB",
		Account:    javaAccount,
		Witness:    javaWitness,
		Contract:   javaContracts,
		Properties: javaProps,
		BlockIndex: javaBlockIndex,
		Block:      javaBlock,
		stores: map[string]ethdb.KeyValueStore{
			"account":     javaAccount,
			"witness":     javaWitness,
			"contract":    javaContracts,
			"properties":  javaProps,
			"block-index": javaBlockIndex,
			"block":       javaBlock,
			"storage-row": javaStorageRow,
		},
		discovered: []string{"account", "block", "block-index", "contract", "properties", "storage-row", "witness"},
	}
	return gtron, java, blk
}

func TestStoreCheckpointInvalidationAndReuse(t *testing.T) {
	cpDir := filepath.Join(t.TempDir(), "checkpoints")
	gtron, java, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)

	runWithProgress := func(opts Options) (*Report, []ProgressEvent) {
		t.Helper()
		var events []ProgressEvent
		opts.Progress = func(ev ProgressEvent) {
			events = append(events, ev)
		}
		report, err := Compare(gtron, java, opts)
		if err != nil {
			t.Fatalf("Compare(%+v): %v", opts, err)
		}
		return report, events
	}
	loadedFromCheckpoint := func(events []ProgressEvent, store string) bool {
		for _, ev := range events {
			if ev.Phase == "skip" && equalStoreName(ev.Store, store) && ev.Detail == "loaded from checkpoint" {
				return true
			}
		}
		return false
	}

	// (a) Forward-only run writes passing checkpoint for "contract".
	baseOpts := Options{
		Height:                 10,
		OnlyStore:              "contract",
		CheckpointDir:          cpDir,
		Network:                "mainnet",
		ReverseStores:          false,
		ReverseAccounts:        false,
		StorageMode:            "bucket",
		MaxDifferences:         100,
		MaxDifferencesPerStore: 100,
	}
	t.Run("storage-rows-without-owner-checks", func(t *testing.T) {
		opts := baseOpts
		opts.OnlyStore = "storage-row"
		opts.CheckpointDir = t.TempDir()
		_, _ = runWithProgress(opts)
		raw, err := os.ReadFile(checkpointPath(opts.CheckpointDir, "storage-row"))
		if err != nil {
			t.Fatal(err)
		}
		var cp storeCheckpoint
		if err := json.Unmarshal(raw, &cp); err != nil {
			t.Fatal(err)
		}
		cp.Meta.StorageOwnersVerified = false
		cp.Fingerprint, err = cp.Meta.fingerprint()
		if err != nil {
			t.Fatal(err)
		}
		if err := saveStoreCheckpoint(opts.CheckpointDir, cp); err != nil {
			t.Fatal(err)
		}
		if _, events := runWithProgress(opts); loadedFromCheckpoint(events, "storage-row") {
			t.Fatal("reused a storage comparison that did not check owners")
		}
		if _, events := runWithProgress(opts); !loadedFromCheckpoint(events, "storage-row") {
			t.Fatal("did not reuse a newly verified storage comparison")
		}
	})

	rep1, ev1 := runWithProgress(baseOpts)
	if loadedFromCheckpoint(ev1, "contract") {
		t.Fatal("first run unexpectedly loaded from checkpoint")
	}
	if len(rep1.Stores) != 1 || rep1.Stores[0].Mismatches() != 0 || rep1.Stores[0].Equal != 1 {
		t.Fatalf("forward-only result = %+v, want 1 equal / 0 mismatches", rep1.Stores)
	}

	// Identical re-run MUST hit the checkpoint.
	repHit, evHit := runWithProgress(baseOpts)
	if !loadedFromCheckpoint(evHit, "contract") {
		t.Fatal("identical re-run did not hit checkpoint")
	}
	if len(repHit.Stores) != 1 || repHit.Stores[0].Equal != 1 || repHit.Stores[0].Mismatches() != 0 {
		t.Fatalf("cached result = %+v", repHit.Stores)
	}

	// Switching ReverseStores=false -> true MUST NOT reuse forward-only checkpoint
	// and MUST detect the gtron-only contract row.
	biOpts := baseOpts
	biOpts.ReverseStores = true
	rep2, ev2 := runWithProgress(biOpts)
	if loadedFromCheckpoint(ev2, "contract") {
		t.Fatal("ReverseStores=true illegally reused ReverseStores=false checkpoint")
	}
	if len(rep2.Stores) != 1 || rep2.Stores[0].MissingJava != 1 || rep2.Stores[0].Mismatches() != 1 {
		t.Fatalf("bidirectional result = %+v, want MissingJava=1", rep2.Stores)
	}

	// Identical bidirectional re-run hits checkpoint, preserves retained
	// differences, and does NOT double-count mismatches in progress snapshots.
	rep2Hit, ev2Hit := runWithProgress(biOpts)
	if !loadedFromCheckpoint(ev2Hit, "contract") {
		t.Fatal("identical bidirectional re-run did not hit checkpoint")
	}
	if len(rep2Hit.Stores) != 1 || rep2Hit.Stores[0].MissingJava != 1 || len(rep2Hit.Differences) != 1 {
		t.Fatalf("cached bidirectional result = %+v diffs=%+v", rep2Hit.Stores, rep2Hit.Differences)
	}
	for _, ev := range ev2Hit {
		if ev.Phase == "skip" && equalStoreName(ev.Store, "contract") && ev.Detail == "loaded from checkpoint" {
			if ev.Snapshot == nil || ev.Snapshot.Progress == nil {
				t.Fatalf("checkpoint skip progress snapshot missing: %+v", ev)
			}
			if len(ev.Snapshot.Stores) != 1 || ev.Snapshot.Mismatches() != 1 || ev.Snapshot.Progress.Mismatches != 1 {
				t.Fatalf("checkpoint skip progress snapshot doubled store/mismatches: stores=%d mismatches=%d progressMismatches=%d",
					len(ev.Snapshot.Stores), ev.Snapshot.Mismatches(), ev.Snapshot.Progress.Mismatches)
			}
		}
	}

	// (b) Changing StorageMode, ReverseAccounts, Network, CheckpointFingerprint,
	// MaxDifferencesPerStore, or AsOfMeta must invalidate the checkpoint.
	invalidationCases := []struct {
		name   string
		mutate func(*Options)
	}{
		{name: "storage-mode", mutate: func(o *Options) { o.StorageMode = "full-index" }},
		{name: "reverse-accounts", mutate: func(o *Options) { o.ReverseAccounts = true }},
		{name: "network", mutate: func(o *Options) { o.Network = "nile" }},
		{name: "checkpoint-fingerprint", mutate: func(o *Options) { o.CheckpointFingerprint = "db-clone-b" }},
		{name: "max-diffs-per-store", mutate: func(o *Options) { o.MaxDifferencesPerStore = 50 }},
		{name: "as-of-meta", mutate: func(o *Options) {
			o.AsOfMeta = &AsOfOverlayMeta{Version: 1, TargetHeight: 10, TargetBlockHash: "0xdeadbeef", Complete: true}
		}},
	}
	for _, tc := range invalidationCases {
		t.Run(tc.name, func(t *testing.T) {
			// Seed clean checkpoint with biOpts first.
			_, _ = runWithProgress(biOpts)
			mod := biOpts
			tc.mutate(&mod)
			_, ev := runWithProgress(mod)
			if loadedFromCheckpoint(ev, "contract") {
				t.Fatalf("checkpoint was unexpectedly reused after mutating %s", tc.name)
			}
		})
	}

	// Changed canonical block hash at the same height must invalidate checkpoint.
	t.Run("changed-block-hash", func(t *testing.T) {
		_, _ = runWithProgress(biOpts)
		altGtron, altJava, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_099_000)
		var events []ProgressEvent
		opts := biOpts
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		if _, err := Compare(altGtron, altJava, opts); err != nil {
			t.Fatalf("Compare with changed block hash: %v", err)
		}
		if loadedFromCheckpoint(events, "contract") {
			t.Fatal("checkpoint was illegally reused despite changed block hash at height 10")
		}
	})

	// Changed Java discovered store list at the same height must invalidate checkpoint.
	t.Run("changed-java-discovered-stores", func(t *testing.T) {
		_, _ = runWithProgress(biOpts)
		altGtron, altJava, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		altJava.discovered = append(altJava.discovered, "delegation")
		var events []ProgressEvent
		opts := biOpts
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		if _, err := Compare(altGtron, altJava, opts); err != nil {
			t.Fatalf("Compare with extra java discovered store: %v", err)
		}
		if loadedFromCheckpoint(events, "contract") {
			t.Fatal("checkpoint was illegally reused despite changed java.Discovered() store inventory")
		}
	})

	// Removing target-height java.BlockIndex while Properties still retains
	// latest_block_header_hash must invalidate a passing "block" checkpoint and
	// report MissingJava=1 instead of reusing the stale passing checkpoint.
	t.Run("missing-java-block-index-invalidates-block-checkpoint", func(t *testing.T) {
		blockOpts := baseOpts
		blockOpts.OnlyStore = "block"
		repOK, evOK := runWithProgress(blockOpts)
		if loadedFromCheckpoint(evOK, "block") || len(repOK.Stores) != 1 || repOK.Stores[0].Mismatches() != 0 {
			t.Fatalf("initial block compare = %+v", repOK.Stores)
		}
		// Remove target-height block-index entry on a fresh fixture while keeping
		// Properties/latest_block_header_hash intact.
		altGtron, altJava, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		var heightKey [8]byte
		binary.BigEndian.PutUint64(heightKey[:], 10)
		if err := altJava.BlockIndex.Delete(heightKey[:]); err != nil {
			t.Fatal(err)
		}
		var events []ProgressEvent
		opts := blockOpts
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		repMissing, err := Compare(altGtron, altJava, opts)
		if err != nil {
			t.Fatalf("Compare(block) after deleting java block-index: %v", err)
		}
		if loadedFromCheckpoint(events, "block") {
			t.Fatal("stale passing block checkpoint was reused after java block-index target row was removed")
		}
		if len(repMissing.Stores) != 1 || repMissing.Stores[0].MissingJava != 1 {
			t.Fatalf("expected MissingJava=1 for missing java block-index, got %+v", repMissing.Stores)
		}
	})

	// Removing gtron canonical block at target height while HeadBlockHash and
	// DP latest_block_header_number remain intact must invalidate "block" checkpoint.
	t.Run("missing-gtron-canonical-block-invalidates-block-checkpoint", func(t *testing.T) {
		blockOpts := baseOpts
		blockOpts.OnlyStore = "block"
		_, _ = runWithProgress(blockOpts)

		altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		var heightBytes [8]byte
		binary.BigEndian.PutUint64(heightBytes[:], 10)
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", heightBytes[:])
		// Delete canonical block + number/hash index while preserving HeadBlockHash.
		if err := rawdb.DeleteBlockBody(altGtron, 10); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteBlockNumberHash(altGtron, 10); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteBlockNumber(altGtron, blk.Hash()); err != nil {
			t.Fatal(err)
		}
		var events []ProgressEvent
		opts := blockOpts
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		repMissing, err := Compare(altGtron, altJava, opts)
		if err != nil {
			t.Fatalf("Compare(block) after deleting gtron canonical block: %v", err)
		}
		if loadedFromCheckpoint(events, "block") {
			t.Fatal("stale passing block checkpoint was reused after gtron canonical block was removed")
		}
		if len(repMissing.Stores) != 1 || repMissing.Stores[0].MissingGtron != 1 {
			t.Fatalf("expected MissingGtron=1 for missing gtron canonical block, got %+v", repMissing.Stores)
		}
	})

	// Deleting java.Block at target height while keeping java.BlockIndex intact
	// must invalidate a passing "block" checkpoint and report MissingJava=1.
	t.Run("missing-java-block-body-invalidates-block-checkpoint", func(t *testing.T) {
		blockOpts := baseOpts
		blockOpts.OnlyStore = "block"
		_, _ = runWithProgress(blockOpts)

		altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		if err := altJava.Block.Delete(blk.Hash().Bytes()); err != nil {
			t.Fatal(err)
		}
		var events []ProgressEvent
		opts := blockOpts
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		repMissing, err := Compare(altGtron, altJava, opts)
		if err != nil {
			t.Fatalf("Compare(block) after deleting java block body: %v", err)
		}
		if loadedFromCheckpoint(events, "block") {
			t.Fatal("stale passing block checkpoint was reused after java.Block target body was deleted")
		}
		if len(repMissing.Stores) != 1 || repMissing.Stores[0].MissingJava != 1 {
			t.Fatalf("expected MissingJava=1 for missing java block body, got %+v", repMissing.Stores)
		}
	})

	// Mutating a java block body (e.g. WitnessSignature) while preserving its
	// header-derived block ID and java.BlockIndex must invalidate "block" checkpoint.
	t.Run("mutated-java-block-body-invalidates-block-checkpoint", func(t *testing.T) {
		blockOpts := baseOpts
		blockOpts.OnlyStore = "block"
		_, _ = runWithProgress(blockOpts)

		altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		mutatedPB := proto.Clone(blk.Proto()).(*corepb.Block)
		mutatedPB.BlockHeader.WitnessSignature = []byte{0xde, 0xad, 0xbe, 0xef}
		mutatedBlk := types.NewBlockFromPB(mutatedPB)
		if mutatedBlk.Hash() != blk.Hash() {
			t.Fatalf("mutated block hash changed: got %s want %s", mutatedBlk.Hash().Hex(), blk.Hash().Hex())
		}
		rawMutated, err := mutatedBlk.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		if err := altJava.Block.Put(blk.Hash().Bytes(), rawMutated); err != nil {
			t.Fatal(err)
		}
		var events []ProgressEvent
		opts := blockOpts
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		repDiff, err := Compare(altGtron, altJava, opts)
		if err != nil {
			t.Fatalf("Compare(block) after mutating java block body: %v", err)
		}
		if loadedFromCheckpoint(events, "block") {
			t.Fatal("stale passing block checkpoint was reused after java.Block body mutation")
		}
		if len(repDiff.Stores) != 1 || repDiff.Stores[0].Different != 1 {
			t.Fatalf("expected Different=1 for mutated java block body, got %+v", repDiff.Stores)
		}
	})

	// Inserting an empty java.BlockIndex entry for genesis (height 0) after a
	// passing "block" checkpoint must invalidate cache because compareBlock checks
	// java.BlockIndex.Has(zero[:]) and will now report MissingJava=1.
	t.Run("empty-java-genesis-block-index-invalidates-block-checkpoint", func(t *testing.T) {
		blockOpts := baseOpts
		blockOpts.OnlyStore = "block"
		blockOpts.CheckpointDir = filepath.Join(t.TempDir(), "empty-genesis-cp")
		repSeed, evSeed := runWithProgress(blockOpts)
		if loadedFromCheckpoint(evSeed, "block") || len(repSeed.Stores) != 1 || repSeed.Stores[0].Mismatches() != 0 {
			t.Fatalf("seed passing block checkpoint = %+v", repSeed.Stores)
		}

		altGtron, altJava, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		if err := altJava.BlockIndex.Put(make([]byte, 8), []byte{}); err != nil {
			t.Fatal(err)
		}
		var events []ProgressEvent
		opts := blockOpts
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		repMissing, err := Compare(altGtron, altJava, opts)
		if err != nil {
			t.Fatalf("Compare(block) after inserting empty java genesis block-index: %v", err)
		}
		if loadedFromCheckpoint(events, "block") {
			t.Fatal("stale passing block checkpoint was reused after inserting empty java genesis block-index entry")
		}
		if len(repMissing.Stores) != 1 || repMissing.Stores[0].MissingJava != 1 {
			t.Fatalf("expected MissingJava=1 for empty java genesis block-index entry, got %+v", repMissing.Stores)
		}
	})

	// Ancient freezer read error during checkpoint metadata collection must fail
	// closed (disabling both checkpoint save and load) AND compareBlock must
	// propagate strict block-read errors instead of silently falling back to hot KV.
	t.Run("freezer-read-error-disables-checkpoint-fail-closed", func(t *testing.T) {
		localCP := filepath.Join(t.TempDir(), "freezer-err-cp")
		altGtron, altJava, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		var heightBytes [8]byte
		binary.BigEndian.PutUint64(heightBytes[:], 10)
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", heightBytes[:])

		failingChain := rawdb.NewChainDB(altGtron, failingBlockAncientReader{err: io.ErrUnexpectedEOF})

		// 1. compareBlock itself must return the ancient read error (never silently fall back and cache).
		blockOpts := baseOpts
		blockOpts.OnlyStore = "block"
		blockOpts.CheckpointDir = localCP
		blockOpts.ChainDB = failingChain
		if _, err := Compare(altGtron, altJava, blockOpts); err == nil || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
			t.Fatalf("Compare(block) with failing ancient = %v, want unexpected EOF", err)
		}
		if _, err := os.Stat(checkpointPath(localCP, "block")); !os.IsNotExist(err) {
			t.Fatalf("block checkpoint file should not be saved on read error: stat err=%v", err)
		}

		// 2. For a store that succeeds despite the failing ancient block reader
		// ("contract"), checkpointing must fail closed on save (no file created).
		contractOpts := baseOpts
		contractOpts.OnlyStore = "contract"
		contractOpts.CheckpointDir = localCP
		contractOpts.ChainDB = failingChain
		rep1, err := Compare(altGtron, altJava, contractOpts)
		if err != nil {
			t.Fatalf("Compare(contract) with failing ancient: %v", err)
		}
		if len(rep1.Stores) != 1 || rep1.Stores[0].Equal != 1 || rep1.Stores[0].Mismatches() != 0 {
			t.Fatalf("contract result with failing ancient = %+v", rep1.Stores)
		}
		if _, err := os.Stat(checkpointPath(localCP, "contract")); !os.IsNotExist(err) {
			t.Fatalf("contract checkpoint file should not be saved when metadata read failed: stat err=%v", err)
		}

		// 3. Pre-seed a checkpoint whose Meta & Fingerprint EXACTLY match the
		// failing run's computed meta (so loadStoreCheckpoint WOULD return ok=true
		// if c.checkpointDisabled did not guard loading) and assert it is NOT loaded.
		probe := &comparer{
			opts:   contractOpts,
			chain:  failingChain,
			report: &Report{Height: 10, GtronHead: 10, JavaHead: 10, Network: "mainnet"},
		}
		failingMeta, cacheable := probe.buildCheckpointMetaBase(altGtron, failingChain, altJava)
		if cacheable {
			t.Fatal("expected buildCheckpointMetaBase with failing ancient to return cacheable=false")
		}
		probe.checkpointBase = failingMeta
		exactMeta := probe.checkpointMetaForStore("contract")
		fp, err := exactMeta.fingerprint()
		if err != nil {
			t.Fatal(err)
		}
		preSeededCP := filepath.Join(t.TempDir(), "exact-match-preseeded-cp")
		if err := saveStoreCheckpoint(preSeededCP, storeCheckpoint{
			Version:     storeCheckpointVersion,
			Fingerprint: fp,
			Meta:        exactMeta,
			Height:      10,
			GtronHead:   10,
			JavaHead:    10,
			Result:      StoreResult{Name: "contract", Scope: "state", Present: true, Equal: 999},
		}); err != nil {
			t.Fatal(err)
		}
		// Sanity-check that loadStoreCheckpoint itself WOULD accept this checkpoint if called.
		if _, ok, err := loadStoreCheckpoint(preSeededCP, "contract", exactMeta); err != nil || !ok {
			t.Fatalf("precondition failed: exact-meta checkpoint should match loadStoreCheckpoint, got ok=%t err=%v", ok, err)
		}
		var failLoadEvents []ProgressEvent
		contractOpts.CheckpointDir = preSeededCP
		contractOpts.Progress = func(ev ProgressEvent) { failLoadEvents = append(failLoadEvents, ev) }
		rep2, err := Compare(altGtron, altJava, contractOpts)
		if err != nil {
			t.Fatalf("Compare(contract) against exact-meta pre-seeded checkpoint: %v", err)
		}
		if loadedFromCheckpoint(failLoadEvents, "contract") {
			t.Fatal("exact-meta pre-seeded checkpoint was loaded despite checkpointDisabled=true")
		}
		if len(rep2.Stores) != 1 || rep2.Stores[0].Equal != 1 {
			t.Fatalf("expected recomputed Equal=1 (not cached 999), got %+v", rep2.Stores)
		}
	})

	// compareBlock must return non-absence I/O errors from java.BlockIndex.Has / Get
	// during comparison itself (after buildCheckpointMetaBase succeeds with
	// checkpointDisabled=false), rather than silently skipping genesis or caching.
	t.Run("compareBlock-propagates-java-block-index-io-error", func(t *testing.T) {
		var zeroKey [8]byte
		var heightKey [8]byte
		binary.BigEndian.PutUint64(heightKey[:], 10)

		t.Run("genesis-has-during-compareBlock", func(t *testing.T) {
			altGtron, altJava, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
			// 1st Has(zero) happens in buildCheckpointMetaBase (succeeds -> cacheable=true);
			// 2nd Has(zero) happens inside compareBlock (injects error while target reads stay healthy).
			altJava.BlockIndex = &targetedFailingKVStore{
				KeyValueStore: altJava.BlockIndex,
				failHasKey:    zeroKey[:],
				failHasOnCall: 2,
				err:           io.ErrUnexpectedEOF,
			}
			opts := baseOpts
			opts.OnlyStore = "block"
			opts.CheckpointDir = filepath.Join(t.TempDir(), "java-genesis-has-err-cp")
			if _, err := Compare(altGtron, altJava, opts); err == nil || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
				t.Fatalf("Compare(block) with 2nd Has(zero) error = %v, want unexpected EOF", err)
			}
			if _, err := os.Stat(checkpointPath(opts.CheckpointDir, "block")); !os.IsNotExist(err) {
				t.Fatalf("block checkpoint should not be saved on compareBlock Has(zero) error: stat err=%v", err)
			}
		})

		t.Run("target-get-during-compareBlock", func(t *testing.T) {
			altGtron, altJava, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
			// 1st Get(heightKey) happens in buildCheckpointMetaBase (succeeds -> cacheable=true);
			// 2nd Get(heightKey) happens inside compareBlock (injects error).
			altJava.BlockIndex = &targetedFailingKVStore{
				KeyValueStore: altJava.BlockIndex,
				failGetKey:    heightKey[:],
				failGetOnCall: 2,
				err:           io.ErrUnexpectedEOF,
			}
			opts := baseOpts
			opts.OnlyStore = "block"
			opts.CheckpointDir = filepath.Join(t.TempDir(), "java-target-get-err-cp")
			if _, err := Compare(altGtron, altJava, opts); err == nil || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
				t.Fatalf("Compare(block) with 2nd Get(height) error = %v, want unexpected EOF", err)
			}
			if _, err := os.Stat(checkpointPath(opts.CheckpointDir, "block")); !os.IsNotExist(err) {
				t.Fatalf("block checkpoint should not be saved on compareBlock Get(height) error: stat err=%v", err)
			}
		})
	})

	// Adding duplicate physical aliases for latest_block_header_hash in java.Properties
	// (including one sorting AFTER lowercase "latest_block_header_hash" and an empty-value
	// alias) must invalidate a cached properties checkpoint.
	t.Run("duplicate-java-header-hash-property-alias-invalidates-checkpoint", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			key   []byte
			value []byte
		}{
			{
				name:  "trailing-space-alias-sorting-after-lowercase",
				key:   []byte("latest_block_header_hash "),
				value: bytes.Repeat([]byte{0x99}, 32),
			},
			{
				name:  "empty-value-alias-sorting-after-lowercase",
				key:   []byte("latest_block_header_hash "),
				value: []byte{},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				localCP := filepath.Join(t.TempDir(), "dup-prop-cp")
				altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
				var heightBytes [8]byte
				binary.BigEndian.PutUint64(heightBytes[:], 10)
				rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", heightBytes[:])
				rawdb.WriteDynamicProperty(altGtron, "latest_block_header_hash", blk.Hash().Bytes())

				opts := baseOpts
				opts.OnlyStore = "properties"
				opts.CheckpointDir = localCP
				rep1, err := Compare(altGtron, altJava, opts)
				if err != nil {
					t.Fatalf("initial Compare(properties): %v", err)
				}
				if len(rep1.Stores) != 1 || rep1.Stores[0].Mismatches() != 0 {
					t.Fatalf("initial properties result = %+v diffs=%+v", rep1.Stores, rep1.Differences)
				}

				if err := altJava.Properties.Put(tc.key, tc.value); err != nil {
					t.Fatal(err)
				}
				var events []ProgressEvent
				opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
				rep2, err := Compare(altGtron, altJava, opts)
				if err != nil {
					t.Fatalf("Compare(properties) with duplicate alias: %v", err)
				}
				if loadedFromCheckpoint(events, "properties") {
					t.Fatal("properties must never load from checkpoint")
				}
				if len(rep2.Stores) != 1 || rep2.Stores[0].Different != 1 {
					t.Fatalf("expected Different=1 for duplicate alias, got %+v diffs=%+v", rep2.Stores, rep2.Differences)
				}

				// Also verify the multi-alias JavaHeaderPropertyHash invalidates a cached store checkpoint.
				contractCP := filepath.Join(t.TempDir(), "dup-prop-contract-cp")
				baseGtron, baseJava, baseBlk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
				rawdb.WriteDynamicProperty(baseGtron, "latest_block_header_number", heightBytes[:])
				rawdb.WriteDynamicProperty(baseGtron, "latest_block_header_hash", baseBlk.Hash().Bytes())
				cOpts := baseOpts
				cOpts.OnlyStore = "contract"
				cOpts.CheckpointDir = contractCP
				if _, err := Compare(baseGtron, baseJava, cOpts); err != nil {
					t.Fatalf("seed contract checkpoint: %v", err)
				}
				if err := baseJava.Properties.Put(tc.key, tc.value); err != nil {
					t.Fatal(err)
				}
				var cEvents []ProgressEvent
				cOpts.Progress = func(ev ProgressEvent) { cEvents = append(cEvents, ev) }
				if _, err := Compare(baseGtron, baseJava, cOpts); err != nil {
					t.Fatalf("re-run contract after duplicate java property alias: %v", err)
				}
				if loadedFromCheckpoint(cEvents, "contract") {
					t.Fatal("cached contract checkpoint was reused despite duplicate java header hash property alias")
				}
			})
		}
	})

	// Mutating only Gtron's flat latest_block_header_hash dynamic property must
	// invalidate a cached store checkpoint and be caught on properties.
	t.Run("mutated-gtron-flat-header-hash-property-invalidates-checkpoint", func(t *testing.T) {
		localCP := filepath.Join(t.TempDir(), "gtron-prop-cp")
		altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		var heightBytes [8]byte
		binary.BigEndian.PutUint64(heightBytes[:], 10)
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", heightBytes[:])
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_hash", blk.Hash().Bytes())

		cOpts := baseOpts
		cOpts.OnlyStore = "contract"
		cOpts.CheckpointDir = localCP
		if _, err := Compare(altGtron, altJava, cOpts); err != nil {
			t.Fatalf("seed contract checkpoint: %v", err)
		}

		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_hash", bytes.Repeat([]byte{0x77}, 32))
		var cEvents []ProgressEvent
		cOpts.Progress = func(ev ProgressEvent) { cEvents = append(cEvents, ev) }
		if _, err := Compare(altGtron, altJava, cOpts); err != nil {
			t.Fatalf("Compare(contract) after mutating gtron flat header hash: %v", err)
		}
		if loadedFromCheckpoint(cEvents, "contract") {
			t.Fatal("cached contract checkpoint was reused after mutating gtron flat latest_block_header_hash")
		}

		pOpts := baseOpts
		pOpts.OnlyStore = "properties"
		pOpts.CheckpointDir = localCP
		rep2, err := Compare(altGtron, altJava, pOpts)
		if err != nil {
			t.Fatalf("Compare(properties) after mutating gtron flat header hash: %v", err)
		}
		if len(rep2.Stores) != 1 || rep2.Stores[0].Different != 1 {
			t.Fatalf("expected Different=1 after mutating gtron flat header hash, got %+v diffs=%+v", rep2.Stores, rep2.Differences)
		}
	})

	// Mutating only Gtron's flat latest_block_header_number (or any flat derived
	// property outside rooted state) must be caught because "properties" never
	// loads or saves a checkpoint.
	t.Run("properties-never-cached-catches-mutated-gtron-flat-header-number", func(t *testing.T) {
		localCP := filepath.Join(t.TempDir(), "props-uncached-cp")
		altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		var heightBytes [8]byte
		binary.BigEndian.PutUint64(heightBytes[:], 10)
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", heightBytes[:])
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_hash", blk.Hash().Bytes())

		opts := baseOpts
		opts.OnlyStore = "properties"
		opts.CheckpointDir = localCP
		rep1, err := Compare(altGtron, altJava, opts)
		if err != nil {
			t.Fatalf("initial Compare(properties): %v", err)
		}
		if len(rep1.Stores) != 1 || rep1.Stores[0].Mismatches() != 0 {
			t.Fatalf("initial properties result = %+v diffs=%+v", rep1.Stores, rep1.Differences)
		}
		if _, err := os.Stat(checkpointPath(localCP, "properties")); !os.IsNotExist(err) {
			t.Fatalf("properties should never write a checkpoint file: stat err=%v", err)
		}

		// Mutate ONLY Gtron's flat latest_block_header_number (leaving canonical
		// block and head block hash untouched so ReadGtronHead still returns 10).
		var wrongNum [8]byte
		binary.BigEndian.PutUint64(wrongNum[:], 9)
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", wrongNum[:])
		var events []ProgressEvent
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		rep2, err := Compare(altGtron, altJava, opts)
		if err != nil {
			t.Fatalf("Compare(properties) after mutating gtron flat header number: %v", err)
		}
		if loadedFromCheckpoint(events, "properties") {
			t.Fatal("properties must never load from checkpoint")
		}
		if len(rep2.Stores) != 1 || rep2.Stores[0].Different != 1 {
			t.Fatalf("expected Different=1 after mutating gtron flat header number, got %+v diffs=%+v", rep2.Stores, rep2.Differences)
		}
	})

	// Compare must propagate strict iterator errors from BOTH
	// state.LoadDynamicPropertiesStrict (1st dp- scan) AND
	// rawdb.IterateDynamicPropertiesStrict inside compareProperties (2nd dp- scan).
	t.Run("compareProperties-propagates-dynamic-property-iterator-error", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			failOnCall int
			wantSub    string
		}{
			{name: "load-dynamic-properties-strict", failOnCall: 1, wantSub: "load gtron dynamic properties"},
			{name: "iterate-dynamic-properties-strict-in-compareProperties", failOnCall: 2, wantSub: "iterate gtron dynamic properties"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
				var heightBytes [8]byte
				binary.BigEndian.PutUint64(heightBytes[:], 10)
				rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", heightBytes[:])
				rawdb.WriteDynamicProperty(altGtron, "latest_block_header_hash", blk.Hash().Bytes())

				errGtron := &failingDynPropIterKVStore{
					KeyValueStore: altGtron,
					failOnCall:    tc.failOnCall,
					err:           io.ErrUnexpectedEOF,
				}
				opts := baseOpts
				opts.OnlyStore = "properties"
				opts.CheckpointDir = ""
				_, err := Compare(errGtron, altJava, opts)
				if err == nil || !strings.Contains(err.Error(), tc.wantSub) || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
					t.Fatalf("Compare(properties) error = %v, want %q + unexpected EOF", err, tc.wantSub)
				}
			})
		}
	})

	// Compare must surface sticky statedb.Error() after LoadDynamicPropertiesStrict
	// (e.g., failing to read the system-account envelope while Java matches the default
	// energy_fee=100 vs Gtron's persisted 101) AND inside compareProperties.
	t.Run("compareProperties-propagates-sticky-statedb-error", func(t *testing.T) {
		altGtron, altJava, blk := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)
		var heightBytes [8]byte
		binary.BigEndian.PutUint64(heightBytes[:], 10)
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_number", heightBytes[:])
		rawdb.WriteDynamicProperty(altGtron, "latest_block_header_hash", blk.Hash().Bytes())

		// Persist non-default rooted energy_fee=101 and fork_version_6 in Gtron
		// while Java has default energy_fee=100.
		sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(altGtron)))
		if err != nil {
			t.Fatal(err)
		}
		dp := state.LoadDynamicProperties(altGtron, sdb)
		dp.Set("energy_fee", 101)
		if err := dp.FlushRooted(sdb); err != nil {
			t.Fatal(err)
		}
		sdb.WriteForkStats(6, []byte{0x01})
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
		var defaultEnergyFee [8]byte
		binary.BigEndian.PutUint64(defaultEnergyFee[:], 100)
		if err := altJava.Properties.Put([]byte("ENERGY_FEE"), defaultEnergyFee[:]); err != nil {
			t.Fatal(err)
		}

		// Case 1: Fail reading the system-account envelope during LoadDynamicPropertiesStrict.
		errGtron := &failingStateReadKVStore{
			KeyValueStore: altGtron,
			failSysAcct:   true,
			err:           io.ErrUnexpectedEOF,
		}
		opts := baseOpts
		opts.OnlyStore = "properties"
		opts.CheckpointDir = ""
		_, err = Compare(errGtron, altJava, opts)
		if err == nil || !strings.Contains(err.Error(), "load gtron dynamic properties state") || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
			t.Fatalf("Compare(properties) with system-account envelope read error = %v, want load gtron dynamic properties state + unexpected EOF", err)
		}

		// Case 2: Let LoadDynamicPropertiesStrict succeed, then fail on SystemForkVote KV
		// read inside compareProperties for fork_version_6.
		if err := altJava.Properties.Put([]byte("fork_version_6"), []byte{0x01}); err != nil {
			t.Fatal(err)
		}
		forkErrGtron := &failingStateReadKVStore{
			KeyValueStore: altGtron,
			failForkStats: true,
			err:           io.ErrUnexpectedEOF,
		}
		_, err = Compare(forkErrGtron, altJava, opts)
		if err == nil || !strings.Contains(err.Error(), "read gtron fork stats 6") || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
			t.Fatalf("Compare(properties) with fork-stats KV read error = %v, want read gtron fork stats 6 + unexpected EOF", err)
		}

		// Case 2b: Same SystemForkVote read error triggered through fork_controller6.
		if err := altJava.Properties.Delete([]byte("fork_version_6")); err != nil {
			t.Fatal(err)
		}
		if err := altJava.Properties.Put([]byte("fork_controller6"), []byte("true")); err != nil {
			t.Fatal(err)
		}
		_, err = Compare(forkErrGtron, altJava, opts)
		if err == nil || !strings.Contains(err.Error(), "read gtron fork stats 6") || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
			t.Fatalf("Compare(properties) with fork_controller KV read error = %v, want read gtron fork stats 6 + unexpected EOF", err)
		}

		// Case 3: Direct compareProperties call with a fresh StateDB whose system-account
		// envelope read fails during IterateAccountKV (setting sticky sdb.Error()).
		if err := altJava.Properties.Delete([]byte("fork_controller6")); err != nil {
			t.Fatal(err)
		}
		freshSDB, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(errGtron)))
		if err != nil {
			t.Fatal(err)
		}
		cmp := &comparer{
			opts:   opts,
			report: &Report{},
		}
		err = cmp.compareProperties(altGtron, freshSDB, dp, altJava.Properties)
		if err == nil || !strings.Contains(err.Error(), "compare gtron properties state") || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
			t.Fatalf("compareProperties with sticky sdb.Error() = %v, want compare gtron properties state + unexpected EOF", err)
		}
	})

	// Version-2 checkpoint file must be rejected/recomputed under schema v3.
	t.Run("v2-schema-checkpoint-rejected", func(t *testing.T) {
		localCP := filepath.Join(t.TempDir(), "v2-cp")
		opts := biOpts
		opts.CheckpointDir = localCP
		_, _ = runWithProgress(opts)

		// Rewrite the freshly saved v3 checkpoint with Version=2 (and matching v2 fingerprint).
		raw, err := os.ReadFile(checkpointPath(localCP, "contract"))
		if err != nil {
			t.Fatal(err)
		}
		var cp storeCheckpoint
		if err := json.Unmarshal(raw, &cp); err != nil {
			t.Fatal(err)
		}
		cp.Version = 2
		cp.Meta.Version = 2
		cp.Result.Equal = 999
		cp.Fingerprint, err = cp.Meta.fingerprint()
		if err != nil {
			t.Fatal(err)
		}
		if err := saveStoreCheckpoint(localCP, cp); err != nil {
			t.Fatal(err)
		}
		rep, ev := runWithProgress(opts)
		if loadedFromCheckpoint(ev, "contract") {
			t.Fatal("v2 schema checkpoint must not be reused under schema v3")
		}
		if rep.Stores[0].Equal != 1 || rep.Stores[0].MissingJava != 1 {
			t.Fatalf("expected recomputed contract result, got %+v", rep.Stores[0])
		}
	})

	// Absent Java store skip progress snapshot must still contain the store once.
	t.Run("absent-java-store-skip-snapshot-contains-store-once", func(t *testing.T) {
		var events []ProgressEvent
		opts := baseOpts
		opts.OnlyStore = "abi"
		opts.CheckpointDir = ""
		opts.Progress = func(ev ProgressEvent) { events = append(events, ev) }
		rep, err := Compare(gtron, java, opts)
		if err != nil {
			t.Fatalf("Compare(absent abi): %v", err)
		}
		if len(rep.Stores) != 1 || rep.Stores[0].Name != "abi" || rep.Stores[0].Present {
			t.Fatalf("absent store final report = %+v", rep.Stores)
		}
		sawSkip := false
		for _, ev := range events {
			if ev.Phase == "skip" && ev.Store == "abi" && ev.Detail == "java store absent" {
				sawSkip = true
				if ev.Snapshot == nil || len(ev.Snapshot.Stores) != 1 || ev.Snapshot.Stores[0].Name != "abi" || ev.Snapshot.Stores[0].Present {
					t.Fatalf("absent-store skip progress snapshot = %+v, want single absent abi entry", ev.Snapshot)
				}
			}
		}
		if !sawSkip {
			t.Fatal("expected skip progress event for absent abi store")
		}
	})

	// Legacy unversioned (v0) checkpoint file must be ignored and recomputed.
	t.Run("legacy-unversioned-checkpoint", func(t *testing.T) {
		legacy := map[string]any{
			"height":     10,
			"gtron_head": 10,
			"java_head":  10,
			"result": StoreResult{
				Name:    "contract",
				Scope:   "state",
				Present: true,
				Equal:   999,
			},
		}
		raw, err := json.MarshalIndent(legacy, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(checkpointPath(cpDir, "contract"), raw, 0o644); err != nil {
			t.Fatal(err)
		}
		rep, ev := runWithProgress(biOpts)
		if loadedFromCheckpoint(ev, "contract") {
			t.Fatal("legacy unversioned checkpoint must not be reused")
		}
		if rep.Stores[0].Equal != 1 || rep.Stores[0].MissingJava != 1 {
			t.Fatalf("expected recomputed contract result, got %+v", rep.Stores[0])
		}
	})
}

func TestValidateStoreSelectionAndCompareRejection(t *testing.T) {
	gtron, java, _ := seedCheckpointCompareFixture(t, 10, 1_700_000_000_000)

	badCases := []struct {
		name    string
		opts    Options
		wantSub string
	}{
		{
			name:    "misspelled only-store",
			opts:    Options{Height: 10, OnlyStore: "contracts"},
			wantSub: "unknown only-store",
		},
		{
			name:    "unsupported state store in only-store",
			opts:    Options{Height: 10, OnlyStore: "staker"},
			wantSub: "unknown only-store",
		},
		{
			name:    "non-state store in stores",
			opts:    Options{Height: 10, Stores: []string{"account", "trans"}},
			wantSub: "unknown stores",
		},
		{
			name:    "misspelled exclude-stores",
			opts:    Options{Height: 10, ExcludeStores: []string{"contrct"}},
			wantSub: "unknown exclude-stores",
		},
		{
			name:    "whitespace only-store",
			opts:    Options{Height: 10, OnlyStore: "   "},
			wantSub: "did not select any store",
		},
		{
			name:    "empty comma stores",
			opts:    Options{Height: 10, Stores: []string{", ,"}},
			wantSub: "did not select any store",
		},
		{
			name:    "contradictory storage-row fast path",
			opts:    Options{Height: 10, OnlyStore: "storage-row", ExcludeStores: []string{"storage-row"}},
			wantSub: "effective store selection is empty",
		},
		{
			name:    "contradictory contract selection",
			opts:    Options{Height: 10, OnlyStore: "contract", ExcludeStores: []string{"contract"}},
			wantSub: "effective store selection is empty",
		},
		{
			name:    "exclude every comparable store",
			opts:    Options{Height: 10, ExcludeStores: ComparableStoreNames()},
			wantSub: "effective store selection is empty",
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ValidateStoreSelection(tc.opts.OnlyStore, tc.opts.Stores, tc.opts.ExcludeStores); err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("ValidateStoreSelection error = %v, want substring %q", err, tc.wantSub)
			}
			if _, err := Compare(gtron, java, tc.opts); err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("Compare error = %v, want substring %q", err, tc.wantSub)
			}
		})
	}

	// Effective single storage-row after exclusion must succeed and only run storage-row.
	rep, err := Compare(gtron, java, Options{
		Height:        10,
		Stores:        []string{"storage-row", "contract"},
		ExcludeStores: []string{"contract"},
	})
	if err != nil {
		t.Fatalf("Compare(storage-row after exclusion): %v", err)
	}
	if len(rep.Stores) != 1 || rep.Stores[0].Name != "storage-row" {
		t.Fatalf("selected stores = %+v, want single storage-row", rep.Stores)
	}

	// Case-insensitive valid store selection works.
	selected, err := ValidateStoreSelection("DELEGATEDRESOURCE", nil, nil)
	if err != nil || len(selected) != 1 || selected[0] != "DelegatedResource" {
		t.Fatalf("case-insensitive ValidateStoreSelection = %v, %v", selected, err)
	}
}

func TestSaveStoreCheckpointConcurrentWriters(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "concurrent-cp")
	meta := storeCheckpointMeta{
		Version: storeCheckpointVersion,
		Store:   "contract",
		Height:  10,
	}
	fp, err := meta.fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	cp := storeCheckpoint{
		Version:     storeCheckpointVersion,
		Fingerprint: fp,
		Meta:        meta,
		Height:      10,
		Result:      StoreResult{Name: "contract", Scope: "state", Present: true, Equal: 1},
	}

	const writers = 8
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if err := saveStoreCheckpoint(dir, cp); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent saveStoreCheckpoint failed: %v", err)
	}

	loaded, ok, err := loadStoreCheckpoint(dir, "contract", meta)
	if err != nil || !ok || loaded.Result.Equal != 1 {
		t.Fatalf("loadStoreCheckpoint after concurrent writes = %+v, %t, %v", loaded, ok, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".tmp") {
			t.Fatalf("leftover temp file in checkpoint dir: %s", entry.Name())
		}
	}
}

func TestNormalizeStorageModeConsistency(t *testing.T) {
	if got := normalizeStorageMode("  FULL-INDEX \t"); got != "full-index" {
		t.Fatalf("normalizeStorageMode(padded full-index) = %q, want full-index", got)
	}
	if got := normalizeStorageMode(""); got != "bucket" {
		t.Fatalf("normalizeStorageMode(empty) = %q, want bucket", got)
	}

	gtron := rawdb.NewMemoryDatabase()
	javaRows := rawdb.NewMemoryDatabase()
	javaContracts := rawdb.NewMemoryDatabase()
	owner := tcommon.BytesToAddress(address(0x55))
	meta := &contractpb.SmartContract{
		ContractAddress: owner.Bytes(),
		OriginAddress:   owner.Bytes(),
		Version:         1,
	}
	writeStorageContract(t, gtron, meta)
	writeJavaProto(t, javaContracts, owner.Bytes(), meta)
	slot1 := tcommon.BytesToHash([]byte{1})
	rowKey := state.OptimizedStorageRowKey(owner, slot1, meta)
	rowVal := bytes.Repeat([]byte{0x22}, 32)
	if err := javaRows.Put(rowKey, rowVal); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, rowKey, rowVal); err != nil {
		t.Fatal(err)
	}
	slot2 := tcommon.BytesToHash([]byte{2})
	rowKey2 := state.OptimizedStorageRowKey(owner, slot2, meta)
	rowVal2 := bytes.Repeat([]byte{0x33}, 32)
	if err := javaRows.Put(rowKey2, rowVal2); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, rowKey2, rowVal2); err != nil {
		t.Fatal(err)
	}

	var stages []string
	c := &comparer{
		opts: Options{
			MaxDifferences:   10,
			StorageMode:      " full-index ",
			TmpDir:           t.TempDir(),
			ProgressInterval: time.Nanosecond,
			Progress: func(ev ProgressEvent) {
				if ev.Phase == "progress" && ev.Detail != "" {
					stages = append(stages, ev.Detail)
				}
			},
		},
		report: new(Report),
	}
	if err := c.compareStorageRows(gtron, javaRows, javaContracts); err != nil {
		t.Fatalf("compareStorageRows with padded full-index: %v", err)
	}
	if len(c.report.Stores) != 1 || c.report.Stores[0].Compared != 2 || c.report.Stores[0].Equal != 2 || c.report.Stores[0].Mismatches() != 0 {
		t.Fatalf("unexpected storage-row result: %+v", c.report.Stores)
	}
	ranFullIndex := false
	for _, stage := range stages {
		if strings.Contains(stage, "building gtron storage index") {
			ranFullIndex = true
			break
		}
	}
	if !ranFullIndex {
		t.Fatalf("padded \" full-index \" did not execute full-index path; observed progress stages = %v", stages)
	}
}

type failingBlockAncientReader struct {
	err error
}

func (r failingBlockAncientReader) Ancient(kind string, _ uint64) ([]byte, error) {
	if kind == rawdb.AncientBlocksTable {
		return nil, r.err
	}
	return nil, rawdb.ErrNotInAncient
}

func (r failingBlockAncientReader) AncientRange(string, uint64, uint64, uint64) ([][]byte, error) {
	return nil, r.err
}

func (r failingBlockAncientReader) AncientCount(string) (uint64, error) {
	return 100, nil
}

func (r failingBlockAncientReader) HasAncient(kind string, _ uint64) (bool, error) {
	if kind == rawdb.AncientBlocksTable {
		return true, nil
	}
	return false, nil
}

type targetedFailingKVStore struct {
	ethdb.KeyValueStore
	failHasKey    []byte
	failHasOnCall int
	hasCalls      int
	failGetKey    []byte
	failGetOnCall int
	getCalls      int
	err           error
}

func (f *targetedFailingKVStore) Has(key []byte) (bool, error) {
	if len(f.failHasKey) > 0 && bytes.Equal(key, f.failHasKey) {
		f.hasCalls++
		if f.hasCalls == f.failHasOnCall {
			return false, f.err
		}
	}
	return f.KeyValueStore.Has(key)
}

func (f *targetedFailingKVStore) Get(key []byte) ([]byte, error) {
	if len(f.failGetKey) > 0 && bytes.Equal(key, f.failGetKey) {
		f.getCalls++
		if f.getCalls == f.failGetOnCall {
			return nil, f.err
		}
	}
	return f.KeyValueStore.Get(key)
}

type failingDynPropIterKVStore struct {
	ethdb.KeyValueStore
	failOnCall int
	calls      int
	err        error
}

func (f *failingDynPropIterKVStore) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	if string(prefix) == "dp-" {
		f.calls++
		if f.failOnCall == 0 || f.calls == f.failOnCall {
			return failingIterator{err: f.err}
		}
	}
	return f.KeyValueStore.NewIterator(prefix, start)
}

type failingIterator struct {
	err error
}

func (f failingIterator) Next() bool    { return false }
func (f failingIterator) Error() error  { return f.err }
func (f failingIterator) Key() []byte   { return nil }
func (f failingIterator) Value() []byte { return nil }
func (f failingIterator) Release()      {}

type failingStateReadKVStore struct {
	ethdb.KeyValueStore
	failSysAcct   bool
	failForkStats bool
	err           error
}

func (f *failingStateReadKVStore) shouldFail(key []byte) bool {
	if f.failSysAcct {
		if id, ok := rawdb.ParseStateAccountLatestKey(key); ok && id == tcommon.SystemAccountAddress.AccountID() {
			return true
		}
	}
	if f.failForkStats {
		if id, _, dom, _, ok := rawdb.ParseStateKVLatestKeyNoCopy(key); ok &&
			id == tcommon.SystemAccountAddress.AccountID() && dom == kvdomains.SystemForkVote {
			return true
		}
	}
	return false
}

func (f *failingStateReadKVStore) Has(key []byte) (bool, error) {
	if f.shouldFail(key) {
		return false, f.err
	}
	return f.KeyValueStore.Has(key)
}

func (f *failingStateReadKVStore) Get(key []byte) ([]byte, error) {
	if f.shouldFail(key) {
		return nil, f.err
	}
	return f.KeyValueStore.Get(key)
}
