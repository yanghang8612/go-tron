package dbcompare

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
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

	// Identical bidirectional re-run hits checkpoint and preserves retained differences.
	rep2Hit, ev2Hit := runWithProgress(biOpts)
	if !loadedFromCheckpoint(ev2Hit, "contract") {
		t.Fatal("identical bidirectional re-run did not hit checkpoint")
	}
	if len(rep2Hit.Stores) != 1 || rep2Hit.Stores[0].MissingJava != 1 || len(rep2Hit.Differences) != 1 {
		t.Fatalf("cached bidirectional result = %+v diffs=%+v", rep2Hit.Stores, rep2Hit.Differences)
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
