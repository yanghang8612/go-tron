package conformance

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
)

// buildRangeFixture delegates to BuildSyntheticRange so tests and the smoke-
// corpus generator share one code path.
func buildRangeFixture(t *testing.T, dir string, witnessBal int64) tcommon.Address {
	t.Helper()
	witnessHex := "41" + strings.Repeat("a", 40)
	err := BuildSyntheticRange(SyntheticRangeParams{
		Dir:        dir,
		Scenario:   "test",
		StartBlock: 100,
		BlockCount: 2,
		WitnessHex: witnessHex,
		WitnessBal: witnessBal,
		CapturedAt: "2026-04-17T00:00:00Z",
	})
	if err != nil {
		t.Fatal(err)
	}
	w, _ := ParseAddress(witnessHex)
	return w
}

func TestReplayRange_SyntheticPass(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)
	cfg := ReplayConfig{
		RangeName:       "test-pass",
		SeedPath:        filepath.Join(dir, "seed.json"),
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "divergence-allowlist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	}
	rep, err := ReplayRange(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Passed {
		t.Fatalf("expected pass, got report:\n%s", rep.String())
	}
	if len(rep.BlockResults) != 2 {
		t.Fatalf("want 2 block results, got %d", len(rep.BlockResults))
	}
	if rep.FirstFailure != nil {
		t.Fatalf("unexpected failure: %+v", rep.FirstFailure)
	}
}

func TestReplayRange_SyntheticDivergence_DifferentSeed(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// Rewrite seed with a different initial witness balance so the
	// post-state balance after block 100 differs → digest diverges.
	path := filepath.Join(dir, "seed.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var seed Seed
	if err := json.Unmarshal(raw, &seed); err != nil {
		t.Fatal(err)
	}
	seed.Accounts[0].Balance = 50_000 // was 1_000
	writeJSON(t, path, seed)

	cfg := ReplayConfig{
		RangeName:       "test-diverge",
		SeedPath:        path,
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "does-not-exist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	}
	rep, err := ReplayRange(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Passed {
		t.Fatal("expected failure")
	}
	if rep.FirstFailure == nil {
		t.Fatal("expected FirstFailure")
	}
	// Divergence must fire at the first block (100) since the balance gap
	// is present from the moment seed loads.
	if rep.FirstFailure.BlockNum != 100 {
		t.Fatalf("want failure at block 100, got %d", rep.FirstFailure.BlockNum)
	}
	// FieldDiffs must name the witness's balance field.
	found := false
	for _, d := range rep.FirstFailure.FieldDiffs {
		if strings.Contains(d.Field, "balance") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("no balance-related field diff: %+v", rep.FirstFailure.FieldDiffs)
	}
}

func TestReplayRange_AllowlistCovers(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// Same construction as the divergence test — different initial balance.
	path := filepath.Join(dir, "seed.json")
	raw, _ := os.ReadFile(path)
	var seed Seed
	_ = json.Unmarshal(raw, &seed)
	seed.Accounts[0].Balance = 50_000
	writeJSON(t, path, seed)

	// Determine the actual field name by computing the fields diffJSON
	// would emit for the witness account — safer than hardcoding.
	witnessHex := hex.EncodeToString(witness[:])

	// Broad allowlist: whitelist every account field, for both blocks.
	allowlistEntries := []AllowlistEntry{}
	for _, blk := range []uint64{100, 101} {
		for _, field := range []string{"balance", "createTime"} {
			allowlistEntries = append(allowlistEntries, AllowlistEntry{
				BlockNum: blk,
				Field:    "account:" + witnessHex + ":" + field,
				Reason:   "test",
			})
		}
	}
	writeJSON(t, filepath.Join(dir, "allowlist.json"), allowlistEntries)

	cfg := ReplayConfig{
		RangeName:       "test-allowlist",
		SeedPath:        path,
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "allowlist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	}
	rep, err := ReplayRange(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Passed {
		t.Fatalf("expected allowlist to cover divergence, got:\n%s", rep.String())
	}
	if rep.AllowlistHits == 0 {
		t.Fatal("expected allowlist hits > 0")
	}
}

func TestReplayRange_StaleAllowlist(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// Add an allowlist entry for a block/field that never diverges.
	writeJSON(t, filepath.Join(dir, "allowlist.json"), []AllowlistEntry{
		{BlockNum: 100, Field: "dp:does_not_exist", Reason: "test"},
	})
	cfg := ReplayConfig{
		RangeName:       "test-stale",
		SeedPath:        filepath.Join(dir, "seed.json"),
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "allowlist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	}
	rep, err := ReplayRange(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Passed {
		t.Fatalf("clean replay should still pass (allowlist unused), got:\n%s", rep.String())
	}
	if len(rep.StaleAllowlistEntries) != 1 {
		t.Fatalf("want 1 stale entry, got %d", len(rep.StaleAllowlistEntries))
	}
}

func TestReplayRange_OracleHeightMismatch(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// Rewrite oracle with wrong block numbers.
	path := filepath.Join(dir, "oracle.ndjson")
	rdr, _ := openOracleReader(path)
	var entries []OracleEntry
	for {
		e, err := rdr.Next()
		if err != nil {
			break
		}
		e.BlockNum += 10 // intentional mismatch
		entries = append(entries, e)
	}
	rdr.Close()
	if err := WriteOracle(path, entries); err != nil {
		t.Fatal(err)
	}

	cfg := ReplayConfig{
		RangeName:       "test-height",
		SeedPath:        filepath.Join(dir, "seed.json"),
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      path,
		AllowlistPath:   filepath.Join(dir, "does-not-exist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	}
	if _, err := ReplayRange(context.Background(), cfg); err == nil {
		t.Fatal("expected height-mismatch error")
	}
}

func TestReplayRange_TruncatedBlockStreamReturnsUnexpectedEOF(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// Truncate blocks.bin to a nonzero uvarint length prefix with zero payload bytes.
	var prefix [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(prefix[:], 64)
	blocksPath := filepath.Join(dir, "blocks.bin")
	if err := os.WriteFile(blocksPath, prefix[:n], 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := ReplayConfig{
		RangeName:       "test-truncated",
		SeedPath:        filepath.Join(dir, "seed.json"),
		BlocksPath:      blocksPath,
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "does-not-exist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	}
	_, err := ReplayRange(context.Background(), cfg)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected io.ErrUnexpectedEOF for truncated block payload, got %v", err)
	}
}

func TestReplayRange_FewerBlocksThanOracleAndEmptyRangeRejected(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// Read first block only and overwrite blocks.bin so 1 unread oracle entry remains.
	rdr, err := openBlocksReader(filepath.Join(dir, "blocks.bin"))
	if err != nil {
		t.Fatal(err)
	}
	firstBlk, err := rdr.Next()
	rdr.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteBlocks(filepath.Join(dir, "blocks-short.bin"), []*types.Block{firstBlk}); err != nil {
		t.Fatal(err)
	}

	cfg := ReplayConfig{
		RangeName:       "test-short-blocks",
		SeedPath:        filepath.Join(dir, "seed.json"),
		BlocksPath:      filepath.Join(dir, "blocks-short.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "does-not-exist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	}
	if _, err := ReplayRange(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "unread oracle entry") {
		t.Fatalf("expected unread oracle entry error, got %v", err)
	}

	// Empty blocks + empty oracle must also be rejected rather than reporting Passed:true.
	emptyBlocks := filepath.Join(dir, "empty-blocks.bin")
	emptyOracle := filepath.Join(dir, "empty-oracle.ndjson")
	if err := os.WriteFile(emptyBlocks, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(emptyOracle, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg.BlocksPath = emptyBlocks
	cfg.OraclePath = emptyOracle
	if _, err := ReplayRange(context.Background(), cfg); err == nil {
		t.Fatal("expected error for empty conformance range")
	}
}

func TestConformance_DynamicPropsHexSeedAndSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)
	_ = witness

	seedPath := filepath.Join(dir, "seed.json")
	raw, err := os.ReadFile(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	var seed Seed
	if err := json.Unmarshal(raw, &seed); err != nil {
		t.Fatal(err)
	}
	slotsVal := bytes.Repeat([]byte{0x01, 0x00}, 64)
	seed.DynamicPropsHex = map[string]string{
		"block_filled_slots": hex.EncodeToString(slotsVal),
		"custom_str_dp":      hex.EncodeToString([]byte("nile-marker")),
	}
	writeJSON(t, seedPath, seed)

	loaded, err := LoadSeed(seedPath)
	if err != nil {
		t.Fatalf("LoadSeed with DynamicPropsHex: %v", err)
	}
	if got, ok := loaded.DynProps.GetString("custom_str_dp"); !ok || got != "nile-marker" {
		t.Fatalf("custom_str_dp = (%q, %v), want (nile-marker, true)", got, ok)
	}
	digestBefore := DigestB(loaded.StateDB, loaded.DiskDB, loaded.Closure, loaded.DynProps)

	snap, err := DumpSnapshot(loaded, 100)
	if err != nil {
		t.Fatalf("DumpSnapshot: %v", err)
	}
	snapBytes, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	roundTripped, _, err := LoadSnapshot(bytes.NewReader(snapBytes))
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	digestAfter := DigestB(roundTripped.StateDB, roundTripped.DiskDB, roundTripped.Closure, roundTripped.DynProps)
	if digestBefore != digestAfter {
		t.Fatalf("DigestB changed across Snapshot round-trip with string DPs: before=%x after=%x", digestBefore, digestAfter)
	}

	// Invalid hex in DynamicPropsHex must fail LoadSeed cleanly.
	seed.DynamicPropsHex["bad"] = "zzzz"
	badPath := filepath.Join(dir, "bad-seed.json")
	writeJSON(t, badPath, seed)
	if _, err := LoadSeed(badPath); err == nil {
		t.Fatal("expected error on invalid DynamicPropsHex")
	}
}

func TestConformance_DiffCCatchesUnapprovedDPStrings(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// Mutate both an allowlisted int DP and an UNAPPROVED string DP in seed.
	seedPath := filepath.Join(dir, "seed.json")
	raw, _ := os.ReadFile(seedPath)
	var seed Seed
	_ = json.Unmarshal(raw, &seed)
	if seed.DynamicProps == nil {
		seed.DynamicProps = map[string]int64{}
	}
	seed.DynamicProps["energy_fee"] = 999
	seed.DynamicPropsHex = map[string]string{
		"custom_str_dp": hex.EncodeToString([]byte("rogue-value")),
	}
	writeJSON(t, seedPath, seed)

	// Allowlist ONLY dp:energy_fee; dpStrings:custom_str_dp is NOT allowlisted.
	writeJSON(t, filepath.Join(dir, "allowlist.json"), []AllowlistEntry{
		{BlockNum: 100, Field: "dp:energy_fee", Reason: "allow int dp only"},
		{BlockNum: 101, Field: "dp:energy_fee", Reason: "allow int dp only"},
	})

	rep, err := ReplayRange(context.Background(), ReplayConfig{
		RangeName:       "test-dpstrings-diff",
		SeedPath:        seedPath,
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "allowlist.json"),
		ActiveWitnesses: []tcommon.Address{witness},
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Passed {
		t.Fatal("allowlisted int DP masked an unapproved dpStrings divergence")
	}
	found := false
	for _, d := range rep.FirstFailure.FieldDiffs {
		if d.Field == "dpStrings:custom_str_dp" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected dpStrings:custom_str_dp in FieldDiffs, got %+v", rep.FirstFailure.FieldDiffs)
	}
}

func TestConformance_MultiAssetDigestBDeterministic(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)
	loaded, err := LoadSeed(filepath.Join(dir, "seed.json"))
	if err != nil {
		t.Fatal(err)
	}
	acc := loaded.StateDB.GetAccount(witness)
	pb := acc.Proto()
	pb.AssetV2 = map[string]int64{
		"1000001": 111,
		"1000002": 222,
		"1000003": 333,
		"1000004": 444,
		"1000005": 555,
		"1000006": 666,
	}
	pb.Asset = map[string]int64{
		"alpha": 10,
		"beta":  20,
		"gamma": 30,
		"delta": 40,
	}
	first := DigestB(loaded.StateDB, loaded.DiskDB, loaded.Closure, loaded.DynProps)
	firstSnap, err := DumpSnapshot(loaded, 100)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if got := DigestB(loaded.StateDB, loaded.DiskDB, loaded.Closure, loaded.DynProps); got != first {
			t.Fatalf("DigestB non-deterministic on iteration %d: got %x want %x", i, got, first)
		}
		snap, err := DumpSnapshot(loaded, 100)
		if err != nil {
			t.Fatal(err)
		}
		if snap.Accounts[0].AccountProto != firstSnap.Accounts[0].AccountProto {
			t.Fatalf("DumpSnapshot AccountProto non-deterministic on iteration %d", i)
		}
	}
}

func TestReplayRange_ForwardsNileGenesisHash(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	rep, err := ReplayRange(context.Background(), ReplayConfig{
		RangeName:       "test-nile-genesis",
		SeedPath:        filepath.Join(dir, "seed.json"),
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "does-not-exist.json"),
		GenesisHash:     params.NileGenesisHash,
		ActiveWitnesses: []tcommon.Address{witness},
	})
	if err != nil {
		t.Fatalf("ReplayRange with NileGenesisHash: %v", err)
	}
	if !rep.Passed {
		t.Fatalf("expected NileGenesisHash replay pass, got:\n%s", rep.String())
	}
	if len(rep.BlockResults) != 2 {
		t.Fatalf("want 2 blocks replayed, got %d", len(rep.BlockResults))
	}
}
