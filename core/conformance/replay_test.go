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
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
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

	// Binary non-UTF-8 DPs (0xff vs 0xfe) must NEVER collapse to \ufffd in DigestC
	// and be masked by an allowlisted integer DP.
	t.Run("binary_non_utf8_dp_not_masked_by_allowlist", func(t *testing.T) {
		bDir := t.TempDir()
		bWitnessHex := "41" + strings.Repeat("b", 40)
		bWitness, err := ParseAddress(bWitnessHex)
		if err != nil {
			t.Fatal(err)
		}
		origSeed := Seed{
			Schema:       SchemaVersion,
			StartHeight:  100,
			DynamicProps: map[string]int64{"witness_pay_per_block": 32_000_000, "energy_fee": 100},
			DynamicPropsHex: map[string]string{
				"raw_bitmap": "ff",
			},
			Accounts:         []SeedAccount{{Address: bWitnessHex, Balance: 1000, AccountType: 0}},
			ClosureAddresses: []string{bWitnessHex},
		}
		origSeedPath := filepath.Join(bDir, "seed.json")
		writeJSON(t, origSeedPath, origSeed)
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         100,
					Timestamp:      300_000,
					WitnessAddress: bWitness[:],
				},
			},
		})
		blocksPath := filepath.Join(bDir, "blocks.bin")
		if err := WriteBlocks(blocksPath, []*types.Block{blk}); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadSeed(origSeedPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := core.ProcessBlock(loaded.StateDB, loaded.DynProps, blk, loaded.DiskDB,
			[]tcommon.Address{bWitness}, 0, false); err != nil {
			t.Fatal(err)
		}
		d := DigestB(loaded.StateDB, loaded.DiskDB, loaded.Closure, loaded.DynProps)
		oraclePath := filepath.Join(bDir, "oracle.ndjson")
		if err := WriteOracle(oraclePath, []OracleEntry{{
			BlockNum: 100,
			DigestB:  hex.EncodeToString(d[:]),
			DiagC:    DigestC(loaded.StateDB, loaded.DiskDB, loaded.Closure, loaded.DynProps),
		}}); err != nil {
			t.Fatal(err)
		}

		// Replay seed mutates BOTH allowlisted int DP (energy_fee) AND binary raw_bitmap (0xff -> 0xfe).
		origSeed.DynamicProps["energy_fee"] = 420
		origSeed.DynamicPropsHex["raw_bitmap"] = "fe"
		writeJSON(t, origSeedPath, origSeed)
		allowPath := filepath.Join(bDir, "allowlist.json")
		writeJSON(t, allowPath, []AllowlistEntry{{BlockNum: 100, Field: "dp:energy_fee", Reason: "allow int dp only"}})

		rep, err := ReplayRange(context.Background(), ReplayConfig{
			RangeName:       "test-binary-dp",
			SeedPath:        origSeedPath,
			BlocksPath:      blocksPath,
			OraclePath:      oraclePath,
			AllowlistPath:   allowPath,
			ActiveWitnesses: []tcommon.Address{bWitness},
		})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Passed {
			t.Fatal("allowlisted int DP masked binary 0xff->0xfe dpStrings divergence")
		}
		var sawBitmap bool
		for _, fd := range rep.FirstFailure.FieldDiffs {
			if fd.Field == "dpStrings:raw_bitmap" {
				sawBitmap = true
				if fd.Got != `"hex:fe"` || fd.Want != `"hex:ff"` {
					t.Fatalf("dpStrings:raw_bitmap diff = (got=%s want=%s), want (\"hex:fe\", \"hex:ff\")", fd.Got, fd.Want)
				}
			}
		}
		if !sawBitmap {
			t.Fatalf("expected dpStrings:raw_bitmap in FieldDiffs, got %+v", rep.FirstFailure.FieldDiffs)
		}
		// Injectivity check: raw byte 0xff vs literal ASCII "hex:ff" must produce distinct encodings.
		if a, b := encodeDiagnosticDPString("k", "\xff"), encodeDiagnosticDPString("k", "hex:ff"); a == b {
			t.Fatalf("encodeDiagnosticDPString collision between raw 0xff and literal \"hex:ff\": both %q", a)
		}
	})

	// Strict fail-closed dpStrings comparison (CHAIN-17): diffC must NEVER
	// heuristically equate "hex:<...>" reversible encodings with U+FFFD strings
	// (valid UTF-8 replacement characters or legacy lossy oracle strings).
	t.Run("dpStrings_fail_closed_strict_comparison", func(t *testing.T) {
		legacyFFJSON, err := json.Marshal(string([]byte{0xff}))
		if err != nil {
			t.Fatal(err)
		}
		var legacyFFStr string
		if err := json.Unmarshal(legacyFFJSON, &legacyFFStr); err != nil {
			t.Fatal(err)
		}
		if legacyFFStr != "\ufffd" {
			t.Fatalf("precondition: expected lossy 0xff string to be U+FFFD, got %q", legacyFFStr)
		}

		makeDiag := func(dpEnergy int64, dpVal string) json.RawMessage {
			raw, err := json.Marshal(map[string]any{
				"accounts":  map[string]any{},
				"dp":        map[string]int64{"energy_fee": dpEnergy},
				"dpStrings": map[string]string{"raw_bitmap": dpVal},
			})
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}

		cases := []struct {
			name string
			got  string
			want string
		}{
			{"hex_ff_vs_valid_utf8_fffd", "hex:ff", "\ufffd"},
			{"valid_utf8_fffd_vs_hex_ff", "\ufffd", "hex:ff"},
			{"hex_fe_vs_legacy_lossy_ff", "hex:fe", legacyFFStr},
			{"hex_ff_vs_hex_fe", "hex:ff", "hex:fe"},
			{"malformed_hex_zz_vs_fffd", "hex:zz", "\ufffd"},
			{"literal_hex_prefix_vs_raw_ff", encodeDiagnosticDPString("raw_bitmap", "hex:ff"), encodeDiagnosticDPString("raw_bitmap", "\xff")},
			{"raw_ff_vs_literal_hex_prefix", encodeDiagnosticDPString("raw_bitmap", "\xff"), encodeDiagnosticDPString("raw_bitmap", "hex:ff")},
		}
		for _, tc := range cases {
			diffs := diffC(makeDiag(100, tc.got), makeDiag(100, tc.want))
			if len(diffs) != 1 || diffs[0].Field != "dpStrings:raw_bitmap" {
				t.Fatalf("%s: diffC(%q, %q) = %+v, want single dpStrings:raw_bitmap diff", tc.name, tc.got, tc.want, diffs)
			}
		}

		// End-to-end ReplayRange: build an exact oracle for energy_fee=100 and
		// raw_bitmap=0xff serialized as legacy lossy U+FFFD, then replay with
		// energy_fee=420 (allowlisted) and raw_bitmap=0xfe. Only those two
		// fields differ, so any U+FFFD fallback would silently report Passed=true;
		// fail-closed diffC MUST fail with unhandled dpStrings:raw_bitmap.
		mixDir := t.TempDir()
		mixWitnessHex := "41" + strings.Repeat("d", 40)
		mixWitness, err := ParseAddress(mixWitnessHex)
		if err != nil {
			t.Fatal(err)
		}
		mixSeed := Seed{
			Schema:       SchemaVersion,
			StartHeight:  100,
			DynamicProps: map[string]int64{"witness_pay_per_block": 32_000_000, "energy_fee": 100},
			DynamicPropsHex: map[string]string{
				"active_default_operations": hex.EncodeToString([]byte("ops")),
				"available_contract_type":   hex.EncodeToString([]byte("types")),
				"raw_bitmap":                "ff",
			},
			Accounts:         []SeedAccount{{Address: mixWitnessHex, Balance: 1000, AccountType: 0}},
			ClosureAddresses: []string{mixWitnessHex},
		}
		mixSeedPath := filepath.Join(mixDir, "seed.json")
		writeJSON(t, mixSeedPath, mixSeed)

		mixBlk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: 300_000, WitnessAddress: mixWitness[:]},
			},
		})
		mixLoaded, err := LoadSeed(mixSeedPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := core.ProcessBlock(mixLoaded.StateDB, mixLoaded.DynProps, mixBlk, mixLoaded.DiskDB,
			[]tcommon.Address{mixWitness}, 0, false); err != nil {
			t.Fatal(err)
		}
		origDigestB := DigestB(mixLoaded.StateDB, mixLoaded.DiskDB, mixLoaded.Closure, mixLoaded.DynProps)
		origDiagC := DigestC(mixLoaded.StateDB, mixLoaded.DiskDB, mixLoaded.Closure, mixLoaded.DynProps)
		var diagObj map[string]json.RawMessage
		if err := json.Unmarshal(origDiagC, &diagObj); err != nil {
			t.Fatal(err)
		}
		// Omit dpStringsEncoding so this fixture genuinely exercises an unversioned legacy oracle.
		delete(diagObj, "dpStringsEncoding")
		var dpStrs map[string]string
		if err := json.Unmarshal(diagObj["dpStrings"], &dpStrs); err != nil {
			t.Fatal(err)
		}
		dpStrs["raw_bitmap"] = legacyFFStr // legacy lossy oracle encoding of 0xff
		dpStrsRaw, err := json.Marshal(dpStrs)
		if err != nil {
			t.Fatal(err)
		}
		diagObj["dpStrings"] = dpStrsRaw
		legacyDiag, err := json.Marshal(diagObj)
		if err != nil {
			t.Fatal(err)
		}
		// Now mutate replay seed: energy_fee=420 (allowlisted) + raw_bitmap=0xfe.
		mixSeed.DynamicProps["energy_fee"] = 420
		mixSeed.DynamicPropsHex["raw_bitmap"] = "fe"
		writeJSON(t, mixSeedPath, mixSeed)

		mixBlocksPath := filepath.Join(mixDir, "blocks.bin")
		if err := WriteBlocks(mixBlocksPath, []*types.Block{mixBlk}); err != nil {
			t.Fatal(err)
		}
		mixOraclePath := filepath.Join(mixDir, "oracle.ndjson")
		if err := WriteOracle(mixOraclePath, []OracleEntry{{
			BlockNum: 100,
			DigestB:  hex.EncodeToString(origDigestB[:]),
			DiagC:    legacyDiag,
		}}); err != nil {
			t.Fatal(err)
		}
		mixAllowPath := filepath.Join(mixDir, "allowlist.json")
		writeJSON(t, mixAllowPath, []AllowlistEntry{{BlockNum: 100, Field: "dp:energy_fee", Reason: "allow int dp only"}})

		rep, err := ReplayRange(context.Background(), ReplayConfig{
			RangeName:       "test-fail-closed-mixed-legacy-dp",
			SeedPath:        mixSeedPath,
			BlocksPath:      mixBlocksPath,
			OraclePath:      mixOraclePath,
			AllowlistPath:   mixAllowPath,
			ActiveWitnesses: []tcommon.Address{mixWitness},
		})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Passed {
			t.Fatal("ReplayRange silently passed mixed allowlisted dp:energy_fee + legacy U+FFFD binary DP mismatch")
		}
		if len(rep.FirstFailure.FieldDiffs) != 1 || rep.FirstFailure.FieldDiffs[0].Field != "dpStrings:raw_bitmap" {
			t.Fatalf("expected sole unhandled dpStrings:raw_bitmap diff, got %+v", rep.FirstFailure.FieldDiffs)
		}

		// Cross-version fail-closed comparison (CHAIN-17 P2-1):
		// An unversioned legacy oracle storing literal ASCII "hex:ff" (6865783a6666)
		// serializes identically to reversible-hex-v1 encoding of raw byte 0xff
		// ("hex:ff"). With dp:energy_fee allowlisted, diffC MUST detect the encoding
		// version mismatch and fail closed on dpStrings:raw_bitmap (and likewise for
		// cross-version U+FFFD or unknown encoding versions), while plain ASCII stays equal.
		makeVersionedDiag := func(enc string, dpStrings map[string]string) json.RawMessage {
			m := map[string]any{
				"accounts":  map[string]any{},
				"dp":        map[string]int64{"energy_fee": 100},
				"dpStrings": dpStrings,
			}
			if enc != "" {
				m["dpStringsEncoding"] = enc
			}
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
		if diffs := diffC(
			makeVersionedDiag(dpStringsEncodingVersion, map[string]string{"raw_bitmap": "hex:ff", "plain": "ok"}),
			makeVersionedDiag("", map[string]string{"raw_bitmap": "hex:ff", "plain": "ok"}),
		); len(diffs) != 1 || diffs[0].Field != "dpStrings:raw_bitmap" {
			t.Fatalf("cross-version hex:ff vs legacy literal hex:ff = %+v, want sole dpStrings:raw_bitmap diff", diffs)
		}
		if diffs := diffC(
			makeVersionedDiag("", map[string]string{"raw_bitmap": "hex:ff", "plain": "ok"}),
			makeVersionedDiag(dpStringsEncodingVersion, map[string]string{"raw_bitmap": "hex:ff", "plain": "ok"}),
		); len(diffs) != 1 || diffs[0].Field != "dpStrings:raw_bitmap" {
			t.Fatalf("cross-version legacy literal hex:ff vs hex:ff = %+v, want sole dpStrings:raw_bitmap diff", diffs)
		}
		if diffs := diffC(
			makeVersionedDiag(dpStringsEncodingVersion, map[string]string{"raw_bitmap": "\ufffd", "plain": "ok"}),
			makeVersionedDiag("", map[string]string{"raw_bitmap": "\ufffd", "plain": "ok"}),
		); len(diffs) != 1 || diffs[0].Field != "dpStrings:raw_bitmap" {
			t.Fatalf("cross-version valid U+FFFD vs legacy lossy U+FFFD = %+v, want sole dpStrings:raw_bitmap diff", diffs)
		}
		if diffs := diffC(
			makeVersionedDiag(dpStringsEncodingVersion, map[string]string{"plain": "ok"}),
			makeVersionedDiag("future-v2", map[string]string{"plain": "ok"}),
		); len(diffs) != 2 || diffs[0].Field != "dpStrings:plain" || diffs[1].Field != "dpStringsEncoding" {
			t.Fatalf("unknown encoding version must fail closed with dpStringsEncoding + keys, got %+v", diffs)
		}

		// Malformed dpStringsEncoding (null, "", numbers, objects, arrays, booleans)
		// and mismatched unknown versions MUST emit a top-level dpStringsEncoding
		// diff even when dpStrings is completely empty; null dpStrings map values
		// across versions must also fail closed.
		makeRawEncodingDiag := func(encRaw json.RawMessage, dpStringsRaw json.RawMessage) json.RawMessage {
			m := map[string]json.RawMessage{
				"accounts":  json.RawMessage(`{}`),
				"dp":        json.RawMessage(`{"energy_fee":100}`),
				"dpStrings": dpStringsRaw,
			}
			if len(encRaw) > 0 {
				m["dpStringsEncoding"] = encRaw
			}
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
		validEnc := json.RawMessage(`"` + dpStringsEncodingVersion + `"`)
		for _, tc := range []struct {
			name   string
			badEnc json.RawMessage
		}{
			{"null_encoding", json.RawMessage(`null`)},
			{"empty_string_encoding", json.RawMessage(`""`)},
			{"number_encoding", json.RawMessage(`123`)},
			{"object_encoding", json.RawMessage(`{}`)},
			{"array_encoding", json.RawMessage(`[]`)},
			{"bool_encoding", json.RawMessage(`true`)},
			{"unknown_string_encoding", json.RawMessage(`"future-v2"`)},
		} {
			// Must emit dpStringsEncoding diff even with empty dpStrings `{}`!
			diffs := diffC(
				makeRawEncodingDiag(validEnc, json.RawMessage(`{}`)),
				makeRawEncodingDiag(tc.badEnc, json.RawMessage(`{}`)),
			)
			if len(diffs) != 1 || diffs[0].Field != "dpStringsEncoding" {
				t.Fatalf("%s (empty dpStrings): diffC = %+v, want sole dpStringsEncoding diff", tc.name, diffs)
			}
			// Reverse direction must also fail closed.
			revDiffs := diffC(
				makeRawEncodingDiag(tc.badEnc, json.RawMessage(`{}`)),
				makeRawEncodingDiag(validEnc, json.RawMessage(`{}`)),
			)
			if len(revDiffs) != 1 || revDiffs[0].Field != "dpStringsEncoding" {
				t.Fatalf("%s reverse (empty dpStrings): diffC = %+v, want sole dpStringsEncoding diff", tc.name, revDiffs)
			}
		}
		// Both sides malformed ("dpStringsEncoding": null) must still fail closed.
		if diffs := diffC(
			makeRawEncodingDiag(json.RawMessage(`null`), json.RawMessage(`{}`)),
			makeRawEncodingDiag(json.RawMessage(`null`), json.RawMessage(`{}`)),
		); len(diffs) != 1 || diffs[0].Field != "dpStringsEncoding" {
			t.Fatalf("both-null dpStringsEncoding = %+v, want sole dpStringsEncoding diff", diffs)
		}
		// Null value inside dpStrings across versions must fail closed (both directions).
		for _, pair := range [][2]json.RawMessage{
			{validEnc, nil},
			{nil, validEnc},
		} {
			diffs := diffC(
				makeRawEncodingDiag(pair[0], json.RawMessage(`{"k":null,"plain":"ok"}`)),
				makeRawEncodingDiag(pair[1], json.RawMessage(`{"k":null,"plain":"ok"}`)),
			)
			if len(diffs) != 1 || diffs[0].Field != "dpStrings:k" {
				t.Fatalf("cross-version null dpStrings value = %+v, want sole dpStrings:k diff", diffs)
			}
		}

		// End-to-end ReplayRange regression: unversioned legacy oracle storing
		// literal ASCII "hex:ff" (bytes 6865783a6666) + energy_fee=100 replayed
		// with raw byte 0xff + allowlisted energy_fee=420 MUST fail closed.
		litDir := t.TempDir()
		litSeed := Seed{
			Schema:       SchemaVersion,
			StartHeight:  100,
			DynamicProps: map[string]int64{"witness_pay_per_block": 32_000_000, "energy_fee": 100},
			DynamicPropsHex: map[string]string{
				"active_default_operations": hex.EncodeToString([]byte("ops")),
				"available_contract_type":   hex.EncodeToString([]byte("types")),
				"raw_bitmap":                hex.EncodeToString([]byte("hex:ff")),
			},
			Accounts:         []SeedAccount{{Address: mixWitnessHex, Balance: 1000, AccountType: 0}},
			ClosureAddresses: []string{mixWitnessHex},
		}
		litSeedPath := filepath.Join(litDir, "seed.json")
		writeJSON(t, litSeedPath, litSeed)
		litLoaded, err := LoadSeed(litSeedPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := core.ProcessBlock(litLoaded.StateDB, litLoaded.DynProps, mixBlk, litLoaded.DiskDB,
			[]tcommon.Address{mixWitness}, 0, false); err != nil {
			t.Fatal(err)
		}
		litDigestB := DigestB(litLoaded.StateDB, litLoaded.DiskDB, litLoaded.Closure, litLoaded.DynProps)
		litDiagC := DigestC(litLoaded.StateDB, litLoaded.DiskDB, litLoaded.Closure, litLoaded.DynProps)
		var legacyLitObj map[string]json.RawMessage
		if err := json.Unmarshal(litDiagC, &legacyLitObj); err != nil {
			t.Fatal(err)
		}
		// Simulate unversioned legacy oracle: omit dpStringsEncoding and store literal "hex:ff".
		delete(legacyLitObj, "dpStringsEncoding")
		var litDPStrs map[string]string
		if err := json.Unmarshal(legacyLitObj["dpStrings"], &litDPStrs); err != nil {
			t.Fatal(err)
		}
		litDPStrs["raw_bitmap"] = "hex:ff"
		litDPStrsRaw, err := json.Marshal(litDPStrs)
		if err != nil {
			t.Fatal(err)
		}
		legacyLitObj["dpStrings"] = litDPStrsRaw
		legacyLitDiag, err := json.Marshal(legacyLitObj)
		if err != nil {
			t.Fatal(err)
		}

		// Replay seed mutates energy_fee=420 (allowlisted) AND raw_bitmap=0xff
		// (which reversible-hex-v1 serializes as "hex:ff").
		litSeed.DynamicProps["energy_fee"] = 420
		litSeed.DynamicPropsHex["raw_bitmap"] = "ff"
		writeJSON(t, litSeedPath, litSeed)

		litBlocksPath := filepath.Join(litDir, "blocks.bin")
		if err := WriteBlocks(litBlocksPath, []*types.Block{mixBlk}); err != nil {
			t.Fatal(err)
		}
		litOraclePath := filepath.Join(litDir, "oracle.ndjson")
		if err := WriteOracle(litOraclePath, []OracleEntry{{
			BlockNum: 100,
			DigestB:  hex.EncodeToString(litDigestB[:]),
			DiagC:    legacyLitDiag,
		}}); err != nil {
			t.Fatal(err)
		}
		litAllowPath := filepath.Join(litDir, "allowlist.json")
		writeJSON(t, litAllowPath, []AllowlistEntry{{BlockNum: 100, Field: "dp:energy_fee", Reason: "allow int dp only"}})

		litRep, err := ReplayRange(context.Background(), ReplayConfig{
			RangeName:       "test-fail-closed-legacy-literal-hex-prefix",
			SeedPath:        litSeedPath,
			BlocksPath:      litBlocksPath,
			OraclePath:      litOraclePath,
			AllowlistPath:   litAllowPath,
			ActiveWitnesses: []tcommon.Address{mixWitness},
		})
		if err != nil {
			t.Fatal(err)
		}
		if litRep.Passed {
			t.Fatal("ReplayRange silently passed mixed allowlisted dp:energy_fee + legacy literal \"hex:ff\" vs raw 0xff")
		}
		if len(litRep.FirstFailure.FieldDiffs) != 1 || litRep.FirstFailure.FieldDiffs[0].Field != "dpStrings:raw_bitmap" {
			t.Fatalf("expected sole unhandled dpStrings:raw_bitmap diff, got %+v", litRep.FirstFailure.FieldDiffs)
		}

		// End-to-end ReplayRange regression: malformed "dpStringsEncoding": null
		// combined with allowlisted dp:energy_fee MUST fail closed with
		// dpStringsEncoding even when ALL dpStrings values are identical plain
		// printable ASCII (testing the null marker independently of any binary
		// or hex:-prefix ambiguity).
		printDir := t.TempDir()
		printSeed := Seed{
			Schema:       SchemaVersion,
			StartHeight:  100,
			DynamicProps: map[string]int64{"witness_pay_per_block": 32_000_000, "energy_fee": 100},
			DynamicPropsHex: map[string]string{
				"active_default_operations": hex.EncodeToString([]byte("ops")),
				"available_contract_type":   hex.EncodeToString([]byte("types")),
				"raw_bitmap":                hex.EncodeToString([]byte("ok")),
			},
			Accounts:         []SeedAccount{{Address: mixWitnessHex, Balance: 1000, AccountType: 0}},
			ClosureAddresses: []string{mixWitnessHex},
		}
		printSeedPath := filepath.Join(printDir, "seed.json")
		writeJSON(t, printSeedPath, printSeed)
		printLoaded, err := LoadSeed(printSeedPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := core.ProcessBlock(printLoaded.StateDB, printLoaded.DynProps, mixBlk, printLoaded.DiskDB,
			[]tcommon.Address{mixWitness}, 0, false); err != nil {
			t.Fatal(err)
		}
		printDigestB := DigestB(printLoaded.StateDB, printLoaded.DiskDB, printLoaded.Closure, printLoaded.DynProps)
		printDiagC := DigestC(printLoaded.StateDB, printLoaded.DiskDB, printLoaded.Closure, printLoaded.DynProps)
		var nullEncObj map[string]json.RawMessage
		if err := json.Unmarshal(printDiagC, &nullEncObj); err != nil {
			t.Fatal(err)
		}
		nullEncObj["dpStringsEncoding"] = json.RawMessage(`null`)
		nullEncDiag, err := json.Marshal(nullEncObj)
		if err != nil {
			t.Fatal(err)
		}
		// Replay seed mutates ONLY allowlisted dp:energy_fee (all dpStrings remain identical printable ASCII).
		printSeed.DynamicProps["energy_fee"] = 420
		writeJSON(t, printSeedPath, printSeed)
		printBlocksPath := filepath.Join(printDir, "blocks.bin")
		if err := WriteBlocks(printBlocksPath, []*types.Block{mixBlk}); err != nil {
			t.Fatal(err)
		}
		nullOraclePath := filepath.Join(printDir, "oracle_null_enc.ndjson")
		if err := WriteOracle(nullOraclePath, []OracleEntry{{
			BlockNum: 100,
			DigestB:  hex.EncodeToString(printDigestB[:]),
			DiagC:    nullEncDiag,
		}}); err != nil {
			t.Fatal(err)
		}
		printAllowPath := filepath.Join(printDir, "allowlist.json")
		writeJSON(t, printAllowPath, []AllowlistEntry{{BlockNum: 100, Field: "dp:energy_fee", Reason: "allow int dp only"}})

		nullRep, err := ReplayRange(context.Background(), ReplayConfig{
			RangeName:       "test-fail-closed-null-encoding-all-printable",
			SeedPath:        printSeedPath,
			BlocksPath:      printBlocksPath,
			OraclePath:      nullOraclePath,
			AllowlistPath:   printAllowPath,
			ActiveWitnesses: []tcommon.Address{mixWitness},
		})
		if err != nil {
			t.Fatal(err)
		}
		if nullRep.Passed {
			t.Fatal("ReplayRange silently passed malformed \"dpStringsEncoding\": null with all-printable dpStrings and allowlisted dp:energy_fee")
		}
		var sawEncDiff bool
		for _, fd := range nullRep.FirstFailure.FieldDiffs {
			if fd.Field == "dpStringsEncoding" {
				sawEncDiff = true
			}
		}
		if !sawEncDiff {
			t.Fatalf("expected unhandled dpStringsEncoding diff for null encoding, got %+v", nullRep.FirstFailure.FieldDiffs)
		}
	})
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

// TestReplayRange_ForwardsNileGenesisHash verifies CHAIN-17: ReplayConfig.GenesisHash
// actually drives genesis-dependent protocol behavior inside ProcessBlock (here TVM
// CHAINID deployed as runtime bytecode). Replaying a Nile-generated oracle with
// NileGenesisHash passes, while MainnetGenesisHash and empty GenesisHash (negative
// controls) diverge on the deployed contract's codeHash.
func TestReplayRange_ForwardsNileGenesisHash(t *testing.T) {
	dir := t.TempDir()
	witnessHex := "41" + strings.Repeat("a", 40)
	callerHex := "41" + strings.Repeat("c", 40)
	witness, err := ParseAddress(witnessHex)
	if err != nil {
		t.Fatal(err)
	}
	caller, err := ParseAddress(callerHex)
	if err != nil {
		t.Fatal(err)
	}

	// Constructor initcode: CHAINID (0x46); PUSH1 0; MSTORE; PUSH1 32; PUSH1 0; RETURN.
	// Stores CHAINID (derived from evm.GenesisHash) as the 32-byte deployed runtime bytecode!
	initCode := []byte{0x46, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
	createContract := &contractpb.CreateSmartContract{
		OwnerAddress: caller[:],
		NewContract: &contractpb.SmartContract{
			OriginAddress:              caller[:],
			Bytecode:                   initCode,
			ConsumeUserResourcePercent: 100,
		},
	}
	param, err := anypb.New(createContract)
	if err != nil {
		t.Fatal(err)
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  300_000,
			Expiration: 360_000,
			FeeLimit:   100_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_CreateSmartContract,
				Parameter: param,
			}},
		},
		Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	})
	// Deterministic TRON CreateSmartContract address: Keccak256(txHash || caller)[12:].
	txHash := tx.Hash()
	addrIn := append(append([]byte(nil), txHash[:]...), caller[:]...)
	addrHash := tcommon.Keccak256(addrIn)
	var contractAddr tcommon.Address
	contractAddr[0] = caller[0]
	copy(contractAddr[1:], addrHash[12:])
	contractHex := hex.EncodeToString(contractAddr[:])

	seed := Seed{
		Schema:      SchemaVersion,
		StartHeight: 100,
		DynamicProps: map[string]int64{
			"witness_pay_per_block":       32_000_000,
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
			"allow_tvm_solidity059":       1,
			"allow_tvm_istanbul":          1,
			"allow_tvm_compatible_evm":    1,
			"energy_fee":                  100,
			"transaction_fee":             1000,
			"total_energy_current_limit":  90_000_000_000,
			"total_energy_limit":          90_000_000_000,
			"total_net_limit":             43_200_000_000,
			"free_net_limit":              1_000_000,
			"next_maintenance_time":       1<<62 - 1,
		},
		Accounts: []SeedAccount{
			{Address: witnessHex, Balance: 100_000_000, AccountType: 0},
			{Address: callerHex, Balance: 1_000_000_000, AccountType: 0},
		},
		ClosureAddresses: []string{witnessHex, callerHex, contractHex},
	}
	seedPath := filepath.Join(dir, "seed.json")
	writeJSON(t, seedPath, seed)

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         100,
				Timestamp:      300_000,
				WitnessAddress: witness[:],
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})
	blocksPath := filepath.Join(dir, "blocks.bin")
	if err := WriteBlocks(blocksPath, []*types.Block{blk}); err != nil {
		t.Fatal(err)
	}

	// Capture oracle with NileGenesisHash.
	loaded, err := LoadSeed(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.ProcessBlock(loaded.StateDB, loaded.DynProps, blk, loaded.DiskDB,
		[]tcommon.Address{witness}, 0, false, params.NileGenesisHash); err != nil {
		t.Fatalf("ProcessBlock(Nile): %v", err)
	}
	nileCode := loaded.StateDB.GetCode(contractAddr)
	if len(nileCode) != 32 || !bytes.Equal(nileCode[28:], params.NileGenesisHash[28:]) {
		t.Fatalf("expected Nile CHAINID runtime code ending with %x, got %x", params.NileGenesisHash[28:], nileCode)
	}
	d := DigestB(loaded.StateDB, loaded.DiskDB, loaded.Closure, loaded.DynProps)
	oraclePath := filepath.Join(dir, "oracle.ndjson")
	if err := WriteOracle(oraclePath, []OracleEntry{{
		BlockNum: 100,
		DigestB:  hex.EncodeToString(d[:]),
		DiagC:    DigestC(loaded.StateDB, loaded.DiskDB, loaded.Closure, loaded.DynProps),
	}}); err != nil {
		t.Fatal(err)
	}

	// Positive case: ReplayRange with NileGenesisHash passes.
	repNile, err := ReplayRange(context.Background(), ReplayConfig{
		RangeName:       "test-nile-genesis",
		SeedPath:        seedPath,
		BlocksPath:      blocksPath,
		OraclePath:      oraclePath,
		AllowlistPath:   filepath.Join(dir, "does-not-exist.json"),
		GenesisHash:     params.NileGenesisHash,
		ActiveWitnesses: []tcommon.Address{witness},
	})
	if err != nil {
		t.Fatalf("ReplayRange(Nile): %v", err)
	}
	if !repNile.Passed {
		t.Fatalf("expected NileGenesisHash replay pass, got:\n%s", repNile.String())
	}

	// Negative controls: MainnetGenesisHash and empty GenesisHash MUST diverge on codeHash.
	for _, tc := range []struct {
		name string
		hash tcommon.Hash
	}{
		{"mainnet_negative_control", params.MainnetGenesisHash},
		{"omitted_genesis_negative_control", tcommon.Hash{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rep, err := ReplayRange(context.Background(), ReplayConfig{
				RangeName:       tc.name,
				SeedPath:        seedPath,
				BlocksPath:      blocksPath,
				OraclePath:      oraclePath,
				AllowlistPath:   filepath.Join(dir, "does-not-exist.json"),
				GenesisHash:     tc.hash,
				ActiveWitnesses: []tcommon.Address{witness},
			})
			if err != nil {
				t.Fatalf("ReplayRange(%s): %v", tc.name, err)
			}
			if rep.Passed {
				t.Fatalf("%s unexpectedly matched Nile CHAINID oracle (GenesisHash forwarding not exercised)", tc.name)
			}
			wantField := "account:" + contractHex + ":codeHash"
			found := false
			for _, fd := range rep.FirstFailure.FieldDiffs {
				if fd.Field == wantField {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("%s expected divergence on %s, got %+v", tc.name, wantField, rep.FirstFailure.FieldDiffs)
			}
		})
	}
}

func TestReplayRange_RejectsTruncatedEndBlockAndExposesAllowanceInDigestC(t *testing.T) {
	dir := t.TempDir()
	witness := buildRangeFixture(t, dir, 1000)

	// 1. Fixture has blocks [100, 101]; demanding EndBlock=102 must fail closed on truncation.
	_, err := ReplayRange(context.Background(), ReplayConfig{
		RangeName:       "test-truncated",
		SeedPath:        filepath.Join(dir, "seed.json"),
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   filepath.Join(dir, "divergence-allowlist.json"),
		StartBlock:      100,
		EndBlock:        102,
		ActiveWitnesses: []tcommon.Address{witness},
	})
	if err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("expected truncated stream error for EndBlock=102, got %v", err)
	}

	// 2. Allowlisting balance MUST NOT mask a simultaneous Allowance divergence in DigestB/DigestC.
	seedPath := filepath.Join(dir, "seed.json")
	rawSeed, err := os.ReadFile(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	var seed Seed
	if err := json.Unmarshal(rawSeed, &seed); err != nil {
		t.Fatal(err)
	}
	seed.Accounts[0].Balance = 50_000
	accPB := &corepb.Account{
		Address:   witness.Bytes(),
		Balance:   50_000,
		Allowance: 777_000,
	}
	rawPB, err := proto.Marshal(accPB)
	if err != nil {
		t.Fatal(err)
	}
	rawJSON, _ := json.Marshal(rawPB)
	seed.Accounts[0].Raw = rawJSON
	writeJSON(t, seedPath, seed)

	allowPath := filepath.Join(dir, "allow-balance-only.json")
	witnessHex := hex.EncodeToString(witness[:])
	writeJSON(t, allowPath, []AllowlistEntry{{
		BlockNum:      100,
		Field:         "account:" + witnessHex + ":balance",
		Reason:        "test allowlisted balance",
		TrackingIssue: "TEST-1",
	}})

	rep, err := ReplayRange(context.Background(), ReplayConfig{
		RangeName:       "test-unmasked-allowance",
		SeedPath:        seedPath,
		BlocksPath:      filepath.Join(dir, "blocks.bin"),
		OraclePath:      filepath.Join(dir, "oracle.ndjson"),
		AllowlistPath:   allowPath,
		StartBlock:      100,
		EndBlock:        101,
		ActiveWitnesses: []tcommon.Address{witness},
	})
	if err != nil {
		t.Fatalf("ReplayRange: %v", err)
	}
	if rep.Passed {
		t.Fatal("allowlisted balance diff masked non-allowlisted Allowance divergence!")
	}
	foundAllowance := false
	for _, d := range rep.FirstFailure.FieldDiffs {
		if d.Field == "account:"+witnessHex+":allowance" {
			foundAllowance = true
			break
		}
	}
	if !foundAllowance {
		t.Fatalf("expected allowance diff in FirstFailure, got %+v", rep.FirstFailure.FieldDiffs)
	}
}
