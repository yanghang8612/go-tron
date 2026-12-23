package snapshots

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestBuildStateDomainChangeHistoryV7DirectMatchesUpgradedV6(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	ownerA := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x61}, common.AccountIDLength)...))
	ownerB := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x62}, common.AccountIDLength)...))

	if err := rawdb.WriteStateTxRange(db, 1, common.Hash{0x11}, 10, 12); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateTxRange(db, 2, common.Hash{0x22}, 13, 15); err != nil {
		t.Fatal(err)
	}
	block1 := []*rawdb.StateDomainChange{
		{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 10, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerA, PrevExists: false, NextExists: true, Next: []byte("accA-1")},
		{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 10, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x01}, PrevExists: true, Prev: []byte("slot1-old"), NextExists: true, Next: []byte("slot1-new")},
		// Same txNum, same key written twice (tests monotonic txSubSeq within a single key+txNum).
		{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 10, Seq: 3, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x01}, PrevExists: true, Prev: []byte("slot1-new"), NextExists: true, Next: []byte("slot1-final")},
		{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 11, Seq: 4, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x02}, PrevExists: false, NextExists: true, Next: []byte("slot2")},
		{BlockNum: 1, BlockHash: common.Hash{0x11}, TxNum: 12, Seq: 5, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: ownerB, PrevExists: true, Prev: []byte("accB-old"), NextExists: false},
	}
	block2 := []*rawdb.StateDomainChange{
		{BlockNum: 2, BlockHash: common.Hash{0x22}, TxNum: 13, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Domain: kvdomains.ContractStorage, Key: []byte{0x00, 0x01}, PrevExists: true, Prev: []byte("slot1-final"), NextExists: false},
		{BlockNum: 2, BlockHash: common.Hash{0x22}, TxNum: 15, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerB, Domain: kvdomains.ContractStorage, Key: []byte{0x01, 0x00}, PrevExists: true, Prev: []byte("b-slot"), NextExists: true, Next: []byte("b-slot-2")},
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, block1); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, block2); err != nil {
		t.Fatal(err)
	}

	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change registry")
	}

	// Build directly into V7+V13 with forced ETL spill.
	directDir := t.TempDir()
	directRes, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContextFormat(
		context.Background(), db, directDir,
		SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 10, ToTxNum: 15, Path: "history/state-domain-change-10-15.seg"},
		cfg, etl.Options{TempDir: filepath.Join(directDir, "etl"), BufferLimit: 1},
		&stateDomainChangeHistoryBlockRange{from: 1, to: 2},
		"auto",
	)
	if err != nil {
		t.Fatalf("direct V7 build failed: %v", err)
	}
	if len(directRes.refs) != 2 {
		t.Fatalf("direct V7 refs count = %d, want 2 (seg + self-indexed V13 accessor): %+v", len(directRes.refs), directRes.refs)
	}
	segRef, accRef := directRes.refs[0], directRes.refs[1]
	if segRef.Kind != SegmentHistory || accRef.Kind != SegmentAccessor || !accRef.SelfIndexed {
		t.Fatalf("unexpected direct V7 refs: %+v", directRes.refs)
	}
	if directRes.recordETL.Collected != 0 || directRes.recordETL.SpilledRuns != 0 {
		t.Fatalf("ordered direct V7 build unexpectedly used record ETL: %+v", directRes.recordETL)
	}
	if directRes.keyETL.Applied != 5 || directRes.accessorETL.Applied != 7 || directRes.accessorETL.SpilledRuns < 2 {
		t.Fatalf("unexpected ETL stats: key=%+v accessor=%+v", directRes.keyETL, directRes.accessorETL)
	}
	var magic [8]byte
	rawSeg, err := os.ReadFile(filepath.Join(directDir, segRef.Path))
	if err != nil {
		t.Fatal(err)
	}
	copy(magic[:], rawSeg[:8])
	if magic != historyKeyClusteredSegmentMagic {
		t.Fatalf("direct V7 segment magic = %q, want %q", magic[:], historyKeyClusteredSegmentMagic[:])
	}

	// Verify lockstep companion integrity (including dense per-tx ordinals).
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegment(directDir, segRef, SegmentRef{}, accRef); err != nil {
		t.Fatalf("verify V7/V13 companion pair: %v", err)
	}

	// Build a legacy V6 reference from the exact same DB and compare all read APIs.
	v6Dir := t.TempDir()
	v6Res, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContextFormat(
		context.Background(), db, v6Dir,
		SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 10, ToTxNum: 15, Path: "history/state-domain-change-10-15.seg"},
		cfg, etl.Options{TempDir: filepath.Join(v6Dir, "etl"), BufferLimit: 1},
		&stateDomainChangeHistoryBlockRange{from: 1, to: 2},
		"5",
	)
	if err != nil {
		t.Fatalf("legacy V6 build failed: %v", err)
	}

	if err := PublishManifest(directDir, NewManifest(10, 15, directRes.refs)); err != nil {
		t.Fatal(err)
	}
	if err := PublishManifest(v6Dir, NewManifest(10, 15, v6Res.refs)); err != nil {
		t.Fatal(err)
	}
	directMgr, err := OpenManager(directDir)
	if err != nil {
		t.Fatal(err)
	}
	v6Mgr, err := OpenManager(v6Dir)
	if err != nil {
		t.Fatal(err)
	}

	// Compare chronological scan + txRanges.
	directChrono, directRanges, err := readStateDomainChangeBinarySegmentAndTxRanges(directDir, segRef)
	if err != nil {
		t.Fatal(err)
	}
	v6Chrono, v6Ranges, err := readStateDomainChangeBinarySegmentAndTxRanges(v6Dir, v6Res.refs[0])
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(directRanges, v6Ranges) {
		t.Fatalf("txRanges mismatch:\n direct=%+v\n v6=%+v", directRanges, v6Ranges)
	}
	if len(directChrono) != len(v6Chrono) {
		t.Fatalf("chrono length mismatch: direct=%d v6=%d", len(directChrono), len(v6Chrono))
	}
	for i := range directChrono {
		a, b := directChrono[i], v6Chrono[i]
		if a.TxNum != b.TxNum || a.FlatDomain != b.FlatDomain || a.Owner != b.Owner || a.Domain != b.Domain ||
			!bytes.Equal(a.Key, b.Key) || a.PrevExists != b.PrevExists || !bytes.Equal(a.Prev, b.Prev) {
			t.Fatalf("chrono record %d mismatch:\n direct=%+v\n v6=%+v", i, a, b)
		}
	}

	// Compare exact key lookup (including same-tx duplicate key).
	collectExact := func(m *Manager, flat rawdb.StateFlatDomain, owner common.Address, dom kvdomains.KVDomain, key []byte) []string {
		var out []string
		if err := m.IterateStateDomainChangesByKey(10, 15, flat, owner, 0, dom, key, func(ch *rawdb.StateDomainChange) (bool, error) {
			out = append(out, string(ch.Prev))
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	gotSlot1 := collectExact(directMgr, rawdb.StateFlatDomainKVLatest, ownerA, kvdomains.ContractStorage, []byte{0x00, 0x01})
	wantSlot1 := collectExact(v6Mgr, rawdb.StateFlatDomainKVLatest, ownerA, kvdomains.ContractStorage, []byte{0x00, 0x01})
	if !reflect.DeepEqual(gotSlot1, wantSlot1) || len(gotSlot1) != 3 {
		t.Fatalf("exact key lookup mismatch: got=%v want=%v", gotSlot1, wantSlot1)
	}

	// Compare prefix lookup.
	collectPrefix := func(m *Manager) []uint64 {
		var out []uint64
		if err := m.IterateStateDomainChangesByPrefix(10, 15, ownerA, 0, kvdomains.ContractStorage, []byte{0x00}, func(ch *rawdb.StateDomainChange) (bool, error) {
			out = append(out, ch.TxNum)
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	gotPrefix := collectPrefix(directMgr)
	wantPrefix := collectPrefix(v6Mgr)
	if !reflect.DeepEqual(gotPrefix, wantPrefix) {
		t.Fatalf("prefix lookup mismatch: got=%v want=%v", gotPrefix, wantPrefix)
	}
}

func TestBuildStateDomainChangeHistoryV7DirectEmptySegment(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateTxRange(db, 1, common.Hash{0xaa}, 1, 5); err != nil {
		t.Fatal(err)
	}
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change registry")
	}
	dir := t.TempDir()
	res, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContextFormat(
		context.Background(), db, dir,
		SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 5, Path: "history/state-domain-change-1-5.seg"},
		cfg, etl.Options{TempDir: filepath.Join(dir, "etl")},
		&stateDomainChangeHistoryBlockRange{from: 1, to: 1},
		"auto",
	)
	if err != nil {
		t.Fatalf("empty direct V7 build failed: %v", err)
	}
	if len(res.refs) != 2 || !res.refs[1].SelfIndexed {
		t.Fatalf("unexpected empty V7 refs: %+v", res.refs)
	}
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, res.refs[0], SegmentRef{}, res.refs[1]); err != nil {
		t.Fatalf("verify empty V7/V13 companions: %v", err)
	}
	changes, ranges, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, res.refs[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 0 || len(ranges) != 1 || ranges[0].BlockNum != 1 {
		t.Fatalf("empty V7 readback mismatch: changes=%d ranges=%+v", len(changes), ranges)
	}
}

func TestCompactionDefaultsToV7KeyClustered(t *testing.T) {
	dir := t.TempDir()
	db := rawdb.NewMemoryDatabase()
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x73}, common.AccountIDLength)...))
	if err := rawdb.WriteStateTxRange(db, 1, common.Hash{0x01}, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateTxRange(db, 2, common.Hash{0x02}, 3, 4); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, []*rawdb.StateDomainChange{
		{BlockNum: 1, BlockHash: common.Hash{0x01}, TxNum: 1, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x01}, PrevExists: true, Prev: []byte("v1")},
		{BlockNum: 1, BlockHash: common.Hash{0x01}, TxNum: 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x02}, PrevExists: false},
	}); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(db, []*rawdb.StateDomainChange{
		{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 3, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x01}, PrevExists: true, Prev: []byte("v2")},
		{BlockNum: 2, BlockHash: common.Hash{0x02}, TxNum: 4, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Domain: kvdomains.ContractStorage, Key: []byte{0x03}, PrevExists: true, Prev: []byte("v3")},
	}); err != nil {
		t.Fatal(err)
	}

	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing registry")
	}
	// Build two legacy V6 segments, then compact with default format (empty/auto):
	// compaction must emit V7+V13 directly without requiring a V7 source.
	r1, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContextFormat(
		context.Background(), db, dir,
		SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 2, Path: "history/state-domain-change-1-2.seg"},
		cfg, etl.Options{TempDir: filepath.Join(dir, "etl")},
		&stateDomainChangeHistoryBlockRange{from: 1, to: 1},
		"5",
	)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := buildStateDomainChangeHistoryBinarySegmentsFromDBRangeContextFormat(
		context.Background(), db, dir,
		SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 3, ToTxNum: 4, Path: "history/state-domain-change-3-4.seg"},
		cfg, etl.Options{TempDir: filepath.Join(dir, "etl")},
		&stateDomainChangeHistoryBlockRange{from: 2, to: 2},
		"5",
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("GTRON_HISTORY_COMPRESSION_FORMAT", "auto")
	selection := historyCompactionSelection{
		fromTxNum:        1,
		toTxNum:          4,
		aggregationSteps: 2,
		candidates: []historyCompactionCandidate{
			{history: r1.refs[0], companions: r1.refs[1:]},
			{history: r2.refs[0], companions: r2.refs[1:]},
		},
	}
	compacted, err := compactStateDomainChangeBinaryHistoryRunContext(context.Background(), dir, cfg, selection)
	if err != nil {
		t.Fatalf("compact V6 sources to default V7: %v", err)
	}
	if len(compacted) != 2 || !compacted[1].SelfIndexed {
		t.Fatalf("compacted refs = %+v, want 2 self-indexed V7+V13 refs", compacted)
	}
	raw, err := os.ReadFile(filepath.Join(dir, compacted[0].Path))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw[:8], historyKeyClusteredSegmentMagic[:]) {
		t.Fatalf("compacted magic = %q, want %q", raw[:8], historyKeyClusteredSegmentMagic[:])
	}
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, compacted[0], SegmentRef{}, compacted[1]); err != nil {
		t.Fatalf("verify compacted V7/V13 pair: %v", err)
	}
}
