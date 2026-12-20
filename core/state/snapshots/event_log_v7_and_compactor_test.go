package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestEventLogV7PayloadCodecRoundTripAndFailClosed(t *testing.T) {
	// 1. Empty data -> 0 bytes.
	encEmpty, err := encodeEventLogV7Payload(&corepb.TransactionInfo_Log{})
	if err != nil || len(encEmpty) != 0 {
		t.Fatalf("empty payload = len %d err=%v, want 0/nil", len(encEmpty), err)
	}
	var decEmpty corepb.TransactionInfo_Log
	if err := decodeEventLogV7Payload(encEmpty, &decEmpty); err != nil || len(decEmpty.Data) != 0 {
		t.Fatalf("decode empty = %+v err=%v", decEmpty.Data, err)
	}

	// 2. Standard 32-byte ABI words -> tag 0x00 raw data (preserves stride for Zstd).
	words := make([]byte, 96)
	binary.BigEndian.PutUint64(words[32+24:64], 100_000_000)
	for i := 64; i < 96; i++ {
		words[i] = byte(i)
	}
	encWords, err := encodeEventLogV7Payload(&corepb.TransactionInfo_Log{Data: words})
	if err != nil {
		t.Fatalf("encode words: %v", err)
	}
	if len(encWords) != 1+len(words) || encWords[0] != eventLogV7PayloadTagRawData {
		t.Fatalf("expected raw-data tag 0x52 + %d B, got tag=%x len=%d", len(words), encWords[:1], len(encWords))
	}
	var decWords corepb.TransactionInfo_Log
	if err := decodeEventLogV7Payload(encWords, &decWords); err != nil {
		t.Fatalf("decode words: %v", err)
	}
	if !bytes.Equal(decWords.Data, words) {
		t.Fatalf("words mismatch:\ngot  %x\nwant %x", decWords.Data, words)
	}

	// 3. Non-32B-aligned arbitrary data -> tag 0x00.
	arb := []byte("arbitrary-event-data-33-bytes-xyz")
	encArb, err := encodeEventLogV7Payload(&corepb.TransactionInfo_Log{Data: arb})
	if err != nil || len(encArb) != 1+len(arb) || encArb[0] != eventLogV7PayloadTagRawData {
		t.Fatalf("encode arbitrary = tag/len %v/%d err=%v", encArb[:1], len(encArb), err)
	}
	var decArb corepb.TransactionInfo_Log
	if err := decodeEventLogV7Payload(encArb, &decArb); err != nil || !bytes.Equal(decArb.Data, arb) {
		t.Fatalf("decode arbitrary = %x err=%v", decArb.Data, err)
	}

	// 4. Unknown protobuf fields -> tag 0x01 lossless fallback.
	withUnknown := &corepb.TransactionInfo_Log{Data: words[:32]}
	unk := protowire.AppendTag(nil, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 123456)
	withUnknown.ProtoReflect().SetUnknown(unk)
	encUnk, err := encodeEventLogV7Payload(withUnknown)
	if err != nil || encUnk[0] != eventLogV7PayloadTagProtobuf {
		t.Fatalf("encode unknown field = tag %x err=%v", encUnk[:1], err)
	}
	var decUnk corepb.TransactionInfo_Log
	if err := decodeEventLogV7Payload(encUnk, &decUnk); err != nil {
		t.Fatalf("decode unknown field: %v", err)
	}
	if !bytes.Equal(decUnk.Data, words[:32]) || !bytes.Equal(decUnk.ProtoReflect().GetUnknown(), unk) {
		t.Fatalf("unknown field roundtrip mismatch: data=%x unk=%x", decUnk.Data, decUnk.ProtoReflect().GetUnknown())
	}

	// 5. Fail-closed malformed/non-canonical encodings.
	badProtoWithAddr, _ := proto.Marshal(&corepb.TransactionInfo_Log{Address: []byte{1, 2, 3}})
	badCases := [][]byte{
		{0x02, 0x01},                 // unknown tag
		{eventLogV7PayloadTagRawData}, // non-canonical empty raw data
		append([]byte{eventLogV7PayloadTagProtobuf}, badProtoWithAddr...),
	}
	for i, bad := range badCases {
		var dst corepb.TransactionInfo_Log
		if err := decodeEventLogV7Payload(bad, &dst); err == nil {
			t.Fatalf("bad case %d (%x) unexpectedly succeeded", i, bad)
		}
	}
}

func TestEventLogV7RoundTripQueriesSavingsAndCorruptionFailClosed(t *testing.T) {
	dirV6 := t.TempDir()
	dirV7 := t.TempDir()

	const totalRows = 6500
	rows, usdtAddr, transferSig, wallet0, extraPos4Hash := buildRealisticEventLogV6FixtureRows(t, totalRows)
	// Inject realistic edge cases: empty Data, arbitrary non-32B Data, and unknown protobuf field.
	rows[10].Log.Data = nil
	rows[20].Log.Data = []byte("non-aligned-event-payload-17b")
	unk := protowire.AppendTag(nil, 77, protowire.BytesType)
	unk = protowire.AppendBytes(unk, []byte("extra-unk"))
	rows[30].Log.ProtoReflect().SetUnknown(unk)

	fromBlock, toBlock := rows[0].BlockNum, rows[len(rows)-1].BlockNum
	reader := eventLogRowsReader{rows: rows}

	v6Ref, _, err := buildEventLogV6PairFromReaderWorkers(reader, dirV6, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build V6 pair: %v", err)
	}
	v7Ref, v7IdxRef, err := buildEventLogV7PairFromReaderWorkers(reader, dirV7, fromBlock, toBlock, 2)
	if err != nil {
		t.Fatalf("build V7 pair: %v", err)
	}
	ver, err := eventLogSegmentVersionFast(dirV7, v7Ref)
	if err != nil || ver != EventLogSegmentV7Version {
		t.Fatalf("eventLogSegmentVersionFast = %d/%v, want %d", ver, err, EventLogSegmentV7Version)
	}
	if err := CheckEventLogSegment(dirV7, v7Ref); err != nil {
		t.Fatalf("CheckEventLogSegment(V7): %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(dirV7, v7IdxRef, []SegmentRef{v7Ref}); err != nil {
		t.Fatalf("verify V3 index against V7: %v", err)
	}

	p6, err := InspectEventLogV4Physical(dirV6, v6Ref)
	if err != nil {
		t.Fatal(err)
	}
	p7, err := InspectEventLogV4Physical(dirV7, v7Ref)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Event-Log V6 vs V7 (%d rows): rows %d -> %d B (%.1f%%), payloads %d -> %d B (%.1f%%), total %d -> %d B (%.1f%%)",
		totalRows,
		p6.RowDeltaBytes, p7.RowDeltaBytes, 100*(1-float64(p7.RowDeltaBytes)/float64(p6.RowDeltaBytes)),
		p6.PayloadCompressedBytes, p7.PayloadCompressedBytes, 100*(1-float64(p7.PayloadCompressedBytes)/float64(p6.PayloadCompressedBytes)),
		p6.TotalBytes, p7.TotalBytes, 100*(1-float64(p7.TotalBytes)/float64(p6.TotalBytes)),
	)
	if p7.RowDeltaBytes >= p6.RowDeltaBytes {
		t.Fatalf("expected V7 RowDeltaBytes (%d) < V6 (%d)", p7.RowDeltaBytes, p6.RowDeltaBytes)
	}
	if p7.PayloadCompressedBytes >= p6.PayloadCompressedBytes {
		t.Fatalf("expected V7 PayloadCompressedBytes (%d) < V6 (%d)", p7.PayloadCompressedBytes, p6.PayloadCompressedBytes)
	}
	if p7.TotalBytes >= p6.TotalBytes {
		t.Fatalf("expected V7 TotalBytes (%d) < V6 (%d)", p7.TotalBytes, p6.TotalBytes)
	}

	// Verify bit-exact parity across full scan + filtered queries.
	seg6, err := OpenEventLogSegment(dirV6, v6Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg6.Close()
	seg7, err := OpenEventLogSegment(dirV7, v7Ref)
	if err != nil {
		t.Fatal(err)
	}
	defer seg7.Close()

	queries := []struct {
		name   string
		from   uint64
		to     uint64
		filter EventLogFilter
	}{
		{name: "full_scan", from: fromBlock, to: toBlock},
		{name: "subrange_scan", from: fromBlock + 100, to: fromBlock + 400},
		{name: "usdt_transfer", from: fromBlock, to: toBlock, filter: EventLogFilter{Addresses: []common.Address{usdtAddr}, Topics: [][]common.Hash{{transferSig}}}},
		{name: "wallet0_pos1", from: fromBlock, to: toBlock, filter: EventLogFilter{Topics: [][]common.Hash{nil, {wallet0}}}},
		{name: "extra_pos4", from: fromBlock, to: toBlock, filter: EventLogFilter{Topics: [][]common.Hash{nil, nil, nil, nil, {extraPos4Hash}}}},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			var got6, got7 []EventLog
			if err := seg6.IterateLogs(q.from, q.to, q.filter, func(row EventLog) (bool, error) {
				got6 = append(got6, row)
				return true, nil
			}); err != nil {
				t.Fatalf("V6 iterate: %v", err)
			}
			if err := seg7.IterateLogs(q.from, q.to, q.filter, func(row EventLog) (bool, error) {
				got7 = append(got7, row)
				return true, nil
			}); err != nil {
				t.Fatalf("V7 iterate: %v", err)
			}
			if len(got6) != len(got7) || len(got6) == 0 {
				t.Fatalf("count mismatch: V6=%d V7=%d", len(got6), len(got7))
			}
			for i := range got6 {
				if got6[i].BlockNum != got7[i].BlockNum ||
					got6[i].TxIndex != got7[i].TxIndex ||
					got6[i].LogIndex != got7[i].LogIndex ||
					got6[i].TxHash != got7[i].TxHash ||
					got6[i].BlockHash != got7[i].BlockHash ||
					got6[i].Address != got7[i].Address ||
					!proto.Equal(got6[i].Log, got7[i].Log) ||
					!bytes.Equal(got6[i].Log.ProtoReflect().GetUnknown(), got7[i].Log.ProtoReflect().GetUnknown()) {
					t.Fatalf("row %d mismatch:\nV6=%+v\nV7=%+v", i, got6[i], got7[i])
				}
			}
		})
	}

	// Empty 0-row V7 segment round-trips cleanly.
	emptyDir := t.TempDir()
	emptyRef, emptyIdxRef, err := buildEventLogV7PairFromReaderWorkers(eventLogRowsReader{}, emptyDir, 10, 20, 1)
	if err != nil {
		t.Fatalf("empty V7 build: %v", err)
	}
	if err := CheckEventLogSegment(emptyDir, emptyRef); err != nil {
		t.Fatalf("empty V7 CheckEventLogSegment: %v", err)
	}
	if err := verifyEventLogIndexSegmentAgainstEventLogs(emptyDir, emptyIdxRef, []SegmentRef{emptyRef}); err != nil {
		t.Fatalf("empty V7 index verify: %v", err)
	}

	// Corruption fail-closed: flip a byte inside V7 row data and payload data.
	rawBytes, err := os.ReadFile(filepath.Join(dirV7, v7Ref.Path))
	if err != nil {
		t.Fatal(err)
	}
	corruptPayload := append([]byte(nil), rawBytes...)
	corruptPayload[seg7.v3.header.payloadDataOffset] ^= 0xff
	corruptPath := filepath.Join(dirV7, "corrupt-v7-payload.seg")
	if err := os.WriteFile(corruptPath, corruptPayload, 0o644); err != nil {
		t.Fatal(err)
	}
	badRef := v7Ref
	badRef.Path = "corrupt-v7-payload.seg"
	badRef.Checksum = ""
	if err := CheckEventLogSegment(dirV7, badRef); err == nil {
		t.Fatal("expected CheckEventLogSegment failure on corrupted V7 payload data")
	}
}

func TestEventLogCompactorFixes_V5SingleUpgradeAndTargetBlocksDeadlock(t *testing.T) {
	ctx := context.Background()
	addr := common.BytesToAddress(eventLogTestAddress(0x55))
	topic0 := common.Hash{0xaa}

	makeRows := func(from, to uint64) []EventLog {
		var out []EventLog
		for b := from; b <= to; b++ {
			var txHash, blkHash common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*7)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			var val [32]byte
			binary.BigEndian.PutUint64(val[24:], b*1000)
			out = append(out, EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topic0[:]},
					Data:    val[:],
				},
			})
		}
		return out
	}

	t.Run("single_settled_span_V5_upgrades_to_V6_then_V7", func(t *testing.T) {
		dir := t.TempDir()
		rows := makeRows(1, 100)
		v5Ref, idxRef, err := buildEventLogV5PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, 1, 100, 1)
		if err != nil {
			t.Fatal(err)
		}
		v5Ref.SourceBlockHash = common.Hash{0x01}.Hex()
		if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{v5Ref, idxRef})); err != nil {
			t.Fatal(err)
		}

		// TargetBlocks=64 is <= 100, so before our fix this single V5 segment was
		// mistakenly treated as settled and skipped forever.
		res6, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks: 64,
			NewestFirst:  true,
			PreferLegacy: true,
		})
		if err != nil || !res6.Compacted || res6.SourceSegments != 1 {
			t.Fatalf("V5->V6 upgrade got %+v err=%v", res6, err)
		}
		m6, err := LoadManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		ev6 := eventLogRefs(m6)
		if len(ev6) != 1 {
			t.Fatalf("expected 1 segment after V5->V6, got %d", len(ev6))
		}
		ver6, err := eventLogSegmentVersionFast(dir, ev6[0])
		if err != nil || ver6 != EventLogSegmentV6Version {
			t.Fatalf("version after V5->V6 = %d/%v, want V6", ver6, err)
		}
		// Already V6 and span >= TargetBlocks -> settled!
		noop6, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{TargetBlocks: 64, NewestFirst: true, PreferLegacy: true})
		if err != nil || noop6.Compacted {
			t.Fatalf("expected settled after V5->V6, got %+v err=%v", noop6, err)
		}

		// Now upgrade V6 -> V7 explicitly via TargetVersion=7 with VerificationCache
		// attached and verify same-path V3 index proof is NOT pruned away!
		vcache := NewChainFreezerVerificationCache(dir)
		res7, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:      64,
			TargetVersion:     EventLogSegmentV7Version,
			NewestFirst:       true,
			PreferLegacy:      true,
			VerificationCache: vcache,
		})
		if err != nil || !res7.Compacted || res7.SourceSegments != 1 {
			t.Fatalf("V6->V7 upgrade got %+v err=%v", res7, err)
		}
		m7, err := LoadManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		ev7 := eventLogRefs(m7)
		ver7, err := eventLogSegmentVersionFast(dir, ev7[0])
		if err != nil || ver7 != EventLogSegmentV7Version {
			t.Fatalf("version after V6->V7 = %d/%v, want V7", ver7, err)
		}
		var idx7 SegmentRef
		for _, r := range m7.Segments {
			if r.Kind == SegmentEventLogIndex {
				idx7 = r
			}
		}
		if _, route, err := vcache.verifyEventLogIndexContext(ctx, dir, idx7, ev7); err != nil || route == chainFreezerVerificationFull {
			t.Fatalf("expected VerificationCache hit (not full re-verify) for same-path V3 index %q after V6->V7 upgrade, got route=%v err=%v", idx7.Path, route, err)
		}
		// Conservative scheduler readiness must recognize single 100-block V6/V7 segments
		// until an admitted pass marks this manifest generation idle.
		evRunner := &Runner{
			cfg: Config{
				Dir:              dir,
				BuildEventLogs:   true,
				CompactEventLogs: true,
				EventLogVersion:  EventLogSegmentV7Version,
			},
		}
		if !evRunner.hasPotentialEventLogCompaction(m7, false) {
			t.Fatal("expected hasPotentialEventLogCompaction=true on unchecked manifest generation")
		}
		evRunner.compactionBudget.eventLogCompactIdleGen = m7.Generation
		evRunner.compactionBudget.eventLogCompactLastBusy = false
		if evRunner.hasPotentialEventLogCompaction(m7, false) {
			t.Fatal("expected hasPotentialEventLogCompaction=false after generation cached idle")
		}
		noop7, err := CompactEventLogsContext(ctx, dir, EventLogCompactionConfig{
			TargetBlocks:  64,
			TargetVersion: EventLogSegmentV7Version,
			NewestFirst:   true,
			PreferLegacy:  true,
		})
		if err != nil || noop7.Compacted {
			t.Fatalf("expected settled after V6->V7, got %+v err=%v", noop7, err)
		}
	})

	for _, newestFirst := range []bool{false, true} {
		name := "pairwise_deadlock_ascending"
		if newestFirst {
			name = "pairwise_deadlock_newest_first"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			// Two adjacent unsettled V6 segments: 38 + 38 = 76 blocks > TargetBlocks=65.
			// Before our fix these deadlocked forever with count=1 < 2.
			rows1 := makeRows(1, 38)
			rows2 := makeRows(39, 76)
			r1, i1, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows1}, dir, 1, 38, 1)
			if err != nil {
				t.Fatal(err)
			}
			r1.SourceBlockHash = common.Hash{0x11}.Hex()
			r2, i2, err := buildEventLogV6PairFromReaderWorkers(eventLogRowsReader{rows: rows2}, dir, 39, 76, 1)
			if err != nil {
				t.Fatal(err)
			}
			r2.SourceBlockHash = common.Hash{0x22}.Hex()
			if err := PublishManifest(dir, NewManifest(1, 1, []SegmentRef{r1, i1, r2, i2})); err != nil {
				t.Fatal(err)
			}

			cfg := EventLogCompactionConfig{
				TargetBlocks:       65,
				TargetVersion:      EventLogSegmentV7Version,
				MaxSourceSegments:  16,
				MaxSourceMainBytes: 64 << 20,
				NewestFirst:        newestFirst,
				PreferLegacy:       false,
			}
			// First verify with TargetVersion=V6 (pure consolidation, NOT legacy upgrade!)
			// to strictly test the pairwise TargetBlocks deadlock escape.
			cfgV6 := cfg
			cfgV6.TargetVersion = EventLogSegmentV6Version
			res, err := CompactEventLogsContext(ctx, dir, cfgV6)
			if err != nil || !res.Compacted || res.SourceSegments != 2 || res.FromBlock != 1 || res.ToBlock != 76 {
				t.Fatalf("deadlock escape got %+v err=%v, want merged [1,76]/2", res, err)
			}
			// Next pass MUST be settled (span 76 >= TargetBlocks 65).
			noop, err := CompactEventLogsContext(ctx, dir, cfgV6)
			if err != nil || noop.Compacted {
				t.Fatalf("expected settled after pairwise merge, got %+v err=%v", noop, err)
			}

			// Verify all 76 rows read back intact.
			mgr, err := OpenManager(dir)
			if err != nil {
				t.Fatal(err)
			}
			var got int
			covered, err := mgr.IterateCoveredEventLogs(1, 76, EventLogFilter{}, func(EventLog) (bool, error) {
				got++
				return true, nil
			})
			if err != nil || !covered || got != 76 {
				t.Fatalf("IterateCoveredEventLogs = covered=%v count=%d err=%v", covered, got, err)
			}
		})
	}
}
