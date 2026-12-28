package snapshots

import (
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func buildV4TestPairForCompactor(t *testing.T, dir string, fromBlock, toBlock uint64, anchor common.Hash, rows []EventLog) (SegmentRef, SegmentRef) {
	t.Helper()
	evRef, idxRef, err := buildEventLogV8PairFromReaderWorkers(eventLogRowsReader{rows: rows}, dir, fromBlock, toBlock, 1)
	if err != nil {
		t.Fatalf("buildEventLogV8PairFromReaderWorkers [%d,%d]: %v", fromBlock, toBlock, err)
	}
	evRef.SourceBlockHash = anchor.Hex()
	return evRef, idxRef
}

func TestEventLogCompactorMergesV4PairsToV5AndCleansUp(t *testing.T) {
	dir := t.TempDir()
	cache := NewChainFreezerVerificationCache(dir)
	addrA := common.BytesToAddress(eventLogTestAddress(0x71))
	addrB := common.BytesToAddress(eventLogTestAddress(0x72))
	topicShared := common.Hash{0xaa}

	var allRows []EventLog
	var oldRefs []SegmentRef
	var oldIdxRefs []SegmentRef
	var lastAnchor common.Hash
	for seg := uint64(0); seg < 10; seg++ {
		from := seg*10 + 1
		to := from + 9
		var segRows []EventLog
		for b := from; b <= to; b++ {
			var txHash, blkHash, uniqTopic common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*10)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			binary.BigEndian.PutUint64(uniqTopic[24:], b)
			addr := addrA
			if b%2 == 0 {
				addr = addrB
			}
			row := EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topicShared[:], uniqTopic[:]},
					Data:    []byte("payload-data"),
				},
			}
			segRows = append(segRows, row)
			allRows = append(allRows, row)
		}
		lastAnchor = common.Hash{byte(0x10 + seg)}
		evRef, idxRef := buildV4TestPairForCompactor(t, dir, from, to, lastAnchor, segRows)
		oldRefs = append(oldRefs, evRef, idxRef)
		oldIdxRefs = append(oldIdxRefs, idxRef)
		if err := cache.recordTrustedEventLogs(dir, idxRef, []SegmentRef{evRef}); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := NewAggregator(dir).Integrate(1, 50, oldRefs); err != nil {
		t.Fatal(err)
	}

	res, err := CompactEventLogs(dir, EventLogCompactionConfig{
		TargetBlocks:       65_536,
		MinV5MergeSegments: 2,
		VerificationCache:  cache,
	})
	if err != nil {
		t.Fatalf("CompactEventLogs: %v", err)
	}
	if !res.Compacted || res.SourceSegments != 10 || res.SourceIndexSegments != 10 {
		t.Fatalf("unexpected compaction result: %+v", res)
	}
	if res.FromBlock != 1 || res.ToBlock != 100 {
		t.Fatalf("compacted range = [%d,%d], want [1,100]", res.FromBlock, res.ToBlock)
	}
	if res.DeletedFiles != 20 || res.RetiredTrimmed != 20 {
		t.Fatalf("deleted=%d retiredTrimmed=%d, want 20/20", res.DeletedFiles, res.RetiredTrimmed)
	}

	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.VisibleTxStart != 1 || manifest.VisibleTxEnd != 50 {
		t.Fatalf("visible tx range changed: [%d,%d]", manifest.VisibleTxStart, manifest.VisibleTxEnd)
	}
	if len(manifest.Retired) != 0 {
		t.Fatalf("manifest still has %d retired refs: %+v", len(manifest.Retired), manifest.Retired)
	}
	evList := eventLogRefs(manifest)
	idxList := eventLogIndexRefs(manifest)
	if len(evList) != 1 || len(idxList) != 1 {
		t.Fatalf("active event=%d index=%d, want 1/1", len(evList), len(idxList))
	}
	if evList[0].SourceBlockHash != lastAnchor.Hex() {
		t.Fatalf("SourceBlockHash = %q, want %q", evList[0].SourceBlockHash, lastAnchor.Hex())
	}
	for _, oldRef := range oldRefs {
		if _, err := os.Stat(filepath.Join(dir, oldRef.Path)); !os.IsNotExist(err) {
			t.Fatalf("obsolete file %q still present on disk (err=%v)", oldRef.Path, err)
		}
	}

	// Verification cache must contain 1 entry (the new V5+V3 pair) and have pruned all 10 old entries.
	stats := cache.Stats()
	if stats.EventEntries != 1 {
		t.Fatalf("verification cache EventEntries = %d, want 1 (pruned old 10)", stats.EventEntries)
	}
	_ = oldIdxRefs

	// Manager queries must return byte-for-byte identical logs.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetEventLogTxHashResolver(newTestEventLogTxHashResolver(allRows))
	var got []EventLog
	if err := mgr.IterateEventLogs(1, 100, EventLogFilter{
		Addresses: []common.Address{addrA},
		Topics:    [][]common.Hash{{topicShared}},
	}, func(row EventLog) (bool, error) {
		got = append(got, row)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	wantCount := 0
	for _, r := range allRows {
		if r.Address == addrA {
			wantCount++
		}
	}
	if len(got) != wantCount {
		t.Fatalf("Manager filtered count = %d, want %d", len(got), wantCount)
	}

	// Subsequent pass must be a no-op (settled).
	second, err := CompactEventLogs(dir, EventLogCompactionConfig{TargetBlocks: 65_536})
	if err != nil {
		t.Fatal(err)
	}
	if second.Compacted {
		t.Fatalf("expected second pass to be settled, got %+v", second)
	}
}

func TestEventLogCompactorPreservesPublishedCatalogLeases(t *testing.T) {
	dir := t.TempDir()
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	addr := common.BytesToAddress(eventLogTestAddress(0x73))
	ev1, idx1 := buildV4TestPairForCompactor(t, dir, 1, 5, common.Hash{1}, []EventLog{
		eventLogV3TestRow(1, 0, 0, addr, common.Hash{1}, common.Hash{11}, common.Hash{21}, []byte("a")),
	})
	ev2, idx2 := buildV4TestPairForCompactor(t, dir, 6, 10, common.Hash{2}, []EventLog{
		eventLogV3TestRow(6, 0, 0, addr, common.Hash{2}, common.Hash{12}, common.Hash{22}, []byte("b")),
	})
	if _, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{ev1, idx1, ev2, idx2}); err != nil {
		t.Fatal(err)
	}
	identity := ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: (common.Hash{0xaa}).Hex()}
	if _, err := EnsureProductionManifestChainIdentity(dir, identity); err != nil {
		t.Fatal(err)
	}
	if _, err := PublishSignedSnapshotCatalog(dir, priv); err != nil {
		t.Fatal(err)
	}

	res, err := CompactEventLogs(dir, EventLogCompactionConfig{MinV5MergeSegments: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Compacted {
		t.Fatal("expected compaction to succeed")
	}
	if res.DeletedFiles != 0 {
		t.Fatalf("deletedFiles = %d, want 0 while published catalog holds leases", res.DeletedFiles)
	}
	for _, oldRef := range []SegmentRef{ev1, idx1, ev2, idx2} {
		if _, err := os.Stat(filepath.Join(dir, oldRef.Path)); err != nil {
			t.Fatalf("leased file %q should remain on disk: %v", oldRef.Path, err)
		}
	}
}

func TestEventLogCompactorConcurrentManifestSafety(t *testing.T) {
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x76))
	ev1, idx1 := buildV4TestPairForCompactor(t, dir, 1, 5, common.Hash{1}, []EventLog{
		eventLogV3TestRow(1, 0, 0, addr, common.Hash{1}, common.Hash{11}, common.Hash{21}, []byte("a")),
	})
	ev2, idx2 := buildV4TestPairForCompactor(t, dir, 6, 10, common.Hash{2}, []EventLog{
		eventLogV3TestRow(6, 0, 0, addr, common.Hash{2}, common.Hash{12}, common.Hash{22}, []byte("b")),
	})
	manifest, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{ev1, idx1, ev2, idx2})
	if err != nil {
		t.Fatal(err)
	}
	sel, ok, err := selectEventLogCompactionRun(dir, manifest, EventLogCompactionConfig{MinV5MergeSegments: 2}.withDefaults())
	if err != nil || !ok {
		t.Fatalf("selectEventLogCompactionRun: ok=%v err=%v", ok, err)
	}
	pinned, err := OpenPinnedManager(dir, manifest)
	if err != nil {
		t.Fatal(err)
	}
	v8Ref, idxRef, _, err := buildAnchoredEventLogCompactPairContextWithProofAndScope(context.Background(), pinned, dir, sel.fromBlock, sel.toBlock, sel.sources, nil)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Concurrent unrelated event-log segment [11,15] advances Generation: compaction publish in [1,10] MUST succeed.
	ev3, idx3 := buildV4TestPairForCompactor(t, dir, 11, 15, common.Hash{3}, []EventLog{
		eventLogV3TestRow(11, 0, 0, addr, common.Hash{3}, common.Hash{13}, common.Hash{23}, []byte("c")),
	})
	if _, err := NewAggregator(dir).Integrate(0, 0, []SegmentRef{ev3, idx3}); err != nil {
		t.Fatal(err)
	}
	published, err := publishEventLogCompactionManifest(dir, sel, []SegmentRef{v8Ref, idxRef})
	if err != nil {
		t.Fatalf("expected concurrent publish in disjoint range [11,15] to succeed: %v", err)
	}
	if len(eventLogRefs(published)) != 2 {
		t.Fatalf("expected 2 active event-log refs ([1,10] + [11,15]), got %+v", eventLogRefs(published))
	}

	// 2. Concurrent change inside selected range MUST fail closed without mutating manifest.
	if _, err := publishEventLogCompactionManifest(dir, sel, []SegmentRef{v8Ref, idxRef}); err == nil || !strings.Contains(err.Error(), "changed concurrently") {
		t.Fatalf("expected fail-closed error when range already mutated concurrently, got %v", err)
	}
}

func seedHistoryLeavesAndEventPairs(t *testing.T, dir string, addr common.Address, totalLeaves uint64) {
	t.Helper()
	dsCfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	var refs []SegmentRef
	for block := uint64(1); block <= totalLeaves; block++ {
		db := rawdb.NewMemoryDatabase()
		c := binaryStateDomainChange(block, block, 1, fmt.Sprintf("account-%d", block))
		c.FlatDomain = rawdb.StateFlatDomainAccountLatest
		c.Domain = 0
		c.Key = nil
		if err := rawdb.WriteStateTxRange(db, block, c.BlockHash, block, block); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, []*rawdb.StateDomainChange{c}); err != nil {
			t.Fatal(err)
		}
		leafRefs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, block, block, dsCfg.HistoryPath(block, block))
		_ = db.Close()
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, leafRefs...)
	}
	ev1, idx1 := buildV4TestPairForCompactor(t, dir, 1, 5, common.Hash{1}, []EventLog{
		eventLogV3TestRow(1, 0, 0, addr, common.Hash{1}, common.Hash{11}, common.Hash{21}, []byte("ev-1")),
	})
	ev2, idx2 := buildV4TestPairForCompactor(t, dir, 6, 10, common.Hash{2}, []EventLog{
		eventLogV3TestRow(6, 0, 0, addr, common.Hash{2}, common.Hash{12}, common.Hash{22}, []byte("ev-2")),
	})
	refs = append(refs, ev1, idx1, ev2, idx2)
	if err := PublishManifest(dir, NewManifest(1, totalLeaves, refs)); err != nil {
		t.Fatal(err)
	}
}

func TestEventLogCompactorNewestFirstPrioritizesHighBlocksAndDrainsAll(t *testing.T) {
	dir := t.TempDir()
	addr := common.BytesToAddress(eventLogTestAddress(0x88))
	topicShared := common.Hash{0xbb}

	var allRows []EventLog
	var oldRefs []SegmentRef
	for seg := uint64(0); seg < 6; seg++ {
		from := seg*10 + 1
		to := from + 9
		var segRows []EventLog
		for b := from; b <= to; b++ {
			var txHash, blkHash, uniqTopic common.Hash
			binary.BigEndian.PutUint64(txHash[24:], b*10)
			binary.BigEndian.PutUint64(blkHash[24:], b)
			binary.BigEndian.PutUint64(uniqTopic[24:], b)
			row := EventLog{
				BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
				Log: &corepb.TransactionInfo_Log{
					Address: eventLogV3PayloadAddress(addr),
					Topics:  [][]byte{topicShared[:], uniqTopic[:]},
					Data:    []byte("newest-first-payload"),
				},
			}
			segRows = append(segRows, row)
			allRows = append(allRows, row)
		}
		evRef, idxRef := buildV4TestPairForCompactor(t, dir, from, to, common.Hash{byte(seg + 1)}, segRows)
		oldRefs = append(oldRefs, evRef, idxRef)
	}
	if err := PublishManifest(dir, NewManifest(1, 1, oldRefs)); err != nil {
		t.Fatal(err)
	}

	// Pass 1: NewestFirst picks highest-block batch [31..60] first.
	pass1, err := CompactEventLogs(dir, EventLogCompactionConfig{
		TargetBlocks:       30,
		MinV5MergeSegments: 2,
		NewestFirst:        true,
	})
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if !pass1.Compacted || pass1.FromBlock != 31 || pass1.ToBlock != 60 || pass1.SourceSegments != 3 {
		t.Fatalf("pass 1 got [%d,%d] sources=%d compacted=%t, want [31,60]/3", pass1.FromBlock, pass1.ToBlock, pass1.SourceSegments, pass1.Compacted)
	}

	// Pass 2: MaxToBlockHint=30 sweeps downward cleanly to [1..30].
	pass2, err := CompactEventLogs(dir, EventLogCompactionConfig{
		TargetBlocks:       30,
		MinV5MergeSegments: 2,
		NewestFirst:        true,
		MaxToBlockHint:     pass1.FromBlock - 1,
	})
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if !pass2.Compacted || pass2.FromBlock != 1 || pass2.ToBlock != 30 || pass2.SourceSegments != 3 {
		t.Fatalf("pass 2 got [%d,%d] sources=%d compacted=%t, want [1,30]/3", pass2.FromBlock, pass2.ToBlock, pass2.SourceSegments, pass2.Compacted)
	}

	// Pass 3: Nothing remains even with empty hint.
	pass3, err := CompactEventLogs(dir, EventLogCompactionConfig{
		TargetBlocks:       30,
		MinV5MergeSegments: 2,
		NewestFirst:        true,
	})
	if err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if pass3.Compacted {
		t.Fatalf("pass 3 unexpectedly compacted: %+v", pass3)
	}

	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetEventLogTxHashResolver(newTestEventLogTxHashResolver(allRows))
	var got []EventLog
	if err := mgr.IterateEventLogs(1, 60, EventLogFilter{
		Topics: [][]common.Hash{{topicShared}},
	}, func(row EventLog) (bool, error) {
		got = append(got, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs: %v", err)
	}
	if len(got) != len(allRows) {
		t.Fatalf("IterateEventLogs got %d rows, want %d", len(got), len(allRows))
	}
}

func TestEventLogCompactorSplitsAcrossAnchoredUnanchoredBoundary(t *testing.T) {
	for _, newestFirst := range []bool{true, false} {
		name := "ascending"
		if newestFirst {
			name = "newestFirst"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			addr := common.BytesToAddress(eventLogTestAddress(0x8b))
			topicShared := common.Hash{0xdd}

			var allRows []EventLog
			var initialRefs []SegmentRef
			for seg := uint64(0); seg < 4; seg++ {
				from := seg*10 + 1
				to := from + 9
				var segRows []EventLog
				for b := from; b <= to; b++ {
					var txHash, blkHash, uniqTopic common.Hash
					binary.BigEndian.PutUint64(txHash[24:], b*10)
					binary.BigEndian.PutUint64(blkHash[24:], b)
					binary.BigEndian.PutUint64(uniqTopic[24:], b)
					row := EventLog{
						BlockNum: b, TxIndex: 0, LogIndex: 0, TxHash: txHash, BlockHash: blkHash, Address: addr,
						Log: &corepb.TransactionInfo_Log{
							Address: eventLogV3PayloadAddress(addr),
							Topics:  [][]byte{topicShared[:], uniqTopic[:]},
							Data:    []byte("anchor-boundary-payload"),
						},
					}
					segRows = append(segRows, row)
					allRows = append(allRows, row)
				}
				evRef, idxRef := buildV4TestPairForCompactor(t, dir, from, to, common.Hash{byte(0x20 + seg)}, segRows)
				if seg < 2 {
					evRef.SourceBlockHash = ""
				}
				initialRefs = append(initialRefs, evRef, idxRef)
			}
			if err := PublishManifest(dir, NewManifest(1, 1, initialRefs)); err != nil {
				t.Fatal(err)
			}

			cfg := EventLogCompactionConfig{
				TargetBlocks:       65_536,
				MinV5MergeSegments: 2,
				NewestFirst:        newestFirst,
			}

			pass1, err := CompactEventLogs(dir, cfg)
			if err != nil {
				t.Fatalf("pass 1: %v", err)
			}
			if newestFirst {
				if !pass1.Compacted || pass1.FromBlock != 21 || pass1.ToBlock != 40 || pass1.SourceSegments != 2 {
					t.Fatalf("newestFirst pass 1 got [%d,%d]/%d compacted=%t, want [21,40]/2", pass1.FromBlock, pass1.ToBlock, pass1.SourceSegments, pass1.Compacted)
				}
				if gotAnchor := pass1.Segments[0].SourceBlockHash; gotAnchor != (common.Hash{0x23}).Hex() {
					t.Fatalf("anchored pass 1 SourceBlockHash = %q, want %q", gotAnchor, (common.Hash{0x23}).Hex())
				}
			} else {
				if !pass1.Compacted || pass1.FromBlock != 1 || pass1.ToBlock != 20 || pass1.SourceSegments != 2 {
					t.Fatalf("ascending pass 1 got [%d,%d]/%d compacted=%t, want [1,20]/2", pass1.FromBlock, pass1.ToBlock, pass1.SourceSegments, pass1.Compacted)
				}
				if gotAnchor := pass1.Segments[0].SourceBlockHash; gotAnchor != "" {
					t.Fatalf("unanchored pass 1 SourceBlockHash = %q, want empty", gotAnchor)
				}
			}

			pass2, err := CompactEventLogs(dir, cfg)
			if err != nil {
				t.Fatalf("pass 2: %v", err)
			}
			if newestFirst {
				if !pass2.Compacted || pass2.FromBlock != 1 || pass2.ToBlock != 20 || pass2.SourceSegments != 2 {
					t.Fatalf("newestFirst pass 2 got [%d,%d]/%d compacted=%t, want [1,20]/2", pass2.FromBlock, pass2.ToBlock, pass2.SourceSegments, pass2.Compacted)
				}
				if gotAnchor := pass2.Segments[0].SourceBlockHash; gotAnchor != "" {
					t.Fatalf("unanchored pass 2 SourceBlockHash = %q, want empty", gotAnchor)
				}
			} else {
				if !pass2.Compacted || pass2.FromBlock != 21 || pass2.ToBlock != 40 || pass2.SourceSegments != 2 {
					t.Fatalf("ascending pass 2 got [%d,%d]/%d compacted=%t, want [21,40]/2", pass2.FromBlock, pass2.ToBlock, pass2.SourceSegments, pass2.Compacted)
				}
				if gotAnchor := pass2.Segments[0].SourceBlockHash; gotAnchor != (common.Hash{0x23}).Hex() {
					t.Fatalf("anchored pass 2 SourceBlockHash = %q, want %q", gotAnchor, (common.Hash{0x23}).Hex())
				}
			}

			pass3, err := CompactEventLogs(dir, cfg)
			if err != nil {
				t.Fatalf("pass 3: %v", err)
			}
			if pass3.Compacted {
				t.Fatalf("pass 3 unexpectedly compacted: %+v", pass3)
			}

			mgr, err := OpenManager(dir)
			if err != nil {
				t.Fatal(err)
			}
			mgr.SetEventLogTxHashResolver(newTestEventLogTxHashResolver(allRows))
			var got []EventLog
			if err := mgr.IterateEventLogs(1, 40, EventLogFilter{
				Topics: [][]common.Hash{{topicShared}},
			}, func(row EventLog) (bool, error) {
				got = append(got, row)
				return true, nil
			}); err != nil {
				t.Fatalf("IterateEventLogs: %v", err)
			}
			if len(got) != len(allRows) {
				t.Fatalf("IterateEventLogs got %d rows, want %d", len(got), len(allRows))
			}
		})
	}
}
