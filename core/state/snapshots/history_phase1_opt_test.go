package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func buildSyntheticSystemRoutingBinary(t *testing.T, numSources, numKeys int) ([]byte, SegmentRef, [][]byte) {
	t.Helper()
	var buf bytes.Buffer
	buf.Write(systemHistoryRoutingMagic[:])
	var hdr [32]byte
	binary.BigEndian.PutUint32(hdr[0:4], 2) // version 2 (storagePrefixes)
	binary.BigEndian.PutUint32(hdr[4:8], uint32(numSources))
	binary.BigEndian.PutUint32(hdr[8:12], uint32(numKeys))
	binary.BigEndian.PutUint32(hdr[12:16], 0)
	binary.BigEndian.PutUint64(hdr[16:24], 1)
	binary.BigEndian.PutUint64(hdr[24:32], uint64(numSources*10))
	buf.Write(hdr[:])

	for i := 0; i < numSources; i++ {
		var id [32]byte
		binary.BigEndian.PutUint64(id[0:8], uint64(i+1))
		buf.Write(id[:])
	}
	width := (numSources + 7) / 8
	keys := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		// 31-byte ContractStorage prefix key: flat(1) + owner(20) + gen(8) + domain(2)
		k := make([]byte, 31)
		k[0] = byte(rawdb.StateFlatDomainKVLatest)
		binary.BigEndian.PutUint64(k[13:21], uint64(i+1))
		binary.BigEndian.PutUint64(k[21:29], 1)
		binary.BigEndian.PutUint16(k[29:31], uint16(kvdomains.ContractStorage))
		keys[i] = k

		var klen [2]byte
		binary.BigEndian.PutUint16(klen[:], uint16(len(k)))
		buf.Write(klen[:])
		buf.Write(k)

		if i%3 == 0 && width > 4 {
			// Mode 1: sparse uint32 column list (strictly increasing, < width bytes).
			buf.WriteByte(1)
			var plen [4]byte
			binary.BigEndian.PutUint32(plen[:], 4)
			buf.Write(plen[:])
			var col [4]byte
			binary.BigEndian.PutUint32(col[:], uint32(i%numSources))
			buf.Write(col[:])
		} else {
			// Mode 0: dense bitmap.
			buf.WriteByte(0)
			var plen [4]byte
			binary.BigEndian.PutUint32(plen[:], uint32(width))
			buf.Write(plen[:])
			bm := make([]byte, width)
			c := i % numSources
			bm[c/8] |= 1 << uint(c%8)
			buf.Write(bm)
		}
	}
	data := buf.Bytes()
	sum := sha256.Sum256(data)
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentSystemHistoryRouting,
		FromTxNum: 1,
		ToTxNum:   uint64(numSources * 10),
		Rows:      uint64(numKeys),
		Size:      uint64(len(data)),
		Checksum:  fmt.Sprintf("sha256:%x", sum),
		Path:      fmt.Sprintf("history/system-routing-1-%d-%x.route", numSources*10, sum),
	}
	return data, ref, keys
}

func TestSystemHistoryRoutingIndexSelectKeysMatchesFullDecode(t *testing.T) {
	data, ref, keys := buildSyntheticSystemRoutingBinary(t, 128, 257)
	full, err := decodeHistoryRoutingFamilySelected(context.Background(), data, ref, false, nil)
	if err != nil {
		t.Fatalf("full decode: %v", err)
	}
	_, idx, err := decodeHistoryRoutingFamilyIndexed(context.Background(), data, ref, false, map[string]bool{})
	if err != nil {
		t.Fatalf("indexed decode: %v", err)
	}
	if len(idx.blockOffsets) != (257+systemRoutingIndexStride-1)/systemRoutingIndexStride {
		t.Fatalf("blockOffsets len = %d", len(idx.blockOffsets))
	}

	// Build probe keys covering boundaries: before-first, index 0, 15, 16, 17,
	// mid-stride, last (256), in-between missing, and after-last.
	beforeFirst := append([]byte(nil), keys[0]...)
	beforeFirst[20] = 0
	afterLast := append([]byte(nil), keys[len(keys)-1]...)
	afterLast[12] = 1
	between := append([]byte(nil), keys[32]...)
	between[28] = 2 // gen=2 sits between keys[32] (gen=1) and keys[33]

	probes := [][]byte{
		beforeFirst,
		keys[0],
		keys[1],
		keys[15],
		keys[16],
		keys[17],
		keys[31],
		keys[32],
		between,
		keys[128],
		keys[255],
		keys[256],
		afterLast,
	}

	// Exercise concurrent readers under -race against the shared immutable index.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, probe := range probes {
				wanted := map[string]bool{string(probe): true}
				got, err := idx.selectKeys(context.Background(), wanted)
				if err != nil {
					t.Errorf("selectKeys: %v", err)
					return
				}
				wantMembers := full.keys[string(probe)]
				gotMembers := got.keys[string(probe)]
				if !bytes.Equal(gotMembers, wantMembers) {
					t.Errorf("key %x mismatch: got %x want %x", probe, gotMembers, wantMembers)
					return
				}
				if got.storagePrefixes != full.storagePrefixes || len(got.sources) != len(full.sources) || len(got.columns) != len(full.columns) {
					t.Errorf("metadata mismatch on indexed view")
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestImmutableReadCacheSystemRoutingUsesIndexedLookupForLargeFiles(t *testing.T) {
	// Generate a > 4 MiB system-routing file (> immutableSystemRoutingFullDecodeMaxBytes)
	// so ImmutableReadCache takes the indexed raw path instead of full decode.
	// 128 sources (~16B bitmap) + 31B key + 7B framing ≈ 54B/key -> 90,000 keys ≈ 4.8 MiB.
	dir := t.TempDir()
	data, ref, keys := buildSyntheticSystemRoutingBinary(t, 128, 90_000)
	if len(data) <= immutableSystemRoutingFullDecodeMaxBytes {
		t.Fatalf("synthetic file size %d <= %d", len(data), immutableSystemRoutingFullDecodeMaxBytes)
	}
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ref.Path), data, 0600); err != nil {
		t.Fatal(err)
	}

	cache := newImmutableReadCache(dir, DefaultImmutableReadCacheConfig())
	defer cache.Close()

	// Miss: loads raw bytes and builds the stride-16 index.
	k1 := string(keys[12345])
	r1, err := cache.loadSystemRoutingForKeys(context.Background(), dir, ref, map[string]bool{k1: true})
	if err != nil {
		t.Fatalf("miss load: %v", err)
	}
	if len(r1.keys[k1]) == 0 {
		t.Fatalf("expected hit for key %x on miss load", keys[12345])
	}

	// Verify entry stored indexed view.
	cache.mu.Lock()
	elem := cache.sysEntries[makeImmutableSystemRoutingKey(ref)]
	var hasIndexed bool
	if elem != nil {
		hasIndexed = elem.Value.(*immutableSystemRoutingEntry).indexed != nil
	}
	cache.mu.Unlock()
	if !hasIndexed {
		t.Fatal("expected ImmutableReadCache to retain systemHistoryRoutingIndex for >4 MiB file")
	}

	// Hit: resolves different keys strictly through indexed O(log K) path.
	k2 := string(keys[89999])
	r2, err := cache.loadSystemRoutingForKeys(context.Background(), dir, ref, map[string]bool{k2: true})
	if err != nil {
		t.Fatalf("indexed hit load: %v", err)
	}
	if len(r2.keys[k2]) == 0 {
		t.Fatalf("expected hit for key %x on indexed load", keys[89999])
	}
	stats := cache.Stats()
	if stats.SystemMisses != 1 || stats.SystemHits != 1 {
		t.Fatalf("cache stats = %+v, want 1 miss / 1 hit", stats)
	}
}

func TestHistorySourceTableTxWindowAndMonotonicAccountCursor(t *testing.T) {
	refs := make([]SegmentRef, 0, 200)
	for i := uint64(0); i < 100; i++ {
		from := i*10 + 1
		to := from + 9
		h := SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: from,
			ToTxNum:   to,
			Path:      fmt.Sprintf("history/state-domain-change-%d-%d.seg", from, to),
			Size:      100,
		}
		a := SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentAccessor,
			FromTxNum: from,
			ToTxNum:   to,
			Path:      fmt.Sprintf("history/state-domain-change-%d-%d.kv", from, to),
			Size:      50,
		}
		refs = append(refs, h, a)
	}
	m := manifestLookupView(NewManifest(1, 1000, refs))
	tab := manifestHistorySources(m)
	if tab == nil || !tab.sortedByTx || len(tab.sources) != 100 {
		t.Fatalf("expected sorted 100-source table, got %+v", tab)
	}

	lo, hi := tab.txWindow(m, 255, 605)
	if lo != 25 || hi != 61 {
		t.Fatalf("txWindow(255, 605) = [%d, %d), want [25, 61)", lo, hi)
	}
	// Empty ranges outside manifest bounds.
	if lo, hi := tab.txWindow(m, 1001, 2000); lo != hi {
		t.Fatalf("expected empty right window, got [%d, %d)", lo, hi)
	}

	// Build a two-shard accountHistoryRoutingSet where shard 0 covers [1..500]
	// with bound=100 (skippable for from=255) and shard 1 covers [501..1000]
	// with bound=700 (not skippable until h.FromTxNum > 700).
	covered0 := make(map[[32]byte]struct{}, 50)
	covered1 := make(map[[32]byte]struct{}, 50)
	for i, s := range tab.sources {
		if i < 50 {
			covered0[s.id] = struct{}{}
		} else {
			covered1[s.id] = struct{}{}
		}
	}
	owner := coldBuilderOwner(0x12)
	lookup := append([]byte{byte(rawdb.StateFlatDomainAccountLatest)}, owner.AccountID().Bytes()...)
	set := &accountHistoryRoutingSet{
		shards: []accountRoutingShardReader{
			{
				ref:    SegmentRef{FromTxNum: 1, ToTxNum: 500},
				reader: &stubAccountRoutingLookup{covered: covered0, bound: 100, found: true},
			},
			{
				ref:    SegmentRef{FromTxNum: 501, ToTxNum: 1000},
				reader: &stubAccountRoutingLookup{covered: covered1, bound: 700, found: true},
			},
		},
	}
	q := []historyCandidateQuery{{
		query:  StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner},
		lookup: lookup,
	}}
	got, err := historyCandidates(context.Background(), "", m, 255, 900, q, nil, nil, set, nil)
	if err != nil {
		t.Fatalf("historyCandidates: %v", err)
	}
	// Shard 0 [251..500] skipped (from=255 > bound=100).
	// Shard 1 keeps [501..700] (20 segments: indices 50..69), skips [701..900] (h.FromTxNum > 700).
	if len(got) != 20 {
		t.Fatalf("candidates len = %d, want 20", len(got))
	}
	if m.Segments[got[0].row].FromTxNum != 501 || m.Segments[got[len(got)-1].row].ToTxNum != 700 {
		t.Fatalf("candidate range = [%d..%d], want [501..700]", m.Segments[got[0].row].FromTxNum, m.Segments[got[len(got)-1].row].ToTxNum)
	}
	// Confirm each overlapping shard was looked up at most once (not 65 times!).
	if got0 := set.shards[0].reader.(*stubAccountRoutingLookup).lookups; got0 != 1 {
		t.Fatalf("shard 0 lookup calls = %d, want 1", got0)
	}
	if got1 := set.shards[1].reader.(*stubAccountRoutingLookup).lookups; got1 != 1 {
		t.Fatalf("shard 1 lookup calls = %d, want 1", got1)
	}
}

type stubAccountRoutingLookup struct {
	covered map[[32]byte]struct{}
	bound   uint64
	mask    uint64
	found   bool
	lookups int
}

func (s *stubAccountRoutingLookup) coveredSource(id [32]byte) bool {
	_, ok := s.covered[id]
	return ok
}

func (s *stubAccountRoutingLookup) coveredSourceIndex(id [32]byte) (uint16, bool) {
	_, ok := s.covered[id]
	return 0, ok
}

func (s *stubAccountRoutingLookup) lookup(context.Context, []byte) (uint64, uint64, bool, error) {
	s.lookups++
	mask := s.mask
	if mask == 0 && s.found {
		mask = ^uint64(0)
	}
	return s.bound, mask, s.found, nil
}

func (s *stubAccountRoutingLookup) Close() error { return nil }

func TestIdleCompactionFairShareYieldsToStage2AfterTwoLightRoutingTurns(t *testing.T) {
	dir, m := smallManyRoutingFixture(t)
	// Mark all 70 history trios as step=2 so only Stage-2 idle compaction
	// (not BusyLeafOnly) can merge them, while small-system, metadata, and
	// heavy routing all have pending uncovered work.
	for i := range m.Segments {
		if m.Segments[i].normalizedDataset() == SegmentDatasetStateDomainChange {
			m.Segments[i].AggregationSteps = 2
		}
	}
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	refs := append([]SegmentRef(nil), m.Segments...)

	r := NewRunner(nil, Config{
		Enabled:             true,
		Dir:                 dir,
		HistoryDataset:      SegmentDatasetStateDomainChange,
		HistoryCatchupMode:  HistoryCatchupThroughput,
		CompactMaxSteps:     1024,
		MaxCompactionPasses: 1,
		HeavyWorkGate:       maintenance.NewHeavyWorkGate(),
		MetricsNamespace:    "test/" + t.Name(),
	})
	t.Cleanup(r.cancel)

	// Turns 1 & 2: light routing (small-system + metadata), matching
	// TestHistoryRoutingBootstrapMaintenanceDoesNotStarveMetadata.
	t1, err := r.compactHistory(context.Background(), false)
	if err != nil || !t1.RoutingBuilt || t1.Merged {
		t.Fatalf("turn 1 = %+v err=%v, want RoutingBuilt", t1, err)
	}
	t2, err := r.compactHistory(context.Background(), false)
	if err != nil || !t2.RoutingBuilt || t2.Merged {
		t.Fatalf("turn 2 = %+v err=%v, want RoutingBuilt", t2, err)
	}
	// Turn 3: idle fair-share yields to Stage-2 coarse history compaction instead
	// of letting ongoing light/heavy routing starve merges indefinitely.
	t3, err := r.compactHistory(context.Background(), false)
	if err != nil || !t3.Merged || t3.RoutingBuilt {
		t.Fatalf("turn 3 = %+v err=%v, want Stage-2 Merged", t3, err)
	}
	if t3.AggregationSteps < 4 {
		t.Fatalf("turn 3 AggregationSteps = %d, want >= 4", t3.AggregationSteps)
	}
	next, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(next.Segments, refs) {
		t.Fatal("manifest did not advance after routing + Stage-2 compaction")
	}
}
