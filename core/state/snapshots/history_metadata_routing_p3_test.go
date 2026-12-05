package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// writeFastV6TestSegment writes a canonical V6 .seg + .idx + V6 .kv triple
// directly without per-segment directory fsync overhead so multi-hundred-source
// routing tests run rapidly under -race while remaining 100% strict-verifiable.
func writeFastV6TestSegment(t *testing.T, dir string, fromTx, toTx uint64, changes ...*rawdb.StateDomainChange) []SegmentRef {
	t.Helper()
	hashByBlock := make(map[uint64]common.Hash, len(changes))
	for _, c := range changes {
		hashByBlock[c.BlockNum] = c.BlockHash
	}
	var txRanges []*rawdb.StateTxRange
	for tx := fromTx; tx <= toTx; tx++ {
		h, ok := hashByBlock[tx]
		if !ok {
			h = common.Hash{byte(tx)}
		}
		txRanges = append(txRanges, &rawdb.StateTxRange{
			BlockNum:   tx,
			BlockHash:  h,
			BeginTxNum: tx,
			EndTxNum:   tx,
		})
	}
	segBytes, idxOffsets, accBytes, err := encodeStateDomainChangeBinarySegmentV6(fromTx, toTx, changes, txRanges)
	if err != nil {
		t.Fatalf("encodeStateDomainChangeBinarySegmentV6 [%d,%d]: %v", fromTx, toTx, err)
	}
	idxBytes, err := encodeStateDomainChangeBinaryIndex(fromTx, toTx, idxOffsets)
	if err != nil {
		t.Fatalf("encodeStateDomainChangeBinaryIndex [%d,%d]: %v", fromTx, toTx, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		t.Fatal(err)
	}
	segRel := stateDomainChangeHistorySegmentPath(fromTx, toTx)
	idxRel := stateDomainChangeBinaryIndexPath(segRel)
	accRel := stateDomainChangeBinaryAccessorPath(segRel)
	writeRef := func(kind SegmentKind, rel string, data []byte, rows uint64) SegmentRef {
		if err := os.WriteFile(filepath.Join(dir, rel), data, 0o600); err != nil {
			t.Fatal(err)
		}
		return SegmentRef{
			Dataset:          SegmentDatasetStateDomainChange,
			Kind:             kind,
			FromTxNum:        fromTx,
			ToTxNum:          toTx,
			AggregationSteps: 1,
			Rows:             rows,
			Size:             uint64(len(data)),
			Checksum:         fmt.Sprintf("sha256:%x", sha256.Sum256(data)),
			Path:             rel,
		}
	}
	return []SegmentRef{
		writeRef(SegmentHistory, segRel, segBytes, uint64(len(changes))),
		writeRef(SegmentInverted, idxRel, idxBytes, uint64(len(idxOffsets))),
		writeRef(SegmentAccessor, accRel, accBytes, uint64(len(changes))),
	}
}

// buildVersionedHistoryPair writes a real V6 .seg and a version-specific .kv
// accessor (V6..V12) sharing the exact dictionary commitment so both
// iterateHistoryRoutingSourceKeys and metadataHistorySourceFilterFast can
// authenticate and scan the pair.
func buildVersionedHistoryPair(t *testing.T, dir string, tag string, fromTx, toTx uint64, changes []*rawdb.StateDomainChange, version uint32) (SegmentRef, SegmentRef) {
	t.Helper()
	var txRanges []*rawdb.StateTxRange
	seenTx := make(map[uint64]struct{}, len(changes))
	for _, c := range changes {
		if _, ok := seenTx[c.TxNum]; ok {
			continue
		}
		seenTx[c.TxNum] = struct{}{}
		txRanges = append(txRanges, &rawdb.StateTxRange{
			BlockNum:   c.BlockNum,
			BlockHash:  c.BlockHash,
			BeginTxNum: c.TxNum,
			EndTxNum:   c.TxNum,
		})
	}
	segBytes, _, v6AccBytes, err := encodeStateDomainChangeBinarySegmentV6(fromTx, toTx, changes, txRanges)
	if err != nil {
		t.Fatalf("encodeStateDomainChangeBinarySegmentV6(%s): %v", tag, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil {
		t.Fatal(err)
	}
	segRel := fmt.Sprintf("history/state-domain-change-%s-v%d.seg", tag, version)
	accRel := fmt.Sprintf("history/state-domain-change-%s-v%d.kv", tag, version)
	if err := os.WriteFile(filepath.Join(dir, segRel), segBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	hRef := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: fromTx,
		ToTxNum:   toTx,
		Rows:      uint64(len(changes)),
		Size:      uint64(len(segBytes)),
		Checksum:  fmt.Sprintf("sha256:%x", sha256.Sum256(segBytes)),
		Path:      segRel,
	}
	if version == stateDomainChangeBinaryVersionV6 {
		if err := os.WriteFile(filepath.Join(dir, accRel), v6AccBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		aRef := SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentAccessor,
			FromTxNum: fromTx,
			ToTxNum:   toTx,
			Rows:      uint64(len(changes)),
			Size:      uint64(len(v6AccBytes)),
			Checksum:  fmt.Sprintf("sha256:%x", sha256.Sum256(v6AccBytes)),
			Path:      accRel,
		}
		return hRef, aRef
	}

	// Recover exact (key, txNum, offset, recordIndex) postings from the canonical V6 pair,
	// sorted in chronological recordIndex order as required by CollectPosting / V11 txRuns.
	entries, err := readStateDomainChangeBinaryAccessorV6Debug(bytes.NewReader(v6AccBytes), uint64(len(v6AccBytes)))
	if err != nil {
		t.Fatalf("readStateDomainChangeBinaryAccessorV6Debug(%s): %v", tag, err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].recordIndex < entries[j].recordIndex })
	b, err := newStateDomainChangeV6Build(etl.Options{TempDir: t.TempDir()}, dir, fmt.Sprintf("p3-%s-v%d", tag, version))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, c := range changes {
		if err := b.CollectKey(c); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.FinishDictionary(); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		keyID, err := b.KeyID(e.key)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.CollectPosting(keyID, e.txNum, e.offset, e.recordIndex); err != nil {
			t.Fatal(err)
		}
	}
	aRef, _, err := b.buildAccessorContextVersion(
		context.Background(),
		dir,
		SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentAccessor,
			FromTxNum: fromTx,
			ToTxNum:   toTx,
			Path:      accRel,
		},
		uint64(len(entries)),
		version,
	)
	if err != nil {
		t.Fatalf("buildAccessorContextVersion(%s, v%d): %v", tag, version, err)
	}
	return hRef, aRef
}

type ownerSectionCountingReaderAt struct {
	r          io.ReaderAt
	ownerStart int64
	ownerEnd   int64
	ownerReads int
	totalReads int
}

func (c *ownerSectionCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.totalReads++
	end := off + int64(len(p))
	if c.ownerStart < c.ownerEnd && off < c.ownerEnd && end > c.ownerStart {
		c.ownerReads++
	}
	return c.r.ReadAt(p, off)
}

func TestMetadataHistoryRoutingP3TailFirstPriorityBeforeCoalesceAndInteriorRepair(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	ownerA := coldBuilderOwner(0xA1)
	ownerB := coldBuilderOwner(0xB2)

	// Build 10 old history segments covering [1..1000] (100 txs each) and
	// 10 uncovered tail history segments covering [1001..2000] (100 txs each).
	var oldRefs []SegmentRef
	for i := uint64(0); i < 10; i++ {
		from := i*100 + 1
		to := from + 99
		changes := []*rawdb.StateDomainChange{
			binaryStateDomainChange(from, from, 1, fmt.Sprintf("old-acct-%d", from)),
		}
		if i == 1 {
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum: to, BlockHash: common.Hash{byte(to), byte(to >> 8)}, TxNum: to, Seq: 2,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1,
				Domain: kvdomains.ContractMetadata, Key: []byte("meta-interior"),
				PrevExists: true, Prev: []byte("interior-v1"),
			})
		}
		oldRefs = append(oldRefs, writeFastV6TestSegment(t, dir, from, to, changes...)...)
	}
	if err := PublishManifest(dir, NewManifest(1, 1000, oldRefs)); err != nil {
		t.Fatal(err)
	}

	// Plant 10 separate small (1-row) metadata routing pages covering [1..1000]
	// so smallPages = 10 >= metadataRoutingCoalesceMinExcess (8).
	for i := uint64(0); i < 10; i++ {
		from := i*100 + 1
		m, err := LoadProductionManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		next := from
		pageRef, built, err := buildMetadataHistoryRoutingWithOptions(ctx, dir, m, 1, from, &next, smallSystemRoutingWorkLimit{}, 0)
		if err != nil || !built || pageRef.Rows != 1 || pageRef.FromTxNum != from || pageRef.ToTxNum != from+99 {
			t.Fatalf("plant small page %d: ref=%+v built=%v err=%v", i, pageRef, built, err)
		}
		if _, err := NewAggregator(dir).Integrate(1, 1000, []SegmentRef{pageRef}); err != nil {
			t.Fatalf("integrate small page %d: %v", i, err)
		}
	}

	// Compact interior [101..200] + [201..300] into [101..300] so the manifest has
	// BOTH stale rows in old small pages AND an uncovered interior segment < 1000.
	comp, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, CompactionConfig{
		MaxSteps:       2,
		DeleteObsolete: false,
	})
	if err != nil || !comp.Merged {
		t.Fatalf("compact interior: %+v err=%v", comp, err)
	}

	// Append 10 uncovered tail history segments covering [1001..2000].
	var tailRefs []SegmentRef
	for i := uint64(0); i < 10; i++ {
		from := 1001 + i*100
		to := from + 99
		changes := []*rawdb.StateDomainChange{
			binaryStateDomainChange(from, from, 1, fmt.Sprintf("tail-acct-%d", from)),
		}
		if i == 0 || i == 9 {
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum: to, BlockHash: common.Hash{byte(to), byte(to >> 8)}, TxNum: to, Seq: 2,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerB, Generation: 2,
				Domain: kvdomains.ContractMetadata, Key: []byte(fmt.Sprintf("meta-tail-%d", i)),
				PrevExists: true, Prev: []byte(fmt.Sprintf("tail-val-%d", i)),
			})
		}
		tailRefs = append(tailRefs, writeFastV6TestSegment(t, dir, from, to, changes...)...)
	}
	if _, err := NewAggregator(dir).Integrate(1, 2000, tailRefs); err != nil {
		t.Fatal(err)
	}

	// Plant a cursor in the interior (101) to prove tail-first ignores interior cursor.
	metadataRoutingRefreshCursor.Lock()
	metadataRoutingRefreshCursor.dir = dir
	metadataRoutingRefreshCursor.nextTx = 101
	metadataRoutingRefreshCursor.Unlock()

	// PASS 1 (idle): Must cover the uncovered tail [1001..2000] FIRST, skipping
	// both coalescing of the 10 old small pages and interior repair of [101..300].
	built, err := refreshMetadataHistoryRoutingContext(ctx, dir, false)
	if err != nil || !built {
		t.Fatalf("pass 1 tail-first refresh: built=%v err=%v", built, err)
	}
	m1, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	metaIdx1, _ := manifestMetadataRoutingRows(manifestLookupView(m1))
	if len(metaIdx1) != 11 {
		t.Fatalf("pass 1 metadata shards = %d, want 11 (10 old uncoalesced + 1 new tail shard)", len(metaIdx1))
	}
	tailShard := m1.Segments[metaIdx1[len(metaIdx1)-1]]
	if tailShard.FromTxNum != 1001 || tailShard.ToTxNum != 2000 || tailShard.Rows != 10 {
		t.Fatalf("pass 1 tail shard = %+v, want [1001..2000] rows=10", tailShard)
	}
	// Verify old small pages [1..1000] were not touched yet.
	for i := 0; i < 10; i++ {
		if m1.Segments[metaIdx1[i]].Rows != 1 || m1.Segments[metaIdx1[i]].ToTxNum > 1000 {
			t.Fatalf("pass 1 unexpectedly modified old page %d: %+v", i, m1.Segments[metaIdx1[i]])
		}
	}
	if err := CheckMetadataHistoryRouting(dir, tailShard); err != nil {
		t.Fatalf("CheckMetadataHistoryRouting(tailShard): %v", err)
	}

	// PASS 2 (idle): Now maxCoveredToTx (2000) >= maxHistoryTo (2000).
	// Must coalesce the fragmented small pages cleanly and drop stale rows from compacted [1..200].
	built, err = refreshMetadataHistoryRoutingContext(ctx, dir, false)
	if err != nil || !built {
		t.Fatalf("pass 2 coalesce refresh: built=%v err=%v", built, err)
	}
	m2, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	metaIdx2, _ := manifestMetadataRoutingRows(manifestLookupView(m2))
	if len(metaIdx2) != 1 {
		t.Fatalf("pass 2 metadata shards = %d, want 1 coalesced shard", len(metaIdx2))
	}
	coalesced := m2.Segments[metaIdx2[0]]
	// 10 old pages had 2 stale rows replaced by compaction + 8 surviving + 10 tail = 18 active rows.
	if coalesced.FromTxNum != 1 || coalesced.ToTxNum != 2000 || coalesced.Rows != 18 {
		t.Fatalf("pass 2 coalesced shard = %+v, want [1..2000] rows=18", coalesced)
	}
	if err := CheckMetadataHistoryRouting(dir, coalesced); err != nil {
		t.Fatalf("CheckMetadataHistoryRouting(coalesced): %v", err)
	}

	// PASS 3 (idle): With tail caught up and coalescing complete, interior compacted
	// segment is now repaired.
	built, err = refreshMetadataHistoryRoutingContext(ctx, dir, false)
	if err != nil || !built {
		t.Fatalf("pass 3 interior repair refresh: built=%v err=%v", built, err)
	}
	m3, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range m3.Segments {
		if ref.Kind == SegmentMetadataHistoryRouting {
			if err := CheckMetadataHistoryRouting(dir, ref); err != nil {
				t.Fatalf("CheckMetadataHistoryRouting(pass 3 %s): %v", ref.Path, err)
			}
		}
	}

	// Verify authoritative end-to-end reads for interior, tail, and absent ContractMetadata keys.
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-interior")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerB, Generation: 2, Domain: kvdomains.ContractMetadata, Key: []byte("meta-tail-0")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerB, Generation: 2, Domain: kvdomains.ContractMetadata, Key: []byte("meta-tail-9")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: ownerB, Generation: 2, Domain: kvdomains.ContractMetadata, Key: []byte("meta-absent")},
	}
	got, err := mgr.FirstStateDomainChangesContext(ctx, 1, 2000, queries)
	if err != nil {
		t.Fatalf("FirstStateDomainChangesContext: %v", err)
	}
	if got[0] == nil || string(got[0].Prev) != "interior-v1" {
		t.Fatalf("interior query = %+v, want interior-v1", got[0])
	}
	if got[1] == nil || string(got[1].Prev) != "tail-val-0" {
		t.Fatalf("tail-0 query = %+v, want tail-val-0", got[1])
	}
	if got[2] == nil || string(got[2].Prev) != "tail-val-9" {
		t.Fatalf("tail-9 query = %+v, want tail-val-9", got[2])
	}
	if got[3] != nil {
		t.Fatalf("absent query = %+v, want nil", got[3])
	}
}

func makeRichMetadataParityChanges(t *testing.T, extraStorageSlots int) []*rawdb.StateDomainChange {
	t.Helper()
	var changes []*rawdb.StateDomainChange
	tx := uint64(1)
	nextRow := func(flat rawdb.StateFlatDomain, owner common.Address, gen uint64, domain kvdomains.KVDomain, key, prev []byte) {
		var bhash common.Hash
		binary.BigEndian.PutUint64(bhash[24:], tx)
		changes = append(changes, &rawdb.StateDomainChange{
			BlockNum:   tx,
			BlockHash:  bhash,
			TxNum:      tx,
			Seq:        1,
			FlatDomain: flat,
			Owner:      owner,
			Generation: gen,
			Domain:     domain,
			Key:        key,
			PrevExists: true,
			Prev:       prev,
		})
		tx++
	}
	makeOwner := func(tag byte, idx int) common.Address {
		var addr common.Address
		addr[0] = common.AddressPrefixMainnet
		sum := sha256.Sum256([]byte(fmt.Sprintf("p3-owner-%02x-%d", tag, idx)))
		copy(addr[1:], sum[:20])
		return addr
	}

	// Shared high-entropy owners appearing across 0x01, 0x02, and 0x03 so
	// V10/V11/V12 owner-dictionary compression beats plain prefix encoding and
	// emits real compactOwners=true key blocks (matching mainnet segments).
	const sharedOwners = 300
	owners := make([]common.Address, sharedOwners)
	for i := range owners {
		owners[i] = makeOwner(0x10, i)
	}

	// 1. 0x01 AccountLatest across 300 high-entropy owners (multiple full 0x01 blocks).
	for i, o := range owners {
		nextRow(rawdb.StateFlatDomainAccountLatest, o, 0, 0, nil, []byte{byte(i), 0x01})
	}

	// 2. 0x02 System* domains under SystemAccountID (>300 keys -> exercises
	// same-(owner,gen) fence skip where nextDomain < ContractMetadata).
	for i := 0; i < 320; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		nextRow(rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, 0, kvdomains.SystemDelegation, k[:], []byte("del"))
	}

	// 3. Hot contract owner (USDT-like): many ContractStorage (0x0100) slots in
	// generation 1 (multiple pure ContractStorage blocks skipped by fence!),
	// immediately followed by ContractMetadata (0x0101), ContractABI (0x0102),
	// and >300 AccountAssetV2 (0x0203) keys (exercises firstDomain > ContractMetadata skip!).
	hotContract := owners[0]
	for i := 0; i < 350+extraStorageSlots; i++ {
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(i))
		nextRow(rawdb.StateFlatDomainKVLatest, hotContract, 1, kvdomains.ContractStorage, slot[:], []byte{byte(i)})
	}
	nextRow(rawdb.StateFlatDomainKVLatest, hotContract, 1, kvdomains.ContractMetadata, []byte("meta"), []byte("hot-meta-gen1"))
	nextRow(rawdb.StateFlatDomainKVLatest, hotContract, 1, kvdomains.ContractMetadata, nil, []byte("hot-meta-empty-key"))
	nextRow(rawdb.StateFlatDomainKVLatest, hotContract, 1, kvdomains.ContractABI, []byte("abi"), []byte("hot-abi"))
	for i := 0; i < 320; i++ {
		nextRow(rawdb.StateFlatDomainKVLatest, hotContract, 1, kvdomains.AccountAssetV2, []byte(fmt.Sprintf("asset-%06d", i)), []byte("a"))
	}
	// Same hot contract, generation 2: storage + metadata at different generation.
	for i := 0; i < 16; i++ {
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(i))
		nextRow(rawdb.StateFlatDomainKVLatest, hotContract, 2, kvdomains.ContractStorage, slot[:], []byte{byte(i)})
	}
	nextRow(rawdb.StateFlatDomainKVLatest, hotContract, 2, kvdomains.ContractMetadata, []byte("meta"), []byte("hot-meta-gen2"))

	// 4. Interleaved shared owners across V10 owner pages with mixed ContractStorage,
	// ContractMetadata (including gen=0, gen=1, gen=MaxUint64, empty logical key),
	// and AccountResourceAux so compactOwners=true blocks contain ContractMetadata
	// at varied positions (including block starts/ends) alongside non-metadata keys.
	for i := 1; i < sharedOwners; i++ {
		o := owners[i]
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(i))
		nextRow(rawdb.StateFlatDomainKVLatest, o, 0, kvdomains.ContractStorage, slot[:], []byte("s"))
		if i%5 == 0 {
			nextRow(rawdb.StateFlatDomainKVLatest, o, 0, kvdomains.ContractMetadata, []byte("m"), []byte("v0"))
		}
		if i%17 == 0 {
			nextRow(rawdb.StateFlatDomainKVLatest, o, math.MaxUint64, kvdomains.ContractMetadata, nil, []byte("vmax"))
		}
		nextRow(rawdb.StateFlatDomainKVLatest, o, 0, kvdomains.AccountResourceAux, nil, []byte("aux"))
	}

	// 5. Repeat a hot ContractMetadata key across multiple txs (multi-posting key).
	multiOwner := owners[7]
	for r := 0; r < 5; r++ {
		nextRow(rawdb.StateFlatDomainKVLatest, multiOwner, 3, kvdomains.ContractMetadata, []byte("multi"), []byte{byte(r)})
	}

	// 6. 0x03 KVGeneration across all 300 shared owners (multiple full 0x03 blocks -> early stop!).
	for i, o := range owners {
		var genVal [8]byte
		binary.BigEndian.PutUint64(genVal[:], uint64(i+1))
		nextRow(rawdb.StateFlatDomainKVGeneration, o, 0, 0, nil, genVal[:])
	}

	return changes
}

func TestMetadataHistoryRoutingP3FastExtractorBitExactParityAcrossVersions(t *testing.T) {
	ctx := context.Background()
	versions := []uint32{
		stateDomainChangeBinaryVersionV6,
		stateDomainChangeBinaryVersionV7,
		stateDomainChangeBinaryAccessorVersionV8,
		stateDomainChangeBinaryAccessorVersionV9,
		stateDomainChangeBinaryAccessorVersionV10,
		stateDomainChangeBinaryAccessorVersionV11,
		stateDomainChangeBinaryAccessorVersionV12,
	}

	changes := makeRichMetadataParityChanges(t, 0)
	fromTx := changes[0].TxNum
	toTx := changes[len(changes)-1].TxNum

	for _, ver := range versions {
		t.Run(fmt.Sprintf("V%d", ver), func(t *testing.T) {
			dir := t.TempDir()
			hRef, aRef := buildVersionedHistoryPair(t, dir, "parity", fromTx, toTx, changes, ver)

			// Verify accessor header version and confirm V10..V12 actually exercise compactOwners blocks.
			accBytes, err := os.ReadFile(filepath.Join(dir, aRef.Path))
			if err != nil {
				t.Fatal(err)
			}
			ah, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(accBytes), uint64(len(accBytes)))
			if err != nil {
				t.Fatal(err)
			}
			if ah.version != ver {
				t.Fatalf("accessor version = %d, want %d", ah.version, ver)
			}
			if ver >= stateDomainChangeBinaryAccessorVersionV10 {
				if ah.owners == nil {
					t.Fatalf("V%d accessor unexpectedly missing V10 owner dictionary", ver)
				}
				blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(bytes.NewReader(accBytes), ah)
				if err != nil {
					t.Fatal(err)
				}
				compactCount := 0
				for _, b := range blocks {
					storedLen := uint64(b.dataLen &^ stateDomainChangeBinaryAccessorV6StoredRaw)
					stored := accBytes[b.dataOff : b.dataOff+storedLen]
					decoded := stored
					if b.dataLen&stateDomainChangeBinaryAccessorV6StoredRaw == 0 {
						_, dec, err := cbCodec()
						if err != nil {
							t.Fatal(err)
						}
						decoded, err = dec.DecodeAll(stored, make([]byte, 0, b.rawLen))
						if err != nil {
							t.Fatal(err)
						}
					}
					if len(decoded) > 0 && decoded[0] == 1 {
						compactCount++
					}
				}
				if compactCount == 0 {
					t.Fatalf("V%d fixture produced 0 compactOwners blocks; test must exercise compactOwners path", ver)
				}
			}

			// Collect exact matching keys via reference full walk vs fast selective walk.
			var fullKeys, fastKeys []string
			if err := iterateHistoryRoutingSourceKeys(ctx, dir, hRef, aRef, func(key []byte) error {
				if metadataRoutingKey(key) {
					fullKeys = append(fullKeys, string(key))
				}
				return nil
			}); err != nil {
				t.Fatalf("V%d full walk: %v", ver, err)
			}
			if err := withAuthenticatedMetadataRoutingDictionary(ctx, dir, hRef, aRef, func(r io.ReaderAt, size uint64, header stateDomainChangeBinaryAccessorV6Header) error {
				return iterateMetadataRoutingDictionaryKeys(ctx, r, size, header, func(key []byte) error {
					fastKeys = append(fastKeys, string(key))
					return nil
				})
			}); err != nil {
				t.Fatalf("V%d fast walk: %v", ver, err)
			}
			if len(fullKeys) == 0 {
				t.Fatal("fixture produced 0 ContractMetadata keys")
			}
			if len(fastKeys) != len(fullKeys) {
				t.Fatalf("V%d key count mismatch: fast=%d full=%d", ver, len(fastKeys), len(fullKeys))
			}
			for i := range fullKeys {
				if fastKeys[i] != fullKeys[i] {
					t.Fatalf("V%d key[%d] mismatch: fast=%x full=%x", ver, i, []byte(fastKeys[i]), []byte(fullKeys[i]))
				}
			}

			// Compare Bloom filters bit-for-bit.
			fullFilter, err := metadataHistorySourceFilter(ctx, dir, hRef, aRef)
			if err != nil {
				t.Fatalf("V%d metadataHistorySourceFilter: %v", ver, err)
			}
			fastFilter, err := metadataHistorySourceFilterFast(ctx, dir, hRef, aRef)
			if err != nil {
				t.Fatalf("V%d metadataHistorySourceFilterFast: %v", ver, err)
			}
			if fastFilter.count != fullFilter.count || !bytes.Equal(fastFilter.bits, fullFilter.bits) {
				t.Fatalf("V%d filter mismatch: fast.count=%d full.count=%d", ver, fastFilter.count, fullFilter.count)
			}
		})
	}

	// Large V12 fixture (>4500 unique keys) to exercise V8+ sparse directory groups
	// (h.sparseLen > 0, >32 blocks) and heavy same-owner ContractStorage fence skipping.
	t.Run("V12_SparseDirectory_4500Keys", func(t *testing.T) {
		dir := t.TempDir()
		largeChanges := makeRichMetadataParityChanges(t, 3200)
		hRef, aRef := buildVersionedHistoryPair(t, dir, "sparse", largeChanges[0].TxNum, largeChanges[len(largeChanges)-1].TxNum, largeChanges, stateDomainChangeBinaryAccessorVersionV12)
		accBytes, err := os.ReadFile(filepath.Join(dir, aRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		ah, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(accBytes), uint64(len(accBytes)))
		if err != nil {
			t.Fatal(err)
		}
		if ah.sparseLen == 0 || ah.blockCount <= historyAccessorSparseStride {
			t.Fatalf("expected sparse directory: blockCount=%d sparseLen=%d", ah.blockCount, ah.sparseLen)
		}
		fullFilter, err := metadataHistorySourceFilter(ctx, dir, hRef, aRef)
		if err != nil {
			t.Fatal(err)
		}
		fastFilter, err := metadataHistorySourceFilterFast(ctx, dir, hRef, aRef)
		if err != nil {
			t.Fatal(err)
		}
		if fastFilter.count != fullFilter.count || !bytes.Equal(fastFilter.bits, fullFilter.bits) {
			t.Fatalf("V12 sparse filter mismatch: fast.count=%d full.count=%d", fastFilter.count, fullFilter.count)
		}
	})

	// Prove V10+ compactOwners blocks with zero ContractMetadata keys perform ZERO
	// reads into the V10 owner dictionary section (completely skipping resolveHistoryOwnerKeys).
	t.Run("V12_CompactOwners_ZeroOwnerReadsWhenNoMetadata", func(t *testing.T) {
		dir := t.TempDir()
		var noMeta []*rawdb.StateDomainChange
		tx := uint64(1)
		for i := 0; i < 300; i++ {
			var owner common.Address
			owner[0] = common.AddressPrefixMainnet
			sum := sha256.Sum256([]byte(fmt.Sprintf("nometa-owner-%d", i)))
			copy(owner[1:], sum[:20])
			var bhash common.Hash
			binary.BigEndian.PutUint64(bhash[24:], tx)
			noMeta = append(noMeta, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: bhash, TxNum: tx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner,
				PrevExists: true, Prev: []byte{byte(i)},
			})
			tx++
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(i))
			noMeta = append(noMeta, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: bhash, TxNum: tx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
				Domain: kvdomains.ContractStorage, Key: slot[:],
				PrevExists: true, Prev: []byte{byte(i)},
			})
			tx++
			noMeta = append(noMeta, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: bhash, TxNum: tx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
				Domain: kvdomains.AccountResourceAux, Key: nil,
				PrevExists: true, Prev: []byte{byte(i)},
			})
			tx++
			var genVal [8]byte
			binary.BigEndian.PutUint64(genVal[:], 1)
			noMeta = append(noMeta, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: bhash, TxNum: tx, Seq: 1,
				FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: owner,
				PrevExists: true, Prev: genVal[:],
			})
			tx++
		}
		_, aRef := buildVersionedHistoryPair(t, dir, "nometa", 1, tx-1, noMeta, stateDomainChangeBinaryAccessorVersionV12)
		accBytes, err := os.ReadFile(filepath.Join(dir, aRef.Path))
		if err != nil {
			t.Fatal(err)
		}
		ah, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(accBytes), uint64(len(accBytes)))
		if err != nil {
			t.Fatal(err)
		}
		if ah.owners == nil {
			t.Fatal("expected V10 owner dictionary")
		}
		counting := &ownerSectionCountingReaderAt{
			r:          bytes.NewReader(accBytes),
			ownerStart: int64(ah.owners.prefixSize),
			ownerEnd:   int64(ah.owners.fileSize),
		}
		visited := 0
		if err := iterateMetadataRoutingDictionaryKeys(ctx, counting, uint64(len(accBytes)), ah, func(_ []byte) error {
			visited++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if visited != 0 {
			t.Fatalf("visited = %d, want 0", visited)
		}
		if counting.ownerReads != 0 {
			t.Fatalf("V10 owner section reads = %d, want 0 when no ContractMetadata keys exist", counting.ownerReads)
		}
	})

	// Edge-case domain distributions (only 0x01, only 0x03, 0x01+0x03 without 0x02, only 0x02 ContractMetadata).
	t.Run("EdgeDomainDistributions", func(t *testing.T) {
		makeAddr := func(i int) common.Address {
			var a common.Address
			a[0] = common.AddressPrefixMainnet
			binary.BigEndian.PutUint32(a[17:21], uint32(i+1))
			return a
		}
		cases := []struct {
			name     string
			wantKeys int
			build    func() []*rawdb.StateDomainChange
		}{
			{
				name:     "only_0x01_accounts",
				wantKeys: 0,
				build: func() []*rawdb.StateDomainChange {
					out := make([]*rawdb.StateDomainChange, 200)
					for i := range out {
						tx := uint64(i + 1)
						out[i] = &rawdb.StateDomainChange{BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: makeAddr(i), PrevExists: true, Prev: []byte{1}}
					}
					return out
				},
			},
			{
				name:     "only_0x03_generations",
				wantKeys: 0,
				build: func() []*rawdb.StateDomainChange {
					out := make([]*rawdb.StateDomainChange, 200)
					for i := range out {
						tx := uint64(i + 1)
						var g [8]byte
						binary.BigEndian.PutUint64(g[:], tx)
						out[i] = &rawdb.StateDomainChange{BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: makeAddr(i), PrevExists: true, Prev: g[:]}
					}
					return out
				},
			},
			{
				name:     "0x01_and_0x03_straddling_no_0x02",
				wantKeys: 0,
				build: func() []*rawdb.StateDomainChange {
					out := make([]*rawdb.StateDomainChange, 0, 260)
					tx := uint64(1)
					for i := 0; i < 130; i++ {
						out = append(out, &rawdb.StateDomainChange{BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: makeAddr(i), PrevExists: true, Prev: []byte{1}})
						tx++
					}
					for i := 0; i < 130; i++ {
						var g [8]byte
						binary.BigEndian.PutUint64(g[:], tx)
						out = append(out, &rawdb.StateDomainChange{BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: makeAddr(i), PrevExists: true, Prev: g[:]})
						tx++
					}
					return out
				},
			},
			{
				name:     "only_0x02_metadata_starts_at_block0",
				wantKeys: 200,
				build: func() []*rawdb.StateDomainChange {
					out := make([]*rawdb.StateDomainChange, 200)
					for i := range out {
						tx := uint64(i + 1)
						out[i] = &rawdb.StateDomainChange{BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: makeAddr(i), Generation: 0, Domain: kvdomains.ContractMetadata, Key: nil, PrevExists: true, Prev: []byte{byte(i)}}
					}
					return out
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				cs := tc.build()
				hRef, aRef := buildVersionedHistoryPair(t, dir, tc.name, cs[0].TxNum, cs[len(cs)-1].TxNum, cs, stateDomainChangeBinaryAccessorVersionV12)
				fullF, err := metadataHistorySourceFilter(ctx, dir, hRef, aRef)
				if err != nil {
					t.Fatal(err)
				}
				fastF, err := metadataHistorySourceFilterFast(ctx, dir, hRef, aRef)
				if err != nil {
					t.Fatal(err)
				}
				if int(fastF.count) != tc.wantKeys || fastF.count != fullF.count || !bytes.Equal(fastF.bits, fullF.bits) {
					t.Fatalf("%s mismatch: fast=%d full=%d want=%d", tc.name, fastF.count, fullF.count, tc.wantKeys)
				}
			})
		}
	})

	// Fail-closed authentication: tampered .kv checksum, bad .seg commitment, canceled ctx.
	t.Run("FailClosedAuthenticationAndCancel", func(t *testing.T) {
		dir := t.TempDir()
		hRef, aRef := buildVersionedHistoryPair(t, dir, "auth", fromTx, toTx, changes, stateDomainChangeBinaryAccessorVersionV12)

		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := metadataHistorySourceFilterFast(cancelCtx, dir, hRef, aRef); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
		}

		// Tamper with a byte in .kv without updating aRef.Checksum.
		accPath := filepath.Join(dir, aRef.Path)
		raw, err := os.ReadFile(accPath)
		if err != nil {
			t.Fatal(err)
		}
		tampered := append([]byte(nil), raw...)
		tampered[len(tampered)-1] ^= 0xff
		if err := os.WriteFile(accPath, tampered, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := metadataHistorySourceFilterFast(ctx, dir, hRef, aRef); err == nil {
			t.Fatal("tampered .kv accepted by metadataHistorySourceFilterFast")
		}
		if err := os.WriteFile(accPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}

		// Tamper with .seg dictionary commitment byte (right after fixed header).
		segPath := filepath.Join(dir, hRef.Path)
		segRaw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatal(err)
		}
		segTampered := append([]byte(nil), segRaw...)
		segTampered[stateDomainChangeBinaryHeaderSize] ^= 0x01
		if err := os.WriteFile(segPath, segTampered, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := metadataHistorySourceFilterFast(ctx, dir, hRef, aRef); err == nil {
			t.Fatal("mismatched .seg dictionary commitment accepted by metadataHistorySourceFilterFast")
		}
	})
}

func TestMetadataHistoryRoutingP3FullShardBuildIdleSinglePassAndCheck(t *testing.T) {
	ctx := context.Background()
	const totalSources = 320 // > 256 (metadataRoutingPageSources), <= 2048 (metadataRoutingMaxShardSources)
	metaOwner := coldBuilderOwner(0xDD)

	populateDir := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		var refs []SegmentRef
		for tx := uint64(1); tx <= totalSources; tx++ {
			changes := []*rawdb.StateDomainChange{
				binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("acct-%d", tx)),
			}
			if tx == 1 || tx == 100 || tx == 257 || tx == totalSources {
				changes = append(changes, &rawdb.StateDomainChange{
					BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 2,
					FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: metaOwner, Generation: 1,
					Domain: kvdomains.ContractMetadata, Key: []byte(fmt.Sprintf("meta-%d", tx)),
					PrevExists: true, Prev: []byte(fmt.Sprintf("val-%d", tx)),
				})
			}
			refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, changes...)...)
		}
		if err := PublishManifest(dir, NewManifest(1, totalSources, refs)); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	// Idle mode: single pass must build ALL 320 (>256) sources directly into one shard.
	idleDir := populateDir(t)
	built, err := refreshMetadataHistoryRoutingContext(ctx, idleDir, false)
	if err != nil || !built {
		t.Fatalf("idle full-shard refresh: built=%v err=%v", built, err)
	}
	mIdle, err := LoadProductionManifest(idleDir)
	if err != nil {
		t.Fatal(err)
	}
	idleIdx, _ := manifestMetadataRoutingRows(manifestLookupView(mIdle))
	if len(idleIdx) != 1 {
		t.Fatalf("idle metadata shards = %d, want 1", len(idleIdx))
	}
	shard := mIdle.Segments[idleIdx[0]]
	if shard.FromTxNum != 1 || shard.ToTxNum != totalSources || shard.Rows != totalSources {
		t.Fatalf("idle shard = %+v, want [1..%d] rows=%d", shard, totalSources, totalSources)
	}
	// Independent strict full-dictionary CheckMetadataHistoryRouting must pass.
	if err := CheckMetadataHistoryRouting(idleDir, shard); err != nil {
		t.Fatalf("CheckMetadataHistoryRouting(idle shard): %v", err)
	}

	// End-to-end authoritative queries across the full >256-source shard.
	mgr, err := OpenManager(idleDir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	queries := []StateHistoryQuery{
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: metaOwner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-1")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: metaOwner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-257")},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: metaOwner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte(fmt.Sprintf("meta-%d", totalSources))},
		{FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: metaOwner, Generation: 1, Domain: kvdomains.ContractMetadata, Key: []byte("meta-missing")},
	}
	got, err := mgr.FirstStateDomainChangesContext(ctx, 1, totalSources, queries)
	if err != nil {
		t.Fatal(err)
	}
	if got[0] == nil || string(got[0].Prev) != "val-1" || got[1] == nil || string(got[1].Prev) != "val-257" || got[2] == nil || string(got[2].Prev) != fmt.Sprintf("val-%d", totalSources) || got[3] != nil {
		t.Fatalf("unexpected query results: %+v", got)
	}

	// Busy mode: conservative limit stays capped at metadataRoutingPageSources (256).
	busyDir := populateDir(t)
	built, err = refreshMetadataHistoryRoutingContext(ctx, busyDir, true)
	if err != nil || !built {
		t.Fatalf("busy refresh: built=%v err=%v", built, err)
	}
	mBusy, err := LoadProductionManifest(busyDir)
	if err != nil {
		t.Fatal(err)
	}
	busyIdx, _ := manifestMetadataRoutingRows(manifestLookupView(mBusy))
	if len(busyIdx) != 1 {
		t.Fatalf("busy metadata shards = %d, want 1", len(busyIdx))
	}
	busyShard := mBusy.Segments[busyIdx[0]]
	if busyShard.FromTxNum != 1 || busyShard.ToTxNum != metadataRoutingPageSources || busyShard.Rows != metadataRoutingPageSources {
		t.Fatalf("busy shard = %+v, want [1..%d] rows=%d", busyShard, metadataRoutingPageSources, metadataRoutingPageSources)
	}
}

func TestMetadataHistoryRoutingP3ParallelWaveErrorNotMaskedBySiblingCancel(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	var refs []SegmentRef
	for tx := uint64(1); tx <= 32; tx++ {
		refs = append(refs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("acct-%d", tx)))...)
	}
	m := NewManifest(1, 32, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	// Corrupt one accessor mid-wave (tx=10).
	for _, ref := range m.Segments {
		if ref.Kind == SegmentAccessor && ref.FromTxNum == 10 {
			p := filepath.Join(dir, ref.Path)
			data, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			data[len(data)-1] ^= 0x55
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	_, built, _, err := buildMetadataHistoryRoutingInternal(ctx, dir, m, 32, 0, nil, smallSystemRoutingWorkLimit{bytes: metadataRoutingIdleMaxBytes, duration: metadataRoutingIdleMaxDuration}, 0, true)
	if built || err == nil {
		t.Fatalf("expected error on corrupt accessor in parallel wave, got built=%v err=%v", built, err)
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("corrupt accessor error was masked by sibling waveCancel: %v", err)
	}
}

func TestMetadataHistoryRoutingP3BusyTailFirstWithLargeTailAndInteriorGap(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0xEE)

	// Build 10 old segments [1..10], cover them with a single metadata page [1..10],
	// then compact [1..2] to create an uncovered interior segment below maxCoveredToTx=10.
	var oldRefs []SegmentRef
	for tx := uint64(1); tx <= 10; tx++ {
		oldRefs = append(oldRefs, writeFastV6TestSegment(t, dir, tx, tx, binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("old-%d", tx)))...)
	}
	if err := PublishManifest(dir, NewManifest(1, 10, oldRefs)); err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	m = addMetadataRouting(t, dir, m, 256)
	if comp, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, CompactionConfig{MaxSteps: 2, DeleteObsolete: false}); err != nil || !comp.Merged {
		t.Fatalf("compact [1..2]: %+v err=%v", comp, err)
	}

	// Append 70 (>= systemHistoryRoutingMaxNewSources = 64) uncovered tail segments [11..80].
	var tailRefs []SegmentRef
	for tx := uint64(11); tx <= 80; tx++ {
		changes := []*rawdb.StateDomainChange{binaryStateDomainChange(tx, tx, 1, fmt.Sprintf("tail-%d", tx))}
		if tx == 80 {
			changes = append(changes, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: common.Hash{byte(tx)}, TxNum: tx, Seq: 2,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner, Generation: 1,
				Domain: kvdomains.ContractMetadata, Key: []byte("tail-80"),
				PrevExists: true, Prev: []byte("v80"),
			})
		}
		tailRefs = append(tailRefs, writeFastV6TestSegment(t, dir, tx, tx, changes...)...)
	}
	if _, err := NewAggregator(dir).Integrate(1, 80, tailRefs); err != nil {
		t.Fatal(err)
	}

	// Busy mode with >= 64 uncovered tail sources must prioritize covering the tail [11..80]
	// BEFORE repairing interior compacted [1..2].
	built, err := refreshMetadataHistoryRoutingContext(ctx, dir, true)
	if err != nil || !built {
		t.Fatalf("busy tail-first refresh: built=%v err=%v", built, err)
	}
	after, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	idx, _ := manifestMetadataRoutingRows(manifestLookupView(after))
	if len(idx) != 2 {
		t.Fatalf("metadata shards after busy tail-first = %d, want 2", len(idx))
	}
	tailShard := after.Segments[idx[1]]
	if tailShard.FromTxNum != 11 || tailShard.ToTxNum != 80 || tailShard.Rows != 70 {
		t.Fatalf("busy tail shard = %+v, want [11..80] rows=70", tailShard)
	}
	if err := CheckMetadataHistoryRouting(dir, tailShard); err != nil {
		t.Fatalf("CheckMetadataHistoryRouting(busy tail shard): %v", err)
	}
}
