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
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

// buildP3AuthenticatedV6Pair creates a valid V6 .seg file paired with a .kv
// accessor encoded at an exact target version (V9/V10/V11/V12) containing the
// given raw dictionary keys and posting repetitions.
func buildP3AuthenticatedV6Pair(
	t *testing.T,
	dir string,
	name string,
	version uint32,
	fromTx, toTx uint64,
	keys [][]byte,
	extraPostingsPerFirst int,
) (SegmentRef, SegmentRef, stateDomainChangeBinaryAccessorV6Header) {
	t.Helper()
	ctx := context.Background()

	b, err := newStateDomainChangeV6Build(etl.Options{TempDir: filepath.Join(dir, "etl")}, dir, name)
	if err != nil {
		t.Fatalf("newStateDomainChangeV6Build: %v", err)
	}
	defer b.Close()

	for _, k := range keys {
		if err := b.CollectLogicalKey(k); err != nil {
			t.Fatalf("CollectLogicalKey: %v", err)
		}
	}
	if err := b.FinishDictionaryContext(ctx); err != nil {
		t.Fatalf("FinishDictionaryContext: %v", err)
	}

	type postingSpec struct {
		key []byte
		tx  uint64
	}
	var specs []postingSpec
	for i, k := range keys {
		tx := fromTx + uint64(i)%(toTx-fromTx+1)
		specs = append(specs, postingSpec{key: k, tx: tx})
	}
	// Add multi-posting records on early keys so V11 keeps V11 encoding
	// (recordCount > keyCount) and exercises framed multi-posting lists.
	for i := 0; i < min(len(keys), 8); i++ {
		for rep := 0; rep < extraPostingsPerFirst; rep++ {
			specs = append(specs, postingSpec{key: keys[i], tx: toTx})
		}
	}

	// Collect postings in strictly non-decreasing txNum and strictly increasing
	// offset/recordIndex order.
	// Sort specs by txNum ascending so txRuns stay monotonic.
	for i := 1; i < len(specs); i++ {
		for j := i; j > 0 && specs[j].tx < specs[j-1].tx; j-- {
			specs[j], specs[j-1] = specs[j-1], specs[j]
		}
	}
	off := uint64(stateDomainChangeBinaryHeaderSize + stateDomainChangeBinaryV6DictionaryCommitmentSize + 8)
	for recIdx, sp := range specs {
		keyID, err := b.KeyID(sp.key)
		if err != nil {
			t.Fatalf("KeyID: %v", err)
		}
		if err := b.CollectPosting(keyID, sp.tx, off, uint64(recIdx)); err != nil {
			t.Fatalf("CollectPosting: %v", err)
		}
		off += 40
	}

	recordCount := uint64(len(specs))
	accRelPath := fmt.Sprintf("history/%s-v%d.kv", name, version)
	accRef, _, err := b.buildAccessorContextVersion(ctx, dir, SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentAccessor,
		FromTxNum: fromTx,
		ToTxNum:   toTx,
		Path:      accRelPath,
	}, recordCount, version)
	if err != nil {
		t.Fatalf("buildAccessorContextVersion(v%d): %v", version, err)
	}

	accBytes, err := os.ReadFile(filepath.Join(dir, accRef.Path))
	if err != nil {
		t.Fatalf("read accessor: %v", err)
	}
	ah, err := decodeStateDomainChangeBinaryAccessorKeyHeader(bytes.NewReader(accBytes), uint64(len(accBytes)))
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}

	// Build a minimal valid V6 .seg committing to the exact dictionaryDigest.
	var segBuf bytes.Buffer
	writeStateDomainChangeBinaryHeaderVersion(&segBuf, stateDomainChangeBinarySegmentMagic, fromTx, toTx, recordCount, stateDomainChangeBinaryVersionV6)
	if err := writeStateDomainChangeBinaryV6DictionaryCommitment(&segBuf, b.dictionaryDigest); err != nil {
		t.Fatalf("write dict commitment: %v", err)
	}
	// 8-byte tx-range table count = 0, followed by recordCount*4 bytes so
	// openStateDomainChangeBinarySegmentSequentialReader sanity checks pass.
	segBuf.Write(make([]byte, 8+recordCount*4))
	segBytes := segBuf.Bytes()
	segRelPath := fmt.Sprintf("history/%s-v%d.seg", name, version)
	if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, segRelPath)), 0o755); err != nil {
		t.Fatalf("mkdir history: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, segRelPath), segBytes, 0o600); err != nil {
		t.Fatalf("write seg: %v", err)
	}
	segSum := sha256.Sum256(segBytes)
	segRef := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: fromTx,
		ToTxNum:   toTx,
		Rows:      recordCount,
		Size:      uint64(len(segBytes)),
		Path:      segRelPath,
		Checksum:  fmt.Sprintf("sha256:%x", segSum),
	}
	return segRef, accRef, ah
}

func makeP3Owner(i uint64) common.Address {
	sum := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("p3-owner-"), i))
	var addr common.Address
	addr[0] = common.AddressPrefixMainnet
	copy(addr[1:], sum[:20])
	return addr
}

func TestHistoryRoutingP3_KVRangeScanBitExactParityAcrossV9ToV12(t *testing.T) {
	ctx := context.Background()

	// Build a rich mixed keyset sharing the same 600 owners across domains so
	// V10/V11/V12 genuinely activate compact owner dictionaries AND >32 blocks
	// exercise the sparse block directory:
	//   - 200 legacy 0x00 keys (21 bytes, sharing owners[0..199])
	//   - 600 valid 0x01 AccountLatest keys (21 bytes) + 16 non-21B 0x01 keys
	//   - 6,000 0x02 KVLatest keys across owners[0..599] (ContractStorage,
	//     ContractMetadata, AccountAssetV2) spanning ~47 dictionary blocks
	//   - 600 valid 0x03 KVGeneration keys (21 bytes)
	//   - 200 legacy 0x04 / 'k' keys (21+ bytes, sharing owners[0..199])
	buildMixed21PlusKeys := func() [][]byte {
		const numOwners = 600
		owners := make([]common.Address, numOwners)
		for i := range owners {
			owners[i] = makeP3Owner(uint64(i))
		}
		var keys [][]byte
		for i := 0; i < 200; i++ {
			id := owners[i].AccountID()
			k := make([]byte, 21)
			k[0] = 0x00
			copy(k[1:], id[:])
			keys = append(keys, k)
		}
		for i := 0; i < numOwners; i++ {
			keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, owners[i], 0, 0, nil))
		}
		// Malformed length-25 keys starting with 0x01: range scan visits them,
		// accountRoutingKey rejects them identically to full scan.
		for i := 0; i < 16; i++ {
			id := owners[i].AccountID()
			k := make([]byte, 25)
			k[0] = byte(rawdb.StateFlatDomainAccountLatest)
			copy(k[1:21], id[:])
			binary.BigEndian.PutUint32(k[21:], uint32(i+1))
			keys = append(keys, k)
		}
		// 6,000 0x02 keys across the same 600 owners (10 keys/owner -> ~47 blocks).
		for i := uint64(0); i < 6000; i++ {
			owner := owners[i%numOwners]
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], i)
			switch i % 6 {
			case 0, 1, 2, 3:
				keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slot[:]))
			case 4:
				keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractMetadata, []byte(fmt.Sprintf("meta-%d", i))))
			case 5:
				keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.AccountAssetV2, []byte(fmt.Sprintf("asset-%d", i))))
			}
		}
		for i := 0; i < numOwners; i++ {
			keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVGeneration, owners[i], 0, 0, nil))
		}
		for i := 0; i < 100; i++ {
			id := owners[i].AccountID()
			k := make([]byte, 21)
			k[0] = 0x04
			copy(k[1:], id[:])
			keys = append(keys, k)
		}
		for i := 0; i < 100; i++ {
			id := owners[100+i].AccountID()
			k := make([]byte, 24)
			k[0] = 'k'
			copy(k[1:21], id[:])
			binary.BigEndian.PutUint16(k[21:23], uint16(i))
			keys = append(keys, k)
		}
		return keys
	}

	mixedKeys := buildMixed21PlusKeys()

	versions := []uint32{
		stateDomainChangeBinaryAccessorVersionV9,
		stateDomainChangeBinaryAccessorVersionV10,
		stateDomainChangeBinaryAccessorVersionV11,
		stateDomainChangeBinaryAccessorVersionV12,
	}

	for _, ver := range versions {
		t.Run(fmt.Sprintf("mixed_V%d", ver), func(t *testing.T) {
			dir := t.TempDir()
			segRef, accRef, ah := buildP3AuthenticatedV6Pair(t, dir, "mixed", ver, 100, 1000, mixedKeys, 4)
			if ah.version != ver {
				t.Fatalf("encoded accessor version = %d, want V%d", ah.version, ver)
			}
			if ver >= stateDomainChangeBinaryAccessorVersionV10 && ah.owners == nil {
				t.Fatalf("V%d expected compact owner dictionary to be active", ver)
			}

			var wantAcc, wantStor [][]byte
			if err := iterateHistoryRoutingSourceKeys(ctx, dir, segRef, accRef, func(key []byte) error {
				if accountRoutingKey(key) {
					wantAcc = append(wantAcc, bytes.Clone(key))
				}
				if storageRoutingKey(key) {
					wantStor = append(wantStor, bytes.Clone(key))
				}
				return nil
			}); err != nil {
				t.Fatalf("full iterateHistoryRoutingSourceKeys: %v", err)
			}
			if len(wantAcc) != 1200 || len(wantStor) != 4000 {
				t.Fatalf("unexpected oracle key counts: account=%d want 1200, storage=%d want 4000", len(wantAcc), len(wantStor))
			}

			// Account range scan: must match 100% bit-exact AND skip pure 0x02 blocks!
			var gotAcc [][]byte
			var accStats historyRoutingKVScanStats
			if err := iterateHistoryRoutingSourceKeysForRangesWithStats(ctx, dir, segRef, accRef, accountHistoryRoutingKeyRanges, &accStats, func(key []byte) error {
				if accountRoutingKey(key) {
					gotAcc = append(gotAcc, bytes.Clone(key))
				}
				return nil
			}); err != nil {
				t.Fatalf("account range scan: %v", err)
			}
			if !reflect.DeepEqual(gotAcc, wantAcc) {
				t.Fatalf("V%d account key-set mismatch: got=%d want=%d", ver, len(gotAcc), len(wantAcc))
			}
			if accStats.TotalBlocks < 50 || accStats.SkippedBlocks < 40 {
				t.Fatalf("V%d account scan did not skip 0x02 blocks: stats=%+v", ver, accStats)
			}

			// Storage range scan: must match 100% bit-exact AND skip 0x00/0x01/0x03/0x04 blocks!
			var gotStor [][]byte
			var storStats historyRoutingKVScanStats
			if err := iterateHistoryRoutingSourceKeysForRangesWithStats(ctx, dir, segRef, accRef, storageHistoryRoutingKeyRanges, &storStats, func(key []byte) error {
				if storageRoutingKey(key) {
					gotStor = append(gotStor, bytes.Clone(key))
				}
				return nil
			}); err != nil {
				t.Fatalf("storage range scan: %v", err)
			}
			if !reflect.DeepEqual(gotStor, wantStor) {
				t.Fatalf("V%d storage key-set mismatch: got=%d want=%d", ver, len(gotStor), len(wantStor))
			}
			if storStats.SkippedBlocks < 8 {
				t.Fatalf("V%d storage scan did not skip non-0x02 blocks: stats=%+v", ver, storStats)
			}

			// Fail-closed tamper check: flipping one byte in .kv must fail checksum auth.
			kvPath := filepath.Join(dir, accRef.Path)
			raw, err := os.ReadFile(kvPath)
			if err != nil {
				t.Fatal(err)
			}
			raw[len(raw)/2] ^= 0x80
			if err := os.WriteFile(kvPath, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := iterateHistoryRoutingSourceKeysForRanges(ctx, dir, accountRoutingHistorySource{history: segRef, accessor: accRef}, accountHistoryRoutingKeyRanges, func([]byte) error { return nil }); err == nil {
				t.Fatalf("V%d range scan accepted tampered .kv file", ver)
			}
		})
	}

	// Edge cases: short legacy keys (<21B), storage-only, account-only, and single-block mixed.
	edgeCases := []struct {
		name string
		keys func() [][]byte
	}{
		{
			name: "short_legacy_keys_mixed",
			keys: func() [][]byte {
				var out [][]byte
				for i := 0; i < 200; i++ {
					out = append(out, []byte(fmt.Sprintf("\x00leg-%04d", i)))
					out = append(out, []byte(fmt.Sprintf("legacy-%04d", i)))
				}
				for i := uint64(0); i < 150; i++ {
					owner := makeP3Owner(i)
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil))
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil))
					var slot [32]byte
					binary.BigEndian.PutUint64(slot[24:], i)
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slot[:]))
				}
				return out
			},
		},
		{
			name: "storage_only_skips_for_account",
			keys: func() [][]byte {
				var out [][]byte
				for i := uint64(0); i < 1500; i++ {
					owner := makeP3Owner(i % 10)
					var slot [32]byte
					binary.BigEndian.PutUint64(slot[24:], i)
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slot[:]))
				}
				return out
			},
		},
		{
			name: "account_and_gen_only",
			keys: func() [][]byte {
				var out [][]byte
				for i := uint64(0); i < 500; i++ {
					owner := makeP3Owner(i)
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil))
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil))
				}
				return out
			},
		},
		{
			name: "single_block_all_three_domains_shared_block0",
			keys: func() [][]byte {
				var out [][]byte
				for i := uint64(0); i < 10; i++ {
					owner := makeP3Owner(i)
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil))
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil))
					var slot [32]byte
					binary.BigEndian.PutUint64(slot[24:], i)
					out = append(out, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slot[:]))
				}
				return out
			},
		},
	}

	for _, tc := range edgeCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			segRef, accRef, _ := buildP3AuthenticatedV6Pair(t, dir, tc.name, stateDomainChangeBinaryAccessorVersionV12, 1, 100, tc.keys(), 2)

			var wantAcc, wantStor [][]byte
			if err := iterateHistoryRoutingSourceKeys(ctx, dir, segRef, accRef, func(key []byte) error {
				if accountRoutingKey(key) {
					wantAcc = append(wantAcc, bytes.Clone(key))
				}
				if storageRoutingKey(key) {
					wantStor = append(wantStor, bytes.Clone(key))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			var gotAcc, gotStor [][]byte
			var accStats historyRoutingKVScanStats
			if err := iterateHistoryRoutingSourceKeysForRangesWithStats(ctx, dir, segRef, accRef, accountHistoryRoutingKeyRanges, &accStats, func(key []byte) error {
				if accountRoutingKey(key) {
					gotAcc = append(gotAcc, bytes.Clone(key))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(gotAcc, wantAcc) {
				t.Fatalf("account mismatch: got=%d want=%d", len(gotAcc), len(wantAcc))
			}
			if tc.name == "storage_only_skips_for_account" && (len(gotAcc) != 0 || accStats.DecodedBlocks > 1) {
				t.Fatalf("storage-only segment decoded too many blocks for account scan: got=%d stats=%+v", len(gotAcc), accStats)
			}
			if tc.name == "single_block_all_three_domains_shared_block0" && accStats.DecodedBlocks != 1 {
				t.Fatalf("single-block shared range decoded %d times, want 1 (cached across ranges)", accStats.DecodedBlocks)
			}

			if err := iterateHistoryRoutingSourceKeysForRanges(ctx, dir, accountRoutingHistorySource{history: segRef, accessor: accRef}, storageHistoryRoutingKeyRanges, func(key []byte) error {
				if storageRoutingKey(key) {
					gotStor = append(gotStor, bytes.Clone(key))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(gotStor, wantStor) {
				t.Fatalf("storage mismatch: got=%d want=%d", len(gotStor), len(wantStor))
			}
		})
	}
}

func TestHistoryRoutingP3_AccountRoutingHotDedupParallelWorkersAndStrictCheck(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	const numSegments = 32
	const hotAccounts = 40
	const hotGens = 15

	var hotAddrs []common.Address
	for i := 0; i < hotAccounts; i++ {
		hotAddrs = append(hotAddrs, makeP3Owner(uint64(i+1)))
	}

	var refs []SegmentRef
	var queries []StateHistoryQuery
	for i := 0; i < hotAccounts; i++ {
		queries = append(queries, StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: hotAddrs[i]})
	}
	for i := 0; i < hotGens; i++ {
		queries = append(queries, StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: hotAddrs[i]})
	}

	for tx := uint64(1); tx <= numSegments; tx++ {
		db := rawdb.NewMemoryDatabase()
		h := common.Hash{byte(tx), byte(tx >> 8)}
		if err := rawdb.WriteStateTxRange(db, tx, h, tx, tx); err != nil {
			db.Close()
			t.Fatal(err)
		}
		var rows []*rawdb.StateDomainChange
		seq := uint64(1)
		// Hot repeated accounts across all segments.
		for i := 0; i < hotAccounts; i++ {
			if tx > uint64(numSegments-5) && i%3 == 0 {
				continue // stop updating a subset early so upper bounds differ
			}
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: h, TxNum: tx, Seq: seq,
				FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: hotAddrs[i],
				PrevExists: true, Prev: []byte{byte(tx), byte(i)},
			})
			seq++
		}
		// Hot repeated KVGeneration keys.
		for i := 0; i < hotGens; i++ {
			if (tx+uint64(i))%2 != 0 {
				continue
			}
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: h, TxNum: tx, Seq: seq,
				FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: hotAddrs[i],
				PrevExists: true, Prev: rawdb.EncodeStateKVGenerationValue(tx),
			})
			seq++
		}
		// Unique per-segment account.
		uniq := makeP3Owner(10_000 + tx)
		rows = append(rows, &rawdb.StateDomainChange{
			BlockNum: tx, BlockHash: h, TxNum: tx, Seq: seq,
			FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: uniq,
			PrevExists: true, Prev: []byte("uniq"),
		})
		seq++
		if tx == 1 || tx == 16 || tx == numSegments {
			queries = append(queries, StateHistoryQuery{FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: uniq})
		}
		// Heavy 0x02 ContractStorage payload per segment to ensure 0x02 block skipping.
		for s := uint64(0); s < 160; s++ {
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum: tx, BlockHash: h, TxNum: tx, Seq: seq,
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: hotAddrs[s%4],
				Generation: 1, Domain: kvdomains.ContractStorage,
				Key: storageRoutingTestSlot(tx*1000 + s), PrevExists: true, Prev: []byte{byte(s)},
			})
			seq++
		}
		if err := rawdb.WriteStateDomainChangeBlockRows(db, rows); err != nil {
			db.Close()
			t.Fatal(err)
		}
		built, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, tx, tx, stateDomainChangeHistorySegmentPath(tx, tx))
		db.Close()
		if err != nil {
			t.Fatalf("build seg %d: %v", tx, err)
		}
		refs = append(refs, built...)
	}

	m := NewManifest(1, numSegments, refs)
	if err := PublishManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	mView := manifestLookupView(m)
	sources, err := collectAccountRoutingSources(ctx, mView)
	if err != nil {
		t.Fatalf("collectAccountRoutingSources: %v", err)
	}

	// Parallel (4 workers) and sequential (1 worker) must produce bit-identical
	// .route files, LookupRoot, and Checksum — including when the bounded dedup
	// map flushes repeatedly mid-batch across multiple epochs.
	budget := accountRoutingDictionaryBudget{remaining: accountRoutingIdleDictionaryKeys}
	seqRef, seqBuilt, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 0, ^uint64(0), numSegments, nil, budget, 1)
	if err != nil || !seqBuilt {
		t.Fatalf("sequential build: built=%v err=%v", seqBuilt, err)
	}
	prevFlushLimit := accountRoutingDedupFlushLimit
	accountRoutingDedupFlushLimit = 20
	t.Cleanup(func() { accountRoutingDedupFlushLimit = prevFlushLimit })
	parRef, parBuilt, err := buildAccountHistoryRoutingShard(ctx, dir, sources, 0, ^uint64(0), numSegments, nil, budget, accountRoutingIdleWorkers)
	accountRoutingDedupFlushLimit = prevFlushLimit
	if err != nil || !parBuilt {
		t.Fatalf("parallel build: built=%v err=%v", parBuilt, err)
	}
	if seqRef != parRef {
		t.Fatalf("parallel vs sequential account routing non-deterministic:\nseq=%+v\npar=%+v", seqRef, parRef)
	}
	wantRows := uint64(hotAccounts + hotGens + numSegments)
	if parRef.Rows != wantRows {
		t.Fatalf("deduplicated rows = %d, want %d", parRef.Rows, wantRows)
	}

	// Integrate and run strict whole-file + dictionary verification.
	updated, err := NewAggregator(dir).Integrate(1, numSegments, []SegmentRef{parRef})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckAccountHistoryRouting(dir, parRef); err != nil {
		t.Fatalf("CheckAccountHistoryRouting: %v", err)
	}

	// Verify query parity against unrouted oracle.
	oracle, err := OpenPinnedManager(dir, m)
	if err != nil {
		t.Fatal(err)
	}
	routed, err := OpenPinnedManager(dir, updated)
	if err != nil {
		t.Fatal(err)
	}
	for _, from := range []uint64{1, 15, 29, 32, 33} {
		got, err := routed.FirstStateDomainChangesContext(ctx, from, numSegments+1, queries)
		if err != nil {
			t.Fatalf("routed from=%d: %v", from, err)
		}
		want, err := oracle.FirstStateDomainChangesContext(ctx, from, numSegments+1, queries)
		if err != nil {
			t.Fatalf("oracle from=%d: %v", from, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("query parity mismatch at from=%d", from)
		}
	}
}

func TestHistoryRoutingP3_StorageRoutingGapOvershootRegression(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0xCC)

	const gapLen = 500
	const totalSegs = 505 // [1..500] gap, [501..505] initial tip shard

	var refs []SegmentRef
	for tx := uint64(1); tx <= totalSegs; tx++ {
		slot := storageRoutingTestSlot(tx % 25)
		c := storageRoutingTestChange(tx, owner, slot, fmt.Sprintf("v-%d", tx))
		// Mix an AccountLatest row so storage scan skips 0x01 too.
		acct := &rawdb.StateDomainChange{
			BlockNum: tx, BlockHash: c.BlockHash, TxNum: tx, Seq: 2,
			FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner,
			PrevExists: true, Prev: []byte{byte(tx)},
		}
		refs = append(refs, writeStorageRoutingTestSegment(t, dir, tx, tx, c, acct)...)
	}
	if err := PublishManifest(dir, NewManifest(1, totalSegs, refs)); err != nil {
		t.Fatal(err)
	}

	policy := storageRoutingShardPolicy{
		maxSources:  storageRoutingShardMaxSources, // 2048 >> maxNew(100)!
		targetRows:  storageRoutingShardTargetRows,
		targetBytes: storageRoutingShardTargetBytes,
	}

	// Pass 1: bootstrap tip shard covering only [501..505] (maxNew=5).
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	tipRef, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 5, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built {
		t.Fatalf("tip bootstrap: built=%v err=%v", built, err)
	}
	if tipRef.FromTxNum != 501 || tipRef.ToTxNum != 505 {
		t.Fatalf("tip bootstrap range = [%d..%d], want [501..505]", tipRef.FromTxNum, tipRef.ToTxNum)
	}
	m, err = NewAggregator(dir).Integrate(1, totalSegs, []SegmentRef{tipRef})
	if err != nil {
		t.Fatal(err)
	}

	// Pass 2: Priority 2 gap of 500 sources [1..500] with maxNew=100 and
	// policy.maxSources=2048 MUST build the rightmost 100 sources [401..500]
	// (0-indexed [400..499]) touching gapMax=500 with ZERO new hole on the right!
	gapRef, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 100, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built {
		t.Fatalf("gap pass: built=%v err=%v", built, err)
	}
	if gapRef.FromTxNum != 401 || gapRef.ToTxNum != 500 {
		t.Fatalf("gap overshoot regression: built [%d..%d], want rightmost [401..500] touching gapMax=500", gapRef.FromTxNum, gapRef.ToTxNum)
	}
	m, err = NewAggregator(dir).Integrate(1, totalSegs, []SegmentRef{gapRef})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, gapRef); err != nil {
		t.Fatalf("CheckStorageHistoryRouting([401..500]): %v", err)
	}

	// Verify bit-exact determinism of parallel (4 workers + repeated mid-batch
	// dedup flushes) vs sequential (1 worker) on the exact same 100-source window [401..500].
	sources, err := collectAccountRoutingSources(ctx, manifestLookupView(m))
	if err != nil {
		t.Fatal(err)
	}
	seqRef, seqBuilt, err := buildStorageHistoryRoutingShard(ctx, dir, sources, 401, 500, 100, nil, storageRoutingIdleDictionaryKeys, 1)
	if err != nil || !seqBuilt {
		t.Fatalf("sequential storage build: built=%v err=%v", seqBuilt, err)
	}
	if seqRef != gapRef {
		t.Fatalf("parallel vs sequential storage routing non-deterministic:\nseq=%+v\npar=%+v", seqRef, gapRef)
	}
	prevStorFlushLimit := storageRoutingDedupFlushLimit
	storageRoutingDedupFlushLimit = 10
	t.Cleanup(func() { storageRoutingDedupFlushLimit = prevStorFlushLimit })
	flushParRef, flushParBuilt, err := buildStorageHistoryRoutingShard(ctx, dir, sources, 401, 500, 100, nil, storageRoutingIdleDictionaryKeys, storageRoutingIdleWorkers)
	storageRoutingDedupFlushLimit = prevStorFlushLimit
	if err != nil || !flushParBuilt {
		t.Fatalf("flushing parallel storage build: built=%v err=%v", flushParBuilt, err)
	}
	if flushParRef != gapRef {
		t.Fatalf("flushing parallel storage routing non-deterministic:\nflush=%+v\nwant=%+v", flushParRef, gapRef)
	}

	// Pass 3: dictBudget-constrained suffix on remaining gap [1..400]!
	// Each segment has 2 dictionary keys (1 account + 1 storage); dictBudget=14
	// fits exactly 7 segments -> MUST build rightmost [394..400] touching 400!
	budgetRef, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 100, 14, policy, true)
	if err != nil || !built {
		t.Fatalf("budget-constrained gap pass: built=%v err=%v", built, err)
	}
	if budgetRef.FromTxNum != 394 || budgetRef.ToTxNum != 400 {
		t.Fatalf("budget-constrained gap built [%d..%d], want rightmost [394..400] touching gapMax=400", budgetRef.FromTxNum, budgetRef.ToTxNum)
	}
	m, err = NewAggregator(dir).Integrate(1, totalSegs, []SegmentRef{budgetRef})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, budgetRef); err != nil {
		t.Fatalf("CheckStorageHistoryRouting([394..400]): %v", err)
	}

	// Confirm zero holes exist anywhere in [394..505].
	shards := storageRoutingShards(manifestLookupView(m))
	if len(shards) != 3 ||
		shards[0].FromTxNum != 394 || shards[0].ToTxNum != 400 ||
		shards[1].FromTxNum != 401 || shards[1].ToTxNum != 500 ||
		shards[2].FromTxNum != 501 || shards[2].ToTxNum != 505 {
		t.Fatalf("unexpected shards after gap fills: %+v", shards)
	}
}

func TestHistoryRoutingP3_StorageRoutingTipPreemptionHysteresis(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	owner := coldBuilderOwner(0xDD)

	// Build 60 segments total:
	//   - [1..10]:   Priority 2 gap
	//   - [11..15]:  Initial unsealed tip shard
	//   - [16..18]:  3 new tip segments (< 32)
	//   - [19..47]:  29 more tip segments (total 32 new tip segments: [16..47])
	allRefs := make([][]SegmentRef, 60)
	for tx := uint64(1); tx <= 60; tx++ {
		slot := storageRoutingTestSlot(tx % 10)
		allRefs[tx-1] = writeStorageRoutingTestSegment(t, dir, tx, tx,
			storageRoutingTestChange(tx, owner, slot, fmt.Sprintf("h-%d", tx)))
	}
	flatten := func(n int) []SegmentRef {
		var out []SegmentRef
		for i := 0; i < n; i++ {
			out = append(out, allRefs[i]...)
		}
		return out
	}

	policy := storageRoutingShardPolicy{
		maxSources:  100,
		targetRows:  storageRoutingShardTargetRows,
		targetBytes: storageRoutingShardTargetBytes,
	}

	// Seed manifest with [1..15] and build initial tip shard covering [11..15]
	// (leaving Priority 2 gap [1..10]).
	if err := PublishManifest(dir, NewManifest(1, 15, flatten(15))); err != nil {
		t.Fatal(err)
	}
	m, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	tipInit, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 5, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built || tipInit.FromTxNum != 11 || tipInit.ToTxNum != 15 {
		t.Fatalf("seed tip shard: ref=%+v built=%v err=%v", tipInit, built, err)
	}
	m, err = NewAggregator(dir).Integrate(1, 15, []SegmentRef{tipInit})
	if err != nil {
		t.Fatal(err)
	}

	// Case 1: Publish 3 new tip segments [16..18] (< storageRoutingGapPreemptMinTailSources=32)
	// while Priority 2 gap [1..10] exists. Idle pass MUST fill [1..10] instead
	// of rewriting tip shard [11..15]!
	m, err = NewAggregator(dir).Integrate(1, 18, append(append(append([]SegmentRef(nil), allRefs[15]...), allRefs[16]...), allRefs[17]...))
	if err != nil {
		t.Fatal(err)
	}
	ref1, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 64, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built {
		t.Fatalf("case 1 (gap + 3 tip): built=%v err=%v", built, err)
	}
	if ref1.FromTxNum != 1 || ref1.ToTxNum != 10 {
		t.Fatalf("case 1 expected Priority 2 gap fill [1..10], got [%d..%d] (tip preempted gap!)", ref1.FromTxNum, ref1.ToTxNum)
	}
	m, err = NewAggregator(dir).Integrate(1, 18, []SegmentRef{ref1})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, ref1); err != nil {
		t.Fatalf("CheckStorageHistoryRouting(case 1): %v", err)
	}

	// Case 2: Now 0 Priority 2 gaps exist and the 3 tip segments [16..18] remain
	// uncovered. Idle pass MUST immediately run Priority 1 and extend [11..15] -> [11..18]!
	ref2, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, m, 64, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built {
		t.Fatalf("case 2 (0 gaps + 3 tip): built=%v err=%v", built, err)
	}
	if ref2.FromTxNum != 11 || ref2.ToTxNum != 18 {
		t.Fatalf("case 2 expected Priority 1 tip extend [11..18], got [%d..%d]", ref2.FromTxNum, ref2.ToTxNum)
	}
	m, err = NewAggregator(dir).Integrate(1, 18, []SegmentRef{ref2})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, ref2); err != nil {
		t.Fatalf("CheckStorageHistoryRouting(case 2): %v", err)
	}

	// Case 3: With a Priority 2 gap [1..10] AND >= 32 new tip sources [16..47]
	// (32 uncovered tail sources), idle pass MUST let Priority 1 preempt Priority 2
	// and extend tip shard [11..15] -> [11..47]!
	mGapAndBigTail := NewManifest(1, 47, append(flatten(47), tipInit))
	if err := PublishManifest(dir, mGapAndBigTail); err != nil {
		t.Fatal(err)
	}
	ref3, built, err := buildStorageHistoryRoutingWithPolicy(ctx, dir, mGapAndBigTail, 64, storageRoutingIdleDictionaryKeys, policy, true)
	if err != nil || !built {
		t.Fatalf("case 3 (gap + 32 tip): built=%v err=%v", built, err)
	}
	if ref3.FromTxNum != 11 || ref3.ToTxNum != 47 {
		t.Fatalf("case 3 expected Priority 1 tip preemption [11..47], got [%d..%d]", ref3.FromTxNum, ref3.ToTxNum)
	}
	if _, err := NewAggregator(dir).Integrate(1, 47, []SegmentRef{ref3}); err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageHistoryRouting(dir, ref3); err != nil {
		t.Fatalf("CheckStorageHistoryRouting(case 3): %v", err)
	}
}

func TestHistoryRoutingP3_MultiChunkBulkDirAndWindowReaderBounds(t *testing.T) {
	ctx := context.Background()

	// Exercise routingKVWindowReader across >512 KiB (more than 4 x 128 KiB windows)
	// with straddling boundary reads, LRU eviction, and EOF clamping.
	data := make([]byte, routingKVWindowSize*6+137)
	for i := range data {
		data[i] = byte((i*31 + 17) & 0xff)
	}
	win := acquireRoutingKVWindowReader(bytes.NewReader(data), uint64(len(data)))
	defer releaseRoutingKVWindowReader(&win)

	offsets := []int64{
		0,
		routingKVWindowSize - 19,
		routingKVWindowSize*2 - 7,
		routingKVWindowSize*3 + 11,
		routingKVWindowSize*4 - 3,
		routingKVWindowSize*5 + 29,
		int64(len(data)) - 50,
		routingKVWindowSize - 5, // triggers LRU eviction reload
	}
	for _, off := range offsets {
		buf := make([]byte, 48)
		n, err := win.ReadAt(buf, off)
		if err != nil || n != len(buf) {
			t.Fatalf("ReadAt(%d): n=%d err=%v", off, n, err)
		}
		if !bytes.Equal(buf, data[off:off+int64(n)]) {
			t.Fatalf("ReadAt(%d) content mismatch", off)
		}
	}
	// Straddling EOF returns short read + io.EOF.
	tail := make([]byte, 64)
	n, err := win.ReadAt(tail, int64(len(data)-20))
	if n != 20 || err == nil {
		t.Fatalf("ReadAt(EOF): n=%d err=%v, want n=20 io.EOF", n, err)
	}
	if !bytes.Equal(tail[:20], data[len(data)-20:]) {
		t.Fatal("ReadAt(EOF) tail bytes mismatch")
	}

	// Build a >256-block V12 accessor (~36,000 keys = ~282 blocks) to exercise
	// multi-chunk bulk block-directory reading (routingKVDirBatchBlocks=256)
	// and cross-chunk ordering checks for BOTH account and storage ranges.
	const numAccounts = 35_000
	var keys [][]byte
	for i := uint64(0); i < numAccounts; i++ {
		owner := makeP3Owner(i)
		keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainAccountLatest, owner, 0, 0, nil))
	}
	for i := uint64(0); i < 1200; i++ {
		owner := makeP3Owner(i % 20)
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], i)
		keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, slot[:]))
	}
	for i := uint64(0); i < 200; i++ {
		owner := makeP3Owner(i)
		keys = append(keys, stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVGeneration, owner, 0, 0, nil))
	}
	dir := t.TempDir()
	segRef, accRef, _ := buildP3AuthenticatedV6Pair(t, dir, "multichunk", stateDomainChangeBinaryAccessorVersionV12, 1, 1000, keys, 2)

	var accCount, storCount int
	var accStats, storStats historyRoutingKVScanStats
	if err := iterateHistoryRoutingSourceKeysForRangesWithStats(ctx, dir, segRef, accRef, accountHistoryRoutingKeyRanges, &accStats, func(key []byte) error {
		if accountRoutingKey(key) {
			accCount++
		}
		return nil
	}); err != nil {
		t.Fatalf("multi-chunk account scan: %v", err)
	}
	if accCount != numAccounts+200 || accStats.TotalBlocks <= routingKVDirBatchBlocks || accStats.SkippedBlocks < 8 {
		t.Fatalf("multi-chunk account scan unexpected result: count=%d stats=%+v", accCount, accStats)
	}
	if err := iterateHistoryRoutingSourceKeysForRangesWithStats(ctx, dir, segRef, accRef, storageHistoryRoutingKeyRanges, &storStats, func(key []byte) error {
		if storageRoutingKey(key) {
			storCount++
		}
		return nil
	}); err != nil {
		t.Fatalf("multi-chunk storage scan: %v", err)
	}
	if storCount != 1200 || storStats.SkippedBlocks < 260 {
		t.Fatalf("multi-chunk storage scan unexpected result: count=%d stats=%+v", storCount, storStats)
	}
}
