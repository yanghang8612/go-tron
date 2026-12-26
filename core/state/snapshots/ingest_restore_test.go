package snapshots

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/common/muhash3072"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb/pebbledb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func openTestPebbleForIngestRestore(t *testing.T, dbDir string) *pebbledb.Database {
	t.Helper()
	opts := pebbledb.DefaultOptions()
	opts.EnableL6Filter = true
	opts.DisableAutomaticCompactions = true
	db, err := pebbledb.New(dbDir, 16, 32, "test-snap-ingest/", false, opts)
	if err != nil {
		t.Fatalf("pebbledb.New(%s): %v", dbDir, err)
	}
	return db
}

func collectAllDBEntries(t *testing.T, db ethdb.Iteratee) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	it := db.NewIterator(nil, nil)
	defer it.Release()
	for it.Next() {
		out[string(it.Key())] = bytes.Clone(it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	return out
}

func seedMultiDomainLatestAndHistoryFixture(t *testing.T, snapDir string) (ChainIdentity, ed25519.PublicKey, ed25519.PrivateKey, rawdb.StateCommitmentHead) {
	t.Helper()
	source := rawdb.NewMemoryDatabase()
	defer source.Close()

	// Populate 128 accounts spanning all 8 first-byte shard buckets [0x00..0xff],
	// multiple generations, 4 interleaved KV domains (with compact 32B words,
	// compact 8B uint64s, and Snappy-compressible payloads), and contract codes.
	domains := []kvdomains.KVDomain{
		kvdomains.ContractStorage,
		kvdomains.AccountAsset,
		kvdomains.SystemDelegation,
		kvdomains.SystemReward,
	}
	for i := 0; i < 128; i++ {
		var rawAddr [21]byte
		rawAddr[0] = common.AddressPrefixMainnet
		rawAddr[1] = byte(i * 2) // Spans 0x00 .. 0xfe across all shard buckets
		rawAddr[2] = byte(i ^ 0x5a)
		rawAddr[20] = byte(i + 1)
		owner := common.BytesToAddress(rawAddr[:])

		acctVal := bytes.Repeat([]byte(fmt.Sprintf("acct-%03d-", i)), 12)
		if err := rawdb.WriteStateAccountLatest(source, owner, acctVal); err != nil {
			t.Fatal(err)
		}
		gen := uint64((i % 3) + 1)
		if i%2 == 0 {
			if err := rawdb.WriteStateKVGeneration(source, owner, gen); err != nil {
				t.Fatal(err)
			}
		}
		for dIdx, dom := range domains {
			// Compact 32B word (leading zero)
			var word [32]byte
			binary.BigEndian.PutUint64(word[24:], uint64(i*100+dIdx+1))
			if err := rawdb.WriteStateKVLatest(source, owner, gen, dom, fmt.Appendf(nil, "slot-w-%02d", dIdx), word[:]); err != nil {
				t.Fatal(err)
			}
			// Compact 8B uint64 (leading zero)
			var u64 [8]byte
			binary.BigEndian.PutUint32(u64[4:], uint32(i*10+dIdx+1))
			if err := rawdb.WriteStateKVLatest(source, owner, gen, dom, fmt.Appendf(nil, "slot-u-%02d", dIdx), u64[:]); err != nil {
				t.Fatal(err)
			}
			// Compressible blob
			blob := bytes.Repeat(fmt.Appendf(nil, "dom-%d-owner-%d-", dom, i), 10)
			if err := rawdb.WriteStateKVLatest(source, owner, gen, dom, fmt.Appendf(nil, "slot-b-%02d", dIdx), blob); err != nil {
				t.Fatal(err)
			}
		}
		if i%8 == 0 {
			code := bytes.Repeat([]byte{0x60, byte(i), 0x60, 0x00, 0x52, 0xf3}, 20)
			codeHash := common.Keccak256(code)
			if err := rawdb.WriteStateCode(source, codeHash, code); err != nil {
				t.Fatal(err)
			}
		}
	}

	rewardOwner := coldBuilderOwner(3)
	if err := rawdb.WriteCycleRewardPending(source, 11, map[common.Address]int64{rewardOwner: 54321}); err != nil {
		t.Fatal(err)
	}

	cutBlock := uint64(5)
	cutTxNum := uint64(18)
	cutHash := common.Hash{0x55, 0x18}
	if err := rawdb.WriteStateTxRange(source, cutBlock, cutHash, 1, cutTxNum); err != nil {
		t.Fatal(err)
	}
	head := seedTestMuHashHead(t, source, cutBlock, cutTxNum, cutHash)

	builtLatest, err := NewAggregator(snapDir).BuildLatest(source, AggregatorBuildOptions{
		FromTxNum: 1,
		ToTxNum:   cutTxNum,
	})
	if err != nil {
		t.Fatalf("BuildLatest: %v", err)
	}

	// Add a state-domain history segment covering [1..cutTxNum] so full archive
	// restore exercises both SST latest ingest and state-domain history restore.
	if err := rawdb.WriteStateDomainChange(source, &rawdb.StateDomainChange{
		BlockNum:   cutBlock,
		BlockHash:  cutHash,
		TxNum:      cutTxNum,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      rewardOwner,
		PrevExists: false,
		NextExists: true,
		Next:       []byte("created-in-cut"),
	}); err != nil {
		t.Fatal(err)
	}
	histRefs, err := BuildStateDomainChangeHistorySegmentsFromDB(source, snapDir, 1, cutTxNum, "history/state-domain-change-1-18.seg")
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB: %v", err)
	}

	identity := chainFreezerTestIdentity()
	allRefs := append(append([]SegmentRef(nil), builtLatest.Segments...), histRefs...)
	manifest := NewManifestForChain(1, cutTxNum, allRefs, identity)
	if err := PublishManifest(snapDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PublishSignedSnapshotCatalog(snapDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	return identity, pub, priv, head
}

func TestSSTIngestRestoreBitIdenticalAndWA1x(t *testing.T) {
	snapDir := filepath.Join(t.TempDir(), "snapshots")
	identity, pub, _, wantHead := seedMultiDomainLatestAndHistoryFixture(t, snapDir)

	// Reference restore into an in-memory DB via the legacy/batch path + full scan.
	refMemDB := rawdb.NewMemoryDatabase()
	defer refMemDB.Close()
	if _, err := RestoreSnapshotFromVerifiedCatalog(refMemDB, snapDir, identity, []ed25519.PublicKey{pub}); err != nil {
		t.Fatalf("reference RestoreSnapshotFromVerifiedCatalog(memorydb): %v", err)
	}
	wantEntries := collectAllDBEntries(t, refMemDB)

	for _, fullScan := range []bool{false, true} {
		t.Run(fmt.Sprintf("verifyFullScan=%t", fullScan), func(t *testing.T) {
			root := t.TempDir()
			dbDir := filepath.Join(root, "chaindata")
			pebDB := openTestPebbleForIngestRestore(t, dbDir)
			defer pebDB.Close()

			res, inFlight, err := RestoreSnapshotWithSSTIngestFromVerifiedCatalog(
				pebDB,
				snapDir,
				identity,
				[]ed25519.PublicKey{pub},
				IngestRestoreOptions{
					VerifyFullScan: fullScan,
					ShardCount:     4,
					SSTWriter: pebbledb.SSTWriterOptions{
						TargetFileSize: 16 << 10, // Force multi-SST rotation within shards
					},
				},
			)
			if err != nil {
				t.Fatalf("RestoreSnapshotWithSSTIngestFromVerifiedCatalog: %v", err)
			}
			if res.RestoredTxNum != wantHead.TxNum {
				t.Fatalf("RestoredTxNum = %d, want %d", res.RestoredTxNum, wantHead.TxNum)
			}
			if !inFlight.Verified || inFlight.Root != wantHead.Root || inFlight.State != wantHead.State {
				t.Fatalf("in-flight MuHash3072 mismatch: verified=%t gotRoot=%x wantRoot=%x", inFlight.Verified, inFlight.Root, wantHead.Root)
			}
			if !inFlight.IngestStats.UsedSSTIngest || inFlight.IngestStats.FilesIngested < 4 {
				t.Fatalf("expected multi-shard SST ingest execution, got stats=%+v", inFlight.IngestStats)
			}
			if inFlight.IngestStats.ApproxIngestedIntoL0Bytes != 0 || inFlight.IngestStats.MemtableOverlappingFiles != 0 {
				t.Fatalf("expected WA=1.0x direct L6 SST placement (zero L0 overlap), got stats=%+v", inFlight.IngestStats)
			}

			// Verify L6 ZstdBetter + 16 KiB block properties on ingested SSTs.
			compReport, err := pebDB.InspectSSTCompression(pebbledb.DefaultSmallBlockCutoffBytes)
			if err != nil {
				t.Fatalf("InspectSSTCompression: %v", err)
			}
			if compReport.L6Files == 0 || compReport.L6NonZstdFiles != 0 || compReport.L6SmallBlockFiles != 0 {
				t.Fatalf("unexpected L6 SST compression report: %+v", compReport)
			}

			// Prove independent full-DB Pebble scan VerifyRestoredSnapshotBoundary
			// produces the exact same MuHash3072 root and state even when skipped!
			mgr, err := OpenManager(snapDir)
			if err != nil {
				t.Fatalf("OpenManager: %v", err)
			}
			defer mgr.Close()
			if err := VerifyRestoredSnapshotBoundary(pebDB, mgr, mgr.Manifest()); err != nil {
				t.Fatalf("post-restore VerifyRestoredSnapshotBoundary: %v", err)
			}

			// Prove 100% bit-identical key/value contents vs reference restore!
			gotEntries := collectAllDBEntries(t, pebDB)
			if len(gotEntries) != len(wantEntries) {
				t.Fatalf("restored key count = %d, want %d", len(gotEntries), len(wantEntries))
			}
			for k, wantVal := range wantEntries {
				gotVal, ok := gotEntries[k]
				if !ok {
					t.Fatalf("missing restored physical key %x", []byte(k))
				}
				if !bytes.Equal(gotVal, wantVal) {
					t.Fatalf("value mismatch at key %x:\n got: %x\nwant: %x", []byte(k), gotVal, wantVal)
				}
			}

			// Prove zero leaked temp staging directories.
			dirEntries, err := os.ReadDir(root)
			if err != nil {
				t.Fatal(err)
			}
			if len(dirEntries) != 1 || dirEntries[0].Name() != "chaindata" {
				t.Fatalf("temp SST staging dir leaked in %s: %v", root, dirEntries)
			}
		})
	}
}

func TestSSTIngestDirectRestoreLatestCleansStaleUnshadowedPrefixes(t *testing.T) {
	snapDir := filepath.Join(t.TempDir(), "snapshots")
	_, _, _, wantHead := seedMultiDomainLatestAndHistoryFixture(t, snapDir)

	mgr, err := OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 1. Fresh Pebble target takes the direct L6 SST ingest fast path.
	freshDir := filepath.Join(t.TempDir(), "fresh-chaindata")
	freshPebDB := openTestPebbleForIngestRestore(t, freshDir)
	defer freshPebDB.Close()
	if err := mgr.RestoreLatest(freshPebDB, wantHead.TxNum); err != nil {
		t.Fatalf("mgr.RestoreLatest on fresh Pebble DB: %v", err)
	}
	freshComp, err := freshPebDB.InspectSSTCompression(pebbledb.DefaultSmallBlockCutoffBytes)
	if err != nil {
		t.Fatal(err)
	}
	if freshComp.L6Files == 0 {
		t.Fatalf("expected fresh Pebble RestoreLatest to ingest L6 SSTs directly, got %+v", freshComp)
	}
	if err := VerifyRestoredSnapshotBoundary(freshPebDB, mgr, mgr.Manifest()); err != nil {
		t.Fatalf("VerifyRestoredSnapshotBoundary on fresh Pebble target: %v", err)
	}

	// 2. Non-empty Pebble target MUST NOT non-atomically wipe existing prefixes
	// via the SST path; instead it falls back to the ETL collector path so
	// unshadowed keys remain intact (matching pre-track ETL semantics and
	// preserving data across partial manifests).
	dbDir := filepath.Join(t.TempDir(), "chaindata")
	pebDB := openTestPebbleForIngestRestore(t, dbDir)
	defer pebDB.Close()

	staleOwner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0xff}, 20)...))
	staleCode := []byte{0x60, 0xff, 0x00}
	staleCodeHash := common.Keccak256(staleCode)
	shadowedOwner := common.BytesToAddress([]byte{
		common.AddressPrefixMainnet, 0x00, 0x5a, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01,
	})
	seedPreExisting := func(w ethdb.KeyValueWriter) {
		if err := rawdb.WriteStateAccountLatest(w, staleOwner, []byte("stale-account")); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(w, shadowedOwner, []byte("old-shadowed-account")); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVGeneration(w, staleOwner, 99); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(w, staleOwner, 99, kvdomains.ContractStorage, []byte("stale-slot"), []byte("stale-val")); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateCode(w, staleCodeHash, staleCode); err != nil {
			t.Fatal(err)
		}
	}
	seedPreExisting(pebDB)

	refMemDB := rawdb.NewMemoryDatabase()
	defer refMemDB.Close()
	seedPreExisting(refMemDB)

	if err := mgr.RestoreLatest(pebDB, wantHead.TxNum); err != nil {
		t.Fatalf("mgr.RestoreLatest on pre-populated Pebble DB: %v", err)
	}
	if err := mgr.RestoreLatest(refMemDB, wantHead.TxNum); err != nil {
		t.Fatalf("mgr.RestoreLatest on reference memory DB: %v", err)
	}

	if got, ok, err := rawdb.ReadStateAccountLatest(pebDB, staleOwner); err != nil || !ok || !bytes.Equal(got, []byte("stale-account")) {
		t.Fatalf("unshadowed account wiped on non-empty RestoreLatest: got=%q ok=%t err=%v", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVGeneration(pebDB, staleOwner); err != nil || !ok || got != 99 {
		t.Fatalf("unshadowed generation wiped on non-empty RestoreLatest: got=%d ok=%t err=%v", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVLatest(pebDB, staleOwner, 99, kvdomains.ContractStorage, []byte("stale-slot")); err != nil || !ok || !bytes.Equal(got, []byte("stale-val")) {
		t.Fatalf("unshadowed kv3 row wiped on non-empty RestoreLatest: got=%q ok=%t err=%v", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateCodeStrict(pebDB, staleCodeHash); err != nil || !ok || !bytes.Equal(got, staleCode) {
		t.Fatalf("unshadowed code wiped on non-empty RestoreLatest: got=%x ok=%t err=%v", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateAccountLatest(pebDB, shadowedOwner); err != nil || !ok || bytes.Equal(got, []byte("old-shadowed-account")) {
		t.Fatalf("shadowed snapshot account was not updated by ETL fallback: got=%q ok=%t err=%v", got, ok, err)
	}

	// Prove exact parity between non-empty Pebble fallback and reference ETL restore.
	gotEntries := collectAllDBEntries(t, pebDB)
	wantEntries := collectAllDBEntries(t, refMemDB)
	if len(gotEntries) != len(wantEntries) {
		t.Fatalf("entry count = %d, want %d", len(gotEntries), len(wantEntries))
	}
	for k, wantVal := range wantEntries {
		if gotVal, ok := gotEntries[k]; !ok || !bytes.Equal(gotVal, wantVal) {
			t.Fatalf("key %x mismatch: ok=%t got=%x want=%x", []byte(k), ok, gotVal, wantVal)
		}
	}
}

func TestSSTIngestRestoreCorruptManifestRootFailClosedBeforeIngest(t *testing.T) {
	snapDir := filepath.Join(t.TempDir(), "corrupt-snapshots")
	identity, pub, priv, origHead := seedMultiDomainLatestAndHistoryFixture(t, snapDir)

	// Synthesize a valid-schema but WRONG MuHash3072 state/root in CommitmentHead,
	// CommitmentRoot, and CommitmentCheckpoint, then re-publish and re-sign the
	// catalog so file checksums & Ed25519 signature are 100% valid while the
	// in-flight MuHash3072 root mismatches the actual state entries.
	wrongAcc := muhash3072.NewAccumulator()
	if err := wrongAcc.Insert([]byte("corrupt-manifest-element")); err != nil {
		t.Fatal(err)
	}
	wrongFinal, err := wrongAcc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	corruptHead := origHead
	corruptHead.Root = common.Hash(wrongFinal.Digest)
	corruptHead.State = wrongFinal.State
	encodedHead, err := rawdb.EncodeStateCommitmentHead(corruptHead)
	if err != nil {
		t.Fatal(err)
	}
	encodedCP, err := rawdb.EncodeStateCommitmentCheckpointValue(&rawdb.StateCommitmentCheckpoint{
		BlockNum:  corruptHead.BlockNum,
		BlockHash: corruptHead.BlockHash,
		Root:      corruptHead.Root,
		Scheme:    corruptHead.Scheme,
	})
	if err != nil {
		t.Fatal(err)
	}

	manifest, err := LoadProductionManifest(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	var kept []SegmentRef
	for _, ref := range manifest.Segments {
		switch ref.normalizedDataset() {
		case SegmentDatasetCommitmentHead, SegmentDatasetCommitmentRoot, SegmentDatasetCommitmentCheckpoint:
			continue
		default:
			kept = append(kept, ref)
		}
	}
	headSeg, _, headBT, err := writeLatestBinarySegmentWithCompanionsContext(context.Background(), snapDir, SegmentRef{
		Dataset:   SegmentDatasetCommitmentHead,
		Kind:      SegmentLatest,
		FromTxNum: 1,
		ToTxNum:   origHead.TxNum,
		Path:      "latest/corrupt-head.seg",
	}, func(yield func(LatestEntry) error) error {
		return yield(LatestEntry{Key: rawdb.StateCommitmentHeadKey(), Value: encodedHead})
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	rootSeg, _, rootBT, err := writeLatestBinarySegmentWithCompanionsContext(context.Background(), snapDir, SegmentRef{
		Dataset:   SegmentDatasetCommitmentRoot,
		Kind:      SegmentLatest,
		FromTxNum: 1,
		ToTxNum:   origHead.TxNum,
		Path:      "latest/corrupt-root.seg",
	}, func(yield func(LatestEntry) error) error {
		return yield(LatestEntry{Key: rawdb.LatestDomainCommitmentRootLogicalKey(), Value: corruptHead.Root.Bytes()})
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	cpSeg, _, cpBT, err := writeLatestBinarySegmentWithCompanionsContext(context.Background(), snapDir, SegmentRef{
		Dataset:   SegmentDatasetCommitmentCheckpoint,
		Kind:      SegmentLatest,
		FromTxNum: 1,
		ToTxNum:   origHead.TxNum,
		Path:      "latest/corrupt-cp.seg",
	}, func(yield func(LatestEntry) error) error {
		return yield(LatestEntry{Key: rawdb.LatestStateCommitmentCheckpointLogicalKey(), Value: encodedCP})
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	kept = append(kept, headSeg, headBT, rootSeg, rootBT, cpSeg, cpBT)
	corruptManifest := NewManifestForChain(manifest.VisibleTxStart, manifest.VisibleTxEnd, kept, identity)
	corruptManifest.Generation = manifest.Generation + 1
	if err := PublishManifest(snapDir, corruptManifest); err != nil {
		t.Fatal(err)
	}
	if _, err := PublishSignedSnapshotCatalog(snapDir, priv); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	dbDir := filepath.Join(root, "chaindata")
	pebDB := openTestPebbleForIngestRestore(t, dbDir)
	defer pebDB.Close()

	_, _, err = RestoreSnapshotWithSSTIngestFromVerifiedCatalog(
		pebDB,
		snapDir,
		identity,
		[]ed25519.PublicKey{pub},
		IngestRestoreOptions{ShardCount: 4},
	)
	if err == nil || !strings.Contains(err.Error(), "source collection differs") {
		t.Fatalf("expected pre-ingest MuHash3072 mismatch error, got: %v", err)
	}

	// CRITICAL: ZERO SSTs may have been ingested into Pebble when pre-ingest
	// MuHash3072 verification fails!
	compReport, err := pebDB.InspectSSTCompression(pebbledb.DefaultSmallBlockCutoffBytes)
	if err != nil {
		t.Fatal(err)
	}
	if compReport.TotalFiles != 0 {
		t.Fatalf("corrupt manifest root ingested %d SST files into Pebble, want 0", compReport.TotalFiles)
	}
	if err := rawdb.CheckEmptyStateCommitmentSources(pebDB); err != nil {
		t.Fatalf("corrupt manifest root mutated Pebble commitment sources: %v", err)
	}
	if _, present, err := rawdb.ReadStateCommitmentHead(pebDB); err != nil || present {
		t.Fatalf("HEAD published on corrupt manifest root: present=%t err=%v", present, err)
	}
	if marker, err := rawdb.StateCommitmentRestoreInProgress(pebDB); err != nil || !marker {
		t.Fatalf("restore-in-progress marker = (%t, %v), want true", marker, err)
	}
	dirEntries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(dirEntries) != 1 || dirEntries[0].Name() != "chaindata" {
		t.Fatalf("temp SST staging dir leaked after corrupt manifest abort: %v", dirEntries)
	}
}

type testOnlineFreezerSource struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *testOnlineFreezerSource) Tail() (uint64, error) { return s.f.Tail() }

func makeTestOnlineBlock(number uint64, parent common.Hash, withTx bool) (*types.Block, []byte, []byte, common.Hash) {
	var txs []*corepb.Transaction
	var txHash common.Hash
	if withTx {
		txPB := &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				RefBlockBytes: []byte{0x00, byte(number)},
				RefBlockHash:  bytes.Repeat([]byte{byte(number + 1)}, 8),
				Expiration:    int64(1_700_000_000_000 + number*3000 + 60_000),
				Timestamp:     int64(1_700_000_000_000 + number*3000),
			},
			Signature: [][]byte{bytes.Repeat([]byte{0x42}, 65)},
		}
		txHash = types.NewTransactionFromPB(txPB).Hash()
		txs = []*corepb.Transaction{txPB}
	}
	pb := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         int64(number),
				ParentHash:     parent.Bytes(),
				Timestamp:      int64(1_700_000_000_000 + number*3000),
				WitnessAddress: append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x22}, 20)...),
			},
			WitnessSignature: bytes.Repeat([]byte{0x33}, 65),
		},
		Transactions: txs,
	}
	blk := types.NewBlockFromPB(pb)
	rawBlk, err := proto.Marshal(pb)
	if err != nil {
		panic(err)
	}
	var rawRet []byte
	if withTx {
		ret := &corepb.TransactionRet{
			BlockNumber:    int64(number),
			BlockTimeStamp: blk.Timestamp(),
			Transactioninfo: []*corepb.TransactionInfo{
				{
					Id:             txHash[:],
					Fee:            1000 + int64(number),
					BlockNumber:    int64(number),
					BlockTimeStamp: blk.Timestamp(),
					Log: []*corepb.TransactionInfo_Log{
						{
							Address: bytes.Repeat([]byte{0x77}, 20),
							Topics:  [][]byte{bytes.Repeat([]byte{byte(number)}, 32)},
							Data:    fmt.Appendf(nil, "event-data-%d", number),
						},
					},
				},
			},
		}
		rawRet, err = proto.Marshal(ret)
		if err != nil {
			panic(err)
		}
	}
	return blk, rawBlk, rawRet, txHash
}

func TestOnlineChainFreezerBuildCatalogToZeroTouchRestore(t *testing.T) {
	srcRoot := t.TempDir()
	srcSnapDir := filepath.Join(srcRoot, "state-snapshots")
	srcHot := openTestPebbleForIngestRestore(t, filepath.Join(srcRoot, "chaindata"))
	defer srcHot.Close()

	srcFz := openChainFreezerTestStore(t, filepath.Join(srcRoot, "ancient"))
	defer srcFz.Close()

	srcMgr, err := OpenManager(srcSnapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer srcMgr.Close()
	srcChainDB := rawdb.NewChainDB(srcHot, rawdb.NewFallbackAncientReader(rawdb.NewFreezerReader(srcFz), srcMgr))
	srcChainDB.SetEventLogReader(srcMgr)

	// Build 11 canonical blocks [0..10]:
	// - Blocks [0..3] are frozen in Ancient V2 (with block #0 having empty
	//   ancient stateRoot to test ReadGenesisStateRootStrict hydration, and
	//   blocks 1..3 carrying transactions & logs).
	// - Blocks [4..9] are solidified canonical blocks residing ONLY in hot
	//   ChainDB (simulating live runtime MarginBlocks / 65,536-block V2 gap).
	// - Block [10] is unsolidified tip in hot ChainDB (must NEVER be exported).
	const totalBlocks = 11
	const solidBlock = 9
	blocks := make([]*types.Block, totalBlocks)
	rawBlocks := make([][]byte, totalBlocks)
	rawRets := make([][]byte, totalBlocks)
	txHashes := make([]common.Hash, totalBlocks)
	stateRoots := make([]common.Hash, totalBlocks)

	genRoot := common.Hash{0xaa, 0x00, 0x01}
	stateRoots[0] = genRoot
	rawdb.WriteGenesisStateRoot(srcHot, genRoot)

	var parent common.Hash
	for n := uint64(0); n < totalBlocks; n++ {
		blk, rawB, rawR, txH := makeTestOnlineBlock(n, parent, n > 0)
		blocks[n] = blk
		rawBlocks[n] = rawB
		rawRets[n] = rawR
		txHashes[n] = txH
		parent = blk.Hash()
		if n > 0 {
			stateRoots[n] = common.Hash{0xbb, byte(n)}
		}
	}

	// Populate state at solidified cut block #9 (txNum = 25) and compute real MuHash3072 HEAD.
	owner := coldBuilderOwner(42)
	if err := rawdb.WriteStateAccountLatest(srcHot, owner, []byte("online-catalog-account")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVGeneration(srcHot, owner, 2); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(srcHot, owner, 2, kvdomains.ContractStorage, []byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	cutHead := seedTestMuHashHead(t, srcHot, solidBlock, 25, blocks[solidBlock].Hash())
	cutHead.ParentHash = blocks[solidBlock].ParentHash()
	if err := rawdb.WriteStateCommitmentHead(srcHot, cutHead); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateExecutionProperties(srcHot, rawdb.StateExecutionProperties{
		BlockNum:           int64(solidBlock),
		Timestamp:          blocks[solidBlock].Timestamp(),
		SolidifiedBlockNum: int64(solidBlock),
		BlockHash:          blocks[solidBlock].Hash(),
	}); err != nil {
		t.Fatal(err)
	}
	stateRoots[solidBlock] = cutHead.Root

	// Freeze [0..3] into Ancient V2:
	// - Block #0 has empty ancient stateRoot to prove ReadGenesisStateRootStrict hydration.
	// - Block #2 has an R25 empty ancient stateRoot placeholder while preserving hot
	//   bsr-<hash> in srcHot (without hot block body b-2) to prove >0 bsr- fallback.
	if _, err := srcFz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		for n := uint64(0); n <= 3; n++ {
			if err := op.AppendRaw(rawdb.AncientBlocksTable, n, rawBlocks[n]); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdb.AncientTxInfosTable, n, rawRets[n]); err != nil {
				return err
			}
			var sr []byte
			if n > 0 && n != 2 {
				sr = stateRoots[n].Bytes()
			}
			if err := op.AppendRaw(rawdb.AncientStateRootsTable, n, sr); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("freeze [0..3]: %v", err)
	}
	if err := srcFz.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteBlockStateRoot(srcHot, blocks[2].Hash(), stateRoots[2]); err != nil {
		t.Fatal(err)
	}

	// Write blocks [4..10] into hot ChainDB only.
	for n := uint64(4); n < totalBlocks; n++ {
		if err := rawdb.WriteBlockEncoded(srcHot, blocks[n], rawBlocks[n]); err != nil {
			t.Fatal(err)
		}
		if len(rawRets[n]) > 0 {
			if err := rawdb.WriteTransactionInfosRaw(srcHot, n, rawRets[n]); err != nil {
				t.Fatal(err)
			}
		}
		if err := rawdb.WriteBlockStateRoot(srcHot, blocks[n].Hash(), stateRoots[n]); err != nil {
			t.Fatal(err)
		}
	}

	freezerSource := &testOnlineFreezerSource{
		AncientReader: rawdb.NewFreezerReader(srcFz),
		f:             srcFz,
	}
	verCache := NewChainFreezerVerificationCache(srcSnapDir)

	// 1. Before latest-state cut exists, an active freezer write (observed=false)
	// defers background online export cleanly without contending.
	deferredRes, err := BuildOnlineChainFreezerSnapshotPass(OnlineChainFreezerSourceConfig{
		Ancient: freezerSource,
		TryAncientStatus: func() (uint64, bool) {
			return 0, false
		},
		Chain:           srcChainDB,
		SolidifiedBlock: func() int64 { return solidBlock },
	}, ChainFreezerSnapshotConfig{
		Dir:               srcSnapDir,
		BatchBlocks:       2,
		VerificationCache: verCache,
	})
	if err != nil || !deferredRes.ResourceDeferred || deferredRes.Built {
		t.Fatalf("expected non-cut active freezer write to defer cleanly, got (%+v, %v)", deferredRes, err)
	}

	// 2. Background pass (no latest cut yet) exports one batch [0..1] of sealed Ancient V2.
	bgRes, err := BuildOnlineChainFreezerSnapshotPass(OnlineChainFreezerSourceConfig{
		Ancient: freezerSource,
		TryAncientStatus: func() (uint64, bool) {
			cov, _, obs := srcFz.TryDirectV2AppendStatus()
			return cov, obs
		},
		Chain:           srcChainDB,
		SolidifiedBlock: func() int64 { return solidBlock },
	}, ChainFreezerSnapshotConfig{
		Dir:               srcSnapDir,
		BatchBlocks:       2,
		VerificationCache: verCache,
	})
	if err != nil || !bgRes.Built || bgRes.FromBlock != 0 || bgRes.ToBlock != 1 || bgRes.ColdHead != 2 {
		t.Fatalf("background sealed V2 batch = (%+v, %v), want [0..1] ColdHead=2", bgRes, err)
	}

	// 3. Runtime builds and integrates latest-state cut at solidified block #9 (txNum=25),
	// plus state-domain history [1..25], while HeavyWorkGate enters cooldown (simulating
	// Step 1 -> Step 2 of SnapshotLifecycle.OnePass).
	if _, err := NewAggregator(srcSnapDir).BuildLatest(srcHot, AggregatorBuildOptions{
		FromTxNum: 1,
		ToTxNum:   25,
	}); err != nil {
		t.Fatalf("BuildLatest: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(srcHot, &rawdb.StateDomainChange{
		BlockNum:   solidBlock,
		BlockHash:  blocks[solidBlock].Hash(),
		TxNum:      25,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      owner,
		NextExists: true,
		Next:       []byte("online-catalog-account"),
	}); err != nil {
		t.Fatal(err)
	}
	histRefs, err := BuildStateDomainChangeHistorySegmentsFromDB(srcHot, srcSnapDir, 1, 25, "history/state-domain-change-1-25.seg")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAggregator(srcSnapDir).Integrate(1, 25, histRefs); err != nil {
		t.Fatal(err)
	}

	blockedGate := maintenance.NewHeavyWorkGateWithCooldown(time.Hour)
	rel, ok := blockedGate.TryAcquire()
	if !ok {
		t.Fatal("expected initial gate lease")
	}
	rel() // Put blockedGate into 1h recovery cooldown right before online ChainFreezerBuild.

	deferredCutRes, err := BuildOnlineChainFreezerSnapshotPass(OnlineChainFreezerSourceConfig{
		Ancient: freezerSource,
		TryAncientStatus: func() (uint64, bool) {
			cov, _, obs := srcFz.TryDirectV2AppendStatus()
			return cov, obs
		},
		Chain:           srcChainDB,
		SolidifiedBlock: func() int64 { return solidBlock },
	}, ChainFreezerSnapshotConfig{
		Dir:               srcSnapDir,
		BatchBlocks:       3,
		HeavyWorkGate:     blockedGate,
		VerificationCache: verCache,
	})
	if err != nil {
		t.Fatalf("deferred cut-critical BuildOnlineChainFreezerSnapshotPass: %v", err)
	}
	if !deferredCutRes.ResourceDeferred || !deferredCutRes.CutCoverageIncomplete || deferredCutRes.Built || deferredCutRes.ColdHead != 2 {
		t.Fatalf("expected cut-critical pass to honor HeavyWorkGate deferral with CutCoverageIncomplete=true ColdHead=2, got %+v", deferredCutRes)
	}

	admittingGate := maintenance.NewHeavyWorkGateWithCooldownAfter(time.Hour, time.Hour)
	cutRes, err := BuildOnlineChainFreezerSnapshotPass(OnlineChainFreezerSourceConfig{
		Ancient: freezerSource,
		TryAncientStatus: func() (uint64, bool) {
			cov, _, obs := srcFz.TryDirectV2AppendStatus()
			return cov, obs
		},
		Chain:           srcChainDB,
		SolidifiedBlock: func() int64 { return solidBlock },
	}, ChainFreezerSnapshotConfig{
		Dir:               srcSnapDir,
		BatchBlocks:       3,
		HeavyWorkGate:     admittingGate,
		VerificationCache: verCache,
	})
	if err != nil {
		t.Fatalf("cut-critical BuildOnlineChainFreezerSnapshotPass: %v", err)
	}
	if !cutRes.Built || cutRes.FromBlock != 2 || cutRes.ToBlock != solidBlock || cutRes.ColdHead != solidBlock+1 {
		t.Fatalf("cut-critical pass = %+v, want [2..%d] ColdHead=%d (excluding unsolidified block 10)", cutRes, solidBlock, solidBlock+1)
	}
	if gotAcq := admittingGate.Observation().Acquisitions; gotAcq != 3 {
		t.Fatalf("HeavyWorkGate acquisitions across 3 cut-critical batches = %d, want 3", gotAcq)
	}

	// Bind chain identity and publish signed runtime catalog over HTTPServer.
	identity := ChainIdentity{
		ChainID:     1,
		NetworkID:   1,
		GenesisHash: fmt.Sprintf("%x", blocks[0].Hash()),
	}
	if _, err := EnsureProductionManifestChainIdentity(srcSnapDir, identity); err != nil {
		t.Fatal(err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PublishSignedSnapshotCatalog(srcSnapDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	srv := NewHTTPServer(HTTPServerConfig{Addr: "127.0.0.1:0", Dir: srcSnapDir})
	if err := srv.Start(); err != nil {
		t.Fatalf("HTTPServer.Start: %v", err)
	}
	defer srv.Stop()

	// 4. Zero-touch fetch + SST-ingest + chain-freezer + canonical boundary restore
	// on a fresh destination node for both "archive" and windowed "full" profiles!
	for _, tc := range []struct {
		name     string
		profile  FetchProfile
		window   uint64
		windowed bool
	}{
		{name: "archive", profile: FetchProfileArchive, window: 0, windowed: false},
		{name: "full-windowed", profile: FetchProfileFull, window: 4, windowed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dstRoot := t.TempDir()
			dstSnapDir := filepath.Join(dstRoot, "state-snapshots")
			if _, err := FetchRemoteSnapshot(context.Background(), FetchRemoteSnapshotOptions{
				BaseURL:     "http://" + srv.ListenAddr(),
				Dir:         dstSnapDir,
				Expected:    identity,
				TrustedKeys: []ed25519.PublicKey{pub},
				Profile:     tc.profile,
				BlockWindow: tc.window,
			}); err != nil {
				t.Fatalf("FetchRemoteSnapshot(%s): %v", tc.name, err)
			}

			dstHot := openTestPebbleForIngestRestore(t, filepath.Join(dstRoot, "chaindata"))
			defer dstHot.Close()
			dstFz := openChainFreezerTestStore(t, filepath.Join(dstRoot, "ancient"))
			defer dstFz.Close()
			dstFzStore := &testChainFreezerAncientStore{
				AncientReader: rawdb.NewFreezerReader(dstFz),
				f:             dstFz,
			}

			var freezerRes *RestoreVerifiedChainFreezerResult
			var boundary *RestoreCanonicalBoundaryResult
			res, inFlight, err := RestoreSnapshotWithSSTIngestFromVerifiedCatalog(
				dstHot,
				dstSnapDir,
				identity,
				[]ed25519.PublicKey{pub},
				IngestRestoreOptions{
					RestoreVerifiedSnapshotOptions: RestoreVerifiedSnapshotOptions{
						Profile:      tc.profile,
						WindowBlocks: tc.window,
						BeforePublish: func(staged ethdb.KeyValueStore, m *Manifest) error {
							var bErr error
							freezerRes, bErr = RestoreChainFreezerFromPinnedManifestWithOptions(dstFzStore, dstSnapDir, m, RestoreChainFreezerOptions{
								IndexWriter:       staged,
								ProgressWriter:    staged,
								HotBlockWriter:    staged,
								PreferColdIndexes: !tc.windowed,
								WindowedRestore:   tc.windowed,
								CutBlock:          solidBlock,
							})
							if bErr != nil {
								return bErr
							}
							dstMgr, mErr := OpenPinnedManager(dstSnapDir, m)
							if mErr != nil {
								return mErr
							}
							chain := rawdb.NewChainDB(staged, rawdb.NewFallbackAncientReader(dstFzStore, dstMgr))
							chain.SetChainIndexReader(dstMgr)
							genBlk, ok, gErr := rawdb.ReadBlockStrict(chain, 0)
							if gErr != nil || !ok || genBlk.Hash() != blocks[0].Hash() {
								return fmt.Errorf("genesis block check failed: ok=%t err=%v", ok, gErr)
							}
							boundary, bErr = VerifyCanonicalBoundaryFromRestoredSnapshot(staged, chain, m)
							return bErr
						},
					},
				},
			)
			if err != nil {
				t.Fatalf("RestoreSnapshotWithSSTIngestFromVerifiedCatalog(%s): %v", tc.name, err)
			}
			if !inFlight.IngestStats.UsedSSTIngest || res.RestoredTxNum != 25 {
				t.Fatalf("unexpected restore outcome: res=%+v inFlight=%+v", res, inFlight)
			}
			if boundary == nil || boundary.BlockNum != solidBlock || boundary.BlockHash != blocks[solidBlock].Hash() {
				t.Fatalf("canonical boundary = %+v, want block %d (%x)", boundary, solidBlock, blocks[solidBlock].Hash())
			}
			if freezerRes == nil || !freezerRes.HasRange || freezerRes.ToBlock != solidBlock {
				t.Fatalf("freezer restore result = %+v, want ToBlock=%d", freezerRes, solidBlock)
			}
			if !tc.windowed {
				// Verify genesis #0 hydrated state root AND block #2 R25 hot bsr- fallback
				// state root are both present in restored Ancient V2!
				gotGenRoot, err := dstFzStore.Ancient(rawdb.AncientStateRootsTable, 0)
				if err != nil || !bytes.Equal(gotGenRoot, genRoot.Bytes()) {
					t.Fatalf("restored ancient genesis state root = (%x, %v), want %x", gotGenRoot, err, genRoot)
				}
				gotBlock2Root, err := dstFzStore.Ancient(rawdb.AncientStateRootsTable, 2)
				if err != nil || !bytes.Equal(gotBlock2Root, stateRoots[2].Bytes()) {
					t.Fatalf("restored ancient block 2 state root = (%x, %v), want %x", gotBlock2Root, err, stateRoots[2])
				}
			} else if freezerRes.GenesisStateRoot != genRoot {
				t.Fatalf("windowed GenesisStateRoot = %x, want %x", freezerRes.GenesisStateRoot, genRoot)
			}
		})
	}
}

type testChainFreezerAncientStore struct {
	rawdb.AncientReader
	f *rawdbfreezer.Freezer
}

func (s *testChainFreezerAncientStore) ModifyAncients(fn func(rawdb.AncientWriteOp) error) (int64, error) {
	return s.f.ModifyAncients(fn)
}
func (s *testChainFreezerAncientStore) TruncateHead(items uint64) (uint64, error) {
	return s.f.TruncateHead(items)
}
func (s *testChainFreezerAncientStore) Sync() error { return s.f.Sync() }
func (s *testChainFreezerAncientStore) AdvanceExpiredV2Range(from, to uint64) error {
	return s.f.AdvanceExpiredV2Range(from, to)
}

type faultInjectingAncientSource struct {
	ChainFreezerSnapshotSource
	errKind string
	errNum  uint64
	err     error
}

func (f *faultInjectingAncientSource) Ancient(kind string, number uint64) ([]byte, error) {
	if f.err != nil && kind == f.errKind && number == f.errNum {
		return nil, f.err
	}
	return f.ChainFreezerSnapshotSource.Ancient(kind, number)
}

func TestOnlineChainFreezerSourceErrorPropagationAndMissingStateRootFailClosed(t *testing.T) {
	root := t.TempDir()
	hot := openTestPebbleForIngestRestore(t, filepath.Join(root, "chaindata"))
	defer hot.Close()
	fz := openChainFreezerTestStore(t, filepath.Join(root, "ancient"))
	defer fz.Close()

	blk0, rawB0, _, _ := makeTestOnlineBlock(0, common.Hash{}, false)
	blk1, rawB1, rawR1, _ := makeTestOnlineBlock(1, blk0.Hash(), true)
	genRoot := common.Hash{0xaa, 0x01}
	root1 := common.Hash{0xbb, 0x01}
	rawdb.WriteGenesisStateRoot(hot, genRoot)

	// Freeze blocks 0 and 1 with EMPTY ancient state_roots[1] placeholder.
	if _, err := fz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		if err := op.AppendRaw(rawdb.AncientBlocksTable, 0, rawB0); err != nil {
			return err
		}
		if err := op.AppendRaw(rawdb.AncientTxInfosTable, 0, nil); err != nil {
			return err
		}
		if err := op.AppendRaw(rawdb.AncientStateRootsTable, 0, nil); err != nil {
			return err
		}
		if err := op.AppendRaw(rawdb.AncientBlocksTable, 1, rawB1); err != nil {
			return err
		}
		if err := op.AppendRaw(rawdb.AncientTxInfosTable, 1, rawR1); err != nil {
			return err
		}
		return op.AppendRaw(rawdb.AncientStateRootsTable, 1, nil)
	}); err != nil {
		t.Fatal(err)
	}
	if err := fz.Sync(); err != nil {
		t.Fatal(err)
	}

	baseSource := &testOnlineFreezerSource{
		AncientReader: rawdb.NewFreezerReader(fz),
		f:             fz,
	}
	chainDB := rawdb.NewChainDB(hot, nil)

	// 1. Missing both ancient state_roots[1] and hot bsr-<blk1.Hash()> MUST fail closed
	// (never export an empty state root into a catalog!).
	failSnapDir := filepath.Join(root, "snap-missing-root")
	if _, err := BuildOnlineChainFreezerSnapshotPass(OnlineChainFreezerSourceConfig{
		Ancient: baseSource,
		Chain:   chainDB,
	}, ChainFreezerSnapshotConfig{Dir: failSnapDir, BatchBlocks: 4}); err == nil {
		t.Fatal("expected BuildOnlineChainFreezerSnapshotPass to fail closed when block 1 state root is empty in ancient and missing in hot bsr-")
	}

	// 2. Writing hot bsr-<blk1.Hash()> allows empty ancient state_roots[1] to hydrate cleanly.
	if err := rawdb.WriteBlockStateRoot(hot, blk1.Hash(), root1); err != nil {
		t.Fatal(err)
	}

	// 3. Non-ErrNotInAncient ancient read errors MUST propagate instead of falling back to hot DB.
	boom := fmt.Errorf("injected ancient disk corruption")
	if err := rawdb.WriteBlockEncoded(hot, blk1, rawB1); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionInfosRaw(hot, 1, rawR1); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{rawdb.AncientBlocksTable, rawdb.AncientTxInfosTable, rawdb.AncientStateRootsTable} {
		errSnapDir := filepath.Join(root, "snap-err-"+table)
		_, err := BuildOnlineChainFreezerSnapshotPass(OnlineChainFreezerSourceConfig{
			Ancient: &faultInjectingAncientSource{
				ChainFreezerSnapshotSource: baseSource,
				errKind:                    table,
				errNum:                     1,
				err:                        boom,
			},
			Chain: chainDB,
		}, ChainFreezerSnapshotConfig{Dir: errSnapDir, BatchBlocks: 4})
		if err == nil || !strings.Contains(err.Error(), "injected ancient disk corruption") {
			t.Fatalf("table %s swallowed ancient error: got %v, want %v", table, err, boom)
		}
	}

	// 4. Clean build with hot bsr- fallback succeeds and exports root1.
	okSnapDir := filepath.Join(root, "snap-ok")
	res, err := BuildOnlineChainFreezerSnapshotPass(OnlineChainFreezerSourceConfig{
		Ancient: baseSource,
		Chain:   chainDB,
	}, ChainFreezerSnapshotConfig{Dir: okSnapDir, BatchBlocks: 4})
	if err != nil || !res.Built || res.ColdHead != 2 {
		t.Fatalf("clean online export with hot bsr- fallback = (%+v, %v), want Built=true ColdHead=2", res, err)
	}
	okMgr, err := OpenManager(okSnapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer okMgr.Close()
	gotRoot1, err := okMgr.Ancient(rawdb.AncientStateRootsTable, 1)
	if err != nil || !bytes.Equal(gotRoot1, root1.Bytes()) {
		t.Fatalf("exported cold state root for block 1 = (%x, %v), want %x", gotRoot1, err, root1)
	}
}

func TestSSTIngestRestoreThroughDirectHistoryStoreAndUnpublishedSidecars(t *testing.T) {
	snapDir := filepath.Join(t.TempDir(), "snapshots")
	identity, pub, _, wantHead := seedMultiDomainLatestAndHistoryFixture(t, snapDir)

	// 1. RestoreSnapshotWithSSTIngestFromVerifiedCatalog through DirectHistoryStore
	// with attached persistent sidecars (.cidx + .sflt) and pre-existing sidecar files.
	root := t.TempDir()
	hotDir := filepath.Join(root, "chaindata")
	histDir := filepath.Join(root, "history")
	hotPeb := openTestPebbleForIngestRestore(t, hotDir)
	histPeb, err := rawdb.NewDirectHistoryPebbleDB(histDir, 16, 32, false)
	if err != nil {
		_ = hotPeb.Close()
		t.Fatal(err)
	}
	dhs := rawdb.NewDirectHistoryStore(hotPeb, histPeb)
	sidecarOpts := rawdb.DefaultPersistentSidecarOptions()
	sidecarOpts.EnableStorageFilter = true
	wrappedStore, sidecars := rawdb.EnablePersistentSidecars(dhs, sidecarOpts)
	defer func() {
		sidecars.Detach()
		_ = dhs.Close()
	}()
	if wrappedStore != dhs {
		t.Fatal("expected EnablePersistentSidecars to preserve DirectHistoryStore pointer")
	}

	// Pre-populate in-memory sidecars and on-disk sidecar files before restore
	// (leaving the DB itself completely empty so unpublishedRestore accepts it).
	staleCode := []byte{0x60, 0xaa, 0x60, 0xbb, 0xf3}
	staleCodeHash := common.Keccak256(staleCode)
	sidecars.CodeSizeIndex().Put(staleCodeHash, uint32(len(staleCode)))
	preContract := common.Address{0x41, 0x11, 0x22, 0x33}
	if n, err := sidecars.StorageFilterTracker().EnrollContract(dhs, preContract, 0); err != nil || n != 0 {
		t.Fatalf("EnrollContract on empty store = (%d, %v), want (0, nil)", n, err)
	}
	if !sidecars.StorageFilterTracker().IsEnrolled(preContract.AccountID(), 0) {
		t.Fatal("expected preContract enrolled before restore")
	}
	cidxPath := filepath.Join(hotDir, rawdb.CodeSizeSidecarFilename)
	sfltPath := filepath.Join(hotDir, rawdb.StorageFilterSidecarFilename)
	if err := sidecars.CodeSizeIndex().SaveFile(cidxPath); err != nil {
		t.Fatal(err)
	}
	if err := sidecars.StorageFilterTracker().SaveFile(sfltPath, rawdb.StorageFilterMeta{
		SolidifiedBlock: 1,
		SolidifiedHash:  common.Hash{0x01},
	}); err != nil {
		t.Fatal(err)
	}

	res, inFlight, err := RestoreSnapshotWithSSTIngestFromVerifiedCatalog(
		dhs,
		snapDir,
		identity,
		[]ed25519.PublicKey{pub},
		IngestRestoreOptions{ShardCount: 4},
	)
	if err != nil {
		t.Fatalf("RestoreSnapshotWithSSTIngestFromVerifiedCatalog(DirectHistoryStore): %v", err)
	}
	if !inFlight.IngestStats.UsedSSTIngest || inFlight.IngestStats.FilesIngested == 0 {
		t.Fatalf("expected DirectHistoryStore to take SST ingest path (no batch fallback), got stats=%+v", inFlight.IngestStats)
	}
	if res.RestoredTxNum != wantHead.TxNum || res.ChangesRestored == 0 {
		t.Fatalf("unexpected DirectHistoryStore restore result: %+v", res)
	}

	// Verify hot Pebble received L6 SSTs directly while history Pebble received state-domain history!
	compReport, err := hotPeb.InspectSSTCompression(pebbledb.DefaultSmallBlockCutoffBytes)
	if err != nil {
		t.Fatal(err)
	}
	if compReport.L6Files == 0 {
		t.Fatalf("expected ingested L6 SSTs in DirectHistoryStore hot Pebble, got %+v", compReport)
	}
	histEntries := collectAllDBEntries(t, histPeb)
	if len(histEntries) == 0 {
		t.Fatal("expected restored state-domain history rows routed to DirectHistoryStore history Pebble")
	}

	// Verify InvalidateSidecarsOnDirectMutation saw through unpublishedRestore -> DirectHistoryStore!
	if _, ok := sidecars.CodeSizeIndex().Lookup(staleCodeHash); ok {
		t.Fatal("stale in-memory .cidx entry survived SST ingest through unpublishedRestore")
	}
	if sidecars.StorageFilterTracker().IsEnrolled(preContract.AccountID(), 0) {
		t.Fatal("stale in-memory .sflt enrollment survived SST ingest through unpublishedRestore")
	}
	if _, err := os.Stat(cidxPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale on-disk .cidx removed after SST ingest, stat err=%v", err)
	}
	if _, err := os.Stat(sfltPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale on-disk .sflt removed after SST ingest, stat err=%v", err)
	}

	mgr, err := OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	if err := VerifyRestoredSnapshotBoundary(dhs, mgr, mgr.Manifest()); err != nil {
		t.Fatalf("VerifyRestoredSnapshotBoundary(DirectHistoryStore): %v", err)
	}

	// 2. Direct Manager.RestoreLatest on a fresh DirectHistoryStore also takes the SST path.
	hot2 := openTestPebbleForIngestRestore(t, filepath.Join(root, "chaindata-direct"))
	hist2, err := rawdb.NewDirectHistoryPebbleDB(filepath.Join(root, "history-direct"), 16, 32, false)
	if err != nil {
		_ = hot2.Close()
		t.Fatal(err)
	}
	dhs2 := rawdb.NewDirectHistoryStore(hot2, hist2)
	defer dhs2.Close()
	if err := mgr.RestoreLatest(dhs2, wantHead.TxNum); err != nil {
		t.Fatalf("mgr.RestoreLatest(DirectHistoryStore): %v", err)
	}
	comp2, err := hot2.InspectSSTCompression(pebbledb.DefaultSmallBlockCutoffBytes)
	if err != nil {
		t.Fatal(err)
	}
	if comp2.L6Files == 0 {
		t.Fatalf("expected mgr.RestoreLatest(DirectHistoryStore) to ingest L6 SSTs directly, got %+v", comp2)
	}
}

func TestContiguousChainFreezerColdHeadAndPreflightCutGate(t *testing.T) {
	mkRef := func(from, to uint64) SegmentRef {
		return SegmentRef{
			Dataset:   SegmentDatasetChainFreezer,
			Kind:      SegmentChainFreezer,
			FromTxNum: from,
			ToTxNum:   to,
			Path:      ChainFreezerSegmentPath(from, to),
		}
	}
	// R3-1: Multi-segment manifests ([0,1], [2,4] -> ColdHead 5) must not return 0
	// despite chainFreezerRefs sorting descending by ToTxNum!
	if got := ContiguousChainFreezerColdHead(&Manifest{
		Segments: []SegmentRef{mkRef(0, 1), mkRef(2, 4)},
	}); got != 5 {
		t.Fatalf("ContiguousChainFreezerColdHead([0,1],[2,4]) = %d, want 5", got)
	}
	if got := ContiguousChainFreezerColdHead(&Manifest{
		Segments: []SegmentRef{mkRef(0, 1), mkRef(3, 4)},
	}); got != 2 {
		t.Fatalf("ContiguousChainFreezerColdHead([0,1],[3,4]) = %d, want 2", got)
	}
	if got := ContiguousChainFreezerColdHead(&Manifest{
		Segments: []SegmentRef{mkRef(2, 4)},
	}); got != 0 {
		t.Fatalf("ContiguousChainFreezerColdHead([2,4]) = %d, want 0", got)
	}

	// Verify PreflightCatalogWithCutFreezerGate(true) & PublishCatalogIfManifestChangedWithCutFreezerGate(true)
	// refuse to upgrade/sign an incomplete latest-state cut manifest lacking [0, cutBlock+1) chain_freezer!
	snapDir := filepath.Join(t.TempDir(), "snapshots")
	identity, _, priv, _ := seedMultiDomainLatestAndHistoryFixture(t, snapDir)
	// seedMultiDomainLatestAndHistoryFixture publishes LatestState at block 12 WITHOUT chain_freezer segments.
	manifest, err := LoadProductionManifest(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	covered, err := ManifestHasRequiredCutChainFreezerCoverage(snapDir, manifest, nil)
	if err != nil || covered {
		t.Fatalf("ManifestHasRequiredCutChainFreezerCoverage without freezer = (%v, %v), want (false, nil)", covered, err)
	}

	runner := NewRunner(nil, Config{
		Dir:               snapDir,
		Enabled:           true,
		HistoryWindow:     1,
		CatalogSigningKey: priv,
		CatalogChain:      &identity,
	})
	// 1) Already-signed matching-checksum legacy catalog (ManifestPath == "manifest.json"):
	// R4-3: PreflightCatalogWithCutFreezerGate(true) MUST freeze/migrate it to immutable
	// published-manifests/... before OnePass mutates manifest.json so HTTPServer.Start()
	// never fails on restart with "legacy catalog manifest checksum mismatch"!
	existingCat, err := LoadSnapshotCatalog(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	existingCat.ManifestPath = ManifestFile
	sigPayload, err := existingCat.signaturePayload()
	if err != nil {
		t.Fatal(err)
	}
	existingCat.Signature = hex.EncodeToString(ed25519.Sign(priv, sigPayload))
	legacyBytes, err := json.Marshal(existingCat)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapDir, SnapshotCatalogFile), legacyBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runner.PreflightCatalogWithCutFreezerGate(true); err != nil {
		t.Fatalf("PreflightCatalogWithCutFreezerGate(true) on matching legacy catalog: %v", err)
	}
	afterMatchingPreflight, err := LoadSnapshotCatalog(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	if afterMatchingPreflight.ManifestPath == ManifestFile {
		t.Fatal("R4-3: expected already-signed matching legacy catalog to freeze into immutable published-manifests/... path")
	}

	// 2) Already-drifted legacy catalog (ManifestChecksum != current manifest.json) while
	// cut chain-freezer coverage is incomplete: PreflightCatalogWithCutFreezerGate(true)
	// MUST NOT sign the uncovered root manifest!
	driftedCat := *existingCat
	driftedCat.ManifestPath = ManifestFile
	driftedCat.ManifestChecksum = "sha256:" + strings.Repeat("11", 32)
	driftedPayload, err := driftedCat.signaturePayload()
	if err != nil {
		t.Fatal(err)
	}
	driftedCat.Signature = hex.EncodeToString(ed25519.Sign(priv, driftedPayload))
	driftedBytes, err := json.Marshal(&driftedCat)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapDir, SnapshotCatalogFile), driftedBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runner.PreflightCatalogWithCutFreezerGate(true); err != nil {
		t.Fatalf("PreflightCatalogWithCutFreezerGate(true) on drifted legacy catalog: %v", err)
	}
	afterDriftedPreflight, err := LoadSnapshotCatalog(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	if afterDriftedPreflight.ManifestPath != ManifestFile || afterDriftedPreflight.ManifestChecksum != driftedCat.ManifestChecksum {
		t.Fatalf("PreflightCatalogWithCutFreezerGate(true) prematurely signed drifted uncovered cut catalog: %+v", afterDriftedPreflight)
	}

	_ = os.Remove(filepath.Join(snapDir, SnapshotCatalogFile))
	published, err := runner.PublishCatalogIfManifestChangedWithCutFreezerGate(true)
	if err != nil || published {
		t.Fatalf("PublishCatalogIfManifestChangedWithCutFreezerGate(true) without chain_freezer = (%v, %v), want (false, nil)", published, err)
	}
}

func BenchmarkLatestSnapshotRestoreETLAndFullScanVsSSTIngestInFlight(b *testing.B) {
	snapDir := filepath.Join(b.TempDir(), "bench-snapshots")
	source := rawdb.NewMemoryDatabase()
	defer source.Close()

	domains := []kvdomains.KVDomain{
		kvdomains.ContractStorage,
		kvdomains.AccountAsset,
		kvdomains.SystemDelegation,
	}
	for i := 0; i < 4096; i++ {
		var rawAddr [21]byte
		rawAddr[0] = common.AddressPrefixMainnet
		rawAddr[1] = byte(i >> 4)
		rawAddr[2] = byte(i)
		rawAddr[20] = byte(i + 1)
		owner := common.BytesToAddress(rawAddr[:])
		if err := rawdb.WriteStateAccountLatest(source, owner, bytes.Repeat([]byte{byte(i)}, 96)); err != nil {
			b.Fatal(err)
		}
		if err := rawdb.WriteStateKVGeneration(source, owner, 1); err != nil {
			b.Fatal(err)
		}
		for dIdx, dom := range domains {
			var word [32]byte
			binary.BigEndian.PutUint64(word[24:], uint64(i*16+dIdx+1))
			if err := rawdb.WriteStateKVLatest(source, owner, 1, dom, fmt.Appendf(nil, "slot-%02d", dIdx), word[:]); err != nil {
				b.Fatal(err)
			}
		}
	}
	cutBlock := uint64(10)
	cutTx := uint64(50)
	cutHash := common.Hash{0x10, 0x50}
	if err := rawdb.WriteStateTxRange(source, cutBlock, cutHash, cutTx, cutTx); err != nil {
		b.Fatal(err)
	}
	acc, err := RebuildLatestMuHash(source)
	if err != nil {
		b.Fatal(err)
	}
	head := rawdb.NewStateCommitmentHead()
	head.BlockNum = cutBlock
	head.BlockHash = cutHash
	head.TxNum = cutTx
	head.Root = common.Hash(acc.Digest)
	head.State = acc.State
	if err := rawdb.WriteStateExecutionProperties(source, rawdb.StateExecutionProperties{
		BlockNum:  int64(cutBlock),
		Timestamp: 1_700_000_000_000,
		BlockHash: cutHash,
	}); err != nil {
		b.Fatal(err)
	}
	if err := rawdb.WriteStateCommitmentHead(source, head); err != nil {
		b.Fatal(err)
	}
	if err := rawdb.WriteLatestDomainCommitmentRoot(source, head.Root); err != nil {
		b.Fatal(err)
	}
	if err := rawdb.WriteStateCommitmentCheckpoint(source, &rawdb.StateCommitmentCheckpoint{
		BlockNum:  head.BlockNum,
		BlockHash: head.BlockHash,
		Root:      head.Root,
		Scheme:    head.Scheme,
	}); err != nil {
		b.Fatal(err)
	}
	built, err := NewAggregator(snapDir).BuildLatest(source, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: cutTx})
	if err != nil {
		b.Fatal(err)
	}
	identity := chainFreezerTestIdentity()
	if err := PublishManifest(snapDir, NewManifestForChain(1, cutTx, built.Segments, identity)); err != nil {
		b.Fatal(err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := PublishSignedSnapshotCatalog(snapDir, priv); err != nil {
		b.Fatal(err)
	}

	b.Run("SSTIngest_InFlightMuHash_WA1x", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			dbDir := filepath.Join(b.TempDir(), "chaindata")
			opts := pebbledb.DefaultOptions()
			opts.EnableL6Filter = true
			opts.DisableAutomaticCompactions = true
			db, err := pebbledb.New(dbDir, 16, 32, fmt.Sprintf("bench-ingest-%d/", i), false, opts)
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			if _, inFlight, err := RestoreSnapshotWithSSTIngestFromVerifiedCatalog(
				db, snapDir, identity, []ed25519.PublicKey{pub},
				IngestRestoreOptions{
					RestoreVerifiedSnapshotOptions: RestoreVerifiedSnapshotOptions{Profile: FetchProfileFull},
					VerifyFullScan:                 false,
				},
			); err != nil || !inFlight.IngestStats.UsedSSTIngest {
				b.Fatalf("restore err=%v stats=%+v", err, inFlight.IngestStats)
			}
			b.StopTimer()
			_ = db.Close()
		}
	})

	b.Run("LegacyETL_BatchLoad_PlusFullPebbleRescan", func(b *testing.B) {
		b.ReportAllocs()
		etlScratch := filepath.Join(b.TempDir(), "etl")
		if err := os.MkdirAll(etlScratch, 0o755); err != nil {
			b.Fatal(err)
		}
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			dbDir := filepath.Join(b.TempDir(), "chaindata")
			opts := pebbledb.DefaultOptions()
			opts.EnableL6Filter = true
			opts.DisableAutomaticCompactions = true
			db, err := pebbledb.New(dbDir, 16, 32, fmt.Sprintf("bench-etl-%d/", i), false, opts)
			if err != nil {
				b.Fatal(err)
			}
			// Hide SSTIngestStore behind a plain KeyValueStore adapter so restore
			// takes the legacy ETL collector + batch load + full Pebble re-scan path.
			plainDB := struct{ ethdb.KeyValueStore }{KeyValueStore: db}
			b.StartTimer()
			if _, err := RestoreSnapshotFromVerifiedCatalogWithOptions(
				plainDB, snapDir, identity, []ed25519.PublicKey{pub},
				RestoreVerifiedSnapshotOptions{
					Profile: FetchProfileFull,
					ETL:     RestoreETLOptions{TempDir: etlScratch},
				},
			); err != nil {
				b.Fatalf("legacy restore err=%v", err)
			}
			b.StopTimer()
			_ = db.Close()
		}
	})
}

