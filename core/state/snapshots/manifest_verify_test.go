package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestVerifyLoadedManifestFilesDelegatesStateHistoryWithCallerContext(t *testing.T) {
	dir := t.TempDir()
	segRef, idxRef, accessorRef, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 10,
		ToTxNum:   11,
		Path:      "history/state-domain-change-10-11.seg",
	}, []*rawdb.StateDomainChange{
		binaryStateDomainChange(1, 10, 1, "slot/a"),
		binaryStateDomainChange(2, 11, 1, "slot/b"),
	})
	if err != nil {
		t.Fatalf("write state-domain history: %v", err)
	}
	manifest := NewManifest(10, 11, []SegmentRef{segRef, idxRef, accessorRef})
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "caller")
	calls := 0
	report, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{
		Context: ctx,
		StateDomainHistoryVerifier: func(got context.Context, _ string, _ *Manifest, ref SegmentRef) error {
			calls++
			if got.Value(contextKey{}) != "caller" {
				t.Fatal("state-history verifier did not receive caller context")
			}
			if ref.Path != segRef.Path {
				t.Fatalf("delegated ref = %q, want %q", ref.Path, segRef.Path)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("VerifyLoadedManifestFiles: %v", err)
	}
	if calls != 1 || report.ActiveSegments != 3 {
		t.Fatalf("delegated calls/report = %d/%+v, want one call and three active refs", calls, report)
	}
}

func TestVerifyRemoteManifestFiles(t *testing.T) {
	dir, identity := writeVerifiableHeadManifest(t)

	report, err := VerifyRemoteManifestFiles(dir, identity)
	if err != nil {
		t.Fatalf("VerifyRemoteManifestFiles: %v", err)
	}
	if report.ActiveSegments == 0 || report.RetiredSegments != 0 {
		t.Fatalf("report = %+v, want 1 active / 0 retired", report)
	}
}

func TestVerifyRemoteManifestFilesRejectsWrongChain(t *testing.T) {
	dir, identity := writeVerifiableHeadManifest(t)
	identity.NetworkID++

	if _, err := VerifyRemoteManifestFiles(dir, identity); err == nil {
		t.Fatal("wrong chain identity accepted")
	}
}

func TestVerifyRemoteManifestFilesRejectsCorruptSegment(t *testing.T) {
	dir, identity := writeVerifiableHeadManifest(t)
	manifest, err := LoadManifest(dir)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(manifest.Segments) == 0 {
		t.Fatalf("segments = %d, want 1", len(manifest.Segments))
	}
	if err := os.WriteFile(filepath.Join(dir, manifest.Segments[0].Path), []byte(`{"corrupt":true}`), 0o644); err != nil {
		t.Fatalf("corrupt segment: %v", err)
	}

	if _, err := VerifyRemoteManifestFiles(dir, identity); err == nil {
		t.Fatal("corrupt segment accepted")
	}
}

func TestVerifyRemoteManifestFilesRequiresChecksums(t *testing.T) {
	dir, identity := writeVerifiableHeadManifest(t)
	manifest, err := LoadManifest(dir)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	manifest.Segments[0].Checksum = ""
	if err := PublishManifest(dir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	_, err = VerifyRemoteManifestFiles(dir, identity)
	if err == nil {
		t.Fatal("segment without checksum accepted")
	}
	if !strings.Contains(err.Error(), "missing required checksum") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRestoreHistoryFromVerifiedManifestRestoresHotRowsAndIndexes(t *testing.T) {
	dir, identity, owner := writeVerifiableHistoryManifest(t)
	restored := rawdb.NewMemoryDatabase()

	result, err := RestoreHistoryFromVerifiedManifest(restored, dir, identity)
	if err != nil {
		t.Fatalf("RestoreHistoryFromVerifiedManifest: %v", err)
	}
	if result.FromTxNum != 10 || result.ToTxNum != 12 || result.ChangesRestored != 2 || result.TxRangesRestored != 2 {
		t.Fatalf("result = %+v, want range [10,12], 2 changes, 2 tx ranges", result)
	}
	got, ok, err := rawdb.ReadStateDomainChange(restored, 1, 1)
	if err != nil || !ok {
		t.Fatalf("ReadStateDomainChange: ok=%v err=%v", ok, err)
	}
	if got.TxNum != 10 || got.Owner != owner || string(got.Prev) != "old-a" {
		t.Fatalf("restored change = %+v", got)
	}
	gotRange, ok, err := rawdb.ReadStateTxRange(restored, 1)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange: ok=%v err=%v", ok, err)
	}
	if gotRange.BeginTxNum != 10 || gotRange.EndTxNum != 11 {
		t.Fatalf("restored tx range = %+v, want [10,11]", gotRange)
	}
	noChangeRange, ok, err := rawdb.ReadStateTxRange(restored, 2)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange no-change block: ok=%v err=%v", ok, err)
	}
	if noChangeRange.BeginTxNum != 12 || noChangeRange.EndTxNum != 12 {
		t.Fatalf("restored no-change tx range = %+v, want [12,12]", noChangeRange)
	}

	var keyed []*rawdb.StateDomainChange
	if err := rawdb.IterateStateDomainChangesByKey(restored, 9, 11, rawdb.StateFlatDomainKVLatest, owner, 3, kvdomains.ContractStorage, []byte("slot/a"), func(change *rawdb.StateDomainChange) (bool, error) {
		keyed = append(keyed, change)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByKey: %v", err)
	}
	if len(keyed) != 1 || keyed[0].TxNum != 10 || string(keyed[0].Prev) != "old-a" || keyed[0].NextExists {
		t.Fatalf("keyed restored changes = %+v", keyed)
	}
}

func TestVerifyLoadedManifestFilesRejectsStaleStateDomainAccessor(t *testing.T) {
	dir := t.TempDir()
	segRef, idxRef, accessorRef, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 10,
		ToTxNum:   11,
		Path:      "history/state-domain-change-10-11.seg",
	}, []*rawdb.StateDomainChange{
		binaryStateDomainChange(1, 10, 1, "slot/a"),
		binaryStateDomainChange(2, 11, 1, "slot/b"),
	})
	if err != nil {
		t.Fatalf("write state-domain history: %v", err)
	}
	manifest := NewManifest(10, 11, []SegmentRef{segRef, idxRef, accessorRef})
	if _, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyLoadedManifestFiles before corruption: %v", err)
	}

	data := mustReadFile(t, filepath.Join(dir, accessorRef.Path))
	if version := binary.BigEndian.Uint32(data[8:12]); version >= stateDomainChangeBinaryVersionV3 {
		firstRecordIndex := stateDomainChangeBinaryHeaderSize + stateDomainChangeBinaryAccessorV3HeaderExtra + stateDomainChangeBinaryAccessorV3HashSize + 8
		exactEntrySize := stateDomainChangeBinaryAccessorV3ExactEntrySize
		if version == stateDomainChangeBinaryVersionV5 {
			firstRecordIndex = stateDomainChangeBinaryHeaderSize + stateDomainChangeBinaryAccessorV3HeaderExtra + stateDomainChangeBinaryAccessorV5FingerprintSize + stateDomainChangeBinaryAccessorV5OffsetSize
			exactEntrySize = stateDomainChangeBinaryAccessorV5ExactEntrySize
		}
		secondRecordIndex := firstRecordIndex + exactEntrySize
		if secondRecordIndex+4 > len(data) {
			t.Fatalf("accessor data length = %d, want two v3 exact entries", len(data))
		}
		first := binary.BigEndian.Uint32(data[firstRecordIndex : firstRecordIndex+4])
		second := binary.BigEndian.Uint32(data[secondRecordIndex : secondRecordIndex+4])
		binary.BigEndian.PutUint32(data[firstRecordIndex:firstRecordIndex+4], second)
		binary.BigEndian.PutUint32(data[secondRecordIndex:secondRecordIndex+4], first)
	} else {
		if len(data) < stateDomainChangeBinaryHeaderSize+16 {
			t.Fatalf("accessor data length = %d, want second offset", len(data))
		}
		secondEntryOffset := binary.BigEndian.Uint64(data[stateDomainChangeBinaryHeaderSize+8 : stateDomainChangeBinaryHeaderSize+16])
		if secondEntryOffset+4 > uint64(len(data)) {
			t.Fatalf("second accessor offset %d outside data length %d", secondEntryOffset, len(data))
		}
		keyLen := binary.BigEndian.Uint32(data[secondEntryOffset : secondEntryOffset+4])
		keyEnd := secondEntryOffset + 4 + uint64(keyLen)
		if keyEnd == secondEntryOffset+4 || keyEnd > uint64(len(data)) {
			t.Fatalf("second accessor key range [%d,%d) outside data length %d", secondEntryOffset+4, keyEnd, len(data))
		}
		if data[keyEnd-1] != 'b' {
			t.Fatalf("second accessor key suffix = %q, want b", data[keyEnd-1])
		}
		data[keyEnd-1] = 'c'
	}
	setStateDomainChangeBinaryRefMetadata(&accessorRef, data)
	if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, accessorRef.Path), data); err != nil {
		t.Fatalf("write stale accessor: %v", err)
	}
	if err := CheckStateDomainChangeAccessorSegment(dir, accessorRef); err != nil {
		t.Fatalf("single-file accessor check should still pass: %v", err)
	}

	manifest = NewManifest(10, 11, []SegmentRef{segRef, idxRef, accessorRef})
	_, err = VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true})
	if err == nil || (!strings.Contains(err.Error(), "key mismatch") && !strings.Contains(err.Error(), "exact entry") && !strings.Contains(err.Error(), "semantic coverage mismatch")) {
		t.Fatalf("VerifyLoadedManifestFiles stale accessor err = %v, want companion mismatch", err)
	}
}

func TestVerifyLoadedManifestFilesRejectsV5GroupRecordsOutOfLookupOrder(t *testing.T) {
	dir := t.TempDir()
	owner := binaryAddress(0xd4)
	first := binaryStateDomainChange(1, 10, 1, "slot/shared")
	second := binaryStateDomainChange(2, 11, 1, "slot/shared")
	for _, change := range []*rawdb.StateDomainChange{first, second} {
		change.Owner = owner
		change.Generation = 3
		change.Domain = kvdomains.ContractStorage
	}
	segRef, idxRef, accessorRef, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 10,
		ToTxNum:   11,
		Path:      "history/state-domain-change-v5-group-order-10-11.seg",
	}, []*rawdb.StateDomainChange{first, second})
	if err != nil {
		t.Fatalf("write state-domain history: %v", err)
	}

	data := mustReadFile(t, filepath.Join(dir, accessorRef.Path))
	reader := bytes.NewReader(data)
	header, err := readStateDomainChangeBinaryHeaderAt(reader, stateDomainChangeBinaryAccessorMagic)
	if err != nil {
		t.Fatal(err)
	}
	if header.version != stateDomainChangeBinaryVersionV5 {
		t.Fatalf("accessor version = %d, want v5", header.version)
	}
	layout, err := stateDomainChangeBinaryAccessorV5LayoutAt(reader, uint64(len(data)), header)
	if err != nil {
		t.Fatal(err)
	}
	if layout.groupCount != 1 {
		t.Fatalf("group count = %d, want 1", layout.groupCount)
	}
	group, err := readStateDomainChangeBinaryAccessorV5GroupMetaAt(reader, layout, 0, uint64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if group.count != 2 {
		t.Fatalf("group record count = %d, want 2", group.count)
	}
	firstStart := int(group.recordsStart)
	secondStart := firstStart + stateDomainChangeBinaryAccessorV5GroupEntrySize
	firstRecord := append([]byte(nil), data[firstStart:secondStart]...)
	copy(data[firstStart:secondStart], data[secondStart:secondStart+stateDomainChangeBinaryAccessorV5GroupEntrySize])
	copy(data[secondStart:secondStart+stateDomainChangeBinaryAccessorV5GroupEntrySize], firstRecord)

	setStateDomainChangeBinaryRefMetadata(&accessorRef, data)
	if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, accessorRef.Path), data); err != nil {
		t.Fatalf("write reordered accessor: %v", err)
	}
	manifest := NewManifest(10, 11, []SegmentRef{segRef, idxRef, accessorRef})
	_, err = VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true})
	if err == nil || (!strings.Contains(err.Error(), "lookup order") && !strings.Contains(err.Error(), "semantic coverage mismatch")) {
		t.Fatalf("VerifyLoadedManifestFiles reordered accessor err = %v, want lookup-order mismatch", err)
	}
}

func TestVerifyLoadedManifestFilesRejectsStaleStateDomainIndex(t *testing.T) {
	dir := t.TempDir()
	segRef, idxRef, accessorRef, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 20,
		ToTxNum:   21,
		Path:      "history/state-domain-change-20-21.seg",
	}, []*rawdb.StateDomainChange{
		binaryStateDomainChange(1, 20, 1, "slot/a"),
		binaryStateDomainChange(2, 21, 1, "slot/b"),
	})
	if err != nil {
		t.Fatalf("write state-domain history: %v", err)
	}
	manifest := NewManifest(20, 21, []SegmentRef{segRef, idxRef, accessorRef})
	if _, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyLoadedManifestFiles before corruption: %v", err)
	}

	data := mustReadFile(t, filepath.Join(dir, idxRef.Path))
	if len(data) < stateDomainChangeBinaryHeaderSize+2*stateDomainChangeBinaryIndexEntrySize {
		t.Fatalf("index data length = %d, want two entries", len(data))
	}
	firstOffset := binary.BigEndian.Uint64(data[stateDomainChangeBinaryHeaderSize+8 : stateDomainChangeBinaryHeaderSize+16])
	secondOffsetField := stateDomainChangeBinaryHeaderSize + stateDomainChangeBinaryIndexEntrySize + 8
	binary.BigEndian.PutUint64(data[secondOffsetField:secondOffsetField+8], firstOffset)
	setStateDomainChangeBinaryRefMetadata(&idxRef, data)
	if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, idxRef.Path), data); err != nil {
		t.Fatalf("write stale index: %v", err)
	}
	if err := CheckStateDomainChangeIndexSegment(dir, idxRef); err != nil {
		t.Fatalf("single-file index check should still pass: %v", err)
	}

	manifest = NewManifest(20, 21, []SegmentRef{segRef, idxRef, accessorRef})
	_, err = VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true})
	if err == nil || !strings.Contains(err.Error(), "offset") {
		t.Fatalf("VerifyLoadedManifestFiles stale index err = %v, want offset mismatch", err)
	}
}

func TestVerifyStateDomainChangeBinaryCompanionsRejectsChecksumMismatch(t *testing.T) {
	dir := t.TempDir()
	segRef, idxRef, accessorRef, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 30,
		ToTxNum:   31,
		Path:      "history/state-domain-change-30-31.seg",
	}, []*rawdb.StateDomainChange{
		binaryStateDomainChange(1, 30, 1, "slot/a"),
		binaryStateDomainChange(2, 31, 1, "slot/b"),
	})
	if err != nil {
		t.Fatalf("write state-domain history: %v", err)
	}
	idxRef.Checksum = badSnapshotChecksum()

	err = verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, segRef, idxRef, accessorRef)
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("verifyStateDomainChangeBinaryCompanionsAgainstSegment err = %v, want checksum mismatch", err)
	}
}

func TestVerifyStateDomainChangeBinaryCompanionsRejectsLegacySequenceRegression(t *testing.T) {
	dir := t.TempDir()
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(1, 30, 2, "slot/b"),
		binaryStateDomainChange(1, 30, 1, "slot/a"),
	}
	txRanges, err := normalizeStateTxRangesForBinary(30, 30, changes, nil)
	if err != nil {
		t.Fatal(err)
	}
	segmentData, index, accessor := encodeStateDomainChangeBinarySegmentV2IndexesForTest(t, 30, 30, changes, txRanges)
	indexData, err := encodeStateDomainChangeBinaryIndex(30, 30, index)
	if err != nil {
		t.Fatal(err)
	}
	accessorData, err := encodeStateDomainChangeBinaryAccessor(30, 30, accessor)
	if err != nil {
		t.Fatal(err)
	}
	refs := []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 30, ToTxNum: 30, Path: "history/sequence-regression.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 30, ToTxNum: 30, Path: "history/sequence-regression.idx"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 30, ToTxNum: 30, Path: "history/sequence-regression.kv"},
	}
	for i, data := range [][]byte{segmentData, indexData, accessorData} {
		if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, refs[i].Path), data); err != nil {
			t.Fatal(err)
		}
		setStateDomainChangeBinaryRefMetadata(&refs[i], data)
	}
	err = verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, refs[0], refs[1], refs[2])
	if err == nil || !strings.Contains(err.Error(), "entries are not sorted") {
		t.Fatalf("legacy sequence regression err = %v, want ordering rejection", err)
	}
}

func TestVerifyStateDomainChangeBinaryCompanionsRejectsLegacyTrailingBytes(t *testing.T) {
	dir := t.TempDir()
	changes := []*rawdb.StateDomainChange{binaryStateDomainChange(1, 30, 1, "slot/a")}
	txRanges, err := normalizeStateTxRangesForBinary(30, 30, changes, nil)
	if err != nil {
		t.Fatal(err)
	}
	segmentData, index, accessor := encodeStateDomainChangeBinarySegmentV2IndexesForTest(t, 30, 30, changes, txRanges)
	segmentData = append(segmentData, 0xff)
	indexData, err := encodeStateDomainChangeBinaryIndex(30, 30, index)
	if err != nil {
		t.Fatal(err)
	}
	accessorData, err := encodeStateDomainChangeBinaryAccessor(30, 30, accessor)
	if err != nil {
		t.Fatal(err)
	}
	refs := []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 30, ToTxNum: 30, Path: "history/trailing-bytes.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 30, ToTxNum: 30, Path: "history/trailing-bytes.idx"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 30, ToTxNum: 30, Path: "history/trailing-bytes.kv"},
	}
	for i, data := range [][]byte{segmentData, indexData, accessorData} {
		if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, refs[i].Path), data); err != nil {
			t.Fatal(err)
		}
		setStateDomainChangeBinaryRefMetadata(&refs[i], data)
	}
	err = verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, refs[0], refs[1], refs[2])
	if err == nil || !strings.Contains(err.Error(), "trailing bytes") {
		t.Fatalf("legacy trailing bytes err = %v, want trailing-byte rejection", err)
	}
}

func TestVerifyStateDomainChangeBinaryCompanionsRejectsSplitDuplicateTxIndex(t *testing.T) {
	dir := t.TempDir()
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(1, 30, 1, "slot/a"),
		binaryStateDomainChange(1, 30, 2, "slot/b"),
	}
	txRanges, err := normalizeStateTxRangesForBinary(30, 30, changes, nil)
	if err != nil {
		t.Fatal(err)
	}
	segmentData, _, accessor := encodeStateDomainChangeBinarySegmentV2IndexesForTest(t, 30, 30, changes, txRanges)
	duplicateIndex := []stateDomainChangeBinaryTxOffset{
		{txNum: 30, offset: accessor[0].offset, recordIndex: 0, count: 1},
		{txNum: 30, offset: accessor[1].offset, recordIndex: 1, count: 1},
	}
	var indexBuf bytes.Buffer
	if err := writeStateDomainChangeBinaryHeaderTo(&indexBuf, stateDomainChangeBinaryIndexMagic, 30, 30, uint64(len(duplicateIndex))); err != nil {
		t.Fatal(err)
	}
	for _, entry := range duplicateIndex {
		if err := writeStateDomainChangeBinaryIndexEntryTo(&indexBuf, entry); err != nil {
			t.Fatal(err)
		}
	}
	indexData := indexBuf.Bytes()
	accessorData, err := encodeStateDomainChangeBinaryAccessor(30, 30, accessor)
	if err != nil {
		t.Fatal(err)
	}
	refs := []SegmentRef{
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 30, ToTxNum: 30, Path: "history/split-duplicate-tx.seg"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentInverted, FromTxNum: 30, ToTxNum: 30, Path: "history/split-duplicate-tx.idx"},
		{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor, FromTxNum: 30, ToTxNum: 30, Path: "history/split-duplicate-tx.kv"},
	}
	for i, data := range [][]byte{segmentData, indexData, accessorData} {
		if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, refs[i].Path), data); err != nil {
			t.Fatal(err)
		}
		setStateDomainChangeBinaryRefMetadata(&refs[i], data)
	}
	err = verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, refs[0], refs[1], refs[2])
	if err == nil || !strings.Contains(err.Error(), "entries are not sorted") {
		t.Fatalf("split duplicate tx index err = %v, want ordering rejection", err)
	}
}

func TestVerifyLoadedManifestFilesRejectsStaleLatestBinaryAccessor(t *testing.T) {
	dir := t.TempDir()
	segRef, accessorRef, btreeRef := writeLatestBinaryCompanionManifestForTest(t, dir)
	manifest := NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	if _, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyLoadedManifestFiles before corruption: %v", err)
	}

	corruptLatestBinaryCompanionSegmentChecksum(t, dir, &accessorRef)
	if err := CheckLatestAccessorSegment(dir, accessorRef); err != nil {
		t.Fatalf("single-file accessor check should still pass: %v", err)
	}

	manifest = NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	_, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true})
	if err == nil || !strings.Contains(err.Error(), "segment checksum mismatch") {
		t.Fatalf("VerifyLoadedManifestFiles stale latest accessor err = %v, want segment checksum mismatch", err)
	}
}

func TestVerifyLoadedManifestFilesRejectsLatestBinaryAccessorOffsetMismatch(t *testing.T) {
	dir := t.TempDir()
	segRef, accessorRef, btreeRef := writeLatestBinaryCompanionManifestForTest(t, dir)
	manifest := NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	if _, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyLoadedManifestFiles before corruption: %v", err)
	}

	data := mustReadFile(t, filepath.Join(dir, accessorRef.Path))
	if len(data) < latestBinaryAccessorHeaderSize+3*8 {
		t.Fatalf("accessor data length = %d, want three offsets", len(data))
	}
	second := binary.BigEndian.Uint64(data[latestBinaryAccessorHeaderSize+8 : latestBinaryAccessorHeaderSize+16])
	third := binary.BigEndian.Uint64(data[latestBinaryAccessorHeaderSize+16 : latestBinaryAccessorHeaderSize+24])
	if second+1 >= third {
		t.Fatalf("test accessor offsets too close: second=%d third=%d", second, third)
	}
	binary.BigEndian.PutUint64(data[latestBinaryAccessorHeaderSize+8:latestBinaryAccessorHeaderSize+16], second+1)
	updateSnapshotRefFileForTest(t, dir, &accessorRef, data)
	if err := CheckLatestAccessorSegment(dir, accessorRef); err != nil {
		t.Fatalf("single-file accessor check should still pass: %v", err)
	}

	manifest = NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	_, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true})
	if err == nil || !strings.Contains(err.Error(), "want segment record offset") {
		t.Fatalf("VerifyLoadedManifestFiles stale latest accessor offset err = %v, want record offset mismatch", err)
	}
}

func TestVerifyLoadedManifestFilesRejectsStaleLatestBinaryBTree(t *testing.T) {
	dir := t.TempDir()
	segRef, accessorRef, btreeRef := writeLatestBinaryCompanionManifestForTest(t, dir)
	manifest := NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	if _, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyLoadedManifestFiles before corruption: %v", err)
	}

	corruptLatestBinaryCompanionSegmentChecksum(t, dir, &btreeRef)
	if err := CheckLatestBTreeSegment(dir, btreeRef); err != nil {
		t.Fatalf("single-file btree check should still pass: %v", err)
	}

	manifest = NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	_, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true})
	if err == nil || !strings.Contains(err.Error(), "segment checksum mismatch") {
		t.Fatalf("VerifyLoadedManifestFiles stale latest btree err = %v, want segment checksum mismatch", err)
	}
}

func TestVerifyLoadedManifestFilesRejectsLatestBinaryBTreeOrdinalMismatch(t *testing.T) {
	dir := t.TempDir()
	segRef, accessorRef, btreeRef := writeLatestBinaryCompanionManifestForTest(t, dir)
	manifest := NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	if _, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true}); err != nil {
		t.Fatalf("VerifyLoadedManifestFiles before corruption: %v", err)
	}

	data := mustReadFile(t, filepath.Join(dir, btreeRef.Path))
	if len(data) < latestBinaryBTreeHeaderSize+8 {
		t.Fatalf("btree data length = %d, want first entry offset", len(data))
	}
	entryOffset := binary.BigEndian.Uint64(data[latestBinaryBTreeHeaderSize : latestBinaryBTreeHeaderSize+8])
	if entryOffset+12 > uint64(len(data)) {
		t.Fatalf("btree first entry offset %d outside data length %d", entryOffset, len(data))
	}
	binary.BigEndian.PutUint64(data[entryOffset+4:entryOffset+12], 1)
	updateSnapshotRefFileForTest(t, dir, &btreeRef, data)
	if err := CheckLatestBTreeSegment(dir, btreeRef); err == nil || !strings.Contains(err.Error(), "ordinal=1, want 0") {
		t.Fatalf("single-file btree check err = %v, want ordinal mismatch", err)
	}

	manifest = NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})
	_, err := VerifyLoadedManifestFiles(dir, manifest, VerifyManifestOptions{RequireRegistered: true, RequireChecksums: true})
	if err == nil || !strings.Contains(err.Error(), "ordinal=1, want 0") {
		t.Fatalf("VerifyLoadedManifestFiles stale latest btree ordinal err = %v, want ordinal mismatch", err)
	}
}

func TestVerifyManifestLatestBinarySidecarsRejectsChecksumMismatch(t *testing.T) {
	dir := t.TempDir()
	segRef, accessorRef, btreeRef := writeLatestBinaryCompanionManifestForTest(t, dir)
	accessorRef.Checksum = badSnapshotChecksum()
	manifest := NewManifest(1, 10, []SegmentRef{segRef, accessorRef, btreeRef})

	err := verifyManifestLatestBinarySidecars(dir, manifest)
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("verifyManifestLatestBinarySidecars err = %v, want checksum mismatch", err)
	}
}

func TestRestoreSnapshotFromVerifiedManifestWritesInstallProgress(t *testing.T) {
	dir, identity, _ := writeVerifiableHistoryManifest(t)
	eventRef := writeVerifiableEventLogSegment(t, dir, 1, 2)
	eventIndexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{eventRef}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	manifest.Segments = append(manifest.Segments, eventRef, eventIndexRef)
	if err := PublishManifest(dir, manifest); err != nil {
		t.Fatalf("PublishManifest with event log: %v", err)
	}
	restored := rawdb.NewMemoryDatabase()
	if err := rawdb.MarkPagedDelegationLayout(restored); err != nil {
		t.Fatal(err)
	}

	result, err := RestoreSnapshotFromVerifiedManifestWithOptions(restored, dir, identity, strictBoundaryOptions(t, restored))
	if err != nil {
		t.Fatalf("RestoreSnapshotFromVerifiedManifest: %v", err)
	}
	if marked, err := rawdb.ReadPagedDelegationLayout(restored); err == nil || marked {
		t.Fatalf("import retained startup admission: %v %v", marked, err)
	}
	if result.RestoredTxNum != 12 || result.ChangesRestored != 2 || result.TxRangesRestored != 2 {
		t.Fatalf("result = %+v, want txNum=12, 2 changes, 2 tx ranges", result)
	}
	if result.Progress == nil || result.Progress.HistoryBuildTxNum != 12 || result.Progress.AccessorBuildTxNum != 12 {
		t.Fatalf("progress = %+v, want history/accessor progress at 12", result.Progress)
	}
	for _, tc := range []struct {
		stage rawdb.StageID
		want  uint64
	}{
		{stage: rawdb.StageSnapshotInstall, want: 12},
		{stage: rawdb.StageSnapshotHistory, want: 12},
		{stage: rawdb.StageSnapshotAccessor, want: 12},
		{stage: rawdb.StageSnapshotEventLogBuild, want: 2},
	} {
		got, ok, err := rawdb.ReadStageProgress(restored, tc.stage)
		if err != nil || !ok || got != tc.want {
			t.Fatalf("%s progress = %d ok=%v err=%v, want %d", tc.stage, got, ok, err, tc.want)
		}
	}
	if got, ok, err := rawdb.ReadStageProgress(restored, rawdb.StageHeaders); err != nil || !ok || got != 2 {
		t.Fatalf("canonical Headers stage must bind published HEAD: block=%d ok=%v err=%v", got, ok, err)
	}
}

func badSnapshotChecksum() string {
	return "sha256:" + strings.Repeat("00", sha256.Size)
}

func writeLatestBinaryCompanionManifestForTest(t *testing.T, dir string) (SegmentRef, SegmentRef, SegmentRef) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x64}, common.AccountIDLength)...))
	if err := rawdb.WriteStateKVGeneration(db, owner, 7); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if err := rawdb.WriteStateKVLatest(db, owner, 7, kvdomains.SystemDynamicProperty, []byte(key), []byte("value-"+key)); err != nil {
			t.Fatalf("write kv latest %q: %v", key, err)
		}
	}
	segRef, accessorRef, btreeRef, err := BuildLatestDomainSegmentFilesFromDB(db, dir, kvdomains.SystemDynamicProperty, 1, 10, "latest/system-dp.seg")
	if err != nil {
		t.Fatalf("BuildLatestDomainSegmentFilesFromDB: %v", err)
	}
	return segRef, accessorRef, btreeRef
}

func corruptLatestBinaryCompanionSegmentChecksum(t *testing.T, dir string, ref *SegmentRef) {
	t.Helper()
	data := mustReadFile(t, filepath.Join(dir, ref.Path))
	checksumStart := latestBinaryAccessorHeaderSize - sha256.Size
	if len(data) < checksumStart+sha256.Size {
		t.Fatalf("latest binary companion %q length = %d, want checksum header", ref.Path, len(data))
	}
	for i := 0; i < sha256.Size; i++ {
		data[checksumStart+i] ^= 0xff
	}
	size, checksum := latestBinaryMetadata(data)
	ref.Size = size
	ref.Checksum = checksum
	if err := os.WriteFile(filepath.Join(dir, ref.Path), data, 0o644); err != nil {
		t.Fatalf("write stale latest binary companion %q: %v", ref.Path, err)
	}
}

func updateSnapshotRefFileForTest(t *testing.T, dir string, ref *SegmentRef, data []byte) {
	t.Helper()
	size, checksum := latestBinaryMetadata(data)
	ref.Size = size
	ref.Checksum = checksum
	if err := os.WriteFile(filepath.Join(dir, ref.Path), data, 0o644); err != nil {
		t.Fatalf("write snapshot ref %q: %v", ref.Path, err)
	}
}

func TestWriteSnapshotInstallProgressCapsEventLogBuildAtContinuousCoverage(t *testing.T) {
	dir := t.TempDir()
	ref1 := writeVerifiableEventLogSegment(t, dir, 1, 2)
	index1, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref1}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	ref4 := writeVerifiableEventLogSegment(t, dir, 4, 4)
	manifest := NewManifest(0, 0, []SegmentRef{ref1, index1, ref4})
	db := rawdb.NewMemoryDatabase()
	block2Hash := seedVerifiableEventLogSourceBoundary(t, db, 2)
	seedVerifiableEventLogSourceBoundary(t, db, 4)

	if _, err := WriteSnapshotInstallProgress(db, manifest); err != nil {
		t.Fatalf("WriteSnapshotInstallProgress: %v", err)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || got != 2 {
		t.Fatalf("StageSnapshotEventLogBuild = %d ok=%v err=%v, want 2", got, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || !row.HasBlockHash || row.BlockHash != block2Hash {
		t.Fatalf("StageSnapshotEventLogBuild row = %+v ok=%v err=%v, want hash %x", row, ok, err, block2Hash)
	}
}

func TestWriteSnapshotInstallProgressCombinesAdjacentEventLogIndexes(t *testing.T) {
	dir := t.TempDir()
	ref1 := writeVerifiableEventLogSegment(t, dir, 1, 2)
	index1, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref1}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments 1: %v", err)
	}
	ref2 := writeVerifiableEventLogSegment(t, dir, 3, 4)
	index2, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref2}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments 2: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{ref1, index1, ref2, index2})
	db := rawdb.NewMemoryDatabase()
	seedVerifiableEventLogSourceBoundary(t, db, 2)
	block4Hash := seedVerifiableEventLogSourceBoundary(t, db, 4)

	if _, err := WriteSnapshotInstallProgress(db, manifest); err != nil {
		t.Fatalf("WriteSnapshotInstallProgress: %v", err)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || got != 4 {
		t.Fatalf("StageSnapshotEventLogBuild = %d ok=%v err=%v, want 4", got, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || !row.HasBlockHash || row.BlockHash != block4Hash {
		t.Fatalf("StageSnapshotEventLogBuild row = %+v ok=%v err=%v, want hash %x", row, ok, err, block4Hash)
	}
}

func TestWriteSnapshotInstallProgressRequiresEventLogCoverageFromBlockOne(t *testing.T) {
	dir := t.TempDir()
	ref := writeVerifiableEventLogSegment(t, dir, 10, 12)
	index, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{ref}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	manifest := NewManifest(0, 0, []SegmentRef{ref, index})
	db := rawdb.NewMemoryDatabase()
	seedVerifiableEventLogSourceBoundary(t, db, 12)

	if _, err := WriteSnapshotInstallProgress(db, manifest); err != nil {
		t.Fatalf("WriteSnapshotInstallProgress: %v", err)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotEventLogBuild); err != nil || ok {
		t.Fatalf("StageSnapshotEventLogBuild = %d ok=%v err=%v, want absent for event-log coverage starting after block 1", got, ok, err)
	}
}

func TestWriteSnapshotInstallProgressRequiresEventLogIndexCoverage(t *testing.T) {
	dir := t.TempDir()
	ref := writeVerifiableEventLogSegment(t, dir, 1, 2)
	manifest := NewManifest(0, 0, []SegmentRef{ref})
	db := rawdb.NewMemoryDatabase()
	seedVerifiableEventLogSourceBoundary(t, db, 2)

	if _, err := WriteSnapshotInstallProgress(db, manifest); err != nil {
		t.Fatalf("WriteSnapshotInstallProgress: %v", err)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotEventLogBuild); err != nil || ok {
		t.Fatalf("StageSnapshotEventLogBuild = %d ok=%v err=%v, want absent without event-log-index", got, ok, err)
	}
}

func TestWriteSnapshotInstallProgressPreflightsEventLogBoundaryBeforeWritingStages(t *testing.T) {
	dir := t.TempDir()
	eventRef := writeVerifiableEventLogSegment(t, dir, 1, 2)
	eventIndexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{eventRef}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	manifest := NewManifest(0, 12, []SegmentRef{
		{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: 1,
			ToTxNum:   12,
			Path:      "history/state-domain-change-1-12.seg",
		},
		eventRef,
		eventIndexRef,
	})
	db := rawdb.NewMemoryDatabase()

	// The file carries the real source terminal hash, but the target has no
	// corresponding canonical boundary. Fail before publishing any stages.
	_, err = WriteSnapshotInstallProgress(db, manifest)
	if err == nil || !strings.Contains(err.Error(), "restored event source canonical boundary unavailable") {
		t.Fatalf("WriteSnapshotInstallProgress err = %v, want event-log boundary error", err)
	}
	for _, stage := range []rawdb.StageID{
		rawdb.StageSnapshotInstall,
		rawdb.StageSnapshotHistory,
		rawdb.StageSnapshotEventLogBuild,
	} {
		if got, ok, readErr := rawdb.ReadStageProgress(db, stage); readErr != nil || ok {
			t.Fatalf("%s progress = %d ok=%v err=%v, want absent after failed preflight", stage, got, ok, readErr)
		}
	}
}

// Recreate exactly the canonical block used by writeVerifiableEventLogSegment;
// fake height-byte hashes no longer model authenticated event source cuts.
func seedVerifiableEventLogSourceBoundary(t *testing.T, db ethdb.KeyValueWriter, n uint64) common.Hash {
	t.Helper()
	block, _ := eventLogTestBlock(t, n, nil)
	if err := rawdb.WriteBlock(db, block); err != nil {
		t.Fatal(err)
	}
	return block.Hash()
}

func writeVerifiableEventLogSegment(t *testing.T, dir string, fromBlock, toBlock uint64) SegmentRef {
	t.Helper()
	db := rawdb.NewMemoryChainDB()
	for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
		block, infos := eventLogTestBlock(t, blockNum, nil)
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", blockNum, err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, blockNum, infos); err != nil {
			t.Fatalf("WriteTransactionInfosByBlock %d: %v", blockNum, err)
		}
	}
	ref, err := BuildEventLogSegmentFromChain(db, dir, "", fromBlock, toBlock)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain %d..%d: %v", fromBlock, toBlock, err)
	}
	return ref
}

func TestRestoreSnapshotFromVerifiedManifestVerifiesCommitmentBoundary(t *testing.T) {
	dir, identity, root, _ := writeVerifiableCommitmentManifest(t)
	restored := rawdb.NewMemoryDatabase()

	result, err := RestoreSnapshotFromVerifiedManifest(restored, dir, identity)
	if err != nil {
		t.Fatalf("RestoreSnapshotFromVerifiedManifest: %v", err)
	}
	if result.RestoredTxNum != 10 || result.Progress == nil || result.Progress.CommitmentFlushTxNum != 10 {
		t.Fatalf("result = %+v, want commitment flush progress at 10", result)
	}
	gotRoot, ok, err := rawdb.ReadLatestDomainCommitmentRoot(restored)
	if err != nil || !ok || gotRoot != root {
		t.Fatalf("restored commitment root = %x ok=%v err=%v, want %x", gotRoot, ok, err, root)
	}
	checkpoint, ok, err := rawdb.ReadLatestStateCommitmentCheckpoint(restored)
	if err != nil || !ok || checkpoint.Root != root || checkpoint.BlockNum != 7 {
		t.Fatalf("restored latest checkpoint = %+v ok=%v err=%v", checkpoint, ok, err)
	}
	if got, ok, err := rawdb.ReadStageProgress(restored, rawdb.StageSnapshotCommitmentFlush); err != nil || !ok || got != 10 {
		t.Fatalf("SnapshotCommitmentFlush progress = %d ok=%v err=%v, want 10", got, ok, err)
	}
}

func TestVerifyRestoredSnapshotBoundaryRejectsMismatchedCommitmentMetadata(t *testing.T) {
	dir, _, root, owner := writeVerifiableCommitmentManifest(t)
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	manifest := mgr.Manifest()
	restored := rawdb.NewMemoryDatabase()
	if err := mgr.RestoreLatest(restored, manifest.VisibleTxEnd); err != nil {
		t.Fatalf("RestoreLatest: %v", err)
	}

	if err := rawdb.WriteLatestDomainCommitmentRoot(restored, common.Hash{0xee}); err != nil {
		t.Fatalf("overwrite root: %v", err)
	}
	if err := VerifyRestoredSnapshotBoundary(restored, mgr, manifest); err == nil || !strings.Contains(err.Error(), "commitment root") {
		t.Fatalf("root mismatch error = %v, want commitment root mismatch", err)
	}

	if err := rawdb.WriteLatestDomainCommitmentRoot(restored, root); err != nil {
		t.Fatalf("restore root: %v", err)
	}
	if err := rawdb.WriteStateAccountLatest(restored, owner, []byte("tampered-account")); err != nil {
		t.Fatalf("tamper latest account: %v", err)
	}
	if err := VerifyRestoredSnapshotBoundaryWithOptions(restored, mgr, manifest, strictBoundaryOptions(t, restored).Boundary); err == nil || !strings.Contains(err.Error(), "source collection differs") {
		t.Fatalf("latest-row tamper error = %v, want rebuilt commitment root mismatch", err)
	}
	if err := mgr.RestoreLatest(restored, manifest.VisibleTxEnd); err != nil {
		t.Fatalf("RestoreLatest after tamper: %v", err)
	}
	if err := rawdb.WriteLatestDomainCommitmentRoot(restored, root); err != nil {
		t.Fatalf("restore root after tamper: %v", err)
	}
	if err := rawdb.WriteStateCommitmentCheckpoint(restored, &rawdb.StateCommitmentCheckpoint{
		BlockNum:  7,
		BlockHash: common.Hash{0x07},
		Root:      common.Hash{0xdd},
		Scheme:    rawdb.LatestDomainCommitmentScheme,
	}); err != nil {
		t.Fatalf("overwrite checkpoint: %v", err)
	}
	if err := VerifyRestoredSnapshotBoundary(restored, mgr, manifest); err == nil || !strings.Contains(err.Error(), "commitment checkpoint") {
		t.Fatalf("checkpoint mismatch error = %v, want checkpoint mismatch", err)
	}
}

func writeVerifiableHistoryManifest(t *testing.T) (string, ChainIdentity, common.Address) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	block1Hash := seedVerifiableEventLogSourceBoundary(t, db, 1)
	block2Hash := seedVerifiableEventLogSourceBoundary(t, db, 2)
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x77}, common.AccountIDLength)...))
	if err := rawdb.WriteStateTxRange(db, 1, block1Hash, 10, 11); err != nil {
		t.Fatalf("write state tx range: %v", err)
	}
	if err := rawdb.WriteStateTxRange(db, 2, block2Hash, 12, 12); err != nil {
		t.Fatalf("write no-change state tx range: %v", err)
	}
	for _, change := range []*rawdb.StateDomainChange{
		{
			BlockNum:   1,
			BlockHash:  block1Hash,
			TxNum:      10,
			Seq:        1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 3,
			Domain:     kvdomains.ContractStorage,
			Key:        []byte("slot/a"),
			PrevExists: true,
			Prev:       []byte("old-a"),
			NextExists: true,
			Next:       []byte("new-a"),
		},
		{
			BlockNum:   1,
			BlockHash:  block1Hash,
			TxNum:      11,
			Seq:        2,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner,
			Generation: 3,
			Domain:     kvdomains.ContractStorage,
			Key:        []byte("slot/b"),
			NextExists: true,
			Next:       []byte("new-b"),
		},
	} {
		if err := rawdb.WriteStateDomainChange(db, change); err != nil {
			t.Fatalf("write state change: %v", err)
		}
	}

	dir := t.TempDir()
	refs, err := BuildStateDomainChangeHistorySegmentsFromDB(db, dir, 10, 12, "history/state-domain-change-10-12.seg")
	if err != nil {
		t.Fatalf("build binary history: %v", err)
	}
	identity := ChainIdentity{
		ChainID:        1,
		NetworkID:      11111,
		GenesisHash:    "0000000000000000000000000000000000000000000000000000000000000001",
		ForkConfigHash: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	seedTestMuHashHead(t, db, 2, 12, block2Hash)
	latest, err := NewAggregator(dir).buildLatestSegments(db, AggregatorBuildOptions{FromTxNum: 10, ToTxNum: 12})
	if err != nil {
		t.Fatal(err)
	}
	refs = append(refs, latest...)
	if err := PublishManifest(dir, NewManifestForChain(10, 12, refs, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	return dir, identity, owner
}

func writeVerifiableCommitmentManifest(t *testing.T) (string, ChainIdentity, common.Hash, common.Address) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x88}, common.AccountIDLength)...))
	if err := rawdb.WriteStateAccountLatest(db, owner, []byte("account-latest")); err != nil {
		t.Fatalf("write account latest: %v", err)
	}
	head := seedTestMuHashHead(t, db, 7, 10, common.Hash{7})
	root := head.Root
	if err := rawdb.WriteStateCommitmentCheckpoint(db, &rawdb.StateCommitmentCheckpoint{
		BlockNum:  7,
		BlockHash: common.Hash{0x07},
		Root:      root,
		Scheme:    rawdb.LatestDomainCommitmentScheme,
	}); err != nil {
		t.Fatalf("write checkpoint: %v", err)
	}
	dir := t.TempDir()
	accountRef, accountAccessorRef, accountBTreeRef, err := BuildAccountLatestSegmentFilesFromDB(db, dir, 10, 10, "latest/accounts-10-10.seg")
	if err != nil {
		t.Fatalf("build account latest segment: %v", err)
	}
	rootRef, rootAccessorRef, rootBTreeRef, err := BuildCommitmentRootSegmentFilesFromDB(db, dir, 10, 10, "commitment/root-10-10.seg")
	if err != nil {
		t.Fatalf("build root segment: %v", err)
	}
	checkpointRef, checkpointAccessorRef, checkpointBTreeRef, err := BuildCommitmentCheckpointSegmentFilesFromDB(db, dir, 10, 10, "commitment/checkpoints-10-10.seg")
	if err != nil {
		t.Fatalf("build checkpoint segment: %v", err)
	}
	identity := ChainIdentity{
		ChainID:        1,
		NetworkID:      11111,
		GenesisHash:    "0000000000000000000000000000000000000000000000000000000000000001",
		ForkConfigHash: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	refs := []SegmentRef{accountRef, accountAccessorRef, accountBTreeRef, rootRef, rootAccessorRef, rootBTreeRef, checkpointRef, checkpointAccessorRef, checkpointBTreeRef}
	heads, err := buildCommitmentHeadSegments(context.Background(), db, dir, 0, 10, 10, "commitment/head.seg")
	if err != nil {
		t.Fatal(err)
	}
	generation, _, generationBTree, err := BuildKVGenerationSegmentFilesFromDB(db, dir, 10, 10, "latest/generation.seg")
	if err != nil {
		t.Fatal(err)
	}
	execution, err := buildExecutionCheckpointSegments(context.Background(), db, dir, 0, 10, 10, "execution/checkpoint.seg")
	if err != nil {
		t.Fatal(err)
	}
	refs = append(refs, execution...)
	refs = append(refs, heads...)
	refs = append(refs, generation, generationBTree)

	if err := PublishManifest(dir, NewManifestForChain(10, 10, refs, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	return dir, identity, root, owner
}

func strictBoundaryOptions(t *testing.T, db statedomains.CommitmentDB) RestoreVerifiedSnapshotOptions {
	t.Helper()
	return RestoreVerifiedSnapshotOptions{
		Boundary: VerifyRestoredSnapshotBoundaryOptions{
			RequireIndependentCommitmentRoot: true,
			RebuildCommitmentRoot: func() (common.Hash, error) {
				value, err := RebuildLatestMuHash(db)
				return common.Hash(value.Digest), err
			},
		},
	}
}

// A complete MuHash HEAD replaces the obsolete branch-only verification fixture.
func writeVerifiableHeadManifest(t *testing.T) (string, ChainIdentity) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	seedTestMuHashHead(t, db, 1, 10, common.Hash{1})
	dir := t.TempDir()
	result, err := NewAggregator(dir).BuildLatest(db, AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 10})
	if err != nil {
		t.Fatal(err)
	}
	identity := ChainIdentity{ChainID: 1, NetworkID: 11111, GenesisHash: "0000000000000000000000000000000000000000000000000000000000000001", ForkConfigHash: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	result.Manifest.Chain = &identity
	if err := PublishManifest(dir, result.Manifest); err != nil {
		t.Fatal(err)
	}
	return dir, identity
}

func TestVerifyRemoteProductionManifestEventAnchorRules(t *testing.T) {
	dir, identity, _, _ := writeVerifiableCommitmentManifest(t)
	mgr, err := OpenManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	baseManifest := mgr.Manifest()
	eventRef := writeVerifiableEventLogSegment(t, dir, 1, 2)
	indexRef, err := BuildEventLogIndexSegmentFromEventLogSegments(dir, []SegmentRef{eventRef}, "")
	if err != nil {
		t.Fatal(err)
	}
	unanchoredRef := eventRef
	unanchoredRef.SourceBlockHash = ""

	// 1. State-coupled V4 manifest with legacy unanchored event ref + valid checksum is accepted.
	coupled := cloneDecodedManifest(baseManifest)
	coupled.VisibleTxStart, coupled.VisibleTxEnd = 1, 10
	coupled.Segments = append(coupled.Segments, unanchoredRef, indexRef)
	if err := PublishManifest(dir, coupled); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyRemoteProductionManifest(dir, identity); err != nil {
		t.Fatalf("legacy state-coupled remote manifest rejected: %v", err)
	}

	// 2. Event-only uncoupled catalog with empty SourceBlockHash must be rejected.
	uncoupled := NewManifestForChain(0, 0, []SegmentRef{unanchoredRef, indexRef}, identity)
	uncoupled.LatestStateTxNum = 0
	if err := PublishManifest(dir, uncoupled); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyRemoteProductionManifest(dir, identity); err == nil {
		t.Fatal("unanchored event-only remote manifest accepted")
	}

	// 3. Event-only catalog with valid SourceBlockHash is accepted.
	uncoupledAnchored := NewManifestForChain(0, 0, []SegmentRef{eventRef, indexRef}, identity)
	uncoupledAnchored.LatestStateTxNum = 0
	if err := PublishManifest(dir, uncoupledAnchored); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyRemoteProductionManifest(dir, identity); err != nil {
		t.Fatalf("anchored event-only remote manifest rejected: %v", err)
	}
}

func TestVerifyManifestHelpersRespectContextCancellation(t *testing.T) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change domain config")
	}
	segPath := "history/state-domain-change-1-2.seg"
	manifest := NewManifest(1, 2, []SegmentRef{
		{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: 1,
			ToTxNum:   2,
			Path:      segPath,
		},
		{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentInverted,
			FromTxNum: 1,
			ToTxNum:   2,
			Path:      cfg.HistoryIndexPathFor(segPath),
		},
		{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentAccessor,
			FromTxNum: 1,
			ToTxNum:   2,
			Path:      cfg.HistoryAccessorPathFor(segPath),
		},
		{
			Dataset:   SegmentDatasetChainFreezer,
			Kind:      SegmentChainFreezer,
			FromTxNum: 1,
			ToTxNum:   2,
			Path:      "chain/freezer-1-2.seg",
		},
		{
			Dataset:   SegmentDatasetEventLog,
			Kind:      SegmentEventLogIndex,
			FromTxNum: 1,
			ToTxNum:   2,
			Path:      "events/index-1-2.idx",
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := delegatedStateDomainHistoryPathsContext(ctx, manifest); !errors.Is(err, context.Canceled) {
		t.Fatalf("delegatedStateDomainHistoryPathsContext err = %v, want context.Canceled", err)
	}
	if err := verifyManifestChainFreezerSidecarsContext(ctx, t.TempDir(), manifest); !errors.Is(err, context.Canceled) {
		t.Fatalf("verifyManifestChainFreezerSidecarsContext err = %v, want context.Canceled", err)
	}
	if err := verifyManifestEventLogSidecarsContext(ctx, t.TempDir(), manifest); !errors.Is(err, context.Canceled) {
		t.Fatalf("verifyManifestEventLogSidecarsContext err = %v, want context.Canceled", err)
	}
	if _, err := VerifyLoadedManifestFiles(t.TempDir(), manifest, VerifyManifestOptions{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("VerifyLoadedManifestFiles err = %v, want context.Canceled", err)
	}
}

func TestIndexedManifestCompanionLookupsMatchUnindexedAtScale(t *testing.T) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		t.Fatal("missing state-domain-change domain config")
	}
	const triples = 2000
	refs := make([]SegmentRef, 0, triples*3+3)
	for i := 0; i < triples; i++ {
		from := uint64(i*10 + 1)
		to := from + 9
		segPath := fmt.Sprintf("history/state-domain-change-%d-%d.seg", from, to)
		refs = append(refs,
			SegmentRef{
				Dataset:   SegmentDatasetStateDomainChange,
				Kind:      SegmentHistory,
				FromTxNum: from,
				ToTxNum:   to,
				Path:      segPath,
			},
			SegmentRef{
				Dataset:   SegmentDatasetStateDomainChange,
				Kind:      SegmentInverted,
				FromTxNum: from,
				ToTxNum:   to,
				Path:      cfg.HistoryIndexPathFor(segPath),
			},
			SegmentRef{
				Dataset:   SegmentDatasetStateDomainChange,
				Kind:      SegmentAccessor,
				FromTxNum: from,
				ToTxNum:   to,
				Path:      cfg.HistoryAccessorPathFor(segPath),
			},
		)
	}
	latestPath := "latest/system-dp.seg"
	latestRef := SegmentRef{
		Dataset:   SegmentDatasetKVLatest,
		Domain:    kvdomains.SystemDynamicProperty,
		Kind:      SegmentLatest,
		FromTxNum: 1,
		ToTxNum:   20000,
		Path:      latestPath,
	}
	latestAcc := SegmentRef{
		Dataset:   SegmentDatasetKVLatest,
		Domain:    kvdomains.SystemDynamicProperty,
		Kind:      SegmentAccessor,
		FromTxNum: 1,
		ToTxNum:   20000,
		Path:      latestBinaryAccessorPath(latestPath),
	}
	latestBTree := SegmentRef{
		Dataset:   SegmentDatasetKVLatest,
		Domain:    kvdomains.SystemDynamicProperty,
		Kind:      SegmentBTree,
		FromTxNum: 1,
		ToTxNum:   20000,
		Path:      latestBinaryBTreePath(latestPath),
	}
	refs = append(refs, latestRef, latestAcc, latestBTree)

	unindexed := NewManifest(1, 20000, refs)
	indexed := manifestLookupView(unindexed)
	if indexed.lookup == nil {
		t.Fatal("manifestLookupView returned unindexed manifest")
	}
	if unindexed.lookup != nil {
		t.Fatal("manifestLookupView mutated caller manifest")
	}

	start := time.Now()
	delegated, err := delegatedStateDomainHistoryPathsContext(context.Background(), indexed)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("delegatedStateDomainHistoryPathsContext: %v", err)
	}
	if len(delegated) != triples*3 {
		t.Fatalf("delegated path count = %d, want %d", len(delegated), triples*3)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("indexed delegatedStateDomainHistoryPathsContext took %s, expected fast lookup", elapsed)
	}

	gotAccUnindexed, ok := latestBinaryAccessorRef(unindexed, latestRef)
	if !ok || gotAccUnindexed != latestAcc {
		t.Fatalf("unindexed latestBinaryAccessorRef = (%+v, %v), want %+v", gotAccUnindexed, ok, latestAcc)
	}
	gotAccIndexed, ok := latestBinaryAccessorRef(indexed, latestRef)
	if !ok || gotAccIndexed != latestAcc {
		t.Fatalf("indexed latestBinaryAccessorRef = (%+v, %v), want %+v", gotAccIndexed, ok, latestAcc)
	}
	gotBTreeUnindexed, ok := latestBinaryBTreeRef(unindexed, latestRef)
	if !ok || gotBTreeUnindexed != latestBTree {
		t.Fatalf("unindexed latestBinaryBTreeRef = (%+v, %v), want %+v", gotBTreeUnindexed, ok, latestBTree)
	}
	gotBTreeIndexed, ok := latestBinaryBTreeRef(indexed, latestRef)
	if !ok || gotBTreeIndexed != latestBTree {
		t.Fatalf("indexed latestBinaryBTreeRef = (%+v, %v), want %+v", gotBTreeIndexed, ok, latestBTree)
	}
}

func TestRestoreSnapshotCertifiedPagedDelegationAdmitsRuntime(t *testing.T) {
	dir, identity, _ := writeVerifiableHistoryManifest(t)
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	manifest.PagedDelegationCertified = true
	if err := PublishManifest(dir, manifest); err != nil {
		t.Fatalf("PublishManifest certified: %v", err)
	}
	// Verify marshalManifestJSON matches encoding/json byte-for-byte with PagedDelegationCertified=true.
	reloaded, err := LoadProductionManifest(dir)
	if err != nil || !reloaded.PagedDelegationCertified {
		t.Fatalf("reloaded certified=%v err=%v", reloaded != nil && reloaded.PagedDelegationCertified, err)
	}
	gotJSON, err := marshalManifestJSON(reloaded)
	if err != nil {
		t.Fatalf("marshalManifestJSON: %v", err)
	}
	wantJSON, err := json.Marshal(reloaded)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("marshalManifestJSON mismatch:\ngot:  %s\nwant: %s", gotJSON, wantJSON)
	}

	restored := rawdb.NewMemoryDatabase()
	if _, err := RestoreSnapshotFromVerifiedManifestWithOptions(restored, dir, identity, strictBoundaryOptions(t, restored)); err != nil {
		t.Fatalf("RestoreSnapshotFromVerifiedManifest certified: %v", err)
	}
	marked, err := rawdb.ReadPagedDelegationLayout(restored)
	if err != nil || !marked {
		t.Fatalf("certified snapshot must mark paged delegation layout on publish: marked=%v err=%v", marked, err)
	}

	// S1 fail-closed check: integrating a fresh latest cut without explicit
	// certification must NOT inherit PagedDelegationCertified=true from the prior manifest.
	agg := NewAggregator(dir)
	var latestRefs []SegmentRef
	for _, ref := range reloaded.Segments {
		if ref.Kind == SegmentLatest || ref.Kind == SegmentAccessor || ref.Kind == SegmentBTree {
			latestRefs = append(latestRefs, ref)
		}
	}
	uncertified, err := agg.integrateWithOptions(1, reloaded.LatestStateTxNum, latestRefs, nil)
	if err != nil {
		t.Fatalf("integrateWithOptions(nil cert): %v", err)
	}
	if uncertified.PagedDelegationCertified {
		t.Fatalf("fresh latest cut with nil certification inherited stale PagedDelegationCertified=true")
	}
}
