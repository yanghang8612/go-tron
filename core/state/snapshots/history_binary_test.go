package snapshots

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestStateDomainChangeBinaryRecordRoundTrip(t *testing.T) {
	want := binaryStateDomainChange(7, 42, 3, "account/key")
	want.FlatDomain = rawdb.StateFlatDomainAccountLatest
	want.Generation = 9
	want.PrevExists = true
	want.Prev = []byte{0x01, 0x02, 0x03}
	want.NextExists = true
	want.Next = []byte{0x04, 0x05, 0x06}

	encoded, err := encodeStateDomainChangeRecord(want)
	if err != nil {
		t.Fatalf("encode record: %v", err)
	}
	got, err := decodeStateDomainChangeRecord(encoded)
	if err != nil {
		t.Fatalf("decode record: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded record mismatch:\ngot  %+v\nwant %+v", got, want)
	}

	encoded = append(encoded, 0xff)
	if _, err := decodeStateDomainChangeRecord(encoded); err == nil {
		t.Fatal("record with trailing bytes decoded successfully")
	}
}

func TestStateDomainChangeBinaryFilesRoundTripChecksumSizeAndAccessor(t *testing.T) {
	dir := t.TempDir()
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 10,
		ToTxNum:   12,
		Path:      "history/state-domain-change-10-12.seg",
	}
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(12, 12, 2, "d"),
		binaryStateDomainChange(10, 10, 2, "b"),
		binaryStateDomainChange(11, 11, 1, "c"),
		binaryStateDomainChange(10, 10, 1, "a"),
		binaryStateDomainChange(12, 12, 1, "e"),
	}

	owner := binaryAddress(0xaa)
	for _, change := range changes {
		change.Owner = owner
		change.Generation = 1
		change.Domain = kvdomains.ContractStorage
	}

	segRef, idxRef, accessorRef, err := writeHistorySegmentFiles(dir, ref, changes)
	if err != nil {
		t.Fatalf("write binary files: %v", err)
	}
	if idxRef.Path != "" {
		t.Fatalf("unexpected standalone index ref for V7+V13: %+v", idxRef)
	}
	if segRef.Kind != SegmentHistory || segRef.Dataset != SegmentDatasetStateDomainChange || segRef.Size == 0 || segRef.Checksum == "" {
		t.Fatalf("unexpected segment ref: %+v", segRef)
	}
	assertContentAddressedPath(t, segRef.Path, ref.Path, segRef.Checksum)
	if accessorRef.Kind != SegmentAccessor || accessorRef.Dataset != SegmentDatasetStateDomainChange || !accessorRef.SelfIndexed || accessorRef.Path != stateDomainChangeBinaryAccessorPath(segRef.Path) || accessorRef.Size == 0 || accessorRef.Checksum == "" {
		t.Fatalf("unexpected accessor ref: %+v", accessorRef)
	}
	assertFileSize(t, filepath.Join(dir, segRef.Path), segRef.Size)
	assertFileSize(t, filepath.Join(dir, accessorRef.Path), accessorRef.Size)

	got, err := readStateDomainChangeBinarySegment(dir, segRef)
	if err != nil {
		t.Fatalf("read binary segment: %v", err)
	}
	assertBinaryChangeOrder(t, got, []binaryChangeOrder{
		{txNum: 10, seq: 1, key: "a"},
		{txNum: 10, seq: 2, key: "b"},
		{txNum: 11, seq: 1, key: "c"},
		{txNum: 12, seq: 1, key: "e"},
		{txNum: 12, seq: 2, key: "d"},
	})

	if err := CheckStateDomainChangeAccessorSegment(dir, accessorRef); err != nil {
		t.Fatalf("check binary accessor: %v", err)
	}
	if err := verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir, segRef, SegmentRef{}, accessorRef); err != nil {
		t.Fatalf("verify V7+V13 companions: %v", err)
	}

	badSize := segRef
	badSize.Size++
	if _, err := readStateDomainChangeBinarySegment(dir, badSize); err == nil {
		t.Fatal("segment with bad size read successfully")
	}
	badChecksum := segRef
	badChecksum.Checksum = "sha256:bad"
	if _, err := readStateDomainChangeBinarySegment(dir, badChecksum); err == nil {
		t.Fatal("segment with bad checksum read successfully")
	}
	badAccessorSize := accessorRef
	badAccessorSize.Size++
	if err := CheckStateDomainChangeAccessorSegment(dir, badAccessorSize); err == nil {
		t.Fatal("accessor with bad size checked successfully")
	}
	badAccessorChecksum := accessorRef
	badAccessorChecksum.Checksum = "sha256:bad"
	if err := CheckStateDomainChangeAccessorSegment(dir, badAccessorChecksum); err == nil {
		t.Fatal("accessor with bad checksum checked successfully")
	}
}

func TestStateDomainChangeBinarySegmentCheckValidatesAndRejectsCorruption(t *testing.T) {
	dir := t.TempDir()
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 70,
		ToTxNum:   71,
		Path:      "history/state-domain-change-70-71.seg",
	}
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(70, 70, 1, "a"),
		binaryStateDomainChange(71, 71, 1, "b"),
	}
	segRef, _, accessorRef, err := writeHistorySegmentFiles(dir, ref, changes)
	if err != nil {
		t.Fatalf("write binary files: %v", err)
	}
	if err := CheckStateDomainChangeSegment(dir, segRef); err != nil {
		t.Fatalf("check binary segment: %v", err)
	}
	checked, err := CheckRegisteredSegment(dir, segRef)
	if err != nil || !checked {
		t.Fatalf("registered binary segment check checked=%v err=%v", checked, err)
	}
	badSize := segRef
	badSize.Size++
	if err := CheckStateDomainChangeSegment(dir, badSize); err == nil {
		t.Fatal("segment with bad size checked successfully")
	}
	badChecksum := segRef
	badChecksum.Checksum = "sha256:bad"
	if err := CheckStateDomainChangeSegment(dir, badChecksum); err == nil {
		t.Fatal("segment with bad checksum checked successfully")
	}

	data := mustReadFile(t, filepath.Join(dir, segRef.Path))
	badTrailing := segRef
	badTrailing.Path = "history/state-domain-change-70-71-trailing.seg"
	trailingData := append(append([]byte(nil), data...), 0xff)
	badTrailing.Size = uint64(len(trailingData))
	badTrailing.Checksum = checksumBytes(trailingData)
	if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, badTrailing.Path), trailingData); err != nil {
		t.Fatalf("write trailing segment: %v", err)
	}
	if err := CheckStateDomainChangeSegment(dir, badTrailing); err == nil {
		t.Fatal("segment with trailing bytes checked successfully")
	}

	// Corrupt V13 accessor header magic/CRC.
	accessorData := mustReadFile(t, filepath.Join(dir, accessorRef.Path))
	badAcc := accessorRef
	badAcc.Path = "history/state-domain-change-70-71-corrupt.kv"
	badAccData := append([]byte(nil), accessorData...)
	badAccData[len(badAccData)-1] ^= 0xff
	badAcc.Size = uint64(len(badAccData))
	badAcc.Checksum = checksumBytes(badAccData)
	if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, badAcc.Path), badAccData); err != nil {
		t.Fatalf("write corrupt accessor: %v", err)
	}
	if err := CheckStateDomainChangeAccessorSegment(dir, badAcc); err == nil {
		t.Fatal("corrupt V13 accessor checked successfully")
	}
}

func TestStateDomainChangeBinaryStableSortAndBytes(t *testing.T) {
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 20,
		ToTxNum:   21,
		Path:      "history/state-domain-change-20-21.seg",
	}
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(21, 21, 1, "c"),
		binaryStateDomainChange(20, 20, 2, "b"),
		binaryStateDomainChange(20, 20, 2, "a"),
		binaryStateDomainChange(20, 20, 1, "d"),
	}
	reversed := []*rawdb.StateDomainChange{changes[3], changes[2], changes[1], changes[0]}

	dirA := t.TempDir()
	segA, _, accessorA, err := writeHistorySegmentFiles(dirA, ref, changes)
	if err != nil {
		t.Fatalf("write A: %v", err)
	}
	dirB := t.TempDir()
	segB, _, accessorB, err := writeHistorySegmentFiles(dirB, ref, reversed)
	if err != nil {
		t.Fatalf("write B: %v", err)
	}
	if segA.Checksum != segB.Checksum || accessorA.Checksum != accessorB.Checksum {
		t.Fatalf("checksums differ for reordered input: seg %q/%q accessor %q/%q", segA.Checksum, segB.Checksum, accessorA.Checksum, accessorB.Checksum)
	}
	if segA.Path != segB.Path || accessorA.Path != accessorB.Path {
		t.Fatalf("paths differ for reordered input: seg %q/%q accessor %q/%q", segA.Path, segB.Path, accessorA.Path, accessorB.Path)
	}
	if !bytes.Equal(mustReadFile(t, filepath.Join(dirA, segA.Path)), mustReadFile(t, filepath.Join(dirB, segB.Path))) {
		t.Fatal("segment bytes differ for reordered input")
	}
	if !bytes.Equal(mustReadFile(t, filepath.Join(dirA, accessorA.Path)), mustReadFile(t, filepath.Join(dirB, accessorB.Path))) {
		t.Fatal("accessor bytes differ for reordered input")
	}

	got, err := readStateDomainChangeBinarySegment(dirA, segA)
	if err != nil {
		t.Fatalf("read sorted segment: %v", err)
	}
	assertBinaryChangeOrder(t, got, []binaryChangeOrder{
		{txNum: 20, seq: 1, key: "d"},
		{txNum: 20, seq: 2, key: "a"},
		{txNum: 20, seq: 3, key: "b"},
		{txNum: 21, seq: 1, key: "c"},
	})
}

func TestStateDomainChangeBinaryReadsTxRangeViaSelfIndexedAccessor(t *testing.T) {
	dir := t.TempDir()
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 30,
		ToTxNum:   33,
		Path:      "history/state-domain-change-30-33.seg",
	}
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(30, 30, 1, "a"),
		binaryStateDomainChange(31, 31, 1, "b"),
		binaryStateDomainChange(31, 31, 2, "c"),
		binaryStateDomainChange(32, 32, 1, "d"),
		binaryStateDomainChange(33, 33, 1, "e"),
	}
	segRef, _, accRef, err := writeHistorySegmentFiles(dir, ref, changes)
	if err != nil {
		t.Fatalf("write binary files: %v", err)
	}
	var got []*rawdb.StateDomainChange
	if err := iterateStateDomainChangeBinarySegmentTxRangeByAccessorFile(dir, segRef, accRef, 31, 32, func(change *rawdb.StateDomainChange) (bool, error) {
		got = append(got, change)
		return true, nil
	}); err != nil {
		t.Fatalf("read tx range through self-indexed accessor: %v", err)
	}
	assertBinaryChangeOrder(t, got, []binaryChangeOrder{
		{txNum: 31, seq: 1, key: "b"},
		{txNum: 31, seq: 2, key: "c"},
		{txNum: 32, seq: 1, key: "d"},
	})
}

func TestStateDomainChangeBinaryReadsBlockTxRangeAndNoChangeBlocks(t *testing.T) {
	dir := t.TempDir()
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 40,
		ToTxNum:   46,
		Path:      "history/state-domain-change-40-46.seg",
	}
	block11Hash := common.Hash{0x11}
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(10, 40, 1, "a"),
		binaryStateDomainChange(11, 41, 1, "b"),
		binaryStateDomainChange(11, 42, 1, "c"),
		binaryStateDomainChange(12, 44, 1, "e"),
	}
	for _, change := range changes {
		if change.BlockNum == 11 {
			change.BlockHash = block11Hash
		}
	}
	noChangeHash := common.Hash{0x13}
	txRanges := []*rawdb.StateTxRange{
		{BlockNum: 13, BlockHash: noChangeHash, BeginTxNum: 45, EndTxNum: 46},
	}
	segRef, _, _, err := writeHistorySegmentFiles(dir, ref, changes, txRanges)
	if err != nil {
		t.Fatalf("write binary files: %v", err)
	}
	rows, err := readStateDomainChangeBinaryTxRanges(dir, segRef)
	if err != nil {
		t.Fatalf("read binary tx ranges: %v", err)
	}
	if len(rows) != 4 {
		t.Fatalf("tx ranges = %d, want 4: %+v", len(rows), rows)
	}
	var streamed []*rawdb.StateTxRange
	if err := iterateStateDomainChangeBinaryTxRanges(dir, segRef, func(row *rawdb.StateTxRange) (bool, error) {
		streamed = append(streamed, cloneStateTxRangeForSegment(row))
		return true, nil
	}); err != nil {
		t.Fatalf("iterate binary tx ranges: %v", err)
	}
	if !reflect.DeepEqual(streamed, rows) {
		t.Fatalf("streamed tx ranges = %+v, want %+v", streamed, rows)
	}
	got11, ok, err := readStateDomainChangeBinaryTxRangeForBlockByIndexFile(dir, segRef, SegmentRef{}, 11)
	if err != nil || !ok || got11.BlockHash != block11Hash || got11.BeginTxNum != 41 || got11.EndTxNum != 42 {
		t.Fatalf("block 11 tx range = %+v ok=%v err=%v", got11, ok, err)
	}
	got13, ok, err := readStateDomainChangeBinaryTxRangeForBlockByIndexFile(dir, segRef, SegmentRef{}, 13)
	if err != nil || !ok || got13.BlockHash != noChangeHash || got13.BeginTxNum != 45 || got13.EndTxNum != 46 {
		t.Fatalf("no-change block 13 tx range = %+v ok=%v err=%v", got13, ok, err)
	}
	if _, ok, err := readStateDomainChangeBinaryTxRangeForBlockByIndexFile(dir, segRef, SegmentRef{}, 99); err != nil || ok {
		t.Fatalf("missing block tx range: ok=%v err=%v", ok, err)
	}
}

func TestStateDomainChangeBinaryTxRangePointLookupUsesLogarithmicReads(t *testing.T) {
	dir := t.TempDir()
	const rangeCount = 4096
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 1,
		ToTxNum:   rangeCount,
		Path:      "history/state-domain-change-point-lookup.seg",
	}
	ranges := make([]*rawdb.StateTxRange, rangeCount)
	for i := range ranges {
		num := uint64(i + 1)
		ranges[i] = &rawdb.StateTxRange{
			BlockNum:   num,
			BlockHash:  common.Hash{byte(num)},
			BeginTxNum: num,
			EndTxNum:   num,
		}
	}
	segRef, _, _, err := writeHistorySegmentFiles(dir, ref, nil, ranges)
	if err != nil {
		t.Fatalf("write binary files: %v", err)
	}
	reader, size, header, err := openHistorySegmentForRead(dir, segRef)
	if err != nil {
		t.Fatalf("open binary segment: %v", err)
	}
	defer reader.Close()
	counted := &countingStateDomainReaderAt{reader: reader}

	got, hasTableRows, found, err := findStateDomainChangeBinaryTxRangeForBlock(counted, size, segRef, header, 3073)
	if err != nil || !hasTableRows || !found {
		t.Fatalf("point lookup: hasTableRows=%v found=%v err=%v", hasTableRows, found, err)
	}
	if got.BlockNum != 3073 || got.BeginTxNum != 3073 || got.EndTxNum != 3073 {
		t.Fatalf("point lookup range = %+v, want block 3073 tx [3073,3073]", got)
	}
	if counted.reads > 20 {
		t.Fatalf("point lookup used %d reads for %d ranges, want logarithmic reads", counted.reads, rangeCount)
	}
}

func TestLegacyHistoryFormatsFailClosed(t *testing.T) {
	dir := t.TempDir()
	writeFile := func(rel string, payload []byte) SegmentRef {
		t.Helper()
		if err := writeStateDomainChangeBinaryFile(filepath.Join(dir, rel), payload); err != nil {
			t.Fatal(err)
		}
		return SegmentRef{
			Dataset:   SegmentDatasetStateDomainChange,
			Kind:      SegmentHistory,
			FromTxNum: 1,
			ToTxNum:   10,
			Path:      rel,
			Size:      uint64(len(payload)),
			Checksum:  checksumBytes(payload),
		}
	}

	// Legacy .seg magics: gtsdcseg (V1-V6), gtcblk01 (CDC/compressed-block), GTHREF01 (R1).
	for _, tc := range []struct {
		name  string
		magic string
	}{
		{"legacy-gtsdcseg", "gtsdcseg"},
		{"legacy-gtcblk01", "gtcblk01"},
		{"legacy-GTHREF01", "GTHREF01"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := make([]byte, 64)
			copy(payload[:8], tc.magic)
			binary.BigEndian.PutUint32(payload[8:12], 6)
			ref := writeFile("history/state-domain-change-"+tc.name+".seg", payload)
			err := CheckStateDomainChangeSegment(dir, ref)
			if err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
				t.Fatalf("%s err = %v, want legacy fail-closed error referencing archive/pre-v1-legacy-cleanup", tc.name, err)
			}
			if _, _, _, err := openHistorySegmentForRead(dir, ref); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
				t.Fatalf("%s open err = %v, want legacy fail-closed error", tc.name, err)
			}
		})
	}

	// Legacy .kv accessor versions V2..V12 and gtcblk01 wrapper.
	for _, ver := range []uint32{2, 5, 6, 7, 8, 9, 10, 11, 12} {
		payload := make([]byte, stateDomainChangeBinaryAccessorV7HeaderSize)
		copy(payload[:8], stateDomainChangeBinaryAccessorMagic[:])
		binary.BigEndian.PutUint32(payload[8:12], ver)
		rel := "history/legacy-acc-v" + string(rune('0'+ver%10)) + ".kv"
		ref := writeFile(rel, payload)
		ref.Kind = SegmentAccessor
		err := CheckStateDomainChangeAccessorSegment(dir, ref)
		if err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
			t.Fatalf("legacy accessor v%d err = %v, want fail-closed referencing archive/pre-v1-legacy-cleanup", ver, err)
		}
	}
	cdcAcc := make([]byte, 64)
	copy(cdcAcc[:8], "gtcblk01")
	cdcRef := writeFile("history/legacy-acc-cdc.kv", cdcAcc)
	cdcRef.Kind = SegmentAccessor
	if err := CheckStateDomainChangeAccessorSegment(dir, cdcRef); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("legacy CDC accessor err = %v, want fail-closed", err)
	}

	// Standalone .idx file fails closed.
	idxPayload := make([]byte, 64)
	copy(idxPayload[:8], stateDomainChangeBinaryIndexMagic[:])
	idxRef := writeFile("history/legacy.idx", idxPayload)
	idxRef.Kind = SegmentInverted
	if err := CheckStateDomainChangeIndexSegment(dir, idxRef); err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
		t.Fatalf("standalone .idx err = %v, want fail-closed", err)
	}
}

type countingStateDomainReaderAt struct {
	reader interface {
		ReadAt([]byte, int64) (int, error)
	}
	reads int
}

func (r *countingStateDomainReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.reads++
	return r.reader.ReadAt(p, off)
}

func TestStateDomainChangeBinaryContentAddressedPathsDifferForSameRange(t *testing.T) {
	dir := t.TempDir()
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 40,
		ToTxNum:   41,
		Path:      "history/state-domain-change-40-41.seg",
	}

	segA, _, accA, err := writeHistorySegmentFiles(dir, ref, []*rawdb.StateDomainChange{
		binaryStateDomainChange(40, 40, 1, "a"),
	})
	if err != nil {
		t.Fatalf("write A: %v", err)
	}
	segB, _, accB, err := writeHistorySegmentFiles(dir, ref, []*rawdb.StateDomainChange{
		binaryStateDomainChange(40, 40, 1, "b"),
	})
	if err != nil {
		t.Fatalf("write B: %v", err)
	}

	if segA.Path == segB.Path {
		t.Fatalf("same-range segments used same content-addressed path %q", segA.Path)
	}
	if accA.Path == accB.Path {
		t.Fatalf("same-range accessors used same content-addressed path %q", accA.Path)
	}
	assertContentAddressedPath(t, segA.Path, ref.Path, segA.Checksum)
	assertContentAddressedPath(t, segB.Path, ref.Path, segB.Checksum)
	if accA.Path != stateDomainChangeBinaryAccessorPath(segA.Path) || accB.Path != stateDomainChangeBinaryAccessorPath(segB.Path) {
		t.Fatalf("accessor paths do not share segment stems: %q/%q %q/%q", segA.Path, accA.Path, segB.Path, accB.Path)
	}
	assertFileSize(t, filepath.Join(dir, segA.Path), segA.Size)
	assertFileSize(t, filepath.Join(dir, accA.Path), accA.Size)
	assertFileSize(t, filepath.Join(dir, segB.Path), segB.Size)
	assertFileSize(t, filepath.Join(dir, accB.Path), accB.Size)
}

func TestStateDomainChangeBinaryContentAddressedPathNotDuplicated(t *testing.T) {
	dir := t.TempDir()
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: 50,
		ToTxNum:   51,
		Path:      "history/state-domain-change-50-51.seg",
	}
	changes := []*rawdb.StateDomainChange{
		binaryStateDomainChange(50, 50, 1, "a"),
		binaryStateDomainChange(51, 51, 1, "b"),
	}
	segA, _, _, err := writeHistorySegmentFiles(dir, ref, changes)
	if err != nil {
		t.Fatalf("write A: %v", err)
	}

	ref.Path = segA.Path
	segB, _, accB, err := writeHistorySegmentFiles(dir, ref, changes)
	if err != nil {
		t.Fatalf("write B: %v", err)
	}
	if segB.Path != segA.Path {
		t.Fatalf("content-addressed path was appended again: got %q want %q", segB.Path, segA.Path)
	}
	if accB.Path != stateDomainChangeBinaryAccessorPath(segB.Path) {
		t.Fatalf("accessor path = %q, want %q", accB.Path, stateDomainChangeBinaryAccessorPath(segB.Path))
	}
}

func TestStateDomainChangeBinaryIndexPathFromLegacySegmentPath(t *testing.T) {
	if got, want := stateDomainChangeBinaryIndexPath("history/state-domain-change-10-12.seg"), "history/state-domain-change-10-12.idx"; got != want {
		t.Fatalf("legacy index path = %q, want %q", got, want)
	}
	if got, want := stateDomainChangeBinaryIndexPath("history/state-domain-change-10-12-0123456789abcdef.seg"), "history/state-domain-change-10-12-0123456789abcdef.idx"; got != want {
		t.Fatalf("content-addressed index path = %q, want %q", got, want)
	}
	if got, want := stateDomainChangeBinaryAccessorPath("history/state-domain-change-10-12.seg"), "history/state-domain-change-10-12.kv"; got != want {
		t.Fatalf("legacy accessor path = %q, want %q", got, want)
	}
	if got, want := stateDomainChangeBinaryAccessorPath("history/state-domain-change-10-12-0123456789abcdef.seg"), "history/state-domain-change-10-12-0123456789abcdef.kv"; got != want {
		t.Fatalf("content-addressed accessor path = %q, want %q", got, want)
	}
}

func TestStateDomainChangeBinaryAccessorLogicalKeyDomains(t *testing.T) {
	owner := binaryAddress(0xbb)
	id := owner.AccountID()
	change := binaryStateDomainChange(60, 60, 1, "slot/a")
	change.Owner = owner
	change.Generation = 9
	change.Domain = kvdomains.ContractStorage

	key := stateDomainChangeBinaryAccessorKey(change)
	if len(key) != 1+common.AccountIDLength+8+2+len(change.Key) {
		t.Fatalf("kv latest accessor key length = %d", len(key))
	}
	if key[0] != byte(rawdb.StateFlatDomainKVLatest) || !bytes.Equal(key[1:1+common.AccountIDLength], id[:]) {
		t.Fatalf("kv latest accessor key prefix = %x", key[:1+common.AccountIDLength])
	}
	if got := binary.BigEndian.Uint64(key[1+common.AccountIDLength : 1+common.AccountIDLength+8]); got != change.Generation {
		t.Fatalf("kv latest generation = %d, want %d", got, change.Generation)
	}
	if got := kvdomains.KVDomain(binary.BigEndian.Uint16(key[1+common.AccountIDLength+8 : 1+common.AccountIDLength+8+2])); got != change.Domain {
		t.Fatalf("kv latest domain = %#04x, want %#04x", uint16(got), uint16(change.Domain))
	}
	if got := string(key[1+common.AccountIDLength+8+2:]); got != string(change.Key) {
		t.Fatalf("kv latest logical key = %q, want %q", got, change.Key)
	}

	change.FlatDomain = rawdb.StateFlatDomainKVGeneration
	generationKey := stateDomainChangeBinaryAccessorKey(change)
	if len(generationKey) != 1+common.AccountIDLength || generationKey[0] != byte(rawdb.StateFlatDomainKVGeneration) || !bytes.Equal(generationKey[1:], id[:]) {
		t.Fatalf("kv generation accessor key = %x", generationKey)
	}

	change.FlatDomain = rawdb.StateFlatDomainAccountLatest
	accountKey := stateDomainChangeBinaryAccessorKey(change)
	if len(accountKey) != 1+common.AccountIDLength || accountKey[0] != byte(rawdb.StateFlatDomainAccountLatest) || !bytes.Equal(accountKey[1:], id[:]) {
		t.Fatalf("account latest accessor key = %x", accountKey)
	}
}

type binaryChangeOrder struct {
	txNum uint64
	seq   uint64
	key   string
}

func assertBinaryChangeOrder(t *testing.T, got []*rawdb.StateDomainChange, want []binaryChangeOrder) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("changes = %d, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].TxNum != want[i].txNum || got[i].Seq != want[i].seq || string(got[i].Key) != want[i].key {
			t.Fatalf("change %d = tx %d seq %d key %q, want tx %d seq %d key %q",
				i, got[i].TxNum, got[i].Seq, got[i].Key, want[i].txNum, want[i].seq, want[i].key)
		}
	}
}

func assertFileSize(t *testing.T, path string, want uint64) {
	t.Helper()
	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if uint64(stat.Size()) != want {
		t.Fatalf("%s size = %d, want %d", path, stat.Size(), want)
	}
}

func assertContentAddressedPath(t *testing.T, got, basePath, checksum string) {
	t.Helper()
	digest := strings.TrimPrefix(checksum, "sha256:")
	if len(digest) < snapshotPathChecksumPrefixLen {
		t.Fatalf("checksum %q shorter than path prefix length %d", checksum, snapshotPathChecksumPrefixLen)
	}
	ext := filepath.Ext(basePath)
	want := strings.TrimSuffix(basePath, ext) + "-" + digest[:snapshotPathChecksumPrefixLen] + ext
	if got != want {
		t.Fatalf("content-addressed path = %q, want %q", got, want)
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

func binaryStateDomainChange(blockNum, txNum, seq uint64, key string) *rawdb.StateDomainChange {
	return &rawdb.StateDomainChange{
		BlockNum:   blockNum,
		BlockHash:  common.Hash{byte(blockNum)},
		TxNum:      txNum,
		Seq:        seq,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      binaryAddress(byte(blockNum + txNum + seq)),
		Generation: txNum % 7,
		Domain:     kvdomains.SystemReward,
		Key:        []byte(key),
		PrevExists: true,
		Prev:       []byte("prev:" + key),
		NextExists: true,
		Next:       []byte("next:" + key),
	}
}

func binaryAddress(fill byte) common.Address {
	return common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{fill}, common.AccountIDLength)...))
}

func publishStateDomainChangeBinaryTemp(tmpName, finalAbs string) error {
	return publishStateDomainChangeBinaryTempWithDirSync(tmpName, finalAbs, syncSnapshotDir)
}

func publishStateDomainChangeBinaryTempWithDirSync(tmpName, finalAbs string, syncDir func(string) error) error {
	if err := os.MkdirAll(filepath.Dir(finalAbs), 0o755); err != nil {
		return err
	}
	if err := os.Rename(tmpName, finalAbs); err != nil {
		return err
	}
	return syncDir(filepath.Dir(finalAbs))
}

func writeStateDomainChangeBinaryFile(abs string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, abs); err != nil {
		return err
	}
	return syncSnapshotOutputDirWithSync(filepath.Dir(abs), abs, nil)
}
