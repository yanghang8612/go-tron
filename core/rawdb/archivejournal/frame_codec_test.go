package archivejournal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func testAddr(seed byte) common.Address {
	var a common.Address
	a[0] = common.AddressPrefixMainnet
	for i := 1; i < len(a); i++ {
		a[i] = seed + byte(i)
	}
	return a
}

func testHash(seed byte) common.Hash {
	var h common.Hash
	for i := range h {
		h[i] = seed ^ byte(i*13+7)
	}
	return h
}

func TestLogicalKeyV7ParityAndRoundtrip(t *testing.T) {
	owner := testAddr(0x2a)
	ownerID := owner.AccountID()

	// 1. AccountLatest: flatDomain(1B) || ownerAccountID(20B)
	accKey := EncodeLogicalKey(rawdb.StateFlatDomainAccountLatest, owner, 999, kvdomains.ContractStorage, []byte("ignored"))
	if len(accKey) != 1+common.AccountIDLength {
		t.Fatalf("AccountLatest logical key len = %d, want %d", len(accKey), 1+common.AccountIDLength)
	}
	if accKey[0] != byte(rawdb.StateFlatDomainAccountLatest) || !bytes.Equal(accKey[1:], ownerID[:]) {
		t.Fatalf("AccountLatest bytes mismatch: got %x", accKey)
	}
	flat, gotOwner, gen, dom, key, err := DecodeLogicalKey(accKey)
	if err != nil {
		t.Fatalf("DecodeLogicalKey AccountLatest: %v", err)
	}
	if flat != rawdb.StateFlatDomainAccountLatest || gotOwner != owner || gen != 0 || dom != 0 || len(key) != 0 {
		t.Fatalf("AccountLatest roundtrip mismatch: flat=%v owner=%x gen=%d dom=%d key=%x", flat, gotOwner, gen, dom, key)
	}
	if gotID, ok := LogicalKeyOwner(accKey); !ok || gotID != ownerID {
		t.Fatalf("LogicalKeyOwner AccountLatest mismatch: ok=%v got=%x", ok, gotID)
	}

	// 2. KVGeneration: flatDomain(1B) || ownerAccountID(20B)
	genKey := EncodeLogicalKey(rawdb.StateFlatDomainKVGeneration, owner, 7, 3, nil)
	if len(genKey) != 1+common.AccountIDLength || genKey[0] != byte(rawdb.StateFlatDomainKVGeneration) {
		t.Fatalf("KVGeneration key unexpected: %x", genKey)
	}
	flat, gotOwner, gen, dom, key, err = DecodeLogicalKey(genKey)
	if err != nil || flat != rawdb.StateFlatDomainKVGeneration || gotOwner != owner || gen != 0 || dom != 0 || len(key) != 0 {
		t.Fatalf("KVGeneration roundtrip failed: err=%v flat=%v owner=%x", err, flat, gotOwner)
	}

	// 3. KVLatest: flatDomain(1B) || ownerAccountID(20B) || gen(8B BE) || dom(2B BE) || key
	slotKey := make([]byte, 32)
	for i := range slotKey {
		slotKey[i] = byte(0xa0 + i)
	}
	const wantGen = uint64(0x0102030405060708)
	const wantDom = kvdomains.ContractStorage
	kvKey := EncodeLogicalKey(rawdb.StateFlatDomainKVLatest, owner, wantGen, wantDom, slotKey)

	// Byte-exact comparison against snapshots.appendStateDomainChangeBinaryAccessorLookupKey layout.
	expected := make([]byte, 0, 1+common.AccountIDLength+8+2+len(slotKey))
	expected = append(expected, byte(rawdb.StateFlatDomainKVLatest))
	expected = append(expected, ownerID[:]...)
	expected = binary.BigEndian.AppendUint64(expected, wantGen)
	expected = binary.BigEndian.AppendUint16(expected, uint16(wantDom))
	expected = append(expected, slotKey...)
	if !bytes.Equal(kvKey, expected) {
		t.Fatalf("KVLatest wire mismatch:\ngot:  %x\nwant: %x", kvKey, expected)
	}
	// Check prefix encoder matches KVLatest prefix exactly.
	pfx := AppendLogicalKVPrefix(nil, owner, wantGen, wantDom, slotKey[:8])
	if !bytes.HasPrefix(kvKey, pfx) || len(pfx) != 1+common.AccountIDLength+8+2+8 {
		t.Fatalf("AppendLogicalKVPrefix mismatch: pfx=%x kv=%x", pfx, kvKey)
	}
	flat, gotOwner, gen, dom, key, err = DecodeLogicalKey(kvKey)
	if err != nil {
		t.Fatalf("DecodeLogicalKey KVLatest: %v", err)
	}
	if flat != rawdb.StateFlatDomainKVLatest || gotOwner != owner || gen != wantGen || dom != wantDom || !bytes.Equal(key, slotKey) {
		t.Fatalf("KVLatest roundtrip mismatch: flat=%v owner=%x gen=%d dom=%d key=%x", flat, gotOwner, gen, dom, key)
	}

	// 4. KVLatest with empty key
	emptyKV := EncodeLogicalKey(rawdb.StateFlatDomainKVLatest, owner, 0, kvdomains.AccountAssetV2, nil)
	flat, gotOwner, gen, dom, key, err = DecodeLogicalKey(emptyKV)
	if err != nil || flat != rawdb.StateFlatDomainKVLatest || gotOwner != owner || gen != 0 || dom != kvdomains.AccountAssetV2 || len(key) != 0 {
		t.Fatalf("KVLatest empty key roundtrip failed: err=%v len=%d", err, len(key))
	}

	// 5. Reject malformed logical keys
	if _, _, _, _, _, err := DecodeLogicalKey([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error for short logical key")
	}
	if _, _, _, _, _, err := DecodeLogicalKey(append(accKey, 0x00)); err == nil {
		t.Fatal("expected error for trailing byte on AccountLatest key")
	}
	if _, _, _, _, _, err := DecodeLogicalKey(kvKey[:1+common.AccountIDLength+5]); err == nil {
		t.Fatal("expected error for truncated KVLatest header")
	}
}

func TestExtentHeaderBlockDirFooterCodecAndCorruption(t *testing.T) {
	inHdr := ExtentHeader{
		Version:   FormatVersion,
		Kind:      StreamState,
		Seq:       42,
		FromBlock: 1000,
		FromTxNum: 55000,
		EpochID:   0,
	}
	rawHdr := EncodeExtentHeader(inHdr)
	gotHdr, err := DecodeExtentHeader(rawHdr[:])
	if err != nil {
		t.Fatalf("DecodeExtentHeader state: %v", err)
	}
	if gotHdr != inHdr {
		t.Fatalf("ExtentHeader mismatch: got %+v want %+v", gotHdr, inHdr)
	}

	ctHdr := ExtentHeader{
		Version:   FormatVersion,
		Kind:      StreamCallTrace,
		Seq:       9,
		FromBlock: 65536,
		FromTxNum: 123456,
		EpochID:   1,
	}
	rawCT := EncodeExtentHeader(ctHdr)
	gotCT, err := DecodeExtentHeader(rawCT[:])
	if err != nil || gotCT != ctHdr {
		t.Fatalf("DecodeExtentHeader calltrace: err=%v got=%+v want=%+v", err, gotCT, ctHdr)
	}

	// Corrupt CRC bit
	badHdr := rawHdr
	badHdr[20] ^= 0x01
	if _, err := DecodeExtentHeader(badHdr[:]); !errors.Is(err, ErrCorruptHeader) {
		t.Fatalf("expected ErrCorruptHeader on flipped bit, got %v", err)
	}

	// Bad magic
	badMagic := rawHdr
	badMagic[0] = 'X'
	if _, err := DecodeExtentHeader(badMagic[:]); !errors.Is(err, ErrCorruptHeader) {
		t.Fatalf("expected ErrCorruptHeader on bad magic, got %v", err)
	}

	// BlockDir roundtrip + corruption
	blocks := []BlockMeta{
		{BlockNum: 10, BlockHash: testHash(10), BeginTxNum: 100, EndTxNum: 105, FrameOff: 64, FrameLen: 512, RowCount: 7},
		{BlockNum: 11, BlockHash: testHash(11), BeginTxNum: 106, EndTxNum: 112, FrameOff: 576, FrameLen: 256, RowCount: 3},
	}
	dirRaw, dirCRC := EncodeBlockDir(blocks)
	gotBlocks, err := DecodeBlockDir(dirRaw, uint32(len(blocks)), dirCRC)
	if err != nil {
		t.Fatalf("DecodeBlockDir: %v", err)
	}
	if len(gotBlocks) != len(blocks) || gotBlocks[0] != blocks[0] || gotBlocks[1] != blocks[1] {
		t.Fatalf("BlockDir roundtrip mismatch: got %+v want %+v", gotBlocks, blocks)
	}
	badDir := append([]byte(nil), dirRaw...)
	badDir[10] ^= 0x80
	if _, err := DecodeBlockDir(badDir, uint32(len(blocks)), dirCRC); !errors.Is(err, ErrCorruptBlockDir) {
		t.Fatalf("expected ErrCorruptBlockDir, got %v", err)
	}

	// Footer roundtrip + corruption
	inFtr := ExtentFooter{
		ToBlock:          11,
		ToTxNum:          112,
		RecordCount:      10,
		LogicalPrevBytes: 1234567,
		BlockDirOff:      832,
		BlockCount:       2,
		BlockDirCRC32C:   dirCRC,
		Flags:            FooterFlagEpochComplete,
	}
	rawFtr := EncodeExtentFooter(inFtr)
	gotFtr, err := DecodeExtentFooter(rawFtr[:])
	if err != nil || gotFtr != inFtr {
		t.Fatalf("DecodeExtentFooter: err=%v got=%+v want=%+v", err, gotFtr, inFtr)
	}
	badFtr := rawFtr
	badFtr[40] ^= 0x40
	if _, err := DecodeExtentFooter(badFtr[:]); !errors.Is(err, ErrCorruptFooter) {
		t.Fatalf("expected ErrCorruptFooter, got %v", err)
	}
}

func TestStateBlockFrame436MiBDraxAndStreamingScan(t *testing.T) {
	owner1 := testAddr(0x11)
	owner2 := testAddr(0x22)
	blkHash := testHash(0x55)

	// 4.36 MiB mainnet drax-0 sized raw Prev payload (~4,571,791 bytes).
	const draxPrevSize = 4*1024*1024 + 377_487
	draxPrev := make([]byte, draxPrevSize)
	for i := range draxPrev {
		draxPrev[i] = byte((i*31 + 17) & 0xff)
	}

	tr := &rawdb.StateTxRange{
		BlockNum:   29_500_123,
		BlockHash:  blkHash,
		BeginTxNum: 900_000_000,
		EndTxNum:   900_000_010,
	}
	changes := []*rawdb.StateDomainChange{
		{
			BlockNum:   tr.BlockNum,
			BlockHash:  tr.BlockHash,
			TxNum:      tr.BeginTxNum,
			Seq:        0,
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      owner1,
			PrevExists: false,
			Prev:       nil,
		},
		{
			BlockNum:   tr.BlockNum,
			BlockHash:  tr.BlockHash,
			TxNum:      tr.BeginTxNum + 3,
			Seq:        1,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner2,
			Generation: 2,
			Domain:     kvdomains.ContractStorage,
			Key:        []byte("drax-0-huge-slot"),
			PrevExists: true,
			Prev:       draxPrev,
		},
		{
			BlockNum:   tr.BlockNum,
			BlockHash:  tr.BlockHash,
			TxNum:      tr.BeginTxNum + 3,
			Seq:        2,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      owner2,
			Generation: 2,
			Domain:     kvdomains.AccountAssetV2,
			Key:        []byte("empty-prev-exists"),
			PrevExists: true,
			Prev:       []byte{},
		},
	}

	frame, err := EncodeStateBlockFrame(tr, changes)
	if err != nil {
		t.Fatalf("EncodeStateBlockFrame: %v", err)
	}
	// Verify zero-compression overhead: frame should be tightly bounded above raw payload size.
	if len(frame) < StateFrameHeaderSize+draxPrevSize || len(frame) > StateFrameHeaderSize+draxPrevSize+4096 {
		t.Fatalf("unexpected frame size %d for %dB drax-0 prev", len(frame), draxPrevSize)
	}

	// Place frame at realistic extent offset (64B header).
	const frameOff = uint64(ExtentHeaderSize)
	var decoded []*rawdb.StateDomainChange
	var draxFileOff uint64
	var draxLen uint32
	hdr, err := IterateStateFrameRows(frameOff, frame, true, func(h StateFrameHeader, row DecodedStateRow) (bool, error) {
		ch, err := row.ToStateDomainChange(h)
		if err != nil {
			return false, err
		}
		if row.PrevLen == draxPrevSize {
			draxFileOff = row.PrevFileOffset
			draxLen = row.PrevLen
		}
		decoded = append(decoded, ch)
		return true, nil
	})
	if err != nil {
		t.Fatalf("IterateStateFrameRows: %v", err)
	}
	if hdr.BlockNum != tr.BlockNum || hdr.BlockHash != tr.BlockHash || hdr.RowCount != 3 {
		t.Fatalf("header mismatch: %+v", hdr)
	}
	if len(decoded) != 3 {
		t.Fatalf("decoded len=%d, want 3", len(decoded))
	}
	// Verify in-place PrevFileOffset directly slices exact raw draxPrev bytes from frame!
	relOff := draxFileOff - frameOff
	if !bytes.Equal(frame[relOff:relOff+uint64(draxLen)], draxPrev) {
		t.Fatal("in-place PrevFileOffset did not match raw 4.36 MiB drax-0 bytes")
	}
	if decoded[0].PrevExists || len(decoded[0].Prev) != 0 {
		t.Fatalf("row 0 prev mismatch: %+v", decoded[0])
	}
	if !decoded[1].PrevExists || !bytes.Equal(decoded[1].Prev, draxPrev) {
		t.Fatal("row 1 4.36 MiB prev mismatch")
	}
	if !decoded[2].PrevExists || len(decoded[2].Prev) != 0 {
		t.Fatalf("row 2 empty-but-existing prev mismatch: %+v", decoded[2])
	}

	// Test streaming ScanStateExtentFrames (descriptor-sort builder pass that skips
	// reading multi-MB Prev values while still checking full payload CRC32C).
	emptyTR := &rawdb.StateTxRange{
		BlockNum:   tr.BlockNum + 1,
		BlockHash:  testHash(0x56),
		BeginTxNum: tr.EndTxNum + 1,
		EndTxNum:   tr.EndTxNum + 1,
	}
	emptyFrame, err := EncodeStateBlockFrame(emptyTR, nil)
	if err != nil {
		t.Fatalf("EncodeStateBlockFrame empty: %v", err)
	}

	var extentBytes bytes.Buffer
	extentBytes.Write(frame)
	extentBytes.Write(emptyFrame)
	dataStart := uint64(ExtentHeaderSize)
	dataEnd := dataStart + uint64(extentBytes.Len())

	var seenBlocks []uint64
	var seenRows int
	var streamDraxOff uint64
	err = ScanStateExtentFrames(bytes.NewReader(extentBytes.Bytes()), dataStart, dataEnd,
		func(h StateFrameHeader, fOff uint64) error {
			seenBlocks = append(seenBlocks, h.BlockNum)
			return nil
		},
		func(h StateFrameHeader, txNum, seq uint64, logicalKey []byte, prevExists bool, prevFileOff uint64, prevLen uint32, _ io.Reader) error {
			// Intentionally DO NOT read prevReader so ScanStateExtentFrames drains it for CRC!
			seenRows++
			if prevLen == draxPrevSize {
				streamDraxOff = prevFileOff
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("ScanStateExtentFrames: %v", err)
	}
	if len(seenBlocks) != 2 || seenBlocks[0] != tr.BlockNum || seenBlocks[1] != emptyTR.BlockNum {
		t.Fatalf("seenBlocks = %v", seenBlocks)
	}
	if seenRows != 3 || streamDraxOff != draxFileOff {
		t.Fatalf("stream mismatch: seenRows=%d streamDraxOff=%d want=%d", seenRows, streamDraxOff, draxFileOff)
	}

	// Flip 1 byte in the middle of the 4.36 MiB Prev -> ScanStateExtentFrames MUST fail PayloadCRC32C!
	corruptStream := append([]byte(nil), extentBytes.Bytes()...)
	corruptStream[relOff+draxPrevSize/2] ^= 0x01
	if err := ScanStateExtentFrames(bytes.NewReader(corruptStream), dataStart, dataEnd, nil, nil); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame on flipped drax-0 byte, got %v", err)
	}
	if _, err := IterateStateFrameRows(frameOff, corruptStream[:len(frame)], true, func(StateFrameHeader, DecodedStateRow) (bool, error) {
		return true, nil
	}); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame in IterateStateFrameRows, got %v", err)
	}

	// Flip 1 byte in header -> DecodeStateFrameHeader MUST fail CRC!
	corruptHdr := append([]byte(nil), frame...)
	corruptHdr[10] ^= 0x04
	if _, err := DecodeStateFrameHeader(corruptHdr); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame on bad header CRC, got %v", err)
	}
}

func TestCallTraceBlockFrameCodecAndCorruption(t *testing.T) {
	a1 := testAddr(0x01).AccountID()
	a2 := testAddr(0x02).AccountID()
	blkHash := testHash(0x99)
	rec := &rawdb.CallTraceBlockRecord{
		BlockNum:               12345,
		TxCount:                5,
		PrecompilePresenceMask: 0x1a2b3c4d,
		Entries: []rawdb.CallTraceBlockEntry{
			{Addr: a2, TxIndex: 3, Role: rawdb.CallTraceRoleTo},
			{Addr: a1, TxIndex: 0, Role: rawdb.CallTraceRoleFrom},
			{Addr: a1, TxIndex: 0, Role: rawdb.CallTraceRoleCreate},
		},
	}

	frame, err := EncodeCallTraceBlockFrame(rec, blkHash, 70000)
	if err != nil {
		t.Fatalf("EncodeCallTraceBlockFrame: %v", err)
	}
	hdr, got, err := DecodeCallTraceBlockFrame(frame, true)
	if err != nil {
		t.Fatalf("DecodeCallTraceBlockFrame: %v", err)
	}
	if hdr.BlockNum != 12345 || hdr.BlockHash != blkHash || hdr.BeginTxNum != 70000 ||
		hdr.TxCount != 5 || hdr.PrecompilePresenceMask != 0x1a2b3c4d {
		t.Fatalf("header mismatch: %+v", hdr)
	}
	if len(got.Entries) != 2 {
		t.Fatalf("expected normalized deduped 2 entries, got %d: %+v", len(got.Entries), got.Entries)
	}
	if got.Entries[0].Addr != a1 || got.Entries[0].Role != (rawdb.CallTraceRoleFrom|rawdb.CallTraceRoleCreate) {
		t.Fatalf("entry 0 mismatch: %+v", got.Entries[0])
	}
	if got.Entries[1].Addr != a2 || got.Entries[1].TxIndex != 3 || got.Entries[1].Role != rawdb.CallTraceRoleTo {
		t.Fatalf("entry 1 mismatch: %+v", got.Entries[1])
	}

	// Empty CallTrace block
	emptyRec := &rawdb.CallTraceBlockRecord{BlockNum: 12346, TxCount: 0}
	emptyFrame, err := EncodeNormalizedCallTraceBlockFrame(emptyRec, testHash(0x9a), 70005)
	if err != nil {
		t.Fatalf("EncodeNormalizedCallTraceBlockFrame empty: %v", err)
	}
	eh, er, err := DecodeCallTraceBlockFrame(emptyFrame, true)
	if err != nil || eh.TxCount != 0 || len(er.Entries) != 0 {
		t.Fatalf("empty calltrace decode mismatch: err=%v hdr=%+v rec=%+v", err, eh, er)
	}

	// Corrupt payload CRC
	badPayload := append([]byte(nil), frame...)
	badPayload[len(badPayload)-1] ^= 0xff
	if _, _, err := DecodeCallTraceBlockFrame(badPayload, true); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame on payload corruption, got %v", err)
	}

	// Corrupt header metadata (txCount mismatch with recomputed header CRC)
	badMeta := append([]byte(nil), frame...)
	binary.BigEndian.PutUint32(badMeta[56:60], 99)
	binary.BigEndian.PutUint32(badMeta[76:80], crc32.Checksum(badMeta[:76], castagnoliTable))
	if _, _, err := DecodeCallTraceBlockFrame(badMeta, true); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame on header/body txCount mismatch, got %v", err)
	}
}
