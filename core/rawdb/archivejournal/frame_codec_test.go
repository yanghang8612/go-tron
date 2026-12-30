package archivejournal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"strings"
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

type stalledVarintReader struct{ reads int }

func (r *stalledVarintReader) Read([]byte) (int, error) {
	r.reads++
	if r.reads > 100 {
		return 0, io.EOF // bound the test even if the progress guard regresses
	}
	return 0, nil
}

func TestReadLimitedStreamUvarintNoProgress(t *testing.T) {
	lim := &io.LimitedReader{R: io.MultiReader(bytes.NewReader([]byte{0x80}), &stalledVarintReader{}), N: 2}
	var pos uint64
	if _, err := readLimitedStreamUvarint(lim, &[1]byte{}, &pos); !errors.Is(err, io.ErrNoProgress) || pos != 1 || lim.N != 1 {
		t.Fatalf("stalled varint: pos=%d remaining=%d err=%v", pos, lim.N, err)
	}

	frame, err := EncodeStateBlockFrame(&rawdb.StateTxRange{BlockNum: 7, BeginTxNum: 1, EndTxNum: 2}, []*rawdb.StateDomainChange{{
		BlockNum: 7, TxNum: 1, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: testAddr(1),
	}})
	if err != nil {
		t.Fatalf("EncodeStateBlockFrame: %v", err)
	}
	stream := io.MultiReader(bytes.NewReader(frame[:StateFrameHeaderSize]), bytes.NewReader([]byte{0x80}), &stalledVarintReader{})
	err = ScanStateExtentFrames(stream, 0, uint64(len(frame)), nil, nil)
	if !errors.Is(err, ErrCorruptFrame) || !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("ScanStateExtentFrames stalled varint err = %v, want ErrCorruptFrame wrapping io.ErrNoProgress", err)
	}
}

func TestUvarintLenExactMatchesStdlib(t *testing.T) {
	vals := []uint64{
		0, 1, 0x7f, 0x80,
		(1 << 14) - 1, 1 << 14,
		(1 << 21) - 1, 1 << 21,
		(1 << 28) - 1, 1 << 28,
		(1 << 35) - 1, 1 << 35,
		(1 << 42) - 1, 1 << 42,
		(1 << 49) - 1, 1 << 49,
		(1 << 56) - 1, 1 << 56,
		(1 << 63) - 1, 1 << 63,
		math.MaxUint64,
	}
	var scratch [binary.MaxVarintLen64]byte
	for _, v := range vals {
		want := binary.PutUvarint(scratch[:], v)
		if got := uvarintLen(v); got != want {
			t.Fatalf("uvarintLen(%#x) = %d, want %d", v, got, want)
		}
	}
}

func referenceEncodeStateBlockFrame(tr *rawdb.StateTxRange, changes []*rawdb.StateDomainChange) []byte {
	buf := make([]byte, StateFrameHeaderSize)
	var prevSeq uint64
	for i, c := range changes {
		k := EncodeLogicalKeyFromChange(nil, c)
		txDelta := c.TxNum - tr.BeginTxNum
		seqDelta := c.Seq
		if i > 0 {
			seqDelta = c.Seq - prevSeq
		}
		prevLenFlag := uint64(len(c.Prev)) << 1
		if c.PrevExists {
			prevLenFlag |= 1
		}
		buf = binary.AppendUvarint(buf, txDelta)
		buf = binary.AppendUvarint(buf, seqDelta)
		buf = binary.AppendUvarint(buf, uint64(len(k)))
		buf = binary.AppendUvarint(buf, prevLenFlag)
		buf = append(buf, k...)
		buf = append(buf, c.Prev...)
		prevSeq = c.Seq
	}
	payload := buf[StateFrameHeaderSize:]
	binary.BigEndian.PutUint32(buf[0:4], StateFrameMagic)
	binary.BigEndian.PutUint32(buf[4:8], 0)
	binary.BigEndian.PutUint64(buf[8:16], tr.BlockNum)
	copy(buf[16:48], tr.BlockHash[:])
	binary.BigEndian.PutUint64(buf[48:56], tr.BeginTxNum)
	binary.BigEndian.PutUint64(buf[56:64], tr.EndTxNum)
	binary.BigEndian.PutUint32(buf[64:68], uint32(len(changes)))
	binary.BigEndian.PutUint32(buf[68:72], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[72:76], crc32.Checksum(payload, castagnoliTable))
	binary.BigEndian.PutUint32(buf[76:80], crc32.Checksum(buf[:76], castagnoliTable))
	return buf
}

func TestEncodeStateBlockFrame_ExactWireParityAndFailFastGuards(t *testing.T) {
	tr := &rawdb.StateTxRange{
		BlockNum:   9_999_999,
		BlockHash:  testHash(0x77),
		BeginTxNum: 1000,
		EndTxNum:   1000 + (1 << 30),
	}
	o1 := testAddr(0x11)
	o2 := testAddr(0x22)
	bigKey := bytes.Repeat([]byte{0xab}, math.MaxUint16-31) // exact uint16 boundary
	changes := []*rawdb.StateDomainChange{
		{
			BlockNum: tr.BlockNum, TxNum: tr.BeginTxNum, Seq: 0,
			FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: o1,
			PrevExists: false, Prev: nil,
		},
		{
			// Equal seqDelta == 0 must stay permitted, present-empty Prev distinct from absent.
			BlockNum: tr.BlockNum, TxNum: tr.BeginTxNum, Seq: 0,
			FlatDomain: rawdb.StateFlatDomainKVGeneration, Owner: o1,
			PrevExists: true, Prev: []byte{},
		},
		{
			// Large multi-byte uvarints (> 16B total across the 4 uvarints) + max-len KV key.
			BlockNum: tr.BlockNum, TxNum: tr.BeginTxNum + (1 << 29), Seq: 1 << 40,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: o2, Generation: 99, Domain: kvdomains.ContractStorage,
			Key: bigKey, PrevExists: true, Prev: bytes.Repeat([]byte{0xcd}, 4096),
		},
		{
			// Empty KV key.
			BlockNum: tr.BlockNum, TxNum: tr.EndTxNum, Seq: (1 << 40) + 1,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: o2, Generation: 0, Domain: kvdomains.AccountAssetV2,
			Key: nil, PrevExists: true, Prev: []byte("tail"),
		},
	}

	got, err := EncodeStateBlockFrame(tr, changes)
	if err != nil {
		t.Fatalf("EncodeStateBlockFrame: %v", err)
	}
	want := referenceEncodeStateBlockFrame(tr, changes)
	if !bytes.Equal(got, want) {
		t.Fatalf("EncodeStateBlockFrame bytes differ from reference (len=%d want=%d)", len(got), len(want))
	}
	if cap(got) != len(got) {
		t.Fatalf("expected exact-sized single allocation cap==len, got cap=%d len=%d", cap(got), len(got))
	}

	// Nil-check-first error ordering: invalid domain at index 0, nil at index 1 MUST report nil first.
	_, err = EncodeStateBlockFrame(tr, []*rawdb.StateDomainChange{
		{BlockNum: tr.BlockNum, TxNum: tr.BeginTxNum, FlatDomain: rawdb.StateFlatDomain(99)},
		nil,
	})
	if err == nil || !strings.Contains(err.Error(), "nil StateDomainChange") {
		t.Fatalf("expected nil-check-first error, got %v", err)
	}

	// Fail-fast on exactPayload > MaxFramePayloadBytes BEFORE allocating a 256 MiB frame.
	sharedChunk := make([]byte, 4<<20)
	oversizeChanges := make([]*rawdb.StateDomainChange, 65) // 65 * 4 MiB = 260 MiB > 256 MiB
	for i := range oversizeChanges {
		oversizeChanges[i] = &rawdb.StateDomainChange{
			BlockNum:   tr.BlockNum,
			TxNum:      tr.BeginTxNum,
			Seq:        uint64(i),
			FlatDomain: rawdb.StateFlatDomainAccountLatest,
			Owner:      o1,
			PrevExists: true,
			Prev:       sharedChunk,
		}
	}
	if _, err := EncodeStateBlockFrame(tr, oversizeChanges); err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("expected MaxFramePayloadBytes rejection, got %v", err)
	}
}

type shortReadWithEOFRdr struct {
	data []byte
	pos  int
	step int
}

func (r *shortReadWithEOFRdr) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := min(len(p), r.step, len(r.data)-r.pos)
	copy(p[:n], r.data[r.pos:r.pos+n])
	r.pos += n
	if r.pos >= len(r.data) {
		// Intentionally return both n > 0 AND io.EOF to exercise crcTeeReader
		// hashing partial bytes alongside a non-nil error.
		return n, io.EOF
	}
	return n, nil
}

func TestScanStateExtentFrames_ShortReadCRCAndMultiFrameReset(t *testing.T) {
	o1 := testAddr(0x01)
	o2 := testAddr(0x02)
	var stream bytes.Buffer
	for b := uint64(1); b <= 3; b++ {
		tr := &rawdb.StateTxRange{BlockNum: b, BlockHash: testHash(byte(b)), BeginTxNum: b * 10, EndTxNum: b*10 + 5}
		rows := []*rawdb.StateDomainChange{
			{BlockNum: b, TxNum: b * 10, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: o1, PrevExists: true, Prev: bytes.Repeat([]byte{byte(b)}, 512)},
			{BlockNum: b, TxNum: b*10 + 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: o2, Generation: b, Domain: kvdomains.ContractStorage, Key: []byte{byte(b), 0xaa}, PrevExists: true, Prev: bytes.Repeat([]byte{byte(b + 10)}, 77)},
		}
		f, err := EncodeStateBlockFrame(tr, rows)
		if err != nil {
			t.Fatalf("EncodeStateBlockFrame(%d): %v", b, err)
		}
		stream.Write(f)
	}
	raw := stream.Bytes()
	dataStart := uint64(ExtentHeaderSize)
	dataEnd := dataStart + uint64(len(raw))

	// Exercise partial read + unread drain + full read under short-read-with-EOF reader.
	var blocks, rows int
	err := ScanStateExtentFrames(&shortReadWithEOFRdr{data: raw, step: 7}, dataStart, dataEnd,
		func(h StateFrameHeader, _ uint64) error {
			blocks++
			return nil
		},
		func(_ StateFrameHeader, _, _ uint64, _ []byte, _ bool, _ uint64, prevLen uint32, prevReader io.Reader) error {
			rows++
			switch rows % 3 {
			case 0:
				// Consume all
				got, rerr := io.ReadAll(prevReader)
				if rerr != nil || uint32(len(got)) != prevLen {
					return errors.New("full prev read mismatch")
				}
			case 1:
				// Consume partial (13 bytes); scanner must drain remaining into CRC!
				var p [13]byte
				if _, rerr := io.ReadFull(prevReader, p[:]); rerr != nil {
					return rerr
				}
			case 2:
				// Consume none; scanner must drain all into CRC!
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("ScanStateExtentFrames(shortReadWithEOF): %v", err)
	}
	if blocks != 3 || rows != 6 {
		t.Fatalf("blocks=%d rows=%d, want 3/6", blocks, rows)
	}

	// Flip 1 byte in frame 2 -> CRC mismatch MUST fail closed.
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)/2] ^= 0x01
	if err := ScanStateExtentFrames(&shortReadWithEOFRdr{data: corrupt, step: 5}, dataStart, dataEnd, nil, nil); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame on mid-stream flip, got %v", err)
	}
}

func TestVisitAndValidateCallTraceBlockFrame_ZeroSideEffects(t *testing.T) {
	a1 := testAddr(0x01).AccountID()
	a2 := testAddr(0x02).AccountID()
	rec := &rawdb.CallTraceBlockRecord{
		BlockNum:               555,
		TxCount:                8,
		PrecompilePresenceMask: 0x1234,
		Entries: []rawdb.CallTraceBlockEntry{
			{Addr: a1, TxIndex: 1, Role: rawdb.CallTraceRoleFrom},
			{Addr: a2, TxIndex: 4, Role: rawdb.CallTraceRoleTo | rawdb.CallTraceRoleInternal},
		},
	}
	frame, err := EncodeNormalizedCallTraceBlockFrame(rec, testHash(0x33), 9000)
	if err != nil {
		t.Fatalf("EncodeNormalizedCallTraceBlockFrame: %v", err)
	}

	var scratch rawdb.CallTraceDecodeScratch
	defer scratch.Reset()

	hdr, err := ValidateCallTraceBlockFrame(frame, true, &scratch)
	if err != nil || hdr.BlockNum != 555 || hdr.TxCount != 8 || hdr.PrecompilePresenceMask != 0x1234 {
		t.Fatalf("ValidateCallTraceBlockFrame mismatch: hdr=%+v err=%v", hdr, err)
	}
	// This uncompressed frame needs no buffers for validation. A second
	// entry walk would allocate txIdxBuf on every fresh scratch.
	if allocs := testing.AllocsPerRun(100, func() {
		scratch.Reset()
		if _, err := ValidateCallTraceBlockFrame(frame, true, &scratch); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("validate-only allocations with fresh scratch: %v", allocs)
	}

	var got []rawdb.CallTraceBlockEntry
	hdrCalls := 0
	_, err = VisitCallTraceBlockFrame(frame, true, &scratch,
		func(h CallTraceFrameHeader) error {
			hdrCalls++
			return nil
		},
		func(addr common.AccountID, txIdx uint32, role rawdb.CallTraceRole) error {
			got = append(got, rawdb.CallTraceBlockEntry{Addr: addr, TxIndex: txIdx, Role: role})
			return nil
		},
	)
	if err != nil || hdrCalls != 1 || len(got) != 2 || got[0] != rec.Entries[0] || got[1] != rec.Entries[1] {
		t.Fatalf("VisitCallTraceBlockFrame mismatch: hdrCalls=%d got=%+v err=%v", hdrCalls, got, err)
	}

	callbackErr := errors.New("stop visiting")
	if _, err := VisitCallTraceBlockFrame(frame, true, &scratch,
		func(CallTraceFrameHeader) error { return callbackErr }, nil,
	); err != callbackErr {
		t.Fatalf("header callback error = %v, want original error", err)
	}
	if _, err := VisitCallTraceBlockFrame(frame, true, &scratch, nil,
		func(common.AccountID, uint32, rawdb.CallTraceRole) error { return callbackErr },
	); err != callbackErr {
		t.Fatalf("entry callback error = %v, want original error", err)
	}

	// Build a valid-CRC frame whose body has valid addr 0 + truncated addr 1:
	// MUST return ErrCorruptFrame with 0 onHeader and 0 onEntry invocations!
	var badBody []byte
	badBody = binary.AppendUvarint(badBody, 2)
	badBody = append(badBody, a1[:]...)
	badBody = binary.AppendUvarint(badBody, 1)
	badBody = binary.AppendUvarint(badBody, 1)
	badBody = append(badBody, byte(rawdb.CallTraceRoleFrom))
	badBody = append(badBody, a2[:]...)
	badBody = binary.AppendUvarint(badBody, 1)
	badBody = binary.AppendUvarint(badBody, 2)
	// missing role byte for a2

	var badPayload []byte
	badPayload = append(badPayload, 1, 0) // version 1, uncompressed
	badPayload = binary.AppendUvarint(badPayload, 8)
	badPayload = binary.BigEndian.AppendUint64(badPayload, 0x1234)
	badPayload = append(badPayload, badBody...)

	badFrame := make([]byte, CallTraceFrameHeaderSize+len(badPayload))
	binary.BigEndian.PutUint32(badFrame[0:4], CallTraceFrameMagic)
	binary.BigEndian.PutUint64(badFrame[8:16], 555)
	binary.BigEndian.PutUint64(badFrame[48:56], 9000)
	binary.BigEndian.PutUint32(badFrame[56:60], 8)
	binary.BigEndian.PutUint32(badFrame[60:64], uint32(len(badPayload)))
	binary.BigEndian.PutUint64(badFrame[64:72], 0x1234)
	binary.BigEndian.PutUint32(badFrame[72:76], crc32.Checksum(badPayload, castagnoliTable))
	binary.BigEndian.PutUint32(badFrame[76:80], crc32.Checksum(badFrame[:76], castagnoliTable))
	copy(badFrame[CallTraceFrameHeaderSize:], badPayload)

	hdrCalls, entryCalls := 0, 0
	if _, err := VisitCallTraceBlockFrame(badFrame, true, &scratch,
		func(CallTraceFrameHeader) error { hdrCalls++; return nil },
		func(common.AccountID, uint32, rawdb.CallTraceRole) error { entryCalls++; return nil },
	); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("expected ErrCorruptFrame for corrupt body, got %v", err)
	}
	if hdrCalls != 0 || entryCalls != 0 {
		t.Fatalf("corrupt frame triggered callbacks: hdr=%d entries=%d", hdrCalls, entryCalls)
	}
}

func BenchmarkEncodeStateBlockFrame(b *testing.B) {
	tr := &rawdb.StateTxRange{BlockNum: 10_000_000, BlockHash: testHash(0x42), BeginTxNum: 1_000_000, EndTxNum: 1_000_300}
	changes := make([]*rawdb.StateDomainChange, 200)
	for i := range changes {
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(i))
		if i%3 == 0 {
			changes[i] = &rawdb.StateDomainChange{
				BlockNum: tr.BlockNum, TxNum: tr.BeginTxNum + uint64(i), Seq: uint64(i + 1),
				FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: testAddr(byte(i)),
				PrevExists: true, Prev: bytes.Repeat([]byte{byte(i)}, 96),
			}
		} else {
			changes[i] = &rawdb.StateDomainChange{
				BlockNum: tr.BlockNum, TxNum: tr.BeginTxNum + uint64(i), Seq: uint64(i + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: testAddr(byte(i)), Generation: 1,
				Domain: kvdomains.ContractStorage, Key: slot[:],
				PrevExists: true, Prev: bytes.Repeat([]byte{byte(i)}, 32),
			}
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := EncodeStateBlockFrame(tr, changes); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkScanStateExtentFrames(b *testing.B) {
	var stream bytes.Buffer
	for blk := uint64(1); blk <= 32; blk++ {
		tr := &rawdb.StateTxRange{BlockNum: blk, BlockHash: testHash(byte(blk)), BeginTxNum: blk * 100, EndTxNum: blk*100 + 99}
		changes := make([]*rawdb.StateDomainChange, 64)
		for i := range changes {
			var slot [32]byte
			binary.BigEndian.PutUint64(slot[24:], uint64(i))
			changes[i] = &rawdb.StateDomainChange{
				BlockNum: blk, TxNum: tr.BeginTxNum + uint64(i), Seq: uint64(i + 1),
				FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: testAddr(byte(i)), Generation: 1,
				Domain: kvdomains.ContractStorage, Key: slot[:],
				PrevExists: true, Prev: bytes.Repeat([]byte{byte(i)}, 32),
			}
		}
		f, err := EncodeStateBlockFrame(tr, changes)
		if err != nil {
			b.Fatal(err)
		}
		stream.Write(f)
	}
	raw := stream.Bytes()
	dataStart := uint64(ExtentHeaderSize)
	dataEnd := dataStart + uint64(len(raw))
	var rdr bytes.Reader
	br := bufio.NewReaderSize(&rdr, 1<<20)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rdr.Reset(raw)
		br.Reset(&rdr)
		if err := ScanStateExtentFrames(br, dataStart, dataEnd, nil, func(_ StateFrameHeader, _, _ uint64, _ []byte, _ bool, _ uint64, _ uint32, _ io.Reader) error {
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidateAndVisitCallTraceBlockFrame(b *testing.B) {
	entries := make([]rawdb.CallTraceBlockEntry, 0, 600)
	for i := 0; i < 200; i++ {
		var addr common.AccountID
		binary.BigEndian.PutUint64(addr[12:], uint64(i+1))
		for k := 0; k < 3; k++ {
			entries = append(entries, rawdb.CallTraceBlockEntry{Addr: addr, TxIndex: uint32(k*5 + 1), Role: rawdb.CallTraceRoleFrom | rawdb.CallTraceRoleTo})
		}
	}
	frame, err := EncodeNormalizedCallTraceBlockFrame(&rawdb.CallTraceBlockRecord{
		BlockNum:               1_000_000,
		TxCount:                50,
		PrecompilePresenceMask: 0x3,
		Entries:                entries,
	}, testHash(0x99), 5_000_000)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("ValidateOnly", func(b *testing.B) {
		var scratch rawdb.CallTraceDecodeScratch
		defer scratch.Reset()
		if _, err := ValidateCallTraceBlockFrame(frame, true, &scratch); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := ValidateCallTraceBlockFrame(frame, true, &scratch); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("VisitEntries", func(b *testing.B) {
		var scratch rawdb.CallTraceDecodeScratch
		defer scratch.Reset()
		if _, err := VisitCallTraceBlockFrame(frame, true, &scratch, nil, func(common.AccountID, uint32, rawdb.CallTraceRole) error { return nil }); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := VisitCallTraceBlockFrame(frame, true, &scratch, nil, func(common.AccountID, uint32, rawdb.CallTraceRole) error { return nil }); err != nil {
				b.Fatal(err)
			}
		}
	})
}
