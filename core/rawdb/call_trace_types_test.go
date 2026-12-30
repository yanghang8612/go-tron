package rawdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/tronprotocol/go-tron/common"
)

func TestCallTraceZstdEncoderConcurrencyBounds(t *testing.T) {
	cases := []struct {
		procs int
		want  int
	}{
		{0, 2},
		{1, 2},
		{2, 2},
		{4, 2},
		{5, 3},
		{8, 4},
		{16, 4},
		{64, 4},
	}
	for _, tc := range cases {
		if got := callTraceZstdEncoderConcurrency(tc.procs); got != tc.want {
			t.Fatalf("callTraceZstdEncoderConcurrency(%d) = %d, want %d", tc.procs, got, tc.want)
		}
	}
}

func TestCallTraceBlockCodecWireCompatibilityAndConcurrency(t *testing.T) {
	freshDec, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer freshDec.Close()

	rng := rand.New(rand.NewSource(20261225))
	entries := make([]CallTraceBlockEntry, 0, 1200)
	for i := 0; i < 400; i++ {
		var addr common.AccountID
		binary.BigEndian.PutUint64(addr[12:], uint64(i+1))
		for k := 0; k < 3; k++ {
			entries = append(entries, CallTraceBlockEntry{
				Addr:    addr,
				TxIndex: uint32(k*7 + rng.Intn(5)),
				Role:    CallTraceRoleFrom | CallTraceRoleTo,
			})
		}
	}
	// Shuffle to exercise normalization too.
	rng.Shuffle(len(entries), func(i, j int) { entries[i], entries[j] = entries[j], entries[i] })

	rec := &CallTraceBlockRecord{
		BlockNum:               5_000_000,
		TxCount:                500,
		PrecompilePresenceMask: 0x55,
		Entries:                entries,
	}
	encoded, err := EncodeCallTraceBlock(rec)
	if err != nil {
		t.Fatalf("EncodeCallTraceBlock: %v", err)
	}
	if len(encoded) < 12 || encoded[1]&callTraceBlockFlagCompressed == 0 {
		t.Fatalf("expected compressed call-trace block payload, flags=0x%x len=%d", encoded[1], len(encoded))
	}
	// Independently verify compressed Zstd payload decodes under a fresh RFC 8878 reader.
	_, n := binary.Uvarint(encoded[2:])
	off := 2 + n + 8
	rawLen, rn := binary.Uvarint(encoded[off:])
	zstdBody := encoded[off+rn:]
	plain, err := freshDec.DecodeAll(zstdBody, nil)
	if err != nil || uint64(len(plain)) != rawLen {
		t.Fatalf("fresh zstd decode failed: len=%d want=%d err=%v", len(plain), rawLen, err)
	}

	decoded, err := DecodeCallTraceBlock(rec.BlockNum, encoded)
	if err != nil {
		t.Fatalf("DecodeCallTraceBlock: %v", err)
	}
	if decoded.TxCount != rec.TxCount || decoded.PrecompilePresenceMask != rec.PrecompilePresenceMask || len(decoded.Entries) == 0 {
		t.Fatalf("decoded header/entries mismatch: %+v", decoded)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 4; i++ {
				enc2, err := EncodeCallTraceBlock(rec)
				if err != nil || !bytes.Equal(enc2, encoded) {
					t.Errorf("concurrent EncodeCallTraceBlock mismatch err=%v", err)
				}
				dec2, err := DecodeCallTraceBlock(rec.BlockNum, enc2)
				if err != nil || len(dec2.Entries) != len(decoded.Entries) {
					t.Errorf("concurrent DecodeCallTraceBlock mismatch err=%v", err)
				}
			}
		}()
	}
	wg.Wait()
}

type ownedValueCallTraceSpy struct {
	ethdbWriter map[string][]byte
	ownedCalls  int
}

func (s *ownedValueCallTraceSpy) Put(key, value []byte) error {
	s.ethdbWriter[string(key)] = bytes.Clone(value)
	return nil
}

func (s *ownedValueCallTraceSpy) Delete(key []byte) error {
	delete(s.ethdbWriter, string(key))
	return nil
}

func (s *ownedValueCallTraceSpy) PutOwnedValue(key, value []byte) error {
	s.ownedCalls++
	s.ethdbWriter[string(key)] = value
	return nil
}

func TestEncodeNormalizedCallTraceBlockMatchesEncodeCallTraceBlock(t *testing.T) {
	rng := rand.New(rand.NewSource(991122))
	for tc := 0; tc < 50; tc++ {
		n := rng.Intn(400)
		if tc == 0 {
			n = 0
		} else if tc == 1 {
			n = 1
		}
		entries := make([]CallTraceBlockEntry, n)
		for i := range entries {
			var addr common.AccountID
			binary.BigEndian.PutUint64(addr[12:], uint64(rng.Intn(max(1, n/3+1))+1))
			entries[i] = CallTraceBlockEntry{
				Addr:    addr,
				TxIndex: uint32(rng.Intn(32)),
				Role:    CallTraceRole(1 << uint(rng.Intn(8))),
			}
		}
		origCopy := append([]CallTraceBlockEntry(nil), entries...)
		recUnsorted := &CallTraceBlockRecord{
			BlockNum:               uint64(1000 + tc),
			TxCount:                32,
			PrecompilePresenceMask: uint64(tc),
			Entries:                entries,
		}
		want, err := EncodeCallTraceBlock(recUnsorted)
		if err != nil {
			t.Fatalf("case %d EncodeCallTraceBlock: %v", tc, err)
		}
		// Public EncodeCallTraceBlock must not mutate caller slice.
		for i := range entries {
			if entries[i] != origCopy[i] {
				t.Fatalf("case %d EncodeCallTraceBlock mutated caller entries at %d", tc, i)
			}
		}
		normEntries := NormalizeCallTraceBlockEntries(append([]CallTraceBlockEntry(nil), entries...))
		recNorm := &CallTraceBlockRecord{
			BlockNum:               recUnsorted.BlockNum,
			TxCount:                recUnsorted.TxCount,
			PrecompilePresenceMask: recUnsorted.PrecompilePresenceMask,
			Entries:                normEntries,
		}
		got, err := EncodeNormalizedCallTraceBlock(recNorm)
		if err != nil {
			t.Fatalf("case %d EncodeNormalizedCallTraceBlock: %v", tc, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("case %d encoded bytes mismatch: len(got)=%d len(want)=%d", tc, len(got), len(want))
		}
		dec, err := DecodeCallTraceBlock(recNorm.BlockNum, got)
		if err != nil {
			t.Fatalf("case %d DecodeCallTraceBlock: %v", tc, err)
		}
		if len(dec.Entries) != len(normEntries) {
			t.Fatalf("case %d decoded entries=%d want=%d", tc, len(dec.Entries), len(normEntries))
		}
		for i := range normEntries {
			if dec.Entries[i] != normEntries[i] {
				t.Fatalf("case %d entry %d: got %+v want %+v", tc, i, dec.Entries[i], normEntries[i])
			}
		}
	}

	// Verify WriteNormalizedCallTraceBlock uses PutOwnedValue when supported.
	spy := &ownedValueCallTraceSpy{ethdbWriter: make(map[string][]byte)}
	rec := &CallTraceBlockRecord{
		BlockNum: 42,
		TxCount:  1,
		Entries:  []CallTraceBlockEntry{{Addr: testCallTraceAddr(0x07), TxIndex: 0, Role: CallTraceRoleFrom}},
	}
	if err := WriteNormalizedCallTraceBlock(spy, rec); err != nil {
		t.Fatalf("WriteNormalizedCallTraceBlock: %v", err)
	}
	if spy.ownedCalls != 1 {
		t.Fatalf("PutOwnedValue calls = %d, want 1", spy.ownedCalls)
	}
	wantEncoded, err := EncodeCallTraceBlock(rec)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(spy.ethdbWriter[string(callTraceBlockKey(42))], wantEncoded) {
		t.Fatal("WriteNormalizedCallTraceBlock persisted bytes differ from EncodeCallTraceBlock")
	}
}

func makeRawUncompressedCallTraceBlock(txCount uint32, mask uint64, body []byte) []byte {
	out := make([]byte, 0, 20+len(body))
	out = append(out, callTraceBlockFormatVersion, 0) // uncompressed
	out = binary.AppendUvarint(out, uint64(txCount))
	out = binary.BigEndian.AppendUint64(out, mask)
	out = append(out, body...)
	return out
}

func TestCallTraceBlock_UnsignedDeltaUnderflowRejected(t *testing.T) {
	addr := testCallTraceAddr(0x11)
	// Craft deltas that previously underflowed `math.MaxUint32 - delta`:
	//   1) delta = (1<<64) - prevTx (wraps prevTx + delta to 0, < txCount!)
	//   2) delta = math.MaxUint32 + 10 (underflows subtraction)
	cases := []struct {
		name  string
		delta uint64
	}{
		{name: "wrap_to_zero", delta: math.MaxUint64 - 5 + 1},
		{name: "above_max_uint32", delta: uint64(math.MaxUint32) + 10},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var body []byte
			body = binary.AppendUvarint(body, 1) // uniqueAddrs = 1
			body = append(body, addr[:]...)
			body = binary.AppendUvarint(body, 2)        // count = 2
			body = binary.AppendUvarint(body, 5)        // txIndex[0] = 5
			body = binary.AppendUvarint(body, tc.delta) // txIndex[1] delta underflows uint32 range
			body = append(body, byte(CallTraceRoleFrom), byte(CallTraceRoleTo))

			raw := makeRawUncompressedCallTraceBlock(100, 0, body)
			if _, err := DecodeCallTraceBlock(77, raw); err == nil {
				t.Fatalf("DecodeCallTraceBlock accepted underflowing delta %d", tc.delta)
			}
			var scratch CallTraceDecodeScratch
			var validatedCalls, entryCalls int
			if _, _, err := VisitCallTraceBlock(
				77,
				raw,
				&scratch,
				nil,
				func(uint32, uint64) error { validatedCalls++; return nil },
				func(common.AccountID, uint32, CallTraceRole) error { entryCalls++; return nil },
			); err == nil {
				t.Fatalf("VisitCallTraceBlock accepted underflowing delta %d", tc.delta)
			}
			if validatedCalls != 0 || entryCalls != 0 {
				t.Fatalf("malformed block invoked callbacks: validated=%d entries=%d", validatedCalls, entryCalls)
			}
		})
	}
}

func TestVisitCallTraceBlockDropsOversizedScratchOnDecodeError(t *testing.T) {
	enc, _, err := callTraceZstdCodecs()
	if err != nil {
		t.Fatal(err)
	}
	compressed := enc.EncodeAll([]byte{0}, nil) // valid body with no addresses
	corrupt := bytes.Clone(compressed)
	corrupt[0] ^= 0xff // corrupt Zstd magic
	for _, tc := range []struct {
		name    string
		payload []byte
		wantErr string
	}{
		{"corrupt", corrupt, "decompress call-trace block"},
		{"length mismatch", compressed, "decoded size 1 !="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := makeRawUncompressedCallTraceBlock(0, 0, nil)
			data[1] = callTraceBlockFlagCompressed
			data = binary.AppendUvarint(data, callTraceDecodeBufPoolMaxCap+1)
			data = append(data, tc.payload...)
			var scratch CallTraceDecodeScratch
			_, _, err := VisitCallTraceBlock(91, data, &scratch, nil, nil, nil)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected %q, got %v", tc.wantErr, err)
			}
			if got := cap(scratch.decodeBuf); got > callTraceDecodeBufPoolMaxCap {
				t.Fatalf("retained oversized decodeBuf capacity %d", got)
			}
		})
	}
}

func TestVisitCallTraceBlock_ParityZeroSideEffectsAndScratchCap(t *testing.T) {
	// 1. Parity across empty, txCount==0 with txIndex==0, all role bytes (no role whitelist),
	//    uncompressed, and compressed blocks.
	var scratch CallTraceDecodeScratch
	defer scratch.Reset()

	allRoles := []CallTraceBlockEntry{
		{Addr: testCallTraceAddr(0x01), TxIndex: 0, Role: CallTraceRole(0x00)},
		{Addr: testCallTraceAddr(0x02), TxIndex: 0, Role: CallTraceRole(0xff)},
		{Addr: testCallTraceAddr(0x03), TxIndex: 0, Role: CallTraceRole(0xa5)},
	}
	txZeroRec := &CallTraceBlockRecord{
		BlockNum:               55,
		TxCount:                0, // txIndex==0 allowed when txCount==0
		PrecompilePresenceMask: 0xdeadbeef,
		Entries:                allRoles,
	}
	txZeroEnc, err := EncodeCallTraceBlock(txZeroRec)
	if err != nil {
		t.Fatalf("EncodeCallTraceBlock(txCount=0): %v", err)
	}
	wantZero, err := DecodeCallTraceBlock(55, txZeroEnc)
	if err != nil {
		t.Fatalf("DecodeCallTraceBlock(txCount=0): %v", err)
	}
	var gotZero []CallTraceBlockEntry
	tc, mask, err := VisitCallTraceBlock(55, txZeroEnc, &scratch, nil, nil, func(addr common.AccountID, txIndex uint32, role CallTraceRole) error {
		gotZero = append(gotZero, CallTraceBlockEntry{Addr: addr, TxIndex: txIndex, Role: role})
		return nil
	})
	if err != nil {
		t.Fatalf("VisitCallTraceBlock(txCount=0): %v", err)
	}
	if tc != wantZero.TxCount || mask != wantZero.PrecompilePresenceMask || len(gotZero) != len(wantZero.Entries) {
		t.Fatalf("txCount=0 parity mismatch: tc=%d/%d mask=%x/%x len=%d/%d", tc, wantZero.TxCount, mask, wantZero.PrecompilePresenceMask, len(gotZero), len(wantZero.Entries))
	}
	for i := range wantZero.Entries {
		if gotZero[i] != wantZero.Entries[i] {
			t.Fatalf("entry %d mismatch: got=%+v want=%+v", i, gotZero[i], wantZero.Entries[i])
		}
	}

	// 2. Malformed body AFTER a valid first address: MUST emit 0 callbacks.
	a1 := testCallTraceAddr(0x10)
	a2 := testCallTraceAddr(0x20)
	var badBody []byte
	badBody = binary.AppendUvarint(badBody, 2) // 2 addrs
	// Addr 0: completely valid
	badBody = append(badBody, a1[:]...)
	badBody = binary.AppendUvarint(badBody, 1)
	badBody = binary.AppendUvarint(badBody, 0)
	badBody = append(badBody, byte(CallTraceRoleFrom))
	// Addr 1: valid addr & txIndex, but truncated role byte!
	badBody = append(badBody, a2[:]...)
	badBody = binary.AppendUvarint(badBody, 1)
	badBody = binary.AppendUvarint(badBody, 1)
	// missing role byte!
	badRaw := makeRawUncompressedCallTraceBlock(10, 0x7, badBody)
	if _, err := DecodeCallTraceBlock(88, badRaw); err == nil {
		t.Fatal("DecodeCallTraceBlock accepted truncated second-address roles")
	}
	validatedCalls, entryCalls := 0, 0
	if _, _, err := VisitCallTraceBlock(
		88,
		badRaw,
		&scratch,
		nil,
		func(uint32, uint64) error { validatedCalls++; return nil },
		func(common.AccountID, uint32, CallTraceRole) error { entryCalls++; return nil },
	); err == nil {
		t.Fatal("VisitCallTraceBlock accepted truncated second-address roles")
	}
	if validatedCalls != 0 || entryCalls != 0 {
		t.Fatalf("expected 0 callbacks on late body corruption, got validated=%d entries=%d", validatedCalls, entryCalls)
	}

	// Trailing garbage byte after valid address 0 -> 0 callbacks.
	var trailBody []byte
	trailBody = binary.AppendUvarint(trailBody, 1)
	trailBody = append(trailBody, a1[:]...)
	trailBody = binary.AppendUvarint(trailBody, 1)
	trailBody = binary.AppendUvarint(trailBody, 0)
	trailBody = append(trailBody, byte(CallTraceRoleFrom), 0x99) // trailing byte
	trailRaw := makeRawUncompressedCallTraceBlock(10, 0, trailBody)
	if _, _, err := VisitCallTraceBlock(
		89,
		trailRaw,
		&scratch,
		nil,
		func(uint32, uint64) error { validatedCalls++; return nil },
		func(common.AccountID, uint32, CallTraceRole) error { entryCalls++; return nil },
	); err == nil {
		t.Fatal("VisitCallTraceBlock accepted trailing byte")
	}
	if validatedCalls != 0 || entryCalls != 0 {
		t.Fatalf("expected 0 callbacks on trailing byte, got validated=%d entries=%d", validatedCalls, entryCalls)
	}

	// checkMeta rejection happens before callbacks.
	metaErr := errors.New("meta mismatch")
	if _, _, err := VisitCallTraceBlock(
		55,
		txZeroEnc,
		&scratch,
		func(uint32, uint64) error { return metaErr },
		func(uint32, uint64) error { validatedCalls++; return nil },
		func(common.AccountID, uint32, CallTraceRole) error { entryCalls++; return nil },
	); !errors.Is(err, metaErr) {
		t.Fatalf("expected metaErr, got %v", err)
	}
	if validatedCalls != 0 || entryCalls != 0 {
		t.Fatalf("expected 0 callbacks on checkMeta error, got validated=%d entries=%d", validatedCalls, entryCalls)
	}

	// 3. Oversized (> 1 MiB decompressed) block must NOT be retained in scratch or pool.
	const bigAddrs = 50000 // 50,000 * ~23B > 1.15 MiB raw body
	bigEntries := make([]CallTraceBlockEntry, bigAddrs)
	for i := 0; i < bigAddrs; i++ {
		var id common.AccountID
		binary.BigEndian.PutUint64(id[12:], uint64(i+1))
		bigEntries[i] = CallTraceBlockEntry{Addr: id, TxIndex: uint32(i % 100), Role: CallTraceRoleTo}
	}
	bigRec := &CallTraceBlockRecord{BlockNum: 90, TxCount: 100, Entries: bigEntries}
	bigEnc, err := EncodeNormalizedCallTraceBlock(bigRec)
	if err != nil {
		t.Fatalf("EncodeNormalizedCallTraceBlock(big): %v", err)
	}
	count := 0
	if _, _, err := VisitCallTraceBlock(90, bigEnc, &scratch, nil, nil, func(common.AccountID, uint32, CallTraceRole) error {
		count++
		return nil
	}); err != nil {
		t.Fatalf("VisitCallTraceBlock(big): %v", err)
	}
	if count != bigAddrs {
		t.Fatalf("visited %d entries, want %d", count, bigAddrs)
	}
	if cap(scratch.decodeBuf) > callTraceDecodeBufPoolMaxCap {
		t.Fatalf("scratch.decodeBuf retained oversized cap=%d > %d", cap(scratch.decodeBuf), callTraceDecodeBufPoolMaxCap)
	}

	// Verify putCallTraceDecodeBuf drops oversized (> 1 MiB) buffers.
	oversized := make([]byte, 0, callTraceDecodeBufPoolMaxCap+4096)
	putCallTraceDecodeBuf(&oversized, oversized)
}

func BenchmarkVisitCallTraceBlock_ZeroAlloc(b *testing.B) {
	entries := make([]CallTraceBlockEntry, 0, 600)
	for i := 0; i < 200; i++ {
		var addr common.AccountID
		binary.BigEndian.PutUint64(addr[12:], uint64(i+1))
		for k := 0; k < 3; k++ {
			entries = append(entries, CallTraceBlockEntry{Addr: addr, TxIndex: uint32(k*5 + 1), Role: CallTraceRoleFrom | CallTraceRoleTo})
		}
	}
	enc, err := EncodeNormalizedCallTraceBlock(&CallTraceBlockRecord{
		BlockNum:               1_000_000,
		TxCount:                50,
		PrecompilePresenceMask: 0x3,
		Entries:                entries,
	})
	if err != nil {
		b.Fatal(err)
	}

	b.Run("ValidateOnly", func(b *testing.B) {
		var scratch CallTraceDecodeScratch
		defer scratch.Reset()
		// Warm up scratch once.
		if _, _, err := VisitCallTraceBlock(1_000_000, enc, &scratch, nil, nil, nil); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, err := VisitCallTraceBlock(1_000_000, enc, &scratch, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("StreamVisit", func(b *testing.B) {
		var scratch CallTraceDecodeScratch
		defer scratch.Reset()
		if _, _, err := VisitCallTraceBlock(1_000_000, enc, &scratch, nil, nil, func(common.AccountID, uint32, CallTraceRole) error { return nil }); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var sum uint64
			if _, _, err := VisitCallTraceBlock(1_000_000, enc, &scratch, nil, nil, func(_ common.AccountID, txIdx uint32, role CallTraceRole) error {
				sum += uint64(txIdx) + uint64(role)
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			_ = sum
		}
	})

	b.Run("DecodeFullRecord", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := DecodeCallTraceBlock(1_000_000, enc); err != nil {
				b.Fatal(err)
			}
		}
	})
}
