package rawdb

import (
	"bytes"
	"encoding/binary"
	"math/rand"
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
