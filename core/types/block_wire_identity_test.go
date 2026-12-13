package types

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func assertBlockWireIdentityOracles(t *testing.T, wire []byte) {
	t.Helper()
	want, wantErr := UnmarshalBlockBorrowed(wire)

	gotNum, gotHash, gotErr := ExtractBlockWireHeader(context.Background(), wire)
	if (gotErr == nil) != (wantErr == nil) {
		t.Fatalf("ExtractBlockWireHeader error mismatch: got=%v want=%v", gotErr, wantErr)
	}

	gotTSNum, gotTS, gotTSHash, gotTSErr := ExtractBlockWireHeaderWithTimestamp(context.Background(), wire)
	if (gotTSErr == nil) != (wantErr == nil) {
		t.Fatalf("ExtractBlockWireHeaderWithTimestamp error mismatch: got=%v want=%v", gotTSErr, wantErr)
	}

	scratch := make([]common.Hash, 0, 8)
	idNum, idHash, gotTxs, idErr := ExtractBlockWireIdentity(context.Background(), wire, scratch)
	if (idErr == nil) != (wantErr == nil) {
		t.Fatalf("ExtractBlockWireIdentity error mismatch: got=%v want=%v", idErr, wantErr)
	}

	idTSNum, idTS, idTSHash, gotTSTxs, idTSErr := ExtractBlockWireIdentityWithTimestamp(context.Background(), wire, make([]common.Hash, 0, 8))
	if (idTSErr == nil) != (wantErr == nil) {
		t.Fatalf("ExtractBlockWireIdentityWithTimestamp error mismatch: got=%v want=%v", idTSErr, wantErr)
	}

	var iterTxs []common.Hash
	iterNum, iterHash, iterErr := IterateBlockWireIdentity(context.Background(), wire, func(ordinal int, h common.Hash) error {
		if ordinal != len(iterTxs) {
			t.Fatalf("ordinal=%d want %d", ordinal, len(iterTxs))
		}
		iterTxs = append(iterTxs, h)
		return nil
	})
	if (iterErr == nil) != (wantErr == nil) {
		t.Fatalf("IterateBlockWireIdentity error mismatch: got=%v want=%v", iterErr, wantErr)
	}

	if wantErr != nil {
		return
	}

	wantNum, wantTS, wantHash := want.Number(), want.Timestamp(), want.Hash()
	if gotNum != wantNum || gotHash != wantHash {
		t.Fatalf("ExtractBlockWireHeader mismatch: got=(%d,%x) want=(%d,%x)", gotNum, gotHash, wantNum, wantHash)
	}
	if gotTSNum != wantNum || gotTS != wantTS || gotTSHash != wantHash {
		t.Fatalf("ExtractBlockWireHeaderWithTimestamp mismatch: got=(%d,%d,%x) want=(%d,%d,%x)", gotTSNum, gotTS, gotTSHash, wantNum, wantTS, wantHash)
	}
	if idNum != wantNum || idHash != wantHash {
		t.Fatalf("ExtractBlockWireIdentity header mismatch: got=(%d,%x) want=(%d,%x)", idNum, idHash, wantNum, wantHash)
	}
	if idTSNum != wantNum || idTS != wantTS || idTSHash != wantHash {
		t.Fatalf("ExtractBlockWireIdentityWithTimestamp header mismatch: got=(%d,%d,%x) want=(%d,%d,%x)", idTSNum, idTS, idTSHash, wantNum, wantTS, wantHash)
	}
	if iterNum != wantNum || iterHash != wantHash {
		t.Fatalf("IterateBlockWireIdentity header mismatch: got=(%d,%x) want=(%d,%x)", iterNum, iterHash, wantNum, wantHash)
	}

	var wantTxs []common.Hash
	for _, tx := range want.Transactions() {
		wantTxs = append(wantTxs, tx.Hash())
	}
	if len(gotTxs) != len(wantTxs) || (len(gotTxs) > 0 && !reflect.DeepEqual(gotTxs, wantTxs)) {
		t.Fatalf("ExtractBlockWireIdentity txs mismatch: got=%x want=%x", gotTxs, wantTxs)
	}
	if len(gotTSTxs) != len(wantTxs) || (len(gotTSTxs) > 0 && !reflect.DeepEqual(gotTSTxs, wantTxs)) {
		t.Fatalf("ExtractBlockWireIdentityWithTimestamp txs mismatch: got=%x want=%x", gotTSTxs, wantTxs)
	}
	if len(iterTxs) != len(wantTxs) || (len(iterTxs) > 0 && !reflect.DeepEqual(iterTxs, wantTxs)) {
		t.Fatalf("IterateBlockWireIdentity txs mismatch: got=%x want=%x", iterTxs, wantTxs)
	}
}

func TestExtractBlockWireIdentityAllCanonicalFieldsAndFallbacks(t *testing.T) {
	canonicalRaw := append(hashWireBytes(1, []byte{1, 2}), hashWireVarint(14, 3)...)
	canonicalTxInBlock := hashWireBlock(canonicalRaw)
	headerWithNum := func(num uint64) []byte {
		raw := append(hashWireVarint(1, 1700000000), hashWireVarint(7, num)...)
		return hashWireBytes(2, hashWireBytes(1, raw))
	}
	canonicalBlock := append(bytes.Clone(canonicalTxInBlock), headerWithNum(123456)...)
	emptyRawHeader := hashWireBytes(2, hashWireBytes(1, nil))
	unknownFieldBlock := append(bytes.Clone(canonicalBlock), protowire.AppendVarint(protowire.AppendTag(nil, 31, protowire.VarintType), 9)...)
	legacyTx := append(hashWireBytes(1, canonicalRaw), hashWireBytes(6, []byte{0xff})...)
	legacyBlock := rawBlockWithTransaction(t, legacyTx, 10_476_461, 8)
	malformed := []byte{0x0a, 0xff}

	for _, tc := range []struct {
		name string
		wire []byte
		fast bool
	}{
		{"empty", nil, true},
		{"absent-raw-header", hashWireBytes(2, nil), true},
		{"empty-raw-header", emptyRawHeader, true},
		{"header-only", headerWithNum(42), true},
		{"canonical", canonicalBlock, true},
		{"zero-block-num", append(bytes.Clone(canonicalTxInBlock), hashWireBytes(2, hashWireBytes(1, hashWireVarint(1, 5)))...), true},
		{"unknown-field-fallback", unknownFieldBlock, false},
		{"pre-PQ-fallback", legacyBlock, false},
		{"malformed", malformed, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, fast, err := canonicalBlockWire(context.Background(), tc.wire)
			if err != nil || fast != tc.fast {
				t.Fatalf("canonical=%v err=%v want %v", fast, err, tc.fast)
			}
			assertBlockWireIdentityOracles(t, tc.wire)
		})
	}

	// All populated canonical fields
	for _, seed := range [][32]byte{{}, {1}, sha256.Sum256([]byte("wire-id"))} {
		var block corepb.Block
		populateTransactionHashMessage(block.ProtoReflect(), seed)
		wire, err := proto.Marshal(&block)
		if err != nil {
			t.Fatal(err)
		}
		_, fast, err := canonicalBlockWire(context.Background(), wire)
		if err != nil || !fast {
			t.Fatalf("all-fields missed fast path: %v", err)
		}
		assertBlockWireIdentityOracles(t, wire)
	}

	// Cancellation & nil yield
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := ExtractBlockWireHeader(ctx, canonicalBlock); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled header error, got %v", err)
	}
	if _, _, _, err := ExtractBlockWireHeaderWithTimestamp(ctx, canonicalBlock); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled header-with-timestamp error, got %v", err)
	}
	if _, _, _, err := ExtractBlockWireIdentity(ctx, canonicalBlock, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled identity error, got %v", err)
	}
	if _, _, _, _, err := ExtractBlockWireIdentityWithTimestamp(ctx, canonicalBlock, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled identity-with-timestamp error, got %v", err)
	}
	if _, _, err := IterateBlockWireIdentity(context.Background(), canonicalBlock, nil); err == nil {
		t.Fatal("expected error for nil yield")
	}

	// P3-R18-06: Mid-iteration cancellation MUST stop before the 2nd callback on BOTH
	// canonical wire path AND unknown-field fallback path.
	tx1Raw := append(hashWireBytes(1, []byte{1, 2}), hashWireVarint(14, 1)...)
	tx2Raw := append(hashWireBytes(1, []byte{3, 4}), hashWireVarint(14, 2)...)
	twoTxCanonical := append(hashWireBlock(tx1Raw), hashWireBlock(tx2Raw)...)
	twoTxCanonical = append(twoTxCanonical, headerWithNum(777)...)
	twoTxFallback := append(bytes.Clone(twoTxCanonical), protowire.AppendVarint(protowire.AppendTag(nil, 31, protowire.VarintType), 9)...)
	for _, tc := range []struct {
		name     string
		wire     []byte
		wantFast bool
	}{
		{"canonical", twoTxCanonical, true},
		{"unknown-field-fallback", twoTxFallback, false},
	} {
		t.Run("mid-iteration-cancel/"+tc.name, func(t *testing.T) {
			_, fast, err := canonicalBlockWire(context.Background(), tc.wire)
			if err != nil || fast != tc.wantFast {
				t.Fatalf("canonical=%v err=%v want %v", fast, err, tc.wantFast)
			}
			midCtx, midCancel := context.WithCancel(context.Background())
			defer midCancel()
			seen := 0
			_, _, err = IterateBlockWireIdentity(midCtx, tc.wire, func(i int, _ common.Hash) error {
				seen++
				if i == 0 {
					midCancel()
				}
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("%s mid-iteration cancel err = %v, want context.Canceled", tc.name, err)
			}
			if seen != 1 {
				t.Fatalf("%s mid-iteration cancel callbacks = %d, want 1 (must stop before 2nd tx)", tc.name, seen)
			}
		})
	}
}

func BenchmarkExtractBlockWireIdentity(b *testing.B) {
	block := blockDecodeReserveTestBlock(200)
	block.Proto().BlockHeader.RawData.ProtoReflect().SetUnknown(nil)
	wire, err := block.Marshal()
	if err != nil {
		b.Fatal(err)
	}
	scratch := make([]common.Hash, 0, 256)
	b.Run("borrowed-full", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(wire)))
		for b.Loop() {
			decoded, err := UnmarshalBlockBorrowed(wire)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkBlockHash = decoded.Hash()
			for _, tx := range decoded.Transactions() {
				benchmarkBlockHash = tx.Hash()
			}
		}
	})
	b.Run("wire-identity", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(wire)))
		for b.Loop() {
			num, hash, txs, err := ExtractBlockWireIdentity(context.Background(), wire, scratch)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkBlockHash = hash
			binary.LittleEndian.PutUint64(benchmarkBlockHash[:8], num)
			for _, txHash := range txs {
				benchmarkBlockHash = txHash
			}
			scratch = txs[:0]
		}
	})
	b.Run("wire-header", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(wire)))
		for b.Loop() {
			num, hash, err := ExtractBlockWireHeader(context.Background(), wire)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkBlockHash = hash
			binary.LittleEndian.PutUint64(benchmarkBlockHash[:8], num)
		}
	})
}
