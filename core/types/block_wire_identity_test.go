package types

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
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

	// P3-R19-04: Deterministic mid-extraction cancellation on the fallback path for
	// ExtractBlockWireHeaderWithTimestamp, ExtractBlockWireIdentity, and ExtractBlockWireIdentityWithTimestamp.
	t.Run("mid-extraction-cancel-after-decode", func(t *testing.T) {
		for _, fnName := range []string{"HeaderWithTimestamp", "Identity", "IdentityWithTimestamp"} {
			ctxM, cancelM := context.WithCancel(context.Background())
			testAfterFallbackDecode = func() { cancelM() }
			var err error
			switch fnName {
			case "HeaderWithTimestamp":
				_, _, _, err = ExtractBlockWireHeaderWithTimestamp(ctxM, twoTxFallback)
			case "Identity":
				_, _, _, err = ExtractBlockWireIdentity(ctxM, twoTxFallback, nil)
			case "IdentityWithTimestamp":
				_, _, _, _, err = ExtractBlockWireIdentityWithTimestamp(ctxM, twoTxFallback, nil)
			}
			testAfterFallbackDecode = nil
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("P3-R19-04 %s cancel-after-decode err = %v, want context.Canceled", fnName, err)
			}
		}
	})
	t.Run("mid-extraction-cancel-during-tx-hash-loop", func(t *testing.T) {
		for _, fnName := range []string{"Identity", "IdentityWithTimestamp"} {
			ctxM, cancelM := context.WithCancel(context.Background())
			hashed := 0
			testOnFallbackTxHash = func(i int) {
				hashed++
				if i == 0 {
					cancelM()
				}
			}
			var err error
			if fnName == "Identity" {
				_, _, _, err = ExtractBlockWireIdentity(ctxM, twoTxFallback, nil)
			} else {
				_, _, _, _, err = ExtractBlockWireIdentityWithTimestamp(ctxM, twoTxFallback, nil)
			}
			testOnFallbackTxHash = nil
			if !errors.Is(err, context.Canceled) || hashed != 1 {
				t.Fatalf("P3-R19-04 %s mid-loop cancel = (err=%v, hashed=%d), want (context.Canceled, 1)", fnName, err, hashed)
			}
		}
	})
}

// P2-R19-07 & §7.4: Independent Corretto-17 / protobuf-java TransactionCapsule golden vectors
// for unknown-field ordering (top-level & nested Contract), repeated unknown fields, nonminimal
// varints, duplicate singular fields, packed representations, and malformed trailing bytes.
func TestBlockWireIdentityJavaGoldenVectors(t *testing.T) {
	headerWithNum := func(num int64) []byte {
		raw := protowire.AppendTag(nil, 7, protowire.VarintType)
		raw = protowire.AppendVarint(raw, uint64(num))
		hdr := protowire.AppendTag(nil, 1, protowire.BytesType)
		hdr = protowire.AppendBytes(hdr, raw)
		out := protowire.AppendTag(nil, 2, protowire.BytesType)
		return protowire.AppendBytes(out, hdr)
	}
	wrapBlockWithTxWire := func(txWireHex string, blockNum int64) []byte {
		txBytes, err := hex.DecodeString(txWireHex)
		if err != nil {
			t.Fatalf("decode tx hex %q: %v", txWireHex, err)
		}
		var blk []byte
		blk = protowire.AppendTag(blk, 1, protowire.BytesType)
		blk = protowire.AppendBytes(blk, txBytes)
		blk = append(blk, headerWithNum(blockNum)...)
		return blk
	}

	vectors := []struct {
		name           string
		txWireHex      string
		wantRawHex     string
		wantTxIDHex    string
		wantFastBypass bool
	}{
		{
			name:           "reordered_unknown_fields_in_raw",
			txWireHex:      "0a087002f80101f00102", // ts=2, unk31=1, unk30=2 -> Java sorts f30 before f31
			wantRawHex:     "7002f00102f80101",
			wantTxIDHex:    "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103",
			wantFastBypass: true,
		},
		{
			name:           "repeated_reordered_unknown_fields_in_raw",
			txWireHex:      "0a0b7002f80101f00102f80103", // unk31=1, unk30=2, unk31=3 -> f30=2, f31=1, f31=3
			wantRawHex:     "7002f00102f80101f80103",
			wantTxIDHex:    "f530c2363e90d9138d21b4cc68be3f14ac33910df04c2a6d730da0322defc1cf",
			wantFastBypass: true,
		},
		{
			name:           "nonminimal_varint_timestamp",
			txWireHex:      "0a03708200", // timestamp=2 encoded overlong 0x82 0x00 -> minimal 7002
			wantRawHex:     "7002",
			wantTxIDHex:    "a10e1d8b32f98c84d002bfa431e1d995fef4856e0d133936982b59d550ce57f8",
			wantFastBypass: true,
		},
		{
			name:           "duplicate_singular_timestamp",
			txWireHex:      "0a0470017002", // timestamp=1 then timestamp=2 -> last wins (7002)
			wantRawHex:     "7002",
			wantTxIDHex:    "a10e1d8b32f98c84d002bfa431e1d995fef4856e0d133936982b59d550ce57f8",
			wantFastBypass: true,
		},
		{
			name:           "nested_contract_reordered_unknown_fields",
			txWireHex:      "0a0c5a0a0801f80109f001081200", // Contract{type=1, unk31=9, unk30=8, param={}}
			wantRawHex:     "5a0a08011200f00108f80109",
			wantTxIDHex:    "8057cec84723476b1e92f0637e760f1fef065061fb5a09a4f581c69c7ced3d52",
			wantFastBypass: true,
		},
	}

	for idx, tc := range vectors {
		t.Run(tc.name, func(t *testing.T) {
			txBytes, err := hex.DecodeString(tc.txWireHex)
			if err != nil {
				t.Fatal(err)
			}
			var pbTx corepb.Transaction
			if err := proto.Unmarshal(txBytes, &pbTx); err != nil {
				t.Fatalf("proto.Unmarshal(%s): %v", tc.txWireHex, err)
			}
			gotRaw, err := CanonicalJavaTransactionRawBytes(pbTx.GetRawData())
			if err != nil {
				t.Fatalf("CanonicalJavaTransactionRawBytes: %v", err)
			}
			if hex.EncodeToString(gotRaw) != tc.wantRawHex {
				t.Fatalf("CanonicalJavaTransactionRawBytes = %x, want %s", gotRaw, tc.wantRawHex)
			}
			sum := sha256.Sum256(gotRaw)
			if hex.EncodeToString(sum[:]) != tc.wantTxIDHex {
				t.Fatalf("sha256(raw) = %x, want %s", sum, tc.wantTxIDHex)
			}

			blkWire := wrapBlockWithTxWire(tc.txWireHex, int64(500+idx))
			_, isFast, err := canonicalBlockWire(context.Background(), blkWire)
			if err != nil {
				t.Fatalf("canonicalBlockWire: %v", err)
			}
			if tc.wantFastBypass && isFast {
				t.Fatalf("expected non-canonical wire to bypass fast path")
			}

			num, _, _, txHashes, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), blkWire, nil)
			if err != nil {
				t.Fatalf("ExtractBlockWireIdentityWithTimestamp: %v", err)
			}
			if num != uint64(500+idx) || len(txHashes) != 1 || hex.EncodeToString(txHashes[0][:]) != tc.wantTxIDHex {
				t.Fatalf("ExtractBlockWireIdentityWithTimestamp = (num=%d, hashes=%x), want (%d, [%s])", num, txHashes, 500+idx, tc.wantTxIDHex)
			}

			var iterHashes []common.Hash
			iterNum, _, err := IterateBlockWireIdentity(context.Background(), blkWire, func(_ int, h common.Hash) error {
				iterHashes = append(iterHashes, h)
				return nil
			})
			if err != nil {
				t.Fatalf("IterateBlockWireIdentity: %v", err)
			}
			if iterNum != uint64(500+idx) || len(iterHashes) != 1 || hex.EncodeToString(iterHashes[0][:]) != tc.wantTxIDHex {
				t.Fatalf("IterateBlockWireIdentity = (num=%d, hashes=%x), want (%d, [%s])", iterNum, iterHashes, 500+idx, tc.wantTxIDHex)
			}
		})
	}

	// Packed representation in Block/Transaction falls back cleanly and preserves exact hash.
	t.Run("packed_unknown_field_representation", func(t *testing.T) {
		// Field 30 (bytes/packed [1,2,3]) before ts=2: raw = f20103010203 7002 -> Java puts known f14 first, then f30.
		packedTxWireHex := "0a08f201030102037002"
		wantRawHex := "7002f20103010203"
		wantRawBytes, _ := hex.DecodeString(wantRawHex)
		wantSum := sha256.Sum256(wantRawBytes)
		blkWire := wrapBlockWithTxWire(packedTxWireHex, 601)
		_, _, txHashes, err := ExtractBlockWireIdentity(context.Background(), blkWire, nil)
		if err != nil || len(txHashes) != 1 || txHashes[0] != common.BytesToHash(wantSum[:]) {
			t.Fatalf("packed representation = (%x, %v), want (%x, nil)", txHashes, err, wantSum)
		}
	})

	// Malformed trailing bytes after a valid tx MUST fail with 0 IterateBlockWireIdentity callbacks.
	t.Run("malformed_trailing_fields_zero_callbacks", func(t *testing.T) {
		validTx := hashWireBlock(hashWireVarint(14, 2))
		malformed := append(bytes.Clone(validTx), headerWithNum(700)...)
		malformed = append(malformed, 0x0a, 0x7f, 0x01) // truncated length-delimited field
		callbacks := 0
		if _, _, err := IterateBlockWireIdentity(context.Background(), malformed, func(_ int, _ common.Hash) error {
			callbacks++
			return nil
		}); err == nil {
			t.Fatal("expected error for malformed trailing bytes, got nil")
		}
		if callbacks != 0 {
			t.Fatalf("malformed trailing bytes invoked %d callbacks, want 0", callbacks)
		}
		if _, _, _, err := ExtractBlockWireIdentity(context.Background(), malformed, nil); err == nil {
			t.Fatal("ExtractBlockWireIdentity expected error for malformed trailing bytes, got nil")
		}
	})

	// P2-R20-02: Nonminimal unknown varint/length/tag/group and BlockHeader unknown fields match
	// protobuf-java UnknownFieldSet canonical bytes & SHA-256 verbatim.
	t.Run("nonminimal_unknown_fields_and_block_header_java_parity", func(t *testing.T) {
		txCases := []struct {
			name        string
			txWireHex   string
			wantRawHex  string
			wantTxIDHex string
		}{
			{
				name:        "out_of_order_unknown_varints",
				txWireHex:   "0a087002f80101f00102",
				wantRawHex:  "7002f00102f80101",
				wantTxIDHex: "957d1274e792606da4d0b4fae3cae18fadff6dc379e24532d9618c722d608103",
			},
			{
				name:        "nonminimal_unknown_varint_value",
				txWireHex:   "0a067002f0018200",
				wantRawHex:  "7002f00102",
				wantTxIDHex: "9de626b0e6682e68323aadfc9c1018a18de57ade6f8001eba3ccb90f97411bf2",
			},
			{
				name:        "nonminimal_unknown_length_prefix",
				txWireHex:   "0a077002f201810041",
				wantRawHex:  "7002f2010141",
				wantTxIDHex: "c3f3a4899df37ba99d136f942313c0d293538ff092e9609055afc58b731cc63e",
			},
			{
				name:        "nonminimal_unknown_field_tag",
				txWireHex:   "0a067002f0810002",
				wantRawHex:  "7002f00102",
				wantTxIDHex: "9de626b0e6682e68323aadfc9c1018a18de57ade6f8001eba3ccb90f97411bf2",
			},
			{
				name:        "nested_unknown_group_nonminimal_varint",
				txWireHex:   "0a0a7002f30188028200f401",
				wantRawHex:  "7002f301880202f401",
				wantTxIDHex: "e95d311236e22a02384f2b74c32d2a0cc3f9b91d9045e44eedae21bcea01e039",
			},
			{
				name:        "same_field_multiple_wire_types_reordered",
				txWireHex:   "0a0f7002f50101020304f2010141f00101",
				wantRawHex:  "7002f00101f50101020304f2010141",
				wantTxIDHex: "41842771246cc61748651051ab0479c76ec805d2c0733770294048e88a31f5bd",
			},
			{
				name:        "opaque_length_delimited_payload_preserved",
				txWireHex:   "0a0c7002f20104f0018200f00101",
				wantRawHex:  "7002f00101f20104f0018200",
				wantTxIDHex: "8b4693ed47301a7bfc0dbfeddcabdf26fdc471b54604ea73b77969cf076adeed",
			},
		}
		for i, tc := range txCases {
			t.Run(tc.name, func(t *testing.T) {
				txRaw, _ := hex.DecodeString(tc.txWireHex)
				var pbTx corepb.Transaction
				if err := proto.Unmarshal(txRaw, &pbTx); err != nil {
					t.Fatalf("unmarshal tx: %v", err)
				}
				gotRaw, err := CanonicalJavaTransactionRawBytes(pbTx.GetRawData())
				if err != nil {
					t.Fatalf("CanonicalJavaTransactionRawBytes: %v", err)
				}
				if hex.EncodeToString(gotRaw) != tc.wantRawHex {
					t.Fatalf("raw = %x, want %s", gotRaw, tc.wantRawHex)
				}
				normTx := NormalizeJavaTransaction(NewTransactionFromPB(&pbTx))
				if hex.EncodeToString(normTx.Hash().Bytes()) != tc.wantTxIDHex {
					t.Fatalf("NormalizeJavaTransaction.Hash() = %x, want %s", normTx.Hash().Bytes(), tc.wantTxIDHex)
				}
				// Verify wire extraction & iteration agree on the wrapped block.
				blkWire := wrapBlockWithTxWire(tc.txWireHex, int64(800+i))
				_, _, hashes, err := ExtractBlockWireIdentity(context.Background(), blkWire, nil)
				if err != nil || len(hashes) != 1 || hex.EncodeToString(hashes[0][:]) != tc.wantTxIDHex {
					t.Fatalf("ExtractBlockWireIdentity = (%x, %v), want [%s]", hashes, err, tc.wantTxIDHex)
				}
			})
		}

		// BlockHeader with out-of-order + nonminimal unknown fields: 0a093805f80101f0018200
		// -> Java BlockHeader.raw = 3805f00102f80101, sha256 = facf08e443fcae36767e6585c9f4bc432c5e33fcf4e454cb385bbc3dc4da25b3
		bhWire, _ := hex.DecodeString("0a093805f80101f0018200")
		var pbHdr corepb.BlockHeader
		if err := proto.Unmarshal(bhWire, &pbHdr); err != nil {
			t.Fatalf("unmarshal BlockHeader: %v", err)
		}
		gotHdrRaw, err := CanonicalJavaBlockHeaderRawBytes(pbHdr.GetRawData())
		if err != nil {
			t.Fatalf("CanonicalJavaBlockHeaderRawBytes: %v", err)
		}
		if hex.EncodeToString(gotHdrRaw) != "3805f00102f80101" {
			t.Fatalf("BlockHeader raw = %x, want 3805f00102f80101", gotHdrRaw)
		}
		wantSum, _ := hex.DecodeString("facf08e443fcae36767e6585c9f4bc432c5e33fcf4e454cb385bbc3dc4da25b3")
		var wantBlockID [32]byte
		copy(wantBlockID[:], wantSum)
		binary.BigEndian.PutUint64(wantBlockID[:8], 5)
		blkWithNonminHdr := NewBlockFromPB(&corepb.Block{BlockHeader: &pbHdr})
		if gotHash := CanonicalJavaBlockHash(blkWithNonminHdr); gotHash != common.Hash(wantBlockID) {
			t.Fatalf("CanonicalJavaBlockHash = %x, want %x", gotHash, wantBlockID)
		}
		blkWire := hashWireBytes(2, bhWire)
		gotNum, gotHash, err := ExtractBlockWireHeader(context.Background(), blkWire)
		if err != nil || gotNum != 5 || gotHash != common.Hash(wantBlockID) {
			t.Fatalf("ExtractBlockWireHeader = (%d, %x, %v), want (5, %x, nil)", gotNum, gotHash, err, wantBlockID)
		}
	})

	// P3-R20-07: Deterministic cancellation around final CanonicalJavaBlockHash and final yield callback.
	t.Run("final_header_hash_and_final_yield_cancellation", func(t *testing.T) {
		nonCanonBlk := wrapBlockWithTxWire("0a087002f80101f00102", 901)

		// 1) Cancel immediately after final header hash in ExtractBlockWireHeaderWithTimestamp.
		ctx1, cancel1 := context.WithCancel(context.Background())
		testAfterFinalHeaderHash = func() { cancel1() }
		t.Cleanup(func() { testAfterFinalHeaderHash = nil })
		if _, _, _, err := ExtractBlockWireHeaderWithTimestamp(ctx1, nonCanonBlk); !errors.Is(err, context.Canceled) {
			t.Fatalf("ExtractBlockWireHeaderWithTimestamp post-final-hash cancel = %v, want context.Canceled", err)
		}

		// 2) Cancel immediately after final header hash in ExtractBlockWireIdentityWithTimestamp.
		ctx2, cancel2 := context.WithCancel(context.Background())
		testAfterFinalHeaderHash = func() { cancel2() }
		if _, _, _, _, err := ExtractBlockWireIdentityWithTimestamp(ctx2, nonCanonBlk, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("ExtractBlockWireIdentityWithTimestamp post-final-hash cancel = %v, want context.Canceled", err)
		}

		// 3) Cancel immediately after final header hash in IterateBlockWireIdentity fallback.
		ctx3, cancel3 := context.WithCancel(context.Background())
		testAfterFinalHeaderHash = func() { cancel3() }
		yields := 0
		if _, _, err := IterateBlockWireIdentity(ctx3, nonCanonBlk, func(_ int, _ common.Hash) error {
			yields++
			return nil
		}); !errors.Is(err, context.Canceled) || yields != 0 {
			t.Fatalf("IterateBlockWireIdentity post-final-hash cancel = (%v, yields=%d), want context.Canceled/0", err, yields)
		}
		testAfterFinalHeaderHash = nil

		// 4) Cancel inside the FINAL yield callback on BOTH fallback AND canonical blocks.
		ctx4, cancel4 := context.WithCancel(context.Background())
		if _, _, err := IterateBlockWireIdentity(ctx4, nonCanonBlk, func(_ int, _ common.Hash) error {
			cancel4()
			return nil
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("IterateBlockWireIdentity fallback final-yield cancel = %v, want context.Canceled", err)
		}

		canonBlk := blockDecodeReserveTestBlock(1)
		canonBlk.Proto().BlockHeader.RawData.ProtoReflect().SetUnknown(nil)
		canonWire, err := canonBlk.Marshal()
		if err != nil {
			t.Fatalf("marshal canon block: %v", err)
		}
		ctx5, cancel5 := context.WithCancel(context.Background())
		if _, _, err := IterateBlockWireIdentity(ctx5, canonWire, func(_ int, _ common.Hash) error {
			cancel5()
			return nil
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("IterateBlockWireIdentity canonical final-yield cancel = %v, want context.Canceled", err)
		}
	})

	// P2-R21-01 + P2-R21-03: Absent raw_data hashes to SHA-256("") consistently across
	// CanonicalJavaTransactionHash, ExtractBlockWireIdentity, and IterateBlockWireIdentity,
	// and NormalizeJava{TransactionProtoCopy,BlockHeaderProto,BlockProto} normalize without
	// mutating inputs or allocating on clean protobufs.
	t.Run("P2-R21-01_03_absent_raw_data_and_normalize_helpers", func(t *testing.T) {
		const (
			absentRawTxHex = "2a10e201050a015a1001e201050a01411002"
			wantEmptySHA   = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		)
		absentBytes, err := hex.DecodeString(absentRawTxHex)
		if err != nil {
			t.Fatalf("decode absent raw tx: %v", err)
		}
		var absentPB corepb.Transaction
		if err := proto.Unmarshal(absentBytes, &absentPB); err != nil {
			t.Fatalf("unmarshal absent raw tx: %v", err)
		}
		if got := CanonicalJavaTransactionHash(NewTransactionFromPB(&absentPB)).Hex(); got != wantEmptySHA {
			t.Fatalf("CanonicalJavaTransactionHash(absent raw_data) = %s, want %s", got, wantEmptySHA)
		}
		blkWire := wrapBlockWithTxWire(absentRawTxHex, 55)
		_, _, txHashes, err := ExtractBlockWireIdentity(context.Background(), blkWire, nil)
		if err != nil || len(txHashes) != 1 || txHashes[0].Hex() != wantEmptySHA {
			t.Fatalf("ExtractBlockWireIdentity(absent raw_data) = (%v, %v), want [%s]", txHashes, err, wantEmptySHA)
		}
		var iterHashes []string
		if _, _, err := IterateBlockWireIdentity(context.Background(), blkWire, func(_ int, h common.Hash) error {
			iterHashes = append(iterHashes, h.Hex())
			return nil
		}); err != nil || len(iterHashes) != 1 || iterHashes[0] != wantEmptySHA {
			t.Fatalf("IterateBlockWireIdentity(absent raw_data) = (%v, %v), want [%s]", iterHashes, err, wantEmptySHA)
		}

		// Clean protobufs return identical pointer (zero-copy fast path).
		cleanTx := &corepb.Transaction{RawData: &corepb.TransactionRaw{Timestamp: 123}}
		if NormalizeJavaTransactionProtoCopy(cleanTx) != cleanTx {
			t.Fatal("NormalizeJavaTransactionProtoCopy allocated on clean tx")
		}
		cleanHdr := &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 5}}
		if NormalizeJavaBlockHeaderProto(cleanHdr) != cleanHdr {
			t.Fatal("NormalizeJavaBlockHeaderProto allocated on clean header")
		}
		cleanBlk := &corepb.Block{BlockHeader: cleanHdr, Transactions: []*corepb.Transaction{cleanTx}}
		if NormalizeJavaBlockProto(cleanBlk) != cleanBlk {
			t.Fatal("NormalizeJavaBlockProto allocated on clean block")
		}

		// Non-canonical protobufs normalize cleanly without mutating the caller's input.
		ncTxBytes, _ := hex.DecodeString("0a087002f80101f00102")
		var ncTx corepb.Transaction
		if err := proto.Unmarshal(ncTxBytes, &ncTx); err != nil {
			t.Fatalf("unmarshal nc tx: %v", err)
		}
		normTx := NormalizeJavaTransactionProtoCopy(&ncTx)
		gotNormTxRaw, _ := proto.Marshal(normTx.GetRawData())
		if hex.EncodeToString(gotNormTxRaw) != "7002f00102f80101" {
			t.Fatalf("NormalizeJavaTransactionProtoCopy raw = %x, want 7002f00102f80101", gotNormTxRaw)
		}
		origTxRaw, _ := proto.Marshal(ncTx.GetRawData())
		if hex.EncodeToString(origTxRaw) != "7002f80101f00102" {
			t.Fatalf("NormalizeJavaTransactionProtoCopy mutated input raw to %x", origTxRaw)
		}

		ncHdrBytes, _ := hex.DecodeString("0a093805f80101f0018200")
		var ncHdr corepb.BlockHeader
		if err := proto.Unmarshal(ncHdrBytes, &ncHdr); err != nil {
			t.Fatalf("unmarshal nc hdr: %v", err)
		}
		normHdr := NormalizeJavaBlockHeaderProto(&ncHdr)
		gotNormHdrRaw, _ := proto.Marshal(normHdr.GetRawData())
		if hex.EncodeToString(gotNormHdrRaw) != "3805f00102f80101" {
			t.Fatalf("NormalizeJavaBlockHeaderProto raw = %x, want 3805f00102f80101", gotNormHdrRaw)
		}
		ncBlk := &corepb.Block{BlockHeader: &ncHdr, Transactions: []*corepb.Transaction{&ncTx}}
		normBlk := NormalizeJavaBlockProto(ncBlk)
		gotNormBlkHdrRaw, _ := proto.Marshal(normBlk.GetBlockHeader().GetRawData())
		gotNormBlkTxRaw, _ := proto.Marshal(normBlk.GetTransactions()[0].GetRawData())
		if hex.EncodeToString(gotNormBlkHdrRaw) != "3805f00102f80101" || hex.EncodeToString(gotNormBlkTxRaw) != "7002f00102f80101" {
			t.Fatalf("NormalizeJavaBlockProto = (hdr=%x, tx=%x), want (3805f00102f80101, 7002f00102f80101)", gotNormBlkHdrRaw, gotNormBlkTxRaw)
		}
	})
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
	b.Run("selected-2-of-200", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(wire)))
		indices := []uint64{3, 199}
		for b.Loop() {
			got, err := ExtractSelectedTxHashes(context.Background(), wire, indices)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkBlockHash = got[3]
			benchmarkBlockHash = got[199]
		}
	})
}

func TestExtractSelectedTxHashesParityAndEdgeCases(t *testing.T) {
	headerWithNum := func(num uint64) []byte {
		raw := append(hashWireVarint(1, 1700000000), hashWireVarint(7, num)...)
		return hashWireBytes(2, hashWireBytes(1, raw))
	}

	t.Run("empty_block", func(t *testing.T) {
		emptyWire := headerWithNum(10)
		got, err := ExtractSelectedTxHashes(context.Background(), emptyWire, nil)
		if err != nil || len(got) != 0 {
			t.Fatalf("empty request on empty block = (%v, %v), want empty/nil", got, err)
		}
		if _, err := ExtractSelectedTxHashes(context.Background(), emptyWire, []uint64{0}); err == nil {
			t.Fatal("expected out-of-range error on empty block for txIndex 0")
		}
		if _, err := ExtractSelectedTxHashes(context.Background(), nil, []uint64{0}); err == nil {
			t.Fatal("expected out-of-range error on nil block for txIndex 0")
		}
	})

	t.Run("canonical_multi_tx_parity_and_dedup", func(t *testing.T) {
		block := blockDecodeReserveTestBlock(32)
		block.Proto().BlockHeader.RawData.ProtoReflect().SetUnknown(nil)
		wire, err := block.Marshal()
		if err != nil {
			t.Fatalf("marshal block: %v", err)
		}
		_, _, allHashes, err := ExtractBlockWireIdentity(context.Background(), wire, nil)
		if err != nil {
			t.Fatalf("ExtractBlockWireIdentity: %v", err)
		}
		if len(allHashes) != 32 {
			t.Fatalf("tx count = %d, want 32", len(allHashes))
		}

		cases := [][]uint64{
			{0},
			{15},
			{31},
			{31, 0, 15, 0, 31, 7}, // unsorted + duplicates
			{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31},
		}
		for _, indices := range cases {
			got, err := ExtractSelectedTxHashes(context.Background(), wire, indices)
			if err != nil {
				t.Fatalf("ExtractSelectedTxHashes(%v): %v", indices, err)
			}
			seen := make(map[uint64]struct{}, len(indices))
			for _, idx := range indices {
				seen[idx] = struct{}{}
				h, ok := got[idx]
				if !ok {
					t.Fatalf("missing txIndex %d in result", idx)
				}
				if h != allHashes[idx] {
					t.Fatalf("txIndex %d hash = %x, want %x", idx, h, allHashes[idx])
				}
			}
			if len(got) != len(seen) {
				t.Fatalf("result len = %d, want %d", len(got), len(seen))
			}
		}

		// Out-of-range indices MUST fail closed (never silently omitted).
		if _, err := ExtractSelectedTxHashes(context.Background(), wire, []uint64{32}); err == nil {
			t.Fatal("expected out-of-range error for txIndex 32")
		}
		if _, err := ExtractSelectedTxHashes(context.Background(), wire, []uint64{0, 5, 99}); err == nil {
			t.Fatal("expected out-of-range error for mixed valid + invalid txIndex 99")
		}
	})

	t.Run("non_canonical_fallbacks_and_absent_or_duplicate_raw_data", func(t *testing.T) {
		canonTx0 := hashWireBytes(1, append(hashWireBytes(1, []byte{1, 2}), hashWireVarint(14, 10)...))
		// Reordered unknown fields in raw_data (Corretto-17 golden vector).
		unkTx1, _ := hex.DecodeString("0a087002f80101f00102")
		// Duplicate field 1 (raw_data) occurrences in one Transaction (must merge via fallback!).
		dupRawTx2 := append(hashWireBytes(1, hashWireBytes(1, []byte{0xaa, 0xbb})), hashWireBytes(1, hashWireVarint(14, 77))...)
		// Absent raw_data (must hash to SHA-256("") == emptySHA256Hash).
		absentRawTx3, _ := hex.DecodeString("2a10e201050a015a1001e201050a01411002")
		// Non-minimal varint in raw_data.
		nonMinTx4, _ := hex.DecodeString("0a03708200")

		var mixedBlock []byte
		for _, txBytes := range [][]byte{canonTx0, unkTx1, dupRawTx2, absentRawTx3, nonMinTx4} {
			mixedBlock = append(mixedBlock, hashWireBytes(1, txBytes)...)
		}
		mixedBlock = append(mixedBlock, headerWithNum(999)...)

		// Also construct header-before-txs variant and top-level unknown-field variant.
		headerFirstBlock := append(headerWithNum(1000), hashWireBytes(1, canonTx0)...)
		headerFirstBlock = append(headerFirstBlock, hashWireBytes(1, unkTx1)...)

		topLevelUnknownBlock := append(protowire.AppendVarint(protowire.AppendTag(nil, 31, protowire.VarintType), 9), mixedBlock...)

		// Pre-PQ legacy transaction block.
		legacyTx := append(hashWireBytes(1, append(hashWireBytes(1, []byte{9, 8}), hashWireVarint(14, 5)...)), hashWireBytes(6, []byte{0xff})...)
		legacyBlock := rawBlockWithTransaction(t, legacyTx, 10_476_461, 8)

		for _, tc := range []struct {
			name    string
			wire    []byte
			subsets [][]uint64
		}{
			{
				name: "mixed_non_canonical",
				wire: mixedBlock,
				subsets: [][]uint64{
					{0},
					{1},
					{2},
					{3},
					{4},
					{0, 2, 4},
					{0, 1, 2, 3, 4},
				},
			},
			{
				name:    "header_before_txs",
				wire:    headerFirstBlock,
				subsets: [][]uint64{{0}, {1}, {1, 0}},
			},
			{
				name:    "top_level_unknown",
				wire:    topLevelUnknownBlock,
				subsets: [][]uint64{{0}, {2, 3}, {0, 1, 2, 3, 4}},
			},
			{
				name:    "pre_pq_legacy",
				wire:    legacyBlock,
				subsets: [][]uint64{{0}},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, wantHashes, err := ExtractBlockWireIdentity(context.Background(), tc.wire, nil)
				if err != nil {
					t.Fatalf("ExtractBlockWireIdentity: %v", err)
				}
				for _, subset := range tc.subsets {
					got, err := ExtractSelectedTxHashes(context.Background(), tc.wire, subset)
					if err != nil {
						t.Fatalf("ExtractSelectedTxHashes(%v): %v", subset, err)
					}
					for _, idx := range subset {
						if got[idx] != wantHashes[idx] {
							t.Fatalf("subset=%v idx=%d got=%x want=%x", subset, idx, got[idx], wantHashes[idx])
						}
					}
				}
				// Verify out-of-range error on fallback path too.
				if _, err := ExtractSelectedTxHashes(context.Background(), tc.wire, []uint64{uint64(len(wantHashes))}); err == nil {
					t.Fatalf("expected out-of-range error for idx=%d", len(wantHashes))
				}
			})
		}

		// Verify duplicate raw_data specifically differs from naive last-field-only hash!
		gotDup, err := ExtractSelectedTxHashes(context.Background(), mixedBlock, []uint64{2})
		if err != nil {
			t.Fatalf("dup raw_data extract: %v", err)
		}
		naiveLastOnly := common.Hash(sha256.Sum256(hashWireVarint(14, 77)))
		if gotDup[2] == naiveLastOnly {
			t.Fatalf("duplicate raw_data was NOT merged via fallback (got naive last-only hash %x)", gotDup[2])
		}
	})

	t.Run("malformed_and_canceled", func(t *testing.T) {
		malformed := []byte{0x0a, 0xff}
		if _, err := ExtractSelectedTxHashes(context.Background(), malformed, []uint64{0}); err == nil {
			t.Fatal("expected error on malformed block bytes")
		}
		block := blockDecodeReserveTestBlock(4)
		wire, err := block.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := ExtractSelectedTxHashes(ctx, wire, []uint64{0}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
		}
	})

	t.Run("header_parity_and_full_eof_validation", func(t *testing.T) {
		block := blockDecodeReserveTestBlock(8)
		block.Proto().BlockHeader.RawData.ProtoReflect().SetUnknown(nil)
		wire, err := block.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		wantNum, wantTs, wantHash, wantTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), wire, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ExtractSelectedTxHashesWithHeader(context.Background(), wire, []uint64{0, 5})
		if err != nil {
			t.Fatalf("ExtractSelectedTxHashesWithHeader: %v", err)
		}
		if got.BlockNum != wantNum || got.Timestamp != wantTs || got.BlockHash != wantHash || got.TxHashes[0] != wantTxs[0] || got.TxHashes[5] != wantTxs[5] {
			t.Fatalf("header/tx mismatch: got=%+v want=(%d,%d,%x)", got, wantNum, wantTs, wantHash)
		}
		if got.Timestamp != block.Timestamp() {
			t.Fatalf("timestamp mismatch: got=%d want=%d", got.Timestamp, block.Timestamp())
		}

		// Trailing malformed bytes AFTER tx[0] and AFTER BlockHeader MUST fail closed
		// even when only tx[0] is requested (no early exit before EOF!).
		withTrailingGarbage := append(bytes.Clone(wire), 0x0a, 0x7f, 0x01)
		if _, err := ExtractSelectedTxHashesWithHeader(context.Background(), withTrailingGarbage, []uint64{0}); err == nil {
			t.Fatal("expected error for trailing malformed bytes after wanted tx[0]")
		}
		if _, err := ExtractSelectedTxHashes(context.Background(), withTrailingGarbage, []uint64{0}); err == nil {
			t.Fatal("ExtractSelectedTxHashes expected error for trailing malformed bytes")
		}

		// Duplicate BlockHeader falls back cleanly to ExtractBlockWireIdentityWithTimestamp.
		dupHdrWire := append(bytes.Clone(wire), headerWithNum(9999)...)
		wantDupNum, wantDupTs, wantDupHash, wantDupTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), dupHdrWire, nil)
		if err != nil {
			t.Fatal(err)
		}
		gotDup, err := ExtractSelectedTxHashesWithHeader(context.Background(), dupHdrWire, []uint64{0})
		if err != nil || gotDup.BlockNum != wantDupNum || gotDup.Timestamp != wantDupTs || gotDup.BlockHash != wantDupHash || gotDup.TxHashes[0] != wantDupTxs[0] {
			t.Fatalf("duplicate header parity mismatch: got=(%+v,%v) want=(%d,%d,%x,%x)", gotDup, err, wantDupNum, wantDupTs, wantDupHash, wantDupTxs[0])
		}

		// Missing BlockHeader (tx-only wire) falls back to exact ExtractBlockWireIdentityWithTimestamp parity.
		txOnlyWire := hashWireBlock(hashWireVarint(14, 42))
		wantNoHdrNum, wantNoHdrTs, wantNoHdrHash, wantNoHdrTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), txOnlyWire, nil)
		if err != nil {
			t.Fatal(err)
		}
		gotNoHdr, err := ExtractSelectedTxHashesWithHeader(context.Background(), txOnlyWire, []uint64{0})
		if err != nil || gotNoHdr.BlockNum != wantNoHdrNum || gotNoHdr.Timestamp != wantNoHdrTs || gotNoHdr.BlockHash != wantNoHdrHash || gotNoHdr.TxHashes[0] != wantNoHdrTxs[0] {
			t.Fatalf("missing header parity mismatch: got=(%+v,%v) want=(%d,%d,%x,%x)", gotNoHdr, err, wantNoHdrNum, wantNoHdrTs, wantNoHdrHash, wantNoHdrTxs[0])
		}

		// Non-canonical BlockHeader with out-of-order + nonminimal unknown fields.
		nonMinHdrBytes, _ := hex.DecodeString("0a093805f80101f0018200")
		nonCanonHdrBlock := append(hashWireBlock(hashWireVarint(14, 7)), hashWireBytes(2, nonMinHdrBytes)...)
		wantNCNum, wantNCTs, wantNCHash, wantNCTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), nonCanonHdrBlock, nil)
		if err != nil {
			t.Fatal(err)
		}
		gotNC, err := ExtractSelectedTxHashesWithHeader(context.Background(), nonCanonHdrBlock, []uint64{0})
		if err != nil || gotNC.BlockNum != wantNCNum || gotNC.Timestamp != wantNCTs || gotNC.BlockHash != wantNCHash || gotNC.TxHashes[0] != wantNCTxs[0] {
			t.Fatalf("non-canonical header parity mismatch: got=(%+v,%v) want=(%d,%d,%x,%x)", gotNC, err, wantNCNum, wantNCTs, wantNCHash, wantNCTxs[0])
		}

		// P2-03: Valid tx 0 + tx 1 with valid outer length but malformed nested
		// Transaction wire payload MUST fail closed even when requesting ONLY tx 0!
		validTx0 := hashWireBytes(1, append(hashWireBytes(1, []byte{1, 2}), hashWireVarint(14, 11)...))
		malformedNestedTx1 := []byte{0x0a, 0xff} // truncated length-delimited raw_data inside valid outer tx bytes
		blockWithBadTx1 := append(hashWireBytes(1, validTx0), hashWireBytes(1, malformedNestedTx1)...)
		blockWithBadTx1 = append(blockWithBadTx1, headerWithNum(555)...)
		if _, _, _, err := ExtractBlockWireIdentity(context.Background(), blockWithBadTx1, nil); err == nil {
			t.Fatal("sanity check: ExtractBlockWireIdentity must reject malformed nested tx 1")
		}
		if _, err := ExtractSelectedTxHashesWithHeader(context.Background(), blockWithBadTx1, []uint64{0}); err == nil {
			t.Fatal("P2-03: ExtractSelectedTxHashesWithHeader accepted malformed nested tx 1 when requesting tx 0")
		}
		if _, err := ExtractSelectedTxHashes(context.Background(), blockWithBadTx1, []uint64{0}); err == nil {
			t.Fatal("P2-03: ExtractSelectedTxHashes accepted malformed nested tx 1 when requesting tx 0")
		}
	})

	t.Run("timestamp_parity_canonical_and_non_canonical", func(t *testing.T) {
		for _, ts := range []int64{0, 1, 1735000000123, 1789442155000} {
			block := blockDecodeReserveTestBlock(4)
			block.Proto().BlockHeader.RawData.ProtoReflect().SetUnknown(nil)
			block.Proto().BlockHeader.RawData.Timestamp = ts
			wire, err := block.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			wantNum, wantTs, wantHash, wantTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), wire, nil)
			if err != nil {
				t.Fatal(err)
			}
			if wantTs != ts {
				t.Fatalf("ExtractBlockWireIdentityWithTimestamp ts=%d want=%d", wantTs, ts)
			}
			got, err := ExtractSelectedTxHashesWithHeader(context.Background(), wire, []uint64{1, 3})
			if err != nil {
				t.Fatalf("ExtractSelectedTxHashesWithHeader(canonical ts=%d): %v", ts, err)
			}
			if got.BlockNum != wantNum || got.Timestamp != ts || got.BlockHash != wantHash || got.TxHashes[1] != wantTxs[1] || got.TxHashes[3] != wantTxs[3] {
				t.Fatalf("canonical ts=%d mismatch: got=%+v want=(%d,%d,%x)", ts, got, wantNum, ts, wantHash)
			}

			// Non-canonical block with unknown fields in BlockHeader.RawData forcing fallback decode.
			nonCanon := blockDecodeReserveTestBlock(4)
			nonCanon.Proto().BlockHeader.RawData.Timestamp = ts
			nonCanonWire, err := nonCanon.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			wantNCNum, wantNCTs, wantNCHash, wantNCTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), nonCanonWire, nil)
			if err != nil {
				t.Fatal(err)
			}
			gotNC, err := ExtractSelectedTxHashesWithHeader(context.Background(), nonCanonWire, []uint64{0, 2})
			if err != nil {
				t.Fatalf("ExtractSelectedTxHashesWithHeader(non-canonical ts=%d): %v", ts, err)
			}
			if gotNC.BlockNum != wantNCNum || gotNC.Timestamp != wantNCTs || gotNC.Timestamp != ts || gotNC.BlockHash != wantNCHash || gotNC.TxHashes[0] != wantNCTxs[0] || gotNC.TxHashes[2] != wantNCTxs[2] {
				t.Fatalf("non-canonical ts=%d mismatch: got=%+v want=(%d,%d,%x)", ts, gotNC, wantNCNum, wantNCTs, wantNCHash)
			}
		}

		// Canonical header-before-txs (triggers fallback canonical wire scan path).
		headerWithNumAndTs := func(num uint64, ts int64) []byte {
			raw := append(hashWireVarint(1, uint64(ts)), hashWireVarint(7, num)...)
			return hashWireBytes(2, hashWireBytes(1, raw))
		}
		headerFirst := headerWithNumAndTs(77777, 1765432109876)
		for i := uint64(0); i < 3; i++ {
			txBytes := hashWireBytes(1, append(hashWireBytes(1, []byte{byte(i + 1)}), hashWireVarint(14, 200+i)...))
			headerFirst = append(headerFirst, hashWireBytes(1, txBytes)...)
		}
		wantNum, wantTs, wantHash, wantTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), headerFirst, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ExtractSelectedTxHashesWithHeader(context.Background(), headerFirst, []uint64{0, 2})
		if err != nil {
			t.Fatalf("ExtractSelectedTxHashesWithHeader(headerFirst): %v", err)
		}
		if got.BlockNum != wantNum || got.Timestamp != 1765432109876 || got.Timestamp != wantTs || got.BlockHash != wantHash || got.TxHashes[0] != wantTxs[0] || got.TxHashes[2] != wantTxs[2] {
			t.Fatalf("headerFirst ts mismatch: got=%+v want=(%d,%d,%x)", got, wantNum, wantTs, wantHash)
		}

		// Empty wire bytes return zero identity cleanly.
		gotEmpty, err := ExtractSelectedTxHashesWithHeader(context.Background(), nil, nil)
		if err != nil || gotEmpty.BlockNum != 0 || gotEmpty.Timestamp != 0 || gotEmpty.BlockHash != (common.Hash{}) || len(gotEmpty.TxHashes) != 0 {
			t.Fatalf("empty wire got=(%+v,%v), want zero identity", gotEmpty, err)
		}
	})

	t.Run("fallback_selective_hashing_only_requested_ordinals", func(t *testing.T) {
		// Construct a 5-tx header-before-txs block whose payload also triggers
		// the non-canonical UnmarshalBlockBorrowed fallback, and verify:
		// 1. 100% parity with ExtractBlockWireIdentityWithTimestamp.
		// 2. Fallback ONLY calls CanonicalJavaTransactionHash for requested ordinals!
		nonMinTx := func(ts uint64) []byte {
			// Non-minimal varint in field 14 (timestamp) forces fallback decode.
			raw := protowire.AppendTag(nil, 14, protowire.VarintType)
			raw = append(raw, byte(ts&0x7f)|0x80, byte((ts>>7)&0x7f)|0x80, 0x00)
			return hashWireBytes(1, raw)
		}
		headerBeforeTxs := headerWithNum(12345)
		for i := uint64(0); i < 5; i++ {
			headerBeforeTxs = append(headerBeforeTxs, hashWireBytes(1, nonMinTx(10+i))...)
		}
		wantNum, wantTs, wantHash, wantTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), headerBeforeTxs, nil)
		if err != nil {
			t.Fatalf("ExtractBlockWireIdentityWithTimestamp: %v", err)
		}

		var hashedOrdinals []int
		prevHook := testOnFallbackTxHash
		testOnFallbackTxHash = func(i int) {
			hashedOrdinals = append(hashedOrdinals, i)
		}
		defer func() { testOnFallbackTxHash = prevHook }()

		got, err := ExtractSelectedTxHashesWithHeader(context.Background(), headerBeforeTxs, []uint64{1, 3})
		if err != nil {
			t.Fatalf("ExtractSelectedTxHashesWithHeader: %v", err)
		}
		if got.BlockNum != wantNum || got.Timestamp != wantTs || got.BlockHash != wantHash {
			t.Fatalf("header mismatch: got=(%d,%d,%x) want=(%d,%d,%x)", got.BlockNum, got.Timestamp, got.BlockHash, wantNum, wantTs, wantHash)
		}
		if len(got.TxHashes) != 2 || got.TxHashes[1] != wantTxs[1] || got.TxHashes[3] != wantTxs[3] {
			t.Fatalf("tx hashes mismatch: got=%v want[1]=%x want[3]=%x", got.TxHashes, wantTxs[1], wantTxs[3])
		}
		if len(hashedOrdinals) != 2 || hashedOrdinals[0] != 1 || hashedOrdinals[1] != 3 {
			t.Fatalf("fallback hashed ordinals = %v, want ONLY [1 3]", hashedOrdinals)
		}

		// Also verify header-before-txs with canonical inner txs matches parity!
		canonHeaderFirst := headerWithNum(12346)
		for i := uint64(0); i < 5; i++ {
			txBytes := hashWireBytes(1, append(hashWireBytes(1, []byte{byte(i + 1)}), hashWireVarint(14, 100+i)...))
			canonHeaderFirst = append(canonHeaderFirst, hashWireBytes(1, txBytes)...)
		}
		wantCNum, wantCTs, wantCHash, wantCTxs, err := ExtractBlockWireIdentityWithTimestamp(context.Background(), canonHeaderFirst, nil)
		if err != nil {
			t.Fatalf("ExtractBlockWireIdentityWithTimestamp(canonHeaderFirst): %v", err)
		}
		hashedOrdinals = nil
		gotC, err := ExtractSelectedTxHashesWithHeader(context.Background(), canonHeaderFirst, []uint64{2, 4})
		if err != nil {
			t.Fatalf("ExtractSelectedTxHashesWithHeader(canonHeaderFirst): %v", err)
		}
		if gotC.BlockNum != wantCNum || gotC.Timestamp != wantCTs || gotC.BlockHash != wantCHash || len(gotC.TxHashes) != 2 || gotC.TxHashes[2] != wantCTxs[2] || gotC.TxHashes[4] != wantCTxs[4] {
			t.Fatalf("canonHeaderFirst mismatch: got=%+v want=(%d,%d,%x)", gotC, wantCNum, wantCTs, wantCHash)
		}
		if len(hashedOrdinals) != 2 || hashedOrdinals[0] != 2 || hashedOrdinals[1] != 4 {
			// If canonicalBlockWire treated header-before-txs as canonical, 0 fallback hashes is also valid;
			// if it fell back, ONLY [2, 4] may be hashed!
			if len(hashedOrdinals) != 0 {
				t.Fatalf("canonHeaderFirst fallback hashed ordinals = %v, want [] or [2 4]", hashedOrdinals)
			}
		}
	})
}

func TestFastUnknownFieldsLayoutMatchesProtoSchema(t *testing.T) {
	if !fastUnknownFieldsLayoutOK {
		t.Fatal("fastUnknownFieldsLayoutOK is false: proto schema diverged from concrete unknown-field walkers")
	}
}

func TestConcreteUnknownFieldsParityAllNestingLevels(t *testing.T) {
	unk := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 7)

	makeCleanBlock := func() *corepb.Block {
		return &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Timestamp:      1700000000,
					Number:         12345,
					ParentHash:     bytes.Repeat([]byte{0x11}, 32),
					WitnessAddress: bytes.Repeat([]byte{0x41}, 21),
				},
				WitnessSignature: bytes.Repeat([]byte{0x22}, 65),
				PqAuthSig: &corepb.PQAuthSig{
					PublicKey: []byte{1, 2, 3},
					Signature: []byte{4, 5, 6},
				},
			},
			Transactions: []*corepb.Transaction{
				nil,
				{
					RawData: &corepb.TransactionRaw{
						RefBlockBytes: []byte{0x01, 0x02},
						RefBlockHash:  bytes.Repeat([]byte{0x33}, 8),
						Expiration:    1700001000,
						Timestamp:     1700000000,
						Auths: []*corepb.Authority{
							nil,
							{
								Account: &corepb.AccountId{
									Name:    []byte("owner"),
									Address: bytes.Repeat([]byte{0x41}, 21),
								},
								PermissionName: []byte("active"),
							},
						},
						Contract: []*corepb.Transaction_Contract{
							nil,
							{
								Type: corepb.Transaction_Contract_TriggerSmartContract,
								Parameter: &anypb.Any{
									TypeUrl: "type.googleapis.com/protocol.TriggerSmartContract",
									Value:   []byte{0x0a, 0x01, 0x02},
								},
							},
						},
					},
					Signature: [][]byte{bytes.Repeat([]byte{0x44}, 65)},
					Ret: []*corepb.Transaction_Result{
						nil,
						{
							Ret:         corepb.Transaction_Result_SUCESS,
							ContractRet: corepb.Transaction_Result_SUCCESS,
							OrderDetails: []*corepb.MarketOrderDetail{
								nil,
								{MakerOrderId: []byte{1}, TakerOrderId: []byte{2}},
							},
							CancelUnfreezeV2Amount: map[string]int64{"BANDWIDTH": 100},
						},
					},
					PqAuthSig: []*corepb.PQAuthSig{
						nil,
						{PublicKey: []byte{7}, Signature: []byte{8}},
					},
				},
			},
		}
	}

	assertParity := func(t *testing.T, name string, blk *corepb.Block, want bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			generic := protoHasUnknownFields(blk.ProtoReflect())
			if generic != want {
				t.Fatalf("generic protoHasUnknownFields(block) = %v, want %v", generic, want)
			}
			if got := blockHasUnknownFields(blk); got != generic {
				t.Fatalf("blockHasUnknownFields = %v, generic = %v", got, generic)
			}
			if got := ProtoHasUnknownFields(blk.ProtoReflect()); got != generic {
				t.Fatalf("ProtoHasUnknownFields(block) = %v, generic = %v", got, generic)
			}
			if blk.BlockHeader != nil {
				gHdr := protoHasUnknownFields(blk.BlockHeader.ProtoReflect())
				if got := blockHeaderHasUnknownFields(blk.BlockHeader); got != gHdr {
					t.Fatalf("blockHeaderHasUnknownFields = %v, generic = %v", got, gHdr)
				}
				if got := ProtoHasUnknownFields(blk.BlockHeader.ProtoReflect()); got != gHdr {
					t.Fatalf("ProtoHasUnknownFields(header) = %v, generic = %v", got, gHdr)
				}
				if blk.BlockHeader.RawData != nil {
					gHdrRaw := protoHasUnknownFields(blk.BlockHeader.RawData.ProtoReflect())
					if got := blockHeaderRawHasUnknownFields(blk.BlockHeader.RawData); got != gHdrRaw {
						t.Fatalf("blockHeaderRawHasUnknownFields = %v, generic = %v", got, gHdrRaw)
					}
					if got := ProtoHasUnknownFields(blk.BlockHeader.RawData.ProtoReflect()); got != gHdrRaw {
						t.Fatalf("ProtoHasUnknownFields(headerRaw) = %v, generic = %v", got, gHdrRaw)
					}
				}
			}
			for _, tx := range blk.Transactions {
				if tx == nil {
					continue
				}
				gTx := protoHasUnknownFields(tx.ProtoReflect())
				if got := transactionHasUnknownFields(tx); got != gTx {
					t.Fatalf("transactionHasUnknownFields = %v, generic = %v", got, gTx)
				}
				if got := ProtoHasUnknownFields(tx.ProtoReflect()); got != gTx {
					t.Fatalf("ProtoHasUnknownFields(tx) = %v, generic = %v", got, gTx)
				}
				if tx.RawData != nil {
					gTxRaw := protoHasUnknownFields(tx.RawData.ProtoReflect())
					if got := transactionRawHasUnknownFields(tx.RawData); got != gTxRaw {
						t.Fatalf("transactionRawHasUnknownFields = %v, generic = %v", got, gTxRaw)
					}
					if got := ProtoHasUnknownFields(tx.RawData.ProtoReflect()); got != gTxRaw {
						t.Fatalf("ProtoHasUnknownFields(txRaw) = %v, generic = %v", got, gTxRaw)
					}
				}
			}
		})
	}

	assertParity(t, "clean", makeCleanBlock(), false)

	injections := []struct {
		name   string
		mutate func(*corepb.Block)
	}{
		{"block", func(b *corepb.Block) { b.ProtoReflect().SetUnknown(unk) }},
		{"block_header", func(b *corepb.Block) { b.BlockHeader.ProtoReflect().SetUnknown(unk) }},
		{"block_header_raw", func(b *corepb.Block) { b.BlockHeader.RawData.ProtoReflect().SetUnknown(unk) }},
		{"block_header_pq", func(b *corepb.Block) { b.BlockHeader.PqAuthSig.ProtoReflect().SetUnknown(unk) }},
		{"tx", func(b *corepb.Block) { b.Transactions[1].ProtoReflect().SetUnknown(unk) }},
		{"tx_raw", func(b *corepb.Block) { b.Transactions[1].RawData.ProtoReflect().SetUnknown(unk) }},
		{"tx_raw_auth", func(b *corepb.Block) { b.Transactions[1].RawData.Auths[1].ProtoReflect().SetUnknown(unk) }},
		{"tx_raw_auth_account", func(b *corepb.Block) { b.Transactions[1].RawData.Auths[1].Account.ProtoReflect().SetUnknown(unk) }},
		{"tx_raw_contract", func(b *corepb.Block) { b.Transactions[1].RawData.Contract[1].ProtoReflect().SetUnknown(unk) }},
		{"tx_raw_contract_any", func(b *corepb.Block) { b.Transactions[1].RawData.Contract[1].Parameter.ProtoReflect().SetUnknown(unk) }},
		{"tx_ret", func(b *corepb.Block) { b.Transactions[1].Ret[1].ProtoReflect().SetUnknown(unk) }},
		{"tx_ret_order_detail", func(b *corepb.Block) { b.Transactions[1].Ret[1].OrderDetails[1].ProtoReflect().SetUnknown(unk) }},
		{"tx_pq", func(b *corepb.Block) { b.Transactions[1].PqAuthSig[1].ProtoReflect().SetUnknown(unk) }},
	}
	for _, inj := range injections {
		b := makeCleanBlock()
		inj.mutate(b)
		assertParity(t, "unknown_in_"+inj.name, b, true)
	}

	// Verify 0 heap allocations on standard clean block/tx graphs.
	clean := makeCleanBlock()
	cleanTx := clean.Transactions[1]
	allocs := testing.AllocsPerRun(200, func() {
		if blockHasUnknownFields(clean) ||
			blockHeaderHasUnknownFields(clean.BlockHeader) ||
			blockHeaderRawHasUnknownFields(clean.BlockHeader.RawData) ||
			transactionHasUnknownFields(cleanTx) ||
			transactionRawHasUnknownFields(cleanTx.RawData) ||
			ProtoHasUnknownFields(cleanTx.ProtoReflect()) ||
			ProtoHasUnknownFields(cleanTx.RawData.ProtoReflect()) ||
			ProtoHasUnknownFields(clean.ProtoReflect()) {
			t.Fatal("unexpected unknown field")
		}
	})
	if allocs != 0 {
		t.Fatalf("concrete unknown-field walkers allocated %v allocs/op, want 0", allocs)
	}
}

func BenchmarkTransactionHasUnknownFields(b *testing.B) {
	tx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			RefBlockBytes: []byte{0x01, 0x02},
			RefBlockHash:  bytes.Repeat([]byte{0x33}, 8),
			Expiration:    1700001000,
			Timestamp:     1700000000,
			Contract: []*corepb.Transaction_Contract{
				{
					Type: corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: &anypb.Any{
						TypeUrl: "type.googleapis.com/protocol.TriggerSmartContract",
						Value:   bytes.Repeat([]byte{0xaa}, 68),
					},
				},
			},
			FeeLimit: 100_000_000,
		},
		Signature: [][]byte{bytes.Repeat([]byte{0x44}, 65)},
		Ret:       []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
	}
	b.Run("ConcreteFastPath", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if transactionHasUnknownFields(tx) {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("GenericReflect", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if protoHasUnknownFields(tx.ProtoReflect()) {
				b.Fatal("unexpected")
			}
		}
	})
}
