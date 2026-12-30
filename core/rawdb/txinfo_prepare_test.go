package rawdb

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// This is the ef25 direct-freezer validation/codec composition. Keep it
// separate from PrepareAncientV2TransactionInfos as a behavior oracle.
func prepareAncientV2ReceiptReference(number uint64, txs []*types.Transaction, data, body []byte, external bool) ([]byte, error) {
	if len(data) == 0 {
		if number == 0 {
			if err := ValidateTransactionInfosForBlock(number, txs, nil, "chain freezer append"); err != nil {
				return nil, err
			}
		} else if len(txs) != 0 {
			return nil, fmt.Errorf("freezer: missing transaction info coverage for block %d with %d transactions", number, len(txs))
		}
	} else {
		var ret corepb.TransactionRet
		if err := proto.Unmarshal(data, &ret); err != nil {
			return nil, fmt.Errorf("freezer: decode tx infos for block %d: %w", number, err)
		}
		if ret.BlockNumber != 0 && ret.BlockNumber != int64(number) {
			return nil, fmt.Errorf("freezer: tx infos row %d contains block number %d", number, ret.BlockNumber)
		}
		if err := ValidateTransactionInfosForBlock(number, txs, ret.Transactioninfo, "chain freezer append"); err != nil {
			return nil, err
		}
	}
	if external {
		return CompactAncientV2RecordWithExternalLogs(ancientTxInfos, number, data, body)
	}
	return CompactAncientV2Record(ancientTxInfos, number, data, body)
}

func assertPreparedReceiptEquivalent(t *testing.T, want, got []byte, wantErr, gotErr error) {
	t.Helper()
	if fmt.Sprint(wantErr) != fmt.Sprint(gotErr) {
		t.Fatalf("errors changed: %v/%v", wantErr, gotErr)
	}
	if bytes.Equal(want, got) {
		return
	}
	a, ae := decodeTransactionRetStorage(want)
	b, be := decodeTransactionRetStorage(got)
	if ae != nil || be != nil || !a.externalLogs || !b.externalLogs || a.expectedLogCount != b.expectedLogCount {
		t.Fatalf("wire fallback or envelope integrity changed: %v/%v", ae, be)
	}
	var ar, br corepb.TransactionRet
	if err := proto.Unmarshal(a.payload, &ar); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(b.payload, &br); err != nil {
		t.Fatal(err)
	}
	// Protobuf maps have nondeterministic output order. Both envelopes must
	// authenticate and describe exactly the same message, including unknowns.
	if !proto.Equal(&ar, &br) {
		t.Fatal("decoded envelope changed")
	}
}

func TestPreparedReceiptPreservesMapsUnknownsAndFallback(t *testing.T) {
	block, hashes := testChainDBEventLogBlockWithTransactions(7, 1)
	body, err := block.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	for _, logs := range []int{0, 1, 1024} {
		for _, external := range []bool{false, true} {
			info := &corepb.TransactionInfo{Id: hashes[0][:], BlockNumber: 7, CancelUnfreezeV2Amount: map[string]int64{"ENERGY": 17, "BANDWIDTH": 21, "future": 29}}
			if logs != 0 {
				info.Log = []*corepb.TransactionInfo_Log{{Address: []byte{1}, Data: bytes.Repeat([]byte{3}, logs)}}
			}
			info.ProtoReflect().SetUnknown(receiptReuseBytesField(1000, []byte{4, 5, 6}))
			ret := &corepb.TransactionRet{BlockNumber: 7, Transactioninfo: []*corepb.TransactionInfo{info}}
			ret.ProtoReflect().SetUnknown(receiptReuseBytesField(1001, []byte{7, 8, 9}))
			data, err := proto.Marshal(ret)
			if err != nil {
				t.Fatal(err)
			}
			before := bytes.Clone(data)
			for i := 0; i < 16; i++ {
				want, we := prepareAncientV2ReceiptReference(7, block.Transactions(), data, body, external)
				got, ge := PrepareAncientV2TransactionInfos(7, block.Transactions(), data, body, external)
				assertPreparedReceiptEquivalent(t, want, got, we, ge)
				if !bytes.Equal(before, data) {
					t.Fatal("receipt source changed")
				}
			}
		}
	}
}

func FuzzPreparedReceiptMatchesReference(f *testing.F) {
	block, hashes := testChainDBEventLogBlockWithTransactions(7, 1)
	body, err := block.Marshal()
	if err != nil {
		f.Fatal(err)
	}
	data, err := proto.Marshal(&corepb.TransactionRet{BlockNumber: 7, Transactioninfo: []*corepb.TransactionInfo{{Id: hashes[0][:], BlockNumber: 7, Log: []*corepb.TransactionInfo_Log{{Address: []byte{1}, Data: bytes.Repeat([]byte{2}, 512)}}}}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(uint8(7), data, body, true)
	f.Add(uint8(0), []byte{}, body, true)
	f.Fuzz(func(t *testing.T, n uint8, data, body []byte, external bool) {
		if len(data)+len(body) > 128<<10 {
			t.Skip()
		}
		block, err := types.UnmarshalBlockBorrowed(body)
		if err != nil {
			t.Skip()
		}
		beforeData, beforeBody := bytes.Clone(data), bytes.Clone(body)
		want, we := prepareAncientV2ReceiptReference(uint64(n), block.Transactions(), data, body, external)
		got, ge := PrepareAncientV2TransactionInfos(uint64(n), block.Transactions(), data, body, external)
		assertPreparedReceiptEquivalent(t, want, got, we, ge)
		txs := block.Transactions()
		hashes := make([]common.Hash, len(txs))
		for i, tx := range txs {
			hashes[i] = tx.Hash()
		}
		gotH, geH := PrepareAncientV2TransactionInfosForHashes(uint64(n), hashes, data, body, external)
		assertPreparedReceiptEquivalent(t, want, gotH, we, geH)
		if !bytes.Equal(beforeData, data) || !bytes.Equal(beforeBody, body) {
			t.Fatal("source mutated")
		}
	})
}

func TestPreparedReceiptForHashesWireFastPathAndAllocs(t *testing.T) {
	block, hashes := testChainDBEventLogBlockWithTransactions(9, 4)
	body, err := block.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	// Compacted ID-less TransactionRet (the canonical live-sync storage shape).
	infos := make([]*corepb.TransactionInfo, len(hashes))
	for i := range hashes {
		infos[i] = &corepb.TransactionInfo{
			Fee:             int64(100 + i),
			ContractResult:  [][]byte{{0x01, 0x02}},
			ContractAddress: bytes.Repeat([]byte{byte(i + 1)}, 21),
			Receipt:         &corepb.ResourceReceipt{EnergyUsage: 500, Result: corepb.Transaction_Result_SUCCESS},
			Log:             []*corepb.TransactionInfo_Log{{Address: bytes.Repeat([]byte{0xaa}, 20), Topics: [][]byte{bytes.Repeat([]byte{0xbb}, 32)}, Data: []byte{1, 2, 3}}},
			Result:          corepb.TransactionInfo_SUCESS,
			AssetIssueID:    "1000001",
			InternalTransactions: []*corepb.InternalTransaction{{
				Hash:          hashes[i][:],
				CallerAddress: bytes.Repeat([]byte{0x11}, 21),
				CallValueInfo: []*corepb.InternalTransaction_CallValueInfo{{CallValue: 7, TokenId: "TRX"}},
				Rejected:      i%2 == 1,
				Extra:         "ok",
			}},
		}
	}
	compactData, err := proto.Marshal(&corepb.TransactionRet{BlockNumber: 9, BlockTimeStamp: 9000, Transactioninfo: infos})
	if err != nil {
		t.Fatal(err)
	}
	ok, hasID, hasLog := validateTransactionRetWireForHashes(9, hashes, compactData)
	if !ok || hasID || !hasLog {
		t.Fatalf("validateTransactionRetWireForHashes(compact) = ok:%t hasID:%t hasLog:%t, want true/false/true", ok, hasID, hasLog)
	}
	want, we := prepareAncientV2ReceiptReference(9, block.Transactions(), compactData, body, false)
	got, ge := PrepareAncientV2TransactionInfosForHashes(9, hashes, compactData, body, false)
	assertPreparedReceiptEquivalent(t, want, got, we, ge)

	allocs := testing.AllocsPerRun(50, func() {
		out, err := PrepareAncientV2TransactionInfosForHashes(9, hashes, compactData, body, false)
		if err != nil || len(out) != len(compactData) {
			t.Fatalf("unexpected fast path result: len=%d err=%v", len(out), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("compacted ID-less PrepareAncientV2TransactionInfosForHashes allocs = %v, want 0", allocs)
	}

	// Edge cases that must fall back cleanly and match reference oracle verbatim:
	// 1. Explicit empty Id tag (must still be stripped by CompactAncientV2Record).
	// 2. Populated matching Id (must still be stripped).
	// 3. Invalid UTF-8 in string field.
	// 4. Mismatched block number.
	// 5. Mismatched Id hash.
	// 6. Map field 29 (cancel_unfreezeV2_amount).
	withIDs := make([]*corepb.TransactionInfo, len(hashes))
	for i := range hashes {
		withIDs[i] = &corepb.TransactionInfo{Id: hashes[i][:], BlockNumber: 9, Fee: 10}
	}
	withIDData, err := proto.Marshal(&corepb.TransactionRet{BlockNumber: 9, Transactioninfo: withIDs})
	if err != nil {
		t.Fatal(err)
	}
	if ok, hasID, hasLog := validateTransactionRetWireForHashes(9, hashes, withIDData); !ok || !hasID || hasLog {
		t.Fatalf("validateTransactionRetWireForHashes(withID) = ok:%t hasID:%t hasLog:%t, want true/true/false", ok, hasID, hasLog)
	}
	badUTF8Info := &corepb.TransactionInfo{AssetIssueID: string([]byte{0xff, 0xfe})}
	badUTF8Data, err := proto.Marshal(&corepb.TransactionRet{BlockNumber: 9, Transactioninfo: []*corepb.TransactionInfo{badUTF8Info, {}, {}, {}}})
	if err == nil {
		// proto.Marshal rejects invalid UTF-8 on proto3 strings, so craft raw wire.
		_ = badUTF8Data
	}
	rawBadUTF8 := append([]byte{0x08, 0x09}, []byte{0x1a, 0x04, 0x72, 0x02, 0xff, 0xfe}...)
	rawEmptyID := []byte{0x08, 0x09, 0x1a, 0x02, 0x0a, 0x00, 0x1a, 0x00, 0x1a, 0x00, 0x1a, 0x00}
	wrongBlockData, _ := proto.Marshal(&corepb.TransactionRet{BlockNumber: 8, Transactioninfo: infos})
	wrongIDInfos := []*corepb.TransactionInfo{{Id: bytes.Repeat([]byte{0x99}, 32)}, {}, {}, {}}
	wrongIDData, _ := proto.Marshal(&corepb.TransactionRet{BlockNumber: 9, Transactioninfo: wrongIDInfos})
	mapInfos := []*corepb.TransactionInfo{{CancelUnfreezeV2Amount: map[string]int64{"ENERGY": 5}}, {}, {}, {}}
	mapData, _ := proto.Marshal(&corepb.TransactionRet{BlockNumber: 9, Transactioninfo: mapInfos})
	for name, tcData := range map[string][]byte{
		"with-ids":       withIDData,
		"empty-id-tag":   rawEmptyID,
		"invalid-utf8":   rawBadUTF8,
		"wrong-block":    wrongBlockData,
		"wrong-id":       wrongIDData,
		"map-field-29":   mapData,
		"truncated-wire": {0x1a, 0x05, 0x08},
	} {
		t.Run(name, func(t *testing.T) {
			want, we := prepareAncientV2ReceiptReference(9, block.Transactions(), tcData, body, false)
			got, ge := PrepareAncientV2TransactionInfosForHashes(9, hashes, tcData, body, false)
			assertPreparedReceiptEquivalent(t, want, got, we, ge)
		})
	}
}

func TestPrepareAncientV2TransactionInfosDecodedNonMutatingAndParity(t *testing.T) {
	block, hashes := testChainDBEventLogBlockWithTransactions(11, 3)
	body, err := block.Marshal()
	if err != nil {
		t.Fatal(err)
	}

	makeRet := func(withIDs, withLogs, withUnknown, withMap bool) *corepb.TransactionRet {
		infos := make([]*corepb.TransactionInfo, len(hashes))
		for i := range hashes {
			info := &corepb.TransactionInfo{
				Fee:             int64(200 + i),
				BlockNumber:     11,
				BlockTimeStamp:  11000,
				ContractResult:  [][]byte{{0xaa, byte(i)}},
				ContractAddress: bytes.Repeat([]byte{byte(i + 1)}, 21),
				Receipt:         &corepb.ResourceReceipt{EnergyUsage: 900, Result: corepb.Transaction_Result_SUCCESS},
				Result:          corepb.TransactionInfo_FAILED,
				ResMessage:      []byte("revert"),
				AssetIssueID:    "1000002",
				WithdrawAmount:  1,
				UnfreezeAmount:  2,
				InternalTransactions: []*corepb.InternalTransaction{{
					Hash:              bytes.Repeat([]byte{byte(i + 0x20)}, 32),
					CallerAddress:     bytes.Repeat([]byte{0x41}, 21),
					TransferToAddress: bytes.Repeat([]byte{0x42}, 21),
					CallValueInfo:     []*corepb.InternalTransaction_CallValueInfo{{CallValue: 12, TokenId: "1000002"}},
					Note:              []byte("call"),
					Rejected:          i%2 == 1,
					Extra:             "extra",
				}},
				ExchangeReceivedAmount:        3,
				ExchangeInjectAnotherAmount:   4,
				ExchangeWithdrawAnotherAmount: 5,
				ExchangeId:                    6,
				ShieldedTransactionFee:        7,
				OrderId:                       []byte{0x09},
				OrderDetails: []*corepb.MarketOrderDetail{{
					MakerOrderId:     []byte{0x10},
					TakerOrderId:     []byte{0x11},
					FillSellQuantity: 100,
					FillBuyQuantity:  200,
				}},
				PackingFee:           8,
				WithdrawExpireAmount: 9,
			}
			if withIDs {
				info.Id = bytes.Clone(hashes[i][:])
			}
			if withLogs {
				info.Log = []*corepb.TransactionInfo_Log{{
					Address: bytes.Repeat([]byte{0xee}, 20),
					Topics:  [][]byte{bytes.Repeat([]byte{0xdd}, 32)},
					Data:    bytes.Repeat([]byte{byte(i + 3)}, 128),
				}}
			}
			if withMap {
				info.CancelUnfreezeV2Amount = map[string]int64{"ENERGY": 13, "BANDWIDTH": 17}
			}
			if withUnknown && i == 0 {
				info.ProtoReflect().SetUnknown(receiptReuseBytesField(1000, []byte{4, 5, 6}))
			}
			infos[i] = info
		}
		ret := &corepb.TransactionRet{BlockNumber: 11, BlockTimeStamp: 11000, Transactioninfo: infos}
		if withUnknown {
			ret.ProtoReflect().SetUnknown(receiptReuseBytesField(1001, []byte{7, 8, 9}))
		}
		return ret
	}

	for _, tc := range []struct {
		name        string
		withIDs     bool
		withLogs    bool
		withUnknown bool
		withMap     bool
		externalize bool
	}{
		{name: "logless_no_id_external", externalize: true},
		{name: "logless_with_id_external", withIDs: true, externalize: true},
		{name: "logs_no_id_external", withLogs: true, externalize: true},
		{name: "logs_with_id_external", withIDs: true, withLogs: true, externalize: true},
		{name: "logs_with_id_non_external", withIDs: true, withLogs: true, externalize: false},
		{name: "logs_with_map_external", withIDs: true, withLogs: true, withMap: true, externalize: true},
		{name: "logs_with_unknown_external", withIDs: true, withLogs: true, withUnknown: true, externalize: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ret := makeRet(tc.withIDs, tc.withLogs, tc.withUnknown, tc.withMap)
			data, err := proto.Marshal(ret)
			if err != nil {
				t.Fatal(err)
			}
			var decoded corepb.TransactionRet
			if err := proto.Unmarshal(data, &decoded); err != nil {
				t.Fatal(err)
			}
			snapBefore := proto.Clone(&decoded).(*corepb.TransactionRet)

			want, we := prepareAncientV2ReceiptReference(11, block.Transactions(), data, body, tc.externalize)
			got, ge := PrepareAncientV2TransactionInfosDecoded(11, &decoded, hashes, data, body, tc.externalize)
			if !tc.withMap {
				if fmt.Sprint(we) != fmt.Sprint(ge) {
					t.Fatalf("errors changed: %v/%v", we, ge)
				}
				if !bytes.Equal(want, got) {
					t.Fatalf("map-free byte parity mismatch: len(want)=%d len(got)=%d", len(want), len(got))
				}
			} else {
				assertPreparedReceiptEquivalent(t, want, got, we, ge)
			}

			// Decoded message MUST remain untouched for caller's EventLog emission.
			if !proto.Equal(&decoded, snapBefore) {
				t.Fatal("PrepareAncientV2TransactionInfosDecoded mutated caller TransactionRet")
			}

			// Wire-only fast path for logless externalize must allocate 0 when ID-less.
			if !tc.withIDs && !tc.withLogs && !tc.withUnknown && !tc.withMap && tc.externalize {
				allocs := testing.AllocsPerRun(50, func() {
					out, err := PrepareAncientV2TransactionInfosForHashes(11, hashes, data, body, true)
					if err != nil || len(out) != len(data) {
						t.Fatalf("unexpected logless externalize fast path: len=%d err=%v", len(out), err)
					}
				})
				if allocs != 0 {
					t.Fatalf("logless externalize PrepareAncientV2TransactionInfosForHashes allocs = %v, want 0", allocs)
				}
			}
		})
	}
}
