package net

import (
	"bytes"
	stdnet "net"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestProtoFilterRejectsUnknownFieldsWhenEnabledAndSanitizesBlock(t *testing.T) {
	// 1) Sanitize strips unknown fields and truncates overlong WitnessSignature (>65B).
	blk := stubBlock(1, tcommon.Hash{})
	pb := blk.Proto()
	pb.BlockHeader.WitnessSignature = make([]byte, 90)
	pb.BlockHeader.WitnessSignature[0] = 0xAB
	rawBlk, err := proto.Marshal(pb)
	if err != nil {
		t.Fatal(err)
	}
	var extra []byte
	extra = protowire.AppendTag(extra, 99, protowire.VarintType)
	extra = protowire.AppendVarint(extra, 12345)
	withUnknown := append(rawBlk, extra...)

	var decoded corepb.Block
	if err := proto.Unmarshal(withUnknown, &decoded); err != nil {
		t.Fatal(err)
	}
	if !messageHasUnknownFields(decoded.ProtoReflect()) {
		t.Fatal("expected decoded block to carry unknown field 99")
	}
	if !sanitizeBlockPB(&decoded) {
		t.Fatal("expected sanitizeBlockPB to report modifications")
	}
	if messageHasUnknownFields(decoded.ProtoReflect()) {
		t.Fatal("expected sanitizeBlockPB to clear unknown fields")
	}
	if gotLen := len(decoded.BlockHeader.WitnessSignature); gotLen != blockWitnessSigLength {
		t.Fatalf("WitnessSignature len after sanitize = %d, want %d", gotLen, blockWitnessSigLength)
	}

	// 2) AllowProtoFilterNum=1 disconnects peer sending unknown protobuf fields.
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_proto_filter_num", 1)
	bc.SetDynPropsCacheForTest(dp)

	h := NewTronHandler(bc, txpool.New(), nil)
	c1, c2 := stdnet.Pipe()
	peer := p2p.NewPeer(c1, "filter-peer", false, h)
	peer.Start()
	defer peer.Stop()
	defer c2.Close()

	tx := makeSignedTransferTx(time.Now().UnixMilli())
	rawTx, _ := proto.Marshal(&corepb.Transactions{Transactions: []*corepb.Transaction{tx.Proto()}})
	rawTxWithUnknown := append(rawTx, extra...)
	h.handleTrxs(peer, rawTxWithUnknown)

	code, payload, ok := readAppFrameFromPipe(t, c2)
	if !ok || code != p2p.MsgDisconnect {
		t.Fatalf("expected MsgDisconnect on unknown proto fields with allow_proto_filter_num=1, ok=%v code=%#x", ok, code)
	}
	var dm corepb.DisconnectMessage
	if err := proto.Unmarshal(payload, &dm); err != nil || dm.Reason != corepb.ReasonCode_BAD_PROTOCOL {
		t.Fatalf("disconnect reason = %v err = %v, want BAD_PROTOCOL", dm.Reason, err)
	}

	// 3) precheckTrxsRaw rejects >1000 transactions.
	var overCap []byte
	for range maxTrxFetchPerPeer + 1 {
		overCap = protowire.AppendTag(overCap, 1, protowire.BytesType)
		overCap = protowire.AppendBytes(overCap, []byte{0x08, 0x01})
	}
	if err := precheckTrxsRaw(overCap); err == nil {
		t.Fatal("expected precheckTrxsRaw to reject >1000 transaction entries")
	}
}

func TestProtoFilterPrePQPQAuthSigInnerContractAndSyncValidation(t *testing.T) {
	bc := makeTestChain(t)
	dp := bc.DynProps()
	dp.Set("allow_proto_filter_num", 1)
	bc.SetDynPropsCacheForTest(dp)

	ss := NewSyncService(bc, nil)

	// 1) Pre-PQ PQAuthSig must be rejected when allow_proto_filter_num=1 and AllowPQSignatures()=false.
	tx := makeSignedTransferTx(time.Now().UnixMilli())
	pqTxPB := proto.Clone(tx.Proto()).(*corepb.Transaction)
	validParam, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: bytes.Repeat([]byte{0x41}, 21),
		ToAddress:    bytes.Repeat([]byte{0x42}, 21),
		Amount:       1,
	})
	if err != nil {
		t.Fatal(err)
	}
	pqTxPB.RawData.Contract[0].Parameter = validParam
	pqTxPB.PqAuthSig = []*corepb.PQAuthSig{{Signature: []byte{0x01}}}
	pqTxRaw, err := proto.Marshal(pqTxPB)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkProtoFilterTx(bc, pqTxRaw, pqTxPB); err == nil {
		t.Fatal("expected checkProtoFilterTx to reject pre-PQ PQAuthSig")
	}
	trxsPB := &corepb.Transactions{Transactions: []*corepb.Transaction{pqTxPB}}
	trxsRaw, _ := proto.Marshal(trxsPB)
	if err := checkProtoFilterTrxs(bc, trxsRaw, trxsPB); err == nil {
		t.Fatal("expected checkProtoFilterTrxs to reject pre-PQ PQAuthSig")
	}
	blkWithPQHeader := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData:   &corepb.BlockHeaderRaw{Number: 1, Timestamp: 1000},
			PqAuthSig: &corepb.PQAuthSig{Signature: []byte{0x01}},
		},
	}
	blkWithPQRaw, _ := proto.Marshal(blkWithPQHeader)
	if err := checkProtoFilterBlock(bc, blkWithPQRaw, blkWithPQHeader); err == nil {
		t.Fatal("expected checkProtoFilterBlock to reject pre-PQ BlockHeader.PqAuthSig")
	}

	// Enabling PQ signatures permits PQAuthSig.
	dp.SetAllowFnDsa512(true)
	bc.SetDynPropsCacheForTest(dp)
	if err := checkProtoFilterTx(bc, pqTxRaw, pqTxPB); err != nil {
		t.Fatalf("expected checkProtoFilterTx to accept PQAuthSig once PQ active: %v", err)
	}
	dp.SetAllowFnDsa512(false)
	bc.SetDynPropsCacheForTest(dp)

	// 2) Non-canonical outer wire length (explicit proto3 zero scalar in HeaderRaw) must fail.
	nonCanonRawHeader := protowire.AppendTag(nil, 10, protowire.VarintType) // version = 0
	nonCanonRawHeader = protowire.AppendVarint(nonCanonRawHeader, 0)
	nonCanonHeader := protowire.AppendTag(nil, 1, protowire.BytesType)
	nonCanonHeader = protowire.AppendBytes(nonCanonHeader, nonCanonRawHeader)
	nonCanonBlkWire := protowire.AppendTag(nil, 2, protowire.BytesType)
	nonCanonBlkWire = protowire.AppendBytes(nonCanonBlkWire, nonCanonHeader)
	var nonCanonPB corepb.Block
	if err := proto.Unmarshal(nonCanonBlkWire, &nonCanonPB); err != nil {
		t.Fatal(err)
	}
	if err := checkProtoFilterBlock(bc, nonCanonBlkWire, &nonCanonPB); err == nil {
		t.Fatal("expected non-canonical outer wire length (explicit zero scalar) to fail ProtoFilter")
	}

	// 3) Inner Any contract unknown field & TypeUrl mismatch fail, while explicit default scalar inside Any.Value passes.
	tcBytes, _ := proto.Marshal(&contractpb.TransferContract{
		OwnerAddress: bytes.Repeat([]byte{0x41}, 21),
		ToAddress:    bytes.Repeat([]byte{0x42}, 21),
		Amount:       100,
	})
	unknownInnerBytes := append([]byte(nil), tcBytes...)
	unknownInnerBytes = protowire.AppendTag(unknownInnerBytes, 99, protowire.VarintType)
	unknownInnerBytes = protowire.AppendVarint(unknownInnerBytes, 1)
	unknownInnerTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TransferContract",
					Value:   unknownInnerBytes,
				},
			}},
		},
	}
	unknownInnerRaw, _ := proto.Marshal(unknownInnerTx)
	if err := checkProtoFilterTx(bc, unknownInnerRaw, unknownInnerTx); err == nil {
		t.Fatal("expected unknown field inside Any contract to fail ProtoFilter")
	}

	wrongAny, _ := anypb.New(&contractpb.VoteWitnessContract{})
	mismatchTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: wrongAny,
			}},
		},
	}
	mismatchRaw, _ := proto.Marshal(mismatchTx)
	if err := checkProtoFilterTx(bc, mismatchRaw, mismatchTx); err == nil {
		t.Fatal("expected TypeUrl mismatch against contract.Type to fail ProtoFilter")
	}

	// Explicit default Amount=0 inside Any.Value must be ACCEPTED (Java unpack canonicalizes known fields).
	explicitZeroAnyBytes := append([]byte(nil), tcBytes...)
	explicitZeroAnyBytes = protowire.AppendTag(explicitZeroAnyBytes, 3, protowire.VarintType)
	explicitZeroAnyBytes = protowire.AppendVarint(explicitZeroAnyBytes, 0)
	explicitZeroTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type: corepb.Transaction_Contract_TransferContract,
				Parameter: &anypb.Any{
					TypeUrl: "type.googleapis.com/protocol.TransferContract",
					Value:   explicitZeroAnyBytes,
				},
			}},
		},
	}
	explicitZeroRaw, _ := proto.Marshal(explicitZeroTx)
	if err := checkProtoFilterTx(bc, explicitZeroRaw, explicitZeroTx); err != nil {
		t.Fatalf("expected explicit default scalar inside Any.Value to pass (matching java-tron): %v", err)
	}

	// 4) Sync DecodeBufferedBatchWithValidator enforces ProtoFilter only when active and preserves tx unknowns on sanitize.
	blkWithTxUnknown := &corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     1,
				Timestamp:  1000,
				ParentHash: bc.GetBlockByNumber(0).Hash().Bytes(),
			},
			WitnessSignature: make([]byte, 75),
		},
		Transactions: []*corepb.Transaction{proto.Clone(tx.Proto()).(*corepb.Transaction)},
	}
	extra := protowire.AppendTag(nil, 99, protowire.VarintType)
	extra = protowire.AppendVarint(extra, 42)
	blkWithTxUnknown.ProtoReflect().SetUnknown(extra)
	blkWithTxUnknown.Transactions[0].ProtoReflect().SetUnknown(extra)
	blkWithTxUnknownRaw, _ := proto.Marshal(blkWithTxUnknown)
	blkWrapped, err := types.UnmarshalBlock(blkWithTxUnknownRaw)
	if err != nil {
		t.Fatal(err)
	}

	batch := syncdl.BufferedBatch{
		Buffered: []syncdl.BufferedBlock{{
			Raw:  blkWithTxUnknownRaw,
			Num:  blkWrapped.Number(),
			Hash: blkWrapped.Hash(),
		}},
	}
	resEnabled := syncdl.DecodeBufferedBatchWithValidator(&batch, ss.syncBlockProtoValidator())
	if resEnabled.Err == nil {
		t.Fatal("expected sync DecodeBufferedBatchWithValidator to reject unknown fields when allow_proto_filter_num=1")
	}

	dp.Set("allow_proto_filter_num", 0)
	bc.SetDynPropsCacheForTest(dp)
	batch.Blocks = nil
	resDisabled := syncdl.DecodeBufferedBatchWithValidator(&batch, ss.syncBlockProtoValidator())
	if resDisabled.Err != nil || len(batch.Blocks) != 1 {
		t.Fatalf("expected sync decode pass when allow_proto_filter_num=0, err=%v len=%d", resDisabled.Err, len(batch.Blocks))
	}
	if len(batch.Blocks[0].Proto().ProtoReflect().GetUnknown()) != 0 {
		t.Fatal("expected sync decode Sanitize to strip Block unknown fields")
	}
	if len(batch.Blocks[0].Proto().GetBlockHeader().GetWitnessSignature()) != blockWitnessSigLength {
		t.Fatal("expected sync decode Sanitize to truncate oversized WitnessSignature")
	}
	if got := batch.Blocks[0].Proto().GetTransactions()[0].ProtoReflect().GetUnknown(); !bytes.Equal(got, extra) {
		t.Fatalf("expected sync decode Sanitize to preserve tx unknown fields, got %x", got)
	}
}
