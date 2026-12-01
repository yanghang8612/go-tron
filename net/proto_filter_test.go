package net

import (
	stdnet "net"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/p2p"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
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
