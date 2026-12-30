package main

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

func TestVerifyCaptureHeadRejectsSameHeightReorg(t *testing.T) {
	block := &corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 42, Timestamp: 100}}}
	head := proto.Clone(block).(*corepb.Block)
	if err := verifyCaptureHead(block, head); err != nil {
		t.Fatal(err)
	}
	head.BlockHeader.RawData.Timestamp++
	if err := verifyCaptureHead(block, head); err == nil {
		t.Fatal("accepted replacement block at same height")
	}
	head.BlockHeader.RawData.Number++
	if err := verifyCaptureHead(block, head); err == nil {
		t.Fatal("accepted advanced head")
	}
}

func TestVerifyCaptureParentRejectsBrokenLink(t *testing.T) {
	parent := &corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 41}}}
	child := &corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 42, ParentHash: types.NewBlockFromPB(parent).Hash().Bytes()}}}
	if err := verifyCaptureParent(parent, child); err != nil {
		t.Fatal(err)
	}
	child.BlockHeader.RawData.ParentHash[31] ^= 1
	if err := verifyCaptureParent(parent, child); err == nil {
		t.Fatal("accepted child on a different fork")
	}
	child.BlockHeader.RawData.ParentHash = nil
	if err := verifyCaptureParent(parent, child); err == nil {
		t.Fatal("accepted missing parent hash")
	}
}
