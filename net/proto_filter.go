package net

import (
	"fmt"

	"github.com/tronprotocol/go-tron/core"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	minTransactionSize    = 64
	maxAdvBlockTxCount    = maxAdvBlockSize / minTransactionSize
	maxTrxFetchPerPeer    = 1000
	blockWitnessSigLength = 65
)

// precheckBlockRaw enforces BlockMessage.precheck limits (size <= maxAdvBlockSize,
// valid top-level protobuf framing, and transaction count <= maxAdvBlockTxCount)
// prior to full protobuf materialization.
func precheckBlockRaw(payload []byte) error {
	if len(payload) > maxAdvBlockSize {
		return fmt.Errorf("adv block size %d exceeds max %d", len(payload), maxAdvBlockSize)
	}
	b := payload
	txCount := 0
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			txCount++
			if txCount > maxAdvBlockTxCount {
				return fmt.Errorf("block transaction count exceeds max %d", maxAdvBlockTxCount)
			}
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return protowire.ParseError(m)
		}
		b = b[m:]
	}
	return nil
}

// precheckTrxsRaw enforces TransactionsMessage.precheck limits (valid top-level
// protobuf framing and transaction count <= maxTrxFetchPerPeer).
func precheckTrxsRaw(payload []byte) error {
	b := payload
	txCount := 0
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			txCount++
			if txCount > maxTrxFetchPerPeer {
				return fmt.Errorf("transactions count exceeds max %d", maxTrxFetchPerPeer)
			}
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return protowire.ParseError(m)
		}
		b = b[m:]
	}
	return nil
}

func isProtoFilterEnabled(chain *core.BlockChain) bool {
	if chain == nil {
		return false
	}
	return chain.BufferedDPInt64("allow_proto_filter_num") == 1
}

// messageHasUnknownFields recursively checks whether m or any nested protobuf
// message carries unrecognised wire fields (matching CodedInputStream
// shouldDiscardUnknownFields + Message.compareBytes).
func messageHasUnknownFields(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() != protoreflect.MessageKind {
				return true
			}
			list := v.List()
			for i := 0; i < list.Len(); i++ {
				if messageHasUnknownFields(list.Get(i).Message()) {
					found = true
					return false
				}
			}
		case fd.IsMap():
			if fd.MapValue().Kind() != protoreflect.MessageKind {
				return true
			}
			v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
				if messageHasUnknownFields(mv.Message()) {
					found = true
					return false
				}
				return true
			})
			if found {
				return false
			}
		case fd.Kind() == protoreflect.MessageKind:
			if messageHasUnknownFields(v.Message()) {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

// sanitizeBlockPB strips unknown fields from Block, BlockHeader, and contained
// Transactions and truncates oversized WitnessSignature to 65 bytes, mirroring
// java-tron BlockCapsule.sanitize() / TransactionCapsule.sanitize().
func sanitizeBlockPB(pb *corepb.Block) bool {
	if pb == nil {
		return false
	}
	changed := false
	if len(pb.ProtoReflect().GetUnknown()) > 0 {
		pb.ProtoReflect().SetUnknown(nil)
		changed = true
	}
	if pb.BlockHeader != nil {
		if len(pb.BlockHeader.ProtoReflect().GetUnknown()) > 0 {
			pb.BlockHeader.ProtoReflect().SetUnknown(nil)
			changed = true
		}
		if len(pb.BlockHeader.WitnessSignature) > blockWitnessSigLength {
			sig := make([]byte, blockWitnessSigLength)
			copy(sig, pb.BlockHeader.WitnessSignature[:blockWitnessSigLength])
			pb.BlockHeader.WitnessSignature = sig
			changed = true
		}
	}
	for _, tx := range pb.Transactions {
		if tx != nil && len(tx.ProtoReflect().GetUnknown()) > 0 {
			tx.ProtoReflect().SetUnknown(nil)
			changed = true
		}
	}
	return changed
}
