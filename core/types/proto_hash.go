package types

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const maxPooledProtoHashBuffer = 1 << 20

var protoHashBufferPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 512)
		return &buf
	},
}

// hashProtoMessage hashes the canonical protobuf encoding while reusing the
// short-lived marshal destination. The encoded bytes are consumed before the
// buffer is returned and never escape this function. Oversized transactions
// are deliberately not retained by the process-wide pool.
func hashProtoMessage(message proto.Message) (common.Hash, error) {
	bufPtr := protoHashBufferPool.Get().(*[]byte)
	scratch := (*bufPtr)[:0]
	encoded, err := (proto.MarshalOptions{Deterministic: true}).MarshalAppend(scratch, message)
	if err != nil {
		if cap(scratch) <= maxPooledProtoHashBuffer {
			*bufPtr = scratch[:0]
			protoHashBufferPool.Put(bufPtr)
		}
		return common.Hash{}, err
	}
	hash := common.Hash(sha256.Sum256(encoded))
	if cap(encoded) <= maxPooledProtoHashBuffer {
		*bufPtr = encoded[:0]
		protoHashBufferPool.Put(bufPtr)
	}
	return hash, nil
}

// For ordinary transactions the schema recognizer avoids a second marshal.
// A conservative miss (for example a Result map) needs a byte comparison.
func nonCanonicalTransactionWire(tx *corepb.Transaction, data []byte) bool {
	if transactionHashBlockWire != nil {
		if ok, _ := transactionHashBlockWire.fields[1].message.canonical(context.Background(), data, 1); ok {
			return false
		}
	}
	return !transactionHasUnknownFields(tx) && !matchesWire(transactionForWire(tx), data)
}

func matchesWire(m proto.Message, data []byte) bool {
	buf := protoHashBufferPool.Get().(*[]byte)
	encoded, err := (proto.MarshalOptions{Deterministic: true}).MarshalAppend((*buf)[:0], m)
	ok := err == nil && bytes.Equal(encoded, data)
	if cap(encoded) <= maxPooledProtoHashBuffer {
		*buf = encoded[:0]
		protoHashBufferPool.Put(buf)
	}
	return ok
}
