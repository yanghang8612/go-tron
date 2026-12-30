package types

import (
	"iter"
	"runtime"
	"slices"
	"sync"
	"weak"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Both Java schemas put cancel_unfreezeV2_amount last in Result, at field 28.
const cancelUnfreezeField = 28

// TransactionMerkleRoot accepts bare protobufs, so order must follow the
// decoded Result even when its wrapper is discarded. Only unsorted maps need
// metadata. Weak keys and cleanup avoid retaining results or their blocks.
var resultOrders sync.Map // weak.Pointer[corepb.Transaction_Result] -> []string

func rememberResultOrder(r *corepb.Transaction_Result, keys []string) {
	key := weak.Make(r)
	resultOrders.Store(key, keys)
	runtime.AddCleanup(r, func(k weak.Pointer[corepb.Transaction_Result]) {
		resultOrders.Delete(k)
	}, key)
}

func resultOrder(r *corepb.Transaction_Result) []string {
	if len(r.GetCancelUnfreezeV2Amount()) < 2 {
		return nil
	}
	v, _ := resultOrders.Load(weak.Make(r))
	runtime.KeepAlive(r)
	keys, _ := v.([]string)
	return keys
}

// wireMessages iterates a repeated bytes/message field after successful decode.
func wireMessages(data []byte, field protowire.Number) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		for rest := data; len(rest) != 0; {
			num, wt, n := protowire.ConsumeField(rest)
			if n < 0 {
				return
			}
			if num == field && wt == protowire.BytesType {
				value, ok := bytesFieldValue(rest[:n])
				if !ok || !yield(value) {
					return
				}
			}
			rest = rest[n:]
		}
	}
}

func captureResultOrders(tx *corepb.Transaction, data []byte) {
	if !slices.ContainsFunc(tx.Ret, func(r *corepb.Transaction_Result) bool { return len(r.GetCancelUnfreezeV2Amount()) > 1 }) {
		return
	}
	i := 0
	for raw := range wireMessages(data, 5) {
		r := tx.Ret[i]
		i++
		if len(r.GetCancelUnfreezeV2Amount()) < 2 {
			continue
		}
		// LinkedHashMap keeps the first position for a duplicate key. The
		// generated decoder has already retained its final value.
		keys := make([]string, 0, len(r.CancelUnfreezeV2Amount))
		seen := make(map[string]bool, cap(keys))
		for entry := range wireMessages(raw, cancelUnfreezeField) {
			var key string
			for k := range wireMessages(entry, 1) {
				key = string(k)
			}
			if !seen[key] {
				keys = append(keys, key)
				seen[key] = true
			}
		}
		if !slices.IsSorted(keys) {
			rememberResultOrder(r, keys)
		}
	}
}

func copyResultOrders(dst, src *corepb.Transaction) {
	for i, r := range src.GetRet() {
		if keys := resultOrder(r); keys != nil {
			rememberResultOrder(dst.Ret[i], keys)
		}
	}
}

// transactionForWire builds a private marshal-only view on the rare ordered
// path without altering raw unknown-field bytes. Field 28 is the last known
// Result field, so its encoded entries can precede the unknown suffix without
// changing the live map or any size prefix.
func transactionForWire(tx *corepb.Transaction) *corepb.Transaction {
	if tx == nil {
		return nil
	}
	out := tx
	for i, r := range tx.GetRet() {
		keys := resultOrder(r)
		if keys == nil || len(keys) != len(r.CancelUnfreezeV2Amount) {
			continue
		}
		var encoded []byte
		for _, k := range keys {
			v, ok := r.CancelUnfreezeV2Amount[k]
			if !ok {
				// A builder replaced the map, so use deterministic ordering.
				encoded = nil
				break
			}
			entry := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), k)
			entry = protowire.AppendVarint(protowire.AppendTag(entry, 2, protowire.VarintType), uint64(v))
			encoded = protowire.AppendBytes(protowire.AppendTag(encoded, cancelUnfreezeField, protowire.BytesType), entry)
		}
		if encoded == nil {
			continue
		}
		if out == tx {
			out = proto.Clone(tx).(*corepb.Transaction)
		}
		target := out.Ret[i]
		target.CancelUnfreezeV2Amount = nil
		target.ProtoReflect().SetUnknown(append(encoded, target.ProtoReflect().GetUnknown()...))
	}
	return out
}

// transactionForMerkle matches java-tron BlockCapsule.calcMerkleRoot ->
// TransactionCapsule.getInstance().toByteArray(): canonical UnknownFieldSet
// ordering combined with preserved Result.cancel_unfreezeV2_amount wire order.
func transactionForMerkle(tx *corepb.Transaction) *corepb.Transaction {
	return transactionForWire(NormalizeJavaTransactionProtoCopy(tx))
}

func blockForWire(pb *corepb.Block) *corepb.Block {
	if pb == nil {
		return nil
	}
	out := pb
	for i, tx := range pb.GetTransactions() {
		if view := transactionForWire(tx); view != tx {
			if out == pb {
				out = &corepb.Block{Transactions: slices.Clone(pb.Transactions), BlockHeader: pb.BlockHeader}
				out.ProtoReflect().SetUnknown(pb.ProtoReflect().GetUnknown())
			}
			out.Transactions[i] = view
		}
	}
	return out
}
