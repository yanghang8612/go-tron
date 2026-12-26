package net

import (
	"fmt"
	"sync"

	tcommon "github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	inventoryWindowSeconds    = 10
	transactionInvLimit       = 1000 * inventoryWindowSeconds
	blockInvLimit             = 10 * inventoryWindowSeconds
	trxFetchWindowSeconds     = 10
	trxBroadcastWindowSeconds = 60
	maxWireInventoryIDs       = transactionInvLimit
)

type inventoryBucket struct {
	second int64
	count  int
}

func addToWindowBuckets(buckets []inventoryBucket, count int, second int64) int {
	window := int64(len(buckets))
	slot := &buckets[(second%window+window)%window]
	if slot.second != second {
		*slot = inventoryBucket{second: second}
	}
	slot.count += count
	return sumWindowBuckets(buckets, second)
}

func sumWindowBuckets(buckets []inventoryBucket, second int64) int {
	window := int64(len(buckets))
	total := 0
	for _, bucket := range buckets {
		if age := second - bucket.second; age >= 0 && age < window {
			total += bucket.count
		}
	}
	return total
}

// trxFetchWindow tracks per-peer FETCH_INV_DATA(TRX) element counts over a
// sliding 10-second window (mirrors java-tron tronInTrxFetchInvDataElement).
type trxFetchWindow struct {
	mu      sync.Mutex
	buckets [trxFetchWindowSeconds]inventoryBucket
}

func (w *trxFetchWindow) addAndSum(count int, second int64) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return addToWindowBuckets(w.buckets[:], count, second)
}

// trxBroadcastWindow tracks node-wide broadcast transaction counts over a
// sliding 60-second window (mirrors java-tron AdvService.trxCount).
type trxBroadcastWindow struct {
	mu      sync.Mutex
	buckets [trxBroadcastWindowSeconds]inventoryBucket
}

func (w *trxBroadcastWindow) add(count int, second int64) {
	w.mu.Lock()
	addToWindowBuckets(w.buckets[:], count, second)
	w.mu.Unlock()
}

func (w *trxBroadcastWindow) sum(second int64) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return sumWindowBuckets(w.buckets[:], second)
}

// peerInventoryLimits counts admitted elements in independent per-type windows.
// It uses one-second buckets like java-tron's MessageCount.
type peerInventoryLimits struct {
	mu    sync.Mutex
	block [inventoryWindowSeconds]inventoryBucket
	trx   [inventoryWindowSeconds]inventoryBucket
}

func (l *peerInventoryLimits) allow(kind corepb.Inventory_InventoryType, count int, second int64) bool {
	buckets, limit := &l.trx, transactionInvLimit
	if kind == corepb.Inventory_BLOCK {
		buckets, limit = &l.block, blockInvLimit
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, bucket := range buckets {
		if age := second - bucket.second; age >= 0 && age < inventoryWindowSeconds {
			limit -= bucket.count
		}
	}
	if count > limit {
		return false
	}
	slot := &buckets[(second%inventoryWindowSeconds+inventoryWindowSeconds)%inventoryWindowSeconds]
	if slot.second != second {
		*slot = inventoryBucket{second: second}
	}
	slot.count += count
	return true
}

func decodeInventory(payload []byte) (*corepb.Inventory, error) {
	// Zero-allocation wire pre-scan caps group nesting depth and repeated ID
	// entries before proto.Unmarshal allocates slices for crafted frames.
	idCount := 0
	for rest := payload; len(rest) > 0; {
		num, wt, fieldLen, err := precheckWireField(rest, 1)
		if err != nil {
			return nil, err
		}
		if num == 2 && wt == protowire.BytesType {
			idCount++
			if idCount > maxWireInventoryIDs {
				return nil, fmt.Errorf("inventory ID count exceeds max %d", maxWireInventoryIDs)
			}
		}
		rest = rest[fieldLen:]
	}
	var inventory corepb.Inventory
	if err := (proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 100}).Unmarshal(payload, &inventory); err != nil {
		return nil, err
	}
	if inventory.Type != corepb.Inventory_BLOCK && inventory.Type != corepb.Inventory_TRX {
		return nil, fmt.Errorf("unknown inventory type: %d", inventory.Type)
	}
	return &inventory, nil
}

func validateInventoryIDs(ids [][]byte) error {
	seen := make(map[tcommon.Hash]struct{}, len(ids))
	for _, id := range ids {
		if len(id) != tcommon.HashLength {
			return fmt.Errorf("inventory ID length %d, expected %d", len(id), tcommon.HashLength)
		}
		hash := tcommon.Hash(id)
		if _, duplicate := seen[hash]; duplicate {
			return fmt.Errorf("duplicate inventory ID %s", hash)
		}
		seen[hash] = struct{}{}
	}
	return nil
}
