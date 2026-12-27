package rawdb

import (
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestValidateTransactionInfoEntryHashZeroAllocAndErrors(t *testing.T) {
	txHash := common.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	validInfo := &corepb.TransactionInfo{Id: append([]byte(nil), txHash[:]...)}
	emptyInfo := &corepb.TransactionInfo{}
	shortInfo := &corepb.TransactionInfo{Id: []byte{1, 2, 3}}
	wrongHash := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	mismatchInfo := &corepb.TransactionInfo{Id: append([]byte(nil), wrongHash[:]...)}

	if err := validateTransactionInfoEntryHash(100, 2, validInfo, txHash, "test"); err != nil {
		t.Fatalf("valid hash failed: %v", err)
	}
	if err := validateTransactionInfoEntryHash(100, 2, emptyInfo, txHash, "test"); err != nil {
		t.Fatalf("empty id failed: %v", err)
	}
	if err := validateTransactionInfoEntryHash(100, 2, shortInfo, txHash, "test"); err == nil || !strings.Contains(err.Error(), "id length 3") {
		t.Fatalf("expected short id error, got %v", err)
	}
	if err := validateTransactionInfoEntryHash(100, 2, mismatchInfo, txHash, "test"); err == nil || !strings.Contains(err.Error(), "does not match canonical tx") {
		t.Fatalf("expected hash mismatch error, got %v", err)
	}

	allocs := testing.AllocsPerRun(500, func() {
		if err := validateTransactionInfoEntryHash(100, 2, validInfo, txHash, "test"); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("validateTransactionInfoEntryHash allocated %v allocs/op, want 0", allocs)
	}
}
