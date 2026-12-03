package txpool

import (
	"bytes"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func makeTx(from byte, amount int64) *types.Transaction {
	var addr tcommon.Address
	addr[0] = 0x41
	addr[20] = from
	tc := &contractpb.TransferContract{
		OwnerAddress: addr.Bytes(),
		ToAddress:    addr.Bytes(),
		Amount:       amount,
	}
	param, _ := anypb.New(tc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp: int64(from)*1000 + amount, // unique per combo
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
		},
	})
}

func TestTxPool_AddAndGet(t *testing.T) {
	pool := New()
	tx := makeTx(1, 100)
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	if pool.Count() != 1 {
		t.Fatalf("count: got %d, want 1", pool.Count())
	}
	got := pool.Get(tx.Hash())
	if got == nil {
		t.Fatal("transaction not found")
	}
}

func TestTxPool_DuplicateReject(t *testing.T) {
	pool := New()
	tx := makeTx(1, 100)
	pool.Add(tx)
	if err := pool.Add(tx); err != ErrAlreadyKnown {
		t.Fatalf("expected ErrAlreadyKnown, got %v", err)
	}
}

func TestTxPool_NoContractReject(t *testing.T) {
	pool := New()
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{},
	})
	if err := pool.Add(tx); err != ErrNoContract {
		t.Fatalf("expected ErrNoContract, got %v", err)
	}
}

func TestTxPool_ExchangeTransactionFollowsHardenedPolicy(t *testing.T) {
	hardened := false
	pool := NewWithExchangePolicy(func() bool { return hardened })
	var addr tcommon.Address
	addr[0] = 0x41
	addr[20] = 0x01
	exchange := &contractpb.ExchangeTransactionContract{
		OwnerAddress: addr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        1,
		Expected:     1,
	}
	param, err := anypb.New(exchange)
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_ExchangeTransactionContract,
				Parameter: param,
			}},
		},
	})
	if err := pool.Add(tx); err != ErrExchangeRejected {
		t.Fatalf("expected ErrExchangeRejected, got %v", err)
	}
	hardened = true
	if err := pool.Add(tx); err != nil {
		t.Fatalf("admit exchange with TIP-836 active: %v", err)
	}
	pool.Remove(tx.Hash())
	hardened = false
	if err := pool.Add(tx); err != ErrExchangeRejected {
		t.Fatalf("reject exchange after TIP-836 reversal: %v", err)
	}
}

func TestTxPool_AddStripsRet(t *testing.T) {
	pool := New()
	tx := makeTx(1, 100)
	tx.Proto().Ret = []*corepb.Transaction_Result{{
		ContractRet: corepb.Transaction_Result_OUT_OF_TIME,
	}}
	hash := tx.Hash()

	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	if got := len(tx.Proto().Ret); got != 0 {
		t.Fatalf("ret count after Add: got %d, want 0", got)
	}
	if got := tx.Hash(); got != hash {
		t.Fatalf("hash changed after stripping ret: got %x want %x", got, hash)
	}
}

func TestTxPool_Remove(t *testing.T) {
	pool := New()
	tx := makeTx(1, 100)
	pool.Add(tx)
	pool.Remove(tx.Hash())
	if pool.Count() != 0 {
		t.Fatalf("count after remove: got %d, want 0", pool.Count())
	}
}

func TestTxPool_Pending(t *testing.T) {
	pool := New()
	pool.Add(makeTx(1, 100))
	pool.Add(makeTx(2, 200))
	pool.Add(makeTx(3, 300))

	pending := pool.Pending()
	if len(pending) != 3 {
		t.Fatalf("pending: got %d, want 3", len(pending))
	}
}

func TestTxPool_PoolFull(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	pool := New()
	pool.maxSize = 2
	tx1 := makeTx(1, 100)
	_ = pool.Add(tx1)
	_ = pool.Add(makeTx(2, 200))
	if err := pool.Add(makeTx(3, 300)); err != ErrPoolFull {
		t.Fatalf("expected ErrPoolFull, got %v", err)
	}
	if err := pool.Add(makeTx(4, 400)); err != ErrPoolFull {
		t.Fatalf("expected second ErrPoolFull, got %v", err)
	}
	pool.Remove(tx1.Hash())

	out := buf.String()
	if got := strings.Count(out, `msg="TxPool full, rejecting txs"`); got != 1 {
		t.Fatalf("full warn count = %d, want 1:\n%s", got, out)
	}
	if got := strings.Count(out, `msg="TxPool recovered"`); got != 1 {
		t.Fatalf("recovery info count = %d, want 1:\n%s", got, out)
	}
	pending, capacity, rej := pool.Stats()
	if pending != 1 || capacity != 2 || rej != 2 {
		t.Fatalf("Stats = (%d, %d, %d), want (1, 2, 2)", pending, capacity, rej)
	}
}
