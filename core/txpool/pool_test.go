package txpool

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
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
	stored := pool.Get(hash)
	if stored == nil {
		t.Fatal("expected stored tx in pool")
	}
	if got := len(stored.Proto().Ret); got != 0 {
		t.Fatalf("stored ret count after Add: got %d, want 0", got)
	}
	if got := len(tx.Proto().Ret); got != 1 {
		t.Fatalf("caller tx ret mutated in place: got %d, want 1", got)
	}
	if got := stored.Hash(); got != hash {
		t.Fatalf("hash changed after stripping ret: got %x want %x", got, hash)
	}
}

func TestTxPool_RejectsAuthsAndMultipleContracts(t *testing.T) {
	pool := New()
	withAuth := makeTx(2, 100)
	withAuth.Proto().RawData.Auths = []*corepb.Authority{{}}
	if err := pool.Add(withAuth); err != ErrAuthsNotAllowed {
		t.Fatalf("expected ErrAuthsNotAllowed, got %v", err)
	}

	multiContract := makeTx(3, 100)
	c := multiContract.Proto().RawData.Contract[0]
	multiContract.Proto().RawData.Contract = append(multiContract.Proto().RawData.Contract, c)
	if err := pool.Add(multiContract); err != ErrTooManyContracts {
		t.Fatalf("expected ErrTooManyContracts, got %v", err)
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

func makeTxWithExpiration(from byte, amount, expirationMs int64) *types.Transaction {
	tx := makeTx(from, amount)
	tx.Proto().RawData.Expiration = expirationMs
	return types.NewTransactionFromPB(tx.Proto())
}

func TestTxPool_OnBlockRemovesMinedRecordsRecentAndEvictsExpired(t *testing.T) {
	now := time.Unix(1_796_300_000, 0)
	pool := New()
	pool.nowFunc = func() time.Time { return now }

	blockTimeMs := now.UnixMilli()
	txTimedOut := makeTxWithExpiration(1, 100, blockTimeMs+600_000)
	if err := pool.Add(txTimedOut); err != nil {
		t.Fatalf("add txTimedOut: %v", err)
	}

	// Advance clock past pendingTimeout (60s) before adding newer txs.
	now = now.Add(65 * time.Second)
	blockTimeMs = now.UnixMilli()

	txMined := makeTxWithExpiration(2, 200, blockTimeMs+60_000)
	txExpired := makeTxWithExpiration(3, 300, blockTimeMs-1_000)
	txFresh := makeTxWithExpiration(4, 400, blockTimeMs+60_000)
	for _, tx := range []*types.Transaction{txMined, txExpired, txFresh} {
		if err := pool.Add(tx); err != nil {
			t.Fatalf("add tx: %v", err)
		}
	}

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    100,
				Timestamp: blockTimeMs,
			},
		},
		Transactions: []*corepb.Transaction{txMined.Proto()},
	})
	pool.OnBlock(block)

	if pool.Count() != 1 {
		t.Fatalf("pool.Count() after OnBlock = %d, want 1", pool.Count())
	}
	if pool.Get(txFresh.Hash()) == nil {
		t.Fatal("expected txFresh to remain pending")
	}
	if pool.Get(txMined.Hash()) != nil {
		t.Fatal("expected txMined to be removed from pending")
	}
	if !pool.IsKnown(txMined.Hash()) {
		t.Fatal("expected txMined to stay known via recent-mined cache")
	}
	if err := pool.Add(txMined); err != ErrAlreadyKnown {
		t.Fatalf("late re-add of mined tx: got %v, want ErrAlreadyKnown", err)
	}
	if pool.Get(txExpired.Hash()) != nil || pool.Get(txTimedOut.Hash()) != nil {
		t.Fatal("expected expired and timed-out txs to be evicted")
	}
}

func TestTxPool_OnDemandEvictionRecoversFromFull(t *testing.T) {
	var buf bytes.Buffer
	prev := gtronlog.Root()
	defer gtronlog.SetDefault(prev)
	gtronlog.SetDefault(gtronlog.NewLogger(gtronlog.LogfmtHandlerWithLevel(&buf, gtronlog.LevelInfo)))

	now := time.Unix(1_796_300_000, 0)
	pool := New()
	pool.maxSize = 2
	pool.nowFunc = func() time.Time { return now }

	if err := pool.Add(makeTx(1, 100)); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(makeTx(2, 200)); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(makeTx(3, 300)); err != ErrPoolFull {
		t.Fatalf("expected ErrPoolFull, got %v", err)
	}

	// Advance past pendingTimeout without any blocks arriving: on-demand sweep
	// in Add must evict stale entries, admit the new tx, and log recovery.
	now = now.Add(defaultPendingTimeout + 2*time.Second)
	txNew := makeTx(4, 400)
	if err := pool.Add(txNew); err != nil {
		t.Fatalf("expected Add after timeout to recover, got %v", err)
	}
	if pool.Count() != 1 || pool.Get(txNew.Hash()) == nil {
		t.Fatalf("unexpected pool state after recovery: count=%d", pool.Count())
	}
	if !strings.Contains(buf.String(), `msg="TxPool recovered"`) {
		t.Fatalf("expected TxPool recovered log, got:\n%s", buf.String())
	}
}

func TestTxPool_OnBlockHistoricalFastPathSkipsRecentMined(t *testing.T) {
	now := time.Unix(1_796_300_000, 0)
	pool := New()
	pool.nowFunc = func() time.Time { return now }

	tx := makeTx(1, 100)
	oldBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    1000,
				Timestamp: now.Add(-24 * time.Hour).UnixMilli(),
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})
	pool.OnBlock(oldBlock)

	if pool.IsKnown(tx.Hash()) {
		t.Fatal("historical block with empty pool should fast-path without recording recentMined")
	}
}

// TestTxPool_StripRetNoStaleSizeCacheAndRaceFree verifies CHAIN-08:
// stripping Ret in Add and ReorgRePush never value-copies protoimpl.MessageState,
// produces exact proto.Size == len(proto.Marshal), preserves Signature/PqAuthSig,
// strips outer unknown fields, leaves orig.Ret untouched, and is race-free with concurrent
// proto.Size/proto.Marshal on orig.
func TestTxPool_StripRetNoStaleSizeCacheAndRaceFree(t *testing.T) {
	tx := makeTx(7, 777)
	pb := tx.Proto()
	pb.Signature = [][]byte{bytes.Repeat([]byte{0xaa}, 65)}
	pb.PqAuthSig = []*corepb.PQAuthSig{{Scheme: corepb.PQScheme_FN_DSA_512, Signature: bytes.Repeat([]byte{0xbb}, 32)}}
	pb.Ret = []*corepb.Transaction_Result{{
		Fee:         12345,
		ContractRet: corepb.Transaction_Result_SUCCESS,
	}}
	// Attach an unknown protobuf field (field 99, varint 42) to verify outer sanitization.
	var unk []byte
	unk = protowire.AppendTag(unk, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 42)
	pb.ProtoReflect().SetUnknown(unk)

	// Populate orig's sizeCache before Add/ReorgRePush.
	origSize := proto.Size(pb)
	if origSize <= 0 {
		t.Fatalf("unexpected orig size %d", origSize)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = proto.Size(pb)
					_, _ = proto.Marshal(pb)
				}
			}
		}()
	}

	pool := New()
	if err := pool.Add(tx); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("pool.Add: %v", err)
	}
	stored := pool.Get(tx.Hash())
	if stored == nil {
		close(stop)
		wg.Wait()
		t.Fatal("stored tx missing")
	}
	marshaled, err := proto.Marshal(stored.Proto())
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("proto.Marshal(stored): %v", err)
	}
	if gotSize := proto.Size(stored.Proto()); gotSize != len(marshaled) {
		close(stop)
		wg.Wait()
		t.Fatalf("stale sizeCache after Add strip: proto.Size=%d != len(Marshal)=%d (origSize=%d)", gotSize, len(marshaled), origSize)
	}
	if len(stored.Proto().Ret) != 0 {
		close(stop)
		wg.Wait()
		t.Fatalf("stored Ret not cleared: len=%d", len(stored.Proto().Ret))
	}
	if len(stored.Proto().Signature) != 1 || len(stored.Proto().PqAuthSig) != 1 || len(stored.Proto().ProtoReflect().GetUnknown()) != 0 || !bytes.Equal(pb.ProtoReflect().GetUnknown(), unk) {
		close(stop)
		wg.Wait()
		t.Fatal("wrong signature or outer unknown fields after stripping")
	}
	if len(pb.Ret) != 1 {
		close(stop)
		wg.Wait()
		t.Fatalf("orig.Ret mutated: len=%d", len(pb.Ret))
	}

	// Also exercise ReorgRePush strip path concurrently with orig sizing/marshaling.
	// Pass a real validateFn so missing pre-validation stripping at ReorgRePush
	// cannot be masked by pool.Add's subsequent strip.
	droppedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 10, Timestamp: 10_000}},
		Transactions: []*corepb.Transaction{pb},
	})
	appliedBlock := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 10, Timestamp: 10_000}},
	})
	pool.OnBlock(droppedBlock)
	var validateCalled bool
	var validateErr error
	reAdded := pool.ReorgRePush([]*types.Block{droppedBlock}, []*types.Block{appliedBlock}, func(candidate *types.Transaction) error {
		validateCalled = true
		cpb := candidate.Proto()
		if len(cpb.Ret) != 0 {
			validateErr = fmt.Errorf("validateFn received unstripped Ret (len=%d)", len(cpb.Ret))
			return validateErr
		}
		if len(cpb.Signature) != 1 || !bytes.Equal(cpb.Signature[0], bytes.Repeat([]byte{0xaa}, 65)) {
			validateErr = fmt.Errorf("validateFn saw corrupted Signature")
			return validateErr
		}
		if len(cpb.PqAuthSig) != 1 || cpb.PqAuthSig[0].Scheme != corepb.PQScheme_FN_DSA_512 || !bytes.Equal(cpb.PqAuthSig[0].Signature, bytes.Repeat([]byte{0xbb}, 32)) {
			validateErr = fmt.Errorf("validateFn saw corrupted PqAuthSig")
			return validateErr
		}
		if len(cpb.ProtoReflect().GetUnknown()) != 0 {
			validateErr = fmt.Errorf("validateFn saw outer unknown fields")
			return validateErr
		}
		candBytes, merr := proto.Marshal(cpb)
		if merr != nil {
			validateErr = merr
			return merr
		}
		if sz := proto.Size(cpb); sz != len(candBytes) {
			validateErr = fmt.Errorf("validateFn saw stale sizeCache: proto.Size=%d != len(Marshal)=%d", sz, len(candBytes))
			return validateErr
		}
		if len(pb.Ret) != 1 {
			validateErr = fmt.Errorf("orig.Ret mutated before admission: len=%d", len(pb.Ret))
			return validateErr
		}
		return nil
	})
	if !validateCalled || validateErr != nil || reAdded != 1 {
		close(stop)
		wg.Wait()
		t.Fatalf("ReorgRePush validateCalled=%v validateErr=%v reAdded=%d (want true, nil, 1)", validateCalled, validateErr, reAdded)
	}
	reStored := pool.Get(tx.Hash())
	reBytes, err := proto.Marshal(reStored.Proto())
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatal(err)
	}
	if gotSize := proto.Size(reStored.Proto()); gotSize != len(reBytes) {
		close(stop)
		wg.Wait()
		t.Fatalf("stale sizeCache after ReorgRePush strip: proto.Size=%d != len(Marshal)=%d", gotSize, len(reBytes))
	}
	if len(pb.Ret) != 1 {
		close(stop)
		wg.Wait()
		t.Fatalf("orig.Ret mutated after ReorgRePush: len=%d", len(pb.Ret))
	}

	close(stop)
	wg.Wait()
}

// TestTxPool_MissedSlotReorgResetsHeadTime verifies CHAIN-09:
// switching from a discarded missed-slot branch at T+18s to a replacement
// canonical branch at T+6s (both with and without dropped txs) must reset
// lastHeadTimeMs so a tx expiring at T+15s is NOT falsely evicted.
func TestTxPool_MissedSlotReorgResetsHeadTime(t *testing.T) {
	baseMs := int64(1_796_300_000_000)
	now := time.UnixMilli(baseMs + 20_000)

	for _, withDroppedTx := range []bool{false, true} {
		name := "no_dropped_txs"
		if withDroppedTx {
			name = "with_dropped_tx"
		}
		t.Run(name, func(t *testing.T) {
			pool := New()
			pool.nowFunc = func() time.Time { return now }

			var droppedTxs []*corepb.Transaction
			var droppedOnly *types.Transaction
			if withDroppedTx {
				droppedOnly = makeTxWithExpiration(10, 100, baseMs+15_000)
				droppedTxs = []*corepb.Transaction{droppedOnly.Proto()}
			}
			// Discarded shorter branch at block 100 with missed-slot timestamp T+18s.
			droppedBlock := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:    100,
						Timestamp: baseMs + 18_000,
					},
				},
				Transactions: droppedTxs,
			})
			pool.OnBlock(droppedBlock)

			// User submits tx expiring at T+15s (still valid on the replacement T+6s branch!).
			txPending := makeTxWithExpiration(11, 200, baseMs+15_000)
			if err := pool.Add(txPending); err != nil {
				t.Fatalf("Add txPending: %v", err)
			}

			// Replacement longer canonical branch: #100' at T+3s, #101' at T+6s.
			b100 := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:    100,
						Timestamp: baseMs + 3_000,
					},
				},
			})
			b101 := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{
					RawData: &corepb.BlockHeaderRaw{
						Number:     101,
						Timestamp:  baseMs + 6_000,
						ParentHash: b100.Hash().Bytes(),
					},
				},
			})

			// Simulate switchFork hook sequence: OnBlock(applied...) then ReorgRePush.
			pool.OnBlock(b100)
			pool.OnBlock(b101)
			if pool.Get(txPending.Hash()) == nil {
				t.Fatal("txPending (exp T+15s) was falsely evicted during OnBlock on replacement T+6s branch")
			}

			reAdded := pool.ReorgRePush([]*types.Block{droppedBlock}, []*types.Block{b100, b101}, nil)
			if withDroppedTx && reAdded != 1 {
				t.Fatalf("ReorgRePush reAdded = %d, want 1", reAdded)
			}
			if evicted := pool.PruneExpired(baseMs + 6_000); evicted != 0 {
				t.Fatalf("PruneExpired(T+6s) falsely evicted %d txs", evicted)
			}
			if pool.Get(txPending.Hash()) == nil {
				t.Fatal("txPending missing after reorg + PruneExpired")
			}
			if withDroppedTx && pool.Get(droppedOnly.Hash()) == nil {
				t.Fatal("droppedOnly (exp T+15s) missing after ReorgRePush")
			}
		})
	}

	// Direct ReorgRePush (without prior OnBlock on applied) + ResetHeadTime path.
	t.Run("direct_reorg_repush_and_reset_head_time", func(t *testing.T) {
		pool := New()
		pool.nowFunc = func() time.Time { return now }
		dropped := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 50, Timestamp: baseMs + 18_000}},
		})
		applied := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 50, Timestamp: baseMs + 6_000}},
		})
		pool.OnBlock(dropped)
		tx := makeTxWithExpiration(12, 300, baseMs+15_000)
		txAlreadyOld := makeTxWithExpiration(12, 301, baseMs+5_000)
		if err := pool.Add(tx); err != nil {
			t.Fatal(err)
		}
		if err := pool.Add(txAlreadyOld); err != nil {
			t.Fatal(err)
		}
		// Zero candidates in dropped; ReorgRePush must STILL reset head time to T+6s
		// and advance headGen so pre-reorg entries are evaluated against T+6s.
		_ = pool.ReorgRePush([]*types.Block{dropped}, []*types.Block{applied}, nil)
		if pool.lastHeadTimeMs != baseMs+6_000 || pool.lastHeadNum != 50 || pool.lastHeadHash != applied.Hash() {
			t.Fatalf("after ReorgRePush head=(%d, %d, %x), want (%d, 50, %x)",
				pool.lastHeadTimeMs, pool.lastHeadNum, pool.lastHeadHash, baseMs+6_000, applied.Hash())
		}
		// Use PruneExpired(0) (NOT T+6s) so no lower hint masks the recorded clock.
		if evicted := pool.PruneExpired(0); evicted != 1 {
			t.Fatalf("PruneExpired(0) evicted %d after direct ReorgRePush, want 1 (txAlreadyOld only)", evicted)
		}
		if pool.Get(txAlreadyOld.Hash()) != nil {
			t.Fatal("txAlreadyOld (exp T+5s) should be evicted at reset head T+6s")
		}
		if pool.Get(tx.Hash()) == nil {
			t.Fatal("tx (exp T+15s) evicted despite ReorgRePush resetting head time to T+6s")
		}
		if evicted := pool.PruneExpired(baseMs + 18_000); evicted != 0 {
			t.Fatalf("stale PruneExpired(T+18s) after direct ReorgRePush evicted %d, want 0", evicted)
		}

		// Explicit ResetHeadTime also lowers clock cleanly after canonical advancement.
		higherBlock := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 51, Timestamp: baseMs + 25_000, ParentHash: applied.Hash().Bytes()}},
		})
		pool.OnBlock(higherBlock) // advances lastHeadTimeMs to T+25s, evicts tx
		if pool.Get(tx.Hash()) != nil {
			t.Fatal("tx should be evicted at T+25s")
		}
		tx2 := makeTxWithExpiration(13, 400, baseMs+15_000)
		tx2Old := makeTxWithExpiration(13, 401, baseMs+5_000)
		if err := pool.Add(tx2); err != nil {
			t.Fatal(err)
		}
		if err := pool.Add(tx2Old); err != nil {
			t.Fatal(err)
		}
		pool.ResetHeadTime(baseMs + 6_000)
		if pool.lastHeadTimeMs != baseMs+6_000 {
			t.Fatalf("lastHeadTimeMs after ResetHeadTime = %d, want %d", pool.lastHeadTimeMs, baseMs+6_000)
		}
		if evicted := pool.PruneExpired(0); evicted != 1 {
			t.Fatalf("PruneExpired(0) after ResetHeadTime evicted %d, want 1 (tx2Old only)", evicted)
		}
		if pool.Get(tx2Old.Hash()) != nil {
			t.Fatal("tx2Old (exp T+5s) should be evicted at ResetHeadTime T+6s")
		}
		if pool.Get(tx2.Hash()) == nil {
			t.Fatal("tx2 (exp T+15s) missing after ResetHeadTime")
		}
		if evicted := pool.PruneExpired(baseMs + 25_000); evicted != 0 {
			t.Fatalf("stale PruneExpired(T+25s) after ResetHeadTime evicted %d, want 0", evicted)
		}
	})

	// Preliminary unnumbered PruneExpired(T+18s) before any OnBlock must be
	// overridden by the first numbered OnBlock(#1, T+6s) rather than pinning
	// lastHeadTimeMs at T+18s.
	t.Run("unnumbered_prune_overridden_by_first_numbered_onblock", func(t *testing.T) {
		pool := New()
		pool.nowFunc = func() time.Time { return now }

		// Preliminary unnumbered hint establishes lastHeadTimeMs=T+18s while lastHeadNum==0.
		if evicted := pool.PruneExpired(baseMs + 18_000); evicted != 0 {
			t.Fatalf("preliminary PruneExpired evicted %d, want 0", evicted)
		}
		if pool.lastHeadTimeMs != baseMs+18_000 || pool.lastHeadNum != 0 {
			t.Fatalf("after preliminary prune head=(%d, %d), want (%d, 0)",
				pool.lastHeadTimeMs, pool.lastHeadNum, baseMs+18_000)
		}
		txValid := makeTxWithExpiration(19, 100, baseMs+15_000)
		if err := pool.Add(txValid); err != nil {
			t.Fatal(err)
		}
		// Repeated unnumbered PruneExpired(T+18s) must not evict same-generation entry.
		if evicted := pool.PruneExpired(baseMs + 18_000); evicted != 0 {
			t.Fatalf("repeated preliminary PruneExpired(T+18s) evicted %d, want 0", evicted)
		}
		// First numbered OnBlock(#1, T+6s) MUST override the unnumbered hint.
		b1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 6_000}},
		})
		pool.OnBlock(b1)
		if pool.lastHeadTimeMs != baseMs+6_000 || pool.lastHeadNum != 1 || pool.lastHeadHash != b1.Hash() {
			t.Fatalf("after first numbered OnBlock head=(%d, %d, %x), want (%d, 1, %x)",
				pool.lastHeadTimeMs, pool.lastHeadNum, pool.lastHeadHash, baseMs+6_000, b1.Hash())
		}
		if pool.Get(txValid.Hash()) == nil {
			t.Fatal("txValid (exp T+15s) falsely evicted on first numbered OnBlock(#1, T+6s)")
		}
		// Subsequent stale PruneExpired(T+18s) must neither evict txValid nor raise lastHeadTimeMs.
		if evicted := pool.PruneExpired(baseMs + 18_000); evicted != 0 {
			t.Fatalf("stale PruneExpired(T+18s) after first numbered OnBlock evicted %d, want 0", evicted)
		}
		if pool.lastHeadTimeMs != baseMs+6_000 {
			t.Fatalf("stale PruneExpired raised lastHeadTimeMs to %d, want %d", pool.lastHeadTimeMs, baseMs+6_000)
		}
		// Advancing canonical head to T+15s MUST evict txValid.
		b2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: baseMs + 15_000, ParentHash: b1.Hash().Bytes()}},
		})
		pool.OnBlock(b2)
		if pool.Get(txValid.Hash()) != nil {
			t.Fatal("txValid (exp T+15s) should be evicted once canonical head reaches T+15s")
		}
	})

	// Delayed stale PruneExpired(T+18s) after reorg to T+6s (and after an
	// empty-pool historical OnBlock) must NEVER restore the discarded T+18s clock.
	t.Run("delayed_stale_prune_after_reorg_and_historical_empty_pool", func(t *testing.T) {
		pool := New()
		// Start with wall clock far ahead so droppedBlock triggers historicalBlock && Count()==0!
		wall := time.UnixMilli(baseMs + 2*int64(recentMinedMaxBlockAge/time.Millisecond))
		pool.nowFunc = func() time.Time { return wall }

		dropped := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: baseMs + 18_000}},
		})
		pool.OnBlock(dropped) // historicalBlock && pool.Count()==0 MUST still record head #100!

		// Directly assert that the empty-pool historical OnBlock recorded BOTH
		// lastHeadTimeMs (T+18s) AND lastHeadNum (100) BEFORE any live OnBlock runs!
		if pool.lastHeadTimeMs != baseMs+18_000 || pool.lastHeadNum != 100 || pool.lastHeadHash != dropped.Hash() {
			t.Fatalf("after historical empty-pool OnBlock head=(%d, %d, %x), want (%d, 100, %x)",
				pool.lastHeadTimeMs, pool.lastHeadNum, pool.lastHeadHash, baseMs+18_000, dropped.Hash())
		}
		// PruneExpired(T+25s) must NOT overwrite lastHeadTimeMs (proving lastHeadNum > 0).
		if evicted := pool.PruneExpired(baseMs + 25_000); evicted != 0 {
			t.Fatalf("empty pool PruneExpired(T+25s) evicted %d, want 0", evicted)
		}
		if pool.lastHeadTimeMs != baseMs+18_000 || pool.lastHeadNum != 100 {
			t.Fatalf("PruneExpired(T+25s) poisoned historical head to (%d, %d), want (%d, 100)",
				pool.lastHeadTimeMs, pool.lastHeadNum, baseMs+18_000)
		}

		// Switch to live wall clock and apply replacement canonical branch at T+6s.
		wall = time.UnixMilli(baseMs + 20_000)
		b100 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: baseMs + 3_000}},
		})
		b101 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 101, Timestamp: baseMs + 6_000, ParentHash: b100.Hash().Bytes()}},
		})
		pool.OnBlock(b100)
		pool.OnBlock(b101)
		_ = pool.ReorgRePush([]*types.Block{dropped}, []*types.Block{b100, b101}, nil)

		txValid := makeTxWithExpiration(15, 600, baseMs+15_000)
		if err := pool.Add(txValid); err != nil {
			t.Fatal(err)
		}

		// Delayed periodic PruneExpired sampled old head T+18s before the reorg.
		// Synchronize via barrier to mirror concurrent net/handler periodic prune.
		pruneDone := make(chan int, 1)
		go func() {
			pruneDone <- pool.PruneExpired(baseMs + 18_000)
		}()
		if evicted := <-pruneDone; evicted != 0 {
			t.Fatalf("delayed stale PruneExpired(T+18s) falsely evicted %d txs after reorg to T+6s", evicted)
		}
		if pool.Get(txValid.Hash()) == nil {
			t.Fatal("txValid (exp T+15s) evicted by delayed stale PruneExpired(T+18s)")
		}
		// Subsequent ordinary block at T+9s must ALSO keep txValid alive (clock wasn't poisoned).
		b102 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 102, Timestamp: baseMs + 9_000, ParentHash: b101.Hash().Bytes()}},
		})
		pool.OnBlock(b102)
		if pool.Get(txValid.Hash()) == nil {
			t.Fatal("txValid (exp T+15s) evicted on next canonical block b102 (T+9s) due to poisoned clock")
		}
	})

	// Failed fork switch restoration (hooks suppressed): a concurrent PruneExpired
	// sampling a transitional higher replacement head (T+30s) must not poison the
	// restored canonical tip's T+6s clock.
	t.Run("failed_switch_transitional_prune_does_not_poison_clock", func(t *testing.T) {
		pool := New()
		pool.nowFunc = func() time.Time { return now }
		oldTip := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 200, Timestamp: baseMs + 6_000}},
		})
		pool.OnBlock(oldTip)

		txValid := makeTxWithExpiration(16, 700, baseMs+15_000)
		if err := pool.Add(txValid); err != nil {
			t.Fatal(err)
		}
		// Periodic prune samples transitional replacement block at T+30s while
		// switchFork fails and restores oldTip with block hooks suppressed.
		if evicted := pool.PruneExpired(baseMs + 30_000); evicted != 0 {
			t.Fatalf("transitional PruneExpired(T+30s) falsely evicted %d txs", evicted)
		}
		if pool.Get(txValid.Hash()) == nil {
			t.Fatal("txValid evicted by transitional failed-switch head sample")
		}
		nextOld := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 201, Timestamp: baseMs + 9_000, ParentHash: oldTip.Hash().Bytes()}},
		})
		pool.OnBlock(nextOld)
		if pool.Get(txValid.Hash()) == nil {
			t.Fatal("txValid evicted on restored branch block #201 (T+9s)")
		}
	})

	// Fork-publication window (CHAIN-09): between replacement head publication
	// (bc.CurrentBlock() at T+6s) and flushDeferredForkHooks() calling OnBlock,
	// a valid tx expiring at T+15s enters the pool; neither concurrent
	// PruneExpired(T+6s) nor a full-pool Add() sweep may evict it using the
	// discarded branch's stale T+18s clock.
	t.Run("fork_publication_window_before_deferred_hooks", func(t *testing.T) {
		var liveHeadTimeMs int64 = baseMs + 18_000
		var liveHeadMu sync.RWMutex
		readLiveHeadTime := func() int64 {
			liveHeadMu.RLock()
			defer liveHeadMu.RUnlock()
			return liveHeadTimeMs
		}
		setLiveHeadTime := func(ts int64) {
			liveHeadMu.Lock()
			liveHeadTimeMs = ts
			liveHeadMu.Unlock()
		}

		// 1. Default production pool (NO canonicalHeadTimeFn): during the
		//    pre-hook window, txAdmitted (exp T+15s) MUST survive both stale
		//    PruneExpired(T+18s) AND fresh PruneExpired(T+6s), as well as
		//    full-pool maxSize and maxBytes on-demand Add() sweeps, while still
		//    honoring wall-clock pendingTimeout and post-hook expiration.
		poolPrune := New()
		poolPrune.nowFunc = func() time.Time { return now }
		dropped := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: baseMs + 18_000}},
		})
		b100 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: baseMs + 3_000}},
		})
		b101 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 101, Timestamp: baseMs + 6_000, ParentHash: b100.Hash().Bytes()}},
		})
		b102 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 102, Timestamp: baseMs + 15_000, ParentHash: b101.Hash().Bytes()}},
		})
		poolPrune.OnBlock(dropped)

		// Synchronized fork-publication barrier: replacement head T+6s is published
		// while deferred OnBlock hooks are paused waiting on releaseHooks.
		headPublished := make(chan struct{})
		releaseHooks := make(chan struct{})
		hooksDone := make(chan struct{})
		go func() {
			defer close(hooksDone)
			setLiveHeadTime(baseMs + 6_000)
			close(headPublished)
			<-releaseHooks
			poolPrune.OnBlock(b100)
			poolPrune.OnBlock(b101)
		}()

		<-headPublished
		txAdmitted := makeTxWithExpiration(17, 800, baseMs+15_000)
		if err := poolPrune.Add(txAdmitted); err != nil {
			close(releaseHooks)
			<-hooksDone
			t.Fatal(err)
		}
		// Stale PruneExpired(T+18s) sampled just before replacement head publication.
		if evicted := poolPrune.PruneExpired(baseMs + 18_000); evicted != 0 {
			close(releaseHooks)
			<-hooksDone
			t.Fatalf("stale PruneExpired(T+18s) during fork publication window falsely evicted %d txs", evicted)
		}
		// Fresh PruneExpired(T+6s) sampled after replacement head publication.
		if evicted := poolPrune.PruneExpired(readLiveHeadTime()); evicted != 0 {
			close(releaseHooks)
			<-hooksDone
			t.Fatalf("PruneExpired(T+6s) during fork publication window falsely evicted %d txs", evicted)
		}
		if poolPrune.Get(txAdmitted.Hash()) == nil {
			close(releaseHooks)
			<-hooksDone
			t.Fatal("txAdmitted (exp T+15s) evicted during fork publication window before deferred OnBlock")
		}
		close(releaseHooks)
		<-hooksDone
		if poolPrune.Get(txAdmitted.Hash()) == nil {
			t.Fatal("txAdmitted missing after deferred OnBlock ran")
		}
		// Once canonical head advances to T+15s, txAdmitted MUST be evicted.
		poolPrune.OnBlock(b102)
		if poolPrune.Get(txAdmitted.Hash()) != nil {
			t.Fatal("txAdmitted should be evicted once canonical head reaches T+15s")
		}

		// 1b. Production default pools (NO canonicalHeadTimeFn) under full-pool
		//     count (maxSize) and byte (maxBytes) exhaustion during the fork window.
		txExtra := makeTxWithExpiration(18, 900, baseMs+30_000)
		for _, tc := range []struct {
			name string
			opt  Option
		}{
			{"maxSize", WithMaxSize(1)},
			{"maxBytes", WithMaxBytes(int64(proto.Size(txAdmitted.Proto())))},
		} {
			curNow := now
			poolDefault := New(tc.opt, WithNowFunc(func() time.Time { return curNow }))
			poolDefault.OnBlock(dropped)
			if err := poolDefault.Add(txAdmitted); err != nil {
				t.Fatalf("%s: Add txAdmitted: %v", tc.name, err)
			}
			// Advance past poolFullOnDemandSweepInterval (< pendingTimeout) so Add
			// executes evictExpiredLocked with canonicalHeadTimeFn == nil.
			curNow = curNow.Add(poolFullOnDemandSweepInterval + time.Second)
			if err := poolDefault.Add(txExtra); err != ErrPoolFull {
				t.Fatalf("%s: full-pool Add during fork window = %v, want ErrPoolFull", tc.name, err)
			}
			if poolDefault.Get(txAdmitted.Hash()) == nil {
				t.Fatalf("%s: full-pool Add sweep falsely evicted txAdmitted during fork window", tc.name)
			}
			// Wall-clock pendingTimeout MUST still evict even before deferred hooks run.
			curNow = now.Add(defaultPendingTimeout + 2*time.Second)
			if err := poolDefault.Add(txExtra); err != nil {
				t.Fatalf("%s: Add after pendingTimeout = %v, want nil", tc.name, err)
			}
			if poolDefault.Get(txAdmitted.Hash()) != nil {
				t.Fatalf("%s: txAdmitted was not evicted after pendingTimeout", tc.name)
			}
		}

		// 2. Full-pool on-demand Add() sweep with WithCanonicalHeadTimeFunc:
		//    must also bound eviction by live canonical head time (T+6s).
		setLiveHeadTime(baseMs + 18_000)
		poolFull := New(WithCanonicalHeadTimeFunc(readLiveHeadTime))
		poolFull.maxSize = 1
		poolFull.nowFunc = func() time.Time { return now }
		poolFull.OnBlock(dropped)
		// Publish replacement tip T+6s while deferred hooks have not run yet.
		setLiveHeadTime(baseMs + 6_000)
		if err := poolFull.Add(txAdmitted); err != nil {
			t.Fatal(err)
		}
		// Advance wall clock past poolFullOnDemandSweepInterval (but < pendingTimeout)
		// so the next Add triggers the full-pool on-demand expiration sweep.
		poolFull.nowFunc = func() time.Time { return now.Add(poolFullOnDemandSweepInterval + time.Second) }
		if err := poolFull.Add(txExtra); err != ErrPoolFull {
			t.Fatalf("full-pool Add during fork publication window = %v, want ErrPoolFull (txAdmitted must NOT be evicted)", err)
		}
		if poolFull.Get(txAdmitted.Hash()) == nil {
			t.Fatal("full-pool Add sweep falsely evicted txAdmitted (exp T+15s) during fork publication window")
		}
	})

	// Delayed async ReorgRePush after block N+1 already arrived must not regress head time.
	t.Run("delayed_reorg_repush_does_not_regress_newer_head", func(t *testing.T) {
		pool := New()
		pool.nowFunc = func() time.Time { return now }
		dropped := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: baseMs + 18_000}},
		})
		b100 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: baseMs + 3_000}},
		})
		b101 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 101, Timestamp: baseMs + 6_000, ParentHash: b100.Hash().Bytes()}},
		})
		b102 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 102, Timestamp: baseMs + 9_000, ParentHash: b101.Hash().Bytes()}},
		})
		pool.OnBlock(dropped)
		pool.OnBlock(b100)
		pool.OnBlock(b101)
		pool.OnBlock(b102) // newer canonical block arrived before async ReorgRePush ran
		_ = pool.ReorgRePush([]*types.Block{dropped}, []*types.Block{b100, b101}, nil)
		if pool.lastHeadTimeMs != baseMs+9_000 || pool.lastHeadNum != 102 || pool.lastHeadHash != b102.Hash() {
			t.Fatalf("delayed ReorgRePush regressed head to (%d, %d, %x), want (%d, 102, %x)",
				pool.lastHeadTimeMs, pool.lastHeadNum, pool.lastHeadHash, baseMs+9_000, b102.Hash())
		}
		// Tx expiring at T+8s must still be evicted on the next canonical block even if
		// b103 carries timestamp T+9s (proving lastHeadTimeMs stayed at T+9s, not T+6s).
		txExp8 := makeTxWithExpiration(14, 500, baseMs+8_000)
		if err := pool.Add(txExp8); err != nil {
			t.Fatal(err)
		}
		b103 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 103, Timestamp: baseMs + 9_000, ParentHash: b102.Hash().Bytes()}},
		})
		pool.OnBlock(b103)
		if pool.Get(txExp8.Hash()) != nil {
			t.Fatal("delayed ReorgRePush regressed lastHeadTimeMs below b102 (T+9s): txExp8 survived b103")
		}
	})

	// Two-switch delayed ReorgRePush (CHAIN-09 P1-1):
	// 1. Switch A1 -> B1/B2 (T+18s); OnBlock records B2 at headGen=g; ReorgRePush([A1],[B1,B2]) is delayed.
	// 2. Switch B -> C1/C2/C3 (T+9s) publishes C3 before deferred OnBlock; txValid (exp=T+15s) is admitted at gen g.
	// 3. Delayed ReorgRePush([A1],[B1,B2]) resumes: MUST be idempotent on head/headGen (not bump headGen to g+1)
	//    so stale PruneExpired(T+18s), full-pool maxSize Add, and full-pool maxBytes Add all retain txValid.
	// 4. Stale equal-height ReorgRePush([A1],[B1,B2,B3 (T+18s)]) after OnBlock(C3 (T+9s)) must NOT clobber C3,
	//    while still un-blacklisting and re-admitting dropped-only candidates independently.
	t.Run("two_switch_delayed_reorg_repush_and_equal_height_stale_repush", func(t *testing.T) {
		droppedTx := makeTxWithExpiration(21, 100, baseMs+30_000)
		a1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 15_000}},
			Transactions: []*corepb.Transaction{droppedTx.Proto()},
		})
		b1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 12_000}},
		})
		b2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: baseMs + 18_000, ParentHash: b1.Hash().Bytes()}},
		})
		b3 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 3, Timestamp: baseMs + 18_000, ParentHash: b2.Hash().Bytes()}},
		})

		c1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 3_000}},
		})
		c2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: baseMs + 6_000, ParentHash: c1.Hash().Bytes()}},
		})
		c3 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 3, Timestamp: baseMs + 9_000, ParentHash: c2.Hash().Bytes()}},
		})

		txValid := makeTxWithExpiration(22, 200, baseMs+15_000)
		txExtra := makeTxWithExpiration(23, 300, baseMs+30_000)
		txValidSize := int64(proto.Size(txValid.Proto()))

		for _, tc := range []struct {
			name string
			opt  Option
		}{
			{"default_stale_prune", nil},
			{"maxSize", WithMaxSize(1)},
			{"maxBytes", WithMaxBytes(txValidSize)},
		} {
			curNow := now
			var opts []Option
			if tc.opt != nil {
				opts = append(opts, tc.opt)
			}
			opts = append(opts, WithNowFunc(func() time.Time { return curNow }))
			pool := New(opts...)

			// Switch 1 completed OnBlock hooks: pool is now at B2 (T+18s).
			pool.OnBlock(a1)
			pool.OnBlock(b1)
			pool.OnBlock(b2)
			genAtB2 := pool.headGen

			// Switch 2 published C3 (T+9s), deferred hooks not run yet; admit txValid (exp=T+15s).
			if err := pool.Add(txValid); err != nil {
				t.Fatalf("%s: Add txValid: %v", tc.name, err)
			}

			// Delayed Switch 1 ReorgRePush([A1], [B1, B2]) with zero candidates resumes.
			a1Empty := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 15_000}},
			})
			_ = pool.ReorgRePush([]*types.Block{a1Empty}, []*types.Block{b1, b2}, nil)
			if pool.headGen != genAtB2 {
				t.Fatalf("%s: idempotent delayed ReorgRePush bumped headGen from %d to %d", tc.name, genAtB2, pool.headGen)
			}

			// Stale PruneExpired(T+18s) must NOT evict txValid.
			if evicted := pool.PruneExpired(baseMs + 18_000); evicted != 0 {
				t.Fatalf("%s: stale PruneExpired(T+18s) after delayed ReorgRePush evicted %d, want 0", tc.name, evicted)
			}
			if pool.Get(txValid.Hash()) == nil {
				t.Fatalf("%s: txValid evicted by stale PruneExpired(T+18s) after delayed ReorgRePush", tc.name)
			}

			// Full-pool on-demand sweep (for capped pools) must also NOT evict txValid.
			if tc.opt != nil {
				curNow = curNow.Add(poolFullOnDemandSweepInterval + time.Second)
				if err := pool.Add(txExtra); err != ErrPoolFull {
					t.Fatalf("%s: full-pool Add after delayed ReorgRePush = %v, want ErrPoolFull", tc.name, err)
				}
				if pool.Get(txValid.Hash()) == nil {
					t.Fatalf("%s: full-pool Add falsely evicted txValid after delayed ReorgRePush", tc.name)
				}
			}

			// Release Switch 2 deferred OnBlock(C1, C2, C3): txValid survives at T+9s.
			pool.OnBlock(c1)
			pool.OnBlock(c2)
			pool.OnBlock(c3)
			if pool.Get(txValid.Hash()) == nil {
				t.Fatalf("%s: txValid missing after Switch 2 OnBlock(C1..C3)", tc.name)
			}
		}

		// Equal-height stale ReorgRePush([A1], [B1, B2, B3 (T+18s)]) arriving after
		// OnBlock(C3 (T+9s)) must NOT overwrite C3's head/clock/headGen, while still
		// re-admitting dropped-only candidate droppedTx independently.
		pool := New()
		pool.nowFunc = func() time.Time { return now }
		pool.OnBlock(a1)
		pool.OnBlock(c1)
		pool.OnBlock(c2)
		pool.OnBlock(c3)
		genAtC3 := pool.headGen

		reAdded := pool.ReorgRePush([]*types.Block{a1}, []*types.Block{b1, b2, b3}, nil)
		if reAdded != 1 {
			t.Fatalf("stale equal-height ReorgRePush reAdded = %d, want 1", reAdded)
		}
		if pool.Get(droppedTx.Hash()) == nil {
			t.Fatal("stale equal-height ReorgRePush did not re-admit dropped-only candidate")
		}
		if pool.lastHeadNum != 3 || pool.lastHeadHash != c3.Hash() || pool.lastHeadTimeMs != baseMs+9_000 || pool.headGen != genAtC3 {
			t.Fatalf("stale equal-height ReorgRePush clobbered C3 head: got (num=%d hash=%x ts=%d gen=%d), want (3 %x %d %d)",
				pool.lastHeadNum, pool.lastHeadHash, pool.lastHeadTimeMs, pool.headGen, c3.Hash(), baseMs+9_000, genAtC3)
		}
	})

	// Unavailable live-head reader returning 0 must retain conservative
	// same-generation protection (CHAIN-09 P3).
	t.Run("unavailable_live_head_reader_preserves_protection", func(t *testing.T) {
		curNow := now
		pool := New(
			WithCanonicalHeadTimeFunc(func() int64 { return 0 }),
			WithMaxSize(1),
			WithNowFunc(func() time.Time { return curNow }),
		)
		dropped := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: baseMs + 18_000}},
		})
		pool.OnBlock(dropped)
		txValid := makeTxWithExpiration(24, 400, baseMs+15_000)
		txExtra := makeTxWithExpiration(25, 500, baseMs+30_000)
		if err := pool.Add(txValid); err != nil {
			t.Fatal(err)
		}
		if evicted := pool.PruneExpired(baseMs + 18_000); evicted != 0 {
			t.Fatalf("PruneExpired with unavailable reader (0) evicted %d, want 0", evicted)
		}
		curNow = curNow.Add(poolFullOnDemandSweepInterval + time.Second)
		if err := pool.Add(txExtra); err != ErrPoolFull {
			t.Fatalf("full-pool Add with unavailable reader (0) = %v, want ErrPoolFull", err)
		}
		if pool.Get(txValid.Hash()) == nil {
			t.Fatal("unavailable reader (0) disabled same-generation protection and evicted txValid")
		}
	})

	// Reused dropped block during delayed ReorgRePush (CHAIN-09 R5 P1-1):
	// 1. Insert A1 (T+3s); Switch 1 (A1 -> B1, B2 at T+18s) delivers OnBlock(B1, B2),
	//    delaying async ReorgRePush([A1], [B1, B2]).
	// 2. Switch 2 reuses A1 (A1 -> C2 -> C3 at T+9s): OnBlock(A1) runs (setting
	//    lastHeadHash = A1, headGen = g) and pauses right before OnBlock(C2).
	// 3. Valid tx (exp T+15s) enters pool at admittedHeadGen = g.
	// 4. Delayed Switch-1 ReorgRePush([A1], [B1, B2]) resumes: even though A1 is
	//    in dropped, B2 was already observed in seenHeadSet, so head/headGen MUST
	//    remain at (A1, T+3s, g) while candidate re-admission stays independent.
	t.Run("reused_dropped_block_delayed_reorg_repush_does_not_reinstall_obsolete_head", func(t *testing.T) {
		droppedCandidate := makeTxWithExpiration(26, 100, baseMs+30_000)
		a1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 3_000}},
		})
		a1WithTx := types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 3_000}},
			Transactions: []*corepb.Transaction{droppedCandidate.Proto()},
		})
		b1 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: baseMs + 12_000}},
		})
		b2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: baseMs + 18_000, ParentHash: b1.Hash().Bytes()}},
		})
		c2 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2, Timestamp: baseMs + 6_000, ParentHash: a1.Hash().Bytes()}},
		})
		c3 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 3, Timestamp: baseMs + 9_000, ParentHash: c2.Hash().Bytes()}},
		})
		c4 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 4, Timestamp: baseMs + 15_000, ParentHash: c3.Hash().Bytes()}},
		})

		txValid := makeTxWithExpiration(27, 200, baseMs+15_000)
		txExtra := makeTxWithExpiration(28, 300, baseMs+30_000)
		txValidSize := int64(proto.Size(txValid.Proto()))

		for _, tc := range []struct {
			name string
			opt  Option
		}{
			{"default_stale_prune", nil},
			{"maxSize", WithMaxSize(1)},
			{"maxBytes", WithMaxBytes(txValidSize)},
		} {
			curNow := now
			var opts []Option
			if tc.opt != nil {
				opts = append(opts, tc.opt)
			}
			opts = append(opts, WithNowFunc(func() time.Time { return curNow }))
			pool := New(opts...)

			// Initial A1, then Switch 1 (A1 -> B1, B2 at T+18s).
			pool.OnBlock(a1)
			pool.OnBlock(b1)
			pool.OnBlock(b2)

			// Switch 2 reuses A1: OnBlock(A1) runs and pauses right before OnBlock(C2).
			pool.OnBlock(a1)
			genAtA1 := pool.headGen

			if err := pool.Add(txValid); err != nil {
				t.Fatalf("%s: Add txValid: %v", tc.name, err)
			}

			// Delayed Switch-1 ReorgRePush([A1], [B1, B2]) resumes while lastHeadHash == A1.
			_ = pool.ReorgRePush([]*types.Block{a1}, []*types.Block{b1, b2}, nil)
			if pool.lastHeadHash != a1.Hash() || pool.lastHeadTimeMs != baseMs+3_000 || pool.headGen != genAtA1 {
				t.Fatalf("%s: delayed ReorgRePush reinstalled obsolete B2 head: got (hash=%x ts=%d gen=%d), want (A1=%x ts=%d gen=%d)",
					tc.name, pool.lastHeadHash, pool.lastHeadTimeMs, pool.headGen, a1.Hash(), baseMs+3_000, genAtA1)
			}
			if evicted := pool.PruneExpired(baseMs + 18_000); evicted != 0 {
				t.Fatalf("%s: stale PruneExpired(T+18s) evicted %d, want 0", tc.name, evicted)
			}
			if pool.Get(txValid.Hash()) == nil {
				t.Fatalf("%s: txValid evicted by stale PruneExpired(T+18s)", tc.name)
			}
			if tc.opt != nil {
				curNow = curNow.Add(poolFullOnDemandSweepInterval + time.Second)
				if err := pool.Add(txExtra); err != ErrPoolFull {
					t.Fatalf("%s: full-pool Add = %v, want ErrPoolFull", tc.name, err)
				}
				if pool.Get(txValid.Hash()) == nil {
					t.Fatalf("%s: full-pool Add falsely evicted txValid", tc.name)
				}
			}

			// Finish Switch 2 OnBlock(C2, C3): txValid survives; C4 (T+15s) evicts it.
			pool.OnBlock(c2)
			pool.OnBlock(c3)
			if pool.Get(txValid.Hash()) == nil {
				t.Fatalf("%s: txValid missing after OnBlock(C2, C3)", tc.name)
			}
			pool.OnBlock(c4)
			if pool.Get(txValid.Hash()) != nil {
				t.Fatalf("%s: txValid not evicted on C4 (T+15s)", tc.name)
			}
		}

		// Verify candidate re-admission remains independent when seenHeadSet fences head reset,
		// and verify seenHeadSet stays bounded at seenHeadHashCap across >cap blocks.
		poolCap := New()
		poolCap.nowFunc = func() time.Time { return now }
		poolCap.OnBlock(a1WithTx)
		poolCap.OnBlock(b1)
		poolCap.OnBlock(b2)
		poolCap.OnBlock(a1)
		genBefore := poolCap.headGen
		if reAdded := poolCap.ReorgRePush([]*types.Block{a1WithTx}, []*types.Block{b1, b2}, nil); reAdded != 1 {
			t.Fatalf("fenced ReorgRePush reAdded = %d, want 1", reAdded)
		}
		if poolCap.headGen != genBefore || poolCap.lastHeadHash != a1.Hash() {
			t.Fatalf("fenced ReorgRePush mutated head/gen: hash=%x gen=%d", poolCap.lastHeadHash, poolCap.headGen)
		}
		for i := int64(10); i < int64(10+seenHeadHashCap+64); i++ {
			blk := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: i, Timestamp: baseMs + i*3_000}},
			})
			poolCap.OnBlock(blk)
		}
		if len(poolCap.seenHeadSet) != seenHeadHashCap || len(poolCap.seenHeadRing) != seenHeadHashCap {
			t.Fatalf("seenHeadSet/Ring size = (%d, %d), want (%d, %d)",
				len(poolCap.seenHeadSet), len(poolCap.seenHeadRing), seenHeadHashCap, seenHeadHashCap)
		}
	})

	// Deep-fork ring-overflow boundary regression (CHAIN-09 R6 P1-1):
	// Verify BOTH 1,023-block (within seenHeadRing) AND 1,024-block (evicts B1025
	// from seenHeadRing!) reorgs fence a delayed Switch-1 ReorgRePush via
	// maxHeadNum + forkReplayActive across stale PruneExpired, full maxSize, and
	// full maxBytes sweeps—including when paused before C_{N+1} OR after C_{N+1}
	// before C_{N+2}—while keeping candidate re-admission independent.
	for _, prefixLen := range []int{seenHeadHashCap - 1, seenHeadHashCap} {
		t.Run(fmt.Sprintf("deep_fork_ring_boundary_%d_blocks", prefixLen), func(t *testing.T) {
			const tsB = int64(9_234_000)
			const tsValidExp = int64(9_225_000)
			const tsC = int64(9_219_000)

			droppedCandidate := makeTxWithExpiration(29, 100, baseMs+9_500_000)
			// Build A1..A{prefixLen} ending at T + (tsC - 6s) so aTip is within
			// recentMinedMaxBlockAge of liveNow and OnBlock(aTip) records
			// droppedCandidate in recentMinedA.
			aChain := make([]*types.Block, prefixLen)
			aChainWithTx := make([]*types.Block, prefixLen)
			var prevHash []byte
			for i := 0; i < prefixLen; i++ {
				num := int64(i + 1)
				ts := baseMs + (tsC - 6_000) - int64(prefixLen-1-i)*3_000
				b := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
						Number:     num,
						Timestamp:  ts,
						ParentHash: prevHash,
					}},
				})
				aChain[i] = b
				if i == prefixLen-1 {
					aChainWithTx[i] = types.NewBlockFromPB(&corepb.Block{
						BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
							Number:     num,
							Timestamp:  ts,
							ParentHash: prevHash,
						}},
						Transactions: []*corepb.Transaction{droppedCandidate.Proto()},
					})
				} else {
					aChainWithTx[i] = b
				}
				prevHash = b.Hash().Bytes()
			}

			bLen := prefixLen + 1
			bChain := make([]*types.Block, bLen)
			prevHash = nil
			for i := 0; i < bLen; i++ {
				num := int64(i + 1)
				ts := baseMs + num*3_000 + 1_000 // distinct hashes from A
				if i == bLen-1 {
					ts = baseMs + tsB
				}
				b := types.NewBlockFromPB(&corepb.Block{
					BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
						Number:     num,
						Timestamp:  ts,
						ParentHash: prevHash,
					}},
				})
				bChain[i] = b
				prevHash = b.Hash().Bytes()
			}
			bTip := bChain[len(bChain)-1]
			aTip := aChain[len(aChain)-1]

			cMid := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
					Number:     int64(prefixLen + 1),
					Timestamp:  baseMs + tsC - 3_000,
					ParentHash: aTip.Hash().Bytes(),
				}},
			})
			cTip := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
					Number:     int64(prefixLen + 2),
					Timestamp:  baseMs + tsC,
					ParentHash: cMid.Hash().Bytes(),
				}},
			})
			cNext := types.NewBlockFromPB(&corepb.Block{
				BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
					Number:     int64(prefixLen + 3),
					Timestamp:  baseMs + tsValidExp,
					ParentHash: cTip.Hash().Bytes(),
				}},
			})

			txValid := makeTxWithExpiration(30, 200, baseMs+tsValidExp)
			txExtra := makeTxWithExpiration(31, 300, baseMs+9_500_000)
			txValidSize := int64(proto.Size(txValid.Proto()))
			liveNow := time.UnixMilli(baseMs + tsB + 2_000)

			for _, tc := range []struct {
				name string
				opt  Option
			}{
				{"default_stale_prune", nil},
				{"maxSize", WithMaxSize(1)},
				{"maxBytes", WithMaxBytes(txValidSize)},
			} {
				curNow := liveNow
				var opts []Option
				if tc.opt != nil {
					opts = append(opts, tc.opt)
				}
				opts = append(opts, WithNowFunc(func() time.Time { return curNow }))
				pool := New(opts...)

				// 1. Apply A1..A{prefixLen}, then Switch 1 (A -> B1..B{prefixLen+1}).
				for _, b := range aChain {
					pool.OnBlock(b)
				}
				for _, b := range bChain {
					pool.OnBlock(b)
				}
				if pool.maxHeadNum != uint64(bLen) || pool.forkReplayActive {
					t.Fatalf("%s: after Switch 1 (maxHeadNum=%d, forkReplayActive=%v), want (%d, false)",
						tc.name, pool.maxHeadNum, pool.forkReplayActive, bLen)
				}

				// 2. Switch 2 replays A1..A{prefixLen} and pauses right before C_{prefixLen+1}.
				for _, b := range aChain {
					pool.OnBlock(b)
				}
				if prefixLen == seenHeadHashCap {
					if _, stillSeen := pool.seenHeadSet[bTip.Hash()]; stillSeen {
						t.Fatalf("%s: precondition failed: expected B%d to be evicted from %d-entry seenHeadRing",
							tc.name, bLen, seenHeadHashCap)
					}
				}
				if pool.maxHeadNum != uint64(bLen) || !pool.forkReplayActive {
					t.Fatalf("%s: during Switch 2 replay (maxHeadNum=%d, forkReplayActive=%v), want (%d, true)",
						tc.name, pool.maxHeadNum, pool.forkReplayActive, bLen)
				}

				genBefore := pool.headGen
				if err := pool.Add(txValid); err != nil {
					t.Fatalf("%s: Add txValid: %v", tc.name, err)
				}

				// 3. Delayed Switch-1 ReorgRePush([A...], [B...]) resumes AFTER B{bLen} was evicted!
				_ = pool.ReorgRePush(aChain, bChain, nil)
				if pool.lastHeadHash != aTip.Hash() || pool.headGen != genBefore {
					t.Fatalf("%s: delayed Switch-1 ReorgRePush overtook ring-overflow replay: hash=%x gen=%d (want A%d=%x gen=%d)",
						tc.name, pool.lastHeadHash, pool.headGen, prefixLen, aTip.Hash(), genBefore)
				}
				if evicted := pool.PruneExpired(baseMs + tsB); evicted != 0 {
					t.Fatalf("%s: stale PruneExpired(tsB) evicted %d, want 0", tc.name, evicted)
				}
				if pool.Get(txValid.Hash()) == nil {
					t.Fatalf("%s: txValid evicted by stale PruneExpired(tsB)", tc.name)
				}
				if tc.opt != nil {
					curNow = curNow.Add(poolFullOnDemandSweepInterval + time.Second)
					if err := pool.Add(txExtra); err != ErrPoolFull {
						t.Fatalf("%s: full-pool Add = %v, want ErrPoolFull", tc.name, err)
					}
					if pool.Get(txValid.Hash()) == nil {
						t.Fatalf("%s: full-pool Add falsely evicted txValid", tc.name)
					}
				}

				// 4. Pausing after OnBlock(cMid) (height == maxHeadNum) MUST STILL keep forkReplayActive=true and fence Switch-1.
				pool.OnBlock(cMid)
				if !pool.forkReplayActive || pool.maxHeadNum != uint64(bLen) {
					t.Fatalf("%s: after cMid (maxHeadNum=%d, forkReplayActive=%v), want (%d, true)",
						tc.name, pool.maxHeadNum, pool.forkReplayActive, bLen)
				}
				genAtCMid := pool.headGen
				_ = pool.ReorgRePush(aChain, bChain, nil)
				if pool.lastHeadHash != cMid.Hash() || pool.headGen != genAtCMid {
					t.Fatalf("%s: delayed Switch-1 ReorgRePush clobbered cMid: hash=%x gen=%d", tc.name, pool.lastHeadHash, pool.headGen)
				}

				// 5. Finishing OnBlock(cTip) advances maxHeadNum and clears forkReplayActive; txValid survives, then cNext evicts it.
				pool.OnBlock(cTip)
				if pool.maxHeadNum != uint64(prefixLen+2) || pool.forkReplayActive {
					t.Fatalf("%s: after cTip (maxHeadNum=%d, forkReplayActive=%v), want (%d, false)",
						tc.name, pool.maxHeadNum, pool.forkReplayActive, prefixLen+2)
				}
				if pool.Get(txValid.Hash()) == nil {
					t.Fatalf("%s: txValid missing after OnBlock(cTip)", tc.name)
				}
				pool.OnBlock(cNext)
				if pool.Get(txValid.Hash()) != nil {
					t.Fatalf("%s: txValid not evicted on cNext (tsValidExp)", tc.name)
				}
			}

			// Verify candidate re-admission remains independent after ring eviction
			// fences head reset, and verify droppedCandidate was genuinely mined in
			// recentMinedA (rejected as ErrAlreadyKnown before ReorgRePush).
			poolCand := New(WithNowFunc(func() time.Time { return liveNow }))
			for _, b := range aChainWithTx {
				poolCand.OnBlock(b)
			}
			if !poolCand.IsKnown(droppedCandidate.Hash()) || poolCand.Get(droppedCandidate.Hash()) != nil {
				t.Fatal("precondition: droppedCandidate must be recorded in recentMinedA before ReorgRePush")
			}
			for _, b := range bChain {
				poolCand.OnBlock(b)
			}
			for _, b := range aChain {
				poolCand.OnBlock(b)
			}
			// Duplicate OnBlock(aTip) during genuine fork replay MUST preserve
			// forkReplayActive=true and keep delayed Switch-1 callback fenced.
			poolCand.OnBlock(aTip)
			if !poolCand.forkReplayActive {
				t.Fatal("duplicate OnBlock during fork replay unexpectedly cleared forkReplayActive")
			}
			genCand := poolCand.headGen
			if reAdded := poolCand.ReorgRePush(aChainWithTx, bChain, nil); reAdded != 1 {
				t.Fatalf("ring-eviction fenced ReorgRePush reAdded = %d, want 1", reAdded)
			}
			if poolCand.Get(droppedCandidate.Hash()) == nil {
				t.Fatal("ring-eviction fenced ReorgRePush failed to re-admit droppedCandidate")
			}
			if poolCand.lastHeadHash != aTip.Hash() || poolCand.headGen != genCand {
				t.Fatalf("ring-eviction fenced ReorgRePush mutated head/gen: hash=%x gen=%d", poolCand.lastHeadHash, poolCand.headGen)
			}
		})
	}

	// Duplicate current-head redelivery (CHAIN-09 R7 P2-1):
	// 1. Duplicate OnBlock(A50) must NOT flip forkReplayActive=true, so a
	//    subsequent fresh direct equal-height ReorgRePush([A50], [B50]) still
	//    resets head and advances headGen (enabling PruneExpired, maxSize, and
	//    maxBytes eviction of entries expired at B50).
	// 2. Direct ReorgRePush([A50], [B50]) followed by matching OnBlock(B50) must
	//    also keep forkReplayActive=false so a fresh direct ReorgRePush([B50], [C50])
	//    resets head cleanly.
	t.Run("duplicate_head_redelivery_preserves_direct_equal_height_reorg_repush", func(t *testing.T) {
		a50 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 50, Timestamp: baseMs + 18_000}},
		})
		b50 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 50, Timestamp: baseMs + 6_000}},
		})
		c50 := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 50, Timestamp: baseMs + 4_000}},
		})

		txKeep := makeTxWithExpiration(32, 100, baseMs+15_000)
		txOld := makeTxWithExpiration(33, 200, baseMs+5_000)
		txExtra := makeTxWithExpiration(34, 300, baseMs+30_000)
		txOldSize := int64(proto.Size(txOld.Proto()))

		// 1a. Duplicate OnBlock(A50) -> fresh direct ReorgRePush([A50], [B50]):
		//     verify PruneExpired(0), maxSize, and maxBytes all see the reset.
		for _, tc := range []struct {
			name string
			opt  Option
		}{
			{"prune", nil},
			{"maxSize", WithMaxSize(1)},
			{"maxBytes", WithMaxBytes(txOldSize)},
		} {
			curNow := now
			var opts []Option
			if tc.opt != nil {
				opts = append(opts, tc.opt)
			}
			opts = append(opts, WithNowFunc(func() time.Time { return curNow }))
			pool := New(opts...)

			pool.OnBlock(a50)
			pool.OnBlock(a50) // duplicate delivery of identical current head
			if pool.forkReplayActive {
				t.Fatalf("%s: duplicate OnBlock(A50) unexpectedly set forkReplayActive=true", tc.name)
			}
			if err := pool.Add(txOld); err != nil {
				t.Fatalf("%s: Add txOld: %v", tc.name, err)
			}
			if tc.opt == nil {
				if err := pool.Add(txKeep); err != nil {
					t.Fatalf("%s: Add txKeep: %v", tc.name, err)
				}
			}

			genBefore := pool.headGen
			_ = pool.ReorgRePush([]*types.Block{a50}, []*types.Block{b50}, nil)
			if pool.lastHeadHash != b50.Hash() || pool.lastHeadTimeMs != baseMs+6_000 || pool.headGen != genBefore+1 || pool.forkReplayActive {
				t.Fatalf("%s: direct ReorgRePush after duplicate OnBlock(A50) failed: hash=%x ts=%d gen=%d replay=%v",
					tc.name, pool.lastHeadHash, pool.lastHeadTimeMs, pool.headGen, pool.forkReplayActive)
			}
			if tc.opt == nil {
				if evicted := pool.PruneExpired(0); evicted != 1 {
					t.Fatalf("prune: PruneExpired(0) evicted %d, want 1 (txOld)", evicted)
				}
				if pool.Get(txOld.Hash()) != nil || pool.Get(txKeep.Hash()) == nil {
					t.Fatal("prune: expected txOld evicted and txKeep retained at B50 (T+6s)")
				}
			} else {
				curNow = curNow.Add(poolFullOnDemandSweepInterval + time.Second)
				if err := pool.Add(txExtra); err != nil {
					t.Fatalf("%s: Add txExtra should evict expired txOld and succeed, got %v", tc.name, err)
				}
				if pool.Get(txOld.Hash()) != nil || pool.Get(txExtra.Hash()) == nil {
					t.Fatalf("%s: expected expired txOld evicted and txExtra admitted", tc.name)
				}
			}
		}

		// 2. Direct ReorgRePush([A50], [B50]) -> matching OnBlock(B50) -> fresh direct ReorgRePush([B50], [C50]).
		pool := New(WithNowFunc(func() time.Time { return now }))
		pool.OnBlock(a50)
		_ = pool.ReorgRePush([]*types.Block{a50}, []*types.Block{b50}, nil)
		if pool.lastHeadHash != b50.Hash() || pool.forkReplayActive {
			t.Fatalf("after A50->B50: hash=%x replay=%v", pool.lastHeadHash, pool.forkReplayActive)
		}
		pool.OnBlock(b50) // matching OnBlock for the already-recorded current head B50
		if pool.forkReplayActive {
			t.Fatal("matching OnBlock(B50) after direct ReorgRePush unexpectedly set forkReplayActive=true")
		}
		genBeforeC := pool.headGen
		_ = pool.ReorgRePush([]*types.Block{b50}, []*types.Block{c50}, nil)
		if pool.lastHeadHash != c50.Hash() || pool.lastHeadTimeMs != baseMs+4_000 || pool.headGen != genBeforeC+1 || pool.forkReplayActive {
			t.Fatalf("direct ReorgRePush([B50], [C50]) after matching OnBlock(B50) failed: hash=%x ts=%d gen=%d replay=%v",
				pool.lastHeadHash, pool.lastHeadTimeMs, pool.headGen, pool.forkReplayActive)
		}
	})
}

// TestTxPool_MaxBytesEnforcementAndAccounting verifies CHAIN-19:
// aggregate byte cap enforcement, exact TotalBytes accounting across Add,
// Remove, RemoveBatch, OnBlock, and expiration eviction, plus re-admission.
func TestTxPool_MaxBytesEnforcementAndAccounting(t *testing.T) {
	now := time.Unix(1_796_300_000, 0)
	makeSizedTx := func(from byte, amount int64, padBytes int) *types.Transaction {
		tx := makeTx(from, amount)
		tx.Proto().RawData.Data = bytes.Repeat([]byte{from}, padBytes)
		return types.NewTransactionFromPB(tx.Proto())
	}

	tx1 := makeSizedTx(1, 100, 400)
	tx2 := makeSizedTx(2, 200, 400)
	tx3 := makeSizedTx(3, 300, 400)
	s1 := int64(proto.Size(tx1.Proto()))
	s2 := int64(proto.Size(tx2.Proto()))
	s3 := int64(proto.Size(tx3.Proto()))

	// Cap allows any two of these ~450B txs, rejects a third.
	pool := New(WithMaxBytes(s1 + s2 + 32))
	pool.nowFunc = func() time.Time { return now }

	if err := pool.Add(tx1); err != nil {
		t.Fatalf("Add tx1: %v", err)
	}
	if err := pool.Add(tx2); err != nil {
		t.Fatalf("Add tx2: %v", err)
	}
	if got := pool.TotalBytes(); got != s1+s2 {
		t.Fatalf("TotalBytes = %d, want %d", got, s1+s2)
	}
	if err := pool.Add(tx3); err != ErrPoolFull {
		t.Fatalf("Add tx3 over maxBytes = %v, want ErrPoolFull", err)
	}

	// Remove tx1 -> TotalBytes drops to s2 -> tx3 admitted.
	pool.Remove(tx1.Hash())
	if got := pool.TotalBytes(); got != s2 {
		t.Fatalf("TotalBytes after Remove = %d, want %d", got, s2)
	}
	if err := pool.Add(tx3); err != nil {
		t.Fatalf("Add tx3 after Remove: %v", err)
	}
	if got := pool.TotalBytes(); got != s2+s3 {
		t.Fatalf("TotalBytes after tx3 = %d, want %d", got, s2+s3)
	}

	// OnBlock removes tx2 -> TotalBytes drops to s3.
	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, Timestamp: now.UnixMilli()}},
		Transactions: []*corepb.Transaction{tx2.Proto()},
	})
	pool.OnBlock(blk)
	if got := pool.TotalBytes(); got != s3 {
		t.Fatalf("TotalBytes after OnBlock = %d, want %d", got, s3)
	}

	// RemoveBatch removes tx3 -> TotalBytes drops to 0.
	pool.RemoveBatch([]tcommon.Hash{tx3.Hash()})
	if got := pool.TotalBytes(); got != 0 {
		t.Fatalf("TotalBytes after RemoveBatch = %d, want 0", got)
	}

	// Timeout eviction frees byte budget for on-demand re-admission.
	tx4 := makeSizedTx(4, 400, 400)
	tx5 := makeSizedTx(5, 500, 400)
	tx6 := makeSizedTx(6, 600, 400)
	if err := pool.Add(tx4); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(tx5); err != nil {
		t.Fatal(err)
	}
	if err := pool.Add(tx6); err != ErrPoolFull {
		t.Fatalf("Add tx6 = %v, want ErrPoolFull", err)
	}
	now = now.Add(defaultPendingTimeout + 2*time.Second)
	if err := pool.Add(tx6); err != nil {
		t.Fatalf("Add tx6 after timeout sweep = %v, want nil", err)
	}
	if got, want := pool.TotalBytes(), int64(proto.Size(tx6.Proto())); got != want {
		t.Fatalf("TotalBytes after eviction+readmit = %d, want %d", got, want)
	}
}

func TestPendingSubCapsLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    int
		shielded bool
	}{
		{"shielded", 10, true}, {"pq", 1000, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1_800_000_000, 0)
			pool := New(WithNowFunc(func() time.Time { return now }))
			makeCandidate := func(n int) *types.Transaction {
				tx := makeTx(1, int64(n))
				if tc.shielded {
					tx.Contract().Type = corepb.Transaction_Contract_ShieldedTransferContract
					tx.Contract().Parameter, _ = anypb.New(&contractpb.ShieldedTransferContract{})
				} else {
					tx.Proto().PqAuthSig = []*corepb.PQAuthSig{{Scheme: corepb.PQScheme_FN_DSA_512}}
				}
				return tx
			}
			for i := range tc.limit {
				if err := pool.Add(makeCandidate(i)); err != nil {
					t.Fatalf("entry %d: %v", i, err)
				}
			}
			if pool.Add(makeCandidate(1)) != ErrAlreadyKnown || pool.Add(makeCandidate(tc.limit)) != ErrPoolFull {
				t.Fatal("duplicate or overflow accepted")
			}
			if err := pool.Add(makeTx(7, 99)); err != nil {
				t.Fatal("unrelated transaction rejected", err)
			}
			pool.Remove(makeCandidate(0).Hash())
			if err := pool.Add(makeCandidate(tc.limit)); err != nil {
				t.Fatal(err)
			}
			block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1}}, Transactions: []*corepb.Transaction{makeCandidate(1).Proto()}})
			pool.OnBlock(block)
			if err := pool.Add(makeCandidate(tc.limit + 1)); err != nil {
				t.Fatal(err)
			}
			if n := pool.ReorgRePush([]*types.Block{block}, nil, nil); n != 0 {
				t.Fatal("reorg bypassed sub-cap")
			}
			pool.RemoveBatch([]tcommon.Hash{makeCandidate(2).Hash()})
			if n := pool.ReorgRePush([]*types.Block{block}, nil, nil); n != 1 {
				t.Fatal("vacated slot unavailable")
			}
			now = now.Add(2 * time.Minute)
			pool.PruneExpired(0)
			if pool.pendingShielded != 0 || pool.pendingPQ != 0 || pool.Count() != 0 || pool.TotalBytes() != 0 {
				t.Fatal("counters survived eviction")
			}
		})
	}
}

func TestPoolCanonicalHashAndOuterSanitization(t *testing.T) {
	tx := makeTx(1, 10)
	tx.Proto().ProtoReflect().SetUnknown([]byte{0x78, 10})
	tx.Proto().RawData.ProtoReflect().SetUnknown([]byte{0xf8, 1, 1, 0xf0, 1, 0x82, 0})
	other := makeTx(1, 10)
	other.Proto().RawData.ProtoReflect().SetUnknown([]byte{0xf0, 1, 2, 0xf8, 1, 1})
	pool := New()
	if err := pool.Add(tx); err != nil {
		t.Fatal(err)
	}
	h := other.Hash()
	stored := pool.Get(h)
	if stored == nil || len(stored.Proto().ProtoReflect().GetUnknown()) != 0 || !stored.HasUnknownWireFields() || pool.Add(other) != ErrAlreadyKnown {
		t.Fatal("canonical ID or sanitization mismatch")
	}
	block := types.NewBlockFromPB(&corepb.Block{Transactions: []*corepb.Transaction{other.Proto()}})
	pool.OnBlock(block)
	if pool.Count() != 0 || !pool.IsKnown(h) {
		t.Fatal("canonical ID not mined")
	}
	dropped := types.NewBlockFromPB(&corepb.Block{Transactions: []*corepb.Transaction{tx.Proto()}})
	if pool.ReorgRePush([]*types.Block{dropped}, nil, nil) != 1 || pool.Get(h) == nil {
		t.Fatal("canonical re-push failed")
	}
}

func TestReorgRePushConcurrentOnBlock(t *testing.T) {
	for _, validationErr := range []error{nil, fmt.Errorf("expired")} {
		for _, stamp := range []int64{1000, 1_600_000_000_000} {
			tx := makeTx(4, 777)
			block := types.NewBlockFromPB(&corepb.Block{
				BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 10, Timestamp: stamp}},
				Transactions: []*corepb.Transaction{tx.Proto()},
			})
			pool := New()
			pool.OnBlock(block)
			started, resume, done := make(chan struct{}), make(chan struct{}), make(chan int)
			go func() {
				done <- pool.ReorgRePush([]*types.Block{block}, nil, func(*types.Transaction) error {
					close(started)
					<-resume
					return validationErr
				})
			}()
			<-started
			pool.OnBlock(block)
			close(resume)
			if n := <-done; n != 0 || pool.Get(tx.Hash()) != nil || !pool.IsKnown(tx.Hash()) || pool.Add(tx) != ErrAlreadyKnown {
				t.Fatalf("re-mined transaction re-admitted, n=%d validation=%v timestamp=%d", n, validationErr, stamp)
			}
		}
	}
}
