package jsonrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/ratelimit"
	"github.com/tronprotocol/go-tron/internal/rpc"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestHexHelpersExactFormatting(t *testing.T) {
	// Verify hexTopic32 matches fmt.Sprintf("0x%064x", b) for all edge lengths.
	for _, n := range []int{0, 1, 2, 15, 16, 31, 32, 33, 40} {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(i*17 + 3)
		}
		got := hexTopic32(b)
		want := fmt.Sprintf("0x%064x", b)
		if got != want {
			t.Fatalf("hexTopic32(len=%d) = %q, want %q", n, got, want)
		}
	}

	for _, v := range []uint64{0, 1, 15, 16, 255, 0xdeadbeef, ^uint64(0)} {
		if got, want := hexUint64(v), fmt.Sprintf("0x%x", v); got != want {
			t.Fatalf("hexUint64(%d) = %q, want %q", v, got, want)
		}
	}
}

func TestFilterManagerBoundsAndCaps(t *testing.T) {
	backend := new(countingFilterBackend)
	fm := NewFilterManager(backend)
	fm.SetLimits(3, 2) // max 3 filters, max 2 pending items per filter

	// 1. Exceeding maxFilters returns -32005 error for both log & block filters.
	f1, err := fm.NewBlockFilter()
	if err != nil {
		t.Fatalf("NewBlockFilter 1: %v", err)
	}
	from100 := uint64(100)
	to100 := uint64(100)
	f2, err := fm.NewLogFilter(LogFilter{FromBlock: &from100, ToBlock: &to100})
	if err != nil {
		t.Fatalf("NewLogFilter 2: %v", err)
	}
	block100 := filterFastPathBlock(1)
	block100.Proto().BlockHeader.RawData.Number = 100
	block100 = types.NewBlockFromPB(block100.Proto())
	targetHash := block100.Hash()
	f3, err := fm.NewLogFilter(LogFilter{BlockHash: &targetHash})
	if err != nil {
		t.Fatalf("NewLogFilter 3: %v", err)
	}
	if _, err := fm.NewBlockFilter(); err == nil {
		t.Fatal("expected error when exceeding maxFilters (block filter)")
	} else if coded, ok := err.(interface{ ErrorCode() int }); !ok || coded.ErrorCode() != codeRateLimited {
		t.Fatalf("expected error code %d, got %v", codeRateLimited, err)
	}
	if _, err := fm.NewLogFilter(LogFilter{}); err == nil {
		t.Fatal("expected error when exceeding maxFilters (log filter)")
	}

	// 2. Block bounds & blockHash filtering at exact cap (max 2 items): non-matching
	// logs/blocks must NOT trigger overflow.
	block99 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 99, Timestamp: 1000}},
	})
	block101 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 101, Timestamp: 2000}},
	})
	block100Alt := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: 9999}},
	})

	// Publish exactly 2 blocks for f1 (block99, block100) and 2 matching logs on block100 for f2/f3.
	fm.publish(FilterBlockEvent{Block: block99, Logs: []*RPCLog{{BlockNumber: "0x63"}}})
	fm.publish(FilterBlockEvent{Block: block100, Logs: []*RPCLog{
		{BlockNumber: "0x64", LogIndex: "0x0"},
		{BlockNumber: "0x64", LogIndex: "0x1"},
	}})

	// At exact cap=2, polling returns all 2 items with no overflow.
	ch1, err := fm.GetFilterChangesChecked(f1)
	if err != nil {
		t.Fatalf("f1 at exact cap failed: %v", err)
	}
	if hashes := ch1.([]string); len(hashes) != 2 {
		t.Fatalf("f1 pendingHashes len = %d, want 2", len(hashes))
	}

	// Out-of-range block 101 and mismatched blockHash block100Alt must NOT overflow f2/f3
	// even though f2/f3 are already at cap=2.
	fm.publish(FilterBlockEvent{Block: block101, Logs: []*RPCLog{{BlockNumber: "0x65", LogIndex: "0x0"}}})
	fm.publish(FilterBlockEvent{Block: block100Alt, Logs: []*RPCLog{{BlockNumber: "0x64", LogIndex: "0x9"}}})

	// f3 (exact blockHash=block100) still has exactly 2 logs and did NOT overflow!
	ch3, err := fm.GetFilterChangesChecked(f3)
	if err != nil {
		t.Fatalf("f3 unexpectedly overflowed on non-matching blocks: %v", err)
	}
	logs3 := ch3.([]*RPCLog)
	if len(logs3) != 2 || logs3[0].LogIndex != "0x0" || logs3[1].LogIndex != "0x1" {
		t.Fatalf("f3 logs = %+v, want 2 logs from exact blockHash only", logs3)
	}

	// f2 ([100, 100]) received 2 logs from block100 + 1 matching log from block100Alt -> OVERFLOW!
	// Verify pendingLogs memory was cleared on overflow.
	fm.mu.Lock()
	if f2State := fm.filters[f2]; f2State == nil || !f2State.overflowed || f2State.pendingLogs != nil {
		fm.mu.Unlock()
		t.Fatalf("f2 overflow state = %+v, want overflowed=true and pendingLogs=nil", f2State)
	}
	fm.mu.Unlock()

	// Polling overflowed f2 via GetFilterChangesChecked returns -32005 and deletes f2.
	if res, err := fm.GetFilterChangesChecked(f2); err == nil {
		t.Fatalf("expected -32005 overflow error for f2, got success: %+v", res)
	} else if coded, ok := err.(interface{ ErrorCode() int }); !ok || coded.ErrorCode() != codeRateLimited {
		t.Fatalf("expected error code %d for f2 overflow, got %T: %v", codeRateLimited, err, err)
	}
	if _, err := fm.GetFilterChangesChecked(f2); err == nil || !strings.Contains(err.Error(), "filter not found") {
		t.Fatalf("expected deleted f2 to return filter not found on re-poll, got %v", err)
	}

	// Exceeding cap on block filter f1 (already drained above, then 3 blocks published):
	fm.publish(FilterBlockEvent{Block: block99})
	fm.publish(FilterBlockEvent{Block: block100})
	fm.publish(FilterBlockEvent{Block: block101})
	fm.mu.Lock()
	if f1State := fm.filters[f1]; f1State == nil || !f1State.overflowed || f1State.pendingHashes != nil {
		fm.mu.Unlock()
		t.Fatalf("f1 overflow state = %+v, want overflowed=true and pendingHashes=nil", f1State)
	}
	fm.mu.Unlock()
	// Legacy bool GetFilterChanges must return (nil, false) and delete f1 rather than truncated hashes.
	if res, ok := fm.GetFilterChanges(f1); ok || res != nil {
		t.Fatalf("overflowed GetFilterChanges(f1) = (%+v, %v), want (nil, false)", res, ok)
	}
	if _, ok := fm.GetFilterChanges(f1); ok {
		t.Fatal("expected overflowed f1 to be deleted after GetFilterChanges")
	}

	// Publish block101 again — f3 (block100 hash, drained above) must stay empty.
	fm.publish(FilterBlockEvent{Block: block101, Logs: []*RPCLog{{BlockNumber: "0x65"}}})
	if ch3After, err := fm.GetFilterChangesChecked(f3); err != nil || len(ch3After.([]*RPCLog)) != 0 {
		t.Fatalf("f3 received mismatched blockHash log: %+v err=%v", ch3After, err)
	}
	fm.UninstallFilter(f3)

	// Non-matching log must NOT overflow a log filter sitting at exact cap=2.
	wantAddr := common.Address{0x41, 0xaa, 0xbb, 0xcc}
	otherAddr := common.Address{0x41, 0x11, 0x22, 0x33}
	fAddr, err := fm.NewLogFilter(LogFilter{Addresses: []common.Address{wantAddr}})
	if err != nil {
		t.Fatalf("NewLogFilter(addr): %v", err)
	}
	fm.publish(FilterBlockEvent{Block: block100, Logs: []*RPCLog{
		{Address: hex20(wantAddr[:]), BlockNumber: "0x64", LogIndex: "0x0"},
		{Address: hex20(wantAddr[:]), BlockNumber: "0x64", LogIndex: "0x1"},
		{Address: hex20(otherAddr[:]), BlockNumber: "0x64", LogIndex: "0x2"}, // non-matching!
	}})
	chAddr, err := fm.GetFilterChangesChecked(fAddr)
	if err != nil {
		t.Fatalf("non-matching 3rd log falsely overflowed fAddr: %v", err)
	}
	if len(chAddr.([]*RPCLog)) != 2 {
		t.Fatalf("fAddr logs len = %d, want 2", len(chAddr.([]*RPCLog)))
	}

	// Verify EthAPI.GetFilterChanges surfaces -32005 on overflow.
	ethAPI := NewEthAPI(backend, fm)
	fEth, err := fm.NewBlockFilter()
	if err != nil {
		t.Fatalf("NewBlockFilter(eth): %v", err)
	}
	fm.publish(FilterBlockEvent{Block: block99})
	fm.publish(FilterBlockEvent{Block: block100})
	fm.publish(FilterBlockEvent{Block: block101})
	if _, err := ethAPI.GetFilterChanges(fEth); err == nil {
		t.Fatal("EthAPI.GetFilterChanges expected overflow error")
	} else if coded, ok := err.(interface{ ErrorCode() int }); !ok || coded.ErrorCode() != codeRateLimited {
		t.Fatalf("EthAPI.GetFilterChanges overflow code = %T %v, want %d", err, err, codeRateLimited)
	}
}

func TestCompiledLogFilterMatchesParity(t *testing.T) {
	// Test both small slice path (<=4 addrs, <=8 topics) and map-set path (>4 addrs, >8 topics).
	var addrs []common.Address
	for i := 1; i <= 10; i++ {
		var a common.Address
		a[0] = common.AddressPrefixMainnet
		a[20] = byte(i)
		addrs = append(addrs, a)
	}
	var topics []common.Hash
	for i := 1; i <= 12; i++ {
		var h common.Hash
		h[31] = byte(i)
		topics = append(topics, h)
	}

	filters := []LogFilter{
		{Addresses: addrs[:2], Topics: [][]common.Hash{topics[:2], nil, {topics[3]}}},
		{Addresses: addrs, Topics: [][]common.Hash{topics, nil, {topics[11]}}},
	}
	samples := []*RPCLog{
		{Address: hex20(addrs[0][:]), Topics: []string{hexHash(topics[0]), hexHash(topics[9]), hexHash(topics[3])}},
		{Address: hex20(addrs[9][:]), Topics: []string{hexHash(topics[10]), hexHash(topics[0]), hexHash(topics[11])}},
		{Address: hex20(addrs[9][:]), Topics: []string{hexHash(topics[10]), hexHash(topics[0])}}, // missing topic[2]
		{Address: zeroAddressHex, Topics: []string{hexHash(topics[0]), hexHash(topics[0]), hexHash(topics[3])}},
	}
	for fi, lf := range filters {
		cf := compileLogFilter(&lf)
		for si, log := range samples {
			got := cf.matchesLog(log)
			want := matchesLogFilter(log, &lf)
			if got != want {
				t.Fatalf("filter %d sample %d: compiled=%v want=%v", fi, si, got, want)
			}
		}
	}

	// Defect 5b: wildcard nil topic slots require log.Topics to have at least i+1 entries.
	tA := topics[0]
	tB := topics[1]
	wildcardCases := []struct {
		name      string
		topics    [][]common.Hash
		logTopics []string
		want      bool
	}{
		{"single_null_vs_empty", [][]common.Hash{nil}, nil, false},
		{"single_null_vs_one", [][]common.Hash{nil}, []string{hexHash(tA)}, true},
		{"A_null_vs_A", [][]common.Hash{{tA}, nil}, []string{hexHash(tA)}, false},
		{"A_null_vs_A_B", [][]common.Hash{{tA}, nil}, []string{hexHash(tA), hexHash(tB)}, true},
		{"empty_filter_vs_empty_log", nil, nil, true},
	}
	for _, tc := range wildcardCases {
		lf := LogFilter{Topics: tc.topics}
		cf := compileLogFilter(&lf)
		log := &RPCLog{Topics: tc.logTopics}
		if got := cf.matchesLog(log); got != tc.want {
			t.Fatalf("%s: compiled matchesLog = %v, want %v", tc.name, got, tc.want)
		}
		if got := matchesLogFilter(log, &lf); got != tc.want {
			t.Fatalf("%s: uncompiled matchesLogFilter = %v, want %v", tc.name, got, tc.want)
		}
	}
}

type noopSubBackend struct {
	Backend
	subCalls   atomic.Int32
	unsubCalls atomic.Int32
}

func (b *noopSubBackend) SubscribeBlocks(chan<- *types.Block)   { b.subCalls.Add(1) }
func (b *noopSubBackend) UnsubscribeBlocks(chan<- *types.Block) { b.unsubCalls.Add(1) }

func TestFilterManagerConcurrentSetLimitsAndLifecycleRace(t *testing.T) {
	// Concurrent SetLimits + NewLogFilter/NewBlockFilter hitting capacity (Defect 4a).
	be := &noopSubBackend{}
	fm := NewFilterManager(be)
	fm.SetLimits(2, 4)

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				fm.SetLimits(1+(i%3), 2+(i%4))
			}
		}(g)
	}
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if id, err := fm.NewLogFilter(LogFilter{}); err == nil {
					fm.UninstallFilter(id)
				}
				if id, err := fm.NewBlockFilter(); err == nil {
					fm.UninstallFilter(id)
				}
			}
		}()
	}
	wg.Wait()

	// Concurrent Start/Stop lifecycle serialization + Start after Stop rejected (Defect 4b).
	for iter := 0; iter < 50; iter++ {
		lbe := &noopSubBackend{}
		lfm := NewFilterManager(lbe)
		var lwg sync.WaitGroup
		lwg.Add(3)
		go func() { defer lwg.Done(); lfm.Start() }()
		go func() { defer lwg.Done(); lfm.Stop() }()
		go func() { defer lwg.Done(); lfm.Stop() }()
		lwg.Wait()
		// Start after Stop must be a no-op (no leaked goroutine).
		subsBefore := lbe.subCalls.Load()
		lfm.Start()
		if lbe.subCalls.Load() != subsBefore {
			t.Fatalf("iter %d: Start() after Stop() unexpectedly subscribed", iter)
		}
		if lbe.subCalls.Load() != lbe.unsubCalls.Load() {
			t.Fatalf("iter %d: sub=%d != unsub=%d", iter, lbe.subCalls.Load(), lbe.unsubCalls.Load())
		}
	}
}

func TestSubscriptionManagerConcurrentNotifyRace(t *testing.T) {
	sm := newSubscriptionManager()
	block := filterFastPathBlock(25)
	addr := common.Address{0x41, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x05}
	topic := common.Hash{31: 0x09}
	logs := []*RPCLog{
		{Address: hex20(addr[:]), Topics: []string{hexHash(topic)}, Data: "0x01", BlockNumber: "0x2a"},
		{Address: zeroAddressHex, Topics: []string{hexHash(common.Hash{31: 0x01})}, Data: "0x02", BlockNumber: "0x2a"},
	}

	var delivered atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Concurrent subscribe/unsubscribe goroutines verifying delivery and post-unsubscribe silence.
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				select {
				case <-stop:
					return
				default:
				}
				ch := make(chan []byte, 256)
				id := fmt.Sprintf("sub-%d-%d", worker, i)
				var sub *wsSub
				if (worker+i)%2 == 0 {
					sub = &wsSub{id: id, kind: "newHeads", outCh: ch}
				} else {
					lf := &LogFilter{Addresses: []common.Address{addr}, Topics: [][]common.Hash{{topic}}}
					sub = &wsSub{id: id, kind: "logs", logFilter: lf, compiled: compileLogFilter(lf), outCh: ch}
				}
				sm.mu.Lock()
				sm.subs[id] = sub
				sm.mu.Unlock()

				// Trigger at least one direct notify while subscribed to guarantee deliveries.
				sm.notify(block, logs, false)

				// Remove subscription: after removeByID returns, zero new frames may be enqueued.
				sm.removeByID(id)
				for {
					select {
					case frame := <-ch:
						delivered.Add(1)
						var decoded map[string]any
						if err := json.Unmarshal(frame, &decoded); err != nil {
							t.Errorf("invalid push JSON: %v (%s)", err, frame)
						}
					default:
						goto drained
					}
				}
			drained:
				// Post-unsubscribe silence check while concurrent notify goroutines run.
				sm.notify(block, logs, false)
				select {
				case extra := <-ch:
					t.Errorf("received frame after removeByID(%s): %s", id, extra)
				default:
				}
			}
		}(g)
	}

	// Concurrent notify bursts.
	for n := 0; n < 4; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				sm.notify(block, logs, false)
			}
		}()
	}

	wg.Wait()
	close(stop)
	if delivered.Load() == 0 {
		t.Fatal("expected non-zero subscription deliveries during concurrent test")
	}
	if err := sm.Close(context.Background()); err != nil {
		t.Fatalf("sm.Close: %v", err)
	}
}

func makeBenchBlockAndInfos(txCount, logsPerTx int) (*types.Block, []*corepb.TransactionInfo, []*RPCLog) {
	owner := common.Address{0x41, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0x01}
	contract := common.Address{0x41, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0, 0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd1}

	txs := make([]*corepb.Transaction, txCount)
	sig := make([]byte, 65)
	sig[0] = 0x11
	sig[32] = 0x22
	sig[64] = 1
	for i := 0; i < txCount; i++ {
		trig := &contractpb.TriggerSmartContract{
			OwnerAddress:    owner[:],
			ContractAddress: contract[:],
			CallValue:       int64(i * 10),
			Data:            []byte{0xa9, 0x05, 0x9c, 0xbb, byte(i)},
		}
		param, _ := anypb.New(trig)
		txs[i] = &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Timestamp:  1_700_000_000_000 + int64(i),
				Expiration: 1_700_000_060_000 + int64(i),
				FeeLimit:   100_000_000,
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TriggerSmartContract,
					Parameter: param,
				}},
			},
			Signature: [][]byte{sig},
		}
	}

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:           1000,
				Timestamp:        1_700_000_000_000,
				ParentHash:       make([]byte, 32),
				TxTrieRoot:       make([]byte, 32),
				AccountStateRoot: make([]byte, 32),
				WitnessAddress:   owner[:],
			},
		},
		Transactions: txs,
	})

	infos := make([]*corepb.TransactionInfo, txCount)
	var rpcLogs []*RPCLog
	blockTxs := block.Transactions()
	for i, tx := range blockTxs {
		txLogs := make([]*corepb.TransactionInfo_Log, logsPerTx)
		for j := 0; j < logsPerTx; j++ {
			t0 := make([]byte, 32)
			t0[31] = byte((i + j) % 8)
			t1 := make([]byte, 32)
			t1[31] = byte(j)
			txLogs[j] = &corepb.TransactionInfo_Log{
				Address: contract[:],
				Topics:  [][]byte{t0, t1},
				Data:    []byte{0x01, 0x02, 0x03, 0x04},
			}
		}
		infos[i] = &corepb.TransactionInfo{
			Id:          tx.Hash().Bytes(),
			BlockNumber: int64(block.Number()),
			Result:      corepb.TransactionInfo_SUCESS,
			Receipt:     &corepb.ResourceReceipt{EnergyUsageTotal: 25000},
			Log:         txLogs,
		}
		rpcLogs = AppendFilterBlockLogs(rpcLogs, block, i, infos[i], false)
	}
	return block, infos, rpcLogs
}

// BenchmarkSubscriptionNotify benchmarks API-24: 100 newHeads + 100 logs
// subscribers over a 200-tx / 100-log block.
func BenchmarkSubscriptionNotify(b *testing.B) {
	block, _, allLogs := makeBenchBlockAndInfos(200, 1)
	logs := allLogs[:100]

	contract := common.Address{0x41, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0, 0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd1}

	sm := newSubscriptionManager()
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("0x%032x", i)
		sm.subs[id] = &wsSub{
			id:    id,
			kind:  "newHeads",
			outCh: make(chan []byte, 1), // non-blocking drop on full keeps bench steady-state
		}
	}
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("0x%032x", 1000+i)
		var t0 common.Hash
		t0[31] = byte(i % 8)
		lf := &LogFilter{
			Addresses: []common.Address{contract},
			Topics:    [][]common.Hash{{t0}},
		}
		sm.subs[id] = &wsSub{
			id:        id,
			kind:      "logs",
			logFilter: lf,
			compiled:  compileLogFilter(lf),
			outCh:     make(chan []byte, 1),
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sm.notify(block, logs, false)
	}
}

type benchReceiptBackend struct {
	Backend
	block    *types.Block
	infos    []*corepb.TransactionInfo
	gasPrice int64
}

func (b *benchReceiptBackend) GetBlockByNumber(_ uint64) (*types.Block, error) {
	return b.block, nil
}
func (b *benchReceiptBackend) GetTransactionInfoByBlockNum(_ uint64) ([]*corepb.TransactionInfo, error) {
	return b.infos, nil
}
func (b *benchReceiptBackend) GasPriceAt(_ int64) (int64, error) { return b.gasPrice, nil }
func (b *benchReceiptBackend) GasPrice() int64                   { return b.gasPrice }

// BenchmarkBlockReceiptsToRPC benchmarks API-45 typed rpcReceipt + fast hex helpers.
func BenchmarkBlockReceiptsToRPC(b *testing.B) {
	block, infos, _ := makeBenchBlockAndInfos(100, 2)
	be := &benchReceiptBackend{block: block, infos: infos, gasPrice: 420}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := blockReceiptsToRPC(be, block)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := json.Marshal(res); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkBlockToRPC benchmarks API-45 typed rpcBlock + rpcTransaction + fast hex helpers.
func BenchmarkBlockToRPC(b *testing.B) {
	block, infos, _ := makeBenchBlockAndInfos(200, 0)
	be := &benchReceiptBackend{block: block, infos: infos, gasPrice: 420}

	b.Run("hashesOnly", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := blockToRPCWithBackend(be, block, false)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := json.Marshal(res); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("fullTx", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := blockToRPCWithBackend(be, block, true)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := json.Marshal(res); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestParseLogFilterJSONValidatesInvalidShapes(t *testing.T) {
	// Ensure invalid raw JSON returns -32602 or error cleanly.
	badCases := []struct {
		name string
		raw  string
	}{
		{"topics_not_array", `{"topics":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`},
		{"topics_object", `{"topics":{"a":1}}`},
		{"topics_too_many_slots", `{"topics":[null,null,null,null,null]}`},
		{"topic_number_element", `{"topics":[123]}`},
		{"topic_object_element", `{"topics":[{}]}`},
		{"topic_bool_element", `{"topics":[true]}`},
		{"topic_subarray_number", `{"topics":[[123]]}`},
		{"topic_subarray_null", `{"topics":[[null]]}`},
		{"topic_short_hex", `{"topics":["0x1234"]}`},
		{"topic_62_hex", `{"topics":["0x` + strings.Repeat("a", 62) + `"]}`},
		{"topic_65_hex", `{"topics":["0x` + strings.Repeat("a", 65) + `"]}`},
		{"topic_bad_hex", `{"topics":["0xzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"]}`},
		{"topic_too_long", `{"topics":["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa00"]}`},
		{"blockhash_empty", `{"blockHash":""}`},
		{"blockhash_short", `{"blockHash":"0x1234"}`},
		{"blockhash_63_hex", `{"blockHash":"0x` + strings.Repeat("a", 63) + `"}`},
		{"blockhash_bad_hex", `{"blockHash":"0xzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"}`},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseLogFilterJSON(json.RawMessage(tc.raw), func() uint64 { return 10 })
			if err == nil {
				t.Fatalf("%s: expected error, got nil", tc.name)
			}
			coded, ok := err.(interface{ ErrorCode() int })
			if !ok || coded.ErrorCode() != codeInvalidParams {
				t.Fatalf("%s: expected -32602 error, got %T: %v", tc.name, err, err)
			}
		})
	}

	// Java parity (JsonRpcApiUtil.TOPIC_REGEX): 63-hex-digit topics (with or without
	// "0x", single or sub-array) must be accepted and left-padded with a leading '0'.
	want63 := common.BytesToHash(common.FromHex("0x0" + strings.Repeat("a", 63)))
	for _, raw := range []string{
		`{"topics":["0x` + strings.Repeat("a", 63) + `"]}`,
		`{"topics":["` + strings.Repeat("a", 63) + `"]}`,
		`{"topics":[["0x` + strings.Repeat("a", 63) + `"]]}`,
	} {
		f, err := parseLogFilterJSON(json.RawMessage(raw), func() uint64 { return 10 })
		if err != nil {
			t.Fatalf("63-hex-digit topic %s unexpectedly failed: %v", raw, err)
		}
		if len(f.Topics) != 1 || len(f.Topics[0]) != 1 || f.Topics[0][0] != want63 {
			t.Fatalf("63-hex-digit topic %s parsed as %+v, want %s", raw, f.Topics, want63.Hex())
		}
	}

	// 1001 addresses must fail with -32602; 1000 addresses must succeed.
	var sb strings.Builder
	sb.WriteString(`{"address":[`)
	for i := 0; i < MaxFilterAddresses; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `"0x%040x"`, i+1)
	}
	okJSON := sb.String() + `]}`
	if f, err := parseLogFilterJSON(json.RawMessage(okJSON), func() uint64 { return 10 }); err != nil || len(f.Addresses) != MaxFilterAddresses {
		t.Fatalf("MaxFilterAddresses=%d should succeed: err=%v len=%d", MaxFilterAddresses, err, len(f.Addresses))
	}
	tooManyJSON := sb.String() + fmt.Sprintf(`,"0x%040x"]}`, MaxFilterAddresses+1)
	if _, err := parseLogFilterJSON(json.RawMessage(tooManyJSON), func() uint64 { return 10 }); err == nil {
		t.Fatalf("expected error for %d addresses", MaxFilterAddresses+1)
	} else if coded, ok := err.(interface{ ErrorCode() int }); !ok || coded.ErrorCode() != codeInvalidParams {
		t.Fatalf("expected -32602 for address overflow, got %T: %v", err, err)
	}
}

type noopWSInternalBackend struct {
	Backend
}

func (*noopWSInternalBackend) SubscribeBlocks(chan<- *types.Block)   {}
func (*noopWSInternalBackend) UnsubscribeBlocks(chan<- *types.Block) {}

// TestAPI20_WSHandshakeRateLimitCancelledOnStopDeterministic uses Go 1.27
// testing/synctest to prove deterministically (with zero production hooks or
// sleeps) that a WS handshake goroutine durably parked mid-wait inside
// AcquireJSONRPC unblocks immediately on Server.Stop(), returns HTTP 503, and
// records the rate-limiter cancellation.
func TestAPI20_WSHandshakeRateLimitCancelledOnStopDeterministic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rlCfg := ratelimit.DefaultConfig()
		rlCfg.APINonBlocking = false
		rlCfg.PreemptibleAcquireTimeout = 10 * time.Second
		rlCfg.HTTPRules = []ratelimit.Rule{
			{Component: ratelimit.JSONRPCComponentName, Strategy: ratelimit.AdapterGlobalPreemptible, ParamString: "permit=1"},
		}
		rlMgr, err := ratelimit.NewManager(rlCfg)
		if err != nil {
			t.Fatalf("ratelimit.NewManager: %v", err)
		}

		hsSrv := NewServerWithOptions(&noopWSInternalBackend{}, 0, ServerOptions{
			RateLimiter: rlMgr,
		})
		defer func() { _ = hsSrv.Stop() }()

		// Hold the sole GlobalPreemptible permit BEFORE the WS handshake begins.
		holdRelease, _, ok := rlMgr.AcquireJSONRPC(context.Background(), "198.51.100.1")
		if !ok {
			t.Fatal("failed to acquire handshake test permit")
		}
		defer func() {
			if holdRelease != nil {
				holdRelease()
			}
		}()

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		req.RemoteAddr = "127.0.0.1:12345"

		done := make(chan struct{})
		go func() {
			defer close(done)
			hsSrv.Handler().ServeHTTP(rec, req)
		}()

		// Wait until every goroutine in the bubble is durably blocked — proving
		// ServeWS is parked inside globalPreemptibleAdapter.Acquire's select.
		synctest.Wait()

		select {
		case <-done:
			t.Fatalf("WS handshake completed prematurely before Stop(): status=%d", rec.Code)
		default:
		}
		if stats := rlMgr.Stats(); stats.RejectedEndpointTotal != 0 || stats.JSONRPCRejected != 0 {
			t.Fatalf("expected 0 rejections while parked in AcquireJSONRPC, got %+v", stats)
		}

		stopStart := time.Now()
		if err := hsSrv.Stop(); err != nil {
			t.Fatalf("hsSrv.Stop: %v", err)
		}
		if elapsed := time.Since(stopStart); elapsed != 0 {
			t.Fatalf("hsSrv.Stop took fake elapsed %v, expected immediate cancellation", elapsed)
		}

		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("WS handshake goroutine did not exit after hsSrv.Stop()")
		}
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("WS handshake status on stop = %d, want %d", rec.Code, http.StatusServiceUnavailable)
		}
		stats := rlMgr.Stats()
		if stats.RejectedEndpointTotal != 1 || stats.JSONRPCRejected != 1 {
			t.Fatalf("expected handshake AcquireJSONRPC cancellation to record 1 endpoint/jsonrpc rejection, got %+v", stats)
		}
	})
}

func TestETHH07_AllContractTxToValueAndBlockNumberOrHashReset(t *testing.T) {
	owner := common.Address{0x41, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14}
	receiver := common.Address{0x41, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30, 0x31, 0x32, 0x33, 0x34}

	// 1. FreezeBalanceV2Contract: to MUST be nil (JSON null), value MUST be "0x0"
	// (matching java-tron JsonRpcApiUtil.getTransactionAmount); FreezeBalanceContract (V1)
	// returns frozen_balance.
	freezeV2PB, _ := anypb.New(&contractpb.FreezeBalanceV2Contract{
		OwnerAddress:  owner[:],
		FrozenBalance: 50_000_000,
	})
	freezeV2Tx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_FreezeBalanceV2Contract,
				Parameter: freezeV2PB,
			}},
		},
	}
	rpcFreezeV2 := txToRPCWithPrecomputedInfo(freezeV2Tx, common.Hash{}, "0x01", "0x1", 0, 100, "0x1", nil)
	if rpcFreezeV2.To != nil || rpcFreezeV2.Value != "0x0" {
		t.Fatalf("FreezeBalanceV2Contract To=%v Value=%q, want nil / 0x0", rpcFreezeV2.To, rpcFreezeV2.Value)
	}

	freezeV1PB, _ := anypb.New(&contractpb.FreezeBalanceContract{
		OwnerAddress:  owner[:],
		FrozenBalance: 50_000_000,
	})
	freezeV1Tx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_FreezeBalanceContract,
				Parameter: freezeV1PB,
			}},
		},
	}
	rpcFreezeV1 := txToRPCWithPrecomputedInfo(freezeV1Tx, common.Hash{}, "0x01", "0x1", 0, 100, "0x1", nil)
	if rpcFreezeV1.To != nil || rpcFreezeV1.Value != "0x2faf080" {
		t.Fatalf("FreezeBalanceContract V1 To=%v Value=%q, want nil / 0x2faf080", rpcFreezeV1.To, rpcFreezeV1.Value)
	}

	// 2. DelegateResourceContract: to MUST be receiver, value MUST be "0x0" (per JsonRpcApiUtil);
	// VoteWitnessContract: to MUST be first vote address, value MUST be sum(vote_count).
	delPB, _ := anypb.New(&contractpb.DelegateResourceContract{
		OwnerAddress:    owner[:],
		ReceiverAddress: receiver[:],
		Balance:         100_000_000,
	})
	delTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_DelegateResourceContract,
				Parameter: delPB,
			}},
		},
	}
	rpcDel := txToRPCWithPrecomputedInfo(delTx, common.Hash{}, "0x01", "0x1", 0, 100, "0x1", nil)
	if rpcDel.To == nil || *rpcDel.To != hex20(receiver[:]) || rpcDel.Value != "0x0" {
		t.Fatalf("DelegateResourceContract To=%v Value=%q, want %q / 0x0", rpcDel.To, rpcDel.Value, hex20(receiver[:]))
	}

	votePB, _ := anypb.New(&contractpb.VoteWitnessContract{
		OwnerAddress: owner[:],
		Votes:        []*contractpb.VoteWitnessContract_Vote{{VoteAddress: receiver[:], VoteCount: 42}},
	})
	voteTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_VoteWitnessContract,
				Parameter: votePB,
			}},
		},
	}
	rpcVote := txToRPCWithPrecomputedInfo(voteTx, common.Hash{}, "0x01", "0x1", 0, 100, "0x1", nil)
	if rpcVote.To == nil || *rpcVote.To != hex20(receiver[:]) || rpcVote.Value != "0x2a" {
		t.Fatalf("VoteWitnessContract To=%v Value=%q, want %q / 0x2a", rpcVote.To, rpcVote.Value, hex20(receiver[:]))
	}

	// 3. WithdrawExpireUnfreezeContract: to MUST be nil, value MUST come from TransactionInfo.WithdrawExpireAmount.
	wdPB, _ := anypb.New(&contractpb.WithdrawExpireUnfreezeContract{OwnerAddress: owner[:]})
	wdTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_WithdrawExpireUnfreezeContract,
				Parameter: wdPB,
			}},
		},
	}
	rpcWd := txToRPCWithPrecomputedInfo(wdTx, common.Hash{}, "0x01", "0x1", 0, 100, "0x1", &corepb.TransactionInfo{WithdrawExpireAmount: 777})
	if rpcWd.To != nil || rpcWd.Value != "0x309" {
		t.Fatalf("WithdrawExpireUnfreezeContract To=%v Value=%q, want nil / 0x309", rpcWd.To, rpcWd.Value)
	}

	// 4. Genesis coinbase block 0 maps From to 0x0000...0000.
	genPB, _ := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    receiver[:],
		Amount:       123,
	})
	genTx := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: genPB,
			}},
		},
	}
	rpcGen := txToRPCWithPrecomputedInfo(genTx, common.Hash{}, "0x00", "0x0", 0, 100, "0x1", nil)
	if rpcGen.From != zeroAddressHex {
		t.Fatalf("genesis coinbase From = %q, want %q", rpcGen.From, zeroAddressHex)
	}

	// 5. EIP-1898 rpc.BlockNumberOrHash.UnmarshalJSON clears stale fields on reuse and rejects {}.
	var bnh rpc.BlockNumberOrHash
	if err := json.Unmarshal([]byte(`{"blockHash":"0x0000000000000000000000000000000000000000000000000000000000000001","requireCanonical":true}`), &bnh); err != nil {
		t.Fatalf("unmarshal blockHash: %v", err)
	}
	if err := json.Unmarshal([]byte(`"0x10"`), &bnh); err != nil {
		t.Fatalf("unmarshal reused blockNumber: %v", err)
	}
	if bnh.BlockHash != nil || bnh.RequireCanonical || bnh.BlockNumber == nil || *bnh.BlockNumber != 0x10 {
		t.Fatalf("reused BlockNumberOrHash retained stale fields: %+v", bnh)
	}
	if err := json.Unmarshal([]byte(`{}`), &bnh); err == nil {
		t.Fatal("expected empty {} BlockNumberOrHash to fail unmarshaling")
	}
}

type mockOverflowEventBackend struct {
	noopWSInternalBackend
	ch       chan<- []FilterBlockEvent
	overflow atomic.Bool
}

func (m *mockOverflowEventBackend) SubscribeFilterEvents(ch chan<- []FilterBlockEvent, _ func() bool) {
	m.ch = ch
}
func (m *mockOverflowEventBackend) SubscribeFilterEventsWithOverflow(ch chan<- []FilterBlockEvent, _ func() bool) *atomic.Bool {
	m.ch = ch
	return &m.overflow
}
func (m *mockOverflowEventBackend) UnsubscribeFilterEvents(chan<- []FilterBlockEvent) {}

func TestAuditB04_UpstreamOverflowDisconnectsWSSubscribersAndSparesNewFilters(t *testing.T) {
	fm := NewFilterManager(&noopWSInternalBackend{})
	sm := newSubscriptionManager()
	fm.subMgr = sm

	var wsOverflowCalls int
	sm.mu.Lock()
	sm.subs["0xsub1"] = &wsSub{
		id:       "0xsub1",
		seq:      sm.nextSubSeq.Add(1),
		kind:     "newHeads",
		outCh:    make(chan []byte, 1),
		overflow: func() { wsOverflowCalls++ },
	}
	sm.mu.Unlock()
	sm.filterMgr.Store(fm)

	oldFilterID, err := fm.NewBlockFilter()
	if err != nil {
		t.Fatalf("NewBlockFilter(old): %v", err)
	}

	var dropFlag atomic.Bool
	dropFlag.Store(true)
	fm.eventOverflow = &dropFlag
	fm.eventCh = make(chan []FilterBlockEvent, 4)
	staleBlk := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1}}})
	fm.eventCh <- []FilterBlockEvent{{Block: staleBlk}}

	// Creating a new filter while eventOverflow is set must poison oldFilterID,
	// disconnect active wsSub subscribers, drain stale pre-drop queued events,
	// and leave newFilterID healthy!
	newFilterID, err := fm.NewBlockFilter()
	if err != nil {
		t.Fatalf("NewBlockFilter(new): %v", err)
	}
	if len(fm.eventCh) != 0 {
		t.Fatalf("expected stale pre-drop queued events to be drained, got len=%d", len(fm.eventCh))
	}
	// Even an already-dequeued batch from epoch 0 must not leak into newFilterID.
	fm.publishAtEpoch(FilterBlockEvent{Block: staleBlk}, 0)
	if wsOverflowCalls != 1 {
		t.Fatalf("wsOverflowCalls = %d, want 1", wsOverflowCalls)
	}
	if _, err := fm.GetFilterChangesChecked(oldFilterID); err == nil {
		t.Fatal("expected oldFilterID to report overflow after upstream event drop")
	}
	changes, err := fm.GetFilterChangesChecked(newFilterID)
	if err != nil {
		t.Fatalf("expected newFilterID created after drop to remain healthy, got err=%v", err)
	}
	if hashes, ok := changes.([]string); !ok || len(hashes) != 0 {
		t.Fatalf("newFilterID changes = %#v, want empty []string", changes)
	}

	// Also verify fresh eth_subscribe during a pending drop drains the old loss
	// without disconnecting the newly registered WebSocket subscriber.
	var oldWSOverflow2, newWSOverflow int
	sm.mu.Lock()
	sm.subs["0xsub2"] = &wsSub{
		id:       "0xsub2",
		seq:      sm.nextSubSeq.Add(1),
		kind:     "newHeads",
		outCh:    make(chan []byte, 1),
		overflow: func() { oldWSOverflow2++ },
	}
	sm.mu.Unlock()
	dropFlag.Store(true)
	freshSubID, err := sm.handleSubscribe(rpcRequest{Params: json.RawMessage(`["newHeads"]`)}, make(chan []byte, 1), func() { newWSOverflow++ })
	if err != nil {
		t.Fatalf("handleSubscribe(newHeads): %v", err)
	}
	if oldWSOverflow2 != 1 || newWSOverflow != 0 {
		t.Fatalf("fresh subscribe overflow counts: old=%d new=%d, want 1/0", oldWSOverflow2, newWSOverflow)
	}
	sm.mu.RLock()
	freshSub := sm.subs[freshSubID]
	sm.mu.RUnlock()
	if freshSub == nil || freshSub.closed {
		t.Fatalf("freshSub = %+v, want active unclosed subscription", freshSub)
	}

	// Live started FilterManager channel-exhaustion test: fill the 64-item
	// upstream channel and overflow on item 65, then register a fresh filter and
	// verify it receives ONLY post-registration block #100 and zero stale 1..64 blocks.
	ob := &mockOverflowEventBackend{}
	liveFM := NewFilterManager(ob)
	liveSM := newSubscriptionManager()
	liveFM.subMgr = liveSM
	liveSM.filterMgr.Store(liveFM)
	liveFM.Start()
	defer liveFM.Stop()

	for i := int64(1); i <= 80; i++ {
		blk := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: i}}})
		select {
		case ob.ch <- []FilterBlockEvent{{Block: blk}}:
		default:
			ob.overflow.Store(true)
		}
	}
	ob.overflow.Store(true)
	liveFilterID, err := liveFM.NewBlockFilter()
	if err != nil {
		t.Fatalf("liveFM.NewBlockFilter: %v", err)
	}
	postBlk := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100}}})
	wantHash := hexHash(types.CanonicalJavaBlockHash(postBlk))
	ob.ch <- []FilterBlockEvent{{Block: postBlk}}

	deadline := time.Now().Add(2 * time.Second)
	for {
		got, err := liveFM.GetFilterChangesChecked(liveFilterID)
		if err != nil {
			t.Fatalf("liveFM.GetFilterChangesChecked: %v", err)
		}
		hashes := got.([]string)
		if len(hashes) > 0 {
			if len(hashes) != 1 || hashes[0] != wantHash {
				t.Fatalf("liveFilterID received unexpected hashes %v, want [%s] (no stale pre-drop blocks)", hashes, wantHash)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for post-drop block #100 on liveFilterID")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
