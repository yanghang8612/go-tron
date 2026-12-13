package jsonrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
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

	// 2. Block bounds & blockHash filtering + pending cap (max 2 items).
	block99 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 99, Timestamp: 1000}},
	})
	block101 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 101, Timestamp: 2000}},
	})
	block100Alt := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 100, Timestamp: 9999}},
	})

	fm.publish(FilterBlockEvent{Block: block99, Logs: []*RPCLog{{BlockNumber: "0x63"}}})
	fm.publish(FilterBlockEvent{Block: block100, Logs: []*RPCLog{
		{BlockNumber: "0x64", LogIndex: "0x0"},
		{BlockNumber: "0x64", LogIndex: "0x1"},
		{BlockNumber: "0x64", LogIndex: "0x2"}, // must be dropped by cap=2
	}})
	fm.publish(FilterBlockEvent{Block: block100Alt, Logs: []*RPCLog{{BlockNumber: "0x64", LogIndex: "0x9"}}})
	fm.publish(FilterBlockEvent{Block: block101, Logs: []*RPCLog{{BlockNumber: "0x65", LogIndex: "0x0"}}})

	// Block filter saw 4 blocks, capped to 2 hashes.
	ch1, ok := fm.GetFilterChanges(f1)
	if !ok {
		t.Fatal("f1 missing")
	}
	if hashes := ch1.([]string); len(hashes) != 2 {
		t.Fatalf("f1 pendingHashes len = %d, want capped at 2", len(hashes))
	}

	// [100, 100] log filter must ignore block 99 & 101 and cap at 2 logs from block 100.
	ch2, ok := fm.GetFilterChanges(f2)
	if !ok {
		t.Fatal("f2 missing")
	}
	logs2 := ch2.([]*RPCLog)
	if len(logs2) != 2 || logs2[0].BlockNumber != "0x64" || logs2[1].BlockNumber != "0x64" {
		t.Fatalf("f2 logs = %+v, want 2 logs from block 100 only", logs2)
	}

	// blockHash filter must match ONLY block100 (not block100Alt, 99, or 101), capped at 2.
	ch3, ok := fm.GetFilterChanges(f3)
	if !ok {
		t.Fatal("f3 missing")
	}
	logs3 := ch3.([]*RPCLog)
	if len(logs3) != 2 || logs3[0].LogIndex != "0x0" || logs3[1].LogIndex != "0x1" {
		t.Fatalf("f3 logs = %+v, want 2 logs from exact blockHash only", logs3)
	}

	// Publish block101 again — f2 ([100, 100]) and f3 (block100 hash) must stay empty.
	fm.publish(FilterBlockEvent{Block: block101, Logs: []*RPCLog{{BlockNumber: "0x65"}}})
	if ch2After, _ := fm.GetFilterChanges(f2); len(ch2After.([]*RPCLog)) != 0 {
		t.Fatalf("f2 received out-of-range block 101 log: %+v", ch2After)
	}
	if ch3After, _ := fm.GetFilterChanges(f3); len(ch3After.([]*RPCLog)) != 0 {
		t.Fatalf("f3 received mismatched blockHash log: %+v", ch3After)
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
	infos    []*corepb.TransactionInfo
	gasPrice int64
}

func (b *benchReceiptBackend) GetTransactionInfoByBlockNum(_ uint64) ([]*corepb.TransactionInfo, error) {
	return b.infos, nil
}
func (b *benchReceiptBackend) GasPriceAt(_ int64) (int64, error) { return b.gasPrice, nil }
func (b *benchReceiptBackend) GasPrice() int64                   { return b.gasPrice }

// BenchmarkBlockReceiptsToRPC benchmarks API-45 typed rpcReceipt + fast hex helpers.
func BenchmarkBlockReceiptsToRPC(b *testing.B) {
	block, infos, _ := makeBenchBlockAndInfos(100, 2)
	be := &benchReceiptBackend{infos: infos, gasPrice: 420}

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
	be := &benchReceiptBackend{infos: infos, gasPrice: 420}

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
		{"topic_bad_hex", `{"topics":["0xzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"]}`},
		{"topic_too_long", `{"topics":["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa00"]}`},
		{"blockhash_empty", `{"blockHash":""}`},
		{"blockhash_short", `{"blockHash":"0x1234"}`},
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
