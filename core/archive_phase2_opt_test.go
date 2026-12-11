package core

import (
	"reflect"
	"sync"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestSolidifiedTVMContextCacheIsolationAndReset(t *testing.T) {
	var cache solidifiedTVMContextCache
	dp := state.NewDynamicProperties()
	dp.Set("energy_fee", 420)
	h1 := tcommon.Hash{0x01}
	h2 := tcommon.Hash{0x02}
	flags := historicalTVMForkFlags{
		multiSigCheckV2:   true,
		cpuTimeGuard:      true,
		stakeV2TimeGuard:  false,
		storageAliasCheck: true,
	}

	cache.put(12345, h1, dp, flags)
	// Mutate original dp after put: cached copy must remain unaffected.
	dp.Set("energy_fee", 999)

	if _, _, ok := cache.get(12345, h2); ok {
		t.Fatal("expected cache miss on different blockHash at same blockNum")
	}
	gotDP, gotFlags, ok := cache.get(12345, h1)
	if !ok {
		t.Fatal("expected cache hit for matching (blockNum, blockHash)")
	}
	if gotDP.EnergyFee() != 420 {
		t.Fatalf("cached energy_fee = %d, want 420", gotDP.EnergyFee())
	}
	if !gotFlags.valid || !gotFlags.multiSigCheckV2 || !gotFlags.cpuTimeGuard || gotFlags.stakeV2TimeGuard || !gotFlags.storageAliasCheck {
		t.Fatalf("unexpected cached fork flags: %+v", gotFlags)
	}

	// Backend resetArchiveCaches must clear solidifiedTVMCtx and contractCallGraph.
	b := &TronBackend{}
	b.solidifiedTVMCtx.put(12345, h1, dp, flags)
	entry := tcommon.Address{0x41, 0x01}
	sub := tcommon.Address{0x41, 0x02}
	b.contractCallGraph.record(entry, []tcommon.Address{sub})
	b.resetArchiveCaches()
	if _, _, ok := b.solidifiedTVMCtx.get(12345, h1); ok {
		t.Fatal("resetArchiveCaches did not clear solidifiedTVMCtx")
	}
	if subs := b.contractCallGraph.get(entry); len(subs) != 0 {
		t.Fatalf("resetArchiveCaches did not clear contractCallGraph: %x", subs)
	}
}

func TestContractCallGraphCacheLearningAndConcurrency(t *testing.T) {
	var cache contractCallGraphCache
	entry := tcommon.Address{0x41, 0x10}
	makeSub := func(b byte) tcommon.Address {
		return tcommon.Address{0x41, 0x20, b}
	}

	// Self, zero, system, and duplicates must be filtered.
	cache.record(entry, []tcommon.Address{
		{},
		entry,
		tcommon.SystemAccountAddress,
		makeSub(1),
		makeSub(2),
		makeSub(1),
	})
	got := cache.get(entry)
	if len(got) != 2 || got[0] != makeSub(1) || got[1] != makeSub(2) {
		t.Fatalf("initial targets = %x, want [sub1, sub2]", got)
	}

	// Merge new targets at front up to maxLearnedSubContracts.
	var batch []tcommon.Address
	for i := byte(3); i <= 12; i++ {
		batch = append(batch, makeSub(i))
	}
	cache.record(entry, batch)
	got = cache.get(entry)
	if len(got) != maxLearnedSubContracts {
		t.Fatalf("merged targets len = %d, want %d", len(got), maxLearnedSubContracts)
	}

	// Concurrent reads and steady-state writes must be race-free.
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if i%2 == 0 {
					_ = cache.get(entry)
				} else {
					cache.record(entry, []tcommon.Address{makeSub(byte(3 + (w+i)%4))})
				}
			}
		}()
	}
	wg.Wait()
}

func TestColdEventLogHexMemoParity(t *testing.T) {
	addr1 := make([]byte, 20)
	addr1[19] = 0xaa
	addr2 := make([]byte, 21)
	addr2[0] = 0x41
	addr2[20] = 0xbb
	topic0a := make([]byte, 32)
	topic0a[0] = 0xdd
	topic0b := make([]byte, 32)
	topic0b[0] = 0xee
	topic1 := make([]byte, 20)
	topic1[19] = 0x11

	rows := []rawdb.EventLog{
		{
			BlockNum: 80_870_001, TxIndex: 1, LogIndex: 0,
			TxHash: tcommon.Hash{0x01}, BlockHash: tcommon.Hash{0xa1},
			Log: &corepb.TransactionInfo_Log{Address: addr1, Topics: [][]byte{topic0a, topic1}, Data: []byte{1, 2, 3}},
		},
		// Same block, same tx, same addr, same topic0
		{
			BlockNum: 80_870_001, TxIndex: 1, LogIndex: 1,
			TxHash: tcommon.Hash{0x01}, BlockHash: tcommon.Hash{0xa1},
			Log: &corepb.TransactionInfo_Log{Address: addr1, Topics: [][]byte{topic0a}, Data: nil},
		},
		// Same block, different tx, different addr, different topic0
		{
			BlockNum: 80_870_001, TxIndex: 2, LogIndex: 2,
			TxHash: tcommon.Hash{0x02}, BlockHash: tcommon.Hash{0xa1},
			Log: &corepb.TransactionInfo_Log{Address: addr2, Topics: [][]byte{topic0b, topic1}, Data: []byte{9}},
		},
		// Different block
		{
			BlockNum: 80_870_002, TxIndex: 0, LogIndex: 0,
			TxHash: tcommon.Hash{0x03}, BlockHash: tcommon.Hash{0xa2},
			Log: &corepb.TransactionInfo_Log{Address: addr1, Topics: nil, Data: []byte{}},
		},
	}

	var memo coldEventLogHexMemo
	for i, row := range rows {
		got := memo.toRPCLog(row)
		want := rpcLogFromColdEventLog(row)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("row %d mismatch:\n got: %+v\nwant: %+v", i, got, want)
		}
	}
}
