package state

import (
	"bytes"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

type readAheadCountingReader struct {
	ethdb.KeyValueReader
	gets atomic.Int64
}

func (r *readAheadCountingReader) Get(key []byte) ([]byte, error) {
	r.gets.Add(1)
	return r.KeyValueReader.Get(key)
}

type readAheadBlockingReader struct {
	ethdb.KeyValueReader
	started chan struct{}
	release chan struct{}
	blocked atomic.Bool
}

func (r *readAheadBlockingReader) Get(key []byte) ([]byte, error) {
	if r.blocked.CompareAndSwap(false, true) {
		close(r.started)
		<-r.release
	}
	return r.KeyValueReader.Get(key)
}

func TestStateReadAheadWarmsCanonicalAccountAndContractReads(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner := readAheadAddress(0x11)
	to := readAheadAddress(0x22)
	contract := readAheadAddress(0x33)
	witness := readAheadAddress(0x44)
	code := []byte{0x60, 0x00, 0x60, 0x00}
	codeHash := tcommon.Keccak256(code)

	for addr, envelope := range map[tcommon.Address]*StateAccountV3{
		owner:    {Version: StateAccountVersion},
		to:       {Version: StateAccountVersion},
		contract: {Version: StateAccountVersion, AccountKVGeneration: 7, CodeHash: codeHash},
		witness:  {Version: StateAccountVersion},
	} {
		encoded, err := envelope.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawdb.WriteStateKVLatest(disk, contract, 7, kvdomains.ContractMetadata, contractMetaKVKey, []byte("contract-meta")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, contract, 7, kvdomains.ContractRuntimeState, contractStateKVKey, []byte("contract-state")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateCode(disk, codeHash, code); err != nil {
		t.Fatal(err)
	}

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	prefetcher := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1, QueueBlocks: 4, QueueBytes: 1 << 20})
	prefetcher.Start()
	prefetcher.EnqueueBlocks([]*types.Block{readAheadTestBlock(t, owner, to, contract, witness)})
	prefetcher.Wait()
	defer prefetcher.Close()

	readsAfterWarmup := base.gets.Load()
	if readsAfterWarmup != 13 {
		t.Fatalf("durable warmup reads = %d, want 4 accounts + metadata + contract state + code + 6 permission/resource rows", readsAfterWarmup)
	}
	for _, addr := range []tcommon.Address{owner, to, contract, witness} {
		if _, ok, err := rawdb.ReadStateAccountLatestNoCopy(buffer, addr); err != nil || !ok {
			t.Fatalf("account %s = ok:%t err:%v", addr.Hex(), ok, err)
		}
	}
	if got := rawdb.ReadStateCodeImmutable(buffer, codeHash); !bytes.Equal(got, code) {
		t.Fatalf("code = %x, want %x", got, code)
	}
	if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, contract, 7, kvdomains.ContractMetadata, contractMetaKVKey); err != nil || !ok || string(got) != "contract-meta" {
		t.Fatalf("metadata = %q/%t/%v", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, contract, 7, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil || !ok || string(got) != "contract-state" {
		t.Fatalf("contract state = %q/%t/%v", got, ok, err)
	}
	if got := base.gets.Load(); got != readsAfterWarmup {
		t.Fatalf("canonical reads reached durable base after warmup: before=%d after=%d", readsAfterWarmup, got)
	}

	stats := prefetcher.Stats()
	if stats.EnqueuedBlocks != 1 || stats.ProcessedBlocks != 1 || stats.Rows != 13 || stats.Present != 7 || stats.Missing != 6 || stats.QueuedBytes != 0 || stats.Errors != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestStateReadAheadWarmsTransferAssetPointReads(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner := readAheadAddress(0x51)
	to := readAheadAddress(0x52)
	witness := readAheadAddress(0x53)
	const generation = uint64(9)
	for _, addr := range []tcommon.Address{owner, to, witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: generation}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}

	assetName := []byte("DENSE")
	asset := testAssetIssueContract()
	asset.Name = assetName
	metadata, err := encodeAssetIssue(asset)
	if err != nil {
		t.Fatal(err)
	}
	legacyMeta := assetBytesKey(assetLegacyTag, assetName)
	rows := []struct {
		address tcommon.Address
		domain  kvdomains.KVDomain
		key     []byte
		value   []byte
	}{
		{tcommon.SystemAccountAddress, kvdomains.SystemAsset, legacyMeta, metadata},
		{tcommon.SystemAccountAddress, kvdomains.SystemAsset, assetBandwidthKey(legacyMeta), encodeAssetBandwidth(3, 4)},
		{owner, kvdomains.AccountAsset, assetName, encodeAccountAuxInt64(100)},
		{to, kvdomains.AccountAsset, assetName, encodeAccountAuxInt64(20)},
		{owner, kvdomains.AccountFreeAssetNetUsage, assetName, encodeAccountAuxInt64(5)},
		{owner, kvdomains.AccountAssetOperationTime, assetName, encodeAccountAuxInt64(6)},
	}
	for _, row := range rows {
		if err := rawdb.WriteStateKVLatest(disk, row.address, generation, row.domain, row.key, row.value); err != nil {
			t.Fatal(err)
		}
	}

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	prefetcher := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1, QueueBlocks: 4, QueueBytes: 1 << 20})
	prefetcher.Start()
	prefetcher.EnqueueBlocks([]*types.Block{readAheadTransferAssetBlock(t, owner, to, witness, assetName)})
	prefetcher.Wait()
	defer prefetcher.Close()

	readsAfterWarmup := base.gets.Load()
	if readsAfterWarmup != 14 {
		t.Fatalf("durable warmup reads = %d, want 4 accounts + 6 asset rows + 4 permission/bandwidth rows", readsAfterWarmup)
	}
	for _, row := range rows {
		if _, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, row.address, generation, row.domain, row.key); err != nil || !ok {
			t.Fatalf("prefetched row address=%s domain=%#x key=%x ok=%t err=%v", row.address.Hex(), row.domain, row.key, ok, err)
		}
	}
	if got := base.gets.Load(); got != readsAfterWarmup {
		t.Fatalf("canonical TransferAsset reads reached durable base after warmup: before=%d after=%d", readsAfterWarmup, got)
	}
	stats := prefetcher.Stats()
	if stats.Rows != 14 || stats.Present != 10 || stats.Missing != 4 || stats.Errors != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestStateReadAheadTransferAssetCapPrioritizesV2Balances(t *testing.T) {
	const transfers = 400 // 800 V2 balance rows fit the new 1024-row cap but not the previous 256-row cap.
	const previousAssetRowLimit = 256
	disk := rawdb.NewMemoryDatabase()
	to, witness := readAheadAddress(0xe0), readAheadAddress(0xe1)
	to[len(to)-3], witness[len(witness)-3] = 1, 1
	owners := make([]tcommon.Address, transfers)
	transactions := make([]*corepb.Transaction, 0, transfers)
	for i := range owners {
		var addr tcommon.Address
		addr[0] = tcommon.AddressPrefixMainnet
		addr[len(addr)-2] = byte((i + 1) >> 8)
		addr[len(addr)-1] = byte(i + 1)
		owners[i] = addr
	}
	addresses := append(append([]tcommon.Address(nil), owners...), to, witness, tcommon.SystemAccountAddress)
	for _, address := range addresses {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 7}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, address, encoded); err != nil {
			t.Fatal(err)
		}
	}
	for i, owner := range owners {
		name := []byte(strconv.Itoa(1000000 + i))
		transfer, err := anypb.New(&contractpb.TransferAssetContract{OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), AssetName: name, Amount: 1})
		if err != nil {
			t.Fatal(err)
		}
		transactions = append(transactions, &corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferAssetContract, Parameter: transfer}}}})
		for _, address := range []tcommon.Address{owner, to} {
			for _, domain := range []kvdomains.KVDomain{kvdomains.AccountAsset, kvdomains.AccountAssetV2} {
				if err := rawdb.WriteStateKVLatest(disk, address, 7, domain, name, encodeAccountAuxInt64(10)); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: transactions,
	})
	// Compare against the previous V2-first order at its 128-row asset cap.
	// The same canonical reads then expose how many V2 balances remained cold.
	oldBase := &readAheadCountingReader{KeyValueReader: disk}
	oldBuffer := blockbuffer.New(oldBase)
	oldBuffer.SetBaseReadCacheSize(1 << 20)
	oldPlan := rawdb.NewStatePrefetchPlan(previousAssetRowLimit)
	for i, owner := range owners {
		name := []byte(strconv.Itoa(1000000 + i))
		oldPlan.AddKV(owner, 7, kvdomains.AccountAssetV2, name)
		oldPlan.AddKV(to, 7, kvdomains.AccountAssetV2, name)
	}
	if err := oldPlan.Execute(oldBuffer, func(_ int, _ []byte, _ bool, _ error) error { return nil }); err != nil {
		t.Fatal(err)
	}
	oldBefore := oldBase.gets.Load()
	for i, owner := range owners {
		name := []byte(strconv.Itoa(1000000 + i))
		for _, address := range []tcommon.Address{owner, to} {
			if _, ok, err := rawdb.ReadStateKVLatestNoCopy(oldBuffer, address, 7, kvdomains.AccountAssetV2, name); err != nil || !ok {
				t.Fatalf("baseline V2 balance %d %s: ok=%t err=%v", i, address.Hex(), ok, err)
			}
		}
	}
	oldDurableReads := oldBase.gets.Load() - oldBefore
	if oldDurableReads != 2*transfers-previousAssetRowLimit {
		t.Fatalf("canonical V2 balance durable reads with previous cap = %d, want %d", oldDurableReads, 2*transfers-previousAssetRowLimit)
	}
	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	if !p.EnqueueBlock(block, 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()
	before := base.gets.Load()
	for i, owner := range owners {
		name := []byte(strconv.Itoa(1000000 + i))
		for _, address := range []tcommon.Address{owner, to} {
			value, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, address, 7, kvdomains.AccountAssetV2, name)
			if err != nil || !ok || !bytes.Equal(value, encodeAccountAuxInt64(10)) {
				t.Fatalf("V2 balance %d %s: %x/%t/%v", i, address.Hex(), value, ok, err)
			}
		}
	}
	if got := base.gets.Load(); got != before {
		t.Fatalf("canonical V2 balance reads reached durable base: before=%d after=%d", before, got)
	}
	t.Logf("canonical V2 balance durable reads: previous cap=%d, new cap=0", oldDurableReads)
	legacyName := []byte(strconv.Itoa(1000000))
	if _, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owners[0], 7, kvdomains.AccountAsset, legacyName); err != nil || !ok || base.gets.Load() != before {
		t.Fatalf("first numeric legacy balance was not warmed: ok=%t err=%v", ok, err)
	}
	stats := p.Stats()
	if stats.AssetBalanceRows != maxTransferAssetPrefetchRows || stats.AssetV2Rows != 2*transfers || stats.AssetLegacyRows != maxTransferAssetPrefetchRows-2*transfers || stats.AssetCapBlocks != 1 || stats.AssetCappedAttempts == 0 || stats.AssetPlanFullRows != 0 || stats.Rows > 2*maxStateReadAheadPlanRows || stats.ProcessedBlocks != 1 || stats.CompletedBeforeApply != 1 || stats.QueuedBytes != 0 {
		t.Fatalf("cap and balance coverage stats = %+v", stats)
	}
}

func TestStateReadAheadTransferAssetRepeatedHintsDoNotConsumeCap(t *testing.T) {
	const transfers = 120
	disk := rawdb.NewMemoryDatabase()
	owner, to, witness := readAheadAddress(0x51), readAheadAddress(0x52), readAheadAddress(0x53)
	for _, address := range []tcommon.Address{owner, to, witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 7}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, address, encoded); err != nil {
			t.Fatal(err)
		}
	}

	first := readAheadTransferAssetBlock(t, owner, to, witness, []byte("1000000"))
	transactions := make([]*corepb.Transaction, transfers)
	for i := range transactions {
		transactions[i] = first.Proto().Transactions[0]
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: transactions,
	})
	p := NewStateReadAhead(disk, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	if !p.EnqueueBlock(block, 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()
	stats := p.Stats()
	if stats.AssetBalanceRows != 4 || stats.AssetV2Rows != 6 || stats.AssetLegacyRows != 6 || stats.AssetCapBlocks != 0 || stats.AssetCappedAttempts != 0 || stats.AssetPlanFullRows != 0 || stats.ProcessedBlocks != 1 {
		t.Fatalf("repeated transfer hints should result in only 12 distinct asset rows: %+v", stats)
	}
}

func TestStateReadAheadTransferAssetRespectsFullSubrowPlan(t *testing.T) {
	const owners = 2800 // Each owner contributes permission and resource subrows, exceeding maxStateReadAheadPlanRows (8192).
	disk := rawdb.NewMemoryDatabase()
	to, witness := readAheadAddress(0xe0), readAheadAddress(0xe1)
	to[len(to)-3], witness[len(witness)-3] = 1, 1
	transactions := make([]*corepb.Transaction, 0, owners+1)
	writeAccount := func(address tcommon.Address) {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 7}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, address, encoded); err != nil {
			t.Fatal(err)
		}
	}
	for i := range owners {
		var owner tcommon.Address
		owner[0] = tcommon.AddressPrefixMainnet
		owner[len(owner)-2] = byte(i >> 8)
		owner[len(owner)-1] = byte(i)
		writeAccount(owner)
		transfer, err := anypb.New(&contractpb.TransferContract{OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: 1})
		if err != nil {
			t.Fatal(err)
		}
		transactions = append(transactions, &corepb.Transaction{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: transfer}}}})
	}
	for _, address := range []tcommon.Address{to, witness, tcommon.SystemAccountAddress} {
		writeAccount(address)
	}
	asset := readAheadTransferAssetBlock(t, readAheadAddress(0), to, witness, []byte("1000000"))
	transactions = append(transactions, asset.Proto().Transactions[0])
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: transactions,
	})
	p := NewStateReadAhead(disk, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	if !p.EnqueueBlock(block, 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()
	stats := p.Stats()
	if stats.Rows != owners+3+maxStateReadAheadPlanRows || stats.AssetBalanceRows != 0 || stats.AssetPlanFullRows == 0 || stats.AssetCapBlocks != 0 || stats.ProcessedBlocks != 1 {
		t.Fatalf("full subrow plan exceeded its existing bound or admitted asset reads: %+v", stats)
	}
}

func TestStateReadAheadCompletionTiming(t *testing.T) {
	for _, tc := range []struct {
		name       string
		markBefore bool
		wantBefore uint64
		wantAfter  uint64
	}{
		{name: "before apply", wantBefore: 1},
		{name: "after apply", markBefore: true, wantAfter: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewStateReadAhead(rawdb.NewMemoryDatabase(), StateReadAheadConfig{Workers: 1})
			defer p.Close()
			block := readAheadTestBlock(t, readAheadAddress(1), readAheadAddress(2), readAheadAddress(3), readAheadAddress(4))
			if tc.markBefore {
				p.MarkApplying(block.Number())
			}
			if !p.EnqueueBlock(block, 1) {
				t.Fatal("read-ahead block rejected")
			}
			p.Wait()
			stats := p.Stats()
			if stats.CompletedBeforeApply != tc.wantBefore || stats.CompletedAfterApply != tc.wantAfter {
				t.Fatalf("completion timing stats = %+v", stats)
			}
		})
	}
}

func TestStateReadAheadResetRejectsQueuedAndInFlightForkWork(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	base := &readAheadBlockingReader{
		KeyValueReader: disk,
		started:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	prefetcher := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1, QueueBlocks: 4, QueueBytes: 1 << 20})
	prefetcher.Start()

	owner := readAheadAddress(0x11)
	to := readAheadAddress(0x22)
	contract := readAheadAddress(0x33)
	witness := readAheadAddress(0x44)
	block := readAheadTestBlock(t, owner, to, contract, witness)
	if got := prefetcher.EnqueueBlocks([]*types.Block{block, block}); got != 2 {
		t.Fatalf("enqueued blocks = %d, want 2", got)
	}
	<-base.started
	prefetcher.Reset()
	close(base.release)
	prefetcher.Wait()
	prefetcher.Close()

	stats := prefetcher.Stats()
	if stats.ProcessedBlocks != 0 || stats.StaleBlocks != 2 {
		t.Fatalf("reset stats = %+v, want processed=0 stale=2", stats)
	}
}

func TestStateReadAheadUsesRetainedWireSizeForQueueBudget(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	prefetcher := NewStateReadAhead(disk, StateReadAheadConfig{Workers: 1, QueueBlocks: 1, QueueBytes: 1})
	block := readAheadTestBlock(t, readAheadAddress(0x11), readAheadAddress(0x22), readAheadAddress(0x33), readAheadAddress(0x44))
	if !prefetcher.EnqueueBlock(block, 1) {
		t.Fatal("one-byte retained payload was rejected")
	}
	prefetcher.Wait()
	if prefetcher.EnqueueBlock(block, 2) {
		t.Fatal("payload larger than queue byte budget was accepted")
	}
	prefetcher.Close()

	stats := prefetcher.Stats()
	if stats.EnqueuedBlocks != 1 || stats.EnqueuedBytes != 1 || stats.DroppedBlocks != 1 || stats.DroppedBytes != 2 || stats.QueuedBytes != 0 {
		t.Fatalf("wire-size stats = %+v", stats)
	}
}

func readAheadAddress(last byte) tcommon.Address {
	var addr tcommon.Address
	addr[0] = tcommon.AddressPrefixMainnet
	addr[len(addr)-1] = last
	return addr
}

func readAheadTestBlock(t *testing.T, owner, to, contract, witness tcommon.Address) *types.Block {
	t.Helper()
	transfer, err := anypb.New(&contractpb.TransferContract{OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: 1})
	if err != nil {
		t.Fatal(err)
	}
	trigger, err := anypb.New(&contractpb.TriggerSmartContract{OwnerAddress: owner.Bytes(), ContractAddress: contract.Bytes()})
	if err != nil {
		t.Fatal(err)
	}
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: []*corepb.Transaction{
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TransferContract, Parameter: transfer}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: trigger}}}},
		},
	})
}

func readAheadTransferAssetBlock(t *testing.T, owner, to, witness tcommon.Address, assetName []byte) *types.Block {
	t.Helper()
	transfer, err := anypb.New(&contractpb.TransferAssetContract{OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), AssetName: assetName, Amount: 1})
	if err != nil {
		t.Fatal(err)
	}
	return types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{
			Type: corepb.Transaction_Contract_TransferAssetContract, Parameter: transfer,
		}}}}},
	})
}

func TestStateReadAheadWarmsDelegationAndVMSubrows(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner, recv, contract, witness := readAheadAddress(0x61), readAheadAddress(0x62), readAheadAddress(0x63), readAheadAddress(0x64)
	for _, address := range []tcommon.Address{owner, recv, contract, witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 9}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, address, encoded); err != nil {
			t.Fatal(err)
		}
	}

	writeKV := func(addr tcommon.Address, domain kvdomains.KVDomain, key, val []byte) {
		if err := rawdb.WriteStateKVLatest(disk, addr, 9, domain, key, val); err != nil {
			t.Fatal(err)
		}
	}
	expected := []struct {
		addr   tcommon.Address
		domain kvdomains.KVDomain
		key    []byte
		val    []byte
	}{
		// Owner V1/V2 bandwidth + V2 energy (TriggerSmartContract) + AccountResource
		{owner, kvdomains.AccountResourceAux, accountResourceKey, []byte("owner-res")},
		{owner, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0), []byte("owner-bw-v1")},
		{owner, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH), []byte("owner-bw-v2")},
		{owner, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY), []byte("owner-en-v2")},
		// Receiver V1 bandwidth + V2 bandwidth + V2 energy + AccountResource
		{recv, kvdomains.AccountResourceAux, accountResourceKey, []byte("recv-res")},
		{recv, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0), []byte("recv-bw-v1")},
		{recv, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH), []byte("recv-bw-v2")},
		{recv, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY), []byte("recv-en-v2")},
		// SystemDelegation V2 rows and bilateral indices
		{tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(owner, recv, false), []byte("dr-unlocked")},
		{tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(owner, recv, true), []byte("dr-locked")},
		{tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2From, owner[:], recv[:]), []byte("idx-from")},
		{tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2To, recv[:], owner[:]), []byte("idx-to")},
	}
	for _, row := range expected {
		writeKV(row.addr, row.domain, row.key, row.val)
	}

	delBW, err := anypb.New(&contractpb.DelegateResourceContract{
		OwnerAddress:    owner.Bytes(),
		ReceiverAddress: recv.Bytes(),
		Resource:        corepb.ResourceCode_BANDWIDTH,
		Balance:         1_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	undelEN, err := anypb.New(&contractpb.UnDelegateResourceContract{
		OwnerAddress:    owner.Bytes(),
		ReceiverAddress: recv.Bytes(),
		Resource:        corepb.ResourceCode_ENERGY,
		Balance:         1_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	trig, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    owner.Bytes(),
		ContractAddress: contract.Bytes(),
	})
	if err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: []*corepb.Transaction{
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_DelegateResourceContract, Parameter: delBW}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_UnDelegateResourceContract, Parameter: undelEN}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: trig}}}},
		},
	})

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	if !p.EnqueueBlock(block, 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()

	before := base.gets.Load()
	for i, row := range expected {
		got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, row.addr, 9, row.domain, row.key)
		if err != nil || !ok || !bytes.Equal(got, row.val) {
			t.Fatalf("row %d: got=%q ok=%v err=%v, want %q", i, got, ok, err, row.val)
		}
	}
	if after := base.gets.Load(); after != before {
		t.Fatalf("delegation/VM read-ahead missed cache: base gets %d -> %d", before, after)
	}
}

func TestStateReadAheadWarmsKVGenerationForMissingRecipient(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner, missingTo, witness := readAheadAddress(0x71), readAheadAddress(0x72), readAheadAddress(0x73)
	for _, addr := range []tcommon.Address{owner, witness} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 1}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}
	// Seed a tombstone generation on missingTo (e.g., previously selfdestructed)
	// so ReadStateKVGeneration has a non-empty entry to warm too.
	if err := rawdb.WriteStateKVGeneration(disk, missingTo, 4); err != nil {
		t.Fatal(err)
	}

	xfer, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner.Bytes(),
		ToAddress:    missingTo.Bytes(),
		Amount:       100,
	})
	if err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: xfer,
			}}},
		}},
	})

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	if !p.EnqueueBlock(block, 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()

	before := base.gets.Load()
	gen, ok, err := rawdb.ReadStateKVGeneration(buffer, missingTo)
	if err != nil || !ok || gen != 4 {
		t.Fatalf("ReadStateKVGeneration = gen:%d ok:%t err:%v, want 4/true/nil", gen, ok, err)
	}
	if after := base.gets.Load(); after != before {
		t.Fatalf("KVGeneration read-ahead missed cache: base gets %d -> %d", before, after)
	}
}

func TestStateReadAheadSkipsLegacyAssetsWhenEnabled(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner, to, witness := readAheadAddress(0x81), readAheadAddress(0x82), readAheadAddress(0x83)
	for _, addr := range []tcommon.Address{owner, to, witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 3}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}
	assetName := []byte("1002000")
	tokenKey := []byte("1002000")
	_ = rawdb.WriteStateKVLatest(disk, owner, 3, kvdomains.AccountAssetV2, tokenKey, encodeAccountAuxInt64(50))
	_ = rawdb.WriteStateKVLatest(disk, owner, 3, kvdomains.AccountAsset, assetName, encodeAccountAuxInt64(50))

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{
		Workers:                 1,
		SkipLegacyAssetPrefetch: func() bool { return true },
	})
	defer p.Close()
	if !p.EnqueueBlock(readAheadTransferAssetBlock(t, owner, to, witness, assetName), 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()

	stats := p.Stats()
	if stats.AssetLegacyRows != 0 {
		t.Fatalf("AssetLegacyRows = %d, want 0 when SkipLegacyAssetPrefetch is enabled", stats.AssetLegacyRows)
	}
	if stats.AssetV2Rows == 0 {
		t.Fatalf("AssetV2Rows = 0, want > 0")
	}

	before := base.gets.Load()
	if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owner, 3, kvdomains.AccountAssetV2, tokenKey); err != nil || !ok || len(got) == 0 {
		t.Fatalf("AccountAssetV2 miss: ok=%t err=%v", ok, err)
	}
	if after := base.gets.Load(); after != before {
		t.Fatalf("AccountAssetV2 should have been warmed: %d -> %d", before, after)
	}
}

func TestStateReadAheadDefaultWorkers(t *testing.T) {
	buffer := blockbuffer.New(rawdb.NewMemoryDatabase())
	p := NewStateReadAhead(buffer, StateReadAheadConfig{})
	if p.workers < 1 || p.workers > maxStateReadAheadWorkers {
		t.Fatalf("workers = %d, want [1, %d]", p.workers, maxStateReadAheadWorkers)
	}
	explicit := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 12})
	if explicit.workers != maxStateReadAheadWorkers {
		t.Fatalf("explicit capped workers = %d, want %d", explicit.workers, maxStateReadAheadWorkers)
	}
}

func TestStateReadAheadWarmsWithdrawBalanceAndRewardRows(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner, witness := readAheadAddress(0x91), readAheadAddress(0x92)
	const generation = uint64(5)
	for _, addr := range []tcommon.Address{owner, witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: generation}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawdb.WriteStateKVLatest(disk, tcommon.SystemAccountAddress, generation, kvdomains.SystemReward, rawdb.BeginCycleStateKey(owner[:]), []byte("begin-cycle")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, tcommon.SystemAccountAddress, generation, kvdomains.SystemReward, rawdb.EndCycleStateKey(owner[:]), []byte("end-cycle")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, owner, generation, kvdomains.AccountVotesAux, accountVoteKey(0), []byte("vote-0")); err != nil {
		t.Fatal(err)
	}

	wb, err := anypb.New(&contractpb.WithdrawBalanceContract{OwnerAddress: owner.Bytes()})
	if err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_WithdrawBalanceContract, Parameter: wb}}}}},
	})

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	if !p.EnqueueBlock(block, 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()

	before := base.gets.Load()
	if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, tcommon.SystemAccountAddress, generation, kvdomains.SystemReward, rawdb.BeginCycleStateKey(owner[:])); err != nil || !ok || string(got) != "begin-cycle" {
		t.Fatalf("BeginCycle = %q/%t/%v", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, tcommon.SystemAccountAddress, generation, kvdomains.SystemReward, rawdb.EndCycleStateKey(owner[:])); err != nil || !ok || string(got) != "end-cycle" {
		t.Fatalf("EndCycle = %q/%t/%v", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owner, generation, kvdomains.AccountVotesAux, accountVoteKey(0)); err != nil || !ok || string(got) != "vote-0" {
		t.Fatalf("AccountVotesAux(0) = %q/%t/%v", got, ok, err)
	}
	if after := base.gets.Load(); after != before {
		t.Fatalf("reward/vote read-ahead missed cache: base gets %d -> %d", before, after)
	}
}

func TestStateReadAheadWarmsVoteWitnessLegacyFreezeAndVMCallToken(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	voter := readAheadAddress(0xa1)
	srTarget := readAheadAddress(0xa2)
	delegOwner := readAheadAddress(0xa3)
	delegRecv := readAheadAddress(0xa4)
	unfreezeOwner := readAheadAddress(0xa5)
	unfreezeV2Owner := readAheadAddress(0xa6)
	vmCaller := readAheadAddress(0xa7)
	vmContract := readAheadAddress(0xa8)
	witness := readAheadAddress(0xa9)
	freezeV2Owner := readAheadAddress(0xaa)
	createOwner := readAheadAddress(0xab)
	const generation = uint64(6)
	const tokenID = int64(1002000)

	for _, addr := range []tcommon.Address{
		voter, srTarget, delegOwner, delegRecv, unfreezeOwner, unfreezeV2Owner,
		freezeV2Owner, createOwner, vmCaller, vmContract, witness, tcommon.SystemAccountAddress,
	} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: generation}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}

	tokenKey := []byte(strconv.FormatInt(tokenID, 10))
	expectedKV := []struct {
		addr   tcommon.Address
		domain kvdomains.KVDomain
		key    []byte
		val    []byte
	}{
		// VoteWitnessContract: SystemReward + AccountVotesAux + WitnessVoteState
		{tcommon.SystemAccountAddress, kvdomains.SystemReward, rawdb.BeginCycleStateKey(voter[:]), []byte("v-begin")},
		{tcommon.SystemAccountAddress, kvdomains.SystemReward, rawdb.EndCycleStateKey(voter[:]), []byte("v-end")},
		{voter, kvdomains.AccountVotesAux, accountVoteKey(0), []byte("v-vote-0")},
		{tcommon.SystemAccountAddress, kvdomains.WitnessVoteState, votesStoreKey(voter), []byte("v-pending")},
		{tcommon.SystemAccountAddress, kvdomains.WitnessVoteState, rawdb.VotesIndexMemberStateKey(voter), []byte{1}},
		// FreezeBalanceContract (delegated V1 ENERGY): SystemDelegation legacy + receiver AccountResourceAux (no spurious AccountFrozenBandwidthAux)
		{tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DelegatedResourceStateKey(delegOwner, delegRecv), []byte("dr-leg")},
		{tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(delegOwner[:]), []byte("idx-owner")},
		{tcommon.SystemAccountAddress, kvdomains.SystemDelegation, rawdb.DrAccountIndexLegacyStateKey(delegRecv[:]), []byte("idx-recv")},
		{delegRecv, kvdomains.AccountResourceAux, accountResourceKey, []byte("recv-res")},
		// UnfreezeBalanceContract (V1): withdrawReward + AccountVotesAux
		{tcommon.SystemAccountAddress, kvdomains.SystemReward, rawdb.BeginCycleStateKey(unfreezeOwner[:]), []byte("u1-begin")},
		{tcommon.SystemAccountAddress, kvdomains.SystemReward, rawdb.EndCycleStateKey(unfreezeOwner[:]), []byte("u1-end")},
		{unfreezeOwner, kvdomains.AccountVotesAux, accountVoteKey(0), []byte("u1-vote-0")},
		// FreezeBalanceV2Contract (ENERGY): AccountFrozenV2Aux(ENERGY) only (no spurious SystemReward)
		{freezeV2Owner, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY), []byte("f2-en")},
		// UnfreezeBalanceV2Contract (ENERGY): AccountFrozenV2Aux(ENERGY) + AccountVotesAux
		{unfreezeV2Owner, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_ENERGY), []byte("u2-en")},
		{unfreezeV2Owner, kvdomains.AccountVotesAux, accountVoteKey(0), []byte("u2-vote-0")},
		// TriggerSmartContract & CreateSmartContract with CallTokenValue > 0: AccountAssetV2 + SystemAsset
		{vmCaller, kvdomains.AccountAssetV2, tokenKey, encodeAccountAuxInt64(500)},
		{vmContract, kvdomains.AccountAssetV2, tokenKey, encodeAccountAuxInt64(100)},
		{createOwner, kvdomains.AccountAssetV2, tokenKey, encodeAccountAuxInt64(250)},
		{tcommon.SystemAccountAddress, kvdomains.SystemAsset, assetIDKey(assetV2Tag, tokenID), []byte("asset-meta")},
	}
	for _, row := range expectedKV {
		if err := rawdb.WriteStateKVLatest(disk, row.addr, generation, row.domain, row.key, row.val); err != nil {
			t.Fatal(err)
		}
	}
	// Seed unused rows to verify we do NOT issue spurious prefetches for them.
	if err := rawdb.WriteStateKVLatest(disk, delegRecv, generation, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0), []byte("unused-bw1")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, tcommon.SystemAccountAddress, generation, kvdomains.SystemReward, rawdb.BeginCycleStateKey(freezeV2Owner[:]), []byte("unused-f2-begin")); err != nil {
		t.Fatal(err)
	}

	voteParam, err := anypb.New(&contractpb.VoteWitnessContract{
		OwnerAddress: voter.Bytes(),
		Votes:        []*contractpb.VoteWitnessContract_Vote{{VoteAddress: srTarget.Bytes(), VoteCount: 10}},
	})
	if err != nil {
		t.Fatal(err)
	}
	freezeParam, err := anypb.New(&contractpb.FreezeBalanceContract{
		OwnerAddress:    delegOwner.Bytes(),
		ReceiverAddress: delegRecv.Bytes(),
		FrozenBalance:   1_000_000,
		FrozenDuration:  3,
		Resource:        corepb.ResourceCode_ENERGY,
	})
	if err != nil {
		t.Fatal(err)
	}
	unfreezeParam, err := anypb.New(&contractpb.UnfreezeBalanceContract{
		OwnerAddress: unfreezeOwner.Bytes(),
		Resource:     corepb.ResourceCode_BANDWIDTH,
	})
	if err != nil {
		t.Fatal(err)
	}
	freezeV2Param, err := anypb.New(&contractpb.FreezeBalanceV2Contract{
		OwnerAddress:  freezeV2Owner.Bytes(),
		FrozenBalance: 1_000_000,
		Resource:      corepb.ResourceCode_ENERGY,
	})
	if err != nil {
		t.Fatal(err)
	}
	unfreezeV2Param, err := anypb.New(&contractpb.UnfreezeBalanceV2Contract{
		OwnerAddress:    unfreezeV2Owner.Bytes(),
		UnfreezeBalance: 1_000_000,
		Resource:        corepb.ResourceCode_ENERGY,
	})
	if err != nil {
		t.Fatal(err)
	}
	vmTokenParam, err := anypb.New(&contractpb.TriggerSmartContract{
		OwnerAddress:    vmCaller.Bytes(),
		ContractAddress: vmContract.Bytes(),
		TokenId:         tokenID,
		CallTokenValue:  50,
	})
	if err != nil {
		t.Fatal(err)
	}
	createTokenParam, err := anypb.New(&contractpb.CreateSmartContract{
		OwnerAddress:   createOwner.Bytes(),
		TokenId:        tokenID,
		CallTokenValue: 25,
	})
	if err != nil {
		t.Fatal(err)
	}

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 1, WitnessAddress: witness.Bytes()}},
		Transactions: []*corepb.Transaction{
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_VoteWitnessContract, Parameter: voteParam}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_FreezeBalanceContract, Parameter: freezeParam}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_UnfreezeBalanceContract, Parameter: unfreezeParam}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_FreezeBalanceV2Contract, Parameter: freezeV2Param}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_UnfreezeBalanceV2Contract, Parameter: unfreezeV2Param}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_TriggerSmartContract, Parameter: vmTokenParam}}}},
			{RawData: &corepb.TransactionRaw{Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_CreateSmartContract, Parameter: createTokenParam}}}},
		},
	})

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(2 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	if !p.EnqueueBlock(block, 1) {
		t.Fatal("read-ahead block rejected")
	}
	p.Wait()

	before := base.gets.Load()
	if _, ok, err := rawdb.ReadStateAccountLatestNoCopy(buffer, srTarget); err != nil || !ok {
		t.Fatalf("vote target account miss: ok=%t err=%v", ok, err)
	}
	for i, row := range expectedKV {
		got, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, row.addr, generation, row.domain, row.key)
		if err != nil || !ok || !bytes.Equal(got, row.val) {
			t.Fatalf("row %d (domain=%#x): got=%q ok=%v err=%v, want %q", i, row.domain, got, ok, err, row.val)
		}
	}
	if after := base.gets.Load(); after != before {
		t.Fatalf("expanded read-ahead missed cache: base gets %d -> %d", before, after)
	}
	// Verify spurious rows were NOT prefetched (must hit durable base on demand).
	if _, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, delegRecv, generation, kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0)); err != nil || !ok {
		t.Fatalf("unused receiver bw1 read failed: ok=%t err=%v", ok, err)
	}
	if _, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, tcommon.SystemAccountAddress, generation, kvdomains.SystemReward, rawdb.BeginCycleStateKey(freezeV2Owner[:])); err != nil || !ok {
		t.Fatalf("unused freezeV2 reward read failed: ok=%t err=%v", ok, err)
	}
	if after := base.gets.Load(); after != before+2 {
		t.Fatalf("spurious rows were unexpectedly prefetched: base gets %d -> %d, want +2", before, after)
	}
}
