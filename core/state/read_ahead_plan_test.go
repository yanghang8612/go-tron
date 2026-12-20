package state

import (
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestStateReadAheadPlanWarmsOwnerRowsInCurrentGeneration(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner, to, contract, witness := readAheadAddress(1), readAheadAddress(2), readAheadAddress(3), readAheadAddress(4)
	for _, address := range []struct{ last byte }{{1}, {2}, {3}, {4}} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 11}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, readAheadAddress(address.last), encoded); err != nil {
			t.Fatal(err)
		}
	}
	block := readAheadTestBlock(t, owner, to, contract, witness)
	block.Proto().Transactions[1].RawData.Contract[0].PermissionId = 5
	block = types.NewBlockFromPB(block.Proto())
	rows := []struct {
		domain kvdomains.KVDomain
		key    []byte
	}{
		{kvdomains.AccountPermissionAux, accountOwnerPermissionKey},
		{kvdomains.AccountPermissionAux, accountActivePermissionKey(5)},
		{kvdomains.AccountFrozenBandwidthAux, accountFrozenBandwidthKey(0)},
		{kvdomains.AccountResourceAux, accountResourceKey},
	}
	for _, row := range rows {
		if err := rawdb.WriteStateKVLatest(disk, owner, 10, row.domain, row.key, []byte("old")); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(disk, owner, 11, row.domain, row.key, []byte("current")); err != nil {
			t.Fatal(err)
		}
	}
	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	p.EnqueueBlock(block, 1)
	p.Wait()
	before := base.gets.Load()
	for _, row := range rows {
		value, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owner, 11, row.domain, row.key)
		if err != nil || !ok || string(value) != "current" {
			t.Fatalf("owner row: %q/%v/%v", value, ok, err)
		}
	}
	if base.gets.Load() != before {
		t.Fatal("canonical permission/resource read reached durable base")
	}
	// A subsequent envelope-generation change must select different physical
	// rows, even when all of the old generation was warmed successfully.
	for _, row := range rows {
		value, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owner, 12, row.domain, row.key)
		if err != nil || ok || value != nil {
			t.Fatalf("generation 12 reused old row: %q/%v/%v", value, ok, err)
		}
	}
}

func TestStateReadAheadSkipsAccountResourceAuxForPureTransferContract(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner, to, witness := readAheadAddress(0x61), readAheadAddress(0x62), readAheadAddress(0x63)
	for _, addr := range []byte{0x61, 0x62, 0x63} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 5}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, readAheadAddress(addr), encoded); err != nil {
			t.Fatal(err)
		}
	}
	// Seed AccountResourceAux for owner (exists on disk as with any account that previously ran TRC20).
	if err := rawdb.WriteStateKVLatest(disk, owner, 5, kvdomains.AccountResourceAux, accountResourceKey, []byte("res-row")); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, owner, 5, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH), []byte("bw-v2")); err != nil {
		t.Fatal(err)
	}

	param, err := anypb.New(&contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    to[:],
		Amount:       1_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         72_850_000,
				WitnessAddress: witness[:],
			},
		},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		}},
	})

	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	p.EnqueueBlock(block, 1)
	p.Wait()

	before := base.gets.Load()
	// Bandwidth V2 row MUST already be warmed in baseReadCache (0 extra durable reads).
	if v, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owner, 5, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH)); err != nil || !ok || string(v) != "bw-v2" {
		t.Fatalf("bandwidth V2 row = %q/%v/%v", v, ok, err)
	}
	if got := base.gets.Load(); got != before {
		t.Fatalf("bandwidth V2 row was not prefetched: base gets %d -> %d", before, got)
	}
	// AccountResourceAux MUST NOT have been prefetched for pure TransferContract, so reading it hits durable base once.
	if v, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, owner, 5, kvdomains.AccountResourceAux, accountResourceKey); err != nil || !ok || string(v) != "res-row" {
		t.Fatalf("resource row = %q/%v/%v", v, ok, err)
	}
	if got := base.gets.Load(); got != before+1 {
		t.Fatalf("expected AccountResourceAux to be skipped by TransferContract read-ahead (base gets %d -> %d, want +1)", before, got)
	}
}

func TestStateReadAheadSkipsAccountResourceAuxForBandwidthDelegation(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	owner, recv, witness := readAheadAddress(0x71), readAheadAddress(0x72), readAheadAddress(0x73)
	for _, addr := range []tcommon.Address{owner, recv, witness, tcommon.SystemAccountAddress} {
		encoded, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 3}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, addr, encoded); err != nil {
			t.Fatal(err)
		}
	}
	for _, addr := range []tcommon.Address{owner, recv} {
		if err := rawdb.WriteStateKVLatest(disk, addr, 3, kvdomains.AccountResourceAux, accountResourceKey, []byte("res")); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(disk, addr, 3, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH), []byte("bw")); err != nil {
			t.Fatal(err)
		}
	}
	param, err := anypb.New(&contractpb.DelegateResourceContract{
		OwnerAddress:    owner[:],
		ReceiverAddress: recv[:],
		Resource:        corepb.ResourceCode_BANDWIDTH,
		Balance:         1_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 72_860_000, WitnessAddress: witness[:]},
		},
		Transactions: []*corepb.Transaction{{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_DelegateResourceContract,
					Parameter: param,
				}},
			},
		}},
	})
	base := &readAheadCountingReader{KeyValueReader: disk}
	buffer := blockbuffer.New(base)
	buffer.SetBaseReadCacheSize(1 << 20)
	p := NewStateReadAhead(buffer, StateReadAheadConfig{Workers: 1})
	defer p.Close()
	p.EnqueueBlock(block, 1)
	p.Wait()

	before := base.gets.Load()
	for _, addr := range []tcommon.Address{owner, recv} {
		if v, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, addr, 3, kvdomains.AccountFrozenV2Aux, accountFrozenV2Key(corepb.ResourceCode_BANDWIDTH)); err != nil || !ok || string(v) != "bw" {
			t.Fatalf("bw row %s = %q/%v/%v", addr.Hex(), v, ok, err)
		}
	}
	if got := base.gets.Load(); got != before {
		t.Fatalf("bandwidth V2 rows not prefetched: %d -> %d", before, got)
	}
	for _, addr := range []tcommon.Address{owner, recv} {
		if v, ok, err := rawdb.ReadStateKVLatestNoCopy(buffer, addr, 3, kvdomains.AccountResourceAux, accountResourceKey); err != nil || !ok || string(v) != "res" {
			t.Fatalf("res row %s = %q/%v/%v", addr.Hex(), v, ok, err)
		}
	}
	if got := base.gets.Load(); got != before+2 {
		t.Fatalf("expected AccountResourceAux skipped for BANDWIDTH delegation owner & receiver (gets %d -> %d, want +2)", before, got)
	}
}
