package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestOverlayKVStoreSemantics(t *testing.T) {
	base := memorydb.New()
	delta := memorydb.New()

	_ = base.Put([]byte("a-1"), []byte("base1"))
	_ = base.Put([]byte("a-2"), []byte("base2"))
	_ = base.Put([]byte("a-3"), []byte("base3"))
	_ = base.Put([]byte("b-1"), []byte("other"))

	ov := newOverlayKVStore(base, delta, false, 32<<20)

	// Overwrite a-2, delete a-1, insert a-2b.
	if err := ov.Put([]byte("a-2"), []byte("delta2")); err != nil {
		t.Fatalf("Put a-2: %v", err)
	}
	if err := ov.Delete([]byte("a-1")); err != nil {
		t.Fatalf("Delete a-1: %v", err)
	}
	if err := ov.Put([]byte("a-2b"), []byte("delta2b")); err != nil {
		t.Fatalf("Put a-2b: %v", err)
	}

	// Base must remain completely untouched.
	if got, err := base.Get([]byte("a-1")); err != nil || string(got) != "base1" {
		t.Fatalf("base mutated for a-1: got=%q err=%v", got, err)
	}
	if got, err := base.Get([]byte("a-2")); err != nil || string(got) != "base2" {
		t.Fatalf("base mutated for a-2: got=%q err=%v", got, err)
	}

	// Point reads on overlay.
	if has, err := ov.Has([]byte("a-1")); err != nil || has {
		t.Fatalf("a-1 should be hidden by tombstone: has=%v err=%v", has, err)
	}
	if _, err := ov.Get([]byte("a-1")); err == nil || !ov.IsKeyNotFound(err) {
		t.Fatalf("Get a-1 should return IsKeyNotFound error, got %v", err)
	}
	if got, err := ov.Get([]byte("a-2")); err != nil || string(got) != "delta2" {
		t.Fatalf("Get a-2: got=%q err=%v", got, err)
	}
	if got, err := ov.Get([]byte("a-3")); err != nil || string(got) != "base3" {
		t.Fatalf("Get a-3: got=%q err=%v", got, err)
	}

	// Merged prefix iteration over "a-".
	it := ov.NewIterator([]byte("a-"), nil)
	defer it.Release()
	var keys, vals []string
	for it.Next() {
		keys = append(keys, string(it.Key()))
		vals = append(vals, string(it.Value()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	wantKeys := []string{"a-2", "a-2b", "a-3"}
	wantVals := []string{"delta2", "delta2b", "base3"}
	if strings.Join(keys, ",") != strings.Join(wantKeys, ",") || strings.Join(vals, ",") != strings.Join(wantVals, ",") {
		t.Fatalf("merged iterator mismatch: keys=%v vals=%v", keys, vals)
	}

	// Verify SetCachePaused bypasses fastcache reads/writes and drops stale entries.
	ov.SetCachePaused(true)
	if err := delta.Put([]byte("a-3"), encodeOverlayPut([]byte("paused-delta3"))); err != nil {
		t.Fatalf("delta.Put while paused: %v", err)
	}
	if got, err := ov.Get([]byte("a-3")); err != nil || string(got) != "paused-delta3" {
		t.Fatalf("Get while cache paused should bypass stale cache: got=%q err=%v", got, err)
	}
	ov.SetCachePaused(false)
	if got, err := ov.Get([]byte("a-3")); err != nil || string(got) != "paused-delta3" {
		t.Fatalf("Get after cache resumed: got=%q err=%v", got, err)
	}
}

func TestParseTargetFilter(t *testing.T) {
	bn128, err := parseTargetFilter("0x06,0x07,0x08")
	if err != nil {
		t.Fatalf("parseTargetFilter: %v", err)
	}
	for _, d := range []uint64{0x06, 0x07, 0x08} {
		var addr tcommon.Address
		addr[0] = 0x41
		addr[20] = byte(d)
		if got, ok := bn128.match(addr); !ok || got != d {
			t.Fatalf("expected match for %#x, got ok=%v disc=%#x", d, ok, got)
		}
	}
	var ecRec tcommon.Address
	ecRec[0] = 0x41
	ecRec[20] = 0x01
	if _, ok := bn128.match(ecRec); ok {
		t.Fatal("0x01 should not match bn128 filter")
	}

	all, err := parseTargetFilter("all")
	if err != nil {
		t.Fatalf("parseTargetFilter all: %v", err)
	}
	if got, ok := all.match(ecRec); !ok || got != 0x01 {
		t.Fatalf("all filter should match 0x01, got ok=%v disc=%#x", ok, got)
	}
}

// TestBackwardUnwindPrecompileScan inserts 3 real blocks through core.BlockChain
// with HistoryEnabled=true:
//   - Block 1: deploys a contract whose runtime code invokes bn128Add (0x06),
//     bn128Mul (0x07), and bn128Pairing (0x08) via STATICCALL.
//   - Block 2: triggers the contract (invoking 0x06, 0x07, 0x08).
//   - Block 3: plain TRX transfer (no VM txs).
//
// It then runs runBackwardScan from HEAD=3 down to block 1 on an overlay over
// the committed database and verifies all three BN128 calls are discovered at
// block 2 without mutating the base database.
func TestBackwardUnwindPrecompileScan(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	witness := tcommon.BytesToAddress([]byte{0x41, 0xcc, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x15})
	owner := tcommon.BytesToAddress([]byte{0x41, 0xaa, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13})
	receiver := tcommon.BytesToAddress([]byte{0x41, 0xbb, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x14})

	cfgCopy := *params.MainnetChainConfig
	cfgCopy.HistoryEnabled = true

	genesis := &params.Genesis{
		Config:    &cfgCopy,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witness, Balance: 1_000_000},
			{Address: owner, Balance: 100_000_000_000},
			{Address: receiver, Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, VoteCount: 1000, URL: "http://w"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time":       1<<62 - 1,
			"change_delegation":           1,
			"current_cycle_number":        7,
			"allow_creation_of_contracts": 1,
			"allow_tvm_constantinople":    1,
			"allow_tvm_istanbul":          1,
			"allow_tvm_solidity059":       1,
			"energy_fee":                  100,
		},
	}
	if _, _, err := core.SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabase(diskdb)
	bc, err := core.NewBlockChain(diskdb, sdb, &cfgCopy)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	genesisHash := bc.CurrentBlock().Hash()

	// Runtime bytecode:
	//   STATICCALL(gas, 0x06, 0, 128, 0, 64) ; POP
	//   STATICCALL(gas, 0x07, 0,  96, 0, 64) ; POP
	//   STATICCALL(gas, 0x08, 0,   0, 0, 32) ; POP
	//   STOP
	runtimeCode := []byte{
		0x60, 0x40, 0x60, 0x00, 0x60, 0x80, 0x60, 0x00, 0x60, 0x06, 0x5a, 0xfa, 0x50,
		0x60, 0x40, 0x60, 0x00, 0x60, 0x60, 0x60, 0x00, 0x60, 0x07, 0x5a, 0xfa, 0x50,
		0x60, 0x20, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x08, 0x5a, 0xfa, 0x50,
		0x00,
	}
	initCode := append([]byte{
		0x60, byte(len(runtimeCode)),
		0x60, 0x0c,
		0x60, 0x00,
		0x39,
		0x60, byte(len(runtimeCode)),
		0x60, 0x00,
		0xf3,
	}, runtimeCode...)

	makePBTx := func(ct corepb.Transaction_Contract_ContractType, msg proto.Message, feeLimit int64) *corepb.Transaction {
		a, err := anypb.New(msg)
		if err != nil {
			t.Fatalf("anypb.New: %v", err)
		}
		return &corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Expiration: 60_000,
				FeeLimit:   feeLimit,
				Contract:   []*corepb.Transaction_Contract{{Type: ct, Parameter: a}},
			},
			Ret: []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}},
		}
	}

	insert := func(num int64, txs ...*corepb.Transaction) *types.Block {
		parent := bc.CurrentBlock()
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         num,
					Timestamp:      num * 3000,
					ParentHash:     parent.Hash().Bytes(),
					WitnessAddress: witness.Bytes(),
					Version:        params.BlockVersion,
				},
			},
			Transactions: txs,
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", num, err)
		}
		return blk
	}

	// Block 1: deploy BN128 caller contract.
	createTx := makePBTx(corepb.Transaction_Contract_CreateSmartContract, &contractpb.CreateSmartContract{
		OwnerAddress: owner[:],
		NewContract: &contractpb.SmartContract{
			OriginAddress:              owner[:],
			Bytecode:                   initCode,
			Name:                       "BN128Caller",
			ConsumeUserResourcePercent: 100,
			OriginEnergyLimit:          10_000_000,
		},
	}, 1_000_000_000)
	insert(1, createTx)

	infos1 := rawdb.ReadTransactionInfosByBlock(bc.ChainDB(), 1)
	if len(infos1) != 1 || len(infos1[0].ContractAddress) != tcommon.AddressLength {
		t.Fatalf("block 1 deploy missing contract address: infos=%v", infos1)
	}
	contractAddr := tcommon.BytesToAddress(infos1[0].ContractAddress)

	// Block 2: trigger the contract -> invokes 0x06, 0x07, 0x08!
	triggerTx := makePBTx(corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{
		OwnerAddress:    owner[:],
		ContractAddress: contractAddr[:],
		Data:            []byte{0x12, 0x34, 0x56, 0x78},
	}, 1_000_000_000)
	insert(2, triggerTx)

	infos2 := rawdb.ReadTransactionInfosByBlock(bc.ChainDB(), 2)
	if len(infos2) != 1 || infos2[0].Result != corepb.TransactionInfo_SUCESS {
		t.Fatalf("block 2 trigger failed: infos=%v", infos2)
	}

	// Block 3: plain TRX transfer (no VM txs).
	transferTx := makePBTx(corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
		OwnerAddress: owner[:],
		ToAddress:    receiver[:],
		Amount:       10_000,
	}, 0)
	insert(3, transferTx)

	// Close flushes buffered state & history cleanly into diskdb.
	if err := bc.Close(); err != nil {
		t.Fatalf("bc.Close: %v", err)
	}

	// Snapshot owner latest account row in diskdb before running the scanner.
	origOwnerRow, ok, err := rawdb.ReadStateAccountLatest(diskdb, owner)
	if err != nil || !ok {
		t.Fatalf("ReadStateAccountLatest(owner): ok=%v err=%v", ok, err)
	}

	chainDB := rawdb.NewChainDB(diskdb, rawdb.NoopAncient{})
	filter, err := parseTargetFilter("0x06,0x07,0x08")
	if err != nil {
		t.Fatalf("parseTargetFilter: %v", err)
	}
	var outBuf bytes.Buffer
	summary, err := runBackwardScan(diskdb, diskdb, chainDB, nil, memorydb.New(), 3, scanConfig{
		FromBlock:               3,
		ToBlock:                 1,
		ReadCacheBytes:          32 << 20,
		GenesisHash:             genesisHash,
		GenesisTimestamp:        0,
		EnergyLimitForkBlockNum: params.MainnetChainConfig.EnergyLimitForkBlockNum(),
		Targets:                 filter,
		StrictExec:              true,
		HitWriter:               &outBuf,
	})
	if err != nil {
		t.Fatalf("runBackwardScan: %v", err)
	}

	if summary.BlocksScanned != 3 {
		t.Fatalf("BlocksScanned=%d, want 3", summary.BlocksScanned)
	}
	if summary.VMBlocksExecuted != 2 {
		t.Fatalf("VMBlocksExecuted=%d, want 2 (block 3 transfer skipped)", summary.VMBlocksExecuted)
	}
	if summary.ExecErrors != 0 {
		t.Fatalf("ExecErrors=%d, want 0", summary.ExecErrors)
	}
	if summary.TotalHits != 3 || summary.UniqueHitBlocks != 1 {
		t.Fatalf("unexpected hit counts: total=%d uniqueBlocks=%d byTarget=%v", summary.TotalHits, summary.UniqueHitBlocks, summary.HitsByTarget)
	}

	lines := strings.Split(strings.TrimSpace(outBuf.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 JSONL hit lines, got %d: %s", len(lines), outBuf.String())
	}
	wantDiscs := []string{"0x06", "0x07", "0x08"}
	for i, line := range lines {
		var h scanHit
		if err := json.Unmarshal([]byte(line), &h); err != nil {
			t.Fatalf("unmarshal hit %d: %v", i, err)
		}
		if h.BlockNum != 2 || h.TargetDisc != wantDiscs[i] || h.Op != "STATICCALL" || !h.PrecompileSuccess {
			t.Errorf("hit[%d] mismatch: %+v", i, h)
		}
	}

	// Verify diskdb was NOT mutated by the backward unwind scan.
	afterOwnerRow, ok, err := rawdb.ReadStateAccountLatest(diskdb, owner)
	if err != nil || !ok || !bytes.Equal(origOwnerRow, afterOwnerRow) {
		t.Fatalf("base DB was mutated by backward scan!")
	}

	// Also verify sub-range scanning with batched pre-unwind (HEAD=3 -> FromBlock=2, ToBlock=2).
	var subBuf bytes.Buffer
	subSummary, err := runBackwardScan(diskdb, diskdb, chainDB, nil, memorydb.New(), 3, scanConfig{
		FromBlock:               2,
		ToBlock:                 2,
		ReadCacheBytes:          32 << 20,
		GenesisHash:             genesisHash,
		GenesisTimestamp:        0,
		EnergyLimitForkBlockNum: params.MainnetChainConfig.EnergyLimitForkBlockNum(),
		Targets:                 filter,
		StrictExec:              true,
		HitWriter:               &subBuf,
	})
	if err != nil {
		t.Fatalf("sub-range runBackwardScan: %v", err)
	}
	if subSummary.BlocksScanned != 1 || subSummary.TotalHits != 3 || subSummary.ExecErrors != 0 {
		t.Fatalf("unexpected sub-range summary: %+v", subSummary)
	}
	if subBuf.String() != outBuf.String() {
		t.Fatalf("sub-range hits differ from full scan:\nsub=%s\nfull=%s", subBuf.String(), outBuf.String())
	}

	// Verify graceful cancellation returns Interrupted=true without error.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	cancelSummary, err := runBackwardScan(diskdb, diskdb, chainDB, nil, memorydb.New(), 3, scanConfig{
		Context:                 canceledCtx,
		FromBlock:               3,
		ToBlock:                 1,
		ReadCacheBytes:          32 << 20,
		GenesisHash:             genesisHash,
		GenesisTimestamp:        0,
		EnergyLimitForkBlockNum: params.MainnetChainConfig.EnergyLimitForkBlockNum(),
		Targets:                 filter,
		StrictExec:              true,
	})
	if err != nil {
		t.Fatalf("canceled runBackwardScan returned error: %v", err)
	}
	if !cancelSummary.Interrupted || cancelSummary.BlocksScanned != 0 {
		t.Fatalf("expected Interrupted=true and BlocksScanned=0, got %+v", cancelSummary)
	}
}
