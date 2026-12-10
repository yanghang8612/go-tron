package core

import (
	"bytes"
	"encoding/binary"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestTronBackend_HeadDPCacheDoesNotPoisonDuringTransition(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)

	// Populate initial cache at stable even generation.
	dp0, err := backend.headDynamicPropertiesStrict()
	if err != nil {
		t.Fatalf("initial headDynamicPropertiesStrict: %v", err)
	}
	if backend.headDPCache.Load() == nil {
		t.Fatal("expected headDPCache to populate at stable generation")
	}
	origFee := dp0.EnergyFee()

	// Simulate an aborted switchFork / mid-CommitBlock transition where
	// headStateSeq is odd and bc.buffer temporarily holds another branch's DP.
	bc.beginHeadStateTransition()
	bc.buffer.BeginBlock(tcommon.Hash{0xaa}, 999)
	rawdb.WriteDynamicProperty(bc.buffer, "ENERGY_FEE", binary.BigEndian.AppendUint64(nil, uint64(origFee+777)))

	// Clear cache and read while transition is in flight: must NOT store the
	// transient DP into headDPCache.
	backend.headDPCache.Store(nil)
	if _, err := backend.headDynamicPropertiesStrict(); err != nil {
		t.Fatalf("in-transition read failed: %v", err)
	}
	if cached := backend.headDPCache.Load(); cached != nil {
		t.Fatalf("headDPCache was poisoned during in-flight transition: %+v", cached)
	}

	// Roll back transient layer (like an aborted switchFork keeping same head
	// block/hash/root) and finish transition.
	bc.buffer.DiscardActive()
	bc.endHeadStateTransition()

	dpAfter, err := backend.headDynamicPropertiesStrict()
	if err != nil {
		t.Fatalf("post-transition headDynamicPropertiesStrict: %v", err)
	}
	if dpAfter.EnergyFee() != origFee {
		t.Fatalf("post-transition EnergyFee = %d, want %d", dpAfter.EnergyFee(), origFee)
	}
	if cached := backend.headDPCache.Load(); cached == nil || cached.stateSeq != bc.HeadStateSeq() {
		t.Fatalf("expected clean cache entry at seq=%d, got %+v", bc.HeadStateSeq(), cached)
	}
}

func TestTronBackend_GetContractInfoRuntimeCodeAndState(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)

	addr := testCoreAddr(42)
	initcode := []byte{0x60, 0x01, 0x60, 0x02}
	runtimeCode := []byte{0x60, 0x80, 0x60, 0x40, 0x52}

	parentHash := bc.CurrentBlock().Hash()
	blockHash := tcommon.Hash{0x42}
	bc.buffer.BeginBlock(blockHash, 1)
	sdb, err := bc.openCurrentState()
	if err != nil {
		t.Fatalf("openCurrentState: %v", err)
	}
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetContract(addr, &contractpb.SmartContract{
		ContractAddress: addr[:],
		Bytecode:        initcode,
		Name:            "RuntimeCheck",
	})
	sdb.SetCode(addr, runtimeCode)
	cs := types.NewContractState(5)
	cs.AddEnergyUsage(12345)
	cs.SetEnergyFactor(3000)
	if err := sdb.WriteContractState(addr, cs); err != nil {
		t.Fatalf("WriteContractState: %v", err)
	}
	if _, _, err := sdb.CommitWithStatsOptions(state.CommitOptions{
		BlockNumber: 1,
		BlockHash:   blockHash,
		ParentHash:  parentHash,
	}); err != nil {
		t.Fatalf("state commit: %v", err)
	}
	bc.buffer.CommitBlock()

	info, err := backend.GetContractInfo(addr)
	if err != nil {
		t.Fatalf("GetContractInfo: %v", err)
	}
	if !bytes.Equal(info.Runtimecode, runtimeCode) {
		t.Fatalf("Runtimecode = %x, want deployed runtime %x (not initcode %x)", info.Runtimecode, runtimeCode, initcode)
	}
	if info.ContractState == nil || info.ContractState.EnergyUsage != 12345 || info.ContractState.EnergyFactor != 3000 || info.ContractState.UpdateCycle != 5 {
		t.Fatalf("unexpected ContractState: %+v", info.ContractState)
	}
}

func TestTronBackend_BuildContractTransactionNilHeadAndCurrentBlockHash(t *testing.T) {
	bc, cleanup := newTestBlockchain(t)
	defer cleanup()
	backend := NewTronBackend(bc, nil)

	h, ok := backend.CurrentBlockHash()
	if !ok || h != bc.CurrentBlock().Hash() {
		t.Fatalf("CurrentBlockHash = (%x, %v), want (%x, true)", h, ok, bc.CurrentBlock().Hash())
	}
	if n := backend.TotalSignNum(); n != 5 {
		t.Fatalf("TotalSignNum = %d, want 5", n)
	}

	// Nil currentBlock must return an error instead of panicking.
	bc.currentBlock.Store(nil)
	if _, ok := backend.CurrentBlockHash(); ok {
		t.Fatal("expected CurrentBlockHash ok=false when currentBlock is nil")
	}
	if _, err := backend.BuildContractTransaction(
		corepb.Transaction_Contract_TransferContract,
		&contractpb.TransferContract{},
		0,
	); err == nil {
		t.Fatal("expected error from BuildContractTransaction with nil currentBlock")
	}
}
