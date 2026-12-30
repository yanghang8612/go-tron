package state

import (
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
)

// Test 1: Defaults — NewDynamicProperties returns correct default values.
func TestNewDynamicProperties_Defaults(t *testing.T) {
	dp := NewDynamicProperties()

	if got := dp.MaintenanceTimeInterval(); got != 21600000 {
		t.Errorf("MaintenanceTimeInterval: got %d, want 21600000", got)
	}
	if got := dp.WitnessPayPerBlock(); got != 32000000 {
		t.Errorf("WitnessPayPerBlock: got %d, want 32000000", got)
	}
	if got := dp.WitnessStandbyAllowance(); got != 115200000000 {
		t.Errorf("WitnessStandbyAllowance: got %d, want 115200000000", got)
	}
	if got := dp.TransactionFee(); got != 10 {
		t.Errorf("TransactionFee: got %d, want 10", got)
	}
	if got := dp.EnergyFee(); got != 100 {
		t.Errorf("EnergyFee: got %d, want 100", got)
	}
	if got := dp.CreateAccountFee(); got != 100000 {
		t.Errorf("CreateAccountFee: got %d, want 100000", got)
	}
	if got := dp.CreateNewAccountFeeInSystemContract(); got != 0 {
		t.Errorf("CreateNewAccountFeeInSystemContract: got %d, want 0", got)
	}
	if got := dp.TotalEnergyCurrentLimit(); got != 50000000000 {
		t.Errorf("TotalEnergyCurrentLimit: got %d, want 50000000000", got)
	}
	if got := dp.TotalNetLimit(); got != 43200000000 {
		t.Errorf("TotalNetLimit: got %d, want 43200000000", got)
	}
	if got := dp.UnfreezeDelayDays(); got != 0 {
		t.Errorf("UnfreezeDelayDays: got %d, want 0", got)
	}
	if got := dp.MaxCpuTimeOfOneTx(); got != 50 {
		t.Errorf("MaxCpuTimeOfOneTx: got %d, want 50", got)
	}
	if got := dp.AllowNewResourceModel(); got != false {
		t.Errorf("AllowNewResourceModel: got %v, want false", got)
	}
	if got := dp.LatestBlockHeaderNumber(); got != 0 {
		t.Errorf("LatestBlockHeaderNumber: got %d, want 0", got)
	}
	if got := dp.LatestBlockHeaderTimestamp(); got != 0 {
		t.Errorf("LatestBlockHeaderTimestamp: got %d, want 0", got)
	}
	if got := dp.LatestSolidifiedBlockNum(); got != 0 {
		t.Errorf("LatestSolidifiedBlockNum: got %d, want 0", got)
	}
	if got := dp.NextMaintenanceTime(); got != 0 {
		t.Errorf("NextMaintenanceTime: got %d, want 0", got)
	}
	if got := dp.LatestBlockHeaderHash(); !got.IsEmpty() {
		t.Errorf("LatestBlockHeaderHash: expected empty hash, got %v", got)
	}
}

// Test 2: Set/Get — set values and verify via typed getters.
func TestDynamicProperties_SetGet(t *testing.T) {
	dp := NewDynamicProperties()

	dp.SetLatestBlockHeaderNumber(42)
	dp.SetLatestBlockHeaderTimestamp(1700000000)
	dp.SetLatestSolidifiedBlockNum(40)
	dp.SetNextMaintenanceTime(1700021600000)

	h := common.HexToHash("aabbccdd")
	dp.SetLatestBlockHeaderHash(h)

	if got := dp.LatestBlockHeaderNumber(); got != 42 {
		t.Errorf("LatestBlockHeaderNumber: got %d, want 42", got)
	}
	if got := dp.LatestBlockHeaderTimestamp(); got != 1700000000 {
		t.Errorf("LatestBlockHeaderTimestamp: got %d, want 1700000000", got)
	}
	if got := dp.LatestSolidifiedBlockNum(); got != 40 {
		t.Errorf("LatestSolidifiedBlockNum: got %d, want 40", got)
	}
	if got := dp.NextMaintenanceTime(); got != 1700021600000 {
		t.Errorf("NextMaintenanceTime: got %d, want 1700021600000", got)
	}
	if got := dp.LatestBlockHeaderHash(); got != h {
		t.Errorf("LatestBlockHeaderHash: got %v, want %v", got, h)
	}
}

// Test 3: Flush and Load — flush to DB then load back and verify.
func TestDynamicProperties_FlushAndLoad(t *testing.T) {
	dp := NewDynamicProperties()

	dp.SetLatestBlockHeaderNumber(100)
	dp.SetLatestBlockHeaderTimestamp(1699999999)
	dp.SetLatestSolidifiedBlockNum(99)
	dp.SetNextMaintenanceTime(1700100000)
	dp.Set("energy_fee", 200)
	dp.SetAllowTvmPrague(true)
	dp.SetBlockHashHistoryInstalled(true)
	dp.SetAllowHardenResourceCalculation(true)
	dp.SetAllowHardenExchangeCalculation(true)

	h := common.HexToHash("deadbeef")
	dp.SetLatestBlockHeaderHash(h)

	loaded := flushAndReload(t, dp)

	if got := loaded.LatestBlockHeaderNumber(); got != 100 {
		t.Errorf("after load LatestBlockHeaderNumber: got %d, want 100", got)
	}
	if got := loaded.LatestBlockHeaderTimestamp(); got != 1699999999 {
		t.Errorf("after load LatestBlockHeaderTimestamp: got %d, want 1699999999", got)
	}
	if got := loaded.LatestSolidifiedBlockNum(); got != 99 {
		t.Errorf("after load LatestSolidifiedBlockNum: got %d, want 99", got)
	}
	if got := loaded.NextMaintenanceTime(); got != 1700100000 {
		t.Errorf("after load NextMaintenanceTime: got %d, want 1700100000", got)
	}
	if got := loaded.EnergyFee(); got != 200 {
		t.Errorf("after load EnergyFee: got %d, want 200", got)
	}
	if !loaded.AllowTvmPrague() {
		t.Errorf("after load AllowTvmPrague: got false, want true")
	}
	if !loaded.BlockHashHistoryInstalled() {
		t.Errorf("after load BlockHashHistoryInstalled: got false, want true")
	}
	if !loaded.AllowHardenResourceCalculation() {
		t.Errorf("after load AllowHardenResourceCalculation: got false, want true")
	}
	if !loaded.AllowHardenExchangeCalculation() {
		t.Errorf("after load AllowHardenExchangeCalculation: got false, want true")
	}
	if got := loaded.LatestBlockHeaderHash(); got != h {
		t.Errorf("after load LatestBlockHeaderHash: got %v, want %v", got, h)
	}
	// Defaults that weren't changed should still be intact.
	if got := loaded.MaintenanceTimeInterval(); got != 21600000 {
		t.Errorf("after load MaintenanceTimeInterval: got %d, want 21600000", got)
	}
}

// Test 4: Generic Get/Set — custom prop and nonexistent prop.
func TestDynamicProperties_GenericGetSet(t *testing.T) {
	dp := NewDynamicProperties()

	dp.Set("custom_param", 12345)
	v, ok := dp.Get("custom_param")
	if !ok {
		t.Error("Get custom_param: expected ok=true, got false")
	}
	if v != 12345 {
		t.Errorf("Get custom_param: got %d, want 12345", v)
	}

	_, ok = dp.Get("nonexistent_param")
	if ok {
		t.Error("Get nonexistent_param: expected ok=false, got true")
	}
}

func TestDynamicProperties_UnchangedValuesDoNotDirty(t *testing.T) {
	dp := NewDynamicProperties()

	dp.SetStateFlag(dp.StateFlag())
	if _, ok := dp.dirty["state_flag"]; ok {
		t.Fatal("unchanged int64 property was marked dirty")
	}

	dp.SetString("block_filled_slots", dp.stringProps["block_filled_slots"])
	if _, ok := dp.stringDirty["block_filled_slots"]; ok {
		t.Fatal("unchanged string property was marked dirty")
	}

	dp.SetLatestBlockHeaderHash(dp.LatestBlockHeaderHash())
	if dp.hashDirty {
		t.Fatal("unchanged latest_block_header_hash was marked dirty")
	}
}

func TestDynamicProperties_RepeatedSetKeepsExistingDirty(t *testing.T) {
	dp := NewDynamicProperties()

	dp.SetStateFlag(1)
	dp.SetStateFlag(1)
	if got := dp.StateFlag(); got != 1 {
		t.Fatalf("state_flag = %d, want 1", got)
	}
	if _, ok := dp.dirty["state_flag"]; !ok {
		t.Fatal("dirty int64 property lost after repeated set")
	}

	dp.SetString("block_filled_slots", strings.Repeat("\x00", BlockFilledSlotsNumber))
	dp.SetString("block_filled_slots", strings.Repeat("\x00", BlockFilledSlotsNumber))
	if _, ok := dp.stringDirty["block_filled_slots"]; !ok {
		t.Fatal("dirty string property lost after repeated set")
	}

	h := common.HexToHash("01")
	dp.SetLatestBlockHeaderHash(h)
	dp.SetLatestBlockHeaderHash(h)
	if !dp.hashDirty {
		t.Fatal("dirty latest_block_header_hash lost after repeated set")
	}
}

// Test 5: Only dirty props flushed — create, flush empty, load, verify defaults still work.
func TestDynamicProperties_OnlyDirtyFlushed(t *testing.T) {
	// Flush a fresh DynamicProperties with no modifications.
	dp := NewDynamicProperties()

	// Load back — defaults should survive (nothing was flushed).
	loaded := flushAndReload(t, dp)

	// These should equal the defaults (nothing was flushed, so DB has no overrides,
	// and LoadDynamicProperties starts from defaults).
	if got := loaded.MaintenanceTimeInterval(); got != 21600000 {
		t.Errorf("MaintenanceTimeInterval: got %d, want 21600000", got)
	}
	if got := loaded.UnfreezeDelayDays(); got != 0 {
		t.Errorf("UnfreezeDelayDays: got %d, want 0", got)
	}
	if got := loaded.WitnessPayPerBlock(); got != 32000000 {
		t.Errorf("WitnessPayPerBlock: got %d, want 32000000", got)
	}

	// Now set one prop, flush, reload — only that one should differ from the fresh default.
	dp2 := NewDynamicProperties()
	dp2.Set("energy_fee", 999)

	loaded2 := flushAndReload(t, dp2)
	if got := loaded2.EnergyFee(); got != 999 {
		t.Errorf("EnergyFee after targeted flush: got %d, want 999", got)
	}
	// Other props remain at default.
	if got := loaded2.TransactionFee(); got != 10 {
		t.Errorf("TransactionFee should be default: got %d, want 10", got)
	}
}

// Test 7: FreeNetLimit typed getter.
func TestDynamicProperties_FreeNetLimit(t *testing.T) {
	dp := NewDynamicProperties()

	got := dp.FreeNetLimit()
	if got != 5000 {
		t.Fatalf("default FreeNetLimit: want 5000, got %d", got)
	}

	dp.Set("free_net_limit", 3000)
	if dp.FreeNetLimit() != 3000 {
		t.Fatalf("after set: want 3000, got %d", dp.FreeNetLimit())
	}
}

// Test 6: AllowNewResourceModel bool conversion.
func TestDynamicProperties_AllowNewResourceModel(t *testing.T) {
	dp := NewDynamicProperties()

	if dp.AllowNewResourceModel() {
		t.Error("AllowNewResourceModel: expected false by default")
	}

	dp.Set("allow_new_resource_model", 1)
	if !dp.AllowNewResourceModel() {
		t.Error("AllowNewResourceModel: expected true after setting to 1")
	}

	dp.Set("allow_new_resource_model", 0)
	if dp.AllowNewResourceModel() {
		t.Error("AllowNewResourceModel: expected false after setting back to 0")
	}
}

func TestDynamicProperties_All(t *testing.T) {
	dp := NewDynamicProperties()
	dp.Set("energy_fee", 420)

	all := dp.All()
	if all["energy_fee"] != 420 {
		t.Fatalf("energy_fee: got %d, want 420", all["energy_fee"])
	}
	// Verify it's a copy
	all["energy_fee"] = 999
	if dp.EnergyFee() != 420 {
		t.Fatal("All() should return a copy, not a reference")
	}
	if _, ok := all["maintenance_time_interval"]; !ok {
		t.Fatal("missing maintenance_time_interval in All()")
	}
}

// String DP keys

func TestDynamicProperties_StringDefaults(t *testing.T) {
	dp := NewDynamicProperties()

	if got := dp.EnergyPriceHistory(); got != "0:100" {
		t.Errorf("EnergyPriceHistory default: got %q, want %q", got, "0:100")
	}
	if got := dp.BandwidthPriceHistory(); got != "0:10" {
		t.Errorf("BandwidthPriceHistory default: got %q, want %q", got, "0:10")
	}
	if got := dp.MemoFeeHistory(); got != "0:0" {
		t.Errorf("MemoFeeHistory default: got %q, want %q", got, "0:0")
	}
}

func TestDynamicProperties_StringSetGet(t *testing.T) {
	dp := NewDynamicProperties()

	dp.SetEnergyPriceHistory("0:100,1000000:200")
	if got := dp.EnergyPriceHistory(); got != "0:100,1000000:200" {
		t.Errorf("SetEnergyPriceHistory: got %q, want %q", got, "0:100,1000000:200")
	}
}

func TestDynamicProperties_StringFlushAndLoad(t *testing.T) {
	dp := NewDynamicProperties()

	dp.SetEnergyPriceHistory("0:100,9999:200")
	dp.SetBandwidthPriceHistory("0:10,8888:20")
	dp.SetMemoFeeHistory("0:0,7777:50")

	loaded := flushAndReload(t, dp)

	if got := loaded.EnergyPriceHistory(); got != "0:100,9999:200" {
		t.Errorf("loaded EnergyPriceHistory: got %q, want %q", got, "0:100,9999:200")
	}
	if got := loaded.BandwidthPriceHistory(); got != "0:10,8888:20" {
		t.Errorf("loaded BandwidthPriceHistory: got %q, want %q", got, "0:10,8888:20")
	}
	if got := loaded.MemoFeeHistory(); got != "0:0,7777:50" {
		t.Errorf("loaded MemoFeeHistory: got %q, want %q", got, "0:0,7777:50")
	}
}

func TestDynamicProperties_BurnTrxAmount(t *testing.T) {
	dp := NewDynamicProperties()

	if got := dp.BurnTrxAmount(); got != 0 {
		t.Errorf("initial BurnTrxAmount: want 0, got %d", got)
	}

	dp.AddBurnTrx(1_000_000)
	if got := dp.BurnTrxAmount(); got != 1_000_000 {
		t.Errorf("after +1M: want 1000000, got %d", got)
	}

	dp.AddBurnTrx(500_000)
	if got := dp.BurnTrxAmount(); got != 1_500_000 {
		t.Errorf("after +500k: want 1500000, got %d", got)
	}

	// Zero delta is a no-op and must not mark the key dirty.
	dirtyBefore := len(dp.dirty)
	dp.AddBurnTrx(0)
	if len(dp.dirty) != dirtyBefore {
		t.Error("AddBurnTrx(0) must not change dirty set")
	}

	// Persistence round-trip: flush accumulated value, reload, verify.
	loaded := flushAndReload(t, dp)
	if got := loaded.BurnTrxAmount(); got != 1_500_000 {
		t.Errorf("after flush+load: want 1500000, got %d", got)
	}
}

func TestDynamicProperties_StringNotInAll(t *testing.T) {
	dp := NewDynamicProperties()
	all := dp.All()
	// The string-typed history keys must not appear in the int64 All() map.
	// (The "_done" int64 companions are fine to be there.)
	stringOnlyKeys := []string{"energy_price_history", "bandwidth_price_history", "memo_fee_history"}
	for _, k := range stringOnlyKeys {
		if _, ok := all[k]; ok {
			t.Errorf("All() must not contain string-typed key %q", k)
		}
	}
	// The int64 done-flags should be present.
	if _, ok := all["energy_price_history_done"]; !ok {
		t.Error("All() missing energy_price_history_done")
	}
	if _, ok := all["bandwidth_price_history_done"]; !ok {
		t.Error("All() missing bandwidth_price_history_done")
	}
	// Suppress unused import warning; strings.Contains is used elsewhere in the
	// test file so this reference keeps things tidy.
	_ = strings.Contains
}

func TestDynamicPropertiesStartupMigrationMarkers(t *testing.T) {
	dp := NewDynamicProperties()
	for _, key := range []string{
		"token_update_done",
		"abi_move_done",
		"energy_price_history_done",
		"bandwidth_price_history_done",
		"set_blackhole_account_permission",
		"turkish_key_migration_done",
	} {
		if got, ok := dp.Get(key); !ok || got != 1 {
			t.Errorf("%s = %d, %v; want 1, true", key, got, ok)
		}
	}
	for _, key := range []string{"allow_receipts_merkle_root", "allow_tvm_asset_issue", "allow_tvm_stake"} {
		if got, ok := dp.Get(key); !ok || got != 0 {
			t.Errorf("%s = %d, %v; want 0, true", key, got, ok)
		}
	}
}

func TestBlockFilledSlots_DefaultFull(t *testing.T) {
	// Mirror java-tron DynamicPropertiesStore.java:722-724
	// (Arrays.fill(blockFilledSlots, 1)): genesis ring is all-1s so a
	// fresh chain starts above the LOW_PARTICIPATION threshold.
	dp := NewDynamicProperties()
	got := dp.BlockFilledSlots()
	if len(got) != BlockFilledSlotsNumber {
		t.Fatalf("default length: want %d, got %d", BlockFilledSlotsNumber, len(got))
	}
	for i, b := range got {
		if b != 1 {
			t.Errorf("default slot[%d] = %d, want 1", i, b)
		}
	}
	if got := dp.CalculateFilledSlotsCount(); got != 100 {
		t.Errorf("default fill rate: want 100, got %d", got)
	}
}

func TestBlockFilledSlots_RingRotation(t *testing.T) {
	dp := NewDynamicProperties()
	// Apply 130 filled blocks. Index should wrap; first 2 entries get
	// overwritten by the wrap, but every entry was set to 1 at some point so
	// the ring is fully filled.
	for i := 0; i < 130; i++ {
		dp.ApplyBlockToFilledSlots(true)
	}
	if got := dp.BlockFilledSlotsIndex(); got != 2 {
		t.Errorf("index after 130 applies: want 2 (130 mod 128), got %d", got)
	}
	for i, b := range dp.BlockFilledSlots() {
		if b != 1 {
			t.Errorf("slot[%d] = %d, want 1 (every position written)", i, b)
		}
	}
	if got := dp.CalculateFilledSlotsCount(); got != 100 {
		t.Errorf("fill rate after 130 applies: want 100, got %d", got)
	}
}

func TestBlockFilledSlots_FillRate(t *testing.T) {
	dp := NewDynamicProperties()
	// 64 filled, then 64 missed → 50% fill rate.
	for i := 0; i < 64; i++ {
		dp.ApplyBlockToFilledSlots(true)
	}
	for i := 0; i < 64; i++ {
		dp.ApplyBlockToFilledSlots(false)
	}
	if got := dp.CalculateFilledSlotsCount(); got != 50 {
		t.Errorf("fill rate: want 50, got %d", got)
	}
	if got := dp.BlockFilledSlotsIndex(); got != 0 {
		t.Errorf("index after 128 applies: want 0 (full wrap), got %d", got)
	}
}

func TestBlockFilledSlots_Persistence(t *testing.T) {
	dp := NewDynamicProperties()
	// Make a recognizable pattern: every other slot filled.
	for i := 0; i < 64; i++ {
		dp.ApplyBlockToFilledSlots(true)
		dp.ApplyBlockToFilledSlots(false)
	}
	want := dp.BlockFilledSlots()

	loaded := flushAndReload(t, dp)
	got := loaded.BlockFilledSlots()
	if len(got) != BlockFilledSlotsNumber {
		t.Fatalf("loaded length: want %d, got %d", BlockFilledSlotsNumber, len(got))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("slot[%d]: want %d, got %d", i, want[i], got[i])
		}
	}
	if loaded.BlockFilledSlotsIndex() != dp.BlockFilledSlotsIndex() {
		t.Errorf("index round-trip: want %d, got %d",
			dp.BlockFilledSlotsIndex(), loaded.BlockFilledSlotsIndex())
	}
}

func TestBlockFilledSlots_SetLengthMismatchPanics(t *testing.T) {
	dp := NewDynamicProperties()
	defer func() {
		if r := recover(); r == nil {
			t.Error("SetBlockFilledSlots with wrong length must panic")
		}
	}()
	dp.SetBlockFilledSlots(make([]byte, 64)) // wrong length
}

func TestApplyBlockToFilledSlotsRepairsInvalidWindow(t *testing.T) {
	dp := NewDynamicProperties()
	dp.stringProps["block_filled_slots"] = "invalid"
	dp.ApplyBlockToFilledSlots(false)
	if got := dp.BlockFilledSlots(); len(got) != BlockFilledSlotsNumber {
		t.Fatalf("repaired length = %d, want %d", len(got), BlockFilledSlotsNumber)
	} else {
		for i, slot := range got {
			if slot != 0 {
				t.Fatalf("repaired slot %d = %d, want 0", i, slot)
			}
		}
	}
}

func BenchmarkApplyBlockToFilledSlots(b *testing.B) {
	b.Run("unchanged", func(b *testing.B) {
		dp := NewDynamicProperties()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dp.ApplyBlockToFilledSlots(true)
		}
	})
	b.Run("changing", func(b *testing.B) {
		dp := NewDynamicProperties()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dp.ApplyBlockToFilledSlots((i/BlockFilledSlotsNumber)&1 != 0)
		}
	})
}

// Suppress potentially-unused import warning when only some tests reference common.
var _ = common.Address{}

func TestAvailableContractType_Default(t *testing.T) {
	dp := NewDynamicProperties()
	got := dp.AvailableContractType()
	if len(got) != ContractTypeBitmapBytes {
		t.Fatalf("length: want %d, got %d", ContractTypeBitmapBytes, len(got))
	}
	wantPrefix := []byte{0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x7e}
	for i, b := range wantPrefix {
		if got[i] != b {
			t.Errorf("byte[%d]: want 0x%02x, got 0x%02x", i, b, got[i])
		}
	}
	for i := len(wantPrefix); i < ContractTypeBitmapBytes; i++ {
		if got[i] != 0 {
			t.Errorf("byte[%d]: want 0 (zero-padded), got 0x%02x", i, got[i])
		}
	}
}

func TestActiveDefaultOperations_Default(t *testing.T) {
	dp := NewDynamicProperties()
	got := dp.ActiveDefaultOperations()
	if len(got) != ContractTypeBitmapBytes {
		t.Fatalf("length: want %d, got %d", ContractTypeBitmapBytes, len(got))
	}
	wantPrefix := []byte{0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x3e}
	for i, b := range wantPrefix {
		if got[i] != b {
			t.Errorf("byte[%d]: want 0x%02x, got 0x%02x", i, b, got[i])
		}
	}
}

func TestIsContractTypeAvailable_DefaultSet(t *testing.T) {
	dp := NewDynamicProperties()
	// Defaults enable bits 0..6, 8..15, 20..28, 30, 33..38, 41..46.
	// Spot-check both available and unavailable bits.
	cases := []struct {
		id        int
		available bool
	}{
		{0, true},   // AccountCreate (bit 0 of 0x7f)
		{6, true},   // AssetIssue (bit 6 of 0x7f)
		{7, false},  // bit 7 of 0x7f is 0
		{45, true},  // UpdateEnergyLimit (in range 41..46)
		{48, false}, // ClearABI: not in default; activated by proposal 26
		{59, false}, // CancelAllUnfreezeV2: not in default
	}
	for _, c := range cases {
		got := dp.IsContractTypeAvailable(c.id)
		if got != c.available {
			t.Errorf("IsContractTypeAvailable(%d): want %v, got %v", c.id, c.available, got)
		}
	}
}

func TestAddSystemContractAndSetPermission_BothBitmaps(t *testing.T) {
	dp := NewDynamicProperties()
	if dp.IsContractTypeAvailable(48) {
		t.Fatal("invariant: bit 48 should not be available before activation")
	}
	dp.AddSystemContractAndSetPermission(48)

	if !dp.IsContractTypeAvailable(48) {
		t.Error("AvailableContractType bit 48 not set after activation")
	}
	if dp.ActiveDefaultOperations()[48/8]&(1<<(48%8)) == 0 {
		t.Error("ActiveDefaultOperations bit 48 not set after activation")
	}
}

func TestAddSystemContractAndSetPermission_Idempotent(t *testing.T) {
	dp := NewDynamicProperties()
	dp.AddSystemContractAndSetPermission(48)
	avail1 := append([]byte(nil), dp.AvailableContractType()...)
	active1 := append([]byte(nil), dp.ActiveDefaultOperations()...)

	dp.AddSystemContractAndSetPermission(48)
	avail2 := dp.AvailableContractType()
	active2 := dp.ActiveDefaultOperations()

	if string(avail1) != string(avail2) {
		t.Error("AvailableContractType changed on second add (must be idempotent)")
	}
	if string(active1) != string(active2) {
		t.Error("ActiveDefaultOperations changed on second add (must be idempotent)")
	}
}

// readerOnly hides a *memorydb.Database's Iteratee implementation so we can
// force LoadDynamicProperties down the fallback per-key path even though the
// underlying store would normally support prefix scans. Used by the
// equivalence test below.
type readerOnly struct{ inner ethdb.KeyValueReader }

func (r *readerOnly) Get(key []byte) ([]byte, error) { return r.inner.Get(key) }
func (r *readerOnly) Has(key []byte) (bool, error)   { return r.inner.Has(key) }

// TestLoadDynamicProperties_PrefixScanMatchesPerKey asserts the derived-key
// load's prefix-scan fast path returns a DynamicProperties value equal to the
// per-key fallback. The fast path filters a single dp- scan to the derived
// subset; the slow path point-reads them. If either accidentally drops a key
// (e.g. the latest_block_header_hash special case) downstream consumers
// silently see the in-memory default instead. The rooted keys are loaded from
// a shared sysKV so any divergence is isolated to the derived path.
func TestLoadDynamicProperties_PrefixScanMatchesPerKey(t *testing.T) {
	sdb := newTestStateDB(t)
	db := sdb.db.DiskDB()
	dp := NewDynamicProperties()

	// Mix of int props, the hash slot, and string props so the test covers
	// every branch of applyLoadedDPValue (derived) and the rooted overlay.
	dp.SetLatestBlockHeaderNumber(1234567)
	dp.SetLatestBlockHeaderTimestamp(1700000000)
	dp.SetNextMaintenanceTime(1700100000)
	dp.Set("energy_fee", 420)
	dp.SetAllowPbft(true)
	dp.SetLatestBlockHeaderHash(common.HexToHash("0xfeedbeef"))
	dp.SetString("energy_price_history", "0:100,1700000000:140")

	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("flush rooted: %v", err)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	dp.Flush(db) // derived → dp-
	sysKV, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}

	fast := LoadDynamicProperties(db, sysKV)
	slow := LoadDynamicProperties(&readerOnly{inner: db}, sysKV)

	if !dpEqual(t, fast, slow) {
		t.Fatal("prefix-scan and per-key LoadDynamicProperties paths diverged — see logged diffs")
	}
}

// dpEqual diffs every property that LoadDynamicProperties is allowed to
// populate. Returns true iff a == b across the union of known DP keys.
// Reports diffs via t.Errorf rather than panicking so all mismatches surface
// in one test run.
func dpEqual(t *testing.T, a, b *DynamicProperties) bool {
	t.Helper()
	ok := true
	for k, def := range defaultProps {
		va, _ := a.Get(k)
		vb, _ := b.Get(k)
		if va != vb {
			t.Errorf("int prop %q diverged: fast=%d slow=%d (default=%d)", k, va, vb, def)
			ok = false
		}
	}
	for k := range defaultStringProps {
		va, _ := a.GetString(k)
		vb, _ := b.GetString(k)
		if va != vb {
			t.Errorf("string prop %q diverged: fast=%q slow=%q", k, va, vb)
			ok = false
		}
	}
	if a.LatestBlockHeaderHash() != b.LatestBlockHeaderHash() {
		t.Errorf("latest_block_header_hash diverged: fast=%x slow=%x",
			a.LatestBlockHeaderHash(), b.LatestBlockHeaderHash())
		ok = false
	}
	return ok
}

func TestSetAvailableContractType_LengthMismatchPanics(t *testing.T) {
	dp := NewDynamicProperties()
	defer func() {
		if r := recover(); r == nil {
			t.Error("must panic on wrong length")
		}
	}()
	dp.SetAvailableContractType(make([]byte, 16))
}

func TestProposalExpireTimeNetworkPresence(t *testing.T) {
	dp := NewDynamicProperties()
	if dp.ProposalExpireTimeForNetwork(true) != 600_000 || dp.ProposalExpireTimeForNetwork(false) != 259_200_000 || dp.ProposalExpireTime() != 259_200_000 || dp.All()["proposal_expire_time"] != 259_200_000 {
		t.Fatal("wrong absent proposal window")
	}
	id := dp.Snapshot()
	dp.Set("proposal_expire_time", 259_200_000)
	if dp.Copy().ProposalExpireTimeForNetwork(true) != 259_200_000 {
		t.Fatal("explicit Mainnet-sized window lost on Nile")
	}
	dp.RevertToSnapshot(id)
	if dp.ProposalExpireTimeForNetwork(true) != 600_000 {
		t.Fatal("reverted window still present")
	}
}
