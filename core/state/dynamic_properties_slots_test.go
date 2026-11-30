package state

import (
	"encoding/binary"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func assertDPSlotsMatchProps(t *testing.T, dp *DynamicProperties) {
	t.Helper()
	if !dp.slotSynced {
		t.Fatal("expected dp.slotSynced to be true")
	}
	for key, slot := range dpIntSlotByKey {
		want := dp.props[key]
		if got := dp.slotVals[slot]; got != want {
			t.Fatalf("slot %q = %d, want %d", key, got, want)
		}
	}
}

func TestDynamicPropertiesSlotCacheInvariants(t *testing.T) {
	if len(dpIntSlotByKey) != int(dpIntSlotCount) {
		t.Fatalf("slot map len=%d count=%d", len(dpIntSlotByKey), dpIntSlotCount)
	}
	for key := range dpIntSlotByKey {
		if _, ok := defaultProps[key]; !ok {
			t.Fatalf("slot key %q missing from defaultProps", key)
		}
	}

	dp := NewDynamicProperties()
	assertDPSlotsMatchProps(t, dp)
	if dp.EnergyFee() != defaultProps["energy_fee"] {
		t.Fatalf("EnergyFee=%d want %d", dp.EnergyFee(), defaultProps["energy_fee"])
	}

	// Snapshot/RevertToSnapshot for existing default key.
	snap := dp.Snapshot()
	dp.Set("energy_fee", 777)
	dp.SetAllowTvmConstantinople(true)
	assertDPSlotsMatchProps(t, dp)
	if dp.EnergyFee() != 777 || !dp.AllowTvmConstantinople() {
		t.Fatal("slot getter did not observe Set update")
	}
	dp.RevertToSnapshot(snap)
	assertDPSlotsMatchProps(t, dp)
	if dp.EnergyFee() != defaultProps["energy_fee"] {
		t.Fatalf("reverted EnergyFee=%d want %d", dp.EnergyFee(), defaultProps["energy_fee"])
	}

	// Copy and CopyInto preserve slot values cleanly.
	dp.Set("energy_fee", 999)
	copied := dp.Copy()
	assertDPSlotsMatchProps(t, copied)
	dp.Set("energy_fee", 111)
	if copied.EnergyFee() != 999 {
		t.Fatalf("Copy mutated via source: %d", copied.EnergyFee())
	}

	dst := NewDynamicProperties()
	dp.CopyInto(dst)
	assertDPSlotsMatchProps(t, dst)
	if dst.EnergyFee() != 111 {
		t.Fatalf("CopyInto EnergyFee=%d want 111", dst.EnergyFee())
	}

	// RevertToSnapshot when key was initially absent in props.
	delete(dp.props, "energy_fee")
	dp.rebuildIntSlots()
	snapAbsent := dp.Snapshot()
	dp.Set("energy_fee", 555)
	assertDPSlotsMatchProps(t, dp)
	dp.RevertToSnapshot(snapAbsent)
	assertDPSlotsMatchProps(t, dp)
	if got := dp.EnergyFee(); got != 0 {
		t.Fatalf("reverted absent EnergyFee=%d want 0", got)
	}

	// Zero-value struct literal without NewDynamicProperties falls back safely.
	literal := &DynamicProperties{props: map[string]int64{"energy_fee": 4321, "allow_tvm_cancun": 1}}
	if literal.EnergyFee() != 4321 || !literal.AllowTvmCancun() {
		t.Fatalf("literal fallback failed: %d/%v", literal.EnergyFee(), literal.AllowTvmCancun())
	}

	// LazyLoader still triggers on-demand load instead of returning zero slot.
	mem := newTestStateDB(t)
	var val [8]byte
	binary.BigEndian.PutUint64(val[:], 8888)
	if err := mem.SetAccountKV(common.SystemAccountAddress, kvdomains.SystemDynamicProperty, []byte("energy_fee"), val[:]); err != nil {
		t.Fatal(err)
	}
	lazy := NewDynamicProperties()
	lazy.Set("energy_fee", 0)
	lazy.lazyLoader = &dpLazyLoader{state: mem}
	if got := lazy.EnergyFee(); got != 8888 {
		t.Fatalf("lazy fallback EnergyFee=%d want 8888", got)
	}
	assertDPSlotsMatchProps(t, lazy)
}

var benchmarkDPInt int64

func BenchmarkDynamicPropertiesHotGetters(b *testing.B) {
	dp := NewDynamicProperties()
	dp.Set("energy_fee", 420)
	dp.SetAllowTvmConstantinople(true)
	b.Run("readInt-map", func(b *testing.B) {
		b.ReportAllocs()
		var acc int64
		for b.Loop() {
			acc += dp.readInt("energy_fee")
			if dp.readInt("allow_tvm_constantinople") != 0 {
				acc++
			}
		}
		benchmarkDPInt = acc
	})
	b.Run("slot-getter", func(b *testing.B) {
		b.ReportAllocs()
		var acc int64
		for b.Loop() {
			acc += dp.EnergyFee()
			if dp.AllowTvmConstantinople() {
				acc++
			}
		}
		benchmarkDPInt = acc
	})
}
