package forks

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/params"
)

var errForkRead = errors.New("fork read failed")

type failingStats struct {
	*countingForkStore
	fail int32
}

func (s *failingStats) ReadForkStatsStrict(v int32) ([]byte, error) {
	if s.fail == v {
		return nil, errForkRead
	}
	return s.data[v], nil // borrowed, so pre-commit mutation is observable
}

type stickyStats struct {
	*countingForkStore
	fail int32
	err  error
}

func (s *stickyStats) ReadForkStats(v int32) []byte {
	if s.fail == v {
		s.err = errForkRead
		return nil
	}
	return s.data[v]
}

func (s *stickyStats) Error() error { return s.err }

func TestForkStatsReadFailureAtomicity(t *testing.T) {
	for _, strict := range []bool{true, false} {
		for _, op := range []string{"strict", "update", "atBlock", "upgrade", "reset", "resetAtBlock"} {
			s := newCountingForkStore()
			s.data[35] = []byte{0, 0}
			s.data[36] = []byte{1, 0}
			s.data[37] = []byte{1, 0}
			if op == "upgrade" {
				s.data[35] = []byte{1, 1}
			}
			var store ForkStatsStore = &stickyStats{countingForkStore: s, fail: 37}
			if strict {
				store = &failingStats{countingForkStore: s, fail: 37}
			}
			fc := NewForkControllerFromStore(store)
			now := blockTimeAfterFork(35)
			switch op {
			case "strict", "upgrade":
				latest, advanced, err := fc.UpdateJavaAtBlockStrict(35, 0, 2, 34, 7, now, maintenanceInterval)
				if latest != 34 || advanced || !errors.Is(err, errForkRead) {
					t.Fatalf("%s strict result %d %v %v", op, latest, advanced, err)
				}
			case "update":
				fc.UpdateJava(35, 0, 2, 34, now, maintenanceInterval)
			case "atBlock":
				fc.UpdateJavaAtBlock(35, 0, 2, 34, 7, now, maintenanceInterval)
			case "reset":
				fc.Reset(now, maintenanceInterval, 2)
			case "resetAtBlock":
				fc.ResetAtBlock(7, now, maintenanceInterval, 2)
			}
			if !errors.Is(fc.LastError(), errForkRead) || s.writes != 0 || s.data[36][0] != 1 {
				t.Fatalf("%s strict=%t error=%v writes=%d data=%v", op, strict, fc.LastError(), s.writes, s.data)
			}
		}
	}
}

func TestForkStatsReadFailureRetry(t *testing.T) {
	for _, strict := range []bool{true, false} {
		s := newCountingForkStore()
		s.data[35] = statsWithUpvotes(27, 27)
		a := &failingStats{countingForkStore: s, fail: 35}
		b := &stickyStats{countingForkStore: s, fail: 35}
		var store ForkStatsStore = b
		if strict {
			store = a
		}
		fc := NewForkControllerFromStore(store)
		scope := NewVersionPassCache().BlockScope()
		now := blockTimeAfterFork(35)
		if scope.Pass(store, 35, now, maintenanceInterval) || fc.Pass(35, now, maintenanceInterval) {
			t.Fatal("failed read passed")
		}
		fc.UpdateJava(35, 0, 27, 34, now, maintenanceInterval)
		if !errors.Is(fc.LastError(), errForkRead) || s.writes != 0 {
			t.Fatal("current bitmap overwritten")
		}
		a.fail, b.fail, b.err = 0, 0, nil
		if !scope.Pass(store, 35, now, maintenanceInterval) {
			t.Fatal("failed read cached as pending")
		}
		latest, advanced := fc.UpdateJava(35, 0, 27, 34, now, maintenanceInterval)
		if !advanced || latest != 35 || fc.LastError() != nil {
			t.Fatalf("retry failed %d %t %v", latest, advanced, fc.LastError())
		}
	}
}

type configuredForkDB struct{ keyValueReadWriter }

func (configuredForkDB) EnergyLimitForkBlockNum() int64 { return 123 }

func TestEnergyLimitPassUsesConfiguredHeight(t *testing.T) {
	db := configuredForkDB{rawdb.NewMemoryDatabase()}
	fc := NewForkController(db)
	fc.SetEnergyLimitForkBlockNum(123)
	for _, height := range []int64{122, 123} {
		rawdb.WriteDynamicProperty(db, "latest_block_header_number", binary.BigEndian.AppendUint64(nil, uint64(height)))
		rawdb.WriteForkStats(db, VersionEnergyLimit, []byte{byte(123 - height)})
		want := height >= 123
		if fc.Pass(VersionEnergyLimit, 1<<50, maintenanceInterval) != want || PassVersion(db, VersionEnergyLimit, 1<<50, maintenanceInterval) != want {
			t.Fatalf("height %d should pass=%v despite opposite bitmap", height, want)
		}
	}
	store := newCountingForkStore()
	fc = NewForkControllerFromStore(store)
	fc.SetEnergyLimitForkBlockNum(123)
	store.data[VersionEnergyLimit] = []byte{1}
	if fc.Pass(VersionEnergyLimit, 1<<50, maintenanceInterval) {
		t.Fatal("used timestamp or vote without height")
	}
	fc.UpdateJavaAtBlock(6, 0, 1, 6, 123, 0, maintenanceInterval)
	if !fc.Pass(VersionEnergyLimit, 0, maintenanceInterval) {
		t.Fatal("ignored last update height")
	}
}

func TestHistoricalReplayPredicates(t *testing.T) {
	for _, tc := range []struct {
		match       func(common.Hash, uint64) bool
		first, last uint64
	}{
		{HistoricalNileShieldedActivation, 1_628_391, 1_628_391},
		{HistoricalNileShieldedTRC20Activation, 6_360_101, 6_360_101},
		{HistoricalNileShieldedTransfer, 1_685_186, 1_685_975},
	} {
		if tc.match(params.MainnetGenesisHash, tc.first) || !tc.match(params.NileGenesisHash, tc.first) || !tc.match(params.NileGenesisHash, tc.last) ||
			tc.match(params.NileGenesisHash, tc.first-1) || tc.match(params.NileGenesisHash, tc.last+1) {
			t.Fatalf("wrong historical gate at %d..%d", tc.first, tc.last)
		}
	}
	if !RetainInlineABI(false) || RetainInlineABI(true) {
		t.Fatal("Constantinople boundary")
	}
}

type delayKeyReader int64

func (d delayKeyReader) Get(key string) (int64, bool) { return int64(d), key == "unfreeze_delay_days" }

type delayDaysReader struct{ delayKeyReader }

func (d delayDaysReader) UnfreezeDelayDays() int64 { return 5 }

func TestStakingV2OptionalReaders(t *testing.T) {
	if stakingV2Enabled(delayKeyReader(-1)) || !stakingV2Enabled(delayKeyReader(1)) || !stakingV2Enabled(delayDaysReader{}) {
		t.Fatal("expected optional delay accessor or proposal #70 key")
	}
}
