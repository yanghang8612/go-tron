package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type spyHotBlockDecoderDB struct {
	ethdb.Database
	forbidThrough uint64
	decodedBlocks map[uint64]int
}

func (s *spyHotBlockDecoderDB) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	// rawdb.stateChangeSetPrefix is "state-change-set-" (17 bytes) followed by 8-byte blockNum.
	const prefixStr = "state-change-set-"
	if len(prefix) >= len(prefixStr)+8 && string(prefix[:len(prefixStr)]) == prefixStr {
		blockNum := binary.BigEndian.Uint64(prefix[len(prefixStr) : len(prefixStr)+8])
		if s.decodedBlocks == nil {
			s.decodedBlocks = make(map[uint64]int)
		}
		s.decodedBlocks[blockNum]++
		if s.forbidThrough != 0 && blockNum <= s.forbidThrough {
			return &errOnlyIterator{err: fmt.Errorf("unexpected hot changeset decode at cold-covered block %d", blockNum)}
		}
	}
	return s.Database.NewIterator(prefix, start)
}

type errOnlyIterator struct {
	err error
}

func (e *errOnlyIterator) Next() bool     { return false }
func (e *errOnlyIterator) Error() error   { return e.err }
func (e *errOnlyIterator) Key() []byte    { return nil }
func (e *errOnlyIterator) Value() []byte  { return nil }
func (e *errOnlyIterator) Release()       {}

func TestPersistentHistoryReaderColdFrontierClampAndFastAccountAuxParity(t *testing.T) {
	f := newHistoryFixture(t)
	owner := testAddr(0x88)
	sr1 := testAddr(0x01)
	sr2 := testAddr(0x02)
	sysOwner := testAddr(0x00)

	// Record expected snapshots per block for oracle comparison.
	type snap struct {
		balance     int64
		energyUsage int64
		frozenV2    int64
		votes       int
		unfrozen    int
		delegVals   map[string]string
	}
	oracles := make(map[uint64]snap)
	unfrozenCount := 0

	for b := uint64(1); b <= 10; b++ {
		f.applyBlock(tcommon.Hash{byte(b)}, func(s *StateDB) {
			s.AddBalance(owner, int64(b*100))
			s.SetEnergyUsage(owner, int64(b*10))
			if err := s.SetAccountKV(owner, kvdomains.AccountFrozenV2Aux, accountFrozenV2EnergyKey, encodeAccountFrozenV2Value(0, int64(b*1000))); err != nil {
				t.Fatalf("SetAccountKV FrozenV2: %v", err)
			}
			if b%2 == 1 {
				s.SetVotes(owner, []*corepb.Vote{{VoteAddress: sr1.Bytes(), VoteCount: int64(b)}})
			} else {
				s.SetVotes(owner, []*corepb.Vote{
					{VoteAddress: sr1.Bytes(), VoteCount: int64(b)},
					{VoteAddress: sr2.Bytes(), VoteCount: int64(b * 2)},
				})
			}
			unfBytes, err := encodeAccountUnfrozenV2(&corepb.Account_UnFreezeV2{
				Type:               corepb.ResourceCode_ENERGY,
				UnfreezeAmount:     int64(b * 50),
				UnfreezeExpireTime: int64(b * 10000),
			})
			if err != nil {
				t.Fatalf("encodeAccountUnfrozenV2: %v", err)
			}
			if err := s.SetAccountKV(owner, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(b), unfBytes); err != nil {
				t.Fatalf("SetAccountKV UnfrozenV2(%d): %v", b, err)
			}
			unfrozenCount++
			if b == 6 {
				if err := s.DeleteAccountKV(owner, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(2)); err != nil {
					t.Fatalf("DeleteAccountKV UnfrozenV2(2): %v", err)
				}
				unfrozenCount--
			}

			// Also mutate a prefix-scanned system delegation domain.
			k1 := []byte("del/k1")
			k2 := []byte("del/k2")
			if err := s.SetAccountKV(sysOwner, kvdomains.SystemDelegation, k1, []byte(fmt.Sprintf("v1-%d", b))); err != nil {
				t.Fatalf("SetAccountKV k1: %v", err)
			}
			if b == 3 {
				if err := s.SetAccountKV(sysOwner, kvdomains.SystemDelegation, k2, []byte("v2-3")); err != nil {
					t.Fatalf("SetAccountKV k2: %v", err)
				}
			} else if b == 7 {
				if err := s.DeleteAccountKV(sysOwner, kvdomains.SystemDelegation, k2); err != nil {
					t.Fatalf("DeleteAccountKV k2: %v", err)
				}
			}
		})

		deleg := map[string]string{"del/k1": fmt.Sprintf("v1-%d", b)}
		if b >= 3 && b < 7 {
			deleg["del/k2"] = "v2-3"
		}
		votesCount := 1
		if b%2 == 0 {
			votesCount = 2
		}
		oracles[b] = snap{
			balance:     f.state.GetAccount(owner).Balance(),
			energyUsage: int64(b * 10),
			frozenV2:    int64(b * 1000),
			votes:       votesCount,
			unfrozen:    unfrozenCount,
			delegVals:   deleg,
		}
	}

	// Freeze blocks 1..4 and 5..7 into two contiguous cold segments; blocks 8..10 stay hot-only.
	// Keep hot blocks 1..10 unpruned to verify that cold frontier clamp skips hot blocks <= 7!
	dir := t.TempDir()
	r1, ok, err := rawdb.ReadStateTxRange(f.disk, 1)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(1): %v, %v", ok, err)
	}
	r4, ok, err := rawdb.ReadStateTxRange(f.disk, 4)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(4): %v, %v", ok, err)
	}
	r5, ok, err := rawdb.ReadStateTxRange(f.disk, 5)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(5): %v, %v", ok, err)
	}
	r7, ok, err := rawdb.ReadStateTxRange(f.disk, 7)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(7): %v, %v", ok, err)
	}
	refs1, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(f.disk, dir, r1.BeginTxNum, r4.EndTxNum, "history/state-domain-change-1-4.seg")
	if err != nil {
		t.Fatalf("build cold seg 1..4: %v", err)
	}
	refs2, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(f.disk, dir, r5.BeginTxNum, r7.EndTxNum, "history/state-domain-change-5-7.seg")
	if err != nil {
		t.Fatalf("build cold seg 5..7: %v", err)
	}
	refs := append(append([]statesnapshots.SegmentRef(nil), refs1...), refs2...)
	if err := statesnapshots.PublishManifest(dir, statesnapshots.NewManifest(r1.BeginTxNum, r7.EndTxNum, refs)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	mgr, err := statesnapshots.OpenManager(dir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}

	// Verify exact parity at EVERY block 1..10 across AccountAt, AccountAtDomains, and AccountKVPrefixAt.
	for b := uint64(1); b <= 10; b++ {
		spy := &spyHotBlockDecoderDB{Database: f.disk}
		if b <= 7 {
			// Cold contiguously covers [b+1 .. 7], so hot prefix scans must NOT decode blocks <= 7!
			spy.forbidThrough = 7
		}
		reader := NewPersistentHistoryReaderWithColdHistory(spy, f.state, f.head, mgr)
		if err := reader.SetHotHistoryBlockRange(b, f.head); err != nil {
			t.Fatalf("SetHotHistoryBlockRange(%d): %v", b, err)
		}

		// 1. Fixed-only AccountAtDomains (like getcandelegatedmaxsize)
		fixedAcc, err := reader.AccountAtDomains(owner, b, kvdomains.AccountFrozenV2Aux, kvdomains.AccountResourceAux)
		if err != nil {
			t.Fatalf("AccountAtDomains(fixed, %d): %v", b, err)
		}
		want := oracles[b]
		if fixedAcc.Balance() != want.balance ||
			fixedAcc.Proto().GetAccountResource().GetEnergyUsage() != want.energyUsage ||
			len(fixedAcc.Proto().GetFrozenV2()) != 1 || fixedAcc.Proto().GetFrozenV2()[0].GetAmount() != want.frozenV2 {
			t.Fatalf("block %d fixed AccountAtDomains mismatch: got bal=%d eu=%d fv2=%v, want %+v",
				b, fixedAcc.Balance(), fixedAcc.Proto().GetAccountResource().GetEnergyUsage(), fixedAcc.Proto().GetFrozenV2(), want)
		}

		// 2. Full AccountAt
		fullAcc, err := reader.AccountAt(owner, b)
		if err != nil {
			t.Fatalf("AccountAt(%d): %v", b, err)
		}
		if fullAcc.Balance() != want.balance ||
			fullAcc.Proto().GetAccountResource().GetEnergyUsage() != want.energyUsage ||
			len(fullAcc.Proto().GetVotes()) != want.votes ||
			len(fullAcc.Proto().GetUnfrozenV2()) != want.unfrozen {
			t.Fatalf("block %d full AccountAt mismatch: got bal=%d eu=%d votes=%d unf=%d, want %+v",
				b, fullAcc.Balance(), fullAcc.Proto().GetAccountResource().GetEnergyUsage(),
				len(fullAcc.Proto().GetVotes()), len(fullAcc.Proto().GetUnfrozenV2()), want)
		}

		// 3. AccountKVPrefixAt (like getdelegatedresourceaccountindexv2)
		gotDeleg := make(map[string]string)
		if err := reader.AccountKVPrefixAt(sysOwner, kvdomains.SystemDelegation, []byte("del/"), b, func(k, v []byte) (bool, error) {
			gotDeleg[string(k)] = string(v)
			return true, nil
		}); err != nil {
			t.Fatalf("AccountKVPrefixAt(%d): %v", b, err)
		}
		if len(gotDeleg) != len(want.delegVals) {
			t.Fatalf("block %d deleg = %v, want %v", b, gotDeleg, want.delegVals)
		}
		for k, v := range want.delegVals {
			if gotDeleg[k] != v {
				t.Fatalf("block %d deleg[%q] = %q, want %q", b, k, gotDeleg[k], v)
			}
		}
	}

	// Verify gap safety: publish ONLY [1..4] and [7..7] (gap at blocks 5..6!).
	// Reader at block 2 MUST still reconstruct exact block-2 and block-4/5 states without losing block 5..6 changes.
	dirGap := t.TempDir()
	r7start, ok, err := rawdb.ReadStateTxRange(f.disk, 7)
	if err != nil || !ok {
		t.Fatalf("ReadStateTxRange(7): %v, %v", ok, err)
	}
	gRefs1, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(f.disk, dirGap, r1.BeginTxNum, r4.EndTxNum, "history/state-domain-change-1-4.seg")
	if err != nil {
		t.Fatalf("build gap seg 1..4: %v", err)
	}
	gRefs2, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(f.disk, dirGap, r7start.BeginTxNum, r7start.EndTxNum, "history/state-domain-change-7-7.seg")
	if err != nil {
		t.Fatalf("build gap seg 7..7: %v", err)
	}
	gRefs := append(append([]statesnapshots.SegmentRef(nil), gRefs1...), gRefs2...)
	if err := statesnapshots.PublishManifest(dirGap, statesnapshots.NewManifest(r1.BeginTxNum, r7start.EndTxNum, gRefs)); err != nil {
		t.Fatalf("PublishManifest gap: %v", err)
	}
	mgrGap, err := statesnapshots.OpenManager(dirGap)
	if err != nil {
		t.Fatalf("OpenManager gap: %v", err)
	}

	// Query at block 4: (4, 10] starts inside the gap (block 5), so hot MUST NOT skip block 5!
	gapReader := NewPersistentHistoryReaderWithColdHistory(f.disk, f.state, f.head, mgrGap)
	if err := gapReader.SetHotHistoryBlockRange(4, f.head); err != nil {
		t.Fatalf("SetHotHistoryBlockRange(gap, 4): %v", err)
	}
	var gotK1 []byte
	if err := gapReader.AccountKVPrefixAt(sysOwner, kvdomains.SystemDelegation, []byte("del/k1"), 4, func(k, v []byte) (bool, error) {
		if bytes.Equal(k, []byte("del/k1")) {
			gotK1 = append([]byte(nil), v...)
		}
		return true, nil
	}); err != nil {
		t.Fatalf("AccountKVPrefixAt(gap, 4): %v", err)
	}
	if string(gotK1) != "v1-4" {
		t.Fatalf("gap AccountKVPrefixAt(4) del/k1 = %q, want v1-4", gotK1)
	}
	_ = errors.New
}
