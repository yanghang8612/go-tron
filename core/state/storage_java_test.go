package state

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type pendingRewardFixture struct{ CycleRewardSink }

func (pendingRewardFixture) PendingCycleReward(int64, common.Address) (int64, bool) { return 5, true }

func TestCycleRewardPendingCountedOnce(t *testing.T) {
	s := newTestStateDB(t)
	a := testAddr(41)
	requireStorageOK(t, s.WriteCycleReward(1, a[:], 3))
	s.SetCycleRewardSink(pendingRewardFixture{})
	requireStorageOK(t, s.AddCycleReward(1, a[:], 7))
	rows, err := s.ReadCycleRewardsStrict(1, []common.Address{a, a})
	requireStorageOK(t, err)
	if rows[a] != 15 || s.ReadCycleReward(1, a[:]) != 15 {
		t.Fatal(rows)
	}
	s.SetCycleRewardSink(nil)
	if got := s.ReadCycleReward(1, a[:]); got != 10 {
		t.Fatal(got)
	}
}

func TestSignedWitnessVIAndRewardCache(t *testing.T) {
	s := newTestStateDB(t)
	a := testAddr(42)
	for value, want := range map[int64][]byte{-129: {0xff, 0x7f}, -128: {0x80}, -1: {0xff}, 0: {0}, 127: {0x7f}, 128: {0, 0x80}, 255: {0, 0xff}} {
		requireStorageOK(t, s.WriteWitnessVI(1, a[:], big.NewInt(value)))
		raw, ok, err := s.SystemKVGet(kvdomains.SystemReward, rawdb.WitnessVIStateKey(1, a[:]))
		if err != nil || !ok || !bytes.Equal(raw, want) {
			t.Fatal(value, raw, err)
		}
		got, ok, err := s.ReadWitnessVIStrict(1, a[:])
		if err != nil || !ok || got.Cmp(big.NewInt(value)) != 0 {
			t.Fatal(value, got, err)
		}
	}
	requireStorageOK(t, s.WriteCycleReward(1, a[:], 3))
	requireStorageOK(t, s.WriteCycleVote(2, a[:], 11))
	root, err := s.Commit()
	requireStorageOK(t, err)
	s, err = New(root, s.db)
	requireStorageOK(t, err)
	c := NewOldRewardVICache()
	s.SetOldRewardVICache(c)
	vi, ok := s.OldRewardVISum(a, 1, 3, 6)
	if !ok || vi.Cmp(big.NewInt(-3_000_000_000_000_000_000)) != 0 {
		t.Fatal("negative vote sentinel", vi, ok)
	}
	if c.maxLoadedCycle < 2 {
		t.Fatal("missing high water mark")
	}
	c.InvalidateCycle(2)
	if len(c.witnesses) != 0 {
		t.Fatal("stale reward cache")
	}
	called := false
	ok = s.OldRewardVisitPairs([]common.Address{a}, 2, 3, 6, func(_ int64, _ int, reward, vote int64) {
		called = true
		if reward != 0 || vote != 11 {
			t.Fatal(reward, vote)
		}
		if !c.mu.TryLock() {
			t.Fatal("callback holds cache lock")
		}
		c.mu.Unlock()
	})
	if !ok || !called {
		t.Fatal("missing zero reward pair")
	}
}

func TestUnlockedResourceExpiryAndNilCapsules(t *testing.T) {
	s := newTestStateDB(t)
	a, b := testAddr(43), testAddr(44)
	requireStorageOK(t, s.WriteProposal(1, nil))
	requireStorageOK(t, s.WriteDelegatedResourceLegacy(a, b, nil))
	requireStorageOK(t, s.WriteDelegatedResourceV2(a, b, false, nil))
	if _, ok, err := s.ReadProposalStrict(1); err != nil || ok {
		t.Fatal(ok, err)
	}
	if _, ok, err := s.ReadDelegatedResourceV2Strict(a, b, false); err != nil || ok {
		t.Fatal(ok, err)
	}
	for _, locked := range []bool{false, true} {
		requireStorageOK(t, s.WriteDelegatedResourceV2(a, b, locked, &rawdb.DelegatedResource{From: a, To: b, FrozenBalanceForBandwidth: 5, FrozenBalanceForEnergy: 1, ExpireTimeForBandwidth: 10, ExpireTimeForEnergy: 10}))
	}
	requireStorageOK(t, s.UnlockExpiredDelegatedResource(a, b, 11))
	u := s.ReadDelegatedResourceV2(a, b, false)
	if u == nil || u.ExpireTimeForBandwidth != 0 || u.ExpireTimeForEnergy != 0 || u.FrozenBalanceForBandwidth != 10 {
		t.Fatal(u)
	}
}

func TestJavaMarketProjectionLimitsAndOrder(t *testing.T) {
	pl := &corepb.MarketPriceList{Prices: []*corepb.MarketPrice{
		{SellTokenQuantity: 2, BuyTokenQuantity: 6}, {SellTokenQuantity: 1, BuyTokenQuantity: 3},
		{SellTokenQuantity: math.MaxInt64, BuyTokenQuantity: math.MaxInt64 - 1},
		{SellTokenQuantity: math.MaxInt64 - 1, BuyTokenQuantity: math.MaxInt64}, {}, {BuyTokenQuantity: 1},
	}}
	out := ProjectJavaMarketPriceList(pl, 1000)
	if len(out.Prices) != 4 || out.Prices[0].SellTokenQuantity != 0 || out.Prices[1].SellTokenQuantity != math.MaxInt64 || out.Prices[3].BuyTokenQuantity != 3 || pl.Prices[0].BuyTokenQuantity != 6 {
		t.Fatal(out)
	}
	pairs := &corepb.MarketOrderPairList{}
	pl.Prices = nil
	for i := 1003; i > 0; i-- {
		pl.Prices = append(pl.Prices, &corepb.MarketPrice{SellTokenQuantity: 1, BuyTokenQuantity: int64(i)})
		pairs.OrderPair = append(pairs.OrderPair, &corepb.MarketOrderPair{SellTokenId: []byte(fmt.Sprintf("%04d", i))})
	}
	if out := ProjectJavaMarketPriceList(pl, 2000); len(out.Prices) != 1000 || out.Prices[0].BuyTokenQuantity != 1 {
		t.Fatal("price cap")
	}
	if out := ProjectJavaMarketPairList(pairs, 2000); len(out.OrderPair) != 1001 || string(out.OrderPair[0].SellTokenId) != "0001" || string(pairs.OrderPair[0].SellTokenId) != "1003" {
		t.Fatal("pair cap")
	}
}

func TestJavaListReadersPreserveRawOrder(t *testing.T) {
	f := newHistoryFixture(t)
	sell, buy := []byte("23"), []byte("11")
	f.applyBlock(common.Hash{1}, func(s *StateDB) {
		for _, token := range [][]byte{sell, []byte("12")} {
			pl := &corepb.MarketPriceList{SellTokenId: token, BuyTokenId: buy, Prices: []*corepb.MarketPrice{{SellTokenQuantity: 1, BuyTokenQuantity: 3}, {SellTokenQuantity: 2, BuyTokenQuantity: 2}}}
			requireStorageOK(t, s.WriteMarketPriceList(token, buy, pl))
		}
		for id := int64(1); id <= 2; id++ {
			ex := &corepb.Exchange{ExchangeId: id, CreateTime: id * 10, CreatorAddress: exCreator(byte(id))}
			requireStorageOK(t, s.WriteExchange(ex))
			requireStorageOK(t, s.WriteExchangeV2(ex))
			requireStorageOK(t, s.WriteProposal(id, &rawdb.Proposal{ID: id, CreateTime: id * 10}))
		}
		requireStorageOK(t, s.WriteProposalIndex([]int64{1, 2}))
	})
	s, r := f.state, f.reader()
	if s.ReadMarketPriceList(sell, buy).Prices[0].BuyTokenQuantity != 3 || s.ListExchanges(2)[0].ExchangeId != 1 || s.ReadProposalIndex()[0] != 1 {
		t.Fatal("raw order changed")
	}
	pl, ok, err := s.ReadJavaMarketPriceListStrict(sell, buy)
	if err != nil || !ok || pl.Prices[0].BuyTokenQuantity != 1 {
		t.Fatal(pl, err)
	}
	pl, err = r.JavaMarketPriceListAt(sell, buy, 1)
	if err != nil || pl.Prices[0].BuyTokenQuantity != 1 {
		t.Fatal(pl, err)
	}
	pairs, ok, err := s.ReadJavaMarketPairListStrict()
	if err != nil || !ok || string(pairs.OrderPair[0].SellTokenId) != "12" {
		t.Fatal(pairs, err)
	}
	pairs, err = r.JavaMarketPairListAt(1)
	if err != nil || string(pairs.OrderPair[0].SellTokenId) != "12" {
		t.Fatal(pairs, err)
	}
	for _, list := range []func(int64) ([]*corepb.Exchange, error){s.ListExchangesJavaOrderStrict, s.ListExchangesV2JavaOrderStrict} {
		rows, err := list(2)
		if err != nil || rows[0].ExchangeId != 2 {
			t.Fatal(rows, err)
		}
	}
	for _, list := range []func(int64, uint64) ([]*corepb.Exchange, error){r.ListExchangesJavaOrderAt, r.ListExchangesV2JavaOrderAt} {
		rows, err := list(2, 1)
		if err != nil || rows[0].ExchangeId != 2 {
			t.Fatal(rows, err)
		}
	}
	p, err := s.ListProposalsJavaOrderStrict()
	if err != nil || p[0].ProposalId != 2 {
		t.Fatal(p, err)
	}
	p, err = r.ListProposalsJavaOrderAt(1)
	if err != nil || p[0].ProposalId != 2 {
		t.Fatal(p, err)
	}
}

func TestHistoricalCapsulesRejectEmptyRows(t *testing.T) {
	f := newHistoryFixture(t)
	a := testAddr(47)
	f.applyBlock(common.Hash{1}, func(s *StateDB) {
		requireStorageOK(t, s.WriteVotesIndex([]common.Address{a, a}))
		requireStorageOK(t, s.SetAccountKV(a, kvdomains.WitnessCapsule, rawdb.WitnessCapsuleStateKey(a), []byte{}))
		requireStorageOK(t, s.SystemKVPut(kvdomains.WitnessVoteState, votesStoreKey(a), []byte{}))
		requireStorageOK(t, s.SystemKVPut(kvdomains.SystemProposal, proposalStoreKey(1), []byte{}))
		requireStorageOK(t, s.SystemKVPut(kvdomains.SystemAsset, assetIDKey(assetV2Tag, 1), []byte{}))
		requireStorageOK(t, s.SystemKVPut(kvdomains.SystemAsset, assetBytesKey(assetOwnerIndexTag, a[:]), make([]byte, 9)))
	})
	r := f.reader()
	if _, err := r.WitnessAt(a, 1); err == nil {
		t.Error("witness")
	}
	if _, err := r.VotesAt(a, 1); err == nil {
		t.Error("votes")
	}
	if _, _, err := r.PendingVoteDeltasAt(1); err == nil {
		t.Error("pending")
	}
	if _, err := r.ProposalAt(1, 1); err == nil {
		t.Error("proposal")
	}
	if _, err := r.AssetIssueAt(1, 1); err == nil {
		t.Error("asset")
	}
	if _, err := r.ListAssetsV2At(1, 1, 1); err == nil {
		t.Error("asset chunk")
	}
	if _, err := r.ListAssetsV2ByNameAt(1, 1, []byte("other"), 1); err == nil {
		t.Error("asset name")
	}
	if _, err := r.ListAssetsLegacyAt(1, 1, 1); err == nil {
		t.Error("legacy")
	}
	if _, _, err := r.AssetOwnerIndexAt(a[:], 1); err == nil {
		t.Error("owner")
	}
	if _, err := f.state.ListAssetsV2ByNameStrict(1, 1, []byte("other")); err == nil {
		t.Error("live name")
	}
}

func TestLegacyAssetOrderAndMaxIntRanges(t *testing.T) {
	f := newHistoryFixture(t)
	f.applyBlock(common.Hash{1}, func(s *StateDB) {
		for i, name := range []string{"z", "a"} {
			c := testAssetIssueContract()
			c.Name = []byte(name)
			requireStorageOK(t, s.WriteAssetIssue(int64(i+1), c))
			requireStorageOK(t, s.WriteAssetIssueByName(c.Name, c))
		}
	})
	s, r := f.state, f.reader()
	live, err := s.ListAssetsLegacyStrict(1, 2)
	if err != nil || len(live) != 2 || string(live[0].Name) != "a" {
		t.Fatal(live, err)
	}
	cold, err := r.ListAssetsLegacyAt(1, 2, 1)
	if err != nil || len(cold) != 2 || string(cold[0].Name) != "a" {
		t.Fatal(cold, err)
	}
	const hi = math.MaxInt64
	_, err = s.ListAssetsV2Strict(hi, hi)
	requireStorageOK(t, err)
	_, err = r.ListAssetsV2At(hi, hi, 1)
	requireStorageOK(t, err)
	_, err = s.ListExchangesRangeStrict(hi, hi)
	requireStorageOK(t, err)
	_, err = r.ListExchangesRangeAt(hi, hi, 1)
	requireStorageOK(t, err)
}
