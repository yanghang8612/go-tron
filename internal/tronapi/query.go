package tronapi

import (
	"cmp"
	"errors"
	"slices"
	"strconv"

	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// ParseAssetID accepts exactly the decimal bytes that identify a V2 store key.
func ParseAssetID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(raw, 10, 64)
	return id, err == nil && id > 0 && strconv.FormatInt(id, 10) == raw
}

func PendingTransactionMissing(err error) bool {
	if transactionLookupNotFound(err) {
		return true
	}
	var nf interface{ NotFound() bool }
	return !isPrunedHistoryError(err) && errors.As(err, &nf) && nf.NotFound()
}

// CheckMarketPairValid mirrors MarketUtils.checkPairValid and TransactionUtil.isNumber.
func CheckMarketPairValid(sell, buy []byte) error {
	valid := func(id []byte) bool {
		if string(id) == "_" {
			return true
		}
		if len(id) == 0 || len(id) > 1 && id[0] == '0' {
			return false
		}
		for _, b := range id {
			if b < '0' || b > '9' {
				return false
			}
		}
		return true
	}
	if !valid(sell) {
		return errors.New("sellTokenId is not a valid number")
	}
	if !valid(buy) {
		return errors.New("buyTokenId is not a valid number")
	}
	return nil
}

const MarketLimit = 1000

func LimitMarketPrices(pl *corepb.MarketPriceList) *corepb.MarketPriceList {
	if len(pl.GetPrices()) <= MarketLimit {
		return pl
	}
	return &corepb.MarketPriceList{SellTokenId: pl.SellTokenId, BuyTokenId: pl.BuyTokenId, Prices: pl.Prices[:MarketLimit]}
}

func LimitMarketPairs(pairs *corepb.MarketOrderPairList) *corepb.MarketOrderPairList {
	// Wallet breaks after appending the first pair past the limit.
	if len(pairs.GetOrderPair()) <= MarketLimit+1 {
		return pairs
	}
	return &corepb.MarketOrderPairList{OrderPair: pairs.OrderPair[:MarketLimit+1]}
}

// Sort a private slice so paginated reads retain store order. Equal timestamps
// keep the ascending key order of the Java store iterator.
func SortedProposals(in []*ProposalInfo) []*ProposalInfo {
	out := slices.Clone(in)
	slices.SortStableFunc(out, func(a, b *ProposalInfo) int {
		if a == nil || b == nil {
			if a == b {
				return 0
			}
			if a == nil {
				return 1
			}
			return -1
		}
		return cmp.Or(cmp.Compare(b.CreateTime, a.CreateTime), cmp.Compare(a.ProposalID, b.ProposalID))
	})
	return out
}

func SortedExchanges(in []*corepb.Exchange) []*corepb.Exchange {
	out := slices.Clone(in)
	slices.SortStableFunc(out, func(a, b *corepb.Exchange) int {
		return cmp.Or(cmp.Compare(b.GetCreateTime(), a.GetCreateTime()), cmp.Compare(a.GetExchangeId(), b.GetExchangeId()))
	})
	return out
}
