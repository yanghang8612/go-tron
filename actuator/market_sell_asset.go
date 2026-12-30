package actuator

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"slices"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// MarketSellAssetActuator handles market sell asset transactions (contract type 52).
type MarketSellAssetActuator struct{}

const (
	maxMarketActiveOrderNum = 100
	maxMarketMatchNum       = 20
)

func (a *MarketSellAssetActuator) getContract(ctx *Context) (*contractpb.MarketSellAssetContract, error) {
	return decodedContract[*contractpb.MarketSellAssetContract](ctx, "MarketSellAssetContract")
}

// Validate checks all preconditions for a MarketSellAsset transaction.
func (a *MarketSellAssetActuator) Validate(ctx *Context) error {
	if !forks.IsActive(forks.AllowMarketTransaction, ctx.BlockNumber, ctx.DynProps) {
		return errors.New("market transactions not yet enabled")
	}
	c, err := a.getContract(ctx)
	if err != nil {
		return err
	}

	ownerAddr, err := checkedAddress(c.OwnerAddress, "ownerAddress")
	if err != nil {
		return err
	}
	exists := ctx.State.AccountExists(ownerAddr)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	if !exists {
		return errors.New("owner account does not exist")
	}
	if !validMarketTokenID(c.SellTokenId) {
		return errors.New("sellTokenId is not a valid number")
	}
	if !validMarketTokenID(c.BuyTokenId) {
		return errors.New("buyTokenId is not a valid number")
	}
	if c.SellTokenQuantity <= 0 {
		return errors.New("sell token quantity must be positive")
	}
	if c.BuyTokenQuantity <= 0 {
		return errors.New("buy token quantity must be positive")
	}
	if bytes.Equal(c.SellTokenId, c.BuyTokenId) {
		return errors.New("sell token and buy token must be different")
	}
	quantityLimit := ctx.DynProps.MarketQuantityLimit()
	if c.SellTokenQuantity > quantityLimit || c.BuyTokenQuantity > quantityLimit {
		return fmt.Errorf("token quantity must less than %d", quantityLimit)
	}
	mao := ctx.State.ReadMarketAccountOrder(c.OwnerAddress)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	if mao != nil && mao.Count >= maxMarketActiveOrderNum {
		return errors.New("maximum number of active market orders exceeded")
	}

	fee := ctx.DynProps.MarketSellFee()
	balance := ctx.State.GetBalance(ownerAddr)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	if bytes.Equal(c.SellTokenId, []byte("_")) {
		required, ok := checkedAddInt64(c.SellTokenQuantity, fee)
		if !ok || balance < required {
			return errors.New("insufficient balance for market sell fee and sell quantity")
		}
	} else {
		if balance < fee {
			return errors.New("insufficient balance for market sell fee")
		}
		if err := checkMarketTokenExists(ctx, c.SellTokenId, "No sellTokenId !"); err != nil {
			return err
		}
		if err := checkTokenBalance(ctx, ownerAddr, c.SellTokenId, c.SellTokenQuantity); err != nil {
			return err
		}
	}
	if !bytes.Equal(c.BuyTokenId, []byte("_")) {
		if err := checkMarketTokenExists(ctx, c.BuyTokenId, "No buyTokenId !"); err != nil {
			return err
		}
	}
	return ctx.State.Error()
}

// Execute performs the market sell asset operation.
func (a *MarketSellAssetActuator) Execute(ctx *Context) (*Result, error) {
	c, err := a.getContract(ctx)
	if err != nil {
		return nil, err
	}

	ownerAddr, err := checkedAddress(c.OwnerAddress, "ownerAddress")
	if err != nil {
		return nil, err
	}
	// Capture pre-tx taker balances before fee/escrow deduction so self-trades
	// (maker == taker) can enforce java-tron's addExact overflow check on the
	// maker's accountStore.get(maker) snapshot while reproducing java's final
	// accountStore.put(taker, accountCapsule) overwrite semantics.
	preSellBal, err := tokenBalanceOf(ctx, ownerAddr, c.SellTokenId)
	if err != nil {
		return nil, err
	}
	preBuyBal, err := tokenBalanceOf(ctx, ownerAddr, c.BuyTokenId)
	if err != nil {
		return nil, err
	}

	fee := ctx.DynProps.MarketSellFee()
	// Java keeps the taker's TRX balance in a detached capsule until all
	// maker puts have completed. This also covers partial-fill refunds.
	balance := ctx.State.GetBalance(ownerAddr)
	if err := ctx.State.Error(); err != nil {
		return nil, err
	}
	if balance < fee {
		return nil, errors.New("insufficient balance for market sell fee")
	}
	netBalance := balance - fee
	sellTRX := bytes.Equal(c.SellTokenId, []byte("_"))
	buyTRX := bytes.Equal(c.BuyTokenId, []byte("_"))
	if sellTRX {
		if netBalance < c.SellTokenQuantity {
			return nil, errors.New("insufficient TRX balance")
		}
		netBalance -= c.SellTokenQuantity
	} else if err := deductToken(ctx, ownerAddr, c.SellTokenId, c.SellTokenQuantity); err != nil {
		return nil, err
	}
	if err := settleMarketFeeBeforeMatches(ctx, ownerAddr, fee); err != nil {
		return nil, err
	}

	// Step 2: Generate order ID from current TotalCount (do not hold a stale
	// mao across matchOrder because self-trade maker removals mutate mao).
	initMAO := ctx.State.ReadMarketAccountOrder(c.OwnerAddress)
	if err := ctx.State.Error(); err != nil {
		return nil, err
	}
	orderID := generateOrderID(c.OwnerAddress, c.SellTokenId, c.BuyTokenId, initMAO.TotalCount)

	// Step 3: Create MarketOrder proto
	order := &corepb.MarketOrder{
		OrderId:                 orderID,
		OwnerAddress:            c.OwnerAddress,
		CreateTime:              ctx.HeadBlockTimestamp(),
		SellTokenId:             c.SellTokenId,
		SellTokenQuantity:       c.SellTokenQuantity,
		BuyTokenId:              c.BuyTokenId,
		BuyTokenQuantity:        c.BuyTokenQuantity,
		SellTokenQuantityRemain: c.SellTokenQuantity,
		SellTokenQuantityReturn: 0,
		State:                   corepb.MarketOrder_ACTIVE,
	}

	// Step 4: Run matching engine
	totalBuyReceived, orderDetails, err := matchOrder(ctx, order, ownerAddr, preSellBal, preBuyBal)
	if err != nil {
		return nil, err
	}

	// Step 5: Credit incoming owner with what was received during matching
	if sellTRX {
		netBalance += order.SellTokenQuantityReturn
	}
	if buyTRX {
		// Each intermediate balance was checked by matchOrder.
		netBalance += totalBuyReceived
	} else if len(orderDetails) > 0 {
		// Per-match addAssetAmountV2 materializes the key even if the
		// truncated fills cancel out to a zero net amount.
		if err := transferToken(ctx, ownerAddr, c.BuyTokenId, totalBuyReceived); err != nil {
			return nil, fmt.Errorf("credit buy tokens: %w", err)
		}
	}

	// Step 6: If remaining > 0, add to order book; else mark INACTIVE
	if order.SellTokenQuantityRemain > 0 {
		order.State = corepb.MarketOrder_ACTIVE
		if err := addOrderToBook(ctx, order); err != nil {
			return nil, err
		}
	} else {
		order.State = corepb.MarketOrder_INACTIVE
	}

	// Step 7: Write the order
	if err := ctx.State.WriteMarketOrder(orderID, order); err != nil {
		return nil, err
	}

	// Step 8: Reload MarketAccountOrder after matchOrder so any self-trade
	// maker deactivations are preserved rather than overwritten by a stale copy.
	mao := ctx.State.ReadMarketAccountOrder(c.OwnerAddress)
	if err := ctx.State.Error(); err != nil {
		return nil, err
	}
	mao.TotalCount++
	if order.State == corepb.MarketOrder_ACTIVE {
		mao.Orders = append(mao.Orders, orderID)
		mao.Count++
	}
	if err := ctx.State.WriteMarketAccountOrder(c.OwnerAddress, mao); err != nil {
		return nil, err
	}

	if err := putSettledOwnerBalance(ctx, ownerAddr, netBalance); err != nil {
		return nil, err
	}
	return &Result{Fee: fee, OrderID: orderID, OrderDetails: orderDetails, ContractRet: 1}, nil
}

// generateOrderID mirrors java-tron's MarketUtils.calculateOrderId:
// owner || sellTokenId padded to 19 bytes || buyTokenId padded to 19 bytes || totalCount.
func generateOrderID(owner, sellTokenID, buyTokenID []byte, totalCount int64) []byte {
	const tokenIDLength = 19
	var count [8]byte
	binary.BigEndian.PutUint64(count[:], uint64(totalCount))
	input := make([]byte, len(owner)+tokenIDLength+tokenIDLength+len(count))
	copy(input, owner)
	copy(input[len(owner):], sellTokenID)
	copy(input[len(owner)+tokenIDLength:], buyTokenID)
	copy(input[len(owner)+tokenIDLength+tokenIDLength:], count[:])
	h := tcommon.Keccak256(input)
	return h[:]
}

func validMarketTokenID(tokenID []byte) bool {
	if bytes.Equal(tokenID, []byte("_")) {
		return true
	}
	return len(tokenID) <= 19 && isNumericBytes(tokenID)
}

func tokenBalanceOf(ctx *Context, ownerAddr tcommon.Address, tokenID []byte) (int64, error) {
	if bytes.Equal(tokenID, []byte("_")) {
		return ctx.State.GetBalance(ownerAddr), ctx.State.Error()
	}
	tid, err := resolveAssetNameOrID(ctx, tokenID)
	if err != nil {
		return 0, err
	}
	return ctx.State.GetTRC10BalanceFinalStrict(ownerAddr, tokenID, tid, ctx.DynProps.AllowSameTokenName())
}

// checkTokenBalance verifies the owner has at least `amount` of the given tokenID.
func checkTokenBalance(ctx *Context, ownerAddr tcommon.Address, tokenID []byte, amount int64) error {
	balance, err := tokenBalanceOf(ctx, ownerAddr, tokenID)
	if err != nil {
		return err
	}
	if balance < amount {
		if bytes.Equal(tokenID, []byte("_")) {
			return errors.New("insufficient TRX balance")
		}
		return errors.New("insufficient TRC10 balance")
	}
	return nil
}

func checkMarketTokenExists(ctx *Context, tokenID []byte, msg string) error {
	if _, err := resolveAsset(ctx, tokenID); err != nil {
		if ctx.State.Error() != nil {
			return ctx.State.Error()
		}
		return errors.New(msg)
	}
	return nil
}

// transferToken credits amount of tokenID to addr (mirrors java-tron addExact).
func transferToken(ctx *Context, addr tcommon.Address, tokenID []byte, amount int64) error {
	if bytes.Equal(tokenID, []byte("_")) {
		balance := ctx.State.GetBalance(addr)
		if err := ctx.State.Error(); err != nil {
			return err
		}
		if _, ok := checkedAddInt64(balance, amount); !ok {
			return errors.New("TRX balance overflows int64")
		}
		ctx.State.AddBalance(addr, amount)
		return ctx.State.Error()
	}
	tid, err := resolveAssetNameOrID(ctx, tokenID)
	if err != nil {
		return err
	}
	same := ctx.DynProps.AllowSameTokenName()
	curBal, err := ctx.State.GetTRC10BalanceFinalStrict(addr, tokenID, tid, same)
	if err != nil {
		return err
	}
	next, ok := checkedAddInt64(curBal, amount)
	if !ok {
		return errors.New("TRC10 balance overflows int64")
	}
	return ctx.State.SetTRC10BalanceFinalStrict(addr, tokenID, tid, next, same)
}

// javaMarketMultiplyAndDivide mirrors java-tron MarketUtils.multiplyAndDivide(long, long, long):
// BigInteger.valueOf(a).multiply(b).divide(c).longValue() (low 64-bit two's-complement truncation).
func javaMarketMultiplyAndDivide(a, b, c int64) int64 {
	q := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	q.Quo(q, big.NewInt(c))
	q.And(q, new(big.Int).SetUint64(^uint64(0)))
	return int64(q.Uint64())
}

// deductToken deducts amount of tokenID from addr.
func deductToken(ctx *Context, addr tcommon.Address, tokenID []byte, amount int64) error {
	if bytes.Equal(tokenID, []byte("_")) {
		return ctx.State.SubBalance(addr, amount)
	}
	tid, err := resolveAssetNameOrID(ctx, tokenID)
	if err != nil {
		return err
	}
	err = ctx.State.SubTRC10BalanceFinal(addr, tokenID, tid, amount, ctx.DynProps.AllowSameTokenName())
	if ctx.State.Error() != nil {
		return ctx.State.Error()
	}
	return err
}

// matchOrder runs the matching engine for the incoming order.
// It returns the total amount of buy tokens received by the incoming order owner
// and the java-tron-compatible MarketOrderDetail receipt entries.
func matchOrder(ctx *Context, incoming *corepb.MarketOrder, takerAddr tcommon.Address, preTakerSellBal, preTakerBuyBal int64) (int64, []*corepb.MarketOrderDetail, error) {
	// Get opposite price list: what's selling what we want to buy, for what we're selling
	// Opposite: sellTokenId = incoming.BuyTokenId, buyTokenId = incoming.SellTokenId
	oppPL := ctx.State.ReadMarketPriceList(incoming.BuyTokenId, incoming.SellTokenId)
	if err := ctx.State.Error(); err != nil {
		return 0, nil, err
	}
	if oppPL == nil || len(oppPL.Prices) == 0 {
		return 0, nil, nil
	}
	// Older lists may be in insertion order.
	if err := normalizeMarketPrices(oppPL); err != nil {
		return 0, nil, err
	}
	limit := &corepb.MarketPrice{SellTokenQuantity: incoming.BuyTokenQuantity, BuyTokenQuantity: incoming.SellTokenQuantity}

	var totalBuyReceived int64
	// Track java-tron's in-memory taker buy-balance (for per-match addExact) and
	// the DB-side self-trade maker balance (which java reads before final taker
	// accountStore.put overwrites it).
	takerCurBuyBal := preTakerBuyBal
	if bytes.Equal(incoming.BuyTokenId, []byte("_")) {
		takerCurBuyBal -= ctx.DynProps.MarketSellFee()
	}
	selfMakerSellBal := preTakerSellBal
	selfMakerBuyBal := preTakerBuyBal
	var details []*corepb.MarketOrderDetail
	// Track which prices were exhausted so we can remove them from the price list
	exhaustedPrices := make(map[[16]byte]bool)
	matchOrderCount := 0
	// Java enforces the bound after processing and unlinking each maker,
	// including matches that only return rounding dust.
	countMatch := func() error {
		matchOrderCount++
		if matchOrderCount > maxMarketMatchNum {
			return fmt.Errorf("Too many matches. MAX_MATCH_NUM = %d", maxMarketMatchNum)
		}
		return nil
	}

	for _, price := range oppPL.Prices {
		if compareMarketPrices(price, limit) > 0 {
			break
		}
		if incoming.SellTokenQuantityRemain <= 0 {
			break
		}

		pk := rawdb.PriceKey(price.SellTokenQuantity, price.BuyTokenQuantity)
		ob := ctx.State.ReadMarketOrderBook(incoming.BuyTokenId, incoming.SellTokenId, pk)
		if err := ctx.State.Error(); err != nil {
			return 0, nil, err
		}
		if ob == nil {
			ob = &corepb.MarketOrderIdList{}
		}
		if len(ob.Head) == 0 {
			exhaustedPrices[pk] = true
		}

		// Walk linked list at this price
		currentID := bytes.Clone(ob.Head)
		for len(currentID) > 0 && incoming.SellTokenQuantityRemain > 0 {
			existing := ctx.State.ReadMarketOrder(currentID)
			if err := ctx.State.Error(); err != nil {
				return 0, nil, err
			}
			if existing == nil {
				return 0, nil, errors.New("missing market order at book head")
			}
			if existing.SellTokenQuantity <= 0 || existing.BuyTokenQuantity <= 0 {
				return 0, nil, errors.New("invalid market order price")
			}
			nextID := bytes.Clone(existing.Next)

			// Determine fill amounts
			// existing.SellTokenQuantity is their sell (= our buy token)
			// incoming.SellTokenQuantity is our sell (= their buy token)
			// Price ratio: they get BuyTokenQuantity (our sell token) per SellTokenQuantity (our buy token) of theirs
			// i.e., fillSell (we give) = fillBuy * price.BuyTokenQuantity / price.SellTokenQuantity

			var fillBuy, fillSell int64 // fillBuy: how much of existing's sell token we get; fillSell: how much we give
			var nextMakerRemain, nextTakerRemain int64

			// Mirror java-tron MarketSellAssetActuator.java:410-480 + MarketUtils.multiplyAndDivide
			// (BigInteger.multiply.divide.longValue() 64-bit two's-complement truncation).
			takerBuyRemain := javaMarketMultiplyAndDivide(
				incoming.SellTokenQuantityRemain,
				existing.SellTokenQuantity,
				existing.BuyTokenQuantity,
			)
			if takerBuyRemain == 0 {
				if bytes.Equal(incoming.SellTokenId, []byte("_")) {
					incoming.SellTokenQuantityReturn = incoming.SellTokenQuantityRemain
					incoming.SellTokenQuantityRemain = 0
				} else if err := returnOrderSellRemain(ctx, incoming); err != nil {
					return 0, nil, err
				}
				incoming.State = corepb.MarketOrder_INACTIVE
				if err := countMatch(); err != nil {
					return 0, nil, err
				}
				break
			}

			switch {
			case takerBuyRemain == existing.SellTokenQuantityRemain:
				// taker == maker (MarketSellAssetActuator.java:425-441)
				fillBuy = existing.SellTokenQuantityRemain
				fillSell = javaMarketMultiplyAndDivide(
					existing.SellTokenQuantityRemain,
					existing.BuyTokenQuantity,
					existing.SellTokenQuantity,
				)
				nextTakerRemain = incoming.SellTokenQuantityRemain - fillSell
				nextMakerRemain = 0
			case takerBuyRemain < existing.SellTokenQuantityRemain:
				// taker < maker: taker is fully consumed (MarketSellAssetActuator.java:442-453)
				fillBuy = takerBuyRemain
				fillSell = incoming.SellTokenQuantityRemain
				nextTakerRemain = 0
				var subOK bool
				nextMakerRemain, subOK = checkedSubInt64(existing.SellTokenQuantityRemain, takerBuyRemain)
				if !subOK {
					return 0, nil, errors.New("market maker remaining quantity overflows int64")
				}
			default:
				// taker > maker: maker is fully consumed (MarketSellAssetActuator.java:454-480)
				fillBuy = existing.SellTokenQuantityRemain
				fillSell = javaMarketMultiplyAndDivide(
					existing.SellTokenQuantityRemain,
					existing.BuyTokenQuantity,
					existing.SellTokenQuantity,
				)
				if fillSell == 0 {
					existingOwner := tcommon.BytesToAddress(existing.OwnerAddress)
					if existingOwner == takerAddr && !bytes.Equal(existing.SellTokenId, []byte("_")) {
						remain := existing.SellTokenQuantityRemain
						if remain > 0 {
							nextBal, ok := checkedAddInt64(selfMakerBuyBal, remain)
							if !ok {
								return 0, nil, errors.New("market maker return overflows int64")
							}
							selfMakerBuyBal = nextBal
							existing.SellTokenQuantityReturn = remain
						}
						existing.SellTokenQuantityRemain = 0
					} else if err := returnOrderSellRemain(ctx, existing); err != nil {
						return 0, nil, err
					}
					existing.State = corepb.MarketOrder_INACTIVE
					if err := deactivateMarketOrderHead(ctx, existing, ob, nextID, exhaustedPrices, pk); err != nil {
						return 0, nil, err
					}
					if err := ctx.State.WriteMarketOrder(currentID, existing); err != nil {
						return 0, nil, err
					}
					if err := countMatch(); err != nil {
						return 0, nil, err
					}
					currentID = nextID
					continue
				}
				nextMakerRemain = 0
				var subOK bool
				nextTakerRemain, subOK = checkedSubInt64(incoming.SellTokenQuantityRemain, fillSell)
				if !subOK {
					return 0, nil, errors.New("market taker remaining quantity overflows int64")
				}
			}

			// Match java-tron MarketSellAssetActuator.java:502-503 & 147:
			// 1) Taker buy credit is checked via addExact on each match.
			// 2) Maker sell credit is checked via addExact; when maker == taker,
			//    java writes the maker credit to accountStore against pre-tx state,
			//    then overwrites accountStore at the end of execute() with the
			//    in-memory taker accountCapsule — discarding the self-trade maker credit.
			nextTakerBuyBal, ok := checkedAddInt64(takerCurBuyBal, fillBuy)
			if !ok {
				return 0, nil, errors.New("market taker buy balance overflows int64")
			}
			takerCurBuyBal = nextTakerBuyBal

			nextTotalBuy, ok := checkedAddInt64(totalBuyReceived, fillBuy)
			if !ok {
				return 0, nil, errors.New("market total buy received overflows int64")
			}

			existingOwner := tcommon.BytesToAddress(existing.OwnerAddress)
			if ctx.MarketMakerHook != nil {
				ctx.MarketMakerHook(existingOwner)
			}
			if existingOwner == takerAddr && !bytes.Equal(incoming.SellTokenId, []byte("_")) {
				nextMakerSellBal, ok := checkedAddInt64(selfMakerSellBal, fillSell)
				if !ok {
					return 0, nil, errors.New("market maker sell balance overflows int64")
				}
				selfMakerSellBal = nextMakerSellBal
			} else if err := transferToken(ctx, existingOwner, incoming.SellTokenId, fillSell); err != nil {
				return 0, nil, err
			}

			// Update existing order's remaining
			existing.SellTokenQuantityRemain = nextMakerRemain
			incoming.SellTokenQuantityRemain = nextTakerRemain
			totalBuyReceived = nextTotalBuy
			details = append(details, &corepb.MarketOrderDetail{
				MakerOrderId:     existing.OrderId,
				TakerOrderId:     incoming.OrderId,
				FillSellQuantity: fillSell,
				FillBuyQuantity:  fillBuy,
			})

			if existing.SellTokenQuantityRemain <= 0 {
				if err := deactivateMarketOrderHead(ctx, existing, ob, nextID, exhaustedPrices, pk); err != nil {
					return 0, nil, err
				}
			}

			// Write updated existing order
			if err := ctx.State.WriteMarketOrder(currentID, existing); err != nil {
				return 0, nil, err
			}

			if err := countMatch(); err != nil {
				return 0, nil, err
			}
			currentID = nextID
		}

		// Update order book for this price
		if exhaustedPrices[pk] {
			if err := ctx.State.DeleteMarketOrderBook(incoming.BuyTokenId, incoming.SellTokenId, pk); err != nil {
				return 0, nil, err
			}
			if err := decrementMarketPairPriceCount(ctx, incoming.BuyTokenId, incoming.SellTokenId); err != nil {
				return 0, nil, err
			}
		} else {
			if err := ctx.State.WriteMarketOrderBook(incoming.BuyTokenId, incoming.SellTokenId, pk, ob); err != nil {
				return 0, nil, err
			}
		}
	}

	// Clean up exhausted prices from the opposite price list
	if len(exhaustedPrices) > 0 {
		var remaining []*corepb.MarketPrice
		for _, p := range oppPL.Prices {
			pk := rawdb.PriceKey(p.SellTokenQuantity, p.BuyTokenQuantity)
			if !exhaustedPrices[pk] {
				remaining = append(remaining, p)
			}
		}
		oppPL.Prices = remaining
		if err := ctx.State.WriteMarketPriceList(incoming.BuyTokenId, incoming.SellTokenId, oppPL); err != nil {
			return 0, nil, err
		}
	}

	return totalBuyReceived, details, nil
}

func returnOrderSellRemain(ctx *Context, order *corepb.MarketOrder) error {
	remain := order.SellTokenQuantityRemain
	if remain <= 0 {
		order.SellTokenQuantityRemain = 0
		return nil
	}
	owner := tcommon.BytesToAddress(order.OwnerAddress)
	if err := transferToken(ctx, owner, order.SellTokenId, remain); err != nil {
		return err
	}
	order.SellTokenQuantityReturn = remain
	order.SellTokenQuantityRemain = 0
	return nil
}

func deactivateMarketOrderHead(ctx *Context, order *corepb.MarketOrder, ob *corepb.MarketOrderIdList, nextID []byte, exhaustedPrices map[[16]byte]bool, pk [16]byte) error {
	order.State = corepb.MarketOrder_INACTIVE
	order.Next = nil
	order.Prev = nil
	if err := removeMarketAccountOrder(ctx, order.OwnerAddress, order.OrderId); err != nil {
		return err
	}

	if len(nextID) > 0 {
		nextOrder := ctx.State.ReadMarketOrder(nextID)
		if err := ctx.State.Error(); err != nil {
			return err
		}
		if nextOrder == nil {
			return errors.New("missing next market order")
		}
		nextOrder.Prev = nil
		if err := ctx.State.WriteMarketOrder(nextID, nextOrder); err != nil {
			return err
		}
		ob.Head = nextID
	} else {
		ob.Head = nil
		ob.Tail = nil
		exhaustedPrices[pk] = true
	}
	return nil
}

func removeMarketAccountOrder(ctx *Context, owner []byte, orderID []byte) error {
	mao := ctx.State.ReadMarketAccountOrder(owner)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	for i, id := range mao.Orders {
		if bytes.Equal(id, orderID) {
			mao.Orders = append(mao.Orders[:i], mao.Orders[i+1:]...)
			break
		}
	}
	if mao.Count > 0 {
		mao.Count--
	}
	return ctx.State.WriteMarketAccountOrder(owner, mao)
}

func decrementMarketPairPriceCount(ctx *Context, sellTokenID, buyTokenID []byte) error {
	return ctx.State.DecrementMarketPairPriceCount(sellTokenID, buyTokenID)
}

// MarketComparator orders prices by ascending buy/sell, with exact products.
func compareMarketPrices(a, b *corepb.MarketPrice) int {
	lhs := new(big.Int).Mul(big.NewInt(a.BuyTokenQuantity), big.NewInt(b.SellTokenQuantity))
	rhs := new(big.Int).Mul(big.NewInt(b.BuyTokenQuantity), big.NewInt(a.SellTokenQuantity))
	return lhs.Cmp(rhs)
}

func normalizeMarketPrices(pl *corepb.MarketPriceList) error {
	for _, p := range pl.Prices {
		if p.GetSellTokenQuantity() <= 0 || p.GetBuyTokenQuantity() <= 0 {
			return errors.New("invalid market price")
		}
		pk := rawdb.PriceKey(p.SellTokenQuantity, p.BuyTokenQuantity)
		p.SellTokenQuantity = int64(binary.BigEndian.Uint64(pk[:8]))
		p.BuyTokenQuantity = int64(binary.BigEndian.Uint64(pk[8:]))
	}
	slices.SortFunc(pl.Prices, compareMarketPrices)
	pl.Prices = slices.CompactFunc(pl.Prices, func(a, b *corepb.MarketPrice) bool { return compareMarketPrices(a, b) == 0 })
	return nil
}

// addOrderToBook adds an order to the price list and linked list in the order book.
func addOrderToBook(ctx *Context, order *corepb.MarketOrder) error {
	if order.SellTokenQuantity <= 0 || order.BuyTokenQuantity <= 0 {
		return errors.New("invalid market price")
	}
	pk := rawdb.PriceKey(order.SellTokenQuantity, order.BuyTokenQuantity)

	pl := ctx.State.ReadMarketPriceList(order.SellTokenId, order.BuyTokenId)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	previous := len(pl.Prices)
	pl.Prices = append(pl.Prices, &corepb.MarketPrice{SellTokenQuantity: order.SellTokenQuantity, BuyTokenQuantity: order.BuyTokenQuantity})
	if err := normalizeMarketPrices(pl); err != nil {
		return err
	}
	if err := ctx.State.WriteMarketPriceList(order.SellTokenId, order.BuyTokenId, pl); err != nil {
		return err
	}
	if len(pl.Prices) > previous {
		if err := ctx.State.IncrMarketPairPriceCount(order.SellTokenId, order.BuyTokenId, 1); err != nil {
			return err
		}
	}

	// Update linked list at this price key
	ob := ctx.State.ReadMarketOrderBook(order.SellTokenId, order.BuyTokenId, pk)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	if ob == nil || len(ob.Head) == 0 {
		// First order at this price
		ob = &corepb.MarketOrderIdList{
			Head: order.OrderId,
			Tail: order.OrderId,
		}
		order.Prev = nil
		order.Next = nil
	} else {
		// Append as new tail
		prevTailID := bytes.Clone(ob.Tail)
		prevTail := ctx.State.ReadMarketOrder(prevTailID)
		if err := ctx.State.Error(); err != nil {
			return err
		}
		if prevTail == nil {
			return errors.New("missing market order book tail")
		}
		prevTail.Next = order.OrderId
		if err := ctx.State.WriteMarketOrder(prevTailID, prevTail); err != nil {
			return err
		}
		order.Prev = prevTailID
		order.Next = nil
		ob.Tail = order.OrderId
	}

	return ctx.State.WriteMarketOrderBook(order.SellTokenId, order.BuyTokenId, pk, ob)
}
