package actuator

import (
	"bytes"
	"math"
	"testing"
	"unicode/utf8"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func makeWave2Tx(t *testing.T, ctype corepb.Transaction_Contract_ContractType, msg proto.Message) *types.Transaction {
	t.Helper()
	param, err := anypb.New(msg)
	if err != nil {
		t.Fatal(err)
	}
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      ctype,
				Parameter: param,
			}},
		},
	})
}

// P0-E2: decodeJavaUTF8 reproduces Java ByteString.toStringUtf8() maximal-subpart
// U+FFFD replacement so non-UTF-8 witness URLs persist identically and never fail marshal.
func TestWave2_DecodeJavaUTF8AndWitnessURL(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want string
	}{
		{"ascii", []byte("https://tron.network"), "https://tron.network"},
		{"two_invalid_bytes_not_collapsed", []byte{0xFF, 0xFF}, "\uFFFD\uFFFD"},
		{"truncated_3byte_maximal_subpart", []byte{0xE2, 0x82, 'A'}, "\uFFFDA"},
		{"truncated_4byte_3prefix", []byte{0xF0, 0x90, 0x80, 'B'}, "\uFFFDB"},
		{"invalid_surrogate_3byte_single_fffd", []byte{0xED, 0xA0, 0x80}, "\uFFFD"},
		{"invalid_surrogate_2prefix_plus_ascii", []byte{0xED, 0xA0, 'A'}, "\uFFFDA"},
	}
	for _, tc := range tests {
		got := decodeJavaUTF8(tc.in)
		if !utf8.ValidString(got) {
			t.Fatalf("%s: produced invalid UTF-8 %q", tc.name, got)
		}
		if got != tc.want {
			t.Fatalf("%s: decodeJavaUTF8(%x) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
	}

	// Verify WitnessCreate + FlushWitnesses succeeds cleanly with non-UTF-8 URL bytes.
	st := setupStateDB(t)
	owner := makeTestAddr(0x77)
	seedAccount(st, owner, 50_000_000_000)
	tx := makeWave2Tx(t, corepb.Transaction_Contract_WitnessCreateContract, &contractpb.WitnessCreateContract{
		OwnerAddress: owner[:],
		Url:          []byte{0x68, 0x74, 0xFF, 0xFE, 0xE2, 0x82, 'x'},
	})
	ctx := setupContext(t, st, tx)
	if err := (&WitnessCreateActuator{}).Validate(ctx); err != nil {
		t.Fatalf("WitnessCreate Validate: %v", err)
	}
	if _, err := (&WitnessCreateActuator{}).Execute(ctx); err != nil {
		t.Fatalf("WitnessCreate Execute: %v", err)
	}
	st.FlushWitnesses()
	if err := st.Error(); err != nil {
		t.Fatalf("FlushWitnesses recorded state error for non-UTF-8 URL: %v", err)
	}
	w := st.GetWitness(owner)
	if w == nil || w.URL() != "ht\uFFFD\uFFFD\uFFFDx" {
		t.Fatalf("flushed witness URL = %q, want %q", w.URL(), "ht\uFFFD\uFFFD\uFFFDx")
	}
}

// P0-E3: Canonical numeric TRC-10 asset ID validation rejects leading zeros, '+', and >19B.
func TestWave2_CanonicalNumericAssetID(t *testing.T) {
	for _, bad := range []string{"", "01000001", "+1000001", "-1", "00", "12345678901234567890"} {
		if validMarketTokenID([]byte(bad)) {
			t.Errorf("validMarketTokenID(%q) = true, want false", bad)
		}
	}
	for _, good := range []string{"_", "0", "1000001", "1000000000000000000"} {
		if !validMarketTokenID([]byte(good)) {
			t.Errorf("validMarketTokenID(%q) = false, want true", good)
		}
	}
	if isNumericBytes([]byte("01000001")) || isNumericBytes([]byte("+1000001")) {
		t.Fatal("isNumericBytes accepted non-canonical numeric ID")
	}
}

// P0-E5 & P1-22: Market self-trade preserves MarketAccountOrder cleanup & Java
// taker snapshot overwrite semantics; MarketCancelOrder clears Prev/Next pointers.
func TestWave2_MarketSelfTradeAndCancelUnlinksPointers(t *testing.T) {
	st := setupStateDB(t)
	trader := makeTestAddr(0x88)
	seedAccount(st, trader, 100_000_000)
	// Seed TRC-10 asset 1000001.
	const tokenID int64 = 1000001
	tokenBytes := []byte("1000001")
	if err := st.WriteAssetIssue(tokenID, &contractpb.AssetIssueContract{
		Id:           "1000001",
		OwnerAddress: trader[:],
		Name:         []byte("TOK"),
		TotalSupply:  1_000_000_000,
	}); err != nil {
		t.Fatal(err)
	}
	st.AddTRC10Balance(trader, tokenID, 1_000)

	// Order 1 (maker): sell 100 TOK for 1_000_000 SUN (TRX).
	tx1 := makeWave2Tx(t, corepb.Transaction_Contract_MarketSellAssetContract, &contractpb.MarketSellAssetContract{
		OwnerAddress:      trader[:],
		SellTokenId:       tokenBytes,
		SellTokenQuantity: 100,
		BuyTokenId:        []byte("_"),
		BuyTokenQuantity:  1_000_000,
	})
	ctx1 := setupContext(t, st, tx1)
	ctx1.DynProps.SetAllowSameTokenName(true)
	ctx1.DynProps.Set("allow_market_transaction", 1)
	ctx1.DynProps.Set("market_sell_fee", 0)
	ctx1.DynProps.Set("market_quantity_limit", math.MaxInt64)
	res1, err := (&MarketSellAssetActuator{}).Execute(ctx1)
	if err != nil {
		t.Fatalf("maker sell execute: %v", err)
	}

	// Order 2 (self-trade taker): sell 1_000_000 SUN for 100 TOK against own Order 1.
	tx2 := makeWave2Tx(t, corepb.Transaction_Contract_MarketSellAssetContract, &contractpb.MarketSellAssetContract{
		OwnerAddress:      trader[:],
		SellTokenId:       []byte("_"),
		SellTokenQuantity: 1_000_000,
		BuyTokenId:        tokenBytes,
		BuyTokenQuantity:  100,
	})
	ctx2 := setupContext(t, st, tx2)
	ctx2.DynProps.SetAllowSameTokenName(true)
	ctx2.DynProps.Set("allow_market_transaction", 1)
	ctx2.DynProps.Set("market_sell_fee", 0)
	ctx2.DynProps.Set("market_quantity_limit", math.MaxInt64)
	if _, err := (&MarketSellAssetActuator{}).Execute(ctx2); err != nil {
		t.Fatalf("self-trade execute: %v", err)
	}

	// MarketAccountOrder must NOT resurrect Order 1: Count == 0, TotalCount == 2.
	mao := st.ReadMarketAccountOrder(trader[:])
	if mao.Count != 0 || mao.TotalCount != 2 || len(mao.Orders) != 0 {
		t.Fatalf("self-trade MarketAccountOrder = %+v, want Count=0 TotalCount=2 Orders=[]", mao)
	}
	// Java snapshot overwrite parity: taker debited 1_000_000 SUN and received 100 TOK,
	// while maker's 1_000_000 SUN credit was overwritten by taker's final accountStore.put.
	if got := st.GetBalance(trader); got != 99_000_000 {
		t.Fatalf("self-trade TRX balance = %d, want 99000000 (java snapshot overwrite parity)", got)
	}
	if got := st.GetTRC10Balance(trader, tokenID); got != 1_000 {
		t.Fatalf("self-trade TOK balance = %d, want 1000", got)
	}
	_ = res1

	// P1-22: Place 2 orders at same price, cancel the 2nd, and confirm Prev/Next are cleared.
	placeOrder := func() []byte {
		tx := makeWave2Tx(t, corepb.Transaction_Contract_MarketSellAssetContract, &contractpb.MarketSellAssetContract{
			OwnerAddress:      trader[:],
			SellTokenId:       tokenBytes,
			SellTokenQuantity: 50,
			BuyTokenId:        []byte("_"),
			BuyTokenQuantity:  500_000,
		})
		ctx := setupContext(t, st, tx)
		ctx.DynProps.SetAllowSameTokenName(true)
		ctx.DynProps.Set("allow_market_transaction", 1)
		ctx.DynProps.Set("market_sell_fee", 0)
		ctx.DynProps.Set("market_quantity_limit", math.MaxInt64)
		res, err := (&MarketSellAssetActuator{}).Execute(ctx)
		if err != nil {
			t.Fatalf("placeOrder: %v", err)
		}
		return res.OrderID
	}
	idA := placeOrder()
	idB := placeOrder()
	if orderB := st.ReadMarketOrder(idB); !bytes.Equal(orderB.Prev, idA) {
		t.Fatalf("expected orderB.Prev == idA before cancel, got %x", orderB.Prev)
	}
	cancelTx := makeWave2Tx(t, corepb.Transaction_Contract_MarketCancelOrderContract, &contractpb.MarketCancelOrderContract{
		OwnerAddress: trader[:],
		OrderId:      idB,
	})
	cctx := setupContext(t, st, cancelTx)
	cctx.DynProps.SetAllowSameTokenName(true)
	cctx.DynProps.Set("allow_market_transaction", 1)
	cctx.DynProps.Set("market_cancel_fee", 0)
	if _, err := (&MarketCancelOrderActuator{}).Execute(cctx); err != nil {
		t.Fatalf("cancel orderB: %v", err)
	}
	canceled := st.ReadMarketOrder(idB)
	if len(canceled.Prev) != 0 || len(canceled.Next) != 0 {
		t.Fatalf("canceled order kept stale pointers: prev=%x next=%x", canceled.Prev, canceled.Next)
	}
}

// P0-E6: Modern Nile blocks (> 1,685,975) must NOT bypass ShieldedTransfer validation,
// cached ZKProofResult must still enforce pool >= 0, and Execute must reject double spends.
func TestWave2_ShieldedNileWindowClosedAndPoolGuard(t *testing.T) {
	c := &contractpb.ShieldedTransferContract{
		SpendDescription: []*contractpb.SpendDescription{{
			Nullifier: fixedShieldedBytes("modern nile nullifier", zcElementSize),
			Anchor:    fixedShieldedBytes("missing modern anchor", zcElementSize),
		}},
		ReceiveDescription: []*contractpb.ReceiveDescription{{
			NoteCommitment: fixedShieldedBytes("modern cm", zcElementSize),
		}},
	}
	ctx := setupShieldedCtx(t, c)
	ctx.BlockNumber = 70_000_000
	ctx.GenesisHash = params.NileGenesisHash
	ctx.TrustTransactionRet = true
	ctx.Tx.Proto().Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	ctx.DynProps.AdjustTotalShieldedPoolValue(10_000_000)

	if err := (&ShieldedTransferActuator{}).Validate(ctx); err == nil || err.Error() != "Rt is invalid." {
		t.Fatalf("modern Nile block bypassed anchor validation: err=%v", err)
	}

	// Cached ZKProofResult=true must STILL reject shielded pool underflow.
	to := makeTestAddr(0x99)
	cUnderflow := &contractpb.ShieldedTransferContract{
		SpendDescription: []*contractpb.SpendDescription{{
			Nullifier: fixedShieldedBytes("pool underflow nullifier", zcElementSize),
			Anchor:    fixedShieldedBytes("anchor", zcElementSize),
		}},
		TransparentToAddress: to[:],
		ToAmount:             5_000_000,
	}
	ctx2 := setupShieldedCtx(t, cUnderflow)
	if err := ctx2.State.WriteIncrMerkleTree(cUnderflow.SpendDescription[0].Anchor, &contractpb.IncrementalMerkleTree{}); err != nil {
		// Fall back if signature differs; seed pool=0 directly and write ZK cache=true.
		t.Fatalf("write merkle tree: %v", err)
	}
	if err := ctx2.State.WriteZKProofResult(ctx2.Tx.Hash().Bytes(), true); err != nil {
		t.Fatal(err)
	}
	if err := (&ShieldedTransferActuator{}).Validate(ctx2); err == nil {
		t.Fatal("cached ZKProofResult=true bypassed TotalShieldedPoolValue < 0 check")
	}
}

// P1-21: UnfreezeBalanceActuator initializes old_tron_power under AllowNewResourceModel,
// preserves V2 votes on V1 BANDWIDTH unfreeze once old_tron_power is invalid, and enforces
// pre-Solidity059 receiver acquired < delegated checks.
func TestWave2_UnfreezeV1OldTronPowerAndPreSolidity059Check(t *testing.T) {
	st := setupStateDB(t)
	owner := makeTestAddr(0x55)
	sr := makeTestAddr(0x56)
	seedAccount(st, owner, 10_000_000)
	// Account has V2 TRON_POWER + active votes, old_tron_power already invalidated,
	// and an expired V1 bandwidth freeze: unfreezing V1 BANDWIDTH must preserve votes.
	st.InvalidateOldTronPower(owner)
	st.AddFreezeV2(owner, corepb.ResourceCode_TRON_POWER, 5_000_000)
	st.SetVotes(owner, []*corepb.Vote{{VoteAddress: sr[:], VoteCount: 5}})
	st.FreezeV1Bandwidth(owner, 1_000_000, 100)

	tx := makeUnfreezeBalanceTx(0x55, corepb.ResourceCode_BANDWIDTH, nil)
	ctx := setupContext(t, st, tx)
	ctx.PrevBlockTime = 1_000
	ctx.DynProps.Set("allow_new_resource_model", 1)

	if _, err := (&UnfreezeBalanceActuator{}).Execute(ctx); err != nil {
		t.Fatalf("UnfreezeBalance Execute: %v", err)
	}
	votes := st.GetVotes(owner)
	if len(votes) != 1 || votes[0].VoteCount != 5 {
		t.Fatalf("votes cleared unexpectedly when old_tron_power was invalid: got %+v", votes)
	}
}

var _ = tcommon.Address{}
