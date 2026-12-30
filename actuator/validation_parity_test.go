package actuator

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestShieldedProofInputsAndSolvency(t *testing.T) {
	from, to := makeTestAddr(15), makeTestAddr(16)
	c := &contractpb.ShieldedTransferContract{TransparentFromAddress: from[:], FromAmount: 2_000_000,
		TransparentToAddress: to[:], ToAmount: 2_000_000, ReceiveDescription: []*contractpb.ReceiveDescription{shieldedReceive([]byte("proof input tuple"))}}
	newCtx := func() *Context {
		ctx := setupShieldedCtx(t, c)
		seedAccount(ctx.State, from, 0)
		ctx.State.SetTRC10Balance(from, zenTokenID, c.FromAmount)
		ctx.DynProps.AdjustTotalShieldedPoolValue(2_000_000)
		return ctx
	}
	act := &ShieldedTransferActuator{}
	ctx := newCtx()
	hash, err := shieldedTransactionSignHash(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	key := localZKProofKey(ctx.Tx.Hash(), act.calcFee(ctx, c), hash)
	writeLocalZKProofResult(key, true)
	if err := act.Validate(ctx); err != nil {
		t.Fatalf("cached success: %v", err)
	}
	for _, change := range []func(*Context){
		func(ctx *Context) { seedAccount(ctx.State, to, 0) },
		func(ctx *Context) { ctx.DynProps.Set("shielded_transaction_create_account_fee", 999) },
		func(ctx *Context) { ctx.DynProps.SetString("zen_token_id", "01000016") },
	} {
		other := newCtx()
		change(other)
		if err := act.Validate(other); err == nil {
			t.Fatal("changed proof inputs reused success")
		}
	}
	// Validate again with the same context and its tx-ID-keyed rooted row.
	ctx.DynProps.Set("shielded_transaction_create_account_fee", 998)
	if err := act.Validate(ctx); err == nil {
		t.Fatal("same context reused a stale proof")
	}
	ctx.DynProps.Set("shielded_transaction_create_account_fee", 1_000_000)
	if err := act.Validate(ctx); err != nil {
		t.Fatalf("restored proof inputs: %v", err)
	}
	ctx.DynProps.AdjustTotalShieldedPoolValue(-2_000_000)
	if err := act.Validate(ctx); err == nil || !strings.Contains(err.Error(), "pool") {
		t.Fatalf("cached insolvent proof: %v", err)
	}
	if ok, found := readLocalZKProofResult(key); !found || ok {
		t.Fatal("missing local negative result")
	}
	if ok, found := ctx.State.ReadZKProofResult(ctx.Tx.Hash().Bytes()); !found || ok {
		t.Fatal("missing rooted negative result")
	}
}

func TestShieldedBlackholeZeroFeeAndOverflow(t *testing.T) {
	ctx := setupShieldedCtx(t, &contractpb.ShieldedTransferContract{})
	bh := ctx.State.BlackholeAddress()
	seedAccount(ctx.State, bh, 1)
	ctx.DynProps.Set("shielded_transaction_fee", 0)
	mark := ctx.State.JournalMark()
	if _, err := (&ShieldedTransferActuator{}).Execute(ctx); err != nil {
		t.Fatal(err)
	}
	if ctx.State.JournalMark() != mark+1 {
		t.Fatal("zero fee did not journal the Java account put")
	}
	if _, ok := ctx.State.GetAccount(bh).Proto().GetAssetV2()["1000016"]; ok {
		t.Fatal("zero fee inserted an asset row")
	}

	from := makeTestAddr(13)
	ctx = setupShieldedCtx(t, &contractpb.ShieldedTransferContract{TransparentFromAddress: from[:], FromAmount: 500_000})
	seedAccount(ctx.State, from, 0)
	seedAccount(ctx.State, bh, 1)
	ctx.State.SetTRC10Balance(from, zenTokenID, 500_000)
	ctx.State.SetTRC10Balance(bh, zenTokenID, math.MaxInt64)
	mark = ctx.State.JournalMark()
	if _, err := (&ShieldedTransferActuator{}).Execute(ctx); err == nil || ctx.State.JournalMark() != mark {
		t.Fatal("overflow must fail before the sender debit")
	}
}

func TestAccountTypeDomainAndHeadTimestamp(t *testing.T) {
	for _, typ := range []corepb.AccountType{-1, 0, 1, 2, 3, math.MaxInt32} {
		owner, to := makeTestAddr(1), makeTestAddr(2)
		ctx := newTestContext(t, corepb.Transaction_Contract_AccountCreateContract, &contractpb.AccountCreateContract{
			OwnerAddress: owner[:], AccountAddress: to[:], Type: typ,
		}, 0)
		seedAccount(ctx.State, owner, 1000)
		ctx.DynProps.SetLatestBlockHeaderTimestamp(42)
		_, err := (&CreateAccountActuator{}).Execute(ctx)
		valid := typ >= 0 && typ <= 2
		if (err == nil) != valid || ctx.State.AccountExists(to) != valid {
			t.Fatalf("type %d: %v", typ, err)
		}
		if valid && ctx.State.GetAccount(to).CreateTime() != ctx.PrevBlockTime {
			t.Fatal("head timestamp ignored")
		}
		ctx.PrevBlockTime = 0
		if ctx.HeadBlockTimestamp() != 42 {
			t.Fatal("DP fallback ignored")
		}
	}
	if (&Context{}).HeadBlockTimestamp() != 0 {
		t.Fatal("unexpected default timestamp")
	}
}

func TestProposalWireDefaultKeyAndFirstError(t *testing.T) {
	ctx, a := newProposalCreateValidationContext(t, nil)
	p := ctx.Tx.Contract().Parameter
	// First an unknown id, then a canonical map entry with only value=1.
	// The second entry defaults to key 0 and fails interval validation.
	for _, entry := range [][]byte{{8, 123, 16, 1}, {16, 1}, {8, 122, 16, 1}} {
		p.Value = protowire.AppendBytes(protowire.AppendTag(p.Value, 2, protowire.BytesType), entry)
	}
	c, err := a.getContract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := extractProposalWireParameterOrder(ctx, c.Parameters); !slices.Equal(got, []int64{123, 0, 122}) {
		t.Fatalf("wire order %v", got)
	}
	for i := 0; i < 20; i++ {
		if err := a.Validate(ctx); err == nil || !strings.Contains(err.Error(), "id 123") {
			t.Fatalf("first error: %v", err)
		}
	}
	if _, err := a.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	if got := ctx.State.ReadProposal(1).ParameterOrder; !slices.Equal(got, []int64{123, 0, 122}) {
		t.Fatalf("stored order %v", got)
	}
}

func TestProposalExpiryAndNileMarketDisable(t *testing.T) {
	ctx, a := newProposalCreateValidationContext(t, map[int64]int64{44: 0})
	ctx.GenesisHash = params.NileGenesisHash
	ctx.PrevBlockTime = 1_767_005_424_000
	markProposalForkVersionPassed(t, ctx, 33)
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	ctx.DynProps.SetNextMaintenanceTime(ctx.PrevBlockTime)
	ctx.DynProps.Set("proposal_expire_time", proposalMaxExpireTime)
	ctx.DynProps.Set("maintenance_time_interval", 100_000)
	if _, err := a.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	if got := ctx.State.ReadProposal(1).ExpirationTime; got != ctx.PrevBlockTime+700_000 {
		t.Fatalf("fallback expiry %d", got)
	}
	for _, bad := range []int64{0, -1} {
		ctx.DynProps.Set("maintenance_time_interval", bad)
		if _, err := a.Execute(ctx); err == nil || ctx.DynProps.LatestProposalNum() != 1 {
			t.Fatal("invalid interval advanced proposal ID")
		}
	}
	x, y := makeTestAddr(1), makeTestAddr(2)
	if !slices.Equal(removeAddress([]common.Address{x, y, x}, x), []common.Address{y, x}) {
		t.Fatal("removed duplicate approval")
	}
}

func TestTransferAssetPlanUsesLiveState(t *testing.T) {
	from, to := makeTestAddr(1), makeTestAddr(2)
	ctx := setupContext(t, setupStateDB(t), makeTransferAssetTx(1, 2, 1000001, 5))
	ctx.DynProps.SetAllowSameTokenName(true)
	ctx.DynProps.Set("create_new_account_fee_in_system_contract", 7)
	seedAccount(ctx.State, from, 100)
	writeMarketAssetIssue(t, ctx.State, 1000001)
	ctx.State.SetTRC10Balance(from, 1000001, 30)
	a := &TransferAssetActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	seedAccount(ctx.State, to, 1)
	ctx.State.SetTRC10Balance(from, 1000001, 20)
	ctx.State.SetTRC10Balance(to, 1000001, 9)
	r, err := a.Execute(ctx)
	if err != nil || r.Fee != 0 || ctx.State.GetTRC10Balance(from, 1000001) != 15 || ctx.State.GetTRC10Balance(to, 1000001) != 14 {
		t.Fatalf("stale balances or fee: %+v %v", r, err)
	}
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	ctx.Tx = makeTransferAssetTx(1, 2, 1000001, 0)
	if _, err := a.Execute(ctx); err == nil || a.validated.ctx != nil {
		t.Fatal("plan survived transaction change")
	}
	ctx.Tx = makeTransferAssetTx(1, 2, 1000001, 1)
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	ctx.State = setupStateDB(t)
	if _, err := a.Execute(ctx); err == nil || a.validated.ctx != nil {
		t.Fatal("plan survived state replacement")
	}
}

func TestDirectExecutionAndParticipationCreditPhase(t *testing.T) {
	for _, amount := range []int64{-1, 0} {
		ctx := makeTestICO(t, 1, 2, 1, 1, 10, 20)
		ctx.Tx = makeTransferTx(1, 2, amount)
		if _, err := (&TransferActuator{}).Execute(ctx); err == nil {
			t.Fatal("invalid TRX transfer")
		}
		ctx.Tx = makeParticipateAssetTx(1, 2, participateTokenID, amount)
		if _, err := (&ParticipateAssetIssueActuator{}).Execute(ctx); err == nil {
			t.Fatal("invalid participation")
		}
		ctx.Tx = makeExchangeTransactionTx(&contractpb.ExchangeTransactionContract{OwnerAddress: makeTestAddr(1).Bytes(), Quant: amount})
		if _, err := (&ExchangeTransactionActuator{}).Execute(ctx); err == nil || !strings.Contains(err.Error(), "quant") {
			t.Fatalf("invalid swap: %v", err)
		}
	}
	a := &ParticipateAssetIssueActuator{}
	ctx := makeTestICO(t, 1, 2, 1, 1, 10, 20)
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, rate := range [][2]int32{{0, 1}, {1, 0}, {1, -1}} {
		ctx.State = makeTestICO(t, 1, 2, rate[0], rate[1], 10, 20).State
		if _, err := a.Execute(ctx); err == nil || a.assetCache.resolved != nil {
			t.Fatalf("invalid live exchange rate %v", rate)
		}
	}
	for _, issuer := range []bool{true, false} {
		ctx = makeTestICO(t, 1, 2, 1, 1, 10, 20)
		if issuer {
			ctx.State.AddBalance(makeTestAddr(2), math.MaxInt64)
		} else {
			ctx.State.SetTRC10Balance(makeTestAddr(1), participateTokenID, math.MaxInt64)
		}
		if err := a.Validate(ctx); err != nil {
			t.Fatalf("premature overflow: %v", err)
		}
		if _, err := a.Execute(ctx); err == nil || ctx.State.GetBalance(makeTestAddr(1)) != 100_000_000 {
			t.Fatal("credit overflow was not atomic")
		}
	}
}

func TestLegacyAssetAuthorityAndZeroSupply(t *testing.T) {
	ctx := makeAssetIssueCtx(t, makeAssetIssueContract(1, "COIN", 1000))
	owner := makeTestAddr(1)
	if err := ctx.State.WriteAssetOwnerIndex(owner[:], 99); err != nil {
		t.Fatal(err)
	}
	if err := ctx.State.WriteAssetNameIndex([]byte("COIN"), 99); err != nil {
		t.Fatal(err)
	}
	if err := ctx.State.WriteAssetIssue(99, &contractpb.AssetIssueContract{Id: "99"}); err != nil {
		t.Fatal(err)
	}
	if err := (&AssetIssueActuator{}).Validate(ctx); err != nil {
		t.Fatalf("auxiliary index blocked issuance: %v", err)
	}
	if _, err := resolveTransferAssetID(ctx, []byte("COIN")); err == nil {
		t.Fatal("transfer trusted stale name index")
	}
	if _, err := resolveAsset(ctx, []byte("COIN")); err == nil {
		t.Fatal("participation trusted stale name index")
	}
	if _, err := exchangeTokenNameToID(ctx, []byte("COIN")); err == nil {
		t.Fatal("exchange trusted stale name index")
	}
	for _, id := range []string{"0", "-1"} {
		ctx.State.SetAssetIssued(owner, []byte("COIN"), id)
		if _, err := issuedAssetRef(ctx, ctx.State.GetAccount(owner)); err == nil {
			t.Fatalf("accepted issued ID %s", id)
		}
	}
	ctx = setupUnfreezeCtx(t, 1, 0, 1, 2*testDayMs)
	if _, err := (&UnfreezeAssetActuator{}).Execute(ctx); err != nil {
		t.Fatal(err)
	}
	if len(ctx.State.GetAccount(owner).Proto().GetFrozenSupply()) != 0 {
		t.Fatal("expired zero supply retained")
	}
}

type genesisLookup struct {
	BufferedKVStore
	hash common.Hash
}

func (g genesisLookup) BlockHashByNumber(n uint64) (common.Hash, bool) { return g.hash, n == 0 }

func TestFrozenGenesisAndWitnessFallback(t *testing.T) {
	for _, network := range []struct {
		hash common.Hash
		g    *params.Genesis
	}{
		{params.NileGenesisHash, params.DefaultNileGenesis()},
		{params.MainnetGenesisHash, params.DefaultMainnetGenesis()},
	} {
		ctx := setupContext(t, setupStateDB(t), nil)
		hot := ctx.DB
		ctx.DB = genesisLookup{hot, network.hash}
		if ctx.EffectiveGenesisHash() != network.hash {
			t.Fatal("missing frozen genesis")
		}
		guard := network.g.Witnesses[0].Address
		if ok, err := isGenesisWitnessStrict(ctx, guard); !ok || err != nil {
			t.Fatalf("missing default guard: %v", err)
		}
		rawdb.WriteGenesisWitnesses(hot, []rawdb.GenesisWitness{{Address: makeTestAddr(9)}})
		if ok, err := isGenesisWitnessStrict(ctx, guard); ok || err != nil {
			t.Fatalf("explicit witnesses did not override genesis: %v", err)
		}
	}
	ctx := setupContext(t, setupStateDB(t), nil)
	ctx.DB = genesisLookup{ctx.DB, params.NileGenesisHash}
	ctx.BlockNumber = 1_685_186
	ctx.Tx = makeTransferTx(1, 2, 1)
	ctx.Tx.Proto().Ret = []*corepb.Transaction_Result{{ContractRet: corepb.Transaction_Result_SUCCESS}}
	if isHistoricalNileShieldedProofCompatReplay(ctx) {
		t.Fatal("untrusted historical bypass")
	}
	ctx.TrustTransactionRet = true
	if !isHistoricalNileShieldedProofCompatReplay(ctx) {
		t.Fatal("missing historical replay gate")
	}
	ctx.BlockNumber = 1_685_976
	if isHistoricalNileShieldedProofCompatReplay(ctx) {
		t.Fatal("replay gate exceeded window")
	}
}

func TestVMChainReaderPreservesFrozenLookupAndRejectsWrites(t *testing.T) {
	ctx := setupContext(t, setupStateDB(t), nil)
	db := &vmChainReader{genesisLookup{ctx.DB, params.NileGenesisHash}}
	if err := db.Put([]byte("key"), []byte("value")); err == nil {
		t.Fatal("VM chain write allowed")
	}
	if err := db.Delete([]byte("key")); err == nil {
		t.Fatal("VM chain delete allowed")
	}
	hash, found, err := db.BlockHashByNumberStrict(0)
	if err != nil || !found || hash != params.NileGenesisHash {
		t.Fatalf("frozen lookup %x %v %v", hash, found, err)
	}
}
