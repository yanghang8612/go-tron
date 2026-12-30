package core

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/reward"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/txpool"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	"github.com/tronprotocol/go-tron/params"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"github.com/tronprotocol/go-tron/vm/tracers"
	"google.golang.org/protobuf/proto"
)

func TestTronBackend_ArchiveParity_AllTrackB2Endpoints(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain

	acct := testInsertAddr(101)
	w2 := testInsertAddr(102)
	w3 := testInsertAddr(103)
	voter := testInsertAddr(104)
	peerFrom1 := testInsertAddr(105)
	peerFrom2 := testInsertAddr(106)
	peerTo1 := testInsertAddr(107)
	peerTo2 := testInsertAddr(108)
	contractAddr := testInsertAddr(109)

	parent := bc.CurrentBlock().Hash()
	var block1, block2 *types.Block
	for n := int64(1); n <= 2; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         n,
					Timestamp:      n * 30_000,
					ParentHash:     parent.Bytes(),
					WitnessAddress: witness.Bytes(),
				},
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
		if n == 1 {
			block1 = blk
		} else {
			block2 = blk
		}
	}

	root := bc.StateRootAtBlock(0)
	commitBlock := func(blk *types.Block, setup func(*state.StateDB, *state.DynamicProperties)) {
		t.Helper()
		bc.buffer.BeginBlock(blk.Hash(), blk.Number())
		statedb, err := bc.openState(root)
		if err != nil {
			t.Fatalf("open state block %d: %v", blk.Number(), err)
		}
		statedb.SetDomainChangeSetWriter(bc.buffer, blk.Number(), blk.Hash())
		dp := state.LoadDynamicProperties(bc.buffer, statedb)
		setup(statedb, dp)
		if err := dp.FlushRooted(statedb); err != nil {
			t.Fatalf("FlushRooted block %d: %v", blk.Number(), err)
		}
		newRoot, err := commitArchiveFixture(t, bc, statedb)
		if err != nil {
			t.Fatalf("commit block %d: %v", blk.Number(), err)
		}
		if err := rawdb.WriteBlockStateRoot(bc.buffer, blk.Hash(), newRoot); err != nil {
			t.Fatalf("write block state root %d: %v", blk.Number(), err)
		}
		bc.buffer.CommitBlock()
		root = newRoot
	}

	vi := func(n int64) *big.Int {
		return new(big.Int).Mul(big.NewInt(n), reward.DecimalOfViReward)
	}
	initcode := []byte{0x60, 0x01, 0x60, 0x02}
	runtimeCode1 := []byte{0x60, 0x80, 0x60, 0x40, 0x52}

	orderID1 := []byte("order-track-b2-1")
	orderID2 := []byte("order-track-b2-2")
	sellTok := []byte("_")
	buyTok := []byte("1000001")
	pk := rawdb.PriceKey(100, 200)

	// Block 1: populate ALL Track B2 domains!
	commitBlock(block1, func(s *state.StateDB, dp *state.DynamicProperties) {
		dp.SetAllowSameTokenName(true)
		dp.SetTokenIdNum(1_000_004)
		dp.SetLatestExchangeNum(3)
		dp.SetLatestProposalNum(3)
		dp.Set("free_net_limit", 600)
		dp.Set("total_net_limit", 43_200_000_000)
		dp.SetTotalNetWeight(10_000)
		dp.SetTotalEnergyCurrentLimit(90_000_000_000)
		dp.SetTotalEnergyWeight(20_000)
		dp.SetTotalTronPowerWeight(5_000)
		dp.SetUnfreezeDelayDays(14)
		dp.SetAllowCancelAllUnfreezeV2(true)
		dp.SetAllowHardenResourceCalculation(true)
		dp.SetChangeDelegation(true)
		dp.SetCurrentCycleNumber(5)
		dp.SetNewRewardAlgorithmEffectiveCycle(3)
		dp.SetAllowOldRewardOpt(true)
		dp.SetDynamicEnergyThreshold(100_000)
		dp.SetDynamicEnergyIncreaseFactor(2_000)
		dp.SetDynamicEnergyMaxFactor(30_000)
		dp.SetMemoFeeHistory("0:0,100:1000000")
		dp.Set("energy_fee", 420)

		// Witnesses + pending vote deltas.
		for idx, wa := range []tcommon.Address{witness, w2, w3} {
			_ = s.SetWitnessCapsule(types.NewWitnessFromPB(&corepb.Witness{
				Address:   wa[:],
				VoteCount: int64((3 - idx) * 1000),
				Url:       "https://w" + string(rune('1'+idx)),
			}))
		}
		_ = s.WriteWitnessIndex([]tcommon.Address{witness, w2, w3})
		_ = s.WriteActiveWitnesses([]tcommon.Address{witness, w2})
		_ = s.WriteVotes(voter, &corepb.Votes{
			Address:  voter[:],
			OldVotes: []*corepb.Vote{{VoteAddress: w3[:], VoteCount: 100}},
			NewVotes: []*corepb.Vote{{VoteAddress: w2[:], VoteCount: 2500}},
		})

		// TRC-10 assets (including duplicate names and out-of-ID UTF-8 order).
		_ = s.WriteAssetIssue(1_000_001, &contractpb.AssetIssueContract{
			Id: "1000001", OwnerAddress: acct[:], Name: []byte("ZETA"),
			TotalSupply: 1_000, FreeAssetNetLimit: 500, PublicFreeAssetNetUsage: 120, PublicLatestFreeNetTime: 10,
		})
		_ = s.WriteAssetIssue(1_000_002, &contractpb.AssetIssueContract{
			Id: "1000002", OwnerAddress: w2[:], Name: []byte("ALPHA"),
			TotalSupply: 2_000, FreeAssetNetLimit: 750, PublicFreeAssetNetUsage: 80, PublicLatestFreeNetTime: 10,
		})
		_ = s.WriteAssetIssue(1_000_003, &contractpb.AssetIssueContract{
			Id: "1000003", OwnerAddress: w3[:], Name: []byte("DUP"), Order: 2,
			TotalSupply: 3_000, FreeAssetNetLimit: 100,
		})
		_ = s.WriteAssetIssue(1_000_004, &contractpb.AssetIssueContract{
			Id: "1000004", OwnerAddress: voter[:], Name: []byte("DUP"), Order: 1,
			TotalSupply: 4_000, FreeAssetNetLimit: 200,
		})

		// Proposals (IDs 1, 2, 3).
		for pid := int64(1); pid <= 3; pid++ {
			_ = s.WriteProposal(pid, &rawdb.Proposal{
				ID:             pid,
				Proposer:       witness,
				Parameters:     map[int64]int64{19: 100 * pid},
				ExpirationTime: 99_000 + pid,
				CreateTime:     10_000 + pid,
				State:          rawdb.ProposalStateApproved,
			})
		}
		_ = s.WriteProposalIndex([]int64{1, 2, 3})

		// Exchanges (V2 IDs 1, 2, 3).
		for eid := int64(1); eid <= 3; eid++ {
			_ = s.WriteExchangeV2(&corepb.Exchange{
				ExchangeId:         eid,
				CreatorAddress:     acct[:],
				FirstTokenId:       []byte("_"),
				FirstTokenBalance:  1_000 * eid,
				SecondTokenId:      []byte("1000001"),
				SecondTokenBalance: 2_000 * eid,
			})
		}

		// Account with ALL aux domains populated (including unused ones like
		// Permissions/UnfrozenV2/FrozenSupply plus used ones Votes/FrozenV2/Resource/AssetV2!).
		s.CreateAccount(acct, corepb.AccountType_Normal)
		s.AddBalance(acct, 50_000_000)
		s.AddAllowance(acct, 700)
		s.FreezeV1Bandwidth(acct, 2_000_000, 100_000)
		s.FreezeV1TronPower(acct, 3_000_000, 100_000)
		s.AddFreezeV2(acct, corepb.ResourceCode_BANDWIDTH, 4_000_000)
		s.AddFreezeV2(acct, corepb.ResourceCode_ENERGY, 5_000_000)
		s.AddFreezeV2(acct, corepb.ResourceCode_TRON_POWER, 6_000_000)
		s.AddUnfreezeV2(acct, corepb.ResourceCode_BANDWIDTH, 1_000_000, 200_000)
		s.SetNetUsage(acct, 150)
		s.SetFreeNetUsage(acct, 40)
		s.SetEnergyUsage(acct, 300)
		s.SetLatestConsumeTime(acct, 10)
		s.SetLatestConsumeFreeTime(acct, 10)
		s.SetLatestConsumeTimeForEnergy(acct, 10)
		s.SetVotes(acct, []*corepb.Vote{
			{VoteAddress: witness[:], VoteCount: 100},
			{VoteAddress: w2[:], VoteCount: 50},
		})
		s.SetTRC10Balance(acct, 1_000_001, 500)
		s.SetTRC10Balance(acct, 1_000_002, 300)
		s.SetFreeAssetNetUsageV2(acct, "1000001", 25)
		s.SetFreeAssetNetUsageV2(acct, "1000002", 15)
		s.SetLatestAssetOperationTimeV2(acct, "1000001", 10)
		s.SetLatestAssetOperationTimeV2(acct, "1000002", 10)
		s.SetPermissions(acct, &corepb.Permission{
			Type:           corepb.Permission_Owner,
			PermissionName: "owner",
			Threshold:      1,
			Keys:           []*corepb.Key{{Address: acct[:], Weight: 1}},
		}, nil, nil)

		// Reward V2 data spanning BOTH old segment [1, 3) AND VI segment [3, 5)!
		_ = s.WriteBeginCycle(acct[:], 1)
		_ = s.WriteCycleReward(1, witness[:], 1_000)
		_ = s.WriteCycleVote(1, witness[:], 100)
		_ = s.WriteCycleReward(2, witness[:], 2_000)
		_ = s.WriteCycleVote(2, witness[:], 100)
		_ = s.WriteCycleReward(1, w2[:], 500)
		_ = s.WriteCycleVote(1, w2[:], 50)
		_ = s.WriteWitnessVI(2, witness[:], vi(1))
		_ = s.WriteWitnessVI(4, witness[:], vi(5))
		_ = s.WriteWitnessVI(2, w2[:], vi(2))
		_ = s.WriteWitnessVI(4, w2[:], vi(4))

		// V2 bidirectional delegation index entries for acct.
		_ = s.WriteDrAccountIndexDelegate(true, acct[:], peerTo1[:], 200)
		_ = s.WriteDrAccountIndexDelegate(true, acct[:], peerTo2[:], 100)
		_ = s.WriteDrAccountIndexDelegate(true, peerFrom1[:], acct[:], 300)
		_ = s.WriteDrAccountIndexDelegate(true, peerFrom2[:], acct[:], 150)

		// SmartContract + runtime bytecode + dynamic-energy ContractState.
		s.CreateAccount(contractAddr, corepb.AccountType_Contract)
		s.SetContract(contractAddr, &contractpb.SmartContract{
			ContractAddress: contractAddr[:],
			Bytecode:        initcode,
			Name:            "ArchiveInfoContract",
		})
		s.SetCode(contractAddr, runtimeCode1)
		cs1 := types.NewContractState(4)
		cs1.AddEnergyUsage(150_000)
		cs1.SetEnergyFactor(4_000)
		_ = s.WriteContractState(contractAddr, cs1)

		// Market orders by account & pair.
		_ = s.WriteMarketOrder(orderID1, &corepb.MarketOrder{
			OrderId:           orderID1,
			OwnerAddress:      acct[:],
			SellTokenId:       sellTok,
			SellTokenQuantity: 100,
			BuyTokenId:        buyTok,
			BuyTokenQuantity:  200,
			Next:              orderID2,
		})
		_ = s.WriteMarketOrder(orderID2, &corepb.MarketOrder{
			OrderId:           orderID2,
			OwnerAddress:      acct[:],
			SellTokenId:       sellTok,
			SellTokenQuantity: 100,
			BuyTokenId:        buyTok,
			BuyTokenQuantity:  200,
		})
		_ = s.WriteMarketAccountOrder(acct[:], &corepb.MarketAccountOrder{
			OwnerAddress: acct[:],
			Orders:       [][]byte{orderID1, orderID2},
			Count:        2,
			TotalCount:   2,
		})
		_ = s.WriteMarketPriceList(sellTok, buyTok, &corepb.MarketPriceList{
			SellTokenId: sellTok,
			BuyTokenId:  buyTok,
			Prices:      []*corepb.MarketPrice{{SellTokenQuantity: 100, BuyTokenQuantity: 200}},
		})
		_ = s.WriteMarketOrderBook(sellTok, buyTok, pk, &corepb.MarketOrderIdList{
			Head: orderID1,
			Tail: orderID2,
		})
	})

	// Capture expected Block-1 snapshots while Block 1 is head (using live head paths!).
	// Temporarily align current block view? No — block2 is already currentBlock,
	// so compute exact expected values at block 1 BEFORE mutating in block 2!
	// Wait: block2 has not been mutated yet so block2's state root is not written yet;
	// let's read block 1 via At(1) AFTER block 2 mutates everything, and verify every value!

	// Block 2: mutate EVERY domain so block 1 != block 2!
	commitBlock(block2, func(s *state.StateDB, dp *state.DynamicProperties) {
		dp.SetCurrentCycleNumber(7)
		dp.SetMemoFeeHistory("0:0,100:1000000,200:2000000")
		dp.Set("energy_fee", 840)
		dp.SetTokenIdNum(1_000_005)
		dp.SetLatestExchangeNum(4)
		dp.SetLatestProposalNum(4)

		_ = s.WriteAssetIssue(1_000_005, &contractpb.AssetIssueContract{
			Id: "1000005", OwnerAddress: acct[:], Name: []byte("AAA_NEW"),
			TotalSupply: 5_000, FreeAssetNetLimit: 900,
		})
		_ = s.WriteProposal(4, &rawdb.Proposal{
			ID: 4, Proposer: w2, Parameters: map[int64]int64{19: 999},
			ExpirationTime: 120_000, CreateTime: 60_000, State: rawdb.ProposalStatePending,
		})
		_ = s.WriteProposalIndex([]int64{1, 2, 3, 4})
		_ = s.WriteExchangeV2(&corepb.Exchange{
			ExchangeId: 4, CreatorAddress: w2[:],
			FirstTokenId: []byte("_"), FirstTokenBalance: 9_000,
			SecondTokenId: []byte("1000002"), SecondTokenBalance: 8_000,
		})
		_ = s.WriteWitnessVI(6, witness[:], vi(10))
		_ = s.WriteWitnessVI(6, w2[:], vi(12))
		_ = s.WriteDrAccountIndexUnDelegate(true, acct[:], peerTo2[:])
		_ = s.WriteDrAccountIndexUnDelegate(true, peerFrom2[:], acct[:])

		cs2 := types.NewContractState(7)
		cs2.AddEnergyUsage(500_000)
		cs2.SetEnergyFactor(12_000)
		_ = s.WriteContractState(contractAddr, cs2)
	})

	ctx := context.Background()

	// 1. GetChainParametersAt / Context: EnergyFee was 420 at block 1, 840 at block 2.
	cp1, err := b.GetChainParametersAtContext(ctx, 1)
	if err != nil {
		t.Fatalf("GetChainParametersAtContext(1): %v", err)
	}
	cp1Legacy, err := b.GetChainParametersAt(1)
	if err != nil || !reflect.DeepEqual(cp1, cp1Legacy) {
		t.Fatalf("GetChainParametersAt(1) mismatch: err=%v", err)
	}
	cp2, err := b.GetChainParametersAtContext(ctx, 2)
	if err != nil {
		t.Fatalf("GetChainParametersAtContext(2): %v", err)
	}
	findParam := func(ps []tronapi.ChainParameter, key string) int64 {
		for _, p := range ps {
			if p.Key == key {
				return p.Value
			}
		}
		return -1
	}
	if got := findParam(cp1, "getEnergyFee"); got != 420 {
		t.Fatalf("block 1 getEnergyFee = %d, want 420", got)
	}
	if got := findParam(cp2, "getEnergyFee"); got != 840 {
		t.Fatalf("block 2 getEnergyFee = %d, want 840", got)
	}

	// 2. GetMemoFeePricesAt / Context.
	memo1, err := b.GetMemoFeePricesAtContext(ctx, 1)
	if err != nil || memo1 != "0:0,100:1000000" {
		t.Fatalf("GetMemoFeePricesAtContext(1) = (%q, %v), want 0:0,100:1000000", memo1, err)
	}
	memo2, err := b.GetMemoFeePricesAt(2)
	if err != nil || memo2 != "0:0,100:1000000,200:2000000" {
		t.Fatalf("GetMemoFeePricesAt(2) = (%q, %v), want updated schedule", memo2, err)
	}

	// 3. ListWitnessesAt & GetPaginatedNowWitnessListAt.
	ws1, err := b.ListWitnessesAtContext(ctx, 1)
	if err != nil || len(ws1) != 3 {
		t.Fatalf("ListWitnessesAtContext(1) = (%d, %v), want 3", len(ws1), err)
	}
	pageW, err := b.GetPaginatedNowWitnessListAtContext(ctx, 1, 0, 2)
	if err != nil || len(pageW) != 2 {
		t.Fatalf("GetPaginatedNowWitnessListAtContext(1) = (%d, %v), want 2", len(pageW), err)
	}
	// With pending delta +2500 on w2 (base 2000 -> 4500), w2 must rank #1 ahead of witness (3000)!
	if pageW[0].Address != hex.EncodeToString(w2[:]) || pageW[0].VoteCount != 4500 {
		t.Fatalf("top realtime witness = (%s, %d), want (%s, 4500)", pageW[0].Address, pageW[0].VoteCount, hex.EncodeToString(w2[:]))
	}

	// 4. Assets: GetAssetIssueListAt, GetAssetIssueListPaginatedAt (UTF-8 order), GetAssetIssueByNameAt (unique + dup).
	assets1, err := b.GetAssetIssueListAtContext(ctx, 1)
	if err != nil || len(assets1) != 4 {
		t.Fatalf("GetAssetIssueListAtContext(1) = (%d, %v), want 4", len(assets1), err)
	}
	pageA1, err := b.GetAssetIssueListPaginatedAtContext(ctx, 0, 2, 1)
	if err != nil || len(pageA1) != 2 {
		t.Fatalf("GetAssetIssueListPaginatedAtContext(1) = (%d, %v), want 2", len(pageA1), err)
	}
	if string(pageA1[0].GetName()) != "ALPHA" || string(pageA1[1].GetName()) != "DUP" || pageA1[1].GetOrder() != 2 {
		t.Fatalf("block 1 paginated assets = [%s(order=%d), %s(order=%d)], want [ALPHA, DUP(order=2)]",
			pageA1[0].GetName(), pageA1[0].GetOrder(), pageA1[1].GetName(), pageA1[1].GetOrder())
	}
	if pageA1[0].PublicFreeAssetNetUsage != 80 {
		t.Fatalf("block 1 ALPHA PublicFreeAssetNetUsage = %d, want 80", pageA1[0].PublicFreeAssetNetUsage)
	}
	pageA2, err := b.GetAssetIssueListPaginatedAtContext(ctx, 0, 1, 2)
	if err != nil || len(pageA2) != 1 || string(pageA2[0].GetName()) != "AAA_NEW" {
		t.Fatalf("block 2 paginated assets = (%+v, %v), want [AAA_NEW]", pageA2, err)
	}
	byNameUnique, err := b.GetAssetIssueByNameAtContext(ctx, []byte("ALPHA"), 1)
	if err != nil || byNameUnique == nil || byNameUnique.Id != "1000002" || byNameUnique.PublicFreeAssetNetUsage != 80 {
		t.Fatalf("GetAssetIssueByNameAtContext(ALPHA, 1) = (%+v, %v)", byNameUnique, err)
	}
	byNameDup, err := b.GetAssetIssueByNameAtContext(ctx, []byte("DUP"), 1)
	if !errors.Is(err, tronapi.ErrNonUniqueAsset) || byNameDup != nil {
		t.Fatalf("GetAssetIssueByNameAtContext(DUP, 1) = (%+v, %v), want (nil, ErrNonUniqueAsset)", byNameDup, err)
	}

	// 5. Proposals: full & paginated.
	props1, err := b.ListProposalsAtContext(ctx, 1)
	if err != nil || len(props1) != 3 {
		t.Fatalf("ListProposalsAtContext(1) = (%d, %v), want 3", len(props1), err)
	}
	propsPage, err := b.ListProposalsPaginatedAtContext(ctx, 1, 2, 1)
	if err != nil || len(propsPage) != 2 || propsPage[0].ProposalID != 2 || propsPage[1].ProposalID != 3 {
		t.Fatalf("ListProposalsPaginatedAtContext(1, 2, 1) = (%+v, %v), want IDs [2, 3]", propsPage, err)
	}

	// 6. Exchanges: full & paginated.
	ex1, err := b.ListExchangesAtContext(ctx, 1)
	if err != nil || len(ex1) != 3 {
		t.Fatalf("ListExchangesAtContext(1) = (%d, %v), want 3", len(ex1), err)
	}
	exPage, err := b.ListExchangesPaginatedAtContext(ctx, 1, 1, 1)
	if err != nil || len(exPage) != 1 || exPage[0].ExchangeId != 2 {
		t.Fatalf("ListExchangesPaginatedAtContext(1, 1, 1) = (%+v, %v), want ID [2]", exPage, err)
	}

	// 7. GetAccountAt, GetAccountResourceAt (verifying TronPowerUsage from AccountVotesAux + batched AssetNetLimit!), GetAccountNetAt.
	accAt1, err := b.GetAccountAtContext(ctx, acct, 1)
	if err != nil || accAt1 == nil || accAt1.Balance() != 50_000_000 {
		t.Fatalf("GetAccountAtContext(1) = (%+v, %v)", accAt1, err)
	}
	res1, err := b.GetAccountResourceAtContext(ctx, acct, 1)
	if err != nil || res1 == nil {
		t.Fatalf("GetAccountResourceAtContext(1) = (%+v, %v)", res1, err)
	}
	if res1.TronPowerUsed != 150 {
		t.Fatalf("GetAccountResourceAt(1).TronPowerUsed = %d, want 150 (100+50 votes)", res1.TronPowerUsed)
	}
	if res1.AssetNetLimit["1000001"] != 500 || res1.AssetNetLimit["1000002"] != 750 {
		t.Fatalf("GetAccountResourceAt(1).AssetNetLimit = %+v, want {1000001:500, 1000002:750}", res1.AssetNetLimit)
	}
	if res1.AssetNetUsed["1000001"] != 25 || res1.AssetNetUsed["1000002"] != 15 {
		t.Fatalf("GetAccountResourceAt(1).AssetNetUsed = %+v, want {1000001:25, 1000002:15}", res1.AssetNetUsed)
	}
	net1, err := b.GetAccountNetAtContext(ctx, acct, 1)
	if err != nil || net1 == nil {
		t.Fatalf("GetAccountNetAtContext(1) = (%+v, %v)", net1, err)
	}
	if net1.FreeNetLimit != res1.FreeNetLimit || net1.NetLimit != res1.NetLimit || net1.NetUsed != res1.NetUsed || net1.FreeNetUsed != res1.FreeNetUsed {
		t.Fatalf("GetAccountNetAt(1) = %+v disagrees with GetAccountResourceAt(1) = %+v", net1, res1)
	}
	if net1.AssetNetLimit["1000001"] != 500 || net1.AssetNetLimit["1000002"] != 750 {
		t.Fatalf("GetAccountNetAt(1).AssetNetLimit = %+v, want {1000001:500, 1000002:750}", net1.AssetNetLimit)
	}

	// 8. GetRewardAt: old segment [1,3) + VI segment [3,5)!
	// Old segment:
	//   witness (100 votes): c1=1000/100=10, c2=2000/100=20 -> sum=30 * 100 = 3000
	//   w2 (50 votes):       c1=500/50=10                   -> sum=10 * 50  = 500
	// VI segment [3,5):
	//   witness (100 votes): (VI(4)-VI(2)) = 4 -> 400
	//   w2 (50 votes):       (VI(4)-VI(2)) = 2 -> 100
	// Allowance = 700 -> total = 700 + 3000 + 500 + 400 + 100 = 4700!
	rew1, err := b.GetRewardAtContext(ctx, acct, 1)
	if err != nil {
		t.Fatalf("GetRewardAtContext(1): %v", err)
	}
	if rew1.Reward != 4700 {
		t.Fatalf("GetRewardAtContext(1) = %d, want 4700", rew1.Reward)
	}

	// 9. GetDelegatedResourceAccountIndexV2At (concurrent fromDir & toDir scans + -race stress!).
	wantFrom1 := []string{hex.EncodeToString(peerFrom2[:]), hex.EncodeToString(peerFrom1[:])} // ts 150 < 300
	wantTo1 := []string{hex.EncodeToString(peerTo2[:]), hex.EncodeToString(peerTo1[:])}       // ts 100 < 200
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			idx1, err := b.GetDelegatedResourceAccountIndexV2AtContext(ctx, acct, 1)
			if err != nil {
				t.Errorf("concurrent GetDelegatedResourceAccountIndexV2AtContext(1): %v", err)
				return
			}
			if !reflect.DeepEqual(idx1.FromAccounts, wantFrom1) || !reflect.DeepEqual(idx1.ToAccounts, wantTo1) {
				t.Errorf("block 1 delegation index = (from=%v, to=%v), want (from=%v, to=%v)",
					idx1.FromAccounts, idx1.ToAccounts, wantFrom1, wantTo1)
			}
		}()
	}
	wg.Wait()
	idx2, err := b.GetDelegatedResourceAccountIndexV2At(acct, 2)
	if err != nil {
		t.Fatalf("GetDelegatedResourceAccountIndexV2At(2): %v", err)
	}
	if !reflect.DeepEqual(idx2.FromAccounts, []string{hex.EncodeToString(peerFrom1[:])}) ||
		!reflect.DeepEqual(idx2.ToAccounts, []string{hex.EncodeToString(peerTo1[:])}) {
		t.Fatalf("block 2 delegation index = %+v", idx2)
	}

	// 10. GetContractInfoAt: runtime code + dynamic-energy catchup at block 1 vs block 2 + absent contract.
	ci1, err := b.GetContractInfoAtContext(ctx, contractAddr, 1)
	if err != nil {
		t.Fatalf("GetContractInfoAtContext(1): %v", err)
	}
	if !bytes.Equal(ci1.Runtimecode, runtimeCode1) {
		t.Fatalf("GetContractInfoAt(1).Runtimecode = %x, want %x", ci1.Runtimecode, runtimeCode1)
	}
	if ci1.SmartContract.GetName() != "ArchiveInfoContract" {
		t.Fatalf("GetContractInfoAt(1).Name = %q, want ArchiveInfoContract", ci1.SmartContract.GetName())
	}
	// Block 1 has current_cycle=5, stored cs1 had UpdateCycle=4, Usage=150_000 (> threshold 100_000), Factor=4_000 ->
	// CatchUpToCycle catches up 1 cycle (4 -> 5): usage resets to 0, UpdateCycle becomes 5, factor increases!
	wantCS1 := types.NewContractState(4)
	wantCS1.AddEnergyUsage(150_000)
	wantCS1.SetEnergyFactor(4_000)
	wantCS1.CatchUpToCycle(5, 100_000, 2_000, 30_000, false)
	if !proto.Equal(ci1.ContractState, wantCS1.Proto()) {
		t.Fatalf("GetContractInfoAt(1).ContractState = %+v, want %+v", ci1.ContractState, wantCS1.Proto())
	}
	ci2, err := b.GetContractInfoAt(contractAddr, 2)
	if err != nil {
		t.Fatalf("GetContractInfoAt(2): %v", err)
	}
	if ci2.ContractState.GetEnergyUsage() != 500_000 || ci2.ContractState.GetEnergyFactor() != 12_000 || ci2.ContractState.GetUpdateCycle() != 7 {
		t.Fatalf("GetContractInfoAt(2).ContractState = %+v, want usage=500000 factor=12000 cycle=7", ci2.ContractState)
	}
	if _, err := b.GetContractInfoAt(testInsertAddr(250), 1); err == nil || err.Error() != "contract not found" {
		t.Fatalf("absent GetContractInfoAt err = %v, want 'contract not found'", err)
	}

	// 11. Market orders by account and by pair.
	acctOrders, err := b.GetMarketOrdersByAccountAt(acct, 1)
	if err != nil || len(acctOrders) != 2 || !bytes.Equal(acctOrders[0].OrderId, orderID1) || !bytes.Equal(acctOrders[1].OrderId, orderID2) {
		t.Fatalf("GetMarketOrdersByAccountAt(1) = (%+v, %v)", acctOrders, err)
	}
	pairOrders, err := b.GetMarketOrderListByPairAt(sellTok, buyTok, 1)
	if err != nil || len(pairOrders) != 2 || !bytes.Equal(pairOrders[0].OrderId, orderID1) || !bytes.Equal(pairOrders[1].OrderId, orderID2) {
		t.Fatalf("GetMarketOrderListByPairAt(1) = (%+v, %v)", pairOrders, err)
	}
}

func TestTronBackend_ArchiveContextCancellation_All17Methods(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	blk1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3_000,
				ParentHash:     bc.CurrentBlock().Hash().Bytes(),
				WitnessAddress: witness.Bytes(),
			},
		},
	})
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name string
		fn   func() error
	}{
		{"GetAccountAtContext", func() error { _, err := b.GetAccountAtContext(canceled, witness, 1); return err }},
		{"GetAccountResourceAtContext", func() error { _, err := b.GetAccountResourceAtContext(canceled, witness, 1); return err }},
		{"GetAccountNetAtContext", func() error {
			var _ *apipb.AccountNetMessage
			_, err := b.GetAccountNetAtContext(canceled, witness, 1)
			return err
		}},
		{"GetRewardAtContext", func() error { _, err := b.GetRewardAtContext(canceled, witness, 1); return err }},
		{"GetDelegatedResourceAccountIndexV2AtContext", func() error {
			_, err := b.GetDelegatedResourceAccountIndexV2AtContext(canceled, witness, 1)
			return err
		}},
		{"GetChainParametersAtContext", func() error { _, err := b.GetChainParametersAtContext(canceled, 1); return err }},
		{"ListWitnessesAtContext", func() error { _, err := b.ListWitnessesAtContext(canceled, 1); return err }},
		{"GetPaginatedNowWitnessListAtContext", func() error { _, err := b.GetPaginatedNowWitnessListAtContext(canceled, 1, 0, 10); return err }},
		{"GetAssetIssueListAtContext", func() error { _, err := b.GetAssetIssueListAtContext(canceled, 1); return err }},
		{"GetAssetIssueListPaginatedAtContext", func() error { _, err := b.GetAssetIssueListPaginatedAtContext(canceled, 0, 10, 1); return err }},
		{"GetAssetIssueByNameAtContext", func() error { _, err := b.GetAssetIssueByNameAtContext(canceled, []byte("TOK"), 1); return err }},
		{"ListProposalsAtContext", func() error { _, err := b.ListProposalsAtContext(canceled, 1); return err }},
		{"ListProposalsPaginatedAtContext", func() error { _, err := b.ListProposalsPaginatedAtContext(canceled, 0, 10, 1); return err }},
		{"ListExchangesAtContext", func() error { _, err := b.ListExchangesAtContext(canceled, 1); return err }},
		{"ListExchangesPaginatedAtContext", func() error { _, err := b.ListExchangesPaginatedAtContext(canceled, 0, 10, 1); return err }},
		{"GetContractInfoAtContext", func() error { _, err := b.GetContractInfoAtContext(canceled, witness, 1); return err }},
		{"GetMemoFeePricesAtContext", func() error { _, err := b.GetMemoFeePricesAtContext(canceled, 1); return err }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.fn(); !errors.Is(err, context.Canceled) {
				t.Fatalf("%s(canceled) = %v, want context.Canceled", tc.name, err)
			}
		})
	}
}

func TestTronBackend_DelegationIndexV2ConcurrentSiblingErrorCancel(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	acct := testInsertAddr(120)
	peer := testInsertAddr(121)

	parent := bc.CurrentBlock().Hash()
	var block1, block2 *types.Block
	for n := int64(1); n <= 2; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         n,
					Timestamp:      n * 3_000,
					ParentHash:     parent.Bytes(),
					WitnessAddress: witness.Bytes(),
				},
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
		if n == 1 {
			block1 = blk
		} else {
			block2 = blk
		}
	}

	root := bc.StateRootAtBlock(0)
	bc.buffer.BeginBlock(block1.Hash(), 1)
	sdb, err := bc.openState(root)
	if err != nil {
		t.Fatal(err)
	}
	sdb.SetDomainChangeSetWriter(bc.buffer, 1, block1.Hash())
	_ = sdb.WriteDrAccountIndexDelegate(true, acct[:], peer[:], 100)
	// Inject corrupt V2To row so goroutine 2 returns a decode error and cancels sibling goroutine 1!
	if err := sdb.SystemKVPut(kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2To, acct[:], peer[:]), []byte{0xff, 0xff}); err != nil {
		t.Fatal(err)
	}
	newRoot, err := commitArchiveFixture(t, bc, sdb)
	if err != nil {
		t.Fatal(err)
	}
	_ = rawdb.WriteBlockStateRoot(bc.buffer, block1.Hash(), newRoot)
	bc.buffer.CommitBlock()
	_ = block2

	_, err = b.GetDelegatedResourceAccountIndexV2AtContext(context.Background(), acct, 1)
	if err == nil {
		t.Fatal("expected decode error from corrupt V2To entry, got nil")
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("sibling decode error must not be masked by context.Canceled: %v", err)
	}
}

func TestTronBackend_TraceTransactionAsOfJump_SolidifiedDPCacheAndParity(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	owner := testProcessorAddr(1)
	counterAddr := testProcessorAddr(0x88)
	witness := testProcessorAddr(0xF0)

	witness2 := testProcessorAddr(0xF1)
	genesis := &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: owner, Balance: 100_000_000_000},
			{Address: witness, Balance: 1_000_000},
			{Address: witness2, Balance: 1_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witness, URL: "https://w1", VoteCount: 1000},
			{Address: witness2, URL: "https://w2", VoteCount: 1000},
		},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
			"witness_pay_per_block":       16_000_000,
			"next_maintenance_time":       1<<62 - 1,
		},
	}
	_, genesisHash, err := SetupGenesisBlock(diskdb, genesis)
	if err != nil {
		t.Fatal(err)
	}
	root := rawdb.ReadGenesisStateRoot(diskdb)
	statedb, err := state.New(root, sdb)
	if err != nil {
		t.Fatal(err)
	}
	statedb.CreateAccount(counterAddr, corepb.AccountType_Contract)
	statedb.SetContract(counterAddr, &contractpb.SmartContract{
		OriginAddress:   owner.Bytes(),
		ContractAddress: counterAddr.Bytes(),
	})
	counterCode := []byte{
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD),
		byte(vm.PUSH1), 0x01, byte(vm.ADD),
		byte(vm.DUP1),
		byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	statedb.SetCode(counterAddr, counterCode)
	newRoot, err := commitGenesisFixture(t, diskdb, statedb)
	if err != nil {
		t.Fatal(err)
	}
	rawdb.WriteGenesisStateRoot(diskdb, newRoot)
	rawdb.WriteBlockStateRoot(diskdb, genesisHash, newRoot)

	bc, err := NewBlockChain(diskdb, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })

	// Block 1 (parent block for block 2) and Block 2 (3 dependent txs) and Block 3 (head).
	pool1 := txpool.New()
	tx0 := makeTestTriggerTx(1, counterAddr, []byte{0x01})
	tx0.Proto().RawData.Timestamp = 1
	tx0.Proto().RawData.FeeLimit = 100_000_000
	if err := pool1.Add(tx0); err != nil {
		t.Fatal(err)
	}
	res1, err := BuildBlock(bc, pool1, witness, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(res1.Block); err != nil {
		t.Fatal(err)
	}

	pool2 := txpool.New()
	for i := 0; i < 3; i++ {
		tx := makeTestTriggerTx(1, counterAddr, []byte{byte(i + 10)})
		tx.Proto().RawData.Timestamp = int64(10 + i)
		tx.Proto().RawData.FeeLimit = 100_000_000
		if err := pool2.Add(tx); err != nil {
			t.Fatal(err)
		}
	}
	res2, err := BuildBlock(bc, pool2, witness, 6000)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Block.Transactions()) != 3 {
		t.Fatalf("block 2 tx count = %d, want 3", len(res2.Block.Transactions()))
	}
	if err := bc.InsertBlock(res2.Block); err != nil {
		t.Fatal(err)
	}

	res3, err := BuildBlock(bc, txpool.New(), witness, 9000)
	if err != nil {
		t.Fatal(err)
	}
	if err := bc.InsertBlock(res3.Block); err != nil {
		t.Fatal(err)
	}

	// Mark block 1 solidified so parentNum=1 qualifies for solidifiedFullDP caching.
	bc.dynPropsCacheMu.Lock()
	if bc.dynPropsCache != nil {
		bc.dynPropsCache.SetLatestSolidifiedBlockNum(1)
	}
	bc.dynPropsCacheMu.Unlock()

	b := &TronBackend{chain: bc}
	tx2 := res2.Block.Transactions()[2]
	tx2Hash := types.CanonicalJavaTransactionHash(tx2)

	// First trace: populates solidifiedFullDP for parent block 1 and runs AsOf jump.
	hitsBefore := traceTxAsOfJumpHitsCounter.Snapshot().Count()
	traceA, err := b.TraceTransactionContext(context.Background(), tx2Hash, &tracers.TraceConfig{})
	if err != nil {
		t.Fatalf("first TraceTransactionContext: %v", err)
	}
	if gotHits := traceTxAsOfJumpHitsCounter.Snapshot().Count(); gotHits <= hitsBefore {
		t.Fatalf("expected tryTraceTransactionAsOfTxNum jump hit: before=%d after=%d", hitsBefore, gotHits)
	}
	if _, cached := b.solidifiedFullDP.get(1, res1.Block.Hash()); !cached {
		t.Fatal("expected solidifiedFullDP cache to populate for solidified parent block 1")
	}

	// Second trace: reuses solidifiedFullDP cache and must return byte-identical JSON trace!
	traceB, err := b.TraceTransactionContext(context.Background(), tx2Hash, &tracers.TraceConfig{})
	if err != nil {
		t.Fatalf("second TraceTransactionContext: %v", err)
	}
	rawA, _ := json.Marshal(traceA)
	rawB, _ := json.Marshal(traceB)
	if !bytes.Equal(rawA, rawB) {
		t.Fatalf("cached trace mismatch:\nA=%s\nB=%s", rawA, rawB)
	}

	// Differential parity against full block trace (`TraceBlockContext` also exercises solidifiedFullDP).
	blockTraces, err := b.TraceBlockContext(context.Background(), res2.Block, &tracers.TraceConfig{})
	if err != nil {
		t.Fatalf("TraceBlockContext: %v", err)
	}
	if len(blockTraces) != 3 {
		t.Fatalf("TraceBlockContext len = %d, want 3", len(blockTraces))
	}
	rawBlockTx2, _ := json.Marshal(blockTraces[2].Result)
	if !bytes.Equal(rawA, rawBlockTx2) {
		t.Fatalf("AsOf jump trace disagrees with full TraceBlock:\njump=%s\nfull=%s", rawA, rawBlockTx2)
	}

	// resetArchiveCaches clears solidifiedFullDP.
	b.resetArchiveCaches()
	if _, cached := b.solidifiedFullDP.get(1, res1.Block.Hash()); cached {
		t.Fatal("expected resetArchiveCaches to clear solidifiedFullDP")
	}

	// Canceled context aborts cleanly.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.TraceTransactionContext(canceled, tx2Hash, &tracers.TraceConfig{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled TraceTransactionContext err = %v, want context.Canceled", err)
	}
}

type stubTimestampEventLogReader struct {
	timestamps map[uint64]struct {
		hash tcommon.Hash
		tsMs int64
	}
}

func (s *stubTimestampEventLogReader) EventLogRangeCovered(uint64, uint64) (bool, error) {
	return true, nil
}

func (s *stubTimestampEventLogReader) IterateEventLogs(uint64, uint64, rawdb.EventLogFilter, func(rawdb.EventLog) (bool, error)) error {
	return nil
}

func (s *stubTimestampEventLogReader) LookupEventLogBlockTimestampMs(blockNum uint64, blockHash tcommon.Hash) (int64, bool) {
	e, ok := s.timestamps[blockNum]
	if !ok || e.hash != blockHash {
		return 0, false
	}
	return e.tsMs, true
}

func TestTronBackend_ColdEventLogTimestampCacheSkipsDoubleBlockRead(t *testing.T) {
	chainDB := rawdb.NewChainDB(ethrawdb.NewMemoryDatabase(), rawdb.NoopAncient{})
	blockHash := tcommon.Hash{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
	// Note: block 42 is intentionally absent from chainDB/ancient so any
	// fallback ReadBlockRawStrict would fail with "block not found".
	chainDB.SetEventLogReader(&stubTimestampEventLogReader{
		timestamps: map[uint64]struct {
			hash tcommon.Hash
			tsMs int64
		}{
			42: {hash: blockHash, tsMs: 1700000123000},
		},
	})
	memo := &coldEventLogHexMemo{db: chainDB, ctx: context.Background()}

	got, err := memo.resolveBlockTimestampHexStrict(context.Background(), 42, blockHash)
	if err != nil {
		t.Fatalf("resolveBlockTimestampHexStrict cache hit: %v", err)
	}
	if want := formatBlockTimestampHex(1700000123000); got != want {
		t.Fatalf("timestamp hex = %q, want %q", got, want)
	}
	// Mismatched hash must miss cache and fail closed on missing block.
	if _, err := memo.resolveBlockTimestampHexStrict(context.Background(), 42, tcommon.Hash{0x99}); err == nil {
		t.Fatal("expected cache miss + block-not-found error on mismatched blockHash")
	}
	// Zero blockHash must fail closed immediately.
	if _, err := memo.resolveBlockTimestampHexStrict(context.Background(), 42, tcommon.Hash{}); err == nil || !strings.Contains(err.Error(), "missing block hash") {
		t.Fatalf("zero blockHash err = %v, want missing block hash", err)
	}
}

func TestTronBackend_TrackB2_GetAccountNetAt_DifferentialParityFullDP(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	acctV1 := testInsertAddr(141)
	acctV2 := testInsertAddr(142)
	delegator := testInsertAddr(143)

	parent := bc.CurrentBlock().Hash()
	var block1, block2, block3 *types.Block
	timestamps := []int64{0, 60_000, 120_000, 180_000}
	for n := int64(1); n <= 3; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         n,
					Timestamp:      timestamps[n],
					ParentHash:     parent.Bytes(),
					WitnessAddress: witness.Bytes(),
				},
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		parent = blk.Hash()
		switch n {
		case 1:
			block1 = blk
		case 2:
			block2 = blk
		case 3:
			block3 = blk
		}
	}

	root := bc.StateRootAtBlock(0)
	commitBlock := func(blk *types.Block, setup func(*state.StateDB, *state.DynamicProperties)) {
		t.Helper()
		bc.buffer.BeginBlock(blk.Hash(), blk.Number())
		sdb, err := bc.openState(root)
		if err != nil {
			t.Fatal(err)
		}
		sdb.SetDomainChangeSetWriter(bc.buffer, blk.Number(), blk.Hash())
		dp := state.LoadDynamicProperties(bc.buffer, sdb)
		setup(sdb, dp)
		if err := dp.FlushRooted(sdb); err != nil {
			t.Fatal(err)
		}
		newRoot, err := commitArchiveFixture(t, bc, sdb)
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteBlockStateRoot(bc.buffer, blk.Hash(), newRoot); err != nil {
			t.Fatal(err)
		}
		bc.buffer.CommitBlock()
		root = newRoot
	}

	// Block 1: Pre-Stake-2.0 / Pre-AllowSameTokenName regime (V1 freeze + V1 asset net + decay).
	commitBlock(block1, func(s *state.StateDB, dp *state.DynamicProperties) {
		dp.Set("free_net_limit", 1500)
		dp.Set("total_net_limit", 43_200_000_000)
		dp.SetTotalNetWeight(12_345)
		dp.SetUnfreezeDelayDays(0)
		dp.SetAllowHardenResourceCalculation(false)
		dp.SetAllowCancelAllUnfreezeV2(false)
		dp.SetAllowSameTokenName(false)
		// Perturb unrelated DP keys to prove none affect GetAccountNetAt.
		dp.Set("allow_new_resource_model", 1)
		dp.SetTotalEnergyWeight(99_999)
		dp.SetTotalEnergyCurrentLimit(77_777_777)
		dp.SetTotalTronPowerWeight(55_555)
		dp.Set("energy_fee", 999)

		_ = s.WriteAssetIssueByName([]byte("LEGACYTOK"), &contractpb.AssetIssueContract{
			Id: "1000001", OwnerAddress: witness[:], Name: []byte("LEGACYTOK"),
			TotalSupply: 10_000, FreeAssetNetLimit: 650,
		})
		s.CreateAccount(delegator, corepb.AccountType_Normal)
		s.CreateAccount(acctV1, corepb.AccountType_Normal)
		s.FreezeV1Bandwidth(acctV1, 5_000_000, 500_000)
		s.FreezeV1DelegatedBandwidth(delegator, acctV1, 3_000_000)
		s.SetNetUsage(acctV1, 420)
		s.SetFreeNetUsage(acctV1, 180)
		s.SetLatestConsumeTime(acctV1, 5)
		s.SetLatestConsumeFreeTime(acctV1, 8)
		s.SetTRC10BalanceByName(acctV1, []byte("LEGACYTOK"), 200)
		s.SetFreeAssetNetUsage(acctV1, "LEGACYTOK", 90)
		s.SetLatestAssetOperationTime(acctV1, "LEGACYTOK", 7)
	})

	// Block 2: Post-Stake-2.0 / AllowSameTokenName + hardened resource + cancelAllV2 + custom window.
	commitBlock(block2, func(s *state.StateDB, dp *state.DynamicProperties) {
		dp.Set("free_net_limit", 600)
		dp.Set("total_net_limit", 50_000_000_000)
		dp.SetTotalNetWeight(25_000)
		dp.SetUnfreezeDelayDays(14)
		dp.SetAllowHardenResourceCalculation(true)
		dp.SetAllowCancelAllUnfreezeV2(true)
		dp.SetAllowSameTokenName(true)
		dp.Set("allow_new_resource_model", 1)
		dp.SetTotalEnergyWeight(88_888)
		dp.SetTotalEnergyCurrentLimit(66_666_666)
		dp.SetTotalTronPowerWeight(44_444)

		_ = s.WriteAssetIssue(1_000_002, &contractpb.AssetIssueContract{
			Id: "1000002", OwnerAddress: witness[:], Name: []byte("V2TOK"),
			TotalSupply: 20_000, FreeAssetNetLimit: 820,
		})
		s.CreateAccount(acctV2, corepb.AccountType_Normal)
		s.FreezeV1Bandwidth(acctV2, 2_000_000, 500_000)
		s.AddFreezeV2(acctV2, corepb.ResourceCode_BANDWIDTH, 7_500_000)
		s.SetNetUsage(acctV2, 910)
		s.SetFreeNetUsage(acctV2, 230)
		s.SetLatestConsumeTime(acctV2, 12)
		s.SetLatestConsumeFreeTime(acctV2, 15)
		s.SetNetWindow(acctV2, 14_400, true)
		s.SetTRC10Balance(acctV2, 1_000_002, 500)
		s.SetFreeAssetNetUsageV2(acctV2, "1000002", 145)
		s.SetLatestAssetOperationTimeV2(acctV2, "1000002", 14)
	})

	// Block 3: advance head past blocks 1 & 2 so both are reconstructed from history.
	commitBlock(block3, func(s *state.StateDB, dp *state.DynamicProperties) {
		dp.SetTotalNetWeight(99_999)
		s.SetNetUsage(acctV1, 0)
		s.SetNetUsage(acctV2, 0)
	})

	assertFullDPParity := func(name string, addr tcommon.Address, blockNum uint64) {
		t.Helper()
		got, err := b.GetAccountNetAtContext(context.Background(), addr, blockNum)
		if err != nil {
			t.Fatalf("%s GetAccountNetAtContext(%d): %v", name, blockNum, err)
		}
		session, err := b.archiveStateAt(blockNum)
		if err != nil {
			t.Fatalf("%s archiveStateAt(%d): %v", name, blockNum, err)
		}
		defer session.Close()
		fullAcc, err := b.readHistoricalAccountAt(session, addr, blockNum)
		if err != nil {
			t.Fatalf("%s readHistoricalAccountAt(%d): %v", name, blockNum, err)
		}
		fullDP, err := b.dynamicPropertiesAtKeys(session.reader, blockNum, state.NewDynamicProperties().Keys())
		if err != nil {
			t.Fatalf("%s full dynamicPropertiesAtKeys(%d): %v", name, blockNum, err)
		}
		blk, err := session.blockHeaderByNumber(b, blockNum)
		if err != nil {
			t.Fatalf("%s blockHeaderByNumber(%d): %v", name, blockNum, err)
		}
		nowSlot, hasSlot := b.accountResourceNowSlot(blk)
		used, limit, err := computeAccountAssetNet(fullAcc, nowSlot, hasSlot, fullDP, func(k string, v2 bool) (int64, error) {
			return lookupAssetFreeNetLimitAt(session.reader, blockNum, k, v2)
		})
		if err != nil {
			t.Fatalf("%s computeAccountAssetNet(%d): %v", name, blockNum, err)
		}
		want := accountNetFromAccountAtSlot(fullAcc, nowSlot, hasSlot, fullDP, used, limit)
		if !proto.Equal(got, want) {
			t.Fatalf("%s GetAccountNetAt parity mismatch:\ngot:  %+v\nwant: %+v", name, got, want)
		}
	}

	assertFullDPParity("V1-pre-Stake2.0", acctV1, 1)
	assertFullDPParity("V2-post-Stake2.0", acctV2, 2)
}

func TestTronBackend_TrackB2_ExpectedBlockHashPinnedAndJavaCanonicalParity(t *testing.T) {
	const (
		ncHdrHex       = "0a093805f80101f0018200"
		wantCanonBlkID = "0000000000000005767e6585c9f4bc432c5e33fcf4e454cb385bbc3dc4da25b3"
	)

	mem := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(mem)
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	owner := testProcessorAddr(1)
	witness := testProcessorAddr(2)
	contractAddr := testProcessorAddr(0x89)

	_, genesisHash, err := SetupGenesisBlock(mem, &params.Genesis{
		Config:    cfg,
		Timestamp: 0,
		Accounts:  []params.GenesisAccount{{Address: owner, Balance: 100_000_000}},
		Witnesses: []params.GenesisWitness{{Address: witness, VoteCount: 100}},
		DynamicProperties: map[string]int64{
			"allow_creation_of_contracts": 1,
		},
	})
	if err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	root0 := rawdb.ReadGenesisStateRoot(mem)
	st0, err := state.New(root0, sdb)
	if err != nil {
		t.Fatal(err)
	}
	st0.CreateAccount(contractAddr, corepb.AccountType_Contract)
	st0.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:   owner[:],
		ContractAddress: contractAddr[:],
	})
	// PUSH1 0x2a PUSH1 0x00 MSTORE PUSH1 0x20 PUSH1 0x00 RETURN (returns 42)
	st0.SetCode(contractAddr, []byte{0x60, 0x2a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3})
	root0, err = commitGenesisFixture(t, mem, st0)
	if err != nil {
		t.Fatal(err)
	}
	rawdb.WriteGenesisStateRoot(mem, root0)
	rawdb.WriteBlockStateRoot(mem, genesisHash, root0)

	bc, err := NewBlockChain(mem, sdb, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bc.Close() })

	var blocks [6]*types.Block
	for n := int64(1); n <= 5; n++ {
		blk := makeSignedBlockForAuditTest(t, n, n*3000, bc.CurrentBlock().Hash(), witness)
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("InsertBlock(%d): %v", n, err)
		}
		blocks[n] = blk
	}
	ncHdrBytes, _ := hex.DecodeString(ncHdrHex)
	var ncHdr corepb.BlockHeader
	if err := proto.Unmarshal(ncHdrBytes, &ncHdr); err != nil {
		t.Fatalf("unmarshal ncHdr: %v", err)
	}
	ncBlock := types.NewBlockFromPB(&corepb.Block{BlockHeader: &ncHdr})
	canonBlkHash := tcommon.HexToHash(wantCanonBlkID)
	if types.CanonicalJavaBlockHash(ncBlock) != canonBlkHash {
		t.Fatalf("CanonicalJavaBlockHash = %x, want %s", types.CanonicalJavaBlockHash(ncBlock), wantCanonBlkID)
	}
	if ncBlock.Hash() == canonBlkHash {
		t.Fatal("expected distinct Go vs Java canonical block hash")
	}
	root5 := bc.StateRootAtBlock(5)
	if root5 == (tcommon.Hash{}) {
		t.Fatal("expected non-zero state root for block 5 before nonminimal replacement")
	}
	if err := rawdb.WriteBlock(mem, ncBlock); err != nil {
		t.Fatalf("WriteBlock(ncBlock): %v", err)
	}
	if err := rawdb.WriteBlockStateRoot(mem, ncBlock.Hash(), root5); err != nil {
		t.Fatalf("WriteBlockStateRoot(ncBlock): %v", err)
	}
	blk6 := makeSignedBlockForAuditTest(t, 6, 6*3000, bc.CurrentBlock().Hash(), witness)
	if err := bc.InsertBlock(blk6); err != nil {
		t.Fatalf("InsertBlock(6): %v", err)
	}

	b := NewTronBackend(bc, nil)
	wrongHash := tcommon.Hash{0xde, 0xad, 0xbe, 0xef}

	// (a) Wrong expected blockHash FAILS CLOSED before execution on TraceCallContext,
	// TraceCallMultiContext, archiveStateAt, and nil-blockNumber head TraceCallContext!
	blkNum3 := uint64(3)
	badCtx3 := jsonrpc.WithExpectedBlockHash(context.Background(), blkNum3, wrongHash)
	if _, err := b.TraceCallContext(badCtx3, &owner, &contractAddr, nil, 0, &blkNum3, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("TraceCallContext(wrongHash) err = %v, want hash mismatch", err)
	}
	if _, _, _, err := b.TraceCallMultiContext(badCtx3, &owner, &contractAddr, nil, 0, &blkNum3, true, false, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("TraceCallMultiContext(wrongHash) err = %v, want hash mismatch", err)
	}
	if sess, err := b.archiveStateAt(blkNum3, badCtx3); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		if sess != nil {
			sess.Close()
		}
		t.Fatalf("archiveStateAt(wrongHash) err = %v, want hash mismatch", err)
	}
	badHeadCtx := jsonrpc.WithExpectedBlockHash(context.Background(), 6, wrongHash)
	if _, err := b.TraceCallContext(badHeadCtx, &owner, &contractAddr, nil, 0, nil, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("TraceCallContext(head, wrongHash) err = %v, want hash mismatch", err)
	}

	// (b) Exact matching normal block hash SUCCEEDS!
	goodCtx3 := jsonrpc.WithExpectedBlockHash(context.Background(), blkNum3, blocks[3].Hash())
	if _, err := b.TraceCallContext(goodCtx3, &owner, &contractAddr, nil, 0, &blkNum3, &tracers.TraceConfig{}); err != nil {
		t.Fatalf("TraceCallContext(goodHash) err = %v, want nil", err)
	}

	// (b2) F3: Expected height MUST equal execution target height!
	// Passing expected block 3 with execution target block 4 or nil (head=6) MUST fail closed.
	blkNum4 := uint64(4)
	if _, err := b.TraceCallContext(goodCtx3, &owner, &contractAddr, nil, 0, &blkNum4, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("TraceCallContext(exp=3, target=4) err = %v, want height mismatch", err)
	}
	if _, _, _, err := b.TraceCallMultiContext(goodCtx3, &owner, &contractAddr, nil, 0, &blkNum4, true, false, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("TraceCallMultiContext(exp=3, target=4) err = %v, want height mismatch", err)
	}
	if _, err := b.TraceCallContext(goodCtx3, &owner, &contractAddr, nil, 0, nil, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("TraceCallContext(exp=3, target=head6) err = %v, want height mismatch", err)
	}
	if sess, err := b.archiveStateAt(blkNum4, goodCtx3); err == nil || !strings.Contains(err.Error(), "does not match") {
		if sess != nil {
			sess.Close()
		}
		t.Fatalf("archiveStateAt(exp=3, target=4) err = %v, want height mismatch", err)
	}

	// (c) C-02 + F4 Java canonical BlockID compatibility: block 5 has raw Go hash != Java canonical hash!
	// Passing Java canonical hash MUST SUCCEED, while raw Go ncBlock.Hash() AND wrongHash MUST FAIL CLOSED!
	blkNum5 := uint64(5)
	javaCanonCtx5 := jsonrpc.WithExpectedBlockHash(context.Background(), blkNum5, canonBlkHash)
	if _, err := b.TraceCallContext(javaCanonCtx5, &owner, &contractAddr, nil, 0, &blkNum5, &tracers.TraceConfig{}); err != nil {
		t.Fatalf("TraceCallContext(Java canonical BlockID for nonminimal header) err = %v, want nil", err)
	}
	if bal, err := b.GetBalanceAtContext(javaCanonCtx5, owner, blkNum5); err != nil || bal != 100_000_000 {
		t.Fatalf("GetBalanceAtContext(Java canonical BlockID) = (%d, %v), want (100000000, nil)", bal, err)
	}
	rawGoHashCtx5 := jsonrpc.WithExpectedBlockHash(context.Background(), blkNum5, ncBlock.Hash())
	if _, err := b.TraceCallContext(rawGoHashCtx5, &owner, &contractAddr, nil, 0, &blkNum5, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("TraceCallContext(block 5, raw Go Hash) err = %v, want hash mismatch", err)
	}
	if _, err := b.GetBalanceAtContext(rawGoHashCtx5, owner, blkNum5); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("GetBalanceAtContext(block 5, raw Go Hash) err = %v, want hash mismatch", err)
	}
	badCtx5 := jsonrpc.WithExpectedBlockHash(context.Background(), blkNum5, wrongHash)
	if _, err := b.TraceCallContext(badCtx5, &owner, &contractAddr, nil, 0, &blkNum5, &tracers.TraceConfig{}); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("TraceCallContext(block 5, wrongHash) err = %v, want hash mismatch", err)
	}
}

func TestTronBackend_TrackB2_AssetByNameJavaParity(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	issuer := testInsertAddr(190)

	blk1 := buildTransferBlock(t, 1, 3000, bc.genesisBlock.Hash(), witness, 1000)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	root := bc.StateRootAtBlock(0)
	bc.buffer.BeginBlock(blk1.Hash(), blk1.Number())
	sdb, err := bc.openState(root)
	if err != nil {
		t.Fatalf("openState: %v", err)
	}
	sdb.SetDomainChangeSetWriter(bc.buffer, 1, blk1.Hash())

	dp := state.NewDynamicProperties()
	dp.SetAllowSameTokenName(true)
	dp.SetTokenIdNum(1000006)
	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("FlushRooted: %v", err)
	}
	for _, a := range []struct {
		id   int64
		name string
	}{
		{1000001, "ALPHA"},
		{1000002, "DUP"},
		{1000003, "DUP"},
		{1000004, "1000001"},  // name matches ID 1000001 -> non-unique conflict!
		{1000005, "1000005"},  // name matches its own canonical ID -> unique!
		{1000006, "01000001"}, // literal non-canonical name -> unique!
	} {
		if err := sdb.WriteAssetIssue(a.id, &contractpb.AssetIssueContract{
			Id:           strconv.FormatInt(a.id, 10),
			OwnerAddress: issuer[:],
			Name:         []byte(a.name),
			TotalSupply:  1000,
		}); err != nil {
			t.Fatalf("WriteAssetIssue(%d): %v", a.id, err)
		}
	}
	root1, err := commitArchiveFixture(t, bc, sdb)
	if err != nil {
		t.Fatalf("commitArchiveFixture: %v", err)
	}
	if err := rawdb.WriteBlockStateRoot(bc.buffer, blk1.Hash(), root1); err != nil {
		t.Fatalf("WriteBlockStateRoot: %v", err)
	}
	bc.buffer.CommitBlock()

	verify := func(label string, fn func([]byte) (*contractpb.AssetIssueContract, error)) {
		t.Helper()
		// Duplicate name -> exact tronapi.ErrNonUniqueAsset (unwrapped message for HTTP parity).
		if got, err := fn([]byte("DUP")); !errors.Is(err, tronapi.ErrNonUniqueAsset) || err.Error() != tronapi.ErrNonUniqueAsset.Error() || got != nil {
			t.Fatalf("%s(DUP) = (%+v, %v), want (nil, %q)", label, got, err, tronapi.ErrNonUniqueAsset.Error())
		}
		// Non-canonical IDs -> clean miss.
		for _, bad := range []string{"01000002", "+1000002", " 1000002", "1000002 ", "-1000002", "0"} {
			if got, err := fn([]byte(bad)); err != nil || got != nil {
				t.Fatalf("%s(%q) = (%+v, %v), want (nil, nil)", label, bad, got, err)
			}
		}
		// Canonical ID fallback hits 1000002.
		if got, err := fn([]byte("1000002")); err != nil || got == nil || got.Id != "1000002" {
			t.Fatalf("%s(1000002) = (%+v, %v), want id=1000002", label, got, err)
		}
		// Name match (1000004) + different canonical ID match (1000001) -> tronapi.ErrNonUniqueAsset.
		if got, err := fn([]byte("1000001")); !errors.Is(err, tronapi.ErrNonUniqueAsset) || err.Error() != tronapi.ErrNonUniqueAsset.Error() || got != nil {
			t.Fatalf("%s(1000001) = (%+v, %v), want (nil, ErrNonUniqueAsset)", label, got, err)
		}
		// Name match (1000005) == canonical ID match (1000005) -> returns 1000005.
		if got, err := fn([]byte("1000005")); err != nil || got == nil || got.Id != "1000005" {
			t.Fatalf("%s(1000005) = (%+v, %v), want id=1000005", label, got, err)
		}
		// Literal name "01000001" -> returns 1000006 without colliding with ID 1000001.
		if got, err := fn([]byte("01000001")); err != nil || got == nil || got.Id != "1000006" {
			t.Fatalf("%s(01000001) = (%+v, %v), want id=1000006", label, got, err)
		}
	}

	verify("head GetAssetIssueByName", b.GetAssetIssueByName)
	verify("archive GetAssetIssueByNameAtContext", func(name []byte) (*contractpb.AssetIssueContract, error) {
		return b.GetAssetIssueByNameAtContext(context.Background(), name, 1)
	})
}

func TestTronBackend_TrackB2_ProposalAndExchangeSparsePaginationParity(t *testing.T) {
	// Unit-check javaPaginatedIDRange overflow and clamping boundaries directly.
	if s, e, ok := javaPaginatedIDRange(3, 1, 1); !ok || s != 2 || e != 2 {
		t.Fatalf("javaPaginatedIDRange(3,1,1) = (%d,%d,%v), want (2,2,true)", s, e, ok)
	}
	if s, e, ok := javaPaginatedIDRange(3, 1, 2); !ok || s != 2 || e != 3 {
		t.Fatalf("javaPaginatedIDRange(3,1,2) = (%d,%d,%v), want (2,3,true)", s, e, ok)
	}
	if _, _, ok := javaPaginatedIDRange(3, 3, 1); ok {
		t.Fatalf("javaPaginatedIDRange(3,3,1) ok=true, want false")
	}
	if _, _, ok := javaPaginatedIDRange(3, math.MaxInt, 1); ok {
		t.Fatalf("javaPaginatedIDRange(3,MaxInt,1) ok=true, want false")
	}
	if s, e, ok := javaPaginatedIDRange(math.MaxInt64, math.MaxInt-1, 100); !ok || s != int64(math.MaxInt) || e != math.MaxInt64 {
		t.Fatalf("javaPaginatedIDRange(MaxInt64,MaxInt-1,100) = (%d,%d,%v), want (%d,%d,true)", s, e, ok, int64(math.MaxInt), int64(math.MaxInt64))
	}
	if s, e, ok := javaPaginatedIDRange(5000, 10, math.MaxInt); !ok || s != 11 || e != 10+maxJavaPaginationLimit {
		t.Fatalf("javaPaginatedIDRange(5000,10,MaxInt) = (%d,%d,%v), want (11,%d,true)", s, e, ok, 10+maxJavaPaginationLimit)
	}

	b, witness, _ := archiveBackend(t)
	bc := b.chain
	proposer := testInsertAddr(191)

	blk1 := buildTransferBlock(t, 1, 3000, bc.genesisBlock.Hash(), witness, 1000)
	if err := bc.InsertBlock(blk1); err != nil {
		t.Fatalf("InsertBlock(1): %v", err)
	}
	root := bc.StateRootAtBlock(0)
	bc.buffer.BeginBlock(blk1.Hash(), blk1.Number())
	sdb, err := bc.openState(root)
	if err != nil {
		t.Fatalf("openState: %v", err)
	}
	sdb.SetDomainChangeSetWriter(bc.buffer, 1, blk1.Hash())

	// Seed sparse proposals {1, 3} with latest_proposal_num=3 (ID 2 absent)
	// and sparse V2 exchanges {1, 3} with latest_exchange_num=3 (ID 2 absent).
	dp := state.NewDynamicProperties()
	dp.SetAllowSameTokenName(true)
	dp.SetLatestProposalNum(3)
	dp.SetLatestExchangeNum(3)
	if err := dp.FlushRooted(sdb); err != nil {
		t.Fatalf("FlushRooted: %v", err)
	}
	for _, id := range []int64{1, 3} {
		if err := sdb.WriteProposal(id, &rawdb.Proposal{
			ID:             id,
			Proposer:       proposer,
			Parameters:     map[int64]int64{1: id * 10},
			CreateTime:     1000,
			ExpirationTime: 5000,
			State:          rawdb.ProposalStatePending,
		}); err != nil {
			t.Fatalf("WriteProposal(%d): %v", id, err)
		}
		if err := sdb.WriteExchangeV2(&corepb.Exchange{
			ExchangeId:         id,
			CreatorAddress:     proposer[:],
			FirstTokenId:       []byte("1000001"),
			FirstTokenBalance:  id * 100,
			SecondTokenId:      []byte("_"),
			SecondTokenBalance: id * 1000,
		}); err != nil {
			t.Fatalf("WriteExchangeV2(%d): %v", id, err)
		}
	}
	if err := sdb.WriteProposalIndex([]int64{1, 3}); err != nil {
		t.Fatalf("WriteProposalIndex: %v", err)
	}
	root1, err := commitArchiveFixture(t, bc, sdb)
	if err != nil {
		t.Fatalf("commitArchiveFixture: %v", err)
	}
	if err := rawdb.WriteBlockStateRoot(bc.buffer, blk1.Hash(), root1); err != nil {
		t.Fatalf("WriteBlockStateRoot: %v", err)
	}
	bc.buffer.CommitBlock()

	checkProposals := func(label string, fn func(offset, limit int) ([]*tronapi.ProposalInfo, error)) {
		t.Helper()
		// Interval (1, 2] = {2} -> absent -> empty!
		if got, err := fn(1, 1); err != nil || len(got) != 0 {
			t.Fatalf("%s(1,1) = (%+v, %v), want empty []", label, got, err)
		}
		// Interval (1, 3] = {2, 3} -> [ID 3]!
		if got, err := fn(1, 2); err != nil || len(got) != 1 || got[0].ProposalID != 3 {
			t.Fatalf("%s(1,2) = (%+v, %v), want [3]", label, got, err)
		}
		// Interval (0, 2] = {1, 2} -> [ID 1]!
		if got, err := fn(0, 2); err != nil || len(got) != 1 || got[0].ProposalID != 1 {
			t.Fatalf("%s(0,2) = (%+v, %v), want [1]", label, got, err)
		}
		// Interval (0, 3] = {1, 2, 3} -> [ID 1, ID 3]!
		if got, err := fn(0, 3); err != nil || len(got) != 2 || got[0].ProposalID != 1 || got[1].ProposalID != 3 {
			t.Fatalf("%s(0,3) = (%+v, %v), want [1, 3]", label, got, err)
		}
		// Overflow / out-of-range / invalid bounds.
		for _, pair := range [][2]int{{-1, 5}, {0, 0}, {0, -1}, {3, 1}, {math.MaxInt, 1}} {
			if got, err := fn(pair[0], pair[1]); err != nil || len(got) != 0 {
				t.Fatalf("%s(%v) = (%+v, %v), want empty []", label, pair, got, err)
			}
		}
		if got, err := fn(1, math.MaxInt); err != nil || len(got) != 1 || got[0].ProposalID != 3 {
			t.Fatalf("%s(1,MaxInt) = (%+v, %v), want [3]", label, got, err)
		}
	}

	checkExchanges := func(label string, fn func(offset, limit int) ([]*corepb.Exchange, error)) {
		t.Helper()
		// Interval (1, 2] = {2} -> absent -> empty!
		if got, err := fn(1, 1); err != nil || len(got) != 0 {
			t.Fatalf("%s(1,1) = (%+v, %v), want empty []", label, got, err)
		}
		// Interval (1, 3] = {2, 3} -> [ID 3]!
		if got, err := fn(1, 2); err != nil || len(got) != 1 || got[0].ExchangeId != 3 {
			t.Fatalf("%s(1,2) = (%+v, %v), want [3]", label, got, err)
		}
		// Interval (0, 2] = {1, 2} -> [ID 1]!
		if got, err := fn(0, 2); err != nil || len(got) != 1 || got[0].ExchangeId != 1 {
			t.Fatalf("%s(0,2) = (%+v, %v), want [1]", label, got, err)
		}
		// Interval (0, 3] = {1, 2, 3} -> [ID 1, ID 3]!
		if got, err := fn(0, 3); err != nil || len(got) != 2 || got[0].ExchangeId != 1 || got[1].ExchangeId != 3 {
			t.Fatalf("%s(0,3) = (%+v, %v), want [1, 3]", label, got, err)
		}
		// Overflow / out-of-range / invalid bounds.
		for _, pair := range [][2]int{{-1, 5}, {0, 0}, {0, -1}, {3, 1}, {math.MaxInt, 1}} {
			if got, err := fn(pair[0], pair[1]); err != nil || len(got) != 0 {
				t.Fatalf("%s(%v) = (%+v, %v), want empty []", label, pair, got, err)
			}
		}
		if got, err := fn(1, math.MaxInt); err != nil || len(got) != 1 || got[0].ExchangeId != 3 {
			t.Fatalf("%s(1,MaxInt) = (%+v, %v), want [3]", label, got, err)
		}
	}

	checkProposals("head ListProposalsPaginated", b.ListProposalsPaginated)
	checkProposals("archive ListProposalsPaginatedAtContext", func(offset, limit int) ([]*tronapi.ProposalInfo, error) {
		return b.ListProposalsPaginatedAtContext(context.Background(), offset, limit, 1)
	})
	checkExchanges("head ListExchangesPaginated", b.ListExchangesPaginated)
	checkExchanges("archive ListExchangesPaginatedAtContext", func(offset, limit int) ([]*corepb.Exchange, error) {
		return b.ListExchangesPaginatedAtContext(context.Background(), offset, limit, 1)
	})
}
