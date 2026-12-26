package actuator

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type actFuzzStream struct {
	data []byte
	pos  int
}

func newActFuzzStream(seed []byte) *actFuzzStream {
	if len(seed) == 0 {
		seed = []byte{0}
	}
	return &actFuzzStream{data: seed}
}

func (s *actFuzzStream) nextByte() byte {
	b := s.data[s.pos%len(s.data)]
	mix := byte(s.pos / len(s.data))
	s.pos++
	return b ^ (mix * 0x5b)
}

func (s *actFuzzStream) nextBool() bool {
	return (s.nextByte() & 1) != 0
}

func (s *actFuzzStream) nextInt(n int) int {
	if n <= 1 {
		return 0
	}
	return int(s.nextByte()) % n
}

func (s *actFuzzStream) nextUint32() uint32 {
	var buf [4]byte
	for i := range buf {
		buf[i] = s.nextByte()
	}
	return binary.BigEndian.Uint32(buf[:])
}

type accountSnap struct {
	Exists            bool
	Type              corepb.AccountType
	IsWitness         bool
	Balance           int64
	TRC10             int64
	FrozenBW          int64
	FrozenEN          int64
	FrozenTP          int64
	DelegatedOutBW    int64
	DelegatedOutEN    int64
	AcquiredInBW      int64
	AcquiredInEN      int64
	PendingUnfreeze   int64
	UnfreezeEntries   int
	OwnerPermDigest   []byte
	WitnessPermDigest []byte
	ActivePermCount   int
}

type exchangeSnap struct {
	FirstID   string
	FirstBal  int64
	SecondID  string
	SecondBal int64
}

type worldDigest struct {
	Accounts          map[tcommon.Address]accountSnap
	Exchanges         map[int64]exchangeSnap
	BurnTrx           int64
	BlackholeBal      int64
	LatestExchangeNum int64
	TotalNetWeight    int64
	TotalEnergyWeight int64
	TotalTPWeight     int64
}

func captureWorldDigest(
	t testing.TB,
	ctx *Context,
	universe []tcommon.Address,
	tokenName []byte,
	tokenID int64,
) worldDigest {
	t.Helper()
	sdb := ctx.State
	dp := ctx.DynProps
	allowSame := dp.AllowSameTokenName()

	accts := make(map[tcommon.Address]accountSnap, len(universe))
	for _, addr := range universe {
		ex := sdb.AccountExists(addr)
		var snap accountSnap
		snap.Exists = ex
		if ex {
			accType, _ := sdb.GetAccountType(addr)
			snap.Type = accType
			snap.Balance = sdb.GetBalance(addr)
			trcBal, err := sdb.GetTRC10BalanceFinalStrict(addr, tokenName, tokenID, allowSame)
			if err != nil {
				t.Fatalf("GetTRC10BalanceFinalStrict(%s): %v", addr.Hex(), err)
			}
			snap.TRC10 = trcBal
			snap.FrozenBW = sdb.GetFrozenV2Amount(addr, corepb.ResourceCode_BANDWIDTH)
			snap.FrozenEN = sdb.GetFrozenV2Amount(addr, corepb.ResourceCode_ENERGY)
			snap.FrozenTP = sdb.GetFrozenV2Amount(addr, corepb.ResourceCode_TRON_POWER)
			snap.DelegatedOutBW = sdb.GetDelegatedFrozenV2(addr, corepb.ResourceCode_BANDWIDTH)
			snap.DelegatedOutEN = sdb.GetDelegatedFrozenV2(addr, corepb.ResourceCode_ENERGY)

			if acc := sdb.GetAccount(addr); acc != nil {
				snap.IsWitness = acc.IsWitness()
				snap.AcquiredInBW = acc.AcquiredDelegatedFrozenV2BalanceForBandwidth()
				snap.AcquiredInEN = acc.AcquiredDelegatedFrozenV2BalanceForEnergy()
				unfrozen := acc.UnfrozenV2()
				snap.UnfreezeEntries = len(unfrozen)
				for _, u := range unfrozen {
					snap.PendingUnfreeze += u.GetUnfreezeAmount()
				}
				if op := acc.OwnerPermission(); op != nil {
					snap.OwnerPermDigest, _ = proto.Marshal(op)
				}
				if wp := acc.WitnessPermission(); wp != nil {
					snap.WitnessPermDigest, _ = proto.Marshal(wp)
				}
				snap.ActivePermCount = len(acc.ActivePermission())
			}
		}
		accts[addr] = snap
	}

	latestEx := dp.LatestExchangeNum()
	exchanges := make(map[int64]exchangeSnap)
	for id := int64(1); id <= latestEx; id++ {
		if ex := readExchangeForCurrentFork(ctx, id); ex != nil {
			exchanges[id] = exchangeSnap{
				FirstID:   string(ex.FirstTokenId),
				FirstBal:  ex.FirstTokenBalance,
				SecondID:  string(ex.SecondTokenId),
				SecondBal: ex.SecondTokenBalance,
			}
		}
	}

	blackhole := sdb.BlackholeAddress()
	return worldDigest{
		Accounts:          accts,
		Exchanges:         exchanges,
		BurnTrx:           dp.BurnTrxAmount(),
		BlackholeBal:      sdb.GetBalance(blackhole),
		LatestExchangeNum: latestEx,
		TotalNetWeight:    dp.TotalNetWeight(),
		TotalEnergyWeight: dp.TotalEnergyWeight(),
		TotalTPWeight:     dp.TotalTronPowerWeight(),
	}
}

func assertActuatorConservationInvariants(
	t testing.TB,
	step int,
	opDesc string,
	w worldDigest,
	initialTotalTRX int64,
	initialTotalTRC10 int64,
	initialBlackholeBal int64,
	tokenIDStr string,
) {
	t.Helper()
	var (
		totalTRX       int64
		totalTRC10     int64
		delegatedOutBW int64
		delegatedOutEN int64
		acquiredInBW   int64
		acquiredInEN   int64
	)

	checkedAdd := func(acc *int64, delta int64, label string) {
		if delta < 0 {
			t.Fatalf("step %d (%s): negative component %s = %d", step, opDesc, label, delta)
		}
		if *acc > math.MaxInt64-delta {
			t.Fatalf("step %d (%s): int64 overflow accumulating %s (%d + %d)", step, opDesc, label, *acc, delta)
		}
		*acc += delta
	}

	for addr, a := range w.Accounts {
		if !a.Exists {
			continue
		}
		checkedAdd(&totalTRX, a.Balance, fmt.Sprintf("balance(%x)", addr[20]))
		checkedAdd(&totalTRX, a.FrozenBW, fmt.Sprintf("frozenBW(%x)", addr[20]))
		checkedAdd(&totalTRX, a.FrozenEN, fmt.Sprintf("frozenEN(%x)", addr[20]))
		checkedAdd(&totalTRX, a.FrozenTP, fmt.Sprintf("frozenTP(%x)", addr[20]))
		checkedAdd(&totalTRX, a.DelegatedOutBW, fmt.Sprintf("delOutBW(%x)", addr[20]))
		checkedAdd(&totalTRX, a.DelegatedOutEN, fmt.Sprintf("delOutEN(%x)", addr[20]))
		checkedAdd(&totalTRX, a.PendingUnfreeze, fmt.Sprintf("unfreezeV2(%x)", addr[20]))

		checkedAdd(&totalTRC10, a.TRC10, fmt.Sprintf("trc10(%x)", addr[20]))
		checkedAdd(&delegatedOutBW, a.DelegatedOutBW, "sumDelOutBW")
		checkedAdd(&delegatedOutEN, a.DelegatedOutEN, "sumDelOutEN")
		checkedAdd(&acquiredInBW, a.AcquiredInBW, "sumAcqInBW")
		checkedAdd(&acquiredInEN, a.AcquiredInEN, "sumAcqInEN")
	}

	for id, ex := range w.Exchanges {
		if ex.FirstBal < 0 || ex.SecondBal < 0 {
			t.Fatalf("step %d (%s): negative exchange[%d] reserve: %+v", step, opDesc, id, ex)
		}
		if ex.FirstID == "_" {
			checkedAdd(&totalTRX, ex.FirstBal, fmt.Sprintf("ex[%d].firstTRX", id))
		} else if ex.FirstID == tokenIDStr {
			checkedAdd(&totalTRC10, ex.FirstBal, fmt.Sprintf("ex[%d].firstTRC10", id))
		}
		if ex.SecondID == "_" {
			checkedAdd(&totalTRX, ex.SecondBal, fmt.Sprintf("ex[%d].secondTRX", id))
		} else if ex.SecondID == tokenIDStr {
			checkedAdd(&totalTRC10, ex.SecondBal, fmt.Sprintf("ex[%d].secondTRC10", id))
		}
	}

	// Account for burned fees: either accumulated in dp.BurnTrxAmount() (when
	// AllowBlackholeOptimization=1) or credited to BlackholeAddress (when 0).
	checkedAdd(&totalTRX, w.BurnTrx, "burn_trx_amount")
	blackholeGain := w.BlackholeBal - initialBlackholeBal
	checkedAdd(&totalTRX, blackholeGain, "blackhole_fee_gain")

	if totalTRX != initialTotalTRX {
		t.Fatalf("step %d (%s): TRX conservation violated! got=%d want=%d (delta=%d)", step, opDesc, totalTRX, initialTotalTRX, totalTRX-initialTotalTRX)
	}
	if totalTRC10 != initialTotalTRC10 {
		t.Fatalf("step %d (%s): TRC-10 conservation violated! got=%d want=%d (delta=%d)", step, opDesc, totalTRC10, initialTotalTRC10, totalTRC10-initialTotalTRC10)
	}
	if delegatedOutBW != acquiredInBW {
		t.Fatalf("step %d (%s): BANDWIDTH delegation symmetry violated! delegatedOut=%d != acquiredIn=%d", step, opDesc, delegatedOutBW, acquiredInBW)
	}
	if delegatedOutEN != acquiredInEN {
		t.Fatalf("step %d (%s): ENERGY delegation symmetry violated! delegatedOut=%d != acquiredIn=%d", step, opDesc, delegatedOutEN, acquiredInEN)
	}
}

func wrapContractTx(ct corepb.Transaction_Contract_ContractType, msg proto.Message) *types.Transaction {
	anyParam, err := anypb.New(msg)
	if err != nil {
		panic(err)
	}
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      ct,
					Parameter: anyParam,
				},
			},
		},
	})
}

func FuzzActuatorConservationAndRollback(f *testing.F) {
	// Seed corpus covering Stake 2.0 freeze/unfreeze/delegate/undelegate, Bancor
	// Exchange StrictMath + hardened quotes, TRX/TRC-10 transfers (including lazy
	// account creation + overflow boundaries), and AccountPermissionUpdate!
	for i := 0; i < 24; i++ {
		seed := make([]byte, 32)
		for j := range seed {
			seed[j] = byte((i*41 + j*19 + 3) & 0xff)
		}
		seed[0] = byte(i)
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, seed []byte) {
		bs := newActFuzzStream(seed)
		statedb := setupStateDB(t)
		ctx := setupContext(t, statedb, nil)
		dp := ctx.DynProps

		// Configure fork & governance flags from fuzz entropy.
		allowSameTokenName := bs.nextBool()
		allowBlackholeOpt := bs.nextBool()
		allowStrictMath := bs.nextBool()
		allowHardenExchange := bs.nextBool()
		allowHardenResource := bs.nextBool()
		allowNewResourceModel := bs.nextBool()
		supportMaxLock := bs.nextBool()

		dp.SetAllowSameTokenName(allowSameTokenName)
		dp.SetAllowMultiSign(true)
		dp.Set("allow_delegate_resource", 1)
		dp.Set("unfreeze_delay_days", 14)
		dp.Set("allow_cancel_all_unfreeze_v2", 1)
		if allowBlackholeOpt {
			dp.Set("allow_blackhole_optimization", 1)
		}
		if allowStrictMath {
			dp.SetAllowStrictMath(true)
		}
		if allowHardenExchange {
			dp.Set("allow_harden_exchange_calculation", 1)
		}
		if allowHardenResource {
			dp.Set("allow_harden_resource_calculation", 1)
		}
		if allowNewResourceModel {
			dp.Set("allow_new_resource_model", 1)
		}
		if supportMaxLock {
			dp.Set("max_delegate_lock_period", 864_000)
		}
		// Exercise non-zero system fees to verify fee burn conservation!
		dp.Set("create_new_account_fee_in_system_contract", int64(bs.nextInt(3))*100_000)
		dp.Set("exchange_create_fee", 1_024_000_000)
		dp.Set("update_account_permission_fee", 100_000_000)
		dp.SetLatestBlockHeaderTimestamp(1_700_000_000_000)
		ctx.PrevBlockTime = 1_700_000_000_000
		ctx.BlockTime = 1_700_000_003_000
		ctx.HeadSlot = ctx.PrevBlockTime / params.BlockProducedInterval
		ctx.HasHeadSlot = true

		// Universe of 7 tracked addresses:
		//   acc[0..3]: pre-seeded Normal accounts
		//   acc[4]:    pre-seeded Witness account (Normal + IsWitness=true)
		//   acc[5]:    initially UNCREATED Normal target (tests lazy account creation & fees!)
		//   acc[6]:    Contract account (tests contract transfer / delegation rejection!)
		universe := []tcommon.Address{
			makeTestAddr(0x11),
			makeTestAddr(0x12),
			makeTestAddr(0x13),
			makeTestAddr(0x14),
			makeTestAddr(0x15),
			makeTestAddr(0x16),
			makeTestAddr(0x17),
		}

		const tokenID = int64(1_000_001)
		tokenBytes := []byte("1000001")
		if err := statedb.WriteAssetIssue(tokenID, &contractpb.AssetIssueContract{
			OwnerAddress: universe[0].Bytes(),
			Name:         tokenBytes,
			Id:           "1000001",
			TotalSupply:  1_000_000_000_000,
		}); err != nil {
			t.Fatal(err)
		}
		if err := statedb.WriteAssetIssueByName(tokenBytes, &contractpb.AssetIssueContract{
			OwnerAddress: universe[0].Bytes(),
			Name:         tokenBytes,
			Id:           "1000001",
			TotalSupply:  1_000_000_000_000,
		}); err != nil {
			t.Fatal(err)
		}
		if err := statedb.WriteAssetNameIndex(tokenBytes, tokenID); err != nil {
			t.Fatal(err)
		}

		var initialTotalTRX, initialTotalTRC10 int64
		for i := 0; i < 5; i++ {
			trxBal := int64(5_000_000_000 + int64(bs.nextUint32())%5_000_000_000)
			trcBal := int64(10_000_000 + int64(bs.nextUint32())%50_000_000)
			seedAccount(statedb, universe[i], trxBal)
			if i == 4 {
				if acc := statedb.GetAccount(universe[i]); acc != nil {
					acc.SetIsWitness(true)
				}
			}
			if err := statedb.SetTRC10BalanceFinalStrict(universe[i], tokenBytes, tokenID, trcBal, allowSameTokenName); err != nil {
				t.Fatal(err)
			}
			initialTotalTRX += trxBal
			initialTotalTRC10 += trcBal
		}
		// Seed contract account universe[6] with Version 1 metadata.
		statedb.CreateAccount(universe[6], corepb.AccountType_Contract)
		statedb.SetContract(universe[6], &contractpb.SmartContract{
			OriginAddress:   universe[0].Bytes(),
			ContractAddress: universe[6].Bytes(),
			Version:         1,
		})
		contractInitBal := int64(10_000_000)
		statedb.AddBalance(universe[6], contractInitBal)
		initialTotalTRX += contractInitBal

		initialBlackholeBal := statedb.GetBalance(statedb.BlackholeAddress())
		initialDigest := captureWorldDigest(t, ctx, universe, tokenBytes, tokenID)
		assertActuatorConservationInvariants(t, 0, "init", initialDigest, initialTotalTRX, initialTotalTRC10, initialBlackholeBal, "1000001")

		pickAmount := func() int64 {
			switch bs.nextInt(10) {
			case 0:
				return 0 // invalid zero boundary
			case 1:
				return -int64(bs.nextInt(1000) + 1) // invalid negative boundary
			case 2:
				return math.MaxInt64 // overflow boundary!
			case 3:
				return int64(bs.nextInt(999_999) + 1) // sub-1-TRX (< TRXPrecision) boundary!
			default:
				return int64(1+bs.nextInt(250)) * int64(params.TRXPrecision)
			}
		}

		resources := []corepb.ResourceCode{
			corepb.ResourceCode_BANDWIDTH,
			corepb.ResourceCode_ENERGY,
			corepb.ResourceCode_TRON_POWER,
			corepb.ResourceCode(99), // invalid resource enum probe!
		}

		nSteps := 12 + bs.nextInt(24)
		for step := 1; step <= nSteps; step++ {
			// Advance simulated block clock (occasionally jumping 15 days to expire
			// 14-day Stake 2.0 unfreezes and 3-day delegation locks!).
			if bs.nextInt(6) == 0 {
				ctx.PrevBlockTime += 15 * 86_400_000
			} else {
				ctx.PrevBlockTime += 3_000
			}
			ctx.BlockTime = ctx.PrevBlockTime + 3_000
			ctx.HeadSlot = ctx.PrevBlockTime / params.BlockProducedInterval
			dp.SetLatestBlockHeaderTimestamp(ctx.PrevBlockTime)

			owner := universe[bs.nextInt(len(universe))]
			peer := universe[bs.nextInt(len(universe))]
			resCode := resources[bs.nextInt(len(resources))]

			var (
				tx     *types.Transaction
				opDesc string
			)

			switch bs.nextInt(12) {
			case 0: // TRX TransferContract
				opDesc = "TransferContract"
				tx = wrapContractTx(corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
					OwnerAddress: owner.Bytes(),
					ToAddress:    peer.Bytes(),
					Amount:       pickAmount(),
				})
			case 1: // TRC-10 TransferAssetContract
				opDesc = "TransferAssetContract"
				assetArg := tokenBytes
				if bs.nextInt(8) == 0 {
					assetArg = []byte("9999999") // nonexistent asset probe
				}
				tx = wrapContractTx(corepb.Transaction_Contract_TransferAssetContract, &contractpb.TransferAssetContract{
					AssetName:    assetArg,
					OwnerAddress: owner.Bytes(),
					ToAddress:    peer.Bytes(),
					Amount:       pickAmount() / 1000,
				})
			case 2: // Stake 2.0 FreezeBalanceV2Contract
				opDesc = "FreezeBalanceV2Contract"
				tx = wrapContractTx(corepb.Transaction_Contract_FreezeBalanceV2Contract, &contractpb.FreezeBalanceV2Contract{
					OwnerAddress:  owner.Bytes(),
					FrozenBalance: pickAmount(),
					Resource:      resCode,
				})
			case 3: // Stake 2.0 UnfreezeBalanceV2Contract
				opDesc = "UnfreezeBalanceV2Contract"
				tx = wrapContractTx(corepb.Transaction_Contract_UnfreezeBalanceV2Contract, &contractpb.UnfreezeBalanceV2Contract{
					OwnerAddress:    owner.Bytes(),
					UnfreezeBalance: pickAmount() / 2,
					Resource:        resCode,
				})
			case 4: // Stake 2.0 WithdrawExpireUnfreezeContract or CancelAllUnfreezeV2Contract
				if bs.nextBool() {
					opDesc = "WithdrawExpireUnfreezeContract"
					tx = wrapContractTx(corepb.Transaction_Contract_WithdrawExpireUnfreezeContract, &contractpb.WithdrawExpireUnfreezeContract{
						OwnerAddress: owner.Bytes(),
					})
				} else {
					opDesc = "CancelAllUnfreezeV2Contract"
					tx = wrapContractTx(corepb.Transaction_Contract_CancelAllUnfreezeV2Contract, &contractpb.CancelAllUnfreezeV2Contract{
						OwnerAddress: owner.Bytes(),
					})
				}
			case 5: // Stake 2.0 DelegateResourceContract
				opDesc = "DelegateResourceContract"
				lock := bs.nextBool()
				lockPeriod := int64(0)
				if lock {
					switch bs.nextInt(4) {
					case 0:
						lockPeriod = 100
					case 1:
						lockPeriod = 900_000 // exceeds max_delegate_lock_period -> tests rejection!
					case 2:
						lockPeriod = -5 // negative lock period -> tests rejection!
					default:
						lockPeriod = 86_400
					}
				}
				tx = wrapContractTx(corepb.Transaction_Contract_DelegateResourceContract, &contractpb.DelegateResourceContract{
					OwnerAddress:    owner.Bytes(),
					ReceiverAddress: peer.Bytes(),
					Resource:        resCode,
					Balance:         pickAmount() / 2,
					Lock:            lock,
					LockPeriod:      lockPeriod,
				})
			case 6: // Stake 2.0 UnDelegateResourceContract
				opDesc = "UnDelegateResourceContract"
				tx = wrapContractTx(corepb.Transaction_Contract_UnDelegateResourceContract, &contractpb.UnDelegateResourceContract{
					OwnerAddress:    owner.Bytes(),
					ReceiverAddress: peer.Bytes(),
					Resource:        resCode,
					Balance:         pickAmount() / 2,
				})
			case 7: // Bancor ExchangeCreateContract ("_" <-> "1000001")
				opDesc = "ExchangeCreateContract"
				firstID, secondID := []byte("_"), tokenBytes
				if bs.nextBool() {
					firstID, secondID = tokenBytes, []byte("_")
				}
				if bs.nextInt(10) == 0 {
					secondID = firstID // same-token rejection probe
				}
				tx = wrapContractTx(corepb.Transaction_Contract_ExchangeCreateContract, &contractpb.ExchangeCreateContract{
					OwnerAddress:       owner.Bytes(),
					FirstTokenId:       firstID,
					FirstTokenBalance:  int64(1+bs.nextInt(500)) * 1_000_000,
					SecondTokenId:      secondID,
					SecondTokenBalance: int64(1+bs.nextInt(500)) * 10_000,
				})
			case 8: // Bancor ExchangeInjectContract
				opDesc = "ExchangeInjectContract"
				exID := int64(1)
				if latest := dp.LatestExchangeNum(); latest > 0 {
					exID = int64(1 + bs.nextInt(int(latest)+1))
				}
				tok := []byte("_")
				if bs.nextBool() {
					tok = tokenBytes
				}
				tx = wrapContractTx(corepb.Transaction_Contract_ExchangeInjectContract, &contractpb.ExchangeInjectContract{
					OwnerAddress: owner.Bytes(),
					ExchangeId:   exID,
					TokenId:      tok,
					Quant:        int64(1+bs.nextInt(50)) * 100_000,
				})
			case 9: // Bancor ExchangeWithdrawContract
				opDesc = "ExchangeWithdrawContract"
				exID := int64(1)
				if latest := dp.LatestExchangeNum(); latest > 0 {
					exID = int64(1 + bs.nextInt(int(latest)+1))
				}
				tok := []byte("_")
				if bs.nextBool() {
					tok = tokenBytes
				}
				tx = wrapContractTx(corepb.Transaction_Contract_ExchangeWithdrawContract, &contractpb.ExchangeWithdrawContract{
					OwnerAddress: owner.Bytes(),
					ExchangeId:   exID,
					TokenId:      tok,
					Quant:        int64(1+bs.nextInt(30)) * 100_000,
				})
			case 10: // Bancor ExchangeTransactionContract (StrictMath + hardened swap!)
				opDesc = "ExchangeTransactionContract"
				exID := int64(1)
				if latest := dp.LatestExchangeNum(); latest > 0 {
					exID = int64(1 + bs.nextInt(int(latest)+1))
				}
				tok := []byte("_")
				if bs.nextBool() {
					tok = tokenBytes
				}
				expected := int64(1)
				if bs.nextInt(5) == 0 {
					expected = math.MaxInt64 // slippage-guard rejection probe!
				}
				tx = wrapContractTx(corepb.Transaction_Contract_ExchangeTransactionContract, &contractpb.ExchangeTransactionContract{
					OwnerAddress: owner.Bytes(),
					ExchangeId:   exID,
					TokenId:      tok,
					Quant:        int64(1+bs.nextInt(40)) * 10_000,
					Expected:     expected,
				})
			default: // AccountPermissionUpdateContract (including UTF-16 & Witness checks!)
				opDesc = "AccountPermissionUpdateContract"
				ops := make([]byte, state.ContractTypeBitmapBytes)
				ops[0] = 0x07                 // AccountCreate, Transfer, TransferAsset
				permName := "active_マルチ署名_权限" // multibyte UTF-8 <= 32 UTF-16 code units!
				if bs.nextInt(6) == 0 {
					permName = "0123456789012345678901234567890123" // > 32 UTF-16 units -> rejection probe
				}
				ownerPerm := &corepb.Permission{
					Type:           corepb.Permission_Owner,
					PermissionName: "owner",
					Threshold:      1,
					Keys: []*corepb.Key{
						{Address: owner.Bytes(), Weight: 1},
					},
				}
				if bs.nextBool() && peer != owner {
					ownerPerm.Threshold = 2
					ownerPerm.Keys = append(ownerPerm.Keys, &corepb.Key{Address: peer.Bytes(), Weight: 1})
				}
				var witnessPerm *corepb.Permission
				if bs.nextBool() {
					witnessPerm = &corepb.Permission{
						Type:           corepb.Permission_Witness,
						PermissionName: "witness",
						Threshold:      1,
						Keys:           []*corepb.Key{{Address: owner.Bytes(), Weight: 1}},
					}
				}
				activePerm := &corepb.Permission{
					Type:           corepb.Permission_Active,
					PermissionName: permName,
					Threshold:      1,
					Operations:     ops,
					Keys:           []*corepb.Key{{Address: owner.Bytes(), Weight: 1}},
				}
				if bs.nextInt(7) == 0 {
					// Overflow weight probe: Weight1 + Weight2 > MaxInt64!
					activePerm.Keys = []*corepb.Key{
						{Address: owner.Bytes(), Weight: math.MaxInt64},
						{Address: peer.Bytes(), Weight: 5},
					}
				}
				tx = wrapContractTx(corepb.Transaction_Contract_AccountPermissionUpdateContract, &contractpb.AccountPermissionUpdateContract{
					OwnerAddress: owner.Bytes(),
					Owner:        ownerPerm,
					Witness:      witnessPerm,
					Actives:      []*corepb.Permission{activePerm},
				})
			}

			ctx.Tx = tx
			ctx.transferPlan = transferPlan{}
			ctx.delegationPlan = delegationPlan{}

			act, err := CreateActuator(tx)
			if err != nil {
				t.Fatalf("CreateActuator(%s) failed: %v", opDesc, err)
			}

			preDigest := captureWorldDigest(t, ctx, universe, tokenBytes, tokenID)
			preMark := statedb.JournalMark()

			valErr := act.Validate(ctx)
			if valErr != nil {
				// INVARIANT: Failed Validate MUST NOT mutate StateDB, journal, or DynProps!
				postValDigest := captureWorldDigest(t, ctx, universe, tokenBytes, tokenID)
				if statedb.JournalMark() != preMark {
					t.Fatalf("step %d (%s): failed Validate(%v) dirtied StateDB journal (%d -> %d)", step, opDesc, valErr, preMark, statedb.JournalMark())
				}
				if !reflect.DeepEqual(preDigest, postValDigest) {
					t.Fatalf("step %d (%s): failed Validate(%v) mutated world state!", step, opDesc, valErr)
				}
				continue
			}

			snap := statedb.Snapshot()
			savedBurn := dp.BurnTrxAmount()
			savedExNum := dp.LatestExchangeNum()
			savedNetW := dp.TotalNetWeight()
			savedEnW := dp.TotalEnergyWeight()
			savedTPW := dp.TotalTronPowerWeight()

			_, execErr := act.Execute(ctx)
			if execErr != nil {
				// If Execute rejected (e.g. ExchangeInject multiplyExact overflow),
				// RevertToSnapshot + DP restore must cleanly restore exact pre-tx state!
				statedb.RevertToSnapshot(snap)
				dp.Set("burn_trx_amount", savedBurn)
				dp.SetLatestExchangeNum(savedExNum)
				dp.SetTotalNetWeight(savedNetW)
				dp.SetTotalEnergyWeight(savedEnW)
				dp.SetTotalTronPowerWeight(savedTPW)
				revertedDigest := captureWorldDigest(t, ctx, universe, tokenBytes, tokenID)
				if !reflect.DeepEqual(preDigest, revertedDigest) {
					t.Fatalf("step %d (%s): RevertToSnapshot after Execute err (%v) left state drift!", step, opDesc, execErr)
				}
				continue
			}

			if err := statedb.Error(); err != nil {
				t.Fatalf("step %d (%s): StateDB error poisoned: %v", step, opDesc, err)
			}

			postDigest := captureWorldDigest(t, ctx, universe, tokenBytes, tokenID)
			assertActuatorConservationInvariants(
				t,
				step,
				opDesc,
				postDigest,
				initialTotalTRX,
				initialTotalTRC10,
				initialBlackholeBal,
				"1000001",
			)
		}
	})
}

// TestAll38ActuatorsRegistryAndMalformedZeroMutation verifies that all 38 active
// TRON contract types resolve through CreateActuator(tx), reject malformed/empty
// Any parameters without panicking, and leave zero mutations in StateDB/DynProps.
func TestAll38ActuatorsRegistryAndMalformedZeroMutation(t *testing.T) {
	retired := map[corepb.Transaction_Contract_ContractType]bool{
		corepb.Transaction_Contract_VoteAssetContract: true,
		corepb.Transaction_Contract_CustomContract:    true,
		corepb.Transaction_Contract_GetContract:       true,
	}

	statedb := setupStateDB(t)
	owner := makeTestAddr(0x01)
	seedAccount(statedb, owner, 10_000_000_000)
	ctx := setupContext(t, statedb, nil)
	// Enable fork gates so Validate reaches payload decoding on every actuator.
	ctx.DynProps.SetAllowMultiSign(true)
	ctx.DynProps.Set("allow_delegate_resource", 1)
	ctx.DynProps.Set("unfreeze_delay_days", 14)
	ctx.DynProps.Set("allow_cancel_all_unfreeze_v2", 1)
	ctx.DynProps.Set("allow_market_transaction", 1)
	ctx.DynProps.Set("allow_shielded_transaction", 1)

	activeCount := 0
	for rawVal, name := range corepb.Transaction_Contract_ContractType_name {
		ct := corepb.Transaction_Contract_ContractType(rawVal)
		if retired[ct] {
			tx := types.NewTransactionFromPB(&corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Contract: []*corepb.Transaction_Contract{{Type: ct}},
				},
			})
			if _, err := CreateActuator(tx); err == nil {
				t.Fatalf("retired contract type %s unexpectedly succeeded in CreateActuator", name)
			}
			continue
		}
		activeCount++
		t.Run(name, func(t *testing.T) {
			// Malformed/mismatched type URL Any parameter: Validate must fail cleanly with zero panics and zero state mutation!
			badTx := types.NewTransactionFromPB(&corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Contract: []*corepb.Transaction_Contract{
						{
							Type: ct,
							Parameter: &anypb.Any{
								TypeUrl: "type.googleapis.com/protocol.UnknownMalformedPayload",
								Value:   []byte{0xff, 0x00, 0xfe},
							},
						},
					},
				},
			})
			act, err := CreateActuator(badTx)
			if err != nil {
				t.Fatalf("CreateActuator(%s) failed: %v", name, err)
			}
			ctx.Tx = badTx
			markBefore := statedb.JournalMark()
			balBefore := statedb.GetBalance(owner)
			if err := act.Validate(ctx); err == nil {
				t.Fatalf("Validate(%s) unexpectedly accepted malformed Any parameter", name)
			}
			if statedb.JournalMark() != markBefore || statedb.GetBalance(owner) != balBefore {
				t.Fatalf("Validate(%s) on malformed payload mutated StateDB", name)
			}
			if !bytes.Equal(ctx.DynProps.AvailableContractType(), state.NewDynamicProperties().AvailableContractType()) {
				t.Fatalf("Validate(%s) mutated AvailableContractType", name)
			}
		})
	}
	if activeCount != 38 {
		t.Fatalf("active TRON contract type count = %d, want 38", activeCount)
	}
}
