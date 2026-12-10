package grpcapi_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/internal/grpcapi"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type parityGRPCBackend struct {
	testBackend
	solidNum      uint64
	memoFeePrices string
	accountNet    *apipb.AccountNetMessage
	proposal      *tronapi.ProposalInfo
	pendingTx     *corepb.Transaction
}

func (p *parityGRPCBackend) SolidifiedBlockNum() uint64 { return p.solidNum }
func (p *parityGRPCBackend) GetMemoFeePrices() (string, error) {
	return p.memoFeePrices, nil
}
func (p *parityGRPCBackend) GetAccountNet(common.Address) (*apipb.AccountNetMessage, error) {
	return p.accountNet, nil
}
func (p *parityGRPCBackend) GetProposalByID(id int64) (*tronapi.ProposalInfo, error) {
	if p.proposal != nil && p.proposal.ProposalID == id {
		return p.proposal, nil
	}
	return nil, nil
}
func (p *parityGRPCBackend) GetTransactionFromPending(string) (*corepb.Transaction, error) {
	return p.pendingTx, nil
}
func (p *parityGRPCBackend) BuildContractTransaction(ct corepb.Transaction_Contract_ContractType, msg proto.Message, feeLimit int64) (*corepb.Transaction, error) {
	return tronapi.BuildTransaction(10, make([]byte, 32), 1700000000000, ct, msg, feeLimit)
}

func TestGRPCWalletAndDatabaseParity(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	owner := crypto.PubkeyToAddress(&key.PublicKey)
	other := common.BytesToAddress(common.FromHex("412222222222222222222222222222222222222222"))

	ownerAcc := types.NewAccount(owner, corepb.AccountType_Normal)
	ownerAcc.SetBalance(10_000_000)

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{Number: 55, Timestamp: 1700000000000},
		},
	})
	pendingTx, _ := tronapi.BuildTransaction(55, make([]byte, 32), 1700000000000,
		corepb.Transaction_Contract_TransferContract,
		&contractpb.TransferContract{OwnerAddress: owner[:], ToAddress: other[:], Amount: 100}, 0)

	be := &parityGRPCBackend{
		testBackend: testBackend{
			block:   blk,
			account: ownerAcc,
		},
		solidNum:      50,
		memoFeePrices: "0:0,1700000000000:1000000",
		accountNet:    &apipb.AccountNetMessage{FreeNetLimit: 600, NetLimit: 1000},
		proposal: &tronapi.ProposalInfo{
			ProposalID:      108,
			ProposerAddress: "412222222222222222222222222222222222222222",
			Parameters:      []tronapi.ProposalParameterEntry{{Key: 102, Value: 1}},
		},
		pendingTx: pendingTx,
	}

	srv := grpcapi.NewServer(be, "127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	conn, err := grpc.NewClient(srv.ListenAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer conn.Close()

	ctx := context.Background()
	wallet := apipb.NewWalletClient(conn)
	dbClient := apipb.NewDatabaseClient(conn)

	// 1. Database service (all 4 methods)
	ref, err := dbClient.GetBlockReference(ctx, &apipb.EmptyMessage{})
	if err != nil || ref.BlockNum != 55 || len(ref.BlockHash) != 32 {
		t.Fatalf("Database.GetBlockReference unexpected: ref=%v err=%v", ref, err)
	}
	dp, err := dbClient.GetDynamicProperties(ctx, &apipb.EmptyMessage{})
	if err != nil || dp.LastSolidityBlockNum != 50 {
		t.Fatalf("Database.GetDynamicProperties unexpected: dp=%v err=%v", dp, err)
	}
	nowBlk, err := dbClient.GetNowBlock(ctx, &apipb.EmptyMessage{})
	if err != nil || nowBlk.GetBlockHeader().GetRawData().GetNumber() != 55 {
		t.Fatalf("Database.GetNowBlock unexpected: blk=%v err=%v", nowBlk, err)
	}
	numBlk, err := dbClient.GetBlockByNum(ctx, &apipb.NumberMessage{Num: 55})
	if err != nil || numBlk.GetBlockHeader().GetRawData().GetNumber() != 55 {
		t.Fatalf("Database.GetBlockByNum unexpected: blk=%v err=%v", numBlk, err)
	}

	// 2. Wallet query & helper RPCs
	netResp, err := wallet.GetAccountNet(ctx, &corepb.Account{Address: owner[:]})
	if err != nil || netResp.FreeNetLimit != 600 || netResp.NetLimit != 1000 {
		t.Fatalf("GetAccountNet unexpected: %v err=%v", netResp, err)
	}

	propID := make([]byte, 8)
	binary.BigEndian.PutUint64(propID, 108)
	propResp, err := wallet.GetProposalById(ctx, &apipb.BytesMessage{Value: propID})
	if err != nil || propResp.ProposalId != 108 || propResp.Parameters[102] != 1 {
		t.Fatalf("GetProposalById unexpected: %v err=%v", propResp, err)
	}

	memoResp, err := wallet.GetMemoFee(ctx, &apipb.EmptyMessage{})
	if err != nil || memoResp.Prices != "0:0,1700000000000:1000000" {
		t.Fatalf("GetMemoFee unexpected: %v err=%v", memoResp, err)
	}

	pendResp, err := wallet.GetTransactionFromPending(ctx, &apipb.BytesMessage{Value: make([]byte, 32)})
	if err != nil || pendResp.RawData == nil {
		t.Fatalf("GetTransactionFromPending unexpected: %v err=%v", pendResp, err)
	}

	// Sign pendingTx and verify GetTransactionSignWeight + GetTransactionApprovedList
	rawBytes, _ := proto.Marshal(pendingTx.RawData)
	h := sha256.Sum256(rawBytes)
	sig, err := ethcrypto.Sign(h[:], key)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	signedTx := proto.Clone(pendingTx).(*corepb.Transaction)
	signedTx.Signature = [][]byte{sig}

	sw, err := wallet.GetTransactionSignWeight(ctx, signedTx)
	if err != nil || sw.CurrentWeight != 1 || sw.Result.Code != apipb.TransactionSignWeight_Result_ENOUGH_PERMISSION {
		t.Fatalf("GetTransactionSignWeight unexpected: %v err=%v", sw, err)
	}
	al, err := wallet.GetTransactionApprovedList(ctx, signedTx)
	if err != nil || len(al.ApprovedList) != 1 || al.Result.Code != apipb.TransactionApprovedList_Result_SUCCESS {
		t.Fatalf("GetTransactionApprovedList unexpected: %v err=%v", al, err)
	}

	// 3. Representative V1/V2 transaction builders & CreateCommonTransaction
	txBuilders := []struct {
		name string
		call func() error
	}{
		{"CreateAccount", func() error { _, e := wallet.CreateAccount(ctx, &contractpb.AccountCreateContract{OwnerAddress: owner[:], AccountAddress: other[:]}); return e }},
		{"CreateAccount2", func() error { _, e := wallet.CreateAccount2(ctx, &contractpb.AccountCreateContract{OwnerAddress: owner[:], AccountAddress: other[:]}); return e }},
		{"UpdateAccount", func() error { _, e := wallet.UpdateAccount(ctx, &contractpb.AccountUpdateContract{OwnerAddress: owner[:], AccountName: []byte("n")}); return e }},
		{"UpdateAccount2", func() error { _, e := wallet.UpdateAccount2(ctx, &contractpb.AccountUpdateContract{OwnerAddress: owner[:], AccountName: []byte("n")}); return e }},
		{"SetAccountId", func() error { _, e := wallet.SetAccountId(ctx, &contractpb.SetAccountIdContract{OwnerAddress: owner[:], AccountId: []byte("12345678")}); return e }},
		{"AccountPermissionUpdate", func() error { _, e := wallet.AccountPermissionUpdate(ctx, &contractpb.AccountPermissionUpdateContract{OwnerAddress: owner[:]}); return e }},
		{"CreateWitness", func() error { _, e := wallet.CreateWitness(ctx, &contractpb.WitnessCreateContract{OwnerAddress: owner[:], Url: []byte("https://a.example")}); return e }},
		{"CreateWitness2", func() error { _, e := wallet.CreateWitness2(ctx, &contractpb.WitnessCreateContract{OwnerAddress: owner[:], Url: []byte("https://a.example")}); return e }},
		{"UpdateWitness", func() error { _, e := wallet.UpdateWitness(ctx, &contractpb.WitnessUpdateContract{OwnerAddress: owner[:], UpdateUrl: []byte("https://b.example")}); return e }},
		{"UpdateWitness2", func() error { _, e := wallet.UpdateWitness2(ctx, &contractpb.WitnessUpdateContract{OwnerAddress: owner[:], UpdateUrl: []byte("https://b.example")}); return e }},
		{"VoteWitnessAccount", func() error { _, e := wallet.VoteWitnessAccount(ctx, &contractpb.VoteWitnessContract{OwnerAddress: owner[:]}); return e }},
		{"WithdrawBalance", func() error { _, e := wallet.WithdrawBalance(ctx, &contractpb.WithdrawBalanceContract{OwnerAddress: owner[:]}); return e }},
		{"WithdrawBalance2", func() error { _, e := wallet.WithdrawBalance2(ctx, &contractpb.WithdrawBalanceContract{OwnerAddress: owner[:]}); return e }},
		{"UpdateBrokerage", func() error { _, e := wallet.UpdateBrokerage(ctx, &contractpb.UpdateBrokerageContract{OwnerAddress: owner[:], Brokerage: 20}); return e }},
		{"FreezeBalance", func() error { _, e := wallet.FreezeBalance(ctx, &contractpb.FreezeBalanceContract{OwnerAddress: owner[:], FrozenBalance: 1_000_000}); return e }},
		{"FreezeBalance2", func() error { _, e := wallet.FreezeBalance2(ctx, &contractpb.FreezeBalanceContract{OwnerAddress: owner[:], FrozenBalance: 1_000_000}); return e }},
		{"UnfreezeBalance", func() error { _, e := wallet.UnfreezeBalance(ctx, &contractpb.UnfreezeBalanceContract{OwnerAddress: owner[:]}); return e }},
		{"UnfreezeBalance2", func() error { _, e := wallet.UnfreezeBalance2(ctx, &contractpb.UnfreezeBalanceContract{OwnerAddress: owner[:]}); return e }},
		{"CreateAssetIssue", func() error { _, e := wallet.CreateAssetIssue(ctx, &contractpb.AssetIssueContract{OwnerAddress: owner[:], Name: []byte("T")}); return e }},
		{"CreateAssetIssue2", func() error { _, e := wallet.CreateAssetIssue2(ctx, &contractpb.AssetIssueContract{OwnerAddress: owner[:], Name: []byte("T")}); return e }},
		{"TransferAsset", func() error { _, e := wallet.TransferAsset(ctx, &contractpb.TransferAssetContract{OwnerAddress: owner[:], ToAddress: other[:], AssetName: []byte("1"), Amount: 1}); return e }},
		{"TransferAsset2", func() error { _, e := wallet.TransferAsset2(ctx, &contractpb.TransferAssetContract{OwnerAddress: owner[:], ToAddress: other[:], AssetName: []byte("1"), Amount: 1}); return e }},
		{"ParticipateAssetIssue", func() error { _, e := wallet.ParticipateAssetIssue(ctx, &contractpb.ParticipateAssetIssueContract{OwnerAddress: owner[:], ToAddress: other[:], AssetName: []byte("1"), Amount: 1}); return e }},
		{"ParticipateAssetIssue2", func() error { _, e := wallet.ParticipateAssetIssue2(ctx, &contractpb.ParticipateAssetIssueContract{OwnerAddress: owner[:], ToAddress: other[:], AssetName: []byte("1"), Amount: 1}); return e }},
		{"UnfreezeAsset", func() error { _, e := wallet.UnfreezeAsset(ctx, &contractpb.UnfreezeAssetContract{OwnerAddress: owner[:]}); return e }},
		{"UnfreezeAsset2", func() error { _, e := wallet.UnfreezeAsset2(ctx, &contractpb.UnfreezeAssetContract{OwnerAddress: owner[:]}); return e }},
		{"UpdateAsset", func() error { _, e := wallet.UpdateAsset(ctx, &contractpb.UpdateAssetContract{OwnerAddress: owner[:]}); return e }},
		{"UpdateAsset2", func() error { _, e := wallet.UpdateAsset2(ctx, &contractpb.UpdateAssetContract{OwnerAddress: owner[:]}); return e }},
		{"UpdateSetting", func() error { _, e := wallet.UpdateSetting(ctx, &contractpb.UpdateSettingContract{OwnerAddress: owner[:], ContractAddress: other[:]}); return e }},
		{"UpdateEnergyLimit", func() error { _, e := wallet.UpdateEnergyLimit(ctx, &contractpb.UpdateEnergyLimitContract{OwnerAddress: owner[:], ContractAddress: other[:]}); return e }},
		{"ClearContractABI", func() error { _, e := wallet.ClearContractABI(ctx, &contractpb.ClearABIContract{OwnerAddress: owner[:], ContractAddress: other[:]}); return e }},
		{"ExchangeCreate", func() error { _, e := wallet.ExchangeCreate(ctx, &contractpb.ExchangeCreateContract{OwnerAddress: owner[:]}); return e }},
		{"ExchangeInject", func() error { _, e := wallet.ExchangeInject(ctx, &contractpb.ExchangeInjectContract{OwnerAddress: owner[:]}); return e }},
		{"ExchangeWithdraw", func() error { _, e := wallet.ExchangeWithdraw(ctx, &contractpb.ExchangeWithdrawContract{OwnerAddress: owner[:]}); return e }},
		{"ExchangeTransaction", func() error { _, e := wallet.ExchangeTransaction(ctx, &contractpb.ExchangeTransactionContract{OwnerAddress: owner[:]}); return e }},
		{"MarketSellAsset", func() error { _, e := wallet.MarketSellAsset(ctx, &contractpb.MarketSellAssetContract{OwnerAddress: owner[:]}); return e }},
		{"MarketCancelOrder", func() error { _, e := wallet.MarketCancelOrder(ctx, &contractpb.MarketCancelOrderContract{OwnerAddress: owner[:]}); return e }},
		{"CreateCommonTransaction", func() error {
			ext, e := wallet.CreateCommonTransaction(ctx, pendingTx)
			if e != nil {
				return e
			}
			if ext == nil || !ext.GetResult().GetResult() || len(ext.Txid) != 32 {
				t.Fatalf("CreateCommonTransaction unexpected: %v", ext)
			}
			return nil
		}},
	}
	for _, tc := range txBuilders {
		if err := tc.call(); err != nil {
			t.Errorf("%s failed: %v", tc.name, err)
		}
	}
}
