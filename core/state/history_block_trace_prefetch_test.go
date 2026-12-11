package state

import (
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func makePrefetchTestTx(t *testing.T, typ corepb.Transaction_Contract_ContractType, msg proto.Message) *corepb.Transaction {
	t.Helper()
	param, err := anypb.New(msg)
	if err != nil {
		t.Fatal(err)
	}
	return &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{{
				Type:      typ,
				Parameter: param,
			}},
		},
	}
}

func TestPrefetchBlockTraceAtBatchesAccountsAndDelegations(t *testing.T) {
	witness := testAddr(0x01)
	sender := testAddr(0x11)
	recipient := testAddr(0x12)
	contractAddr := testAddr(0x13)
	delegOwner := testAddr(0x14)
	delegRecv := testAddr(0x15)
	lateSender := testAddr(0x16)

	encodeEnv := func(gen uint64) []byte {
		return encodeStateAccountV2Fields(StateAccountVersion, []byte{1}, EmptyKVRoot, gen, common.Hash{})
	}

	sysGen := uint64(1)
	contractGen := uint64(3)
	delegKey := rawdb.DelegatedResourceV2StateKey(delegOwner, delegRecv, false)
	legacyIdxKey := rawdb.DrAccountIndexLegacyStateKey(delegOwner[:])

	cold := &historyMemoCold{
		rows: []*rawdb.StateDomainChange{
			{BlockNum: 2, TxNum: 2, Seq: 1, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.SystemAccountAddress, PrevExists: true, Prev: encodeEnv(sysGen)},
			{BlockNum: 2, TxNum: 2, Seq: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: contractAddr, PrevExists: true, Prev: encodeEnv(contractGen)},
			{BlockNum: 2, TxNum: 2, Seq: 3, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: sender, PrevExists: true, Prev: encodeEnv(2)},
			{BlockNum: 2, TxNum: 2, Seq: 4, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress, Generation: sysGen, Domain: kvdomains.SystemDelegation, Key: delegKey, PrevExists: true, Prev: []byte("deleg-v2")},
			{BlockNum: 2, TxNum: 2, Seq: 5, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: common.SystemAccountAddress, Generation: sysGen, Domain: kvdomains.SystemDelegation, Key: legacyIdxKey, PrevExists: true, Prev: []byte("legacy-idx")},
			{BlockNum: 2, TxNum: 2, Seq: 6, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: contractAddr, Generation: contractGen, Domain: kvdomains.ContractMetadata, Key: contractMetaKVKey, PrevExists: true, Prev: []byte("meta")},
		},
	}
	r := newHistoryMemoReader(t, cold, true)

	blk := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				WitnessAddress: witness[:],
			},
		},
		Transactions: []*corepb.Transaction{
			makePrefetchTestTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: sender[:],
				ToAddress:    recipient[:],
				Amount:       100,
			}),
			makePrefetchTestTx(t, corepb.Transaction_Contract_TriggerSmartContract, &contractpb.TriggerSmartContract{
				OwnerAddress:    sender[:],
				ContractAddress: contractAddr[:],
			}),
			makePrefetchTestTx(t, corepb.Transaction_Contract_DelegateResourceContract, &contractpb.DelegateResourceContract{
				OwnerAddress:    delegOwner[:],
				ReceiverAddress: delegRecv[:],
				Resource:        corepb.ResourceCode_ENERGY,
				Balance:         1_000_000,
			}),
			// Tx index 3 should be excluded when maxTxs=3 (TraceTransactionContext).
			makePrefetchTestTx(t, corepb.Transaction_Contract_TransferContract, &contractpb.TransferContract{
				OwnerAddress: lateSender[:],
				ToAddress:    recipient[:],
				Amount:       50,
			}),
		},
	})

	if err := r.PrefetchBlockTraceAt(1, blk, 3, []int32{27, 35}); err != nil {
		t.Fatalf("PrefetchBlockTraceAt: %v", err)
	}
	if cold.mixed != 2 {
		t.Fatalf("expected exactly 2 batched mixed cold passes (Stage 1 accounts + Stage 2 KV), got %d", cold.mixed)
	}

	// Stage 1 must include sender/recipient/contract/delegOwner/delegRecv/system/witness,
	// and must exclude lateSender because maxTxs=3.
	stage1Owners := make(map[common.Address]bool)
	for _, q := range cold.plans[0] {
		stage1Owners[q.Owner] = true
	}
	for _, want := range []common.Address{common.SystemAccountAddress, witness, sender, recipient, contractAddr, delegOwner, delegRecv} {
		if !stage1Owners[want] {
			t.Fatalf("Stage 1 missing expected account %x", want)
		}
	}
	if stage1Owners[lateSender] {
		t.Fatalf("Stage 1 unexpectedly included tx beyond maxTxs limit: %x", lateSender)
	}

	// Stage 2 must warm SystemDelegation (V2 + legacy) and ContractMetadata into firstMemo
	// so subsequent demand reads incur 0 additional cold lookups.
	prevCalls := cold.calls
	gotDeleg, err := r.firstStateDomainChangeByKey(1, 3, rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, delegKey)
	if err != nil || gotDeleg == nil || string(gotDeleg.Prev) != "deleg-v2" {
		t.Fatalf("demand read delegKey = (%+v, %v), want deleg-v2", gotDeleg, err)
	}
	gotLegacy, err := r.firstStateDomainChangeByKey(1, 3, rawdb.StateFlatDomainKVLatest, common.SystemAccountAddress, sysGen, kvdomains.SystemDelegation, legacyIdxKey)
	if err != nil || gotLegacy == nil || string(gotLegacy.Prev) != "legacy-idx" {
		t.Fatalf("demand read legacyIdxKey = (%+v, %v), want legacy-idx", gotLegacy, err)
	}
	gotMeta, err := r.firstStateDomainChangeByKey(1, 3, rawdb.StateFlatDomainKVLatest, contractAddr, contractGen, kvdomains.ContractMetadata, contractMetaKVKey)
	if err != nil || gotMeta == nil || string(gotMeta.Prev) != "meta" {
		t.Fatalf("demand read contractMeta = (%+v, %v), want meta", gotMeta, err)
	}
	if cold.calls != prevCalls {
		t.Fatalf("expected 0 extra cold lookups after prefetch, got %d", cold.calls-prevCalls)
	}

	// Sanity-check memo entry presence directly.
	if _, ok := r.memoFirst(1, 3, snapshots.StateHistoryQuery{
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      common.SystemAccountAddress,
		Generation: sysGen,
		Domain:     kvdomains.SystemDelegation,
		Key:        delegKey,
	}); !ok {
		t.Fatal("expected SystemDelegation V2 key in firstMemo")
	}
}
