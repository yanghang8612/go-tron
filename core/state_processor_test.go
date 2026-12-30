package core

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/actuator"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	tronrawdb "github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

var transactionInfoBenchmarkSink *corepb.TransactionInfo

// TestActuatorResultFieldPolicy is deliberately exhaustive. TransactionInfo is
// a consensus-adjacent persisted carrier consumed by RPC, replay diagnostics,
// and the parallel publication oracle. A new actuator.Result field must be
// explicitly classified here so it cannot silently disappear from the receipt
// path like InternalTransactions once did.
func TestActuatorResultFieldPolicy(t *testing.T) {
	policies := map[string]string{
		"Fee":                           "transaction-info",
		"EnergyUsageTotal":              "resource-receipt",
		"EnergyPenaltyTotal":            "resource-receipt",
		"EnergyUsed":                    "resource-receipt",
		"EnergyFee":                     "resource-receipt-and-packing-fee",
		"OriginEnergyUsage":             "resource-receipt",
		"VMExecutionDuration":           "execution-only-telemetry",
		"VMRawEnergyUsage":              "execution-only-telemetry",
		"CallerEnergyLeft":              "execution-only",
		"OriginEnergyLeft":              "execution-only",
		"HasCallerEnergyLeft":           "execution-only",
		"HasOriginEnergyLeft":           "execution-only",
		"energyPreCharges":              "execution-only",
		"energyPreChargeSnap":           "execution-only",
		"hasEnergyPreChargeSnap":        "execution-only",
		"NetUsage":                      "resource-receipt",
		"NetFee":                        "resource-receipt-and-transaction-info",
		"NetFeeForBandwidth":            "packing-fee-policy",
		"AssetIssueID":                  "transaction-info-and-result",
		"WithdrawAmount":                "transaction-info-and-result",
		"UnfreezeAmount":                "transaction-info-and-result",
		"WithdrawExpireAmount":          "transaction-info-and-result",
		"CancelUnfreezeV2Amount":        "transaction-info-and-result",
		"ExchangeReceivedAmount":        "transaction-info-and-result",
		"ExchangeInjectAnotherAmount":   "transaction-info-and-result",
		"ExchangeWithdrawAnotherAmount": "transaction-info-and-result",
		"ShieldedTransactionFee":        "transaction-info-and-result",
		"ExchangeID":                    "transaction-info-and-result",
		"OrderID":                       "transaction-info-and-result",
		"OrderDetails":                  "transaction-info-and-result",
		"ContractResult":                "transaction-info",
		"ContractResultPresent":         "transaction-info-presence",
		"ContractAddress":               "transaction-info",
		"contractAddress":               "result-owned-address-storage",
		"Logs":                          "transaction-info",
		"InternalTransactions":          "transaction-info",
		"ContractRet":                   "resource-receipt-and-status",
		"ResMessage":                    "transaction-info-on-failure",
	}
	typ := reflect.TypeOf(actuator.Result{})
	if len(policies) != typ.NumField() {
		t.Fatalf("actuator.Result policy covers %d fields, struct has %d", len(policies), typ.NumField())
	}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i).Name
		if policies[field] == "" {
			t.Fatalf("actuator.Result field %q has no receipt policy", field)
		}
	}
}

// TestPersistedReceiptFieldPolicy complements the Go result policy with the
// wire schema. Upstream can add receipt fields without changing actuator.Result;
// requiring an explicit policy here prevents a generated-protobuf update from
// silently creating another always-zero persisted field.
func TestPersistedReceiptFieldPolicy(t *testing.T) {
	tests := []struct {
		name     string
		message  proto.Message
		policies map[string]string
	}{
		{
			name:    "TransactionInfo",
			message: &corepb.TransactionInfo{},
			policies: map[string]string{
				"id":                               "transaction-hash",
				"fee":                              "actuator-fee-plus-net-fee",
				"blockNumber":                      "block-context",
				"blockTimeStamp":                   "block-context",
				"contractResult":                   "actuator-result",
				"contract_address":                 "actuator-result",
				"receipt":                          "resource-receipt",
				"log":                              "actuator-result",
				"result":                           "derived-status",
				"resMessage":                       "actuator-result-on-failure",
				"assetIssueID":                     "actuator-result",
				"withdraw_amount":                  "actuator-result",
				"unfreeze_amount":                  "actuator-result",
				"internal_transactions":            "actuator-result",
				"exchange_received_amount":         "actuator-result",
				"exchange_inject_another_amount":   "actuator-result",
				"exchange_withdraw_another_amount": "actuator-result",
				"exchange_id":                      "actuator-result",
				"shielded_transaction_fee":         "actuator-result",
				"orderId":                          "actuator-result",
				"orderDetails":                     "actuator-result",
				"packingFee":                       "derived-fee-pool-policy",
				"withdraw_expire_amount":           "actuator-result",
				"cancel_unfreezeV2_amount":         "actuator-result",
			},
		},
		{
			name:    "ResourceReceipt",
			message: &corepb.ResourceReceipt{},
			policies: map[string]string{
				"energy_usage":         "actuator-result",
				"energy_fee":           "actuator-result",
				"origin_energy_usage":  "actuator-result",
				"energy_usage_total":   "actuator-result",
				"net_usage":            "bandwidth-result",
				"net_fee":              "bandwidth-result",
				"result":               "vm-contract-ret",
				"energy_penalty_total": "actuator-result",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fields := test.message.ProtoReflect().Descriptor().Fields()
			if len(test.policies) != fields.Len() {
				t.Fatalf("policy covers %d fields, wire message has %d", len(test.policies), fields.Len())
			}
			for i := 0; i < fields.Len(); i++ {
				name := string(fields.Get(i).Name())
				if test.policies[name] == "" {
					t.Fatalf("wire field %q has no persisted receipt policy", name)
				}
			}
		})
	}
}

func BenchmarkTransactionInfoLogBuild(b *testing.B) {
	contractAddr := testProcessorAddr(2)
	tx := makeTestTriggerTx(1, contractAddr, nil)
	for _, tc := range []struct {
		name       string
		logCount   int
		topicCount int
	}{
		{name: "logs_1_topics_1", logCount: 1, topicCount: 1},
		{name: "logs_4_topics_4", logCount: 4, topicCount: 4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			result := &actuator.Result{ContractRet: int32(corepb.Transaction_Result_SUCCESS)}
			result.Logs = make([]vm.Log, tc.logCount)
			for i := range result.Logs {
				result.Logs[i] = vm.Log{
					Address: contractAddr,
					Data:    bytes.Repeat([]byte{byte(i + 1)}, 64),
					Topics:  make([][]byte, tc.topicCount),
				}
				for topic := range result.Logs[i].Topics {
					result.Logs[i].Topics[topic] = bytes.Repeat([]byte{byte(topic + 1)}, 32)
				}
			}
			slot := new(transactionInfoSlot)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				transactionInfoBenchmarkSink = slot.build(tx, result, 1, 3000, false)
			}
		})
	}
}

func TestBuildTransactionInfoFromOpcodeLogTopics(t *testing.T) {
	statedb := newTestState(t)
	caller := testProcessorAddr(1)
	contractAddr := testProcessorAddr(0x80)
	statedb.GetOrCreateAccount(caller)
	// Push topic 4 through topic 1, followed by zero data size and offset, so
	// LOG4 pops the topics back in canonical topic 1 through topic 4 order.
	statedb.SetCode(contractAddr, []byte{
		0x60, 0x04,
		0x60, 0x03,
		0x60, 0x02,
		0x60, 0x01,
		0x60, 0x00,
		0x60, 0x00,
		0xa4,
		0x00,
	})

	slot := new(transactionInfoSlot)
	slot.executionLogArena.Reset()
	tvm := vm.NewTVM(statedb, nil, caller, 1, 1000, tcommon.Address{}, 1, vm.TVMConfig{})
	tvm.SetExecutionLogArena(&slot.executionLogArena)
	_, _, err := tvm.Call(caller, contractAddr, nil, 1_000_000, 0)
	if err != nil {
		t.Fatalf("execute LOG4: %v", err)
	}
	if len(tvm.Logs) != 1 {
		t.Fatalf("opcode logs = %d, want 1", len(tvm.Logs))
	}
	result := &actuator.Result{
		ContractRet: int32(corepb.Transaction_Result_SUCCESS),
		Logs:        tvm.Logs,
	}
	vm.ReleaseTVM(tvm)

	tx := makeTestTriggerTx(1, contractAddr, nil)
	info := slot.build(tx, result, 1, 3000, false)
	// The block path releases the VM's Log structs immediately after copying
	// their slice headers into TransactionInfo. Receipt topics must retain the
	// shared immutable payload without depending on that backing array.
	vm.ReleaseExecutionLogs(result.Logs)
	result.Logs = nil
	if len(info.Log) != 1 {
		t.Fatalf("receipt logs = %d, want 1", len(info.Log))
	}
	if len(info.Log[0].Topics) != 4 {
		t.Fatalf("receipt topics = %d, want 4", len(info.Log[0].Topics))
	}
	for i, topic := range info.Log[0].Topics {
		if len(topic) != 32 || topic[31] != byte(i+1) {
			t.Fatalf("topic %d = %x, want 32-byte value %d", i, topic, i+1)
		}
	}
}

func newTestState(t testing.TB) *state.StateDB {
	t.Helper()
	statedb, _ := newTestStateWithDB(t)
	return statedb
}

func newTestStateWithDB(t testing.TB) (*state.StateDB, ethdb.Database) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	statedb, err := state.New(tcommon.Hash(ethtypes.EmptyRootHash), sdb)
	if err != nil {
		t.Fatal(err)
	}
	return statedb, diskdb
}

// copyProcessBlockStateForCommit preserves Copy's materialized execution caches,
// including code retained after hot pruning, but gives each differential arm its
// own physical source/HEAD. Production speculative copies execute and revert;
// these tests additionally commit every arm, which cannot share one mutable HEAD.
func copyProcessBlockStateForCommit(t testing.TB, base *state.StateDB, source ethdb.Database) (*state.StateDB, error) {
	t.Helper()
	index := ethrawdb.NewMemoryDatabase()
	it := source.NewIterator(nil, nil)
	for it.Next() {
		if err := index.Put(bytes.Clone(it.Key()), bytes.Clone(it.Value())); err != nil {
			it.Release()
			index.Close()
			return nil, err
		}
	}
	err := it.Error()
	it.Release()
	if err != nil {
		index.Close()
		return nil, err
	}
	cp, err := base.Copy()
	if err != nil {
		index.Close()
		return nil, err
	}
	cp.SetAccountKVIndexStore(index)
	// Full-set reconstruction is independent of each arm's incremental delta
	// capture. Check both its initial cut and the final persisted cut, without
	// changing either expected digest or the existing serial/parallel assertions.
	verify := func() {
		rebuilt, err := snapshots.RebuildLatestMuHash(index)
		if err != nil {
			t.Errorf("physical source rebuild: %v", err)
			return
		}
		head, present, err := tronrawdb.ReadStateCommitmentHead(index)
		if err != nil || !present {
			t.Errorf("physical source HEAD: present=%v err=%v", present, err)
			return
		}
		root, hasRoot, err := tronrawdb.ReadLatestDomainCommitmentRoot(index)
		if err != nil || !hasRoot || root != head.Root || head.Root != tcommon.Hash(rebuilt.Digest) || head.State != rebuilt.State {
			t.Errorf("physical source/HEAD/full-set oracle differs: present=%v err=%v root=%x head=%x rebuilt=%x", hasRoot, err, root, head.Root, rebuilt.Digest)
		}
	}
	verify()
	t.Cleanup(func() { verify(); index.Close() })
	return cp, nil
}

func testProcessorAddr(b byte) tcommon.Address {
	var addr tcommon.Address
	addr[0] = 0x41
	addr[20] = b
	return addr
}

func makeTestTransferTx(from, to byte, amount int64) *types.Transaction {
	tc := &contractpb.TransferContract{
		OwnerAddress: testProcessorAddr(from).Bytes(),
		ToAddress:    testProcessorAddr(to).Bytes(),
		Amount:       amount,
	}
	param, _ := anypb.New(tc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferContract,
				Parameter: param,
			}},
		},
	})
}

func makeTestTransferAssetTx(from, to byte, assetName []byte, amount int64) *types.Transaction {
	contract := &contractpb.TransferAssetContract{
		OwnerAddress: testProcessorAddr(from).Bytes(),
		ToAddress:    testProcessorAddr(to).Bytes(),
		AssetName:    append([]byte(nil), assetName...),
		Amount:       amount,
	}
	param, _ := anypb.New(contract)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TransferAssetContract,
				Parameter: param,
			}},
		},
	})
}

func makeTestTriggerTx(owner byte, contractAddr tcommon.Address, data []byte) *types.Transaction {
	tsc := &contractpb.TriggerSmartContract{
		OwnerAddress:    testProcessorAddr(owner).Bytes(),
		ContractAddress: contractAddr.Bytes(),
		Data:            data,
	}
	param, _ := anypb.New(tsc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: param,
			}},
		},
	})
}

func makeTestProposalCreateTx(owner tcommon.Address, params map[int64]int64) *types.Transaction {
	pc := &contractpb.ProposalCreateContract{
		OwnerAddress: owner.Bytes(),
		Parameters:   params,
	}
	param, _ := anypb.New(pc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_ProposalCreateContract,
				Parameter: param,
			}},
		},
	})
}

func TestApplyTransaction_Transfer(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
	statedb.AddBalance(testProcessorAddr(1), 1_000_000)
	// Pre-create the recipient so this stays on the regular bandwidth path.
	statedb.CreateAccount(testProcessorAddr(2), corepb.AccountType_Normal)

	tx := makeTestTransferTx(1, 2, 300_000)
	result, err := ApplyTransaction(statedb, dynProps, tx, 3000, 3000, 1, nil, nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if result.Fee != 0 {
		t.Fatalf("fee: got %d, want 0", result.Fee)
	}
	if got := statedb.GetBalance(testProcessorAddr(1)); got != 700_000 {
		t.Fatalf("sender: got %d, want 700000", got)
	}
	if got := statedb.GetBalance(testProcessorAddr(2)); got != 300_000 {
		t.Fatalf("recipient: got %d, want 300000", got)
	}
}

func TestApplyTransaction_ValidationFails(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	// No account seeded — validation should fail
	tx := makeTestTransferTx(1, 2, 100)
	_, err := ApplyTransaction(statedb, dynProps, tx, 3000, 3000, 1, nil, nil, true, false)
	if err == nil {
		t.Fatal("expected validation error")
	}
}

func TestApplyTransaction_SurfacesCorruptRootedAccount(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	statedb, err := state.New(tcommon.Hash(ethtypes.EmptyRootHash), state.NewDatabase(disk))
	if err != nil {
		t.Fatal(err)
	}
	owner, recipient := testProcessorAddr(1), testProcessorAddr(2)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 1_000_000)
	if err := tronrawdb.WriteStateAccountLatest(disk, recipient, []byte{0x80}); err != nil {
		t.Fatal(err)
	}

	_, err = ApplyTransaction(statedb, state.NewDynamicProperties(), makeTestTransferTx(1, 2, 100), 3000, 3000, 1, nil, nil, true, false)
	if err == nil || !strings.Contains(err.Error(), "rooted state access failed") || !strings.Contains(err.Error(), "decode rooted account envelope") {
		t.Fatalf("apply error = %v, want rooted account corruption", err)
	}
}

func TestApplyTransactionRejectsTruncatedLegacyAssetForNewRecipient(t *testing.T) {
	const tokenID = int64(1_000_001)
	assetName := []byte("TRUNC")
	owner, recipient := testProcessorAddr(1), testProcessorAddr(2)
	statedb := newTestState(t)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 10_000_000)
	statedb.SetTRC10BalanceLegacyAndV2(owner, assetName, tokenID, 500)
	asset := &contractpb.AssetIssueContract{
		Id:           "1000001",
		OwnerAddress: owner.Bytes(),
		Name:         assetName,
	}
	if err := statedb.WriteAssetIssueByName(assetName, asset); err != nil {
		t.Fatal(err)
	}
	legacyKey := append([]byte{0x02}, assetName...)
	raw, ok, err := statedb.SystemKVGet(kvdomains.SystemAsset, legacyKey)
	if err != nil || !ok || len(raw) < 2 {
		t.Fatalf("legacy metadata: ok=%v len=%d err=%v", ok, len(raw), err)
	}
	if err := statedb.SystemKVPut(kvdomains.SystemAsset, legacyKey, append([]byte(nil), raw[:len(raw)-1]...)); err != nil {
		t.Fatal(err)
	}

	_, err = ApplyTransaction(statedb, state.NewDynamicProperties(), makeTestTransferAssetTx(1, 2, assetName, 100), 3000, 3000, 1, nil, nil, true, false)
	if err == nil || !strings.Contains(err.Error(), "rooted state access failed") || !strings.Contains(err.Error(), "decode asset metadata") || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("apply error = %v, want truncated asset corruption", err)
	}
	if statedb.AccountExists(recipient) {
		t.Fatal("failed transfer created the recipient")
	}
}

func TestApplyTransactionRejectsCorruptExistingWitness(t *testing.T) {
	owner := testProcessorAddr(1)
	statedb := newTestState(t)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 10_000_000)
	key := tronrawdb.WitnessCapsuleStateKey(owner)
	corrupt := []byte{0x80}
	if err := statedb.SetAccountKV(owner, kvdomains.WitnessCapsule, key, corrupt); err != nil {
		t.Fatal(err)
	}
	contract := &contractpb.WitnessCreateContract{OwnerAddress: owner.Bytes(), Url: []byte("https://witness.invalid")}
	param, _ := anypb.New(contract)
	tx := types.NewTransactionFromPB(&corepb.Transaction{RawData: &corepb.TransactionRaw{
		Expiration: 60_000,
		Contract: []*corepb.Transaction_Contract{{
			Type:      corepb.Transaction_Contract_WitnessCreateContract,
			Parameter: param,
		}},
	}})

	_, err := ApplyTransaction(statedb, state.NewDynamicProperties(), tx, 3000, 3000, 1, nil, nil, true, false)
	if err == nil || !strings.Contains(err.Error(), "rooted state access failed") || !strings.Contains(err.Error(), "read witness") {
		t.Fatalf("apply error = %v, want witness corruption", err)
	}
	raw, ok, readErr := statedb.GetAccountKV(owner, kvdomains.WitnessCapsule, key)
	if readErr != nil || !ok || !bytes.Equal(raw, corrupt) {
		t.Fatalf("witness row after rejection = %x ok=%v err=%v", raw, ok, readErr)
	}
}

func TestApplyTransaction_InBlockPreConsensusSkipsResultSizeGate(t *testing.T) {
	run := func(consensusLogicOptimization bool) error {
		statedb := newTestState(t)
		dynProps := state.NewDynamicProperties()
		dynProps.SetConsensusLogicOptimization(consensusLogicOptimization)

		statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
		statedb.AddBalance(testProcessorAddr(1), 20_000_000)
		statedb.CreateAccount(testProcessorAddr(2), corepb.AccountType_Normal)

		tx := makeTestTransferTx(1, 2, 1)
		tx.Proto().RawData.Expiration = 1001
		padTxDataToLargestValidSize(t, tx)

		_, err := applyTransaction(
			statedb, dynProps, tx, 1000, true, HeadSlot(1000, 0), 2000, 1,
			nil, nil, params.DefaultBlockNumForEnergyLimit, tcommon.Hash{}, tcommon.Address{}, true, false, true, nil, nil,
		)
		return err
	}

	if err := run(false); err != nil {
		t.Fatalf("pre-consensus in-block transaction rejected: %v", err)
	}
	if err := run(true); !errors.Is(err, ErrTransactionTooLarge) {
		t.Fatalf("expected post-consensus result-size rejection, got %v", err)
	}
}

// TestApplyTransaction_InBlockExpirationLowerBound pins java Manager.validateCommon's
// in-block expiration LOWER bound (active once consensus_logic_optimization is on):
// the tx must not be expired as of the next block slot. With prevBlockTime=1000 and
// StateFlag=0, nextSlotTime = 1000 + 1*3000 = 4000, so an expiration in (1000, 4000)
// is accepted with the flag off but rejected with it on.
func TestApplyTransaction_InBlockExpirationLowerBound(t *testing.T) {
	run := func(clo bool, expiration int64) error {
		statedb := newTestState(t)
		dynProps := state.NewDynamicProperties()
		dynProps.SetConsensusLogicOptimization(clo)
		statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
		statedb.AddBalance(testProcessorAddr(1), 20_000_000)
		statedb.CreateAccount(testProcessorAddr(2), corepb.AccountType_Normal)

		tx := makeTestTransferTx(1, 2, 1)
		tx.Proto().RawData.Expiration = expiration
		_, err := applyTransaction(
			statedb, dynProps, tx, 1000, true, HeadSlot(1000, 0), 2000, 1,
			nil, nil, params.DefaultBlockNumForEnergyLimit, tcommon.Hash{}, tcommon.Address{}, true, false, true, nil, nil,
		)
		return err
	}

	if err := run(false, 2000); err != nil {
		t.Fatalf("CLO off: sub-slot expiration must pass (base bound only), got %v", err)
	}
	if err := run(true, 2000); !errors.Is(err, ErrTransactionExpiration) {
		t.Fatalf("CLO on: expiration < nextSlotTime must be rejected, got %v", err)
	}
	if err := run(true, 5000); err != nil {
		t.Fatalf("CLO on: expiration >= nextSlotTime must pass, got %v", err)
	}
}

// TestApplyTransaction_RejectsOversizedResult pins java BandwidthProcessor
// .consume's always-on (in-block) getResultSerializedSize() > 64*contractCount
// reject. A normal/no ret passes; a result padded past 64 bytes is rejected.
func TestApplyTransaction_RejectsOversizedResult(t *testing.T) {
	run := func(orderIDLen int) error {
		statedb := newTestState(t)
		dynProps := state.NewDynamicProperties()
		statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
		statedb.AddBalance(testProcessorAddr(1), 20_000_000)
		statedb.CreateAccount(testProcessorAddr(2), corepb.AccountType_Normal)

		tx := makeTestTransferTx(1, 2, 1)
		if orderIDLen > 0 {
			tx.Proto().Ret = []*corepb.Transaction_Result{{OrderId: make([]byte, orderIDLen)}}
		}
		_, err := applyTransaction(
			statedb, dynProps, tx, 1000, true, HeadSlot(1000, 0), 2000, 1,
			nil, nil, params.DefaultBlockNumForEnergyLimit, tcommon.Hash{}, tcommon.Address{}, true, false, true, nil, nil,
		)
		return err
	}

	if err := run(0); err != nil {
		t.Fatalf("no ret: expected accept, got %v", err)
	}
	if err := run(100); !errors.Is(err, ErrTransactionResultTooLarge) {
		t.Fatalf("oversized ret (100-byte OrderId > 64): expected ErrTransactionResultTooLarge, got %v", err)
	}
}

func TestProcessBlock_WithTransactions(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
	statedb.AddBalance(testProcessorAddr(1), 10_000_000)
	statedb.CreateAccount(testProcessorAddr(2), corepb.AccountType_Normal)
	statedb.CreateAccount(testProcessorAddr(3), corepb.AccountType_Normal)

	// Commit the initial state so we have a clean base
	_, err := statedb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	tx1 := makeTestTransferTx(1, 2, 1_000_000)
	tx2 := makeTestTransferTx(1, 3, 2_000_000)

	witnessAddr := testProcessorAddr(0xFF)
	// Witnesses always have an account in practice (created before becoming witness)
	statedb.CreateAccount(witnessAddr, corepb.AccountType_Normal)

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3000,
				WitnessAddress: witnessAddr.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{tx1.Proto(), tx2.Proto()},
	})

	txInfos, err := ProcessBlock(statedb, dynProps, block, nil, nil, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	_ = txInfos

	// Verify: sender lost 3M, recipients got 1M and 2M
	if got := statedb.GetBalance(testProcessorAddr(1)); got != 7_000_000 {
		t.Fatalf("sender: got %d, want 7000000", got)
	}
	if got := statedb.GetBalance(testProcessorAddr(2)); got != 1_000_000 {
		t.Fatalf("recipient 2: got %d, want 1000000", got)
	}
	if got := statedb.GetBalance(testProcessorAddr(3)); got != 2_000_000 {
		t.Fatalf("recipient 3: got %d, want 2000000", got)
	}

	// Verify witness reward
	reward := dynProps.WitnessPayPerBlock()
	if got := statedb.GetAllowance(witnessAddr); got != reward {
		t.Fatalf("witness reward: got %d, want %d", got, reward)
	}
}

func TestProcessBlock_PassesGenesisHashToProposalValidation(t *testing.T) {
	nileGenesisHash := tcommon.HexToHash("0000000000000000d698d4192c56cb6be724a558448e2684802de4d6cd8690dc")
	type historicalProposalCase struct {
		name        string
		blockNumber int64
		proposal    map[int64]int64
	}
	cases := []historicalProposalCase{
		{
			name:        "shielded transaction",
			blockNumber: 1_628_391,
			proposal:    map[int64]int64{27: 1},
		},
		{
			name:        "shielded TRC20",
			blockNumber: 6_360_101,
			proposal:    map[int64]int64{39: 1},
		},
	}

	run := func(tc historicalProposalCase, genesisHash tcommon.Hash) error {
		diskdb := ethrawdb.NewMemoryDatabase()
		statedb, err := state.New(tcommon.Hash(ethtypes.EmptyRootHash), state.NewDatabase(diskdb))
		if err != nil {
			t.Fatal(err)
		}
		dynProps := state.NewDynamicProperties()
		owner := testProcessorAddr(1)
		statedb.CreateAccount(owner, corepb.AccountType_Normal)
		statedb.PutWitness(owner, "http://w.com")

		tx := makeTestProposalCreateTx(owner, tc.proposal)
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:    tc.blockNumber,
					Timestamp: 3_000,
				},
			},
			Transactions: []*corepb.Transaction{tx.Proto()},
		})
		_, err = ProcessBlock(statedb, dynProps, block, diskdb, []tcommon.Address{owner}, 0, false, genesisHash)
		return err
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := run(tc, tcommon.Hash{}); err == nil {
				t.Fatal("expected historical proposal to fail without the Nile genesis hash")
			}
			if err := run(tc, nileGenesisHash); err != nil {
				t.Fatalf("Nile historical proposal rejected: %v", err)
			}
		})
	}
}

func TestProcessBlock_FailingTxRevertsState(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
	statedb.AddBalance(testProcessorAddr(1), 100)

	// tx tries to transfer 200 — should fail validation
	tx := makeTestTransferTx(1, 2, 200)

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    1,
				Timestamp: 3000,
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})

	_, err := ProcessBlock(statedb, dynProps, block, nil, nil, 0, false)
	if err == nil {
		t.Fatal("expected error for invalid transaction")
	}

	// Balance should be unchanged
	if got := statedb.GetBalance(testProcessorAddr(1)); got != 100 {
		t.Fatalf("balance should be unchanged: got %d, want 100", got)
	}
}

func TestApplyTransaction_ReturnsResult(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
	statedb.AddBalance(testProcessorAddr(1), 1_000_000)

	tx := makeTestTransferTx(1, 2, 300_000)
	result, err := ApplyTransaction(statedb, dynProps, tx, 3000, 3000, 1, nil, nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil {
		t.Fatal("expected non-nil result")
	}
	if result.ContractRet != 1 {
		t.Fatalf("expected ContractRet=1, got %d", result.ContractRet)
	}
}

// makeExchangeTransactionTx builds a syntactically valid
// ExchangeTransactionContract transaction. Used by the v33 fork-gated
// reject tests below.
func makeExchangeTransactionTx(owner byte) *types.Transaction {
	tc := &contractpb.ExchangeTransactionContract{
		OwnerAddress: testProcessorAddr(owner).Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        100_000,
		Expected:     1,
	}
	param, _ := anypb.New(tc)
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 1_700_000_060_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_ExchangeTransactionContract,
				Parameter: param,
			}},
		},
	})
}

// TestApplyTransaction_ExchangeRejectedAfterFork seeds the v33 fork bitmap
// at quorum and asserts that an ExchangeTransactionContract is rejected at
// the block-apply path with the master-aligned error string. Mirrors
// java-tron Manager.rejectExchangeTransaction (PR #6507).
func TestApplyTransaction_ExchangeRejectedAfterFork(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties() // maintenance_time_interval defaults to 21_600_000

	db := ethrawdb.NewMemoryDatabase()
	// Seed v33 votes at quorum: 70% of 27 witnesses = ceil(18.9) = 19.
	stats := make([]byte, 27)
	for i := 0; i < 19; i++ {
		stats[i] = forks.VoteUpgrade
	}
	statedb.WriteForkStats(33, stats)

	tx := makeExchangeTransactionTx(1)
	// blockTime well past the v33 HardForkTime ceiling.
	_, err := ApplyTransaction(statedb, dynProps, tx, 1_700_000_000_000, 1_700_000_000_000, 1, db, nil, false, false)
	if !errors.Is(err, ErrExchangeRejected) {
		t.Fatalf("expected ErrExchangeRejected, got %v", err)
	}

	dynProps.SetAllowHardenExchangeCalculation(true)
	dynProps.SetAllowSameTokenName(true)
	owner := testProcessorAddr(1)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 3_000_000_000)
	if err := statedb.WriteExchangeV2(&corepb.Exchange{
		ExchangeId: 1, CreatorAddress: owner.Bytes(),
		FirstTokenId: []byte("_"), FirstTokenBalance: 1_000_000_000,
		SecondTokenId: []byte("1000001"), SecondTokenBalance: 500_000,
	}); err != nil {
		t.Fatal(err)
	}
	result, err := ApplyTransaction(statedb, dynProps, tx, 1_700_000_000_000, 1_700_000_000_000, 1, db, nil, true, false)
	if err != nil {
		t.Fatalf("apply valid swap after TIP-836: %v", err)
	}
	if result.ExchangeReceivedAmount <= 0 || statedb.GetTRC10Balance(owner, 1_000_001) != result.ExchangeReceivedAmount {
		t.Fatalf("swap output %d does not match the credited balance", result.ExchangeReceivedAmount)
	}
}

func TestApplyTransaction_ExchangeNileUsesVersion34(t *testing.T) {
	run := func(t *testing.T, passedVersion int32) error {
		t.Helper()
		statedb := newTestState(t)
		dynProps := state.NewDynamicProperties()
		db := ethrawdb.NewMemoryDatabase()
		stats := make([]byte, 27)
		for i := 0; i < 22; i++ { // v34 requires ceil(80% * 27) = 22
			stats[i] = forks.VoteUpgrade
		}
		statedb.WriteForkStats(passedVersion, stats)

		_, err := applyTransaction(
			statedb, dynProps, makeExchangeTransactionTx(1),
			1_700_000_000_000, true, 0, 1_700_000_000_000, 1,
			db, nil, params.DefaultBlockNumForEnergyLimit, params.NileGenesisHash,
			tcommon.Address{}, false, false, true, nil, nil,
		)
		return err
	}

	// Historical Nile version 33 was release-v4.8.1, before the exchange
	// disable patch. The transaction may fail later because this focused test
	// does not seed exchange state, but it must not hit the fork rejection.
	if err := run(t, 33); errors.Is(err, ErrExchangeRejected) {
		t.Fatalf("historical Nile v33 must allow exchange transaction, got %v", err)
	}

	if err := run(t, 34); !errors.Is(err, ErrExchangeRejected) {
		t.Fatalf("Nile v34 must reject exchange transaction, got %v", err)
	}
}

// TestApplyTransaction_ExchangePassesPreFork asserts that with no v33
// votes, the early reject does not fire — preserving replay safety for
// historical pre-fork blocks. Whether the actuator itself succeeds is
// unrelated to this gate; the test only locks in that the early-return
// path is gated.
func TestApplyTransaction_ExchangePassesPreFork(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	db := ethrawdb.NewMemoryDatabase()
	// No fork stats written → PassVersion returns false.

	tx := makeExchangeTransactionTx(1)
	_, err := ApplyTransaction(statedb, dynProps, tx, 1_700_000_000_000, 1_700_000_000_000, 1, db, nil, false, false)
	// The actuator can fail later for unrelated reasons (no exchange
	// state seeded); the only thing we care about here is that the
	// failure mode is NOT the v33 early reject.
	if errors.Is(err, ErrExchangeRejected) {
		t.Fatalf("pre-fork exchange tx must not hit the v33 early reject; got %v", err)
	}
}

func TestProcessBlock_RejectsRetCountGreaterThanContractCountWhenOptimized(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()
	dynProps.SetConsensusLogicOptimization(true)

	statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
	statedb.AddBalance(testProcessorAddr(1), 1_000_000)
	statedb.CreateAccount(testProcessorAddr(2), corepb.AccountType_Normal)

	tx := makeTestTransferTx(1, 2, 1)
	tx.Proto().Ret = []*corepb.Transaction_Result{
		{Ret: corepb.Transaction_Result_SUCESS},
		{Ret: corepb.Transaction_Result_SUCESS},
	}

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    1,
				Timestamp: 3000,
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})

	_, err := ProcessBlock(statedb, dynProps, block, nil, nil, 0, false)
	if !errors.Is(err, ErrTransactionRetCount) {
		t.Fatalf("expected ErrTransactionRetCount, got %v", err)
	}
}

func TestProcessBlock_RejectsVMContractRetMismatch(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()
	dynProps.SetAllowCreationOfContracts(true)

	owner := testProcessorAddr(1)
	contractAddr := testProcessorAddr(2)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 100_000_000)
	statedb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:   owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	})
	statedb.SetCode(contractAddr, []byte{0x00}) // STOP

	tsc := &contractpb.TriggerSmartContract{
		OwnerAddress:    owner.Bytes(),
		ContractAddress: contractAddr.Bytes(),
	}
	param, err := anypb.New(tsc)
	if err != nil {
		t.Fatal(err)
	}
	tx := types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Expiration: 60_000,
			FeeLimit:   10_000_000,
			Contract: []*corepb.Transaction_Contract{{
				Type:      corepb.Transaction_Contract_TriggerSmartContract,
				Parameter: param,
			}},
		},
		Ret: []*corepb.Transaction_Result{{
			ContractRet: corepb.Transaction_Result_REVERT,
		}},
	})

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    1,
				Timestamp: 3000,
			},
		},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})

	_, err = ProcessBlock(statedb, dynProps, block, nil, nil, 0, false)
	if !errors.Is(err, ErrTransactionRetMismatch) {
		t.Fatalf("expected ErrTransactionRetMismatch, got %v", err)
	}
	if got := statedb.GetBalance(owner); got != 100_000_000 {
		t.Fatalf("failed block must roll back state: owner balance got %d, want 100000000", got)
	}
}

func TestProcessBlock_ReturnsTransactionInfos(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	statedb.CreateAccount(testProcessorAddr(1), corepb.AccountType_Normal)
	statedb.AddBalance(testProcessorAddr(1), 10_000_000)
	_, err := statedb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	tx1 := makeTestTransferTx(1, 2, 1_000_000)
	tx2 := makeTestTransferTx(1, 3, 2_000_000)
	witnessAddr := testProcessorAddr(0xFF)
	statedb.CreateAccount(witnessAddr, corepb.AccountType_Normal)

	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      3000,
				WitnessAddress: witnessAddr.Bytes(),
			},
		},
		Transactions: []*corepb.Transaction{tx1.Proto(), tx2.Proto()},
	})

	txInfos, err := ProcessBlock(statedb, dynProps, block, nil, nil, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(txInfos) != 2 {
		t.Fatalf("expected 2 txInfos, got %d", len(txInfos))
	}
	for i, info := range txInfos {
		if info.BlockNumber != 1 {
			t.Fatalf("txInfo[%d] blockNumber: got %d, want 1", i, info.BlockNumber)
		}
		if info.BlockTimeStamp != 3000 {
			t.Fatalf("txInfo[%d] blockTimeStamp: got %d, want 3000", i, info.BlockTimeStamp)
		}
		if len(info.Id) == 0 {
			t.Fatalf("txInfo[%d] has empty ID", i)
		}
	}
	if txInfos[0] == txInfos[1] || txInfos[0].Receipt == txInfos[1].Receipt {
		t.Fatal("transaction info slots alias each other's fixed-size messages")
	}
	secondIDFirstByte := txInfos[1].Id[0]
	txInfos[0].Id[0] ^= 0xff
	if txInfos[1].Id[0] != secondIDFirstByte {
		t.Fatal("transaction IDs share mutable backing storage")
	}
	txInfos[0].ContractResult[0] = []byte{1}
	if len(txInfos[1].ContractResult[0]) != 0 {
		t.Fatal("contract-result cells share mutable backing storage")
	}
	txInfos[0].Receipt.EnergyFee = 99
	if txInfos[1].Receipt.EnergyFee == 99 {
		t.Fatal("resource receipts share mutable backing storage")
	}
}

func TestTransactionInfoSlotOwnsContractAddress(t *testing.T) {
	tx := makeTestTriggerTx(1, testProcessorAddr(2), nil)
	firstAddress := testProcessorAddr(3)
	secondAddress := testProcessorAddr(4)
	sharedResultAddress := firstAddress.Bytes()
	result := &actuator.Result{ContractAddress: sharedResultAddress}
	var firstSlot, secondSlot transactionInfoSlot
	firstInfo := firstSlot.build(tx, result, 1, 3_000, false)

	copy(sharedResultAddress, secondAddress.Bytes())
	secondInfo := secondSlot.build(tx, result, 1, 3_000, false)
	if !bytes.Equal(firstInfo.ContractAddress, firstAddress.Bytes()) {
		t.Fatalf("first slot contract address = %x, want %x", firstInfo.ContractAddress, firstAddress)
	}
	if !bytes.Equal(secondInfo.ContractAddress, secondAddress.Bytes()) {
		t.Fatalf("second slot contract address = %x, want %x", secondInfo.ContractAddress, secondAddress)
	}
}

func TestProcessBlock_CanDiscardTransactionInfosAfterValidation(t *testing.T) {
	statedb := newTestState(t)
	dynProps := state.NewDynamicProperties()

	owner := testProcessorAddr(1)
	receiver := testProcessorAddr(2)
	witness := testProcessorAddr(0xff)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 10_000_000)
	statedb.CreateAccount(receiver, corepb.AccountType_Normal)
	statedb.CreateAccount(witness, corepb.AccountType_Normal)
	if _, err := statedb.Commit(); err != nil {
		t.Fatal(err)
	}

	tx := makeTestTransferTx(1, 2, 1_000_000)
	block := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number:         1,
			Timestamp:      3000,
			WitnessAddress: witness.Bytes(),
		}},
		Transactions: []*corepb.Transaction{tx.Proto()},
	})
	batch := new(transactionInfoBatch)
	txInfos, _, err := processBlock(
		statedb, dynProps, block, nil, nil, 0,
		params.DefaultBlockNumForEnergyLimit, false, tcommon.Hash{}, nil, nil,
		nil, nil, batch, false, -1, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	if txInfos != nil {
		t.Fatalf("discarded transaction infos = %+v, want nil", txInfos)
	}
	if len(batch.slots) != 1 {
		t.Fatalf("execution scratch slots = %d, want 1", len(batch.slots))
	}
	if got := statedb.GetBalance(owner); got != 9_000_000 {
		t.Fatalf("owner balance = %d, want 9000000", got)
	}
	if got := statedb.GetBalance(receiver); got != 1_000_000 {
		t.Fatalf("receiver balance = %d, want 1000000", got)
	}
}

func TestBuildTransactionInfo_PackingFee(t *testing.T) {
	tx := makeTestTransferTx(1, 2, 100)

	result := &actuator.Result{
		NetFee:             123,
		NetFeeForBandwidth: true,
		EnergyFee:          456,
		ContractRet:        int32(corepb.Transaction_Result_SUCCESS),
	}
	info := buildTransactionInfo(tx, result, 1, 3000, true)
	if info.PackingFee != 579 {
		t.Fatalf("packingFee: got %d, want 579", info.PackingFee)
	}

	info = buildTransactionInfo(tx, result, 1, 3000, false)
	if info.PackingFee != 0 {
		t.Fatalf("packingFee without support_transaction_fee_pool: got %d, want 0", info.PackingFee)
	}

	result.NetFeeForBandwidth = false
	info = buildTransactionInfo(tx, result, 1, 3000, true)
	if info.PackingFee != 456 {
		t.Fatalf("packingFee must exclude create-account net fee: got %d, want 456", info.PackingFee)
	}

	result.ContractRet = int32(corepb.Transaction_Result_OUT_OF_TIME)
	info = buildTransactionInfo(tx, result, 1, 3000, true)
	if info.PackingFee != 0 {
		t.Fatalf("packingFee must exclude OUT_OF_TIME energy fee: got %d, want 0", info.PackingFee)
	}
}

func TestBuildTransactionInfo_IncludesEmptyVMContractResult(t *testing.T) {
	contractAddr := testProcessorAddr(2)
	tx := makeTestTriggerTx(1, contractAddr, nil)
	result := &actuator.Result{
		ContractRet:           int32(corepb.Transaction_Result_OUT_OF_TIME),
		ContractResult:        []byte{},
		ContractResultPresent: true,
		ResMessage:            []byte("Already Time Out"),
	}

	info := buildTransactionInfo(tx, result, 1, 3000, false)
	if len(info.ContractResult) != 1 {
		t.Fatalf("contractResult entries: got %d, want 1", len(info.ContractResult))
	}
	if len(info.ContractResult[0]) != 0 {
		t.Fatalf("contractResult[0] length: got %d, want 0", len(info.ContractResult[0]))
	}
	if got := info.Receipt.Result; got != corepb.Transaction_Result_OUT_OF_TIME {
		t.Fatalf("receipt result: got %s, want OUT_OF_TIME", got)
	}
	if got := string(info.ResMessage); got != "Already Time Out" {
		t.Fatalf("resMessage: got %q", got)
	}
}

func TestBuildTransactionInfo_NonVMReceiptShapeMatchesJavaTron(t *testing.T) {
	tx := makeTestTransferTx(1, 2, 100)
	result := &actuator.Result{
		ContractRet: int32(corepb.Transaction_Result_SUCCESS),
	}

	info := buildTransactionInfo(tx, result, 1, 3000, false)
	if got := info.Receipt.Result; got != corepb.Transaction_Result_DEFAULT {
		t.Fatalf("receipt result: got %s, want DEFAULT", got)
	}
	if len(info.ContractResult) != 1 {
		t.Fatalf("contractResult entries: got %d, want 1", len(info.ContractResult))
	}
	if len(info.ContractResult[0]) != 0 {
		t.Fatalf("contractResult[0] length: got %d, want 0", len(info.ContractResult[0]))
	}
}

func TestBuildTransactionInfo_VMReceiptAndLogShapeMatchesJavaTron(t *testing.T) {
	contractAddr := testProcessorAddr(2)
	tx := makeTestTriggerTx(1, contractAddr, []byte{0x12, 0x34})
	result := &actuator.Result{
		ContractRet:           int32(corepb.Transaction_Result_SUCCESS),
		EnergyPenaltyTotal:    19,
		ContractResultPresent: true,
		ContractResult:        []byte{0xab},
		ContractAddress:       contractAddr.Bytes(),
		Logs: []vm.Log{{
			Address: contractAddr,
			Data:    []byte{0xcd},
			Topics:  [][]byte{{0x01}},
		}},
		InternalTransactions: []*corepb.InternalTransaction{{
			Hash:              []byte{0x01},
			CallerAddress:     testProcessorAddr(1).Bytes(),
			TransferToAddress: contractAddr.Bytes(),
			CallValueInfo: []*corepb.InternalTransaction_CallValueInfo{{
				CallValue: 7,
			}},
			Note: []byte("call"),
		}},
	}

	info := buildTransactionInfo(tx, result, 1, 3000, false)
	if got := info.Receipt.Result; got != corepb.Transaction_Result_SUCCESS {
		t.Fatalf("receipt result: got %s, want SUCCESS", got)
	}
	if got := info.Receipt.EnergyPenaltyTotal; got != 19 {
		t.Fatalf("receipt energy penalty total: got %d, want 19", got)
	}
	if len(info.ContractResult) != 1 || string(info.ContractResult[0]) != string([]byte{0xab}) {
		t.Fatalf("contractResult: got %x, want ab", info.ContractResult)
	}
	if string(info.ContractAddress) != string(contractAddr.Bytes()) {
		t.Fatalf("contract_address: got %x, want %x", info.ContractAddress, contractAddr.Bytes())
	}
	if len(info.Log) != 1 {
		t.Fatalf("logs: got %d, want 1", len(info.Log))
	}
	wantLogAddress := contractAddr.Bytes()[1:]
	if string(info.Log[0].Address) != string(wantLogAddress) {
		t.Fatalf("log address: got %x, want %x", info.Log[0].Address, wantLogAddress)
	}
	if len(info.Log[0].Topics) != 1 || string(info.Log[0].Topics[0]) != string([]byte{0x01}) {
		t.Fatalf("log topics: got %x, want 01", info.Log[0].Topics)
	}
	if len(info.InternalTransactions) != 1 || !proto.Equal(info.InternalTransactions[0], result.InternalTransactions[0]) {
		t.Fatalf("internal_transactions: got %+v, want exact VM result", info.InternalTransactions)
	}
	if cap(info.InternalTransactions) != len(info.InternalTransactions) {
		t.Fatal("internal transaction view exposes arena spare capacity")
	}
}

func TestFilterTransactionInfoInternalTransactionsMatchesJavaConfig(t *testing.T) {
	makeInfo := func() []*corepb.TransactionInfo {
		return []*corepb.TransactionInfo{{
			InternalTransactions: []*corepb.InternalTransaction{
				{Note: []byte("call")},
				{Note: []byte("freezeForEnergy")},
				{Note: []byte("cancelAllUnfreezeV2"), Extra: `{"BANDWIDTH":1,"ENERGY":2,"TRON_POWER":3}`},
				{Note: []byte("suicide")},
			},
		}}
	}

	t.Run("disabled", func(t *testing.T) {
		infos := makeInfo()
		filterTransactionInfoInternalTransactions(infos, false, true, true)
		if infos[0].InternalTransactions != nil {
			t.Fatalf("disabled persistence retained %+v", infos[0].InternalTransactions)
		}
	})

	t.Run("basic_only", func(t *testing.T) {
		infos := makeInfo()
		filterTransactionInfoInternalTransactions(infos, true, false, true)
		got := infos[0].InternalTransactions
		if len(got) != 2 || string(got[0].Note) != "call" || string(got[1].Note) != "suicide" {
			t.Fatalf("basic filter = %+v, want call/suicide", got)
		}
		if cap(got) != len(got) {
			t.Fatalf("basic filtered view exposes spare capacity: len=%d cap=%d", len(got), cap(got))
		}
	})

	t.Run("featured_without_cancel_details", func(t *testing.T) {
		infos := makeInfo()
		filterTransactionInfoInternalTransactions(infos, true, true, false)
		got := infos[0].InternalTransactions
		if len(got) != 4 || got[2].Extra != "" {
			t.Fatalf("featured filter = %+v, want all records and empty cancel Extra", got)
		}
	})

	t.Run("featured_with_cancel_details", func(t *testing.T) {
		infos := makeInfo()
		filterTransactionInfoInternalTransactions(infos, true, true, true)
		got := infos[0].InternalTransactions
		if len(got) != 4 || got[2].Extra != `{"BANDWIDTH":1,"ENERGY":2,"TRON_POWER":3}` {
			t.Fatalf("featured detailed filter = %+v", got)
		}
	})
}

func TestBuildTransactionInfoMapsEveryActuatorCarrier(t *testing.T) {
	contractAddr := testProcessorAddr(2)
	tx := makeTestTriggerTx(1, contractAddr, []byte{0x12})
	internal := &corepb.InternalTransaction{Hash: []byte{0x44}, Note: []byte("call")}
	detail := &corepb.MarketOrderDetail{
		MakerOrderId:     []byte{0x51},
		TakerOrderId:     []byte{0x52},
		FillSellQuantity: 53,
		FillBuyQuantity:  54,
	}
	result := &actuator.Result{
		Fee:                           101,
		EnergyUsageTotal:              4,
		EnergyPenaltyTotal:            8,
		EnergyUsed:                    1,
		EnergyFee:                     2,
		OriginEnergyUsage:             3,
		NetUsage:                      5,
		NetFee:                        6,
		NetFeeForBandwidth:            true,
		AssetIssueID:                  "7",
		WithdrawAmount:                15,
		UnfreezeAmount:                16,
		WithdrawExpireAmount:          28,
		CancelUnfreezeV2Amount:        map[string]int64{"ENERGY": 29},
		ExchangeReceivedAmount:        18,
		ExchangeInjectAnotherAmount:   19,
		ExchangeWithdrawAnotherAmount: 20,
		ShieldedTransactionFee:        22,
		ExchangeID:                    21,
		OrderID:                       []byte{0x25},
		OrderDetails:                  []*corepb.MarketOrderDetail{detail},
		ContractResult:                []byte{0xaa},
		ContractResultPresent:         true,
		ContractAddress:               contractAddr.Bytes(),
		Logs: []vm.Log{{
			Address: contractAddr,
			Data:    []byte{0xbb},
			Topics:  [][]byte{{0xcc}},
		}},
		InternalTransactions: []*corepb.InternalTransaction{internal},
		ContractRet:          int32(corepb.Transaction_Result_REVERT),
		ResMessage:           []byte("failed"),
	}
	hash := tx.Hash()
	want := &corepb.TransactionInfo{
		Id:              hash[:],
		Fee:             107,
		BlockNumber:     30,
		BlockTimeStamp:  31,
		ContractResult:  [][]byte{{0xaa}},
		ContractAddress: contractAddr.Bytes(),
		Receipt: &corepb.ResourceReceipt{
			EnergyUsage:        1,
			EnergyFee:          2,
			OriginEnergyUsage:  3,
			EnergyUsageTotal:   4,
			NetUsage:           5,
			NetFee:             6,
			Result:             corepb.Transaction_Result_REVERT,
			EnergyPenaltyTotal: 8,
		},
		Log: []*corepb.TransactionInfo_Log{{
			Address: contractAddr.Bytes()[1:],
			Data:    []byte{0xbb},
			Topics:  [][]byte{{0xcc}},
		}},
		Result:                        corepb.TransactionInfo_FAILED,
		ResMessage:                    []byte("failed"),
		AssetIssueID:                  "7",
		WithdrawAmount:                15,
		UnfreezeAmount:                16,
		InternalTransactions:          []*corepb.InternalTransaction{internal},
		ExchangeReceivedAmount:        18,
		ExchangeInjectAnotherAmount:   19,
		ExchangeWithdrawAnotherAmount: 20,
		ExchangeId:                    21,
		ShieldedTransactionFee:        22,
		OrderId:                       []byte{0x25},
		OrderDetails:                  []*corepb.MarketOrderDetail{detail},
		PackingFee:                    8,
		WithdrawExpireAmount:          28,
		CancelUnfreezeV2Amount:        map[string]int64{"ENERGY": 29},
	}
	if got := buildTransactionInfo(tx, result, 30, 31, true); !proto.Equal(got, want) {
		t.Fatalf("transaction info mapping mismatch:\n got: %v\nwant: %v", got, want)
	}
}

func TestTransactionInfoSlotReuseClearsVariableFields(t *testing.T) {
	contractAddr := testProcessorAddr(2)
	tx := makeTestTriggerTx(1, contractAddr, nil)
	slot := new(transactionInfoSlot)

	first := &actuator.Result{
		ContractRet: int32(corepb.Transaction_Result_SUCCESS),
		Logs: []vm.Log{
			{Address: contractAddr, Topics: [][]byte{{0x01}, {0x02}}, Data: []byte{0xa1}},
			{Address: contractAddr, Topics: [][]byte{{0x03}}, Data: []byte{0xa2}},
		},
		InternalTransactions: []*corepb.InternalTransaction{{Note: []byte("a")}},
	}
	info := slot.build(tx, first, 1, 3000, false)
	if len(info.Log) != 2 || len(info.InternalTransactions) != 1 || string(info.InternalTransactions[0].Note) != "a" {
		t.Fatalf("first build shape: logs=%d internal=%v", len(info.Log), info.InternalTransactions)
	}

	info = slot.build(tx, &actuator.Result{ContractRet: int32(corepb.Transaction_Result_SUCCESS)}, 2, 6000, false)
	if info.Log != nil || info.InternalTransactions != nil {
		t.Fatalf("empty reuse retained variable fields: logs=%v internal=%v", info.Log, info.InternalTransactions)
	}

	nonMainnet := tcommon.Address{0x42, 0x11}
	third := &actuator.Result{
		ContractRet: int32(corepb.Transaction_Result_SUCCESS),
		Logs: []vm.Log{{
			Address: nonMainnet,
			Data:    []byte{0xb1},
		}},
		InternalTransactions: []*corepb.InternalTransaction{{Note: []byte("b")}},
	}
	info = slot.build(tx, third, 3, 9000, false)
	if len(info.Log) != 1 || len(info.Log[0].Topics) != 0 || len(info.Log[0].Address) != tcommon.AddressLength {
		t.Fatalf("third build log shape: %+v", info.Log)
	}
	if !bytes.Equal(info.Log[0].Address, nonMainnet[:]) {
		t.Fatalf("non-mainnet log address = %x, want %x", info.Log[0].Address, nonMainnet)
	}
	if len(info.InternalTransactions) != 1 || string(info.InternalTransactions[0].Note) != "b" {
		t.Fatalf("third build internal transactions = %+v, want b", info.InternalTransactions)
	}
	if cap(info.Log) != len(info.Log) || cap(info.InternalTransactions) != len(info.InternalTransactions) {
		t.Fatal("receipt repeated fields expose spare reusable capacity")
	}
}

func TestTransactionInfoVariableFieldsDoNotAliasAcrossSlots(t *testing.T) {
	tx := makeTestTriggerTx(1, testProcessorAddr(2), nil)
	results := [2]*actuator.Result{
		{
			ContractRet: int32(corepb.Transaction_Result_SUCCESS),
			Logs:        []vm.Log{{Address: testProcessorAddr(2), Topics: [][]byte{{0x01}}}},
			InternalTransactions: []*corepb.InternalTransaction{{
				Hash: []byte{0x11}, Note: []byte("first"),
			}},
		},
		{
			ContractRet: int32(corepb.Transaction_Result_SUCCESS),
			Logs:        []vm.Log{{Address: testProcessorAddr(3), Topics: [][]byte{{0x02}}}},
			InternalTransactions: []*corepb.InternalTransaction{{
				Hash: []byte{0x22}, Note: []byte("second"),
			}},
		},
	}
	slots := make([]transactionInfoSlot, 2)
	first := slots[0].build(tx, results[0], 1, 3000, false)
	second := slots[1].build(tx, results[1], 1, 3000, false)
	secondAddress := append([]byte(nil), second.Log[0].Address...)
	first.Log[0].Address[0] ^= 0xff
	if !bytes.Equal(second.Log[0].Address, secondAddress) {
		t.Fatal("receipt log address buffers alias across transaction slots")
	}
	secondInternalHash := append([]byte(nil), second.InternalTransactions[0].Hash...)
	first.InternalTransactions[0].Hash[0] ^= 0xff
	if !bytes.Equal(second.InternalTransactions[0].Hash, secondInternalHash) {
		t.Fatal("receipt internal transactions alias across transaction slots")
	}
}

func TestApplyTransaction_IncludesMemoAndMultiSignFees(t *testing.T) {
	statedb := newTestState(t)
	dp := state.NewDynamicProperties()
	dp.SetAllowMultiSign(true)
	dp.SetMultiSignFee(10)
	dp.SetMemoFee(20)

	owner := testProcessorAddr(1)
	to := testProcessorAddr(2)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.CreateAccount(to, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 1_000_000)

	tx := makeTestTransferTx(1, 2, 100)
	tx.Proto().Signature = [][]byte{make([]byte, 65), make([]byte, 65)}
	tx.Proto().RawData.Data = []byte("memo")

	db := ethrawdb.NewMemoryDatabase()
	result, err := ApplyTransaction(statedb, dp, tx, 0, 3000, 1, db, nil, true, false)
	if err != nil {
		t.Fatalf("ApplyTransaction: %v", err)
	}
	if result.Fee != 30 {
		t.Fatalf("result fee: got %d, want 30", result.Fee)
	}
	info := buildTransactionInfo(tx, result, 1, 3000, false)
	if info.Fee != 30 {
		t.Fatalf("transaction info fee: got %d, want 30", info.Fee)
	}
	if got := statedb.GetBalance(owner); got != 1_000_000-100-30 {
		t.Fatalf("owner balance: got %d, want %d", got, int64(1_000_000-100-30))
	}
}

func TestApplyTransaction_RollsBackPreExecutionFeesOnMemoFailure(t *testing.T) {
	statedb := newTestState(t)
	dp := state.NewDynamicProperties()
	dp.SetAllowMultiSign(true)
	dp.SetMultiSignFee(100)
	dp.SetMemoFee(100)
	dp.SetAllowBlackHoleOptimization(true)

	owner := testProcessorAddr(1)
	to := testProcessorAddr(2)
	statedb.CreateAccount(owner, corepb.AccountType_Normal)
	statedb.CreateAccount(to, corepb.AccountType_Normal)
	statedb.AddBalance(owner, 150)

	tx := makeTestTransferTx(1, 2, 1)
	tx.Proto().Signature = [][]byte{make([]byte, 65), make([]byte, 65)}
	tx.Proto().RawData.Data = []byte("memo")

	db := ethrawdb.NewMemoryDatabase()
	if _, err := ApplyTransaction(statedb, dp, tx, 0, 3000, 1, db, nil, true, false); err == nil {
		t.Fatal("expected memo fee failure")
	}
	if got := statedb.GetBalance(owner); got != 150 {
		t.Fatalf("owner balance should be rolled back, got %d want 150", got)
	}
	if got := dp.BurnTrxAmount(); got != 0 {
		t.Fatalf("burn_trx_amount should be rolled back, got %d", got)
	}
}

func TestStateProcessorNilBlockAndTransactions(t *testing.T) {
	b := receivedBlock(makeTestTransferTx(1, 2, 1))
	b.Transactions()[0] = nil
	for _, block := range []*types.Block{nil, types.NewBlockFromPB(nil), b, receivedBlock(nil)} {
		if _, err := ProcessBlock(nil, nil, block, nil, nil, 0, true); err == nil {
			t.Fatal("nil block or transaction accepted")
		}
	}
	if _, err := ProcessBlockWithCallTraces(nil, nil, nil, nil, nil, nil, 0, 0, nil, nil); err == nil {
		t.Fatal("nil trace block accepted")
	}
	if countShieldedTransfers(nil) != 0 || countShieldedTransfers(b) != 0 {
		t.Fatal("nil transaction counted as shielded")
	}
}

// withDistinctTransactionIDs puts field 99 before 50, then hashes both the
// original protobuf and Java's sorted representation. Transaction.Hash now
// returns the canonical ID, so it cannot stand in for the wire digest.
func withDistinctTransactionIDs(t *testing.T, tx *types.Transaction) (tcommon.Hash, tcommon.Hash) {
	t.Helper()
	tx.Proto().RawData.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 7, 0x90, 0x03, 3})
	tx.ResetCaches()
	wire, err := proto.Marshal(tx.Proto().RawData)
	if err != nil {
		t.Fatal(err)
	}
	raw, canon := sha256Sum(wire), types.CanonicalJavaTransactionHash(tx)
	if raw == canon {
		t.Fatal("need distinct wire and Java identifiers")
	}
	return raw, canon
}

func TestStateProcessorCanonicalTraceAndInfoIDs(t *testing.T) {
	s := newTestState(t)
	from, to := testCoreAddr(1), testCoreAddr(2)
	s.CreateAccount(from, corepb.AccountType_Normal)
	s.AddBalance(from, 10_000_000)
	alias := buildTransferTx(t, from, to, 100, 0)
	_, want := withDistinctTransactionIDs(t, alias)
	b := receivedBlock(alias)
	s.BeginBalanceTrace(1, b.Hash().Bytes(), 3000)
	infos, err := ProcessBlock(s, state.NewDynamicProperties(), b, nil, nil, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	trace, _ := s.FinishBalanceTrace()
	if len(infos) != 1 || !bytes.Equal(infos[0].Id, want[:]) || len(trace.TransactionBalanceTrace) != 1 || !bytes.Equal(trace.TransactionBalanceTrace[0].TransactionIdentifier, want[:]) {
		t.Fatalf("identifiers differ from %x: info %v, trace %v", want, infos, trace)
	}
}

type processorKVFault struct {
	ethdb.Database
	hash                       tcommon.Hash
	readErr, putErr, deleteErr error
}

func (db processorKVFault) Put([]byte, []byte) error { return db.putErr }
func (db processorKVFault) Delete([]byte) error      { return db.deleteErr }
func (db processorKVFault) BlockHashByNumberStrict(n uint64) (tcommon.Hash, bool, error) {
	return db.hash, n == 0 && db.readErr == nil, db.readErr
}

func TestStateProcessorStickyWritesAndColdGenesis(t *testing.T) {
	db := processorKVFault{Database: ethrawdb.NewMemoryDatabase(), putErr: errors.New("put"), deleteErr: errors.New("delete"), readErr: errors.New("block hash")}
	sticky := &stickyErrBufferedKV{BufferedKVStore: db}
	if err := sticky.Put(nil, nil); err != db.putErr || sticky.firstErr != err {
		t.Fatal("lost Put error")
	}
	if err := sticky.Delete(nil); err != db.deleteErr || sticky.firstErr != db.putErr {
		t.Fatal("lost first error")
	}
	sticky.firstErr = nil
	_ = sticky.Delete(nil)
	if sticky.firstErr != db.deleteErr {
		t.Fatal("lost Delete error")
	}
	sticky.firstErr = nil
	if _, ok := sticky.BlockHashByNumber(0); ok || sticky.firstErr != db.readErr {
		t.Fatal("lost strict block hash error")
	}
	s := newTestState(t)
	dp := state.NewDynamicProperties()
	s.WriteForkStats(34, bytes.Repeat([]byte{forks.VoteUpgrade}, 27))
	run := func() error {
		_, err := ApplyTransaction(s, dp, makeExchangeTransactionTx(1), 1700000000000, 1700000000000, 1, db, nil, false, false)
		return err
	}
	if err := run(); !errors.Is(err, db.readErr) {
		t.Fatalf("genesis lookup: %v", err)
	}
	db.readErr = nil
	db.hash = params.NileGenesisHash
	if err := run(); !errors.Is(err, ErrExchangeRejected) {
		t.Fatalf("cold Nile genesis did not select fork 34: %v", err)
	}
}

type timeoutAttempt struct {
	calls  int
	always bool
}

func (a *timeoutAttempt) Validate(*actuator.Context) error { return nil }
func (a *timeoutAttempt) Execute(ctx *actuator.Context) (*actuator.Result, error) {
	a.calls++
	ctx.State.AddBalance(testProcessorAddr(2), 123)
	ctx.DynProps.SetBlockEnergyUsage(ctx.DynProps.BlockEnergyUsage() + 1)
	ret := corepb.Transaction_Result_SUCCESS
	if a.always || a.calls == 1 {
		ret = corepb.Transaction_Result_OUT_OF_TIME
	}
	return &actuator.Result{ContractRet: int32(ret)}, nil
}

func TestApplyTransactionProducerTimeoutRetriesOnce(t *testing.T) {
	for _, tc := range []struct {
		name             string
		building, always bool
		calls            int
		want             corepb.Transaction_ResultContractResult
	}{
		{"recovers", true, false, 2, corepb.Transaction_Result_SUCCESS},
		{"persistent", true, true, 2, corepb.Transaction_Result_OUT_OF_TIME},
		{"replay", false, false, 1, corepb.Transaction_Result_OUT_OF_TIME},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, dp := newValidatorState(t)
			owner, to := testProcessorAddr(1), testProcessorAddr(2)
			s.CreateAccount(owner, corepb.AccountType_Normal)
			s.CreateAccount(to, corepb.AccountType_Normal)
			s.AddBalance(owner, 10_000_000)
			dp.SetMemoFee(50)
			tx := makeTestTriggerTx(1, to, nil)
			tx.Proto().RawData.Data = []byte("memo")
			ctx := &actuator.Context{State: s, DynProps: dp, Tx: tx, TrustTransactionRet: !tc.building}
			act := &timeoutAttempt{always: tc.always}
			result, err := executeTransaction(ctx, act, true, measureTransactionWireSizes(tx), bandwidthConsumeOptions{}, func(string) error { return s.Error() })
			if err != nil || act.calls != tc.calls || result.ContractRet != int32(tc.want) {
				t.Fatalf("attempts %d result %v err %v", act.calls, result, err)
			}
			if s.GetBalance(owner) != 10_000_000-50 || s.GetBalance(to) != 123 || dp.BlockEnergyUsage() != 1 || result.Fee != 50 {
				t.Fatalf("leaked first attempt: balances %d/%d energy %d fee %d", s.GetBalance(owner), s.GetBalance(to), dp.BlockEnergyUsage(), result.Fee)
			}
		})
	}
}
