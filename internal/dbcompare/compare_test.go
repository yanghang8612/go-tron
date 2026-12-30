package dbcompare

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestNormalizePropertyKey(t *testing.T) {
	tests := map[string]string{
		"latest_block_header_number":  "latest_block_header_number",
		"LATEST_SOLIDIFIED_BLOCK_NUM": "latest_solidified_block_num",
		" ALLOW_SAME_TOKEN_NAME":      "allow_same_token_name",
		"TOTAL_CREATE_WITNESS_FEE":    "total_create_witness_cost",
		"ALLOW_TVM_SOLIDITY_059":      "allow_tvm_solidity059",
	}
	for input, want := range tests {
		if got := normalizePropertyKey([]byte(input)); got != want {
			t.Errorf("normalizePropertyKey(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestNormalizeJavaBlockFilledSlots(t *testing.T) {
	got := normalizeJavaPropertyValue("block_filled_slots", []byte("1010"))
	if !slices.Equal(got, []byte{1, 0, 1, 0}) {
		t.Fatalf("normalized slots = %v", got)
	}
	invalid := []byte{'1', 2}
	if got := normalizeJavaPropertyValue("block_filled_slots", invalid); !slices.Equal(got, invalid) {
		t.Fatalf("invalid slots changed: %v", got)
	}
}

func TestCompareByteStoreReportsProgressLifecycle(t *testing.T) {
	java := rawdb.NewMemoryDatabase()
	for _, key := range []string{"key-1", "key-2"} {
		if err := java.Put([]byte(key), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	var events []ProgressEvent
	c := &comparer{
		opts: Options{
			ProgressInterval: time.Nanosecond,
			Progress: func(event ProgressEvent) {
				events = append(events, event)
			},
		},
		report: new(Report),
	}
	if err := c.compareByteStore("test-store", "state", java, func(key []byte) ([]byte, bool, error) {
		return []byte("value"), true, nil
	}); err != nil {
		t.Fatal(err)
	}

	phases := make([]string, len(events))
	for i, event := range events {
		phases[i] = event.Phase
	}
	if !slices.Equal(phases, []string{"start", "progress", "done"}) {
		t.Fatalf("progress phases = %v, want start, progress, done", phases)
	}
	if events[1].Rows != 1 || events[1].Result.Equal != 1 || events[2].Result.Equal != 2 {
		t.Fatalf("progress events = %+v", events)
	}
	if events[1].Snapshot == nil || events[1].Snapshot.Progress == nil ||
		events[1].Snapshot.Progress.CurrentResult == nil || events[1].Snapshot.Progress.CurrentResult.Equal != 1 {
		t.Fatalf("progress snapshot = %+v", events[1].Snapshot)
	}
}

func TestProgressSnapshotCapsDifferencesBeforeCopyAndSort(t *testing.T) {
	const retained = 100_000
	differences := make([]Difference, retained)
	for i := range differences {
		differences[i] = Difference{Store: "delegation", Key: fmt.Sprintf("%06d", retained-i)}
	}
	limit := 10
	c := &comparer{
		opts:   Options{ProgressMaxDifferences: &limit},
		report: &Report{Differences: differences},
	}

	snapshot := c.progressSnapshot(ProgressEvent{Phase: "progress", Store: "delegation"})
	if len(snapshot.Differences) != limit {
		t.Fatalf("snapshot differences=%d, want %d", len(snapshot.Differences), limit)
	}
	if len(c.report.Differences) != retained {
		t.Fatalf("source differences=%d, want %d", len(c.report.Differences), retained)
	}
	if snapshot.Differences[0].Key != "099991" || snapshot.Differences[limit-1].Key != "100000" {
		t.Fatalf("bounded snapshot was not deterministically sorted: first=%s last=%s",
			snapshot.Differences[0].Key, snapshot.Differences[limit-1].Key)
	}
}

func TestCompareByteStoreParallelPreservesCounts(t *testing.T) {
	java := rawdb.NewMemoryDatabase()
	for i := 0; i < 8; i++ {
		if err := java.Put([]byte{byte(i)}, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}

	started := make(chan struct{}, 4)
	release := make(chan struct{})
	go func() {
		for i := 0; i < 4; i++ {
			<-started
		}
		close(release)
	}()
	var calls atomic.Int32
	c := &comparer{opts: Options{MaxDifferences: 10, Workers: 4}, report: new(Report)}
	err := c.compareByteStoreParallel("parallel", "state", java, func(key []byte) ([]byte, bool, error) {
		if calls.Add(1) <= 4 {
			started <- struct{}{}
			<-release
		}
		switch key[0] {
		case 1:
			return []byte("different"), true, nil
		case 2:
			return nil, false, nil
		case 3:
			return nil, false, fmt.Errorf("bad key")
		default:
			return []byte{key[0]}, true, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	result := c.report.Stores[0]
	if result.Compared != 6 || result.Equal != 5 || result.Different != 1 ||
		result.MissingGtron != 1 || result.Invalid != 1 {
		t.Fatalf("parallel result=%+v", result)
	}
	if len(c.report.Differences) != 3 {
		t.Fatalf("differences=%d, want 3", len(c.report.Differences))
	}
}

func TestCompareDelegationParallelStateReads(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New(tcommon.Hash{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	java := rawdb.NewMemoryDatabase()
	const rows = 256
	for i := 0; i < rows; i++ {
		cycle := int64(i + 1)
		addr := address(byte(i))
		if err := sdb.WriteCycleReward(cycle, addr, cycle*10); err != nil {
			t.Fatal(err)
		}
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], uint64(cycle*10))
		key := []byte(fmt.Sprintf("%d-%x-reward", cycle, addr))
		if err := java.Put(key, value[:]); err != nil {
			t.Fatal(err)
		}
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := state.New(root, disk)
	if err != nil {
		t.Fatal(err)
	}

	c := &comparer{opts: Options{MaxDifferences: 10, Workers: 8}, report: new(Report)}
	if err := c.compareDelegation(gtron, reopened, java); err != nil {
		t.Fatal(err)
	}
	result := c.report.Stores[0]
	if result.Compared != rows || result.Equal != rows || result.Mismatches() != 0 {
		t.Fatalf("delegation result=%+v", result)
	}
}

func TestCompareDelegationAccountVoteSemanticDiffAndBreakdown(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New(tcommon.Hash{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	java := rawdb.NewMemoryDatabase()
	addr := address(0x44)

	base, err := proto.Marshal(&corepb.Account{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	appendAsset := func(out []byte, key string, value uint64) []byte {
		entry := protowire.AppendTag(nil, 1, protowire.BytesType)
		entry = protowire.AppendString(entry, key)
		entry = protowire.AppendTag(entry, 2, protowire.VarintType)
		entry = protowire.AppendVarint(entry, value)
		out = protowire.AppendTag(out, 6, protowire.BytesType)
		return protowire.AppendBytes(out, entry)
	}
	javaSemantic := appendAsset(appendAsset(append([]byte(nil), base...), "A", 1), "B", 2)
	gtronSemantic := appendAsset(appendAsset(append([]byte(nil), base...), "B", 2), "A", 1)
	if bytes.Equal(javaSemantic, gtronSemantic) {
		t.Fatal("test requires distinct protobuf map-entry ordering")
	}
	if err := sdb.WriteCycleAccountVote(1, addr, gtronSemantic); err != nil {
		t.Fatal(err)
	}
	if err := java.Put([]byte(fmt.Sprintf("1-%x-account-vote", addr)), javaSemantic); err != nil {
		t.Fatal(err)
	}

	javaDifferent, err := proto.Marshal(&corepb.Account{
		Address: addr, Votes: []*corepb.Vote{{VoteAddress: address(1), VoteCount: 7}},
	})
	if err != nil {
		t.Fatal(err)
	}
	gtronDifferent, err := proto.Marshal(&corepb.Account{
		Address: addr, Votes: []*corepb.Vote{{VoteAddress: address(1), VoteCount: 8}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteCycleAccountVote(2, addr, gtronDifferent); err != nil {
		t.Fatal(err)
	}
	if err := java.Put([]byte(fmt.Sprintf("2-%x-account-vote", addr)), javaDifferent); err != nil {
		t.Fatal(err)
	}

	if err := sdb.WriteCycleReward(3, addr, 30); err != nil {
		t.Fatal(err)
	}
	var reward [8]byte
	binary.BigEndian.PutUint64(reward[:], 30)
	if err := java.Put([]byte(fmt.Sprintf("3-%x-reward", addr)), reward[:]); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteWitnessBrokerage(tcommon.BytesToAddress(addr), 33); err != nil {
		t.Fatal(err)
	}
	if err := java.Put([]byte(fmt.Sprintf("-1-%x-brokerage", addr)), []byte{0, 0, 0, 33}); err != nil {
		t.Fatal(err)
	}
	if err := sdb.WriteCycleReward(4, addr, 3); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteCycleRewardPending(gtron, 4, map[tcommon.Address]int64{tcommon.BytesToAddress(addr): 6}); err != nil {
		t.Fatal(err)
	}
	var pendingReward [8]byte
	binary.BigEndian.PutUint64(pendingReward[:], 9)
	if err := java.Put([]byte(fmt.Sprintf("4-%x-reward", addr)), pendingReward[:]); err != nil {
		t.Fatal(err)
	}
	var nonDefaultReward [8]byte
	binary.BigEndian.PutUint64(nonDefaultReward[:], 9)
	if err := java.Put([]byte(fmt.Sprintf("5-%x-reward", addr)), nonDefaultReward[:]); err != nil {
		t.Fatal(err)
	}
	if err := java.Put([]byte(fmt.Sprintf("6-%x-brokerage", addr)), []byte{0, 0, 0, 33}); err != nil {
		t.Fatal(err)
	}

	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := state.New(root, disk)
	if err != nil {
		t.Fatal(err)
	}
	c := &comparer{
		opts:   Options{MaxDifferences: 10, MaxDifferencesPerStore: 10, Workers: 2},
		report: new(Report),
	}
	if err := c.compareDelegation(gtron, reopened, java); err != nil {
		t.Fatal(err)
	}
	result := c.report.Stores[0]
	if result.Compared != 7 || result.Equal != 4 || result.Different != 3 || result.MissingGtron != 0 {
		t.Fatalf("delegation result=%+v", result)
	}
	accountVote := result.Breakdown["account-vote"]
	if accountVote == nil || accountVote.Compared != 2 || accountVote.Equal != 1 || accountVote.Different != 1 {
		t.Fatalf("account-vote breakdown=%+v", accountVote)
	}
	brokerage := result.Breakdown["brokerage"]
	if brokerage == nil || brokerage.Compared != 2 || brokerage.Equal != 1 || brokerage.Different != 1 || brokerage.MissingGtron != 0 {
		t.Fatalf("brokerage breakdown=%+v", brokerage)
	}
	rewardStats := result.Breakdown["reward"]
	if rewardStats == nil || rewardStats.Compared != 3 || rewardStats.Equal != 2 || rewardStats.Different != 1 || rewardStats.MissingGtron != 0 {
		t.Fatalf("reward breakdown=%+v", rewardStats)
	}
	if len(c.report.Differences) != 3 {
		t.Fatalf("differences=%+v", c.report.Differences)
	}
	for _, difference := range c.report.Differences {
		switch difference.Category {
		case "account-vote":
			if difference.Kind != "different" || !strings.Contains(difference.Detail, "vote_count") {
				t.Fatalf("account-vote difference=%+v", difference)
			}
		case "brokerage":
			if difference.Kind != "different" || difference.Key != fmt.Sprintf("6-%x-brokerage", addr) {
				t.Fatalf("brokerage difference=%+v", difference)
			}
		case "reward":
			if difference.Kind != "different" || difference.Key != fmt.Sprintf("5-%x-reward", addr) {
				t.Fatalf("reward difference=%+v", difference)
			}
		default:
			t.Fatalf("unexpected difference=%+v", difference)
		}
	}
}

func TestNormalizeAccountIgnoresSplitAssetStorageFields(t *testing.T) {
	inline := &corepb.Account{
		Address: address(1), Asset: map[string]int64{"OLD": 7}, AssetV2: map[string]int64{"1000001": 9},
	}
	optimized := proto.Clone(inline).(*corepb.Account)
	optimized.Asset = nil
	optimized.AssetV2 = nil
	optimized.AssetOptimized = true
	if !proto.Equal(normalizeAccountForStoreComparison(inline), normalizeAccountForStoreComparison(optimized)) {
		t.Fatal("account asset physical split was not normalized")
	}
}

func TestNormalizeAccountIgnoresEmptyAccountResourcePresence(t *testing.T) {
	without := &corepb.Account{Address: address(1)}
	withEmpty := proto.Clone(without).(*corepb.Account)
	withEmpty.AccountResource = &corepb.Account_AccountResource{}
	if !proto.Equal(normalizeAccountForStoreComparison(without), normalizeAccountForStoreComparison(withEmpty)) {
		t.Fatal("empty account_resource presence was not normalized")
	}
}

func TestUnknownJavaPropertyIsMismatchNotSkip(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New([32]byte{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	java := rawdb.NewMemoryDatabase()
	if err := java.Put([]byte("FUTURE_CONSENSUS_FLAG"), make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := c.compareProperties(gtron, sdb, state.NewDynamicProperties(), java); err != nil {
		t.Fatal(err)
	}
	result := c.report.Stores[0]
	if result.MissingGtron != 1 || result.Skipped != 0 {
		t.Fatalf("property result = %+v, want one missing_gtron and zero skipped", result)
	}
}

func TestCompareAccountsDetectsValueAndReverseSetDifferences(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	java := rawdb.NewMemoryDatabase()

	matching := &corepb.Account{Address: address(1), Balance: 10}
	differentJava := &corepb.Account{Address: address(2), Balance: 20}
	differentGtron := &corepb.Account{Address: address(2), Balance: 21}
	extraGtron := &corepb.Account{Address: address(3), Balance: 30}
	writeGtronAccount(t, gtron, matching)
	writeGtronAccount(t, gtron, differentGtron)
	writeGtronAccount(t, gtron, extraGtron)
	// This fixture writes physical source rows directly, so explicitly seal its
	// standalone state before opening the strict MuHash-backed reader.
	if _, err := domains.RebuildMuHashCommitment(gtron); err != nil {
		t.Fatal(err)
	}
	writeJavaProto(t, java, matching.Address, matching)
	writeJavaProto(t, java, differentJava.Address, differentJava)

	c := &comparer{opts: Options{MaxDifferences: 10, ReverseAccounts: true}, report: new(Report)}
	if err := c.compareAccounts(gtron, java); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 2 || got.Equal != 1 || got.Different != 1 || got.MissingJava != 1 {
		t.Fatalf("account result = %+v", got)
	}
}

func TestCompareContractsUsesSerializedEqualityFastPath(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New([32]byte{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	java := rawdb.NewMemoryDatabase()
	const contracts = 64
	for i := 1; i <= contracts; i++ {
		addr := tcommon.BytesToAddress(address(byte(i)))
		contract := &contractpb.SmartContract{
			OriginAddress: addr.Bytes(), ContractAddress: addr.Bytes(), Name: fmt.Sprintf("fast-path-%d", i),
		}
		sdb.SetContract(addr, contract)
		writeJavaProto(t, java, addr.Bytes(), contract)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	c := &comparer{opts: Options{MaxDifferences: 10, Workers: 4}, report: new(Report)}
	if err := c.compareContracts(gtron, java); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != contracts || got.Equal != contracts || got.Mismatches() != 0 {
		t.Fatalf("contract result = %+v", got)
	}
}

func TestCompareContractsIgnoresInlineABIPlacement(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New([32]byte{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	java := rawdb.NewMemoryDatabase()
	addr := tcommon.BytesToAddress(address(1))
	contract := &contractpb.SmartContract{
		OriginAddress:   addr.Bytes(),
		ContractAddress: addr.Bytes(),
		Name:            "abi-placement",
		Abi:             &contractpb.SmartContract_ABI{Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "f"}}},
	}
	sdb.SetContract(addr, contract)
	javaContract := proto.Clone(contract).(*contractpb.SmartContract)
	javaContract.Abi = nil // java ContractStore moves ABI to the separate store.
	javaContract.CodeHash = tcommon.Keccak256(nil).Bytes()
	writeJavaProto(t, java, addr.Bytes(), javaContract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	c := &comparer{opts: Options{MaxDifferences: 10, Workers: 2}, report: new(Report)}
	if err := c.compareContracts(gtron, java); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 1 || got.Equal != 1 || got.Mismatches() != 0 {
		t.Fatalf("contract result = %+v", got)
	}
}

func TestCompareContractsProjectsEmptyCodeHashFromAccountEnvelope(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New([32]byte{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	java := rawdb.NewMemoryDatabase()
	addr := tcommon.BytesToAddress(address(1))
	contract := &contractpb.SmartContract{
		OriginAddress: addr.Bytes(), ContractAddress: addr.Bytes(), Name: "empty-code-hash",
	}
	sdb.SetContract(addr, contract)
	javaContract := proto.Clone(contract).(*contractpb.SmartContract)
	javaContract.CodeHash = tcommon.Keccak256(nil).Bytes()
	writeJavaProto(t, java, addr.Bytes(), javaContract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	c := &comparer{opts: Options{MaxDifferences: 10, Workers: 2}, report: new(Report)}
	if err := c.compareContracts(gtron, java); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 1 || got.Equal != 1 || got.Mismatches() != 0 {
		t.Fatalf("contract result = %+v", got)
	}
}

func TestCompareContractsProjectsCodeHashFromAccountEnvelope(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New([32]byte{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	java := rawdb.NewMemoryDatabase()
	addr := tcommon.BytesToAddress(address(1))
	contract := &contractpb.SmartContract{
		OriginAddress: addr.Bytes(), ContractAddress: addr.Bytes(), Name: "code-hash-placement",
	}
	sdb.SetContract(addr, contract)
	code := []byte{0x60, 0x00, 0x60, 0x01}
	sdb.SetCode(addr, code)
	javaContract := proto.Clone(contract).(*contractpb.SmartContract)
	javaContract.CodeHash = tcommon.Keccak256(code).Bytes()
	writeJavaProto(t, java, addr.Bytes(), javaContract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	c := &comparer{opts: Options{MaxDifferences: 10, Workers: 2}, report: new(Report)}
	if err := c.compareContracts(gtron, java); err != nil {
		t.Fatal(err)
	}
	got := c.report.Stores[0]
	if got.Compared != 1 || got.Equal != 1 || got.Mismatches() != 0 {
		t.Fatalf("contract result = %+v", got)
	}
}

func TestAddProtoDiffSkipsFormattingAfterLimit(t *testing.T) {
	c := &comparer{
		opts:   Options{MaxDifferences: 1},
		report: &Report{Differences: []Difference{{Store: "existing"}}},
	}
	// Nil messages would panic inside cmp/protocmp transformation. Reaching
	// this assertion proves the cap is checked before expensive formatting.
	c.addProtoDiff("contract", "key", nil, nil)
	if len(c.report.Differences) != 1 {
		t.Fatalf("differences = %d, want 1", len(c.report.Differences))
	}
}

func TestJavaHeadAcceptsJavaMixedCasePropertyKey(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	var value [8]byte
	binary.BigEndian.PutUint64(value[:], 123)
	if err := db.Put([]byte("latest_block_header_number"), value[:]); err != nil {
		t.Fatal(err)
	}
	got, err := ReadJavaHead(db)
	if err != nil || got != 123 {
		t.Fatalf("ReadJavaHead = %d, %v", got, err)
	}
}

func TestEverySupportedStateStoreHasAnAdapter(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	disk := state.NewDatabase(rawdb.WrapKeyValueStore(gtron))
	sdb, err := state.New([32]byte{}, disk)
	if err != nil {
		t.Fatal(err)
	}
	c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	java := &JavaStores{stores: make(map[string]ethdb.KeyValueStore)}
	if err := c.compareAdditionalStateStores(gtron, sdb, state.NewDynamicProperties(), java); err != nil {
		t.Fatal(err)
	}
	// The original core adapters run directly from Compare.
	for _, name := range []string{"abi", "account", "code", "contract", "properties", "witness"} {
		c.report.Stores = append(c.report.Stores, StoreResult{Name: name})
	}
	got := make([]string, 0, len(c.report.Stores))
	for _, result := range c.report.Stores {
		got = append(got, result.Name)
	}
	for _, spec := range javaStoreSpecs {
		if spec.State && spec.Compare && !slices.Contains(got, spec.Name) {
			t.Errorf("supported state store %q has no invoked adapter", spec.Name)
		}
	}
}

func TestCompareJavaOnlyCompatibilityStoreRequiresEmptyJavaStore(t *testing.T) {
	java := rawdb.NewMemoryDatabase()
	c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := c.compareJavaOnlyCompatibilityStore("accountTrie", "state-derived", java); err != nil {
		t.Fatal(err)
	}
	if got := c.report.Stores[0]; !got.Present || got.Mismatches() != 0 {
		t.Fatalf("empty compatibility store result=%+v", got)
	}

	java = rawdb.NewMemoryDatabase()
	if err := java.Put([]byte("node"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	c = &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := c.compareJavaOnlyCompatibilityStore("accountTrie", "state-derived", java); err != nil {
		t.Fatal(err)
	}
	if got := c.report.Stores[0]; got.MissingGtron != 1 || got.Mismatches() != 1 {
		t.Fatalf("non-empty compatibility store result=%+v", got)
	}
}

func TestCoverageGateRejectsUnsupportedAndUnknownStores(t *testing.T) {
	java := &JavaStores{
		stores:     map[string]ethdb.KeyValueStore{"account": rawdb.NewMemoryDatabase()},
		discovered: []string{"account", "staker", "future-consensus-store"},
	}
	c := &comparer{report: &Report{Stores: []StoreResult{{Name: "account"}}}}
	c.auditJavaStoreCoverage(java)
	c.finalizeStateCoverage(java)
	if c.report.StateCoverageComplete {
		t.Fatal("coverage unexpectedly complete")
	}
	if !slices.Contains(c.report.UnsupportedStateStores, "staker") {
		t.Fatalf("unsupported stores = %v, want staker", c.report.UnsupportedStateStores)
	}
	if !slices.Contains(c.report.UnclassifiedStores, "future-consensus-store") {
		t.Fatalf("unclassified stores = %v, want future-consensus-store", c.report.UnclassifiedStores)
	}
}

func TestDecodeJavaMarketKey(t *testing.T) {
	key := make([]byte, 54)
	copy(key[:19], []byte("1000001"))
	copy(key[19:38], []byte("_"))
	binary.BigEndian.PutUint64(key[38:46], 2)
	binary.BigEndian.PutUint64(key[46:54], 3)
	sell, buy, price, err := decodeJavaMarketKey(key, true)
	if err != nil {
		t.Fatal(err)
	}
	if string(sell) != "1000001" || string(buy) != "_" || binary.BigEndian.Uint64(price[:8]) != 2 || binary.BigEndian.Uint64(price[8:]) != 3 {
		t.Fatalf("decoded market key = sell=%q buy=%q price=%x", sell, buy, price)
	}
}

func TestJavaMarketHeadSentinelRecognition(t *testing.T) {
	if !isJavaMarketHeadSentinel([16]byte{}, &corepb.MarketOrderIdList{}) {
		t.Fatal("empty zero-price row should be recognized as Java head sentinel")
	}
	var price [16]byte
	price[15] = 1
	if isJavaMarketHeadSentinel(price, &corepb.MarketOrderIdList{}) {
		t.Fatal("non-zero price must not be treated as a head sentinel")
	}
	if isJavaMarketHeadSentinel([16]byte{}, &corepb.MarketOrderIdList{Head: []byte{1}}) {
		t.Fatal("non-empty zero-price order list must still be compared")
	}
}

func TestDelegationLogicalKeyAcceptsNegativeBrokerageCycle(t *testing.T) {
	addr := address(0x7a)
	key := []byte(fmt.Sprintf("-1-%x-brokerage", addr))
	got, err := delegationLogicalKey(key)
	if err != nil {
		t.Fatal(err)
	}
	want := rawdb.CycleBrokerageStateKey(-1, addr)
	if string(got) != string(want) {
		t.Fatalf("logical key = %x, want %x", got, want)
	}
}

func TestDifferenceRetentionCapsEachStoreIndependently(t *testing.T) {
	c := &comparer{
		opts:   Options{MaxDifferences: 3, MaxDifferencesPerStore: 2},
		report: new(Report),
	}
	for i := range 4 {
		c.addDiff("delegation", fmt.Sprint(i), "different", "")
	}
	for i := range 3 {
		c.addDiff("contract-state", fmt.Sprint(i), "different", "")
	}
	if len(c.report.Differences) != 4 {
		t.Fatalf("retained differences = %d, want 4", len(c.report.Differences))
	}
	if c.differencesByStoreKind[differenceGroup("delegation", "different")] != 2 ||
		c.differencesByStoreKind[differenceGroup("contract-state", "different")] != 2 {
		t.Fatalf("per-store-kind counts = %v", c.differencesByStoreKind)
	}
	c.finalizeDifferenceSamples()
	if len(c.report.Differences) != 3 {
		t.Fatalf("globally retained differences = %d, want 3", len(c.report.Differences))
	}
	stores := map[string]int{}
	for _, difference := range c.report.Differences {
		stores[difference.Store]++
	}
	if stores["delegation"] == 0 || stores["contract-state"] == 0 {
		t.Fatalf("global samples did not preserve both stores: %v", stores)
	}
}

func TestDifferenceRetentionPreservesKindsWithinStore(t *testing.T) {
	c := &comparer{
		opts:   Options{MaxDifferences: 10, MaxDifferencesPerStore: 4},
		report: new(Report),
	}
	for i := range 10 {
		c.addDiff("delegation", fmt.Sprintf("missing-%d", i), "missing_gtron", "")
	}
	for i := range 3 {
		c.addDiff("delegation", fmt.Sprintf("different-%d", i), "different", "")
	}
	c.finalizeDifferenceSamples()
	if len(c.report.Differences) != 4 {
		t.Fatalf("differences = %d, want 4", len(c.report.Differences))
	}
	kinds := map[string]int{}
	for _, difference := range c.report.Differences {
		kinds[difference.Kind]++
	}
	if kinds["missing_gtron"] != 2 || kinds["different"] != 2 {
		t.Fatalf("kind samples = %v, want two of each", kinds)
	}
}

func TestCompareStorageRowsIncludesOwnerDiagnostics(t *testing.T) {
	gtron := rawdb.NewMemoryDatabase()
	javaRows := rawdb.NewMemoryDatabase()
	javaContracts := rawdb.NewMemoryDatabase()
	owner := tcommon.BytesToAddress(address(0x2a))
	trxHash := bytes.Repeat([]byte{0x7b}, len(tcommon.Hash{}))
	meta := &contractpb.SmartContract{
		ContractAddress: owner.Bytes(),
		OriginAddress:   owner.Bytes(),
		Version:         1,
		TrxHash:         trxHash,
	}
	writeStorageContract(t, gtron, meta)
	writeJavaProto(t, javaContracts, owner.Bytes(), meta)

	seed := append(append([]byte(nil), owner.Bytes()...), trxHash...)
	prefix := tcommon.Keccak256(seed)
	rowKey := func(last byte) []byte {
		key := make([]byte, len(tcommon.Hash{}))
		copy(key, prefix[:storageRowOwnerPrefixBytes])
		key[len(key)-1] = last
		return key
	}
	differentKey, missingGtronKey, missingJavaKey := rowKey(1), rowKey(2), rowKey(3)
	javaDifferent, gtronDifferent := bytes.Repeat([]byte{0x41}, 32), bytes.Repeat([]byte{0x01}, 32)
	javaMissing, gtronMissing := bytes.Repeat([]byte{0xaa}, 32), bytes.Repeat([]byte{0xbb}, 32)
	if err := javaRows.Put(differentKey, javaDifferent); err != nil {
		t.Fatal(err)
	}
	if err := javaRows.Put(missingGtronKey, javaMissing); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, differentKey, gtronDifferent); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(gtron, owner, 0, kvdomains.ContractStorage, missingJavaKey, gtronMissing); err != nil {
		t.Fatal(err)
	}

	c := &comparer{opts: Options{MaxDifferences: 10, MaxDifferencesPerStore: 10}, report: new(Report)}
	if err := c.compareStorageRows(gtron, javaRows, javaContracts); err != nil {
		t.Fatal(err)
	}
	result := c.report.Stores[0]
	if result.Compared != 1 || result.Different != 1 || result.MissingGtron != 1 || result.MissingJava != 1 {
		t.Fatalf("storage-row result = %+v", result)
	}
	if len(c.report.Differences) != 3 {
		t.Fatalf("retained differences = %d, want 3", len(c.report.Differences))
	}
	byKind := make(map[string]Difference)
	for _, difference := range c.report.Differences {
		byKind[difference.Kind] = difference
		for _, want := range []string{"owner=" + owner.Hex(), "version=1", "trx_hash=" + fmt.Sprintf("%x", trxHash)} {
			if !strings.Contains(difference.Detail, want) {
				t.Fatalf("%s detail %q missing %q", difference.Kind, difference.Detail, want)
			}
		}
	}
	if detail := byKind["different"].Detail; !strings.Contains(detail, "value="+fmt.Sprintf("%x", javaDifferent)) || !strings.Contains(detail, "value="+fmt.Sprintf("%x", gtronDifferent)) {
		t.Fatalf("different detail does not contain both values: %q", detail)
	}
	if detail := byKind["missing_gtron"].Detail; !strings.Contains(detail, "value="+fmt.Sprintf("%x", javaMissing)) || !strings.Contains(detail, "gtron(missing)") {
		t.Fatalf("missing_gtron detail = %q", detail)
	}
	if detail := byKind["missing_java"].Detail; !strings.Contains(detail, "java(missing)") || !strings.Contains(detail, "value="+fmt.Sprintf("%x", gtronMissing)) {
		t.Fatalf("missing_java detail = %q", detail)
	}
}

func address(last byte) []byte {
	addr := make([]byte, 21)
	addr[0] = 0x41
	addr[20] = last
	return addr
}

func writeGtronAccount(t *testing.T, db ethdb.KeyValueWriter, account *corepb.Account) {
	t.Helper()
	storageCore, err := types.NewAccountFromPB(account).MarshalStorageCoreV4()
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := (&state.StateAccountV3{
		Version:       state.StateAccountVersion,
		AccountProto:  storageCore,
		AccountKVRoot: state.EmptyKVRoot,
	}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(db, types.NewAccountFromPB(account).Address(), envelope); err != nil {
		t.Fatal(err)
	}
}

func writeJavaProto(t *testing.T, db ethdb.KeyValueWriter, key []byte, message proto.Message) {
	t.Helper()
	value, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put(key, value); err != nil {
		t.Fatal(err)
	}
}

func TestCompareMerkleTreesCurrentTreeEmptyFallbackAndFailClosed(t *testing.T) {
	emptyTree := &contractpb.IncrementalMerkleTree{}
	nonEmptyTree := &contractpb.IncrementalMerkleTree{
		Left: &contractpb.PedersenHash{Content: bytes.Repeat([]byte{0xab}, 32)},
	}

	t.Run("absent-current-falls-back-when-last-persisted-empty", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.WriteLastMerkleTree(emptyTree); err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		writeJavaProto(t, java, []byte("LAST_TREE"), emptyTree)
		writeJavaProto(t, java, []byte("CURRENT_TREE"), emptyTree)

		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareMerkleTrees(sdb, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.Compared != 2 || got.Equal != 2 || got.Mismatches() != 0 {
			t.Fatalf("merkle result = %+v, want 2/2 equal", got)
		}
	})

	t.Run("absent-current-with-non-empty-java-current-fails-closed", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.WriteLastMerkleTree(emptyTree); err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		writeJavaProto(t, java, []byte("CURRENT_TREE"), nonEmptyTree)

		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareMerkleTrees(sdb, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.Different != 1 || got.Mismatches() != 1 {
			t.Fatalf("merkle result = %+v, want 1 different", got)
		}
	})

	t.Run("absent-current-with-non-empty-last-stays-missing", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.WriteLastMerkleTree(nonEmptyTree); err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		writeJavaProto(t, java, []byte("CURRENT_TREE"), nonEmptyTree)

		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareMerkleTrees(sdb, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.MissingGtron != 1 || got.Mismatches() != 1 {
			t.Fatalf("merkle result = %+v, want 1 missing_gtron", got)
		}
	})

	t.Run("absent-current-with-absent-last-stays-missing", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		writeJavaProto(t, java, []byte("CURRENT_TREE"), emptyTree)

		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareMerkleTrees(sdb, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.MissingGtron != 1 || got.Mismatches() != 1 {
			t.Fatalf("merkle result = %+v, want 1 missing_gtron", got)
		}
	})
}

func TestCompareWitnessScheduleLegacyShuffledRelic(t *testing.T) {
	w1 := tcommon.BytesToAddress(address(1))
	w2 := tcommon.BytesToAddress(address(2))
	activeBytes := append(append([]byte(nil), w1.Bytes()...), w2.Bytes()...)

	t.Run("skips-absent-legacy-current-shuffled-and-compares-active", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.WriteActiveWitnesses([]tcommon.Address{w1, w2}); err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		if err := java.Put([]byte("active_witnesses"), activeBytes); err != nil {
			t.Fatal(err)
		}
		if err := java.Put([]byte("current_shuffled_witnesses"), activeBytes); err != nil {
			t.Fatal(err)
		}

		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareWitnessSchedule(gtron, sdb, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.Compared != 1 || got.Equal != 1 || got.Skipped != 1 || got.Mismatches() != 0 {
			t.Fatalf("witness_schedule result = %+v, want cmp=1 eq=1 skip=1 mism=0", got)
		}
	})

	t.Run("rejects-corrupt-current-shuffled-and-compares-when-present-in-gtron", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteShuffledWitnesses(gtron, []tcommon.Address{w1}); err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		if err := java.Put([]byte("current_shuffled_witnesses"), activeBytes); err != nil {
			t.Fatal(err)
		}
		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareWitnessSchedule(gtron, sdb, java); err != nil {
			t.Fatal(err)
		}
		if got := c.report.Stores[0]; got.Different != 1 {
			t.Fatalf("present gtron shuffled mismatch = %+v, want different=1", got)
		}

		// Corrupt Java length must fail closed as invalid.
		javaBad := rawdb.NewMemoryDatabase()
		if err := javaBad.Put([]byte("current_shuffled_witnesses"), []byte{0x41, 0x01}); err != nil {
			t.Fatal(err)
		}
		cBad := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := cBad.compareWitnessSchedule(rawdb.NewMemoryDatabase(), sdb, javaBad); err != nil {
			t.Fatal(err)
		}
		if got := cBad.report.Stores[0]; got.Invalid != 1 {
			t.Fatalf("corrupt java shuffled = %+v, want invalid=1", got)
		}
	})
}

func TestComparePropertiesLegacyRemovedKeysAndPassedForkBitmaps(t *testing.T) {
	t.Run("skips-exact-7-removed-pre-v3-properties", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		for _, k := range []string{
			"BLOCK_FILLED_SLOTS_NUMBER",
			"BLOCK_NET_USAGE",
			"MAX_FROZEN_NUMBER",
			"MAX_VOTE_NUMBER",
			"NON_EXISTENT_ACCOUNT_TRANSFER_MIN",
			"SINGLE_REPEAT",
			"VOTE_REWARD_RATE",
		} {
			if err := java.Put([]byte(k), make([]byte, 8)); err != nil {
				t.Fatal(err)
			}
		}
		c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
		if err := c.compareProperties(gtron, sdb, state.NewDynamicProperties(), java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.Skipped != 7 || got.Mismatches() != 0 {
			t.Fatalf("deprecated legacy properties = %+v, want skipped=7 mism=0", got)
		}
	})

	t.Run("passed-fork-version-bitmaps-match-semantically-unpassed-fail-closed", func(t *testing.T) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		dp := state.NewDynamicProperties()
		dp.SetLatestBlockHeaderNumber(89_103_595)
		dp.SetLatestBlockHeaderTimestamp(1_797_985_746_000)
		dp.SetVersionNumber(39)

		// Mainnet v39 requires 70% of 27 = ceil(18.9) = 19 upvotes.
		javaAll27 := bytes.Repeat([]byte{1}, 27)
		gtronQuorum19 := append(bytes.Repeat([]byte{1}, 19), bytes.Repeat([]byte{0}, 8)...)
		gtronShort18 := append(bytes.Repeat([]byte{1}, 18), bytes.Repeat([]byte{0}, 9)...)

		sdb.WriteForkStats(39, gtronQuorum19)
		sdb.WriteForkStats(38, gtronShort18)  // below 70% quorum -> must fail!
		sdb.WriteForkStats(40, gtronQuorum19) // > latest_version=39 (and < 80% for v40) -> must fail!

		java := rawdb.NewMemoryDatabase()
		if err := java.Put([]byte("FORK_VERSION_39"), javaAll27); err != nil {
			t.Fatal(err)
		}
		if err := java.Put([]byte("FORK_VERSION_38"), javaAll27); err != nil {
			t.Fatal(err)
		}
		if err := java.Put([]byte("FORK_VERSION_40"), javaAll27); err != nil {
			t.Fatal(err)
		}

		c := &comparer{
			opts:                 Options{Height: 89_103_595, MaxDifferences: 10},
			hasEnergyLimitFork:   true,
			energyLimitForkBlock: 4_727_890,
			report:               &Report{Network: "mainnet"},
		}
		if err := c.compareProperties(gtron, sdb, dp, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.Compared != 3 || got.Equal != 1 || got.Different != 2 {
			t.Fatalf("fork bitmap compare = %+v, want cmp=3 eq=1 diff=2", got)
		}
		for _, d := range c.report.Differences {
			if d.Key == "FORK_VERSION_39" {
				t.Fatalf("passed FORK_VERSION_39 should not be reported as diff: %+v", d)
			}
		}
	})
}

func TestComparePropertiesMainnetFilledSlotsRotationAndStrictFlag(t *testing.T) {
	// Construct a chronological 128-slot ring with a single missed slot 5 slots ago.
	chrono := bytes.Repeat([]byte{1}, state.BlockFilledSlotsNumber)
	chrono[state.BlockFilledSlotsNumber-5] = 0

	encodeRingAtIndex := func(idx int, ascii bool) []byte {
		raw := make([]byte, state.BlockFilledSlotsNumber)
		for age := 0; age < state.BlockFilledSlotsNumber; age++ {
			pos := (idx + age) % state.BlockFilledSlotsNumber
			v := chrono[age]
			if ascii {
				v += '0'
			}
			raw[pos] = v
		}
		return raw
	}
	encodeIdx := func(idx int) []byte {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], uint32(idx))
		return b[:]
	}

	makeFixture := func(javaIdx, gtronIdx int, corruptChrono bool) (ethdb.KeyValueStore, *state.StateDB, *state.DynamicProperties, ethdb.KeyValueStore) {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		dp := state.NewDynamicProperties()
		gtronRing := encodeRingAtIndex(gtronIdx, false)
		if corruptChrono {
			gtronRing[(gtronIdx+state.BlockFilledSlotsNumber-5)%state.BlockFilledSlotsNumber] = 1
		}
		dp.SetBlockFilledSlots(gtronRing)
		dp.SetBlockFilledSlotsIndex(int64(gtronIdx))

		java := rawdb.NewMemoryDatabase()
		if err := java.Put([]byte("BLOCK_FILLED_SLOTS"), encodeRingAtIndex(javaIdx, true)); err != nil {
			t.Fatal(err)
		}
		if err := java.Put([]byte("BLOCK_FILLED_SLOTS_INDEX"), encodeIdx(javaIdx)); err != nil {
			t.Fatal(err)
		}
		return gtron, sdb, dp, java
	}

	t.Run("mainnet-matching-rotated-ring-skips-cursor-offset", func(t *testing.T) {
		gtron, sdb, dp, java := makeFixture(117, 30, false)
		c := &comparer{opts: Options{MaxDifferences: 10}, report: &Report{Network: "mainnet"}}
		if err := c.compareProperties(gtron, sdb, dp, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.Compared != 1 || got.Equal != 1 || got.Skipped != 1 || got.Mismatches() != 0 {
			t.Fatalf("mainnet rotated slots = %+v, want cmp=1 eq=1 skip=1 mism=0", got)
		}
	})

	t.Run("mainnet-divergent-rotated-ring-fails-both", func(t *testing.T) {
		gtron, sdb, dp, java := makeFixture(117, 30, true)
		c := &comparer{opts: Options{MaxDifferences: 10}, report: &Report{Network: "mainnet"}}
		if err := c.compareProperties(gtron, sdb, dp, java); err != nil {
			t.Fatal(err)
		}
		got := c.report.Stores[0]
		if got.Different != 2 || got.Skipped != 0 {
			t.Fatalf("mainnet divergent slots = %+v, want diff=2 skip=0", got)
		}
	})

	t.Run("strict-legacy-stats-and-nile-keep-index-strict", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			net    string
			strict bool
		}{
			{"mainnet-strict", "mainnet", true},
			{"nile-default", "nile", false},
			{"unknown-default", "unknown", false},
		} {
			gtron, sdb, dp, java := makeFixture(117, 30, false)
			c := &comparer{
				opts:   Options{MaxDifferences: 10, StrictLegacyStats: tc.strict},
				isNile: tc.net == "nile",
				report: &Report{Network: tc.net},
			}
			if err := c.compareProperties(gtron, sdb, dp, java); err != nil {
				t.Fatal(err)
			}
			if got := c.report.Stores[0]; got.Different != 2 || got.Skipped != 0 {
				t.Fatalf("%s = %+v, want diff=2 skip=0", tc.name, got)
			}
		}
	})
}

func TestCompareWitnessesLegacyTotalMissedNormalizationAndFailClosed(t *testing.T) {
	addr := tcommon.BytesToAddress(address(7))
	javaWit := &corepb.Witness{
		Address:        addr.Bytes(),
		VoteCount:      1000,
		Url:            "https://example.org",
		TotalProduced:  500,
		TotalMissed:    96,
		LatestBlockNum: 4203064,
		LatestSlotNum:  514188000,
		IsJobs:         true,
	}
	gtronMissedOnly := proto.Clone(javaWit).(*corepb.Witness)
	gtronMissedOnly.TotalMissed = 240

	gtronProducedDiff := proto.Clone(gtronMissedOnly).(*corepb.Witness)
	gtronProducedDiff.TotalProduced = 501

	run := func(net string, strict bool, gtronProto *corepb.Witness) StoreResult {
		gtron := rawdb.NewMemoryDatabase()
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		if err := sdb.SetWitnessCapsule(types.NewWitnessFromPB(gtronProto)); err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		writeJavaProto(t, java, addr.Bytes(), javaWit)

		c := &comparer{
			opts:   Options{MaxDifferences: 10, StrictLegacyStats: strict},
			isNile: net == "nile",
			report: &Report{Network: net},
		}
		if err := c.compareWitnesses(gtron, sdb, java); err != nil {
			t.Fatal(err)
		}
		return c.report.Stores[0]
	}

	if got := run("mainnet", false, gtronMissedOnly); got.Equal != 1 || got.Mismatches() != 0 {
		t.Fatalf("mainnet totalMissed-only diff = %+v, want eq=1 mism=0", got)
	}
	if got := run("mainnet", false, gtronProducedDiff); got.Different != 1 {
		t.Fatalf("mainnet totalProduced diff = %+v, want diff=1", got)
	}
	if got := run("mainnet", true, gtronMissedOnly); got.Different != 1 {
		t.Fatalf("mainnet strict totalMissed diff = %+v, want diff=1", got)
	}
	if got := run("nile", false, gtronMissedOnly); got.Different != 1 {
		t.Fatalf("nile totalMissed diff = %+v, want diff=1", got)
	}
	if got := run("unknown", false, gtronMissedOnly); got.Different != 1 {
		t.Fatalf("unknown totalMissed diff = %+v, want diff=1", got)
	}
}

func TestCheckpointMetadataIncludesStrictLegacyStats(t *testing.T) {
	base := storeCheckpointMeta{
		Version:     storeCheckpointVersion,
		Store:       "witness",
		Height:      100,
		GtronHead:   100,
		JavaHead:    100,
		Network:     "mainnet",
		StorageMode: "bucket",
	}
	strict := base
	strict.StrictLegacyStats = true

	fpBase, err := base.fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	fpStrict, err := strict.fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if fpBase == fpStrict {
		t.Fatalf("StrictLegacyStats did not change checkpoint fingerprint: %s", fpBase)
	}
}

func TestComparePropertiesCustomGenesisLazyCommitteeSeeds(t *testing.T) {
	recipe := &params.Genesis{
		DynamicProperties: map[string]int64{
			"allow_tvm_cancun":   1,
			"allow_tvm_shanghai": 1,
		},
	}
	recipeBytes, err := json.Marshal(recipe)
	if err != nil {
		t.Fatal(err)
	}

	makeCase := func(net string, cancunVal int64, extraNonLazy bool) StoreResult {
		gtron := rawdb.NewMemoryDatabase()
		if err := rawdb.WriteStateGenesisRecipe(gtron, tcommon.Hash{1}, recipeBytes); err != nil {
			t.Fatal(err)
		}
		sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		sdb.GetOrCreateAccount(tcommon.SystemAccountAddress)
		putProp := func(k string, v int64) {
			if err := sdb.SystemKVPut(kvdomains.SystemDynamicProperty, []byte(k), binary.BigEndian.AppendUint64(nil, uint64(v))); err != nil {
				t.Fatal(err)
			}
		}
		putProp("allow_tvm_cancun", cancunVal)
		putProp("allow_tvm_shanghai", 1)
		if extraNonLazy {
			putProp("allow_tvm_osaka", 1)
		}
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
		sdb2, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
		if err != nil {
			t.Fatal(err)
		}
		dp2, err := state.LoadDynamicPropertiesStrict(gtron, sdb2)
		if err != nil {
			t.Fatal(err)
		}
		java := rawdb.NewMemoryDatabase()
		c := &comparer{
			opts:   Options{MaxDifferences: 10},
			isNile: net == "nile",
			report: &Report{Network: net},
		}
		if err := c.compareProperties(gtron, sdb2, dp2, java); err != nil {
			t.Fatal(err)
		}
		return c.report.Stores[0]
	}

	if got := makeCase("unknown", 1, false); got.MissingJava != 0 || got.Skipped != 2 {
		t.Fatalf("custom genesis matching lazy committee seeds = %+v, want missing_java=0 skipped=2", got)
	}
	if got := makeCase("unknown", 0, false); got.MissingJava != 1 {
		t.Fatalf("custom genesis diverged value = %+v, want missing_java=1", got)
	}
	if got := makeCase("unknown", 1, true); got.MissingJava != 1 {
		t.Fatalf("custom genesis non-lazy property = %+v, want missing_java=1", got)
	}
	if got := makeCase("mainnet", 1, false); got.MissingJava != 2 {
		t.Fatalf("mainnet must remain strict = %+v, want missing_java=2", got)
	}
	if got := makeCase("nile", 1, false); got.MissingJava != 2 {
		t.Fatalf("nile must remain strict = %+v, want missing_java=2", got)
	}
}

func TestCompareAccountIdIndexFreshJavaGenesisEmptyKey(t *testing.T) {
	addrFirst := tcommon.BytesToAddress(address(1))
	addrBlackhole := tcommon.BytesToAddress(address(9))
	recipe := &params.Genesis{
		Accounts: []params.GenesisAccount{
			{Address: addrFirst, Balance: 100},
			{Address: addrBlackhole, Balance: 0, AccountName: "Blackhole"},
		},
	}
	recipeBytes, err := json.Marshal(recipe)
	if err != nil {
		t.Fatal(err)
	}

	gtron := rawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateGenesisRecipe(gtron, tcommon.Hash{2}, recipeBytes); err != nil {
		t.Fatal(err)
	}
	sdb, err := state.New([32]byte{}, state.NewDatabase(rawdb.WrapKeyValueStore(gtron)))
	if err != nil {
		t.Fatal(err)
	}
	realUser := tcommon.BytesToAddress(address(3))
	if err := sdb.WriteAccountIdIndex([]byte("alice1234"), realUser); err != nil {
		t.Fatal(err)
	}

	javaOK := rawdb.NewMemoryDatabase()
	if err := javaOK.Put([]byte{}, addrBlackhole.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := javaOK.Put([]byte("alice1234"), realUser.Bytes()); err != nil {
		t.Fatal(err)
	}
	c := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := c.compareAccountIndex(gtron, sdb, javaOK, true); err != nil {
		t.Fatal(err)
	}
	if got := c.report.Stores[0]; got.Mismatches() != 0 || got.Equal != 1 || got.Skipped != 1 {
		t.Fatalf("accountid-index matching genesis empty key = %+v, want eq=1 skip=1 mism=0", got)
	}

	// Wrong address at "" must fail closed instead of skipping.
	javaWrong := rawdb.NewMemoryDatabase()
	if err := javaWrong.Put([]byte{}, addrFirst.Bytes()); err != nil {
		t.Fatal(err)
	}
	cWrong := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := cWrong.compareAccountIndex(gtron, sdb, javaWrong, true); err != nil {
		t.Fatal(err)
	}
	if got := cWrong.report.Stores[0]; got.MissingGtron != 1 || got.Skipped != 0 {
		t.Fatalf("accountid-index wrong empty-key owner = %+v, want missing_gtron=1 skip=0", got)
	}

	// account-index (names) must never skip empty key "".
	cName := &comparer{opts: Options{MaxDifferences: 10}, report: new(Report)}
	if err := cName.compareAccountIndex(gtron, sdb, javaOK, false); err != nil {
		t.Fatal(err)
	}
	if got := cName.report.Stores[0]; got.MissingGtron != 2 || got.Skipped != 0 {
		t.Fatalf("account-index must not skip empty key = %+v, want missing_gtron=2 skip=0", got)
	}
}
