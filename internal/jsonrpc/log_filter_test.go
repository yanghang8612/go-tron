package jsonrpc

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

func TestParseLogFilterJSONResolvesSharedFilterShape(t *testing.T) {
	raw := json.RawMessage(`{
		"fromBlock":"latest",
		"toBlock":"0x2",
		"address":[
			"0x1111111111111111111111111111111111111111",
			"0x2222222222222222222222222222222222222222"
		],
		"topics":[
			[
				"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				"0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
			],
			null,
			"0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
		]
	}`)

	filter, err := parseLogFilterJSON(raw, func() uint64 { return 123 })
	if err != nil {
		t.Fatalf("parseLogFilterJSON: %v", err)
	}
	if filter.FromBlock == nil || *filter.FromBlock != 123 {
		t.Fatalf("FromBlock = %v, want resolved latest 123", filter.FromBlock)
	}
	if filter.ToBlock == nil || *filter.ToBlock != 2 {
		t.Fatalf("ToBlock = %v, want 2", filter.ToBlock)
	}
	if filter.BlockHash != nil {
		t.Fatalf("BlockHash = %x, want nil", *filter.BlockHash)
	}
	wantAddress := func(body string) common.Address {
		var id common.AccountID
		copy(id[:], common.FromHex(body))
		return id.Address(common.AddressPrefixMainnet)
	}
	if len(filter.Addresses) != 2 ||
		filter.Addresses[0] != wantAddress("0x1111111111111111111111111111111111111111") ||
		filter.Addresses[1] != wantAddress("0x2222222222222222222222222222222222222222") {
		t.Fatalf("Addresses = %+v, want parsed address array", filter.Addresses)
	}
	if len(filter.Topics) != 3 ||
		len(filter.Topics[0]) != 2 ||
		filter.Topics[0][0] != common.BytesToHash(common.FromHex("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")) ||
		filter.Topics[0][1] != common.BytesToHash(common.FromHex("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")) ||
		len(filter.Topics[1]) != 0 ||
		len(filter.Topics[2]) != 1 ||
		filter.Topics[2][0] != common.BytesToHash(common.FromHex("0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc")) {
		t.Fatalf("Topics = %+v, want OR/wildcard/single topic shape", filter.Topics)
	}
}

func TestParseLogFilterJSONBlockHashOverridesRange(t *testing.T) {
	raw := json.RawMessage(`{
		"blockHash":"0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		"fromBlock":"0x1",
		"toBlock":"latest"
	}`)

	filter, err := parseLogFilterJSON(raw, func() uint64 {
		t.Fatal("latest resolver should not run when blockHash is present")
		return 0
	})
	if err != nil {
		t.Fatalf("parseLogFilterJSON: %v", err)
	}
	want := common.BytesToHash(common.FromHex("0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"))
	if filter.BlockHash == nil || *filter.BlockHash != want {
		t.Fatalf("BlockHash = %v, want %x", filter.BlockHash, want)
	}
	if filter.FromBlock != nil || filter.ToBlock != nil {
		t.Fatalf("range = %v..%v, want nil range when blockHash is present", filter.FromBlock, filter.ToBlock)
	}
}

func TestParseLogFilterObjectKeepsLatestOpenForSubscriptions(t *testing.T) {
	filter, err := parseLogFilterObject(json.RawMessage(`{"fromBlock":"latest","toBlock":"pending"}`))
	if err != nil {
		t.Fatalf("parseLogFilterObject: %v", err)
	}
	if filter.FromBlock != nil {
		t.Fatalf("FromBlock = %v, want nil (open latest bound)", *filter.FromBlock)
	}
	if filter.ToBlock != nil {
		t.Fatalf("ToBlock = %v, want nil (open pending/latest bound)", *filter.ToBlock)
	}

	// Explicit 0xffffffffffffffff must NOT collide with "latest".
	maxFilter, err := parseLogFilterObject(json.RawMessage(`{"fromBlock":"0xffffffffffffffff","toBlock":"0xffffffffffffffff"}`))
	if err != nil {
		t.Fatalf("parseLogFilterObject(max): %v", err)
	}
	if maxFilter.FromBlock == nil || *maxFilter.FromBlock != ^uint64(0) {
		t.Fatalf("FromBlock = %v, want explicit 0xffffffffffffffff", maxFilter.FromBlock)
	}
	if maxFilter.ToBlock == nil || *maxFilter.ToBlock != ^uint64(0) {
		t.Fatalf("ToBlock = %v, want explicit 0xffffffffffffffff", maxFilter.ToBlock)
	}
}

func TestParseLogFilterJSONWrapsBlockErrors(t *testing.T) {
	_, err := parseLogFilterJSON(json.RawMessage(`{"fromBlock":"nope"}`), func() uint64 { return 1 })
	if err == nil || !strings.Contains(err.Error(), "invalid fromBlock") {
		t.Fatalf("parseLogFilterJSON invalid fromBlock err = %v, want context", err)
	}
}

func TestParseLogFilterJSONRejectsInvalidAddresses(t *testing.T) {
	for _, raw := range []string{
		`{"address":"0x1234"}`,
		`{"address":"0x41aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`,
		`{"address":["0x1111111111111111111111111111111111111111","nope"]}`,
	} {
		if _, err := parseLogFilterJSON(json.RawMessage(raw), func() uint64 { return 1 }); err == nil {
			t.Fatalf("parseLogFilterJSON(%s) accepted invalid address", raw)
		}
	}
}

func TestRPCLogFilterDefaultsAndRangeLimit(t *testing.T) {
	const head = uint64(10_000)
	filter, err := rpcLogFilter(logFilterArgs{}, head, nil)
	if err != nil || filter.FromBlock == nil || *filter.FromBlock != head || filter.ToBlock != nil {
		t.Fatalf("default filter = %+v, %v; want head and open end", filter, err)
	}
	filter, err = rpcLogFilter(logFilterArgs{ToBlock: "0x20"}, head, nil)
	if err != nil || filter.FromBlock == nil || *filter.FromBlock != 32 || filter.ToBlock == nil || *filter.ToBlock != 32 {
		t.Fatalf("only toBlock filter = %+v, %v; want block 32", filter, err)
	}
	filter, err = rpcLogFilter(logFilterArgs{FromBlock: "5000", ToBlock: "Latest"}, head, nil)
	if err != nil || filter.ToBlock != nil {
		t.Fatalf("open filter = %+v, %v; want dynamic upper bound", filter, err)
	}
	if err := validateLogBlockRange(filter, head); err != nil {
		t.Fatalf("valid range at creation: %v", err)
	}
	if err := validateLogBlockRange(filter, head+1); err == nil {
		t.Fatal("stored filter beyond range limit must fail when queried")
	}
}

func TestConfigurableLogQueryLimits(t *testing.T) {
	limits := LogQueryLimits{MaxBlockRange: 10_000, MaxSubTopics: 2}
	const head = uint64(20_000)

	// Widened block range above default 5000 succeeds under custom limit 10000.
	filter, err := rpcLogFilterWithLimits(logFilterArgs{FromBlock: "10000", ToBlock: "20000"}, head, nil, limits)
	if err != nil {
		t.Fatalf("rpcLogFilterWithLimits: %v", err)
	}
	if err := validateLogBlockRangeWithLimit(filter, head, limits.MaxBlockRange); err != nil {
		t.Fatalf("expected 10000-block range to pass under custom limit 10000: %v", err)
	}
	if err := validateLogBlockRangeWithLimit(filter, head, 5000); err == nil {
		t.Fatal("expected 10000-block range to fail under default 5000 limit")
	}

	// Custom MaxSubTopics=2 accepts 2 alternatives and rejects 3.
	const (
		topic1 = "0x0000000000000000000000000000000000000000000000000000000000000001"
		topic2 = "0x0000000000000000000000000000000000000000000000000000000000000002"
		topic3 = "0x0000000000000000000000000000000000000000000000000000000000000003"
	)
	okRaw := json.RawMessage(`{"topics":[["` + topic1 + `","` + topic2 + `"]]}`)
	if _, err := parseLogFilterJSONWithLimits(okRaw, func() uint64 { return head }, limits); err != nil {
		t.Fatalf("2 subtopics should pass MaxSubTopics=2: %v", err)
	}
	tooManyRaw := json.RawMessage(`{"topics":[["` + topic1 + `","` + topic2 + `","` + topic3 + `"]]}`)
	if _, err := parseLogFilterJSONWithLimits(tooManyRaw, func() uint64 { return head }, limits); err == nil {
		t.Fatal("3 subtopics must fail MaxSubTopics=2")
	}
}
