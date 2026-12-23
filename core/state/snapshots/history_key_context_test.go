package snapshots

import (
	"context"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestHistoryKeySeekWithMaintenanceContextBindsAccessorOnce(t *testing.T) {
	dir := t.TempDir()
	owner := common.Address{common.AddressPrefixMainnet}
	bh := common.Hash{0xaa}
	changes := []*rawdb.StateDomainChange{
		{
			BlockNum: 1, BlockHash: bh, TxNum: 1, Seq: 1,
			FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: owner,
			Generation: 0, Domain: kvdomains.ContractStorage, Key: []byte{1},
			PrevExists: true, Prev: []byte("val"),
		},
	}
	txRanges := []*rawdb.StateTxRange{{BlockNum: 1, BlockHash: bh, BeginTxNum: 1, EndTxNum: 512}}
	h, _, a, err := writeHistorySegmentFiles(dir, SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory,
		FromTxNum: 1, ToTxNum: 512, Path: "history/state-domain-change-1-512.seg",
	}, changes, txRanges)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	ctx := maintenance.WithWorkCheckpoint(context.Background(), func(uint64) error { calls++; return nil })
	key := stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, 0, kvdomains.ContractStorage, []byte{1})
	seen := 0
	err = iterateStateDomainChangeBinarySegmentByAccessorKeysFile(ctx, dir, h, a, [][]byte{key}, 1, 512, func(_ []byte, c *rawdb.StateDomainChange) (bool, error) { seen++; return false, nil })
	if err != nil || seen != 1 || calls == 0 {
		t.Fatalf("seen=%d checkpoints=%d err=%v", seen, calls, err)
	}
}
