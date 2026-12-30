package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestExportHistoricalWithdrawJournalTail(t *testing.T) {
	dir := t.TempDir()
	datadir := filepath.Join(dir, "data")
	snapDir := filepath.Join(datadir, "gtron", "state-snapshots")
	jDir := filepath.Join(datadir, "gtron", "journal")
	db, src := rawdb.NewMemoryDatabase(), rawdb.NewMemoryDatabase()
	owner := tcommon.Address{0x41, 2}
	account := func(balance int64) []byte {
		t.Helper()
		core, err := types.NewAccountFromPB(&corepb.Account{Address: owner.Bytes(), Balance: balance}).MarshalStorageCoreV4()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := (&state.StateAccountV3{Version: state.StateAccountVersion, AccountProto: core, AccountKVRoot: state.EmptyKVRoot}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	live, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(db)))
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateAccountLatest(db, owner, account(400)); err != nil {
		t.Fatal(err)
	}
	cycleKey := []byte("current_cycle_number")
	if err := rawdb.WriteStateKVLatest(db, tcommon.SystemAccountAddress, 0, kvdomains.SystemDynamicProperty, cycleKey, binary.BigEndian.AppendUint64(nil, 10)); err != nil {
		t.Fatal(err)
	}
	j, err := archivejournal.Open(archivejournal.Config{Dir: jDir, StateEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	param, err := anypb.New(&contractpb.WithdrawBalanceContract{OwnerAddress: owner.Bytes()})
	if err != nil {
		t.Fatal(err)
	}
	var blocks [5]*types.Block
	var prev tcommon.Hash
	for n := uint64(1); n <= 4; n++ {
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: int64(n), ParentHash: prev.Bytes(), Timestamp: 3000 * int64(n)}},
			Transactions: []*corepb.Transaction{{RawData: &corepb.TransactionRaw{Timestamp: int64(n), Contract: []*corepb.Transaction_Contract{{Type: corepb.Transaction_Contract_WithdrawBalanceContract, Parameter: param}}}}},
		})
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatal(err)
		}
		blocks[n], prev = block, block.Hash()
		tr := &rawdb.StateTxRange{BlockNum: n, BlockHash: prev, BeginTxNum: 2*n - 1, EndTxNum: 2 * n}
		rows := []*rawdb.StateDomainChange{{BlockNum: n, BlockHash: prev, TxNum: tr.BeginTxNum, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: owner, PrevExists: true, Prev: account(100 * int64(n-1))}}
		if n == 4 {
			// A key touched only at the journal head must not fall back to live state.
			rows = append(rows, &rawdb.StateDomainChange{BlockNum: n, BlockHash: prev, TxNum: tr.EndTxNum, Seq: 1, FlatDomain: rawdb.StateFlatDomainKVLatest, Owner: tcommon.SystemAccountAddress, Domain: kvdomains.SystemDynamicProperty, Key: cycleKey, PrevExists: true, Prev: binary.BigEndian.AppendUint64(nil, 9)})
		}
		if n <= 2 {
			if err := rawdb.WriteStateTxRange(src, n, prev, tr.BeginTxNum, tr.EndTxNum); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateDomainChange(src, rows[0]); err != nil {
				t.Fatal(err)
			}
		} else {
			frame, err := archivejournal.EncodeStateBlockFrame(tr, rows)
			if err != nil {
				t.Fatal(err)
			}
			if err := j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: n, StateFrame: frame}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := j.PublishAppended(); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	refs, err := snapshots.BuildStateDomainChangeHistorySegmentsFromDB(src, snapDir, 1, 4, "history/state-domain-change-rewards.seg")
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshots.PublishManifest(snapDir, snapshots.NewManifest(1, 4, refs)); err != nil {
		t.Fatal(err)
	}
	cold, err := snapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer cold.Close()
	for _, n := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("prestate-%d", n), func(t *testing.T) {
			opts := historicalWithdrawExportOptions{
				DB: db, ChainDB: rawdb.NewChainDB(db, rawdb.NoopAncient{}), ColdHistory: cold, LiveState: live,
				DataDir: datadir, SnapshotDir: snapDir, HeadNumber: 4, PrestateBlock: n, Owner: owner,
				WithdrawTxID: blocks[n+1].Transactions()[0].Hash().Hex(), ExpectedBalance: 100 * int64(n),
				OutputPath: filepath.Join(dir, fmt.Sprintf("reward-%d.json", n)), Timeout: time.Minute,
				MaxCycles: historicalWithdrawMaxCycles, MaxKeys: historicalWithdrawMaxKeys, MaxOutputBytes: historicalWithdrawMaxOutputBytes,
			}
			if err := exportHistoricalWithdrawInputs(opts); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(opts.OutputPath)
			if err != nil {
				t.Fatal(err)
			}
			var out historicalWithdrawExport
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatal(err)
			}
			if out.Inputs.AccountBalance != opts.ExpectedBalance || out.Inputs.CurrentCycle.Value != 9 || !out.Inputs.CurrentCycle.Present || out.Chain.StateTxRange.BlockHash != blocks[n].Hash() {
				t.Fatalf("wrong historical inputs: %+v range=%+v", out.Inputs, out.Chain.StateTxRange)
			}
		})
	}
}
