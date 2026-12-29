package dbcompare

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// TestColdAudit20261229_BuildAsOfOverlayJournalCoverageAndMiddleGapRejection
// verifies [P1-10c] & [Codex-P1-7]:
//  1. BuildAsOfOverlay unwinds greenfield ArchiveJournal (.sjrn) tail changesets
//     without requiring a legacy Pebble history/ DB.
//  2. If any intermediate block in (TargetHeight, BaseHeadHeight] is missing
//     from cold + Pebble + ArchiveJournal (e.g. extents cover [1..2] and [4],
//     missing block 3), BuildAsOfOverlay fails closed with a coverage-gap error
//     rather than writing an incomplete overlay marked Complete.
func TestColdAudit20261229_BuildAsOfOverlayJournalCoverageAndMiddleGapRejection(t *testing.T) {
	base := rawdb.NewMemoryDatabase()
	defer base.Close()
	overlay := rawdb.NewMemoryDatabase()
	defer overlay.Close()
	chainDB := rawdb.NewChainDB(base, rawdb.NoopAncient{})

	var prevHash tcommon.Hash
	var blocks [5]*types.Block
	for n := uint64(0); n <= 4; n++ {
		b := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(n),
					Timestamp:      int64(1_700_000_000_000 + n*3000),
					ParentHash:     prevHash.Bytes(),
					WitnessAddress: address(0x11),
				},
			},
		})
		blocks[n] = b
		prevHash = b.Hash()
		if err := rawdb.WriteBlock(base, b); err != nil {
			t.Fatal(err)
		}
	}
	rawdb.WriteHeadBlockHash(base, blocks[4].Hash())

	accA := tcommon.BytesToAddress(address(0xa1))
	encodeAcc := func(addr tcommon.Address, balance int64) []byte {
		coreBytes, err := types.NewAccountFromPB(&corepb.Account{Address: addr.Bytes(), Balance: balance}).MarshalStorageCoreV4()
		if err != nil {
			t.Fatal(err)
		}
		env, err := (&state.StateAccountV3{Version: state.StateAccountVersion, AccountProto: coreBytes, AccountKVRoot: state.EmptyKVRoot}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		return env
	}
	accA100, accA200, accA300, accA400 := encodeAcc(accA, 100), encodeAcc(accA, 200), encodeAcc(accA, 300), encodeAcc(accA, 400)
	if err := rawdb.WriteStateAccountLatest(base, accA, accA400); err != nil {
		t.Fatal(err)
	}
	if _, err := domains.RebuildMuHashCommitment(base); err != nil {
		t.Fatal(err)
	}

	// Write contiguous journal extents covering [1..4] (MaxBlocks=1 so each block is its own extent file).
	jDir := t.TempDir()
	j, err := archivejournal.Open(archivejournal.Config{
		Dir:                jDir,
		StateEnabled:       true,
		LiveTipStateLimits: archivejournal.StateSealLimits{MaxBlocks: 1},
	})
	if err != nil {
		t.Fatalf("archivejournal.Open: %v", err)
	}
	beforeVals := map[uint64][]byte{2: accA100, 3: accA200, 4: accA300}
	for n := uint64(1); n <= 4; n++ {
		tr := &rawdb.StateTxRange{BlockNum: n, BlockHash: blocks[n].Hash(), BeginTxNum: n * 10, EndTxNum: n*10 + 1}
		var rows []*rawdb.StateDomainChange
		if prev, has := beforeVals[n]; has {
			rows = append(rows, &rawdb.StateDomainChange{
				BlockNum:   n,
				BlockHash:  blocks[n].Hash(),
				TxNum:      n*10 + 1,
				Seq:        1,
				FlatDomain: rawdb.StateFlatDomainAccountLatest,
				Owner:      accA,
				PrevExists: true,
				Prev:       prev,
			})
		}
		sf, err := archivejournal.EncodeStateBlockFrame(tr, rows)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.AppendBlockFrames([]archivejournal.FlushedBlockFrames{{BlockNum: n, StateFrame: sf}}); err != nil {
			t.Fatal(err)
		}
	}
	_ = j.Sync()
	_ = j.PublishAppended()
	_ = j.Close()

	// 1. Complete [1..4] journal coverage -> unwinds accA to balance 100 at target=1!
	meta, err := BuildAsOfOverlay(context.Background(), AsOfOverlayConfig{
		BaseChainData: base,
		ChainDB:       chainDB,
		OverlayDB:     overlay,
		JournalDir:    jDir,
		TargetHeight:  1,
	})
	if err != nil || !meta.Complete {
		t.Fatalf("BuildAsOfOverlay with contiguous journal [1..4] failed: meta=%+v err=%v", meta, err)
	}
	view := NewOverlayKV(overlay, base)
	sdb, err := state.New(tcommon.Hash{}, state.NewDatabase(rawdb.WrapKeyValueStore(view)))
	if err != nil {
		t.Fatal(err)
	}
	if got := sdb.GetAccount(accA); got == nil || got.Balance() != 100 {
		t.Fatalf("reverted accA balance = %+v, want 100", got)
	}

	// 2. Remove middle block #3's extent (leaving [1],[2] and [4] intact so endpoints 1 & 4 pass!)
	// -> BuildAsOfOverlay MUST fail closed on block 3 coverage gap!
	if err := os.Remove(filepath.Join(jDir, "state", "state-000000000003-0000000003.sjrn")); err != nil {
		t.Fatalf("remove block 3 extent: %v", err)
	}
	overlayGap := rawdb.NewMemoryDatabase()
	defer overlayGap.Close()
	_, gapErr := BuildAsOfOverlay(context.Background(), AsOfOverlayConfig{
		BaseChainData: base,
		ChainDB:       chainDB,
		OverlayDB:     overlayGap,
		JournalDir:    jDir,
		TargetHeight:  1,
	})
	if gapErr == nil || !strings.Contains(gapErr.Error(), "history coverage gap at block 3") {
		t.Fatalf("expected coverage gap error at block 3, got %v", gapErr)
	}
	if m, hasMeta, _ := ReadAsOfOverlayMeta(overlayGap); hasMeta && m != nil && m.Complete {
		t.Fatalf("incomplete overlay with middle-block gap was marked Complete: %+v", m)
	}
}
