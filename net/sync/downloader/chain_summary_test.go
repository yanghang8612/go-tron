package downloader

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// newTestChain spins up an in-memory chain seeded with `numBlocks`
// trivially-linked blocks on top of genesis. Mirrors makeTestChain /
// makeChainWithBlocks in net/ but kept local so the package has no test
// dependency on the net package.
func newTestChain(t *testing.T, numBlocks int) *core.BlockChain {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := state.NewDatabase(diskdb)
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: tcommon.Address{0x41, 1}, Balance: 1_000_000},
		},
	}
	core.SetupGenesisBlock(diskdb, genesis)
	bc, err := core.NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= numBlocks; i++ {
		parent := bc.CurrentBlock()
		block := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:     int64(i),
					Timestamp:  int64(i) * 3000,
					ParentHash: parent.Hash().Bytes(),
				},
			},
		})
		if err := bc.InsertBlockWithoutVerify(block); err != nil {
			t.Fatalf("insert #%d: %v", i, err)
		}
	}
	return bc
}

func TestBuildChainSummaryGenesisOnly(t *testing.T) {
	bc := newTestChain(t, 0)
	summary := BuildChainSummary(bc)
	if len(summary) != 1 {
		t.Fatalf("expected 1 entry in chain summary, got %d", len(summary))
	}
	if summary[0].Number() != 0 {
		t.Fatalf("expected genesis in summary, got block #%d", summary[0].Number())
	}
}

func TestBuildChainSummaryAscendingOrder(t *testing.T) {
	bc := newTestChain(t, 10)
	summary := BuildChainSummary(bc)
	// Ascending order — java-tron's SyncBlockChainMsgHandler.check enforces
	// summary[last].num >= peer.lastSyncBlockId.num, so the head must be
	// last and genesis must be first.
	if got := summary[0].Number(); got != 0 {
		t.Fatalf("first summary entry should be genesis (#0), got #%d", got)
	}
	last := summary[len(summary)-1]
	if last.Number() != 10 {
		t.Fatalf("last summary entry should be head (#10), got #%d", last.Number())
	}
	for i := 1; i < len(summary); i++ {
		if summary[i].Number() <= summary[i-1].Number() {
			t.Fatalf("summary not strictly ascending at i=%d: %d -> %d",
				i, summary[i-1].Number(), summary[i].Number())
		}
	}
}

func TestBuildChainSummaryExponentialSpacing(t *testing.T) {
	bc := newTestChain(t, 32)
	summary := BuildChainSummary(bc)
	for i, want := range []uint64{0, 17, 25, 29, 31, 32} {
		if len(summary) != 6 || summary[i].Number() != want {
			t.Fatalf("java-tron locator mismatch at %d: %v", i, summary)
		}
	}
}

func TestFindCommonBlockSharedPrefix(t *testing.T) {
	bc := newTestChain(t, 5)
	block3 := bc.GetBlockByNumber(3)
	block0 := bc.GetBlockByNumber(0)
	// SYNC_BLOCK_CHAIN summaries are oldest-first on the wire.
	peerSummary := []types.BlockID{block0.ID(), block3.ID()}
	commonNum := FindCommonBlock(bc, peerSummary)
	if commonNum != 3 {
		t.Fatalf("expected common block #3, got #%d", commonNum)
	}
}

func TestFindCommonBlockReturnsHighestSharedSummaryEntry(t *testing.T) {
	bc := newTestChain(t, 8)
	summary := BuildChainSummary(bc)

	if got := FindCommonBlock(bc, summary); got != 8 {
		t.Fatalf("common block = %d, want highest shared block 8", got)
	}
}

func TestFindCommonBlockNoMatch(t *testing.T) {
	bc := newTestChain(t, 0)
	fakeID := types.BlockID{Hash: tcommon.Hash{0xFF}, Num: 100}
	commonNum := FindCommonBlock(bc, []types.BlockID{fakeID})
	if commonNum != 0 {
		t.Fatalf("expected common block #0 (genesis fallback), got #%d", commonNum)
	}
}

func TestFindCommonBlockSummaryContainsHead(t *testing.T) {
	bc := newTestChain(t, 7)
	head := bc.CurrentBlock()
	peerSummary := []types.BlockID{head.ID()}
	if got := FindCommonBlock(bc, peerSummary); got != head.Number() {
		t.Fatalf("expected head #%d, got #%d", head.Number(), got)
	}
}

func TestFindCommonBlockSkipsBlocksAboveHead(t *testing.T) {
	bc := newTestChain(t, 3)
	// A summary entry numbered above our head should be ignored; the
	// genesis fallback returns 0 if nothing else matches.
	future := types.BlockID{Hash: tcommon.Hash{0xAB}, Num: 100}
	if got := FindCommonBlock(bc, []types.BlockID{future}); got != 0 {
		t.Fatalf("expected 0 when summary entry above head, got #%d", got)
	}
	// But a later entry that does match should win.
	block2 := bc.GetBlockByNumber(2)
	if got := FindCommonBlock(bc, []types.BlockID{future, block2.ID()}); got != 2 {
		t.Fatalf("expected #2 (skipping future), got #%d", got)
	}
}

func TestBuildChainSummaryFromSolidAnchor(t *testing.T) {
	bc := newTestChain(t, 8)
	summary := BuildChainSummaryFrom(bc, 5)
	if len(summary) == 0 {
		t.Fatal("expected non-empty summary")
	}
	if summary[0].Number() != 5 {
		t.Fatalf("oldest entry = #%d, want solid anchor #5", summary[0].Number())
	}
	if summary[len(summary)-1].Number() != 8 {
		t.Fatalf("newest entry = #%d, want head #8", summary[len(summary)-1].Number())
	}
	// Clamped low > head returns [head].
	clamped := BuildChainSummaryFrom(bc, 99)
	if len(clamped) != 1 || clamped[0].Number() != 8 {
		t.Fatalf("clamped summary = %+v, want [head #8]", clamped)
	}
}
