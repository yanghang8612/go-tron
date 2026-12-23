package snapshots

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func stagingDenseColdFixture(tb testing.TB, _ string, rowsPerBlock int) (string, *Manifest, []rawdb.HistoryStagingBlockProof) {
	tb.Helper()
	dir := tb.TempDir()
	blocks := make([]rawdb.HistoryStagingBlockProof, rawdb.StateHistoryChunkBucketBlocks)
	ranges := make([]*rawdb.StateTxRange, len(blocks))
	changes := make([]*rawdb.StateDomainChange, 0, len(blocks)*rowsPerBlock)
	for i := range blocks {
		number := uint64(i + 1024)
		hash := common.Hash{byte(number >> 8), byte(number)}
		blocks[i] = rawdb.HistoryStagingBlockProof{Number: number, Hash: hash, BeginTxNum: number, EndTxNum: number}
		ranges[i] = &rawdb.StateTxRange{BlockNum: number, BlockHash: hash, BeginTxNum: number, EndTxNum: number}
		for row := 0; row < rowsPerBlock; row++ {
			change := binaryStateDomainChange(number, number, uint64(row+1), fmt.Sprintf("dense-%04d-%03d", i, row))
			change.BlockHash = hash
			changes = append(changes, change)
		}
	}
	ref := SegmentRef{
		Dataset:   SegmentDatasetStateDomainChange,
		Kind:      SegmentHistory,
		FromTxNum: blocks[0].BeginTxNum,
		ToTxNum:   blocks[len(blocks)-1].EndTxNum,
		Path:      stateDomainChangeHistorySegmentPath(blocks[0].BeginTxNum, blocks[len(blocks)-1].EndTxNum),
	}
	history, _, accessor, err := writeHistorySegmentFiles(dir, ref, changes, ranges)
	if err != nil {
		tb.Fatal(err)
	}
	manifest := NewManifestForChain(blocks[0].BeginTxNum, blocks[len(blocks)-1].EndTxNum,
		[]SegmentRef{history, accessor}, ChainIdentity{ChainID: 1, NetworkID: 1, GenesisHash: "0x01"})
	if err := manifest.ValidateProduction(); err != nil {
		tb.Fatal(err)
	}
	return dir, manifest, blocks
}

type stagingReadCounter struct {
	historySegmentReader
	reads       uint64
	cancel      context.CancelFunc
	cancelAfter uint64
}

func (r *stagingReadCounter) ReadAt(p []byte, off int64) (int, error) {
	r.reads++
	if r.cancel != nil && r.reads == r.cancelAfter {
		r.cancel()
	}
	return r.historySegmentReader.ReadAt(p, off)
}

func stagingCountedProver(tb testing.TB, format string, rowsPerBlock int) (*HistoryStagingColdProver, SegmentRef, [32]byte, []rawdb.HistoryStagingBlockProof, *stagingReadCounter) {
	tb.Helper()
	dir, manifest, blocks := stagingDenseColdFixture(tb, format, rowsPerBlock)
	p, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		tb.Fatal(err)
	}
	p.EnableReaderReuse()
	needed := make([]bool, len(blocks))
	for i := range needed {
		needed[i] = true
	}
	if _, err := p.Build(context.Background(), blocks, needed); err != nil {
		_ = p.Close()
		tb.Fatal(err)
	}
	ref := p.open.refs[0]
	id := p.open.id
	reader, ok := p.open.history.(*stateDomainChangeHistoryReader)
	if !ok {
		_ = p.Close()
		tb.Fatalf("history reader type %T", p.open.history)
	}
	counter := &stagingReadCounter{historySegmentReader: reader.historySegmentReader}
	reader.historySegmentReader = counter
	return p, ref, id, blocks, counter
}

func TestHistoryStagingColdProofCursorMatchesPublicIterator(t *testing.T) {
	dir, manifest, blocks := stagingDenseColdFixture(t, "v7", 8)
	p, err := NewHistoryStagingColdProver(dir, manifest)
	if err != nil {
		t.Fatal(err)
	}
	p.EnableReaderReuse()
	defer p.Close()
	needed := make([]bool, len(blocks))
	for i := range needed {
		needed[i] = true
	}
	spans, err := p.Build(context.Background(), blocks, needed)
	if err != nil || len(spans) != 1 {
		t.Fatalf("Build = %+v, %v", spans, err)
	}
	var wantRecs [][32]byte
	var prevTx, ord uint64
	var havePrev bool
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	var histRef SegmentRef
	for _, r := range manifest.Segments {
		if r.Kind == SegmentHistory {
			histRef = r
			break
		}
	}
	if err := cfg.IterateHistoryRange(dir, manifest, histRef, blocks[0].BeginTxNum, blocks[len(blocks)-1].EndTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
		if !havePrev || change.TxNum != prevTx {
			ord = 0
		} else {
			ord++
		}
		prevTx, havePrev = change.TxNum, true
		wantRecs = append(wantRecs, historyStagingRecordDigest(change, ord))
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	rangeDigest, semantic := historyStagingSemanticDigest(blocks, wantRecs)
	if spans[0].RowCount != uint64(len(blocks)*8) || spans[0].TxRangeDigest != rangeDigest || spans[0].SemanticHash != semantic {
		t.Fatalf("cursor proof mismatch: got %+v", spans[0])
	}
}

func TestHistoryStagingColdProofCursorCancelsDuringRead(t *testing.T) {
	p, ref, id, blocks, counter := stagingCountedProver(t, "v7", 4)
	defer p.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	counter.reads = 0
	counter.cancel, counter.cancelAfter = cancel, 2
	if _, err := p.collectSpanRecords(ctx, ref, id, blocks); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-scan cancellation = %v", err)
	}
}

var _ io.ReaderAt = (*stagingReadCounter)(nil)
