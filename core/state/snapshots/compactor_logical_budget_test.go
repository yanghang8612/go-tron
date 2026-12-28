package snapshots

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestBudgetedHistoryCompactionLimitsLogicalBytes(t *testing.T) {
	candidates, read := budgetTestLeaves(
		historyCompactionInputCost{bytes: 10, records: 1, logicalBytes: 3 << 30},
		historyCompactionInputCost{bytes: 10, records: 1, logicalBytes: 768 << 20},
		historyCompactionInputCost{bytes: 10, records: 1, logicalBytes: 768 << 20},
		historyCompactionInputCost{bytes: 10, records: 1, logicalBytes: 768 << 20},
	)
	cfg := CompactionConfig{MaxInputBytes: 512 << 20, MaxInputRecords: 8_000_000, MaxInputLogicalBytes: 2 << 30, MaxSources: 16}
	selection, ok, err := selectBudgetedHistoryCompactionLeaves(context.Background(), candidates, cfg, read)
	if err != nil || !ok || selection.fromTxNum != 2 || selection.toTxNum != 3 || selection.inputLogicalBytes != 1536<<20 || selection.inputBytes != 20 || selection.inputRecords != 2 {
		t.Fatalf("high-ratio selection=%+v ok=%v err=%v", selection, ok, err)
	}
}

type compactionMetadataReadCounter struct {
	*bytes.Reader
	readBytes int
}

func (r *compactionMetadataReadCounter) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.Reader.ReadAt(p, off)
	r.readBytes += n
	return n, err
}

func TestHistoryCompactionLogicalMetadataRejectsLegacyContainers(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name  string
		magic string
	}{
		{name: "raw_v1_v6", magic: string(stateDomainChangeBinarySegmentMagic[:])},
		{name: "compressed_block", magic: "gtcblk01"},
		{name: "reference_container", magic: "GTHREF01"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := make([]byte, 128)
			copy(raw[:8], tc.magic)
			rel := tc.name + ".seg"
			if err := os.WriteFile(filepath.Join(dir, rel), raw, 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := readHistoryCompactionLogicalBytes(context.Background(), dir, SegmentRef{Path: rel, Size: uint64(len(raw))})
			if err == nil || !strings.Contains(err.Error(), "archive/pre-v1-legacy-cleanup") {
				t.Fatalf("expected legacy container fail-closed error for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestBudgetedHistoryCompactionRejectsRealHighlyCompressedValues(t *testing.T) {
	dir := t.TempDir()
	var refs []SegmentRef
	for i := uint64(1); i <= 2; i++ {
		change := binaryStateDomainChange(i, i, 1, "delegation")
		change.PrevExists = true
		change.Prev = bytes.Repeat([]byte{7}, 1<<20)
		history, _, accessor, err := writeHistorySegmentFiles(dir, SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: i, ToTxNum: i,
			Path: stateDomainChangeHistorySegmentPath(i, i),
		}, []*rawdb.StateDomainChange{change})
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, history, accessor)
	}
	if err := PublishManifest(dir, NewManifest(1, 2, refs)); err != nil {
		t.Fatal(err)
	}
	cfg := CompactionConfig{BusyLeafOnly: true, MaxSources: 2, MaxInputBytes: 512 << 20, MaxInputRecords: 8_000_000, MaxInputLogicalBytes: 2 << 20}
	result, err := CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, cfg)
	if err != nil || result.Merged {
		t.Fatalf("ignored logical overhead/value budget: result=%+v err=%v", result, err)
	}
	cfg.MaxInputLogicalBytes = 3 << 20
	result, err = CompactHistoryDomain(dir, SegmentDatasetStateDomainChange, cfg)
	if err != nil || !result.Merged || result.InputLogicalBytes <= 2<<20 || result.InputLogicalBytes >= 3<<20 || result.InputBytes >= 1<<20 || result.InputRecords != 2 {
		t.Fatalf("logical/physical accounting: result=%+v err=%v", result, err)
	}
}

