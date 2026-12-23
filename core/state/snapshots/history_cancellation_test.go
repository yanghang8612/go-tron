package snapshots

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	gtronlog "github.com/tronprotocol/go-tron/common/log"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

// Cancel synchronously at an observable phase boundary, without timers or a
// production-only test hook. WithAttrs preserves the hook for module loggers.
type historyCancelLogHandler struct {
	slog.Handler
	onRecord func(slog.Record)
}

func (h historyCancelLogHandler) Handle(ctx context.Context, record slog.Record) error {
	h.onRecord(record)
	return h.Handler.Handle(ctx, record)
}

func (h historyCancelLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h historyCancelLogHandler) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	return h
}

func TestCompactHistoryCancellationPreservesManifestAndInputs(t *testing.T) {
	for _, phase := range []string{"validate-sources", "write-tx-ranges", "copy-records", "finalize-history", "verify-history", "before-manifest"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			refs := writeCompactionStateDomainChangeSegment(t, dir, 1, 1, binaryStateDomainChange(1, 1, 1, "a"))
			refs = append(refs, writeCompactionStateDomainChangeSegment(t, dir, 2, 2, binaryStateDomainChange(2, 2, 1, "b"))...)
			if err := PublishManifest(dir, NewManifest(1, 2, refs)); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(filepath.Join(dir, ManifestFile))
			if err != nil {
				t.Fatal(err)
			}
			files := historyCancellationFiles(t, dir)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			previous := gtronlog.Root()
			defer gtronlog.SetDefault(previous)
			var reached atomic.Bool
			gtronlog.SetDefault(gtronlog.NewLogger(historyCancelLogHandler{
				Handler: slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}),
				onRecord: func(record slog.Record) {
					match := phase == "before-manifest" && record.Message == "History cold snapshot compaction completed"
					if record.Message == "History cold snapshot compaction phase started" {
						record.Attrs(func(attr slog.Attr) bool {
							match = match || attr.Key == "phase" && attr.Value.String() == phase
							return true
						})
					}
					if match {
						reached.Store(true)
						cancel()
					}
				},
			}))
			result, err := CompactHistoryDomainContext(ctx, dir, SegmentDatasetStateDomainChange, CompactionConfig{DeleteObsolete: true})
			if !reached.Load() || !errors.Is(err, context.Canceled) || result.Merged {
				t.Fatalf("reached=%v result=%+v err=%v, want canceled unpublished merge", reached.Load(), result, err)
			}
			after, err := os.ReadFile(filepath.Join(dir, ManifestFile))
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("cancellation changed manifest: %v", err)
			}
			if got := historyCancellationFiles(t, dir); !reflect.DeepEqual(files, got) {
				t.Fatalf("cancellation leaked or removed files:\nbefore %v\nafter  %v", files, got)
			}
			gtronlog.SetDefault(previous)
			result, err = CompactHistoryDomainContext(context.Background(), dir, SegmentDatasetStateDomainChange, CompactionConfig{DeleteObsolete: true})
			if err != nil || !result.Merged {
				t.Fatalf("retry after cancellation = %+v, %v", result, err)
			}
			manifest, err := LoadProductionManifest(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := VerifyHistorySegmentWithCompanions(dir, manifest, compactionRefByKind(t, result, SegmentHistory)); err != nil {
				t.Fatalf("retry produced invalid history: %v", err)
			}
		})
	}
}

type historyCancelCheckContext struct {
	context.Context
	cancel context.CancelFunc
	check  func() bool
}

func (c *historyCancelCheckContext) Err() error {
	if c.check() {
		c.cancel()
	}
	return c.Context.Err()
}

func historyCancelAfterChecks(t *testing.T, checks int64) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var remaining atomic.Int64
	remaining.Store(checks)
	return &historyCancelCheckContext{Context: ctx, cancel: cancel, check: func() bool { return remaining.Add(-1) <= 0 }}
}

func TestHistoryCompactionCancelsDuringRecordCopy(t *testing.T) {
	const records = 8192
	dir := t.TempDir()
	changes := make([]*rawdb.StateDomainChange, records)
	for i := range changes {
		changes[i] = binaryStateDomainChange(uint64(i+1), uint64(i+1), 1, "shared-key")
	}
	refs := writeCompactionStateDomainChangeSegment(t, dir, 1, records, changes...)
	files := historyCancellationFiles(t, dir)
	cfg, _ := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	selection := historyCompactionSelection{fromTxNum: 1, toTxNum: records, aggregationSteps: 2,
		candidates: []historyCompactionCandidate{{history: refs[0], companions: refs[1:]}}}
	progress := newHistoryCompactionProgress(cfg.Dataset, 1, records, 1)
	defer progress.finish(context.Canceled)
	sources, err := collectStateDomainChangeBinaryCompactionSources(context.Background(), dir, selection, progress)
	if err != nil {
		t.Fatal(err)
	}
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &historyCancelCheckContext{Context: parent, cancel: cancel, check: func() bool {
		return progress.phase.Load() == historyCompactionPhaseCopyRecords && progress.recordsProcessed.Load() >= 4096
	}}
	_, _, _, err = writeCompactedHistoryKeyClusteredFiles(ctx, dir, cfg, selection, sources, progress)
	if !errors.Is(err, context.Canceled) || progress.recordsProcessed.Load() != 4096 {
		t.Fatalf("copy error=%v records=%d, want canceled at 4096", err, progress.recordsProcessed.Load())
	}
	if got := historyCancellationFiles(t, dir); !reflect.DeepEqual(files, got) {
		t.Fatalf("copy cancellation changed files: before=%v after=%v", files, got)
	}
}

func TestHistoryDictionaryBuildCancelsDuringETL(t *testing.T) {
	const records = 8192
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%v", spill), func(t *testing.T) {
			dir := t.TempDir()
			limit := 8 << 20
			if spill {
				limit = 16 << 10
			}
			build, err := newHistoryKeyDictionary(etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: limit}, dir, "history/test.seg")
			if err != nil {
				t.Fatal(err)
			}
			defer build.Close()
			for i := 0; i < records; i++ {
				if err := build.CollectKey(binaryStateDomainChange(uint64(i+1), uint64(i+1), 1, fmt.Sprintf("key-%08d", i))); err != nil {
					t.Fatal(err)
				}
			}
			if got := build.keys.Stats().SpilledRuns > 0; got != spill {
				t.Fatalf("dictionary spilled=%v, want %v", got, spill)
			}
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := &historyCancelCheckContext{Context: parent, cancel: cancel, check: func() bool {
				return build.keyCount >= records/2
			}}
			err = build.FinishDictionaryContext(ctx)
			if build.keyCount < records/2 || build.keyCount >= records || build.keys == nil {
				t.Fatalf("did not cancel in the middle of dictionary ETL: keys=%d", build.keyCount)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("build error = %v, want context.Canceled", err)
			}
			build.Close()
			if files := historyCancellationFiles(t, dir); len(files) != 0 {
				t.Fatalf("canceled ETL left files: %v", files)
			}
		})
	}
}

func historyCancellationFiles(t *testing.T, dir string) []string {
	t.Helper()
	var files []string
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			rel, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			files = append(files, rel)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return files
}
