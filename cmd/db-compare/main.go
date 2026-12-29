package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ethereum/go-ethereum/ethdb"
	gtronlog "github.com/tronprotocol/go-tron/common/log"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/tronprotocol/go-tron/core/state"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/internal/dbcompare"
)

func main() {
	var (
		gtronPath         = flag.String("gtron", "", "gtron --datadir, <datadir>/gtron, or chaindata path (stopped or read-only clone)")
		javaPath          = flag.String("java", "", "java-tron output-directory or database path (node must be stopped)")
		height            = flag.Uint64("height", 0, "exact height expected at both database heads (0 with --auto-height uses java head)")
		autoHeight        = flag.Bool("auto-height", false, "derive target height from java properties/latest_block_header_number when --height is 0")
		network           = flag.String("network", "auto", "network fork rules: auto, mainnet, or nile")
		dbCache           = flag.Int("db.cache", 2048, "Pebble read-only cache size in MiB")
		dbHandles         = flag.Int("db.handles", 2048, "Pebble open file handles limit")
		maxDiffs          = flag.Int("max-diffs", 10000, "maximum detailed differences retained in output")
		storeDiffs        = flag.Int("max-diffs-per-store", 100, "maximum detailed differences retained for each store (0 disables per-store cap)")
		liveDiffs         = flag.Int("live-max-diffs", 1000, "maximum detailed differences written to each in-progress JSON snapshot")
		jsonOut           = flag.Bool("json", false, "write the full report as JSON")
		oneWay            = flag.Bool("java-only-accounts", false, "skip reverse detection of accounts present only in gtron")
		reverseStores     = flag.Bool("reverse-stores", true, "enable reverse detection of gtron-only rows across supported stores")
		strictLegacyStats = flag.Bool("strict-legacy-stats", false, "enforce raw byte equality on pre-v3.7 mainnet non-consensus stats (witness.totalMissed and BLOCK_FILLED_SLOTS_INDEX)")
		workers           = flag.Int("workers", 0, "parallel comparison workers for large stores (0=auto, maximum 64)")
		onlyStore         = flag.String("only-store", "", "compare only one store (e.g. storage-row, properties, account)")
		storesFlag        = flag.String("stores", "", "comma-separated allowlist of stores to compare")
		excludeStores     = flag.String("exclude-stores", "", "comma-separated denylist of stores to skip")
		checkpointDir     = flag.String("checkpoint-dir", "", "directory for per-store atomic checkpoints to resume long runs")
		asOfOverlayDir    = flag.String("as-of-overlay-dir", "", "Pebble directory to build/reuse a reverse-changeset overlay when gtron head > target height")
		storageMode       = flag.String("storage-mode", "bucket", "storage-row comparison mode: bucket (zero-temp-disk 4096-way set hash) or full-index")
		tmpDir            = flag.String("tmp-dir", "", "temporary directory for full-index mode (default OS temp dir)")
		quiet             = flag.Bool("quiet", false, "suppress progress logs written to stderr")
	)
	flag.Parse()
	if *maxDiffs < 0 || *storeDiffs < 0 || *liveDiffs < 0 {
		fmt.Fprintln(os.Stderr, "--max-diffs, --max-diffs-per-store and --live-max-diffs must be non-negative")
		os.Exit(2)
	}
	if *gtronPath == "" || *javaPath == "" {
		fmt.Fprintln(os.Stderr, "--gtron and --java are required")
		flag.Usage()
		os.Exit(2)
	}
	if *storageMode != "bucket" && *storageMode != "full-index" {
		fmt.Fprintf(os.Stderr, "unsupported --storage-mode %q (want bucket or full-index)\n", *storageMode)
		os.Exit(2)
	}
	storesList, excludeList := splitStoreFilterFlags(*storesFlag, *excludeStores)
	if _, err := dbcompare.ValidateStoreSelection(*onlyStore, storesList, excludeList); err != nil {
		fmt.Fprintf(os.Stderr, "invalid store selection: %v\n", err)
		os.Exit(2)
	}
	gtronlog.SetupCLI()
	cliLog := gtronlog.NewModule("db-compare")
	logf := func(format string, args ...any) {
		if !*quiet {
			cliLog.Info(fmt.Sprintf(format, args...))
		}
	}
	liveJSON, err := newLiveJSONOutput(os.Stdout, *jsonOut)
	if err != nil {
		fatal("prepare live JSON output", err)
	}
	writeInitialJSON := func(stage string) {
		if liveJSON == nil {
			return
		}
		snapshot := &dbcompare.Report{
			Height: *height, Stores: []dbcompare.StoreResult{},
			Progress: &dbcompare.ReportProgress{Phase: "opening", Stage: stage},
		}
		if err := liveJSON.Write(snapshot); err != nil {
			fatal("write live JSON report", err)
		}
	}

	gtronDir, historyDir, ancientDir, snapDir := dbcompare.ResolveGtronDataSubdirs(*gtronPath)
	writeInitialJSON("opening gtron database (read-only)")
	logf("opening gtron database read-only path=%s cache=%dMiB handles=%d", gtronDir, *dbCache, *dbHandles)
	gtronBase, err := rawdb.NewPebbleDBReadOnly(gtronDir, *dbCache, *dbHandles)
	if err != nil {
		fatal("open gtron database read-only (stop gtron or use a consistent clone)", err)
	}
	defer gtronBase.Close()
	logf("opened gtron database read-only")

	var ancientReader rawdb.AncientReader = rawdb.NoopAncient{}
	var fz *rawdbfreezer.Freezer
	if ancientDir != "" {
		fz, err = rawdbfreezer.NewFreezer(ancientDir, "", true, rawdbfreezer.FreezerTableSize, chainfreezer.FreezerTableSet())
		if err != nil {
			fatal("open gtron ancient freezer read-only", err)
		}
		defer fz.Close()
		ancientReader = rawdb.NewFreezerReader(fz)
		logf("opened gtron ancient freezer read-only path=%s", ancientDir)
	}

	var snapMgr *statesnapshots.Manager
	var codeCold state.StateCodeColdHistoryAtOrBefore
	if snapDir != "" {
		snapMgr, err = statesnapshots.OpenManager(snapDir)
		if err != nil {
			fatal("open gtron state-snapshots read-only", err)
		}
		defer func() { _ = snapMgr.Close() }()
		codeCold = snapMgr
		if fz != nil {
			ancientReader = rawdb.NewFallbackAncientReader(rawdb.NewFreezerReader(fz), snapMgr)
		} else {
			ancientReader = snapMgr
		}
		logf("opened gtron state-snapshots path=%s", snapDir)
	}

	baseChainDB := rawdb.NewChainDB(gtronBase, ancientReader)
	if snapMgr != nil {
		baseChainDB.SetChainIndexReader(snapMgr)
	}

	javaDir := dbcompare.ResolveJavaDatabaseDir(*javaPath)
	writeInitialJSON("opening java-tron stores")
	logf("opening java-tron stores path=%s", javaDir)
	java, err := dbcompare.OpenJavaStores(*javaPath)
	if err != nil {
		fatal("open java-tron database (stop java-tron first)", err)
	}
	defer java.Close()
	logf("opened java-tron stores discovered=%d engine=%s split_block_num=%d wal_recovered=%v", len(java.Discovered()), java.Engine, java.SplitBlockNum, java.WALRecoveredStores)

	targetHeight := *height
	if targetHeight == 0 && *autoHeight {
		targetHeight, err = dbcompare.ReadJavaHead(java.Properties)
		if err != nil {
			fatal("auto-detect java head height", err)
		}
		logf("auto-detected target height from java snapshot height=%d", targetHeight)
	}

	var gtron ethdb.KeyValueStore = gtronBase
	var asOfMeta *dbcompare.AsOfOverlayMeta
	var codeColdTxNum uint64
	if *asOfOverlayDir != "" {
		gtronHeadNum, headErr := dbcompare.ReadGtronHead(gtronBase, baseChainDB)
		if headErr != nil {
			fatal("read gtron base head height", headErr)
		}
		if gtronHeadNum > targetHeight {
			writeInitialJSON("building as-of reverse-changeset overlay")
			var historyDB ethdb.KeyValueStore
			if historyDir != "" {
				historyDB, err = rawdb.NewPebbleDBReadOnly(historyDir, 256, 256)
				if err != nil {
					fatal("open gtron history read-only", err)
				}
				defer historyDB.Close()
				logf("opened gtron history read-only path=%s", historyDir)
			}
			overlayDB, ovErr := rawdb.NewPebbleDB(*asOfOverlayDir, 512, 512)
			if ovErr != nil {
				fatal("open as-of overlay database", ovErr)
			}
			defer overlayDB.Close()
			var journalDir string
			cand := filepath.Join(filepath.Dir(gtronDir), "journal")
			if info, stErr := os.Stat(cand); stErr == nil && info.IsDir() {
				journalDir = cand
				logf("found gtron archive journal path=%s", journalDir)
			} else {
				logf("no gtron archive journal directory at path=%s; relying on cold snapshots / hot history", cand)
			}
			asOfMeta, err = dbcompare.BuildAsOfOverlay(context.Background(), dbcompare.AsOfOverlayConfig{
				BaseChainData:   gtronBase,
				HistoryDB:       historyDB,
				SnapshotManager: snapMgr,
				ChainDB:         baseChainDB,
				OverlayDB:       overlayDB,
				JournalDir:      journalDir,
				TargetHeight:    targetHeight,
				Logf:            logf,
			})
			if err != nil {
				fatal("build as-of overlay", err)
			}
			gtron = dbcompare.NewOverlayKV(overlayDB, gtronBase)
			codeColdTxNum = asOfMeta.TargetTxNum
		} else {
			logf("gtron base head=%d already matches target=%d; skipping as-of overlay", gtronHeadNum, targetHeight)
		}
	}

	chainDB := rawdb.NewChainDB(gtron, ancientReader)
	if snapMgr != nil {
		chainDB.SetChainIndexReader(snapMgr)
	}

	writeInitialJSON("starting comparison")
	progressJSON := newLiveProgressWriter(liveJSON)
	progressDifferenceLimit := *liveDiffs

	checkpointFP := buildCLICheckpointFingerprint(gtronDir, historyDir, ancientDir, snapDir, javaDir, *asOfOverlayDir, snapMgr)
	report, err := dbcompare.Compare(gtron, java, dbcompare.Options{
		Height: targetHeight, OnlyStore: *onlyStore, Stores: storesList, ExcludeStores: excludeList,
		CheckpointDir: *checkpointDir, CheckpointFingerprint: checkpointFP, Network: *network, ChainDB: chainDB,
		CodeColdHistory: codeCold, CodeColdTxNum: codeColdTxNum,
		StorageMode: *storageMode, TmpDir: *tmpDir,
		MaxDifferences: *maxDiffs, MaxDifferencesPerStore: *storeDiffs,
		ReverseAccounts: !*oneWay, ReverseStores: *reverseStores, StrictLegacyStats: *strictLegacyStats, AsOfMeta: asOfMeta,
		Workers:                *workers,
		ProgressMaxDifferences: &progressDifferenceLimit,
		Progress: func(event dbcompare.ProgressEvent) {
			if event.Snapshot != nil {
				progressJSON.Submit(liveReportSnapshot(event.Snapshot, *liveDiffs))
			}
			if *quiet {
				return
			}
			elapsed := gtronlog.Duration(event.Elapsed)
			switch event.Phase {
			case "start":
				cliLog.Info("Store comparison started", "store", event.Store)
			case "skip":
				cliLog.Info("Store comparison skipped", "store", event.Store, "detail", event.Detail)
			case "progress":
				r := event.Result
				cliLog.Info("Store comparison progress",
					"store", event.Store, "rows", event.Rows, "stage", event.Detail,
					"compared", r.Compared, "equal", r.Equal, "different", r.Different,
					"missingGtron", r.MissingGtron, "missingJava", r.MissingJava,
					"invalid", r.Invalid, "skipped", r.Skipped, "mismatches", r.Mismatches(),
					"elapsed", elapsed)
			case "done":
				r := event.Result
				cliLog.Info("Store comparison done",
					"store", event.Store, "compared", r.Compared, "equal", r.Equal,
					"different", r.Different, "missingGtron", r.MissingGtron,
					"missingJava", r.MissingJava, "invalid", r.Invalid,
					"skipped", r.Skipped, "mismatches", r.Mismatches(),
					"elapsed", elapsed)
			case "info":
				cliLog.Info(event.Detail)
			}
		},
	})
	if err != nil {
		_ = progressJSON.Close()
		fatal("compare databases", err)
	}
	if err := progressJSON.Close(); err != nil {
		fatal("write live JSON report", err)
	}
	report.Sort()
	logf("comparison complete stores=%d mismatches=%d state_coverage_complete=%t", len(report.Stores), report.Mismatches(), report.StateCoverageComplete)
	if *jsonOut {
		if liveJSON != nil {
			if err := liveJSON.Write(report); err != nil {
				fatal("write final JSON report", err)
			}
		} else {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			if err := enc.Encode(report); err != nil {
				fatal("encode report", err)
			}
		}
	} else {
		fmt.Printf("height=%d gtron_head=%d java_head=%d state_coverage_complete=%t mismatches=%d\n",
			report.Height, report.GtronHead, report.JavaHead, report.StateCoverageComplete, report.Mismatches())
		for _, s := range report.Stores {
			fmt.Printf("%-34s scope=%-11s present=%-5t compared=%d equal=%d different=%d missing_gtron=%d missing_java=%d invalid=%d skipped=%d\n",
				s.Name, s.Scope, s.Present, s.Compared, s.Equal, s.Different, s.MissingGtron, s.MissingJava, s.Invalid, s.Skipped)
		}
		if len(report.UnsupportedStateStores) != 0 {
			fmt.Printf("unsupported_state_stores=%v\n", report.UnsupportedStateStores)
		}
		if len(report.UnclassifiedStores) != 0 {
			fmt.Printf("unclassified_stores=%v\n", report.UnclassifiedStores)
		}
		if len(report.ExcludedStores) != 0 {
			fmt.Printf("excluded_non_state_stores=%v\n", report.ExcludedStores)
		}
		for _, d := range report.Differences {
			fmt.Printf("\n[%s] %s %s\n%s\n", d.Store, d.Kind, d.Key, d.Detail)
		}
	}
	if !report.StateCoverageComplete && *onlyStore == "" && strings.TrimSpace(*storesFlag) == "" && strings.TrimSpace(*excludeStores) == "" {
		fmt.Fprintln(os.Stderr, "state-store coverage is incomplete; see unsupported_state_stores/unclassified_stores")
		os.Exit(2)
	}
	if report.Mismatches() != 0 {
		os.Exit(1)
	}
}

// liveJSONOutput periodically replaces a redirected regular file with the
// latest complete JSON snapshot. Pipes and terminals keep the traditional
// single final JSON document behavior.
type liveJSONOutput struct {
	file *os.File
}

// liveProgressWriter keeps JSON serialization and file replacement off the
// comparison hot path. Its single-slot queue coalesces stale snapshots: a slow
// disk should delay visibility of progress, never database comparison itself.
type liveProgressWriter struct {
	output *liveJSONOutput
	queue  chan *dbcompare.Report
	done   chan struct{}
	err    error
}

func newLiveProgressWriter(output *liveJSONOutput) *liveProgressWriter {
	w := &liveProgressWriter{output: output}
	if output == nil {
		return w
	}
	w.queue = make(chan *dbcompare.Report, 1)
	w.done = make(chan struct{})
	go func() {
		defer close(w.done)
		for snapshot := range w.queue {
			if w.err == nil {
				w.err = w.output.Write(snapshot)
			}
		}
	}()
	return w
}

func (w *liveProgressWriter) Submit(snapshot *dbcompare.Report) {
	if w == nil || w.output == nil || snapshot == nil {
		return
	}
	select {
	case w.queue <- snapshot:
		return
	default:
	}
	// Replace an obsolete queued snapshot without waiting for the writer.
	select {
	case <-w.queue:
	default:
	}
	select {
	case w.queue <- snapshot:
	default:
	}
}

func (w *liveProgressWriter) Close() error {
	if w == nil || w.output == nil {
		return nil
	}
	close(w.queue)
	<-w.done
	return w.err
}

func newLiveJSONOutput(file *os.File, enabled bool) (*liveJSONOutput, error) {
	if !enabled {
		return nil, nil
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil
	}
	return &liveJSONOutput{file: file}, nil
}

func (o *liveJSONOutput) Write(value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := o.file.Truncate(0); err != nil {
		return err
	}
	if _, err := o.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	n, err := o.file.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

// liveReportSnapshot bounds the expensive, repeatedly-marshaled diagnostics in
// an in-progress file. Store mismatch counters remain authoritative and the
// final write still contains up to --max-diffs details.
func liveReportSnapshot(report *dbcompare.Report, maxDifferences int) *dbcompare.Report {
	if report == nil {
		return nil
	}
	snapshot := *report
	limit := len(report.Differences)
	if limit > maxDifferences {
		limit = maxDifferences
	}
	snapshot.Differences = append([]dbcompare.Difference(nil), report.Differences[:limit]...)
	return &snapshot
}

func splitStoreFilterFlags(storesFlag, excludeFlag string) (storesList, excludeList []string) {
	if storesFlag != "" {
		storesList = strings.Split(storesFlag, ",")
	}
	if excludeFlag != "" {
		excludeList = strings.Split(excludeFlag, ",")
	}
	return storesList, excludeList
}

func canonicalCLIPath(p string) string {
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(p)
}

func buildCLICheckpointFingerprint(gtronDir, historyDir, ancientDir, snapDir, javaDir, overlayDir string, snapMgr *statesnapshots.Manager) string {
	var manifest *statesnapshots.Manifest
	if snapMgr != nil {
		manifest = snapMgr.Manifest()
	}
	return buildCLICheckpointFingerprintWithManifest(gtronDir, historyDir, ancientDir, snapDir, javaDir, overlayDir, manifest)
}

func buildCLICheckpointFingerprintWithManifest(gtronDir, historyDir, ancientDir, snapDir, javaDir, overlayDir string, manifest *statesnapshots.Manifest) string {
	parts := []string{
		"gtron=" + canonicalCLIPath(gtronDir),
		"history=" + canonicalCLIPath(historyDir),
		"ancient=" + canonicalCLIPath(ancientDir),
		"snap=" + canonicalCLIPath(snapDir),
		"java=" + canonicalCLIPath(javaDir),
		"overlay=" + canonicalCLIPath(overlayDir),
	}
	if manifest != nil {
		if raw, err := json.Marshal(manifest); err == nil {
			sum := sha256.Sum256(raw)
			parts = append(parts, "manifest_sha256="+hex.EncodeToString(sum[:]))
		} else {
			parts = append(parts, fmt.Sprintf("manifest=v%d:g%d:%d:%d:%d:%d",
				manifest.Version, manifest.Generation, manifest.LatestStateTxNum,
				len(manifest.Segments), manifest.VisibleTxStart, manifest.VisibleTxEnd))
		}
	}
	return strings.Join(parts, "|")
}

func fatal(action string, err error) {
	fmt.Fprintf(os.Stderr, "%s: %v\n", action, err)
	os.Exit(2)
}
