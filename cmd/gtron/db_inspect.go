package main

import (
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	"github.com/urfave/cli/v2"
)

var (
	dbInspectJSONFlag     = &cli.BoolFlag{Name: "json", Usage: "Write the complete inspection report as JSON"}
	dbInspectTopFlag      = &cli.IntFlag{Name: "top", Usage: "Show only the N largest chaindata keyspaces in text output (0 = all)", Value: 25}
	dbInspectProgressFlag = &cli.DurationFlag{Name: "progress", Usage: "Progress reporting interval (0 disables)", Value: 5 * time.Second}
)

type dbInspectionOutput struct {
	ChaindataPath          string                    `json:"chaindata_path"`
	ChaindataPhysicalBytes uint64                    `json:"chaindata_physical_bytes"`
	ScanSeconds            float64                   `json:"scan_seconds"`
	Chaindata              rawdb.DatabaseInspection  `json:"chaindata"`
	History                *historyStoreInspection   `json:"history,omitempty"`
	StateSnapshots         *stateSnapshotsInspection `json:"state_snapshots,omitempty"`
	Ancient                *ancientInspection        `json:"ancient,omitempty"`
}

type historyStoreInspection struct {
	Path          string                   `json:"path"`
	PhysicalBytes uint64                   `json:"physical_bytes"`
	ScanSeconds   float64                  `json:"scan_seconds"`
	Store         rawdb.DatabaseInspection `json:"store"`
}

type stateSnapshotsInspection struct {
	Path          string                  `json:"path"`
	PhysicalBytes uint64                  `json:"physical_bytes"`
	ManifestFound bool                    `json:"manifest_found"`
	ActiveFiles   int                     `json:"active_files"`
	ActiveBytes   uint64                  `json:"active_bytes"`
	RetiredFiles  int                     `json:"retired_files"`
	RetiredBytes  uint64                  `json:"retired_bytes"`
	Families      []snapshotFamilySummary `json:"families,omitempty"`
}

type ancientInspection struct {
	Path          string             `json:"path"`
	PhysicalBytes uint64             `json:"physical_bytes"`
	Head          uint64             `json:"head"`
	Tail          uint64             `json:"tail"`
	V2Coverage    uint64             `json:"v2_coverage"`
	Tables        []ancientTableStat `json:"tables"`
}

type ancientTableStat struct {
	Name          string  `json:"name"`
	Rows          uint64  `json:"rows"`
	PhysicalBytes uint64  `json:"physical_bytes"`
	VisibleBytes  uint64  `json:"visible_bytes"`
	HiddenBytes   uint64  `json:"hidden_bytes"`
	Percent       float64 `json:"percent"`
}

func dbInspectCommand() *cli.Command {
	return &cli.Command{
		Name:        "inspect",
		Usage:       "Scan an offline database and report storage across chaindata, history, state-snapshots, and ancient",
		Description: "The node using this datadir must be stopped. Chaindata (and separate history Pebble when present) is opened read-only and scanned by keyspace; state-snapshots and ancient files are summarized by family and table.",
		Flags:       []cli.Flag{dataDirFlag, snapshotDirFlag, historyStoreFlag, dbCacheFlag, dbHandlesFlag, dbInspectJSONFlag, dbInspectTopFlag, dbInspectProgressFlag},
		Action:      dbInspectCmd,
	}
}

func dbInspectCmd(ctx *cli.Context) error {
	if ctx.Int("top") < 0 {
		return fmt.Errorf("--top must be >= 0")
	}
	if ctx.Duration("progress") < 0 {
		return fmt.Errorf("--progress must be >= 0")
	}
	cache := intFlagOrDefault(ctx, "db.cache", dbCacheFlag.Value)
	if cache <= 0 {
		return fmt.Errorf("--db.cache must be positive")
	}
	handles := intFlagOrDefault(ctx, "db.handles", dbHandlesFlag.Value)
	if handles <= 0 {
		return fmt.Errorf("--db.handles must be positive")
	}

	chaindataPath := chainDataDir(ctx.String("datadir"))
	physicalBytes, err := directoryBytes(chaindataPath)
	if err != nil {
		return fmt.Errorf("inspect chaindata files %q: %w", chaindataPath, err)
	}
	db, err := rawdb.NewPebbleDBReadOnly(chaindataPath, cache, handles)
	if err != nil {
		return fmt.Errorf("open chaindata read-only %q (stop gtron before inspection): %w", chaindataPath, err)
	}
	defer db.Close()

	errWriter := ctx.App.ErrWriter
	if errWriter == nil {
		errWriter = os.Stderr
	}
	started := time.Now()
	inspection, err := rawdb.InspectDatabase(db, rawdb.InspectOptions{
		ProgressInterval: ctx.Duration("progress"),
		Progress: func(progress rawdb.InspectProgress) {
			fmt.Fprintf(errWriter, "scanned rows=%d logical=%s elapsed=%s\n", progress.Rows, formatIEC(progress.LogicalBytes), progress.Elapsed.Round(time.Second))
		},
	})
	if err != nil {
		return err
	}

	output := dbInspectionOutput{
		ChaindataPath:          chaindataPath,
		ChaindataPhysicalBytes: physicalBytes,
		ScanSeconds:            time.Since(started).Seconds(),
		Chaindata:              inspection,
	}
	historyPath := directHistoryPath(ctx, ctx.String("datadir"))
	if info, statErr := os.Stat(historyPath); statErr == nil && info.IsDir() {
		output.History, err = inspectHistoryStore(historyPath, cache, handles, ctx.Duration("progress"), errWriter)
		if err != nil {
			return fmt.Errorf("inspect history %q (stop gtron before inspection): %w", historyPath, err)
		}
	} else if statErr != nil && !os.IsNotExist(statErr) {
		return fmt.Errorf("stat history %q: %w", historyPath, statErr)
	}
	snapPath := snapshotDir(ctx, ctx.String("datadir"))
	if info, statErr := os.Stat(snapPath); statErr == nil && info.IsDir() {
		output.StateSnapshots, err = inspectStateSnapshotsDir(snapPath)
		if err != nil {
			return fmt.Errorf("inspect state-snapshots %q: %w", snapPath, err)
		}
	} else if statErr != nil && !os.IsNotExist(statErr) {
		return fmt.Errorf("stat state-snapshots %q: %w", snapPath, statErr)
	}
	ancientPath := ancientDataDir(ctx.String("datadir"))
	if info, statErr := os.Stat(ancientPath); statErr == nil && info.IsDir() {
		output.Ancient, err = inspectAncient(ancientPath)
		if err != nil {
			return fmt.Errorf("inspect ancient %q (stop gtron before inspection): %w", ancientPath, err)
		}
	} else if statErr != nil && !os.IsNotExist(statErr) {
		return fmt.Errorf("stat ancient %q: %w", ancientPath, statErr)
	}

	writer := ctx.App.Writer
	if writer == nil {
		writer = os.Stdout
	}
	if ctx.Bool("json") {
		encoder := json.NewEncoder(writer)
		encoder.SetIndent("", "  ")
		return encoder.Encode(output)
	}
	writeDBInspectionText(writer, output, ctx.Int("top"))
	return nil
}

func inspectAncient(path string) (*ancientInspection, error) {
	total, err := directoryBytes(path)
	if err != nil {
		return nil, err
	}
	tableConfigs := chainfreezer.FreezerTableSet()
	tableBytes := make(map[string]uint64, len(tableConfigs))
	if err := filepath.WalkDir(path, func(filePath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		for table := range tableConfigs {
			relative, relativeErr := filepath.Rel(path, filePath)
			isV1 := strings.HasPrefix(entry.Name(), table+".")
			isV2 := relativeErr == nil &&
				strings.HasPrefix(relative, filepath.Join("v2", table)+string(filepath.Separator)) &&
				strings.HasSuffix(entry.Name(), ".gtv2")
			if isV1 || isV2 {
				info, infoErr := entry.Info()
				if infoErr != nil {
					return infoErr
				}
				tableBytes[table] += uint64(info.Size())
				break
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	freezer, err := rawdbfreezer.NewFreezer(path, "", true, freezerTableSize, tableConfigs)
	if err != nil {
		return nil, err
	}
	defer freezer.Close()
	stats, err := freezer.Stats()
	if err != nil {
		return nil, err
	}

	report := &ancientInspection{Path: path, PhysicalBytes: total, Head: stats.Head, Tail: stats.Tail, V2Coverage: stats.V2Coverage}
	logicalTail := stats.V2Tail
	for _, table := range stats.Tables {
		rows := uint64(0)
		if table.Head > logicalTail {
			rows = table.Head - logicalTail
		}
		stat := ancientTableStat{
			Name:          table.Name,
			Rows:          rows,
			PhysicalBytes: tableBytes[table.Name],
			VisibleBytes:  table.VisibleSize + table.V2Size,
			HiddenBytes:   table.HiddenSize,
		}
		if total != 0 {
			stat.Percent = float64(stat.PhysicalBytes) * 100 / float64(total)
		}
		report.Tables = append(report.Tables, stat)
	}
	sort.Slice(report.Tables, func(i, j int) bool {
		if report.Tables[i].PhysicalBytes == report.Tables[j].PhysicalBytes {
			return report.Tables[i].Name < report.Tables[j].Name
		}
		return report.Tables[i].PhysicalBytes > report.Tables[j].PhysicalBytes
	})
	return report, nil
}

func directoryBytes(path string) (uint64, error) {
	var total uint64
	err := filepath.WalkDir(path, func(_ string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += uint64(info.Size())
		return nil
	})
	return total, err
}

func writeDBInspectionText(writer io.Writer, output dbInspectionOutput, top int) {
	fmt.Fprintf(writer, "Chaindata: %s\n", output.ChaindataPath)
	fmt.Fprintf(writer, "Physical files: %s\n", formatIEC(output.ChaindataPhysicalBytes))
	fmt.Fprintf(writer, "Live logical data: %s (%d rows; keys %s, values %s)\n", formatIEC(output.Chaindata.LogicalBytes), output.Chaindata.Rows, formatIEC(output.Chaindata.KeyBytes), formatIEC(output.Chaindata.ValueBytes))
	fmt.Fprintf(writer, "Scan time: %s\n\n", time.Duration(output.ScanSeconds*float64(time.Second)).Round(time.Millisecond))

	spaces := output.Chaindata.Keyspaces
	if top > 0 && len(spaces) > top {
		spaces = spaces[:top]
	}
	tw := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "KEYSPACE\tKEY/PREFIX\tROWS\tKEY BYTES\tVALUE BYTES\tLOGICAL\tSHARE")
	for _, stat := range spaces {
		fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\t%.2f%%\n", stat.Name, stat.KeyPattern, stat.Rows, formatIEC(stat.KeyBytes), formatIEC(stat.ValueBytes), formatIEC(stat.LogicalBytes), stat.Percent)
	}
	_ = tw.Flush()
	if len(spaces) != len(output.Chaindata.Keyspaces) {
		fmt.Fprintf(writer, "... %d keyspaces omitted; use --top 0 or --json for all.\n", len(output.Chaindata.Keyspaces)-len(spaces))
	}

	if output.History != nil {
		fmt.Fprintf(writer, "\nHistory Pebble: %s\n", output.History.Path)
		fmt.Fprintf(writer, "Physical files: %s\n", formatIEC(output.History.PhysicalBytes))
		fmt.Fprintf(writer, "Live logical data: %s (%d rows; keys %s, values %s)\n", formatIEC(output.History.Store.LogicalBytes), output.History.Store.Rows, formatIEC(output.History.Store.KeyBytes), formatIEC(output.History.Store.ValueBytes))
		histSpaces := output.History.Store.Keyspaces
		if top > 0 && len(histSpaces) > top {
			histSpaces = histSpaces[:top]
		}
		tw = tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "KEYSPACE\tKEY/PREFIX\tROWS\tKEY BYTES\tVALUE BYTES\tLOGICAL\tSHARE")
		for _, stat := range histSpaces {
			fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\t%.2f%%\n", stat.Name, stat.KeyPattern, stat.Rows, formatIEC(stat.KeyBytes), formatIEC(stat.ValueBytes), formatIEC(stat.LogicalBytes), stat.Percent)
		}
		_ = tw.Flush()
	}

	if output.StateSnapshots != nil {
		fmt.Fprintf(writer, "\nState Snapshots: %s\n", output.StateSnapshots.Path)
		fmt.Fprintf(writer, "Physical files: %s; manifest=%t; active=%d (%s); retired=%d (%s)\n",
			formatIEC(output.StateSnapshots.PhysicalBytes), output.StateSnapshots.ManifestFound,
			output.StateSnapshots.ActiveFiles, formatIEC(output.StateSnapshots.ActiveBytes),
			output.StateSnapshots.RetiredFiles, formatIEC(output.StateSnapshots.RetiredBytes))
		if len(output.StateSnapshots.Families) > 0 {
			tw = tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "FAMILY\tFILES\tMISSING\tBYTES\tRANGE\tROWS")
			for _, fam := range output.StateSnapshots.Families {
				fmt.Fprintf(tw, "%s\t%d\t%d\t%s\t[%d,%d]\t%d\n",
					fam.Family, fam.Files, fam.MissingFiles, formatIEC(fam.Bytes), fam.MinRange, fam.MaxRange, fam.TotalRows)
			}
			_ = tw.Flush()
		}
	}

	if output.Ancient != nil {
		fmt.Fprintf(writer, "\nAncient: %s\n", output.Ancient.Path)
		fmt.Fprintf(writer, "Physical files: %s; range=[%d,%d); V2 coverage=[0,%d)\n", formatIEC(output.Ancient.PhysicalBytes), output.Ancient.Tail, output.Ancient.Head, output.Ancient.V2Coverage)
		tw = tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TABLE\tROWS\tPHYSICAL\tVISIBLE\tHIDDEN\tSHARE")
		for _, stat := range output.Ancient.Tables {
			fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\t%.2f%%\n", stat.Name, stat.Rows, formatIEC(stat.PhysicalBytes), formatIEC(stat.VisibleBytes), formatIEC(stat.HiddenBytes), stat.Percent)
		}
		_ = tw.Flush()
	}
	fmt.Fprintln(writer, "\nNote: chaindata logical bytes are uncompressed live key/value bytes, not per-keyspace SST disk usage. Ancient physical bytes include table indexes and metadata.")
}

func formatIEC(bytes uint64) string {
	const unit = uint64(1024)
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := unit, 0
	for n := bytes / unit; n >= unit && exp < 5; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %ciB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

func inspectHistoryStore(path string, cache, handles int, progressInterval time.Duration, errWriter io.Writer) (*historyStoreInspection, error) {
	physicalBytes, err := directoryBytes(path)
	if err != nil {
		return nil, err
	}
	db, err := rawdb.NewPebbleDBReadOnly(path, cache, handles)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	started := time.Now()
	inspection, err := rawdb.InspectDatabase(db, rawdb.InspectOptions{
		ProgressInterval: progressInterval,
		Progress: func(progress rawdb.InspectProgress) {
			fmt.Fprintf(errWriter, "history scanned rows=%d logical=%s elapsed=%s\n", progress.Rows, formatIEC(progress.LogicalBytes), progress.Elapsed.Round(time.Second))
		},
	})
	if err != nil {
		return nil, err
	}
	return &historyStoreInspection{
		Path:          path,
		PhysicalBytes: physicalBytes,
		ScanSeconds:   time.Since(started).Seconds(),
		Store:         inspection,
	}, nil
}

func inspectStateSnapshotsDir(path string) (*stateSnapshotsInspection, error) {
	physicalBytes, err := directoryBytes(path)
	if err != nil {
		return nil, err
	}
	summary, _, err := summarizeSnapshotDir(path)
	if err != nil {
		return nil, err
	}
	return &stateSnapshotsInspection{
		Path:          path,
		PhysicalBytes: physicalBytes,
		ManifestFound: summary.ManifestFound,
		ActiveFiles:   summary.ActiveSegments,
		ActiveBytes:   summary.ActiveBytes,
		RetiredFiles:  summary.RetiredFiles,
		RetiredBytes:  summary.RetiredBytes,
		Families:      summary.Families,
	}, nil
}
