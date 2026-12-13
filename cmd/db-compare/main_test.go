package main

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/tronprotocol/go-tron/internal/dbcompare"
)

func TestLiveJSONOutputReplacesSnapshot(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "report-*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	output, err := newLiveJSONOutput(file, true)
	if err != nil {
		t.Fatal(err)
	}
	first := &dbcompare.Report{
		Height:   10,
		Stores:   []dbcompare.StoreResult{{Name: "account", Equal: 123}},
		Progress: &dbcompare.ReportProgress{Phase: "progress", Store: "account", Rows: 123},
	}
	if err := output.Write(first); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	var live dbcompare.Report
	if err := json.Unmarshal(data, &live); err != nil {
		t.Fatalf("live JSON is invalid: %v\n%s", err, data)
	}
	if live.Progress == nil || live.Progress.Store != "account" || live.Progress.Rows != 123 {
		t.Fatalf("live progress = %+v", live.Progress)
	}

	final := &dbcompare.Report{Height: 10, Stores: []dbcompare.StoreResult{}}
	if err := output.Write(final); err != nil {
		t.Fatal(err)
	}

	data, err = os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	var got dbcompare.Report
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("final JSON is invalid: %v\n%s", err, data)
	}
	if got.Height != 10 || got.Progress != nil || len(got.Stores) != 0 {
		t.Fatalf("final report = %+v", got)
	}
}

func TestLiveReportSnapshotCapsDifferencesWithoutMutatingFinalReport(t *testing.T) {
	report := &dbcompare.Report{
		Differences: []dbcompare.Difference{{Key: "1"}, {Key: "2"}, {Key: "3"}},
	}
	snapshot := liveReportSnapshot(report, 2)
	if len(snapshot.Differences) != 2 || snapshot.Differences[1].Key != "2" {
		t.Fatalf("snapshot differences = %+v", snapshot.Differences)
	}
	if len(report.Differences) != 3 {
		t.Fatalf("source report was mutated: %+v", report.Differences)
	}
}

func TestLiveProgressWriterCoalescesAndFlushesLatestSnapshot(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "progress-*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	output, err := newLiveJSONOutput(file, true)
	if err != nil {
		t.Fatal(err)
	}
	writer := newLiveProgressWriter(output)
	for rows := uint64(1); rows <= 100; rows++ {
		writer.Submit(&dbcompare.Report{
			Progress: &dbcompare.ReportProgress{Phase: "progress", Store: "delegation", Rows: rows},
		})
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	var got dbcompare.Report
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("live JSON is invalid: %v\n%s", err, data)
	}
	if got.Progress == nil || got.Progress.Rows != 100 {
		t.Fatalf("latest progress was not flushed: %+v", got.Progress)
	}
}

func TestSplitStoreFilterFlagsAndValidateSelection(t *testing.T) {
	stores, exclude := splitStoreFilterFlags(",", "")
	if _, err := dbcompare.ValidateStoreSelection("", stores, exclude); err == nil {
		t.Fatal("expected error for empty comma --stores")
	}
	stores, exclude = splitStoreFilterFlags("storage-row", "storage-row")
	if _, err := dbcompare.ValidateStoreSelection("", stores, exclude); err == nil {
		t.Fatal("expected error for contradictory --stores and --exclude-stores")
	}
	stores, exclude = splitStoreFilterFlags("", "")
	if selected, err := dbcompare.ValidateStoreSelection("contract", stores, exclude); err != nil || len(selected) != 1 || selected[0] != "contract" {
		t.Fatalf("valid --only-store contract = %v, %v", selected, err)
	}
}

func TestBuildCLICheckpointFingerprint(t *testing.T) {
	base := t.TempDir()
	fp1 := buildCLICheckpointFingerprint(base+"/a/chaindata", "", "", "", base+"/java", "", nil)
	fp2 := buildCLICheckpointFingerprint(base+"/a/./chaindata", "", "", "", base+"/java", "", nil)
	fp3 := buildCLICheckpointFingerprint(base+"/b/chaindata", "", "", "", base+"/java", "", nil)
	if fp1 != fp2 {
		t.Fatalf("equivalent paths produced different fingerprints: %q vs %q", fp1, fp2)
	}
	if fp1 == fp3 {
		t.Fatalf("distinct DB paths produced identical fingerprint: %q", fp1)
	}
}
