package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	statedomains "github.com/tronprotocol/go-tron/core/state/domains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/urfave/cli/v2"
)

func TestDBInspectCommandJSON(t *testing.T) {
	datadir := t.TempDir()
	db, err := rawdb.NewPebbleDB(chainDataDir(datadir), 16, 16)
	if err != nil {
		t.Fatalf("open seed database: %v", err)
	}
	if err := db.Put(append([]byte("sync-staged-block-v1-"), bytes.Repeat([]byte{0x11}, 8)...), bytes.Repeat([]byte{0xaa}, 128)); err != nil {
		t.Fatalf("seed staged block: %v", err)
	}
	if err := db.Put([]byte("LastBlock"), []byte("head")); err != nil {
		t.Fatalf("seed head: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close seed database: %v", err)
	}

	var stdout, stderr bytes.Buffer
	app := &cli.App{Writer: &stdout, ErrWriter: &stderr, Commands: []*cli.Command{dbCommand()}}
	if err := app.Run([]string{
		"gtron", "db", "inspect",
		"--datadir", datadir,
		"--db.cache", "16",
		"--db.handles", "16",
		"--progress", "0s",
		"--json",
	}); err != nil {
		t.Fatalf("db inspect: %v\nstderr: %s", err, stderr.String())
	}
	var report dbInspectionOutput
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("decode JSON: %v\noutput: %s", err, stdout.String())
	}
	if report.Chaindata.Rows != 2 {
		t.Fatalf("rows = %d, want 2", report.Chaindata.Rows)
	}
	if report.ChaindataPhysicalBytes == 0 {
		t.Fatal("chaindata physical bytes not reported")
	}
	if got := report.Chaindata.Keyspaces[0].Name; got != "sync-staged-block" {
		t.Fatalf("largest keyspace = %q, want sync-staged-block", got)
	}
}

func TestWriteDBInspectionTextExplainsLogicalBytes(t *testing.T) {
	var out bytes.Buffer
	writeDBInspectionText(&out, dbInspectionOutput{
		ChaindataPath: "/tmp/chaindata",
		Chaindata: rawdb.DatabaseInspection{
			Rows:         1,
			LogicalBytes: 10,
			Keyspaces: []rawdb.KeyspaceStat{
				{Name: "state-changeset", KeyPattern: "state-changeset-v2-*", Rows: 1, LogicalBytes: 10, Percent: 100},
			},
		},
	}, 0)
	text := out.String()
	for _, want := range []string{"state-changeset", "uncompressed live key/value bytes", "not per-keyspace SST disk usage"} {
		if !strings.Contains(text, want) {
			t.Errorf("output missing %q:\n%s", want, text)
		}
	}
}

func TestDBInspectMultiTierAndSnapshotLsManifestAndVerifyMuHash(t *testing.T) {
	datadir := t.TempDir()
	// Seed chaindata with a valid MuHash3072 commitment over live latest rows.
	db, err := rawdb.NewPebbleDB(chainDataDir(datadir), 16, 16)
	if err != nil {
		t.Fatalf("open chaindata: %v", err)
	}
	if err := rawdb.WriteStateAccountLatest(db, common.Address{0x41, 0x01}, []byte{0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("put account latest: %v", err)
	}
	if _, err := statedomains.RebuildMuHashCommitment(db); err != nil {
		t.Fatalf("RebuildMuHashCommitment: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close chaindata: %v", err)
	}

	// Seed greenfield archive journal directory (<datadir>/gtron/journal/{state,calltrace}).
	jStateDir := filepath.Join(journalDataDir(datadir), "state")
	jCTDir := filepath.Join(journalDataDir(datadir), "calltrace")
	if err := os.MkdirAll(jStateDir, 0o755); err != nil {
		t.Fatalf("mkdir journal state: %v", err)
	}
	if err := os.MkdirAll(jCTDir, 0o755); err != nil {
		t.Fatalf("mkdir journal calltrace: %v", err)
	}
	if err := os.WriteFile(filepath.Join(jStateDir, "state-000000000001-0000000001.sjrn"), bytes.Repeat([]byte{0xbb}, 128), 0o600); err != nil {
		t.Fatalf("seed state journal extent: %v", err)
	}
	if err := os.WriteFile(filepath.Join(jCTDir, "ct-e00000000-000000000001.cjrn"), bytes.Repeat([]byte{0xcc}, 96), 0o600); err != nil {
		t.Fatalf("seed calltrace journal extent: %v", err)
	}
	if err := os.WriteFile(filepath.Join(jCTDir, "ct-tip-0000000001.ctip"), bytes.Repeat([]byte{0xdd}, 48), 0o600); err != nil {
		t.Fatalf("seed tip chunk file: %v", err)
	}

	// Seed state-snapshots with real state-domain-change history + companions.
	snapDir := filepath.Join(datadir, "gtron", "state-snapshots")
	seedHistDB := rawdb.NewMemoryDatabase()
	defer seedHistDB.Close()
	if err := rawdb.WriteStateTxRange(seedHistDB, 1, common.Hash{1}, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateDomainChangeBlockRows(seedHistDB, []*rawdb.StateDomainChange{{
		BlockNum:   1,
		BlockHash:  common.Hash{1},
		Seq:        1,
		TxNum:      1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      common.Address{0x41, 0x01},
		PrevExists: true,
		Prev:       []byte{0x01},
	}}); err != nil {
		t.Fatal(err)
	}
	refs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(seedHistDB, snapDir, 1, 2, filepath.Join("history", "state-domain-change-1-2.seg"))
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB: %v", err)
	}
	manifest := statesnapshots.NewManifest(1, 2, refs)
	if err := statesnapshots.PublishManifest(snapDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	// 1. Verify multi-tier db inspect reports chaindata + history + state-snapshots.
	var stdout, stderr bytes.Buffer
	app := &cli.App{Writer: &stdout, ErrWriter: &stderr, Commands: []*cli.Command{dbCommand(), snapshotCommand()}}
	if err := app.Run([]string{
		"gtron", "db", "inspect",
		"--datadir", datadir,
		"--snapshot.dir", snapDir,
		"--db.cache", "16",
		"--db.handles", "16",
		"--progress", "0s",
		"--json",
	}); err != nil {
		t.Fatalf("multi-tier db inspect: %v\nstderr=%s", err, stderr.String())
	}
	var inspectOut dbInspectionOutput
	if err := json.Unmarshal(stdout.Bytes(), &inspectOut); err != nil {
		t.Fatalf("unmarshal multi-tier inspect: %v", err)
	}
	if inspectOut.Journal == nil ||
		inspectOut.Journal.StateExtents != 1 || inspectOut.Journal.StateBytes != 128 ||
		inspectOut.Journal.CallTraceExtents != 1 || inspectOut.Journal.CallTraceBytes != 96 ||
		inspectOut.Journal.TipChunkFiles != 1 || inspectOut.Journal.TipChunkBytes != 48 ||
		inspectOut.Journal.PhysicalBytes != 128+96+48 {
		t.Fatalf("unexpected journal inspection: %+v", inspectOut.Journal)
	}
	if inspectOut.StateSnapshots == nil || !inspectOut.StateSnapshots.ManifestFound || inspectOut.StateSnapshots.ActiveFiles != len(refs) || inspectOut.StateSnapshots.ActiveBytes == 0 {
		t.Fatalf("unexpected state-snapshots inspection: %+v", inspectOut.StateSnapshots)
	}

	// 2. Verify gtron snapshot ls --json and gtron snapshot manifest --json.
	stdout.Reset()
	if err := app.Run([]string{"gtron", "snapshot", "ls", "--snapshot.dir", snapDir, "--json"}); err != nil {
		t.Fatalf("snapshot ls: %v", err)
	}
	var lsOut snapshotLsOutput
	if err := json.Unmarshal(stdout.Bytes(), &lsOut); err != nil {
		t.Fatalf("unmarshal snapshot ls: %v", err)
	}
	if !lsOut.ManifestFound || lsOut.ActiveSegments != len(refs) || len(lsOut.Families) == 0 || lsOut.ActiveBytes == 0 {
		t.Fatalf("unexpected snapshot ls output: %+v", lsOut)
	}

	stdout.Reset()
	if err := app.Run([]string{"gtron", "snapshot", "manifest", "--snapshot.dir", snapDir, "--json"}); err != nil {
		t.Fatalf("snapshot manifest: %v", err)
	}
	var mfOut snapshotManifestOutput
	if err := json.Unmarshal(stdout.Bytes(), &mfOut); err != nil {
		t.Fatalf("unmarshal snapshot manifest: %v", err)
	}
	if mfOut.Manifest == nil || mfOut.Manifest.VisibleTxEnd != 2 {
		t.Fatalf("unexpected snapshot manifest output: %+v", mfOut)
	}

	// 3. Verify gtron db verify-muhash passes when consistent, then fails on tampering.
	stdout.Reset()
	if err := app.Run([]string{
		"gtron", "db", "verify-muhash",
		"--datadir", datadir,
		"--db.cache", "16",
		"--db.handles", "16",
		"--json",
	}); err != nil {
		t.Fatalf("db verify-muhash (valid): %v\nout=%s", err, stdout.String())
	}
	var muhashOut dbVerifyMuHashJSON
	if err := json.Unmarshal(stdout.Bytes(), &muhashOut); err != nil {
		t.Fatalf("unmarshal verify-muhash: %v", err)
	}
	if !muhashOut.Match || muhashOut.RowsScanned != 1 {
		t.Fatalf("unexpected verify-muhash output: %+v", muhashOut)
	}

	// Tamper with latest root and assert verify-muhash fails closed.
	db, err = rawdb.NewPebbleDB(chainDataDir(datadir), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteLatestDomainCommitmentRoot(db, common.Hash{0xfa, 0xce}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	if err := app.Run([]string{
		"gtron", "db", "verify-muhash",
		"--datadir", datadir,
		"--db.cache", "16",
		"--db.handles", "16",
		"--json",
	}); err == nil {
		t.Fatalf("db verify-muhash unexpectedly succeeded after root tampering: %s", stdout.String())
	}
}
