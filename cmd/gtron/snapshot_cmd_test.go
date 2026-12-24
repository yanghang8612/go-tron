package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/gofrs/flock"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	corepkg "github.com/tronprotocol/go-tron/core"
	chainfreezer "github.com/tronprotocol/go-tron/core/freezer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	rawdbfreezer "github.com/tronprotocol/go-tron/core/rawdb/freezer"
	corestate "github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/txpool"
	coretypes "github.com/tronprotocol/go-tron/core/types"
	jsonrpcapi "github.com/tronprotocol/go-tron/internal/jsonrpc"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	syncdl "github.com/tronprotocol/go-tron/net/sync/downloader"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/urfave/cli/v2"
	"google.golang.org/protobuf/proto"
)

const snapshotTestWitnessKey = "4c0883a69102937d6231471b5dbb6204fe512961708279bfd99babc3f98c7c2d"

func TestParseSnapshotTrustedCatalogKeys(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	keys, err := parseSnapshotTrustedCatalogKeys([]string{
		"0x" + hex.EncodeToString(pub),
		"ed25519:" + hex.EncodeToString(pub),
	})
	if err != nil {
		t.Fatalf("parseSnapshotTrustedCatalogKeys: %v", err)
	}
	if len(keys) != 2 {
		t.Fatalf("parsed keys = %d, want 2", len(keys))
	}
	if !strings.EqualFold(hex.EncodeToString(keys[0]), hex.EncodeToString(pub)) {
		t.Fatalf("first key mismatch")
	}
}

func TestParseSnapshotTrustedCatalogKeysRejectsEmpty(t *testing.T) {
	if _, err := parseSnapshotTrustedCatalogKeys(nil); err == nil {
		t.Fatal("expected missing trusted key error")
	}
}

func TestSnapshotTrustedCatalogKeysFromFile(t *testing.T) {
	pub1, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey pub1: %v", err)
	}
	pub2, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey pub2: %v", err)
	}
	pub3, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey pub3: %v", err)
	}
	keyFile := filepath.Join(t.TempDir(), "snapshot-trusted-keys.txt")
	if err := os.WriteFile(keyFile, []byte(fmt.Sprintf(`
# active snapshot catalog keys
0x%s
ed25519:%s, %s # staged rotation overlap
`, hex.EncodeToString(pub1), hex.EncodeToString(pub2), hex.EncodeToString(pub3))), 0o644); err != nil {
		t.Fatalf("write key file: %v", err)
	}

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--snapshot.trusted-key-file", keyFile,
	})
	keys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		t.Fatalf("snapshotTrustedCatalogKeys: %v", err)
	}
	if len(keys) != 3 {
		t.Fatalf("keys = %d, want 3", len(keys))
	}
	for i, want := range []ed25519.PublicKey{pub1, pub2, pub3} {
		if !bytes.Equal(keys[i], want) {
			t.Fatalf("key %d = %x, want %x", i, keys[i], want)
		}
	}
}

func TestSnapshotTrustedCatalogKeysFromEnvironment(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ctx := makeSnapshotRestoreTestContextWithEnv(t, nil, map[string]*string{
		"GTRON_SNAPSHOT_TRUSTED_KEY": snapshotTestEnvValue("ed25519:" + hex.EncodeToString(pub)),
	})

	keys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		t.Fatalf("snapshotTrustedCatalogKeys: %v", err)
	}
	if len(keys) != 1 || !bytes.Equal(keys[0], pub) {
		t.Fatalf("keys = %x, want %x", keys, pub)
	}
}

func TestSnapshotTrustedCatalogKeyFileFromEnvironment(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	keyFile := filepath.Join(t.TempDir(), "trusted-keys.txt")
	if err := os.WriteFile(keyFile, []byte(hex.EncodeToString(pub)+"\n"), 0o644); err != nil {
		t.Fatalf("write trusted key file: %v", err)
	}
	ctx := makeSnapshotRestoreTestContextWithEnv(t, nil, map[string]*string{
		"GTRON_SNAPSHOT_TRUSTED_KEY_FILE": snapshotTestEnvValue(keyFile),
	})

	keys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		t.Fatalf("snapshotTrustedCatalogKeys: %v", err)
	}
	if len(keys) != 1 || !bytes.Equal(keys[0], pub) {
		t.Fatalf("keys = %x, want %x", keys, pub)
	}
}

func TestSnapshotTrustedCatalogKeyFileFlagOverridesEnvironment(t *testing.T) {
	envPub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey env: %v", err)
	}
	flagPub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey flag: %v", err)
	}
	envFile := filepath.Join(t.TempDir(), "env-keys.txt")
	if err := os.WriteFile(envFile, []byte(hex.EncodeToString(envPub)+"\n"), 0o644); err != nil {
		t.Fatalf("write env key file: %v", err)
	}
	flagFile := filepath.Join(t.TempDir(), "flag-keys.txt")
	if err := os.WriteFile(flagFile, []byte(hex.EncodeToString(flagPub)+"\n"), 0o644); err != nil {
		t.Fatalf("write flag key file: %v", err)
	}
	ctx := makeSnapshotRestoreTestContextWithEnv(t, []string{
		"--snapshot.trusted-key-file", flagFile,
	}, map[string]*string{
		"GTRON_SNAPSHOT_TRUSTED_KEY_FILE": snapshotTestEnvValue(envFile),
	})

	keys, err := snapshotTrustedCatalogKeys(ctx)
	if err != nil {
		t.Fatalf("snapshotTrustedCatalogKeys: %v", err)
	}
	if len(keys) != 1 || !bytes.Equal(keys[0], flagPub) {
		t.Fatalf("keys = %x, want flag key %x", keys, flagPub)
	}
}

func TestSnapshotForkConfigHashFromEnvironment(t *testing.T) {
	want := "sha256:" + strings.Repeat("ab", 32)
	ctx := makeSnapshotRestoreTestContextWithEnv(t, nil, map[string]*string{
		"GTRON_SNAPSHOT_FORK_CONFIG_HASH": snapshotTestEnvValue(want),
	})

	got, err := normaliseSnapshotForkConfigHash(ctx.String("snapshot.fork-config-hash"))
	if err != nil {
		t.Fatalf("normaliseSnapshotForkConfigHash: %v", err)
	}
	if got != want {
		t.Fatalf("fork config hash = %q, want %q", got, want)
	}
}

func TestSnapshotRemoteURLUsesEnvironmentDefault(t *testing.T) {
	ctx := makeSnapshotRestoreTestContextWithEnv(t, nil, map[string]*string{
		"GTRON_SNAPSHOT_URL": snapshotTestEnvValue(" https://snapshots.example.invalid/go-tron/mainnet/latest "),
	})

	got, err := snapshotRemoteURL(ctx)
	if err != nil {
		t.Fatalf("snapshotRemoteURL: %v", err)
	}
	if want := "https://snapshots.example.invalid/go-tron/mainnet/latest"; got != want {
		t.Fatalf("snapshotRemoteURL = %q, want %q", got, want)
	}
}

func TestSnapshotRemoteURLFlagOverridesEnvironmentDefault(t *testing.T) {
	ctx := makeSnapshotRestoreTestContextWithEnv(t, []string{
		"--snapshot.url", " https://snapshots.example.invalid/go-tron/nile/latest ",
	}, map[string]*string{
		"GTRON_SNAPSHOT_URL": snapshotTestEnvValue("https://snapshots.example.invalid/go-tron/mainnet/latest"),
	})

	got, err := snapshotRemoteURL(ctx)
	if err != nil {
		t.Fatalf("snapshotRemoteURL: %v", err)
	}
	if want := "https://snapshots.example.invalid/go-tron/nile/latest"; got != want {
		t.Fatalf("snapshotRemoteURL = %q, want %q", got, want)
	}
}

func TestSnapshotRemoteURLRequiresFlagOrEnvironment(t *testing.T) {
	ctx := makeSnapshotRestoreTestContextWithEnv(t, nil, map[string]*string{
		"GTRON_SNAPSHOT_URL": nil,
	})

	if _, err := snapshotRemoteURL(ctx); err == nil || !strings.Contains(err.Error(), "GTRON_SNAPSHOT_URL") {
		t.Fatalf("snapshotRemoteURL error = %v, want missing source hint", err)
	}
}

func TestSnapshotFetchCmdDownloadsSignedRemoteSnapshot(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "remote")
	destDir := filepath.Join(root, "downloaded")
	dataDir := filepath.Join(root, "datadir")
	identity, pub, sourceCatalog, refs := writeSnapshotCmdRemoteFetchSource(t, sourceDir)
	server := statesnapshots.NewHTTPServer(statesnapshots.HTTPServerConfig{
		Addr: "127.0.0.1:0",
		Dir:  sourceDir,
	})
	if err := server.Start(); err != nil {
		t.Fatalf("start signed snapshot HTTP server: %v", err)
	}
	defer server.Stop()

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", destDir,
		"--snapshot.url", "http://" + server.ListenAddr(),
		"--snapshot.fetch.concurrency", "2",
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})
	if err := snapshotFetchCmd(ctx); err != nil {
		t.Fatalf("snapshotFetchCmd: %v", err)
	}
	catalog, report, err := statesnapshots.VerifySignedSnapshotCatalog(destDir, identity, []ed25519.PublicKey{pub})
	if err != nil {
		t.Fatalf("VerifySignedSnapshotCatalog(downloaded): %v", err)
	}
	if catalog.VisibleTxStart != 1 || catalog.VisibleTxEnd != 1 || catalog.ManifestChecksum != sourceCatalog.ManifestChecksum {
		t.Fatalf("downloaded catalog = %+v, want range [1,1] checksum %s", catalog, sourceCatalog.ManifestChecksum)
	}
	if report.ActiveSegments != len(refs) {
		t.Fatalf("active segments = %d, want %d", report.ActiveSegments, len(refs))
	}
	manifest, err := statesnapshots.LoadProductionManifest(destDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest(downloaded): %v", err)
	}
	if len(manifest.Segments) != len(refs) {
		t.Fatalf("downloaded manifest segments = %d, want %d", len(manifest.Segments), len(refs))
	}
	for _, name := range []string{statesnapshots.SnapshotCatalogFile, statesnapshots.ManifestFile} {
		snapshotCmdAssertSameFile(t, filepath.Join(sourceDir, name), filepath.Join(destDir, name))
	}
	for _, ref := range refs {
		snapshotCmdAssertSameFile(t, filepath.Join(sourceDir, ref.Path), filepath.Join(destDir, ref.Path))
	}
	mgr, err := statesnapshots.OpenManager(destDir)
	if err != nil {
		t.Fatalf("OpenManager(downloaded): %v", err)
	}
	trace, ok, err := mgr.BlockBalanceTrace(1)
	if err != nil || !ok || trace.GetTimestamp() != 101 {
		t.Fatalf("downloaded balance trace = %+v/%v/%v, want timestamp 101", trace, ok, err)
	}
	traceBlock, balance, ok, err := mgr.AccountTraceAtOrBefore(snapshotCmdRemoteTraceOwner().Bytes(), 1)
	if err != nil || !ok || traceBlock != 1 || balance != 55 {
		t.Fatalf("downloaded account trace = %d/%d/%v/%v, want 1/55/true/nil", traceBlock, balance, ok, err)
	}
}

func TestSnapshotFetchCmdResetRemovesLocalSnapshotDir(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "remote")
	destDir := filepath.Join(root, "downloaded")
	dataDir := filepath.Join(root, "datadir")
	identity, pub, _, _ := writeSnapshotCmdRemoteFetchSource(t, sourceDir)
	stalePath := filepath.Join(destDir, "history", "stale.seg")
	if err := os.MkdirAll(filepath.Dir(stalePath), 0o755); err != nil {
		t.Fatalf("mkdir stale dir: %v", err)
	}
	if err := os.WriteFile(stalePath, []byte("stale"), 0o644); err != nil {
		t.Fatalf("write stale file: %v", err)
	}
	server := httptest.NewServer(http.FileServer(http.Dir(sourceDir)))
	defer server.Close()

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", destDir,
		"--snapshot.url", server.URL,
		"--snapshot.reset",
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})
	if err := snapshotFetchCmd(ctx); err != nil {
		t.Fatalf("snapshotFetchCmd: %v", err)
	}
	if _, err := os.Stat(stalePath); !os.IsNotExist(err) {
		t.Fatalf("stale snapshot file still exists or stat failed with unexpected error: %v", err)
	}
	if _, _, err := statesnapshots.VerifySignedSnapshotCatalog(destDir, identity, []ed25519.PublicKey{pub}); err != nil {
		t.Fatalf("VerifySignedSnapshotCatalog(downloaded): %v", err)
	}
}

func TestSnapshotFetchCmdPreflightsRemoteURLBeforeReset(t *testing.T) {
	root := t.TempDir()
	destDir := filepath.Join(root, "downloaded")
	dataDir := filepath.Join(root, "datadir")
	stalePath := filepath.Join(destDir, "history", "stale.seg")
	if err := os.MkdirAll(filepath.Dir(stalePath), 0o755); err != nil {
		t.Fatalf("mkdir stale dir: %v", err)
	}
	if err := os.WriteFile(stalePath, []byte("stale"), 0o644); err != nil {
		t.Fatalf("write stale file: %v", err)
	}
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", destDir,
		"--snapshot.url", "file:///tmp/go-tron-snapshot",
		"--snapshot.reset",
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})

	err = snapshotFetchCmd(ctx)
	if err == nil || !strings.Contains(err.Error(), "unsupported snapshot URL scheme") {
		t.Fatalf("snapshotFetchCmd err = %v, want unsupported URL scheme", err)
	}
	if _, err := os.Stat(stalePath); err != nil {
		t.Fatalf("stale snapshot file was removed before URL preflight: %v", err)
	}
}

func TestSnapshotFetchCmdPreflightsConcurrencyBeforeReset(t *testing.T) {
	root := t.TempDir()
	destDir := filepath.Join(root, "downloaded")
	dataDir := filepath.Join(root, "datadir")
	stalePath := filepath.Join(destDir, "history", "stale.seg")
	if err := os.MkdirAll(filepath.Dir(stalePath), 0o755); err != nil {
		t.Fatalf("mkdir stale dir: %v", err)
	}
	if err := os.WriteFile(stalePath, []byte("stale"), 0o644); err != nil {
		t.Fatalf("write stale file: %v", err)
	}
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Error(w, "unexpected fetch", http.StatusInternalServerError)
	}))
	defer server.Close()
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", destDir,
		"--snapshot.url", server.URL,
		"--snapshot.reset",
		"--snapshot.fetch.concurrency", "-1",
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})

	err = snapshotFetchCmd(ctx)
	if err == nil || !strings.Contains(err.Error(), "fetch concurrency -1 must be non-negative") {
		t.Fatalf("snapshotFetchCmd err = %v, want concurrency preflight error", err)
	}
	if _, err := os.Stat(stalePath); err != nil {
		t.Fatalf("stale snapshot file was removed before concurrency preflight: %v", err)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("remote snapshot server saw %d requests before concurrency preflight failure, want 0", got)
	}
}

func TestSnapshotVerifyCmdChecksSignedLocalSnapshot(t *testing.T) {
	root := t.TempDir()
	snapshotDir := filepath.Join(root, "snapshot")
	dataDir := filepath.Join(root, "datadir")
	_, pub, _, _ := writeSnapshotCmdRemoteFetchSource(t, snapshotDir)

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})
	if err := snapshotVerifyCmd(ctx); err != nil {
		t.Fatalf("snapshotVerifyCmd: %v", err)
	}
}

func TestSnapshotVerifyCmdAcceptsTrustedKeyFile(t *testing.T) {
	root := t.TempDir()
	snapshotDir := filepath.Join(root, "snapshot")
	dataDir := filepath.Join(root, "datadir")
	_, pub, _, _ := writeSnapshotCmdRemoteFetchSource(t, snapshotDir)
	keyFile := filepath.Join(root, "trusted-keys.txt")
	if err := os.WriteFile(keyFile, []byte("# current catalog signer\n"+hex.EncodeToString(pub)+"\n"), 0o644); err != nil {
		t.Fatalf("write trusted key file: %v", err)
	}

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.trusted-key-file", keyFile,
	})
	if err := snapshotVerifyCmd(ctx); err != nil {
		t.Fatalf("snapshotVerifyCmd: %v", err)
	}
}

func TestSnapshotVerifyCmdRejectsUntrustedSigner(t *testing.T) {
	root := t.TempDir()
	snapshotDir := filepath.Join(root, "snapshot")
	dataDir := filepath.Join(root, "datadir")
	writeSnapshotCmdRemoteFetchSource(t, snapshotDir)
	untrustedPub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey untrusted: %v", err)
	}

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.trusted-key", hex.EncodeToString(untrustedPub),
	})
	if err := snapshotVerifyCmd(ctx); err == nil || !strings.Contains(err.Error(), "not trusted") {
		t.Fatalf("snapshotVerifyCmd error = %v, want untrusted signer rejection", err)
	}
}

func TestRuntimeSnapshotBootstrapFetchesAndRestoresCanonicalBoundary(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "remote")
	destDir := filepath.Join(root, "downloaded")
	dataDir := filepath.Join(root, "datadir")
	stalePath := filepath.Join(destDir, "stale.seg")
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		t.Fatalf("mkdir dest dir: %v", err)
	}
	if err := os.WriteFile(stalePath, []byte("stale"), 0o644); err != nil {
		t.Fatalf("write stale file: %v", err)
	}

	genesis := params.DefaultMainnetGenesis()
	genesisBlock, err := corepkg.GenesisToBlock(genesis, corestate.NewDatabase(rawdb.WrapKeyValueStore(rawdb.NewMemoryDatabase())))
	if err != nil {
		t.Fatalf("GenesisToBlock: %v", err)
	}
	block1 := snapshotCmdBlock(1)
	stateRoot1 := common.HexToHash("4141414141414141414141414141414141414141414141414141414141414141")

	stateSnapshotDB := rawdb.NewMemoryDatabase()
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x25}, common.AccountIDLength)...))
	if err := rawdb.WriteStateTxRange(stateSnapshotDB, block1.Number(), block1.Hash(), 1, 1); err != nil {
		t.Fatalf("WriteStateTxRange: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block1.Number(),
		BlockHash:  block1.Hash(),
		TxNum:      1,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      owner,
		NextExists: true,
		Next:       snapshotCmdAccountEnvelope(t, owner, 33, corepb.AccountType_Normal, common.Hash{}),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange: %v", err)
	}
	if err := rawdb.WriteStateAccountLatest(stateSnapshotDB, owner, snapshotCmdAccountEnvelope(t, owner, 33, corepb.AccountType_Normal, common.Hash{})); err != nil {
		t.Fatal(err)
	}
	head := snapshotCmdSeedMuHashHead(t, stateSnapshotDB, block1, 1)
	stateRoot1 = head.Root
	latest, err := statesnapshots.NewAggregator(sourceDir).BuildLatest(stateSnapshotDB, statesnapshots.AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	src := openSnapshotCmdFreezer(t, filepath.Join(root, "src-freezer"))
	defer src.Close()
	appendSnapshotCmdFreezerRows(t, src, []snapshotCmdFreezerRow{
		{block: genesisBlock, txInfosRaw: snapshotCmdTxInfoRawForBlock(t, genesisBlock), stateRoot: rawdb.NewStateCommitmentHead().Root.Bytes()},
		{block: block1, stateRoot: stateRoot1.Bytes()},
	})
	freezerRef, err := statesnapshots.BuildChainFreezerSegmentFromAncient(rawdb.NewFreezerReader(src), sourceDir, "", 0, 1)
	if err != nil {
		t.Fatalf("BuildChainFreezerSegmentFromAncient: %v", err)
	}
	indexRef, err := statesnapshots.BuildChainIndexSegmentFromChainFreezerSegment(sourceDir, freezerRef, "")
	if err != nil {
		t.Fatalf("BuildChainIndexSegmentFromChainFreezerSegment: %v", err)
	}
	historyRefs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(stateSnapshotDB, sourceDir, 1, 1, "history/state-domain-change-1-1.seg")
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromGenesis(genesis, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromGenesis: %v", err)
	}
	segments := append(append([]statesnapshots.SegmentRef{}, latest.Segments...), historyRefs...)
	segments = append(segments, freezerRef, indexRef)
	if err := statesnapshots.PublishManifest(sourceDir, statesnapshots.NewManifestForChain(1, 1, segments, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if _, err := statesnapshots.PublishSignedSnapshotCatalog(sourceDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	server := statesnapshots.NewHTTPServer(statesnapshots.HTTPServerConfig{
		Addr: "127.0.0.1:0",
		Dir:  sourceDir,
	})
	if err := server.Start(); err != nil {
		t.Fatalf("start signed snapshot HTTP server: %v", err)
	}
	defer server.Stop()

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.bootstrap",
		"--snapshot.dir", destDir,
		"--snapshot.url", "http://" + server.ListenAddr(),
		"--snapshot.reset",
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})
	if err := bootstrapRuntimeSnapshot(ctx); err != nil {
		t.Fatalf("bootstrapRuntimeSnapshot: %v", err)
	}
	if _, err := os.Stat(stalePath); !os.IsNotExist(err) {
		t.Fatalf("stale snapshot file still exists or stat failed with unexpected error: %v", err)
	}
	if _, _, err := statesnapshots.VerifySignedSnapshotCatalog(destDir, identity, []ed25519.PublicKey{pub}); err != nil {
		t.Fatalf("VerifySignedSnapshotCatalog(downloaded): %v", err)
	}

	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("open restored db: %v", err)
	}
	defer db.Close()
	fz, err := rawdbfreezer.NewFreezer(ancientDataDir(dataDir), "", true, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("open restored freezer: %v", err)
	}
	defer fz.Close()
	if got := rawdb.ReadHeadBlockHash(db); got != block1.Hash() {
		t.Fatalf("head hash = %x, want block1 %x", got, block1.Hash())
	}
	if row, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageExecution); err != nil || !ok || row.BlockNum != block1.Number() || !row.HasBlockHash || row.BlockHash != block1.Hash() {
		t.Fatalf("Execution stage = %+v ok=%v err=%v, want block1 %x", row, ok, err, block1.Hash())
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageChainFreezer); err != nil || !ok || got != block1.Number() {
		t.Fatalf("ChainFreezer stage = %d ok=%v err=%v, want block1", got, ok, err)
	}
	chainDB := rawdb.NewChainDB(db, rawdb.NewFreezerReader(fz))
	if got := rawdb.ReadBlock(chainDB, block1.Number()); got == nil || got.Hash() != block1.Hash() {
		t.Fatalf("cold block1 = %v, want %x", got, block1.Hash())
	}
	if got := rawdb.ReadBlockStateRoot(chainDB, block1.Hash()); got != stateRoot1 {
		t.Fatalf("block1 state root = %x, want %x", got, stateRoot1)
	}
	bc, err := corepkg.NewBlockChainWithAncient(db, corestate.NewDatabase(rawdb.WrapKeyValueStore(db)), params.MainnetChainConfig, rawdb.NewFreezerReader(fz))
	if err != nil {
		t.Fatalf("NewBlockChainWithAncient(restored): %v", err)
	}
	defer bc.Close()
	summary := syncdl.BuildChainSummary(bc)
	if len(summary) == 0 || summary[len(summary)-1] != block1.ID() {
		t.Fatalf("restored sync summary = %+v, want boundary block1 last", summary)
	}
	if got := syncdl.FindCommonBlock(bc, []coretypes.BlockID{block1.ID()}); got != block1.Number() {
		t.Fatalf("restored common block = %d, want boundary block %d", got, block1.Number())
	}
	block2 := coretypes.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:     2,
				Timestamp:  int64(60_000),
				ParentHash: block1.Hash().Bytes(),
			},
		},
	})
	if err := bc.InsertBlockWithoutVerify(block2); err != nil {
		t.Fatalf("InsertBlockWithoutVerify(block2 after restored boundary): %v", err)
	}
	if got := bc.CurrentBlock(); got == nil || got.Hash() != block2.Hash() {
		t.Fatalf("head after boundary-tail import = %v, want block2 %x", got, block2.Hash())
	}
}

func TestRuntimeSnapshotBootstrapRejectsDevMode(t *testing.T) {
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--snapshot.bootstrap",
		"--dev",
	})
	if err := bootstrapRuntimeSnapshot(ctx); err == nil || !strings.Contains(err.Error(), "does not support --dev") {
		t.Fatalf("bootstrapRuntimeSnapshot error = %v, want --dev rejection", err)
	}
}

func TestRuntimeSnapshotBootstrapSkipsWhenDisabled(t *testing.T) {
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--snapshot.url", "not-a-url",
	})
	if err := bootstrapRuntimeSnapshot(ctx); err != nil {
		t.Fatalf("bootstrapRuntimeSnapshot disabled error = %v", err)
	}
}

func TestSnapshotBootstrapCmdPreflightsRestoreTargetBeforeFetch(t *testing.T) {
	root := t.TempDir()
	destDir := filepath.Join(root, "downloaded")
	dataDir := filepath.Join(root, "datadir")
	stalePath := filepath.Join(destDir, "stale.seg")
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		t.Fatalf("mkdir dest dir: %v", err)
	}
	if err := os.WriteFile(stalePath, []byte("stale"), 0o644); err != nil {
		t.Fatalf("write stale file: %v", err)
	}
	db, err := rawdb.NewPebbleDB(chainDataDir(dataDir), 256, 500)
	if err != nil {
		t.Fatalf("NewPebbleDB: %v", err)
	}
	rawdb.WriteHeadBlockHash(db, common.Hash{0xee})
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Error(w, "unexpected fetch", http.StatusInternalServerError)
	}))
	defer server.Close()
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", destDir,
		"--snapshot.url", server.URL,
		"--snapshot.reset",
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})

	err = snapshotBootstrapCmd(ctx)
	if err == nil || !strings.Contains(err.Error(), "non-genesis datadir") {
		t.Fatalf("snapshotBootstrapCmd err = %v, want non-genesis preflight failure", err)
	}
	if _, err := os.Stat(stalePath); err != nil {
		t.Fatalf("stale snapshot file was removed before restore preflight: %v", err)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("remote snapshot server saw %d requests before restore preflight failure, want 0", got)
	}
}

func TestResetSnapshotFetchDirRejectsUnsafeDirs(t *testing.T) {
	for _, dir := range []string{"", " ", ".", string(filepath.Separator)} {
		if err := resetSnapshotFetchDir(dir); err == nil {
			t.Fatalf("resetSnapshotFetchDir(%q) succeeded, want rejection", dir)
		}
	}
}

func TestParseSnapshotCatalogPrivateKeyAcceptsSeed(t *testing.T) {
	seed := strings.Repeat("11", ed25519.SeedSize)
	key, err := parseSnapshotCatalogPrivateKey(seed)
	if err != nil {
		t.Fatalf("parseSnapshotCatalogPrivateKey: %v", err)
	}
	if len(key) != ed25519.PrivateKeySize {
		t.Fatalf("private key length = %d, want %d", len(key), ed25519.PrivateKeySize)
	}
}

func TestSnapshotCatalogSigningKeyFromEnvironment(t *testing.T) {
	seed := strings.Repeat("22", ed25519.SeedSize)
	ctx := makeSnapshotRestoreTestContextWithEnv(t, nil, map[string]*string{
		"GTRON_SNAPSHOT_SIGNING_KEY": snapshotTestEnvValue("ed25519:" + seed),
	})

	key, err := snapshotCatalogSigningKey(ctx)
	if err != nil {
		t.Fatalf("snapshotCatalogSigningKey: %v", err)
	}
	want := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x22}, ed25519.SeedSize))
	if !bytes.Equal(key, want) {
		t.Fatalf("signing key = %x, want %x", key, want)
	}
}

func TestSnapshotCatalogSigningKeyFromFile(t *testing.T) {
	flagSeed := strings.Repeat("33", ed25519.SeedSize)
	fileSeed := strings.Repeat("44", ed25519.SeedSize)
	keyFile := filepath.Join(t.TempDir(), "snapshot-signing-key.txt")
	if err := os.WriteFile(keyFile, []byte("# active catalog key\ned25519:"+fileSeed+"\n"), 0o600); err != nil {
		t.Fatalf("write signing key file: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--snapshot.signing-key", flagSeed,
		"--snapshot.signing-key-file", keyFile,
	})

	key, err := snapshotCatalogSigningKey(ctx)
	if err != nil {
		t.Fatalf("snapshotCatalogSigningKey: %v", err)
	}
	want := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x44}, ed25519.SeedSize))
	if !bytes.Equal(key, want) {
		t.Fatalf("signing key = %x, want file key %x", key, want)
	}
}

func TestRuntimeSnapshotCatalogSigningKeyFromFile(t *testing.T) {
	seed := strings.Repeat("45", ed25519.SeedSize)
	keyFile := filepath.Join(t.TempDir(), "snapshot-runtime-signing-key.txt")
	if err := os.WriteFile(keyFile, []byte("# runtime catalog key\ned25519:"+seed+"\n"), 0o600); err != nil {
		t.Fatalf("write signing key file: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--snapshot.catalog-signing-key-file", keyFile,
	})

	key, enabled, err := runtimeSnapshotCatalogSigningKey(ctx)
	if err != nil {
		t.Fatalf("runtimeSnapshotCatalogSigningKey: %v", err)
	}
	if !enabled {
		t.Fatal("runtime catalog signing key was not enabled")
	}
	want := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x45}, ed25519.SeedSize))
	if !bytes.Equal(key, want) {
		t.Fatalf("runtime signing key = %x, want %x", key, want)
	}
}

func TestSnapshotCatalogSigningKeyFileRejectsMultipleKeys(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "snapshot-signing-key.txt")
	if err := os.WriteFile(keyFile, []byte(strings.Repeat("55", ed25519.SeedSize)+"\n"+strings.Repeat("66", ed25519.SeedSize)+"\n"), 0o600); err != nil {
		t.Fatalf("write signing key file: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--snapshot.signing-key-file", keyFile,
	})

	if _, err := snapshotCatalogSigningKey(ctx); err == nil || !strings.Contains(err.Error(), "multiple keys") {
		t.Fatalf("snapshotCatalogSigningKey multiple keys err = %v, want multiple keys", err)
	}
}

func TestNormaliseSnapshotForkConfigHash(t *testing.T) {
	raw := strings.Repeat("aa", 32)
	got, err := normaliseSnapshotForkConfigHash("SHA256:" + strings.ToUpper(raw))
	if err != nil {
		t.Fatalf("normaliseSnapshotForkConfigHash: %v", err)
	}
	if want := "sha256:" + raw; got != want {
		t.Fatalf("hash = %q, want %q", got, want)
	}
	if _, err := normaliseSnapshotForkConfigHash("bad"); err == nil {
		t.Fatal("expected bad hash error")
	}
}

func TestSnapshotExpectedChainIdentity(t *testing.T) {
	genesis := &params.Genesis{Config: &params.ChainConfig{P2PVersion: 42}}
	hash := common.Hash{0x12}
	identity := snapshotExpectedChainIdentity(&params.ChainConfig{ChainID: 9}, genesis, hash, "sha256:"+strings.Repeat("aa", 32))
	if identity.ChainID != 9 {
		t.Fatalf("chainID = %d, want 9", identity.ChainID)
	}
	if identity.NetworkID != 42 {
		t.Fatalf("networkID = %d, want 42", identity.NetworkID)
	}
	if identity.GenesisHash != hex.EncodeToString(hash[:]) {
		t.Fatalf("genesisHash = %q, want %q", identity.GenesisHash, hex.EncodeToString(hash[:]))
	}
}

func TestSnapshotExpectedChainIdentityFromGenesis(t *testing.T) {
	genesis := params.DefaultNileGenesis()
	identity, err := snapshotExpectedChainIdentityFromGenesis(genesis, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromGenesis: %v", err)
	}
	if identity.ChainID != params.NileChainConfig.ChainID {
		t.Fatalf("chainID = %d, want %d", identity.ChainID, params.NileChainConfig.ChainID)
	}
	if identity.NetworkID != params.NileNetworkID {
		t.Fatalf("networkID = %d, want %d", identity.NetworkID, params.NileNetworkID)
	}
	if identity.GenesisHash != hex.EncodeToString(params.NileGenesisHash[:]) {
		t.Fatalf("genesisHash = %q, want %q", identity.GenesisHash, hex.EncodeToString(params.NileGenesisHash[:]))
	}
}

func TestSnapshotBuildFreezerCmdWritesDevChainIdentity(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "0",
		"--snapshot.to-block", "1",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	genesis, err := snapshotGenesisFromContext(ctx)
	if err != nil {
		t.Fatalf("snapshotGenesisFromContext: %v", err)
	}
	genesisBlock, err := corepkg.GenesisToBlock(genesis, corestate.NewDatabase(rawdb.WrapKeyValueStore(rawdb.NewMemoryDatabase())))
	if err != nil {
		t.Fatalf("GenesisToBlock: %v", err)
	}

	src := openSnapshotCmdFreezer(t, ancientDataDir(dataDir))
	appendSnapshotCmdFreezerRows(t, src, []snapshotCmdFreezerRow{
		{block: genesisBlock, txInfosRaw: snapshotCmdTxInfoRawForBlock(t, genesisBlock)},
		{block: snapshotCmdBlock(1), stateRoot: common.Hash{0x01}.Bytes()},
	})
	if err := src.Close(); err != nil {
		t.Fatalf("close source freezer: %v", err)
	}

	if err := snapshotBuildFreezerCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildFreezerCmd: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromContext: %v", err)
	}
	manifest, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if manifest.Chain == nil {
		t.Fatal("manifest chain identity is nil")
	}
	if err := manifest.ValidateChainIdentity(identity); err != nil {
		t.Fatalf("manifest chain identity mismatch: %v", err)
	}

	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x11}, ed25519.SeedSize))
	catalog, err := statesnapshots.PublishSignedSnapshotCatalog(snapshotDir, priv)
	if err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	if _, _, err := statesnapshots.VerifySignedSnapshotCatalog(snapshotDir, identity, []ed25519.PublicKey{priv.Public().(ed25519.PublicKey)}); err != nil {
		t.Fatalf("VerifySignedSnapshotCatalog: %v", err)
	}
	if catalog.Chain == nil {
		t.Fatal("signed catalog chain identity is nil")
	}
}

func TestSnapshotBuildBalanceTracesCmdWritesColdSegment(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "12",
		"--snapshot.to-block", "12",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	owner := common.Address{0x41, 0xaa}
	block12 := snapshotCmdBlock(12)
	if err := rawdb.WriteBlock(db, block12); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 12, &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Hash:   append([]byte(nil), block12.Hash().Bytes()...),
			Number: 12,
		},
		Timestamp: 1200,
	}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, owner.Bytes(), 12, 900); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	if err := snapshotBuildBalanceTracesCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildBalanceTracesCmd: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromContext: %v", err)
	}
	report, err := statesnapshots.VerifyManifestFiles(snapshotDir, statesnapshots.VerifyManifestOptions{
		ExpectedChain:     &identity,
		RequireRegistered: true,
		RequireChecksums:  true,
	})
	if err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}
	if report.ActiveSegments != 1 {
		t.Fatalf("active segments = %d, want 1", report.ActiveSegments)
	}
	manifest, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if len(manifest.Segments) != 1 || manifest.Segments[0].Kind != statesnapshots.SegmentBalanceTrace {
		t.Fatalf("manifest segments = %+v, want one balance trace segment", manifest.Segments)
	}
	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	trace, ok, err := mgr.BlockBalanceTrace(12)
	if err != nil || !ok || trace.GetTimestamp() != 1200 {
		t.Fatalf("BlockBalanceTrace = %+v/%v/%v, want timestamp 1200", trace, ok, err)
	}
	block, balance, ok, err := mgr.AccountTraceAtOrBefore(owner.Bytes(), 20)
	if err != nil || !ok || block != 12 || balance != 900 {
		t.Fatalf("AccountTraceAtOrBefore = %d/%d/%v/%v, want 12/900/true/nil", block, balance, ok, err)
	}

	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x22}, ed25519.SeedSize))
	if _, err := statesnapshots.PublishSignedSnapshotCatalog(snapshotDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	pruneCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.trusted-key", hex.EncodeToString(priv.Public().(ed25519.PublicKey)),
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	if err := snapshotPruneBalanceTracesCmd(pruneCtx); err != nil {
		t.Fatalf("snapshotPruneBalanceTracesCmd: %v", err)
	}
	reopened, err := openPebbleDB(pruneCtx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer reopened.Close()
	if got := rawdb.ReadBlockBalanceTrace(reopened, 12); got != nil {
		t.Fatalf("hot BlockBalanceTrace after prune = %+v, want nil", got)
	}
	if balance, ok := rawdb.ReadAccountTrace(reopened, owner.Bytes(), 12); ok || balance != 0 {
		t.Fatalf("hot AccountTrace after prune = %d/%v, want 0/false", balance, ok)
	}
	if got, ok, err := rawdb.ReadStageProgress(reopened, rawdb.StageSnapshotBalanceTracePrune); err != nil || !ok || got != 12 {
		t.Fatalf("StageSnapshotBalanceTracePrune = %d ok=%v err=%v, want 12", got, ok, err)
	}
	chainDB := rawdb.NewChainDB(reopened, rawdb.NoopAncient{})
	chainDB.SetBalanceTraceReader(mgr)
	if got := rawdb.ReadBlockBalanceTrace(chainDB, 12); got == nil || got.GetTimestamp() != 1200 {
		t.Fatalf("cold BlockBalanceTrace after prune = %+v, want timestamp 1200", got)
	}
}

func TestSnapshotBuildBalanceTracesCmdAuditsAncientBlocks(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "12",
		"--snapshot.to-block", "12",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})

	fz := openSnapshotCmdFreezer(t, ancientDataDir(dataDir))
	rows := make([]snapshotCmdFreezerRow, 13)
	for blockNum := range rows {
		rows[blockNum] = snapshotCmdFreezerRow{block: snapshotCmdBlock(uint64(blockNum))}
	}
	appendSnapshotCmdFreezerRows(t, fz, rows)
	if err := fz.Close(); err != nil {
		t.Fatalf("close freezer: %v", err)
	}

	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	owner := common.Address{0x41, 0xab}
	block12 := snapshotCmdBlock(12)
	if got := rawdb.ReadBlock(rawdb.NewChainDB(db, rawdb.NoopAncient{}), 12); got != nil {
		t.Fatalf("hot block 12 = %+v, want nil so coverage must use ancient", got)
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 12, &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Hash:   append([]byte(nil), block12.Hash().Bytes()...),
			Number: 12,
		},
		Timestamp: 1212,
	}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, owner.Bytes(), 12, 912); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	if err := snapshotBuildBalanceTracesCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildBalanceTracesCmd: %v", err)
	}
	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	trace, ok, err := mgr.BlockBalanceTrace(12)
	if err != nil || !ok || trace.GetTimestamp() != 1212 {
		t.Fatalf("BlockBalanceTrace = %+v/%v/%v, want timestamp 1212", trace, ok, err)
	}
}

func TestSnapshotBuildBalanceTracesCmdRejectsIncompleteCoverage(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "10",
		"--snapshot.to-block", "11",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	block10 := snapshotCmdBlock(10)
	block11 := snapshotCmdBlock(11)
	for _, block := range []*coretypes.Block{block10, block11} {
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", block.Number(), err)
		}
	}
	if err := rawdb.WriteBlockBalanceTrace(db, 10, &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Hash:   append([]byte(nil), block10.Hash().Bytes()...),
			Number: 10,
		},
	}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	err = snapshotBuildBalanceTracesCmd(ctx)
	if err == nil || !strings.Contains(err.Error(), "requires complete coverage") {
		t.Fatalf("snapshotBuildBalanceTracesCmd error = %v, want complete coverage error", err)
	}
}

func TestSnapshotBuildSectionBloomsCmdWritesColdSegment(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "0",
		"--snapshot.to-block", fmt.Sprint(rawdb.SectionBloomBlockPerSection*2 - 1),
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	rowA := snapshotCmdSectionBloomEncodedBit(t, 5)
	rowB := snapshotCmdSectionBloomEncodedBit(t, 9)
	if err := rawdb.WriteSectionBloom(db, 0, 42, rowA); err != nil {
		t.Fatalf("WriteSectionBloom 0/42: %v", err)
	}
	if err := rawdb.WriteSectionBloom(db, 1, 99, rowB); err != nil {
		t.Fatalf("WriteSectionBloom 1/99: %v", err)
	}
	sectionEnd := uint64(rawdb.SectionBloomBlockPerSection*2 - 1)
	sectionEndHash := common.Hash{0x42}
	if err := rawdb.WriteStateTxRange(db, sectionEnd, sectionEndHash, sectionEnd, sectionEnd); err != nil {
		t.Fatalf("WriteStateTxRange section end: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	if err := snapshotBuildSectionBloomsCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildSectionBloomsCmd: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromContext: %v", err)
	}
	report, err := statesnapshots.VerifyManifestFiles(snapshotDir, statesnapshots.VerifyManifestOptions{
		ExpectedChain:     &identity,
		RequireRegistered: true,
		RequireChecksums:  true,
	})
	if err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}
	if report.ActiveSegments != 1 {
		t.Fatalf("active segments = %d, want 1", report.ActiveSegments)
	}
	manifest, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if len(manifest.Segments) != 1 || manifest.Segments[0].Kind != statesnapshots.SegmentSectionBloom {
		t.Fatalf("manifest segments = %+v, want one section bloom segment", manifest.Segments)
	}
	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	raw, ok, err := mgr.SectionBloom(1, 99)
	if err != nil || !ok || !bytes.Equal(raw, rowB) {
		t.Fatalf("manager SectionBloom = %x/%v/%v, want rowB", raw, ok, err)
	}

	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x33}, ed25519.SeedSize))
	if _, err := statesnapshots.PublishSignedSnapshotCatalog(snapshotDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	pruneCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.trusted-key", hex.EncodeToString(priv.Public().(ed25519.PublicKey)),
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	if err := snapshotPruneSectionBloomsCmd(pruneCtx); err != nil {
		t.Fatalf("snapshotPruneSectionBloomsCmd: %v", err)
	}
	reopened, err := openPebbleDB(pruneCtx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer reopened.Close()
	if got := rawdb.ReadSectionBloom(reopened, 1, 99); got != nil {
		t.Fatalf("hot SectionBloom after prune = %x, want nil", got)
	}
	if got, ok, err := rawdb.ReadStageProgress(reopened, rawdb.StageSnapshotSectionBloomPrune); err != nil || !ok || got != rawdb.SectionBloomBlockPerSection*2-1 {
		t.Fatalf("StageSnapshotSectionBloomPrune = %d ok=%v err=%v, want %d", got, ok, err, rawdb.SectionBloomBlockPerSection*2-1)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(reopened, rawdb.StageSnapshotSectionBloomPrune); err != nil || !ok || !row.HasBlockHash || row.BlockHash != sectionEndHash {
		t.Fatalf("StageSnapshotSectionBloomPrune row = %+v ok=%v err=%v, want hash %x", row, ok, err, sectionEndHash)
	}
	chainDB := rawdb.NewChainDB(reopened, rawdb.NoopAncient{})
	chainDB.SetSectionBloomReader(mgr)
	bitset, ok, err := rawdb.ReadSectionBloomBitSet(chainDB, 1, 99)
	if err != nil || !ok || !rawdb.SectionBloomBitSetHas(bitset, 9) {
		t.Fatalf("cold SectionBloom after prune = %x/%v/%v, want bit 9", bitset, ok, err)
	}
}

func TestSnapshotBuildSectionBloomsCmdRejectsPartialSectionRange(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "0",
		"--snapshot.to-block", fmt.Sprint(rawdb.SectionBloomBlockPerSection - 2),
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	if err := snapshotBuildSectionBloomsCmd(ctx); err == nil || !strings.Contains(err.Error(), "complete") {
		t.Fatalf("snapshotBuildSectionBloomsCmd partial range error = %v, want complete-section error", err)
	}
}

func TestSnapshotBuildDerivedIndexesCmdWritesColdSegments(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	etlTemp := filepath.Join(root, "snapshot-etl")
	sectionEnd := uint64(rawdb.SectionBloomBlockPerSection) - 1
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "0",
		"--snapshot.to-block", fmt.Sprint(sectionEnd),
		"--snapshot.etl.tempdir", etlTemp,
		"--snapshot.etl.buffer", "1",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	owner := common.Address{0x41, 0xbb}
	block12, txHash, _ := snapshotCmdBlockWithTx(t, 12)
	var sectionEndHash common.Hash
	for blockNum := uint64(0); blockNum <= sectionEnd; blockNum++ {
		block := snapshotCmdBlock(blockNum)
		timestamp := int64(30_000 + blockNum)
		if blockNum == 12 {
			block = block12
			timestamp = 1200
		}
		if blockNum == sectionEnd {
			sectionEndHash = block.Hash()
		}
		if err := rawdb.WriteBlock(db, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", blockNum, err)
		}
		if err := rawdb.WriteBlockBalanceTrace(db, int64(blockNum), &contractpb.BlockBalanceTrace{
			BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
				Hash:   append([]byte(nil), block.Hash().Bytes()...),
				Number: int64(blockNum),
			},
			Timestamp: timestamp,
		}); err != nil {
			t.Fatalf("WriteBlockBalanceTrace %d: %v", blockNum, err)
		}
	}
	logAddress := []byte{0x41, 0x12, 0x13, 0x14, 0x15}
	logTopic := common.Hash{0xdd}
	if err := rawdb.WriteTransactionInfosByBlock(db, 12, []*corepb.TransactionInfo{{
		Id:          txHash[:],
		BlockNumber: 12,
		Log: []*corepb.TransactionInfo_Log{{
			Address: logAddress,
			Topics:  [][]byte{logTopic[:]},
			Data:    []byte{0x12},
		}},
	}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	if err := rawdb.WriteAccountTrace(db, owner.Bytes(), 12, 910); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	bloomRow := snapshotCmdSectionBloomEncodedBit(t, 7)
	if err := rawdb.WriteSectionBloom(db, 0, 42, bloomRow); err != nil {
		t.Fatalf("WriteSectionBloom: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	if err := snapshotBuildDerivedIndexesCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildDerivedIndexesCmd: %v", err)
	}
	if _, err := os.Stat(etlTemp); err != nil {
		t.Fatalf("snapshot ETL temp parent stat: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromContext: %v", err)
	}
	report, err := statesnapshots.VerifyManifestFiles(snapshotDir, statesnapshots.VerifyManifestOptions{
		ExpectedChain:     &identity,
		RequireRegistered: true,
		RequireChecksums:  true,
	})
	if err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}
	if report.ActiveSegments != 4 {
		t.Fatalf("active segments = %d, want 4", report.ActiveSegments)
	}
	manifest, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	var haveBalanceTrace, haveSectionBloom, haveEventLog, haveEventLogIndex bool
	for _, ref := range manifest.Segments {
		switch ref.Kind {
		case statesnapshots.SegmentBalanceTrace:
			haveBalanceTrace = true
		case statesnapshots.SegmentSectionBloom:
			haveSectionBloom = true
		case statesnapshots.SegmentEventLog:
			haveEventLog = true
		case statesnapshots.SegmentEventLogIndex:
			haveEventLogIndex = true
		}
	}
	if !haveBalanceTrace || !haveSectionBloom || !haveEventLog || !haveEventLogIndex {
		t.Fatalf("manifest segments = %+v, want balance trace, section bloom, event log, and event log index segments", manifest.Segments)
	}
	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	trace, ok, err := mgr.BlockBalanceTrace(12)
	if err != nil || !ok || trace.GetTimestamp() != 1200 {
		t.Fatalf("BlockBalanceTrace = %+v/%v/%v, want timestamp 1200", trace, ok, err)
	}
	block, balance, ok, err := mgr.AccountTraceAtOrBefore(owner.Bytes(), 12)
	if err != nil || !ok || block != 12 || balance != 910 {
		t.Fatalf("AccountTraceAtOrBefore = %d/%d/%v/%v, want 12/910/true/nil", block, balance, ok, err)
	}
	raw, ok, err := mgr.SectionBloom(0, 42)
	if err != nil || !ok || !bytes.Equal(raw, bloomRow) {
		t.Fatalf("SectionBloom = %x/%v/%v, want bloom row", raw, ok, err)
	}
	covered, err := mgr.EventLogRangeCovered(12, 12)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCovered = %v/%v, want true/nil", covered, err)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(12, 12)
	if err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered = %v/%v, want true/nil", covered, err)
	}
	var eventRows []rawdb.EventLog
	if err := mgr.IterateEventLogs(12, 12, rawdb.EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(logAddress)},
		Topics:    [][]common.Hash{{logTopic}},
	}, func(row rawdb.EventLog) (bool, error) {
		eventRows = append(eventRows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs: %v", err)
	}
	if len(eventRows) != 1 || eventRows[0].BlockNum != 12 || !bytes.Equal(eventRows[0].Log.GetData(), []byte{0x12}) {
		t.Fatalf("event rows = %+v, want one cold event log", eventRows)
	}
	reopened, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer reopened.Close()
	if got, ok, err := rawdb.ReadStageProgress(reopened, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || got != sectionEnd {
		t.Fatalf("StageSnapshotEventLogBuild = %d ok=%v err=%v, want %d", got, ok, err, sectionEnd)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(reopened, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || !row.HasBlockHash || row.BlockHash != sectionEndHash {
		t.Fatalf("StageSnapshotEventLogBuild row = %+v ok=%v err=%v, want hash %x", row, ok, err, sectionEndHash)
	}
}

func TestSnapshotBuildEventLogsCmdWritesColdSegment(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "7",
		"--snapshot.to-block", "7",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	block7, txHash, _ := snapshotCmdBlockWithTx(t, 7)
	logAddress := []byte{0x41, 0x77, 0x78, 0x79, 0x7a}
	logTopic := common.Hash{0xee}
	if err := rawdb.WriteBlock(db, block7); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(db, 7, []*corepb.TransactionInfo{{
		Id:          txHash[:],
		BlockNumber: 7,
		Log: []*corepb.TransactionInfo_Log{{
			Address: logAddress,
			Topics:  [][]byte{logTopic[:]},
			Data:    []byte{0x07},
		}},
	}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	if err := snapshotBuildEventLogsCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildEventLogsCmd: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromContext: %v", err)
	}
	report, err := statesnapshots.VerifyManifestFiles(snapshotDir, statesnapshots.VerifyManifestOptions{
		ExpectedChain:     &identity,
		RequireRegistered: true,
		RequireChecksums:  true,
	})
	if err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}
	if report.ActiveSegments != 2 {
		t.Fatalf("active segments = %d, want 2", report.ActiveSegments)
	}
	manifest, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	var eventLogPath string
	for _, ref := range manifest.Segments {
		if ref.Kind == statesnapshots.SegmentEventLog {
			eventLogPath = ref.Path
			break
		}
	}
	if eventLogPath == "" {
		t.Fatal("manifest has no event-log segment")
	}
	rawSegment, err := os.ReadFile(filepath.Join(snapshotDir, eventLogPath))
	if err != nil {
		t.Fatalf("read event-log segment: %v", err)
	}
	if len(rawSegment) < 8 || string(rawSegment[:8]) != "gtevlg6\n" {
		t.Fatalf("event-log does not use V6 magic")
	}
	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	covered, err := mgr.EventLogRangeCovered(7, 7)
	if err != nil || !covered {
		t.Fatalf("EventLogRangeCovered = %v/%v, want true/nil", covered, err)
	}
	covered, err = mgr.EventLogIndexedRangeCovered(7, 7)
	if err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered = %v/%v, want true/nil", covered, err)
	}
	var rows []rawdb.EventLog
	if err := mgr.IterateEventLogs(7, 7, rawdb.EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(logAddress)},
		Topics:    [][]common.Hash{{logTopic}},
	}, func(row rawdb.EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs: %v", err)
	}
	if len(rows) != 1 || rows[0].TxHash != txHash || !bytes.Equal(rows[0].Log.GetData(), []byte{0x07}) {
		t.Fatalf("event rows = %+v, want tx %x with data 07", rows, txHash)
	}
	reopened, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer reopened.Close()
	if got, ok, err := rawdb.ReadStageProgress(reopened, rawdb.StageSnapshotEventLogBuild); err != nil || ok {
		t.Fatalf("StageSnapshotEventLogBuild = %d ok=%v err=%v, want absent without continuous event-log coverage from block 1", got, ok, err)
	}

	statsOutput, err := captureDBCmdStdout(t, func() error {
		return snapshotEventLogIndexStatsCmd(ctx)
	})
	if err != nil {
		t.Fatalf("snapshotEventLogIndexStatsCmd: %v", err)
	}
	for _, want := range []string{
		"Event log index stats:",
		"segments=1",
		"fromBlock=7",
		"toBlock=7",
		"addressKeys=1",
		"addressPostings=1",
		"addressAvgPostingsMilli=1000",
		"addressSingletonKeys=1",
		"addressMultiPostingKeys=0",
		"topicKeys=1",
		"topicPostings=1",
		"topicAvgPostingsMilli=1000",
		"topicSingletonKeys=1",
		"topicMultiPostingKeys=0",
		"Event log index segment:",
		"range=[7,7]",
	} {
		if !strings.Contains(statsOutput, want) {
			t.Fatalf("event-log-index stats output missing %q:\n%s", want, statsOutput)
		}
	}
}

func TestSnapshotEventLogSpaceBenchmarkCmdIsReadOnlyAndDoesNotOpenChaindata(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	source := rawdb.NewMemoryChainDB()
	block, txHash, _ := snapshotCmdBlockWithTx(t, 1)
	address := []byte{0x41, 0x22, 0x23, 0x24, 0x25}
	topic := common.Hash{0x91}
	if err := rawdb.WriteBlock(source, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(source, 1, []*corepb.TransactionInfo{{
		Id:          txHash[:],
		BlockNumber: 1,
		Log: []*corepb.TransactionInfo_Log{{
			Address: address,
			Topics:  [][]byte{topic[:]},
			Data:    bytes.Repeat([]byte{0x55}, 256),
		}},
	}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	result, err := statesnapshots.NewAggregator(snapshotDir).BuildEventLogs(source, 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogs: %v", err)
	}
	manifestBefore, err := os.ReadFile(filepath.Join(snapshotDir, statesnapshots.ManifestFile))
	if err != nil {
		t.Fatalf("read manifest before: %v", err)
	}
	segmentBefore := make(map[string][]byte)
	for _, ref := range result.Manifest.Segments {
		segmentBefore[ref.Path], err = os.ReadFile(filepath.Join(snapshotDir, ref.Path))
		if err != nil {
			t.Fatalf("read segment %s before: %v", ref.Path, err)
		}
	}

	locked, err := openPebbleDB(makeSnapshotRestoreTestContext(t, nil), chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("open locked chaindata: %v", err)
	}
	defer locked.Close()
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.event-log.sample-segments", "1",
	})
	output, err := captureDBCmdStdout(t, func() error {
		return snapshotEventLogSpaceBenchmarkCmd(ctx)
	})
	if err != nil {
		t.Fatalf("snapshotEventLogSpaceBenchmarkCmd with locked chaindata: %v", err)
	}
	var inspection statesnapshots.EventLogSpaceInspection
	if err := json.Unmarshal([]byte(output), &inspection); err != nil {
		t.Fatalf("decode benchmark JSON: %v\n%s", err, output)
	}
	if inspection.SampledEventSegments != 1 || inspection.Duplicates.Rows != 1 || len(inspection.Candidates) != 6 {
		t.Fatalf("inspection = %+v", inspection)
	}
	manifestAfter, err := os.ReadFile(filepath.Join(snapshotDir, statesnapshots.ManifestFile))
	if err != nil {
		t.Fatalf("read manifest after: %v", err)
	}
	if !bytes.Equal(manifestBefore, manifestAfter) {
		t.Fatal("event-log space benchmark modified manifest")
	}
	for path, before := range segmentBefore {
		after, err := os.ReadFile(filepath.Join(snapshotDir, path))
		if err != nil {
			t.Fatalf("read segment %s after: %v", path, err)
		}
		if !bytes.Equal(before, after) {
			t.Fatalf("event-log space benchmark modified %s", path)
		}
	}
}

func TestSnapshotHistorySpaceBenchmarkCommandRegistered(t *testing.T) {
	var command *cli.Command
	for _, candidate := range snapshotCommand().Subcommands {
		if candidate.Name == "history-space-benchmark" {
			command = candidate
			break
		}
	}
	if command == nil {
		t.Fatal("history-space-benchmark command is not registered")
	}
	wantFlags := map[string]bool{
		"datadir":                                 false,
		"snapshot.dir":                            false,
		"snapshot.history.sample-segments":        false,
		"snapshot.history.sample-index-entries":   false,
		"snapshot.history.sample-accessor-blocks": false,
		"snapshot.history.sample-mib":             false,
		"progress":                                false,
	}
	for _, flag := range command.Flags {
		for _, name := range flag.Names() {
			if _, ok := wantFlags[name]; ok {
				wantFlags[name] = true
			}
		}
	}
	for name, found := range wantFlags {
		if !found {
			t.Fatalf("history-space-benchmark missing --%s", name)
		}
	}
}

func TestSnapshotMigrateHistoryV7CommandRegistered(t *testing.T) {
	var command *cli.Command
	for _, candidate := range snapshotCommand().Subcommands {
		if candidate.Name == "migrate-history-v7" {
			command = candidate
			break
		}
	}
	if command == nil {
		t.Fatal("migrate-history-v7 command is not registered")
	}
	flags := make(map[string]bool)
	for _, flag := range command.Flags {
		for _, name := range flag.Names() {
			flags[name] = true
		}
	}
	for _, name := range []string{"datadir", "snapshot.dir", "yes", "max-trios", "json"} {
		if !flags[name] {
			t.Fatalf("migrate-history-v7 missing --%s", name)
		}
	}
}

func TestSnapshotMigrateEventLogsV4CommandBuildOnlyWithLockedChaindata(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	source := rawdb.NewMemoryChainDB()
	block, txHash, _ := snapshotCmdBlockWithTx(t, 1)
	address := append([]byte{0x41}, bytes.Repeat([]byte{0x22}, common.AddressLength-1)...)
	topic := common.Hash{0x92}
	if err := rawdb.WriteBlock(source, block); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(source, 1, []*corepb.TransactionInfo{{
		Id: txHash[:], BlockNumber: 1,
		Log: []*corepb.TransactionInfo_Log{{Address: address, Topics: [][]byte{topic[:]}, Data: bytes.Repeat([]byte{0x66}, 1024)}},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := statesnapshots.NewAggregator(snapshotDir).BuildEventLogs(source, 1, 1); err != nil {
		t.Fatal(err)
	}
	before, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatal(err)
	}
	locked, err := openPebbleDB(makeSnapshotRestoreTestContext(t, nil), chainDataDir(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	defer locked.Close()
	app := &cli.App{Commands: []*cli.Command{snapshotCommand()}}
	output, err := captureDBCmdStdout(t, func() error {
		return app.Run([]string{"gtron", "snapshot", "migrate-event-logs-v4", "--datadir", dataDir, "--snapshot.dir", snapshotDir, "--snapshot.from-block", "1", "--snapshot.event-log.merge", "1"})
	})
	if err != nil {
		t.Fatalf("migrate-event-logs-v4: %v", err)
	}
	var result statesnapshots.EventLogV4MigrationResult
	if err := json.Unmarshal([]byte(output), &result); err != nil {
		t.Fatalf("decode command output %q: %v", output, err)
	}
	if result.Published || result.SourceSegments != 1 || result.V4MainBytes == 0 {
		t.Fatalf("command result = %+v", result)
	}
	after, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatal(err)
	}
	if after.Generation != before.Generation || !reflect.DeepEqual(after.Segments, before.Segments) {
		t.Fatalf("build-only command changed manifest")
	}
}

func TestSnapshotBuildEventLogsCmdFromColdRematerializesSegment(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	source := rawdb.NewMemoryChainDB()
	block7, txHash, _ := snapshotCmdBlockWithTx(t, 7)
	logAddress := []byte{0x41, 0x87, 0x88, 0x89, 0x8a}
	logTopic := common.Hash{0x87}
	if err := rawdb.WriteBlock(source, block7); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(source, 7, []*corepb.TransactionInfo{{
		Id:          txHash[:],
		BlockNumber: 7,
		Log: []*corepb.TransactionInfo_Log{{
			Address: logAddress,
			Topics:  [][]byte{logTopic[:]},
			Data:    []byte{0x87},
		}},
	}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	ref, err := statesnapshots.BuildEventLogSegmentFromChain(source, snapshotDir, "log/event-log-7-7.seg", 7, 7)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	indexRef, err := statesnapshots.BuildEventLogIndexSegmentFromEventLogSegments(snapshotDir, []statesnapshots.SegmentRef{ref}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	if err := statesnapshots.PublishManifest(snapshotDir, statesnapshots.NewManifest(0, 0, []statesnapshots.SegmentRef{ref, indexRef})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "7",
		"--snapshot.to-block", "7",
		"--snapshot.from-cold",
		"--snapshot.etl.buffer", "1",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	if err := snapshotBuildEventLogsCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildEventLogsCmd from cold: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromContext: %v", err)
	}
	report, err := statesnapshots.VerifyManifestFiles(snapshotDir, statesnapshots.VerifyManifestOptions{
		ExpectedChain:     &identity,
		RequireRegistered: true,
		RequireChecksums:  true,
	})
	if err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}
	if report.ActiveSegments != 2 {
		t.Fatalf("active segments = %d, want event-log and event-log-index", report.ActiveSegments)
	}
	manifest, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if manifest.Generation < 2 {
		t.Fatalf("manifest generation = %d, want rematerialized generation >= 2", manifest.Generation)
	}
	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	if covered, err := mgr.EventLogIndexedRangeCovered(7, 7); err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered = %v/%v, want true/nil", covered, err)
	}
	var rows []rawdb.EventLog
	if err := mgr.IterateEventLogs(7, 7, rawdb.EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(logAddress)},
		Topics:    [][]common.Hash{{logTopic}},
	}, func(row rawdb.EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs: %v", err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 7 || rows[0].TxHash != txHash || !bytes.Equal(rows[0].Log.GetData(), []byte{0x87}) {
		t.Fatalf("event rows = %+v, want rematerialized block 7 log", rows)
	}
}

func TestSnapshotBuildDerivedIndexesCmdFromColdRematerializesAllDerivedSegments(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	source := rawdb.NewMemoryChainDB()
	toBlock := uint64(rawdb.SectionBloomBlockPerSection - 1)

	block1, txHash, _ := snapshotCmdBlockWithTx(t, 1)
	for blockNum := uint64(0); blockNum <= toBlock; blockNum++ {
		block := snapshotCmdBlock(blockNum)
		if blockNum == 1 {
			block = block1
		}
		if err := rawdb.WriteBlock(source, block); err != nil {
			t.Fatalf("WriteBlock %d: %v", blockNum, err)
		}
		if err := rawdb.WriteBlockBalanceTrace(source, int64(blockNum), &contractpb.BlockBalanceTrace{
			BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{Number: int64(blockNum)},
			Timestamp:       int64(1000 + blockNum),
		}); err != nil {
			t.Fatalf("WriteBlockBalanceTrace %d: %v", blockNum, err)
		}
	}
	owner := common.BytesToAddress([]byte{0x41, 0xd1})
	trace := &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{Number: 1},
		Timestamp:       1000,
		TransactionBalanceTrace: []*contractpb.TransactionBalanceTrace{{
			Operation: []*contractpb.TransactionBalanceTrace_Operation{{
				Address: owner.Bytes(),
				Amount:  25,
			}},
		}},
	}
	if err := rawdb.WriteBlockBalanceTrace(source, 1, trace); err != nil {
		t.Fatalf("WriteBlockBalanceTrace with operation: %v", err)
	}
	if err := rawdb.WriteAccountTrace(source, owner.Bytes(), 1, 1000); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	balanceRef, err := statesnapshots.BuildBalanceTraceSegmentFromDB(source, snapshotDir, "trace/balance-trace-0-section.seg", 0, toBlock)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB: %v", err)
	}

	bloomRow := snapshotCmdSectionBloomEncodedBit(t, 17)
	if err := rawdb.WriteSectionBloom(source, 0, 42, bloomRow); err != nil {
		t.Fatalf("WriteSectionBloom: %v", err)
	}
	sectionRef, err := statesnapshots.BuildSectionBloomSegmentFromDB(source, snapshotDir, "log/section-bloom-0.seg", 0, toBlock)
	if err != nil {
		t.Fatalf("BuildSectionBloomSegmentFromDB: %v", err)
	}

	logAddress := []byte{0x41, 0xd2, 0xd3, 0xd4, 0xd5}
	logTopic := common.Hash{0xd2}
	if err := rawdb.WriteTransactionInfosByBlock(source, 1, []*corepb.TransactionInfo{{
		Id:          txHash[:],
		BlockNumber: 1,
		Log: []*corepb.TransactionInfo_Log{{
			Address: logAddress,
			Topics:  [][]byte{logTopic[:]},
			Data:    []byte{0xd2},
		}},
	}}); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	eventRef, err := statesnapshots.BuildEventLogSegmentFromChain(source, snapshotDir, "log/event-log-0-section.seg", 0, toBlock)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	eventIndexRef, err := statesnapshots.BuildEventLogIndexSegmentFromEventLogSegments(snapshotDir, []statesnapshots.SegmentRef{eventRef}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}
	if err := statesnapshots.PublishManifest(snapshotDir, statesnapshots.NewManifest(0, 0, []statesnapshots.SegmentRef{
		balanceRef,
		sectionRef,
		eventRef,
		eventIndexRef,
	})); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.from-block", "0",
		"--snapshot.to-block", fmt.Sprintf("%d", toBlock),
		"--snapshot.from-cold",
		"--snapshot.etl.buffer", "1",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	if err := snapshotBuildDerivedIndexesCmd(ctx); err != nil {
		t.Fatalf("snapshotBuildDerivedIndexesCmd from cold: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromContext(ctx, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromContext: %v", err)
	}
	report, err := statesnapshots.VerifyManifestFiles(snapshotDir, statesnapshots.VerifyManifestOptions{
		ExpectedChain:     &identity,
		RequireRegistered: true,
		RequireChecksums:  true,
	})
	if err != nil {
		t.Fatalf("VerifyManifestFiles: %v", err)
	}
	if report.ActiveSegments != 4 {
		t.Fatalf("active segments = %d, want balance-trace, section-bloom, event-log, event-log-index", report.ActiveSegments)
	}
	manifest, err := statesnapshots.LoadProductionManifest(snapshotDir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if manifest.Generation < 4 {
		t.Fatalf("manifest generation = %d, want rematerialized generation >= 4", manifest.Generation)
	}

	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	if covered, err := mgr.BalanceTraceRangeCovered(0, toBlock); err != nil || !covered {
		t.Fatalf("BalanceTraceRangeCovered = %v/%v, want true/nil", covered, err)
	}
	if covered, err := mgr.SectionBloomRangeCovered(0, toBlock); err != nil || !covered {
		t.Fatalf("SectionBloomRangeCovered = %v/%v, want true/nil", covered, err)
	}
	if covered, err := mgr.EventLogIndexedRangeCovered(1, 1); err != nil || !covered {
		t.Fatalf("EventLogIndexedRangeCovered = %v/%v, want true/nil", covered, err)
	}
	if got, ok, err := mgr.BlockBalanceTrace(1); err != nil || !ok || got.GetTimestamp() != 1000 {
		t.Fatalf("BlockBalanceTrace = %+v/%v/%v, want timestamp 1000", got, ok, err)
	}
	if got, ok, err := mgr.SectionBloom(0, 42); err != nil || !ok || !bytes.Equal(got, bloomRow) {
		t.Fatalf("SectionBloom = %x/%v/%v, want rematerialized row", got, ok, err)
	}
	var rows []rawdb.EventLog
	if err := mgr.IterateEventLogs(1, 1, rawdb.EventLogFilter{
		Addresses: []common.Address{common.BytesToAddress(logAddress)},
		Topics:    [][]common.Hash{{logTopic}},
	}, func(row rawdb.EventLog) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatalf("IterateEventLogs: %v", err)
	}
	if len(rows) != 1 || rows[0].BlockNum != 1 || rows[0].TxHash != txHash || !bytes.Equal(rows[0].Log.GetData(), []byte{0xd2}) {
		t.Fatalf("event rows = %+v, want rematerialized block 1 log", rows)
	}
}

func TestSnapshotBuildDerivedIndexesCmdFromColdRequiresColdCoverage(t *testing.T) {
	root := t.TempDir()
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", filepath.Join(root, "datadir"),
		"--snapshot.dir", filepath.Join(root, "snapshot"),
		"--snapshot.from-block", "0",
		"--snapshot.to-block", "0",
		"--snapshot.from-cold",
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	err := snapshotBuildDerivedIndexesCmd(ctx)
	if err == nil || !strings.Contains(err.Error(), "cold balance-trace build requires verified cold coverage") {
		t.Fatalf("snapshotBuildDerivedIndexesCmd from cold error = %v, want cold balance-trace coverage error", err)
	}
}

func TestSnapshotPruneRetiredCmdDeletesRetiredSegmentFiles(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")
	source := rawdb.NewMemoryChainDB()
	if err := rawdb.WriteBlockBalanceTrace(source, 1, &contractpb.BlockBalanceTrace{Timestamp: 100}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace retired: %v", err)
	}
	if err := rawdb.WriteBlockBalanceTrace(source, 10, &contractpb.BlockBalanceTrace{Timestamp: 1000}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace active: %v", err)
	}
	retiredRef, err := statesnapshots.BuildBalanceTraceSegmentFromDB(source, snapshotDir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB retired: %v", err)
	}
	activeRef, err := statesnapshots.BuildBalanceTraceSegmentFromDB(source, snapshotDir, "", 10, 10)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB active: %v", err)
	}
	manifest := statesnapshots.NewManifest(10, 10, []statesnapshots.SegmentRef{activeRef})
	manifest.Retired = []statesnapshots.SegmentRef{retiredRef}
	if err := statesnapshots.PublishManifest(snapshotDir, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
	})

	if err := snapshotPruneRetiredCmd(ctx); err != nil {
		t.Fatalf("snapshotPruneRetiredCmd: %v", err)
	}
	if _, err := os.Stat(filepath.Join(snapshotDir, activeRef.Path)); err != nil {
		t.Fatalf("active segment stat: %v", err)
	}
	if _, err := os.Stat(filepath.Join(snapshotDir, retiredRef.Path)); !os.IsNotExist(err) {
		t.Fatalf("retired segment stat err = %v, want not exist", err)
	}
	if _, err := statesnapshots.VerifyManifestFiles(snapshotDir, statesnapshots.VerifyManifestOptions{}); err != nil {
		t.Fatalf("VerifyManifestFiles active-only: %v", err)
	}
}

func TestSnapshotRestoreVerificationOptionsAvoidsDuplicateFullScan(t *testing.T) {
	opts := snapshotRestoreVerificationOptions(rawdb.NewMemoryDatabase())
	if opts.Boundary.RebuildCommitmentRoot != nil || opts.Boundary.RequireIndependentCommitmentRoot {
		t.Fatal("mandatory restore verification must not be duplicated by same primitive callback")
	}
}

func TestEnsureSnapshotRestoreBootstrapDatadirRejectsNonGenesisHead(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	genesis := common.Hash{0x01}
	rawdb.WriteHeadBlockHash(db, common.Hash{0x02})
	err := ensureSnapshotRestoreBootstrapDatadir(db, genesis)
	if err == nil || !strings.Contains(err.Error(), "non-genesis datadir") {
		t.Fatalf("expected non-genesis datadir error, got %v", err)
	}
	rawdb.WriteHeadBlockHash(db, genesis)
	if err := ensureSnapshotRestoreBootstrapDatadir(db, genesis); err != nil {
		t.Fatalf("genesis head rejected: %v", err)
	}
}

func TestOpenSnapshotRestoreAncientStoreRejectsNonEmptyFreezer(t *testing.T) {
	dataDir := t.TempDir()
	fz := openSnapshotCmdFreezer(t, ancientDataDir(dataDir))
	appendSnapshotCmdFreezerRows(t, fz, []snapshotCmdFreezerRow{{block: snapshotCmdBlock(0)}})
	if err := fz.Close(); err != nil {
		t.Fatalf("close freezer: %v", err)
	}

	store, reader, closeAncient, err := openSnapshotRestoreAncientStore(dataDir)
	if err == nil {
		closeAncient()
		t.Fatalf("openSnapshotRestoreAncientStore store=%v reader=%v succeeded, want non-empty freezer rejection", store, reader)
	}
	if !strings.Contains(err.Error(), "non-empty freezer") {
		t.Fatalf("openSnapshotRestoreAncientStore error = %v, want non-empty freezer", err)
	}
}

func TestSnapshotRestoreCmdPreflightsChainFreezerBeforeStateRestore(t *testing.T) {
	root := t.TempDir()
	snapshotDir := filepath.Join(root, "snapshot")
	dataDir := filepath.Join(root, "datadir")
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x64}, common.AccountIDLength)...))
	sourceDB := rawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateTxRange(sourceDB, 1, common.Hash{0x44}, 1, 1); err != nil {
		t.Fatalf("WriteStateTxRange: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(sourceDB, &rawdb.StateDomainChange{
		BlockNum:   1,
		BlockHash:  common.Hash{0x44},
		TxNum:      1,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      owner,
		NextExists: true,
		Next:       snapshotCmdAccountEnvelope(t, owner, 64, corepb.AccountType_Normal, common.Hash{}),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange: %v", err)
	}
	historyRefs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(sourceDB, snapshotDir, 1, 1, "history/state-domain-change-1-1.seg")
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB: %v", err)
	}
	src := openSnapshotCmdFreezer(t, filepath.Join(root, "src-freezer"))
	defer src.Close()
	appendSnapshotCmdFreezerRows(t, src, []snapshotCmdFreezerRow{
		{block: snapshotCmdBlock(0)},
		{block: snapshotCmdBlock(1)},
	})
	freezerRef, err := statesnapshots.BuildChainFreezerSegmentFromAncient(rawdb.NewFreezerReader(src), snapshotDir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildChainFreezerSegmentFromAncient: %v", err)
	}
	identity, err := snapshotExpectedChainIdentityFromGenesis(params.DefaultMainnetGenesis(), "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromGenesis: %v", err)
	}
	segments := append([]statesnapshots.SegmentRef{}, historyRefs...)
	segments = append(segments, freezerRef)
	if err := statesnapshots.PublishManifest(snapshotDir, statesnapshots.NewManifestForChain(1, 1, segments, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if _, err := statesnapshots.PublishSignedSnapshotCatalog(snapshotDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})

	err = snapshotRestoreCmd(ctx)
	if err == nil || !strings.Contains(err.Error(), "requires ancient heads all 1 or all 2") {
		t.Fatalf("snapshotRestoreCmd error = %v, want chain-freezer preflight rejection", err)
	}
	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("open db after failed restore: %v", err)
	}
	defer db.Close()
	if change, ok, err := rawdb.ReadStateDomainChange(db, 1, 1); err != nil || ok {
		t.Fatalf("state history after failed preflight = %+v ok=%v err=%v, want not restored", change, ok, err)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotInstall); err != nil || ok {
		t.Fatalf("SnapshotInstall progress after failed preflight = %d ok=%v err=%v, want absent", got, ok, err)
	}
}

func TestPruneVerifiedHotChainLookupsRequiresSignedCatalog(t *testing.T) {
	root := t.TempDir()
	src := openSnapshotCmdFreezer(t, filepath.Join(root, "src"))
	defer src.Close()
	block0 := snapshotCmdBlock(0)
	block1, txHash, txInfoRaw := snapshotCmdBlockWithTx(t, 1)
	stateRoot := common.HexToHash("1212121212121212121212121212121212121212121212121212121212121212")
	appendSnapshotCmdFreezerRows(t, src, []snapshotCmdFreezerRow{
		{block: block0},
		{block: block1, txInfosRaw: txInfoRaw, stateRoot: stateRoot.Bytes()},
	})

	snapshotDir := filepath.Join(root, "snapshot")
	freezerRef, err := statesnapshots.BuildChainFreezerSegmentFromAncient(rawdb.NewFreezerReader(src), snapshotDir, "", 0, 1)
	if err != nil {
		t.Fatalf("BuildChainFreezerSegmentFromAncient: %v", err)
	}
	indexRef, err := statesnapshots.BuildChainIndexSegmentFromChainFreezerSegment(snapshotDir, freezerRef, "")
	if err != nil {
		t.Fatalf("BuildChainIndexSegmentFromChainFreezerSegment: %v", err)
	}
	identity := statesnapshots.ChainIdentity{
		ChainID:        1,
		NetworkID:      2,
		GenesisHash:    strings.Repeat("01", 32),
		ForkConfigHash: "sha256:" + strings.Repeat("aa", 32),
	}
	if err := statesnapshots.PublishManifest(snapshotDir, statesnapshots.NewManifestForChain(0, 0, []statesnapshots.SegmentRef{freezerRef, indexRef}, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	hot := rawdb.NewMemoryDatabase()
	if _, err := statesnapshots.RestoreChainFreezerIndexes(hot, snapshotDir, freezerRef); err != nil {
		t.Fatalf("RestoreChainFreezerIndexes: %v", err)
	}
	txRet := &corepb.TransactionRet{}
	if err := proto.Unmarshal(txInfoRaw, txRet); err != nil {
		t.Fatalf("unmarshal tx info: %v", err)
	}
	if err := rawdb.WriteTransactionInfosByBlock(hot, 1, txRet.Transactioninfo); err != nil {
		t.Fatalf("WriteTransactionInfosByBlock: %v", err)
	}
	if err := rawdb.WriteBlockStateRoot(hot, block1.Hash(), stateRoot); err != nil {
		t.Fatalf("WriteBlockStateRoot: %v", err)
	}
	hotOnly := rawdb.NewChainDB(hot, rawdb.NoopAncient{})
	if num := rawdb.ReadBlockNumber(hotOnly, block1.Hash()); num == nil || *num != 1 {
		t.Fatalf("hot ReadBlockNumber = %v, want 1", num)
	}
	if info := rawdb.ReadTransactionInfo(hotOnly, txHash[:]); info == nil || info.Fee != 777 {
		t.Fatalf("hot ReadTransactionInfo = %+v, want fee 777", info)
	}

	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if _, err := pruneVerifiedHotChainLookups(hot, snapshotDir, identity, []ed25519.PublicKey{pub}); err == nil {
		t.Fatal("expected unsigned catalog rejection")
	}
	if num := rawdb.ReadBlockNumber(hotOnly, block1.Hash()); num == nil || *num != 1 {
		t.Fatalf("failed prune changed hot block lookup = %v, want 1", num)
	}
	if _, err := statesnapshots.PublishSignedSnapshotCatalog(snapshotDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	if err := rawdb.WriteStageProgressWithHash(hot, rawdb.StageChainFreezer, block1.Number(), block1.Hash()); err != nil {
		t.Fatalf("WriteStageProgressWithHash ChainFreezer: %v", err)
	}

	result, err := pruneVerifiedHotChainLookups(hot, snapshotDir, identity, []ed25519.PublicKey{pub})
	if err != nil {
		t.Fatalf("pruneVerifiedHotChainLookups: %v", err)
	}
	if result.ColdIndexSegments != 1 || result.MissingIndexSegments != 0 || result.BlockIndexesDeleted != 2 || result.StateRootsDeleted != 2 || result.TxIndexesDeleted != 1 || result.TxInfosDeleted != 0 {
		t.Fatalf("prune result = %+v, want one segment, 2 block/state roots, 1 tx index, no legacy tx info", result)
	}
	if num := rawdb.ReadBlockNumber(hotOnly, block1.Hash()); num != nil {
		t.Fatalf("hot ReadBlockNumber after prune = %v, want nil", num)
	}
	if info := rawdb.ReadTransactionInfo(hotOnly, txHash[:]); info != nil {
		t.Fatalf("hot ReadTransactionInfo after prune = %+v, want nil", info)
	}
	if infos := rawdb.ReadTransactionInfosByBlock(hotOnly, 1); len(infos) != 1 || infos[0].Fee != 777 {
		t.Fatalf("hot TransactionRet after prune = %+v, want one fee 777", infos)
	}
	if got := rawdb.ReadBlockStateRoot(hotOnly, block1.Hash()); got != (common.Hash{}) {
		t.Fatalf("hot ReadBlockStateRoot after prune = %x, want zero", got)
	}
}

func TestSnapshotRestoreCmdRestartsWithColdChainIndexLookups(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapshotDir := filepath.Join(root, "snapshot")

	genesis := params.DefaultMainnetGenesis()
	genesisBlock, err := corepkg.GenesisToBlock(genesis, corestate.NewDatabase(rawdb.WrapKeyValueStore(rawdb.NewMemoryDatabase())))
	if err != nil {
		t.Fatalf("GenesisToBlock: %v", err)
	}
	block1, txHash, txInfoRaw := snapshotCmdBlockWithTx(t, 1)
	block2 := snapshotCmdBlock(2)
	logTopic := common.Hash{0x5a}
	logAddress := append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x5b}, common.AccountIDLength)...)
	txInfo := &corepb.TransactionRet{}
	if err := proto.Unmarshal(txInfoRaw, txInfo); err != nil {
		t.Fatalf("unmarshal block1 tx info: %v", err)
	}
	if len(txInfo.Transactioninfo) != 1 {
		t.Fatalf("block1 tx info count = %d, want 1", len(txInfo.Transactioninfo))
	}
	txInfo.Transactioninfo[0].Log = []*corepb.TransactionInfo_Log{{
		Address: logAddress,
		Topics:  [][]byte{logTopic[:]},
		Data:    []byte{0x5c, 0x5d},
	}}
	txInfoRaw, err = proto.Marshal(txInfo)
	if err != nil {
		t.Fatalf("marshal block1 tx info with log: %v", err)
	}
	stateRoot1 := common.HexToHash("3131313131313131313131313131313131313131313131313131313131313131")
	stateRoot2 := common.HexToHash("3232323232323232323232323232323232323232323232323232323232323232")
	archiveAddr := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x42}, common.AccountIDLength)...))
	archiveBalance1 := int64(1_000)
	archiveBalance2 := int64(2_000)
	archiveReward1 := int64(111)
	archiveReward2 := int64(222)
	archiveCode1 := []byte{0x60, 0x01, 0x60, 0x02}
	archiveCode2 := []byte{0x60, 0x03, 0x60, 0x04}
	archiveCodeHash1 := common.Keccak256(archiveCode1)
	archiveCodeHash2 := common.Keccak256(archiveCode2)
	archiveSlot := common.Hash{0x99}
	archiveStorage1 := common.HexToHash("0101")
	archiveStorage2 := common.HexToHash("0202")
	archiveStorageKey := snapshotCmdStorageRowKey(archiveAddr, archiveSlot)
	archiveAccount1 := snapshotCmdAccountEnvelope(t, archiveAddr, archiveBalance1, corepb.AccountType_Contract, archiveCodeHash1, archiveReward1)
	archiveAccount2 := snapshotCmdAccountEnvelope(t, archiveAddr, archiveBalance2, corepb.AccountType_Contract, archiveCodeHash2, archiveReward2)
	deletedAddr := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x43}, common.AccountIDLength)...))
	deletedBalance1 := int64(3_000)
	deletedAccount1 := snapshotCmdAccountEnvelope(t, deletedAddr, deletedBalance1, corepb.AccountType_Normal, common.Hash{})
	recreatedAddr := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x44}, common.AccountIDLength)...))
	recreatedBalance1 := int64(4_000)
	recreatedBalance2 := int64(5_000)
	recreatedSlotA := common.Hash{31: 0xa1}
	recreatedSlotB := common.Hash{31: 0xb1}
	recreatedOldA := common.HexToHash("0a")
	recreatedOldB := common.HexToHash("0b")
	recreatedNewA := common.HexToHash("1a")
	recreatedStorageKeyA := snapshotCmdStorageRowKey(recreatedAddr, recreatedSlotA)
	recreatedStorageKeyB := snapshotCmdStorageRowKey(recreatedAddr, recreatedSlotB)
	recreatedAccount1 := snapshotCmdAccountEnvelopeWithGeneration(t, recreatedAddr, recreatedBalance1, corepb.AccountType_Contract, archiveCodeHash1, 0)
	recreatedAccount2 := snapshotCmdAccountEnvelopeWithGeneration(t, recreatedAddr, recreatedBalance2, corepb.AccountType_Contract, archiveCodeHash2, 1)
	recreatedMeta1 := snapshotCmdContractMetadata(t, recreatedAddr, "snapshot-old-contract", archiveCode1)
	recreatedMeta2 := snapshotCmdContractMetadata(t, recreatedAddr, "snapshot-new-contract", archiveCode2)
	delegationFrom := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x45}, common.AccountIDLength)...))
	delegationTo := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x46}, common.AccountIDLength)...))
	delegationBandwidth := int64(6_000)
	delegationBandwidthExpire := int64(60_000)
	delegationEnergy := int64(7_000)
	delegationEnergyExpire := int64(70_000)

	stateSnapshotDB := rawdb.NewMemoryDatabase()
	// System KV is visible through StateDB only when its owner exists.
	if err := rawdb.WriteStateAccountLatest(stateSnapshotDB, common.SystemAccountAddress, snapshotCmdAccountEnvelope(t, common.SystemAccountAddress, 0, corepb.AccountType_Normal, common.Hash{})); err != nil {
		t.Fatal(err)
	}

	if err := rawdb.WriteStateAccountLatest(stateSnapshotDB, archiveAddr, archiveAccount2); err != nil {
		t.Fatalf("WriteStateAccountLatest: %v", err)
	}
	if err := rawdb.WriteStateAccountLatest(stateSnapshotDB, recreatedAddr, recreatedAccount2); err != nil {
		t.Fatalf("WriteStateAccountLatest recreated: %v", err)
	}
	if err := rawdb.WriteStateKVGeneration(stateSnapshotDB, recreatedAddr, 1); err != nil {
		t.Fatalf("WriteStateKVGeneration recreated: %v", err)
	}
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, recreatedAddr, 0, kvdomains.ContractMetadata, snapshotCmdContractMetaKey(), recreatedMeta1); err != nil {
		t.Fatalf("WriteStateKVLatest recreated old metadata: %v", err)
	}
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, recreatedAddr, 1, kvdomains.ContractMetadata, snapshotCmdContractMetaKey(), recreatedMeta2); err != nil {
		t.Fatalf("WriteStateKVLatest recreated new metadata: %v", err)
	}
	if err := rawdb.WriteStateCode(stateSnapshotDB, archiveCodeHash1, archiveCode1); err != nil {
		t.Fatalf("WriteStateCode code1: %v", err)
	}
	if err := rawdb.WriteStateCode(stateSnapshotDB, archiveCodeHash2, archiveCode2); err != nil {
		t.Fatalf("WriteStateCode code2: %v", err)
	}
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, archiveAddr, 0, kvdomains.ContractStorage, archiveStorageKey.Bytes(), archiveStorage2.Bytes()); err != nil {
		t.Fatalf("WriteStateKVLatest contract storage: %v", err)
	}
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, recreatedAddr, 0, kvdomains.ContractStorage, recreatedStorageKeyA.Bytes(), recreatedOldA.Bytes()); err != nil {
		t.Fatalf("WriteStateKVLatest recreated old slotA: %v", err)
	}
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, recreatedAddr, 0, kvdomains.ContractStorage, recreatedStorageKeyB.Bytes(), recreatedOldB.Bytes()); err != nil {
		t.Fatalf("WriteStateKVLatest recreated old slotB: %v", err)
	}
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, recreatedAddr, 1, kvdomains.ContractStorage, recreatedStorageKeyA.Bytes(), recreatedNewA.Bytes()); err != nil {
		t.Fatalf("WriteStateKVLatest recreated new slotA: %v", err)
	}
	delegationUnlocked := mustSnapshotCmdDelegationResource(t, &rawdb.DelegatedResource{
		From:                      delegationFrom,
		To:                        delegationTo,
		FrozenBalanceForBandwidth: delegationBandwidth,
		ExpireTimeForBandwidth:    delegationBandwidthExpire,
	})
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, common.SystemAccountAddress, 0, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(delegationFrom, delegationTo, false), delegationUnlocked); err != nil {
		t.Fatalf("WriteStateKVLatest delegation unlocked: %v", err)
	}
	delegationLocked := mustSnapshotCmdDelegationResource(t, &rawdb.DelegatedResource{
		From:                   delegationFrom,
		To:                     delegationTo,
		FrozenBalanceForEnergy: delegationEnergy,
		ExpireTimeForEnergy:    delegationEnergyExpire,
	})
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, common.SystemAccountAddress, 0, kvdomains.SystemDelegation, rawdb.DelegatedResourceV2StateKey(delegationFrom, delegationTo, true), delegationLocked); err != nil {
		t.Fatalf("WriteStateKVLatest delegation locked: %v", err)
	}
	delegationIdxPayload, err := statecodec.MarshalDelegationIndex(&corepb.DelegatedResourceAccountIndex{Account: delegationTo.Bytes(), Timestamp: 1000})
	if err != nil {
		t.Fatalf("MarshalDelegationIndex: %v", err)
	}
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, common.SystemAccountAddress, 0, kvdomains.SystemDelegation, rawdb.DrAccountIndexStateKey(rawdb.DrAccIdxV2From, delegationFrom.Bytes(), delegationTo.Bytes()), delegationIdxPayload); err != nil {
		t.Fatalf("WriteStateKVLatest delegation index v2: %v", err)
	}
	var changeDelegationVal [8]byte
	binary.BigEndian.PutUint64(changeDelegationVal[:], 1)
	if err := rawdb.WriteStateKVLatest(stateSnapshotDB, common.SystemAccountAddress, 0, kvdomains.SystemDynamicProperty, []byte("change_delegation"), changeDelegationVal[:]); err != nil {
		t.Fatalf("WriteStateKVLatest change_delegation: %v", err)
	}
	if err := rawdb.WriteStateTxRange(stateSnapshotDB, block1.Number(), block1.Hash(), 1, 1); err != nil {
		t.Fatalf("WriteStateTxRange block1: %v", err)
	}
	if err := rawdb.WriteStateTxRange(stateSnapshotDB, block2.Number(), block2.Hash(), 2, 2); err != nil {
		t.Fatalf("WriteStateTxRange block2: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      archiveAddr,
		PrevExists: true,
		Prev:       archiveAccount1,
		NextExists: true,
		Next:       archiveAccount2,
	}); err != nil {
		t.Fatalf("WriteStateDomainChange: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        2,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      archiveAddr,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        archiveStorageKey.Bytes(),
		PrevExists: true,
		Prev:       archiveStorage1.Bytes(),
		NextExists: true,
		Next:       archiveStorage2.Bytes(),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange storage: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        3,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      deletedAddr,
		PrevExists: true,
		Prev:       deletedAccount1,
		NextExists: false,
	}); err != nil {
		t.Fatalf("WriteStateDomainChange deleted account: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        4,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      recreatedAddr,
		PrevExists: true,
		Prev:       recreatedAccount1,
		NextExists: true,
		Next:       recreatedAccount2,
	}); err != nil {
		t.Fatalf("WriteStateDomainChange recreated account: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        5,
		FlatDomain: rawdb.StateFlatDomainKVGeneration,
		Owner:      recreatedAddr,
		PrevExists: false,
		NextExists: true,
		Next:       rawdb.EncodeStateKVGenerationValue(1),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange recreated generation: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        6,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      recreatedAddr,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        recreatedStorageKeyA.Bytes(),
		PrevExists: true,
		Prev:       recreatedOldA.Bytes(),
		NextExists: false,
	}); err != nil {
		t.Fatalf("WriteStateDomainChange recreated old slotA: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        7,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      recreatedAddr,
		Generation: 0,
		Domain:     kvdomains.ContractStorage,
		Key:        recreatedStorageKeyB.Bytes(),
		PrevExists: true,
		Prev:       recreatedOldB.Bytes(),
		NextExists: false,
	}); err != nil {
		t.Fatalf("WriteStateDomainChange recreated old slotB: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        8,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      recreatedAddr,
		Generation: 1,
		Domain:     kvdomains.ContractStorage,
		Key:        recreatedStorageKeyA.Bytes(),
		PrevExists: false,
		NextExists: true,
		Next:       recreatedNewA.Bytes(),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange recreated new slotA: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        9,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      recreatedAddr,
		Generation: 0,
		Domain:     kvdomains.ContractMetadata,
		Key:        snapshotCmdContractMetaKey(),
		PrevExists: true,
		Prev:       recreatedMeta1,
		NextExists: false,
	}); err != nil {
		t.Fatalf("WriteStateDomainChange recreated old metadata: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(stateSnapshotDB, &rawdb.StateDomainChange{
		BlockNum:   block2.Number(),
		BlockHash:  block2.Hash(),
		TxNum:      2,
		Seq:        10,
		FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner:      recreatedAddr,
		Generation: 1,
		Domain:     kvdomains.ContractMetadata,
		Key:        snapshotCmdContractMetaKey(),
		PrevExists: false,
		NextExists: true,
		Next:       recreatedMeta2,
	}); err != nil {
		t.Fatalf("WriteStateDomainChange recreated new metadata: %v", err)
	}
	head := snapshotCmdSeedMuHashHead(t, stateSnapshotDB, block2, 2)
	stateRoot2 = head.Root
	latest, err := statesnapshots.NewAggregator(snapshotDir).BuildLatest(stateSnapshotDB, statesnapshots.AggregatorBuildOptions{FromTxNum: 1, ToTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	src := openSnapshotCmdFreezer(t, filepath.Join(root, "src-freezer"))
	defer src.Close()
	appendSnapshotCmdFreezerRows(t, src, []snapshotCmdFreezerRow{
		{block: genesisBlock, txInfosRaw: snapshotCmdTxInfoRawForBlock(t, genesisBlock), stateRoot: rawdb.NewStateCommitmentHead().Root.Bytes()},
		{block: block1, txInfosRaw: txInfoRaw, stateRoot: stateRoot1.Bytes()},
		{block: block2, stateRoot: stateRoot2.Bytes()},
	})
	freezerRef, err := statesnapshots.BuildChainFreezerSegmentFromAncient(rawdb.NewFreezerReader(src), snapshotDir, "", 0, 2)
	if err != nil {
		t.Fatalf("BuildChainFreezerSegmentFromAncient: %v", err)
	}
	indexRef, err := statesnapshots.BuildChainIndexSegmentFromChainFreezerSegment(snapshotDir, freezerRef, "")
	if err != nil {
		t.Fatalf("BuildChainIndexSegmentFromChainFreezerSegment: %v", err)
	}
	sourceChain := rawdb.NewChainDB(rawdb.NewMemoryDatabase(), rawdb.NewFreezerReader(src))
	eventLogRef, err := statesnapshots.BuildEventLogSegmentFromChain(sourceChain, snapshotDir, "log/event-log-1-1.seg", 1, 1)
	if err != nil {
		t.Fatalf("BuildEventLogSegmentFromChain: %v", err)
	}
	eventLogIndexRef, err := statesnapshots.BuildEventLogIndexSegmentFromEventLogSegments(snapshotDir, []statesnapshots.SegmentRef{eventLogRef}, "")
	if err != nil {
		t.Fatalf("BuildEventLogIndexSegmentFromEventLogSegments: %v", err)
	}

	historyRefs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(stateSnapshotDB, snapshotDir, 1, 2, "history/state-domain-change-1-2.seg")
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB: %v", err)
	}

	identity, err := snapshotExpectedChainIdentityFromGenesis(genesis, "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromGenesis: %v", err)
	}
	segments := append([]statesnapshots.SegmentRef(nil), latest.Segments...)
	segments = append(segments, historyRefs...)
	segments = append(segments, freezerRef, indexRef, eventLogRef, eventLogIndexRef)
	if err := statesnapshots.PublishManifest(snapshotDir, statesnapshots.NewManifestForChain(1, 2, segments, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if _, err := statesnapshots.PublishSignedSnapshotCatalog(snapshotDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}

	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapshotDir,
		"--snapshot.trusted-key", hex.EncodeToString(pub),
	})
	// Even a fresh target's format bit cannot certify imported state/history.
	target, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.MarkPagedDelegationLayout(target); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	if err := snapshotRestoreCmd(ctx); err != nil {
		t.Fatalf("snapshotRestoreCmd: %v", err)
	}

	db, err := openPebbleDB(ctx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("open restored db: %v", err)
	}
	defer db.Close()
	if err := ensurePagedDelegationLayout(db); err == nil || !strings.Contains(err.Error(), "sync from genesis") {
		t.Fatalf("imported uncertified layout admitted to runtime: %v", err)
	}
	fz, err := rawdbfreezer.NewFreezer(ancientDataDir(dataDir), "", true, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("open restored freezer: %v", err)
	}
	defer fz.Close()

	hotOnly := rawdb.NewChainDB(db, rawdb.NoopAncient{})
	if got := rawdb.ReadBlock(hotOnly, block1.Number()); got != nil {
		t.Fatalf("hot-only block1 = %x, want nil", got.Hash())
	}
	if got := rawdb.ReadBlockNumber(hotOnly, block1.Hash()); got != nil {
		t.Fatalf("hot-only block1 lookup = %v, want nil", got)
	}
	if got := rawdb.ReadTransactionIndex(hotOnly, txHash[:]); got != nil {
		t.Fatalf("hot-only tx lookup = %v, want nil", got)
	}
	if got := rawdb.ReadTransactionInfo(hotOnly, txHash[:]); got != nil {
		t.Fatalf("hot-only tx info = %+v, want nil", got)
	}
	if got := rawdb.ReadBlockStateRoot(hotOnly, block1.Hash()); got != (common.Hash{}) {
		t.Fatalf("hot-only state root = %x, want zero", got)
	}
	if got, ok, err := rawdb.ReadStageProgressRow(db, rawdb.StageExecution); err != nil || !ok || got.BlockNum != block2.Number() || got.BlockHash != block2.Hash() || !got.HasBlockHash {
		t.Fatalf("Execution stage = %+v ok=%v err=%v, want block2", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageChainFreezer); err != nil || !ok || got != block2.Number() {
		t.Fatalf("ChainFreezer stage = %d ok=%v err=%v, want block2", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotEventLogBuild); err != nil || !ok || got != block1.Number() {
		t.Fatalf("SnapshotEventLogBuild stage = %d ok=%v err=%v, want block1", got, ok, err)
	}

	mgr, err := statesnapshots.OpenManager(snapshotDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	chainConfig := *params.MainnetChainConfig
	chainConfig.HistoryEnabled = true
	chainConfig.HistoryMode = params.HistoryModeSnap
	bc, err := corepkg.NewBlockChainWithAncient(db, corestate.NewDatabase(rawdb.WrapKeyValueStore(db)), &chainConfig, rawdb.NewFreezerReader(fz))
	if err != nil {
		t.Fatalf("NewBlockChainWithAncient: %v", err)
	}
	defer bc.Close()
	bc.SetStateCodeColdHistory(mgr)
	bc.ChainDB().SetChainIndexReader(mgr)
	bc.ChainDB().SetEventLogReader(mgr)
	backend := corepkg.NewTronBackend(bc, txpool.New())
	backend.SetStateColdHistory(mgr)
	if err := rawdb.DeleteStateDomainChanges(db, block2.Number()); err != nil {
		t.Fatalf("DeleteStateDomainChanges(block2): %v", err)
	}
	if err := rawdb.DeleteStateTxRange(db, block1.Number()); err != nil {
		t.Fatalf("DeleteStateTxRange(block1): %v", err)
	}
	if err := rawdb.DeleteStateTxRange(db, block2.Number()); err != nil {
		t.Fatalf("DeleteStateTxRange(block2): %v", err)
	}
	dynProps := bc.DynProps()
	dynProps.SetLatestSolidifiedBlockNum(int64(block1.Number()))
	dynProps.Flush(db)
	bc.SetDynPropsCacheForTest(dynProps)
	rawdb.WriteLatestPbftBlockNum(db, int64(block1.Number()))

	if got := bc.CurrentBlock(); got == nil || got.Number() != block2.Number() || got.Hash() != block2.Hash() {
		t.Fatalf("current block = %v, want block2 %x", got, block2.Hash())
	}
	gotBlock, err := backend.GetBlockByHash(block1.Hash())
	if err != nil || gotBlock == nil || gotBlock.Hash() != block1.Hash() {
		t.Fatalf("GetBlockByHash(block1) = %v/%v, want %x", gotBlock, err, block1.Hash())
	}
	gotTx, err := backend.GetTransactionByID(txHash)
	if err != nil || gotTx == nil || coretypes.NewTransactionFromPB(gotTx).Hash() != txHash {
		t.Fatalf("GetTransactionByID = %v/%v, want %x", gotTx, err, txHash)
	}
	info, err := backend.GetTransactionInfoByID(txHash)
	if err != nil || info == nil || info.Fee != 777 || uint64(info.BlockNumber) != block1.Number() {
		t.Fatalf("GetTransactionInfoByID = %+v/%v, want fee 777 block1", info, err)
	}
	gotTx, gotBlock, idx, err := backend.GetTransactionByHash(txHash)
	if err != nil || gotTx == nil || gotBlock == nil || gotBlock.Hash() != block1.Hash() || idx != 0 {
		t.Fatalf("GetTransactionByHash = tx:%v block:%v idx:%d err:%v, want tx/block1/0", gotTx, gotBlock, idx, err)
	}
	if got := bc.StateRootAtBlock(block1.Number()); got != stateRoot1 {
		t.Fatalf("StateRootAtBlock(block1) = %x, want %x", got, stateRoot1)
	}
	gotBalance, err := backend.GetBalanceAt(archiveAddr, block1.Number())
	if err != nil || gotBalance != archiveBalance1 {
		t.Fatalf("GetBalanceAt(block1) = %d/%v, want %d", gotBalance, err, archiveBalance1)
	}
	gotBalance, err = backend.GetBalanceAt(archiveAddr, block2.Number())
	if err != nil || gotBalance != archiveBalance2 {
		t.Fatalf("GetBalanceAt(block2) = %d/%v, want %d", gotBalance, err, archiveBalance2)
	}
	gotCode, err := backend.GetCodeAt(archiveAddr, block1.Number())
	if err != nil || !bytes.Equal(gotCode, archiveCode1) {
		t.Fatalf("GetCodeAt(block1) = %x/%v, want %x", gotCode, err, archiveCode1)
	}
	gotStorage, err := backend.GetStorageAtBlock(archiveAddr, archiveSlot, block1.Number())
	if err != nil || gotStorage != archiveStorage1 {
		t.Fatalf("GetStorageAtBlock(block1) = %x/%v, want %x", gotStorage, err, archiveStorage1)
	}
	gotReward, err := backend.GetRewardAt(archiveAddr, block1.Number())
	if err != nil || gotReward.Reward != archiveReward1 {
		t.Fatalf("GetRewardAt(block1) = %+v/%v, want %d", gotReward, err, archiveReward1)
	}
	deletedBalance, err := backend.GetBalanceAt(deletedAddr, block1.Number())
	if err != nil || deletedBalance != deletedBalance1 {
		t.Fatalf("GetBalanceAt(deleted block1) = %d/%v, want %d", deletedBalance, err, deletedBalance1)
	}
	deletedBalance, err = backend.GetBalanceAt(deletedAddr, block2.Number())
	if err != nil || deletedBalance != 0 {
		t.Fatalf("GetBalanceAt(deleted block2) = %d/%v, want 0", deletedBalance, err)
	}
	if deletedAccount, err := backend.GetAccountAt(deletedAddr, block1.Number()); err != nil || deletedAccount == nil || deletedAccount.Balance() != deletedBalance1 {
		t.Fatalf("GetAccountAt(deleted block1) = %+v/%v, want balance %d", deletedAccount, err, deletedBalance1)
	}
	if deletedAccount, err := backend.GetAccountAt(deletedAddr, block2.Number()); err == nil || deletedAccount != nil {
		t.Fatalf("GetAccountAt(deleted block2) = %+v/%v, want nil/error", deletedAccount, err)
	}
	if recreatedCode, err := backend.GetCodeAt(recreatedAddr, block1.Number()); err != nil || !bytes.Equal(recreatedCode, archiveCode1) {
		t.Fatalf("GetCodeAt(recreated block1) = %x/%v, want %x", recreatedCode, err, archiveCode1)
	}
	if recreatedCode, err := backend.GetCodeAt(recreatedAddr, block2.Number()); err != nil || !bytes.Equal(recreatedCode, archiveCode2) {
		t.Fatalf("GetCodeAt(recreated block2) = %x/%v, want %x", recreatedCode, err, archiveCode2)
	}
	if recreatedStorage, err := backend.GetStorageAtBlock(recreatedAddr, recreatedSlotA, block1.Number()); err != nil || recreatedStorage != recreatedOldA {
		t.Fatalf("GetStorageAtBlock(recreated slotA block1) = %x/%v, want %x", recreatedStorage, err, recreatedOldA)
	}
	if recreatedStorage, err := backend.GetStorageAtBlock(recreatedAddr, recreatedSlotB, block1.Number()); err != nil || recreatedStorage != recreatedOldB {
		t.Fatalf("GetStorageAtBlock(recreated slotB block1) = %x/%v, want %x", recreatedStorage, err, recreatedOldB)
	}
	if recreatedStorage, err := backend.GetStorageAtBlock(recreatedAddr, recreatedSlotA, block2.Number()); err != nil || recreatedStorage != recreatedNewA {
		t.Fatalf("GetStorageAtBlock(recreated slotA block2) = %x/%v, want %x", recreatedStorage, err, recreatedNewA)
	}
	if recreatedStorage, err := backend.GetStorageAtBlock(recreatedAddr, recreatedSlotB, block2.Number()); err != nil || recreatedStorage != (common.Hash{}) {
		t.Fatalf("GetStorageAtBlock(recreated slotB block2) = %x/%v, want zero", recreatedStorage, err)
	}
	if recreatedContract, err := backend.GetContractAt(recreatedAddr, block1.Number()); err != nil || recreatedContract == nil || recreatedContract.Name != "snapshot-old-contract" || !bytes.Equal(recreatedContract.Bytecode, archiveCode1) {
		t.Fatalf("GetContractAt(recreated block1) = %+v/%v, want old contract metadata", recreatedContract, err)
	}
	if recreatedContract, err := backend.GetContractAt(recreatedAddr, block2.Number()); err != nil || recreatedContract == nil || recreatedContract.Name != "snapshot-new-contract" || !bytes.Equal(recreatedContract.Bytecode, archiveCode2) {
		t.Fatalf("GetContractAt(recreated block2) = %+v/%v, want new contract metadata", recreatedContract, err)
	}
	delegated, err := backend.GetDelegatedResourceV2(delegationFrom, delegationTo)
	if err != nil {
		t.Fatalf("GetDelegatedResourceV2: %v", err)
	}
	if len(delegated) != 2 {
		t.Fatalf("GetDelegatedResourceV2 len = %d, want 2: %+v", len(delegated), delegated)
	}
	if delegated[0].FrozenBalanceForBandwidth != delegationBandwidth || delegated[0].ExpireTimeForBandwidth != delegationBandwidthExpire {
		t.Fatalf("GetDelegatedResourceV2 bandwidth = %+v, want amount=%d expire=%d", delegated[0], delegationBandwidth, delegationBandwidthExpire)
	}
	if delegated[1].FrozenBalanceForEnergy != delegationEnergy || delegated[1].ExpireTimeForEnergy != delegationEnergyExpire {
		t.Fatalf("GetDelegatedResourceV2 energy = %+v, want amount=%d expire=%d", delegated[1], delegationEnergy, delegationEnergyExpire)
	}
	delegationIndex, err := backend.GetDelegatedResourceAccountIndexV2(delegationFrom)
	if err != nil {
		t.Fatalf("GetDelegatedResourceAccountIndexV2: %v", err)
	}
	if delegationIndex == nil || len(delegationIndex.ToAccounts) != 1 || delegationIndex.ToAccounts[0] != hex.EncodeToString(delegationTo.Bytes()) {
		t.Fatalf("GetDelegatedResourceAccountIndexV2 = %+v, want %x", delegationIndex, delegationTo.Bytes())
	}

	tronMux := http.NewServeMux()
	tronapi.NewAPI(backend).RegisterRoutes(tronMux)
	tronServer := httptest.NewServer(tronMux)
	defer tronServer.Close()

	blockHashHex := hex.EncodeToString(block1.Hash().Bytes())
	txHashHex := hex.EncodeToString(txHash.Bytes())
	for _, prefix := range []string{"/wallet", "/walletsolidity", "/walletpbft"} {
		blockJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getblockbyid", fmt.Sprintf(`{"value":"%s"}`, blockHashHex))
		if got := blockJSON["blockID"]; got == nil || got == "" {
			t.Fatalf("%s/getblockbyid response missing blockID: %v", prefix, blockJSON)
		}
		txJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/gettransactionbyid", fmt.Sprintf(`{"value":"%s"}`, txHashHex))
		if got := txJSON["txID"]; got != txHashHex {
			t.Fatalf("%s/gettransactionbyid txID = %v, want %s: %v", prefix, got, txHashHex, txJSON)
		}
		infoJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/gettransactioninfobyid", fmt.Sprintf(`{"value":"%s"}`, txHashHex))
		if got := asFloat64(infoJSON["fee"]); got != 777 {
			t.Fatalf("%s/gettransactioninfobyid fee = %v, want 777: %v", prefix, infoJSON["fee"], infoJSON)
		}
		if got := asFloat64(infoJSON["blockNumber"]); got != float64(block1.Number()) {
			t.Fatalf("%s/gettransactioninfobyid blockNumber = %v, want %d: %v", prefix, infoJSON["blockNumber"], block1.Number(), infoJSON)
		}
		delegatedJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getdelegatedresourcev2", fmt.Sprintf(`{"fromAddress":"%s","toAddress":"%s"}`, hex.EncodeToString(delegationFrom.Bytes()), hex.EncodeToString(delegationTo.Bytes())))
		delegatedList, ok := delegatedJSON["delegatedResource"].([]any)
		if !ok || len(delegatedList) != 2 {
			t.Fatalf("%s/getdelegatedresourcev2 list = %v, want 2 entries", prefix, delegatedJSON["delegatedResource"])
		}
		delegatedBandwidthJSON, _ := delegatedList[0].(map[string]any)
		if got := asFloat64(delegatedBandwidthJSON["frozen_balance_for_bandwidth"]); got != float64(delegationBandwidth) {
			t.Fatalf("%s/getdelegatedresourcev2 bandwidth = %v, want %d: %v", prefix, delegatedBandwidthJSON["frozen_balance_for_bandwidth"], delegationBandwidth, delegatedJSON)
		}
		delegatedEnergyJSON, _ := delegatedList[1].(map[string]any)
		if got := asFloat64(delegatedEnergyJSON["frozen_balance_for_energy"]); got != float64(delegationEnergy) {
			t.Fatalf("%s/getdelegatedresourcev2 energy = %v, want %d: %v", prefix, delegatedEnergyJSON["frozen_balance_for_energy"], delegationEnergy, delegatedJSON)
		}
		delegationIndexJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getdelegatedresourceaccountindexv2", fmt.Sprintf(`{"value":"%s"}`, hex.EncodeToString(delegationFrom.Bytes())))
		toAccounts, ok := delegationIndexJSON["toAccounts"].([]any)
		if !ok || len(toAccounts) != 1 || toAccounts[0] != hex.EncodeToString(delegationTo.Bytes()) {
			t.Fatalf("%s/getdelegatedresourceaccountindexv2 = %v, want %x", prefix, delegationIndexJSON, delegationTo.Bytes())
		}
	}
	for _, prefix := range []string{"/walletsolidity", "/walletpbft"} {
		blockNumBody := fmt.Sprintf(`{"num":%d}`, block1.Number())
		blockJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getblockbynum", blockNumBody)
		if got := blockJSON["blockID"]; got == nil || got == "" {
			t.Fatalf("%s/getblockbynum response missing blockID: %v", prefix, blockJSON)
		}
		infosJSON := postSnapshotTestJSONArray(t, tronServer.URL+prefix+"/gettransactioninfobyblocknum", blockNumBody)
		if len(infosJSON) != 1 {
			t.Fatalf("%s/gettransactioninfobyblocknum len = %d, want 1: %v", prefix, len(infosJSON), infosJSON)
		}
		if got := asFloat64(infosJSON[0]["fee"]); got != 777 {
			t.Fatalf("%s/gettransactioninfobyblocknum fee = %v, want 777: %v", prefix, infosJSON[0]["fee"], infosJSON)
		}
		if got := asFloat64(infosJSON[0]["blockNumber"]); got != float64(block1.Number()) {
			t.Fatalf("%s/gettransactioninfobyblocknum blockNumber = %v, want %d: %v", prefix, infosJSON[0]["blockNumber"], block1.Number(), infosJSON)
		}
		accountJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getaccount", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(archiveAddr.Bytes())))
		if got := asFloat64(accountJSON["balance"]); got != float64(archiveBalance1) {
			t.Fatalf("%s/getaccount balance = %v, want %d: %v", prefix, accountJSON["balance"], archiveBalance1, accountJSON)
		}
		resourceJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getaccountresource", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(archiveAddr.Bytes())))
		if _, ok := resourceJSON["freeNetUsed"]; !ok {
			t.Fatalf("%s/getaccountresource response missing freeNetUsed: %v", prefix, resourceJSON)
		}
		rewardJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getreward", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(archiveAddr.Bytes())))
		if got := asFloat64(rewardJSON["reward"]); got != float64(archiveReward1) {
			t.Fatalf("%s/getreward reward = %v, want %d: %v", prefix, rewardJSON["reward"], archiveReward1, rewardJSON)
		}
		deletedAccountJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getaccount", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(deletedAddr.Bytes())))
		if got := asFloat64(deletedAccountJSON["balance"]); got != float64(deletedBalance1) {
			t.Fatalf("%s/getaccount deleted-account balance = %v, want %d: %v", prefix, deletedAccountJSON["balance"], deletedBalance1, deletedAccountJSON)
		}
		recreatedAccountJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getaccount", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(recreatedAddr.Bytes())))
		if got := asFloat64(recreatedAccountJSON["balance"]); got != float64(recreatedBalance1) {
			t.Fatalf("%s/getaccount recreated-account balance = %v, want %d: %v", prefix, recreatedAccountJSON["balance"], recreatedBalance1, recreatedAccountJSON)
		}
		recreatedContractJSON := postSnapshotTestJSON(t, tronServer.URL+prefix+"/getcontract", fmt.Sprintf(`{"value":"%s"}`, hex.EncodeToString(recreatedAddr.Bytes())))
		if got := recreatedContractJSON["name"]; got != "snapshot-old-contract" {
			t.Fatalf("%s/getcontract recreated-contract name = %v, want snapshot-old-contract: %v", prefix, got, recreatedContractJSON)
		}
		if got := recreatedContractJSON["bytecode"]; got != hex.EncodeToString(archiveCode1) {
			t.Fatalf("%s/getcontract recreated-contract bytecode = %v, want %x: %v", prefix, got, archiveCode1, recreatedContractJSON)
		}
	}
	deletedHeadAccountJSON := postSnapshotTestJSON(t, tronServer.URL+"/wallet/getaccount", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(deletedAddr.Bytes())))
	if len(deletedHeadAccountJSON) != 0 {
		t.Fatalf("/wallet/getaccount deleted head account = %v, want empty object", deletedHeadAccountJSON)
	}
	recreatedHeadAccountJSON := postSnapshotTestJSON(t, tronServer.URL+"/wallet/getaccount", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(recreatedAddr.Bytes())))
	if got := asFloat64(recreatedHeadAccountJSON["balance"]); got != float64(recreatedBalance2) {
		t.Fatalf("/wallet/getaccount recreated head balance = %v, want %d: %v", recreatedHeadAccountJSON["balance"], recreatedBalance2, recreatedHeadAccountJSON)
	}
	recreatedHeadContractJSON := postSnapshotTestJSON(t, tronServer.URL+"/wallet/getcontract", fmt.Sprintf(`{"value":"%s"}`, hex.EncodeToString(recreatedAddr.Bytes())))
	if got := recreatedHeadContractJSON["name"]; got != "snapshot-new-contract" {
		t.Fatalf("/wallet/getcontract recreated head name = %v, want snapshot-new-contract: %v", got, recreatedHeadContractJSON)
	}
	if got := recreatedHeadContractJSON["bytecode"]; got != hex.EncodeToString(archiveCode2) {
		t.Fatalf("/wallet/getcontract recreated head bytecode = %v, want %x: %v", got, archiveCode2, recreatedHeadContractJSON)
	}
	tronLifecycleServer := tronapi.NewServer(backend, 0)
	if err := tronLifecycleServer.Start(); err != nil {
		t.Fatalf("start TRON API lifecycle server: %v", err)
	}
	defer tronLifecycleServer.Stop()
	tronLifecycleURL := snapshotTestServerURL(t, tronLifecycleServer.ListenAddr())
	lifecycleAccountJSON := postSnapshotTestJSON(t, tronLifecycleURL+"/walletsolidity/getaccount", fmt.Sprintf(`{"address":"%s"}`, hex.EncodeToString(recreatedAddr.Bytes())))
	if got := asFloat64(lifecycleAccountJSON["balance"]); got != float64(recreatedBalance1) {
		t.Fatalf("lifecycle /walletsolidity/getaccount recreated balance = %v, want %d: %v", lifecycleAccountJSON["balance"], recreatedBalance1, lifecycleAccountJSON)
	}
	lifecycleContractJSON := postSnapshotTestJSON(t, tronLifecycleURL+"/walletsolidity/getcontract", fmt.Sprintf(`{"value":"%s"}`, hex.EncodeToString(recreatedAddr.Bytes())))
	if got := lifecycleContractJSON["name"]; got != "snapshot-old-contract" {
		t.Fatalf("lifecycle /walletsolidity/getcontract recreated name = %v, want snapshot-old-contract: %v", got, lifecycleContractJSON)
	}

	rpcServer := httptest.NewServer(jsonrpcapi.NewAPI(backend))
	defer rpcServer.Close()
	blockRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBlockByHash", []any{"0x" + blockHashHex, false})
	blockRPCResult, ok := blockRPC["result"].(map[string]any)
	if !ok || blockRPCResult["hash"] != "0x"+blockHashHex {
		t.Fatalf("eth_getBlockByHash result = %v, want block1 hash", blockRPC["result"])
	}
	blockByNumberRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBlockByNumber", []any{"0x1", true})
	blockByNumber, ok := blockByNumberRPC["result"].(map[string]any)
	if !ok || blockByNumber["hash"] != "0x"+blockHashHex || blockByNumber["number"] != "0x1" {
		t.Fatalf("eth_getBlockByNumber result = %v, want block1", blockByNumberRPC["result"])
	}
	blockTxs, ok := blockByNumber["transactions"].([]any)
	if !ok || len(blockTxs) != 1 {
		t.Fatalf("eth_getBlockByNumber transactions = %v, want one full tx", blockByNumber["transactions"])
	}
	blockTx, ok := blockTxs[0].(map[string]any)
	if !ok || blockTx["hash"] != "0x"+txHashHex || blockTx["blockHash"] != "0x"+blockHashHex || blockTx["blockNumber"] != "0x1" {
		t.Fatalf("eth_getBlockByNumber tx = %v, want tx/block1 hashes", blockTxs[0])
	}
	blockHashesOnlyRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBlockByNumber", []any{"0x1", false})
	blockHashesOnly, ok := blockHashesOnlyRPC["result"].(map[string]any)
	if !ok || blockHashesOnly["hash"] != "0x"+blockHashHex || blockHashesOnly["number"] != "0x1" {
		t.Fatalf("eth_getBlockByNumber hashes-only result = %v, want block1", blockHashesOnlyRPC["result"])
	}
	blockTxHashes, ok := blockHashesOnly["transactions"].([]any)
	if !ok || len(blockTxHashes) != 1 || blockTxHashes[0] != "0x"+txHashHex {
		t.Fatalf("eth_getBlockByNumber hashes-only transactions = %v, want tx hash", blockHashesOnly["transactions"])
	}
	txRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getTransactionByHash", []any{"0x" + txHashHex})
	txResult, ok := txRPC["result"].(map[string]any)
	if !ok || txResult["hash"] != "0x"+txHashHex || txResult["blockHash"] != "0x"+blockHashHex || txResult["blockNumber"] != "0x1" {
		t.Fatalf("eth_getTransactionByHash result = %v, want tx/block1 hashes", txRPC["result"])
	}
	receiptRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getTransactionReceipt", []any{"0x" + txHashHex})
	receipt, ok := receiptRPC["result"].(map[string]any)
	if !ok || receipt["transactionHash"] != "0x"+txHashHex || receipt["blockHash"] != "0x"+blockHashHex {
		t.Fatalf("eth_getTransactionReceipt result = %v, want tx/block1 hashes", receiptRPC["result"])
	}
	balanceRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBalance", []any{"0x" + hex.EncodeToString(archiveAddr.Bytes()), "0x1"})
	if got := balanceRPC["result"]; got != snapshotTestSunToWeiHex(archiveBalance1) {
		t.Fatalf("eth_getBalance archive result = %v, want %s", got, snapshotTestSunToWeiHex(archiveBalance1))
	}
	codeRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getCode", []any{"0x" + hex.EncodeToString(archiveAddr.Bytes()), "0x1"})
	if got := codeRPC["result"]; got != "0x"+hex.EncodeToString(archiveCode1) {
		t.Fatalf("eth_getCode archive result = %v, want 0x%s", got, hex.EncodeToString(archiveCode1))
	}
	storageRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getStorageAt", []any{"0x" + hex.EncodeToString(archiveAddr.Bytes()), "0x" + hex.EncodeToString(archiveSlot.Bytes()), "0x1"})
	if got := storageRPC["result"]; got != "0x"+hex.EncodeToString(archiveStorage1.Bytes()) {
		t.Fatalf("eth_getStorageAt archive result = %v, want 0x%s", got, hex.EncodeToString(archiveStorage1.Bytes()))
	}
	logsRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getLogs", []any{map[string]any{
		"fromBlock": "0x1",
		"toBlock":   "0x1",
		"address":   "0x" + hex.EncodeToString(logAddress[len(logAddress)-common.AccountIDLength:]),
		"topics":    []any{"0x" + hex.EncodeToString(logTopic.Bytes())},
	}})
	logsResult, ok := logsRPC["result"].([]any)
	if !ok || len(logsResult) != 1 {
		t.Fatalf("eth_getLogs restored cold result = %v, want one log", logsRPC["result"])
	}
	logObj, ok := logsResult[0].(map[string]any)
	if !ok {
		t.Fatalf("eth_getLogs restored cold log = %T %v, want object", logsResult[0], logsResult[0])
	}
	if logObj["data"] != "0x5c5d" ||
		logObj["blockHash"] != "0x"+blockHashHex ||
		logObj["transactionHash"] != "0x"+txHashHex {
		t.Fatalf("eth_getLogs restored cold log = %v, want block1 tx log", logObj)
	}
	wantLogAddress := "0x" + hex.EncodeToString(logAddress[len(logAddress)-common.AccountIDLength:])
	if logObj["address"] != wantLogAddress {
		t.Fatalf("eth_getLogs restored cold address = %v, want %s", logObj["address"], wantLogAddress)
	}
	logsByHashRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getLogs", []any{map[string]any{
		"blockHash": "0x" + blockHashHex,
		"address":   "0x" + hex.EncodeToString(logAddress[len(logAddress)-common.AccountIDLength:]),
		"topics":    []any{"0x" + hex.EncodeToString(logTopic.Bytes())},
	}})
	logsByHash, ok := logsByHashRPC["result"].([]any)
	if !ok || len(logsByHash) != 1 {
		t.Fatalf("eth_getLogs restored cold blockHash result = %v, want one log", logsByHashRPC["result"])
	}
	logByHash, ok := logsByHash[0].(map[string]any)
	if !ok {
		t.Fatalf("eth_getLogs restored cold blockHash log = %T %v, want object", logsByHash[0], logsByHash[0])
	}
	if logByHash["data"] != "0x5c5d" ||
		logByHash["blockHash"] != "0x"+blockHashHex ||
		logByHash["transactionHash"] != "0x"+txHashHex ||
		logByHash["address"] != wantLogAddress {
		t.Fatalf("eth_getLogs restored cold blockHash log = %v, want block1 tx log", logByHash)
	}
	deletedBalanceRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBalance", []any{"0x" + hex.EncodeToString(deletedAddr.Bytes()), "0x1"})
	if got := deletedBalanceRPC["result"]; got != snapshotTestSunToWeiHex(deletedBalance1) {
		t.Fatalf("eth_getBalance deleted-account block1 result = %v, want %s", got, snapshotTestSunToWeiHex(deletedBalance1))
	}
	deletedHeadBalanceRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBalance", []any{"0x" + hex.EncodeToString(deletedAddr.Bytes()), "0x2"})
	if got := deletedHeadBalanceRPC["result"]; got != snapshotTestSunToWeiHex(0) {
		t.Fatalf("eth_getBalance deleted-account block2 result = %v, want %s", got, snapshotTestSunToWeiHex(0))
	}
	recreatedBalanceRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBalance", []any{"0x" + hex.EncodeToString(recreatedAddr.Bytes()), "0x1"})
	if got := recreatedBalanceRPC["result"]; got != snapshotTestSunToWeiHex(recreatedBalance1) {
		t.Fatalf("eth_getBalance recreated-account block1 result = %v, want %s", got, snapshotTestSunToWeiHex(recreatedBalance1))
	}
	recreatedHeadBalanceRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getBalance", []any{"0x" + hex.EncodeToString(recreatedAddr.Bytes()), "0x2"})
	if got := recreatedHeadBalanceRPC["result"]; got != snapshotTestSunToWeiHex(recreatedBalance2) {
		t.Fatalf("eth_getBalance recreated-account block2 result = %v, want %s", got, snapshotTestSunToWeiHex(recreatedBalance2))
	}
	recreatedOldCodeRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getCode", []any{"0x" + hex.EncodeToString(recreatedAddr.Bytes()), "0x1"})
	if got := recreatedOldCodeRPC["result"]; got != "0x"+hex.EncodeToString(archiveCode1) {
		t.Fatalf("eth_getCode recreated block1 result = %v, want 0x%s", got, hex.EncodeToString(archiveCode1))
	}
	recreatedNewCodeRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getCode", []any{"0x" + hex.EncodeToString(recreatedAddr.Bytes()), "0x2"})
	if got := recreatedNewCodeRPC["result"]; got != "0x"+hex.EncodeToString(archiveCode2) {
		t.Fatalf("eth_getCode recreated block2 result = %v, want 0x%s", got, hex.EncodeToString(archiveCode2))
	}
	recreatedOldSlotRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getStorageAt", []any{"0x" + hex.EncodeToString(recreatedAddr.Bytes()), "0x" + hex.EncodeToString(recreatedSlotB.Bytes()), "0x1"})
	if got := recreatedOldSlotRPC["result"]; got != "0x"+hex.EncodeToString(recreatedOldB.Bytes()) {
		t.Fatalf("eth_getStorageAt recreated old slotB block1 result = %v, want 0x%s", got, hex.EncodeToString(recreatedOldB.Bytes()))
	}
	recreatedNewSlotRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getStorageAt", []any{"0x" + hex.EncodeToString(recreatedAddr.Bytes()), "0x" + hex.EncodeToString(recreatedSlotA.Bytes()), "0x2"})
	if got := recreatedNewSlotRPC["result"]; got != "0x"+hex.EncodeToString(recreatedNewA.Bytes()) {
		t.Fatalf("eth_getStorageAt recreated new slotA block2 result = %v, want 0x%s", got, hex.EncodeToString(recreatedNewA.Bytes()))
	}
	recreatedLeakedSlotRPC := postSnapshotTestRPC(t, rpcServer.URL, "eth_getStorageAt", []any{"0x" + hex.EncodeToString(recreatedAddr.Bytes()), "0x" + hex.EncodeToString(recreatedSlotB.Bytes()), "0x2"})
	if got := recreatedLeakedSlotRPC["result"]; got != "0x"+hex.EncodeToString(common.Hash{}.Bytes()) {
		t.Fatalf("eth_getStorageAt recreated slotB block2 result = %v, want zero", got)
	}
	rpcLifecycleServer := jsonrpcapi.NewServer(backend, 0)
	if err := rpcLifecycleServer.Start(); err != nil {
		t.Fatalf("start JSON-RPC lifecycle server: %v", err)
	}
	defer rpcLifecycleServer.Stop()
	rpcLifecycleURL := snapshotTestServerURL(t, rpcLifecycleServer.ListenAddr())
	lifecycleBalanceRPC := postSnapshotTestRPC(t, rpcLifecycleURL, "eth_getBalance", []any{"0x" + hex.EncodeToString(archiveAddr.Bytes()), "0x1"})
	if got := lifecycleBalanceRPC["result"]; got != snapshotTestSunToWeiHex(archiveBalance1) {
		t.Fatalf("lifecycle eth_getBalance archive result = %v, want %s", got, snapshotTestSunToWeiHex(archiveBalance1))
	}
	lifecycleTxRPC := postSnapshotTestRPC(t, rpcLifecycleURL, "eth_getTransactionByHash", []any{"0x" + txHashHex})
	lifecycleTx, ok := lifecycleTxRPC["result"].(map[string]any)
	if !ok || lifecycleTx["hash"] != "0x"+txHashHex || lifecycleTx["blockHash"] != "0x"+blockHashHex || lifecycleTx["blockNumber"] != "0x1" {
		t.Fatalf("lifecycle eth_getTransactionByHash result = %v, want tx/block1 hashes", lifecycleTxRPC["result"])
	}
	lifecycleReceiptRPC := postSnapshotTestRPC(t, rpcLifecycleURL, "eth_getTransactionReceipt", []any{"0x" + txHashHex})
	lifecycleReceipt, ok := lifecycleReceiptRPC["result"].(map[string]any)
	if !ok || lifecycleReceipt["transactionHash"] != "0x"+txHashHex || lifecycleReceipt["blockHash"] != "0x"+blockHashHex {
		t.Fatalf("lifecycle eth_getTransactionReceipt result = %v, want tx/block1 hashes", lifecycleReceiptRPC["result"])
	}
}

func makeSnapshotRestoreTestContext(t *testing.T, argv []string) *cli.Context {
	t.Helper()
	restoreFlags := restoreSnapshotTestCLIFlagState()
	defer restoreFlags()
	app := cli.NewApp()
	app.Flags = []cli.Flag{
		dataDirFlag,
		testnetFlag,
		genesisFileFlag,
		devFlag,
		witnessKeyFlag,
		devFullFeaturesFlag,
		devMaintenanceIntervalFlag,
		historyStoreFlag,
		dbCacheFlag,
		dbHandlesFlag,
		dbMemtableFlag,
		dbL0CompactionFlag,
		dbL0StopFlag,
		snapshotBootstrapFlag,
		snapshotDirFlag,
		snapshotURLFlag,
		snapshotResetFlag,
		snapshotFetchConcurrencyFlag,
		snapshotFetchModeFlag,
		snapshotFetchWindowFlag,
		snapshotTrustedCatalogKeyFlag,
		snapshotTrustedCatalogKeyFileFlag,
		snapshotForkConfigHashFlag,
		snapshotCatalogSigningKeyFlag,
		snapshotCatalogSigningKeyFileFlag,
		snapshotCatalogSigningKeyFileRuntimeFlag,
		snapshotFromBlockFlag,
		snapshotToBlockFlag,
		snapshotFromColdFlag,
		snapshotETLTempDirFlag,
		snapshotETLBufferMiBFlag,
		snapshotETLBatchMiBFlag,
		snapshotEventLogSampleSegmentsFlag,
		snapshotEventLogVersionFlag,
	}
	set := flag.NewFlagSet("snapshot-restore-test", flag.ContinueOnError)
	for _, f := range app.Flags {
		if err := f.Apply(set); err != nil {
			t.Fatalf("apply flag: %v", err)
		}
	}
	if err := set.Parse(argv); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	return cli.NewContext(app, set, nil)
}

func TestSnapshotEventLogBuildVersionDefaultsToV5AndAllowsRollback(t *testing.T) {
	version, err := snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, nil))
	if err != nil || version != statesnapshots.EventLogSegmentV6Version {
		t.Fatalf("default event-log version = %d/%v, want V6", version, err)
	}
	version, err = snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, []string{"--snapshot.event-log.version", "5"}))
	if err != nil || version != statesnapshots.EventLogSegmentV5Version {
		t.Fatalf("rollback event-log version = %d/%v, want V5", version, err)
	}
	version, err = snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, []string{"--snapshot.event-log.version", "4"}))
	if err != nil || version != statesnapshots.EventLogSegmentV4Version {
		t.Fatalf("rollback event-log version = %d/%v, want V4", version, err)
	}
	version, err = snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, []string{"--snapshot.event-log.version", "2"}))
	if err != nil || version != statesnapshots.EventLogSegmentVersion {
		t.Fatalf("rollback event-log version = %d/%v, want V2", version, err)
	}
	if _, err := snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, []string{"--snapshot.event-log.version", "99"})); err == nil {
		t.Fatal("unsupported event-log version was accepted")
	}
}

func TestSnapshotCompactEventLogsCmd(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	dir := filepath.Join(root, "snapshot")
	seedCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", dir,
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	db, err := openPebbleDB(seedCtx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	defer db.Close()
	chainDB := rawdb.NewChainDB(db, nil)
	addr := []byte{0x41, 0x77, 0x78, 0x79, 0x7a}
	topic := common.Hash{0x11}
	for _, height := range []uint64{1, 2} {
		blk, txHash, _ := snapshotCmdBlockWithTx(t, height)
		if err := rawdb.WriteBlock(db, blk); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(db, height, []*corepb.TransactionInfo{{
			Id: txHash[:], BlockNumber: int64(height),
			Log: []*corepb.TransactionInfo_Log{{Address: addr, Topics: [][]byte{topic[:]}, Data: []byte{byte(height)}}},
		}}); err != nil {
			t.Fatal(err)
		}
	}

	// Seed two legacy V4+V2 pairs.
	res1, err := statesnapshots.NewAggregator(dir).BuildEventLogsWithBuildOptions(chainDB, 1, 1, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV4Version})
	if err != nil {
		t.Fatal(err)
	}
	res2, err := statesnapshots.NewAggregator(dir).BuildEventLogsWithBuildOptions(chainDB, 2, 2, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV4Version})
	if err != nil {
		t.Fatal(err)
	}
	if len(res1.Segments) != 2 || len(res2.Segments) != 2 {
		t.Fatalf("unexpected seed segments: %d / %d", len(res1.Segments), len(res2.Segments))
	}

	makeCtx := func(args []string) *cli.Context {
		app := cli.NewApp()
		app.Flags = []cli.Flag{
			dataDirFlag,
			snapshotDirFlag,
			snapshotEventLogCompactTargetBlocksFlag,
			snapshotEventLogCompactMaxSourcesFlag,
			snapshotEventLogCompactMaxSourceMiBFlag,
			snapshotEventLogCompactMaxPassesFlag,
			snapshotEventLogCompactDryRunFlag,
			snapshotEventLogCompactRetainFlag,
			snapshotHistoryMigrateJSONFlag,
		}
		set := flag.NewFlagSet("compact-event-logs-test", flag.ContinueOnError)
		for _, f := range app.Flags {
			if err := f.Apply(set); err != nil {
				t.Fatalf("apply flag: %v", err)
			}
		}
		if err := set.Parse(args); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		return cli.NewContext(app, set, nil)
	}

	if err := snapshotCompactEventLogsCmd(makeCtx([]string{"--snapshot.dir", dir, "--dry-run", "--json"})); err != nil {
		t.Fatalf("dry-run compact-event-logs: %v", err)
	}
	if err := snapshotCompactEventLogsCmd(makeCtx([]string{"--snapshot.dir", dir, "--json"})); err != nil {
		t.Fatalf("compact-event-logs: %v", err)
	}
	manifest, err := statesnapshots.LoadProductionManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Retired) != 0 {
		t.Fatalf("manifest still has retired refs: %+v", manifest.Retired)
	}
	var eventCount, indexCount int
	for _, ref := range manifest.Segments {
		if ref.Kind == statesnapshots.SegmentEventLog {
			eventCount++
			if ref.FromTxNum != 1 || ref.ToTxNum != 2 {
				t.Fatalf("unexpected merged event ref [%d,%d]", ref.FromTxNum, ref.ToTxNum)
			}
		} else if ref.Kind == statesnapshots.SegmentEventLogIndex {
			indexCount++
		}
	}
	if eventCount != 1 || indexCount != 1 {
		t.Fatalf("event=%d index=%d, want 1/1", eventCount, indexCount)
	}
	verCache := statesnapshots.NewChainFreezerVerificationCache(dir)
	if err := verCache.LoadError(); err != nil {
		t.Fatalf("reload verification cache after compact-event-logs: %v", err)
	}
	if stats := verCache.Stats(); stats.EventEntries != 1 {
		t.Fatalf("verification cache EventEntries = %d, want 1", stats.EventEntries)
	}
	mgr, err := statesnapshots.OpenManagerWithChainVerificationCache(dir, verCache)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	if covered, err := mgr.IterateCoveredEventLogs(1, 2, statesnapshots.EventLogFilter{}, func(statesnapshots.EventLog) (bool, error) { return true, nil }); err != nil || !covered {
		t.Fatalf("IterateCoveredEventLogs after CLI compaction: covered=%v err=%v", covered, err)
	}
	if stats := verCache.Stats(); stats.EventFullVerified != 0 || stats.EventPersistentHits == 0 {
		t.Fatalf("CLI compaction did not produce persistent hit: stats=%+v", stats)
	}
}

func TestSnapshotETLOptions(t *testing.T) {
	tempDir := t.TempDir()
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--snapshot.etl.tempdir", tempDir,
		"--snapshot.etl.buffer", "12",
		"--snapshot.etl.batch", "3",
	})
	opts, err := snapshotETLOptions(ctx)
	if err != nil {
		t.Fatalf("snapshotETLOptions: %v", err)
	}
	if opts.TempDir != tempDir || opts.BufferLimit != 12*1024*1024 || opts.BatchSize != 3*1024*1024 {
		t.Fatalf("snapshot ETL options = %+v", opts)
	}
}

func TestSnapshotETLOptionsDefaultsAndOverflow(t *testing.T) {
	opts, err := snapshotETLOptions(makeSnapshotRestoreTestContext(t, nil))
	if err != nil {
		t.Fatalf("default snapshotETLOptions: %v", err)
	}
	if opts.TempDir != "" || opts.BufferLimit != 0 || opts.BatchSize != 0 {
		t.Fatalf("default snapshot ETL options = %+v, want zero values", opts)
	}
	if _, err := snapshotETLOptions(makeSnapshotRestoreTestContext(t, []string{"--snapshot.etl.buffer", "18446744073709551615"})); err == nil {
		t.Fatal("snapshotETLOptions accepted overflowing buffer")
	}
}

func TestApplyRuntimeSnapshotETLDefaultsRaisesOnlyUnsetBuffer(t *testing.T) {
	defaults := applyRuntimeSnapshotETLDefaults(statesnapshots.RestoreETLOptions{})
	if defaults.BufferLimit != runtimeSnapshotETLBuffer {
		t.Fatalf("runtime snapshot ETL buffer = %d, want %d", defaults.BufferLimit, runtimeSnapshotETLBuffer)
	}
	explicit := applyRuntimeSnapshotETLDefaults(statesnapshots.RestoreETLOptions{BufferLimit: 12 << 20, BatchSize: 3 << 20})
	if explicit.BufferLimit != 12<<20 || explicit.BatchSize != 3<<20 {
		t.Fatalf("explicit runtime snapshot ETL options changed: %+v", explicit)
	}
}

func TestSnapshotETLEnvironmentAliases(t *testing.T) {
	tempDir := t.TempDir()
	t.Setenv("GTRON_SNAPSHOT_ETL_TEMPDIR", tempDir)
	t.Setenv("GTRON_SNAPSHOT_ETL_BUFFER", "9")
	t.Setenv("GTRON_SNAPSHOT_ETL_BATCH", "2")
	app := cli.NewApp()
	app.Flags = []cli.Flag{snapshotETLTempDirFlag, snapshotETLBufferMiBFlag, snapshotETLBatchMiBFlag}
	var got statesnapshots.RestoreETLOptions
	app.Action = func(ctx *cli.Context) error {
		var err error
		got, err = snapshotETLOptions(ctx)
		return err
	}
	if err := app.Run([]string{"gtron"}); err != nil {
		t.Fatalf("run snapshot ETL environment aliases: %v", err)
	}
	if got.TempDir != tempDir || got.BufferLimit != 9*1024*1024 || got.BatchSize != 2*1024*1024 {
		t.Fatalf("snapshot ETL environment options = %+v", got)
	}
}

func TestGtronRejectsOverflowingRuntimeSnapshotETLBeforeStartup(t *testing.T) {
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", t.TempDir(),
		"--snapshot.etl.buffer", "18446744073709551615",
	})
	if err := gtron(ctx); err == nil || !strings.Contains(err.Error(), "snapshot.etl.buffer") {
		t.Fatalf("gtron overflowing runtime snapshot ETL error = %v, want snapshot.etl.buffer overflow", err)
	}
}

func TestInitCmdUsesConfiguredSnapshotDir(t *testing.T) {
	dataDir := t.TempDir()
	configuredDir := filepath.Join(t.TempDir(), "cold-snapshots")
	defaultDir := stateSnapshotsDir(dataDir)
	if err := os.MkdirAll(defaultDir, 0o755); err != nil {
		t.Fatalf("mkdir default snapshot directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(defaultDir, statesnapshots.ManifestFile), []byte("not json"), 0o644); err != nil {
		t.Fatalf("write invalid default manifest: %v", err)
	}
	ctx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", configuredDir,
	})

	if err := initCmd(ctx); err != nil {
		t.Fatalf("initCmd: %v", err)
	}
	if _, err := statesnapshots.OpenManager(defaultDir); err == nil {
		t.Fatal("default snapshot manager accepted invalid manifest")
	}
}

func restoreSnapshotTestCLIFlagState() func() {
	snapshotURLValue, snapshotURLHasBeenSet := snapshotURLFlag.Value, snapshotURLFlag.HasBeenSet
	snapshotTrustedCatalogKeyHasBeenSet := snapshotTrustedCatalogKeyFlag.HasBeenSet
	snapshotTrustedCatalogKeyFileValue, snapshotTrustedCatalogKeyFileHasBeenSet := snapshotTrustedCatalogKeyFileFlag.Value, snapshotTrustedCatalogKeyFileFlag.HasBeenSet
	snapshotForkConfigHashValue, snapshotForkConfigHashHasBeenSet := snapshotForkConfigHashFlag.Value, snapshotForkConfigHashFlag.HasBeenSet
	snapshotCatalogSigningKeyValue, snapshotCatalogSigningKeyHasBeenSet := snapshotCatalogSigningKeyFlag.Value, snapshotCatalogSigningKeyFlag.HasBeenSet
	snapshotCatalogSigningKeyFileValue, snapshotCatalogSigningKeyFileHasBeenSet := snapshotCatalogSigningKeyFileFlag.Value, snapshotCatalogSigningKeyFileFlag.HasBeenSet
	snapshotCatalogSigningKeyFileRuntimeValue, snapshotCatalogSigningKeyFileRuntimeHasBeenSet := snapshotCatalogSigningKeyFileRuntimeFlag.Value, snapshotCatalogSigningKeyFileRuntimeFlag.HasBeenSet
	snapshotEventLogVersionValue, snapshotEventLogVersionHasBeenSet := snapshotEventLogVersionFlag.Value, snapshotEventLogVersionFlag.HasBeenSet
	return func() {
		snapshotURLFlag.Value, snapshotURLFlag.HasBeenSet = snapshotURLValue, snapshotURLHasBeenSet
		snapshotTrustedCatalogKeyFlag.HasBeenSet = snapshotTrustedCatalogKeyHasBeenSet
		snapshotTrustedCatalogKeyFileFlag.Value, snapshotTrustedCatalogKeyFileFlag.HasBeenSet = snapshotTrustedCatalogKeyFileValue, snapshotTrustedCatalogKeyFileHasBeenSet
		snapshotForkConfigHashFlag.Value, snapshotForkConfigHashFlag.HasBeenSet = snapshotForkConfigHashValue, snapshotForkConfigHashHasBeenSet
		snapshotCatalogSigningKeyFlag.Value, snapshotCatalogSigningKeyFlag.HasBeenSet = snapshotCatalogSigningKeyValue, snapshotCatalogSigningKeyHasBeenSet
		snapshotCatalogSigningKeyFileFlag.Value, snapshotCatalogSigningKeyFileFlag.HasBeenSet = snapshotCatalogSigningKeyFileValue, snapshotCatalogSigningKeyFileHasBeenSet
		snapshotCatalogSigningKeyFileRuntimeFlag.Value, snapshotCatalogSigningKeyFileRuntimeFlag.HasBeenSet = snapshotCatalogSigningKeyFileRuntimeValue, snapshotCatalogSigningKeyFileRuntimeHasBeenSet
		snapshotEventLogVersionFlag.Value, snapshotEventLogVersionFlag.HasBeenSet = snapshotEventLogVersionValue, snapshotEventLogVersionHasBeenSet
	}
}

func makeSnapshotRestoreTestContextWithEnv(t *testing.T, argv []string, env map[string]*string) *cli.Context {
	t.Helper()
	restore := setSnapshotTestEnv(t, env)
	defer restore()
	return makeSnapshotRestoreTestContext(t, argv)
}

func snapshotTestEnvValue(value string) *string {
	return &value
}

func setSnapshotTestEnv(t *testing.T, env map[string]*string) func() {
	t.Helper()
	saved := make(map[string]*string, len(env))
	for key, value := range env {
		if old, ok := os.LookupEnv(key); ok {
			saved[key] = snapshotTestEnvValue(old)
		} else {
			saved[key] = nil
		}
		if value == nil {
			if err := os.Unsetenv(key); err != nil {
				t.Fatalf("unset env %s: %v", key, err)
			}
			continue
		}
		if err := os.Setenv(key, *value); err != nil {
			t.Fatalf("set env %s: %v", key, err)
		}
	}
	return func() {
		for key, value := range saved {
			var err error
			if value == nil {
				err = os.Unsetenv(key)
			} else {
				err = os.Setenv(key, *value)
			}
			if err != nil {
				t.Fatalf("restore env %s: %v", key, err)
			}
		}
	}
}

func postSnapshotTestJSON(t *testing.T, url, body string) map[string]any {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status = %d, want 200", url, resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return out
}

func postSnapshotTestJSONArray(t *testing.T, url, body string) []map[string]any {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status = %d, want 200", url, resp.StatusCode)
	}
	var out []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return out
}

func postSnapshotTestRPC(t *testing.T, url, method string, params any) map[string]any {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
		"id":      1,
	})
	if err != nil {
		t.Fatalf("marshal rpc body: %v", err)
	}
	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST rpc %s: %v", method, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST rpc %s status = %d, want 200", method, resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode rpc %s: %v", method, err)
	}
	if errValue, ok := out["error"]; ok {
		t.Fatalf("rpc %s error: %v", method, errValue)
	}
	return out
}

func asFloat64(v any) float64 {
	got, _ := v.(float64)
	return got
}

func snapshotCmdAccountEnvelope(t *testing.T, addr common.Address, balance int64, accountType corepb.AccountType, codeHash common.Hash, allowance ...int64) []byte {
	t.Helper()
	return snapshotCmdAccountEnvelopeWithGeneration(t, addr, balance, accountType, codeHash, 0, allowance...)
}

func snapshotCmdAccountEnvelopeWithGeneration(t *testing.T, addr common.Address, balance int64, accountType corepb.AccountType, codeHash common.Hash, generation uint64, allowance ...int64) []byte {
	t.Helper()
	if len(allowance) > 1 {
		t.Fatalf("snapshotCmdAccountEnvelope: expected at most one allowance, got %d", len(allowance))
	}
	account := coretypes.NewAccount(addr, accountType)
	account.SetBalance(balance)
	if len(allowance) == 1 {
		account.SetAllowance(allowance[0])
	}
	accountRaw, err := account.MarshalStorageCoreV4()
	if err != nil {
		t.Fatalf("marshal account: %v", err)
	}
	envelope := &corestate.StateAccountV2{
		Version:             corestate.StateAccountVersion,
		AccountProto:        accountRaw,
		AccountKVRoot:       corestate.EmptyKVRoot,
		AccountKVGeneration: generation,
		CodeHash:            codeHash,
	}
	raw, err := envelope.Encode()
	if err != nil {
		t.Fatalf("encode account envelope: %v", err)
	}
	return raw
}

func snapshotCmdStorageRowKey(addr common.Address, key common.Hash) common.Hash {
	addrHash := common.Keccak256(addr.Bytes())
	var rowKey common.Hash
	copy(rowKey[:16], addrHash[:16])
	copy(rowKey[16:], key[16:])
	return rowKey
}

func snapshotCmdContractMetaKey() []byte {
	return []byte("meta")
}

func snapshotCmdContractMetadata(t *testing.T, addr common.Address, name string, bytecode []byte) []byte {
	t.Helper()
	raw, err := statecodec.Marshal(&contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		Name:            name,
		Bytecode:        bytecode,
		OriginAddress:   addr.Bytes(),
	})
	if err != nil {
		t.Fatalf("marshal contract metadata: %v", err)
	}
	return raw
}

func snapshotTestSunToWeiHex(sun int64) string {
	return fmt.Sprintf("0x%x", uint64(sun))
}

func snapshotTestServerURL(t *testing.T, listenAddr string) string {
	t.Helper()
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		t.Fatalf("split listen addr %q: %v", listenAddr, err)
	}
	if host == "" || host == "::" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port)
}

func mustSnapshotCmdDelegationResource(t *testing.T, dr *rawdb.DelegatedResource) []byte {
	t.Helper()
	raw, err := json.Marshal(dr)
	if err != nil {
		t.Fatalf("marshal delegated resource: %v", err)
	}
	return raw
}

func writeSnapshotCmdRemoteFetchSource(t *testing.T, sourceDir string) (statesnapshots.ChainIdentity, ed25519.PublicKey, *statesnapshots.SnapshotCatalog, []statesnapshots.SegmentRef) {
	t.Helper()
	owner := common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x24}, common.AccountIDLength)...))
	traceOwner := snapshotCmdRemoteTraceOwner()
	sourceDB := rawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateTxRange(sourceDB, 1, common.Hash{0x01}, 1, 1); err != nil {
		t.Fatalf("WriteStateTxRange: %v", err)
	}
	if err := rawdb.WriteStateDomainChange(sourceDB, &rawdb.StateDomainChange{
		BlockNum:   1,
		BlockHash:  common.Hash{0x01},
		TxNum:      1,
		Seq:        1,
		FlatDomain: rawdb.StateFlatDomainAccountLatest,
		Owner:      owner,
		PrevExists: true,
		Prev:       snapshotCmdAccountEnvelope(t, owner, 10, corepb.AccountType_Normal, common.Hash{}),
		NextExists: true,
		Next:       snapshotCmdAccountEnvelope(t, owner, 20, corepb.AccountType_Normal, common.Hash{}),
	}); err != nil {
		t.Fatalf("WriteStateDomainChange: %v", err)
	}
	refs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(sourceDB, sourceDir, 1, 1, "history/state-domain-change-1-1.seg")
	if err != nil {
		t.Fatalf("BuildStateDomainChangeHistorySegmentsFromDB: %v", err)
	}
	if len(refs) != 3 {
		t.Fatalf("history refs = %+v, want segment+index+accessor", refs)
	}
	if err := rawdb.WriteBlockBalanceTrace(sourceDB, 1, &contractpb.BlockBalanceTrace{
		BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{
			Hash:   bytes.Repeat([]byte{0x01}, common.HashLength),
			Number: 1,
		},
		Timestamp: 101,
	}); err != nil {
		t.Fatalf("WriteBlockBalanceTrace: %v", err)
	}
	if err := rawdb.WriteAccountTrace(sourceDB, traceOwner.Bytes(), 1, 55); err != nil {
		t.Fatalf("WriteAccountTrace: %v", err)
	}
	traceRef, err := statesnapshots.BuildBalanceTraceSegmentFromDB(sourceDB, sourceDir, "", 1, 1)
	if err != nil {
		t.Fatalf("BuildBalanceTraceSegmentFromDB: %v", err)
	}
	refs = append(refs, traceRef)
	identity, err := snapshotExpectedChainIdentityFromGenesis(params.DefaultMainnetGenesis(), "")
	if err != nil {
		t.Fatalf("snapshotExpectedChainIdentityFromGenesis: %v", err)
	}
	if err := statesnapshots.PublishManifest(sourceDir, statesnapshots.NewManifestForChain(1, 1, refs, identity)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	catalog, err := statesnapshots.PublishSignedSnapshotCatalog(sourceDir, priv)
	if err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	return identity, pub, catalog, refs
}

func snapshotCmdRemoteTraceOwner() common.Address {
	return common.BytesToAddress(append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x25}, common.AccountIDLength)...))
}

func snapshotCmdAssertSameFile(t *testing.T, wantPath, gotPath string) {
	t.Helper()
	want, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatalf("read source file %s: %v", wantPath, err)
	}
	got, err := os.ReadFile(gotPath)
	if err != nil {
		t.Fatalf("read downloaded file %s: %v", gotPath, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("downloaded file %s differs from source %s", gotPath, wantPath)
	}
}

type snapshotCmdFreezerRow struct {
	block      *coretypes.Block
	txInfosRaw []byte
	stateRoot  []byte
}

func openSnapshotCmdFreezer(t *testing.T, dir string) *rawdbfreezer.Freezer {
	t.Helper()
	f, err := rawdbfreezer.NewFreezer(dir, "", false, 2049, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	return f
}

func appendSnapshotCmdFreezerRows(t *testing.T, f *rawdbfreezer.Freezer, rows []snapshotCmdFreezerRow) {
	t.Helper()
	if _, err := f.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		for i, row := range rows {
			if row.block == nil {
				return fmt.Errorf("nil block at row %d", i)
			}
			n := row.block.Number()
			if n != uint64(i) {
				return fmt.Errorf("row %d has block number %d", i, n)
			}
			blockRaw, err := row.block.Marshal()
			if err != nil {
				return err
			}
			if err := op.AppendRaw(rawdb.AncientBlocksTable, n, blockRaw); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdb.AncientTxInfosTable, n, row.txInfosRaw); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdb.AncientStateRootsTable, n, row.stateRoot); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ModifyAncients: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
}

func snapshotCmdBlock(number uint64) *coretypes.Block {
	return coretypes.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(number),
				Timestamp: int64(30_000 + number),
			},
		},
	})
}

func snapshotCmdBlockWithTx(t *testing.T, number uint64) (*coretypes.Block, common.Hash, []byte) {
	t.Helper()
	txPB := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Timestamp:  int64(10_000 + number),
			Expiration: int64(20_000 + number),
		},
	}
	tx := coretypes.NewTransactionFromPB(txPB)
	txHash := tx.Hash()
	block := coretypes.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:    int64(number),
				Timestamp: int64(30_000 + number),
			},
		},
		Transactions: []*corepb.Transaction{txPB},
	})
	ret := &corepb.TransactionRet{
		BlockNumber: int64(number),
		Transactioninfo: []*corepb.TransactionInfo{
			{
				Id:          txHash[:],
				Fee:         777,
				BlockNumber: int64(number),
			},
		},
	}
	txInfoRaw, err := proto.Marshal(ret)
	if err != nil {
		t.Fatalf("marshal tx info: %v", err)
	}
	return block, txHash, txInfoRaw
}

func snapshotCmdTxInfoRawForBlock(t *testing.T, block *coretypes.Block) []byte {
	t.Helper()
	txs := block.Transactions()
	if len(txs) == 0 {
		return nil
	}
	ret := &corepb.TransactionRet{
		BlockNumber:     int64(block.Number()),
		BlockTimeStamp:  block.Timestamp(),
		Transactioninfo: make([]*corepb.TransactionInfo, 0, len(txs)),
	}
	for _, tx := range txs {
		txHash := tx.Hash()
		ret.Transactioninfo = append(ret.Transactioninfo, &corepb.TransactionInfo{
			Id:             txHash[:],
			BlockNumber:    int64(block.Number()),
			BlockTimeStamp: block.Timestamp(),
		})
	}
	raw, err := proto.Marshal(ret)
	if err != nil {
		t.Fatalf("marshal tx info for block %d: %v", block.Number(), err)
	}
	return raw
}

func snapshotCmdSectionBloomEncodedBit(t *testing.T, bit uint64) []byte {
	t.Helper()
	encoded, err := rawdb.EncodeSectionBloomBitSet(snapshotCmdSectionBloomSetBit(nil, bit))
	if err != nil {
		t.Fatalf("EncodeSectionBloomBitSet: %v", err)
	}
	return encoded
}

func snapshotCmdSectionBloomSetBit(bitset []byte, bit uint64) []byte {
	byteIndex := bit / 8
	if byteIndex >= uint64(len(bitset)) {
		grown := make([]byte, byteIndex+1)
		copy(grown, bitset)
		bitset = grown
	}
	bitset[byteIndex] |= 1 << (bit % 8)
	return bitset
}

func snapshotCmdSeedMuHashHead(t *testing.T, db ethdb.KeyValueStore, block *coretypes.Block, tx uint64) rawdb.StateCommitmentHead {
	t.Helper()
	value, err := statesnapshots.RebuildLatestMuHash(db)
	if err != nil {
		t.Fatal(err)
	}
	head := rawdb.NewStateCommitmentHead()
	head.BlockNum = block.Number()
	head.BlockHash = block.Hash()
	head.ParentHash = block.ParentHash()
	head.TxNum = tx
	head.Root = common.Hash(value.Digest)
	head.State = value.State
	if _, present, err := rawdb.ReadStateTxRange(db, block.Number()); err != nil {
		t.Fatal(err)
	} else if !present && tx > 0 {
		if err := rawdb.WriteStateTxRange(db, block.Number(), block.Hash(), tx, tx); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawdb.WriteStateExecutionProperties(db, rawdb.StateExecutionProperties{BlockNum: int64(block.Number()), Timestamp: block.Timestamp(), BlockHash: block.Hash()}); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateCommitmentHead(db, head); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteLatestDomainCommitmentRoot(db, head.Root); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStateCommitmentCheckpoint(db, &rawdb.StateCommitmentCheckpoint{BlockNum: head.BlockNum, BlockHash: head.BlockHash, Root: head.Root, Scheme: head.Scheme}); err != nil {
		t.Fatal(err)
	}
	return head
}

func TestSnapshotBuildLatestAndCertifiedZeroReplayBootstrapFullWindowed(t *testing.T) {
	// 1. Seed a source node with certified paged delegation layout, 8 blocks [0..7],
	//    and MuHash3072 HEAD at block 7 (txNum=15).
	srcDataDir := t.TempDir()
	srcSnapDir := filepath.Join(t.TempDir(), "published")
	genesis := params.DefaultMainnetGenesis()
	wireGenesis, err := corepkg.GenesisWireBlock(genesis)
	if err != nil {
		t.Fatal(err)
	}
	blocks := make([]*coretypes.Block, 8)
	blocks[0] = wireGenesis
	for n := uint64(1); n <= 7; n++ {
		pb := &corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         int64(n),
					ParentHash:     blocks[n-1].Hash().Bytes(),
					Timestamp:      1700000000000 + int64(n)*3000,
					WitnessAddress: append([]byte{common.AddressPrefixMainnet}, bytes.Repeat([]byte{0x11}, common.AccountIDLength)...),
				},
			},
		}
		blocks[n] = coretypes.NewBlockFromPB(pb)
	}
	srcDB, err := rawdb.NewPebbleDB(chainDataDir(srcDataDir), 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawdb.MarkPagedDelegationLayout(srcDB); err != nil {
		srcDB.Close()
		t.Fatal(err)
	}
	addr := common.Address{0x41, 0x55}
	if err := rawdb.WriteStateAccountLatest(srcDB, addr, []byte("certified-latest-account")); err != nil {
		srcDB.Close()
		t.Fatal(err)
	}
	head := snapshotCmdSeedMuHashHead(t, srcDB, blocks[7], 15)
	if err := srcDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Build latest segments via offline read-only `gtron snapshot build-latest`.
	buildCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", srcDataDir,
		"--snapshot.dir", srcSnapDir,
	})
	if err := snapshotBuildLatestCmd(buildCtx); err != nil {
		t.Fatalf("snapshotBuildLatestCmd: %v", err)
	}

	// Populate ancient freezer with blocks [0..7] and export 4 chain-freezer segments:
	// [0, 1] (genesis), [2, 3] (middle, skipped in full windowed mode with window=2),
	// [4, 5] + [6, 7] (retained rolling window [4..7]).
	srcFz, err := rawdbfreezer.NewFreezer(ancientDataDir(srcDataDir), "", false, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srcFz.ModifyAncients(func(op rawdb.AncientWriteOp) error {
		for n := uint64(0); n <= 7; n++ {
			rawBlock, err := proto.Marshal(blocks[n].Proto())
			if err != nil {
				return err
			}
			rawTxInfos := snapshotCmdTxInfoRawForBlock(t, blocks[n])
			root := common.Hash{byte(n + 1)}
			if n == 7 {
				root = head.Root
			}
			if err := op.AppendRaw(rawdb.AncientBlocksTable, n, rawBlock); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdb.AncientTxInfosTable, n, rawTxInfos); err != nil {
				return err
			}
			if err := op.AppendRaw(rawdb.AncientStateRootsTable, n, root.Bytes()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		srcFz.Close()
		t.Fatal(err)
	}
	if err := srcFz.Sync(); err != nil {
		srcFz.Close()
		t.Fatal(err)
	}
	agg := statesnapshots.NewAggregator(srcSnapDir)
	for _, rng := range [][2]uint64{{0, 1}, {2, 3}, {4, 5}, {6, 7}} {
		if _, err := agg.BuildChainFreezer(rawdb.NewFreezerReader(srcFz), rng[0], rng[1]); err != nil {
			srcFz.Close()
			t.Fatalf("BuildChainFreezer [%d,%d]: %v", rng[0], rng[1], err)
		}
	}
	srcFz.Close()

	// Publish signed catalog and serve over live snapshot HTTPServer.
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := statesnapshots.PublishSignedSnapshotCatalog(srcSnapDir, priv); err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	server := statesnapshots.NewHTTPServer(statesnapshots.HTTPServerConfig{Addr: "127.0.0.1:0", Dir: srcSnapDir})
	if err := server.Start(); err != nil {
		t.Fatalf("HTTPServer.Start: %v", err)
	}
	defer server.Stop()

	// 2. Bootstrap a brand-new full-mode node with window=2 (downloads latest + [0,1] + [4,5] + [6,7], skips [2,3]).
	dstDataDir := t.TempDir()
	dstSnapDir := filepath.Join(dstDataDir, "state-snapshots")
	bootCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dstDataDir,
		"--snapshot.dir", dstSnapDir,
		"--snapshot.url", "http://" + server.ListenAddr(),
		"--snapshot.trusted-key", hex.EncodeToString(pub),
		"--snapshot.fetch.mode", "full",
		"--snapshot.fetch.window", "2",
	})
	if err := snapshotBootstrapCmd(bootCtx); err != nil {
		t.Fatalf("snapshotBootstrapCmd(full, window=2): %v", err)
	}

	// Verify middle segment [2,3] was skipped and NOT downloaded, and mutable
	// manifest.json was reconciled (removed) for full mode so stateSnapshotManager
	// never tries to open skipped cold segments on startup while signed catalog
	// verification still succeeds.
	if _, err := os.Stat(filepath.Join(dstSnapDir, statesnapshots.ChainFreezerSegmentPath(2, 3))); !os.IsNotExist(err) {
		t.Fatalf("middle segment [2,3] should not have been fetched in windowed full mode, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dstSnapDir, statesnapshots.ManifestFile)); !os.IsNotExist(err) {
		t.Fatalf("full-mode restore should reconcile (remove) mutable manifest.json, stat err=%v", err)
	}
	verifyCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dstDataDir,
		"--snapshot.dir", dstSnapDir,
		"--snapshot.trusted-key", hex.EncodeToString(pub),
		"--snapshot.fetch.mode", "full",
		"--snapshot.fetch.window", "2",
	})
	if err := snapshotVerifyCmd(verifyCtx); err != nil {
		t.Fatalf("snapshotVerifyCmd after full-mode manifest reconciliation: %v", err)
	}

	// Verify the restored datadir opens cleanly through production DirectHistoryRuntime
	// AND passes ensurePagedDelegationLayout without requiring genesis resync or db move-history!
	cacheMiB, handles, tune, err := makePebbleConfig(bootCtx)
	if err != nil {
		t.Fatal(err)
	}
	restoredDB, _, err := openDirectHistoryRuntime(bootCtx, dstDataDir, chainDataDir(dstDataDir), cacheMiB, handles, tune)
	if err != nil {
		t.Fatalf("openDirectHistoryRuntime on bootstrapped node: %v", err)
	}
	defer restoredDB.Close()
	if err := ensurePagedDelegationLayout(restoredDB); err != nil {
		t.Fatalf("ensurePagedDelegationLayout rejected certified bootstrapped node: %v", err)
	}
	if mode, ok, err := rawdb.ReadHistoryPruneMode(restoredDB); err != nil || !ok || mode != "full" {
		t.Fatalf("persisted prune mode = (%q, %v, %v), want full", mode, ok, err)
	}
	if row, ok, err := rawdb.ReadStageProgressRow(restoredDB, rawdb.StageChainBlockExpiry); err != nil || !ok || row.BlockNum != 4 || row.BlockHash != blocks[4].Hash() {
		t.Fatalf("StageChainBlockExpiry = (%+v, %v, %v), want block 4", row, ok, err)
	}
	for _, phantomStage := range []rawdb.StageID{rawdb.StageSnapshotHistory, rawdb.StageSnapshotInstall, rawdb.StageSnapshotHotPrune} {
		if got, ok, err := rawdb.ReadStageProgress(restoredDB, phantomStage); err != nil || ok {
			t.Fatalf("full-mode restore persisted phantom stage %s = (%d, %v, %v), want absent", phantomStage, got, ok, err)
		}
	}

	dstFz, err := rawdbfreezer.NewFreezer(ancientDataDir(dstDataDir), "", true, freezerTableSize, chainfreezer.FreezerTableSet())
	if err != nil {
		t.Fatalf("open bootstrapped freezer: %v", err)
	}
	defer dstFz.Close()
	if dstFz.V2Tail() != 4 || dstFz.V2Coverage() != 4 {
		t.Fatalf("bootstrapped ancient V2 tail=%d coverage=%d, want 4/4", dstFz.V2Tail(), dstFz.V2Coverage())
	}

	dstMgr, err := statesnapshots.OpenManager(dstSnapDir)
	if err != nil {
		t.Fatalf("OpenManager on bootstrapped full-mode node: %v", err)
	}
	fallbackAncient := rawdb.NewFallbackAncientReader(rawdb.NewFreezerReader(dstFz), dstMgr)
	chainConfig := *params.MainnetChainConfig
	chainConfig.HistoryEnabled = true
	chainConfig.HistoryMode = params.HistoryModeFull
	chainConfig.HistoryPruneWindow = 2
	bc, err := corepkg.NewBlockChainWithAncient(restoredDB, corestate.NewDatabase(rawdb.WrapKeyValueStore(restoredDB)), &chainConfig, fallbackAncient)
	if err != nil {
		t.Fatalf("NewBlockChainWithAncient on bootstrapped node: %v", err)
	}
	defer bc.Close()
	if cur := bc.CurrentBlock(); cur == nil || cur.Number() != 7 || cur.Hash() != blocks[7].Hash() {
		t.Fatalf("bootstrapped CurrentBlock = %v, want block 7", cur)
	}
	if got := bc.LowestBlockNum(); got != 4 {
		t.Fatalf("bootstrapped LowestBlockNum = %d, want 4", got)
	}
	if gen := bc.GetBlockByNumber(0); gen == nil || gen.Hash() != blocks[0].Hash() {
		t.Fatalf("bootstrapped genesis #0 missing: %v", gen)
	}
	if b4 := bc.GetBlockByNumber(4); b4 == nil || b4.Hash() != blocks[4].Hash() {
		t.Fatalf("bootstrapped window block #4 missing: %v", b4)
	}
	if b2 := bc.GetBlockByNumber(2); b2 != nil {
		t.Fatalf("expired block #2 should not be readable, got %v", b2)
	}
	if _, _, err := rawdb.ReadBlockStrict(rawdb.NewChainDB(restoredDB, fallbackAncient), 2); os.IsNotExist(err) {
		t.Fatalf("reading expired block #2 surfaced ENOENT from stale snapshot manifest: %v", err)
	}
	// S5: verify `gtron snapshot bootstrap` exposes --history.store so operators
	// can configure the split history store path consistently with restore/daemon.
	foundHistoryStore := false
	for _, sub := range snapshotCommand().Subcommands {
		if sub.Name != "bootstrap" {
			continue
		}
		for _, fl := range sub.Flags {
			for _, name := range fl.Names() {
				if name == "history.store" {
					foundHistoryStore = true
				}
			}
		}
	}
	if !foundHistoryStore {
		t.Fatal("snapshot bootstrap subcommand missing --history.store flag")
	}
}

func TestSnapshotUpgradeHistoryAccessorsV12CommandAndFlag(t *testing.T) {
	// 1. Verify root flags (--snapshot.upgrade-history-accessors-v12 and --snapshot.compact-event-logs).
	var foundV12Flag, foundCompactEvFlag bool
	for _, fl := range app.Flags {
		bf, ok := fl.(*cli.BoolFlag)
		if !ok {
			continue
		}
		switch bf.Name {
		case "snapshot.upgrade-history-accessors-v12":
			foundV12Flag = true
			if bf.Value {
				t.Fatal("--snapshot.upgrade-history-accessors-v12 must default to false")
			}
		case "snapshot.compact-event-logs":
			foundCompactEvFlag = true
			if !bf.Value {
				t.Fatal("--snapshot.compact-event-logs must default to true")
			}
			if !strings.Contains(bf.Usage, "V6+V3") {
				t.Fatalf("--snapshot.compact-event-logs usage %q does not mention V6+V3", bf.Usage)
			}
		}
	}
	if !foundV12Flag {
		t.Fatal("root app missing --snapshot.upgrade-history-accessors-v12 flag")
	}
	if !foundCompactEvFlag {
		t.Fatal("root app missing --snapshot.compact-event-logs flag")
	}

	// 2. Verify CLI subcommand registration, dry-run JSON output, live Pebble lock
	// rejection on --yes, and clean execution once the DB lock is released.
	dataDir := t.TempDir()
	snapDir := stateSnapshotsDir(dataDir)
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	chainDB, err := rawdb.NewPebbleDB(chainDataDir(dataDir), 64, 128)
	if err != nil {
		t.Fatalf("NewPebbleDB: %v", err)
	}
	// Seed a minimal valid manifest with 0 segments so UpgradeHistoryAccessorsV12Context
	// validates dry-run and apply cleanly via CLI.
	if _, err := statesnapshots.NewAggregator(snapDir).Integrate(0, 0, nil); err != nil {
		_ = chainDB.Close()
		t.Fatalf("Integrate empty manifest: %v", err)
	}

	runCLI := func(args ...string) (string, error) {
		var out, errBuf bytes.Buffer
		testApp := &cli.App{
			Writer:    &out,
			ErrWriter: &errBuf,
			Commands:  []*cli.Command{snapshotCommand()},
		}
		err := testApp.Run(append([]string{"gtron", "snapshot", "upgrade-history-accessors-v12"}, args...))
		return out.String(), err
	}

	// Dry-run works even while chainDB is open (read-only).
	dryOut, err := runCLI("--datadir", dataDir, "--json")
	if err != nil {
		t.Fatalf("dry-run CLI failed: %v", err)
	}
	var dryRes statesnapshots.HistoryAccessorV12UpgradeResult
	if err := json.Unmarshal([]byte(dryOut), &dryRes); err != nil {
		t.Fatalf("unmarshal dry-run JSON %q: %v", dryOut, err)
	}
	if !dryRes.DryRun || dryRes.TotalTrios != 0 {
		t.Fatalf("unexpected dry-run result: %+v", dryRes)
	}

	// Apply (--yes) MUST refuse while chainDB holds the exclusive Pebble LOCK
	// (tested both via --datadir and via --snapshot.dir sibling chaindata detection).
	if _, err := runCLI("--datadir", dataDir, "--yes"); err == nil {
		t.Fatal("upgrade --yes with --datadir succeeded while Pebble LOCK was held")
	}
	if _, err := runCLI("--snapshot.dir", snapDir, "--yes"); err == nil {
		t.Fatal("upgrade --yes with --snapshot.dir succeeded while sibling Pebble LOCK was held")
	}

	// Close chainDB (simulating stopped gtron) -> --yes now succeeds cleanly.
	if err := chainDB.Close(); err != nil {
		t.Fatalf("close chainDB: %v", err)
	}
	applyOut, err := runCLI("--datadir", dataDir, "--yes", "--json")
	if err != nil {
		t.Fatalf("apply CLI after DB close failed: %v", err)
	}
	var applyRes statesnapshots.HistoryAccessorV12UpgradeResult
	if err := json.Unmarshal([]byte(applyOut), &applyRes); err != nil {
		t.Fatalf("unmarshal apply JSON %q: %v", applyOut, err)
	}
	if applyRes.DryRun || applyRes.TotalTrios != 0 {
		t.Fatalf("unexpected apply result: %+v", applyRes)
	}

	// Standalone --snapshot.dir (without any sibling chaindata/) must still
	// serialize concurrent --yes runs via .history-reference-migration.lock
	// while keeping read-only dry-run allowed.
	standaloneDir := filepath.Join(t.TempDir(), "custom-snapshots")
	if err := os.MkdirAll(standaloneDir, 0o755); err != nil {
		t.Fatalf("MkdirAll standaloneDir: %v", err)
	}
	if _, err := statesnapshots.NewAggregator(standaloneDir).Integrate(0, 0, nil); err != nil {
		t.Fatalf("Integrate empty standalone manifest: %v", err)
	}
	migLock := flock.New(filepath.Join(standaloneDir, ".history-reference-migration.lock"))
	locked, err := migLock.TryLock()
	if err != nil || !locked {
		t.Fatalf("acquire standalone migration lock: locked=%v err=%v", locked, err)
	}
	defer func() { _ = migLock.Close() }()

	if _, err := runCLI("--snapshot.dir", standaloneDir, "--json"); err != nil {
		t.Fatalf("standalone dry-run failed while migration lock held: %v", err)
	}
	if _, err := runCLI("--snapshot.dir", standaloneDir, "--yes"); err == nil {
		t.Fatal("standalone upgrade --yes succeeded while .history-reference-migration.lock was held")
	}
	// Unclean paths like "<dir>/absent/.." must still resolve to standaloneDir
	// and fail on lock contention rather than bypassing the flock guard.
	uncleanDir := standaloneDir + string(filepath.Separator) + "absent" + string(filepath.Separator) + ".."
	if _, err := runCLI("--snapshot.dir", uncleanDir, "--yes"); err == nil {
		t.Fatal("standalone upgrade --yes with unclean path bypassed .history-reference-migration.lock")
	} else if !strings.Contains(err.Error(), "snapshot migration lock") {
		t.Fatalf("unclean path upgrade --yes returned %v, want snapshot migration lock contention error", err)
	}
	// Symlink alias to standaloneDir must also hit the same exclusive flock.
	symlinkDir := filepath.Join(t.TempDir(), "snap-link")
	if err := os.Symlink(standaloneDir, symlinkDir); err != nil {
		t.Fatalf("Symlink standaloneDir: %v", err)
	}
	if _, err := runCLI("--snapshot.dir", symlinkDir, "--yes"); err == nil {
		t.Fatal("standalone upgrade --yes via symlink bypassed .history-reference-migration.lock")
	} else if !strings.Contains(err.Error(), "snapshot migration lock") {
		t.Fatalf("symlink path upgrade --yes returned %v, want snapshot migration lock contention error", err)
	}
	if err := migLock.Close(); err != nil {
		t.Fatalf("release standalone migration lock: %v", err)
	}
	if _, err := runCLI("--snapshot.dir", standaloneDir, "--yes", "--json"); err != nil {
		t.Fatalf("standalone upgrade --yes failed after releasing migration lock: %v", err)
	}
	if _, err := runCLI("--snapshot.dir", uncleanDir, "--yes", "--json"); err != nil {
		t.Fatalf("standalone upgrade --yes with unclean path failed after releasing migration lock: %v", err)
	}
	if _, err := runCLI("--snapshot.dir", symlinkDir, "--yes", "--json"); err != nil {
		t.Fatalf("standalone upgrade --yes via symlink failed after releasing migration lock: %v", err)
	}
}

func TestRuntimeSnapshotLatestBuildBlocksFlagAndDefaults(t *testing.T) {
	// 1. Root app must expose --snapshot.latest-build-blocks.
	found := false
	for _, fl := range app.Flags {
		uf, ok := fl.(*cli.Uint64Flag)
		if ok && uf.Name == snapshotLatestBuildBlocksFlag.Name {
			found = true
			if uf.Value != 0 {
				t.Fatalf("--%s default = %d, want 0", uf.Name, uf.Value)
			}
		}
	}
	if !found {
		t.Fatalf("root app missing --%s flag", snapshotLatestBuildBlocksFlag.Name)
	}

	eval := func(t *testing.T, catalogSigning bool, envVal *string, args ...string) uint64 {
		t.Helper()
		if envVal != nil {
			t.Setenv("GTRON_SNAPSHOT_LATEST_BUILD_BLOCKS", *envVal)
		} else {
			t.Setenv("GTRON_SNAPSHOT_LATEST_BUILD_BLOCKS", "")
		}
		var got uint64
		flagCopy := *snapshotLatestBuildBlocksFlag
		testApp := &cli.App{
			Flags: []cli.Flag{&flagCopy},
			Action: func(c *cli.Context) error {
				got = runtimeSnapshotLatestBuildBlocks(c, catalogSigning)
				return nil
			},
		}
		if err := testApp.Run(append([]string{"gtron"}, args...)); err != nil {
			t.Fatalf("run testApp(%v): %v", args, err)
		}
		return got
	}

	strPtr := func(s string) *string { return &s }

	if got := eval(t, false, nil); got != 0 {
		t.Fatalf("non-signing default = %d, want 0", got)
	}
	if got := eval(t, true, nil); got != statesnapshots.DefaultLatestBuildBlocks {
		t.Fatalf("catalog-signing default = %d, want %d", got, statesnapshots.DefaultLatestBuildBlocks)
	}
	if got := eval(t, false, nil, "--snapshot.latest-build-blocks", "12345"); got != 12345 {
		t.Fatalf("explicit CLI override on non-signing = %d, want 12345", got)
	}
	if got := eval(t, true, nil, "--snapshot.latest-build-blocks", "0"); got != 0 {
		t.Fatalf("explicit CLI disable (0) on signing = %d, want 0", got)
	}
	if got := eval(t, false, strPtr("7777")); got != 7777 {
		t.Fatalf("explicit env override on non-signing = %d, want 7777", got)
	}
	if got := eval(t, true, strPtr("0")); got != 0 {
		t.Fatalf("explicit env disable (0) on signing = %d, want 0", got)
	}
}

func TestStageA_CLILockingRestoreAndPebbleHistoryStore(t *testing.T) {
	runCmd := func(args ...string) (string, error) {
		var buf bytes.Buffer
		testApp := &cli.App{
			Name:      "gtron",
			Writer:    &buf,
			ErrWriter: &buf,
			Commands:  []*cli.Command{snapshotCommand(), dbCommand()},
		}
		err := testApp.Run(append([]string{"gtron"}, args...))
		return buf.String(), err
	}

	snapDir := filepath.Join(t.TempDir(), "custom-snapshots")
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := statesnapshots.NewAggregator(snapDir).Integrate(0, 0, nil); err != nil {
		t.Fatal(err)
	}

	// Hold the shared snapshot migration lock; mutating compact-event-logs,
	// prune-v12-indexes, restore-v12-indexes, and upgrade-routing-v2 must all fail,
	// while dry-runs succeed.
	migLock := flock.New(filepath.Join(snapDir, ".history-reference-migration.lock"))
	locked, err := migLock.TryLock()
	if err != nil || !locked {
		t.Fatalf("TryLock: locked=%v err=%v", locked, err)
	}
	defer func() { _ = migLock.Close() }()

	if _, err := runCmd("snapshot", "compact-event-logs", "--snapshot.dir", snapDir, "--dry-run"); err != nil {
		t.Fatalf("compact-event-logs --dry-run failed while lock held: %v", err)
	}
	if _, err := runCmd("snapshot", "compact-event-logs", "--snapshot.dir", snapDir); err == nil {
		t.Fatal("mutating compact-event-logs bypassed .history-reference-migration.lock")
	}
	if _, err := runCmd("snapshot", "restore-v12-indexes", "--snapshot.dir", snapDir, "--json"); err != nil {
		t.Fatalf("restore-v12-indexes dry-run failed while lock held: %v", err)
	}
	if _, err := runCmd("snapshot", "restore-v12-indexes", "--snapshot.dir", snapDir, "--yes"); err == nil {
		t.Fatal("restore-v12-indexes --yes bypassed .history-reference-migration.lock")
	}

	if err := migLock.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := runCmd("snapshot", "compact-event-logs", "--snapshot.dir", snapDir); err != nil {
		t.Fatalf("compact-event-logs failed after releasing lock: %v", err)
	}
	out, err := runCmd("snapshot", "restore-v12-indexes", "--snapshot.dir", snapDir, "--yes", "--json")
	if err != nil {
		t.Fatalf("restore-v12-indexes --yes failed after releasing lock: %v", err)
	}
	var restoreRes statesnapshots.HistoryV12IndexRestoreResult
	if err := json.Unmarshal([]byte(out), &restoreRes); err != nil {
		t.Fatalf("unmarshal restore-v12-indexes JSON %q: %v", out, err)
	}
	if restoreRes.DryRun || restoreRes.TotalSegments != 0 {
		t.Fatalf("unexpected restore-v12-indexes result: %+v", restoreRes)
	}

	// Custom --snapshot.dir paired with explicit --datadir must still lock chaindata.
	dataDir := t.TempDir()
	chainPath := chainDataDir(dataDir)
	db, err := rawdb.NewPebbleDB(chainPath, 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runCmd("snapshot", "prune-v12-indexes", "--datadir", dataDir, "--snapshot.dir", snapDir, "--yes"); err == nil {
		_ = db.Close()
		t.Fatal("prune-v12-indexes --yes with --datadir + custom --snapshot.dir bypassed chaindata lock")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// db compact-l6 --db.target history --history.store <missing> must fail cleanly
	// without creating an empty database.
	missingHist := filepath.Join(t.TempDir(), "absent-history-db")
	if _, err := runCmd("db", "compact-l6", "--datadir", dataDir, "--db.target", "history", "--history.store", missingHist); err == nil {
		t.Fatal("db compact-l6 succeeded on absent --history.store path")
	}
	if _, statErr := os.Stat(missingHist); !os.IsNotExist(statErr) {
		t.Fatalf("db compact-l6 unexpectedly created absent history directory %q (statErr=%v)", missingHist, statErr)
	}
}

func TestStageB_CLIUpgradeHistoryV7StagingGuardAndStandaloneRetention(t *testing.T) {
	runCmd := func(args ...string) (string, error) {
		var buf bytes.Buffer
		testApp := &cli.App{
			Name:      "gtron",
			Writer:    &buf,
			ErrWriter: &buf,
			Commands:  []*cli.Command{snapshotCommand()},
		}
		err := testApp.Run(append([]string{"gtron"}, args...))
		return buf.String(), err
	}

	seedV6History := func(t *testing.T, snapDir string) []string {
		t.Helper()
		db := rawdb.NewMemoryDatabase()
		defer db.Close()
		cfg, _ := statesnapshots.DefaultDomainRegistry().Dataset(statesnapshots.SegmentDatasetStateDomainChange)
		var rows []*rawdb.StateDomainChange
		tx := uint64(10)
		for blk := uint64(1); blk <= 60; blk++ {
			var bhash common.Hash
			binary.BigEndian.PutUint64(bhash[24:], blk)
			bhash[0] = 0x51
			beginTx := tx
			var blkRows []*rawdb.StateDomainChange
			for k := 0; k < 8; k++ {
				if k > 0 && k%2 == 0 {
					tx++
				}
				var owner common.Address
				owner[0] = 0x41
				owner[19] = byte((blk*8 + uint64(k)) % 20)
				var slot [32]byte
				slot[31] = byte(k)
				val := bytes.Repeat([]byte{byte(blk)}, 32)
				c := &rawdb.StateDomainChange{
					BlockNum:   blk,
					BlockHash:  bhash,
					TxNum:      tx,
					Seq:        uint64(k + 1),
					FlatDomain: rawdb.StateFlatDomainKVLatest,
					Owner:      owner,
					Generation: 1,
					Domain:     kvdomains.ContractStorage,
					Key:        slot[:],
					PrevExists: true,
					Prev:       val,
				}
				blkRows = append(blkRows, c)
				rows = append(rows, c)
			}
			endTx := tx
			if err := rawdb.WriteStateTxRange(db, blk, bhash, beginTx, endTx); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteStateDomainChangeBlockRows(db, blkRows); err != nil {
				t.Fatal(err)
			}
			tx = endTx + 1
		}
		refs, err := statesnapshots.BuildStateDomainChangeHistorySegmentsFromDB(db, snapDir, 10, tx-1, cfg.HistoryPath(10, tx-1))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := statesnapshots.NewAggregator(snapDir).Integrate(10, tx-1, refs); err != nil {
			t.Fatal(err)
		}
		var paths []string
		for _, r := range refs {
			paths = append(paths, r.Path)
		}
		return paths
	}

	// 1. NEW-01: Datadir with persisted durable history staging identity MUST
	//    be rejected fail-closed by offline `upgrade-history-v7 --yes` without
	//    mutating manifest.json or unlinking any original files.
	dataDir := t.TempDir()
	chainPath := chainDataDir(dataDir)
	snapDir := stateSnapshotsDir(dataDir)
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	origPaths := seedV6History(t, snapDir)

	hotDB, err := rawdb.NewPebbleDB(chainPath, 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	stageDB, err := rawdb.NewHistoryStagingPebbleDB(filepath.Join(t.TempDir(), "stage"), 16, 16, false)
	if err != nil {
		_ = hotDB.Close()
		t.Fatal(err)
	}
	mgr, err := rawdb.NewHistoryStagingManager(hotDB, stageDB, rawdb.HistoryStagingIdentity{
		Version: 1, GenesisHash: common.Hash{1}, NetworkID: 1, SourceID: [32]byte{2}, TargetID: [32]byte{3},
	})
	if err != nil {
		_ = stageDB.Close()
		_ = hotDB.Close()
		t.Fatal(err)
	}
	if err := mgr.Initialize(context.Background()); err != nil {
		_ = stageDB.Close()
		_ = hotDB.Close()
		t.Fatal(err)
	}
	_ = stageDB.Close()
	if err := hotDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Dry-run still succeeds read-only; --yes MUST fail closed!
	if _, err := runCmd("snapshot", "upgrade-history-v7", "--datadir", dataDir, "--json"); err != nil {
		t.Fatalf("NEW-01: dry-run failed on staged datadir: %v", err)
	}
	if _, err := runCmd("snapshot", "upgrade-history-v7", "--datadir", dataDir, "--yes"); err == nil || !strings.Contains(err.Error(), "staged history inventory") {
		t.Fatalf("NEW-01: expected offline upgrade-history-v7 --yes to refuse staged history inventory, got err=%v", err)
	}
	for _, rel := range origPaths {
		if _, statErr := os.Stat(filepath.Join(snapDir, rel)); statErr != nil {
			t.Fatalf("NEW-01: original pinned file %q was disturbed after rejected offline upgrade: %v", rel, statErr)
		}
	}

	// 2. NEW-01: Standalone --snapshot.dir without verifiable chaindata MUST
	//    force --retain-obsolete so replaced originals survive on disk.
	standaloneDir := filepath.Join(t.TempDir(), "isolated-snaps")
	if err := os.MkdirAll(standaloneDir, 0o755); err != nil {
		t.Fatal(err)
	}
	standaloneOrig := seedV6History(t, standaloneDir)
	out, err := runCmd("snapshot", "upgrade-history-v7", "--snapshot.dir", standaloneDir, "--yes", "--min-savings-percent", "1")
	if err != nil {
		t.Fatalf("NEW-01: standalone --snapshot.dir upgrade failed: %v\noutput=%s", err, out)
	}
	if !strings.Contains(out, "forcing --retain-obsolete") {
		t.Fatalf("NEW-01: expected standalone upgrade warning about --retain-obsolete, got output=%s", out)
	}
	for _, rel := range standaloneOrig {
		if _, statErr := os.Stat(filepath.Join(standaloneDir, rel)); statErr != nil {
			t.Fatalf("NEW-01: standalone upgrade unexpectedly deleted original file %q: %v", rel, statErr)
		}
	}

	// 3. NEW-01 (Pass 3): Passing an UNRELATED non-staged --datadir together
	//    with a custom --snapshot.dir (not <datadir>/state-snapshots) MUST NOT
	//    set chainVerified=true and MUST force --retain-obsolete so originals
	//    in the custom snapshot directory survive untouched on disk.
	unrelatedDataDir := t.TempDir()
	unrelatedChainPath := chainDataDir(unrelatedDataDir)
	unrelatedDB, err := rawdb.NewPebbleDB(unrelatedChainPath, 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	if err := unrelatedDB.Close(); err != nil {
		t.Fatal(err)
	}
	customSnapDir := filepath.Join(t.TempDir(), "custom-snaps")
	if err := os.MkdirAll(customSnapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	customOrig := seedV6History(t, customSnapDir)
	outUnrelated, err := runCmd("snapshot", "upgrade-history-v7",
		"--datadir", unrelatedDataDir,
		"--snapshot.dir", customSnapDir,
		"--yes", "--min-savings-percent", "1")
	if err != nil {
		t.Fatalf("NEW-01: unrelated --datadir + custom --snapshot.dir upgrade failed: %v\noutput=%s", err, outUnrelated)
	}
	if !strings.Contains(outUnrelated, "forcing --retain-obsolete") {
		t.Fatalf("NEW-01: unrelated --datadir spoofed chainVerified! expected --retain-obsolete warning, got output=%s", outUnrelated)
	}
	for _, rel := range customOrig {
		if _, statErr := os.Stat(filepath.Join(customSnapDir, rel)); statErr != nil {
			t.Fatalf("NEW-01: unrelated --datadir upgrade unexpectedly deleted original file %q: %v", rel, statErr)
		}
	}

	// 4. NEW-01 (Pass 4): Even with a canonical non-staged sibling chaindata,
	//    offline `upgrade-history-v7 --yes` MUST retain replaced originals in
	//    manifest.Retired because an external staged node can mount this
	//    directory via --history.staging.cold at epoch 0.
	nonStagedDataDir := t.TempDir()
	nonStagedChain := chainDataDir(nonStagedDataDir)
	nonStagedSnap := stateSnapshotsDir(nonStagedDataDir)
	if err := os.MkdirAll(nonStagedSnap, 0o755); err != nil {
		t.Fatal(err)
	}
	nonStagedDB, err := rawdb.NewPebbleDB(nonStagedChain, 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	if err := nonStagedDB.Close(); err != nil {
		t.Fatal(err)
	}
	nonStagedOrig := seedV6History(t, nonStagedSnap)
	outNonStaged, err := runCmd("snapshot", "upgrade-history-v7",
		"--datadir", nonStagedDataDir,
		"--yes", "--min-savings-percent", "1")
	if err != nil {
		t.Fatalf("NEW-01: non-staged sibling upgrade failed: %v\noutput=%s", err, outNonStaged)
	}
	if !strings.Contains(outNonStaged, "forcing --retain-obsolete") {
		t.Fatalf("NEW-01: expected unconditional --retain-obsolete notice on offline upgrade, got output=%s", outNonStaged)
	}
	for _, rel := range nonStagedOrig {
		if _, statErr := os.Stat(filepath.Join(nonStagedSnap, rel)); statErr != nil {
			t.Fatalf("NEW-01: offline upgrade with non-staged sibling deleted original file %q: %v", rel, statErr)
		}
	}

	// 5. NEW-01 (Pass 4): Snapshot directory whose manifest records
	//    HistoryStagingResetEpoch != 0 MUST fail closed on offline --yes even
	//    when paired with a non-staged sibling chaindata.
	resetEpochDataDir := t.TempDir()
	resetEpochChain := chainDataDir(resetEpochDataDir)
	resetEpochSnap := stateSnapshotsDir(resetEpochDataDir)
	if err := os.MkdirAll(resetEpochSnap, 0o755); err != nil {
		t.Fatal(err)
	}
	resetEpochDB, err := rawdb.NewPebbleDB(resetEpochChain, 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	if err := resetEpochDB.Close(); err != nil {
		t.Fatal(err)
	}
	seedV6History(t, resetEpochSnap)
	resetManifest, err := statesnapshots.LoadProductionManifest(resetEpochSnap)
	if err != nil {
		t.Fatal(err)
	}
	resetManifest.HistoryStagingResetEpoch = 2
	resetManifest.Generation++
	if err := statesnapshots.PublishManifest(resetEpochSnap, resetManifest); err != nil {
		t.Fatal(err)
	}
	if _, err := runCmd("snapshot", "upgrade-history-v7", "--datadir", resetEpochDataDir, "--yes"); err == nil || !strings.Contains(err.Error(), "historyStagingResetEpoch=2") {
		t.Fatalf("NEW-01: expected offline upgrade to refuse HistoryStagingResetEpoch != 0, got err=%v", err)
	}
}

func TestStageD_EventLogV8CLIAndTxHashResolver(t *testing.T) {
	// 1. --snapshot.event-log.version accepts 8 while keeping default V6.
	verDefault, err := snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, nil))
	if err != nil || verDefault != statesnapshots.EventLogSegmentV6Version {
		t.Fatalf("default event-log version = %d/%v, want V6", verDefault, err)
	}
	ver7, err := snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, []string{"--snapshot.event-log.version", "7"}))
	if err != nil || ver7 != statesnapshots.EventLogSegmentV7Version {
		t.Fatalf("event-log version 7 = %d/%v, want V7", ver7, err)
	}
	ver8, err := snapshotEventLogBuildVersion(makeSnapshotRestoreTestContext(t, []string{"--snapshot.event-log.version", "8"}))
	if err != nil || ver8 != statesnapshots.EventLogSegmentV8Version {
		t.Fatalf("event-log version 8 = %d/%v, want V8", ver8, err)
	}

	// 2. Seed blocks spanning >2 freezer frames (blocks 1..150, crossing 64-block
	//    frame boundaries 0, 1, 2) with event logs, build V6 and V7 segments,
	//    upgrade via `gtron snapshot upgrade-event-logs-v8`, and verify
	//    end-to-end Manager read hydration via NewChainDBEventLogTxHashResolver!
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	snapDir := filepath.Join(root, "snapshots")
	seedCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--snapshot.dir", snapDir,
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	db, err := openPebbleDB(seedCtx, chainDataDir(dataDir))
	if err != nil {
		t.Fatalf("openPebbleDB: %v", err)
	}
	chainDB := rawdb.NewChainDB(db, nil)

	addr := []byte{0x41, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01, 0x02, 0x03, 0x04, 0x05}
	topic := common.Hash{0x42}
	wantTxHashes := make(map[uint64]map[uint64]common.Hash)
	wantBlockHashes := make(map[uint64]common.Hash)

	const totalBlocks = uint64(150)
	for height := uint64(1); height <= totalBlocks; height++ {
		blk, txHash, _ := snapshotCmdBlockWithTx(t, height)
		if err := rawdb.WriteBlock(db, blk); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		wantBlockHashes[height] = blk.Hash()
		wantTxHashes[height] = map[uint64]common.Hash{0: txHash}
		if err := rawdb.WriteTransactionInfosByBlock(db, height, []*corepb.TransactionInfo{{
			Id:          txHash[:],
			BlockNumber: int64(height),
			Log: []*corepb.TransactionInfo_Log{{
				Address: addr,
				Topics:  [][]byte{topic[:]},
				Data:    []byte{byte(height)},
			}},
		}}); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
	}

	// Build 3 segments: [1,50] V6, [51,100] V7, [101,150] V7.
	agg := statesnapshots.NewAggregator(snapDir)
	if _, err := agg.BuildEventLogsWithBuildOptions(chainDB, 1, 50, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV6Version}); err != nil {
		_ = db.Close()
		t.Fatalf("build V6 [1,50]: %v", err)
	}
	if _, err := agg.BuildEventLogsWithBuildOptions(chainDB, 51, 100, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV7Version}); err != nil {
		_ = db.Close()
		t.Fatalf("build V7 [51,100]: %v", err)
	}
	if _, err := agg.BuildEventLogsWithBuildOptions(chainDB, 101, 150, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV7Version}); err != nil {
		_ = db.Close()
		t.Fatalf("build V7 [101,150]: %v", err)
	}
	// Close Pebble before invoking offline CLI commands (which acquire exclusive read-only DB lock).
	if err := db.Close(); err != nil {
		t.Fatalf("close seed db: %v", err)
	}

	runCLI := func(args ...string) (string, error) {
		var buf bytes.Buffer
		app := cli.NewApp()
		app.Writer = &buf
		app.ErrWriter = &buf
		app.Commands = []*cli.Command{snapshotCommand()}
		err := app.Run(append([]string{"gtron"}, args...))
		return buf.String(), err
	}

	// P2-D07: Negative --max-segments MUST fail closed immediately.
	if _, err := runCLI("snapshot", "upgrade-event-logs-v8", "--snapshot.dir", snapDir, "--max-segments", "-1"); err == nil {
		t.Fatal("expected error for negative --max-segments")
	}

	// P1-3: Destructive --yes on a detached --snapshot.dir without --datadir/chaindata
	// MUST fail closed unless --retain-obsolete is specified!
	if _, err := runCLI("snapshot", "upgrade-event-logs-v8", "--snapshot.dir", snapDir, "--yes"); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
		t.Fatalf("detached destructive upgrade = %v, want TxHashResolver fail-closed error", err)
	}

	// Dry-run by default (and with --dry-run --yes).
	dryOut, err := runCLI("snapshot", "upgrade-event-logs-v8", "--snapshot.dir", snapDir, "--json")
	if err != nil {
		t.Fatalf("upgrade-event-logs-v8 dry-run: %v\n%s", err, dryOut)
	}
	var dryRes statesnapshots.EventLogV8UpgradeResult
	if err := json.Unmarshal([]byte(dryOut), &dryRes); err != nil {
		t.Fatalf("decode dry-run JSON: %v\nraw=%s", err, dryOut)
	}
	if !dryRes.DryRun || dryRes.TotalSegments != 3 || dryRes.EligibleSegments != 3 || dryRes.Upgraded != 0 {
		t.Fatalf("unexpected dry-run result: %+v", dryRes)
	}

	dryExplicitOut, err := runCLI("snapshot", "upgrade-event-logs-v8", "--snapshot.dir", snapDir, "--yes", "--dry-run", "--json")
	if err != nil {
		t.Fatalf("upgrade-event-logs-v8 --yes --dry-run: %v", err)
	}
	var dryExplicit statesnapshots.EventLogV8UpgradeResult
	if err := json.Unmarshal([]byte(dryExplicitOut), &dryExplicit); err != nil {
		t.Fatalf("decode explicit dry-run JSON: %v", err)
	}
	if !dryExplicit.DryRun || dryExplicit.Upgraded != 0 {
		t.Fatalf("--dry-run must override --yes: %+v", dryExplicit)
	}

	// Partial apply (--max-segments 1 --retain-obsolete --yes --json) works even on detached snapshot dir.
	partOut, err := runCLI("snapshot", "upgrade-event-logs-v8", "--snapshot.dir", snapDir, "--workers", "2", "--max-segments", "1", "--retain-obsolete", "--yes", "--json")
	if err != nil {
		t.Fatalf("upgrade-event-logs-v8 partial: %v\n%s", err, partOut)
	}
	// Strip any progress stderr lines written to combined buf before JSON starts.
	jsonStart := strings.Index(partOut, "{")
	if jsonStart < 0 {
		t.Fatalf("no JSON in partial output: %s", partOut)
	}
	var partRes statesnapshots.EventLogV8UpgradeResult
	if err := json.Unmarshal([]byte(partOut[jsonStart:]), &partRes); err != nil {
		t.Fatalf("decode partial JSON: %v\nraw=%s", err, partOut)
	}
	if partRes.DryRun || partRes.Upgraded != 1 || partRes.RemainingEligible != 2 || partRes.DeletedFiles != 0 {
		t.Fatalf("unexpected partial result: %+v", partRes)
	}

	// Full destructive apply WITH --datadir so CLI opens read-only Pebble+Freezer,
	// verifies block-body anchor recoverability, upgrades remaining 2 segments,
	// AND cleans up both the 2 newly replaced files and the 1 retained retired file!
	fullOut, err := runCLI("snapshot", "upgrade-event-logs-v8", "--datadir", dataDir, "--snapshot.dir", snapDir, "--workers", "4", "--yes", "--json")
	if err != nil {
		t.Fatalf("upgrade-event-logs-v8 full: %v\n%s", err, fullOut)
	}
	jsonStart = strings.Index(fullOut, "{")
	if jsonStart < 0 {
		t.Fatalf("no JSON in full output: %s", fullOut)
	}
	var fullRes statesnapshots.EventLogV8UpgradeResult
	if err := json.Unmarshal([]byte(fullOut[jsonStart:]), &fullRes); err != nil {
		t.Fatalf("decode full JSON: %v\nraw=%s", err, fullOut)
	}
	if fullRes.DryRun || fullRes.Upgraded != 2 || fullRes.RemainingEligible != 0 || fullRes.DeletedFiles != 3 || fullRes.RetiredTrimmed != 3 {
		t.Fatalf("unexpected full result: %+v", fullRes)
	}

	// 3. Reopen read-only DB and test NewChainDBEventLogTxHashResolver directly
	//    (inline single-frame, parallel multi-frame across frames 0/1/2,
	//    fail-closed wrong BlockHash, missing block, and bad txIndex).
	roDB, err := rawdb.NewPebbleDBReadOnly(chainDataDir(dataDir), 16, 64)
	if err != nil {
		t.Fatalf("reopen read-only db: %v", err)
	}
	defer roDB.Close()
	roChainDB := rawdb.NewChainDB(roDB, nil)
	resolver := statesnapshots.NewChainDBEventLogTxHashResolver(roChainDB)

	// Single-frame inline resolution (blocks 1 and 5 in frame 0).
	singleGot, err := resolver.ResolveBlockTxHashes(context.Background(), []statesnapshots.EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: wantBlockHashes[1], TxIndices: []uint64{0}},
		{BlockNum: 5, BlockHash: wantBlockHashes[5], TxIndices: []uint64{0}},
	})
	if err != nil {
		t.Fatalf("single-frame resolve: %v", err)
	}
	if singleGot[1][0] != wantTxHashes[1][0] || singleGot[5][0] != wantTxHashes[5][0] {
		t.Fatalf("single-frame hash mismatch: got=%v", singleGot)
	}

	// Multi-frame parallel resolution (frames 0, 1, 2: blocks 2, 65, 130, 150).
	multiGot, err := resolver.ResolveBlockTxHashes(context.Background(), []statesnapshots.EventLogBlockTxHashRequest{
		{BlockNum: 2, BlockHash: wantBlockHashes[2], TxIndices: []uint64{0}},
		{BlockNum: 65, BlockHash: wantBlockHashes[65], TxIndices: []uint64{0}},
		{BlockNum: 130, BlockHash: wantBlockHashes[130], TxIndices: []uint64{0}},
		{BlockNum: 150, BlockHash: wantBlockHashes[150], TxIndices: []uint64{0}},
	})
	if err != nil {
		t.Fatalf("multi-frame resolve: %v", err)
	}
	for _, b := range []uint64{2, 65, 130, 150} {
		if multiGot[b][0] != wantTxHashes[b][0] {
			t.Fatalf("block %d hash = %x, want %x", b, multiGot[b][0], wantTxHashes[b][0])
		}
	}

	// Fail closed on zero BlockHash, wrong BlockHash, missing block, and out-of-range txIndex.
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []statesnapshots.EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: common.Hash{}, TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "zero expected block hash") {
		t.Fatalf("expected zero expected block hash error, got %v", err)
	}
	badBH := wantBlockHashes[1]
	badBH[31] ^= 0xff
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []statesnapshots.EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: badBH, TxIndices: []uint64{0}},
	}); err == nil || !strings.Contains(err.Error(), "block hash mismatch") {
		t.Fatalf("expected block hash mismatch error, got %v", err)
	}
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []statesnapshots.EventLogBlockTxHashRequest{
		{BlockNum: 9999, BlockHash: common.Hash{0x99}, TxIndices: []uint64{0}},
	}); err == nil {
		t.Fatal("expected error for missing block 9999")
	}
	if _, err := resolver.ResolveBlockTxHashes(context.Background(), []statesnapshots.EventLogBlockTxHashRequest{
		{BlockNum: 1, BlockHash: wantBlockHashes[1], TxIndices: []uint64{5}},
	}); err == nil {
		t.Fatal("expected error for out-of-range txIndex 5")
	}

	// 4. End-to-end Manager read over the upgraded V8 segments!
	mgr, err := statesnapshots.OpenManager(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Without resolver -> fails closed!
	if err := mgr.IterateEventLogs(1, totalBlocks, statesnapshots.EventLogFilter{}, func(statesnapshots.EventLog) (bool, error) { return true, nil }); err == nil {
		t.Fatal("expected V8 Manager read without resolver to fail closed")
	}

	// With resolver -> returns all 150 logs with exact canonical txHashes!
	mgr.SetEventLogTxHashResolver(resolver)
	gotCount := uint64(0)
	covered, err := mgr.IterateCoveredEventLogs(1, totalBlocks, statesnapshots.EventLogFilter{
		Topics: [][]common.Hash{{topic}},
	}, func(row statesnapshots.EventLog) (bool, error) {
		gotCount++
		if row.BlockNum != gotCount {
			return false, fmt.Errorf("unexpected block %d want %d", row.BlockNum, gotCount)
		}
		if row.TxHash != wantTxHashes[row.BlockNum][row.TxIndex] {
			return false, fmt.Errorf("block %d txHash = %x, want %x", row.BlockNum, row.TxHash, wantTxHashes[row.BlockNum][row.TxIndex])
		}
		return true, nil
	})
	if err != nil || !covered || gotCount != totalBlocks {
		t.Fatalf("end-to-end V8 Manager read: covered=%v count=%d err=%v", covered, gotCount, err)
	}
}

func TestSnapshotUpgradeEventLogsV8SymlinkedChaindataUsesLogicalAncient(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "datadir")
	gtronDir := filepath.Join(dataDir, "gtron")
	externalDir := filepath.Join(root, "external")
	realChaindata := filepath.Join(externalDir, "chaindata")
	decoyAncient := filepath.Join(externalDir, "ancient")
	logicalAncient := ancientDataDir(dataDir)
	snapDir := stateSnapshotsDir(dataDir)

	if err := os.MkdirAll(gtronDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(externalDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Create real Pebble chaindata at external/chaindata with NO block bodies
	// (simulating blocks already frozen and pruned from hot Pebble!), and point
	// <datadir>/gtron/chaindata as a symlink -> external/chaindata.
	seedCtx := makeSnapshotRestoreTestContext(t, []string{
		"--datadir", dataDir,
		"--dev",
		"--witness.key", snapshotTestWitnessKey,
	})
	extDB, err := openPebbleDB(seedCtx, realChaindata)
	if err != nil {
		t.Fatalf("open external PebbleDB: %v", err)
	}
	if err := extDB.Close(); err != nil {
		t.Fatalf("close external PebbleDB: %v", err)
	}
	if err := os.Symlink(realChaindata, chainDataDir(dataDir)); err != nil {
		t.Fatalf("symlink chaindata: %v", err)
	}

	// Put an EMPTY decoy ancient freezer next to the symlink target
	// (external/ancient) so following the symlink would fail to find blocks!
	decoyFz := openSnapshotCmdFreezer(t, decoyAncient)
	if err := decoyFz.Close(); err != nil {
		t.Fatalf("close decoy freezer: %v", err)
	}

	// Populate the REAL frozen blocks [0..20] ONLY in logical <datadir>/gtron/ancient!
	addr := []byte{0x41, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30, 0x31, 0x32, 0x33, 0x34}
	topic := common.Hash{0x77}
	memSource := rawdb.NewMemoryChainDB()
	var freezerRows []snapshotCmdFreezerRow
	genesisBlock := snapshotCmdBlock(0)
	freezerRows = append(freezerRows, snapshotCmdFreezerRow{block: genesisBlock})
	wantTxHashes := make(map[uint64]common.Hash)
	for h := uint64(1); h <= 20; h++ {
		blk, txHash, _ := snapshotCmdBlockWithTx(t, h)
		wantTxHashes[h] = txHash
		freezerRows = append(freezerRows, snapshotCmdFreezerRow{block: blk})
		if err := rawdb.WriteBlock(memSource, blk); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(memSource, h, []*corepb.TransactionInfo{{
			Id:          txHash[:],
			BlockNumber: int64(h),
			Log: []*corepb.TransactionInfo_Log{{
				Address: addr,
				Topics:  [][]byte{topic[:]},
				Data:    []byte{byte(h)},
			}},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	realFz := openSnapshotCmdFreezer(t, logicalAncient)
	appendSnapshotCmdFreezerRows(t, realFz, freezerRows)
	if err := realFz.Close(); err != nil {
		t.Fatalf("close logical ancient freezer: %v", err)
	}

	// Build two V7 segments [1,10] and [11,20] in <datadir>/gtron/state-snapshots.
	agg := statesnapshots.NewAggregator(snapDir)
	if _, err := agg.BuildEventLogsWithBuildOptions(memSource, 1, 10, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV7Version}); err != nil {
		t.Fatalf("build V7 [1,10]: %v", err)
	}
	if _, err := agg.BuildEventLogsWithBuildOptions(memSource, 11, 20, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV7Version}); err != nil {
		t.Fatalf("build V7 [11,20]: %v", err)
	}

	runCLI := func(args ...string) (string, error) {
		var buf bytes.Buffer
		app := cli.NewApp()
		app.Writer = &buf
		app.ErrWriter = &buf
		app.Commands = []*cli.Command{snapshotCommand()}
		err := app.Run(append([]string{"gtron"}, args...))
		return buf.String(), err
	}

	// P2-04: Destructive upgrade-event-logs-v8 with symlinked chaindata MUST
	// open logical <datadir>/gtron/ancient (not external/ancient), verify 100%
	// recoverability of all 20 frozen blocks, upgrade both segments, and delete
	// obsolete V7 files!
	upOut, err := runCLI("snapshot", "upgrade-event-logs-v8", "--datadir", dataDir, "--workers", "2", "--yes", "--json")
	if err != nil {
		t.Fatalf("upgrade-event-logs-v8 with symlinked chaindata: %v\n%s", err, upOut)
	}
	jsonStart := strings.Index(upOut, "{")
	if jsonStart < 0 {
		t.Fatalf("missing JSON in output: %s", upOut)
	}
	var upRes statesnapshots.EventLogV8UpgradeResult
	if err := json.Unmarshal([]byte(upOut[jsonStart:]), &upRes); err != nil {
		t.Fatalf("decode JSON: %v\n%s", err, upOut)
	}
	if upRes.Upgraded != 2 || upRes.DeletedFiles != 2 || upRes.RetiredTrimmed != 2 {
		t.Fatalf("unexpected symlinked upgrade result: %+v", upRes)
	}
	upCache := statesnapshots.NewChainFreezerVerificationCache(snapDir)
	if err := upCache.LoadError(); err != nil {
		t.Fatalf("reload verification cache after upgrade-event-logs-v8: %v", err)
	}
	if stats := upCache.Stats(); stats.EventEntries != 2 {
		t.Fatalf("upgrade-event-logs-v8 verification cache EventEntries = %d, want 2", stats.EventEntries)
	}

	// P1-01 CLI + P2-04: compact-event-logs --snapshot.event-log.version 8
	// fails closed destructively on a detached snapshot dir without chaindata,
	// and succeeds with --datadir using symlinked chaindata + logical ancient!
	detachedSnapDir := filepath.Join(root, "detached-snapshots")
	aggDetached := statesnapshots.NewAggregator(detachedSnapDir)
	if _, err := aggDetached.BuildEventLogsWithBuildOptions(memSource, 1, 10, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV6Version}); err != nil {
		t.Fatal(err)
	}
	if _, err := aggDetached.BuildEventLogsWithBuildOptions(memSource, 11, 20, statesnapshots.EventLogBuildOptions{Version: statesnapshots.EventLogSegmentV7Version}); err != nil {
		t.Fatal(err)
	}
	if _, err := runCLI("snapshot", "compact-event-logs", "--snapshot.dir", detachedSnapDir, "--snapshot.event-log.version", "8", "--target-blocks", "64"); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
		t.Fatalf("detached destructive compact-event-logs V8 = %v, want TxHashResolver error", err)
	}
	if _, err := runCLI("snapshot", "compact-event-logs", "--datadir", dataDir, "--snapshot.dir", detachedSnapDir, "--snapshot.event-log.version", "8", "--target-blocks", "64"); err != nil {
		t.Fatalf("datadir-backed compact-event-logs V8 with symlinked chaindata + logical ancient: %v", err)
	}
	// Verify compacted V8 segment reads back bit-exact via logical ancient AND hits persistent verification cache!
	roKV, err := rawdb.NewPebbleDBReadOnly(chainDataDir(dataDir), 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer roKV.Close()
	roAncient, closeAncient, err := openReadOnlyAncientReaderAtPath(logicalAncient)
	if err != nil {
		t.Fatal(err)
	}
	defer closeAncient()
	roChainDB := rawdb.NewChainDB(roKV, roAncient)
	upMgr, err := statesnapshots.OpenManagerWithChainVerificationCache(snapDir, upCache)
	if err != nil {
		t.Fatal(err)
	}
	defer upMgr.Close()
	upMgr.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(roChainDB))
	var upBlocks uint64
	if covered, err := upMgr.IterateCoveredEventLogs(1, 20, statesnapshots.EventLogFilter{}, func(statesnapshots.EventLog) (bool, error) {
		upBlocks++
		return true, nil
	}); err != nil || !covered || upBlocks != 20 {
		t.Fatalf("read upgraded V8 via logical ancient: covered=%v count=%d err=%v", covered, upBlocks, err)
	}
	if stats := upCache.Stats(); stats.EventFullVerified != 0 || stats.EventPersistentHits != 2 {
		t.Fatalf("upgraded V8 verification cache stats = %+v, want full=0 persistent_hits=2", stats)
	}

	compCache := statesnapshots.NewChainFreezerVerificationCache(detachedSnapDir)
	if err := compCache.LoadError(); err != nil {
		t.Fatalf("reload verification cache after V8 compaction: %v", err)
	}
	if stats := compCache.Stats(); stats.EventEntries != 1 {
		t.Fatalf("compacted V8 verification cache EventEntries = %d, want 1", stats.EventEntries)
	}
	mgr, err := statesnapshots.OpenManagerWithChainVerificationCache(detachedSnapDir, compCache)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetEventLogTxHashResolver(statesnapshots.NewChainDBEventLogTxHashResolver(roChainDB))
	var gotBlocks uint64
	if covered, err := mgr.IterateCoveredEventLogs(1, 20, statesnapshots.EventLogFilter{}, func(row statesnapshots.EventLog) (bool, error) {
		gotBlocks++
		if row.TxHash != wantTxHashes[row.BlockNum] {
			return false, fmt.Errorf("block %d txHash mismatch: got %x want %x", row.BlockNum, row.TxHash, wantTxHashes[row.BlockNum])
		}
		return true, nil
	}); err != nil || !covered || gotBlocks != 20 {
		t.Fatalf("read compacted V8 via logical ancient: covered=%v count=%d err=%v", covered, gotBlocks, err)
	}
	if stats := compCache.Stats(); stats.EventFullVerified != 0 || stats.EventPersistentHits != 1 {
		t.Fatalf("compacted V8 verification cache stats = %+v, want full=0 persistent_hits=1", stats)
	}
}

func TestSnapshotPass3EventLogV8LockAndColdRebuildRegressions(t *testing.T) {
	runCLI := func(args ...string) (string, error) {
		var buf bytes.Buffer
		app := cli.NewApp()
		app.Writer = &buf
		app.ErrWriter = &buf
		app.Commands = []*cli.Command{snapshotCommand()}
		err := app.Run(append([]string{"gtron"}, args...))
		return buf.String(), err
	}

	addr := []byte{0x41, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3a, 0x3b, 0x3c, 0x3d, 0x3e, 0x3f, 0x40, 0x41, 0x42, 0x43, 0x44}
	topic := common.Hash{0x88}

	seedNode := func(t *testing.T, dataDir string, blocks uint64, freezeOnly bool) (map[uint64]common.Hash, *rawdb.ChainDB) {
		t.Helper()
		seedCtx := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", dataDir,
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		db, err := openPebbleDB(seedCtx, chainDataDir(dataDir))
		if err != nil {
			t.Fatalf("openPebbleDB: %v", err)
		}
		memSource := rawdb.NewMemoryChainDB()
		var fzRows []snapshotCmdFreezerRow
		fzRows = append(fzRows, snapshotCmdFreezerRow{block: snapshotCmdBlock(0)})
		wantTxHashes := make(map[uint64]common.Hash)
		for h := uint64(1); h <= blocks; h++ {
			blk, txHash, _ := snapshotCmdBlockWithTx(t, h)
			wantTxHashes[h] = txHash
			fzRows = append(fzRows, snapshotCmdFreezerRow{block: blk})
			if err := rawdb.WriteBlock(memSource, blk); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			if !freezeOnly {
				if err := rawdb.WriteBlock(db, blk); err != nil {
					_ = db.Close()
					t.Fatal(err)
				}
			}
			if err := rawdb.WriteTransactionInfosByBlock(memSource, h, []*corepb.TransactionInfo{{
				Id:          txHash[:],
				BlockNumber: int64(h),
				Log: []*corepb.TransactionInfo_Log{{
					Address: addr,
					Topics:  [][]byte{topic[:]},
					Data:    []byte{byte(h)},
				}},
			}}); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close seeded db: %v", err)
		}
		if freezeOnly {
			fz := openSnapshotCmdFreezer(t, ancientDataDir(dataDir))
			appendSnapshotCmdFreezerRows(t, fz, fzRows)
			if err := fz.Close(); err != nil {
				t.Fatalf("close seeded freezer: %v", err)
			}
		}
		return wantTxHashes, memSource
	}

	t.Run("Item1a_P0_SymlinkedStateSnapshotsLocksOwningNodeAChaindata", func(t *testing.T) {
		root, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		nodeADir := filepath.Join(root, "nodeA")
		nodeBDir := filepath.Join(root, "nodeB")
		_, memSrc := seedNode(t, nodeADir, 10, false)
		if _, err := statesnapshots.NewAggregator(stateSnapshotsDir(nodeADir)).BuildEventLogsWithBuildOptions(memSrc, 1, 10, statesnapshots.EventLogBuildOptions{
			Version: statesnapshots.EventLogSegmentV7Version,
		}); err != nil {
			t.Fatal(err)
		}
		// nodeB has its own chaindata, but its gtron/state-snapshots symlinks to nodeA's!
		seedNode(t, nodeBDir, 10, false)
		if err := os.MkdirAll(filepath.Dir(stateSnapshotsDir(nodeBDir)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(stateSnapshotsDir(nodeADir), stateSnapshotsDir(nodeBDir)); err != nil {
			t.Fatalf("symlink state-snapshots: %v", err)
		}

		// 1) While live Node A holds nodeA/gtron/chaindata/LOCK, running with
		//    ONLY --datadir nodeB (no --snapshot.dir) MUST fail closed!
		liveA, err := openPebbleDB(makeSnapshotRestoreTestContext(t, []string{"--datadir", nodeADir}), chainDataDir(nodeADir))
		if err != nil {
			t.Fatalf("open live nodeA db: %v", err)
		}
		if _, err := runCLI("snapshot", "upgrade-event-logs-v8", "--datadir", nodeBDir, "--yes"); err == nil || !strings.Contains(err.Error(), "exclusive database lock") {
			_ = liveA.Close()
			t.Fatalf("symlinked state-snapshots bypassed live nodeA Pebble lock: err=%v", err)
		}

		// 2) Write HistoryStagingIdentity into nodeA's chaindata and close liveA:
		//    running with ONLY --datadir nodeB MUST STILL detect nodeA's staged
		//    history identity and refuse offline mutation!
		stageDB, err := openPebbleDB(makeSnapshotRestoreTestContext(t, []string{"--datadir", nodeADir}), filepath.Join(root, "nodeA-stage"))
		if err != nil {
			_ = liveA.Close()
			t.Fatalf("open stage db: %v", err)
		}
		stagingMgr, err := rawdb.NewHistoryStagingManager(liveA, stageDB, rawdb.HistoryStagingIdentity{
			Version:     rawdb.HistoryStagingFormatVersion,
			GenesisHash: common.Hash{0x01},
			NetworkID:   1,
			SourceID:    [32]byte{0x02},
			TargetID:    [32]byte{0x03},
		})
		if err != nil {
			_ = stageDB.Close()
			_ = liveA.Close()
			t.Fatalf("create staging manager for nodeA: %v", err)
		}
		if err := stagingMgr.Initialize(context.Background()); err != nil {
			_ = stageDB.Close()
			_ = liveA.Close()
			t.Fatalf("initialize staging identity in nodeA: %v", err)
		}
		if err := stageDB.Close(); err != nil {
			_ = liveA.Close()
			t.Fatal(err)
		}
		if err := liveA.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := runCLI("snapshot", "upgrade-event-logs-v8", "--datadir", nodeBDir, "--yes"); err == nil || !strings.Contains(err.Error(), "staged history inventory") {
			t.Fatalf("symlinked state-snapshots bypassed nodeA staging identity check: err=%v", err)
		}
	})

	t.Run("Item1b_P1_RelativeDatadirAndAbsoluteSymlinkSnapshotDirNoSelfDeadlock", func(t *testing.T) {
		root := t.TempDir()
		nodeDir := filepath.Join(root, "relnode")
		_, memSrc := seedNode(t, nodeDir, 10, false)
		if _, err := statesnapshots.NewAggregator(stateSnapshotsDir(nodeDir)).BuildEventLogsWithBuildOptions(memSrc, 1, 10, statesnapshots.EventLogBuildOptions{
			Version: statesnapshots.EventLogSegmentV7Version,
		}); err != nil {
			t.Fatal(err)
		}
		absSnapTarget, err := filepath.Abs(stateSnapshotsDir(nodeDir))
		if err != nil {
			t.Fatal(err)
		}
		snapLink := filepath.Join(root, "snap-link")
		if err := os.Symlink(absSnapTarget, snapLink); err != nil {
			t.Fatal(err)
		}
		origWD, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chdir(root); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chdir(origWD) }()

		out, err := runCLI("snapshot", "upgrade-event-logs-v8", "--datadir", "./relnode", "--snapshot.dir", "./snap-link", "--yes", "--json")
		if err != nil {
			t.Fatalf("relative --datadir + absolute symlink --snapshot.dir failed (self-deadlock?): %v\n%s", err, out)
		}
		jsonStart := strings.Index(out, "{")
		if jsonStart < 0 {
			t.Fatalf("missing JSON in output: %s", out)
		}
		var upRes statesnapshots.EventLogV8UpgradeResult
		if err := json.Unmarshal([]byte(out[jsonStart:]), &upRes); err != nil {
			t.Fatalf("decode JSON: %v\n%s", err, out)
		}
		if upRes.Upgraded != 1 || upRes.DeletedFiles != 1 {
			t.Fatalf("unexpected upgrade result: %+v", upRes)
		}
	})

	t.Run("Item1c_P2_AliasDirSymlinkingChaindataAndSnapshotsFallsBackToResolvedAncient", func(t *testing.T) {
		root := t.TempDir()
		realDir := filepath.Join(root, "real")
		aliasDir := filepath.Join(root, "alias")
		// Freeze blocks ONLY into real/gtron/ancient (empty Pebble in real/gtron/chaindata).
		_, memSrc := seedNode(t, realDir, 10, true)
		if _, err := statesnapshots.NewAggregator(stateSnapshotsDir(realDir)).BuildEventLogsWithBuildOptions(memSrc, 1, 10, statesnapshots.EventLogBuildOptions{
			Version: statesnapshots.EventLogSegmentV7Version,
		}); err != nil {
			t.Fatal(err)
		}
		// Alias dir symlinks BOTH chaindata and state-snapshots, with NO alias/gtron/ancient!
		aliasGtron := filepath.Join(aliasDir, "gtron")
		if err := os.MkdirAll(aliasGtron, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(chainDataDir(realDir), chainDataDir(aliasDir)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(stateSnapshotsDir(realDir), stateSnapshotsDir(aliasDir)); err != nil {
			t.Fatal(err)
		}

		out, err := runCLI("snapshot", "upgrade-event-logs-v8", "--datadir", aliasDir, "--yes", "--json")
		if err != nil {
			t.Fatalf("alias dir fallback to resolved ancient failed: %v\n%s", err, out)
		}
		jsonStart := strings.Index(out, "{")
		if jsonStart < 0 {
			t.Fatalf("missing JSON in output: %s", out)
		}
		var upRes statesnapshots.EventLogV8UpgradeResult
		if err := json.Unmarshal([]byte(out[jsonStart:]), &upRes); err != nil {
			t.Fatalf("decode JSON: %v\n%s", err, out)
		}
		if upRes.Upgraded != 1 || upRes.DeletedFiles != 1 {
			t.Fatalf("unexpected alias upgrade result: %+v", upRes)
		}
	})

	t.Run("Item2_P1_06_And_P2_09_ColdRebuildEventLogsAndDerivedIndexes", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "datadir")
		snapDir := filepath.Join(root, "snapshot")
		toBlock := uint64(rawdb.SectionBloomBlockPerSection - 1)

		// Build a full cold derived snapshot set (balance traces, section blooms,
		// and V7 event logs) over [0, toBlock], with blocks stored in dataDir's Pebble.
		memSrc := rawdb.NewMemoryChainDB()
		seedCtx := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", dataDir,
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		db, err := openPebbleDB(seedCtx, chainDataDir(dataDir))
		if err != nil {
			t.Fatal(err)
		}
		block1, tx1Hash, _ := snapshotCmdBlockWithTx(t, 1)
		for b := uint64(0); b <= toBlock; b++ {
			blk := snapshotCmdBlock(b)
			if b == 1 {
				blk = block1
			}
			if err := rawdb.WriteBlock(memSrc, blk); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			if err := rawdb.WriteBlock(db, blk); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			if err := rawdb.WriteBlockBalanceTrace(memSrc, int64(b), &contractpb.BlockBalanceTrace{
				BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{Number: int64(b)},
				Timestamp:       int64(1000 + b),
			}); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteTransactionInfosByBlock(memSrc, 1, []*corepb.TransactionInfo{{
			Id:          tx1Hash[:],
			BlockNumber: 1,
			Log: []*corepb.TransactionInfo_Log{{
				Address: addr,
				Topics:  [][]byte{topic[:]},
				Data:    []byte{0x99},
			}},
		}}); err != nil {
			t.Fatal(err)
		}
		bloomRow := snapshotCmdSectionBloomEncodedBit(t, 17)
		if err := rawdb.WriteSectionBloom(memSrc, 0, 7, bloomRow); err != nil {
			t.Fatal(err)
		}

		agg := statesnapshots.NewAggregator(snapDir)
		if _, err := agg.BuildDerivedIndexes(memSrc, 0, toBlock, statesnapshots.AggregatorBuildDerivedOptions{
			BalanceTraces:   true,
			SectionBlooms:   true,
			EventLogs:       true,
			EventLogVersion: statesnapshots.EventLogSegmentV7Version,
		}); err != nil {
			t.Fatalf("seed derived snapshots: %v", err)
		}
		mSeed, err := statesnapshots.LoadProductionManifest(snapDir)
		if err != nil {
			t.Fatal(err)
		}

		// P1-06: build-event-logs --from-cold --snapshot.event-log.version 8
		// WITHOUT chaindata (empty detached datadir) MUST fail closed!
		emptyDataDir := filepath.Join(root, "empty-datadir")
		ctxDetachedV8 := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", emptyDataDir,
			"--snapshot.dir", snapDir,
			"--snapshot.from-block", "0",
			"--snapshot.to-block", fmt.Sprintf("%d", toBlock),
			"--snapshot.from-cold",
			"--snapshot.event-log.version", "8",
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		if err := snapshotBuildEventLogsCmd(ctxDetachedV8); err == nil || !strings.Contains(err.Error(), "TxHashResolver") {
			t.Fatalf("P1-06 detached build-event-logs --from-cold V8 err = %v, want TxHashResolver error", err)
		}
		// With valid --datadir (complete chaindata), build-event-logs --from-cold V8 SUCCEEDS!
		ctxBackedV8 := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", dataDir,
			"--snapshot.dir", snapDir,
			"--snapshot.from-block", "0",
			"--snapshot.to-block", fmt.Sprintf("%d", toBlock),
			"--snapshot.from-cold",
			"--snapshot.event-log.version", "8",
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		if err := snapshotBuildEventLogsCmd(ctxBackedV8); err != nil {
			t.Fatalf("P1-06 datadir-backed build-event-logs --from-cold V8: %v", err)
		}
		mAfterV8, err := statesnapshots.LoadProductionManifest(snapDir)
		if err != nil {
			t.Fatal(err)
		}
		if mAfterV8.Generation <= mSeed.Generation {
			t.Fatalf("expected generation bump after V8 cold build: before=%d after=%d", mSeed.Generation, mAfterV8.Generation)
		}

		// P2-09: Now active event-log segment is V8!
		// Running build-derived-indexes --from-cold (default V6 writer) WITHOUT
		// chaindata MUST fail closed BEFORE publishing balance traces or section
		// blooms (manifest generation MUST stay unchanged)!
		ctxDerivedNoDB := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", emptyDataDir,
			"--snapshot.dir", snapDir,
			"--snapshot.from-block", "0",
			"--snapshot.to-block", fmt.Sprintf("%d", toBlock),
			"--snapshot.from-cold",
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		if err := snapshotBuildDerivedIndexesCmd(ctxDerivedNoDB); err == nil || !strings.Contains(err.Error(), "requires a txHash resolver") {
			t.Fatalf("P2-09 detached build-derived-indexes --from-cold on V8 err = %v, want requires a txHash resolver", err)
		}
		mStillV8, err := statesnapshots.LoadProductionManifest(snapDir)
		if err != nil {
			t.Fatal(err)
		}
		if mStillV8.Generation != mAfterV8.Generation {
			t.Fatalf("P2-09: manifest mutated (balance traces/section blooms published!) despite V8 preflight failure: before=%d after=%d", mAfterV8.Generation, mStillV8.Generation)
		}

		// P2-09: With complete --datadir chaindata, build-derived-indexes --from-cold
		// SUCCEEDS and rematerializes V6 event logs + balance traces + section blooms!
		ctxDerivedBacked := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", dataDir,
			"--snapshot.dir", snapDir,
			"--snapshot.from-block", "0",
			"--snapshot.to-block", fmt.Sprintf("%d", toBlock),
			"--snapshot.from-cold",
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		if err := snapshotBuildDerivedIndexesCmd(ctxDerivedBacked); err != nil {
			t.Fatalf("P2-09 datadir-backed build-derived-indexes --from-cold on V8: %v", err)
		}
		// Verify rematerialized V6 event log is readable WITHOUT a resolver and preserves tx1Hash!
		mgr, err := statesnapshots.OpenManager(snapDir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		var rows []rawdb.EventLog
		if err := mgr.IterateEventLogs(1, 1, rawdb.EventLogFilter{}, func(row rawdb.EventLog) (bool, error) {
			rows = append(rows, row)
			return true, nil
		}); err != nil {
			t.Fatalf("read rematerialized V6 event log without resolver: %v", err)
		}
		if len(rows) != 1 || rows[0].TxHash != tx1Hash {
			t.Fatalf("rematerialized V6 rows = %+v, want tx1Hash=%x", rows, tx1Hash)
		}
	})
}

func TestSnapshotPass4EventLogV8Regressions(t *testing.T) {
	runCLI := func(args ...string) (string, error) {
		var buf bytes.Buffer
		app := cli.NewApp()
		app.Writer = &buf
		app.ErrWriter = &buf
		app.Commands = []*cli.Command{snapshotCommand()}
		err := app.Run(append([]string{"gtron"}, args...))
		return buf.String(), err
	}

	addr := []byte{0x41, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f, 0x60, 0x61, 0x62, 0x63, 0x64}
	topic := common.Hash{0xaa}

	t.Run("P1_04_ColdRebuildReaderLockedToCanonicalResolvedDirThroughChainIdentity", func(t *testing.T) {
		root := t.TempDir()
		snapA := filepath.Join(root, "snapA")
		snapB := filepath.Join(root, "snapB")
		snapLink := filepath.Join(root, "snap-link")
		toBlock := uint64(rawdb.SectionBloomBlockPerSection - 1)

		if err := os.MkdirAll(snapB, 0o755); err != nil {
			t.Fatal(err)
		}
		// Seed snapA with valid derived indexes over [0, toBlock], leaving snapB EMPTY!
		memSrc := rawdb.NewMemoryChainDB()
		block1, tx1Hash, _ := snapshotCmdBlockWithTx(t, 1)
		for b := uint64(0); b <= toBlock; b++ {
			blk := snapshotCmdBlock(b)
			if b == 1 {
				blk = block1
			}
			if err := rawdb.WriteBlock(memSrc, blk); err != nil {
				t.Fatal(err)
			}
			if err := rawdb.WriteBlockBalanceTrace(memSrc, int64(b), &contractpb.BlockBalanceTrace{
				BlockIdentifier: &contractpb.BlockBalanceTrace_BlockIdentifier{Number: int64(b)},
				Timestamp:       int64(2000 + b),
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := rawdb.WriteTransactionInfosByBlock(memSrc, 1, []*corepb.TransactionInfo{{
			Id:          tx1Hash[:],
			BlockNumber: 1,
			Log: []*corepb.TransactionInfo_Log{{
				Address: addr,
				Topics:  [][]byte{topic[:]},
				Data:    []byte{0xaa},
			}},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteSectionBloom(memSrc, 0, 9, snapshotCmdSectionBloomEncodedBit(t, 19)); err != nil {
			t.Fatal(err)
		}
		if _, err := statesnapshots.NewAggregator(snapA).BuildDerivedIndexes(memSrc, 0, toBlock, statesnapshots.AggregatorBuildDerivedOptions{
			BalanceTraces:   true,
			SectionBlooms:   true,
			EventLogs:       true,
			EventLogVersion: statesnapshots.EventLogSegmentV7Version,
		}); err != nil {
			t.Fatalf("seed snapA: %v", err)
		}
		if err := os.Symlink(snapA, snapLink); err != nil {
			t.Fatal(err)
		}

		// Retarget snapLink -> snapB AFTER snapA's migration lock is acquired
		// and BEFORE opening the operational Manager! The command MUST:
		//   1. Hold snapA/.history-reference-migration.lock
		//   2. Read and publish strictly within canonical snapA (never escaping to empty snapB)
		//   3. Write chain identity into snapA (not snapB) while locked!
		prevHook := testAfterColdRebuildLockHook
		defer func() { testAfterColdRebuildLockHook = prevHook }()

		for _, tc := range []struct {
			name string
			run  func(ctx *cli.Context) error
		}{
			{name: "build-event-logs", run: snapshotBuildEventLogsCmd},
			{name: "build-derived-indexes", run: snapshotBuildDerivedIndexesCmd},
		} {
			// Reset snapLink -> snapA before each subcase.
			_ = os.Remove(snapLink)
			if err := os.Symlink(snapA, snapLink); err != nil {
				t.Fatal(err)
			}
			hookFired := false
			lockObservedHeld := false
			testAfterColdRebuildLockHook = func(suppliedDir, resolvedDir string) {
				hookFired = true
				probe := flock.New(filepath.Join(resolvedDir, ".history-reference-migration.lock"))
				locked, lErr := probe.TryLock()
				if lErr == nil && !locked {
					lockObservedHeld = true
				} else if locked {
					_ = probe.Unlock()
				}
				_ = os.Remove(snapLink)
				_ = os.Symlink(snapB, snapLink)
			}
			ctx := makeSnapshotRestoreTestContext(t, []string{
				"--datadir", filepath.Join(root, "empty-datadir"),
				"--snapshot.dir", snapLink,
				"--snapshot.from-block", "0",
				"--snapshot.to-block", fmt.Sprintf("%d", toBlock),
				"--snapshot.from-cold",
				"--dev",
				"--witness.key", snapshotTestWitnessKey,
			})
			if err := tc.run(ctx); err != nil {
				t.Fatalf("P1-04 %s escaped locked snapA after symlink retarget: %v", tc.name, err)
			}
			if !hookFired || !lockObservedHeld {
				t.Fatalf("P1-04 %s hookFired=%v lockObservedHeld=%v, want both true", tc.name, hookFired, lockObservedHeld)
			}
			// snapB MUST remain completely untouched (no manifest.json)!
			if _, statErr := os.Stat(filepath.Join(snapB, statesnapshots.ManifestFile)); !os.IsNotExist(statErr) {
				t.Fatalf("P1-04 %s erroneously wrote into retargeted snapB: statErr=%v", tc.name, statErr)
			}
			// snapA MUST have chain identity populated!
			mA, err := statesnapshots.LoadProductionManifest(snapA)
			if err != nil || mA.Chain == nil {
				t.Fatalf("P1-04 %s snapA manifest/chain missing: m=%+v err=%v", tc.name, mA, err)
			}
		}
	})

	t.Run("P2_04_OfflineResolverUsesChainFreezerSnapshotsViaFallbackAncientReader", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "datadir")
		snapDir := stateSnapshotsDir(dataDir)

		// 1) Create empty hot Pebble chaindata (NO block bodies!) and empty local
		//    ancient freezer (NO block bodies!).
		seedCtx := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", dataDir,
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		db, err := openPebbleDB(seedCtx, chainDataDir(dataDir))
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		emptyLocalFz := openSnapshotCmdFreezer(t, ancientDataDir(dataDir))
		if err := emptyLocalFz.Close(); err != nil {
			t.Fatal(err)
		}

		// 2) Populate blocks [0..10] in a temporary source freezer, export them
		//    into a chain-freezer snapshot segment inside snapDir, then remove
		//    the temp source freezer so blocks exist ONLY in snapDir's
		//    chain-freezer snapshot!
		memSrc := rawdb.NewMemoryChainDB()
		tmpFzDir := filepath.Join(root, "tmp-src-ancient")
		tmpFz := openSnapshotCmdFreezer(t, tmpFzDir)
		var fzRows []snapshotCmdFreezerRow
		genesisBlk := snapshotCmdBlock(0)
		fzRows = append(fzRows, snapshotCmdFreezerRow{block: genesisBlk, txInfosRaw: snapshotCmdTxInfoRawForBlock(t, genesisBlk)})
		wantTxHashes := make(map[uint64]common.Hash)
		for h := uint64(1); h <= 10; h++ {
			blk, txHash, _ := snapshotCmdBlockWithTx(t, h)
			wantTxHashes[h] = txHash
			fzRows = append(fzRows, snapshotCmdFreezerRow{block: blk, txInfosRaw: snapshotCmdTxInfoRawForBlock(t, blk)})
			if err := rawdb.WriteBlock(memSrc, blk); err != nil {
				_ = tmpFz.Close()
				t.Fatal(err)
			}
			if err := rawdb.WriteTransactionInfosByBlock(memSrc, h, []*corepb.TransactionInfo{{
				Id:          txHash[:],
				BlockNumber: int64(h),
				Log: []*corepb.TransactionInfo_Log{{
					Address: addr,
					Topics:  [][]byte{topic[:]},
					Data:    []byte{byte(h)},
				}},
			}}); err != nil {
				_ = tmpFz.Close()
				t.Fatal(err)
			}
		}
		appendSnapshotCmdFreezerRows(t, tmpFz, fzRows)

		freezerRef, err := statesnapshots.BuildChainFreezerSegmentFromAncient(rawdb.NewFreezerReader(tmpFz), snapDir, "", 0, 10)
		if err != nil {
			_ = tmpFz.Close()
			t.Fatalf("BuildChainFreezerSegmentFromAncient: %v", err)
		}
		freezerIdxRef, err := statesnapshots.BuildChainIndexSegmentFromChainFreezerSegment(snapDir, freezerRef, "")
		if err != nil {
			_ = tmpFz.Close()
			t.Fatalf("BuildChainIndexSegmentFromChainFreezerSegment: %v", err)
		}
		if err := tmpFz.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(tmpFzDir); err != nil {
			t.Fatal(err)
		}

		// Publish the chain-freezer snapshot into snapDir, then build a V7
		// event-log segment [1..10] into snapDir alongside it!
		if err := statesnapshots.PublishManifest(snapDir, statesnapshots.NewManifest(1, 1, []statesnapshots.SegmentRef{freezerRef, freezerIdxRef})); err != nil {
			t.Fatal(err)
		}
		if _, err := statesnapshots.NewAggregator(snapDir).BuildEventLogsWithBuildOptions(memSrc, 1, 10, statesnapshots.EventLogBuildOptions{
			Version: statesnapshots.EventLogSegmentV7Version,
		}); err != nil {
			t.Fatalf("build V7 event logs alongside chain-freezer snapshot: %v", err)
		}

		// 3) Offline destructive V8 upgrade MUST resolve blocks [1..10] from
		//    snapDir's chain-freezer snapshot via NewFallbackAncientReader!
		upOut, err := runCLI("snapshot", "upgrade-event-logs-v8", "--datadir", dataDir, "--yes", "--json")
		if err != nil {
			t.Fatalf("P2-04 upgrade-event-logs-v8 with chain-freezer snapshot fallback failed: %v\n%s", err, upOut)
		}
		jsonStart := strings.Index(upOut, "{")
		if jsonStart < 0 {
			t.Fatalf("missing JSON in output: %s", upOut)
		}
		var upRes statesnapshots.EventLogV8UpgradeResult
		if err := json.Unmarshal([]byte(upOut[jsonStart:]), &upRes); err != nil {
			t.Fatalf("decode JSON: %v\n%s", err, upOut)
		}
		if upRes.Upgraded != 1 || upRes.DeletedFiles != 1 {
			t.Fatalf("P2-04 unexpected upgrade result: %+v", upRes)
		}

		// 4) Offline cold V8 -> V6 rebuild MUST ALSO hydrate V8 from snapDir's
		//    chain-freezer snapshot and restore exact canonical txHashes!
		ctxRebuildV6 := makeSnapshotRestoreTestContext(t, []string{
			"--datadir", dataDir,
			"--snapshot.from-block", "1",
			"--snapshot.to-block", "10",
			"--snapshot.from-cold",
			"--snapshot.event-log.version", "6",
			"--dev",
			"--witness.key", snapshotTestWitnessKey,
		})
		if err := snapshotBuildEventLogsCmd(ctxRebuildV6); err != nil {
			t.Fatalf("P2-04 build-event-logs --from-cold V8->V6 with chain-freezer fallback failed: %v", err)
		}
		mgr, err := statesnapshots.OpenManager(snapDir)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		var gotCount uint64
		if err := mgr.IterateEventLogs(1, 10, statesnapshots.EventLogFilter{}, func(row statesnapshots.EventLog) (bool, error) {
			gotCount++
			if row.TxHash != wantTxHashes[row.BlockNum] {
				return false, fmt.Errorf("block %d txHash mismatch: got %x want %x", row.BlockNum, row.TxHash, wantTxHashes[row.BlockNum])
			}
			return true, nil
		}); err != nil || gotCount != 10 {
			t.Fatalf("P2-04 read rebuilt V6 without resolver: count=%d err=%v", gotCount, err)
		}
	})
}
