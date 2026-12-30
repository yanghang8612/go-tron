package snapshots

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSnapshotHTTPServerServesOnlyPublishedFilesWithRange(t *testing.T) {
	dir, identity, _ := writeVerifiableHistoryManifest(t)
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	catalog, err := PublishSignedSnapshotCatalog(dir, privateKey)
	if err != nil {
		t.Fatalf("PublishSignedSnapshotCatalog: %v", err)
	}
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		t.Fatalf("LoadProductionManifest: %v", err)
	}
	if len(manifest.Segments) == 0 {
		t.Fatal("manifest has no segments")
	}
	ref := manifest.Segments[0]
	payload, err := os.ReadFile(filepath.Join(dir, ref.Path))
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	if len(payload) < 4 {
		t.Fatalf("segment has only %d bytes", len(payload))
	}
	if err := os.WriteFile(filepath.Join(dir, "operator-secret"), []byte("secret"), 0o600); err != nil {
		t.Fatalf("write unpublished file: %v", err)
	}

	server := NewHTTPServer(HTTPServerConfig{Addr: "127.0.0.1:0", Dir: dir})
	client := snapshotRecorderClient(server)
	baseURL := "http://snapshot.test"

	assertSnapshotHTTPResponse(t, client, http.MethodGet, baseURL+"/"+SnapshotCatalogFile, "", http.StatusOK, "no-cache", nil)
	assertSnapshotHTTPResponse(t, client, http.MethodGet, baseURL+"/"+catalog.ManifestPath, "", http.StatusOK, "immutable", nil)
	assertSnapshotHTTPResponse(t, client, http.MethodGet, baseURL+"/"+ref.Path, "bytes=1-3", http.StatusPartialContent, "immutable", payload[1:4])
	assertSnapshotHTTPResponse(t, client, http.MethodHead, baseURL+"/"+ref.Path, "", http.StatusOK, "immutable", nil)
	assertSnapshotHTTPResponse(t, client, http.MethodGet, baseURL+"/operator-secret", "", http.StatusNotFound, "", nil)
	assertSnapshotHTTPResponse(t, client, http.MethodGet, baseURL+"/manifest.json", "", http.StatusNotFound, "", nil)
	assertSnapshotHTTPResponse(t, client, http.MethodPost, baseURL+"/"+SnapshotCatalogFile, "", http.StatusMethodNotAllowed, "", nil)

	assertSnapshotHTTPResponse(t, client, http.MethodGet, baseURL+"/"+ref.Path, "bytes=0-1,2-3", 416, "", nil)
	assertSnapshotHTTPResponse(t, client, http.MethodGet, baseURL+"/../"+ref.Path, "", 404, "", nil)
	downloaded := t.TempDir()
	result, err := FetchRemoteSnapshot(context.Background(), FetchRemoteSnapshotOptions{
		BaseURL:     baseURL,
		HTTPClient:  client,
		Dir:         downloaded,
		Expected:    identity,
		TrustedKeys: []ed25519.PublicKey{publicKey},
	})
	if err != nil {
		t.Fatalf("FetchRemoteSnapshot through publication server: %v", err)
	}
	if result.FilesDownloaded != len(manifest.Segments)+2 {
		t.Fatalf("files downloaded = %d, want %d", result.FilesDownloaded, len(manifest.Segments)+2)
	}
	if _, _, err := VerifySignedSnapshotCatalog(downloaded, identity, []ed25519.PublicKey{publicKey}); err != nil {
		t.Fatalf("VerifySignedSnapshotCatalog(downloaded): %v", err)
	}
	if snapshotHTTPRequestsTotal.Snapshot().Count() == 0 ||
		snapshotHTTPRequestsOK.Snapshot().Count() == 0 ||
		snapshotHTTPRequestsPartial.Snapshot().Count() == 0 ||
		snapshotHTTPRequestsNotFound.Snapshot().Count() == 0 ||
		snapshotHTTPBytesSent.Snapshot().Count() == 0 {
		t.Fatalf("snapshot HTTP metrics not recorded: total=%d ok=%d partial=%d notFound=%d bytes=%d",
			snapshotHTTPRequestsTotal.Snapshot().Count(),
			snapshotHTTPRequestsOK.Snapshot().Count(),
			snapshotHTTPRequestsPartial.Snapshot().Count(),
			snapshotHTTPRequestsNotFound.Snapshot().Count(),
			snapshotHTTPBytesSent.Snapshot().Count())
	}
}

func assertSnapshotHTTPResponse(t *testing.T, client *http.Client, method, url, rangeHeader string, wantStatus int, wantCache string, wantBody []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, url, err)
	}
	if resp.StatusCode != wantStatus {
		t.Fatalf("%s %s status = %s body=%q, want %d", method, url, resp.Status, body, wantStatus)
	}
	if wantCache != "" && !containsHTTPToken(resp.Header.Get("Cache-Control"), wantCache) {
		t.Fatalf("%s %s Cache-Control = %q, want %q", method, url, resp.Header.Get("Cache-Control"), wantCache)
	}
	if wantBody != nil && string(body) != string(wantBody) {
		t.Fatalf("%s %s body = %x, want %x", method, url, body, wantBody)
	}
	if method == http.MethodHead && len(body) != 0 {
		t.Fatalf("HEAD %s returned %d body bytes", url, len(body))
	}
}

func containsHTTPToken(value, token string) bool {
	return strings.Contains(value, token)
}

func TestSelectManifestSegmentsForFetchProfilesAndIncrementalSync(t *testing.T) {
	manifest := &Manifest{
		Segments: []SegmentRef{
			{Dataset: SegmentDatasetAccountLatest, Kind: SegmentLatest, FromTxNum: 0, ToTxNum: 1000, Path: "latest/account.seg", Size: 100},
			{Dataset: SegmentDatasetCommitmentHead, Kind: SegmentLatest, FromTxNum: 0, ToTxNum: 1000, Path: "latest/head.seg", Size: 64},
			{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentHistory, FromTxNum: 1, ToTxNum: 1000, Path: "history/state.seg", Size: 5000},
			{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: 1, ToTxNum: 500_000, Path: "event/logs.seg", Size: 4000},
			{Dataset: SegmentDatasetChainFreezer, Kind: SegmentChainFreezer, FromTxNum: 0, ToTxNum: 65_535, Path: "freezer/0.seg", Size: 1000},
			{Dataset: SegmentDatasetChainFreezer, Kind: SegmentChainFreezer, FromTxNum: 65_536, ToTxNum: 131_071, Path: "freezer/1.seg", Size: 1000},
			{Dataset: SegmentDatasetChainFreezer, Kind: SegmentChainFreezer, FromTxNum: 131_072, ToTxNum: 196_607, Path: "freezer/2.seg", Size: 1000},
			{Dataset: SegmentDatasetChainFreezer, Kind: SegmentChainFreezer, FromTxNum: 458_752, ToTxNum: 524_287, Path: "freezer/7.seg", Size: 1000},
		},
	}

	selAll, skipAll, err := SelectManifestSegmentsForProfile(manifest, FetchProfileAll, 0)
	if err != nil || len(selAll) != 8 || len(skipAll) != 0 {
		t.Fatalf("all: sel=%d skip=%d err=%v", len(selAll), len(skipAll), err)
	}
	selLatest, skipLatest, err := SelectManifestSegmentsForProfile(manifest, FetchProfileLatest, 0)
	if err != nil || len(selLatest) != 2 || len(skipLatest) != 6 {
		t.Fatalf("latest: sel=%d skip=%d err=%v", len(selLatest), len(skipLatest), err)
	}
	selBlocks, skipBlocks, err := SelectManifestSegmentsForProfile(manifest, FetchProfileBlocks, 0)
	if err != nil || len(selBlocks) != 6 || len(skipBlocks) != 2 {
		t.Fatalf("blocks: sel=%d skip=%d err=%v", len(selBlocks), len(skipBlocks), err)
	}
	// Minimal (window 65,536): keeps 2 latest + genesis freezer/0 + tail freezer/7 (total 4), skips middle freezer/1, freezer/2, state history, event logs.
	selMin, skipMin, err := SelectManifestSegmentsForProfile(manifest, FetchProfileMinimal, 0)
	if err != nil || len(selMin) != 4 || len(skipMin) != 4 {
		t.Fatalf("minimal: sel=%d skip=%d err=%v", len(selMin), len(skipMin), err)
	}
	if _, _, err := SelectManifestSegmentsForProfile(manifest, FetchProfile("invalid"), 0); err == nil {
		t.Fatal("expected invalid profile error")
	}

	// End-to-end incremental re-sync + selective profile fetch through the publication handler.
	dir, identity, _ := writeVerifiableHistoryManifest(t)
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PublishSignedSnapshotCatalog(dir, privateKey); err != nil {
		t.Fatal(err)
	}
	server := NewHTTPServer(HTTPServerConfig{Addr: "127.0.0.1:0", Dir: dir})
	client := snapshotRecorderClient(server)
	baseURL := "http://snapshot.test"

	// 1. Selective profile=latest skips history/accessor/inverted segments.
	latestDir := t.TempDir()
	resLatest, err := FetchRemoteSnapshot(context.Background(), FetchRemoteSnapshotOptions{
		BaseURL:     baseURL,
		HTTPClient:  client,
		Dir:         latestDir,
		Expected:    identity,
		TrustedKeys: []ed25519.PublicKey{publicKey},
		Profile:     FetchProfileLatest,
	})
	if err != nil {
		t.Fatalf("FetchRemoteSnapshot(latest): %v", err)
	}
	if resLatest.SegmentsSkipped == 0 || resLatest.BytesSkipped == 0 {
		t.Fatalf("expected latest profile to skip history segments: %+v", resLatest)
	}

	// 2. Second sync into the same directory reuses already-verified segments (0 redownloaded segments).
	fullDir := t.TempDir()
	res1, err := FetchRemoteSnapshot(context.Background(), FetchRemoteSnapshotOptions{
		BaseURL:     baseURL,
		HTTPClient:  client,
		Dir:         fullDir,
		Expected:    identity,
		TrustedKeys: []ed25519.PublicKey{publicKey},
		Profile:     FetchProfileArchive,
	})
	if err != nil {
		t.Fatalf("FetchRemoteSnapshot(archive pass 1): %v", err)
	}
	res2, err := FetchRemoteSnapshot(context.Background(), FetchRemoteSnapshotOptions{
		BaseURL:     baseURL,
		HTTPClient:  client,
		Dir:         fullDir,
		Expected:    identity,
		TrustedKeys: []ed25519.PublicKey{publicKey},
		Profile:     FetchProfileArchive,
	})
	if err != nil {
		t.Fatalf("FetchRemoteSnapshot(archive pass 2): %v", err)
	}
	if res2.SegmentsAlreadyPresent != res1.Verification.ActiveSegments || res2.FilesDownloaded != 2 {
		t.Fatalf("incremental sync should reuse all %d active segments (only fetching catalog+manifest): pass2=%+v", res1.Verification.ActiveSegments, res2)
	}
	// Verify partial latest fetch verifies under VerifySignedSnapshotCatalogProfile(FetchProfileLatest)
	// while full VerifySignedSnapshotCatalog fails closed on skipped history segments.
	if _, _, err := VerifySignedSnapshotCatalog(latestDir, identity, []ed25519.PublicKey{publicKey}); err == nil {
		t.Fatal("expected full VerifySignedSnapshotCatalog to reject partial latest directory")
	}
	if _, _, err := VerifySignedSnapshotCatalogProfile(latestDir, identity, []ed25519.PublicKey{publicKey}, FetchProfileLatest, 0); err != nil {
		t.Fatalf("VerifySignedSnapshotCatalogProfile(latest): %v", err)
	}
}

func TestSnapshotHTTPResponseRecorderImplementsReaderFrom(t *testing.T) {
	var _ io.ReaderFrom = (*snapshotHTTPResponseRecorder)(nil)
}

type snapshotTestTransport struct{ http.Handler }

func (tr snapshotTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	tr.ServeHTTP(rec, r)
	return rec.Result(), nil
}

func snapshotRecorderClient(handler http.Handler) *http.Client {
	return &http.Client{Transport: snapshotTestTransport{handler}}
}
func TestHTTPServerListener(t *testing.T) {
	server := NewHTTPServer(HTTPServerConfig{Addr: "127.0.0.1:0", Dir: t.TempDir()})
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	assertSnapshotHTTPResponse(t, http.DefaultClient, http.MethodGet, "http://"+server.ListenAddr()+"/"+SnapshotCatalogFile, "", 404, "", nil)
}

func TestPublicationHandlerRejectsLeafSymlinks(t *testing.T) {
	dir := t.TempDir()
	server := NewHTTPServer(HTTPServerConfig{Dir: dir})
	if server.httpServer.IdleTimeout <= 0 || server.httpServer.ReadTimeout <= 0 {
		t.Fatal("missing HTTP timeouts")
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{SnapshotCatalogFile, "test.seg"} {
		if err := os.Symlink(outside, filepath.Join(dir, rel)); err != nil {
			t.Skip(err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/"+rel, nil)
		if rel == SnapshotCatalogFile {
			server.ServeHTTP(rec, req)
		} else {
			server.servePublishedFile(rec, req, rel, "", true)
		}
		if rec.Code != 404 || rec.Header().Get("Cache-Control") != "" || strings.Contains(rec.Body.String(), "secret") {
			t.Fatalf("response: %+v", rec)
		}
	}
}
