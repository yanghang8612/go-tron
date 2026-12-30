package snapshots

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
)

var (
	snapshotHTTPRequestsTotal       = metrics.GetOrRegisterCounter("snapshot/http/requests/total", nil)
	snapshotHTTPRequestsOK          = metrics.GetOrRegisterCounter("snapshot/http/requests/ok", nil)
	snapshotHTTPRequestsPartial     = metrics.GetOrRegisterCounter("snapshot/http/requests/partial", nil)
	snapshotHTTPRequestsNotModified = metrics.GetOrRegisterCounter("snapshot/http/requests/not_modified", nil)
	snapshotHTTPRequestsNotFound    = metrics.GetOrRegisterCounter("snapshot/http/requests/not_found", nil)
	snapshotHTTPRequestsErrors      = metrics.GetOrRegisterCounter("snapshot/http/requests/errors", nil)
	snapshotHTTPBytesSent           = metrics.GetOrRegisterCounter("snapshot/http/bytes_sent", nil)
)

type snapshotHTTPResponseRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (rw *snapshotHTTPResponseRecorder) WriteHeader(code int) {
	if rw.status == 0 {
		rw.status = code
	}
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *snapshotHTTPResponseRecorder) Write(p []byte) (int, error) {
	if rw.status == 0 {
		rw.status = http.StatusOK
	}
	n, err := rw.ResponseWriter.Write(p)
	rw.bytes += int64(n)
	return n, err
}

func (rw *snapshotHTTPResponseRecorder) ReadFrom(r io.Reader) (int64, error) {
	if rw.status == 0 {
		rw.status = http.StatusOK
	}
	if rf, ok := rw.ResponseWriter.(io.ReaderFrom); ok {
		n, err := rf.ReadFrom(r)
		rw.bytes += n
		return n, err
	}
	n, err := io.Copy(rw.ResponseWriter, r)
	rw.bytes += n
	return n, err
}

func (rw *snapshotHTTPResponseRecorder) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

type HTTPServerConfig struct {
	Addr string
	Dir  string
}

// HTTPServer serves only a signed catalog and files leased by immutable
// published manifests. It deliberately does not expose directory listings,
// mutable build files, temporary ETL files, or retired unleased segments.
// net/http's ServeContent path provides exact HTTP Range support used by the
// resumable bootstrap downloader.
const defaultHTTPServerForceRefreshCooldown = time.Second

type httpRegistryRefreshFlight struct {
	done       chan struct{}
	catalogMod fileModIdentity
	publishMod fileModIdentity
	rootMod    fileModIdentity
	registry   map[string]string
	err        error
}

type HTTPServer struct {
	cfg        HTTPServerConfig
	httpServer *http.Server
	listener   net.Listener

	registryMu           sync.Mutex
	registry             map[string]string
	lastErr              error
	catalogMod           fileModIdentity
	publishMod           fileModIdentity
	rootMod              fileModIdentity
	lastRefresh          time.Time
	refreshFlight        *httpRegistryRefreshFlight
	forceRefreshCooldown time.Duration
	nowFn                func() time.Time
	loadRegistryFn       func(dir string, hasCatalog bool) (map[string]string, error)
}

type fileModIdentity struct {
	exists bool
	size   int64
	mtime  int64
	info   os.FileInfo
}

func fileModIdentityEqual(a, b fileModIdentity) bool {
	if a.exists != b.exists {
		return false
	}
	if !a.exists {
		return true
	}
	return a.size == b.size && a.mtime == b.mtime && os.SameFile(a.info, b.info)
}

func NewHTTPServer(cfg HTTPServerConfig) *HTTPServer {
	s := &HTTPServer{cfg: cfg}
	s.httpServer = &http.Server{
		Addr:              cfg.Addr,
		Handler:           s,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		ReadTimeout:       30 * time.Second,
	}
	return s
}

func (s *HTTPServer) ListenAddr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *HTTPServer) Start() error {
	if s == nil {
		return nil
	}
	if strings.TrimSpace(s.cfg.Dir) == "" {
		return errors.New("snapshots: HTTP server directory is required")
	}
	if _, err := s.refreshRegistry(true); err != nil {
		return fmt.Errorf("snapshots: initialize HTTP publication registry: %w", err)
	}
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("snapshot HTTP listen: %w", err)
	}
	s.listener = ln
	coldSnapshotLog.Info("Signed snapshot HTTP server listening", "addr", ln.Addr().String(), "dir", s.cfg.Dir)
	go func() {
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			coldSnapshotLog.Error("Signed snapshot HTTP server stopped", "err", err)
		}
	}()
	return nil
}

func (s *HTTPServer) Stop() error {
	if s == nil || s.httpServer == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(ctx)
}

func (s *HTTPServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rec := &snapshotHTTPResponseRecorder{ResponseWriter: w}
	defer func() {
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		snapshotHTTPRequestsTotal.Inc(1)
		if rec.bytes > 0 {
			snapshotHTTPBytesSent.Inc(rec.bytes)
		}
		switch {
		case status == http.StatusOK:
			snapshotHTTPRequestsOK.Inc(1)
		case status == http.StatusPartialContent:
			snapshotHTTPRequestsPartial.Inc(1)
		case status == http.StatusNotModified:
			snapshotHTTPRequestsNotModified.Inc(1)
		case status == http.StatusNotFound:
			snapshotHTTPRequestsNotFound.Inc(1)
		case status >= 400:
			snapshotHTTPRequestsErrors.Inc(1)
		}
	}()
	w = rec
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if ranges := r.Header.Values("Range"); len(ranges) > 1 || (len(ranges) == 1 && (len(ranges[0]) > 128 || strings.Contains(ranges[0], ","))) {
		http.Error(w, "single byte range required", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	rel := strings.TrimPrefix(r.URL.Path, "/")
	if rel == "" || strings.ContainsAny(rel, "\\\x00") || filepath.IsAbs(rel) || filepath.Clean(rel) != rel || hasParentDir(rel) {
		http.NotFound(w, r)
		return
	}
	if rel == SnapshotCatalogFile {
		s.servePublishedFile(w, r, rel, "", false)
		return
	}
	registry, err := s.refreshRegistry(false)
	if err != nil {
		http.Error(w, "snapshot publication unavailable", http.StatusServiceUnavailable)
		return
	}
	checksum, ok := registry[rel]
	if !ok {
		// Re-check disk metadata immediately (serving newly published catalogs
		// promptly when stat identity changed), while coalescing and rate-limiting
		// forced disk+SHA-256 reloads when metadata is unchanged to prevent 404
		// amplification storms.
		registry, err = s.refreshRegistryOnMiss()
		if err != nil {
			http.Error(w, "snapshot publication unavailable", http.StatusServiceUnavailable)
			return
		}
		checksum, ok = registry[rel]
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	s.servePublishedFile(w, r, rel, checksum, true)
}

func (s *HTTPServer) servePublishedFile(w http.ResponseWriter, r *http.Request, rel, checksum string, immutable bool) {
	// Pin through open, then serve only this descriptor. Retirement can
	// proceed during a slow transfer without a second path lookup.
	historyReadLeaseGate.RLock()
	file, _, _, _, info, err := openSnapshotRegularFileStrict(s.cfg.Dir, rel)
	historyReadLeaseGate.RUnlock()
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer file.Close()
	if rel == ManifestFile {
		immutable = false
		data, err := io.ReadAll(io.LimitReader(file, snapshotFetchMetadataLimit+1))
		if err != nil || len(data) > snapshotFetchMetadataLimit || !strings.EqualFold(checksumBytes(data), checksum) {
			http.Error(w, "manifest changed", http.StatusServiceUnavailable)
			return
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			http.Error(w, "manifest unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	if immutable {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		if digest, ok := snapshotChecksumDigest(checksum); ok {
			w.Header().Set("ETag", `"`+digest+`"`)
		}
	} else {
		w.Header().Set("Cache-Control", "no-cache")
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	http.ServeContent(w, r, rel, info.ModTime(), file)
}

func (s *HTTPServer) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *HTTPServer) forceRefreshInterval() time.Duration {
	if s.forceRefreshCooldown > 0 {
		return s.forceRefreshCooldown
	}
	return defaultHTTPServerForceRefreshCooldown
}

func (s *HTTPServer) loadRegistry(hasCatalog bool) (map[string]string, error) {
	if s.loadRegistryFn != nil {
		return s.loadRegistryFn(s.cfg.Dir, hasCatalog)
	}
	return loadPublishedHTTPRegistry(s.cfg.Dir, hasCatalog)
}

func (s *HTTPServer) refreshRegistry(force bool) (map[string]string, error) {
	return s.refreshRegistryMode(force, false)
}

func (s *HTTPServer) refreshRegistryOnMiss() (map[string]string, error) {
	return s.refreshRegistryMode(false, true)
}

func (s *HTTPServer) refreshRegistryMode(force, onMiss bool) (map[string]string, error) {
	for {
		catalogMod, err := snapshotFileModIdentity(filepath.Join(s.cfg.Dir, SnapshotCatalogFile))
		if err != nil {
			return nil, err
		}
		publishMod, err := snapshotFileModIdentity(filepath.Join(s.cfg.Dir, SnapshotPublishedDir))
		if err != nil {
			return nil, err
		}

		rootMod, err := snapshotFileModIdentity(filepath.Join(s.cfg.Dir, ManifestFile))
		if err != nil {
			return nil, err
		}
		s.registryMu.Lock()
		hasState := s.registry != nil || s.lastErr != nil
		unchanged := hasState && fileModIdentityEqual(catalogMod, s.catalogMod) && fileModIdentityEqual(publishMod, s.publishMod) && fileModIdentityEqual(rootMod, s.rootMod)
		if unchanged && !force {
			if s.lastErr != nil {
				if !s.lastRefresh.IsZero() && s.now().Sub(s.lastRefresh) < s.forceRefreshInterval() {
					cachedErr := s.lastErr
					s.registryMu.Unlock()
					return nil, cachedErr
				}
			} else if !onMiss || (!s.lastRefresh.IsZero() && s.now().Sub(s.lastRefresh) < s.forceRefreshInterval()) {
				reg := s.registry
				s.registryMu.Unlock()
				return reg, nil
			}
		}
		if flight := s.refreshFlight; flight != nil {
			s.registryMu.Unlock()
			<-flight.done
			if !force && fileModIdentityEqual(catalogMod, flight.catalogMod) && fileModIdentityEqual(publishMod, flight.publishMod) && fileModIdentityEqual(rootMod, flight.rootMod) {
				if flight.err != nil {
					return nil, flight.err
				}
				return flight.registry, nil
			}
			force = false
			continue
		}
		flight := &httpRegistryRefreshFlight{
			done:       make(chan struct{}),
			catalogMod: catalogMod,
			publishMod: publishMod,
			rootMod:    rootMod,
		}
		s.refreshFlight = flight
		s.registryMu.Unlock()

		var (
			registry map[string]string
			loadErr  error
			finished bool
		)
		func() {
			defer func() {
				s.registryMu.Lock()
				if finished {
					flight.registry = registry
					flight.err = loadErr
					if loadErr == nil {
						s.registry = registry
						s.lastErr = nil
					} else {
						s.registry = nil
						s.lastErr = loadErr
					}
					s.catalogMod = catalogMod
					s.publishMod = publishMod
					s.rootMod = rootMod
					s.lastRefresh = s.now()
				} else {
					flight.err = errors.New("snapshots: HTTP registry refresh panicked")
				}
				if s.refreshFlight == flight {
					s.refreshFlight = nil
				}
				close(flight.done)
				s.registryMu.Unlock()
			}()
			registry, loadErr = s.loadRegistry(catalogMod.exists)
			finished = true
		}()
		return registry, loadErr
	}
}

func loadPublishedHTTPRegistry(dir string, hasCatalog bool) (map[string]string, error) {
	registry := make(map[string]string)
	if !hasCatalog {
		return registry, nil
	}
	catalog, err := LoadSnapshotCatalog(dir)
	if err != nil {
		return nil, err
	}
	published, err := LoadPublishedSnapshotManifests(dir)
	if err != nil {
		return nil, err
	}
	currentFound := false
	for _, generation := range published {
		manifestChecksum, err := checksumFile(filepath.Join(dir, generation.Path))
		if err != nil {
			return nil, err
		}
		if err := registerPublishedHTTPPath(registry, generation.Path, manifestChecksum); err != nil {
			return nil, err
		}
		if generation.Path == catalog.ManifestPath {
			currentFound = strings.EqualFold(manifestChecksum, catalog.ManifestChecksum)
		}
		for _, ref := range generation.Manifest.Segments {
			if err := registerPublishedHTTPPath(registry, ref.Path, ref.Checksum); err != nil {
				return nil, err
			}
		}
	}
	if catalog.ManifestPath == ManifestFile {
		// Legacy catalog compatibility is read-only and limited to the exact
		// signed root manifest plus its active segment set.
		file, _, _, _, _, err := openSnapshotRegularFileStrict(dir, ManifestFile)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		data, err := io.ReadAll(io.LimitReader(file, snapshotFetchMetadataLimit+1))
		if len(data) > snapshotFetchMetadataLimit {
			return nil, errors.New("snapshots: legacy manifest exceeds metadata limit")
		}
		if err != nil {
			return nil, err
		}
		if !strings.EqualFold(checksumBytes(data), catalog.ManifestChecksum) {
			return nil, errors.New("snapshots: legacy catalog manifest checksum mismatch")
		}
		manifest, err := decodeProductionManifest(data)
		if err != nil {
			return nil, err
		}
		if err := registerPublishedHTTPPath(registry, ManifestFile, catalog.ManifestChecksum); err != nil {
			return nil, err
		}
		for _, ref := range manifest.Segments {
			if err := registerPublishedHTTPPath(registry, ref.Path, ref.Checksum); err != nil {
				return nil, err
			}
		}
		currentFound = true
	}
	if !currentFound {
		return nil, fmt.Errorf("snapshots: current catalog manifest %q is not a complete published generation", catalog.ManifestPath)
	}
	return registry, nil
}

func registerPublishedHTTPPath(registry map[string]string, path, checksum string) error {
	if path == "" || checksum == "" {
		return fmt.Errorf("snapshots: published HTTP path %q is missing checksum", path)
	}
	if existing, ok := registry[path]; ok && !strings.EqualFold(existing, checksum) {
		return fmt.Errorf("snapshots: published HTTP path %q has conflicting checksums", path)
	}
	registry[path] = checksum
	return nil
}

func snapshotFileModIdentity(path string) (fileModIdentity, error) {
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return fileModIdentity{}, nil
	}
	if err != nil {
		return fileModIdentity{}, err
	}
	return fileModIdentity{exists: true, size: info.Size(), mtime: info.ModTime().UnixNano(), info: info}, nil
}
