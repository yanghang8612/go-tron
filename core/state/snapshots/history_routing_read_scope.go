package snapshots

import (
	"context"
	"sync"
)

const historyRoutingRequestBytes = 64 << 20
const historyRoutingRequestEntries = 8
const historyMetadataRoutingRequestBytes = 16 << 20
const historyMetadataRoutingRequestEntries = 4096

type historyRoutingReadScopeKey struct{}
type historyRoutingReadKey struct {
	dir string
	ref SegmentRef
}
type historyRoutingReadImage struct {
	data   []byte
	digest [32]byte
}
type historyRoutingReadScope struct {
	mu            sync.Mutex
	images        map[historyRoutingReadKey]historyRoutingReadImage
	bytes         int
	metadataPages map[historyRoutingReadKey]map[[32]byte]metadataSourceFilter
	metadataBytes int
}

// WithHistoryRoutingReadScope starts a fresh auxiliary read image for one
// logical historical query. The caller must not reuse it for another request.
// Each exact reference is read and authenticated before admission; later calls
// in this request use those owned immutable bytes, like a pinned read view.
// New requests reauthenticate current physical bytes. No errors, incomplete
// reads or cross-request proofs enter this cache; exhaustion uses normal reads.
func WithHistoryRoutingReadScope(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, historyRoutingReadScopeKey{}, &historyRoutingReadScope{images: make(map[historyRoutingReadKey]historyRoutingReadImage)})
}

func routingReadScope(ctx context.Context) *historyRoutingReadScope {
	if ctx == nil {
		return nil
	}
	scope, _ := ctx.Value(historyRoutingReadScopeKey{}).(*historyRoutingReadScope)
	return scope
}

func (s *historyRoutingReadScope) get(key historyRoutingReadKey) (historyRoutingReadImage, bool) {
	if s == nil {
		return historyRoutingReadImage{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	image, ok := s.images[key]
	return image, ok
}

func (s *historyRoutingReadScope) put(key historyRoutingReadKey, image historyRoutingReadImage) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.images[key]; exists {
		return
	}
	// A nearly 64 MiB broad route must not be excluded just because a tiny
	// system route arrived first. Prefer the dominant authentication cost,
	// without raising the per-request byte cap or evicting it for small reads.
	if len(image.data) <= historyRoutingRequestBytes && len(image.data) > historyRoutingRequestBytes-s.bytes && len(image.data) > s.bytes {
		s.images = make(map[historyRoutingReadKey]historyRoutingReadImage)
		s.bytes = 0
	}
	if len(s.images) >= historyRoutingRequestEntries || len(image.data) > historyRoutingRequestBytes-s.bytes {
		return
	}
	s.images[key] = image
	s.bytes += len(image.data)
}

func (s *historyRoutingReadScope) getMetadataPage(key historyRoutingReadKey) (map[[32]byte]metadataSourceFilter, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metadataPages == nil {
		return nil, false
	}
	rows, ok := s.metadataPages[key]
	return rows, ok
}

func (s *historyRoutingReadScope) putMetadataPage(key historyRoutingReadKey, rows map[[32]byte]metadataSourceFilter) {
	if s == nil || rows == nil {
		return
	}
	charge := metadataRoutingEntryCharge(key.ref)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metadataPages == nil {
		s.metadataPages = make(map[historyRoutingReadKey]map[[32]byte]metadataSourceFilter)
	}
	if _, exists := s.metadataPages[key]; exists {
		return
	}
	if len(s.metadataPages) >= historyMetadataRoutingRequestEntries || charge > historyMetadataRoutingRequestBytes-s.metadataBytes {
		return
	}
	s.metadataPages[key] = rows
	s.metadataBytes += charge
}
