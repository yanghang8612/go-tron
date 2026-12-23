package snapshots

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

// snapshotEventLogManagerRebinder is an explicit non-promoted opt-in contract
// (NOT implemented by *Manager) for wrapper types that wish to participate in
// cold event-log rewrites while preserving custom method overrides (such as
// EventLogSourceBlockHash) and delegating snapshot reads strictly to a private
// pinned *Manager.
type snapshotEventLogManagerRebinder interface {
	snapshotEventLogRebindSource() *Manager
	rebindSnapshotEventLogManager(pinned *Manager) (rawdb.EventLogReader, error)
}

var snapshotManagerPtrType = reflect.TypeOf((*Manager)(nil))
var snapshotManagerStructType = reflect.TypeOf(Manager{})

// typeEmbedsSnapshotManager reports whether t (or a struct pointed to by t)
// anonymously embeds *Manager or Manager directly or transitively.
func typeEmbedsSnapshotManager(t reflect.Type) bool {
	if t == nil {
		return false
	}
	if t == snapshotManagerPtrType || t == snapshotManagerStructType {
		return true
	}
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return false
	}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Anonymous && typeEmbedsSnapshotManager(f.Type) {
			return true
		}
	}
	return false
}

// hasNilEmbeddedManagerChain walks anonymous/embedded struct fields via reflect
// without invoking any method so nested nil embeddings (e.g. &Outer{} where
// type Inner struct { *Manager }; type Outer struct { *Inner }) fail cleanly
// instead of panicking on promoted method dereference.
func hasNilEmbeddedManagerChain(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	if v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return typeEmbedsSnapshotManager(v.Type())
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return false
	}
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.Anonymous || !typeEmbedsSnapshotManager(f.Type) {
			continue
		}
		fv := v.Field(i)
		if fv.Kind() == reflect.Ptr {
			if fv.IsNil() {
				return true
			}
			if hasNilEmbeddedManagerChain(fv) {
				return true
			}
		} else if fv.Kind() == reflect.Struct {
			if hasNilEmbeddedManagerChain(fv) {
				return true
			}
		}
	}
	return false
}

// unwrapSnapshotEventLogManager safely inspects reader for a concrete *Manager
// or an explicit non-promoted snapshotEventLogManagerRebinder, guarding against
// both typed-nil pointers and nested nil embedded *Manager chains without ever
// invoking promoted methods.
func unwrapSnapshotEventLogManager(reader rawdb.EventLogReader) (mgr *Manager, isDirect bool, isRebinder bool, err error) {
	if reader == nil {
		return nil, false, false, nil
	}
	rv := reflect.ValueOf(reader)
	if rv.Kind() == reflect.Ptr && rv.IsNil() {
		return nil, false, false, errors.New("snapshots: nil event-log rewrite reader")
	}
	if direct, ok := reader.(*Manager); ok {
		return direct, true, false, nil
	}
	if hasNilEmbeddedManagerChain(rv) {
		return nil, false, false, errors.New("snapshots: nil embedded event-log rewrite manager")
	}
	if rebinder, ok := reader.(snapshotEventLogManagerRebinder); ok {
		inner := rebinder.snapshotEventLogRebindSource()
		if inner == nil {
			return nil, false, true, errors.New("snapshots: nil wrapped event-log rewrite manager")
		}
		return inner, false, true, nil
	}
	return nil, false, false, nil
}

// EventLogSourceBlockHash is a rewrite capability, separate from row iteration.
// A log-free terminal block has no row from which its hash could be inferred.
// Publishers therefore require an authenticated source cut at the exact end.
type eventLogSourceAnchorReader interface {
	EventLogSourceBlockHash(fromBlock, toBlock uint64) (common.Hash, bool, error)
}

func requireEventLogReaderAnchor(reader rawdb.EventLogReader, from, to uint64) (common.Hash, error) {
	source, ok := reader.(eventLogSourceAnchorReader)
	if !ok {
		return common.Hash{}, errors.New("snapshots: event-log rewrite reader lacks authenticated terminal source identity")
	}
	hash, present, err := source.EventLogSourceBlockHash(from, to)
	if err != nil {
		return common.Hash{}, err
	}
	if !present || hash == (common.Hash{}) {
		return common.Hash{}, fmt.Errorf("snapshots: event-log rewrite range [%d,%d] lacks an authenticated exact-end source anchor", from, to)
	}
	return hash, nil
}

func pinEventLogRewriteReader(reader rawdb.EventLogReader) (rawdb.EventLogReader, func(), error) {
	pinnedReader, _, release, err := pinEventLogRewriteReaderWithManager(reader)
	return pinnedReader, release, err
}

func pinEventLogRewriteReaderWithManager(reader rawdb.EventLogReader) (rawdb.EventLogReader, *Manager, func(), error) {
	manager, isDirect, isRebinder, err := unwrapSnapshotEventLogManager(reader)
	if err != nil {
		return nil, nil, nil, err
	}
	if manager == nil {
		return reader, nil, func() {}, nil
	}
	pinned, release, err := manager.PinHistoryReadView()
	if err != nil {
		return nil, nil, nil, err
	}
	if pinned == nil {
		release()
		return nil, nil, nil, errors.New("snapshots: event rewrite source manifest is missing")
	}
	if isDirect {
		return pinned, pinned, release, nil
	}
	if isRebinder {
		rebinder := reader.(snapshotEventLogManagerRebinder)
		rebound, rErr := rebinder.rebindSnapshotEventLogManager(pinned)
		if rErr != nil {
			release()
			return nil, nil, nil, rErr
		}
		reboundMgr, _, _, uErr := unwrapSnapshotEventLogManager(rebound)
		if uErr != nil || rebound == nil || reboundMgr != pinned {
			release()
			return nil, nil, nil, errors.New("snapshots: rebound event-log manager wrapper did not bind to the private pinned manager")
		}
		return rebound, pinned, release, nil
	}
	return pinned, pinned, release, nil
}

// EventLogSourceBlockHash authenticates complete source-file coverage and
// inherits only an exact terminal ref's anchor. A partial end cannot use the
// final log's block hash, even if that row happens to be present.
func (m *Manager) EventLogSourceBlockHash(from, to uint64) (common.Hash, bool, error) {
	if m == nil || to < from {
		return common.Hash{}, false, nil
	}
	if !m.pinned {
		reader, release, err := pinEventLogRewriteReader(m)
		if err != nil {
			return common.Hash{}, false, err
		}
		defer release()
		return reader.(*Manager).EventLogSourceBlockHash(from, to)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return common.Hash{}, false, err
	}
	covered, err := m.eventLogRangeCoveredOnManifest(manifest, from, to)
	if err != nil || !covered {
		return common.Hash{}, false, err
	}
	var terminal common.Hash
	verified, err := visitEventSourceRefs(manifest, from, to, func(ref SegmentRef) (bool, error) {
		if ref.SourceBlockHash == "" {
			return false, nil
		}
		hash, err := parseEventSourceBlockHash(ref.SourceBlockHash)
		if err != nil {
			return false, err
		}
		if ref.ToTxNum == to {
			terminal = hash
		}
		return true, nil
	})
	return terminal, verified && terminal != (common.Hash{}), err
}

func buildAnchoredEventLogV4FromReader(reader rawdb.EventLogReader, dir, path string, from, to uint64) (SegmentRef, error) {
	return buildAnchoredEventLogV4FromReaderWithScope(reader, dir, path, from, to, nil)
}

func buildAnchoredEventLogV4FromReaderWithScope(reader rawdb.EventLogReader, dir, path string, from, to uint64, ownerScope *pendingOutputScope) (SegmentRef, error) {
	anchor, err := requireEventLogReaderAnchor(reader, from, to)
	if err != nil {
		return SegmentRef{}, err
	}
	ref, err := buildEventLogV4SegmentFromReaderWithScope(reader, dir, path, from, to, ownerScope)
	if err != nil {
		return SegmentRef{}, err
	}
	current, err := requireEventLogReaderAnchor(reader, from, to)
	if err != nil {
		return SegmentRef{}, err
	}
	if current != anchor {
		return SegmentRef{}, fmt.Errorf("snapshots: event-log rewrite terminal source changed at block %d", to)
	}
	ref.SourceBlockHash = anchor.Hex()
	return ref, nil
}

func buildAnchoredEventLogFromChain(chain *rawdb.ChainDB, to uint64, build func() (SegmentRef, error)) (SegmentRef, error) {
	if chain == nil {
		return SegmentRef{}, errors.New("snapshots: nil event source chain")
	}
	anchor, err := requireSnapshotStageBoundaryHash(chain, rawdb.StageSnapshotEventLogBuild, to)
	if err != nil {
		return SegmentRef{}, err
	}
	ref, err := build()
	if err != nil {
		return SegmentRef{}, err
	}
	if hook := testBeforeAnchoredChainRecheckHook; hook != nil {
		hook(to)
	}
	current, err := requireSnapshotStageBoundaryHash(chain, rawdb.StageSnapshotEventLogBuild, to)
	if err != nil {
		return SegmentRef{}, err
	}
	if current != anchor {
		return SegmentRef{}, fmt.Errorf("snapshots: event source terminal changed at block %d", to)
	}
	ref.SourceBlockHash = anchor.Hex()
	return ref, nil
}

// testBeforeAnchoredChainRecheckHook is a test-only seam invoked between
// building a chain event-log segment and rechecking its terminal source hash.
var testBeforeAnchoredChainRecheckHook func(to uint64)
