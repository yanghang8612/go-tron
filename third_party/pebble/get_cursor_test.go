package pebble

import (
	"context"
	"errors"
	"io"
	"runtime"
	"testing"

	"github.com/cockroachdb/pebble/internal/keyspan"
	"github.com/cockroachdb/pebble/internal/manifest"
	"github.com/cockroachdb/pebble/vfs"
)

type cursorFaultPoint struct {
	internalIterator
	closeErr error
	closed   int
}

func (i *cursorFaultPoint) Close() error { i.closed++; return i.closeErr }

type cursorFaultRange struct {
	keyspan.FragmentIterator
	closeErr error
	closed   int
}

func (i *cursorFaultRange) Close() error { i.closed++; return i.closeErr }

type cursorValueCloser struct {
	err    error
	closed int
}

func (c *cursorValueCloser) Close() error { c.closed++; return c.err }

var _ io.Closer = (*cursorValueCloser)(nil)

func TestGetCursorLeaseBoundAndCleanupErrors(t *testing.T) {
	pointErr := errors.New("point close")
	rangeErr := errors.New("range close")
	var points []*cursorFaultPoint
	var ranges []*cursorFaultRange
	db := &DB{}
	db.newIters = func(context.Context, *manifest.FileMetadata, *IterOptions, internalIterOpts) (internalIterator, keyspan.FragmentIterator, error) {
		p := &cursorFaultPoint{internalIterator: newErrorIter(nil), closeErr: pointErr}
		r := &cursorFaultRange{FragmentIterator: keyspan.NewIter(DefaultComparer.Compare, nil), closeErr: rangeErr}
		points = append(points, p)
		ranges = append(ranges, r)
		return p, r, nil
	}
	c := &GetCursor{db: db, seqNum: 10}
	opts := &IterOptions{snapshotForHideObsoletePoints: 10, level: manifest.Level(1)}
	files := make([]manifest.FileMetadata, 5)
	for i := 0; i < 4; i++ {
		p, r, err := c.newIters(context.Background(), &files[i], opts, internalIterOpts{})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// Logical Close cannot release an entry's per-Get lease: getIter may still
	// retain the returned Span. All slots remain leased, including a repeat file.
	p, r, err := c.newIters(context.Background(), &files[0], opts, internalIterOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if c.Stats().TableFallbacks != 1 || c.Stats().MaxRetained != 4 || len(points) != 5 {
		t.Fatalf("bounds %+v opens%d", c.Stats(), len(points))
	}
	for i := 0; i < 4; i++ {
		if points[i].closed != 0 || ranges[i].closed != 0 {
			t.Fatal("evicted a live lease")
		}
	}
	if !errors.Is(p.Close(), pointErr) || !errors.Is(r.Close(), rangeErr) {
		t.Fatal("uncached ownership/errors lost")
	}
	err = c.Close()
	if !errors.Is(err, pointErr) || !errors.Is(err, rangeErr) {
		t.Fatalf("fresh cleanup errors lost: %v", err)
	}
	for i := range points {
		if points[i].closed != 1 || ranges[i].closed != 1 {
			t.Fatalf("pair%d closed%d/%d", i, points[i].closed, ranges[i].closed)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatalf("already-reported Close error repeated: %v", err)
	}
}

func TestGetCursorOperationErrorCleansOnceAndStaysPoisoned(t *testing.T) {
	db, err := Open("fault", &Options{FS: vfs.NewMem(), DisableAutomaticCompactions: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := db.Set([]byte("key"), []byte("value"), NoSync); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	s := db.NewSnapshot()
	defer s.Close()
	readErr := errors.New("read operation")
	pointErr := errors.New("new point cleanup")
	rangeErr := errors.New("new range cleanup")
	p := &cursorFaultPoint{internalIterator: newErrorIter(readErr), closeErr: pointErr}
	r := &cursorFaultRange{FragmentIterator: keyspan.NewIter(DefaultComparer.Compare, nil), closeErr: rangeErr}
	original := db.newIters
	db.newIters = func(context.Context, *manifest.FileMetadata, *IterOptions, internalIterOpts) (internalIterator, keyspan.FragmentIterator, error) {
		return p, r, nil
	}
	c, err := s.NewGetCursor()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.Get([]byte("key"))
	if !errors.Is(err, readErr) || !errors.Is(err, pointErr) || !errors.Is(err, rangeErr) {
		t.Fatalf("operation cleanup errors lost: %v", err)
	}
	if p.closed != 1 || r.closed != 1 {
		t.Fatal("operation did not cleanup")
	}
	if _, err := c.Get([]byte("key")); !errors.Is(err, readErr) {
		t.Fatalf("poison lost: %v", err)
	}
	if err := c.ReleaseValue(); err != nil {
		t.Fatalf("reported operation repeated: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("reported operation reappeared at Close: %v", err)
	}
	db.newIters = original
	fg, err := s.NewGetCursor()
	if err != nil {
		t.Fatal(err)
	}
	defer fg.Close()
	v, err := fg.Get([]byte("key"))
	if err != nil || string(v) != "value" {
		t.Fatalf("independent retry: %q/%v", v, err)
	}
}

func TestGetCursorValueCloserExactlyOnce(t *testing.T) {
	for _, release := range []bool{false, true} {
		want := errors.New("value closer")
		closer := &cursorValueCloser{err: want}
		c := &GetCursor{active: true, iter: &Iterator{valueCloser: closer}}
		if release {
			if err := c.ReleaseValue(); !errors.Is(err, want) {
				t.Fatal(err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := c.Close(); !errors.Is(err, want) {
				t.Fatal(err)
			}
		}
		if closer.closed != 1 {
			t.Fatalf("value closer called%d times", closer.closed)
		}
	}
}

type cursorFinishErrorMerger struct {
	finishErr error
	closer    io.Closer
}

func (m cursorFinishErrorMerger) MergeNewer([]byte) error { return nil }
func (m cursorFinishErrorMerger) MergeOlder([]byte) error { return nil }
func (m cursorFinishErrorMerger) Finish(bool) ([]byte, io.Closer, error) {
	return nil, m.closer, m.finishErr
}

func TestGetCursorInheritsIteratorMergeErrorPrecedence(t *testing.T) {
	primary := errors.New("finish failure")
	secondary := errors.New("secondary merge value close")
	closer := &cursorValueCloser{err: secondary}
	db, err := Open("merge-error", &Options{FS: vfs.NewMem(), Merger: &Merger{Name: "cursor-finish-error", Merge: func([]byte, []byte) (ValueMerger, error) { return cursorFinishErrorMerger{primary, closer}, nil }}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Merge([]byte("k"), []byte("v"), NoSync); err != nil {
		t.Fatal(err)
	}
	s := db.NewSnapshot()
	defer s.Close()
	c, err := s.NewGetCursor()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.Get([]byte("k"))
	if !errors.Is(err, primary) || errors.Is(err, secondary) {
		t.Fatalf("upstream error precedence changed: %v", err)
	}
	if closer.closed != 1 {
		t.Fatalf("merge closer called%d times", closer.closed)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("reported error repeated: %v", err)
	}
}

func TestGetCursorExtendedTablesPoolReuseAndCleanIsolation(t *testing.T) {
	db, err := Open("extended-pool", &Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Flush 8 distinct SSTs so a 128-table cursor spills past its 4 inline slots
	// into the pooled 124-slot extendedTables backing.
	const numTables = 8
	keys := make([][]byte, numTables)
	vals := make([][]byte, numTables)
	for i := 0; i < numTables; i++ {
		k := []byte{byte('a' + i), 0x01, 0x02}
		v := []byte{byte('A' + i), byte(i)}
		keys[i] = k
		vals[i] = v
		if err := db.Set(k, v, NoSync); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	snap := db.NewSnapshot()
	defer snap.Close()

	// Verify clean isolation, zeroed slots, and deterministic sync.Pool reuse
	// across consecutive 128-table cursors on the same OS thread / P.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	openReadClose := func() *getCursorExtended124 {
		c, err := snap.NewGetCursorWithOptions(GetCursorOptions{UseL6Filters: true, MaxRetainedTables: 128})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < numTables; i++ {
			got, gErr := c.Get(keys[i])
			if gErr != nil || string(got) != string(vals[i]) {
				t.Fatalf("Get(%x) = (%x, %v), want %x", keys[i], got, gErr, vals[i])
			}
		}
		extPtr := c.extended124
		if extPtr == nil || len(c.extendedTables) != getCursorMaxTableLimit-getCursorTableLimit {
			t.Fatalf("expected pooled extended124 backing, got ext124=%v len=%d", extPtr != nil, len(c.extendedTables))
		}
		// Unused tail slots of any reused extended124 backing must stay zeroed.
		for i := numTables; i < len(c.extendedTables); i++ {
			slot := &c.extendedTables[i]
			if slot.file != nil || slot.leased || slot.point.internalIterator != nil || slot.rangeDel.FragmentIterator != nil {
				t.Fatalf("stale state in reused extendedTables[%d]: %+v", i, *slot)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if c.extended124 != nil || c.extendedTables != nil {
			t.Fatal("Close did not clear extendedTables references")
		}
		return extPtr
	}

	reused := 0
	prev := openReadClose()
	for i := 0; i < 32; i++ {
		cur := openReadClose()
		if cur == prev {
			reused++
		}
		prev = cur
	}
	if reused == 0 {
		t.Fatal("expected getCursorExtended124Pool to reuse backing across consecutive 128-table GetCursors")
	}

	// Verify a poisoned cursor (c.err != nil from ReleaseValue / closeTables)
	// never returns its extended124 backing to getCursorExtended124Pool on Close.
	poisoned, err := snap.NewGetCursorWithOptions(GetCursorOptions{UseL6Filters: true, MaxRetainedTables: 128})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numTables; i++ {
		if _, gErr := poisoned.Get(keys[i]); gErr != nil {
			t.Fatalf("poisoned setup Get(%d): %v", i, gErr)
		}
	}
	poisonedPtr := poisoned.extended124
	if poisonedPtr == nil {
		t.Fatal("expected extended124 backing before poisoning")
	}
	// Inject a close fault on an extended slot and trigger ReleaseValue failure.
	poisoned.extendedTables[0].point.internalIterator = &cursorFaultPoint{closeErr: errors.New("slot close fault")}
	poisoned.active = true
	poisoned.iter = &Iterator{valueCloser: &cursorValueCloser{err: errors.New("value close fault")}}
	if rErr := poisoned.ReleaseValue(); rErr == nil {
		t.Fatal("expected ReleaseValue error on poisoned cursor")
	}
	if poisoned.err == nil || poisoned.extended124 != nil {
		t.Fatalf("expected poisoned cursor to record err and drop extended124, got err=%v ext124=%v", poisoned.err, poisoned.extended124 != nil)
	}
	if cErr := poisoned.Close(); cErr != nil {
		t.Fatalf("Close after poisoned ReleaseValue should not repeat err: %v", cErr)
	}
	nextPtr := openReadClose()
	if nextPtr == poisonedPtr {
		t.Fatal("poisoned cursor extended124 backing was unexpectedly recycled by pool")
	}
}
