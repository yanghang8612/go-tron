package pointread

import (
	"errors"
	"io"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/ethdb/memorydb"
)

type failingSource struct {
	*memorydb.Database
	onRelease bool
}
type failingIter struct {
	ethdb.Iterator
	onRelease, released bool
}

func (s failingSource) NewIterator(prefix, start []byte) ethdb.Iterator {
	return &failingIter{Iterator: s.Database.NewIterator(prefix, start), onRelease: s.onRelease}
}

func (it *failingIter) Release() { it.Iterator.Release(); it.released = true }

func (it *failingIter) Error() error {
	if it.onRelease == it.released {
		return io.ErrClosedPipe
	}
	return nil
}

func TestSeekRejectsIteratorAndReleaseFailures(t *testing.T) {
	db := memorydb.New()
	if err := db.Put([]byte("one"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	for _, seek := range []func(ethdb.Iteratee, []byte, []byte) ([]byte, []byte, bool, error){SeekBefore, SeekFirst} {
		for _, late := range []bool{false, true} {
			k, v, ok, err := seek(failingSource{db, late}, nil, nil)
			if k != nil || v != nil || ok || !errors.Is(err, io.ErrClosedPipe) || err.Error() != io.ErrClosedPipe.Error() {
				t.Fatalf("late=%v: %x %x %v %v", late, k, v, ok, err)
			}
		}
	}
}
