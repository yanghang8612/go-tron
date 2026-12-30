package pointread

import (
	"bytes"

	"github.com/ethereum/go-ethereum/ethdb"
)

// PrefixPredecessor returns the largest key with prefix strictly below the
// absolute upper bound. Returned bytes are owned; nil upper means no bound.
type PrefixPredecessor interface {
	SeekPrefixBefore(prefix, upper []byte) (key, value []byte, ok bool, err error)
}

// SeekBefore uses a native reverse seek where available. The forward fallback
// keeps memory backends and deliberately simple test adapters correct.
func SeekBefore(source ethdb.Iteratee, prefix, upper []byte) (key, value []byte, ok bool, err error) {
	if seeker, yes := source.(PrefixPredecessor); yes {
		key, value, ok, err = seeker.SeekPrefixBefore(prefix, upper)
		if err != nil {
			return nil, nil, false, err
		}
		return
	}
	it := source.NewIterator(prefix, nil)
	for it.Next() {
		if upper != nil && bytes.Compare(it.Key(), upper) >= 0 {
			break
		}
		key = bytes.Clone(it.Key())
		value = bytes.Clone(it.Value())
		ok = true
	}
	if err = releaseIterator(it); err != nil {
		return nil, nil, false, err
	}
	return
}

// SeekFirst returns an owned prefix hit only after iterator cleanup succeeds.
func SeekFirst(source ethdb.Iteratee, prefix, start []byte) (key, value []byte, ok bool, err error) {
	if seeker, yes := source.(PrefixSeeker); yes {
		key, value, ok, err = seeker.SeekPrefix(prefix, start)
	} else {
		it := source.NewIterator(prefix, start)
		if ok = it.Next(); ok {
			key, value = bytes.Clone(it.Key()), bytes.Clone(it.Value())
		}
		err = releaseIterator(it)
	}
	if err != nil {
		return nil, nil, false, err
	}
	return
}

// Some backends clear iterator state on Release, others report close errors
// through Error only after Release.
func releaseIterator(it ethdb.Iterator) error {
	err := it.Error()
	it.Release()
	if err != nil {
		return err
	}
	return it.Error()
}
