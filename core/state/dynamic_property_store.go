package state

import (
	"errors"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

type derivedDynamicPropertyReader interface {
	ReadDerivedDynamicProperty(name string) []byte
	IterateDerivedDynamicProperties(fn func(name string, value []byte)) bool
}

type strictDerivedDynamicPropertyReader interface {
	ReadDerivedDynamicPropertyStrict(name string) ([]byte, bool, error)
	IterateDerivedDynamicPropertiesStrict(fn func(name string, value []byte) error) (bool, error)
}

type derivedDynamicPropertyWriter interface {
	WriteDerivedDynamicProperty(name string, value []byte) error
}

type rawDBDerivedDynamicPropertyStore struct {
	reader ethdb.KeyValueReader
	writer ethdb.KeyValueWriter
	iter   ethdb.Iteratee
}

func newRawDBDerivedDynamicPropertyReader(db ethdb.KeyValueReader) rawDBDerivedDynamicPropertyStore {
	store := rawDBDerivedDynamicPropertyStore{reader: db}
	if iter, ok := db.(ethdb.Iteratee); ok {
		store.iter = iter
	}
	return store
}

func newRawDBDerivedDynamicPropertyWriter(db ethdb.KeyValueWriter) rawDBDerivedDynamicPropertyStore {
	return rawDBDerivedDynamicPropertyStore{writer: db}
}

func (s rawDBDerivedDynamicPropertyStore) ReadDerivedDynamicProperty(name string) []byte {
	if s.reader == nil {
		return nil
	}
	return rawdb.ReadDynamicProperty(s.reader, name)
}

func (s rawDBDerivedDynamicPropertyStore) ReadDerivedDynamicPropertyStrict(name string) ([]byte, bool, error) {
	if s.reader == nil {
		return nil, false, nil
	}
	return rawdb.ReadDynamicPropertyStrict(s.reader, name)
}

func (s rawDBDerivedDynamicPropertyStore) IterateDerivedDynamicProperties(fn func(name string, value []byte)) bool {
	if s.iter == nil || fn == nil {
		return false
	}
	rawdb.IterateDynamicProperties(s.iter, fn)
	return true
}

func (s rawDBDerivedDynamicPropertyStore) IterateDerivedDynamicPropertiesStrict(fn func(name string, value []byte) error) (bool, error) {
	if s.iter == nil || fn == nil {
		return false, nil
	}
	return true, rawdb.IterateDynamicPropertiesStrict(s.iter, fn)
}

func (s rawDBDerivedDynamicPropertyStore) WriteDerivedDynamicProperty(name string, value []byte) error {
	if s.writer == nil {
		return errors.New("dynamic properties: nil derived writer")
	}
	w := &derivedPropertyWrite{KeyValueWriter: s.writer}
	rawdb.WriteDynamicPropertyOwned(w, name, value)
	return w.err
}

// Capture the error discarded by the legacy rawdb accessor while keeping key
// construction in rawdb.
type derivedPropertyWrite struct {
	ethdb.KeyValueWriter
	err error
}

func (w *derivedPropertyWrite) Put(k, v []byte) error {
	w.err = w.KeyValueWriter.Put(k, v)
	return w.err
}

// Preserve the blockbuffer ownership-transfer fast path used by rawdb.
func (w *derivedPropertyWrite) PutStringOwnedValue(k string, v []byte) error {
	switch dst := w.KeyValueWriter.(type) {
	case interface{ PutStringOwnedValue(string, []byte) error }:
		w.err = dst.PutStringOwnedValue(k, v)
	case interface{ PutOwnedValue([]byte, []byte) error }:
		w.err = dst.PutOwnedValue([]byte(k), v)
	default:
		w.err = dst.Put([]byte(k), v)
	}
	return w.err
}
