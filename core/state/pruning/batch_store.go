package pruning

import (
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/pointread"
)

const maxPruneBatchValueSize = 32 << 20

type Store interface {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

type pruneBatchStore struct {
	ethdb.KeyValueReader
	ethdb.KeyValueWriter
	ethdb.Iteratee
}

func (s pruneBatchStore) GetWithPresence(key []byte) ([]byte, bool, error) {
	if reader, ok := s.KeyValueReader.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return reader.GetWithPresence(key)
	}
	exists, err := s.KeyValueReader.Has(key)
	if err != nil || !exists {
		return nil, false, err
	}
	value, err := s.KeyValueReader.Get(key)
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

func (s pruneBatchStore) NewKeyValueSnapshot() (pointread.KeyValueSnapshot, error) {
	if factory, ok := s.KeyValueReader.(pointread.KeyValueSnapshotter); ok {
		return factory.NewKeyValueSnapshot()
	}
	return nil, pointread.ErrKeyValueSnapshotUnsupported
}

func (s pruneBatchStore) IsPinnedKeyValueView() bool {
	view, ok := s.KeyValueReader.(pointread.PinnedKeyValueView)
	return ok && view.IsPinnedKeyValueView()
}

func newPruneBatchStore(store Store) (Store, func() error, func()) {
	batcher, ok := store.(ethdb.Batcher)
	if !ok {
		return store, func() error { return nil }, func() {}
	}
	writer := &boundedPruneBatchWriter{
		batch: batcher.NewBatch(),
		limit: maxPruneBatchValueSize,
	}
	wrapped := pruneBatchStore{
		KeyValueReader: store,
		KeyValueWriter: writer,
		Iteratee:       store,
	}
	return wrapped, writer.Flush, writer.batch.Close
}

type boundedPruneBatchWriter struct {
	batch ethdb.Batch
	limit int
}

func (w *boundedPruneBatchWriter) Put(key, value []byte) error {
	if err := w.flushBefore(len(key) + len(value)); err != nil {
		return err
	}
	return w.batch.Put(key, value)
}

func (w *boundedPruneBatchWriter) Delete(key []byte) error {
	if err := w.flushBefore(len(key)); err != nil {
		return err
	}
	return w.batch.Delete(key)
}

func (w *boundedPruneBatchWriter) flushBefore(nextSize int) error {
	if w == nil || w.batch == nil || w.limit <= 0 || w.batch.ValueSize() == 0 || w.batch.ValueSize()+nextSize <= w.limit {
		return nil
	}
	return w.flush()
}

func (w *boundedPruneBatchWriter) flush() error {
	if w == nil || w.batch == nil || w.batch.ValueSize() == 0 {
		return nil
	}
	err := w.batch.Write()
	w.batch.Reset()
	return err
}

func (w *boundedPruneBatchWriter) Flush() error {
	if w == nil {
		return nil
	}
	defer func() {
		if w.batch != nil {
			w.batch.Reset()
		}
	}()
	return w.flush()
}
