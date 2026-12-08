package main

import (
	"bytes"
	"errors"

	"github.com/VictoriaMetrics/fastcache"
	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
)

const (
	overlayTagDelete byte = 0x00
	overlayTagPut    byte = 0x01
)

var errOverlayNotFound = errors.New("overlay: not found")

type keyNotFoundChecker interface {
	IsKeyNotFound(error) bool
}

// overlayKVStore layers a writable delta store (in-memory or disposable Pebble)
// over an immutable read-only base KeyValueStore without ever mutating base.
// Tombstones hide keys present in base during both point reads and merged
// prefix iteration. An optional off-heap fastcache accelerates repeated reads
// across consecutive blocks and exposes GetNoCopyCached so rawdb avoids double
// Has+Get lookups.
type overlayKVStore struct {
	base        ethdb.KeyValueStore
	delta       ethdb.KeyValueStore
	cache       *fastcache.Cache
	cachePaused bool
	closeDelta  bool
}

func newOverlayKVStore(base, delta ethdb.KeyValueStore, closeDelta bool, readCacheBytes int) *overlayKVStore {
	var cache *fastcache.Cache
	if readCacheBytes > 0 {
		cache = fastcache.New(readCacheBytes)
	}
	return &overlayKVStore{
		base:       base,
		delta:      delta,
		cache:      cache,
		closeDelta: closeDelta,
	}
}

func (o *overlayKVStore) ResetCache() {
	if o.cache != nil {
		o.cache.Reset()
	}
}

func (o *overlayKVStore) SetCachePaused(paused bool) {
	o.cachePaused = paused
	if o.cache != nil {
		o.cache.Reset()
	}
}

// overlayDatabase wraps overlayKVStore as an ethdb.Database while preserving
// IsKeyNotFound and GetNoCopyCached forwarding for rawdb strict fast paths.
type overlayDatabase struct {
	ethdb.Database
	overlay *overlayKVStore
}

func newOverlayDatabase(base, delta ethdb.KeyValueStore, closeDelta bool, readCacheBytes int) *overlayDatabase {
	ov := newOverlayKVStore(base, delta, closeDelta, readCacheBytes)
	return &overlayDatabase{
		Database: ethrawdb.NewDatabase(ov),
		overlay:  ov,
	}
}

func (d *overlayDatabase) IsKeyNotFound(err error) bool {
	return d.overlay.IsKeyNotFound(err)
}

func (d *overlayDatabase) GetNoCopy(key []byte) ([]byte, error) {
	return d.overlay.GetNoCopy(key)
}

func (d *overlayDatabase) GetNoCopyCached(key []byte) ([]byte, error) {
	return d.overlay.GetNoCopyCached(key)
}

func (o *overlayKVStore) isNotFound(store ethdb.KeyValueStore, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errOverlayNotFound) {
		return true
	}
	if chk, ok := store.(keyNotFoundChecker); ok && chk.IsKeyNotFound(err) {
		return true
	}
	return false
}

func (o *overlayKVStore) IsKeyNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errOverlayNotFound) {
		return true
	}
	if o.isNotFound(o.base, err) || o.isNotFound(o.delta, err) {
		return true
	}
	return false
}

const overlayMaxCacheEntryBytes = 60 * 1024

func encodeOverlayPut(value []byte) []byte {
	buf := make([]byte, 1+len(value))
	buf[0] = overlayTagPut
	copy(buf[1:], value)
	return buf
}

func (o *overlayKVStore) cacheSet(key, encoded []byte) {
	if o.cache == nil || o.cachePaused {
		return
	}
	if len(key)+len(encoded) <= overlayMaxCacheEntryBytes {
		o.cache.Set(key, encoded)
	} else {
		o.cache.Del(key)
	}
}

func (o *overlayKVStore) Has(key []byte) (bool, error) {
	if o.cache != nil && !o.cachePaused {
		if raw, ok := o.cache.HasGet(nil, key); ok {
			return len(raw) > 0 && raw[0] == overlayTagPut, nil
		}
	}
	raw, err := o.delta.Get(key)
	if err == nil {
		o.cacheSet(key, raw)
		if len(raw) == 0 || raw[0] == overlayTagDelete {
			return false, nil
		}
		return true, nil
	}
	if !o.isNotFound(o.delta, err) {
		// memorydb returns errors.New("not found") without IsKeyNotFound; fall through on Has check.
		has, herr := o.delta.Has(key)
		if herr != nil {
			return false, herr
		}
		if has {
			return false, err
		}
	}
	val, berr := o.base.Get(key)
	if berr == nil {
		o.cacheSet(key, encodeOverlayPut(val))
		return true, nil
	}
	if o.isNotFound(o.base, berr) {
		o.cacheSet(key, []byte{overlayTagDelete})
		return false, nil
	}
	has, herr := o.base.Has(key)
	if herr == nil && !has {
		o.cacheSet(key, []byte{overlayTagDelete})
		return false, nil
	}
	return has, herr
}

func (o *overlayKVStore) Get(key []byte) ([]byte, error) {
	return o.GetNoCopyCached(key)
}

func (o *overlayKVStore) GetNoCopy(key []byte) ([]byte, error) {
	return o.GetNoCopyCached(key)
}

func (o *overlayKVStore) GetNoCopyCached(key []byte) ([]byte, error) {
	if o.cache != nil && !o.cachePaused {
		if raw, ok := o.cache.HasGet(nil, key); ok {
			if len(raw) == 0 || raw[0] == overlayTagDelete {
				return nil, errOverlayNotFound
			}
			return raw[1:], nil
		}
	}
	raw, err := o.delta.Get(key)
	if err == nil {
		o.cacheSet(key, raw)
		if len(raw) == 0 || raw[0] == overlayTagDelete {
			return nil, errOverlayNotFound
		}
		out := make([]byte, len(raw)-1)
		copy(out, raw[1:])
		return out, nil
	}
	if !o.isNotFound(o.delta, err) {
		has, herr := o.delta.Has(key)
		if herr != nil {
			return nil, herr
		}
		if has {
			return nil, err
		}
	}
	val, berr := o.base.Get(key)
	if berr != nil {
		if o.isNotFound(o.base, berr) {
			o.cacheSet(key, []byte{overlayTagDelete})
			return nil, errOverlayNotFound
		}
		has, herr := o.base.Has(key)
		if herr == nil && !has {
			o.cacheSet(key, []byte{overlayTagDelete})
			return nil, errOverlayNotFound
		}
		return nil, berr
	}
	o.cacheSet(key, encodeOverlayPut(val))
	return val, nil
}

func (o *overlayKVStore) Put(key []byte, value []byte) error {
	enc := encodeOverlayPut(value)
	if err := o.delta.Put(key, enc); err != nil {
		return err
	}
	o.cacheSet(key, enc)
	return nil
}

func (o *overlayKVStore) Delete(key []byte) error {
	del := []byte{overlayTagDelete}
	if err := o.delta.Put(key, del); err != nil {
		return err
	}
	o.cacheSet(key, del)
	return nil
}

func (o *overlayKVStore) DeleteRange(start, end []byte) error {
	return errors.New("overlay: DeleteRange unsupported")
}

func (o *overlayKVStore) NewBatch() ethdb.Batch {
	return &overlayBatch{inner: o.delta.NewBatch(), owner: o}
}

func (o *overlayKVStore) NewBatchWithSize(size int) ethdb.Batch {
	return &overlayBatch{inner: o.delta.NewBatchWithSize(size), owner: o}
}

func (o *overlayKVStore) Stat() (string, error) {
	return o.delta.Stat()
}

func (o *overlayKVStore) Compact(start []byte, limit []byte) error {
	return nil
}

func (o *overlayKVStore) SyncKeyValue() error {
	return o.delta.SyncKeyValue()
}

func (o *overlayKVStore) Close() error {
	if o.cache != nil {
		o.cache.Reset()
	}
	if o.closeDelta && o.delta != nil {
		return o.delta.Close()
	}
	return nil
}

func (o *overlayKVStore) NewIterator(prefix []byte, start []byte) ethdb.Iterator {
	return &overlayIterator{
		deltaIt: o.delta.NewIterator(prefix, start),
		baseIt:  o.base.NewIterator(prefix, start),
	}
}

type overlayBatchOp struct {
	key     []byte
	encoded []byte
}

type overlayBatch struct {
	inner ethdb.Batch
	owner *overlayKVStore
	ops   []overlayBatchOp
}

func (b *overlayBatch) Put(key, value []byte) error {
	enc := encodeOverlayPut(value)
	if err := b.inner.Put(key, enc); err != nil {
		return err
	}
	if b.owner != nil && b.owner.cache != nil && !b.owner.cachePaused {
		b.ops = append(b.ops, overlayBatchOp{key: bytes.Clone(key), encoded: enc})
	}
	return nil
}

func (b *overlayBatch) Delete(key []byte) error {
	del := []byte{overlayTagDelete}
	if err := b.inner.Put(key, del); err != nil {
		return err
	}
	if b.owner != nil && b.owner.cache != nil && !b.owner.cachePaused {
		b.ops = append(b.ops, overlayBatchOp{key: bytes.Clone(key), encoded: del})
	}
	return nil
}

func (b *overlayBatch) DeleteRange(start, end []byte) error {
	return errors.New("overlay: batch DeleteRange unsupported")
}

func (b *overlayBatch) ValueSize() int { return b.inner.ValueSize() }
func (b *overlayBatch) Write() error {
	if err := b.inner.Write(); err != nil {
		return err
	}
	if b.owner != nil && b.owner.cache != nil {
		if len(b.ops) > 8192 {
			b.owner.cache.Reset()
		} else {
			for _, op := range b.ops {
				b.owner.cacheSet(op.key, op.encoded)
			}
		}
	}
	return nil
}
func (b *overlayBatch) Reset() {
	b.inner.Reset()
	b.ops = b.ops[:0]
}
func (b *overlayBatch) Close() {
	b.ops = nil
	b.inner.Close()
}
func (b *overlayBatch) Replay(w ethdb.KeyValueWriter) error {
	return b.inner.Replay(&overlayReplayWriter{dst: w})
}

type overlayReplayWriter struct {
	dst ethdb.KeyValueWriter
}

func (w *overlayReplayWriter) Put(key, value []byte) error {
	if len(value) == 0 || value[0] == overlayTagDelete {
		return w.dst.Delete(key)
	}
	return w.dst.Put(key, value[1:])
}

func (w *overlayReplayWriter) Delete(key []byte) error {
	return w.dst.Delete(key)
}

type overlayIterator struct {
	deltaIt ethdb.Iterator
	baseIt  ethdb.Iterator

	initialized bool
	hasDelta    bool
	hasBase     bool

	curKey []byte
	curVal []byte
	err    error
}

func (it *overlayIterator) Next() bool {
	if it.err != nil {
		return false
	}
	if !it.initialized {
		it.initialized = true
		it.hasDelta = it.deltaIt.Next()
		it.hasBase = it.baseIt.Next()
		if err := it.checkErrors(); err != nil {
			return false
		}
	}
	for it.hasDelta || it.hasBase {
		var useDelta, useBase bool
		switch {
		case it.hasDelta && !it.hasBase:
			useDelta = true
		case !it.hasDelta && it.hasBase:
			useBase = true
		default:
			cmp := bytes.Compare(it.deltaIt.Key(), it.baseIt.Key())
			if cmp < 0 {
				useDelta = true
			} else if cmp > 0 {
				useBase = true
			} else {
				// Same key: delta overrides (or hides via tombstone) base.
				useDelta = true
				it.hasBase = it.baseIt.Next()
				if err := it.checkErrors(); err != nil {
					return false
				}
			}
		}

		if useDelta {
			k := bytes.Clone(it.deltaIt.Key())
			raw := it.deltaIt.Value()
			isPut := len(raw) > 0 && raw[0] == overlayTagPut
			var v []byte
			if isPut {
				v = bytes.Clone(raw[1:])
			}
			it.hasDelta = it.deltaIt.Next()
			if err := it.checkErrors(); err != nil {
				return false
			}
			if !isPut {
				continue // tombstone hides base key
			}
			it.curKey = k
			it.curVal = v
			return true
		}

		if useBase {
			it.curKey = bytes.Clone(it.baseIt.Key())
			it.curVal = bytes.Clone(it.baseIt.Value())
			it.hasBase = it.baseIt.Next()
			if err := it.checkErrors(); err != nil {
				return false
			}
			return true
		}
	}
	it.curKey = nil
	it.curVal = nil
	return false
}

func (it *overlayIterator) checkErrors() error {
	if err := it.deltaIt.Error(); err != nil {
		it.err = err
		return err
	}
	if err := it.baseIt.Error(); err != nil {
		it.err = err
		return err
	}
	return nil
}

func (it *overlayIterator) Error() error {
	if it.err != nil {
		return it.err
	}
	return it.checkErrors()
}

func (it *overlayIterator) Key() []byte   { return it.curKey }
func (it *overlayIterator) Value() []byte { return it.curVal }
func (it *overlayIterator) Release() {
	it.deltaIt.Release()
	it.baseIt.Release()
}
